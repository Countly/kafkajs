const { sharedSetup } = require('../admin/deadline')
const { ON_WRITE } = require('../broker/privateOptions')
const { KafkaJSMetadataNotLoaded, KafkaJSNonRetriableError } = require('../errors')

/** @type {WeakSet<Error>} the failures `MetadataRequests.retry` made */
const RETRIED = new WeakSet()

/**
 * One caller's want of a Metadata answer.
 * @typedef {object} MetadataDemand
 * @property {string[]|null} topics the names it asks about; null asks for every topic
 * @property {boolean} allowAutoTopicCreation whether its named topics may be created
 * @property {import('../broker')} broker the broker it selected
 * @property {() => Error|null} refusal why it no longer wants an answer; null while it does
 */

/**
 * One physical request and the demands it answers. A request names every topic or a list of
 * topics, and creates the listed topics or does not; demands of one such shape share a request.
 * @private
 */
class Round {
  /** @param {string} shape `all` or `named`, then `:true` or `:false` for automatic creation */
  constructor(shape) {
    this.shape = shape
    /** @type {Set<Entry>} */
    this.entries = new Set()
    this.started = false
    this.settled = false
    /** The endpoint revision when the request was written; null before. */
    this.writtenAt = null
    /** The request's own refusal, replaced by each demand's refusal when handed out. */
    this.unwanted = new KafkaJSNonRetriableError('Metadata request has no waiting callers')
  }

  /** @returns {Error|null} a refusal once no demand of the request wants an answer */
  refusal() {
    for (const entry of this.entries) if (!entry.released && !entry.demand.refusal()) return null
    return this.unwanted
  }

  /** @returns {boolean} settled, and every demand took its answer or left */
  done() {
    if (!this.settled) return false
    for (const entry of this.entries) if (!entry.released) return false
    return true
  }
}

/**
 * One demand's place in a round.
 * @private
 */
class Entry {
  /** @param {MetadataDemand} demand */
  constructor(demand) {
    this.demand = demand
    this.released = false
    /** @type {Round|null} */
    this.round = null
    this.answer = new Promise((resolve, reject) => {
      this.resolve = resolve
      this.reject = reject
    })
    this.answer.catch(() => {})
  }
}

/**
 * The physical Metadata requests of one client lifecycle, on the wire one at a time. Demand that
 * arrives while one is outstanding waits for one follow-up of its shape, which covers the topics
 * of every demand still live when it starts, so pending coverage never exceeds one request per
 * shape. Each demand keeps its own retries, checks and cancellation: a demand that leaves before
 * its follow-up starts takes its topics out, and a request goes out only while a demand of it is
 * live. A request with named topics retains topic and partition errors; each demand judges its
 * own topics. The endpoint revision is read when the request is written, so the publisher can
 * tell an image a later leader hint overtook. The next request starts only once every demand
 * of the previous one has taken its answer or left, so a demand that discards an overtaken image
 * joins the very next request.
 */
class MetadataRequests {
  /**
   * A retriable failure the refresh hands to its own retrier, so it selects a broker and asks
   * again within its budget.
   * @param {string} message
   * @returns {KafkaJSMetadataNotLoaded}
   */
  static retry(message) {
    const error = new KafkaJSMetadataNotLoaded(message)
    RETRIED.add(error)
    return error
  }

  /**
   * @param {Error} error
   * @returns {boolean} whether `error` came from `retry`
   */
  static isRetry(error) {
    return RETRIED.has(error)
  }

  /**
   * @param {object} options
   * @param {() => number} options.revision the current endpoint revision
   * @param {(broker: import('../broker')) => boolean} options.isCurrent whether a broker still
   *   serves the ordinary table or the bootstrap slot
   */
  constructor({ revision, isCurrent }) {
    this.revision = revision
    this.isCurrent = isCurrent
    /** @type {Round|null} the request on the wire, or settled and not yet taken */
    this.current = null
    /** @type {Round[]} follow-ups, at most one per shape, in arrival order */
    this.pending = []
  }

  /**
   * Places a demand in the follow-up of its shape, and starts it when nothing is outstanding.
   * Every enrolment must be released once, after its answer was published or the demand left.
   * @param {MetadataDemand} demand
   * @returns {{ answer: Promise<{ response: object, writtenAt: number }>, release: () => void }}
   *   the decoded answer and the endpoint revision at its write; rejects with the request's
   *   failure, or the demand's own refusal when it stopped wanting the answer first
   */
  enroll(demand) {
    const shape = `${demand.topics ? 'named' : 'all'}:${Boolean(demand.allowAutoTopicCreation)}`
    let round = this.pending.find((pending) => pending.shape === shape)
    if (!round) {
      round = new Round(shape)
      this.pending.push(round)
    }
    const entry = new Entry(demand)
    entry.round = round
    round.entries.add(entry)
    this.advance()
    return { answer: entry.answer, release: () => this.release(entry) }
  }

  /**
   * Ends one enrolment: a follow-up not started drops it, and a settled request whose demands
   * have all left lets the next one start.
   * @private
   * @param {Entry} entry
   * @returns {void}
   */
  release(entry) {
    if (entry.released) return
    entry.released = true
    const { round } = entry
    if (!round.started) round.entries.delete(entry)
    this.advance()
  }

  /**
   * Starts the oldest follow-up once the outstanding request is done.
   * @private
   * @returns {void}
   */
  advance() {
    if (this.current && !this.current.done()) return
    this.current = null
    while (this.pending.length > 0) {
      const round = this.pending.shift()
      if (this.start(round)) return
    }
  }

  /**
   * Sends a follow-up for the demands that still want it, on the first selected broker still
   * current. A demand that no longer wants it fails with its own refusal. When no remaining
   * demand's broker is current, each fails as retriable and selects a broker again.
   * @private
   * @param {Round} round
   * @returns {boolean} whether a request went out
   */
  start(round) {
    round.started = true
    const live = []
    for (const entry of round.entries) {
      if (entry.released) continue
      const refusal = entry.demand.refusal()
      if (refusal) entry.reject(refusal)
      else live.push(entry)
    }
    round.entries = new Set(live)
    if (live.length === 0) return false
    const sender = live.find(({ demand }) => this.isCurrent(demand.broker))
    if (!sender) {
      const error = MetadataRequests.retry('The broker selected for metadata was replaced')
      for (const entry of live) entry.reject(error)
      round.settled = true
      return false
    }
    this.current = round
    const named = round.shape.startsWith('named')
    const topics = named ? [...new Set(live.flatMap(({ demand }) => demand.topics))] : []
    const options = {
      guard: () => round.refusal(),
      allowAutoTopicCreation: round.shape.endsWith('true'),
      ...(named && { retainTopicErrors: true }),
      [ON_WRITE]: () => {
        round.writtenAt = this.revision()
      },
    }
    sharedSetup(() => sender.demand.broker.metadata(topics, options)).then(
      (response) =>
        this.settle(round, (entry) => entry.resolve({ response, writtenAt: round.writtenAt })),
      (error) =>
        this.settle(round, (entry) =>
          entry.reject(error === round.unwanted ? entry.demand.refusal() || error : error)
        )
    )
    return true
  }

  /**
   * Hands a settled request's outcome to the demands still waiting on it.
   * @private
   * @param {Round} round
   * @param {(entry: Entry) => void} hand
   * @returns {void}
   */
  settle(round, hand) {
    round.settled = true
    for (const entry of round.entries) if (!entry.released) hand(entry)
    this.advance()
  }
}

module.exports = MetadataRequests
