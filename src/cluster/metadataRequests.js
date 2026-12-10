const { sharedSetup } = require('../admin/deadline')
const { ON_WRITE } = require('../broker/privateOptions')
const {
  KafkaJSConnectionError,
  KafkaJSMetadataNotLoaded,
  KafkaJSNonRetriableError,
  KafkaJSProtocolError,
  KafkaJSRequestTimeoutError,
} = require('../errors')

/** @type {WeakSet<Error>} the failures `MetadataRequests.retry` made */
const RETRIED = new WeakSet()
/** @type {WeakSet<Error>} the failures that send a demand back to select a broker */
const RESELECT = new WeakSet()

/**
 * One caller's want of a Metadata answer.
 * @typedef {object} MetadataDemand
 * @property {string[]|null} topics the names it asks about; null asks for every topic
 * @property {boolean} allowAutoTopicCreation whether its named topics may be created
 * @property {import('../broker')} broker the broker it selected; a failed send there is its own
 * @property {() => Error|null} refusal why it no longer wants an answer; null while it does
 * @property {boolean} [sent] set by the line when a request carrying the demand starts, and
 *   restored when that request fails before it was written and the demand goes to another one
 * @property {(response: object) => object|null} [judge] what the line's publisher installs for
 *   the demand from an answer, null for nothing; it throws the demand's own failure
 * @property {(metadata: object, publication: number) => void} [published] told, synchronously,
 *   of the image the publisher installed with the demand's rows
 */

/**
 * @param {MetadataDemand} demand
 * @returns {Error|null} the demand's refusal; a refusal check that throws refuses with its error
 */
const refusalOf = (demand) => {
  try {
    return demand.refusal()
  } catch (error) {
    return error
  }
}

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
    /** @type {ReturnType<typeof setTimeout>|null} ends the request when its bound passes */
    this.boundTimer = null
    /** `performance.now()` when the bound started: the request's start, then its write */
    this.boundFrom = 0
    /** @type {import('../broker')|null} the broker the request went out on */
    this.sender = null
    /** The endpoint revision when the request was written; null before. */
    this.writtenAt = null
    /** The request's own refusal, replaced by each demand's refusal when handed out. */
    this.unwanted = new KafkaJSNonRetriableError('Metadata request has no waiting callers')
  }

  /** @returns {boolean} whether no demand of the request still waits for it */
  idle() {
    for (const entry of this.entries) if (!entry.released) return false
    return true
  }

  /** @returns {Error|null} a refusal once no demand of the request wants an answer */
  refusal() {
    for (const entry of this.entries) if (!entry.released && !refusalOf(entry.demand)) return null
    return this.unwanted
  }

  /** @returns {boolean} settled, and every demand took its outcome or left */
  done() {
    return this.settled && this.idle()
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
    /** @type {Set<import('../broker')>|null} brokers a send failed on that the demand did not select */
    this.avoided = null
    /** @type {boolean|undefined} the demand's `sent` before the request it waits on started */
    this.sentBefore = undefined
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
 * shape. The line chooses the broker when a request starts, among the brokers current then, so a
 * demand never pays for a broker that was replaced while it waited. Each demand keeps its own
 * retries, checks and cancellation: a demand that leaves before its follow-up starts takes its
 * topics out, and a request goes out only while a demand of it is live. A request with named
 * topics retains topic and partition errors; each demand judges its own topics. A broker's answer
 * reaches every demand; a failed send reaches only the demands that selected that broker, and the
 * others wait for the next request on another broker. The endpoint revision is read when the
 * request is written, so the publisher can tell an image a later leader hint overtook. The next
 * request starts once every demand of the previous one has taken its answer or left, so a demand
 * that discards an overtaken image joins the very next request. A request holds a waiting demand
 * at most `bound` milliseconds from its write (or from its start while it is not written): then it
 * fails as a failed send on its broker and a late answer is discarded. A request no demand waits
 * for keeps its place on the line and holds no timer; its bound still counts from the write, so a
 * demand that arrives after it passed ends the request on the next timer turn. With a `publish`
 * hook, an answer is published once for all the demands waiting on it, before any of them resumes.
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
   * @param {Error} error
   * @returns {boolean} whether the demand's refresh must select a broker and enroll again in the
   *   same attempt: the line had no broker it could send on for it, so nothing counts as a retry
   */
  static isReselect(error) {
    return RESELECT.has(error)
  }

  /**
   * @param {object} options
   * @param {() => number} options.revision the current endpoint revision
   * @param {(preferred: import('../broker')[], avoided: Set<import('../broker')>) =>
   *   import('../broker')|null} options.select a current broker to send on, preferring the
   *   demands' own selections and never one in `avoided`; null when there is none
   * @param {number} options.bound how long a request may hold the line without an outcome, in
   *   milliseconds
   * @param {number} [options.timeout] the request timeout the user set, named in the timeout error;
   *   defaults to `bound`
   * @param {((answer: { response: object, writtenAt: number|null }, demands: MetadataDemand[]) =>
   *   object)|null} [options.publish] called once per answer, synchronously, with the demands still
   *   waiting on it; what it returns reaches each of them as the answer's `published`. A throw
   *   fails every one of them with it
   * @param {{ enter: () => void, leave: () => void }|null} [options.hold] entered when a request
   *   starts and left once its outcome was handled, after `publish`: the sending broker's own
   *   count ends when the request settles, before the answer is published, and this one covers
   *   that gap
   */
  constructor({ revision, select, bound, timeout = bound, publish = null, hold = null }) {
    this.revision = revision
    this.select = select
    this.bound = bound
    this.timeout = timeout
    this.publish = publish
    this.hold = hold
    /** @type {Error|null} set once the line is closed: nothing starts on it any more */
    this.closed = null
    /** @type {Round|null} the request on the wire, or settled and not yet taken */
    this.current = null
    /** @type {Round[]} follow-ups, at most one per shape, in arrival order */
    this.pending = []
  }

  /**
   * Places a demand in the follow-up of its shape, and starts it when nothing is outstanding.
   * Every enrolment must be released once, after its answer was published or the demand left.
   * @param {MetadataDemand} demand
   * @returns {{ answer: Promise<{ response: object, writtenAt: number, published?: object }>, release: () => void }}
   *   the decoded answer, the endpoint revision at its write and, with a `publish` hook, what it
   *   returned; one object for every demand of the request; rejects with the request's
   *   failure, the demand's own refusal when it stopped wanting the answer first, or a reselect
   *   failure (`isReselect`) when no broker could carry it
   */
  enroll(demand) {
    const entry = new Entry(demand)
    this.place(entry, false)
    this.advance()
    this.syncBound()
    return { answer: entry.answer, release: () => this.release(entry) }
  }

  /**
   * Puts an entry in the follow-up of its shape: a new follow-up goes last. An entry whose request
   * failed on another broker's account has waited longest, so its follow-up goes first, with the
   * demands already in it, ahead of the follow-ups of other shapes.
   * @private
   * @param {Entry} entry
   * @param {boolean} first
   * @returns {void}
   */
  place(entry, first) {
    const { topics, allowAutoTopicCreation } = entry.demand
    const shape = `${topics ? 'named' : 'all'}:${Boolean(allowAutoTopicCreation)}`
    const at = this.pending.findIndex((pending) => pending.shape === shape)
    let round = this.pending[at]
    if (round) {
      if (first && at > 0) {
        this.pending.splice(at, 1)
        this.pending.unshift(round)
      }
    } else {
      round = new Round(shape)
      if (first) this.pending.unshift(round)
      else this.pending.push(round)
    }
    entry.round = round
    round.entries.add(entry)
  }

  /**
   * Ends one enrolment: a follow-up not started drops it, and a settled request whose demands have
   * all left lets the next one start. A started request that is not settled keeps its place on the
   * line; while no demand waits on the line its bound keeps counting but holds no timer.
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
    this.syncBound()
  }

  /**
   * (Re)starts the outstanding request's bound from now.
   * @private
   * @param {Round} round the current request
   * @returns {void}
   */
  armBound(round) {
    if (round.settled) return
    clearTimeout(round.boundTimer)
    round.boundTimer = null
    round.boundFrom = performance.now()
    this.syncBound()
  }

  /**
   * Runs the outstanding request's bound only while a demand waits on the line, for what is left
   * of it, so an abandoned request keeps no timer; it is unref'd and cleared when the request
   * settles.
   * @private
   * @returns {void}
   */
  syncBound() {
    const round = this.current
    if (!round || round.settled) return
    const waiting = !round.idle() || this.pending.some(({ entries }) => entries.size > 0)
    if (!waiting) {
      clearTimeout(round.boundTimer)
      round.boundTimer = null
      return
    }
    if (round.boundTimer) return
    const left = Math.max(0, this.bound - (performance.now() - round.boundFrom))
    round.boundTimer = setTimeout(() => {
      round.boundTimer = null
      this.fail(
        round,
        new KafkaJSRequestTimeoutError(
          `Metadata request to broker ${round.sender?.nodeId} timed out after ${this.timeout} ms`,
          { broker: round.sender?.nodeId }
        )
      )
    }, left)
    round.boundTimer.unref?.()
  }

  /**
   * Closes the line: the request on the wire fails every demand that still waits for it, and every
   * follow-up is refused when its turn comes, so no timer outlives the line's owner. A demand
   * whose request was never written gets its earlier `sent` back. A late answer is discarded.
   * @returns {void}
   */
  close() {
    this.closed = new KafkaJSConnectionError('The metadata line was closed')
    const { current } = this
    if (current && !current.settled) {
      if (current.writtenAt === null) {
        for (const entry of current.entries) {
          if (!entry.released) entry.demand.sent = entry.sentBefore
        }
      }
      this.settle(current, (entry) => entry.reject(this.closed))
    } else {
      this.advance()
    }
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
   * Sends a follow-up for the demands that still want it, on a broker the line selects now. A
   * demand that no longer wants it fails with its own refusal. With no broker to send on, each
   * live demand fails with a reselect failure and selects a broker again, charged nothing.
   * @private
   * @param {Round} round
   * @returns {boolean} whether a request went out
   */
  start(round) {
    round.started = true
    const live = []
    const avoided = new Set()
    for (const entry of round.entries) {
      if (entry.released) continue
      const refusal = this.closed ?? refusalOf(entry.demand)
      if (refusal) {
        entry.reject(refusal)
        continue
      }
      live.push(entry)
      for (const broker of entry.avoided ?? []) avoided.add(broker)
    }
    round.entries = new Set(live)
    if (live.length === 0) {
      round.settled = true
      return false
    }
    const sender = this.select(
      live.map(({ demand }) => demand.broker),
      avoided
    )
    if (!sender) {
      for (const entry of live) {
        const error = new KafkaJSMetadataNotLoaded('No current broker can send metadata')
        RESELECT.add(error)
        entry.reject(error)
      }
      round.settled = true
      return false
    }
    this.current = round
    round.sender = sender
    for (const entry of live) {
      entry.sentBefore = entry.demand.sent
      entry.demand.sent = true
    }
    const named = round.shape.startsWith('named')
    const topics = named ? [...new Set(live.flatMap(({ demand }) => demand.topics))] : []
    const options = {
      guard: () => (round.settled ? round.unwanted : round.refusal()),
      allowAutoTopicCreation: round.shape.endsWith('true'),
      ...(named && { retainTopicErrors: true }),
      [ON_WRITE]: () => {
        round.writtenAt = this.revision()
        this.armBound(round)
      },
    }
    this.armBound(round)
    const hold = this.hold
    hold?.enter()
    sharedSetup(() => sender.metadata(topics, options)).then(
      (response) => {
        try {
          if (!round.settled) this.answered(round, response)
        } finally {
          hold?.leave()
        }
      },
      (error) => {
        try {
          if (!round.settled) this.fail(round, error)
        } finally {
          hold?.leave()
        }
      }
    )
    return true
  }

  /**
   * Hands a broker's answer to the demands still waiting on it, after the `publish` hook, if any,
   * published it once for all of them. The hook can reach code that closes the line; the outcome
   * that close gave then stands.
   * @private
   * @param {Round} round
   * @param {object} response
   * @returns {void}
   */
  answered(round, response) {
    const answer = { response, writtenAt: round.writtenAt }
    if (this.publish) {
      const demands = []
      for (const entry of round.entries) if (!entry.released) demands.push(entry.demand)
      try {
        answer.published = this.publish(answer, demands)
      } catch (error) {
        if (!round.settled) this.settle(round, (entry) => entry.reject(error))
        return
      }
      if (round.settled) return
    }
    this.settle(round, (entry) => entry.resolve(answer))
  }

  /**
   * Hands a failed request's outcome out. A refusal goes to each demand as its own refusal, and a
   * broker's answer to every demand. A failed send is the failure of the demands that selected
   * the sender; every other demand goes back to the front of the line, avoiding that sender.
   * @private
   * @param {Round} round
   * @param {Error} error
   * @returns {void}
   */
  fail(round, error) {
    if (error === round.unwanted) {
      this.settle(round, (entry) => entry.reject(refusalOf(entry.demand) || error))
      return
    }
    if (!(error instanceof KafkaJSProtocolError)) {
      for (const entry of round.entries) {
        if (entry.released || entry.demand.broker === round.sender) continue
        round.entries.delete(entry)
        if (round.writtenAt === null) entry.demand.sent = entry.sentBefore
        entry.avoided ??= new Set()
        entry.avoided.add(round.sender)
        this.place(entry, true)
      }
    }
    this.settle(round, (entry) => entry.reject(error))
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
    clearTimeout(round.boundTimer)
    round.boundTimer = null
    for (const entry of round.entries) if (!entry.released) hand(entry)
    this.advance()
  }
}

module.exports = MetadataRequests
