const createRetry = require('../../retry')
const apiKeys = require('../../protocol/requests/apiKeys')
const { requests } = require('../../protocol/requests')
const { withConsumerOperation } = require('../../admin/deadline')
const { decodeRecordsBlock } = require('../../protocol/requests/fetch/v4/decodeMessages')
const { ExpansionBudget } = require('../../protocol/message/compression/expansionBudget')
const {
  KafkaJSConnectionClosedError,
  KafkaJSInvariantViolation,
  KafkaJSNonRetriableError,
} = require('../../errors')
const { isConnectionLoss } = require('../../network/connectionFailure')
const { ShareAckLedger, validateAcknowledgements, lockDeadline } = require('./shareAckLedger')
const { ShareRecordWalk } = require('./shareRecordWalk')
const { ShareSession, ShareSessionStaleError } = require('./shareSession')
const shareCapability = require('./shareCapability')
const { rangesFor } = shareCapability
const { capabilityRefusal } = require('./shareRefusal')
const {
  sessionAction,
  fetchAction,
  acknowledgementAction,
  transportAction,
} = require('./shareErrorContract')

/** An empty round is followed by at least this long between two fetch writes. */
const EMPTY_ROUND_MS = 50
/** A session-limit reset (133) is paced at least this long, which keeps it under 20 per 5 s. */
const SESSION_LIMIT_DELAY_MS = 250
/** Floor for every other paced error, so a zero retry configuration cannot spin. */
const ERROR_DELAY_MS = 50
/**
 * Consecutive unusable ShareAcknowledge answers that end the client. Each one costs its records a
 * delivery, so it stays below the broker's default delivery count limit of 5.
 */
const MAX_UNUSABLE_ACKNOWLEDGEMENTS = 3
const NOOP_LOGGER = { error() {}, warn() {}, info() {}, debug() {} }
const DUPLICATE = Symbol('duplicate-partition')
const IMPLEMENTED = {
  [apiKeys.ShareFetch]: requests.ShareFetch,
  [apiKeys.ShareAcknowledge]: requests.ShareAcknowledge,
}
const DATA_APIS = Object.freeze([apiKeys.ShareFetch, apiKeys.ShareAcknowledge])

/**
 * @param {string} topicId Topic UUID.
 * @param {number} partition Partition index.
 * @returns {string} The map key of a partition; names never index it, so `__proto__` is harmless.
 */
const keyOf = (topicId, partition) => `${topicId}:${partition}`

/** @returns {{records: object[], deliveryCounts: Uint16Array}} A fresh delivery of no records. */
const emptyDelivery = () => ({ records: [], deliveryCounts: new Uint16Array(0) })

/**
 * One acquisition of one partition, as this loop retains it. A partition may have several while
 * older terminal results wait for their turn; they are never merged into one request. The decoded
 * parts of one answer are separate rows that share their token: their tickets go out together.
 * @typedef {object} Cohort
 * @property {string} topic Topic name, used only in outcomes.
 * @property {string} topicId Topic UUID.
 * @property {number} partition Partition index.
 * @property {object|symbol} token The acquisition's opaque identity, kept as the ledger's token.
 * @property {ShareAckLedger} ledger The acquisition's compact acknowledgement state.
 * @property {object} walk The classified walk of the answer. `walk.deliver` holds the decoded
 *   records only until the part's handlers finish or are skipped, then it is empty.
 * @property {boolean} pendingHandlers True until every delivery was handed to a handler or dropped.
 * @property {boolean} dispatched True once the handler callback was given this acquisition.
 */

/**
 * One request's captured identity, applied once by one answer.
 * @typedef {object} Exchange
 * @property {symbol} open The session open the request was queued under.
 * @property {78|79} apiKey Request API.
 * @property {'fetch'|'flush'|'renew'|'final'} kind What the request is for.
 * @property {Array<{ledger: ShareAckLedger, ticket: object, row: Cohort}>} prepared Tickets sent.
 * @property {object|null} descriptor Frozen `{token, apiKey, epoch, topics, forgottenTopicsData}`.
 * @property {object|null} fields The wire fields.
 * @property {number|undefined} sentAt Monotonic time of the last guard check that saw a frame length.
 * @property {import('../../cluster/brokerPool').HintWrite|null} write What a ShareFetch answer's
 *   leader hints are judged against, captured at the physical write; null until then.
 * @property {Error|null} refused The last refusal the guard returned.
 * @property {boolean} stale True once a reset or disposal took the request over.
 * @property {(frameLength?: number) => Error|null} guard Original-authority pre-write check.
 * @property {{connection: object}|null} binding The data socket the request was bound to.
 * @property {boolean} [settled] Final only: true once the transport call itself ended, whatever
 *   its owner's wait did, so only the socket of a request still unanswered is ever closed.
 */

/**
 * The acquired records of one partition that a decompression budget cut left undecoded: still
 * acquired by the broker under the answer's lock, held here only as raw bytes and offset ranges.
 * @typedef {object} UndecodedTail
 * @property {string} key Partition key.
 * @property {string} topic Topic name, used only in outcomes.
 * @property {string} topicId Topic UUID.
 * @property {number} partition Partition index.
 * @property {object|symbol} token The acquisition token of the answer's first part.
 * @property {object[]} ranges Undecoded acquired ranges, with their delivery counts.
 * @property {Buffer} rest The records block from the first undecoded batch on.
 */

/**
 * What is left of one fetch answer after a part was decoded.
 * @typedef {object} AnswerRemainder
 * @property {number} sentAt Pre-write time of the fetch, shared by every part's ledger.
 * @property {number} lockDuration The answer's acquisition lock timeout.
 * @property {number} deadline When the answer's acquisition lock lapses.
 * @property {Map<string, UndecodedTail>} tails The undecoded tails, in answer order.
 */

/**
 * The fence of metadata work that one session open started. It is the node operation's own fence
 * plus the open itself, so a provider that asks `check`, `closed` or `guard` after a session reset
 * installs nothing, even though the node operation survives the reset.
 */
class OpenFence {
  /**
   * @param {ShareSession} session The node's session.
   * @param {symbol} open The open identity the work started under.
   */
  constructor(session, open) {
    this.session = session
    this.guard = () => session.refusal(open)
  }

  /** @returns {boolean} Whether the open or the node operation can no longer authorize work. */
  get closed() {
    return this.guard() !== null
  }

  /**
   * @returns {void}
   * @throws {Error} The refusal of the open or of the node operation.
   */
  check() {
    const refused = this.guard()
    if (refused) throw refused
  }

  /**
   * @param {(error: Error) => void} cancel Local cleanup, run when the node operation retires.
   * @returns {() => void} Unregisters it without running it.
   */
  register(cancel) {
    return this.session.operation.register(cancel)
  }
}

/**
 * Plans, sends and settles the share traffic of one leader node. Request order is the node
 * session's FIFO; this class decides what each request carries, applies each answer once and keeps
 * the node's acquisitions. It starts no timer of its own: every wait is a wait of the node
 * operation.
 *
 * One round is one fetching request followed by every handler of what it delivered, and no second
 * fetching request starts before that ends, so nothing is prefetched. The FIFO ends before the
 * handlers, so a renewal or flush issued by a handler can use it while the round is still open.
 *
 * An answer is decoded in parts, each under its own decompression budget of
 * `maxDecompressedBatchBytes`. A part's cut keeps the rest of the answer acquired, as raw bytes;
 * once the part's handlers finished, the next part is decoded and handed over, until the answer is
 * done, all inside the same round. A part's decoded records are let go as soon as its handlers
 * finish, the last part of an answer included, so one budget is held at a time across answers too.
 * Nothing is released because of the budget, as in the Java client, which also decodes an answer
 * lazily and never releases for memory.
 *
 * Forget model: with `P` the session's previous model, `T` every partition listed in a request,
 * `W` the wanted set and `H` the partitions still holding undelivered work, a fetch forgets
 * `{p in P∪T | p not in W and p not in H}` and the answer applies `(P∪T) − forgotten`.
 */
class ShareFetchLoop {
  /**
   * @param {object} options Node-local dependencies and validated consumer options.
   * @param {ShareSession} options.session The node's session; owns the model, epoch and FIFO. The
   *   loop installs itself as its reset observer, so a session serves one loop.
   * @param {string} options.groupId Share group id.
   * @param {string} options.memberId Stable member id of this run.
   * @param {number} [options.maxWaitTimeInMs=500] Long-poll limit; zero is valid.
   * @param {number} options.minBytes Minimum bytes; zero is valid.
   * @param {number} options.maxBytes Positive maximum bytes.
   * @param {number} options.maxRecords Positive per-node record limit, also the batch size.
   * @param {'record_limit'|'batch_optimized'} options.acquireMode Acquisition mode.
   * @param {object} [options.broker] The node's Broker; required to transmit.
   * @param {object} [options.cluster] Topic names, leader hints and guarded metadata refresh.
   * @param {object} [options.membership] Share membership; judges a membership error (code 25).
   * @param {() => number} [options.now] Monotonic clock in milliseconds.
   * @param {object} [options.logger] Logger with `error`, `warn` and `debug`.
   * @param {() => Array<{topicId: string, partition: number, topic?: string}>} [options.wanted]
   *   The node's current wanted partitions, read inside the queue so a stale request reads nothing.
   * @param {(results: object[], cohort: Cohort) => void} [options.onResults] Compact ledger
   *   results, each once, with the acquisition they belong to.
   * @param {(move: {topic: string, topicId: string, partition: number, leaderId: number, reason: 'leader-moved'}) => void} [options.onMove]
   *   A partition now has another leader and the old node's acquisitions of it are retired. Told
   *   when the answer settles, before its handlers, once its hint is published; a move whose hint
   *   was missing or refused is told after the answer's metadata refresh.
   * @param {(error: Error) => void} [options.onFatal] A terminal failure the run supervisor owns.
   * @param {(oldOpen: symbol, reason: string, cause?: Error) => void} [options.onReset] Called once
   *   per session reset, after every old acquisition was invalidated.
   * @param {(cohorts: Cohort[]) => Promise<void>} [options.dispatch] Hands the acquisitions of one
   *   decoded part of an answer to the handlers; resolves when every delivery was handled, dropped
   *   or released.
   * @param {() => boolean} [options.admitting] Whether the run still starts handlers. Once it does
   *   not, an answer's undecoded remainder is released like unstarted records, never decoded.
   * @param {{membershipToken?: symbol, acquire?: Function}} [options.authority] The captured run
   *   authority: the issued membership token and the factory of acquisition tokens.
   * @param {object} [options.retry] Retry options whose backoff schedule paces errors.
   * @param {boolean} [options.checkCrcs] Passed to the record decoder when defined.
   * @param {number} [options.maxDecompressedBatchBytes] Passed to the record decoder when defined;
   *   also the budget of each decoded part of an answer.
   */
  constructor({
    session,
    groupId,
    memberId,
    maxWaitTimeInMs = 500,
    minBytes,
    maxBytes,
    maxRecords,
    acquireMode,
    broker,
    cluster,
    membership,
    now = () => performance.now(),
    logger = NOOP_LOGGER,
    wanted = () => [],
    onResults = () => {},
    onMove = () => {},
    onFatal = () => {},
    onReset = () => {},
    dispatch = async () => {},
    admitting = () => true,
    authority = {},
    retry,
    checkCrcs,
    maxDecompressedBatchBytes,
  }) {
    this.session = session
    this.operation = session.operation
    this.groupId = groupId
    this.memberId = memberId
    this.maxWaitTimeInMs = maxWaitTimeInMs
    this.minBytes = minBytes
    this.maxBytes = maxBytes
    this.maxRecords = maxRecords
    this.acquireMode = acquireMode
    this.broker = broker
    this.cluster = cluster
    this.membership = membership
    this.now = now
    this.logger = logger
    this.wanted = wanted
    this.onResults = onResults
    this.onMove = onMove
    this.onFatal = onFatal
    this.onReset = onReset
    this.dispatch = dispatch
    this.admitting = admitting
    this.authority = authority
    this.decode = { checkCrcs, maxDecompressedBatchBytes }
    /**
     * The undecoded rest of the answer being handed over; null between answers.
     * @type {AnswerRemainder|null}
     */
    this.remainder = null
    this.schedule = createRetry.backoff(retry)
    this.retryTime = null
    /**
     * Unusable ShareAcknowledge answers since the last successful one. Fetch answers, session
     * resets and lost connections leave it alone; a new loop starts at zero.
     */
    this.unusableAcknowledgements = 0
    this.cohorts = new Map()
    this.exchanges = new Set()
    this.renewals = new Set()
    this.collectingRenewal = null
    /** One-acquisition flushes queued but not started yet, by acquisition. */
    this.queuedFlushes = new Map()
    this.running = null
    this.finishing = false
    this.finishPromise = null
    this.disposed = false
    session.onReset = (oldOpen, reason, cause) => this.onSessionReset(oldOpen, reason, cause)
  }

  /**
   * Builds a positive-limit fetch. Every added or acknowledgement-only partition joins the forget
   * candidate union, so a revoked partition is forgotten in the very frame that carries its last
   * acknowledgement. The model changes only when the answer is applied.
   * @param {Array<{topicId: string, partition: number}>} wanted The node's wanted partitions.
   * @param {Array<{ledger: ShareAckLedger, ticket: object}>} prepared Terminal tickets prepared
   *   inside the queue, at most one per partition.
   * @param {Set<string>} holding Keys that still hold undelivered work after ticket preparation.
   * @returns {object} The ShareFetch fields: an opening request lists every wanted partition and
   *   carries no acknowledgements; an established one lists only new and acknowledged partitions.
   * @throws {KafkaJSNonRetriableError} For zero limits, acknowledgements on an opening request,
   *   renewal tickets, or a ticket group `ShareAckLedger.requestTopics` refuses.
   */
  buildFetch(wanted, prepared, holding) {
    if (this.maxBytes <= 0 || this.maxRecords <= 0)
      throw new KafkaJSNonRetriableError('Fetching limits must be positive')
    if (this.session.epoch === 0 && prepared.length)
      throw new KafkaJSNonRetriableError('An opening share fetch cannot carry acknowledgements')
    for (const { ticket } of prepared) {
      if (ticket.isRenewAck) throw new KafkaJSNonRetriableError('Renewal requires ShareAcknowledge')
      validateAcknowledgements(ticket.acknowledgementBatches, { isRenewAck: false })
    }
    const topics = new Map()
    const listed = new Map()
    const wantedKeys = new Set()
    const add = (topicId, partitionIndex, acknowledgementBatches) => {
      const key = keyOf(topicId, partitionIndex)
      if (!topics.has(topicId)) topics.set(topicId, { topicId, partitions: new Map() })
      const partitions = topics.get(topicId).partitions
      if (!partitions.has(partitionIndex))
        partitions.set(partitionIndex, { partitionIndex, acknowledgementBatches })
      else if (acknowledgementBatches.length)
        partitions.get(partitionIndex).acknowledgementBatches = acknowledgementBatches
      listed.set(key, { topicId, partition: partitionIndex })
    }
    for (const topic of ShareAckLedger.requestTopics(prepared)) {
      for (const partition of topic.partitions)
        add(topic.topicId, partition.partitionIndex, partition.acknowledgementBatches)
    }
    for (const row of wanted) {
      const key = keyOf(row.topicId, row.partition)
      wantedKeys.add(key)
      if (!this.session.model.has(key)) add(row.topicId, row.partition, [])
    }
    const candidates = new Map(this.session.model)
    for (const [key, row] of listed) candidates.set(key, row)
    const forgotten = new Map()
    for (const [key, row] of candidates) {
      if (wantedKeys.has(key) || holding.has(key)) continue
      if (!forgotten.has(row.topicId))
        forgotten.set(row.topicId, { topicId: row.topicId, partitions: [] })
      forgotten.get(row.topicId).partitions.push(row.partition)
    }
    const wireTopics = []
    for (const row of topics.values())
      wireTopics.push({ topicId: row.topicId, partitions: [...row.partitions.values()] })
    return {
      groupId: this.groupId,
      memberId: this.memberId,
      shareSessionEpoch: this.session.epoch,
      maxWaitMs: this.maxWaitTimeInMs,
      minBytes: this.minBytes,
      maxBytes: this.maxBytes,
      maxRecords: this.maxRecords,
      batchSize: this.maxRecords,
      shareAcquireMode: this.acquireMode === 'record_limit' ? 1 : 0,
      isRenewAck: false,
      topics: wireTopics,
      forgottenTopicsData: [...forgotten.values()],
    }
  }

  /**
   * Builds a flush, a renewal or an established final; never a zero-limit fetch.
   * @param {Array<{ledger: ShareAckLedger, ticket: object}>} prepared Single-kind tickets.
   * @param {boolean} [final=false] Use epoch -1, terminal tickets only.
   * @returns {object|null} The ShareAcknowledge fields (no limits, no forgotten list), or null for
   *   a final on an unopened session, which sends nothing.
   * @throws {KafkaJSNonRetriableError} For an acknowledgement on an unopened session or a renewing final.
   */
  buildAcknowledge(prepared, final = false) {
    if (this.session.epoch === 0) {
      if (final) return null
      throw new KafkaJSNonRetriableError('Share acknowledgements require an established session')
    }
    const isRenewAck = prepared.length > 0 && prepared[0].ticket.isRenewAck
    if (final && isRenewAck) throw new KafkaJSNonRetriableError('A final cannot renew records')
    const topics = ShareAckLedger.requestTopics(prepared)
    for (const topic of topics) {
      for (const partition of topic.partitions)
        validateAcknowledgements(partition.acknowledgementBatches, { isRenewAck })
    }
    return {
      groupId: this.groupId,
      memberId: this.memberId,
      shareSessionEpoch: final ? -1 : this.session.epoch,
      isRenewAck,
      topics,
    }
  }

  /**
   * Completes one request-and-handlers round; concurrent callers share it, which is what keeps
   * the loop from prefetching. A renewal may use the session queue while handlers run.
   * @param {(open: symbol) => Promise<object>} fetch Lazy exchange, entered through the session
   *   queue; resolves with `{reply, sentAt, answeredAt, empty, backoff, reset, closed, effects}`
   *   after the acknowledgements it carried were settled.
   * @param {(reply: Cohort[]) => Promise<void>} handlers Resolves after every delivered or dropped record.
   * @returns {Promise<object>} The exchange result, after the handlers, the answer's metadata
   *   effects and the owned pacing delay. The answer's leader hints were already published when it
   *   settled, before the handlers. A reset or final answer skips the handlers. When a data
   *   session reset or its socket was lost before or during handlers or awaited metadata, the old
   *   open's effects are discarded and the round still ends with its pacing delay, so the next round reopens.
   *   So does a fetch that a reset rejected while it waited behind a flush.
   * @throws {Error} The original request, handler or operation failure; a node whose operation was
   *   retired, or a closed or retired session, rejects with its original refusal.
   */
  round(fetch, handlers) {
    if (this.running) return this.running
    const token = this.session.token
    const task = async () => {
      let entered = false
      const enter = (open) => {
        entered = true
        return fetch(open)
      }
      const result = await this.session.enqueue(enter).catch((error) => {
        if (entered || !this.reopenable(token)) throw error
        // The acknowledgement still owns the queue and its own retry delay.
        return this.resultOf(undefined, this.now(), { reset: true, error })
      })
      try {
        if (!result.reset && !result.closed) {
          const refused = this.session.refusal(token)
          if (!refused) {
            await handlers(result.reply)
            const afterHandlers = this.session.refusal(token)
            if (!afterHandlers) {
              try {
                await this.runEffects(result, token)
              } catch (error) {
                if (!(error instanceof ShareSessionStaleError) || !this.reopenable(token))
                  throw error
              }
            } else if (!this.reopenable(token)) throw afterHandlers
          } else if (!this.reopenable(token)) throw refused
        }
      } finally {
        for (const row of result.reply) this.dropDecoded(row)
      }
      if (entered) await this.pace(result)
      return result
    }
    this.running = task().finally(() => {
      this.running = null
    })
    this.running.catch(() => {})
    return this.running
  }

  /**
   * Tells a recoverable end of a round's open from a terminal one. A reset replaced the open, or
   * only its data socket was lost, while the node operation and the session are intact: the next
   * exchange reopens or resets under backoff. Anything else (a retired operation, a closed or
   * retired session) is a terminal failure and is never recovered here.
   * @private
   * @param {symbol} open The open identity the round captured.
   * @returns {boolean} Whether the node can simply continue with a fresh round.
   */
  reopenable(open) {
    const { session } = this
    if (session.closed || session.operation.guard() !== null) return false
    return open !== session.token || session.connectionLost(open)
  }

  /**
   * Runs one fetching round for this node: the exchange, then the handlers via `dispatch`.
   * @returns {Promise<object>} The round result.
   * @throws {KafkaJSNonRetriableError} When the node is finishing or disposed.
   * @throws {Error} What `round` throws.
   */
  poll() {
    if (this.finishing) return Promise.reject(new KafkaJSNonRetriableError('Share node is closing'))
    return this.round(
      (open) => this.exchange({ apiKey: apiKeys.ShareFetch, kind: 'fetch' }, open),
      (cohorts) => this.dispatchCohorts(cohorts)
    )
  }

  /**
   * Reads pacing from the actual last pre-write time, not from request creation or decode time.
   * @param {number} sentAt Last transmission-guard monotonic time.
   * @param {number} answeredAt Monotonic arrival time of the answer.
   * @param {boolean} empty True only for no records, no gaps and no error work.
   * @returns {number} Delay before another fetching frame, at most 50 milliseconds.
   */
  emptyDelay(sentAt, answeredAt, empty) {
    return empty ? Math.max(0, EMPTY_ROUND_MS - (answeredAt - sentAt)) : 0
  }

  /**
   * @private
   * @param {number} minimum Floor for this error.
   * @returns {number} The next delay of the retry backoff schedule, at least `minimum`.
   */
  errorDelay(minimum) {
    this.retryTime =
      this.retryTime === null ? this.schedule.initial() : this.schedule.next(this.retryTime)
    return Math.max(minimum, this.retryTime)
  }

  /**
   * Waits the delay the round owes, on the node operation's own timer. The clock is read again
   * after each wait, so a timer that fires early never authorizes traffic.
   * @private
   * @param {object} result The exchange result.
   * @returns {Promise<void>}
   * @throws {Error} The operation's refusal if it retires meanwhile.
   */
  async pace(result) {
    if (!result.backoff) this.retryTime = null
    let delay = result.backoff
      ? this.errorDelay(result.minDelay)
      : this.emptyDelay(result.sentAt, result.answeredAt, result.empty)
    while (delay > 0) {
      await this.operation.sleep(delay)
      delay = result.backoff ? 0 : this.emptyDelay(result.sentAt, this.now(), result.empty)
    }
  }

  /**
   * Hands the acquisitions of one answer to the handlers, one decoded part after another, and
   * marks each current one ready. A part's decoded records are let go as soon as its handlers
   * finish, the last part of an answer included, so one budget of decoded records is retained at
   * a time, across answers too. The ledgers keep only offsets and counts for everything after.
   * @private
   * @param {Cohort[]} cohorts Acquisitions of the answer's first part.
   * @returns {Promise<void>} Resolves once the whole answer was handed over, released or dropped;
   *   a closing node leaves its remainder to its final or its disposal.
   * @throws {Error} The dispatch or decode failure, after the undecoded remainder was released;
   *   the acquisitions stay held, so nothing is forgotten early.
   */
  async dispatchCohorts(cohorts) {
    let part = cohorts
    try {
      while (!this.finishing) {
        if (part.length) {
          for (const row of part) row.dispatched = true
          await this.dispatch(part)
          for (const row of part) if (this.isLive(row)) row.pendingHandlers = false
          this.prune()
        }
        if (!this.remainder || this.finishing) return
        for (const row of part) this.dropDecoded(row)
        part = await this.decodePart()
      }
    } catch (error) {
      this.releaseRemainder()
      throw error
    } finally {
      for (const row of part) this.dropDecoded(row)
    }
  }

  /**
   * Lets go of the decoded records of an acquisition whose handlers finished or will never run.
   * Idempotent. Only offsets and delivery counts are needed afterwards, and the ledger holds both.
   * Never call it for a row a handler dispatch is still walking.
   * @private
   * @param {Cohort} row The acquisition.
   * @returns {void}
   */
  dropDecoded(row) {
    row.walk.deliver = emptyDelivery()
  }

  /**
   * Decodes the next part of the answer's remainder with a fresh budget, shared by its partitions
   * in answer order, and registers one acquisition per partition that decoded anything. The first
   * compressed batch of the part gets the whole budget, so every part makes progress, and a batch
   * above it halts with `decompressed-size`. A remainder whose lock lapsed is dropped without any
   * acknowledgement, since the broker already took the records back; one the run no longer
   * handles, or a partition no longer wanted, is released instead of decoded.
   * @private
   * @returns {Promise<Cohort[]>} The part's acquisitions, empty when nothing is left to hand over
   *   or a reset or close took the remainder over meanwhile. A partition retired while the part
   *   decodes ends the remainder, and the acquisitions already registered still come back to be
   *   handed over.
   * @throws {Error} A decode or walk failure, after the acquisitions the part registered were
   *   released.
   */
  async decodePart() {
    const remainder = this.remainder
    if (this.now() >= remainder.deadline) {
      this.dropLapsed()
      return []
    }
    if (!this.admitting()) {
      this.releaseRemainder()
      return []
    }
    const wanted = new Set(this.wanted().map((row) => keyOf(row.topicId, row.partition)))
    for (const [key, tail] of remainder.tails) {
      if (wanted.has(key)) continue
      remainder.tails.delete(key)
      this.releaseTail(remainder, tail)
    }
    const { checkCrcs, maxDecompressedBatchBytes } = this.decode
    const options = {
      checkCrcs,
      maxDecompressedBatchBytes,
      expansion: new ExpansionBudget(maxDecompressedBatchBytes),
      keepRest: true,
    }
    const part = []
    try {
      for (const tail of [...remainder.tails.values()]) {
        const block = await decodeRecordsBlock(tail.rest, options)
        if (this.finishing) return []
        if (this.remainder !== remainder) return part.filter((row) => this.isLive(row))
        if (!remainder.tails.has(tail.key)) continue
        const walk = ShareRecordWalk.walk(
          {
            acquiredRecords: tail.ranges,
            messages: block.messages,
            corruption: block.corruption,
            deferred: block.deferred,
            nextBatchOffset: block.nextBatchOffset,
          },
          this.logger
        )
        if (walk.undecoded?.length) {
          tail.ranges = walk.undecoded
          tail.rest = block.rest
        } else remainder.tails.delete(tail.key)
        if (walk.deliver.records.length || walk.gaps.length || walk.release.length)
          part.push(this.register(tail, remainder, walk))
      }
    } catch (error) {
      for (const row of part) {
        if (this.isLive(row)) this.releaseUndelivered(row)
        this.dropDecoded(row)
      }
      throw error
    }
    if (!remainder.tails.size) this.remainder = null
    return part
  }

  /**
   * Forgets an answer's remainder whose acquisition lock lapsed before it was decoded: the broker
   * already made those records available again and delivers them later. Logs one warning.
   * @private
   * @returns {void}
   */
  dropLapsed() {
    const { tails } = this.remainder
    this.remainder = null
    this.logger.warn('Share fetch records lost their acquisition lock before they were decoded', {
      partitions: [...tails.values()].map(({ topic, partition, ranges }) => ({
        topic,
        partition,
        firstOffset: ranges[0].firstOffset,
        lastOffset: ranges[ranges.length - 1].lastOffset,
      })),
    })
  }

  /**
   * Releases the answer's undecoded remainder like unstarted records: each tail becomes an
   * acquisition of decided `release` ranges that the next request, or the final, carries.
   * @private
   * @returns {void}
   */
  releaseRemainder() {
    const { remainder } = this
    if (!remainder) return
    this.remainder = null
    for (const tail of remainder.tails.values()) this.releaseTail(remainder, tail)
  }

  /**
   * @private
   * @param {AnswerRemainder} remainder The answer the tail belongs to.
   * @param {UndecodedTail} tail An undecoded tail.
   * @returns {void} Registers its offsets as one acquisition of `release` ranges.
   */
  releaseTail(remainder, tail) {
    this.register(tail, remainder, {
      deliver: emptyDelivery(),
      gaps: [],
      release: tail.ranges,
      reject: [],
    })
  }

  /**
   * One request, entered through the session queue; it never enqueues itself. Reads the wanted
   * set and the acquisitions here, so a stale queued request prepares no ticket, then acquires the
   * connection under the original guard, builds, sends once and applies the answer once.
   * @param {object} options What to send.
   * @param {78|79} options.apiKey ShareFetch or ShareAcknowledge.
   * @param {'fetch'|'flush'|'renew'|'final'} options.kind Request purpose.
   * @param {Array<{topicId: string, partition: number}>} [options.wanted] Overrides the wanted provider.
   * @param {Cohort[]} [options.cohorts] Restricts a flush to these acquisitions.
   * @param {Array<{cohort: Cohort, offsets: string[], reserved?: WeakSet<object>}>} [options.renew] Held offsets to renew.
   * @param {symbol} open The open identity captured when the request was queued.
   * @returns {Promise<object>} `{reply, sentAt, answeredAt, empty, backoff, minDelay, reset, closed,
   *   results, lockDuration, effects, error}`. A transport failure or a reset answer resolves with
   *   `reset` and a backoff; a retired open or binding discards its answer and follows that same
   *   recovery path without resetting a newer open.
   * @throws {Error} The refusal of a retired node or closed session, or a terminal failure.
   */
  async exchange(options, open) {
    const { apiKey, kind } = options
    const session = this.session
    if (kind === 'fetch' && this.finishing)
      throw new KafkaJSNonRetriableError('Share node is closing')
    const refused = session.refusal(open)
    if (refused) return this.failExchange(this.newExchange(options, open), refused)
    if (apiKey === apiKeys.ShareAcknowledge && session.epoch === 0) {
      if (kind === 'final') return this.idleResult()
      throw new KafkaJSNonRetriableError('Share acknowledgements require an established session')
    }
    const exchange = this.newExchange(options, open)
    this.exchanges.add(exchange)
    try {
      if (!session.binding) await this.establish(exchange)
      exchange.binding = session.binding
      this.build(exchange, options)
    } catch (error) {
      return this.failExchange(exchange, error)
    }
    if (!exchange.fields) {
      this.exchanges.delete(exchange)
      return this.idleResult()
    }
    let response
    try {
      response = await this.operation.wait(() => this.send(exchange))
    } catch (error) {
      return this.failExchange(exchange, error)
    }
    try {
      return this.complete(exchange, response)
    } catch (error) {
      if (!(error instanceof ShareSessionStaleError)) throw error
      return this.failExchange(exchange, error)
    }
  }

  /**
   * @private
   * @param {{apiKey: 78|79, kind: string}} options Request options.
   * @param {symbol} open Captured open identity.
   * @returns {Exchange} A request record with its original-authority guard.
   */
  newExchange({ apiKey, kind }, open) {
    const exchange = {
      open,
      apiKey,
      kind,
      prepared: [],
      descriptor: null,
      fields: null,
      sentAt: undefined,
      write: null,
      refused: null,
      stale: false,
      binding: null,
    }
    exchange.guard = (frameLength) => {
      const refused = this.session.refusal(open)
      if (refused) {
        exchange.refused = refused
        return refused
      }
      if (frameLength !== undefined) {
        exchange.sentAt = this.now()
        if (exchange.kind === 'fetch' && exchange.descriptor.epoch === 0)
          this.session.trackOpen(exchange.binding)
      }
      return null
    }
    return exchange
  }

  /**
   * @private
   * @returns {object} A result for a request that sent nothing; it still paces like an empty round.
   */
  idleResult() {
    const at = this.now()
    return this.resultOf(undefined, at, { empty: true })
  }

  /**
   * @private
   * @param {Exchange|undefined} exchange The request, when one was sent.
   * @param {number} answeredAt Monotonic time of the answer.
   * @param {object} [extra] Fields that override the defaults.
   * @returns {object} The exchange result with every field present.
   */
  resultOf(exchange, answeredAt, extra = {}) {
    return {
      reply: [],
      sentAt: exchange ? exchange.sentAt : answeredAt,
      answeredAt,
      empty: false,
      backoff: false,
      minDelay: ERROR_DELAY_MS,
      reset: false,
      closed: false,
      results: [],
      lockDuration: undefined,
      effects: [],
      error: undefined,
      ...extra,
    }
  }

  /**
   * Opens the data connection for an unbound session under the original guard, rechecking the
   * original pool and authority after every await, then binds only the originating open to the
   * selected socket and its generation. Only the data socket is set up, with ApiVersions on
   * itself, and it is acquired without dialling, so the session never binds a socket that did not
   * negotiate. An established session never comes here, so it cannot silently reconnect and keep
   * its epoch.
   * @private
   * @param {Exchange} exchange The request.
   * @returns {Promise<void>}
   * @throws {KafkaJSShareGroupsNotSupportedError} When the broker cannot run the share APIs.
   * @throws {KafkaJSConnectionClosedError} (retriable) When the data socket closed after its setup.
   * @throws {Error} The original refusal, or a connection failure.
   */
  async establish(exchange) {
    const { broker, operation } = this
    const { open, apiKey, guard } = exchange
    const pool = broker.connectionPool
    const recheck = () => {
      const refused = guard() || (broker.connectionPool !== pool && this.replaced(pool))
      if (refused) throw refused
    }
    if (!broker.isConnected({ apiKey })) {
      await operation.wait(() => broker.connect({ guard, apiKey }))
      recheck()
    }
    this.assertCapable(broker)
    const connection = await operation.wait(() =>
      pool.getConnectionByRequest({ request: { apiKey } }, { dial: false })
    )
    recheck()
    if (!broker.isConnected({ apiKey }))
      throw new KafkaJSConnectionClosedError('The share data connection closed after its setup', {
        host: pool.host,
        port: pool.port,
      })
    this.session.bind(open, { broker, pool, connection, generation: pool.generationFor(apiKey) })
  }

  /**
   * @private
   * @param {object} pool The pool the request started on.
   * @returns {ShareSessionStaleError} A refusal for a pool replaced while connecting.
   */
  replaced(pool) {
    return new ShareSessionStaleError(`Broker pool of ${pool.brokerAddress} was replaced`)
  }

  /**
   * @private
   * @param {object} broker The connected broker.
   * @returns {void}
   * @throws {KafkaJSShareGroupsNotSupportedError} When an API range or the finalized feature refuses.
   */
  assertCapable(broker) {
    const verdict = shareCapability({
      versions: rangesFor(broker, DATA_APIS),
      finalizedFeatures: broker.finalizedFeatures,
      finalizedFeaturesEpoch: broker.finalizedFeaturesEpoch,
      implemented: IMPLEMENTED,
      required: DATA_APIS,
    })
    if (!verdict.ok) throw capabilityRefusal(verdict)
  }

  /**
   * Prepares the tickets and builds the frame inside the queue. A failure settles every ticket
   * already prepared as not sent before it propagates. Leaves `exchange.fields` null when there is
   * nothing to send.
   * @private
   * @param {Exchange} exchange The request.
   * @param {object} options Request options, see {@link ShareFetchLoop#exchange}.
   * @returns {void}
   * @throws {Error} The builder or ticket failure.
   */
  build(exchange, options) {
    const { apiKey, kind, prepared } = exchange
    const { session } = this
    try {
      let fields = null
      if (kind === 'fetch') {
        const source = options.wanted ?? this.wanted
        const rows = typeof source === 'function' ? source() : source
        if (session.epoch !== 0) prepared.push(...this.prepareTerminal())
        fields = this.buildFetch(rows, prepared, this.holding())
        const nothing = !rows.length && !prepared.length && !fields.forgottenTopicsData.length
        if (nothing) fields = null
      } else {
        if (kind === 'final') this.releaseUndelivered()
        if (kind === 'renew') prepared.push(...this.prepareRenewals(options.renew))
        else prepared.push(...this.prepareTerminal(options.cohorts))
        if (prepared.length || kind === 'final')
          fields = this.buildAcknowledge(prepared, kind === 'final')
      }
      if (!fields) return
      exchange.fields = fields
      exchange.descriptor = Object.freeze({
        token: exchange.open,
        apiKey,
        epoch: fields.shareSessionEpoch,
        topics: fields.topics,
        forgottenTopicsData: fields.forgottenTopicsData,
      })
    } catch (error) {
      this.settleAll(prepared, 'not-sent', error)
      prepared.length = 0
      throw error
    }
  }

  /**
   * Prepares the terminal tickets of at most one acquisition per partition, the oldest that has
   * decisions: one ticket from each of its decoded parts that has any, in offset order. A
   * stale-token preparation settles through `onResults` and sends nothing.
   * @private
   * @param {Cohort[]} [only] Restricts preparation to these acquisitions.
   * @returns {Array<{ledger: ShareAckLedger, ticket: object, row: Cohort}>} Prepared tickets.
   */
  prepareTerminal(only) {
    const allowed = only ? new Set(only) : null
    const prepared = []
    for (const rows of this.cohorts.values()) {
      let token = null
      for (const row of rows) {
        if (allowed && !allowed.has(row)) continue
        if (token !== null && row.token !== token) break
        const { ticket, results } = row.ledger.prepare({ token: row.token })
        this.emit(results, row)
        if (ticket) {
          prepared.push({ ledger: row.ledger, ticket, row })
          token = row.token
        }
      }
    }
    return prepared
  }

  /**
   * Prepares selected renewals and records ticket ownership for the active FIFO caller.
   * @private
   * @param {Array<{cohort: Cohort, offsets: string[], reserved?: WeakSet<object>}>} [renew] Held offsets per acquisition.
   * @returns {Array<{ledger: ShareAckLedger, ticket: object, row: Cohort}>} Prepared renewal tickets.
   * @throws {KafkaJSNonRetriableError} For an acquisition this node no longer holds, or what the
   *   ledger refuses (a renewal already pending, a non-held offset).
   */
  prepareRenewals(renew = []) {
    const prepared = []
    try {
      for (const { cohort, offsets, reserved } of renew) {
        if (!this.isLive(cohort))
          throw new KafkaJSNonRetriableError('Renewal targets a retired acquisition')
        const { ticket, results } = cohort.ledger.prepare({
          token: cohort.token,
          renewOffsets: offsets,
          reserved,
        })
        this.emit(results, cohort)
        if (ticket) {
          prepared.push({ ledger: cohort.ledger, ticket, row: cohort })
          this.collectingRenewal?.prepared.add(cohort)
        }
      }
    } catch (error) {
      this.settleAll(prepared, 'not-sent', error)
      throw error
    }
    return prepared
  }

  /**
   * @private
   * @returns {Set<string>} Keys of partitions with an acquisition that still holds undelivered
   *   work. Never derived from `ledger.size`, which counts decided and sent entries too.
   */
  holding() {
    const keys = new Set()
    for (const [key, rows] of this.cohorts)
      if (rows.some((row) => row.pendingHandlers)) keys.add(key)
    return keys
  }

  /**
   * @private
   * @param {Cohort} row An acquisition.
   * @returns {boolean} Whether this node still retains it.
   */
  isLive(row) {
    return this.cohorts.get(keyOf(row.topicId, row.partition))?.includes(row) === true
  }

  /**
   * Sends only through the Broker's guarded share methods, inside the node operation's scope, so
   * the network request queue registers its cancellation there: retiring the node removes a
   * request that is still queued (throttled or behind the in-flight limit) with its timer. The
   * guard returns the original refusal and, when it sees a frame length, records the transmission
   * time; it never supplies current tokens or changes the epoch or the model. A ShareFetch also
   * captures, at its physical write, what its answer's leader hints are judged against.
   * @private
   * @param {Exchange} exchange The request.
   * @returns {Promise<object>} The decoded answer.
   */
  send(exchange) {
    const { guard, fields } = exchange
    return withConsumerOperation(this.operation, () => {
      if (exchange.apiKey === apiKeys.ShareAcknowledge)
        return this.broker.shareAcknowledge(fields, { guard })
      const { checkCrcs, maxDecompressedBatchBytes } = this.decode
      return this.broker.shareFetch(
        {
          ...fields,
          ...(checkCrcs !== undefined && { checkCrcs }),
          ...(maxDecompressedBatchBytes !== undefined && { maxDecompressedBatchBytes }),
        },
        {
          guard,
          onWrite: () => {
            exchange.write = this.cluster.hintWrite()
          },
        }
      )
    })
  }

  /**
   * Classifies a request that threw. A typed open or binding refusal is recoverable while the
   * node and session remain usable: reset only the originating open, never its replacement.
   * A request the guard saw written, or whose bound socket was lost, is an unknown outcome: the
   * session resets and its acquisitions settle session-lost, never accepted or resent. A request
   * that never reached the wire settles its tickets not sent. Finals never reopen.
   * A written fetch that failed on anything but a lost connection got an answer this client cannot
   * use: its codec is missing, its frame is above `maxResponseSize`, its fields do not decode.
   * Asking again gets the same records with a higher delivery count, until the broker archives
   * them unseen, so that error is terminal and does not restart the client by default.
   * A ShareAcknowledge that got such an answer closes its data socket, because the broker keeps the
   * old session's locks while that socket is open, and resets like a lost connection. The
   * `MAX_UNUSABLE_ACKNOWLEDGEMENTS`th in a row is terminal in the same way as a fetch, and
   * `onFatal` is told, since nobody awaits a flush. The closed socket leaves the run's open
   * bindings, so a close that follows does not close it again.
   * @private
   * @param {Exchange} exchange The request.
   * @param {Error} error What building, transport or answer authorization threw.
   * @returns {object} A paced result for a retired open, transport loss or retriable pre-write failure.
   * @throws {Error} For node retirement, a closed session, an unusable fetch answer, too many
   *   unusable acknowledgement answers in a row or any other non-retriable failure.
   */
  failExchange(exchange, error) {
    this.exchanges.delete(exchange)
    const { session } = this
    if (session.operation.guard() || session.closed) throw error
    if (exchange.kind !== 'final' && error instanceof ShareSessionStaleError) {
      if (session.token === exchange.open) return this.loseConnection(exchange, error)
      return this.resultOf(exchange, this.now(), { reset: true, backoff: true, error })
    }
    if (exchange.stale || session.token !== exchange.open) throw error
    const written = exchange.sentAt !== undefined
    const unusable = written && !isConnectionLoss(error)
    const acknowledging = exchange.apiKey === apiKeys.ShareAcknowledge
    if (unusable && acknowledging && !ShareSession.bindingLost(exchange.binding)) {
      const { connection } = exchange.binding
      session.openBindings.delete(connection)
      this.closeSocket(connection)
    }
    if (exchange.kind === 'final') {
      this.settleAll(exchange.prepared, written ? 'session-lost' : 'not-sent', error)
      return this.resultOf(exchange, this.now(), { closed: true, error })
    }
    if (unusable && acknowledging) this.unusableAcknowledgements += 1
    if (
      unusable &&
      (!acknowledging || this.unusableAcknowledgements >= MAX_UNUSABLE_ACKNOWLEDGEMENTS)
    ) {
      this.settleAll(exchange.prepared, 'session-lost', error)
      this.unusableAnswer = error
      if (acknowledging) this.notify(this.onFatal, error)
      throw error
    }
    if (written || session.connectionLost(exchange.open))
      return this.loseConnection(exchange, error)
    this.settleAll(exchange.prepared, 'not-sent', error)
    if (error !== exchange.refused && error.retriable === true) {
      this.logger.warn('Share request failed before it was written', { error: error.message })
      return this.resultOf(exchange, this.now(), { backoff: true, error })
    }
    throw error
  }

  /**
   * @private
   * @param {Exchange|undefined} exchange The request that found the loss, if any.
   * @param {Error} error The transport failure or the binding refusal.
   * @returns {object} A reset result; the session's reset callback already settled every
   *   acquisition session-lost.
   */
  loseConnection(exchange, error) {
    const policy = transportAction(error)
    this.logger.warn('Share session lost its connection', { error: error.message })
    this.session.reset(policy.reason, error)
    return this.resultOf(exchange, this.now(), { reset: true, backoff: true, error })
  }

  /**
   * Applies an answer once, in this order: the session (epoch, model, reset policy), then the
   * acknowledgements the request carried, then the records of a fetch. A stale answer throws
   * before any of it, so an old answer cannot touch a replacement.
   * @private
   * @param {Exchange} exchange The request.
   * @param {object} response The decoded answer.
   * @returns {object} The exchange result.
   * @throws {Error} The refusal of a stale answer, or a terminal failure after its settlement.
   */
  complete(exchange, response) {
    const answeredAt = this.now()
    if (!this.exchanges.delete(exchange) || exchange.stale)
      throw (
        this.session.refusal(exchange.open) ||
        new KafkaJSNonRetriableError('Share exchange is no longer current')
      )
    const policy = this.session.apply(
      exchange.descriptor,
      response,
      this.broker.versionsFor(exchange.descriptor.apiKey)
    )
    const result = this.resultOf(exchange, answeredAt)
    if (policy.action === 'reset') {
      this.logger.warn('Share session was reset by the broker', { error: policy.error.message })
      return {
        ...result,
        reset: true,
        backoff: policy.backoff,
        minDelay: response.errorCode === 133 ? SESSION_LIMIT_DELAY_MS : ERROR_DELAY_MS,
        error: policy.error,
      }
    }
    if (policy.action === 'closed') return this.completeFinal(exchange, response, policy, result)
    if (policy.action === 'ok') return this.completeOk(exchange, response, result)
    this.settleAll(exchange.prepared, 'rejected-by-broker', policy.error)
    result.error = policy.error
    if (policy.action === 'fatal') {
      this.notify(this.onFatal, policy.error)
      throw policy.error
    }
    if (policy.action === 'fence') this.fence(policy.error)
    else this.logger.error('Share request failed', { error: policy.error.message })
    result.backoff = true
    return result
  }

  /**
   * @private
   * @param {Exchange} exchange The request.
   * @param {object} response A successful top-level answer.
   * @param {object} result The result being built.
   * @returns {object} The result with settled acknowledgements and adopted acquisitions.
   * @throws {Error} A fatal partition failure, after every sibling acquisition was registered.
   */
  completeOk(exchange, response, result) {
    const settled = this.settlePrepared(exchange, response)
    result.results = settled
    const lock = response.acquisitionLockTimeoutMs
    result.lockDuration = lock > 0 ? lock : undefined
    if (exchange.apiKey === apiKeys.ShareFetch) this.applyPartitions(exchange, response, result)
    else {
      this.unusableAcknowledgements = 0
      result.empty = settled.every((outcome) => !outcome.error)
    }
    return result
  }

  /**
   * Ends the node on a final's answer: the original tickets receive only their outcome, and the
   * session stays closed with no reset, replacement open or backoff.
   * @private
   * @param {Exchange} exchange The final request.
   * @param {object} response The decoded answer.
   * @param {{error: Error|null}} policy The closed policy.
   * @param {object} result The result being built.
   * @returns {object} The terminal result.
   */
  completeFinal(exchange, response, policy, result) {
    result.closed = true
    if (policy.error === null) {
      result.results = this.settlePrepared(exchange, response)
      return result
    }
    const { errorCode } = response
    const lost = errorCode === 122 || errorCode === 123
    this.settleAll(exchange.prepared, lost ? 'session-lost' : 'rejected-by-broker', policy.error)
    result.error = policy.error
    if (!exchange.captured) this.deliverVerdict(errorCode)
    return result
  }

  /**
   * Hands a final's membership or fatal verdict to its owners; a failed final changes nothing else.
   * @private
   * @param {number} errorCode The final's top-level code.
   * @returns {void}
   */
  deliverVerdict(errorCode) {
    const verdict = sessionAction(
      apiKeys.ShareAcknowledge,
      errorCode,
      this.broker.versionsFor(apiKeys.ShareAcknowledge)
    )
    if (verdict.action === 'fence') this.fence(verdict.error)
    else if (verdict.action === 'fatal') this.notify(this.onFatal, verdict.error)
  }

  /**
   * Passes a membership error to the share membership under the token issued to this node.
   * @private
   * @param {Error} error The original protocol error.
   * @returns {void}
   */
  fence(error) {
    if (this.membership) this.membership.onMembershipError(error, this.authority.membershipToken)
  }

  /**
   * Settles every prepared ticket against its own partition of the answer, whether or not the
   * partition was forgotten meanwhile: ShareFetch reads `acknowledgeErrorCode`, ShareAcknowledge
   * `errorCode`, and a partition the answer omitted or repeated fails its ticket as invalid.
   * A consumed ticket is never rebuilt or resent.
   * @param {Exchange} exchange The request that carried the tickets.
   * @param {object} response The decoded answer.
   * @returns {object[]} Every compact result, also emitted once to `onResults`.
   */
  settlePrepared(exchange, response) {
    if (!exchange.prepared.length) return []
    const byKey = this.indexResponse(response)
    const fetching = exchange.apiKey === apiKeys.ShareFetch
    const all = []
    for (const { ledger, ticket, row } of exchange.prepared) {
      const entry = byKey.get(keyOf(row.topicId, row.partition))
      let outcome
      if (entry === undefined || entry === DUPLICATE) {
        const cause =
          entry === DUPLICATE
            ? new KafkaJSNonRetriableError('Acknowledgement response repeated a partition')
            : undefined
        outcome = { present: false, cause }
      } else {
        outcome = acknowledgementAction(fetching ? entry.acknowledgeErrorCode : entry.errorCode)
        const lock = response.acquisitionLockTimeoutMs
        if (outcome.result === 'ok' && ticket.isRenewAck)
          outcome = {
            ...outcome,
            sentAt: exchange.sentAt,
            lockDuration: lock > 0 ? lock : undefined,
          }
      }
      const results = ledger.settle(ticket, { token: row.token, ...outcome })
      this.emit(results, row)
      for (const result of results) all.push(result)
    }
    this.prune()
    return all
  }

  /**
   * @private
   * @param {object} response The decoded answer.
   * @returns {Map<string, object|symbol>} Partitions by topic id and index; a repeated identity
   *   maps to a marker, so the last row cannot hide the failure.
   */
  indexResponse(response) {
    const byKey = new Map()
    for (const topic of response.responses || []) {
      for (const partition of topic.partitions || []) {
        const key = keyOf(topic.topicId, partition.partitionIndex)
        byKey.set(key, byKey.has(key) ? DUPLICATE : partition)
      }
    }
    return byKey
  }

  /**
   * Applies the partitions of a successful fetch answer, in two steps. First, synchronously: every
   * successful partition becomes an acquisition (walked once, one ledger), a leader move retires
   * the old node's acquisitions of that partition, and a fatal failure is only recorded. Then the
   * answer's leader hints are published as one commit, before any handler runs, and the awaited
   * metadata work is returned as `result.effects` for the round to run after the handlers, so a
   * slow refresh never delays a sibling's handlers or holds the queue.
   * @param {Exchange} exchange The fetch request.
   * @param {object} response The decoded answer.
   * A partition the decompression budget cut leaves its undecoded tail in `this.remainder`, which
   * the round decodes part by part after the first part's handlers.
   * @param {object} result The result being built; receives `reply`, `effects`, `empty`, `backoff`.
   * @returns {void}
   * @throws {Error} A fatal partition failure, after the siblings were registered and the
   *   undelivered ones, with any undecoded tail, released; `onFatal` is told first.
   */
  applyPartitions(exchange, response, result) {
    const byKey = this.indexResponse(response)
    const lockDuration = response.acquisitionLockTimeoutMs
    const open = exchange.open
    const tails = new Map()
    let fatal = null
    let work = result.results.some((outcome) => outcome.error)
    for (const topic of response.responses || []) {
      for (const partition of topic.partitions || []) {
        const index = partition.partitionIndex
        if (byKey.get(keyOf(topic.topicId, index)) !== partition) {
          this.logger.error('Share fetch answer repeated a partition', { partition: index })
          work = true
          continue
        }
        const { action, error } = fetchAction(partition.errorCode)
        if (action === 'ok') {
          const acquired =
            (partition.acquiredRecords?.length ?? 0) + (partition.messages?.length ?? 0)
          if (acquired > 0 || partition.corruption) {
            work = true
            result.reply.push(this.adopt(exchange, topic.topicId, partition, lockDuration, tails))
          }
          if (partition.acknowledgeErrorCode) work = true
          continue
        }
        work = true
        result.backoff = true
        if (action === 'fatal') fatal = fatal || error
        else if (action === 'move') this.planMove(result, topic.topicId, partition, error)
        else if (action === 'refresh') this.planRefresh(result, open, topic.topicId, index, error)
        else
          this.logger.error('Share fetch partition failed', {
            partition: index,
            error: error.message,
          })
      }
    }
    if (this.acquireMode === 'record_limit') {
      // Reserve every still-acquired offset before handing even the first part to handlers.
      // Already decoded gaps and control records do not count as deliveries.
      let remaining = this.maxRecords
      for (const row of result.reply) remaining -= row.walk.deliver.records.length
      if (tails.size) {
        remaining = BigInt(remaining)
        for (const tail of tails.values()) {
          for (const range of tail.ranges)
            remaining -= BigInt(range.lastOffset) - BigInt(range.firstOffset) + 1n
        }
      }
      if (remaining < 0)
        fatal = fatal || new KafkaJSNonRetriableError('Share fetch exceeded maxRecords')
    }
    if (tails.size)
      this.remainder = {
        sentAt: exchange.sentAt,
        lockDuration,
        deadline: lockDeadline(exchange.sentAt, lockDuration),
        tails,
      }
    result.empty = !work
    if (fatal) {
      for (const row of result.reply) this.releaseUndelivered(row)
      this.releaseRemainder()
      result.reply = []
      this.notify(this.onFatal, fatal)
      throw fatal
    }
    if (result.moves) this.relocate(result, exchange, response.nodeEndpoints)
  }

  /**
   * Walks one partition's answer exactly once and registers its acquisition: one ledger, built
   * from the answer's own walk and the pre-write time, with no per-record copy. A block the
   * decompression budget cut adds its undecoded tail to `tails`, with a copy of its raw bytes, so
   * the answer's frame is not retained for it.
   * @private
   * @param {Exchange} exchange The fetch request.
   * @param {string} topicId Topic UUID.
   * @param {object} partition The decoded partition.
   * @param {number} lockDuration The answer's acquisition lock timeout.
   * @param {Map<string, UndecodedTail>} tails The answer's undecoded tails, filled here.
   * @returns {Cohort} The registered acquisition.
   * @throws {KafkaJSNonRetriableError} For a malformed acquisition or lock.
   */
  adopt(exchange, topicId, partition, lockDuration, tails) {
    const index = partition.partitionIndex
    const topic = this.cluster?.topicName(topicId) ?? topicId
    const walk = ShareRecordWalk.walk(
      {
        acquiredRecords: partition.acquiredRecords ?? [],
        messages: partition.messages ?? [],
        corruption: partition.corruption,
        deferred: partition.deferred,
        nextBatchOffset: partition.nextBatchOffset,
      },
      this.logger
    )
    const token = this.authority.acquire
      ? this.authority.acquire({
          topic,
          topicId,
          partition: index,
          open: exchange.open,
          generation: this.session.binding?.generation,
        })
      : Symbol('share-acquisition')
    const identity = { topic, topicId, partition: index, token }
    const row = this.register(identity, { sentAt: exchange.sentAt, lockDuration }, walk)
    if (walk.undecoded?.length) {
      const key = keyOf(topicId, index)
      tails.set(key, {
        key,
        ...identity,
        ranges: walk.undecoded,
        rest: Buffer.from(partition.rest),
      })
      this.logger.debug('Share fetch answer reached its decompression budget', {
        topic,
        partition: index,
        firstOffset: walk.undecoded[0].firstOffset,
      })
    }
    return row
  }

  /**
   * Registers one acquisition of a partition: its ledger and the row this node retains for it.
   * @private
   * @param {{topic: string, topicId: string, partition: number, token: object|symbol}} identity
   *   The acquisition's partition and token.
   * @param {{sentAt: number, lockDuration: number}} lock The fetch's pre-write time and lock.
   * @param {object} walk The classified walk of the records the acquisition covers.
   * @returns {Cohort} The registered acquisition.
   * @throws {KafkaJSNonRetriableError} For a malformed lock or overlapping classifications.
   */
  register({ topic, topicId, partition, token }, { sentAt, lockDuration }, walk) {
    const ledger = new ShareAckLedger({
      topic,
      topicId,
      partition,
      token,
      sentAt,
      lockDuration,
      walk,
    })
    const row = {
      topic,
      topicId,
      partition,
      token,
      ledger,
      walk,
      pendingHandlers: walk.deliver.records.length > 0,
      dispatched: false,
    }
    const key = keyOf(topicId, partition)
    if (!this.cohorts.has(key)) this.cohorts.set(key, [])
    this.cohorts.get(key).push(row)
    return row
  }

  /**
   * A leader move: the old node's acquisitions of the partition are retired now, and the move is
   * collected for the answer's one relocation once every partition was applied.
   * @private
   * @param {object} result The result being built.
   * @param {string} topicId Topic UUID.
   * @param {object} partition The decoded partition with its `currentLeader`.
   * @param {Error} [cause] Original fetch failure retained by retired acquisitions.
   * @returns {void}
   */
  planMove(result, topicId, partition, cause) {
    const index = partition.partitionIndex
    this.retireKey(keyOf(topicId, index), 'session-lost', cause)
    ;(result.moves ??= []).push({ topicId, index, leader: partition.currentLeader })
  }

  /**
   * @private
   * @param {object} result The result being built.
   * @param {symbol} open The request's open identity.
   * @param {string} topicId Topic UUID the answer named.
   * @param {number} index Partition index.
   * @param {Error} [cause] Original fetch failure retained if metadata retires the topic.
   * @returns {void}
   */
  planRefresh(result, open, topicId, index, cause) {
    const fence = this.fenceFor(result, open)
    result.effects.push(() => this.refreshTopic(fence, topicId, cause))
  }

  /**
   * @private
   * @param {object} result The result being built.
   * @param {symbol} open The request's open identity.
   * @returns {OpenFence} The one fence every metadata effect of this answer carries.
   */
  fenceFor(result, open) {
    result.fence ??= new OpenFence(this.session, open)
    return result.fence
  }

  /**
   * Publishes the leader hints of one answer's moves as one commit (KIP-951) when the answer
   * settles, before its handlers, so a handler already sees the new leaders, and reports each move
   * whose partition now routes to its hinted leader. When a move carried no usable hint or a hint
   * was refused, one metadata refresh is left as the answer's effect, and the moves not yet
   * reported are reported after it. The hints are judged against the attempt that carried the
   * request: each topic id the answer named, which a topic recreated since no longer has, and the
   * lifecycle and broker table at the write (see `Cluster#publishLeaderHints`). The fence of the
   * original open guards the publication and the refresh, so a reset installs nothing.
   * @private
   * @param {object} result The result being built; its `moves` are the answer's moves.
   * @param {Exchange} exchange The request, for its open identity and its write.
   * @param {object[]|undefined} nodeEndpoints The answer's endpoints.
   * @returns {void}
   */
  relocate(result, exchange, nodeEndpoints) {
    const { cluster } = this
    const fence = this.fenceFor(result, exchange.open)
    if (fence.closed) return
    const { moves } = result
    const hints = []
    const topicIds = new Map()
    let refresh = false
    for (const move of moves) {
      move.topic = cluster.topicName(move.topicId)
      const { topic, topicId, index, leader } = move
      move.hinted = topic !== undefined && leader != null && leader.leaderId >= 0
      if (!move.hinted) refresh = true
      else {
        const { leaderId, leaderEpoch } = leader
        hints.push({ topic, partition: index, leaderId, leaderEpoch })
        topicIds.set(topic, topicId)
      }
    }
    let moved = 0
    if (hints.length) {
      try {
        moved = cluster.publishLeaderHints(
          { hints, nodeEndpoints },
          { write: exchange.write, topicIds, fence }
        )
      } catch (error) {
        this.logger.debug('Best-effort leader hint publication failed', { error: error.message })
      }
      refresh ||= moved !== hints.length
    }
    const pending = []
    for (const move of moves) {
      // Without a refresh every hint moved; with one, a move published when the cache now routes
      // its partition to the hinted leader.
      const published =
        !refresh ||
        (moved > 0 &&
          move.hinted &&
          cluster.cachedLeader(move.topic, move.index) === move.leader.leaderId)
      if (published) this.notifyMove(move)
      else pending.push(move)
    }
    if (refresh) result.effects.push(() => this.refreshMoves(fence, pending))
  }

  /**
   * The awaited part of a relocation, run after the answer's handlers: one metadata refresh, then
   * the moves the publication did not report.
   * @private
   * @param {OpenFence} fence The original open's fence.
   * @param {Array<{topic: string|undefined, topicId: string, index: number}>} moves Unreported moves.
   * @returns {Promise<void>}
   * @throws {Error} The refusal of the open or of the node operation.
   */
  async refreshMoves(fence, moves) {
    await this.refreshMetadata(fence)
    fence.check()
    for (const move of moves) this.notifyMove(move)
  }

  /**
   * @private
   * @param {{topic: string|undefined, topicId: string, index: number}} move A leader move.
   * @returns {void}
   */
  notifyMove({ topic, topicId, index }) {
    this.notify(this.onMove, {
      topic,
      topicId,
      partition: index,
      leaderId: this.cluster.cachedLeader(topic, index),
      reason: 'leader-moved',
    })
  }

  /**
   * Reloads metadata after a retriable partition error. A topic that now has another id was
   * recreated: acquisitions under the old id are retired and never reused under the new one.
   * @private
   * @param {OpenFence} fence The original open's fence.
   * @param {string} topicId The topic id the broker answered about.
   * @param {Error} [cause] Original fetch failure retained if the topic was recreated.
   * @returns {Promise<void>}
   * @throws {Error} The refusal of the open or of the node operation.
   */
  async refreshTopic(fence, topicId, cause) {
    const name = this.cluster.topicName(topicId)
    await this.refreshMetadata(fence)
    fence.check()
    const current = name === undefined ? undefined : this.cluster.topicId(name)
    if (current !== undefined && current !== topicId) {
      for (const key of [...this.cohorts.keys()])
        if (key.startsWith(`${topicId}:`)) this.retireKey(key, 'session-lost', cause)
    }
  }

  /**
   * @private
   * @param {OpenFence} fence The original open's fence.
   * @returns {Promise<void>} One metadata refresh fenced by the original open and bound to the
   *   node operation; a failure is logged, because the round's backoff already paces the retry.
   * @throws {Error} The refusal of the open or of the node operation.
   */
  async refreshMetadata(fence) {
    try {
      await this.operation.wait(() =>
        this.cluster.refreshMetadata({ fence, allowLeaderless: true })
      )
    } catch (error) {
      fence.check()
      this.logger.error('Share metadata refresh failed', { error: error.message })
    }
  }

  /**
   * Runs the awaited metadata work an answer asked for, after its handlers and before the next
   * fetch, so it never holds the session queue that renewals use while handlers run.
   * @private
   * @param {object} result The exchange result.
   * @param {symbol} open The round's open identity.
   * @returns {Promise<void>}
   * @throws {Error} The original refusal if the node retired meanwhile.
   */
  async runEffects(result, open) {
    const effects = result.effects || []
    for (const effect of effects) {
      this.recheck(open)
      await effect()
      this.recheck(open)
    }
  }

  /**
   * @private
   * @param {symbol} open Original open identity.
   * @returns {void}
   * @throws {Error} The current refusal of that open.
   */
  recheck(open) {
    const refused = this.session.refusal(open)
    if (refused) throw refused
  }

  /**
   * Flushes terminal decisions or renews held offsets through one queued ShareAcknowledge. A
   * renewal consumes a normal wire epoch and settles before any later terminal preparation,
   * because the FIFO keeps its order even when its caller does not await it. An answer that owes
   * a backoff (code 133, an unknown error, a delayed reset, a lost connection) is paced here, still
   * inside the FIFO, so the next request of the node cannot be written before the delay ends; the
   * caller, or its failure, is released after that delay.
   * A flush of one acquisition that is still queued, not started, serves every later flush of
   * that acquisition: it prepares its tickets when it starts, so it carries their decisions too.
   * @param {object} [options] What to send.
   * @param {Cohort[]} [options.cohorts] Restricts a flush to these acquisitions; all by default.
   * @param {Array<{cohort: Cohort, offsets: string[]}>} [options.renew] Renews these held offsets.
   * @returns {Promise<object>} The exchange result; for a renewal `lockDuration` is the new
   *   duration, or undefined when the answer kept the previous one.
   * @throws {KafkaJSShareAcknowledgementError} A failed renewal, from the ledger's compact result.
   *   Each caller retains only the outcomes of tickets it prepared, including when retirement
   *   first rejects the queue's outer wait. Partition retirement rejects without waiting for
   *   the answer, while the FIFO still waits
   *   for that request. A renewal retired before preparation has no ticket and rejects locally.
   * @throws {Error} Any other failure of the request, or the node operation's refusal while it waits.
   */
  acknowledge({ cohorts, renew } = {}) {
    const single = !renew && cohorts?.length === 1 ? cohorts[0] : null
    const queued = single && this.queuedFlushes.get(single)
    if (queued) return queued.outcome
    const slot = single && {}
    if (slot) this.queuedFlushes.set(single, slot)
    const unqueue = () => {
      if (slot && this.queuedFlushes.get(single) === slot) this.queuedFlushes.delete(single)
    }
    let pending
    const outcome = new Promise((resolve, reject) => {
      if (renew) {
        renew = renew.map(({ cohort, offsets }) => ({
          cohort,
          offsets,
          reserved: cohort.ledger.reserveRenewal(offsets),
        }))
        pending = { renew, reject, prepared: new Set(), error: null }
        this.renewals.add(pending)
      }
      const request = this.session.enqueue(async (open) => {
        unqueue()
        this.collectingRenewal = pending
        try {
          const result = await this.exchange(
            { apiKey: apiKeys.ShareAcknowledge, kind: renew ? 'renew' : 'flush', cohorts, renew },
            open
          )
          if (result.backoff) await this.pace(result)
          return result
        } finally {
          if (this.collectingRenewal === pending) this.collectingRenewal = null
        }
      })
      request.then(
        (result) => {
          const error = pending?.error
          if (error) reject(error)
          else resolve(result)
        },
        (error) => reject(pending?.error || error)
      )
    })
    const cleanup = () => {
      unqueue()
      this.renewals.delete(pending)
    }
    outcome.then(cleanup, cleanup)
    if (slot) slot.outcome = outcome
    return outcome
  }

  /**
   * Ends the node after its last wanted partition left or its run closes. New fetching starts
   * stop at once and never-handled acquisitions are released. An established idle node then sends
   * one final (epoch -1) behind any pending renewal; an unopened node sends nothing; a captured
   * closing sends only its preserved terminal subset under its own predicate. Repeated calls share
   * the first.
   * @param {object} [options] Closing context.
   * @param {{guard: (frameLength?: number) => Error|null, captured: object, operation: import('../groupProtocol/interface').ConsumerOperation, close?: (connection: object) => void}} [options.closing]
   *   A captured close: `captured` comes from {@link ShareFetchLoop#captureFinal}, `guard` is the
   *   immutable closing predicate of the closing episode and `operation` is the episode's own
   *   operation, which is required: the final's wait and its queue registration belong to it, so
   *   its expiry settles an unanswered final, and a predicate alone cannot wake a waiting request.
   *   `close`, when given, closes the socket of an unanswered final in place of this loop, so the
   *   episode closes each connection once. A close without an operation settles its captured
   *   tickets not sent and rejects. A final the broker answered without a top-level error sets
   *   `captured.confirmed`.
   * @returns {Promise<void>} Resolves when the node is disposed.
   * @throws {KafkaJSInvariantViolation} When a captured close has no operation.
   * @throws {Error} The final's failure; the node is disposed regardless.
   */
  finishNode({ closing } = {}) {
    if (this.finishPromise) return this.finishPromise
    this.finishing = true
    this.finishPromise = this.finish(closing)
    this.finishPromise.catch(() => {})
    return this.finishPromise
  }

  /**
   * @private
   * @param {{guard: Function, captured: object, operation: object}} [closing] A captured close.
   * @returns {Promise<void>}
   * @throws {KafkaJSInvariantViolation} When a captured close has no operation.
   */
  async finish(closing) {
    try {
      if (closing) await this.sendFinal(closing)
      else if (this.session.epoch !== 0 && !this.session.closed)
        await this.session.enqueue((open) =>
          this.exchange({ apiKey: apiKeys.ShareAcknowledge, kind: 'final' }, open)
        )
    } finally {
      this.dispose()
    }
  }

  /**
   * Captures, synchronously, the terminal subset an idle established node may still close with:
   * prepares one eligible ticket per partition and the final's frame. A busy node, an unopened
   * node and a retired session yield null, so a forced close never queues behind a busy request.
   * @returns {{binding: object, prepared: object[], fields: object, descriptor: object}|null} The
   *   exact tickets, the established binding and the frame, or null.
   */
  captureFinal() {
    const { session } = this
    if (
      !session.binding ||
      session.epoch === 0 ||
      session.closed ||
      session.busy ||
      this.exchanges.size ||
      session.refusal(session.token)
    )
      return null
    this.releaseUndelivered()
    const prepared = this.prepareTerminal()
    let fields
    try {
      fields = this.buildAcknowledge(prepared, true)
    } catch (error) {
      this.settleAll(prepared, 'not-sent', error)
      return null
    }
    const descriptor = Object.freeze({
      token: session.token,
      apiKey: apiKeys.ShareAcknowledge,
      epoch: -1,
      topics: fields.topics,
    })
    return { binding: session.binding, prepared, fields, descriptor }
  }

  /**
   * Writes a captured final once, after ordinary retirement, under the closing predicate and the
   * captured binding alone. The final's wait belongs to the closing operation, so the episode's
   * expiry settles an unanswered final session-lost, and the final tears down its own exchange and
   * transport whether or not the node was disposed first. The predicate is checked again after the
   * answer, and an answer that arrives after it refused is not published as acceptance.
   * @private
   * @param {{guard: (frameLength?: number) => Error|null, captured: object, operation?: import('../groupProtocol/interface').ConsumerOperation, close?: (connection: object) => void}} closing
   *   The closing context; its operation is required.
   * @returns {Promise<void>}
   * @throws {KafkaJSInvariantViolation} When there is no operation; the captured tickets are first
   *   settled not sent.
   */
  async sendFinal({ guard, captured, operation, close }) {
    if (!operation) {
      const error = new KafkaJSInvariantViolation('A captured close requires its closing operation')
      this.settleAll(captured.prepared, 'not-sent', error)
      throw error
    }
    await this.writeFinal(operation, guard, captured, close)
  }

  /**
   * Sends the final and settles its tickets exactly once. An unanswered final, written and not
   * answered when the wait ends, is removed from the active exchanges and its exact data socket is
   * closed here, independently of the node's disposed flag; an unwritten or already ended one only
   * leaves the active exchanges.
   * @private
   * @param {import('../groupProtocol/interface').ConsumerOperation} operation Owns the final's
   *   wait and its queue registration.
   * @param {(frameLength?: number) => Error|null} guard The closing predicate.
   * @param {{binding: object, prepared: object[], fields: object, descriptor: object}} captured
   *   What {@link ShareFetchLoop#captureFinal} froze; gets `confirmed` when the broker answered
   *   the final without a top-level error.
   * @param {(connection: object) => void} [close] Closes the socket of an unanswered final; this
   *   loop's own close when omitted.
   * @returns {Promise<void>}
   */
  async writeFinal(
    operation,
    guard,
    captured,
    close = (connection) => this.closeSocket(connection)
  ) {
    const { binding, prepared, fields, descriptor } = captured
    const exchange = {
      apiKey: 79,
      kind: 'final',
      prepared,
      captured: true,
      sentAt: undefined,
      stale: false,
      binding,
      settled: false,
    }
    const check = (frameLength) => {
      const refused =
        guard(frameLength) ||
        (ShareSession.bindingLost(binding) &&
          new KafkaJSNonRetriableError('Share session connection was lost'))
      if (refused) return refused
      if (frameLength !== undefined) exchange.sentAt = this.now()
      return null
    }
    const early = check()
    if (early) {
      this.settleAll(prepared, 'not-sent', early)
      return
    }
    this.exchanges.add(exchange)
    let response
    try {
      response = await operation.wait(() =>
        withConsumerOperation(operation, () => {
          const call = binding.broker.shareAcknowledge(fields, { guard: check })
          const done = () => {
            exchange.settled = true
          }
          call.then(done, done)
          return call
        })
      )
    } catch (error) {
      const written = exchange.sentAt !== undefined
      this.exchanges.delete(exchange)
      if (written && !exchange.settled && !ShareSession.bindingLost(binding))
        close(binding.connection)
      this.settleAll(prepared, written ? 'session-lost' : 'not-sent', error)
      return
    }
    this.exchanges.delete(exchange)
    const late = guard()
    if (late) {
      this.settleAll(prepared, 'session-lost', late)
      return
    }
    const policy = this.session.applyFinal(
      descriptor,
      response,
      binding.broker.versionsFor(descriptor.apiKey)
    )
    captured.confirmed = policy.error === null
    this.completeFinal(exchange, response, policy, this.resultOf(exchange, this.now()))
  }

  /**
   * Releases acquisitions whose deliveries were never handed to a handler, so a close or a fatal
   * answer settles them as released instead of stranding them. Without a row, an answer's
   * undecoded remainder is released too.
   * @private
   * @param {Cohort} [row] One acquisition; every acquisition this node holds when omitted.
   * @returns {void}
   */
  releaseUndelivered(row) {
    if (!row) {
      this.releaseRemainder()
      for (const rows of this.cohorts.values())
        for (const each of rows) this.releaseUndelivered(each)
      return
    }
    if (!row.pendingHandlers || row.dispatched) return
    row.ledger.complete(row.ledger.offsets, 'release')
    row.pendingHandlers = false
    this.dropDecoded(row)
  }

  /**
   * Disposes the node once: revokes admissions, settles every acquisition, retires the session
   * (queued requests reject, the operation's waits, timers and still-queued network requests are
   * removed) and closes the data socket of every request this node still tracks as written and
   * unanswered, but only while that socket is still the one it was written on. A replacement
   * socket or the membership socket is never touched. A captured final that is written after
   * this call is not tracked here: {@link ShareFetchLoop#finishNode} tears it down itself.
   * @param {Error} [cause] Why the node ends, retained by unsettled acquisition errors.
   * @param {object} [options] Disposal options.
   * @param {'session-lost'|'membership-lost'|'not-sent'} [options.reason='session-lost'] The
   *   outcome of acquisitions that are not settled.
   * @param {{prepared: object[]}} [options.preserve] A captured final whose exact tickets survive.
   * @param {number} [options.drainTimeout=0] Milliseconds the data socket may drain before it closes.
   * @param {boolean} [options.closeSockets=true] Whether disposal closes those sockets itself; a
   *   close episode passes false and decides every connection once from the run's open bindings.
   * @returns {void} Idempotent and synchronous; a socket close is observed in the background.
   */
  dispose(
    cause,
    { reason = 'session-lost', preserve = null, drainTimeout = 0, closeSockets = true } = {}
  ) {
    if (this.disposed) return
    this.disposed = true
    this.finishing = true
    const unanswered = new Set()
    if (closeSockets)
      for (const binding of this.writtenBindings()) unanswered.add(binding.connection)
    this.invalidateAll(reason, preserve, cause)
    this.session.retire(cause || new KafkaJSNonRetriableError('Share node was disposed'))
    for (const connection of unanswered) this.closeSocket(connection, drainTimeout)
  }

  /**
   * @returns {object[]} The bindings of every request this node tracks as written and unanswered
   *   whose socket is still the one it was written on, including an opening request the broker
   *   may already have applied.
   */
  writtenBindings() {
    const bindings = []
    for (const { sentAt, binding, settled } of this.exchanges)
      if (sentAt !== undefined && !settled && binding && !ShareSession.bindingLost(binding))
        bindings.push(binding)
    return bindings
  }

  /**
   * @private
   * @param {{disconnect: (options: {drainTimeout: number}) => Promise<*>}} connection A data socket.
   * @param {number} [drainTimeout=0] Milliseconds it may drain before it closes.
   * @returns {void} Closes it in the background; a failure is logged, never thrown.
   */
  closeSocket(connection, drainTimeout = 0) {
    connection.disconnect({ drainTimeout }).catch((error) => {
      this.logger.error('Share data connection close failed', { error: error.message })
    })
  }

  /**
   * Runs when the session resets: every acquisition of the old open settles session-lost and the
   * run supervisor is told once. A running handler is merely stale; nothing here stops it.
   * @private
   * @param {symbol} oldOpen The open that ended.
   * @param {string} reason Reset reason.
   * @param {Error} [cause] Original failure retained by every retired acquisition error.
   * @returns {void}
   */
  onSessionReset(oldOpen, reason, cause) {
    this.invalidateAll('session-lost', null, cause)
    this.notify(this.onReset, oldOpen, reason, cause)
  }

  /**
   * @private
   * @param {'session-lost'|'membership-lost'|'not-sent'} reason Outcome for unsettled work.
   * @param {{prepared: object[]}|null} [preserve] A captured final whose tickets stay settleable.
   * @param {Error} [cause] Original failure retained by every non-preserved outcome error.
   * @returns {void}
   */
  invalidateAll(reason, preserve = null, cause) {
    for (const exchange of this.exchanges) exchange.stale = true
    this.exchanges.clear()
    this.remainder = null
    const rows = [...this.cohorts.values()].flat()
    this.cohorts.clear()
    for (const row of rows) {
      const kept = preserve?.prepared.find((entry) => entry.ledger === row.ledger)
      this.emit(row.ledger.invalidate(reason, kept ? kept.ticket : null, cause), row)
    }
  }

  /**
   * @private
   * @param {string} key A partition key.
   * @param {'session-lost'|'membership-lost'|'not-sent'} reason Outcome for its acquisitions.
   * @param {Error} [cause] Original failure retained by renewal and terminal outcome errors.
   * @returns {void} Retires every acquisition this node holds for that partition, forgets its
   *   undecoded tail, and rejects its
   *   pending renewal callers with their own compact error, or a local refusal before preparation.
   *   The session model stays until the next fetch forgets it or a final closes it; a late answer
   *   cannot settle the invalidated tickets again.
   */
  retireKey(key, reason, cause) {
    const rows = this.cohorts.get(key) || []
    this.cohorts.delete(key)
    if (this.remainder?.tails.delete(key) && !this.remainder.tails.size) this.remainder = null
    for (const row of rows) {
      const results = row.ledger.invalidate(reason, null, cause)
      for (const pending of this.renewals) {
        if (!pending.renew.some(({ cohort }) => cohort === row)) continue
        pending.error =
          pending.error ||
          (pending.prepared.has(row) &&
            results.find((outcome) => outcome.type === 'renew')?.error) ||
          new KafkaJSNonRetriableError('Renewal targets a retired acquisition')
        pending.reject(pending.error)
        this.renewals.delete(pending)
      }
      this.emit(results, row)
    }
  }

  /**
   * Drops acquisitions with nothing left to hand over or settle, so an idle node retains none.
   * @private
   * @returns {void}
   */
  prune() {
    for (const [key, rows] of this.cohorts) {
      if (rows.every((row) => row.pendingHandlers || row.ledger.size > 0)) continue
      const kept = rows.filter((row) => row.pendingHandlers || row.ledger.size > 0)
      if (kept.length) this.cohorts.set(key, kept)
      else this.cohorts.delete(key)
    }
  }

  /**
   * Settles every ticket of a request with one failure outcome.
   * @private
   * @param {Array<{ledger: ShareAckLedger, ticket: object, row: Cohort}>} prepared Tickets.
   * @param {'not-sent'|'session-lost'|'rejected-by-broker'} result The failure.
   * @param {Error} cause Original failure.
   * @returns {void}
   */
  settleAll(prepared, result, cause) {
    for (const { ledger, ticket, row } of prepared) {
      this.emit(ledger.settle(ticket, { token: row.token, result, cause }), row)
    }
    this.prune()
  }

  /**
   * Gives each compact result to `onResults` once and retains a renewal failure only for the
   * active caller that prepared its ticket. A queued caller owns no ticket or compact outcome.
   * @private
   * @param {object[]} results Ledger results.
   * @param {Cohort} row Their acquisition.
   * @returns {void}
   */
  emit(results, row) {
    if (!results.length) return
    const pending = this.collectingRenewal
    if (pending?.prepared.has(row) && !pending.error)
      pending.error = results.find((outcome) => outcome.type === 'renew' && outcome.error)?.error
    this.notify(this.onResults, results, row)
  }

  /**
   * Runs a callback of the run supervisor so its failure cannot corrupt this node's state.
   * @private
   * @param {Function} callback The callback.
   * @param {...*} args Its arguments.
   * @returns {void}
   */
  notify(callback, ...args) {
    try {
      callback(...args)
    } catch (error) {
      this.logger.error('Share node observer failed', { error: error.message })
    }
  }
}

module.exports = { ShareFetchLoop }
