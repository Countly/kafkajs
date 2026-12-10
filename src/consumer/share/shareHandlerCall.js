const { KafkaJSNonRetriableError, KafkaJSShareAcknowledgementError } = require('../../errors')

const TYPE_CODES = Object.freeze({ accept: 1, release: 2, reject: 3 })

/**
 * Orders two exact non-negative decimal offsets without parsing them.
 * @param {string} a First offset.
 * @param {string} b Second offset.
 * @returns {number} Negative, zero or positive, as a numeric comparison.
 */
const compareOffsets = (a, b) => a.length - b.length || (a < b ? -1 : a > b ? 1 : 0)

/**
 * @param {string[]} offsets Exact decimal offsets, ascending.
 * @param {string} offset An exact decimal offset.
 * @param {boolean} inclusive Whether an offset equal to `offset` counts as before it.
 * @returns {number} How many offsets lie before `offset` (or at it, when `inclusive`).
 */
const countBefore = (offsets, offset, inclusive) => {
  let low = 0
  let high = offsets.length
  while (low < high) {
    const middle = (low + high) >>> 1
    const order = compareOffsets(offsets[middle], offset)
    if (order < 0 || (inclusive && order === 0)) low = middle + 1
    else high = middle
  }
  return low
}

/**
 * Counts delivered records inside one compact range without a per-record pass, so a million-offset
 * range costs two binary searches.
 * @param {string[]} offsets The acquired offsets of the delivered records, ascending.
 * @param {string} firstOffset Inclusive lower bound, an exact decimal offset.
 * @param {string} lastOffset Inclusive upper bound, an exact decimal offset.
 * @returns {number} How many offsets lie in `[firstOffset, lastOffset]`.
 */
const countWithin = (offsets, firstOffset, lastOffset) =>
  countBefore(offsets, lastOffset, true) - countBefore(offsets, firstOffset, false)

/**
 * Owns one handler invocation's provisional decisions and its original authority.
 *
 * It views `records[start, end)` of one acquisition's delivered records and the parallel offsets
 * they were acquired at. Every decision, renewal and completion is keyed by those acquired
 * offsets, never by a message's `offset` field, which the handler can change. A delivered message
 * is found by identity; the offsets are ascending, so an offset-only selector is found by binary
 * search, and decisions live in one byte each. The public callbacks are closures of this one
 * invocation: sharing them across invocations would let a late old call authorize a new
 * acquisition, so each record (`eachMessage`) or batch (`eachBatch`) gets its own set. Beyond the
 * invocation, its public payload and those callbacks, a call allocates per record only the identity
 * index of a batch that selects messages: the acquisition's context is one frame that every call
 * of the acquisition reads.
 */
class ShareHandlerCall {
  /**
   * @param {object} frame The acquisition's original context, captured before invoking user code
   *   and shared, unmodified, by every call of that acquisition.
   * @param {import('./shareAckLedger').ShareAckLedger} frame.ledger Original acknowledgement ledger.
   * @param {object[]} frame.records The acquisition's delivered records, ascending by offset.
   * @param {string[]} frame.offsets The offsets `records` were acquired at, index for index.
   * @param {number} [frame.start=0] First record of this call, unless `start` is given.
   * @param {number} [frame.end=records.length] One past the last record, unless `end` is given.
   * @param {'implicit'|'explicit'} frame.mode Acknowledgement mode.
   * @param {boolean} frame.batch Whether this is `eachBatch`.
   * @param {object} frame.authority The acquisition's original authority, shared by its calls:
   *   `current()` (run, membership, session and acquisition), `running()` (run and membership,
   *   not stopped), `stopping()` (a clean stop was requested) and `renew(offsets)` (serialized
   *   renewal through the node FIFO, resolving with the lock duration).
   * @param {number} [start] First record of this call; lets a per-record caller reuse one frame.
   * @param {number} [end] One past the last record of this call.
   * @returns {ShareHandlerCall} A live invocation with no timers.
   */
  constructor(frame, start = frame.start ?? 0, end = frame.end ?? frame.records.length) {
    this.ledger = frame.ledger
    this.records = frame.records
    this.acquired = frame.offsets
    this.start = start
    this.end = end
    this.mode = frame.mode
    this.batch = frame.batch
    this.authority = frame.authority
    this.open = true
    this.marks = null
    this.decided = 0
    this.identities = null
  }

  /** @returns {number} How many records this call covers. */
  get size() {
    return this.end - this.start
  }

  /**
   * Builds the public payload of `eachMessage`: the sole message and callbacks of this call.
   * @param {string} topic Topic name.
   * @param {number} partition Partition index.
   * @returns {object} `{ topic, partition, message, acknowledge, renew, isRunning }`.
   */
  messagePayload(topic, partition) {
    return {
      topic,
      partition,
      message: this.records[this.start],
      acknowledge: (type) => {
        this.check()
        this.decide(this.start, type)
      },
      renew: () => this.renew(),
      isRunning: () => this.isRunning(),
    }
  }

  /**
   * Builds the public payload of `eachBatch`: one topic/partition/acquisition and its callbacks.
   * @param {object} batch The batch handed to the handler.
   * @returns {object} `{ batch, acknowledge, renew, isRunning }`.
   */
  batchPayload(batch) {
    return {
      batch,
      acknowledge: (message, type) => this.acknowledge(message, type),
      renew: (messages) => this.renew(messages),
      isRunning: () => this.isRunning(),
    }
  }

  /**
   * Rejects calls made after return or after invalidation, before any ledger or wire change.
   * @returns {void}
   * @throws {KafkaJSNonRetriableError} If this original handler is no longer authoritative.
   */
  check() {
    if (!this.open || !this.authority.current())
      throw new KafkaJSNonRetriableError('Handler call is no longer current')
  }

  /**
   * Resolves a delivered message of this call by identity, before reading anything from it, so
   * its current shape and fields never matter. Any other value must be the supported offset-only
   * selector (an object whose only own key is `offset`), resolved by the offset it was acquired
   * at; a full message of another call stays foreign even with an equal offset. The identity index
   * is built once, on the call's first selector.
   * @param {object} message Delivered message or an object containing only `offset`.
   * @returns {number} Index of the message within this call's records.
   * @throws {KafkaJSNonRetriableError} For malformed or foreign selectors.
   */
  indexOf(message) {
    if (this.identities === null) {
      this.identities = new Map()
      for (let i = this.start; i < this.end; i++) this.identities.set(this.records[i], i)
    }
    const owned = this.identities.get(message)
    if (owned !== undefined) return owned
    if (
      message !== null &&
      typeof message === 'object' &&
      Object.keys(message).length === 1 &&
      Object.hasOwn(message, 'offset')
    ) {
      const offset = message.offset
      const found = typeof offset === 'string' ? this.search(offset) : -1
      if (found !== -1) return found
    }
    throw new KafkaJSNonRetriableError('Message does not belong to this handler call')
  }

  /**
   * Binary search over the acquired offsets.
   * @private
   * @param {string} offset The offset to find.
   * @returns {number} Its index within `[start, end)`, or -1.
   */
  search(offset) {
    let low = this.start
    let high = this.end - 1
    while (low <= high) {
      const middle = (low + high) >>> 1
      const order = compareOffsets(this.acquired[middle], offset)
      if (order === 0) return middle
      if (order < 0) low = middle + 1
      else high = middle - 1
    }
    return -1
  }

  /**
   * Makes a provisional terminal decision; repeated decisions replace the earlier one.
   * @param {object} message Local message or offset-only selector.
   * @param {'accept'|'release'|'reject'} [type='accept'] Terminal type, never renew.
   * @returns {void}
   * @throws {KafkaJSNonRetriableError} For a stale call, foreign message or invalid type.
   */
  acknowledge(message, type = 'accept') {
    this.check()
    const index = this.indexOf(message)
    this.check()
    this.decide(index, type)
  }

  /**
   * Records a decision for one record of this call, by the offset it was acquired at.
   * @private
   * @param {number} index Index of the record within this call's records.
   * @param {'accept'|'release'|'reject'} [type='accept'] Terminal type.
   * @returns {void}
   * @throws {KafkaJSNonRetriableError} For an invalid type or a record no longer held.
   */
  decide(index, type = 'accept') {
    this.ledger.decide(this.acquired[index], type)
    this.marks ??= new Uint8Array(this.size)
    const mark = index - this.start
    if (this.marks[mark] === 0) this.decided++
    this.marks[mark] = TYPE_CODES[type]
  }

  /**
   * Renews the selected current held messages through the node FIFO. Every selector is resolved
   * before authority is checked again, so a selector that closes the call queues nothing.
   * @param {object[]} [messages] Local selectors; omission means every message of this call.
   * @returns {Promise<number>} Broker-applied lock duration, without terminal settlement.
   * @throws {KafkaJSNonRetriableError} For invalid local selectors or stale authority; nothing is
   *   queued or sent in that case.
   */
  renew(messages) {
    this.check()
    let offsets
    if (messages === undefined) {
      offsets = this.offsets()
    } else {
      if (!Array.isArray(messages) || messages.length === 0) {
        throw new KafkaJSNonRetriableError('renew requires a non-empty array of local messages')
      }
      offsets = []
      for (let i = 0; i < messages.length; i++)
        offsets.push(this.acquired[this.indexOf(messages[i])])
      if (new Set(offsets).size !== offsets.length) {
        throw new KafkaJSNonRetriableError('renew messages must be distinct')
      }
      this.check()
    }
    return this.authority.renew(offsets)
  }

  /**
   * Tests run and membership health; a data-session reset alone does not stop the run.
   * @returns {boolean} False after stop or loss of this call's run/membership.
   */
  isRunning() {
    return this.authority.running()
  }

  /**
   * @returns {string[]} The offsets of every message of this call, ascending.
   */
  offsets() {
    return this.acquired.slice(this.start, this.end)
  }

  /**
   * Finds the messages of this call whose acquisition lock ended; builds no offset array when none did.
   * @param {number} now Monotonic milliseconds.
   * @returns {string[]|null} Their offsets, ascending, or null when every lock is still running.
   */
  expiredAt(now) {
    let expired = null
    for (let i = this.start; i < this.end; i++) {
      const offset = this.acquired[i]
      if (!this.ledger.canStart(offset, now)) (expired ??= []).push(offset)
    }
    return expired
  }

  /**
   * Offsets of the messages that have a local decision.
   * @private
   * @param {boolean} decided True for decided messages, false for undecided ones.
   * @returns {string[]} Their offsets, ascending.
   */
  offsetsWhere(decided) {
    const offsets = []
    for (let i = this.start; i < this.end; i++) {
      if ((this.marks !== null && this.marks[i - this.start] !== 0) === decided)
        offsets.push(this.acquired[i])
    }
    return offsets
  }

  /**
   * Finalizes only an original current return. A fenced return makes no decision.
   * @param {boolean} [failed=false] Whether the handler threw, including a non-Error value.
   * @returns {KafkaJSShareAcknowledgementError|null} The explicit-omission verdict, after the
   *   omitted messages were released; null for a throw, a stop and every non-omission.
   */
  complete(failed = false) {
    if (!this.open) return null
    this.close()
    if (!this.authority.current()) return null
    const stopping = this.authority.stopping()
    const release = failed || (this.batch && stopping) || this.mode === 'explicit'
    this.ledger.completeRange(this.acquired, this.start, this.end, release ? 'release' : 'accept')
    if (failed || stopping || this.mode !== 'explicit' || this.decided === this.size) return null
    return this.omission()
  }

  /**
   * @private
   * @returns {KafkaJSShareAcknowledgementError} The typed verdict naming the omitted offsets.
   */
  omission() {
    const ranges = []
    let previous = null
    for (const offset of this.offsetsWhere(false)) {
      if (previous !== null && BigInt(offset) === BigInt(previous.lastOffset) + 1n)
        previous.lastOffset = offset
      else ranges.push((previous = { firstOffset: offset, lastOffset: offset }))
    }
    return new KafkaJSShareAcknowledgementError(
      'Handler returned without acknowledging every message',
      {
        reason: 'unacknowledged',
        topic: this.ledger.topic,
        partition: this.ledger.partition,
        ranges,
      }
    )
  }

  /**
   * Promotes only the explicit choices of a handler that is still running at a forced close, so
   * undecided work is lost, not accepted. The call stops being authoritative. A call that already
   * lost its acquisition (session reset, leader move) promotes nothing, as a fenced return does not.
   * @returns {void}
   */
  freeze() {
    if (!this.open) return
    this.close()
    if (!this.authority.current() || this.decided === 0) return
    this.ledger.complete(this.offsetsWhere(true), 'release')
  }

  /**
   * Ends the call and lets go of the delivered records and their identity index. Every later
   * decision or renewal is refused by `check` before it reads either, and the offsets it needs are
   * the acquired ones, so a payload a handler kept pins no record through this call.
   * @private
   * @returns {void}
   */
  close() {
    this.open = false
    this.records = null
    this.identities = null
  }
}

module.exports = { ShareHandlerCall, countWithin }
