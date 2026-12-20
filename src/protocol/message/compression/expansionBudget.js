const { decompressBounded } = require('./index')
const { KafkaJSCorruptRecordError } = require('../../../errors')
const { DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES } = require('../../../constants')

/**
 * Internal signal: a batch does not fit what is left of its answer's budget. The
 * records block decoders end the block there, like a cut tail, and mark the partition `deferred`.
 * It never reaches a caller of a response decoder.
 */
class ExpansionBudgetExhausted extends Error {
  constructor() {
    super('Decompression budget of the answer is used up')
    this.name = 'ExpansionBudgetExhausted'
  }
}

/**
 * One expansion budget shared by every batch of one fetch answer, so a whole answer expands to
 * about `maxDecompressedBatchBytes` at most, not that much per batch. It is charged before each
 * decompression by lowering the codec's output bound to what is left.
 *
 * The heap of the decoded records has a budget of its own, of the same size, charged by every
 * batch, compressed or not: `RECORD_CEILING_BYTES` per record, the record ceiling's measure, at
 * most the limit per batch. Without it many small batches of tiny records decode to far more
 * objects than their bytes cost. Decoded headers are charged to it too, `HEADER_CEILING_BYTES`
 * each, so many small batches of header-heavy records cannot either. A batch whose records or
 * headers do not fit what is left is deferred, unless it holds the turn or is the first batch to
 * charge the records' budget, so nothing defers forever. A record batch's count is judged before
 * its body is decompressed; a legacy wrapper's is known only after, so a wrapper deferred then
 * keeps its decompressed bytes charged.
 *
 * A batch that fails under a bound lowered to the remainder is deferred, whatever the codec's
 * failure was, never treated as corrupt. Only a batch decompressed under the full bound (the
 * first compressed batch of the answer, or the first one of the turn partition) is judged against
 * the per-batch limit, so a batch above `maxDecompressedBatchBytes`, or real corruption, still
 * fails there with its own reason, and nothing defers forever.
 * The turn gives a partition that was deferred earlier one full-size batch whatever the
 * remainder, once per answer, so an answer holds at most about twice the limit.
 *
 * The response decoder keeps `topic` and `partition` at the records block it is decoding; the
 * turn is matched against them only when a compressed batch is decompressed or an uncompressed
 * batch's records do not fit, so a partition costs the decoder one field write and no call.
 *
 * An uncompressed batch is charged for its records only: its bytes are already inside the
 * response frame. It takes the turn only when its records do not fit.
 */
class ExpansionBudget {
  /**
   * @param {number} [limit] `maxDecompressedBatchBytes`; omitted means the default bound
   * @param {{ topic: string, partition: number }|null} [turn] the partition granted a full-size
   *   first compressed batch in this answer; `topic` is whatever the answer identifies topics by
   *   (a name or a topic id)
   */
  constructor(limit = DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES, turn = null) {
    this.limit = limit
    this.remaining = limit
    /** @type {number} what is left of the decoded records' budget */
    this.recordsRemaining = limit
    this.turn = turn
    /** @type {string|null} topic name or id of the records block being decoded */
    this.topic = null
    /** @type {number} partition index of the records block being decoded */
    this.partition = -1
  }

  /**
   * Whether the batch being decoded holds the turn or met an untouched records' budget, so
   * neither its records nor its headers are deferred.
   * @type {boolean}
   */
  #full = false

  /** @returns {boolean} whether the records block being decoded is the turn partition's */
  #turnIsHere() {
    const turn = this.turn
    return turn !== null && turn.partition === this.partition && turn.topic === this.topic
  }

  /**
   * Takes the turn when the records block being decoded is the turn partition's; a taken turn is
   * gone for the rest of the answer.
   * @returns {boolean} whether the next decompression gets the full per-batch bound
   */
  #takeTurn() {
    if (!this.#turnIsHere()) return false
    this.turn = null
    return true
  }

  /**
   * Decompresses one compressed body within what is left of the budget, then charges it and its
   * records.
   * @param {object} codec the batch's codec
   * @param {number} attributes the batch attributes
   * @param {Buffer} body the compressed bytes
   * @param {number} limit the per-batch bound, `maxDecompressedBatchBytes`
   * @param {number|((output: Buffer) => number)} [recordBytes] the heap of the batch's records:
   *   a number when the count is known before decompression, as a record batch's is, or a function
   *   of the decompressed bytes, for a legacy wrapper's
   * @returns {Promise<Buffer>} the decompressed bytes
   * @throws {ExpansionBudgetExhausted} when nothing is left or, without the turn, a known count
   *   does not fit what is left of the records' budget, before any codec runs and charging
   *   nothing; when the codec fails under a bound lowered below `limit`, charging nothing; or,
   *   without the turn, when a count known only from the output does not fit, with the output
   *   charged to the byte budget
   * @throws {KafkaJSCorruptRecordError} what {@link decompressBounded} throws under the full bound
   */
  async decompress(codec, attributes, body, limit, recordBytes = 0) {
    const turn = this.#takeTurn()
    this.#full = turn || this.recordsRemaining === this.limit
    let bound
    if (turn) {
      bound = limit
    } else {
      if (this.remaining === 0) throw new ExpansionBudgetExhausted()
      if (
        typeof recordBytes === 'number' &&
        Math.min(this.limit, recordBytes) > this.recordsRemaining
      ) {
        throw new ExpansionBudgetExhausted()
      }
      bound = Math.min(limit, this.remaining)
    }

    let output
    try {
      output = await decompressBounded(codec, attributes, body, bound)
    } catch (error) {
      // Under a lowered bound any codec failure may only mean the batch does not fit the
      // remainder (a registered codec can throw its own error at the bound), so the batch is
      // judged on its turn, under the full bound.
      if (bound < limit && error instanceof KafkaJSCorruptRecordError) {
        throw new ExpansionBudgetExhausted()
      }
      throw error
    }

    this.remaining = Math.max(0, this.remaining - output.length)
    const records = Math.min(
      this.limit,
      typeof recordBytes === 'number' ? recordBytes : recordBytes(output)
    )
    if (!turn && records > this.recordsRemaining) throw new ExpansionBudgetExhausted()

    this.recordsRemaining = Math.max(0, this.recordsRemaining - records)
    return output
  }

  /**
   * Charges the records of an uncompressed batch, taking the turn only when they do not fit.
   * @param {number} recordBytes the heap of the batch's records
   * @returns {void}
   * @throws {ExpansionBudgetExhausted} when the records do not fit what is left of their budget
   *   and the records block holds no turn
   */
  charge(recordBytes) {
    const records = Math.min(this.limit, recordBytes)
    this.#full = this.recordsRemaining === this.limit
    if (records <= this.recordsRemaining) {
      this.recordsRemaining -= records
      return
    }
    if (!this.#takeTurn()) throw new ExpansionBudgetExhausted()
    this.#full = true
    this.recordsRemaining = 0
  }

  /**
   * The headers the batch being decoded may decode before the records' budget is used up, asked
   * once its records were charged. A full batch, and the turn partition's while the turn is not
   * taken, are not limited here: only the per-batch header ceiling bounds them.
   * @param {number} headerBytes the heap one header costs
   * @returns {number} a count, or `Infinity`
   */
  headerAllowance(headerBytes) {
    if (this.#full || this.#turnIsHere()) return Infinity
    return Math.floor(this.recordsRemaining / headerBytes)
  }

  /**
   * Charges the headers a batch decoded within {@link headerAllowance}. Headers that do not fit
   * what is left can only be a full batch's, or the turn partition's, which takes the turn.
   * @param {number} bytes the heap of the batch's headers
   * @returns {void}
   */
  chargeHeaders(bytes) {
    const headers = Math.min(this.limit, bytes)
    if (headers <= this.recordsRemaining) {
      this.recordsRemaining -= headers
      return
    }
    if (!this.#full) this.#full = this.#takeTurn()
    this.recordsRemaining = 0
  }
}

module.exports = { ExpansionBudget, ExpansionBudgetExhausted }
