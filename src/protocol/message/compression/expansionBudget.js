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
 * objects than their bytes cost. A batch whose records do not fit what is left is deferred, unless
 * it holds the turn, so the first batch of an answer always fits and nothing defers forever.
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
   * Takes the turn when the records block being decoded is the turn partition's; a taken turn is
   * gone for the rest of the answer.
   * @returns {boolean} whether the next decompression gets the full per-batch bound
   */
  #takeTurn() {
    const turn = this.turn
    if (turn === null || turn.partition !== this.partition || turn.topic !== this.topic) {
      return false
    }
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
   * @param {(output: Buffer) => number} [recordBytes] the heap of the batch's records, from its
   *   decompressed bytes: a legacy wrapper's count is known only then
   * @returns {Promise<Buffer>} the decompressed bytes
   * @throws {ExpansionBudgetExhausted} when nothing is left, before any codec runs, when the
   *   codec fails under a bound lowered below `limit`, or, without the turn, when the records do
   *   not fit what is left of their budget; nothing is charged then
   * @throws {KafkaJSCorruptRecordError} what {@link decompressBounded} throws under the full bound
   */
  async decompress(codec, attributes, body, limit, recordBytes = () => 0) {
    const turn = this.#takeTurn()
    let bound
    if (turn) {
      bound = limit
    } else {
      if (this.remaining === 0) throw new ExpansionBudgetExhausted()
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

    const records = Math.min(this.limit, recordBytes(output))
    if (!turn && records > this.recordsRemaining) throw new ExpansionBudgetExhausted()

    this.remaining = Math.max(0, this.remaining - output.length)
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
    if (records <= this.recordsRemaining) {
      this.recordsRemaining -= records
      return
    }
    if (!this.#takeTurn()) throw new ExpansionBudgetExhausted()
    this.recordsRemaining = 0
  }
}

module.exports = { ExpansionBudget, ExpansionBudgetExhausted }
