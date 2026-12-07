const decodeMessages = require('./v4/decodeMessages')
const { ExpansionBudget } = require('../../message/compression/expansionBudget')

/**
 * The records state of one Fetch answer: the options every records block of the answer is decoded
 * with, and the one decompression budget they share (see {@link ExpansionBudget}). A response
 * decoder builds one per answer and passes it to its readers, so the cached reader chain holds no
 * per-answer state and allocates no closure. Topics and partitions are decoded one after another,
 * so the current topic is a plain field.
 */
class AnswerRecords {
  /**
   * @param {{ checkCrcs: boolean, maxDecompressedBatchBytes: number }} options the chain's
   *   options, with the effective `maxDecompressedBatchBytes`
   * @param {{ topic: string, partition: number }|null} turn the partition whose first compressed
   *   batch gets the full limit; `topic` is a name below Fetch v13 and a topic id from v13
   * @param {boolean} [compact=false] read records blocks as COMPACT_RECORDS (Fetch v12+)
   */
  constructor(options, turn, compact = false) {
    this.options = {
      checkCrcs: options.checkCrcs,
      maxDecompressedBatchBytes: options.maxDecompressedBatchBytes,
      compact,
      expansion: new ExpansionBudget(options.maxDecompressedBatchBytes, turn),
    }
    this.topic = null
  }

  /**
   * Decodes one partition's records block of the current topic.
   * @param {import('../../decoder')} decoder positioned at the records block
   * @param {number} partition the partition index
   * @returns {Promise<object>} what {@link decodeMessages} returns, without `rest`: a classic
   *   partition never keeps a view of the response frame
   */
  async decode(decoder, partition) {
    this.options.expansion.enter(this.topic, partition)
    const { rest, ...result } = await decodeMessages(decoder, this.options)
    return result
  }
}

module.exports = AnswerRecords
