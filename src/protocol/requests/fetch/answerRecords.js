const { ExpansionBudget } = require('../../message/compression/expansionBudget')

/**
 * The records decode options of one Fetch answer, with the one decompression budget every records
 * block of the answer shares (see {@link ExpansionBudget}). A response decoder builds one per
 * answer, passes it to its readers, and each reader hands it to `decodeMessages` as the options,
 * so the cached reader chain holds no per-answer state. A reader sets `expansion.topic` per topic
 * and `expansion.partition` per partition before the partition's records block. `keepRest` is
 * never set, so a classic partition keeps no view of the response frame.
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
    this.checkCrcs = options.checkCrcs
    this.maxDecompressedBatchBytes = options.maxDecompressedBatchBytes
    this.compact = compact
    this.expansion = new ExpansionBudget(options.maxDecompressedBatchBytes, turn)
  }
}

module.exports = AnswerRecords
