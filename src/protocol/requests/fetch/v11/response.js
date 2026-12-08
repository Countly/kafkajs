const Decoder = require('../../../decoder')
const { parse: parseV4 } = require('../v4/response')
const AnswerRecords = require('../answerRecords')
const decodeMessages = require('../v4/decodeMessages')
const decoderCache = require('../decoderCache')

/**
 * Fetch Response (Version: 11) => throttle_time_ms error_code session_id [responses]
 *   throttle_time_ms => INT32
 *   error_code => INT16
 *   session_id => INT32
 *   responses => topic [partition_responses]
 *     topic => STRING
 *     partition_responses => partition_header record_set
 *       partition_header => partition error_code high_watermark last_stable_offset log_start_offset [aborted_transactions]
 *         partition => INT32
 *         error_code => INT16
 *         high_watermark => INT64
 *         last_stable_offset => INT64
 *         log_start_offset => INT64
 *         aborted_transactions => producer_id first_offset
 *           producer_id => INT64
 *           first_offset => INT64
 *         preferred_read_replica => INT32
 *       record_set => RECORDS
 */

const decodeAbortedTransactions = (decoder) => ({
  producerId: decoder.readInt64().toString(),
  firstOffset: decoder.readInt64().toString(),
})

/**
 * Builds the reader chain for one pair of decode options. `decoderCache` keeps one per pair, so a
 * fetch response allocates no closures.
 * @param {{ checkCrcs: boolean, maxDecompressedBatchBytes: number }} options
 * @returns {(rawData: Buffer) => Promise<object>}
 */
const buildDecode = (options) => {
  const decodePartition = async (decoder, answer) => {
    const partition = decoder.readInt32()
    answer.expansion.partition = partition
    return {
      partition,
      errorCode: decoder.readInt16(),
      highWatermark: decoder.readInt64().toString(),
      lastStableOffset: decoder.readInt64().toString(),
      lastStartOffset: decoder.readInt64().toString(),
      abortedTransactions: decoder.readArray(decodeAbortedTransactions),
      preferredReadReplica: decoder.readInt32(),
      ...(await decodeMessages(decoder, answer)),
    }
  }

  const decodeResponse = async (decoder, answer) => {
    const topicName = decoder.readString()
    answer.expansion.topic = topicName
    return { topicName, partitions: await decoder.readArrayAsync(decodePartition, answer) }
  }

  return async (rawData, turn) => {
    const decoder = new Decoder(rawData)
    const clientSideThrottleTime = decoder.readInt32()
    const errorCode = decoder.readInt16()
    const sessionId = decoder.readInt32()
    const responses = await decoder.readArrayAsync(decodeResponse, new AnswerRecords(options, turn))

    // Report a `throttleTime` of 0: The broker will not have throttled
    // this request, but if the `clientSideThrottleTime` is >0 then it
    // expects us to do that -- and it will ignore requests.
    return {
      throttleTime: 0,
      clientSideThrottleTime,
      errorCode,
      sessionId,
      responses,
    }
  }
}

const decoderFor = decoderCache(buildDecode)

/**
 * Decodes one answer; all its compressed batches share one decompression budget (see
 * {@link AnswerRecords}).
 * @param {Buffer} rawData
 * @param {{ checkCrcs?: boolean, maxDecompressedBatchBytes?: number }} [options]
 * @param {{ topic: string, partition: number }|null} [turn] the partition whose first compressed
 *   batch gets the full `maxDecompressedBatchBytes` whatever the answer has left
 * @returns {Promise<object>}
 */
const decode = (rawData, options = {}, turn = null) => decoderFor(options)(rawData, turn)

module.exports = {
  decode,
  parse: parseV4,
}
