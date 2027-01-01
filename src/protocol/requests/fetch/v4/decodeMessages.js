const Decoder = require('../../../decoder')
const MessageSetDecoder = require('../../../messageSet/decoder')
const RecordBatchDecoder = require('../../../recordBatch/v0/decoder')
const { KafkaJSCorruptRecordError } = require('../../../../errors')
const { ExpansionBudgetExhausted } = require('../../../message/compression/expansionBudget')

const { CUT_TAIL } = RecordBatchDecoder

// The magic byte is at the same offset for all current message formats, but the 4 bytes
// between the size and the magic is dependent on the version.
const MAGIC_OFFSET = 16

/**
 * @param {Buffer} buffer
 * @param {number} offset where a batch starts
 * @returns {boolean} whether the batch there is a legacy message set (magic 0 or 1): its magic
 *   byte is readable and says so
 */
const isLegacy = (buffer, offset) => {
  if (buffer.length - offset <= MAGIC_OFFSET) {
    return false
  }

  const magic = buffer.readInt8(offset + MAGIC_OFFSET)
  return magic === 0 || magic === 1
}

const INT64_MAX = 9223372036854775807n

/**
 * Sets where a partition's position goes after the last complete batch, from its header alone.
 * Once per records block: a safe-integer offset is added as a number, and only an offset outside
 * ±2^53 takes the exact BigInt path, which gives the same string.
 * @param {object} into the result to set `nextBatchOffset` and `nextBatchLeaderEpoch` on
 * @param {{ firstOffset: string, lastOffsetDelta: number, partitionLeaderEpoch: number }} [last] the
 *   last complete batch decoded
 * @returns {void} sets nothing without a batch, for a negative `lastOffsetDelta`, and when the
 *   offset would not fit a signed 64-bit integer; sets no epoch when the batch has none
 */
const setNextBatch = (into, last) => {
  if (last === undefined || last.lastOffsetDelta < 0) return

  const first = Number(last.firstOffset)
  const sum = first + last.lastOffsetDelta + 1
  if (Number.isSafeInteger(first) && Number.isSafeInteger(sum)) {
    into.nextBatchOffset = String(sum)
  } else {
    const next = BigInt(last.firstOffset) + BigInt(last.lastOffsetDelta) + 1n
    if (next > INT64_MAX) return
    into.nextBatchOffset = next.toString()
  }

  if (last.partitionLeaderEpoch >= 0) into.nextBatchLeaderEpoch = last.partitionLeaderEpoch
}

/**
 * Decodes the `RECORDS` portion of a Fetch response partition.
 *
 * A block that ends inside a batch, as one cut where `maxBytes` ended does, returns the records
 * before that batch. A complete batch that is impossible (see the record batch decoder) ends the
 * block as well, but is not swallowed: the records before it are returned with a `corruption`
 * marker naming it, so the valid partitions of the same response are not thrown away with it. A
 * batch of magic 0 or 1 after a magic 2 batch also ends the block: the next fetch starts at it
 * and takes the legacy path. A block that starts with a legacy message set follows the same rule
 * (see the message set decoder): the messages before a corrupt message are returned with the
 * marker, and a corrupt compressed message is withheld whole.
 * @param {import('../../../decoder')} decoder
 * @param {object} [options]
 * @param {boolean} [options.checkCrcs=true] forwarded to {@link RecordBatchDecoder} (CRC32C of a
 *        batch) and to the legacy message set decoder (CRC-32 of each message); see their JSDoc
 * @param {number} [options.maxDecompressedBatchBytes] forwarded to {@link RecordBatchDecoder} and
 *        to the legacy message set decoder
 * @param {import('../../../message/compression/expansionBudget').ExpansionBudget} [options.expansion]
 *        the answer's decompression budget, shared by every partition of the answer; a batch
 *        that does not fit it ends the block like a cut tail and sets `deferred`
 * @param {boolean} [options.compact=false] read the records block as COMPACT_RECORDS (a UVarInt of
 *        length + 1, 0 meaning null) rather than as an INT32 length. Fetch v12+ is flexible; every
 *        earlier version keeps the INT32. Only the size read changes — the record-batch loop, the
 *        CRC check and the partial-tail tolerance are shared.
 * @param {boolean} [options.keepRest=false] return `rest` with a deferred result; only a caller
 *        that decodes the rest later sets it, so no other result holds a view of the frame
 * @param {object} [into={}] the object the result's properties are set on, in the order below, and
 *        which is returned: a codec passes the partition it is decoding, so nothing is copied
 * @returns {Promise<{ messages: object[], nextBatchOffset?: string, nextBatchLeaderEpoch?: number,
 *          deferred?: true, rest?: Buffer,
 *          corruption?: { reason: string, offset: string, error: KafkaJSCorruptRecordError } }>}
 *          the decoded records; `deferred` when the budget ended the block before a complete
 *          batch, with `rest` under `keepRest`: the block's bytes from that batch on (a view of
 *          the block, not a copy), which {@link decodeRecordsBlock} decodes later;
 *          `nextBatchOffset` and `nextBatchLeaderEpoch`, the offset after the
 *          last complete magic 2 batch and its leader epoch, which a batch emptied by compaction
 *          still carries (see {@link setNextBatch}); and `corruption` naming the first corrupt
 *          complete batch or legacy message when there was one. Each property is absent
 *          otherwise. A legacy set never carries `nextBatchOffset`, and its marker's error has no
 *          `nextOffset`
 * @throws {KafkaJSPartialMessageError} when the records block claims more bytes than the answer
 *         holds, so a malformed answer is not read as an empty fetch. A null, zero or negative
 *         length still means no records, as in the Java client. This is the block's own length: a
 *         batch cut inside a correctly sized block is still tolerated, as above
 */
const decodeMessages = async (decoder, options = {}, into = {}) => {
  const messagesSize = options.compact ? decoder.readUVarInt() - 1 : decoder.readInt32()

  if (messagesSize <= 0) {
    into.messages = []
    return into
  }

  decoder.ensureReadable(messagesSize, 'FetchResponse.Records')
  return decodeRecordsBlock(decoder.readBytes(messagesSize), options, into)
}

/**
 * Decodes a records block already read whole, without its length prefix, under the rules of
 * {@link decodeMessages}; the `rest` a budget cut returned is such a block.
 * @param {Buffer} messagesBuffer the block's bytes, not empty
 * @param {object} options the {@link decodeMessages} options; `compact` is not read
 * @param {object} [into={}] as for {@link decodeMessages}
 * @returns {Promise<object>} what {@link decodeMessages} returns
 */
const decodeRecordsBlock = async (messagesBuffer, options, into = {}) => {
  const messagesDecoder = new Decoder(messagesBuffer)

  if (isLegacy(messagesBuffer, 0)) {
    return Object.assign(
      into,
      await MessageSetDecoder(messagesDecoder, messagesBuffer.length, options)
    )
  }

  const messages = []
  into.messages = messages
  let last

  while (messagesDecoder.canReadBytes(1) && !isLegacy(messagesBuffer, messagesDecoder.offset)) {
    const start = messagesDecoder.offset
    try {
      const recordBatch = await RecordBatchDecoder(messagesDecoder, options)

      // The tail of the record batches can be an incomplete record because of how maxBytes
      // works, which is not an error.
      // See https://cwiki.apache.org/confluence/display/KAFKA/A+Guide+To+The+Kafka+Protocol#AGuideToTheKafkaProtocol-FetchAPI
      if (recordBatch === CUT_TAIL) {
        break
      }

      last = recordBatch
      // push(...records) throws a RangeError above about 125 000 records
      for (const message of recordBatch.records) {
        messages.push(message)
      }
    } catch (e) {
      if (e instanceof ExpansionBudgetExhausted) {
        setNextBatch(into, last)
        into.deferred = true
        if (options.keepRest) into.rest = messagesBuffer.subarray(start)
        return into
      }

      if (e instanceof KafkaJSCorruptRecordError) {
        setNextBatch(into, last)
        into.corruption = { reason: e.reason, offset: e.offset, error: e }
        return into
      }

      throw e
    }
  }

  setNextBatch(into, last)
  return into
}

module.exports = decodeMessages
module.exports.decodeRecordsBlock = decodeRecordsBlock
