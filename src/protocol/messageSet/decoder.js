const Long = require('../../utils/long')
const Decoder = require('../decoder')
const MessageDecoder = require('../message/decoder')
const {
  COMPRESSION_CODEC_MASK,
  decompressBounded,
  lookupCodecByAttributes,
} = require('../message/compression')
const { DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES } = require('../../constants')
const { RECORD_CEILING_BYTES } = require('../recordBatch/v0/decoder')
const { ExpansionBudgetExhausted } = require('../message/compression/expansionBudget')
const {
  KafkaJSCorruptRecordError,
  KafkaJSPartialMessageError,
  KafkaJSUnsupportedMagicByteInMessageSet,
} = require('../../errors')

// An entry's offset and size, before its message.
const ENTRY_OVERHEAD = 12

/**
 * Decodes a legacy message set in wire order. Each message gets its CRC-32 checked before it is
 * decoded, and each compressed message is checked, bounded and counted before its entries are
 * decoded: the wrapper's CRC, then the output bound, then the record ceiling, then the CRC of
 * every inner message as it is decoded. On return, the primary decoder advances past the set.
 *
 * A partial tail ends the set and returns the preceding complete messages, and so does a record
 * batch (magic 2) after the set. A message that is all here and impossible (a bad CRC, size or
 * magic) ends it too, but is not swallowed and does not reject the response: the messages before it
 * are returned with a `corruption` marker naming it, so the valid partitions of the same response
 * are not thrown away with it. A compressed message is all or nothing: when its CRC, its stream,
 * its size or any inner message is bad (cut short, of an unsupported magic or compressed itself),
 * none of its messages is returned and the marker carries the wrapper's offset, which is also the
 * offset a corrupt inner message is reported at (magic 1 inner offsets are relative until the
 * whole wrapper is read).
 *
 * MessageSet => [Offset MessageSize Message]
 *  Offset => int64
 *  MessageSize => int32
 *  Message => Bytes
 *
 * @param {Decoder} primaryDecoder positioned at the set, or its size prefix when size is omitted
 * @param {?number} [size=null] the set's byte length; omission reads its int32 size prefix
 * @param {object} [options]
 * @param {boolean} [options.checkCrcs=true] verify the CRC-32 of every message, wrapper and inner
 *   (Java's `check.crcs`); with `false` the structural checks below still apply
 * @param {number} [options.maxDecompressedBatchBytes=1073741824] the output bound for each
 *   compressed message, forwarded as maxOutputLength to the codec; it also sets the record ceiling
 *   of each compressed message, `max(1, floor(bytes / 512))` inner messages
 * @param {import('../message/compression/expansionBudget').ExpansionBudget} [options.expansion]
 *   the answer's expansion budget, charged `RECORD_CEILING_BYTES` for every message, inner ones
 *   included; a message that does not fit it ends the set like a partial tail and sets `deferred`
 * @param {boolean} [options.keepRest=false] return `rest` with a deferred result
 * @returns {Promise<{ messages: object[], deferred?: true, rest?: Buffer, corruption?: {
 *   reason: string, offset: string, error: KafkaJSCorruptRecordError } }>} complete messages
 *   before any partial tail, deferred or corrupt message, in wire order; `deferred` when the budget
 *   ended the set, with `rest` under `keepRest`: the set's bytes from the message that did not fit
 *   on (a view, not a copy), and `corruption` when a message was corrupt; each absent otherwise
 * @throws {KafkaJSNotImplemented} when the selected optional codec is unavailable
 */
module.exports = async (
  primaryDecoder,
  size = null,
  {
    checkCrcs = true,
    maxDecompressedBatchBytes = DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES,
    expansion,
    keepRest = false,
  } = {}
) => {
  const messages = []
  const recordLimit = Math.max(1, Math.floor(maxDecompressedBatchBytes / RECORD_CEILING_BYTES))
  const messageSetSize = size || primaryDecoder.readInt32()
  const messageSetDecoder = primaryDecoder.slice(messageSetSize)
  let corruption
  let rest = null

  while (messageSetDecoder.offset < messageSetSize) {
    let wrapper = null
    const start = messageSetDecoder.offset

    try {
      const message = EntryDecoder(messageSetDecoder, checkCrcs)
      const codec = lookupCodecByAttributes(message.attributes)

      if (codec) {
        wrapper = message
        const buffer = expansion
          ? await expansion.decompress(
              codec,
              message.attributes,
              message.value,
              maxDecompressedBatchBytes,
              (output) => {
                // A wrapper past the record ceiling is corrupt whatever the budget, so it is
                // judged now: EntriesDecoder halts it.
                const count = countEntries(output)
                return count > recordLimit ? 0 : count * RECORD_CEILING_BYTES
              }
            )
          : await decompressBounded(
              codec,
              message.attributes,
              message.value,
              maxDecompressedBatchBytes
            )
        // push(...entries) throws a RangeError above about 125 000 entries
        for (const entry of EntriesDecoder(new Decoder(buffer), message, recordLimit, checkCrcs)) {
          messages.push(entry)
        }
      } else {
        if (expansion) expansion.charge(RECORD_CEILING_BYTES)
        messages.push(message)
      }
    } catch (e) {
      if (e.name === 'KafkaJSPartialMessageError') {
        // We tried to decode a partial message, it means that minBytes
        // is probably too low
        break
      }

      if (e instanceof ExpansionBudgetExhausted) {
        rest = messageSetDecoder.buffer.subarray(start)
        break
      }

      if (e.name === 'KafkaJSUnsupportedMagicByteInMessageSet') {
        // Received a MessageSet and a RecordBatch on the same response, the cluster is probably
        // upgrading the message format from 0.10 to 0.11. Stop processing this message set to
        // receive the full record batch on the next request
        break
      }

      if (e instanceof KafkaJSCorruptRecordError) {
        if (wrapper) e.offset = wrapper.offset
        corruption = { reason: e.reason, offset: e.offset, error: e }
        break
      }

      throw e
    }
  }

  primaryDecoder.forward(messageSetSize)
  if (corruption) return { messages, corruption }
  if (!rest) return { messages }
  return keepRest ? { messages, deferred: true, rest } : { messages, deferred: true }
}

/**
 * Counts the entries of a decompressed legacy wrapper from their size fields alone, before any is
 * decoded, so the budget can charge for them first. Each entry is decoded within its size, so the
 * count is the number of entries the decoder meets. A cut or impossible entry is counted and ends
 * the count; {@link EntriesDecoder} judges it.
 * @param {Buffer} buffer the decompressed inner messages
 * @returns {number} the entries the buffer starts, at least one when it is not empty
 */
const countEntries = (buffer) => {
  let count = 0
  let offset = 0
  while (offset < buffer.length) {
    count++
    if (buffer.length - offset < ENTRY_OVERHEAD) break
    const size = buffer.readInt32BE(offset + 8)
    if (size < 0) break
    offset += ENTRY_OVERHEAD + size
  }
  return count
}

/**
 * Decodes the inner messages of one compressed legacy message and rebases magic 1 offsets on the
 * wrapper's offset.
 * @param {Decoder} decoder over the decompressed inner messages
 * @param {object} compressedMessage the wrapper
 * @param {number} recordLimit the most inner messages the wrapper may hold
 * @param {boolean} checkCrcs verify the CRC-32 of each inner message
 * @returns {object[]} the inner messages, in wire order
 * @throws {KafkaJSCorruptRecordError} with reason `count`, the wrapper's offset and `limit`, before
 *   any inner message is decoded when the wrapper holds more than `recordLimit`; with reason
 *   `length` when there is no inner message at all, as in Java; and the inner message's own error
 *   otherwise
 */
const EntriesDecoder = (decoder, compressedMessage, recordLimit, checkCrcs) => {
  if (countEntries(decoder.buffer) > recordLimit) {
    throw new KafkaJSCorruptRecordError(
      `Compressed message holds more than the ${recordLimit} inner messages that maxDecompressedBatchBytes allows`,
      { reason: 'count', offset: compressedMessage.offset, limit: recordLimit }
    )
  }

  const messages = []

  while (decoder.offset < decoder.buffer.length) {
    messages.push(InnerEntryDecoder(decoder, compressedMessage, checkCrcs))
  }

  if (messages.length === 0) {
    throw new KafkaJSCorruptRecordError('Compressed message holds no inner messages', {
      reason: 'length',
      offset: compressedMessage.offset,
    })
  }

  if (compressedMessage.magicByte > 0 && compressedMessage.offset >= 0) {
    const compressedOffset = Long.fromValue(compressedMessage.offset)
    const lastMessageOffset = Long.fromValue(messages[messages.length - 1].offset)
    const baseOffset = compressedOffset.subtract(lastMessageOffset)

    for (const message of messages) {
      message.offset = Long.fromValue(message.offset).add(baseOffset).toString()
    }
  }

  return messages
}

/**
 * Decodes one message inside a compressed message that has been read whole. Nothing here is a
 * partial tail or a format change: the compressed message is complete, so a message cut short, one
 * with a magic other than 0 or 1 and one that is compressed itself are corruption of the compressed
 * message. Java refuses a compressed inner message; it reads one cut short as the end of the
 * stream and keeps the messages before it, which this decoder does not: that result would carry
 * wrong rebased offsets and, for a first message, loop on the same offset.
 * @param {Decoder} decoder over the decompressed inner messages
 * @param {object} compressedMessage the wrapper
 * @param {boolean} checkCrcs verify the CRC-32 of the message
 * @returns {object} the inner message
 * @throws {KafkaJSCorruptRecordError} with the wrapper's offset: reason `length` for a message cut
 *   short, `magic` for a magic other than 0 or 1, `decompression` for a compressed message, and the
 *   message's own error otherwise
 */
const InnerEntryDecoder = (decoder, compressedMessage, checkCrcs) => {
  const refuse = (message, reason, cause) =>
    new KafkaJSCorruptRecordError(message, { reason, offset: compressedMessage.offset, cause })
  let message

  try {
    message = EntryDecoder(decoder, checkCrcs)
  } catch (e) {
    if (e instanceof KafkaJSPartialMessageError) {
      throw refuse('Compressed message ends inside an inner message', 'length', e)
    }

    if (e instanceof KafkaJSUnsupportedMagicByteInMessageSet) {
      throw refuse('Inner message magic 2 is not 0 or 1', 'magic', e)
    }

    throw e
  }

  if ((message.attributes & COMPRESSION_CODEC_MASK) !== 0) {
    throw refuse('Inner messages must not be compressed', 'decompression')
  }

  return message
}

/**
 * Decodes one message set entry: its offset, its size and the message.
 * @param {Decoder} decoder positioned at the entry's offset
 * @param {boolean} checkCrcs verify the CRC-32 of the message
 * @returns {object} the message with its entry `offset`, `size`, `crc` and `magicByte`
 * @throws {KafkaJSPartialMessageError} when the entry's offset, size or message is cut short
 * @throws {KafkaJSUnsupportedMagicByteInMessageSet} for magic 2, a record batch
 * @throws {KafkaJSCorruptRecordError} for a message that is complete and impossible
 */
const EntryDecoder = (decoder, checkCrcs) => {
  if (!decoder.canReadInt64()) {
    throw new KafkaJSPartialMessageError(
      `Tried to decode a partial message: There isn't enough bytes to read the offset`
    )
  }

  const offset = decoder.readInt64().toString()

  if (!decoder.canReadInt32()) {
    throw new KafkaJSPartialMessageError(
      `Tried to decode a partial message: There isn't enough bytes to read the message size`
    )
  }

  const size = decoder.readInt32()
  return MessageDecoder(offset, size, decoder, { checkCrcs })
}
