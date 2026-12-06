const crc32 = require('../crc32')
const {
  KafkaJSCorruptRecordError,
  KafkaJSPartialMessageError,
  KafkaJSUnsupportedMagicByteInMessageSet,
} = require('../../errors')

const V0Decoder = require('./v0/decoder')
const V1Decoder = require('./v1/decoder')

// Crc, magic, attributes, key length and value length: the smallest legacy message (Java's
// LegacyRecord.RECORD_OVERHEAD_V0). A smaller size cannot hold a message.
const MIN_MESSAGE_BYTES = 14
const CRC_BYTES = 4
// A record batch after a message set: the cluster is changing the message format
const RECORD_BATCH_MAGIC = 2

const BODY_DECODERS = { 0: V0Decoder, 1: V1Decoder }

/**
 * Decodes one legacy (magic 0 or 1) message.
 *
 * The CRC-32 covers every byte after the CRC field: the magic byte, attributes, timestamp, key
 * and value, as in Java's `LegacyRecord.computeChecksum`. It is judged once the magic byte is known
 * to be 0 or 1, so the first bytes of a record batch that follows a message set (the cluster
 * changing format) still end the set as an unsupported magic and are never read as a bad CRC. Any
 * other magic is corruption, as in Java's `ByteBufferLogInputStream`, whatever `checkCrcs` says.
 *
 * @param {string} offset the message's offset, a decimal string
 * @param {number} size the message's byte length, from the set entry's size field
 * @param {import('../decoder')} decoder positioned at the message's CRC
 * @param {object} [options]
 * @param {boolean} [options.checkCrcs=true] verify the CRC-32 (Java's `check.crcs`)
 * @returns {object} the message with its entry `offset`, `size`, `crc` and `magicByte`
 * @throws {KafkaJSCorruptRecordError} with reason `length` for a size below the smallest message,
 *   with reason `magic` for a magic byte outside 0 to 2 (a negative one included), and with reason
 *   `checksum` for a CRC that does not match; each carries the message's `offset`
 * @throws {KafkaJSPartialMessageError} when fewer than `size` bytes remain
 * @throws {KafkaJSUnsupportedMagicByteInMessageSet} for magic 2, a record batch
 */
module.exports = (offset, size, decoder, { checkCrcs = true } = {}) => {
  if (size < MIN_MESSAGE_BYTES) {
    throw new KafkaJSCorruptRecordError(
      `Legacy message size ${size} is below the minimum of ${MIN_MESSAGE_BYTES} bytes`,
      { reason: 'length', offset }
    )
  }

  // Don't decrement decoder.offset because slice is already considering the current
  // offset of the decoder
  const remainingBytes = Buffer.byteLength(decoder.slice(size).buffer)

  if (remainingBytes < size) {
    throw new KafkaJSPartialMessageError(
      `Tried to decode a partial message: remainingBytes(${remainingBytes}) < messageSize(${size})`
    )
  }

  const crc = decoder.readInt32()
  const covered = checkCrcs ? decoder.slice(size - CRC_BYTES) : null
  const magicByte = decoder.readInt8()
  const decodeBody = BODY_DECODERS[magicByte]

  if (decodeBody === undefined) {
    if (magicByte === RECORD_BATCH_MAGIC) {
      throw new KafkaJSUnsupportedMagicByteInMessageSet(
        `Unsupported MessageSet message version, magic byte: ${magicByte}`
      )
    }

    throw new KafkaJSCorruptRecordError(`Message magic ${magicByte} is not 0, 1 or 2`, {
      reason: 'magic',
      offset,
    })
  }

  if (checkCrcs) {
    const computed = crc32(covered)

    if (computed !== crc) {
      throw new KafkaJSCorruptRecordError(
        `Message CRC-32 mismatch: expected ${crc}, computed ${computed}`,
        { reason: 'checksum', offset }
      )
    }
  }

  return Object.assign({ offset, size, crc, magicByte }, decodeBody(decoder))
}
