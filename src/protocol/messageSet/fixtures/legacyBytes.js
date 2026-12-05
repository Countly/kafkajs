/**
 * Legacy (magic 0 and 1) message set bytes for the decoder specs, written with the message
 * encoders and the codecs' own libraries, so a spec can damage exactly one byte of exactly one
 * message and keep every other checksum valid.
 */
const Encoder = require('../../encoder')
const MessageProtocol = require('../../message')
const { TYPES, COMPRESSORS } = require('../../message/compression/fixtures/compressedBatch')

/**
 * @param {number|string} offset
 * @param {Encoder|Buffer} message
 * @returns {Buffer} one message set entry: the offset, the message size and the message
 */
const entryOf = (offset, message) => {
  const bytes = Buffer.isBuffer(message) ? message : message.buffer
  return new Encoder().writeInt64(offset).writeInt32(bytes.length).writeBuffer(bytes).buffer
}

/**
 * @param {0|1} magic
 * @param {number} n
 * @returns {Encoder} an uncompressed message with a CRC-valid key `k<n>` and value `v<n>`
 */
const plain = (magic, n) =>
  MessageProtocol({ version: magic })({ timestamp: 1, key: `k${n}`, value: `v${n}` })

/**
 * @param {Encoder} message
 * @returns {Buffer} the message's bytes with the last byte changed, so its CRC no longer matches
 *   while its structure still decodes (the last byte is a value byte of a message from `plain`)
 */
const flipped = (message) => {
  const bytes = Buffer.from(message.buffer)
  bytes[bytes.length - 1] ^= 0xff
  return bytes
}

/**
 * @param {Encoder} message a message from `plain`
 * @param {number} magic the signed byte to write where the magic byte is, after the CRC
 * @returns {Buffer} the message's bytes with that magic; the CRC is not recomputed, which a decoder
 *   that reads the magic before the CRC never notices
 */
const withMagic = (message, magic) => {
  const bytes = Buffer.from(message.buffer)
  bytes.writeInt8(magic, 4)
  return bytes
}

/**
 * @param {0|1} magic
 * @param {number} leaves how many messages
 * @param {number} [corruptAt] the index of one message whose CRC is made wrong
 * @returns {Buffer} the entries of an uncompressed inner message set at the offsets 0..leaves-1
 */
const innerEntries = (magic, leaves, corruptAt = -1) =>
  Buffer.concat(
    Array.from({ length: leaves }, (_, i) =>
      entryOf(i, i === corruptAt ? flipped(plain(magic, i)) : plain(magic, i))
    )
  )

/**
 * @param {object} options
 * @param {0|1} options.magic the magic of the wrapper
 * @param {'gzip'|'snappy'|'lz4'|'zstd'} [options.codec='gzip']
 * @param {Buffer} [options.inner] the inner entries, compressed by `codec`
 * @param {Buffer} [options.value] replaces the compressed value of the wrapper; its CRC is valid
 * @param {string} [options.offset='1000'] the wrapper's offset
 * @param {boolean} [options.damaged=false] change the last byte of the wrapper, so its own CRC is
 *   wrong and the end of its compressed stream is damaged
 * @returns {Promise<Buffer>} one message set entry holding a compressed wrapper
 */
const wrapperEntry = async ({
  magic,
  codec = 'gzip',
  inner,
  value,
  offset = '1000',
  damaged = false,
}) => {
  const wrapper = MessageProtocol({ version: magic })({
    compression: TYPES[codec],
    timestamp: 1,
    key: null,
    value: value ?? (await COMPRESSORS[codec](inner)),
  })
  return entryOf(offset, damaged ? flipped(wrapper) : wrapper)
}

module.exports = { entryOf, plain, flipped, withMagic, innerEntries, wrapperEntry }
