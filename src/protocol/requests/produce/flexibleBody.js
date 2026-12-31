const Encoder = require('../../encoder')
const { entriesOf } = require('./buildRecordBatch')
const { assertWritten } = require('../../recordBatch/entries')
const { uvarintSize } = require('../../recordBatch/varint')
const { prepareBatch, uncompressedSize, writeUncompressed } = require('../../recordBatch/v0/writer')

/**
 * @param {?string} value
 * @returns {number} the bytes `Encoder#writeUVarIntString` writes for `value`
 */
const compactStringSize = (value) => {
  const length = value == null ? 0 : Buffer.byteLength(value)
  return uvarintSize(length + 1) + length
}

/**
 * Writes the body of a Produce v11-v13 request, the one definition of its layout. The versions
 * differ only in what keys a topic: its name up to v12, its id from v13.
 * @param {Encoder} encoder
 * @param {object} body
 * @param {?string} body.transactionalId
 * @param {number} body.acks
 * @param {number} body.timeout
 * @param {{ key: string, batches: { partition: number }[] }[]} body.topics
 * @param {{ write: (encoder: Encoder, key: string) => Encoder }} topicKey
 * @param {(batch: object) => void} writeRecords writes a batch's compact length and its bytes
 * @returns {void}
 */
const writeBody = (encoder, { transactionalId, acks, timeout, topics }, topicKey, writeRecords) => {
  encoder
    .writeUVarIntString(transactionalId)
    .writeInt16(acks)
    .writeInt32(timeout)
    .writeUVarInt(topics.length + 1)

  for (const { key, batches } of topics) {
    topicKey.write(encoder, key).writeUVarInt(batches.length + 1)
    for (const batch of batches) {
      encoder.writeInt32(batch.partition)
      writeRecords(batch)
      encoder.writeTaggedFields()
    }
    encoder.writeTaggedFields()
  }

  encoder.writeTaggedFields()
}

/**
 * Encodes an uncompressed request after `header` in one buffer of exactly their size: every size
 * is taken first, then each record batch is written in its place.
 * @param {Buffer} header the frame's bytes before the body
 * @param {object} request the fields of the request, as the codec takes them
 * @param {{ of: (topic: string) => string, size: (key: string) => number,
 *   write: (encoder: Encoder, key: string) => Encoder }} topicKey what the version writes for a
 *   topic, and its bytes
 * @returns {Encoder} the header and the body
 * @throws {Error} what `encode` throws for the same request
 */
const encodeUncompressed = (
  header,
  { acks, timeout, transactionalId, producerId, producerEpoch, topicData },
  topicKey
) => {
  let size = header.length + compactStringSize(transactionalId)
  size += 2 + 4 + uvarintSize(topicData.length + 1) + 1

  const topics = []
  for (const { topic, partitions } of topicData) {
    const batches = []
    for (const { partition, messages, firstSequence } of partitions) {
      const batch = prepareBatch({
        entries: entriesOf(messages),
        producerId,
        producerEpoch,
        firstSequence,
        transactional: !!transactionalId,
      })
      const batchSize = uncompressedSize(batch)
      size += 4 + uvarintSize(batchSize + 1) + batchSize + 1
      batches.push({ partition, batch, batchSize })
    }
    const key = topicKey.of(topic)
    size += topicKey.size(key) + uvarintSize(batches.length + 1) + 1
    topics.push({ key, batches })
  }

  const frame = Buffer.allocUnsafe(size)
  const encoder = Encoder.wrap(frame)
  encoder.offset = header.copy(frame)
  const body = { transactionalId, acks, timeout, topics }
  writeBody(encoder, body, topicKey, ({ batch, batchSize }) => {
    encoder.writeUVarInt(batchSize + 1)
    const end = encoder.offset + batchSize
    writeUncompressed(frame.subarray(encoder.offset, end), batch)
    encoder.offset = end
  })
  assertWritten(frame, encoder.offset)
  return encoder
}

module.exports = { writeBody, encodeUncompressed, compactStringSize }
