const Long = require('../../../../utils/long')
const Encoder = require('../../../encoder')
const { Produce: apiKey } = require('../../apiKeys')
const { Types } = require('../../../message/compression')
const buildRecordBatch = require('../buildRecordBatch')
const buildBatches = require('../buildBatches')
const { assertWritten } = require('../../../recordBatch/entries')
const { uvarintSize } = require('../../../recordBatch/varint')
const {
  prepareBatch,
  uncompressedSize,
  writeUncompressed,
} = require('../../../recordBatch/v0/writer')
const { KafkaJSInvariantViolation } = require('../../../../errors')

const { entriesOf } = buildRecordBatch

const UUID_SIZE = 16

/**
 * ProduceRequest (Version: 13) - flexible, request header v2, topic ids (KIP-516)
 *
 * Identical to v11/v12 except that `TopicData.Name` is replaced by `TopicData.TopicId` (uuid).
 * `TopicId`, like `Name` before it, is a `mapKey` in `ProduceRequest.json`: a v13 request must
 * carry each topic exactly once.
 * @see clients/src/main/resources/common/message/ProduceRequest.json (Apache Kafka 4.3.1)
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-516%3A+Topic+Identifiers
 *
 * @param [transactionalId=null] {string} the transactional id or null if the producer is not transactional
 * @param acks {number} see producer request v0
 * @param timeout {number} see producer request v0
 * @param [compression=CompressionTypes.None] {CompressionTypes}
 * @param [compressionLevel] {number} optional codec level
 * @param [compressionCodec] {Function} the codec factory a producer send pinned; a partition's
 *   own `compressionCodec` replaces it for that partition's batch
 * @param topicData {Array}
 * @param {Map<string, string>} topicIds topic name to topic id. `TopicId` is a `mapKey`, so each
 *   topic appears exactly once per request - which `src/producer/sendMessages.js` already
 *   guarantees by grouping every partition of a topic into one entry. (Fetch is the opposite:
 *   `FetchRequest.json` marks neither key, so duplicate topic entries are legal there.)
 */
module.exports = ({
  acks,
  timeout,
  transactionalId = null,
  producerId = Long.fromInt(-1),
  producerEpoch = 0,
  compression = Types.None,
  compressionLevel,
  compressionCodec,
  topicData,
  topicIds,
}) => ({
  apiKey,
  apiVersion: 13,
  apiName: 'Produce',
  expectResponse: () => acks !== 0,
  encode: async () => {
    const encodePartitions = partitionsEncoder(compression, compressionLevel, compressionCodec)
    const { topics, sizeBound } = await buildBatches({
      topicData,
      transactionalId,
      compression,
      encodePartition: (data) =>
        encodePartitions({ ...data, transactionalId, producerId, producerEpoch }),
      topicKey: (topic) => requireTopicId(topicIds, topic),
    })

    // Everything is written straight into this one encoder, sized for it, so each record batch is
    // copied once.
    const encoder = new Encoder(sizeBound)
    writeBody(encoder, { transactionalId, acks, timeout, topics }, ({ recordBatch }) => {
      encoder.writeUVarInt(recordBatch.size() + 1).writeEncoder(recordBatch)
    })
    return encoder
  },
  // Only an uncompressed request: the sizes of its batches are known before any is written.
  encodeFramed:
    compression === Types.None
      ? (header) =>
          encodeUncompressed(header, {
            acks,
            timeout,
            transactionalId,
            producerId,
            producerEpoch,
            topicData,
            topicIds,
          })
      : undefined,
})

/**
 * Writes the request's body, the one definition of its layout.
 * @param {Encoder} encoder
 * @param {object} body
 * @param {?string} body.transactionalId
 * @param {number} body.acks
 * @param {number} body.timeout
 * @param {{ key: string, batches: { partition: number }[] }[]} body.topics
 * @param {(batch: object) => void} writeRecords writes a batch's compact length and its bytes
 * @returns {void}
 */
const writeBody = (encoder, { transactionalId, acks, timeout, topics }, writeRecords) => {
  encoder
    .writeUVarIntString(transactionalId)
    .writeInt16(acks)
    .writeInt32(timeout)
    .writeUVarInt(topics.length + 1)

  for (const { key, batches } of topics) {
    encoder.writeUuid(key).writeUVarInt(batches.length + 1)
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
 * @returns {Encoder} the header and the body
 * @throws {Error} what `encode` throws for the same request
 */
const encodeUncompressed = (
  header,
  { acks, timeout, transactionalId, producerId, producerEpoch, topicData, topicIds }
) => {
  const idLength = Buffer.byteLength(transactionalId ?? '')
  let size = header.length + uvarintSize(idLength + 1) + idLength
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
    size += UUID_SIZE + uvarintSize(batches.length + 1) + 1
    topics.push({ key: requireTopicId(topicIds, topic), batches })
  }

  const frame = Buffer.allocUnsafe(size)
  const encoder = Encoder.wrap(frame)
  encoder.offset = header.copy(frame)
  writeBody(encoder, { transactionalId, acks, timeout, topics }, ({ batch, batchSize }) => {
    encoder.writeUVarInt(batchSize + 1)
    const end = encoder.offset + batchSize
    writeUncompressed(frame.subarray(encoder.offset, end), batch)
    encoder.offset = end
  })
  assertWritten(frame, encoder.offset)
  return encoder
}

/**
 * @param {Map<string, string>} topicIds
 * @param {string} topic
 * @returns {string} the topic's id
 * @throws {import('../../../../errors').KafkaJSInvariantViolation} when `topic` has no id - callers
 *   (`Broker#produce`'s v13 cap) never reach this codec without one for every topic, so this can
 *   only mean a caller bypassed that cap; an all-zero uuid would otherwise go out on the wire
 *   silently instead.
 */
const requireTopicId = (topicIds, topic) => {
  const topicId = topicIds.get(topic)

  if (topicId === undefined) {
    throw new KafkaJSInvariantViolation(
      `Produce v13 request is missing a topic id for topic "${topic}"`
    )
  }

  return topicId
}

const partitionsEncoder =
  (compression, compressionLevel, compressionCodec) =>
  async ({
    partition,
    messages,
    transactionalId,
    firstSequence,
    producerId,
    producerEpoch,
    compressionCodec: own,
  }) => {
    const recordBatch = await buildRecordBatch({
      compression,
      compressionLevel,
      compressionCodec: own ?? compressionCodec,
      messages,
      transactionalId,
      firstSequence,
      producerId,
      producerEpoch,
    })

    return { partition, recordBatch }
  }

module.exports.schema = {
  api: 'Produce',
  version: 13,
  direction: 'request',
  fields: [
    { name: 'TransactionalId', type: 'string', versions: '3+', nullable: true },
    { name: 'Acks', type: 'int16', versions: '0+' },
    { name: 'TimeoutMs', type: 'int32', versions: '0+' },
    { name: 'TopicData', type: '[]TopicProduceData', versions: '0+' },
    { name: 'TopicData.TopicId', type: 'uuid', versions: '13+' },
    { name: 'TopicData.PartitionData', type: '[]PartitionProduceData', versions: '0+' },
    { name: 'TopicData.PartitionData.Index', type: 'int32', versions: '0+' },
    { name: 'TopicData.PartitionData.Records', type: 'records', versions: '0+', nullable: true },
  ],
}
