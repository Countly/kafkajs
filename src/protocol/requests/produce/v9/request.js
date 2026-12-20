const Long = require('../../../../utils/long')
const Encoder = require('../../../encoder')
const { Produce: apiKey } = require('../../apiKeys')
const { Types } = require('../../../message/compression')
const buildRecordBatch = require('../buildRecordBatch')

/**
 * ProduceRequest (Version: 9) — flexible (KIP-482), request header v2
 *
 * TransactionalId => COMPACT_NULLABLE_STRING
 * Acks => INT16
 * TimeoutMs => INT32
 * TopicData => COMPACT_ARRAY
 *   Name => COMPACT_STRING
 *   PartitionData => COMPACT_ARRAY
 *     Index => INT32
 *     Records => COMPACT_NULLABLE_RECORDS
 *     TAG_BUFFER
 *   TAG_BUFFER
 * TAG_BUFFER
 *
 * The record batch itself is built exactly as the classic versions build it (`buildRecordBatch`,
 * shared with `../v3/request`) — only its framing changes, from an INT32-length `BYTES` field to
 * `COMPACT_NULLABLE_RECORDS`: the compact length (`size() + 1`, an unsigned varint) followed by
 * the same bytes, written straight out of the batch's own encoder with no intermediate copy.
 * @see https://kafka.apache.org/43/design/protocol
 * @see clients/src/main/resources/common/message/ProduceRequest.json (Apache Kafka 4.3.1)
 *
 * @param [transactionalId=null] {string} the transactional id or null if the producer is not transactional
 * @param acks {number} see producer request v0
 * @param timeout {number} see producer request v0
 * @param [compression=CompressionTypes.None] {CompressionTypes}
 * @param [compressionLevel] {number} optional codec level
 * @param [compressionCodec] {Function} the codec factory a producer send pinned; a partition's
 *   own `compressionCodec` replaces it for that partition's batch
 * @param topicData {Array}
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
}) => ({
  apiKey,
  apiVersion: 9,
  apiName: 'Produce',
  expectResponse: () => acks !== 0,
  encode: async () => {
    const encodePartitions = partitionsEncoder(compression, compressionLevel, compressionCodec)
    // Every partition compresses at once. Each topic then awaits its own batches in order, so the
    // bytes, and the first failure in topic then partition order, are those of a serial encode.
    const pending = topicData.map(({ partitions }) =>
      partitions.map((data) =>
        encodePartitions({ ...data, transactionalId, producerId, producerEpoch })
      )
    )
    await Promise.allSettled(pending.flat())

    // Everything is written straight into this one encoder, so each record batch is copied once.
    const encoder = new Encoder()
      .writeUVarIntString(transactionalId)
      .writeInt16(acks)
      .writeInt32(timeout)
      .writeUVarInt(topicData.length + 1)

    for (let i = 0; i < topicData.length; i++) {
      await encodeTopic(encoder, topicData[i].topic, pending[i])
    }

    return encoder.writeTaggedFields()
  },
})

const encodeTopic = async (encoder, topic, pending) => {
  const encodedPartitions = []

  for (const batch of pending) {
    encodedPartitions.push(await batch)
  }

  encoder.writeUVarIntString(topic).writeUVarInt(encodedPartitions.length + 1)
  for (const { partition, recordBatch } of encodedPartitions) {
    encoder
      .writeInt32(partition)
      .writeUVarInt(recordBatch.size() + 1)
      .writeEncoder(recordBatch)
      .writeTaggedFields()
  }
  encoder.writeTaggedFields()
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
  version: 9,
  direction: 'request',
  fields: [
    { name: 'TransactionalId', type: 'string', versions: '3+', nullable: true },
    { name: 'Acks', type: 'int16', versions: '0+' },
    { name: 'TimeoutMs', type: 'int32', versions: '0+' },
    { name: 'TopicData', type: '[]TopicProduceData', versions: '0+' },
    { name: 'TopicData.Name', type: 'string', versions: '0-12' },
    { name: 'TopicData.PartitionData', type: '[]PartitionProduceData', versions: '0+' },
    { name: 'TopicData.PartitionData.Index', type: 'int32', versions: '0+' },
    { name: 'TopicData.PartitionData.Records', type: 'records', versions: '0+', nullable: true },
  ],
}
