const Long = require('../../../../utils/long')
const Encoder = require('../../../encoder')
const { Produce: apiKey } = require('../../apiKeys')
const { Types } = require('../../../message/compression')
const buildRecordBatch = require('../buildRecordBatch')

/**
 * Produce Request (Version: 3) => transactional_id acks timeout [topic_data]
 *   transactional_id => NULLABLE_STRING
 *   acks => INT16
 *   timeout => INT32
 *   topic_data => topic [data]
 *     topic => STRING
 *     data => partition record_set
 *       partition => INT32
 *       record_set => RECORDS
 */

/**
 * @param [transactionalId=null] {String} The transactional id or null if the producer is not transactional
 * @param acks {Integer} See producer request v0
 * @param timeout {Integer} See producer request v0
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
  apiVersion: 3,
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
      .writeString(transactionalId)
      .writeInt16(acks)
      .writeInt32(timeout)
      .writeInt32(topicData.length)

    for (let i = 0; i < topicData.length; i++) {
      await encodeTopic(encoder, topicData[i].topic, pending[i])
    }

    return encoder
  },
})

const encodeTopic = async (encoder, topic, pending) => {
  const encodedPartitions = []

  for (const batch of pending) {
    encodedPartitions.push(await batch)
  }

  encoder.writeString(topic).writeInt32(encodedPartitions.length)
  for (const { partition, recordBatch } of encodedPartitions) {
    encoder.writeInt32(partition).writeInt32(recordBatch.size()).writeEncoder(recordBatch)
  }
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
