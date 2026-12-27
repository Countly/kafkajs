const { Types } = require('../../message/compression')

/** Batches compressed at once: libuv's default threadpool size, which the built-in codecs share. */
const CONCURRENCY = 4

/** Most bytes a Produce request spends outside its batches, per request, topic and partition. */
const REQUEST_FRAMING = 17 // transactional id prefix, acks, timeout, topic count, tagged fields
const TOPIC_FRAMING = 22 // name prefix or uuid, partition count, tagged fields
const PARTITION_FRAMING = 10 // index, records length, tagged fields

/**
 * Starts `build` for each item in order, with at most `limit` running at once. Once any build
 * fails, no further item starts: every earlier item has already started, so the first failure in
 * item order is still found.
 * @param {object[]} items
 * @param {(item: object) => Promise<*>} build
 * @param {number} limit
 * @returns {Promise<*>[]} one promise per item; one never started never settles
 */
const startInOrder = (items, build, limit) => {
  const slots = items.map(() => {
    const slot = {}
    slot.promise = new Promise((resolve, reject) => Object.assign(slot, { resolve, reject }))
    slot.promise.catch(() => {}) // a failure past the first one in order is never awaited
    return slot
  })
  let next = 0
  let failed = false
  const startNext = () => {
    if (failed || next >= items.length) return
    const slot = slots[next]
    build(items[next++]).then(
      (value) => {
        slot.resolve(value)
        startNext()
      },
      (error) => {
        failed = true
        slot.reject(error)
      }
    )
  }
  for (let i = 0; i < limit; i++) startNext()
  return slots.map(({ promise }) => promise)
}

/**
 * Builds the record batches of a Produce request, a few at a time when they are compressed, and
 * returns them by topic in request order. It rejects with the first failure in topic then
 * partition order as soon as everything before it has succeeded, without waiting for later
 * batches. `topicKey`, when given, runs once a topic's batches are built and before the next
 * topic's are awaited, so its failure takes the same place in that order.
 * @param {object} options
 * @param {{ topic: string, partitions: object[] }[]} options.topicData
 * @param {?string} options.transactionalId
 * @param {number} options.compression
 * @param {(partitionData: object) => Promise<{ partition: number, recordBatch: object }>} options.encodePartition
 * @param {(topic: string) => *} [options.topicKey] what the request writes for the topic
 * @returns {Promise<{ topics: { key: *, batches: { partition: number, recordBatch: object }[] }[],
 *   sizeBound: number }>} `sizeBound`: at least the request body's bytes
 */
module.exports = async ({
  topicData,
  transactionalId,
  compression,
  encodePartition,
  topicKey = (topic) => topic,
}) => {
  const items = topicData.flatMap(({ partitions }) => partitions)
  const limit = compression === Types.None || items.length <= 1 ? 1 : CONCURRENCY
  const pending = startInOrder(items, encodePartition, limit)

  let sizeBound = REQUEST_FRAMING + Buffer.byteLength(transactionalId ?? '')
  let index = 0
  const topics = []
  for (const { topic, partitions } of topicData) {
    const batches = []
    for (let i = 0; i < partitions.length; i++) {
      const batch = await pending[index++]
      sizeBound += PARTITION_FRAMING + batch.recordBatch.size()
      batches.push(batch)
    }
    sizeBound += TOPIC_FRAMING + Buffer.byteLength(topic ?? '')
    topics.push({ key: topicKey(topic), batches })
  }

  return { topics, sizeBound }
}
