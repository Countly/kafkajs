/**
 * Publishes one leader hint as an answer to a request written just now would, through the
 * production publication: the topic id is the cached one and the write is the current lifecycle's.
 * @param {import('../src/cluster')|import('../src/cluster/brokerPool')} owner a cluster or its pool
 * @param {{ topic: string, partition: number, leaderId: number, leaderEpoch: number }} hint
 * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>} [nodeEndpoints]
 * @returns {number} how many partitions moved, 0 or 1
 */
const publishHint = (owner, hint, nodeEndpoints = []) => {
  const pool = owner.brokerPool ?? owner
  const topicId = pool.metadataCache.topicId(hint.topic) ?? null
  return pool.publishLeaderHints([hint], nodeEndpoints, {
    write: pool.hintWrite(),
    topicIds: new Map([[hint.topic, topicId]]),
  })
}

const HINTED_TOPIC = 'hinted-topic'
const HINTED_PARTITIONS = 8

/**
 * Publishes one answer carrying `endpoints` (at most 8), whose hints move partition i of a topic
 * only hints use to the node of endpoint i, one epoch past the cached one. The first call caches
 * the topic, with no leader, in the pool's own cache.
 * @param {import('../src/cluster')|import('../src/cluster/brokerPool')} owner a cluster or its pool
 * @param {Array<{ nodeId: number, host?: string, port?: number, rack?: string|null }>} endpoints
 * @returns {number} how many partitions moved
 */
const hintEndpoints = (owner, endpoints) => {
  const pool = owner.brokerPool ?? owner
  const cache = pool.metadataCache
  if (cache.leaderEpoch(HINTED_TOPIC, 0) === -1) {
    const partitionMetadata = Array.from({ length: HINTED_PARTITIONS }, (_, partitionId) => ({
      partitionErrorCode: 0,
      partitionId,
      leader: -1,
      leaderEpoch: 0,
    }))
    cache.update({
      brokers: [],
      topicMetadata: [{ topicErrorCode: 0, topic: HINTED_TOPIC, topicId: null, partitionMetadata }],
    })
  }
  const hints = endpoints.map(({ nodeId }, partition) => ({
    topic: HINTED_TOPIC,
    partition,
    leaderId: nodeId,
    leaderEpoch: cache.leaderEpoch(HINTED_TOPIC, partition) + 1,
  }))
  return pool.publishLeaderHints(hints, endpoints, {
    write: pool.hintWrite(),
    topicIds: new Map([[HINTED_TOPIC, null]]),
  })
}

module.exports = { publishHint, hintEndpoints }
