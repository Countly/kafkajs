/**
 * The partitions of a topic the client's metadata names without a leader. Nothing can be asked
 * about them until one is elected: neither their records nor their first and last offsets.
 * @param {object} cluster
 * @param {string} topic
 * @returns {Set<number>}
 */
module.exports = (cluster, topic) =>
  new Set(
    cluster
      .findTopicPartitionMetadata(topic)
      .filter(({ leader }) => leader < 0)
      .map(({ partitionId }) => partitionId)
  )
