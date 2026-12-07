const { KafkaJSNonRetriableError } = require('../../../errors')

/**
 * Refuses a topic whose partition list is missing; only the topic list itself is nullable.
 * @param {Array<{ topic: string, partitions: number[] }>|null} topicPartitions
 * @returns {void}
 * @throws {KafkaJSNonRetriableError} when a topic has no partitions array
 */
module.exports = (topicPartitions) => {
  for (const { topic, partitions } of topicPartitions ?? []) {
    if (!Array.isArray(partitions)) {
      throw new KafkaJSNonRetriableError(
        `ElectLeaders partitions of topic "${topic}" must be an array`
      )
    }
  }
}
