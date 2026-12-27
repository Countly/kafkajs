const randomBytes = require('./randomBytes')
const IdleTopics = require('../idleTopics')
const RackPreference = require('../rackPreference')
const { register } = require('../builtIn')

// Based on the java client 0.10.2
// https://github.com/apache/kafka/blob/0.10.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/DefaultPartitioner.java

/**
 * A cheap way to deterministically convert a number to a positive value. When the input is
 * positive, the original value is returned. When the input number is negative, the returned
 * positive value is the original value bit AND against 0x7fffffff which is not its absolutely
 * value.
 */
const toPositive = (x) => x & 0x7fffffff

/**
 * The default partitioning strategy:
 *  - If a partition is specified in the message, use it
 *  - If no partition is specified but a key is present choose a partition based on a hash of the key
 *  - If no partition or key is present choose a partition in a round-robin fashion, over the
 *    partitions that have a leader - or, once the producer opted in with `rackAware` and a
 *    `rackId` (KIP-1123), over those whose leader is in that rack when any is
 *
 * The producer attaches its private context to the partition function this returns, as it does to
 * every built-in partitioner; a record with a partition or a key never reads a rack.
 *
 * Only a keyless record gives its topic a round-robin counter, which `IdleTopics` drops after
 * 300000 ms without one; the topic's next keyless record starts from a new random value.
 * @param {(key: Buffer|string) => number} murmur2 the key hash
 * @returns {import('../../../../types').ICustomPartitioner} a `createPartitioner`
 */
module.exports = (murmur2) => () => {
  /** @type {IdleTopics<{ value: number, usedAt: number }>} */
  const counters = new IdleTopics()
  const racks = new RackPreference()

  /**
   * Moves a topic's round-robin counter on, creating it at a random value when the topic has none.
   * @param {string} topic
   * @returns {number} the counter's new value, made positive
   */
  const next = (topic) => {
    const now = performance.now()
    const counter =
      counters.get(topic) ??
      counters.add(topic, { value: randomBytes(32).readUInt32BE(0), usedAt: now }, now)
    counter.usedAt = now
    return toPositive(++counter.value)
  }

  const partitioner = ({ topic, partitionMetadata, message }) => {
    const numPartitions = partitionMetadata.length

    if (message.partition !== null && message.partition !== undefined) {
      return message.partition
    }

    if (message.key !== null && message.key !== undefined) {
      return toPositive(murmur2(message.key)) % numPartitions
    }

    const eligiblePartitions = racks.eligible(partitionMetadata)
    if (eligiblePartitions.length > 0) {
      return eligiblePartitions[next(topic) % eligiblePartitions.length].partitionId
    }

    // no partitions are available, give a non-available partition
    return next(topic) % numPartitions
  }

  /**
   * The producer's seam: called once with its private context.
   * @param {{ rackOf: (nodeId: number) => string|undefined, rackId?: string,
   *   rackAware?: boolean }} context
   * @returns {void}
   */
  partitioner.attach = (context) => racks.attach(context)
  return register(partitioner)
}
