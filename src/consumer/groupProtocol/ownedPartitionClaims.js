const Encoder = require('../../protocol/encoder')
const { KafkaJSNonRetriableError } = require('../../errors')
const { readAssignmentRows } = require('../assignmentRows')

/**
 * The partitions the joined members report owning, as the group leader reads them before it asks
 * an assigner for a cooperative plan, and the one check that plan must pass. It applies to every
 * plan, whichever assigner made it.
 *
 * The leader reads only each subscription's `OwnedPartitions` (a version-0 subscription claims
 * nothing): no `GenerationId`, no userData and no protocol name. Which of several claimants keeps
 * a partition is the assigner's choice, since only the assigner can read its own metadata. Member
 * ids are compared in the form the request writes them (`Encoder.sentForm`).
 *
 * - R1: a partition may be in only one member's assignment.
 * - R2: a partition that some member claims may go only to a member that claims it.
 *
 * Everything else passes: withholding a partition, giving an unclaimed partition to any one
 * member, and keeping a partition with any one of its claimants. A plan that passes gives each
 * partition to at most one member, and every other claimant finds it missing from its own
 * assignment, revokes it and rejoins, so no member starts on a partition another still holds.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol
 * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java
 */
class OwnedPartitionClaims {
  /**
   * @param {Iterable<{ memberId: string,
   *   ownedPartitions?: Array<{topic: string, partitions: number[]}>|null }>} members one entry per
   *   joined member, with the owned partitions its subscription reported
   */
  constructor(members) {
    /**
     * Topic, then partition, to its one claimant's id, or to a set once a second member claims it.
     * @type {Map<string, Map<number, string|Set<string>>>}
     */
    this.claimants = new Map()

    for (const { memberId, ownedPartitions } of members) {
      const member = Encoder.sentForm(memberId)

      for (const { topic, partitions } of ownedPartitions || []) {
        if (!partitions || partitions.length === 0) continue
        let byPartition = this.claimants.get(topic)
        if (byPartition === undefined) this.claimants.set(topic, (byPartition = new Map()))

        for (const partition of partitions) {
          const claimed = byPartition.get(partition)
          if (claimed === undefined) byPartition.set(partition, member)
          else if (typeof claimed === 'string') {
            if (claimed !== member) byPartition.set(partition, new Set([claimed, member]))
          } else claimed.add(member)
        }
      }
    }
  }

  /**
   * Refuses a plan that breaks R1 or R2.
   *
   * Precedence and cost: when called from the leader's SyncGroup path, the shared outgoing plan
   * boundary has already captured, frozen, decoded, and checked every row for null topics with
   * partitions, and passes `decodedRows` here so each assignment is decoded only once (O(total
   * assigned partitions) across the plan). Direct callers that omit `decodedRows` decode each row
   * on demand and still enforce the null-topic `TypeError` before R1/R2.
   *
   * @param {Array<{ memberId: string, memberAssignment: Buffer|null }>} plan the rows the leader
   *   sends, with member ids in their written form; every topic row of each assignment is
   *   checked, repeated rows included
   * @param {Array<{ version: number, topics: Array<{ topic: string|null, partitions: number[]|null }>|null,
   *   userData: Buffer|null }|null>} [decodedRows] pre-decoded rows aligned with `plan`, reused so
   *   assignment bytes are not parsed twice
   * @returns {void}
   * @throws {TypeError} when a row assigns partitions under a null topic name
   * @throws {KafkaJSNonRetriableError} naming the topic, the partition, the receiving member, the
   *   member that also receives it or still owns it, and every member that claims it
   * @throws {import('../../errors').KafkaJSPartialMessageError} for a truncated assignment
   */
  assertPlan(plan, decodedRows = null) {
    /** @type {Map<string, Map<number, string>>} */
    const holders = new Map()

    for (let index = 0; index < plan.length; index++) {
      const { memberId, memberAssignment } = plan[index]
      const rows =
        decodedRows !== null
          ? decodedRows[index]
          : Buffer.isBuffer(memberAssignment)
            ? readAssignmentRows(memberAssignment)
            : null

      for (const { topic, partitions } of (rows && rows.topics) || []) {
        if (!partitions || partitions.length === 0) continue
        if (topic === null) {
          throw new TypeError(
            `Assignment for member "${memberId}" names a null topic with partitions [${partitions.join(', ')}]; every assigned topic row must name a topic`
          )
        }
        let held = holders.get(topic)
        if (held === undefined) holders.set(topic, (held = new Map()))
        const claimed = this.claimants.get(topic)

        for (const partition of partitions) {
          const claimants = claimed?.get(partition)
          const holder = held.get(partition)
          if (holder !== undefined && holder !== memberId) {
            throw refusal(topic, partition, memberId, `${holder} is assigned it too`, claimants)
          }
          held.set(partition, memberId)

          if (claimants !== undefined && !isClaimant(claimants, memberId)) {
            const owners = sorted(claimants)
            throw refusal(
              topic,
              partition,
              memberId,
              `${owners.join(' and ')} still ${owners.length === 1 ? 'owns' : 'own'} it`
            )
          }
        }
      }
    }
  }
}

/**
 * @param {string|Set<string>} claimants
 * @param {string} memberId
 * @returns {boolean}
 */
const isClaimant = (claimants, memberId) =>
  typeof claimants === 'string' ? claimants === memberId : claimants.has(memberId)

/**
 * @param {string|Set<string>} claimants
 * @returns {string[]} the claimants' ids in ascending order
 */
const sorted = (claimants) => (typeof claimants === 'string' ? [claimants] : [...claimants].sort())

/**
 * @param {string} topic
 * @param {number} partition
 * @param {string} memberId
 * @param {string} reason
 * @param {string|Set<string>} [claimants] named after the reason when given
 * @returns {KafkaJSNonRetriableError}
 */
const refusal = (topic, partition, memberId, reason, claimants) =>
  new KafkaJSNonRetriableError(
    `Cooperative rebalance would assign ${topic}-${partition} to ${memberId} while ${reason}${
      claimants === undefined ? '' : `, and ${sorted(claimants).join(', ')} report owning it`
    }; leave a partition out of every assignment until its owner has revoked it`
  )

module.exports = OwnedPartitionClaims
