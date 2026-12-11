const { NEVER, pollUntil } = require('../src/producer/__tests__/fixtures/bounded')

/** The most `waitForFullIsr` waits, the same bound `createTopic` uses for its own waits. */
const FULL_ISR_MAX_WAIT_MS = 30000
const FULL_ISR_POLL_MS = 100

/**
 * The partitions of a topic that are not ready for a write acknowledged by every replica.
 * @param {{ partitions: Array<{ partitionId: number, leader: number, replicas: number[],
 *   isr: number[] }> }} topicMetadata one topic of `admin.fetchTopicMetadata`
 * @returns {Array<{ partition: number, leader: number, replicas: number[], isr: number[] }>} each
 *   partition without a leader, or whose in-sync set is smaller than its replica set
 */
const replicaGaps = ({ partitions }) =>
  partitions
    .filter(({ leader, replicas, isr }) => leader < 0 || isr.length < replicas.length)
    .map(({ partitionId, leader, replicas, isr }) => ({
      partition: partitionId,
      leader,
      replicas,
      isr,
    }))

/**
 * Waits until every partition of `topic` has a leader and all its replicas in sync. A write with
 * acks -1 to a fresh topic waits for the follower's first fetch, which can outlast a short request
 * timeout and make a plain producer send the same batch twice.
 * @param {{ fetchTopicMetadata: Function }} admin a connected admin client
 * @param {string} topic
 * @param {object} [options]
 * @param {AbortSignal} [options.signal] stops the wait
 * @param {number} [options.maxWaitMs=30000]
 * @returns {Promise<void>}
 * @throws {Error} naming the topic, each partition and its replicas and in-sync set when they did
 *   not catch up within `maxWaitMs`
 */
const waitForFullIsr = async (
  admin,
  topic,
  { signal = NEVER, maxWaitMs = FULL_ISR_MAX_WAIT_MS } = {}
) => {
  let gaps = []
  try {
    await pollUntil(
      signal,
      maxWaitMs,
      async () => {
        const {
          topics: [metadata],
        } = await admin.fetchTopicMetadata({ topics: [topic] })
        gaps = replicaGaps(metadata)
        return gaps.length === 0
      },
      { delayMs: FULL_ISR_POLL_MS, label: `The replicas of topic "${topic}"` }
    )
  } catch (error) {
    if (gaps.length === 0) throw error
    const detail = gaps
      .map(
        ({ partition, leader, replicas, isr }) =>
          `partition ${partition} leader ${leader} replicas [${replicas}] in sync [${isr}]`
      )
      .join('; ')
    throw new Error(`${error.message}; not in sync: ${detail}`, { cause: error })
  }
}

module.exports = { replicaGaps, waitForFullIsr }
