/** The header that marks a warm-up record, so a read-back can leave it out. */
const WARM_UP_HEADER = 'kafkajs-test-warm-up'

/** The most a warm-up waits for every partition's acknowledgement. */
const WARM_UP_MAX_WAIT_MS = 30000

/**
 * Whether a record is one `warmUpTopic` wrote.
 * @param {{ headers?: Record<string, unknown>|null }} record as a fetch or `readLog` returns it
 * @returns {boolean}
 */
const isWarmUp = ({ headers }) => headers != null && Object.hasOwn(headers, WARM_UP_HEADER)

/**
 * Writes one record with acks -1 to every partition of a fresh replicated topic and waits for each
 * acknowledgement. The first acks -1 write to a new partition waits for its followers' first
 * fetch, which can take most of a second; taking it here keeps it out of a test's own write under
 * a short request timeout. Metadata cannot show that wait: KRaft creates a partition with every
 * active replica already in sync.
 * @param {{ send: Function }} producer a connected idempotent producer with a generous request
 *   timeout, so the warm-up itself can neither time out early nor write twice
 * @param {string} topic
 * @param {number} partitions
 * @param {object} [options]
 * @param {number} [options.maxWaitMs=30000] the bound of the whole warm-up
 * @returns {Promise<{ durationMs: number }>} how long the warm-up took
 * @throws {Error} naming the topic and the partition whose write failed, or the partitions not
 *   acknowledged within `maxWaitMs`
 */
const warmUpTopic = async (
  producer,
  topic,
  partitions,
  { maxWaitMs = WARM_UP_MAX_WAIT_MS } = {}
) => {
  const startedAt = performance.now()
  const pending = new Set()
  const writes = Array.from({ length: partitions }, async (_, partition) => {
    pending.add(partition)
    try {
      await producer.send({
        topic,
        acks: -1,
        messages: [{ partition, value: 'warm-up', headers: { [WARM_UP_HEADER]: '1' } }],
      })
    } catch (error) {
      throw new Error(
        `The warm-up write to "${topic}" partition ${partition} failed: ${error.message}`,
        { cause: error }
      )
    }
    pending.delete(partition)
  })
  let timer
  const expired = new Promise((_, reject) => {
    timer = setTimeout(
      () =>
        reject(
          new Error(
            `The warm-up of "${topic}" was not acknowledged within ${maxWaitMs} ms; partitions pending: [${[...pending]}]`
          )
        ),
      maxWaitMs
    )
  })
  try {
    await Promise.race([Promise.all(writes), expired])
  } finally {
    clearTimeout(timer)
  }
  return { durationMs: performance.now() - startedAt }
}

module.exports = { WARM_UP_HEADER, isWarmUp, warmUpTopic }
