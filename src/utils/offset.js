const Long = require('./long')
const { KafkaJSNonRetriableError } = require('../errors')
const { parsePartitionId, printable, MAX_PARTITION } = require('./partitionId')

/** The highest offset Kafka can store: offsets are int64 on the wire. */
const MAX_OFFSET = 2n ** 63n - 1n

const DECIMAL_INTEGER = /^-?\d+$/

/**
 * Checks an optional committed leader epoch: `undefined` stays omitted, `null` normalizes to `-1`
 * (unknown epoch on the wire), and any other value must be an integer from `-1` to `2^31 - 1`.
 * @param {unknown} leaderEpoch
 * @returns {number|undefined}
 * @throws {KafkaJSNonRetriableError} when the value is not a valid leader epoch
 */
const parseLeaderEpoch = (leaderEpoch) => {
  if (leaderEpoch === undefined) return undefined
  if (leaderEpoch === null) return -1
  if (!Number.isInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > MAX_PARTITION) {
    throw new KafkaJSNonRetriableError(
      `Invalid leaderEpoch, expected an integer from -1 to ${MAX_PARTITION}, received ${printable(leaderEpoch)}`
    )
  }
  return leaderEpoch
}

/**
 * Reads an offset a caller supplied. Only a safe-integer number, a bigint, a `Long` (an object whose
 * `value` is a bigint, as in kafkajs 2.2.4) and a string of an optional minus sign and digits are
 * read. Anything else, such as `NaN`, a fraction, a number above 2^53 - 1, `'1e3'`, `' 12'`,
 * `'0x10'`, a boolean or an array, is refused instead of being read as a different number the way
 * `Long.fromValue` would. The sign is not checked here: the caller decides which negative values
 * are sentinels.
 * @param {string|number|bigint|Long} offset
 * @returns {Long}
 * @throws {KafkaJSNonRetriableError} `Invalid offset, expected a long received …` for any other
 *   value, and for one above the signed int64 range
 */
const parseOffset = (offset) => {
  const isDecimalString = typeof offset === 'string' && DECIMAL_INTEGER.test(offset)
  let value = null
  if (typeof offset === 'bigint') {
    value = offset
  } else if (typeof offset === 'object' && offset !== null && typeof offset.value === 'bigint') {
    value = offset.value
  } else if (isDecimalString || Number.isSafeInteger(offset)) {
    value = BigInt(offset)
  }

  if (value === null || value > MAX_OFFSET) {
    throw new KafkaJSNonRetriableError(
      `Invalid offset, expected a long received ${printable(offset)}`
    )
  }
  return new Long(value)
}

/**
 * Reads an offset a caller asks to commit: `parseOffset`, and a negative value is refused too.
 * @param {string|number|bigint|Long} offset
 * @returns {Long}
 * @throws {KafkaJSNonRetriableError} `Invalid offset, expected a long received …` for a value
 *   `parseOffset` refuses, `Offset must not be a negative number` for a negative one
 */
const parseCommitOffset = (offset) => {
  const parsed = parseOffset(offset)
  if (parsed.lessThan(0)) {
    throw new KafkaJSNonRetriableError('Offset must not be a negative number')
  }
  return parsed
}

/**
 * Checks and copies a caller-supplied commit payload in one pass, so what is sent is exactly what
 * was checked: each topic entry and partition cell is copied, and each offset is read once from
 * its copy and refused unless `parseCommitOffset` accepts it. A primitive offset keeps the form
 * the caller gave, as the `commit_offsets` event shows it; an object (a `Long`) is replaced by the
 * checked `Long`, so the caller cannot change it afterwards. The caller's objects are not changed.
 * A topic entry without a `partitions` list is kept with an empty one.
 * @param {{ partitions?: { offset?: unknown }[] }[]} topics
 * @returns {{ partitions: { offset: unknown }[] }[]} fresh entries and cells
 * @throws {KafkaJSNonRetriableError} for the first offset `parseCommitOffset` refuses
 */
const checkedCommitTopics = (topics) =>
  topics.map((entry) => {
    const copy = { ...entry }
    copy.partitions = (copy.partitions || []).map((cell) => {
      const fresh = { ...cell }
      fresh.partition = parsePartitionId(fresh.partition)
      const parsed = parseCommitOffset(fresh.offset)
      if (typeof fresh.offset === 'object') fresh.offset = parsed
      const epoch = parseLeaderEpoch(fresh.leaderEpoch)
      if (epoch !== undefined) fresh.leaderEpoch = epoch
      return fresh
    })
    return copy
  })

module.exports = { parseOffset, parseCommitOffset, parseLeaderEpoch, checkedCommitTopics }
