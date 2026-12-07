const Long = require('./long')
const { KafkaJSNonRetriableError } = require('../errors')
const { printable } = require('./partitionId')

/** The highest offset Kafka can store: offsets are int64 on the wire. */
const MAX_OFFSET = 2n ** 63n - 1n

const DECIMAL_INTEGER = /^-?\d+$/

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
 * Checks every offset of a caller-supplied commit payload with `parseOffset` and changes nothing.
 * Entries without a `partitions` list are skipped, as the commit path skips them.
 * @param {{ partitions?: { offset?: unknown }[] }[]} topics
 * @throws {KafkaJSNonRetriableError} for the first offset `parseOffset` refuses
 */
const assertOffsets = (topics) => {
  for (const { partitions } of topics) {
    for (const { offset } of partitions || []) parseOffset(offset)
  }
}

module.exports = { parseOffset, assertOffsets }
