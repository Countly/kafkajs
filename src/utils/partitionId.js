const { KafkaJSNonRetriableError } = require('../errors')

/** The highest partition id Kafka can name: partitions are int32 on the wire. */
const MAX_PARTITION = 2 ** 31 - 1

const DECIMAL_PARTITION = /^\d+$/

/**
 * @param {unknown} value
 * @returns {string} the value as text, or its type when it cannot be converted
 */
const printable = (value) => {
  try {
    return String(value)
  } catch (_) {
    return typeof value
  }
}

/**
 * Whether a value is an integer from 0 to 2^31 - 1, as a partition or broker id on the wire. A
 * numeric string such as `'0'`, `NaN`, a fraction or a negative number is not.
 * @param {unknown} value
 * @returns {boolean}
 */
const isPartitionId = (value) => Number.isInteger(value) && value >= 0 && value <= MAX_PARTITION

/**
 * Parses a partition id that may be either an integer or a decimal integer string (as
 * `uncommittedOffsets()` produces), returning the integer or `null` when invalid. Rejects empty
 * strings, whitespace, signs, fractions, booleans, `null`, `NaN` and values outside 0..2^31 - 1.
 * @param {unknown} value
 * @returns {number|null}
 */
const tryParsePartitionId = (value) => {
  if (isPartitionId(value)) return value
  if (typeof value === 'string' && DECIMAL_PARTITION.test(value)) {
    const parsed = Number(value)
    if (isPartitionId(parsed)) return parsed
  }
  return null
}

/**
 * Checks and normalizes a partition id that may be a number or a decimal integer string.
 * @param {unknown} partition
 * @returns {number}
 * @throws {KafkaJSNonRetriableError} when it is not a whole partition id
 */
const parsePartitionId = (partition) => {
  const parsed = tryParsePartitionId(partition)
  if (parsed === null) {
    throw new KafkaJSNonRetriableError(
      `Invalid partition, expected a number received ${printable(partition)}`
    )
  }
  return parsed
}

/**
 * Checks that a value is a Kafka partition id (see `isPartitionId`).
 * @param {unknown} partition
 * @returns {void}
 * @throws {KafkaJSNonRetriableError} when it is not a partition id
 */
const assertPartitionId = (partition) => {
  if (!isPartitionId(partition)) {
    throw new KafkaJSNonRetriableError(
      `Invalid partition, expected a number received ${printable(partition)}`
    )
  }
}

module.exports = {
  assertPartitionId,
  isPartitionId,
  parsePartitionId,
  tryParsePartitionId,
  printable,
  MAX_PARTITION,
}
