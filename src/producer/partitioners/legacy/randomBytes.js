const { randomBytes } = require('crypto')
const { KafkaJSNonRetriableError } = require('../../../errors')

const MAX_BYTES = 65536

/**
 * Cryptographically random bytes, limited to the entropy one call may draw.
 * @param {number} size how many bytes
 * @returns {Buffer}
 * @throws {KafkaJSNonRetriableError} when `size` is above 65536
 */
module.exports = (size) => {
  if (size > MAX_BYTES) {
    throw new KafkaJSNonRetriableError(
      `Byte length (${size}) exceeds the max number of bytes of entropy available (${MAX_BYTES})`
    )
  }

  return randomBytes(size)
}
