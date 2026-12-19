const { KafkaJSSASLAuthenticationError } = require('../../errors')

// Bound both the framing copy and subsequent mechanism-specific text parsing.
module.exports = (bytes) => {
  if (bytes?.length > 65536) {
    throw new KafkaJSSASLAuthenticationError('SASL response exceeds 65536 bytes')
  }
  return bytes
}
