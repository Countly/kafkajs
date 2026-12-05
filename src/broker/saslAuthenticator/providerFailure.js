const { isNativeError } = require('util').types
const {
  KafkaJSNonRetriableError,
  KafkaJSOAuthBearerProviderError,
  KafkaJSSASLAuthenticationError,
} = require('../../errors')
const { helperOutcome } = require('../../oauth/tokenCache')
const { chainClass } = require('./failure')

/** Programming errors and non-retriable library errors: a retry would fail the same way. */
const TERMINAL_CLASSES = [
  KafkaJSNonRetriableError,
  TypeError,
  RangeError,
  ReferenceError,
  SyntaxError,
]

const TERMINAL_TEXT = 'SASL OAUTHBEARER: the OAuth bearer token provider failed'
const TRANSIENT_TEXT = 'SASL OAUTHBEARER: the OAuth bearer token provider failed and may be retried'

/**
 * Decides whether a provider failure can pass on a retry. Trust comes from provenance, never from
 * a name or message. An error a shipped helper built is judged by what the helper recorded (private
 * set membership), whatever its class. Any other error is terminal only as a native error with an
 * own data `retriable` of `false`, or whose prototype chain holds a terminal class. Nothing here
 * runs a supplier getter or Proxy trap, and a Proxy or non-error is never terminal.
 * @param {*} error whatever the provider threw or rejected with
 * @returns {boolean} true when retrying cannot cure it
 */
const isTerminal = (error) => {
  const outcome = helperOutcome(error)
  if (outcome) return outcome === 'final'
  if (!isNativeError(error)) return false
  if (Object.getOwnPropertyDescriptor(error, 'retriable')?.value === false) return true
  return chainClass(error, TERMINAL_CLASSES) !== undefined
}

/**
 * Builds the library's own error for a failed token provider. Neither the thrown value nor its text
 * is kept, so no provider-supplied data can reach a log, an event or a crash report.
 * @param {*} error whatever the provider threw or rejected with
 * @returns {KafkaJSSASLAuthenticationError|KafkaJSOAuthBearerProviderError} non-retriable for a
 *   terminal failure, retriable for any other
 */
const providerFailure = (error) =>
  isTerminal(error)
    ? new KafkaJSSASLAuthenticationError(TERMINAL_TEXT)
    : new KafkaJSOAuthBearerProviderError(TRANSIENT_TEXT)

module.exports = { providerFailure }
