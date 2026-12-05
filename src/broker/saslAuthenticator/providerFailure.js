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
 * a name or message. Any error that is not a shipped helper's is terminal only as a native error
 * with an own data `retriable` of `false`, or whose prototype chain holds a terminal class. Nothing
 * here runs a supplier getter or Proxy trap, and a Proxy or non-error is never terminal.
 * @param {*} error whatever the provider threw or rejected with, not built by a shipped helper
 * @returns {boolean} true when retrying cannot cure it
 */
const isTerminal = (error) => {
  if (!isNativeError(error)) return false
  if (Object.getOwnPropertyDescriptor(error, 'retriable')?.value === false) return true
  return chainClass(error, TERMINAL_CLASSES) !== undefined
}

/**
 * Builds the library's own error for a failed token provider. The thrown value and its text are
 * never kept, so no provider-supplied data can reach a log, an event or a crash report. An error a
 * shipped helper built is judged by what the helper recorded (private identity, whatever its class)
 * and adds the diagnostic text the helper minted for it, read from a private record and never from
 * the error's `message`, which a wrapper can rewrite.
 * @param {*} error whatever the provider threw or rejected with
 * @returns {KafkaJSSASLAuthenticationError|KafkaJSOAuthBearerProviderError} non-retriable for a
 *   terminal failure, retriable for any other
 */
const providerFailure = (error) => {
  const built = helperOutcome(error)
  const final = built ? built.final : isTerminal(error)
  const detail = built ? `: ${built.text}` : ''
  return final
    ? new KafkaJSSASLAuthenticationError(`${TERMINAL_TEXT}${detail}`)
    : new KafkaJSOAuthBearerProviderError(`${TRANSIENT_TEXT}${detail}`)
}

module.exports = { providerFailure }
