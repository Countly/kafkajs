const describeThrown = require('./describeThrown')
const { KafkaJSProtocolError } = require('../errors')

/**
 * Whether an error says the broker at an address could not be reached or did not speak the
 * protocol: a connection error (refused, reset, timed out while connecting, "Not connected") or an
 * invalid response frame. The callers refresh metadata or rotate the seed broker on it. A
 * connection that was open and closed under a request (`KafkaJSConnectionClosedError`) is not one:
 * the request's own retrier decides about that.
 * @param {*} error
 * @returns {boolean}
 */
const isConnectionFailure = (error) =>
  describeThrown(error, 'name') === 'KafkaJSConnectionError' ||
  describeThrown(error, 'name') === 'KafkaJSInvalidFrameError'

/** The names of the errors a lost connection raises. */
const LOSSES = new Set([
  'KafkaJSConnectionError',
  'KafkaJSConnectionClosedError',
  'KafkaJSRequestTimeoutError',
])

/**
 * Whether an error says a connection to a broker was lost: it could not be opened (refused, reset,
 * timed out while connecting), it closed under a request, or a request on it timed out. A retrier
 * that gave up on such an error counts as one. An invalid frame (`KafkaJSInvalidFrameError`) does
 * not: the peer answered, and asking again gets the same answer.
 * @param {*} error
 * @returns {boolean}
 */
const isConnectionLoss = (error) => {
  const name = describeThrown(error, 'name')
  if (name !== 'KafkaJSNumberOfRetriesExceeded') return LOSSES.has(name)
  try {
    return LOSSES.has(describeThrown(error.cause, 'name'))
  } catch {
    return false
  }
}

/**
 * Whether a connection setup failed because the broker answered ILLEGAL_SASL_STATE. Such a
 * connection cannot recover; the caller drops it before it reports `illegalSaslStateFailure`.
 * @param {*} error what the setup threw
 * @returns {boolean}
 */
const isIllegalSaslState = (error) => describeThrown(error, 'type') === 'ILLEGAL_SASL_STATE'

/**
 * Whether a failed coordinator lookup or setup may succeed when asked again: a retriable error (a
 * connection refused, reset or closed, a request timeout, ILLEGAL_SASL_STATE after the connection
 * was dropped) or a raw `ECONNREFUSED`. A discovery that spent its own retries
 * (`KafkaJSNumberOfRetriesExceeded`) or was refused (`KafkaJSGroupCoordinatorNotFound`) is not
 * retriable, so a caller's retrier never nests another budget.
 * @param {*} error what the lookup threw
 * @returns {boolean}
 */
const isRetriableSetupFailure = (error) =>
  error?.retriable === true || error?.code === 'ECONNREFUSED'

/**
 * The retriable error a setup reports for an ILLEGAL_SASL_STATE answer once it dropped the
 * connection: a fresh connection may authenticate, so the caller's retrier tries again.
 * @param {*} error the original failure, kept as `cause`
 * @returns {Error} a retriable `KafkaJSProtocolError` with code 34
 */
const illegalSaslStateFailure = (error) => {
  const failure = new KafkaJSProtocolError({
    type: 'ILLEGAL_SASL_STATE',
    code: 34,
    message: describeThrown(error),
    retriable: true,
  })
  failure.cause = error
  return failure
}

module.exports = {
  isConnectionFailure,
  isConnectionLoss,
  isIllegalSaslState,
  isRetriableSetupFailure,
  illegalSaslStateFailure,
}
