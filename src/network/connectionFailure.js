const describeThrown = require('./describeThrown')
const { KafkaJSProtocolError, lookupOutcomeOf } = require('../errors')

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

/** Node's documented X509 certificate error codes (the "X509 certificate error codes" of `tls`). */
const CERTIFICATE_ERRORS = new Set([
  'UNABLE_TO_GET_ISSUER_CERT',
  'UNABLE_TO_GET_CRL',
  'UNABLE_TO_DECRYPT_CERT_SIGNATURE',
  'UNABLE_TO_DECRYPT_CRL_SIGNATURE',
  'UNABLE_TO_DECODE_ISSUER_PUBLIC_KEY',
  'CERT_SIGNATURE_FAILURE',
  'CRL_SIGNATURE_FAILURE',
  'CERT_NOT_YET_VALID',
  'CERT_HAS_EXPIRED',
  'CRL_NOT_YET_VALID',
  'CRL_HAS_EXPIRED',
  'ERROR_IN_CERT_NOT_BEFORE_FIELD',
  'ERROR_IN_CERT_NOT_AFTER_FIELD',
  'ERROR_IN_CRL_LAST_UPDATE_FIELD',
  'ERROR_IN_CRL_NEXT_UPDATE_FIELD',
  'OUT_OF_MEM',
  'DEPTH_ZERO_SELF_SIGNED_CERT',
  'SELF_SIGNED_CERT_IN_CHAIN',
  'UNABLE_TO_GET_ISSUER_CERT_LOCALLY',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
  'CERT_CHAIN_TOO_LONG',
  'CERT_REVOKED',
  'INVALID_CA',
  'PATH_LENGTH_EXCEEDED',
  'INVALID_PURPOSE',
  'CERT_UNTRUSTED',
  'CERT_REJECTED',
  'HOSTNAME_MISMATCH',
])

/**
 * Whether a connection failure came from the TLS layer: the broker's certificate was rejected (a
 * documented X509 code, or `ERR_TLS_*` such as a host name mismatch) or the handshake failed in
 * OpenSSL (`ERR_SSL_*`). Such a broker answered at its address. A code Node or OpenSSL adds later
 * reads as not TLS, which only costs one rebootstrap.
 * @param {*} error
 * @returns {boolean}
 */
const isTlsFailure = (error) => {
  const code = describeThrown(error, 'code')
  return CERTIFICATE_ERRORS.has(code) || code.startsWith('ERR_SSL_') || code.startsWith('ERR_TLS_')
}

/**
 * Whether a broker could not be reached at its address: a connection failure (refused, reset, DNS,
 * connect timeout, closed before it answered, invalid frame) that is not a TLS one. The
 * all-brokers-unavailable rebootstrap counts only these: a broker that rejects the credentials,
 * fails the TLS handshake or answers with any other error is reachable, and a rebootstrap to the
 * same seed list cannot fix it.
 * @param {*} error
 * @returns {boolean}
 */
const isBrokerUnreachable = (error) => isConnectionFailure(error) && !isTlsFailure(error)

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
 * was dropped) or a raw `ECONNREFUSED` not marked non-retriable. A lookup that ended (any lookup
 * outcome: spent, timed out or refused) is not, whatever code it copied, so a caller's retrier
 * never nests another budget.
 * @param {*} error what the lookup threw
 * @returns {boolean}
 */
const isRetriableSetupFailure = (error) =>
  lookupOutcomeOf(error) === null &&
  (error?.retriable === true || (error?.code === 'ECONNREFUSED' && error?.retriable !== false))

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
  isBrokerUnreachable,
  isConnectionFailure,
  isConnectionLoss,
  isIllegalSaslState,
  isRetriableSetupFailure,
  illegalSaslStateFailure,
}
