const { createErrorFromCode } = require('../../protocol/error')
const { runtimeRefusal } = require('./shareRefusal')
const {
  KafkaJSNonRetriableError,
  KafkaJSServerDoesNotSupportApiKey,
  KafkaJSSASLAuthenticationError,
  KafkaJSInvalidConfigurationError,
  KafkaJSLockTimeout,
  LOOKUP_OUTCOMES,
  endedLookupOf,
  lookupOutcomeOf,
} = require('../../errors')

/**
 * What a share membership does with a failed heartbeat, by protocol code. The action classes:
 * - `coordinator`: forget the cached coordinator, keep the membership, retry under backoff; also
 *   every retriable failure that is not a broker answer, such as a lost connection;
 * - `fence`: the member was removed, so rejoin at epoch zero with the same member ID;
 * - `unsupported`: the broker refused the API at runtime, a terminal capability failure;
 * - `fatal`: terminal for this run, never retried;
 * - `groupNotFound`: GROUP_ID_NOT_FOUND, whose meaning depends on what it answers. It ends a
 *   current membership as terminal, but is the expected answer to a member's own leave and is
 *   ignored once the membership is retired, so the membership decides, not this table.
 *
 * A broker code not listed follows its own `retriable` flag. Independent of transport retries and of the
 * fetch and acknowledgement policy.
 * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/ShareGroupHeartbeatResponse.json
 */
const MEMBERSHIP_ERRORS = Object.freeze({
  14: 'coordinator',
  15: 'coordinator',
  16: 'coordinator',
  25: 'fence',
  110: 'fence',
  35: 'unsupported',
  30: 'fatal',
  29: 'fatal',
  81: 'fatal',
  42: 'fatal',
  69: 'groupNotFound',
})

/**
 * Classifies a membership failure. Only a current membership may call this: a caller holding the
 * response of a retired membership must discard it first. A retriable failure that is not a broker
 * answer (no numeric code: a failed, closed, replaced or timed-out connection) is `coordinator`,
 * because the cached coordinator may be unusable for good, for example retired by a rebootstrap;
 * the Java client marks its coordinator unknown on a disconnect the same way. A lock timeout
 * (another caller held the broker's connect for too long) is also `coordinator`: it is not
 * retriable by flag, but a later attempt can pass.
 * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractHeartbeatRequestManager.java
 * @param {Error} error Decoded protocol or transport error.
 * @returns {'coordinator'|'fence'|'unsupported'|'fatal'|'groupNotFound'|'retry'} Membership action.
 */
const membershipAction = (error) => {
  if (MEMBERSHIP_ERRORS[error.code]) return MEMBERSHIP_ERRORS[error.code]
  if (error instanceof KafkaJSLockTimeout) return 'coordinator'
  if (error.retriable === false) return 'fatal'
  return typeof error.code === 'number' ? 'retry' : 'coordinator'
}

/**
 * Classifies a failed coordinator lookup on its own, never by the heartbeat table: the lookup's
 * retrier gives up with a non-retriable wrapper even when a later attempt could succeed, so only
 * what can never succeed ends the membership:
 * - `unsupported`: the broker cannot serve a required API (the share capability check or version
 *   negotiation);
 * - `fatal`: a SASL authentication failure, an invalid configuration, or a FindCoordinator error
 *   answer whose protocol code is not retriable, such as GROUP_AUTHORIZATION_FAILED;
 * - `coordinator`: everything else (refused or lost connections, timeouts, exhausted retries,
 *   retriable answers, no coordinator found), which keeps the membership and looks the coordinator
 *   up again under the membership's own backoff, without a deadline.
 *
 * A lookup that ended carries its outcome, which decides first: `unavailable` and `deadline` are
 * `coordinator`; `refused` is terminal, classified by its deciding error (the `cause`).
 *
 * The Java client treats a failed FindCoordinator the same way: a retriable failure backs off and
 * retries, a group authorization or other non-retriable failure is fatal.
 * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CoordinatorRequestManager.java
 * @param {Error} error What the lookup rejected with, wrappers included.
 * @returns {{action: 'coordinator'|'unsupported'|'fatal', error: Error}} The action and the error
 *   to report: for a terminal action the link that decided it (for an answer, the innermost link
 *   carrying its code, or the `lastError` of a coordinator not found), so a broker's answer keeps
 *   its code; otherwise `error` unchanged.
 */
const lookupFailure = (error) => {
  const outcome = lookupOutcomeOf(error)
  if (outcome === LOOKUP_OUTCOMES.UNAVAILABLE || outcome === LOOKUP_OUTCOMES.DEADLINE) {
    return { action: 'coordinator', error }
  }
  const terminal = terminalLink(error)
  if (terminal) return terminal
  if (outcome !== LOOKUP_OUTCOMES.REFUSED) return { action: 'coordinator', error }
  const ended = endedLookupOf(error)
  return { action: 'fatal', error: ended.cause ?? ended }
}

/**
 * The link of a lookup failure that can never succeed, as `lookupFailure` lists them.
 * @param {Error} error
 * @returns {{action: 'unsupported'|'fatal', error: Error}|null}
 */
const terminalLink = (error) => {
  const seen = new Set()
  let answer = null
  for (let link = error; link instanceof Error && !seen.has(link); link = link.cause) {
    seen.add(link)
    if (link instanceof KafkaJSServerDoesNotSupportApiKey)
      return { action: 'unsupported', error: link }
    if (link instanceof KafkaJSSASLAuthenticationError) return { action: 'fatal', error: link }
    if (link instanceof KafkaJSInvalidConfigurationError) return { action: 'fatal', error: link }
    if (typeof link.code === 'number') answer = link
    else if (typeof link.lastError?.code === 'number') answer = link.lastError
  }
  return answer && createErrorFromCode(answer.code).retriable === false
    ? { action: 'fatal', error: answer }
    : null
}

/**
 * Builds the terminal error of a membership, keeping the protocol code and the cause.
 * @param {Error} error Original failure.
 * @param {Object<number, {minVersion?: number, maxVersion: number}>|null} [versions] The coordinator's
 *   cached ApiVersions ranges (`Broker#versions`), read only for code 35.
 * @returns {Error} A non-retriable failure; code 35 becomes the share capability error naming the
 *   ShareGroupHeartbeat API with the coordinator's advertised range and this client's range, every
 *   other code a plain non-retriable wrapper.
 */
const fatalMembershipError = (error, versions) =>
  error.code === 35
    ? runtimeRefusal(error, { apiKey: 76, apiName: 'ShareGroupHeartbeat', versions })
    : new KafkaJSNonRetriableError(error, { cause: error })

/**
 * Classifies a session-level reply without borrowing the membership table. Code 133 resets only a
 * ShareFetch session; on ShareAcknowledge it is an ordinary error that still advances the epoch.
 * @param {78|79} apiKey Actual request API.
 * @param {number} code Top-level broker code.
 * @param {Object<number, {minVersion?: number, maxVersion: number}>|null} [versions] The answering
 *   broker's cached ApiVersions ranges (`Broker#versions`), read only for code 35.
 * @returns {{action: 'ok'|'reset'|'fence'|'fatal'|'retry', backoff: boolean, error: Error|null}}
 *   `reset` reopens at epoch zero and always asks for backoff here (the session decides whether a
 *   first reset is immediate); `fence` is for the membership to judge; `fatal` is terminal and
 *   never retried, and for code 35 carries both version ranges of the refused API; `retry` is
 *   paced. Every non-reset answer still advances the epoch.
 */
const sessionAction = (apiKey, code, versions) => {
  if (code === 0) return { action: 'ok', backoff: false, error: null }
  const error = createErrorFromCode(code)
  if (code === 122 || code === 123 || (code === 133 && apiKey === 78))
    return { action: 'reset', backoff: true, error }
  if (code === 25) return { action: 'fence', backoff: false, error }
  if (code === 35) {
    return {
      action: 'fatal',
      backoff: false,
      error: runtimeRefusal(error, {
        apiKey,
        apiName: apiKey === 78 ? 'ShareFetch' : 'ShareAcknowledge',
        versions,
      }),
    }
  }
  const fatal = code === 30 || (code !== -1 && error.retriable === false)
  return { action: fatal ? 'fatal' : 'retry', backoff: true, error }
}

/**
 * Creates the terminal partition failure while keeping its protocol identity.
 * @param {Error} error Classified partition failure.
 * @returns {Error} A `KafkaJSProtocolError` of the same code with `retriable` forced to false, which
 *   also overrides the table flag of code 2.
 */
const fatalFetchError = (error) => {
  const protocol = createErrorFromCode(error.code)
  protocol.retriable = false
  return protocol
}

/**
 * Classifies a ShareFetch partition error. The acknowledgement result of the same partition is
 * judged separately by {@link acknowledgementAction}.
 * @param {number} code Partition fetch error code.
 * @returns {{action: 'ok'|'move'|'refresh'|'retry'|'fatal', error: Error|null}} `move` follows a
 *   leader change, `refresh` reloads metadata and retries under backoff, `retry` only retries
 *   under backoff (unknown error -1), `fatal` ends the run.
 */
const fetchAction = (code) => {
  if (code === 0) return { action: 'ok', error: null }
  const error = createErrorFromCode(code)
  if (code === 6 || code === 74) return { action: 'move', error }
  if ([3, 100, 103, 9, 56, 78].includes(code)) return { action: 'refresh', error }
  if (code === -1) return { action: 'retry', error }
  if (code === 2 || code === 29 || error.retriable === false)
    return { action: 'fatal', error: fatalFetchError(error) }
  return { action: 'refresh', error }
}

/**
 * Classifies one acquisition's acknowledgement result, read from its own field and never inferred
 * from a fetch error.
 * @param {number} code ShareFetch `acknowledgeErrorCode` or ShareAcknowledge partition `errorCode`.
 * @returns {{result: 'ok'|'session-lost'|'rejected-by-broker', cause: Error|undefined}} Only code 0
 *   confirms; 6 and 74 mean the session lost its leader; every other code is a rejection.
 */
const acknowledgementAction = (code) => ({
  result: code === 0 ? 'ok' : code === 6 || code === 74 ? 'session-lost' : 'rejected-by-broker',
  cause: code === 0 ? undefined : createErrorFromCode(code),
})

/**
 * Classifies a send failure, timeout or closed connection without guessing whether the broker
 * applied the request.
 * @param {Error} error Original transport failure.
 * @returns {{action: 'reset', result: 'session-lost', reason: 'connection', error: Error}} Old
 *   acquisitions settle session-lost and are never accepted or resent.
 */
const transportAction = (error) => ({
  action: 'reset',
  result: 'session-lost',
  reason: 'connection',
  error,
})

module.exports = {
  MEMBERSHIP_ERRORS,
  membershipAction,
  lookupFailure,
  fatalMembershipError,
  sessionAction,
  transportAction,
  fetchAction,
  acknowledgementAction,
  fatalFetchError,
  createErrorFromCode,
}
