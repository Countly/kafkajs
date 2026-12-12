const createRetry = require('../retry')
const { isConnectionLoss } = require('../network/connectionFailure')
const {
  KafkaJSConnectionError,
  KafkaJSDeliveryTimeout,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSLockTimeout,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSProtocolError,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
  spentBudgetOf,
} = require('../errors')

/**
 * The transient failures passes ended with: their attempt's retrier asks again on each. A failure
 * one broker's connection gave several lookups may be marked by one and read by another; that is
 * safe because only failures the retrier itself retries (`createRetry.isRetriable`) are marked,
 * and the mark only tells the registry that it came out of a pass rather than a guard or a cancel.
 */
const transientEnds = new WeakSet()

/**
 * The failures of one FindCoordinator pass over the brokers, and how the pass ends when no broker
 * named a coordinator. A failure is transient when the retrier would ask again on it
 * (`createRetry.isRetriable`); a broker lock that timed out counts as a connection that could not
 * be made in time. Any other failure (an error answer such as GROUP_AUTHORIZATION_FAILED, a
 * rejected login, a programming error) is permanent and decides the lookup.
 *
 * Connecting to a broker is not a FindCoordinator failure: it never becomes `lastError`, and a
 * connection retrier that gave up on a transient failure (spent retries or `retry.maxTotalTime`)
 * is a spent budget, not a refusal.
 */
class LookupFailures {
  /**
   * Whether a pass ended with `error` as its transient failure (`end`), so the attempt's retrier
   * asks again on it, as `createRetry.isRetriable` counts it, even without `retriable: true` (a
   * plain error from a throwing socket write).
   * @param {*} error
   * @returns {boolean}
   */
  static isTransientEnd(error) {
    return error !== null && typeof error === 'object' && transientEnds.has(error)
  }

  /**
   * @param {object} [options]
   * @param {boolean} [options.ownsBudgets=false] a pass ended by a spent connection budget ends
   *   with a lookup-owned copy marked with its outcome; otherwise with the connection error itself
   */
  constructor({ ownsBudgets = false } = {}) {
    this.ownsBudgets = ownsBudgets
    this.last = undefined
    this.refusal = undefined
    this.permanent = undefined
    this.unreachable = undefined
    this.unready = undefined
    this.other = undefined
    this.spentDial = undefined
  }

  /**
   * Records what one broker's FindCoordinator attempt ended with.
   * @param {*} error
   * @param {number|string} [nodeId]
   * @returns {*} the failure as the pass counts it: a lock timeout becomes a retriable
   *   `KafkaJSConnectionError` over it, anything else is `error`
   */
  record(error, nodeId) {
    const failure = this.classify(error, nodeId)
    this.last = failure
    return failure
  }

  /**
   * Records what connecting to a broker ended with, before any FindCoordinator was written to it.
   * @param {*} error
   * @returns {void}
   */
  recordDial(error) {
    const spent = spentBudgetOf(error)
    if (spent !== null) this.spentDial = { error, ...spent }
    else this.classify(error)
  }

  /**
   * @private
   * @param {*} error
   * @param {number|string} [nodeId]
   * @returns {*} the failure as the pass counts it
   */
  classify(error, nodeId) {
    const failure =
      error instanceof KafkaJSLockTimeout
        ? new KafkaJSConnectionError(
            `Broker ${nodeId ?? ''} could not be connected in time: ${error.message}`,
            { cause: error }
          )
        : error
    if (!createRetry.isRetriable(failure)) {
      this.permanent ??= failure
      if (failure instanceof KafkaJSProtocolError) this.refusal ??= failure
    } else if (isConnectionLoss(failure)) this.unreachable = failure
    else if (failure instanceof KafkaJSProtocolError) this.unready = failure
    else this.other = failure
    return failure
  }

  /** @returns {boolean} whether a permanent failure decided the pass */
  get decided() {
    return this.permanent !== undefined
  }

  /**
   * Ends a pass in which no broker named a coordinator. A permanent failure decides it: it throws
   * `KafkaJSGroupCoordinatorNotFound` with `cause` the first non-retriable error answer, else the
   * first permanent failure, `lastError` the last FindCoordinator failure, and the outcome
   * `refused`. Otherwise a spent connection budget ends it (see `ownsBudgets`), else the last
   * transient failure is thrown for the attempt's retrier: a lost connection, else a retriable
   * error answer such as COORDINATOR_NOT_AVAILABLE, else any other retriable failure. With no
   * failure at all it throws `KafkaJSGroupCoordinatorNotFound` with the outcome `unavailable`.
   * @returns {never}
   * @throws {Error}
   */
  end() {
    if (!this.decided) {
      if (this.spentDial !== undefined) throw this.spentBudget()
      const transient = this.unreachable ?? this.unready ?? this.other
      if (transient !== undefined) {
        if (transient !== null && typeof transient === 'object') transientEnds.add(transient)
        throw transient
      }
    }
    const notFound = new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
      cause: this.refusal ?? this.permanent,
    })
    notFound.lastError = this.last
    throw markLookupOutcome(
      notFound,
      this.decided ? LOOKUP_OUTCOMES.REFUSED : LOOKUP_OUTCOMES.UNAVAILABLE
    )
  }

  /**
   * The error a spent connection budget ends the pass with. A lookup that owns its budgets gets a
   * copy of its own, so the connection's error, which other callers may hold, is never marked.
   * @private
   * @returns {Error}
   */
  spentBudget() {
    const { error, outcome, cause } = this.spentDial
    if (!this.ownsBudgets) return error
    const owned =
      outcome === LOOKUP_OUTCOMES.UNAVAILABLE
        ? new KafkaJSNumberOfRetriesExceeded(cause, {
            retryCount: error.retryCount,
            retryTime: error.retryTime,
          })
        : new KafkaJSDeliveryTimeout(error.message, { cause })
    return markLookupOutcome(owned, outcome)
  }
}

module.exports = LookupFailures
