const { isConnectionLoss } = require('../network/connectionFailure')
const {
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSLockTimeout,
  KafkaJSProtocolError,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
} = require('../errors')

/**
 * The failures of one FindCoordinator pass over the brokers, and how the pass ends when no broker
 * named a coordinator. A failure is transient when its own `retriable` flag says so; a broker lock
 * that timed out counts as a connection that could not be made in time. Any other failure (an
 * error answer such as GROUP_AUTHORIZATION_FAILED, a rejected login, an unexpected exception) is
 * permanent and decides the lookup.
 */
class LookupFailures {
  constructor() {
    this.last = undefined
    this.refusal = undefined
    this.permanent = undefined
    this.unreachable = undefined
    this.unready = undefined
    this.other = undefined
  }

  /**
   * Records what one broker's FindCoordinator attempt, or its dial, ended with.
   * @param {*} error
   * @param {number|string} [nodeId]
   * @returns {*} the failure as the pass counts it: a lock timeout becomes a retriable
   *   `KafkaJSConnectionError` over it, anything else is `error`
   */
  record(error, nodeId) {
    const failure =
      error instanceof KafkaJSLockTimeout
        ? new KafkaJSConnectionError(
            `Broker ${nodeId ?? ''} could not be connected in time: ${error.message}`,
            { cause: error }
          )
        : error
    this.last = failure
    if (failure?.retriable !== true) {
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
   * Ends a pass in which no broker named a coordinator. Without a permanent failure it throws the
   * last transient one for the attempt's retrier: a lost connection, else a retriable error answer
   * such as COORDINATOR_NOT_AVAILABLE, else any other retriable failure. Otherwise, or when there
   * was no failure, it throws `KafkaJSGroupCoordinatorNotFound`: `cause` the first non-retriable
   * error answer, else the first permanent failure, `lastError` the last failure, and the lookup
   * outcome `refused` when a permanent failure decided it, else `unavailable`.
   * @returns {never}
   * @throws {Error}
   */
  end() {
    const transient = this.unreachable ?? this.unready ?? this.other
    if (!this.decided && transient !== undefined) throw transient
    const notFound = new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
      cause: this.refusal ?? this.permanent,
    })
    notFound.lastError = this.last
    throw markLookupOutcome(
      notFound,
      this.decided ? LOOKUP_OUTCOMES.REFUSED : LOOKUP_OUTCOMES.UNAVAILABLE
    )
  }
}

module.exports = LookupFailures
