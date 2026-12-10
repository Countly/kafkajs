/**
 * Counts the Metadata requests of one broker pool that are queued and not yet settled. While the
 * count is above zero and Metadata has named no broker, telemetry opens no connection of its own on
 * the bootstrap address: the answer is about to name the brokers it should use instead (see
 * `BrokerPool#telemetryCandidates`). Each request costs two integer operations and allocates
 * nothing.
 */
module.exports = class MetadataHold {
  /**
   * @param {() => void} onReleased called synchronously each time the count returns to zero; it
   *   must not throw
   */
  constructor(onReleased) {
    this.count = 0
    this.onReleased = onReleased
  }

  /** @returns {boolean} whether a Metadata request is queued or waits for its answer */
  get held() {
    return this.count > 0
  }

  /**
   * Counts one request. Called synchronously when the request is queued, so no telemetry decision
   * can fall between the queueing and the count.
   * @returns {void}
   */
  enter() {
    this.count++
  }

  /**
   * Releases one request on any exit: an answer, an error, a timeout, a closed connection or a
   * refusal. The last release tells the owner.
   * @returns {void}
   */
  leave() {
    if (--this.count === 0) this.onReleased()
  }
}
