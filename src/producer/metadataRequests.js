/**
 * How much older than the end of a backoff, in ms, the metadata of the retry after it may be. All
 * retries that come due within it share one request, so however many partitions retry, they ask
 * for metadata at most ten times a second - as often as Java's `retry.backoff.ms` lets it ask. The
 * age counts from the end of a request: with every broker down one takes seconds to fail, and
 * another right after it would only hold the send back.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/Metadata.java
 */
const RETRY_METADATA_AGE = 100

/** The longest pause, in ms, between two requests that only look for missing leaders. */
const MAX_LEADER_PAUSE = 1000

/**
 * When one producer lifecycle asks the brokers for metadata because of its sends. One answer covers
 * all topics of the producer, so its partitions and sends share the requests:
 * - a failed attempt asks at once (`request`), and its retry again after the backoff, unless an
 *   answer at most `RETRY_METADATA_AGE` old is there (`age`, `renew`);
 * - a partition without a leader waits for the next shared request (`leader`). The first is sent at
 *   once, later ones after a pause that doubles up to `MAX_LEADER_PAUSE`.
 * Every request is best effort: these promises never reject, and a request that failed ends the
 * wait for it like an answer.
 */
class MetadataRequests {
  #cluster
  #logger
  #generation
  #isOpen
  #endedAt = -Infinity
  #running = null
  #leader = null
  #leaderPause = 0
  #leaderEndedAt = -Infinity

  /**
   * @param {object} options
   * @param {import("../../types").Cluster} options.cluster
   * @param {import("../../types").Logger} options.logger
   * @param {import('./generation')} [options.generation] the lifecycle that asks; its close ends
   *   the pauses
   * @param {() => boolean} options.isOpen false once nothing may be reconnected or asked any more,
   *   so a `disconnect()` is never undone
   */
  constructor({ cluster, logger, generation, isOpen }) {
    this.#cluster = cluster
    this.#logger = logger
    this.#generation = generation
    this.#isOpen = isOpen
    /** how many requests have ended */
    this.ended = 0
  }

  /** @returns {number} ms since the last request ended, on the monotonic clock */
  age() {
    return performance.now() - this.#endedAt
  }

  /**
   * Asks now, reconnecting first when the cluster lost its connection.
   * @returns {Promise<void>}
   */
  request() {
    const running = this.#ask().then(() => {
      this.ended += 1
      this.#endedAt = performance.now()
      if (this.#running === running) this.#running = null
    })
    this.#running = running
    return running
  }

  /** @returns {Promise<void>} the request on its way, or a new one */
  renew() {
    return this.#running ?? this.request()
  }

  /**
   * The next request for the partitions without a leader.
   * @param {number} after the value of `ended` when the lookup of the leader failed
   * @returns {Promise<void>} resolved once a request has ended since then
   */
  async leader(after) {
    if (this.ended > after) return
    this.#leader ??= this.#askForLeader()
    await this.#leader
  }

  async #askForLeader() {
    const since = performance.now() - this.#leaderEndedAt
    if (since > 2 * MAX_LEADER_PAUSE) this.#leaderPause = 0
    // A lost connection never waits for the pace of missing leaders.
    const pause = this.#cluster.isConnected()
      ? this.#leaderPause
      : Math.min(this.#leaderPause, RETRY_METADATA_AGE)
    if (pause > since) await this.#sleep(pause - since)
    this.#leaderPause = Math.min(
      MAX_LEADER_PAUSE,
      Math.max(RETRY_METADATA_AGE, 2 * this.#leaderPause)
    )
    await this.renew()
    this.#leaderEndedAt = performance.now()
    this.#leader = null
  }

  /** @param {number} ms @returns {Promise<void>} resolved early when the lifecycle closes */
  #sleep(ms) {
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        unregister?.()
        resolve()
      }, ms)
      const unregister = this.#generation?.register(() => {
        clearTimeout(timer)
        resolve()
      })
    })
  }

  async #ask() {
    const fenced = this.#generation ? [{ fence: this.#generation }] : []
    try {
      if (!this.#isOpen()) return
      if (!this.#cluster.isConnected()) await this.#cluster.connect(...fenced)
      if (this.#isOpen()) await this.#cluster.refreshMetadata(...fenced)
    } catch (e) {
      this.#logger.debug(`Best-effort metadata refresh failed: ${e.message}`)
    }
  }
}

MetadataRequests.RETRY_METADATA_AGE = RETRY_METADATA_AGE

module.exports = MetadataRequests
