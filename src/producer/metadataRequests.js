const {
  KafkaJSConnectionError,
  KafkaJSDeliveryTimeout,
  KafkaJSLockTimeout,
  KafkaJSNumberOfRetriesExceeded,
} = require('../errors')

/**
 * How much older than the end of a backoff, in ms, the metadata of the retry after it may be. All
 * retries that come due within it share one request, so however many partitions retry, they ask
 * for metadata at most ten times a second - as often as Java's `retry.backoff.ms` lets it ask. The
 * age counts from the end of a request: with every broker down one takes seconds to fail, and
 * another right after it would only hold the send back.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/Metadata.java
 */
const RETRY_METADATA_AGE = 100

/**
 * The longest pause, in ms, between two requests that only look for missing leaders, and between
 * two loads of a topic that failed.
 */
const MAX_LEADER_PAUSE = 1000

/**
 * A wait for a lock that took too long says how long others held it, not that a send cannot go: it
 * passes, like a connection that could not be made in time.
 * @param {Error} error
 * @returns {Error} a retriable error for a lock timeout, bare or wrapped; `error` for any other
 */
const lockFailure = (error) => {
  const timeout = [error, error?.retriable === false ? error.cause : undefined].find(
    (link) => link instanceof KafkaJSLockTimeout
  )
  return timeout ? new KafkaJSConnectionError(timeout.message, { cause: timeout }) : error
}

/**
 * What a failed metadata load, or a failed connection to the leader, means for a send. The
 * client's own retries around one of them are not the send's: when they ended on an error that can
 * still pass, such as brokers that cannot be reached, that error is the answer, and the send's
 * retries and delivery deadline decide. A topic that the brokers do not know stays final once
 * those retries have waited for its creation.
 * @param {Error} error
 * @returns {Error}
 */
const loadFailure = (error) =>
  (error instanceof KafkaJSNumberOfRetriesExceeded || error instanceof KafkaJSDeliveryTimeout) &&
  error.cause?.retriable &&
  error.type !== 'UNKNOWN_TOPIC_OR_PARTITION'
    ? error.cause
    : lockFailure(error)

/**
 * When one producer lifecycle asks the brokers for metadata because of its sends. One answer covers
 * all topics of the producer, so its partitions and sends share the requests:
 * - a failed attempt asks at once (`request`), and its retry again after the backoff, unless an
 *   answer at most `RETRY_METADATA_AGE` old is there (`age`, `renew`). Without idempotence each
 *   send retries by itself, so many can fail shortly after each other: the first request answers
 *   for all, and a retry needs one that began after its attempt failed (`isStale`);
 * - a partition without a leader waits for the next shared request (`leader`). The first is sent at
 *   once, later ones after a pause that doubles up to `MAX_LEADER_PAUSE`;
 * - sends to a topic whose metadata is not loaded share its load (`load`), and after a failure the
 *   next one, on the same pace. Loads of different topics run one after another, and one that
 *   reached no broker fails only the queued requests that still need metadata.
 * Every request but a load is best effort: its promise never rejects, and a request that failed
 * ends the wait for it like an answer.
 */
class MetadataRequests {
  #cluster
  #logger
  #generation
  #isOpen
  #startedAt = -Infinity
  #endedAt = -Infinity
  #running = null
  #leader = null
  #leaderPause = 0
  #leaderEndedAt = -Infinity
  /** @type {Map<string, { running: ?Promise<void>, pause: number, endedAt: number }>} by topics */
  #loads = new Map()
  #loading = false
  /** @type {{ topics: string[], resolve: () => void, reject: (error: Error) => void }[]} the loads that wait */
  #waiting = []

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
    this.#startedAt = performance.now()
    const running = this.#ask().then(() => {
      this.ended += 1
      this.#endedAt = performance.now()
      if (this.#running === running) this.#running = null
    })
    this.#running = running
    return running
  }

  /**
   * @param {number} failedAt when an attempt failed, on the monotonic clock
   * @returns {boolean} whether its retry needs another answer
   */
  isStale(failedAt) {
    return this.#startedAt < failedAt || this.age() > RETRY_METADATA_AGE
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

  /**
   * Makes `topics` targets of the cluster, loading their metadata when it is missing. The wait for
   * the pace is part of the attempt, so it uses up none of a send's retries.
   * @param {string[]} topics
   * @returns {Promise<void>}
   * @throws {Error} see `loadFailure`
   */
  load(topics) {
    const key = topics.length === 1 ? topics[0] : [...new Set(topics)].sort().join('\0')
    let load = this.#loads.get(key)
    if (load === undefined) {
      load = { running: null, pause: 0, endedAt: -Infinity }
      this.#loads.set(key, load)
    }
    load.running ??= this.#load(key, load, topics)
    return load.running
  }

  async #load(key, load, topics) {
    const since = performance.now() - load.endedAt
    if (since > 2 * MAX_LEADER_PAUSE) load.pause = 0
    if (load.pause > since) await this.#sleep(load.pause - since)
    let queued = false
    let unreachable
    try {
      if (this.#loading || !this.#isLoaded(topics)) {
        await this.#turn(topics)
        queued = true
      }
      await this.#cluster.addMultipleTargetTopics(topics, ...this.#fenced())
      this.#loads.delete(key)
    } catch (e) {
      const error = loadFailure(e)
      if (error?.retriable && error.type === undefined) unreachable = error
      load.pause = Math.min(MAX_LEADER_PAUSE, Math.max(RETRY_METADATA_AGE, 2 * load.pause))
      load.endedAt = performance.now()
      load.running = null
      if (!error?.retriable) this.#loads.delete(key)
      for (const [other, { running, endedAt }] of this.#loads) {
        if (running === null && load.endedAt - endedAt > 2 * MAX_LEADER_PAUSE)
          this.#loads.delete(other)
      }
      throw error
    } finally {
      if (queued) this.#endTurn(unreachable)
    }
  }

  /**
   * @param {string[]} topics
   * @returns {boolean} whether the cluster has the topics already, so that it asks for nothing
   */
  #isLoaded(topics) {
    const { brokerPool, targetTopics } = this.#cluster
    if (brokerPool && !brokerPool.metadata) return false
    return !targetTopics || topics.every((topic) => targetTopics.has(topic))
  }

  /**
   * The cluster loads one set of topics at a time, under a lock that gives up on a caller after
   * `requestTimeout`. Waiting here instead has no time limit but the send's own.
   * @param {string[]} topics
   * @returns {Promise<void>} resolved when it is this load's turn
   * @throws {Error} the failure of the load before it, when that one reached no broker and these
   *   topics are not already loaded
   */
  async #turn(topics) {
    if (this.#loading) {
      await new Promise((resolve, reject) => this.#waiting.push({ topics, resolve, reject }))
    }
    this.#loading = true
  }

  /** @param {Error} [unreachable] fails waiting loads whose topics are not already loaded */
  #endTurn(unreachable) {
    if (unreachable) {
      this.#waiting = this.#waiting.filter(({ topics, reject }) => {
        if (this.#isLoaded(topics)) return true
        reject(unreachable)
        return false
      })
    }
    const next = this.#waiting.shift()
    if (next) next.resolve()
    else this.#loading = false
  }

  /**
   * @returns {[{ fence: import('./generation') }]|[]} the lifecycle as the trailing argument of a
   *   cluster call, or no argument at all: a call with no lifecycle keeps the shape it always had
   */
  #fenced() {
    return this.#generation ? [{ fence: this.#generation }] : []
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
    const fenced = this.#fenced()
    try {
      if (!this.#isOpen()) return
      if (!this.#cluster.isConnected()) await this.#cluster.connect(...fenced)
      if (this.#isOpen()) await this.#cluster.refreshMetadata(...fenced)
    } catch (e) {
      this.#logger.debug(`Best-effort metadata refresh failed: ${e.message}`)
    }
  }
}

MetadataRequests.loadFailure = loadFailure
MetadataRequests.RETRY_METADATA_AGE = RETRY_METADATA_AGE

module.exports = MetadataRequests
