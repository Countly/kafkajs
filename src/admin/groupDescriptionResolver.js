const {
  KafkaJSBrokerNotFound,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  isStaleCoordinator,
} = require('../errors')
const { isRetriable } = require('../retry')
const { AdminDeadline, currentDeadline, endsCall, isAnsweredError } = require('./deadline')
const CoordinatorRoutes = require('./coordinatorRoutes')

/**
 * Resolves both group description APIs for one call. An id's retrier owns its only outstanding
 * attempt. Located attempts wait until no id of the call is still locating on that API, then go in
 * one request per coordinator destination, as 2.2.4 sent them. An id in retry backoff or whose
 * lookup failed holds no one; its next attempt joins a later request. Each id holds its
 * coordinator lease until the call ends.
 */
class GroupDescriptionResolver {
  /**
   * @param {object} options
   * @param {import('../cluster')} options.cluster coordinator discovery and dispatch
   * @param {object} options.retry existing retry settings
   * @param {object} [options.operation] original consumer operation, when called by the consumer
   * @param {{ask: Function, outcomes: Function}} options.consumer native API and row reader
   * @param {{ask: Function, outcomes: Function}} options.classic classic API and row reader
   */
  constructor({ cluster, retry, operation, consumer, classic }) {
    this.cluster = cluster
    this.consumerOperation = operation
    this.parent = currentDeadline()
    this.scope = new AdminDeadline(
      'describeGroups',
      null,
      this.parent ? { guard: this.parent.guard } : null
    )
    this.retrier = operation ? (work) => operation.retry(work, retry) : this.scope.retrier(retry)
    this.consumer = { ...consumer, ready: new Map(), locating: 0 }
    this.classic = { ...classic, ready: new Map(), locating: 0 }
    this.flushHandle = null
    this.routes = new CoordinatorRoutes(cluster, { fence: operation })
    this.scope.own(() => {
      clearImmediate(this.flushHandle)
      this.consumer.ready.clear()
      this.classic.ready.clear()
    })
  }

  /**
   * Runs each wire id through its own retry budget and transitions fallback ids as they are ready.
   * The original deadline owns the resolver; its terminal refusal also fences transport work.
   * @param {string[]} ids distinct wire ids
   * @returns {Promise<object[]>} resolved rows in first-requested wire-id order
   */
  async resolve(ids) {
    const entries = new Map(ids.map((id) => [id, { id, route: null, relocating: false }]))
    this.batchRequests = entries.size > 1
    const unown = this.parent?.own((error) => this.scope.stop(error))
    try {
      const results = await this.scope.wait(() =>
        Promise.all([...entries.values()].map((entry) => this.#resolveId(entry)))
      )
      this.parent?.check()
      return results.filter(Boolean)
    } finally {
      unown?.()
      this.scope.stop(new KafkaJSNonRetriableError('Group descriptions completed'))
      this.routes.releaseAll()
    }
  }

  /**
   * Resolves one wire id. A classic fallback starts a fresh budget and keeps the id's coordinator binding.
   * @param {object} entry call-owned state for one wire id
   * @returns {Promise<object|undefined>} the chosen row and its API, if a row was returned
   */
  async #resolveId(entry) {
    try {
      const result = await this.#resolveApi(entry, this.consumer)
      this.scope.check()
      if (result.fallback) {
        const classic = await this.#resolveApi(entry, this.classic)
        this.scope.check()
        if (classic?.row) return { row: classic.row, classic: true, missing: result.missing }
        return
      }
      return { row: result.row, classic: false }
    } catch (error) {
      this.scope.stop(error)
      throw error
    }
  }

  /**
   * Uses the existing counted retry executor for one id on one API. The attempt counts as locating
   * on `api` from its start until it is located or its lookup fails. A refresh failure leaves
   * relocation pending, including when the refresh succeeded earlier but discovery failed.
   * @param {object} entry wire id and its route state
   * @param {object} api request and outcome readers
   * @returns {Promise<object|undefined>} the outcome, or a classic response with no row for the id
   */
  #resolveApi(entry, api) {
    return this.retrier(async () => {
      let lookup = true
      api.locating++
      try {
        this.scope.check()
        const fence = this.consumerOperation
        if (entry.relocating) {
          await this.cluster.refreshMetadata(...(fence ? [{ fence }] : []))
          this.scope.check()
        }
        if (entry.relocating) this.routes.relocate(entry.id)
        entry.route = await this.routes.locate(entry.id)
        this.scope.check()
        lookup = false
        api.locating--
        return await this.#enqueue(api, entry)
      } catch (error) {
        if (lookup) {
          api.locating--
          if (api.ready.size > 0) this.#scheduleFlush()
        }
        if (!this.#stopOnTerminal(error, lookup)) {
          if (isStaleCoordinator(error)) entry.relocating = true
          if (error instanceof KafkaJSBrokerNotFound) this.routes.relocate(entry.id)
        }
        throw error
      }
    })
  }

  /**
   * Queues one located attempt for its coordinator's next request on `api`. A call for one id
   * dispatches right away; otherwise the flush runs on a later turn, so ids located together go
   * together.
   * @param {object} api owning API
   * @param {object} entry located id and its route
   * @returns {Promise<object|undefined>} this id's outcome from its batch
   */
  #enqueue(api, entry) {
    return new Promise((resolve, reject) => {
      const unown = this.scope.own(reject)
      if (this.scope.guard()) return
      const { route } = entry
      let batch = api.ready.get(route.target)
      if (!batch) api.ready.set(route.target, (batch = new Map()))
      batch.set(entry.id, {
        entry,
        route,
        resolve: (value) => {
          unown()
          resolve(value)
        },
        reject: (error) => {
          unown()
          reject(error)
        },
      })
      if (!this.batchRequests) this.#flush()
      else this.#scheduleFlush()
    })
  }

  /**
   * Arms one flush on a later turn unless one is already armed or the call has ended.
   * @returns {void}
   */
  #scheduleFlush() {
    if (this.flushHandle === null && !this.scope.guard()) {
      this.flushHandle = setImmediate(() => this.#flush())
    }
  }

  /**
   * Hands off each API's ready batches, one request per coordinator destination, once no id of the
   * call is still locating on that API. Later arrivals get a fresh queue.
   * @returns {void}
   */
  #flush() {
    this.flushHandle = null
    if (this.scope.guard()) return
    for (const api of [this.consumer, this.classic]) {
      if (api.locating > 0) continue
      for (const [target, batch] of api.ready) {
        api.ready.delete(target)
        this.#send(api, batch)
      }
    }
  }

  /**
   * Dispatches one request to the batch's shared coordinator destination, fenced to every id's
   * binding, and settles only ids carried in this request. Checks terminal results before releasing
   * any sibling to another attempt or API.
   * @param {object} api owning API
   * @param {Map<string, object>} batch the in-flight attempts by wire id
   * @returns {Promise<void>}
   */
  async #send(api, batch) {
    try {
      const ids = [...batch.keys()]
      const rows = await this.routes.send(
        [...batch.values()].map(({ route }) => route),
        (broker) => {
          this.scope.check()
          for (const { entry } of batch.values()) entry.relocating = false
          return api.ask(broker, ids)
        }
      )
      this.scope.check()
      const outcomes = api.outcomes(rows, new Set(ids))
      for (const { error } of outcomes.values()) {
        if (error !== undefined) this.#stopOnTerminal(error)
      }
      this.scope.check()
      for (const [id, outcome] of outcomes) {
        const attempt = batch.get(id)
        batch.delete(id)
        if (outcome.error === undefined) attempt.resolve(outcome)
        else attempt.reject(outcome.error)
      }
      for (const { resolve } of batch.values()) resolve()
    } catch (error) {
      this.#stopOnTerminal(error)
      for (const { reject } of batch.values()) reject(error)
    }
  }

  /**
   * Refuses queued writes and late continuations as soon as an error cannot be retried. A lookup
   * failure ends the call unchanged, as 2.2.4 surfaced it (`KafkaJSGroupCoordinatorNotFound` for a
   * refused FindCoordinator); a request failure that is not retried ends it as a
   * `KafkaJSNonRetriableError` carrying the original, as 2.2.4's request retrier did.
   * @param {Error} error original lookup, request or row failure
   * @param {boolean} [lookup=false] whether the error came from metadata refresh or coordinator lookup
   * @returns {boolean} whether the call is closed
   */
  #stopOnTerminal(error, lookup = false) {
    if (this.scope.guard()) return true
    if (
      endsCall(error) ||
      isAnsweredError(error) ||
      error instanceof KafkaJSNumberOfRetriesExceeded ||
      (lookup && error != null && !isRetriable(error))
    ) {
      this.scope.stop(error)
    } else if (error == null || !isRetriable(error)) {
      this.scope.stop(new KafkaJSNonRetriableError(error, { cause: error?.cause || error }))
    } else {
      return false
    }
    return true
  }
}

module.exports = GroupDescriptionResolver
