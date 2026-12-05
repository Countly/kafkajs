const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const CoordinatorLookup = require('../consumer/coordinatorLookup')
const { KafkaJSConnectionError, KafkaJSRequestTimeoutError } = require('../errors')

/**
 * @typedef {object} CoordinatorRoute
 * @property {string} key group id or transactional id
 * @property {object|null} binding the coordinator binding the request is fenced to (lease path)
 * @property {object} broker the coordinator Broker the request is sent on
 * @property {object|number} target identity of the physical destination; routes with the same
 *   target can share one request
 */

/**
 * The coordinator routes of one admin call, for one coordinator type.
 *
 * On a real cluster each key owns one coordinator lease from its first lookup until `releaseAll`,
 * so a group or transaction keeps its binding through every retry of the call. Requests are
 * grouped by the physical transport behind each binding, never by node id, so two keys whose
 * coordinators share an id but listen on different ports get separate requests. Every send is
 * fenced to the binding it was grouped under: when a key moves before the frame is written, the
 * request is refused unwritten with the registry's retriable `KafkaJSConnectionError`, which
 * `bindingMoved` recognizes, and the next lookup returns the key's current binding without asking
 * the cluster. A cluster without the lease API (a test double) keeps the plain
 * `findGroupCoordinator` route.
 */
class CoordinatorRoutes {
  #cluster
  #coordinatorType
  #fence
  #byNode
  #leased
  /** @type {WeakSet<Error>} connection failures of a request whose binding had moved */
  #moved = new WeakSet()
  /** @type {Map<string, object>} lease per key (lease path) */
  #leases = new Map()
  /** @type {Map<string, CoordinatorRoute>} route per key until relocated (plain path) */
  #found = new Map()
  /** @type {Map<string, object>} binding each key was last located on (lease path) */
  #bound = new Map()
  /** @type {Set<string>} keys whose next lookup must discover again (lease path) */
  #stale = new Set()

  /**
   * @param {import('../cluster')} cluster
   * @param {object} [options]
   * @param {number} [options.coordinatorType=0] GROUP (0) or TRANSACTION (1)
   * @param {object} [options.fence] the consumer operation that owns the call, if any
   * @param {boolean} [options.byNode=false] legacy path only: group by node id and dispatch
   *   through the pool's current broker for that id
   */
  constructor(cluster, { coordinatorType = COORDINATOR_TYPES.GROUP, fence, byNode = false } = {}) {
    this.#cluster = cluster
    this.#coordinatorType = coordinatorType
    this.#fence = fence
    this.#byNode = byNode
    this.#leased = CoordinatorLookup.hasLeaseApi(cluster)
  }

  /**
   * Finds the key's coordinator: once per call until `relocate`. On the lease path every call
   * returns the key's current binding, which another owner of the same key may have moved.
   * @param {string} key
   * @returns {Promise<CoordinatorRoute>}
   * @throws {Error} discovery failure, the call's deadline or the owning operation's refusal
   */
  async locate(key) {
    if (!this.#leased) {
      const found = this.#found.get(key)
      if (found) return found
      const broker = await this.#cluster.findGroupCoordinator({
        groupId: key,
        ...(this.#coordinatorType !== COORDINATOR_TYPES.GROUP && {
          coordinatorType: this.#coordinatorType,
        }),
        ...(this.#fence && { fence: this.#fence }),
      })
      const route = { key, binding: null, broker, target: this.#byNode ? broker.nodeId : broker }
      this.#found.set(key, route)
      return route
    }
    let lease = this.#leases.get(key)
    if (!lease) {
      lease = this.#cluster.acquireCoordinatorLease({
        coordinatorType: this.#coordinatorType,
        key,
      })
      this.#leases.set(key, lease)
    }
    const force = this.#stale.delete(key)
    const binding = await this.#withFence((fence) =>
      this.#cluster.resolveCoordinator(lease, { force, fence })
    )
    this.#bound.set(key, binding)
    return { key, binding, broker: binding.transport.broker, target: binding.transport }
  }

  /**
   * Makes the key's next `locate` discover its coordinator again, after the coordinator answered
   * that it is not (or no longer) the key's coordinator. A key whose binding already changed since
   * it was located takes the new binding without another discovery.
   * @param {string} key
   * @returns {void}
   */
  relocate(key) {
    this.#found.delete(key)
    const lease = this.#leases.get(key)
    if (lease && lease.binding === this.#bound.get(key)) this.#stale.add(key)
  }

  /**
   * Sends one request for routes that share a target. On the lease path the request carries every
   * route's binding and is refused unwritten when any of them is no longer current. That refusal,
   * and a connection failure after a key moved, reject unchanged and are recognized by
   * `bindingMoved`; the next `locate` returns each key's current binding, so no relocation is
   * needed. Any other connection failure, request timeout or failed setup (the transport is left
   * unconnected) invalidates the routes' bindings, so the next `locate` discovers the coordinator
   * again, and rejects unchanged. A written mutation with no answer still rejects with
   * `KafkaJSUnknownOutcomeError` and is never resent.
   * @template T
   * @param {CoordinatorRoute[]} routes nonempty, all with the same target
   * @param {(broker: object) => Promise<T>} work the request
   * @returns {Promise<T>}
   * @throws {Error} the request's failure, unchanged
   */
  async send(routes, work) {
    if (!this.#leased) {
      const [{ broker, target }] = routes
      if (this.#byNode) {
        return this.#cluster.withCoordinatorBroker(target, work, { fence: this.#fence })
      }
      return work(broker)
    }
    const entries = routes.map(({ key, binding }) => ({ lease: this.#leases.get(key), binding }))
    try {
      return await this.#withFence((fence) =>
        entries.length === 1
          ? this.#cluster.sendToCoordinator(entries[0].lease, (broker) => work(broker), {
              binding: entries[0].binding,
              fence,
            })
          : this.#cluster.sendCoordinatorBatch(entries, (broker) => work(broker), { fence })
      )
    } catch (error) {
      if (
        error instanceof KafkaJSConnectionError &&
        routes.some(({ binding }) => !binding.active)
      ) {
        this.#moved.add(error)
        throw error
      }
      if (
        error instanceof KafkaJSConnectionError ||
        error instanceof KafkaJSRequestTimeoutError ||
        !routes[0].broker.isConnected()
      ) {
        for (const { key, binding } of routes) {
          this.#cluster.invalidateCoordinatorBinding(this.#leases.get(key), binding, error)
        }
      }
      throw error
    }
  }

  /**
   * Whether `send` rejected with `error` because a route's binding had moved: the request was
   * refused before its frame was written, or its connection closed after the key moved. Such a
   * request is safe to send again: a written mutation without an answer rejects with
   * `KafkaJSUnknownOutcomeError` instead, which this never matches.
   * @param {*} error what a `send` of this call rejected with
   * @returns {boolean}
   */
  bindingMoved(error) {
    return error instanceof KafkaJSConnectionError && this.#moved.has(error)
  }

  /**
   * Releases every lease of the call. Idempotent.
   * @returns {void}
   */
  releaseAll() {
    this.#found.clear()
    for (const key of [...this.#leases.keys()]) this.#release(key)
  }

  /**
   * Releases one key's lease and forgets its route.
   * @param {string} key
   * @returns {void}
   */
  #release(key) {
    this.#found.delete(key)
    this.#bound.delete(key)
    this.#stale.delete(key)
    const lease = this.#leases.get(key)
    if (!lease) return
    this.#leases.delete(key)
    lease.release()
  }

  /**
   * Runs registry work under the owning consumer operation, adapted to a waiter fence.
   * @template T
   * @param {(fence: object|null) => Promise<T>} work
   * @returns {Promise<T>}
   */
  async #withFence(work) {
    if (!this.#fence) return work(undefined)
    const adapted = CoordinatorLookup.adaptWaiterFence(this.#fence)
    try {
      return await work(adapted.fence)
    } finally {
      adapted.cleanup()
    }
  }
}

module.exports = CoordinatorRoutes
