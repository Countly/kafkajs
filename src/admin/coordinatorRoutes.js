const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const CoordinatorLookup = require('../consumer/coordinatorLookup')
const losesCoordinator = require('../cluster/coordinatorLoss')
const { KafkaJSConnectionError } = require('../errors')

/**
 * @typedef {object} CoordinatorRoute
 * @property {string} key group id or transactional id
 * @property {object} binding the coordinator binding the request is fenced to
 * @property {object} broker the coordinator Broker the request is sent on
 * @property {object} target the physical transport behind the binding; routes with the same
 *   target can share one request
 */

/**
 * The coordinator routes of one admin call, for one coordinator type.
 *
 * Each key owns one coordinator lease from its first lookup until `releaseAll`, so a group or
 * transaction keeps its binding through every retry of the call. Requests are grouped by the
 * physical transport behind each binding, never by node id, so two keys whose coordinators share
 * an id but listen on different ports get separate requests. Every send is fenced to the binding
 * it was grouped under: when a key moves before the frame is written, the request is refused
 * unwritten with the registry's retriable `KafkaJSConnectionError`, which `bindingMoved`
 * recognizes, and the next lookup returns the key's current binding without asking the cluster.
 */
class CoordinatorRoutes {
  #cluster
  #coordinatorType
  #fence
  /** @type {WeakSet<Error>} connection failures of a request whose binding had moved */
  #moved = new WeakSet()
  /** @type {Map<string, object>} lease per key */
  #leases = new Map()
  /** @type {Map<string, object>} binding each key was last located on */
  #bound = new Map()
  /** @type {Set<string>} keys whose next lookup must discover again */
  #stale = new Set()

  /**
   * @param {import('../cluster')} cluster
   * @param {object} [options]
   * @param {number} [options.coordinatorType=0] GROUP (0) or TRANSACTION (1)
   * @param {object} [options.fence] the consumer operation that owns the call, if any
   */
  constructor(cluster, { coordinatorType = COORDINATOR_TYPES.GROUP, fence } = {}) {
    this.#cluster = cluster
    this.#coordinatorType = coordinatorType
    this.#fence = fence
  }

  /**
   * Finds the key's coordinator. Every call returns the key's current binding, which another owner
   * of the same key may have moved. When every known broker is disconnected it connects one before
   * the key's lookup begins: discovery finds a cluster whose every address changed. A client that
   * knows no broker yet leaves that to the lookup, which asks the configured addresses itself and
   * waits an outage out. A rebootstrap ends every running lookup and every lease, so a key that
   * lost its lease to one is looked up again.
   * @param {string} key
   * @returns {Promise<CoordinatorRoute>}
   * @throws {Error} discovery failure, the call's deadline or the owning operation's refusal
   */
  async locate(key) {
    if (
      !this.#leases.has(key) &&
      !this.#cluster.isConnected() &&
      this.#cluster.brokerPool.getNodeIds().length > 0
    ) {
      await this.#withFence((fence) => this.#cluster.findConnectedBroker({ fence }))
    }
    for (;;) {
      const lease = this.#leaseOf(key)
      const force = this.#stale.delete(key)
      try {
        const binding = await this.#withFence((fence) =>
          this.#cluster.resolveCoordinator(lease, { force, fence })
        )
        this.#bound.set(key, binding)
        return { key, binding, broker: binding.transport.broker, target: binding.transport }
      } catch (error) {
        if (!lease.reset || this.#leases.get(key) !== lease) throw error
      }
    }
  }

  /**
   * @param {string} key
   * @returns {object} the lease the call holds for the key, a new one after a rebootstrap ended it
   */
  #leaseOf(key) {
    const held = this.#leases.get(key)
    if (held && !held.reset) return held
    const lease = this.#cluster.acquireCoordinatorLease({
      coordinatorType: this.#coordinatorType,
      key,
    })
    this.#leases.set(key, lease)
    return lease
  }

  /**
   * Makes the key's next `locate` discover its coordinator again, after the coordinator answered
   * that it is not (or no longer) the key's coordinator. A key whose binding already changed since
   * it was located takes the new binding without another discovery.
   * @param {string} key
   * @returns {void}
   */
  relocate(key) {
    const lease = this.#leases.get(key)
    if (lease && lease.binding === this.#bound.get(key)) this.#stale.add(key)
  }

  /**
   * Sends one request for routes that share a target. The request carries every route's binding
   * and is refused unwritten when any of them is no longer current. That refusal, and a connection
   * failure after a key moved, reject unchanged and are recognized by `bindingMoved`; the next
   * `locate` returns each key's current binding. Any other error that loses the coordinator (a
   * connection failure, a request timeout, NOT_COORDINATOR or COORDINATOR_NOT_AVAILABLE) drops the
   * routes' bindings, so the next `locate` discovers again, and rejects unchanged. A written
   * mutation with no answer still rejects with `KafkaJSUnknownOutcomeError` and is never resent.
   * @template T
   * @param {CoordinatorRoute[]} routes nonempty, all with the same target
   * @param {(broker: object) => Promise<T>} work the request
   * @returns {Promise<T>}
   * @throws {Error} the request's failure, unchanged
   */
  async send(routes, work) {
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
      } else if (losesCoordinator(error)) {
        for (const { lease, binding } of entries) {
          this.#cluster.invalidateCoordinatorBinding(lease, binding, error)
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
  releaseAll({ keepIdle = false } = {}) {
    this.#bound.clear()
    this.#stale.clear()
    const leases = [...this.#leases.values()]
    this.#leases.clear()
    for (const lease of leases) lease.release({ keepIdle })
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
