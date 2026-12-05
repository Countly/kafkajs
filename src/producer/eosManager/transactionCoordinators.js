const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { hasLeaseApi } = require('../../consumer/coordinatorLookup')
const {
  KafkaJSConnectionError,
  KafkaJSRequestTimeoutError,
  isStaleCoordinator,
} = require('../../errors')

/** How many `sendOffsets` group coordinators a transactional producer keeps between calls. */
const GROUP_CAPACITY = 32

/**
 * @param {Error} error
 * @returns {boolean} whether `error` means the coordinator binding it came from is lost
 */
const losesCoordinator = (error) =>
  error instanceof KafkaJSConnectionError ||
  error instanceof KafkaJSRequestTimeoutError ||
  isStaleCoordinator(error)

/**
 * The coordinator one lookup found: the broker it negotiated with, for its features and versions,
 * and the send that writes a request to it.
 * @typedef {object} Coordinator
 * @property {import('../../broker')} broker
 * @property {boolean} current false once a later lookup must find the coordinator again
 * @property {<T>(work: (broker: import('../../broker')) => Promise<T>) => Promise<T>} send runs
 *   `work` on the coordinator; on a coordinator lease, only while the binding the lookup found is
 *   still current at the write, and a failure that loses the coordinator forgets that binding
 */

/**
 * One operation's reference on a group coordinator; `release()` once the operation ended.
 * @typedef {object} GroupReference
 * @property {(generation?: import('../generation')) => Promise<Coordinator>} find
 * @property {() => void} release idempotent
 */

/**
 * Owns the coordinator leases of one transactional producer: one lease on its transaction
 * coordinator and up to `capacity` group coordinator leases for `sendOffsets`, least recently used
 * evicted first, so a repeated call reuses its connection. Each group operation takes its own
 * reference, so an eviction never ends one in flight. The leases belong to one producer lifecycle:
 * its close releases them, and a later lifecycle acquires its own lazily. A cluster disconnect or
 * rebootstrap ends them too; they are then acquired again on next use.
 *
 * Against a cluster without the internal lease API (a test double), every lookup asks
 * `findGroupCoordinator`, as before.
 */
class TransactionCoordinators {
  #cluster
  #transactionalId
  #capacity
  /** @type {object|null} */
  #transaction = null
  /** @type {Map<string, object>} group id to its cached lease, least recently used first */
  #groups = new Map()
  /** @type {import('../generation')|undefined} the lifecycle the cached leases belong to */
  #owner = undefined
  #unregister = () => {}

  /**
   * @param {object} options
   * @param {import('../../../types').Cluster} options.cluster
   * @param {string} [options.transactionalId]
   * @param {number} [options.capacity=32] group coordinator leases kept between calls
   */
  constructor({ cluster, transactionalId, capacity = GROUP_CAPACITY }) {
    this.#cluster = cluster
    this.#transactionalId = transactionalId
    this.#capacity = capacity
  }

  /** @returns {number} group coordinator leases kept between calls */
  get groupCount() {
    return this.#groups.size
  }

  /**
   * Finds the transaction coordinator: the binding the transaction lease holds, or a new lookup
   * when it holds none.
   * @param {import('../generation')} [generation] the lifecycle the caller captured
   * @returns {Promise<Coordinator>}
   * @throws {Error} the lookup's error, or the lifecycle's close error
   */
  async transaction(generation) {
    if (!hasLeaseApi(this.#cluster)) {
      return this.#legacy(this.#transactionalId, COORDINATOR_TYPES.TRANSACTION, generation)
    }
    generation?.check()
    this.#adopt(generation)
    if (!this.#transaction?.active) {
      this.#transaction = this.#cluster.acquireCoordinatorLease({
        coordinatorType: COORDINATOR_TYPES.TRANSACTION,
        key: this.#transactionalId,
      })
    }
    return this.#resolve(this.#transaction, generation)
  }

  /**
   * Opens one operation's reference on a group's coordinator and marks the group most recently
   * used, evicting the least recently used group beyond the capacity.
   * @param {string} groupId
   * @returns {GroupReference}
   */
  group(groupId) {
    if (!hasLeaseApi(this.#cluster)) {
      return {
        find: (generation) => this.#legacy(groupId, COORDINATOR_TYPES.GROUP, generation),
        release: () => {},
      }
    }

    let lease = null
    return {
      find: async (generation) => {
        generation?.check()
        if (!lease?.active) {
          lease?.release()
          lease = this.#lease(groupId, generation)
        }
        return this.#resolve(lease, generation)
      },
      release: () => {
        lease?.release()
        lease = null
      },
    }
  }

  /**
   * Releases every cached lease. In-flight group operations keep their own reference.
   * @returns {void}
   */
  release() {
    this.#unregister()
    this.#unregister = () => {}
    this.#owner = undefined
    const leases = [this.#transaction, ...this.#groups.values()]
    this.#transaction = null
    this.#groups.clear()
    for (const lease of leases) lease?.release()
  }

  /**
   * Caches a group's lease as most recently used and returns a new operation reference on it.
   * @param {string} groupId
   * @param {import('../generation')} [generation]
   * @returns {object} the operation's own lease
   */
  #lease(groupId, generation) {
    this.#adopt(generation)
    const acquire = () =>
      this.#cluster.acquireCoordinatorLease({
        coordinatorType: COORDINATOR_TYPES.GROUP,
        key: groupId,
      })
    let cached = this.#groups.get(groupId)
    this.#groups.delete(groupId)
    if (!cached?.active) cached = acquire()
    this.#groups.set(groupId, cached)
    const operation = acquire()
    while (this.#groups.size > this.#capacity) {
      const [oldest, evicted] = this.#groups.entries().next().value
      this.#groups.delete(oldest)
      evicted.release()
    }
    return operation
  }

  /**
   * Ties the cached leases to `generation`: leases of an earlier lifecycle are released, and this
   * lifecycle's close releases them.
   * @param {import('../generation')} [generation]
   * @returns {void}
   */
  #adopt(generation) {
    if (generation === this.#owner) return
    this.release()
    this.#owner = generation
    if (generation) this.#unregister = generation.register(() => this.release())
  }

  /**
   * @param {object} lease
   * @param {import('../generation')} [generation]
   * @returns {Promise<Coordinator>}
   */
  async #resolve(lease, generation) {
    const cluster = this.#cluster
    const binding = await cluster.resolveCoordinator(lease, { fence: generation })
    return {
      broker: binding.transport.broker,
      get current() {
        return lease.binding === binding
      },
      send: async (work) => {
        try {
          return await cluster.sendToCoordinator(lease, (broker) => work(broker), {
            binding,
            fence: generation,
          })
        } catch (error) {
          if (!generation?.closed && losesCoordinator(error)) {
            cluster.invalidateCoordinatorBinding(lease, binding, error)
          }
          throw error
        }
      },
    }
  }

  /**
   * @param {string} key
   * @param {number} coordinatorType
   * @param {import('../generation')} [generation]
   * @returns {Promise<Coordinator>}
   */
  async #legacy(key, coordinatorType, generation) {
    const broker = await this.#cluster.findGroupCoordinator({
      groupId: key,
      coordinatorType,
      ...(generation ? { fence: generation } : {}),
    })
    return { broker, current: true, send: (work) => work(broker) }
  }
}

TransactionCoordinators.GROUP_CAPACITY = GROUP_CAPACITY

module.exports = TransactionCoordinators
