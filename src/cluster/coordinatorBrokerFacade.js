const Broker = require('../broker')
const { KafkaJSConnectionError } = require('../errors')
const losesCoordinator = require('./coordinatorLoss')

/** Broker methods that are transport plumbing, not requests a caller sends. */
const INTERNAL = new Set([
  'constructor',
  'connect',
  'disconnect',
  'isConnected',
  'retire',
  'replaceConnectionPool',
  'throwIfRetired',
  'negotiatedVersion',
  'lookupRequestWithMax',
  'transactionRequest',
  'clusterRequest',
  'requireStorageVersion',
  'getTelemetrySubscriptions',
  'pushTelemetry',
  'sendTelemetry',
  'assertVersionSupportedAfterNegotiation',
  'revokePending',
  'throwIfReplaced',
  'throwIfRefused',
  'retireSibling',
  'closeInBackground',
])

/** Group, share-group and transaction requests: sent on the coordinator transport. */
const COORDINATOR_REQUESTS = new Set([
  'apiVersions',
  'heartbeat',
  'joinGroup',
  'syncGroup',
  'leaveGroup',
  'offsetCommit',
  'offsetFetch',
  'offsetDelete',
  'describeGroups',
  'deleteGroups',
  'consumerGroupHeartbeat',
  'consumerGroupDescribe',
  'shareGroupHeartbeat',
  'shareGroupDescribe',
  'describeShareGroupOffsets',
  'alterShareGroupOffsets',
  'deleteShareGroupOffsets',
  'initProducerId',
  'addPartitionsToTxn',
  'addOffsetsToTxn',
  'txnOffsetCommit',
  'endTxn',
  'describeTransactions',
])

/** @returns {string[]} the request methods of `Broker` a coordinator facade exposes */
const requestMethods = () =>
  Object.getOwnPropertyNames(Broker.prototype).filter(
    (name) =>
      !INTERNAL.has(name) &&
      typeof Object.getOwnPropertyDescriptor(Broker.prototype, name).value === 'function'
  )

/**
 * The Broker that `Cluster#findGroupCoordinator` returns: the coordinator a lookup found, owned by
 * the caller. It holds the lookup's key and scalar facts (node id, address, negotiated features)
 * and no connection: each group or transaction request takes a coordinator lease for its own
 * duration, joining the current binding or discovering again, and every other request goes to the
 * ordinary connection of the broker the lookup named. An explicit `connect()` holds one lease
 * until `disconnect()`, so repeated lookups alone keep no key, socket or setup alive.
 *
 * Direct ordinary requests use the cluster's ordinary broker when its id and address match the
 * lookup's; otherwise a short-lived ordinary connection to that address, shared only by
 * overlapping calls and closed after the last one.
 *
 * After the cluster disconnects or rebootstraps, every request rejects: look the coordinator up
 * again.
 */
class CoordinatorBroker {
  #cluster
  #registry
  #coordinatorType
  #key
  #lifecycle
  /** @type {object|null} the lease an explicit `connect()` holds */
  #lease = null
  /** @type {object|undefined} the ApiVersions ranges of the last binding this facade used */
  #versions

  /**
   * @param {object} options
   * @param {import('./index')} options.cluster
   * @param {import('./coordinatorRegistry')} options.registry
   * @param {number} options.coordinatorType
   * @param {string} options.key group id or transactional id
   * @param {object} options.binding the lookup's validated, connected binding
   */
  constructor({ cluster, registry, coordinatorType, key, binding }) {
    this.#cluster = cluster
    this.#registry = registry
    this.#coordinatorType = coordinatorType
    this.#key = key
    this.#lifecycle = binding.lifecycle
    this.nodeId = binding.nodeId
    this.host = binding.host
    this.port = binding.port
    this.#remember(binding)
  }

  /**
   * Whether the key's current coordinator binding is connected now; a past lookup alone is not
   * a connection.
   * @returns {boolean}
   */
  isConnected() {
    const binding = this.#currentBinding()
    return Boolean(binding && !binding.transport.retired && binding.transport.broker.isConnected())
  }

  /**
   * The ApiVersions ranges by API key, as `Broker#versions`: those the key's current coordinator
   * connection negotiated when it is to this Broker's `nodeId`, else those of the last binding
   * this facade used (a lookup always negotiated them), else those the ordinary broker of
   * `nodeId` negotiated. Undefined only when none of them is known.
   * @returns {object|undefined}
   */
  get versions() {
    const binding = this.#currentBinding()
    return (
      (binding?.nodeId === this.nodeId ? binding.transport.broker.versions : undefined) ??
      this.#versions ??
      this.#cluster.brokerPool.brokers[this.nodeId]?.versions
    )
  }

  /**
   * Holds one coordinator lease and connects its binding, discovering again when needed. Idempotent
   * while connected; a failure releases the lease it took.
   * @returns {Promise<void>}
   * @throws {KafkaJSConnectionError} when the cluster lifecycle the lookup belonged to has ended
   * @throws {Error} discovery or setup failure
   */
  async connect() {
    this.#assertCurrent()
    if (!this.#lease?.active) {
      this.#lease = this.#registry.acquireLease({
        coordinatorType: this.#coordinatorType,
        key: this.#key,
      })
    }
    const lease = this.#lease
    try {
      this.#remember(await this.#registry.resolve(lease))
    } catch (error) {
      if (this.#lease === lease) this.#lease = null
      lease.release()
      throw error
    }
  }

  /**
   * Releases the lease `connect()` holds. Idempotent; never closes a connection another owner of
   * the coordinator still uses.
   * @returns {Promise<void>}
   */
  async disconnect() {
    const lease = this.#lease
    this.#lease = null
    lease?.release()
  }

  /**
   * Sends one group or transaction request on the key's coordinator transport under a lease held
   * for this call. An error that loses the coordinator (connection failure, timeout,
   * NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE) drops the binding for every owner of the key, so
   * the next call or lookup discovers again.
   * @param {string} name Broker method
   * @param {any[]} args
   * @returns {Promise<any>} the method's result
   */
  async coordinatorRequest(name, args) {
    this.#assertCurrent()
    const lease = this.#registry.acquireLease({
      coordinatorType: this.#coordinatorType,
      key: this.#key,
    })
    let used = null
    try {
      return await this.#registry.send(lease, (broker, binding) => {
        used = binding
        this.#remember(binding)
        return broker[name](...args)
      })
    } catch (error) {
      if (used && losesCoordinator(error)) this.#registry.invalidateBinding(lease, used, error)
      throw error
    } finally {
      lease.release()
    }
  }

  /**
   * Sends one ordinary request to the broker the lookup named: on the cluster's ordinary broker
   * when its id and address match, otherwise on a short-lived ordinary connection to the address.
   * @param {string} name Broker method
   * @param {any[]} args
   * @returns {Promise<any>} the method's result
   */
  async ordinaryRequest(name, args) {
    this.#assertCurrent()
    const { nodeId, host, port } = this
    const sameAddress = (broker) =>
      broker?.connectionPool?.host === host && broker.connectionPool.port === port
    if (sameAddress(this.#cluster.brokerPool.brokers[nodeId])) {
      const broker = await this.#cluster.findBroker({ nodeId })
      if (sameAddress(broker)) return await broker[name](...args)
    }

    const direct = this.#registry.acquireDirect({ nodeId, host, port })
    try {
      await direct.ready()
      this.#assertCurrent()
      return await direct.broker[name](...args)
    } finally {
      direct.release()
    }
  }

  /** @returns {object|null} the key's binding in the lookup's lifecycle, or null */
  #currentBinding() {
    if (this.#registry.lifecycle !== this.#lifecycle) return null
    return this.#registry.currentBinding({
      coordinatorType: this.#coordinatorType,
      key: this.#key,
    })
  }

  /** @returns {void} */
  #assertCurrent() {
    if (this.#registry.lifecycle !== this.#lifecycle) {
      throw new KafkaJSConnectionError(
        `The coordinator of "${this.#key}" was looked up before the cluster disconnected; look it up again`,
        { broker: `${this.host}:${this.port}` }
      )
    }
  }

  /**
   * Copies the binding's destination and negotiated features as plain values.
   * @param {object} binding
   * @returns {void}
   */
  #remember(binding) {
    this.nodeId = binding.nodeId
    this.host = binding.host
    this.port = binding.port
    const { versions, finalizedFeatures, finalizedFeaturesEpoch } = binding.transport.broker
    this.#versions = versions ?? this.#versions
    this.finalizedFeatures = { ...finalizedFeatures }
    this.finalizedFeaturesEpoch = finalizedFeaturesEpoch
  }
}

for (const name of requestMethods()) {
  const route = COORDINATOR_REQUESTS.has(name) ? 'coordinatorRequest' : 'ordinaryRequest'
  Object.defineProperty(CoordinatorBroker.prototype, name, {
    configurable: true,
    writable: true,
    value: function (...args) {
      return this[route](name, args)
    },
  })
}

CoordinatorBroker.requestMethods = requestMethods
CoordinatorBroker.COORDINATOR_REQUESTS = COORDINATOR_REQUESTS

module.exports = CoordinatorBroker
