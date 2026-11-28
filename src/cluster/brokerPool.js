const {
  currentDeadline,
  checked,
  shareMetadata,
  sharedSetup,
  retrierOf,
  withAdminGuard,
} = require('../admin/deadline')
const { isNativeError } = require('util').types
const describeThrown = require('../network/describeThrown')
const Broker = require('../broker')
const { NodeSetupStates } = require('../network/connectionSetup')
const MetadataCache = require('./metadataCache')
const EndpointOrder = require('./endpointOrder')
const createRetry = require('../retry')
const shuffle = require('../utils/shuffle')
const { CLUSTER_REBOOTSTRAP } = require('./instrumentationEvents')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSProtocolError,
  KafkaJSNonRetriableError,
} = require('../errors')
const { isConnectionFailure } = require('../network/connectionFailure')
const { failure, createErrorFromCode } = require('../protocol/error')
const { checkPartitions } = require('../protocol/requests/metadata')

/** The code a consumer's named refresh isolates for an established target. */
const UNKNOWN_TOPIC_OR_PARTITION = 3
/** How long an isolated target counts as known before it is asked for again, at most. */
const ISOLATED_RECHECK_MS = 1000

/** Topic errors that drop an earlier producer target the broker no longer serves. */
const DROPPED_TOPIC_ERRORS = new Set([
  'UNKNOWN_TOPIC_OR_PARTITION',
  'INVALID_TOPIC_EXCEPTION',
  'TOPIC_AUTHORIZATION_FAILED',
])

const { keys, assign, values } = Object

/**
 * @typedef {object} TopicMetadataStatus
 * @property {string} topic a consumer target
 * @property {'unavailable'|'available'} status
 * @property {string|null} type `UNKNOWN_TOPIC_OR_PARTITION` when unavailable, null when available
 * @property {number} code 3 when unavailable, 0 when available
 */

/**
 * @typedef {object} TargetEstablishment
 * @property {(topic: string) => boolean} isEstablished whether a metadata answer accepted the
 *   topic for its current declaration, or it is a first-add row
 * @property {(topic: string) => boolean} isTarget whether the topic is still a target
 * @property {(topics: string[]) => void} establish records the topics an answer accepted, unless a
 *   target was removed since the capture
 */

/**
 * Whether a cached broker now has another address. A rack is not part of a broker's identity: a
 * new rack is written onto the cached connection pool in place, with no new connection.
 * @param {Broker} broker
 * @param {{ host: string, port: number }} address
 * @returns {boolean}
 */
const hasBrokerMoved = (broker, { host, port }) =>
  broker.connectionPool.host !== host || broker.connectionPool.port !== port

/**
 * @param {{host: string, port: number}} endpoint
 * @returns {string} setup inventory and ordering key
 */
const endpointAddress = ({ host, port }) => `${host}:${port}`

/**
 * @param {{nodeId: number, host: string, port: number}} endpoint
 * @returns {boolean} whether the row names a node and explicit destination
 */
const usableEndpoint = ({ nodeId, host, port }) =>
  Number.isInteger(nodeId) && nodeId >= 0 && Boolean(host) && Number.isInteger(port) && port > 0

/**
 * The broker option of a producer lifecycle's private pre-write check, as an argument list: none
 * without a lifecycle, so an unfenced call keeps the shape it always had.
 * @param {import('../producer/generation')} [fence]
 * @returns {[{ guard: () => Error|null }]|[]}
 */
const guardArgs = (fence) => (fence ? [{ guard: fence.guard }] : [])

/**
 * The lifecycle a recovery checks, rebuilt from the private pre-write check a broker was called
 * with: a broker is handed `fence.guard` and nothing else. It answers only `closed` and `check()`,
 * all a rebootstrap asks of its fence, and keeps `guard` so recoveries of one lifecycle share.
 * @param {() => Error|null} guard the check the failed `connect()` was called with
 * @returns {{ guard: () => Error|null, closed: boolean, check: () => void }}
 */
const fenceOf = (guard) => ({
  guard,
  get closed() {
    return Boolean(guard())
  },
  check() {
    const refusal = guard()
    if (refusal) throw refusal
  },
})

// Bounds the `.cause` walk below: no currently-reachable chain is anywhere near this deep, so it
// only guards against a future, accidentally self-referential `cause` looping forever.
const MAX_CAUSE_CHAIN_DEPTH = 10

/**
 * True when `error`, or anything in its `cause` chain, is a rejected SASL credential
 * (`KafkaJSSASLAuthenticationError`) - matches the `getOriginalCause` idiom `src/consumer/index.js`
 * uses for the same purpose. A bad credential means the broker is fine and reachable; only this
 * client is at fault, which no rebootstrap can fix.
 * @param {Error|null|undefined} error
 * @returns {boolean}
 */
const isAuthenticationFailure = (error) => {
  let current = error
  for (let depth = 0; current != null && depth < MAX_CAUSE_CHAIN_DEPTH; depth += 1) {
    if (current.name === 'KafkaJSSASLAuthenticationError') {
      return true
    }
    current = current.cause
  }
  return false
}

/** @type {WeakMap<object[], Map<string, object>>} see `BrokerPool.topicRowsByName` */
const topicRowIndexes = new WeakMap()

const PRIVATE = {
  REBOOTSTRAP: Symbol('private:BrokerPool:rebootstrap'),
}

module.exports = class BrokerPool {
  /**
   * Owns broker readiness and retained routing responses; optional producer captures fence topic merges.
   * @param {object} options
   * @param {object|null} [options.telemetryMetrics=null] private numeric observer of this client,
   *   never shared with the dedicated telemetry transport
   * @param {import("./connectionPoolBuilder").ConnectionPoolBuilder} options.connectionPoolBuilder
   * @param {import("./bootstrapResolution")|null} [options.bootstrapResolution] Cluster-owned
   *   readiness gate; omitted when disabled to preserve the synchronous connection path
   * @param {import("../../types").Logger} options.logger
   * @param {import("./metadataCache")} [options.metadataCache] optional: a `BrokerPool` owns its
   *   metadata and is usable standalone, so it defaults to a private cache rather than requiring
   *   a collaborator it can build itself. `Cluster` always injects its own, which is then the
   *   single instance every route reads.
   * @param {(topics: string[]) => ((topic: string) => boolean)} [options.captureTopics] scoped producer publication predicate
   * @param {(topic: string) => boolean} [options.dropTopic] required when `captureTopics` is
   *   given: forgets a producer target the broker no longer serves, unless producer work still
   *   owns it; returns whether it did
   * @param {(topic: string) => boolean} [options.isNewTarget] required when `captureTopics` is
   *   given: whether a producer target is being added by the call in progress, so its refusal
   *   fails that call instead of being dropped
   * @param {(status: TopicMetadataStatus) => void} [options.onTopicMetadataStatus] given only
   *   for a consumer's cluster: its named refreshes isolate an established target answered
   *   `UNKNOWN_TOPIC_OR_PARTITION` (see `isolateUnknownTopics`) and report each change of that
   *   topic's status here
   * @param {() => TargetEstablishment} [options.captureEstablishment] required with
   *   `onTopicMetadataStatus`: captures, when a named refresh begins, which targets a metadata
   *   answer has accepted (see `Cluster#captureEstablishment`)
   * @param {import("../instrumentation/emitter")|null} [options.instrumentationEmitter]
   * @param {import("../../types").RetryOptions} [options.retry]
   * @param {number} [options.drainTimeout] obsolete-resource drain bound in milliseconds
   * @param {boolean} [options.allowAutoTopicCreation]
   * @param {number} [options.authenticationTimeout]
   * @param {number} [options.metadataMaxAge]
   * @param {'rebootstrap'|'none'} [options.metadataRecoveryStrategy='rebootstrap'] KIP-899/1102:
   *   `'rebootstrap'` enables all three triggers in `refreshMetadata`/`findConnectedBroker`, and
   *   the same recovery on a `REBOOTSTRAP_REQUIRED` answer to ApiVersions (KIP-1242);
   *   `'none'` disables them, sends no cluster or node id in ApiVersions and leaves
   *   `REBOOTSTRAP_REQUIRED` (129) as a plain protocol error.
   * @param {boolean} [options.metadataClusterCheck=true] `false` makes every broker of this pool
   *   send no cluster or node id in ApiVersions v5; recovery on `REBOOTSTRAP_REQUIRED` is unchanged.
   * @param {number} [options.metadataRecoveryRebootstrapTriggerMs=300000] how long metadata must
   *   fail *continuously* (trigger (a)) before a rebootstrap fires.
   */
  constructor({
    telemetryMetrics = null,
    connectionPoolBuilder,
    bootstrapResolution = null,
    logger,
    metadataCache,
    captureTopics,
    dropTopic,
    isNewTarget,
    onTopicMetadataStatus,
    captureEstablishment,
    instrumentationEmitter,
    retry,
    allowAutoTopicCreation,
    authenticationTimeout,
    metadataMaxAge,
    metadataRecoveryStrategy,
    metadataClusterCheck,
    metadataRecoveryRebootstrapTriggerMs,
    drainTimeout,
  }) {
    this.captureTopics = captureTopics
    this.dropTopic = dropTopic
    this.isNewTarget = isNewTarget
    this.onTopicMetadataStatus = onTopicMetadataStatus
    this.captureEstablishment = captureEstablishment
    /** @type {Set<string>|null} the isolated targets: never more than the current targets */
    this.unavailableTopics = onTopicMetadataStatus ? new Set() : null
    /** When an isolated target stops counting as known to `refreshMetadataIfNecessary`. */
    this.isolatedRecheckAt = 0
    this.telemetryMetrics = telemetryMetrics
    this.telemetryNodeRevision = 0n
    this.drainTimeout = drainTimeout
    this.retiredBrokers = new WeakSet()
    /**
     * Brokers a disconnect, a failure removal or a replacement detached, each with the settlement
     * of its drains, until those settle: a later disconnect reaches their sockets again and awaits
     * them.
     * @type {Map<import('../broker'), Promise<unknown>>}
     */
    this.draining = new Map()
    /**
     * Replaced or never-installed connection pools, each with the settlement of its drains, until
     * those settle; a later disconnect destroys them again and awaits them.
     * @type {Map<import('../network/connectionPool'), Promise<unknown>>}
     */
    this.drainingPools = new Map()
    this.rootLogger = logger
    this.connectionPoolBuilder = connectionPoolBuilder
    this.bootstrapResolution = bootstrapResolution
    this.metadataMaxAge = metadataMaxAge || 0
    this.logger = logger.namespace('BrokerPool')
    this.retryOptions = assign({}, retry)
    this.retrier = (action) => retrierOf(this.retryOptions)(action)
    this.authenticationTimeout = authenticationTimeout ?? 10000
    this.metadataCache = metadataCache ?? new MetadataCache({ logger })
    this.instrumentationEmitter = instrumentationEmitter ?? null

    // Broker address -> blackout entry, shared by every ConnectionPool this BrokerPool builds
    // (see buildConnectionPool), so a pool rebuilt after a connection error (seed rotation,
    // illegal SASL state) keeps the blackout instead of starting over with an empty one.
    this.authenticationBlackout = new Map()
    this.setupStates = null
    this.setupMetadataEndpoints = new Map()
    /** @type {Map<string, {endpoint: object, stamp: number, address: string}>} the latest response's rows */
    this.metadataEndpointRows = new Map()
    /**
     * The node each coordinator lookup key last resolved to, while that node's route is one a
     * coordinator answer moved; such a route lasts while a key names it (see `EndpointOrder`).
     * @type {Map<string, string>}
     */
    this.coordinatorNodes = new Map()

    this.telemetryAdvertisementListener = null
    /**
     * Every broker of this pool is built here, so each one names the identity the pool currently
     * holds in its ApiVersions requests, follows the pool's recovery strategy and reports a
     * REBOOTSTRAP_REQUIRED answer to `onApiVersionsFailure`.
     * @param {object} options the `Broker` options the call site chooses
     * @param {boolean} [options.deferTelemetry] bind after a staged endpoint is published
     * @returns {Broker}
     */
    this.createBroker = ({ deferTelemetry = false, ...options }) => {
      const broker = new Broker({
        onReady: () => {
          this.bindTelemetryNode(broker)
          this.telemetryAdvertisementListener?.()
        },
        allowAutoTopicCreation,
        authenticationTimeout,
        metadataRecoveryStrategy: this.metadataRecoveryStrategy,
        metadataClusterCheck: this.metadataClusterCheck,
        metadataIdentity: () => ({
          clusterId: this.metadata?.clusterId ?? null,
          nodeId: broker.nodeId ?? -1,
        }),
        onApiVersionsFailure: (error, source) => this.onApiVersionsFailure(error, source),
        ...options,
      })
      if (!deferTelemetry) this.bindTelemetryNode(broker)
      return broker
    }

    this.brokers = {}
    this.telemetryEndpointRevision = 0n
    this.telemetryAdvertisements = new WeakMap()
    /** @type {Broker | undefined} */
    this.seedBroker = undefined
    /** @type {import("../../types").BrokerMetadata | null} */
    this.metadata = null
    this.metadataExpireAt = null
    /** Counts `disconnect()` calls: a refresh started before one installs nothing after it. */
    this.disconnects = 0
    /** Counts committed rebootstraps: a refresh sent before one installs nothing after it. */
    this.recoveries = 0
    /** Counts the responses published to `this.metadata`, so a refresh can tell it was superseded. */
    this.metadataPublications = 0
    /** Orders every write of a node's endpoint into `this.brokers`; see `writeNodeEndpoint`. */
    this.endpointOrder = new EndpointOrder()
    /** @type {import('../consumer/subscription')|null} default scope of a client-pattern consumer */
    this.consumerMetadataScope = null
    /** Advances when the default scope is registered or released, fencing earlier unscoped work. */
    this.consumerMetadataGeneration = 0
    /** Whether the consumer subscribes by a broker-side regex; no lookup by name may create then. */
    this.consumerBrokerRegex = false
    this.versions = null

    this.metadataRecoveryStrategy = metadataRecoveryStrategy ?? 'rebootstrap'
    this.metadataClusterCheck = metadataClusterCheck ?? true
    this.metadataRecoveryRebootstrapTriggerMs = metadataRecoveryRebootstrapTriggerMs ?? 300000

    /**
     * Failures `onApiVersionsFailure` already recovered from, and the synthetic refusals of
     * overtaken refreshes, so a surrounding catch starts no recovery from them.
     */
    this.recoveredFailures = new WeakSet()

    /** Set at the first failed metadata attempt following a success; cleared on any success. */
    this.metadataUnavailableSince = null
    /**
     * Kept as internal state, not read by either trigger: an earlier design additionally bounded
     * trigger (a)'s restart and trigger (c) against this timestamp, but `metadataUnavailableSince`
     * (cleared by every `rebootstrap()`) and `rebootstrapArmed` (armed only by a post-rebootstrap
     * success) already cap each trigger's rate on their own, which made the extra bound
     * redundant rather than stricter. Available for a future bound or for surfacing on the
     * `REBOOTSTRAP` event payload; neither is done yet.
     */
    this.lastRebootstrapAt = null
    /** A successful metadata response since the last rebootstrap arms triggers (a) and (c). */
    this.rebootstrapArmed = false

    this[PRIVATE.REBOOTSTRAP] = shareMetadata(
      async (reason, { fence } = {}) => {
        fence?.check()
        checked(null)
        const seed = this.seedBroker
        const table = this.brokers
        const publication = this.metadataPublications
        const brokers = new Set([seed, ...values(table)])
        const ownsRouting = () =>
          this.brokers === table && this.metadataPublications === publication
        const installed = await this.createSeedBroker({
          fence,
          isCurrent: () => ownsRouting() && this.seedBroker === seed,
        })
        fence?.check()
        checked(null)
        if (!ownsRouting() || this.seedBroker !== installed) {
          throw new KafkaJSConnectionError('Recovery routing was superseded')
        }
        this.recoveries++
        this.endpointOrder.supersedeAll()
        this.metadataEndpointRows.clear()
        this.coordinatorNodes.clear()
        this.metadata = null
        this.metadataExpireAt = null
        for (const broker of values(table)) brokers.add(broker)
        for (const broker of brokers) {
          if (broker !== seed && broker !== installed) this.closeObsolete(broker)
        }
        this.setupMetadataEndpoints.clear()
        this.retainSetupEndpoints()
        this.lastRebootstrapAt = Date.now()
        this.metadataUnavailableSince = null
        this.rebootstrapArmed = false
        // Routing listeners wake only once nothing of the old cluster is left to route to.
        this.metadataCache.clear()
        this.logger.warn('Rebootstrapping the client from the configured broker list', { reason })
        this.emit(CLUSTER_REBOOTSTRAP, { reason })
      },
      (reason, { fence } = {}) => fence?.guard ?? fence
    )
  }

  /**
   * Drops every connection and every piece of cluster state derived from metadata, then rebuilds
   * the seed broker from the configured broker list.
   *
   * Deliberately does **not** call `disconnect()`: that clears `authenticationBlackout`, and a
   * rebootstrap must never hand a broker that just rejected our credentials a fresh, immediate
   * authentication attempt. The negotiated `versions` table is kept for the same reason it is
   * kept across a reconnect - it belongs to the broker software, not to the metadata.
   *
   * A replacement seed is installed before the old identities are detached and retired: those
   * captured before the build and every broker of the table, including one added during the
   * build. Setup endpoints are cleared, and routing listeners are woken only after that. A metadata
   * refresh sent before the rebootstrap installs nothing after it and rejects as retriable.
   * Draining proceeds in the background under the configured obsolete-resource bound.
   *
   * Concurrent callers join one in-flight rebootstrap, except that a producer lifecycle's call
   * joins only calls of the same lifecycle. Once that lifecycle closed, its rebootstrap tears
   * nothing down, retires a pool built meanwhile unused, and publishes no clock reset or event.
   *
   * **Re-entrancy invariant**: this is awaited from two places - the whole-body catch in
   * `refreshMetadata`, and `findConnectedBroker()` inside that method's retry callback - which
   * are different promises, so there is no deadlock. It must stay that way: nothing this method
   * calls (`createSeedBroker()` included) may call back into `findConnectedBroker` or
   * `refreshMetadata`, because a caller re-entering its own shared promise would await itself.
   *
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-899%3A+Allow+producer+and+consumer+clients+to+rebootstrap
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-1102%3A+Enable+clients+to+rebootstrap+based+on+timeout+or+error+code
   * @public
   * @param {'timeout'|'required'|'all-brokers-unavailable'} reason
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async rebootstrap(reason, { fence } = {}) {
    return this[PRIVATE.REBOOTSTRAP](reason, { fence })
  }

  /**
   * The retrier of work that belongs to one producer lifecycle: it stops at once, with the
   * lifecycle's close error, when the lifecycle closes. Counts and delays are the pool's own.
   * @public
   * @param {import('../producer/generation')} [fence] the captured producer lifecycle
   * @returns {import('../retry').Retrier} the pool's own retrier when there is no lifecycle
   */
  retryFor(fence) {
    return fence ? createRetry({ ...this.retryOptions, fence }) : this.retrier
  }

  /** Reconciles eligible endpoints while retaining active attempts. @returns {void} */
  retainSetupEndpoints() {
    this.setupStates?.retain([
      ...(this.connectionPoolBuilder.bootstrapEndpoints || []),
      ...this.setupMetadataEndpoints.values(),
    ])
  }

  /**
   * Updates setup retention for a single independently observed route.
   * @param {number|string} nodeId
   * @param {string|undefined} address current intended address, or undefined on removal
   * @returns {void}
   */
  updateSetupEndpoint(nodeId, address) {
    const key = String(nodeId)
    const previous = this.setupMetadataEndpoints.get(key)
    if (address === undefined) this.setupMetadataEndpoints.delete(key)
    else this.setupMetadataEndpoints.set(key, address)
    this.setupStates?.replaceEndpoint(previous, address)
  }

  /**
   * Binds a current known node outside response completion; a bootstrap endpoint without a node id
   * gets a null slot, so successful connects count but no node gauge appears. Each concrete pool
   * receives one non-reused local endpoint revision.
   * @param {import('../broker')} broker current broker and its concrete pool
   * @returns {void} observer failures cannot change metadata publication or core outcomes
   */
  bindTelemetryNode(broker) {
    if (!this.telemetryMetrics) return
    try {
      const pool = broker.connectionPool
      if (pool.telemetryNodeRevision === undefined) {
        pool.telemetryNodeRevision = ++this.telemetryNodeRevision
      }
      const slot = this.telemetryMetrics.bindNode({
        nodeId: broker.nodeId,
        endpoint: `${pool.host}:${pool.port}`,
        endpointRevision: pool.telemetryNodeRevision,
      })
      pool.telemetrySlot = slot
      for (const connection of pool.pool) {
        connection.setTelemetryObserver(this.telemetryMetrics, slot, pool)
      }
    } catch {}
  }

  /**
   * Reissues slots after transient collector reset for current normal pools, including ready
   * sockets that need no new setup. Retired pools and the dedicated telemetry pool stay fenced.
   * @returns {void} bounded to the current broker inventory; no network or request-path work
   */
  rebindTelemetryNodes() {
    if (!this.telemetryMetrics) return
    const brokers = new Set([this.seedBroker, ...Object.values(this.brokers)])
    for (const broker of brokers) {
      if (
        broker &&
        !this.retiredBrokers.has(broker) &&
        !broker.retired &&
        !broker.connectionPool.retired
      )
        this.bindTelemetryNode(broker)
    }
  }

  /**
   * Retires a pool's node identity so late responses of its sockets cannot relabel a replacement.
   * @private
   * @param {import('../network/connectionPool')} pool pool leaving service
   * @returns {void} contained; never changes the caller's outcome
   */
  retireTelemetryNode(pool) {
    if (!this.telemetryMetrics || !pool.telemetrySlot) return
    try {
      this.telemetryMetrics.retireNode(pool.telemetrySlot)
    } catch {}
  }

  /**
   * Builds a connection pool via the injected builder and stamps it with this client's
   * authenticationTimeout and this BrokerPool's shared authenticationBlackout map. Every pool
   * this BrokerPool creates goes through here so a pool rebuilt after a connection error keeps
   * both, instead of a fresh pool silently losing the blackout (and falling back to the 1s
   * floor for its window) the way a bare `connectionPoolBuilder.build()` call would.
   *
   * @private
   * @param {{ host?: string, port?: number, rack?: string }} [destination]
   * @param {object} [options] captured installation ownership
   * @param {import('../producer/generation')} [options.fence] original producer lifecycle
   * @param {() => boolean} [options.isCurrent] routing identity checked before setup publication
   * @returns {Promise<import("../network/connectionPool")|null>} a current pool with shared setup
   *   state, or null after closing a stale routing build without publishing its setup inventory
   * @throws {Error} original lifecycle or discovery refusal; closes only the unused pool
   */
  async buildConnectionPool(destination, { fence, isCurrent = () => true } = {}) {
    const owner = currentDeadline()
    fence?.check()
    owner?.check()
    const connectionPool = await this.connectionPoolBuilder.build(destination)
    try {
      fence?.check()
      owner?.check()
    } catch (error) {
      this.closePool(connectionPool)
      throw error
    }
    if (!isCurrent()) {
      this.closePool(connectionPool)
      return null
    }
    connectionPool.authenticationTimeout = this.authenticationTimeout
    connectionPool.authenticationBlackout = this.authenticationBlackout
    if (!this.setupStates) {
      this.setupStates = new NodeSetupStates(connectionPool.setupPolicy)
      this.retainSetupEndpoints()
    } else if (!destination) {
      this.retainSetupEndpoints()
    }
    connectionPool.setupStates = this.setupStates
    return connectionPool
  }

  /**
   * Applies the broker endpoints a leadership error carried (KIP-951), so the client can talk to
   * a new leader without waiting for a metadata refresh.
   *
   * A `Broker` wraps a connection pool whose address is fixed at construction, so an endpoint
   * whose host or port differs from the cached one is a *replacement*, not an update: a new pool
   * is built (through `buildConnectionPool`, which carries the shared authentication blackout)
   * and the old broker is retired. The replacement is built with the same fields the
   * metadata refresh path uses, `versions` included, so the request the hint is trying to make
   * fast does not pay a fresh ApiVersions round trip. A new rack alone is written in place.
   *
   * The old broker is retired in the background. It refuses new work while requests already
   * in flight can finish up to drainTimeout, then its sockets close and queued work rejects.
   * Recovery never waits for that drain.
   *
   * Each endpoint goes through the same writer as Metadata and FindCoordinator. The whole hint
   * claims its rows before any build starts, so a suspended row cannot extend its authority.
   *
   * Three cases never build a bare replacement:
   * - **The seed broker.** `refreshMetadata` can adopt `this.seedBroker` into `this.brokers` under
   *   a real node id; every other broker-pool method (`hasConnectedBrokers`, `connect`,
   *   `findConnectedBroker`'s fallback) reads `this.seedBroker` directly, so swapping that object
   *   out from under it would leave them holding a stale, disconnected reference. When the entry
   *   at `nodeId` *is* the seed, its connection pool is swapped in place instead - the seed's
   *   identity and `this.seedBroker` never change - and the pool it was using is drained
   *   separately. A seed pool can acquire one node identity. Another ID at the same address
   *   receives an independent pool.
   * - **An endpoint with no usable address.** A blank host or a non-positive port is exactly the
   *   input `connectionPoolBuilder` treats as "no destination given" and answers with the next
   *   configured bootstrap broker - silently pointing this node id at an unrelated broker. Such an
   *   endpoint is skipped, as is one whose node id is not an integer of 0 or more (a broker that
   *   names no node says -1).
   * - **A world that moved on underneath one `await`.** Between reading the current broker and the
   *   built replacement pool becoming ready, a concurrent rebootstrap/disconnect can empty
   *   `this.brokers` or install another seed, or a newer Metadata response, hint or coordinator
   *   answer can observe the same node. The table (and, for the seed, `this.seedBroker`) and the
   *   node's newest observation are re-checked before writing; on a mismatch the freshly built
   *   pool - never handed to a `Broker` - is retired instead of overwriting whatever is there now.
   *
   * The set is ordered against every other source of a node's address by one stamp,
   * `observedAt`, taken before its first pool build: every usable first row per node claims its
   * node with it at once (`EndpointOrder`), before any build can suspend. Installation is all or
   * none. Every replacement pool is built next. Then one synchronous step, which calls no
   * application code, checks again the lifecycle, the routing generation, the deadline, `admits`,
   * every row and `required`. A row holds while its claim is still its node's newest and the table
   * still holds what the row was staged against: the same table, the same broker for its node (or
   * still none) with the same connection pool, and the seed it swaps (held by that node alone) or
   * adopts (held by no node). A row also holds when a newer observation already installed the
   * row's own address; it then writes nothing. `required` must be in the table once the rows are
   * written, and no observation newer than the set may intend another address or a removal for
   * it, also when no row names it. When any of them refuses, or a pool build was refused, every
   * built pool is retired, every claim is withdrawn, nothing changes and `commit` is not called.
   * Otherwise every endpoint is written into the table and `commit` runs in that same step; only
   * after it are the replaced brokers and pools retired and the telemetry bound, which can reach
   * application code. `admits` and `commit` are the caller's own authority and its own write, such
   * as a leader hint the metadata cache would still accept and its route
   * (`Cluster#applyLeaderHint`). An endpoint whose node id an earlier endpoint of the same call
   * named is ignored.
   *
   * Adding an unknown node id is allowed; removing one is not. A later Metadata response that no
   * longer lists a hinted node removes it (see `EndpointOrder`).
   *
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-951%3A+Leader+discovery+optimisations+for+the+client
   * @public
   * @param {{ nodeId: number, host: string, port: number, rack: string|null }[]} [nodeEndpoints]
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] captured producer lifecycle; a pool
   *   completed after its close is retired unused and changes no routing state
   * @param {() => boolean} [options.admits] whether the endpoints may still be installed; asked
   *   before each pool's setup is published and again at the commit
   * @param {number} [options.required] a node the table must hold once the endpoints are written,
   *   at an address no newer observation contradicts; the whole call is refused otherwise
   * @param {() => void} [options.commit] the caller's own write, made in the same synchronous step
   *   as the table's, and only when the endpoints are written
   * @param {number} [options.observedAt] the set's stamp (`endpointStamp()`), taken before the
   *   caller's first await on the set; now when omitted
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async applyNodeEndpoints(
    nodeEndpoints,
    { fence, admits = () => true, required, commit, observedAt = this.endpointStamp() } = {}
  ) {
    fence?.check()
    checked(null)
    const table = this.brokers
    const staged = []
    const discard = () => {
      for (const { connectionPool, claim } of staged) {
        if (connectionPool) this.closePool(connectionPool)
        this.withdrawClaim(claim)
      }
      staged.length = 0
    }
    const refuse = () => {
      discard()
      fence?.check()
      checked(null)
    }
    for (const endpoint of nodeEndpoints || []) {
      const { nodeId } = endpoint
      if (!usableEndpoint(endpoint) || staged.some((other) => other.nodeId === nodeId)) continue
      const address = endpointAddress(endpoint)
      const claim = this.endpointOrder.claim(nodeId, observedAt, address, 'hint')
      if (claim) this.updateSetupEndpoint(nodeId, address)
      staged.push(this.stageEndpoint(table, endpoint, staged, claim))
    }
    try {
      for (const endpoint of staged) {
        if (!endpoint.needsPool) continue
        if (!admits() || !staged.every((row) => this.rowHolds(table, row))) {
          refuse()
          return
        }
        const { host, port, rack } = endpoint
        endpoint.connectionPool = await this.buildConnectionPool(
          { host, port, rack },
          { fence, isCurrent: () => admits() && this.rowHolds(table, endpoint) }
        )
        if (!endpoint.connectionPool || fence?.closed || currentDeadline()?.guard()) {
          refuse()
          return
        }
      }
    } catch (error) {
      discard()
      throw error
    }

    if (
      fence?.closed ||
      currentDeadline()?.guard() ||
      !this.endpointOrder.isCurrent(observedAt) ||
      !admits() ||
      !staged.every((endpoint) => this.rowHolds(table, endpoint)) ||
      (required !== undefined && !this.leaderHolds(table, staged, required, observedAt))
    ) {
      refuse()
      return
    }

    const afterCommit = staged.map((endpoint) => this.installEndpoint(table, endpoint))
    try {
      commit?.()
    } finally {
      for (const finish of afterCommit) finish?.()
    }
  }

  /**
   * Reconciles one endpoint a FindCoordinator answer named for a node, whether or not the table
   * holds that node, through `writeNodeEndpoint`: the answer claims the node with the stamp of its
   * request, and a writer that installs nothing withdraws that claim, so an abandoned answer never
   * strands the node. An endpoint equal to the table's costs nothing but an in-place rack write,
   * and returns synchronously. With `owner`, a route the answer moved lasts while that lookup key
   * still names the node (see `EndpointOrder`).
   * @public
   * @param {{ nodeId: number, host: string, port: number, rack?: string|null }} endpoint a
   *   missing `rack` (FindCoordinator carries none) keeps the rack the table holds
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] captured producer lifecycle; a pool
   *   completed after its close is retired unused and changes no routing state
   * @param {number} [options.observedAt] `endpointStamp()` taken as the request that carried the
   *   endpoint was sent; the endpoint counts as observed now when omitted
   * @param {string} [options.owner] the coordinator lookup key the answer is for
   * @returns {boolean|Promise<boolean>} whether the table holds the node at this endpoint
   *   afterwards; a promise only while a replacement pool is built. False when the endpoint is
   *   unusable, or a newer observation of the node took its place.
   * @throws {Error} the lifecycle's close error
   */
  applyNodeEndpoint(endpoint, { fence, observedAt = this.endpointStamp(), owner } = {}) {
    fence?.check()
    checked(null)
    if (!usableEndpoint(endpoint)) return this.recordCoordinator(owner, endpoint.nodeId, false)
    const { nodeId } = endpoint
    const address = endpointAddress(endpoint)
    const claim = this.endpointOrder.claim(nodeId, observedAt, address, 'coordinator')
    if (!claim) {
      return this.recordCoordinator(owner, nodeId, this.holdsEndpoint(nodeId, endpoint, observedAt))
    }
    this.updateSetupEndpoint(nodeId, address)
    let writing
    try {
      writing = this.writeNodeEndpoint(nodeId, this.brokers[nodeId], endpoint, {
        claim,
        observedAt,
        fence,
        adoptable: this.captureSeed(),
      })
    } catch (error) {
      this.withdrawClaim(claim)
      throw error
    }
    if (!(writing instanceof Promise)) {
      this.withdrawClaim(claim)
      return this.recordCoordinator(owner, nodeId, writing)
    }
    return writing
      .finally(() => this.withdrawClaim(claim))
      .then((held) => this.recordCoordinator(owner, nodeId, held))
  }

  /**
   * Records which node a coordinator lookup key resolved to, while that node's route is one a
   * coordinator answer moved; any other outcome forgets the key.
   * @private
   * @param {string|undefined} owner the lookup key, if any
   * @param {number} nodeId the node the answer named
   * @param {boolean} held whether the table holds the node at the answered address
   * @returns {boolean} `held`
   */
  recordCoordinator(owner, nodeId, held) {
    if (owner === undefined) return held
    if (held && this.endpointOrder.route(nodeId)?.source === 'coordinator') {
      this.coordinatorNodes.set(owner, String(nodeId))
    } else {
      this.coordinatorNodes.delete(owner)
    }
    return held
  }

  /**
   * Gives up a claim that installed nothing (`EndpointOrder#withdraw`) and points the node's setup
   * inventory at whatever route the node falls back to.
   * @private
   * @param {import('./endpointOrder').Claim|null|undefined} claim
   * @returns {void}
   */
  withdrawClaim(claim) {
    if (!this.endpointOrder.withdraw(claim)) return
    this.updateSetupEndpoint(claim.key, this.endpointOrder.route(claim.key)?.address ?? undefined)
  }

  /**
   * What installing one hinted endpoint will depend on, read now: its claim, the broker the table
   * holds for its node and that broker's connection pool, whether that broker is the seed (whose
   * pool is swapped in place), and, for an unknown node at the address of a seed no node holds and
   * no earlier endpoint of the call adopts, the live seed and concrete pool it adopts. Any other
   * new address needs a pool.
   * @private
   * @param {object} table the broker table the call started with
   * @param {{ nodeId: number, host: string, port: number, rack?: string|null }} address
   * @param {object[]} staged the endpoints of the call staged before this one
   * @param {import('./endpointOrder').Claim|null} claim the row's claim, null when a newer
   *   observation already owned the node
   * @returns {{ nodeId: number, host: string, port: number, rack: string|null|undefined,
   *   claim: import('./endpointOrder').Claim|null, broker: import('../broker')|undefined,
   *   pool: import('../network/connectionPool')|undefined, isSeed: boolean,
   *   seed: import('../broker')|undefined, seedPool: import('../network/connectionPool')|undefined,
   *   needsPool: boolean,
   *   connectionPool: import('../network/connectionPool')|null }}
   */
  stageEndpoint(table, { nodeId, host, port, rack }, staged, claim) {
    const broker = table[nodeId]
    const seed =
      broker === undefined &&
      !staged.some((other) => other.seed !== undefined) &&
      this.adoptsSeed(this.captureSeed(), nodeId, { host, port })
        ? this.seedBroker
        : undefined
    return {
      nodeId,
      host,
      port,
      rack,
      claim,
      broker,
      pool: broker?.connectionPool,
      isSeed: broker !== undefined && broker === this.seedBroker,
      seed,
      seedPool: seed?.connectionPool,
      needsPool: broker ? hasBrokerMoved(broker, { host, port }) : seed === undefined,
      connectionPool: null,
    }
  }

  /**
   * Whether a staged hint row may still be committed: its claim is still its node's newest and the
   * table still holds what it was staged against (`endpointHolds`), or a newer observation already
   * installed the row's own address.
   * @private
   * @param {object} table the broker table the call started with
   * @param {ReturnType<BrokerPool['stageEndpoint']>} endpoint
   * @returns {boolean}
   */
  rowHolds(table, endpoint) {
    if (this.endpointOrder.owns(endpoint.claim) && this.endpointHolds(table, endpoint)) return true
    const broker = this.brokers[endpoint.nodeId]
    return (
      this.brokers === table &&
      this.endpointOrder.intends(endpoint.nodeId, endpointAddress(endpoint)) &&
      broker !== undefined &&
      !hasBrokerMoved(broker, endpoint)
    )
  }

  /**
   * Whether a hint's leader is routable once its rows are written: a row of the set names it, or
   * the table holds it, no row swaps its pool, and no observation newer than the set intends
   * another address or a removal for it.
   * @private
   * @param {object} table the broker table the call started with
   * @param {ReturnType<BrokerPool['stageEndpoint']>[]} staged the set's rows, each checked already
   * @param {number} required the leader's node id
   * @param {number} observedAt the set's stamp
   * @returns {boolean}
   */
  leaderHolds(table, staged, required, observedAt) {
    if (staged.some(({ nodeId }) => nodeId === required)) return true
    const broker = table[required]
    if (broker === undefined) return false
    const route = this.endpointOrder.route(required)
    return (
      !(
        route &&
        route.stamp > observedAt &&
        route.address !== endpointAddress(broker.connectionPool)
      ) &&
      staged.every(({ connectionPool, broker: swapped }) => !connectionPool || swapped !== broker)
    )
  }

  /**
   * A stamp for an endpoint observation about to be requested: a FindCoordinator answer passes it
   * to `applyNodeEndpoint`, so the answer is older than everything observed after its request left.
   * @public
   * @returns {number}
   */
  endpointStamp() {
    return this.endpointOrder.next()
  }

  /**
   * @param {number} stamp observation or operation start
   * @returns {boolean} whether the pool still belongs to the same routing generation
   */
  isEndpointCurrent(stamp) {
    return this.endpointOrder.isCurrent(stamp)
  }

  /**
   * @returns {{broker: Broker, pool: import('../network/connectionPool')}|undefined}
   *   seed adoption candidate captured before reconciliation can suspend
   */
  captureSeed() {
    const broker = this.seedBroker
    return broker && { broker, pool: broker.connectionPool }
  }

  /**
   * Whether a node may adopt the captured seed at this address: it is still the seed, live, on the
   * captured pool and at the address, and no other node id holds it. The seed is held under at
   * most one node id; another id at its address gets its own pool.
   * @private
   * @param {ReturnType<BrokerPool['captureSeed']>} adoptable the captured seed and pool
   * @param {number} nodeId the adopting node
   * @param {{ host: string, port: number }} address the node's endpoint
   * @returns {boolean}
   */
  adoptsSeed(adoptable, nodeId, address) {
    const seed = adoptable?.broker
    return (
      seed !== undefined &&
      seed === this.seedBroker &&
      seed.connectionPool === adoptable.pool &&
      !seed.retired &&
      !adoptable.pool.retired &&
      !hasBrokerMoved(seed, address) &&
      this.holdsSeedAlone(seed, nodeId)
    )
  }

  /**
   * @private
   * @param {Broker} seed the seed broker
   * @param {number|string} nodeId a node id
   * @returns {boolean} whether no node id of the table but this one holds the seed
   */
  holdsSeedAlone(seed, nodeId) {
    const key = String(nodeId)
    return keys(this.brokers).every((other) => other === key || this.brokers[other] !== seed)
  }

  /**
   * Whether the table still holds what an endpoint was staged against (`stageEndpoint`): the same
   * table, the same broker and pool for its node, or still none, and an unchanged seed role. A
   * seed it swaps must still be held by that node alone; a seed it adopts must still be held by no
   * node, live and on the captured pool and address.
   * @private
   * @param {object} table the broker table the call started with
   * @param {ReturnType<BrokerPool['stageEndpoint']>} endpoint
   * @returns {boolean}
   */
  endpointHolds(table, { nodeId, host, port, broker, pool, isSeed, seed, seedPool }) {
    if (this.brokers !== table || table[nodeId] !== broker) return false
    if (broker !== undefined) {
      return (
        broker.connectionPool === pool &&
        (this.seedBroker === broker) === isSeed &&
        (!isSeed || (!broker.retired && !pool.retired && this.holdsSeedAlone(broker, nodeId)))
      )
    }
    return (
      seed === undefined ||
      this.adoptsSeed({ broker: seed, pool: seedPool }, nodeId, { host, port })
    )
  }

  /**
   * Writes one staged hint row into the table, synchronously, calling no application code; the
   * caller has checked that every row holds (`rowHolds`). A row a newer observation already
   * installed writes nothing and gives up its claim and pool. Otherwise its claim settles. The
   * retirement of what it replaced, and the telemetry binding of an installed pool are returned for
   * the caller to run once every endpoint and the route have been written.
   * @private
   * @param {object} table the broker table the call started with
   * @param {ReturnType<BrokerPool['stageEndpoint']>} endpoint
   * @returns {(() => void)|null} the deferred work, if any
   */
  installEndpoint(table, endpoint) {
    const { nodeId, rack, claim, broker, isSeed, seed, connectionPool } = endpoint
    if (!this.endpointOrder.owns(claim) || !this.endpointHolds(table, endpoint)) {
      this.withdrawClaim(claim)
      return connectionPool ? () => this.closePool(connectionPool) : null
    }
    this.endpointOrder.settle(claim)
    if (!connectionPool) {
      if (broker) {
        if (rack !== undefined) broker.connectionPool.rack = rack
        return null
      }
      seed.nodeId = nodeId
      seed.connectionPool.rack = rack ?? null
      this.brokers[nodeId] = seed
      return () => this.bindTelemetryNode(seed)
    }

    if (isSeed) {
      const previous = broker.connectionPool
      if (!broker.replaceConnectionPool(connectionPool)) return null
      return () => {
        this.closePool(previous)
        this.bindTelemetryNode(broker)
      }
    }

    const replacement = this.createBroker({
      logger: this.rootLogger,
      versions: this.versions,
      connectionPool,
      nodeId,
      deferTelemetry: true,
    })
    this.brokers[nodeId] = replacement
    this.detachObsolete(broker)
    return () => {
      this.bindTelemetryNode(replacement)
      this.closeObsolete(broker)
    }
  }

  /**
   * The one write of a single node's endpoint into `this.brokers`, for Metadata responses and
   * FindCoordinator answers (a leader hint's rows are written together by `applyNodeEndpoints`).
   * It writes only while the table still holds `previous` for the node and `claim` is the node's
   * newest (see `EndpointOrder`), and checks both again before it installs a pool it had to build,
   * so an older observation never replaces a newer one, whichever finishes first. An equal address
   * writes the rack in place; an address equal to `adoptable`'s adopts that seed when no other node
   * holds it (`adoptsSeed`); any other address goes to `replaceNodeEndpoint`. An install settles
   * the claim; the caller withdraws a claim of its own that installed nothing.
   * @private
   * @param {number} nodeId the node
   * @param {Broker|undefined} previous the table's broker for the node when the caller read it
   * @param {{ host: string, port: number, rack?: string|null }} endpoint
   * @param {object} options
   * @param {import('./endpointOrder').Claim|null} options.claim the observation's claim, null when
   *   a newer observation owned the node already
   * @param {number} options.observedAt the observation's stamp
   * @param {import('../producer/generation')} [options.fence] captured producer lifecycle
   * @param {() => boolean} [options.isCurrent] the caller's own authority, checked with the table's
   * @param {ReturnType<BrokerPool['captureSeed']>} [options.adoptable] captured seed and pool
   * @returns {boolean|Promise<boolean>} whether the table holds the node at this endpoint
   *   afterwards; a promise only while a replacement pool is built
   * @throws {Error} the lifecycle's close error
   */
  writeNodeEndpoint(
    nodeId,
    previous,
    { host, port, rack },
    { claim, observedAt, fence, isCurrent = () => true, adoptable }
  ) {
    fence?.check()
    checked(null)
    if (this.brokers[nodeId] !== previous || !isCurrent() || !this.endpointOrder.owns(claim)) {
      return this.holdsEndpoint(nodeId, { host, port }, observedAt)
    }

    if (previous && !hasBrokerMoved(previous, { host, port })) {
      if (rack !== undefined) previous.connectionPool.rack = rack
      this.endpointOrder.settle(claim)
      return true
    }

    if (this.adoptsSeed(adoptable, nodeId, { host, port })) {
      const seed = adoptable.broker
      seed.nodeId = nodeId
      seed.connectionPool.rack = rack ?? null
      this.brokers[nodeId] = seed
      this.endpointOrder.settle(claim)
      this.bindTelemetryNode(seed)
      this.closeObsolete(previous)
      return true
    }

    return this.replaceNodeEndpoint(nodeId, previous, {
      host,
      port,
      rack: rack === undefined ? (previous?.connectionPool.rack ?? null) : rack,
      claim,
      observedAt,
      fence,
      isCurrent,
      inPlace: previous !== undefined && previous === this.seedBroker,
    })
  }

  /**
   * Builds the pool for a node's new endpoint and installs it while the table still holds the
   * broker it was built to replace, the claim is still the node's newest and a seed swapped in
   * place is held by that node alone, then retires that broker, or for the seed the pool it
   * replaced, in the background.
   * @private
   * @param {number} nodeId the node
   * @param {Broker|undefined} previous the table's broker for the node, if any
   * @param {object} target
   * @param {string} target.host
   * @param {number} target.port
   * @param {string|null} target.rack
   * @param {import('./endpointOrder').Claim} target.claim the observation's claim
   * @param {number} target.observedAt the observation's stamp
   * @param {import('../producer/generation')} [target.fence] captured producer lifecycle
   * @param {() => boolean} target.isCurrent the caller's own authority
   * @param {boolean} target.inPlace `previous` is the seed, whose pool is swapped in place
   * @returns {Promise<boolean>} whether the table holds the node at this endpoint afterwards
   * @throws {Error} the lifecycle's close error
   */
  async replaceNodeEndpoint(
    nodeId,
    previous,
    { host, port, rack, claim, observedAt, fence, isCurrent, inPlace }
  ) {
    const owns = () =>
      isCurrent() &&
      this.brokers[nodeId] === previous &&
      (!inPlace || (this.seedBroker === previous && this.holdsSeedAlone(previous, nodeId))) &&
      this.endpointOrder.owns(claim)
    const connectionPool = await this.buildConnectionPool(
      { host, port, rack },
      { fence, isCurrent: owns }
    )
    if (!connectionPool) return this.holdsEndpoint(nodeId, { host, port }, observedAt)
    if (fence?.closed || currentDeadline()?.guard()) {
      this.closePool(connectionPool)
      fence?.check()
      checked(null)
    }

    if (!owns()) {
      this.closePool(connectionPool)
      return this.holdsEndpoint(nodeId, { host, port }, observedAt)
    }

    this.endpointOrder.settle(claim)
    if (inPlace) {
      this.replacePool(previous, connectionPool)
    } else {
      this.brokers[nodeId] = this.createBroker({
        logger: this.rootLogger,
        versions: this.versions,
        connectionPool,
        nodeId,
      })
      this.closeObsolete(previous)
    }
    return this.holdsEndpoint(nodeId, { host, port }, observedAt)
  }

  /**
   * @param {number|string} nodeId
   * @param {{ host: string, port: number }} address
   * @param {number} observedAt observation from the caller's routing generation
   * @param {Broker} [expected] broker selected before an asynchronous connect
   * @returns {boolean} whether the installed and intended route agree in that generation
   */
  holdsEndpoint(nodeId, address, observedAt, expected) {
    const broker = this.brokers[nodeId]
    return (
      this.isEndpointCurrent(observedAt) &&
      this.endpointOrder.intends(nodeId, endpointAddress(address)) &&
      broker !== undefined &&
      (expected === undefined || broker === expected) &&
      !hasBrokerMoved(broker, address)
    )
  }

  /**
   * Detaches only aliases of this obsolete identity and retires it once, recording the drain so a
   * later disconnect reaches it. The active seed is shared with direct seed users and must be
   * replaced before it can be retired.
   * @private
   * @param {import('../broker')|undefined} broker replaced broker
   * @returns {void}
   */
  closeObsolete(broker) {
    if (!broker || broker === this.seedBroker) return
    this.detachObsolete(broker)
    if (this.retiredBrokers.has(broker)) return
    this.retiredBrokers.add(broker)
    this.retireTelemetryNode(broker.connectionPool)
    const complete = this.reserveDrain(broker)
    const drain = complete((async () => broker.retire({ drainTimeout: this.drainTimeout }))())
    this.closeInBackground(drain)
  }

  /**
   * Removes every alias of an obsolete broker from the table, synchronously and calling no
   * application code; the active seed stays. A node it removes whose route is not a removal
   * already gets an applied removal and loses its Metadata row, so the table and the node's newest
   * claim keep agreeing and the next Metadata response that lists the node claims it again (a
   * failure removal, a replaced seed that held a node id, a rebootstrap).
   * @private
   * @param {import('../broker')|undefined} broker replaced broker
   * @returns {void}
   */
  detachObsolete(broker) {
    if (!broker || broker === this.seedBroker) return
    let observedAt
    for (const nodeId of keys(this.brokers)) {
      if (this.brokers[nodeId] !== broker) continue
      delete this.brokers[nodeId]
      if (this.endpointOrder.route(nodeId)?.source === 'removal') continue
      observedAt ??= this.endpointStamp()
      const removal = this.endpointOrder.claim(nodeId, observedAt, null, 'removal')
      if (removal) this.endpointOrder.settle(removal)
      this.metadataEndpointRows.delete(nodeId)
      this.updateSetupEndpoint(nodeId, undefined)
    }
  }

  /**
   * Records one drain of a detached broker or pool, joined with the earlier ones of the same
   * object; the object leaves the record once all of them have settled.
   * @private
   * @param {object} closed the broker or pool being drained
   * @param {Promise<void>} drain
   * @param {Map<object, Promise<unknown>>} [records] `draining` for brokers, `drainingPools` for pools
   * @returns {void}
   */
  trackDrain(closed, drain, records = this.draining) {
    const all = Promise.allSettled([records.get(closed), drain]).then(() => {
      if (records.get(closed) === all) records.delete(closed)
    })
    records.set(closed, all)
  }

  /**
   * Records a drain before it starts. Its synchronous part can reach application code (a log sink
   * or a listener) that starts a disconnect, which must already see and await this drain.
   * @private
   * @param {object} closed the broker or pool about to be drained
   * @param {Map<object, Promise<unknown>>} [records] `draining` for brokers, `drainingPools` for pools
   * @returns {(drain: Promise<void>) => Promise<void>} completes the record with the started drain,
   *   and returns it; it must be called, or the record never leaves
   */
  reserveDrain(closed, records = this.draining) {
    let complete
    this.trackDrain(
      closed,
      new Promise((resolve) => {
        complete = resolve
      }),
      records
    )
    return (drain) => {
      complete(drain)
      return drain
    }
  }

  /**
   * Installs an unused pool through the Broker's generation and retirement guards, then
   * retires the replaced pool without awaiting its drain. A retired Broker rejects the
   * offered pool itself and keeps its current pool attached.
   * @private
   * @param {import('../broker')} broker owner whose identity stays current
   * @param {import('../network/connectionPool')} pool unused replacement pool
   * @returns {void}
   */
  replacePool(broker, pool) {
    const previous = broker.connectionPool
    if (broker.replaceConnectionPool(pool)) {
      this.closePool(previous)
      this.bindTelemetryNode(broker)
    }
  }

  /**
   * Fences a replaced or never-installed pool, then drains it in the background, recording the
   * drain so a later disconnect reaches it. `destroy` runs even when `retire` throws, so the
   * sockets close; a throw from either fails only that drain, after the destroy settled.
   * @private
   * @param {import('../network/connectionPool')} pool obsolete pool
   * @returns {void}
   */
  closePool(pool) {
    this.retireTelemetryNode(pool)
    const complete = this.reserveDrain(pool, this.drainingPools)
    const drain = complete(
      (async () => {
        // Boxed, so a falsy reason still counts as a failure.
        let failure = null
        try {
          pool.retire()
        } catch (reason) {
          failure = { reason }
        }
        try {
          await pool.destroy({ drainTimeout: this.drainTimeout })
        } catch (reason) {
          failure ??= { reason }
        }
        if (failure) throw failure.reason
      })()
    )
    this.closeInBackground(drain)
  }

  /**
   * Lets a replaced broker, or the pool it replaced, finish closing without holding the caller
   * back. A failed close is logged when the logger can log it, and never surfaces: not as an
   * unhandled rejection, whatever the rejection reason is and even if the logger throws. The
   * closed object is no longer in the table, so there is nothing to retry.
   *
   * @private
   * @param {Promise<void>} closing
   * @returns {void}
   */
  closeInBackground(closing) {
    closing
      .catch((error) =>
        this.logger.warn('Closing a replaced broker connection failed', {
          error: error?.message ?? String(error),
        })
      )
      .catch(() => {})
  }

  /**
   * Copies only current ready foreground advertisements without discovery or connection work.
   * Revisions are issued on pool/generation/node changes and never reused on this owner.
   * @returns {ReadonlyArray<object>} immutable endpoint hints; no application-owned objects
   * @throws {Error} internal invalid advertisement; contained by the telemetry owner
   */
  telemetryCandidates() {
    const result = []
    const known = new Set([this.seedBroker, ...Object.values(this.brokers)])
    for (const broker of known) {
      if (!broker || broker.retired || !broker.isConnected()) continue
      const pool = broker.connectionPool
      if (pool.retired || broker.versionsGeneration !== pool.generation) continue
      let entry = this.telemetryAdvertisements.get(broker)
      if (
        !entry ||
        entry.pool !== pool ||
        entry.generation !== pool.generation ||
        entry.nodeId !== broker.nodeId ||
        entry.versions !== broker.versions
      ) {
        entry = {
          pool,
          generation: pool.generation,
          nodeId: broker.nodeId,
          versions: broker.versions,
          revision: ++this.telemetryEndpointRevision,
        }
        this.telemetryAdvertisements.set(broker, entry)
      }
      const versions = Object.freeze(
        Object.fromEntries(
          Object.entries(broker.versions).map(([key, range]) => [key, Object.freeze({ ...range })])
        )
      )
      result.push(
        Object.freeze({
          nodeId: broker.nodeId,
          host: pool.host,
          port: pool.port,
          versions,
          endpointRevision: entry.revision,
        })
      )
    }
    return Object.freeze(result)
  }

  /**
   * @public
   * @returns {Boolean}
   */
  hasConnectedBrokers() {
    const brokers = values(this.brokers)
    return (
      !!brokers.find((broker) => broker.isConnected()) ||
      (this.seedBroker ? this.seedBroker.isConnected() : false)
    )
  }

  /**
   * Builds a replacement seed broker from the next address the connection-pool builder offers,
   * installs it, and only then retires the one it replaced.
   *
   * The order matters: `this.seedBroker` is read without a lock by `connect()`'s retry callback,
   * `hasConnectedBrokers()` and `findConnectedBroker()`'s fallback, so it must never be unset -
   * nor point at a broker that is already tearing down - across the awaits in here.
   *
   * Concurrent initial builds adopt the first installed seed; replacement builds retain their
   * captured identity checks. A refused caller never adopts another caller's seed.
   *
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, a pool built meanwhile is retired unused instead of installed
   * @param {() => boolean} [options.isCurrent] captured recovery routing identity
   * @returns {Promise<Broker>} installed seed
   * @throws {Error} original caller refusal or superseded recovery identity
   */
  async createSeedBroker({ fence, isCurrent = () => true } = {}) {
    fence?.check()
    checked(null)
    const previousSeedBroker = this.seedBroker
    const ownsSeed = () => isCurrent() && this.seedBroker === previousSeedBroker
    const connectionPool = await this.buildConnectionPool(undefined, { fence, isCurrent: ownsSeed })
    if (
      !connectionPool ||
      fence?.closed ||
      currentDeadline()?.guard() ||
      !isCurrent() ||
      this.seedBroker !== previousSeedBroker
    ) {
      if (connectionPool) this.closePool(connectionPool)
      fence?.check()
      checked(null)
      if (!previousSeedBroker && this.seedBroker && isCurrent()) return this.seedBroker
      throw new KafkaJSConnectionError('Seed broker build was superseded')
    }
    this.seedBroker = this.createBroker({
      connectionPool,
      logger: this.rootLogger,
    })
    this.closeObsolete(previousSeedBroker)
    return this.seedBroker
  }

  /**
   * Connects the seed broker, retrying and rotating through the configured broker list.
   *
   * The seed is re-read *inside* the retry callback: a rebootstrap or a `removeBroker()` can
   * replace (or, for `removeBroker`, unset) `this.seedBroker` between two scheduled attempts, so
   * a reference captured before the retrier would connect an object nothing else uses. A missing
   * seed is reported as a retriable connection error rather than dereferenced - the retrier
   * treats a `TypeError` as unrecoverable and would turn a transient window into a crash. A seed
   * replaced while it connected neither rotates the list nor writes its versions; the next attempt
   * connects today's seed. When the seed's removal left the slot empty, with no disconnect or
   * rebootstrap since, the next address is built into it.
   *
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: its
   *   close ends the retries and opens no socket afterwards
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async connect({ fence } = {}) {
    fence?.check()
    checked(null)
    if (this.bootstrapResolution) {
      try {
        await this.bootstrapResolution.wait()
      } catch (error) {
        fence?.check()
        checked(null)
        throw error
      }
      fence?.check()
      checked(null)
    }
    if (this.hasConnectedBrokers()) {
      return
    }

    fence?.check()
    checked(null)
    if (!this.seedBroker) {
      await this.createSeedBroker({ fence })
    }

    return this.retryFor(fence)(async (bail, retryCount, retryTime) => {
      fence?.check()
      checked(null)
      const seedBroker = this.seedBroker
      const disconnects = this.disconnects
      const recoveries = this.recoveries
      // This seed still holds the slot, or its removal emptied the slot in the same generation.
      const ownsSeed = () =>
        this.seedBroker === seedBroker ||
        (!this.seedBroker && this.disconnects === disconnects && this.recoveries === recoveries)

      if (!seedBroker) {
        throw new KafkaJSConnectionError('No seed broker available, the client is rebootstrapping')
      }

      try {
        await seedBroker.connect(...guardArgs(fence))
        fence?.check()
        checked(null)
      } catch (caught) {
        fence?.check()
        checked(null)
        const e = isNativeError(caught)
          ? caught
          : new KafkaJSNonRetriableError(describeThrown(caught), { cause: caught })
        if (isConnectionFailure(e) || describeThrown(e, 'type') === 'ILLEGAL_SASL_STATE') {
          // Connection builder rotates the seed broker, unless another seed was installed meanwhile
          if (ownsSeed()) await this.createSeedBroker({ fence, isCurrent: ownsSeed })
          try {
            this.logger.error(
              `Failed to connect to seed broker, trying another broker from the list: ${describeThrown(e)}`,
              { retryCount, retryTime }
            )
          } catch {}
        } else {
          try {
            this.logger.error(describeThrown(e), { retryCount, retryTime })
          } catch {}
        }

        if (describeThrown(e, 'retriable') === 'true') throw e
        return bail(e)
      }
      // The seed was replaced or removed while it connected: the next attempt uses today's seed.
      if (this.seedBroker !== seedBroker) {
        if (ownsSeed()) await this.createSeedBroker({ fence, isCurrent: ownsSeed })
        throw new KafkaJSConnectionError('Seed broker was replaced')
      }
      this.versions = seedBroker.versions
    })
  }

  /**
   * Disconnects the seed, every broker in the table, every broker an earlier disconnect, a failure
   * removal or a replacement detached that is still draining, and every replaced pool still
   * draining, starting all drains concurrently, so a shorter `drainTimeout` reaches a drain already
   * in progress. Detaches the captured table before draining, and retires its non-seed brokers so
   * a stale lookup cannot reconnect an orphan. The seed stays reusable and owned. Work resumed
   * during the drain builds a new table, which this call leaves intact. Resolves once every drain
   * of those brokers and pools, earlier ones included, has settled; if one of this call's drains
   * failed, it then rejects with the first failure.
   * @public
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms each connection waits for its requests, 0 closing
   *   at once; each pool's own bound when omitted
   * @returns {Promise<void>} resolves when every broker has disconnected
   * @throws {Error} when a broker's disconnect fails
   */
  async disconnect(options) {
    if (!options?.preserveSetupState) {
      this.setupStates?.clear()
      this.setupMetadataEndpoints.clear()
    }
    this.retainSetupEndpoints()
    const brokers = new Set([...values(this.brokers), ...this.draining.keys()])
    const pools = [...this.drainingPools.keys()]
    if (this.seedBroker) brokers.add(this.seedBroker)
    this.disconnects++
    this.brokers = {}
    this.endpointOrder.supersedeAll()
    this.metadataEndpointRows.clear()
    this.coordinatorNodes.clear()
    this.metadata = null
    this.versions = null
    this.authenticationBlackout.clear()

    const args = options ? [options] : []
    // All recorded before any starts, so a disconnect one of them starts sees the whole batch.
    const brokerRecords = [...brokers].map((broker) => this.reserveDrain(broker))
    const poolRecords = pools.map((pool) => this.reserveDrain(pool, this.drainingPools))
    const drains = [...brokers].map((broker, index) =>
      brokerRecords[index](
        (async () =>
          broker === this.seedBroker ? broker.disconnect(...args) : broker.retire(...args))()
      )
    )
    pools.forEach((pool, index) => {
      drains.push(poolRecords[index]((async () => pool.destroy(...args))()))
    })
    await Promise.all([
      ...[...brokers].map((broker) => this.draining.get(broker)),
      ...pools.map((pool) => this.drainingPools.get(pool)),
    ])
    const failure = (await Promise.allSettled(drains)).find(({ status }) => status === 'rejected')
    if (failure) throw failure.reason
  }

  /**
   * Removes a failed broker only when its identity and established pool generation are current.
   * An inherited baseline can name an old pre-write refusal, so it cannot authorize removal.
   * A sourced stale failure never falls back to address matching. Unsourced callers retain it.
   * @public
   * @param {{host: string, port: number, source?: {broker: object, generation: number}}} destination
   * @returns {void}
   */
  removeBroker({ host, port, source }) {
    const broker = source
      ? source.broker
      : values(this.brokers).find(
          (candidate) =>
            candidate.connectionPool.host === host && candidate.connectionPool.port === port
        )
    if (
      !broker ||
      !values(this.brokers).includes(broker) ||
      (source &&
        (broker.connectionPool.generation !== source.generation ||
          source.generation <= broker.connectionPool.generationBase))
    )
      return
    if (this.seedBroker === broker) {
      this.seedBroker = shuffle(values(this.brokers).filter((candidate) => candidate !== broker))[0]
    }
    this.metadataExpireAt = null
    this.closeObsolete(broker)
  }

  /**
   * Records a Metadata address image before any pool build can suspend (`EndpointOrder` has the
   * rules). A changed or newly listed row claims its node with the image's stamp. A repeated row
   * keeps its stamp, so an interrupted build resumes from the next image and unchanged images never
   * overtake a newer coordinator answer, unless a leader hint, or a coordinator answer no lookup
   * key still names, moved the node elsewhere: then the image claims it again. A node the image
   * does not list gets a removal, applied after the rows (or keeps the removal it has), unless a
   * coordinator answer is installing it or a lookup key still names the route one moved.
   * @param {Array<{nodeId: number, host: string, port: number, rack: string|null}>} brokers
   * @param {Object<string, Broker>} previousBrokers installed routes at publication
   * @param {boolean} firstImage whether setup retention can still carry pre-disconnect addresses
   * @returns {{rows: Map<string, {endpoint: object, stamp: number, address: string,
   *   claim: import('./endpointOrder').Claim|null}>,
   *   removals: Map<string, import('./endpointOrder').Claim>}} ordered writes and removals
   */
  observeMetadataEndpoints(brokers, previousBrokers, firstImage) {
    const observedAt = this.endpointStamp()
    const previousRows = this.metadataEndpointRows
    const owned = new Set(this.coordinatorNodes.values())
    /** @param {import('./endpointOrder').Claim|undefined} route @returns {boolean} */
    const yields = (route) =>
      route?.source === 'hint' ||
      (route?.source === 'coordinator' && route.settled && !owned.has(route.key))
    const rows = new Map()
    const removals = new Map()
    if (firstImage) {
      this.setupMetadataEndpoints.clear()
      for (const [key, { address }] of this.endpointOrder.routes) {
        if (address !== null) this.setupMetadataEndpoints.set(key, address)
      }
    }
    for (const endpoint of brokers) {
      const key = String(endpoint.nodeId)
      if (rows.has(key) || !usableEndpoint(endpoint)) continue
      const address = endpointAddress(endpoint)
      const previous = previousRows.get(key)
      const route = this.endpointOrder.route(key)
      const repeated =
        previous?.address === address && !(route?.address !== address && yields(route))
      const stamp = repeated ? previous.stamp : observedAt
      const claim = this.endpointOrder.claim(key, stamp, address, 'metadata')
      if (claim && !repeated) this.setupMetadataEndpoints.set(key, address)
      rows.set(key, { endpoint, stamp, address, claim })
    }
    const listedBefore = [...previousRows.keys(), ...keys(previousBrokers)]
    for (const key of new Set([...listedBefore, ...this.endpointOrder.routes.keys()])) {
      if (rows.has(key)) continue
      const route = this.endpointOrder.route(key)
      if (route?.source === 'removal') {
        removals.set(key, route)
        continue
      }
      if (route?.source === 'coordinator' && (!route.settled || owned.has(key))) continue
      const removal = this.endpointOrder.claim(key, observedAt, null, 'removal')
      if (!removal) continue
      this.setupMetadataEndpoints.delete(key)
      removals.set(key, removal)
    }
    for (const [owner, key] of this.coordinatorNodes) {
      if (this.endpointOrder.route(key)?.source !== 'coordinator') {
        this.coordinatorNodes.delete(owner)
      }
    }
    this.metadataEndpointRows = rows
    this.retainSetupEndpoints()
    return { rows, removals }
  }

  /**
   * Fetches fresh cluster metadata and rebuilds the broker map from it.
   *
   * Retries transparently (re-throwing into the retrier) on `LEADER_NOT_AVAILABLE`, and on
   * `UNKNOWN_TOPIC_OR_PARTITION` when the broker allows auto topic creation — KRaft answers the
   * latter while a not-yet-created topic is still being created asynchronously through the
   * controller, so a bare retry is enough once the topic lands. Any other error bails out
   * immediately.
   *
   * Feeds the fresh response to `metadataCache.update()` synchronously, right after the
   * `this.metadata` assignment, so every route reading cached leader/epoch data sees a
   * consistent view before anything else in this method runs.
   *
   * A cached broker whose host and port the response repeats keeps its object, and with it every
   * reference a caller holds; a new rack is written onto it in place. Only a moved broker is
   * rebuilt and the old one retired.
   *
   * Refreshes may overlap, and their replies may arrive in one read. Each response takes a
   * publication number when it is assigned to `this.metadata`, and a refresh stops reconciling the
   * broker table as soon as a newer response has been published: the topology last published is
   * the one installed, and a pool built for an older one is closed unused. A published response is
   * an endpoint observation only for an address or presence transition. See `EndpointOrder` for
   * how those transitions are ordered against hints and coordinator answers.
   *
   * `findConnectedBroker()` and the seed read happen **inside** the retry callback:
   * a rebootstrap partway through this method (trigger (c), fired from inside
   * `findConnectedBroker()`, or a concurrent direct `rebootstrap()` call) disconnects the broker
   * and rebuilds the seed, so re-resolving both on every iteration is what keeps an attempt from
   * calling a disconnected object or building a duplicate `Broker` for the seed's own node id via
   * a stale seed. A rebootstrap during the first selection lets the request
   * go to a current broker; once a request was sent, a rebootstrap stops the refresh, which
   * rejects as retriable instead of trying again. `findConnectedBroker()`'s own throw is `bail()`ed
   * immediately rather than left for the retrier to reclassify - the retrier's generic
   * catch-and-wrap would otherwise turn e.g. a `KafkaJSSASLAuthenticationError` into a
   * `KafkaJSNonRetriableError` and replace its `retryCount`/`retryTime`, breaking callers (the
   * consumer's own restart backoff among them) that pattern-match the original error shape.
   *
   * The whole method body is wrapped in one `try`/`catch` so failure is observed once per call,
   * not once per retrier iteration - this is what lets a `findConnectedBroker()` throw (nothing
   * reachable at all) start trigger (a)'s clock, and what lets trigger (b)'s `REBOOTSTRAP_REQUIRED`
   * (raised by `bail()` with the raw error) reach `onMetadataFailure` after the retrier settles.
   *
   * @public
   * @param {Array<String>} topics
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, the retries stop, no socket opens, and a response in flight publishes nothing
   * @param {() => Error|null} [options.guard] checked before attempts and cache/routing installation
   * @param {object} [options.metadataScope] subscription that issues scope/sequence tickets
   * @param {() => boolean} [options.isCurrent] additional membership/target/lifecycle guard
   * @param {boolean} [options.allowAutoTopicCreation] per-call creation override
   * @param {boolean} [options.allowLeaderless] a partition without a leader is installed as it is
   *   (leader -1) instead of failing the refresh with `LEADER_NOT_AVAILABLE` until the retries end
   * @param {(metadata: object) => void} [options.onMetadata] synchronous accepted-snapshot observer
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   * @throws {Error} original refresh failure or caller refusal; expiry never triggers recovery work
   */
  async refreshMetadata(topics, options) {
    this.metadataDiscovery ??= shareMetadata(
      (names, requestOptions) => this.refreshMetadataUnshared(names, requestOptions),
      (names, requestOptions) =>
        requestOptions && Object.keys(requestOptions).length
          ? requestOptions
          : JSON.stringify([
              this.consumerMetadataGeneration ?? 0,
              this.consumerMetadataScope?.shareKey() ?? null,
              names || [],
            ]),
      () => this.disconnects,
      () => this.recoveries
    )
    return this.metadataDiscovery(topics, options)
  }

  /**
   * Refreshes one discovery episode with the original subscription and lifecycle checks.
   * @param {string[]} topics requested names
   * @param {object} [options] original routing policy
   * @returns {Promise<void>} installs only a current snapshot
   * @throws {Error} original routing or episode refusal
   */
  async refreshMetadataUnshared(
    topics,
    {
      fence,
      guard,
      metadataScope = this.consumerMetadataScope,
      isCurrent = () => true,
      allowAutoTopicCreation,
      allowLeaderless,
      onMetadata,
    } = {}
  ) {
    guard = withAdminGuard(guard)
    const check = () => {
      fence?.check()
      checked(null)
      const error = guard?.()
      if (error) throw error
    }
    if (!isCurrent()) return
    const modeGeneration = this.consumerMetadataGeneration ?? 0
    const disconnects = this.disconnects
    let recoveries = this.recoveries
    const ticket = metadataScope?.captureMetadata()
    const applicable = () =>
      this.disconnects === disconnects &&
      this.recoveries === recoveries &&
      !fence?.closed &&
      !guard?.() &&
      (this.consumerMetadataGeneration ?? 0) === modeGeneration &&
      isCurrent() &&
      (!ticket || ticket.isCurrent())
    const clientPattern = metadataScope?.hasPatterns()
    if (clientPattern) topics = []
    if (clientPattern || this.consumerBrokerRegex) allowAutoTopicCreation = false
    const accept = this.captureTopics?.(topics || [])
    const establishment =
      this.unavailableTopics !== null && topics?.length > 0 ? this.captureEstablishment() : null
    const requestOptions = {
      ...guardArgs(fence)[0],
      ...(guard && { guard }),
      ...(allowAutoTopicCreation !== undefined && { allowAutoTopicCreation }),
      ...(allowLeaderless && { allowLeaderless }),
      ...((accept || establishment) && { retainTopicErrors: true }),
    }
    const requestArgs = Object.keys(requestOptions).length ? [requestOptions] : []
    let dispatched = false
    try {
      await this.retryFor(fence)(async (bail, retryCount, retryTime) => {
        if (!applicable()) return
        let broker
        try {
          check()
          broker = await this.findConnectedBroker(...(fence ? [{ fence }] : []))
          check()
        } catch (err) {
          return bail(err)
        }
        if (this.recoveries !== recoveries) {
          // A rebootstrap during the first selection: nothing was sent yet, so a current broker
          // asks anew. A refresh that already sent a request is overtaken.
          const current =
            broker &&
            !broker.retired &&
            (broker === this.seedBroker || values(this.brokers).includes(broker))
          if (dispatched || !current) return bail(this.overtaken())
          recoveries = this.recoveries
        }
        fence?.check()
        checked(null)

        // Captured once, before any `await` in this callback: a concurrent rebootstrap (reachable
        // because `Cluster#metadata()` calls `refreshMetadataIfNecessary` directly, bypassing
        // both of `Cluster`'s shared-promise guards) swaps `this.seedBroker` for a fresh instance
        // partway through, and re-reading it after the `await` below would mix the two seeds'
        // state within one attempt.
        if (!applicable()) return
        const seedBroker = this.seedBroker

        try {
          dispatched = true
          const response = await broker.metadata(topics, ...requestArgs)
          fence?.check()
          check()
          if (!applicable()) return
          const firstImage = this.metadata === null
          if (accept) {
            const settled = this.settleTopicErrors(response.topicMetadata, accept)
            checkPartitions(settled, { allowLeaderless })
            const incoming = settled.filter(({ topic }) => accept(topic))
            const replaced = new Set(incoming.map(({ topic }) => topic))
            const retained = (this.metadata?.topicMetadata || []).filter(
              ({ topic }) => !replaced.has(topic)
            )
            this.metadata = { ...response, topicMetadata: [...retained, ...incoming] }
          } else if (establishment) {
            this.metadata = {
              ...response,
              topicMetadata: this.isolateUnknownTopics(response.topicMetadata, establishment, {
                allowLeaderless,
              }),
            }
          } else {
            this.metadata = response
          }
          // Captured synchronously, in the same statement-tick as the assignment above and
          // before anything below can `await` - a concurrent rebootstrap nulls `this.metadata`
          // as soon as it starts (see the `seedBroker` capture above for why this concurrency is
          // reachable), and the reduce below awaits once per broker. Reading `this.metadata`
          // again after those awaits - as this used to - risks a `TypeError` the retrier treats
          // as unrecoverable, which would both escape to the caller undiagnosed and (wrongly)
          // start trigger (a)'s clock over an internal race rather than real broker
          // unavailability. Everything below reads this local instead.
          const metadata = this.metadata
          const publication = ++this.metadataPublications
          const isLatest = () =>
            applicable() &&
            this.metadataPublications === publication &&
            !fence?.closed &&
            !guard?.()
          // Applied here, on the statement after the assignment and before any await, so no
          // reader can observe the fresh response with the monotonic leader guard not yet
          // applied. An empty topic list is encoded as the null array, which asks for every topic
          // in the cluster - the cache prunes what such a response does not carry.
          this.metadataCache.update(metadata, {
            full: !accept && (!topics || topics.length === 0),
            isCurrent: applicable,
          })
          if (!isLatest()) return
          onMetadata?.(metadata)
          if (!isLatest()) return
          this.metadataExpireAt = Date.now() + this.metadataMaxAge

          const previousBrokers = { ...this.brokers }
          const adoptable = this.captureSeed()
          const ownsImage = () => isLatest() && this.seedBroker === seedBroker
          if (adoptable?.broker !== seedBroker) return
          const { rows, removals } = this.observeMetadataEndpoints(
            metadata.brokers,
            previousBrokers,
            firstImage
          )
          for (const { endpoint, stamp, address, claim } of rows.values()) {
            if (!ownsImage()) break
            const { nodeId } = endpoint
            const installed = this.brokers[nodeId]
            if (
              installed &&
              !hasBrokerMoved(installed, endpoint) &&
              this.endpointOrder.intends(nodeId, address)
            ) {
              installed.connectionPool.rack = endpoint.rack
            }
            const writing = this.writeNodeEndpoint(nodeId, previousBrokers[nodeId], endpoint, {
              claim,
              observedAt: stamp,
              fence,
              isCurrent: ownsImage,
              adoptable,
            })
            if (writing instanceof Promise) await writing
          }
          for (const [nodeId, removal] of removals) {
            if (!isLatest()) break
            const previous = previousBrokers[nodeId]
            if (!this.endpointOrder.isNewest(removal) || this.brokers[nodeId] !== previous) continue
            if (previous === this.seedBroker) delete this.brokers[nodeId]
            else this.closeObsolete(previous)
            this.endpointOrder.release(removal)
          }
        } catch (e) {
          fence?.check()
          if (guard?.()) return bail(e)
          if (!applicable() && !this.recoveredFailures.has(e)) return
          if (
            e.type === 'LEADER_NOT_AVAILABLE' ||
            ((allowAutoTopicCreation ?? broker.allowAutoTopicCreation) &&
              e.type === 'UNKNOWN_TOPIC_OR_PARTITION')
          ) {
            throw e
          }

          bail(e)
        }
      })

      if (this.recoveries !== recoveries) {
        check()
        if (this.disconnects !== disconnects) return
        throw this.overtaken()
      }
      if (applicable()) this.onMetadataSuccess()
    } catch (e) {
      check()
      if (guard?.()) throw e
      if (this.disconnects !== disconnects) return
      if (this.recoveries !== recoveries) {
        throw this.recoveredFailures.has(e) ? e : this.overtaken()
      }
      if (!applicable()) return
      if (!fence?.closed) await this.onMetadataFailure(e, { fence })
      throw e
    }
  }

  /**
   * The refusal of a refresh a rebootstrap overtook. It has no cause, so a stale non-retriable
   * failure cannot make a consumer's restart decision non-retriable. It counts as recovered, so no
   * catch starts another recovery from it.
   * @private
   * @returns {KafkaJSConnectionError} retriable
   */
  overtaken() {
    const error = new KafkaJSConnectionError('Metadata refresh was overtaken by a rebootstrap')
    this.recoveredFailures.add(error)
    return error
  }

  /**
   * Judges the topics a producer refresh got back with their own error code; the Java client keeps
   * such errors per topic too. An earlier target that is now unknown, invalid or unauthorized (a
   * deleted topic, say) never fails the refresh of the other targets, whether or not any metadata
   * is installed, as after a reconnect or a rebootstrap: it is dropped through `dropTopic`, and a
   * later send to it adds it again and fails on its own. One whose sends still own it is kept with
   * the metadata it had, if any, so they keep their routing and their retries ask about it again;
   * they recover once the broker serves it again, or end as any send does: with the broker's
   * answer, a routing error or the delivery timeout. A topic being added is not judged this way:
   * its refusal fails the call. A topic this refresh no longer captures is skipped. Any other
   * topic error is thrown, as the version's own parse would throw it, after the drops. The caller
   * checks the partitions of the returned topics only afterwards, so a topic error takes
   * precedence over a partition error, as in the strict parse.
   * @param {object[]} topicMetadata the answer's topics, topic and partition errors retained
   * @param {(topic: string) => boolean} accept this refresh's publication predicate
   * @returns {object[]} the topics answered without an error
   * @throws {import('../errors').KafkaJSProtocolError} the first other topic error
   */
  settleTopicErrors(topicMetadata, accept) {
    const failed = topicMetadata.filter(
      ({ topicErrorCode }) => topicErrorCode != null && failure(topicErrorCode)
    )
    if (failed.length === 0) return topicMetadata
    let thrown = null
    for (const { topic, topicErrorCode } of failed) {
      if (!accept(topic)) continue
      const error = createErrorFromCode(topicErrorCode)
      if (!this.isNewTarget(topic) && DROPPED_TOPIC_ERRORS.has(error.type)) {
        const dropped = this.dropTopic(topic)
        this.logger.warn(
          dropped
            ? 'Dropping a target topic the broker no longer serves'
            : 'Keeping the metadata of a target topic its sends still own',
          { topic, error: error.message }
        )
      } else {
        thrown ??= error
      }
    }
    if (thrown) throw thrown
    return topicMetadata.filter((entry) => !failed.includes(entry))
  }

  /**
   * Judges the topics a consumer's named refresh got back with their own error code. Only
   * `UNKNOWN_TOPIC_OR_PARTITION` (code 3) for an established target, one a metadata answer
   * accepted since it was declared, is isolated: the topic is left out of the installed metadata,
   * so nothing routes to it, while it stays a target that every later refresh asks for again, and
   * its cached id stays, so a recreation is seen as one. Any other topic error, or code 3 for a
   * topic no answer accepted yet (a subscription whose validation failed, say), is thrown. Any other
   * code wins over code 3, whatever the wire order, so a missing topic never hides a fatal one (17,
   * 29); between two such codes the first in wire order wins. The healthy topics' partitions are
   * checked only then, so a topic error takes precedence over a partition error as in the strict
   * parse, and nothing changes before the whole answer passed. Then the healthy topics are
   * established and installed. A topic that stopped being a target since the refresh began (a
   * withdrawn first-add row, say) is left out first: it is neither judged, installed nor reported.
   * The Java consumer and franz-go keep a missing topic per topic too.
   *
   * A status is reported only when it changes: once when a topic becomes unavailable, once when a
   * refresh answers it again. The state is bounded by the targets; `forgetTopic` drops it. An
   * isolated topic is asked for again within a second (see `refreshMetadataIfNecessary`), so a
   * recreation is seen against its kept id and reset as any recreation is.
   * @param {object[]} answered the answer's topics, topic and partition errors retained
   * @param {TargetEstablishment} establishment captured when the refresh began
   * @param {{ allowLeaderless?: boolean }} options lets a partition without a leader through
   * @returns {object[]} the topics answered without an error
   * @throws {import('../errors').KafkaJSProtocolError} the first topic error other than code 3,
   *   else the first code 3 not isolated, else the first partition error
   */
  isolateUnknownTopics(answered, { isEstablished, isTarget, establish }, { allowLeaderless }) {
    const topicMetadata = answered.filter(({ topic }) => isTarget(topic))
    const failed = topicMetadata.filter(
      ({ topicErrorCode }) => topicErrorCode != null && failure(topicErrorCode)
    )
    const thrown =
      failed.find(({ topicErrorCode }) => topicErrorCode !== UNKNOWN_TOPIC_OR_PARTITION) ??
      failed.find(({ topic }) => !isEstablished(topic))
    if (thrown) throw createErrorFromCode(thrown.topicErrorCode)
    const healthy = failed.length
      ? topicMetadata.filter((entry) => !failed.includes(entry))
      : topicMetadata
    checkPartitions(healthy, { allowLeaderless })
    establish(healthy.map(({ topic }) => topic))
    this.isolatedRecheckAt = Date.now() + Math.min(this.metadataMaxAge, ISOLATED_RECHECK_MS)

    for (const { topic } of failed) {
      if (this.unavailableTopics.has(topic)) continue
      this.unavailableTopics.add(topic)
      this.onTopicMetadataStatus({
        topic,
        status: 'unavailable',
        type: 'UNKNOWN_TOPIC_OR_PARTITION',
        code: UNKNOWN_TOPIC_OR_PARTITION,
      })
    }
    for (const topic of this.unavailableTopics) {
      if (!healthy.some((entry) => entry.topic === topic)) continue
      this.unavailableTopics.delete(topic)
      this.onTopicMetadataStatus({ topic, status: 'available', type: null, code: 0 })
    }
    return healthy
  }

  /**
   * Drops one target from the retained decoded response, preserving broker discovery, and from
   * the isolated targets.
   * @param {string} topic forgotten name
   * @returns {void}
   */
  forgetTopic(topic) {
    this.unavailableTopics?.delete(topic)
    if (this.metadata) {
      this.metadata = {
        ...this.metadata,
        topicMetadata: this.metadata.topicMetadata.filter((entry) => entry.topic !== topic),
      }
    }
  }

  /**
   * Called after a metadata refresh completes. A response with at least one broker is what
   * KIP-1102 counts as availability returning, so it clears trigger (a)'s continuous-failure
   * clock and re-arms trigger (c)'s one-shot.
   * @private
   * @returns {void}
   */
  onMetadataSuccess() {
    if (!this.metadata || this.metadata.brokers.length === 0) {
      return
    }

    this.metadataUnavailableSince = null
    this.rebootstrapArmed = true
  }

  /**
   * Called when a metadata refresh call fails, whatever the cause - a broker error, an exhausted
   * retrier, or `findConnectedBroker()` finding nothing reachable at all. One call is one
   * attempt: the retrier's own iterations inside it are not counted separately, because the call
   * is the unit KIP-1102's "metadata request" maps onto.
   *
   * @private
   * @param {Error} e
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle whose refresh
   *   failed, carried into any rebootstrap it starts
   * @returns {Promise<void>}
   */
  async onMetadataFailure(e, { fence } = {}) {
    if (this.metadataRecoveryStrategy !== 'rebootstrap' || this.recoveredFailures.has(e)) {
      return
    }

    // Trigger (b): the broker told us outright. Deliberately not rate-limited, and it shares
    // rebootstrap()'s promise with any concurrent caller. This is unbounded and it does amplify:
    // `rebootstrap()` nulls `this.metadata`, so `refreshMetadataIfNecessary` always refreshes
    // again next call - a broker that persistently answers 129 produces one full teardown and one
    // REBOOTSTRAP event per caller iteration (e.g. per consumer fetch), throttled only by the
    // caller's own retry/backoff.
    if (e.type === 'REBOOTSTRAP_REQUIRED') {
      await this.rebootstrap('required', { fence })
      return
    }

    // A SASL authentication failure is never a rebootstrap trigger. A rejected credential means
    // the broker is fine and reachable - only this client is at fault, which no rebootstrap can
    // fix - so it must neither start nor advance trigger (a)'s clock here. `return` leaves
    // `metadataUnavailableSince` exactly as it was (unset stays unset; a clock already running
    // from an earlier, non-auth failure keeps running unmodified).
    if (isAuthenticationFailure(e)) {
      return
    }

    // Trigger (a): the continuous-failure clock, and nothing else. It is the only gate this
    // trigger has: `rebootstrap()` clears the clock, so the next failure starts a fresh window
    // and a client that keeps failing rebootstraps once per window, for as long as it keeps
    // failing - which is KIP-1102's behaviour. Gating it on `rebootstrapArmed` as well would cap
    // an unreachable cluster at exactly one rebootstrap, ever.
    const now = Date.now()

    if (this.metadataUnavailableSince == null) {
      this.metadataUnavailableSince = now
      return
    }

    if (now - this.metadataUnavailableSince >= this.metadataRecoveryRebootstrapTriggerMs) {
      await this.rebootstrap('timeout', { fence })
    }
  }

  /**
   * The one owner of a REBOOTSTRAP_REQUIRED answer to an ApiVersions request (KIP-1242), whether the
   * request was a connection's negotiation or a fresh `apiVersions()` read. It runs the same
   * recovery as a metadata failure of that kind, once per error: the error is then thrown on to
   * its caller, and a metadata or connect catch that meets it again does nothing. Recovery is
   * skipped when the broker no longer owns the pool the request went out on, or is no longer in
   * this pool's tables, so an answer that outlived its broker never touches the replacement.
   *
   * A recovery that fails is logged and never rejects: the caller is already failing with the
   * answer itself, which is the error it should see.
   *
   * A request made for a producer lifecycle (`guard`) is recovered under it, like a fenced metadata
   * refresh: a lifecycle that closed, now or while the seed resolves, stops the recovery before it
   * replaces the seed or publishes anything.
   *
   * @private
   * @param {Error} error the typed REBOOTSTRAP_REQUIRED error
   * @param {{broker: Broker, pool: import("../network/connectionPool"), guard?: () => Error|null}} source
   *   the broker that sent the request, the pool it was sent on, and the lifecycle check the
   *   request was made under, if any
   * @returns {Promise<void>}
   */
  async onApiVersionsFailure(error, { broker, pool, guard }) {
    const current =
      !broker.retired &&
      broker.connectionPool === pool &&
      (broker === this.seedBroker || values(this.brokers).includes(broker))
    if (!current) {
      return
    }

    try {
      await this.onMetadataFailure(error, { fence: guard && fenceOf(guard) })
      this.recoveredFailures.add(error)
    } catch (recoveryError) {
      try {
        this.logger.warn('Rebootstrap after an ApiVersions answer failed', {
          error: describeThrown(recoveryError),
        })
      } catch {}
    }
  }

  /**
   * How the cached metadata stands for `topics`, as `refreshMetadataIfNecessary` judges it:
   * `missing` without an answer or when a topic is not in it (an isolated consumer target counts as
   * in it, see there), else `aged` past `metadataMaxAge`, else `fresh`.
   * @param {string[]} topics
   * @param {object} [metadataScope] a pattern scope judges no topics
   * @returns {'missing'|'aged'|'fresh'}
   */
  metadataState(topics, metadataScope = this.consumerMetadataScope) {
    if (this.metadata == null || this.metadataExpireAt == null) return 'missing'
    const now = Date.now()
    const known = (topic) =>
      (this.unavailableTopics?.has(topic) && now <= this.isolatedRecheckAt) ||
      BrokerPool.topicRowsByName(this.metadata).has(topic)
    if (!metadataScope?.hasPatterns() && !topics.every(known)) return 'missing'
    return now > this.metadataExpireAt ? 'aged' : 'fresh'
  }

  /**
   * Only refreshes metadata if the data is stale according to the `metadataMaxAge` param or does not contain information about the provided topics
   * An isolated consumer target counts as known for at most a second after the refresh that
   * isolated it (or `metadataMaxAge`, when shorter), so a recreated topic is found again within
   * that second, as the Java consumer keeps asking for a partition without a leader, while a fetch
   * loop that calls this on every round does not ask for it on every round.
   *
   * @public
   * @param {Array<String>} topics
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] see `refreshMetadata`
   * @returns {Promise<null>}
   */
  async refreshMetadataIfNecessary(topics, options = {}) {
    const metadataScope = options.metadataScope ?? this.consumerMetadataScope
    if (metadataScope?.hasPatterns()) topics = []
    if (this.metadataState(topics, metadataScope) !== 'fresh') {
      const context = metadataScope ? { ...options, metadataScope } : options
      return Object.keys(context).length
        ? this.refreshMetadata(topics, context)
        : this.refreshMetadata(topics)
    }
  }

  /**
   * An answer's rows by topic name; of two rows with one name, the first wins, as a search of the
   * array would find it. Cached per `topicMetadata` array: every writer of `metadata` installs a
   * new array and none renames, adds or removes rows in place, so a new array is the one
   * invalidation point. Held weakly by that array, so it lives as long as the answer it indexes.
   * @param {{ topicMetadata?: object[] } | null} metadata
   * @returns {Map<string, object>} empty for no answer
   */
  static topicRowsByName(metadata) {
    const rows = metadata?.topicMetadata
    if (!rows) return new Map()
    let byName = topicRowIndexes.get(rows)
    if (!byName) {
      byName = new Map()
      for (const row of rows) {
        const { topic } = row
        if (!byName.has(topic)) byName.set(topic, row)
      }
      topicRowIndexes.set(rows, byName)
    }
    return byName
  }

  /** @type {() => string[]} */
  getNodeIds() {
    return keys(this.brokers)
  }

  /**
   * Whether this pool currently holds a broker for the given node id.
   *
   * The broker map is keyed by `Object.keys`, i.e. **strings**, while every node id decoded off
   * the wire is an `int32` **number**. This is the one place that boundary is crossed, so callers
   * never have to know which side they are on.
   *
   * @public
   * @param {number|string} nodeId
   * @returns {boolean}
   */
  hasNode(nodeId) {
    return String(nodeId) in this.brokers
  }

  /**
   * @public
   * @param {object} options
   * @param {string} options.nodeId
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: its
   *   close ends the connection attempts, and a closed one is refused
   * @returns {Promise<Broker>}
   * @throws {Error} the lifecycle's close error
   */
  async findBroker({ nodeId, fence }) {
    fence?.check()
    checked(null)
    const broker = this.brokers[nodeId]

    if (!broker) {
      throw new KafkaJSBrokerNotFound(`Broker ${nodeId} not found in the cached metadata`)
    }

    await this.connectBroker(broker, ...(fence ? [{ fence }] : []))
    fence?.check()
    checked(null)
    return broker
  }

  /**
   * Starts work on the current incarnation of a coordinator node. A metadata refresh can replace
   * its broker during connection setup, so check the table again after successful setup. A setup
   * failure goes to the caller's retrier even if the broker or pool changed while it ran.
   * @template T
   * @param {number} nodeId coordinator node id
   * @param {(broker: Broker) => Promise<T>} work request to start while the broker is current
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] original consumer operation
   * @returns {Promise<T>} the request's result
   */
  async withCoordinatorBroker(nodeId, work, { fence } = {}) {
    for (;;) {
      fence?.check()
      checked(null)
      const broker = this.brokers[nodeId]
      if (!broker) {
        throw new KafkaJSBrokerNotFound(`Broker ${nodeId} not found in the cached metadata`)
      }
      const pool = broker.connectionPool
      try {
        await this.connectBroker(broker, { fence, retry: false })
      } finally {
        fence?.check()
        checked(null)
      }
      if (this.brokers[nodeId] === broker && broker.connectionPool === pool) return work(broker)
    }
  }

  /**
   * Tries brokers in shuffled order, skipping connection failures as well as callback failures.
   * Other lookup failures propagate immediately. If no callback succeeds, the last connection
   * failure is thrown if any broker failed to connect; otherwise returns null.
   * @public
   * @param {(params: { nodeId: string, broker: Broker }) => Promise<T>} callback
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, no further broker is tried
   * @returns {Promise<T|null>}
   * @throws {Error} a lookup failure, the last connection failure or the lifecycle's close error
   * @template T
   */
  async withBroker(callback, { fence } = {}) {
    const brokers = shuffle(keys(this.brokers))
    if (brokers.length === 0) {
      throw new KafkaJSBrokerNotFound('No brokers in the broker pool')
    }

    let connectionError = null
    for (const nodeId of brokers) {
      let broker
      try {
        broker = await this.findBroker({ nodeId, fence })
      } catch (e) {
        fence?.check()
        checked(null)
        if (!isConnectionFailure(e)) throw e
        connectionError = e
        continue
      }
      try {
        return await callback({ nodeId, broker })
      } catch (e) {
        fence?.check()
        checked(null)
      }
    }

    if (connectionError) throw connectionError
    return null
  }

  /**
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, no broker is tried, no socket opens, and a rebootstrap it started installs no pool
   * @returns {Promise<Broker>}
   * @throws {Error} the lifecycle's close error
   */
  async findConnectedBroker({ fence } = {}) {
    fence?.check()
    checked(null)
    const nodeIds = shuffle(keys(this.brokers))
    const connectedBrokerId = nodeIds.find((nodeId) => this.brokers[nodeId].isConnected())

    if (connectedBrokerId) {
      return await this.findBroker({ nodeId: connectedBrokerId, fence })
    }

    // Cycle through the nodes until one connects. Tracked alongside: whether every failure seen
    // was a SASL authentication failure - trigger (c) below must never fire off the back of
    // blacked-out credentials alone (the cluster is reachable; only this client's credentials are
    // bad), so a single non-auth failure is what allows it to fire at all.
    let allFailuresWereAuthentication = nodeIds.length > 0
    const recoveries = this.recoveries
    for (const nodeId of nodeIds) {
      fence?.check()
      checked(null)
      try {
        return await this.findBroker({ nodeId, fence })
      } catch (e) {
        fence?.check()
        checked(null)
        // A 129 its own recovery already handled reaches the caller as it is.
        if (this.recoveredFailures.has(e)) throw e
        if (!isAuthenticationFailure(e)) {
          allFailuresWereAuthentication = false
        }
      }
    }

    // Every cached broker failed to connect. Under the rebootstrap strategy this is KIP-899's
    // "all brokers unavailable": rebuild the seed from the configured list instead of retrying
    // on top of metadata we now have every reason to distrust. Bounded three ways - it needs a
    // non-empty broker table (an empty one makes "every broker failed" vacuously true, which is
    // exactly the state a rebootstrap leaves behind), a successful metadata response since the
    // last rebootstrap (which is what stops one unreachable cluster producing a teardown per
    // retrier iteration), and at least one failure that was not purely an authentication failure.
    fence?.check()
    checked(null)
    if (
      this.recoveries === recoveries &&
      this.shouldRebootstrapOnAllBrokersUnavailable(nodeIds, allFailuresWereAuthentication)
    ) {
      await this.rebootstrap('all-brokers-unavailable', { fence })
      fence?.check()
      checked(null)
    }

    // Failed to connect to all known brokers, metadata might be old
    await this.connect(...(fence ? [{ fence }] : []))
    fence?.check()
    checked(null)
    return this.seedBroker
  }

  /**
   * @private
   * @param {Broker} broker
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] see `findBroker`
   * @param {boolean} [options.retry=true] whether the pool owns retries for this connection
   * @returns {Promise<void>}
   */
  async connectBroker(broker, { fence, retry = true } = {}) {
    if (broker.isConnected()) {
      return
    }

    const connect = async (bail, retryCount, retryTime) => {
      try {
        fence?.check()
        checked(null)
        await broker.connect(...guardArgs(fence))
        fence?.check()
        checked(null)
      } catch (caught) {
        fence?.check()
        checked(null)
        const e = isNativeError(caught)
          ? caught
          : new KafkaJSNonRetriableError(describeThrown(caught), { cause: caught })
        if (isConnectionFailure(e) || describeThrown(e, 'type') === 'ILLEGAL_SASL_STATE') {
          await broker.disconnect()
        }

        // To avoid reconnecting to an unavailable host, we bail on connection errors
        // and refresh metadata on a higher level before reconnecting
        if (isConnectionFailure(e)) {
          return bail(e)
        }

        if (describeThrown(e, 'type') === 'ILLEGAL_SASL_STATE') {
          // Rebuild the connection pool since it can't recover from illegal SASL state.
          // replaceConnectionPool also resets versionsGeneration, so the next connect() always
          // re-negotiates against the replacement pool (KIP-35 rule 7) rather than comparing
          // against the generation the old, discarded pool had reached.
          const previousPool = broker.connectionPool
          const isCurrent = () => broker.connectionPool === previousPool
          const replacement = await this.buildConnectionPool(
            { host: previousPool.host, port: previousPool.port, rack: previousPool.rack },
            { fence, isCurrent }
          )
          if (!replacement)
            return bail(new KafkaJSConnectionError('Broker pool build was superseded'))
          if (fence?.closed || currentDeadline()?.guard()) {
            this.closePool(replacement)
            fence?.check()
            checked(null)
          }
          if (!isCurrent()) {
            this.closePool(replacement)
            return bail(new KafkaJSConnectionError('Broker pool build was superseded'))
          }
          this.replacePool(broker, replacement)

          try {
            this.logger.error(`Failed to connect to broker, reconnecting`, {
              retryCount,
              retryTime,
            })
          } catch {}
          const failure = new KafkaJSProtocolError({
            type: 'ILLEGAL_SASL_STATE',
            code: 34,
            message: describeThrown(e),
            retriable: true,
          })
          failure.cause = e
          throw failure
        }

        if (describeThrown(e, 'retriable') === 'true') throw e
        try {
          this.logger.error(e, {
            retryCount,
            retryTime,
            stack: describeThrown(e, 'stack'),
          })
        } catch {}
        bail(e)
      }
    }

    if (retry) return this.retryFor(fence)(connect)
    return connect(
      (error) => {
        throw error
      },
      0,
      0
    )
  }

  /**
   * Gate for trigger (c) (KIP-899's "all brokers unavailable"): true only when the strategy
   * allows it, there was actually a broker table to exhaust, a success since the last rebootstrap
   * armed this cycle, and at least one of the failures was not purely a SASL authentication
   * failure - a cluster that is fully reachable but rejecting this client's credentials is not
   * "unavailable", and no rebootstrap can fix a bad credential.
   * @private
   * @param {string[]} nodeIds the cached broker ids that were all just tried
   * @param {boolean} allFailuresWereAuthentication true when every failed attempt above was a
   *        SASL authentication failure
   * @returns {boolean}
   */
  shouldRebootstrapOnAllBrokersUnavailable(nodeIds, allFailuresWereAuthentication) {
    return (
      this.metadataRecoveryStrategy === 'rebootstrap' &&
      nodeIds.length > 0 &&
      this.rebootstrapArmed &&
      !allFailuresWereAuthentication
    )
  }

  /**
   * Emits a cluster-level instrumentation event, best-effort, exactly as `MetadataCache#emit`
   * does. Listeners are invoked synchronously by the emitter and the clients' public `on()`
   * wrapper only guards a rejected promise, so an application listener that throws synchronously
   * would otherwise reject the shared `rebootstrap()` promise - and with it the metadata refresh
   * that triggered the rebootstrap, replacing the caller's original error with the listener's.
   * A throw is logged and dropped instead. Listener work does not belong to the publishing
   * discovery's lifetime.
   *
   * @private
   * @param {string} eventName
   * @param {object} payload
   * @returns {void}
   */
  emit(eventName, payload) {
    if (!this.instrumentationEmitter) {
      return
    }

    try {
      sharedSetup(() => this.instrumentationEmitter.emit(eventName, payload))
    } catch (e) {
      this.logger.error('Instrumentation event listener threw, ignoring it', {
        eventName,
        error: describeThrown(e),
      })
    }
  }
}
