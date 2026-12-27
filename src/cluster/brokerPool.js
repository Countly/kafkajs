const {
  MetadataDiscovery,
  currentDeadline,
  checked,
  shareMetadata,
  sharedSetup,
  retrierOf,
  waitOf,
  withAdminGuard,
} = require('../admin/deadline')
const { isNativeError } = require('util').types
const describeThrown = require('../network/describeThrown')
const Broker = require('../broker')
const { NodeSetupStates } = require('../network/connectionSetup')
const MetadataCache = require('./metadataCache')
const OrdinaryTopology = require('./ordinaryTopology')
const BootstrapTransport = require('./bootstrapTransport')
const MetadataRequests = require('./metadataRequests')
const MetadataHold = require('./metadataHold')
const createRetry = require('../retry')
const shuffle = require('../utils/shuffle')
const { CLUSTER_REBOOTSTRAP } = require('./instrumentationEvents')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSNonRetriableError,
} = require('../errors')
const {
  isBrokerUnreachable,
  isConnectionFailure,
  isConnectionLoss,
  isIllegalSaslState,
  illegalSaslStateFailure,
} = require('../network/connectionFailure')
const { evaluateGuard, throwIfRefused } = require('../network/evaluateGuard')
const { failure, createErrorFromCode } = require('../protocol/error')
const { checkPartitions } = require('../protocol/requests/metadata')
const apiKeys = require('../protocol/requests/apiKeys')

/** The code a consumer's named refresh isolates for an established target. */
const UNKNOWN_TOPIC_OR_PARTITION = 3
/** How long an isolated target counts as known before it is asked for again, at most. */
const ISOLATED_RECHECK_MS = 1000
/**
 * How far the Metadata line's bound passes the request timeout. A connection that enforces the
 * request timeout checks every `min(requestTimeout, 100)` ms, so its own, more detailed timeout
 * error always comes first; the line's bound only ends a request the connection does not time out.
 */
const METADATA_BOUND_MARGIN_MS = 200
/**
 * The connection a Metadata request uses. A broker is chosen for one only while this connection is
 * up. Its fetch connection alone says nothing: a broker that stopped answering keeps an idle one
 * open, and would be chosen, dialled and time out again while other brokers answer.
 */
const METADATA_CONNECTION = { apiKey: apiKeys.Metadata }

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
 * What an answer's leader hints are judged against, captured at its request's physical write.
 * @typedef {object} HintWrite
 * @property {number} disconnects the pool's disconnect count then
 * @property {number} recoveries the pool's rebootstrap count then
 * @property {number} revision the broker table's endpoint revision then
 */

/**
 * Whether a hinted endpoint can be dialled: a node id of 0 or more (a broker that names no node
 * says -1), a host, and a positive port. Without a host or port the builder would pick a seed.
 * @param {{ nodeId: number, host: string, port: number }} endpoint
 * @returns {boolean}
 */
const usableEndpoint = ({ nodeId, host, port }) =>
  Number.isInteger(nodeId) && nodeId >= 0 && !!host && Number.isInteger(port) && port > 0

/**
 * An answer's usable endpoints by node id. An id named twice at different addresses maps to null:
 * which one is current cannot be told.
 * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>} [nodeEndpoints]
 * @returns {Map<string, object|null>}
 */
const hintEndpoints = (nodeEndpoints) => {
  const byId = new Map()
  for (const endpoint of nodeEndpoints ?? []) {
    if (!usableEndpoint(endpoint)) continue
    const id = String(endpoint.nodeId)
    const seen = byId.get(id)
    if (seen === undefined) byId.set(id, endpoint)
    else if (seen && (seen.host !== endpoint.host || seen.port !== endpoint.port))
      byId.set(id, null)
  }
  return byId
}

/**
 * An answer's hints, one per partition. A partition named twice with another leader or epoch is
 * left out: which one is current cannot be told.
 * @param {Array<{ topic: string, partition: number, leaderId: number, leaderEpoch: number }>} hints
 * @returns {Array<{ topic: string, partition: number, leaderId: number, leaderEpoch: number }>}
 */
const distinctHints = (hints) => {
  const byPartition = new Map()
  for (const hint of hints) {
    const key = `${hint.topic}\u0000${hint.partition}`
    const seen = byPartition.get(key)
    if (seen === undefined) byPartition.set(key, hint)
    else if (seen && (seen.leaderId !== hint.leaderId || seen.leaderEpoch !== hint.leaderEpoch)) {
      byPartition.set(key, null)
    }
  }
  return [...byPartition.values()].filter(Boolean)
}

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
 * True when `error` or a link of its `cause` chain satisfies `matches`, looking at most
 * `MAX_CAUSE_CHAIN_DEPTH` links deep.
 * @param {Error|null|undefined} error
 * @param {(link: Error) => boolean} matches
 * @returns {boolean}
 */
const causeChainHas = (error, matches) => {
  let current = error
  for (let depth = 0; current != null && depth < MAX_CAUSE_CHAIN_DEPTH; depth += 1) {
    if (matches(current)) return true
    current = current.cause
  }
  return false
}

/**
 * True when `error`, or anything in its `cause` chain, is a rejected SASL credential or mechanism
 * (`KafkaJSSASLAuthenticationError`) or a failed OAUTHBEARER token provider
 * (`KafkaJSOAuthBearerProviderError`) - matches the `getOriginalCause` idiom `src/consumer/index.js`
 * uses for the same purpose. A bad credential or an unavailable token source means the broker is
 * fine and reachable; only this client is at fault, which no rebootstrap can fix.
 * @param {Error|null|undefined} error
 * @returns {boolean}
 */
const isAuthenticationFailure = (error) =>
  causeChainHas(
    error,
    (link) =>
      link.name === 'KafkaJSSASLAuthenticationError' ||
      link.name === 'KafkaJSOAuthBearerProviderError'
  )

/**
 * True when `error`, or anything in its `cause` chain, is a `REBOOTSTRAP_REQUIRED` (129) answer.
 * @param {Error|null|undefined} error
 * @returns {boolean}
 */
const isRebootstrapRequired = (error) =>
  causeChainHas(error, (link) => link.type === 'REBOOTSTRAP_REQUIRED')

/**
 * True when a broker's failure ends a discovery pass instead of being skipped: it is not about
 * that one broker. A credentials failure is this client's, and under the `'rebootstrap'` strategy
 * `REBOOTSTRAP_REQUIRED` tells the whole client to rebootstrap, so trying the next broker answers
 * neither. Under `'none'` the client ignores that instruction, so the answer is one broker's
 * failure and is skipped.
 * @param {Error} error
 * @param {'rebootstrap'|'none'} strategy the pool's `metadataRecoveryStrategy`
 * @returns {boolean}
 */
const stopsThePass = (error, strategy) =>
  isAuthenticationFailure(error) || (strategy === 'rebootstrap' && isRebootstrapRequired(error))

/**
 * Whether a skipped failure lets an emptied broker table go on to the bootstrap broker in the same
 * attempt: the broker could not be connected, or it left the table during the pass.
 * @param {Error} failure
 * @returns {boolean}
 */
const isSeedFallback = (failure) =>
  isConnectionFailure(failure) || failure.name === 'KafkaJSBrokerNotFound'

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
   * @param {number} [options.requestTimeout=30000] how long a Metadata request may hold this
   *   lifecycle's line of Metadata requests, in milliseconds, plus a short margin
   * @param {boolean} [options.allowAutoTopicCreation]
   * @param {number} [options.authenticationTimeout]
   * @param {number} [options.metadataMaxAge]
   * @param {'rebootstrap'|'none'} [options.metadataRecoveryStrategy='rebootstrap'] KIP-899/1102:
   *   `'rebootstrap'` enables all three triggers, in `refreshMetadata` and in the discovery pass
   *   (`discoverOnce`), and
   *   the same recovery on a `REBOOTSTRAP_REQUIRED` answer to ApiVersions (KIP-1242);
   *   `'none'` disables them, sends no cluster or node id in ApiVersions and leaves
   *   `REBOOTSTRAP_REQUIRED` (129) as a plain protocol error, which a discovery pass skips like any
   *   other broker's failure.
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
    requestTimeout = 30000,
    onRebootstrap = null,
  }) {
    this.onRebootstrap = onRebootstrap
    this.requestTimeout = requestTimeout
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
    this.retrier = (action, scope) => retrierOf(this.retryOptions)(action, scope)
    this.authenticationTimeout = authenticationTimeout ?? 10000
    this.metadataCache = metadataCache ?? new MetadataCache({ logger })
    this.instrumentationEmitter = instrumentationEmitter ?? null

    /**
     * Setup backoff and authentication blackout by address, shared by every pool this client builds
     * whatever its role, so a rebuilt pool (seed rotation, illegal SASL state, a moved broker) or a
     * coordinator transport at the same address keeps them; see `ensureSetupStates`.
     * @type {NodeSetupStates|null}
     */
    this.setupStates = null

    this.telemetryAdvertisementListener = null
    /**
     * This pool's Metadata requests not yet settled, counted by each broker and held by the line
     * until an answer is published; see `telemetryCandidates`. Its release wakes telemetry only
     * while a bootstrap broker is attached, the only time the count changes the candidates.
     */
    this.metadataHold = new MetadataHold(() => {
      if (this.bootstrap.broker) this.notifyTelemetryAdvertisements()
    })
    /**
     * Every broker of this pool is built here, so each one names the identity the pool currently
     * holds in its ApiVersions requests, follows the pool's recovery strategy and reports a
     * REBOOTSTRAP_REQUIRED answer to `onApiVersionsFailure`.
     * @param {object} options the `Broker` options the call site chooses
     * @returns {Broker}
     */
    this.createBroker = (options) => {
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
        metadataHold: this.metadataHold,
        ...options,
      })
      this.bindTelemetryNode(broker)
      return broker
    }

    /** The ordinary brokers Metadata names, with their racks; see `brokers` and `rackOf`. */
    this.topology = new OrdinaryTopology()
    this.telemetryEndpointRevision = 0n
    this.telemetryAdvertisements = new WeakMap()
    /** The discovery-only bootstrap broker; see `seedBroker`. */
    this.bootstrap = new BootstrapTransport(this)
    /** @type {import("../../types").BrokerMetadata | null} */
    this.metadata = null
    this.metadataExpireAt = null
    /** Counts `disconnect()` calls: a refresh started before one installs nothing after it. */
    this.disconnects = 0
    /** Counts committed rebootstraps: a refresh sent before one installs nothing after it. */
    this.recoveries = 0
    /** Counts the responses published to `this.metadata`, so a refresh can tell it was superseded. */
    this.metadataPublications = 0
    /** @type {{ lifecycle: string, requests: MetadataRequests }|null} see `metadataRequests` */
    this.metadataLine = null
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
        const disconnects = this.disconnects
        const brokers = new Set([seed, ...values(table)])
        const ownsRouting = () =>
          this.brokers === table &&
          this.metadataPublications === publication &&
          this.disconnects === disconnects
        const installed = await this.bootstrap.replace(seed ?? null, {
          fence,
          isCurrent: ownsRouting,
          onBeforeRetire: () => {
            this.onRebootstrap?.()
          },
        })
        fence?.check()
        if (!ownsRouting() || this.seedBroker !== installed) {
          throw new KafkaJSConnectionError('Recovery routing was superseded')
        }
        this.recoveries++
        this.closeMetadataLine()
        this.metadata = null
        this.metadataExpireAt = null
        for (const broker of values(table)) brokers.add(broker)
        for (const broker of brokers) {
          if (broker !== seed && broker !== installed) this.closeObsolete(broker)
        }
        this.topology.clear()
        this.lastRebootstrapAt = performance.now()
        this.metadataUnavailableSince = null
        this.rebootstrapArmed = false
        this.metadataCache.clear()
        this.logger.warn('Rebootstrapping the client from the configured broker list', { reason })
        this.emit(CLUSTER_REBOOTSTRAP, { reason })
      },
      (reason, { fence } = {}) => fence?.guard ?? fence
    )
  }

  /**
   * Drops every connection and every piece of cluster state derived from metadata, then rebuilds
   * the discovery-only bootstrap broker from the configured broker list.
   *
   * Deliberately does **not** call `disconnect()`: that clears the shared setup state, and a
   * rebootstrap must never hand a broker that just rejected our credentials a fresh, immediate
   * authentication attempt, nor reset a failing address's backoff. The negotiated `versions` table is kept for the same reason it is
   * kept across a reconnect - it belongs to the broker software, not to the metadata.
   *
   * A new bootstrap broker is installed before the old identities are detached and retired: the
   * previous bootstrap broker, if one was still attached, and every broker of the ordinary table,
   * including one added during the build, which leaves the table empty. Routing listeners are
   * woken only after that; setup state stays, bounded by its own retention. A metadata
   * refresh sent before the rebootstrap installs nothing after it and rejects as retriable.
   * Draining proceeds in the background under the configured obsolete-resource bound.
   *
   * Concurrent callers join one in-flight rebootstrap, except that a producer lifecycle's call
   * joins only calls of the same lifecycle. Once that lifecycle closed, its rebootstrap tears
   * nothing down, retires a pool built meanwhile unused, and publishes no clock reset or event.
   *
   * **Re-entrancy invariant**: this is awaited from the whole-body catch in `refreshMetadata`, from
   * a discovery pass (`connectOrdinary`, which a refresh reaches through `findConnectedBroker`) and
   * from `onApiVersionsFailure`. A caller never awaits a promise it shares, so there is no
   * deadlock. It must stay that way: nothing this method calls (the bootstrap build included) may
   * call back into discovery or `refreshMetadata`, because a caller re-entering its own shared
   * promise would await itself.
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

  /**
   * The ordinary brokers by node id, as the latest Metadata image (and leader hints) named them.
   * Never holds the bootstrap broker.
   * @type {Record<string, Broker>}
   */
  get brokers() {
    return this.topology.brokers
  }

  /** Installs a ready-made table through the topology, so its racks and revision stay in step. */
  set brokers(table) {
    this.topology.adopt(table)
  }

  /**
   * The discovery-only bootstrap broker, or undefined once a Metadata image named brokers. It has no
   * node id and is never in `brokers`.
   * @type {Broker|undefined}
   */
  get seedBroker() {
    return this.bootstrap.broker ?? undefined
  }

  /** Installs a ready-made bootstrap broker through its transport, so builds in progress give up. */
  set seedBroker(broker) {
    this.bootstrap.install(broker ?? null)
  }

  /**
   * @param {number|string} nodeId
   * @returns {string|undefined} the rack Metadata last gave the ordinary broker, undefined for none
   */
  rackOf(nodeId) {
    return this.topology.rackOf(nodeId)
  }

  /**
   * Builds an unconnected ordinary broker for one Metadata endpoint, synchronously, on a two-slot
   * pool that shares this client's setup state and authentication blackout.
   * @private
   * @param {{ nodeId: number, host: string, port: number }} endpoint
   * @returns {Broker}
   */
  createOrdinaryBroker({ nodeId, host, port }) {
    const connectionPool = this.connectionPoolBuilder.buildAddressed({
      host,
      port,
      role: 'ordinary',
      authenticationTimeout: this.authenticationTimeout,
    })
    connectionPool.setupStates = this.ensureSetupStates(connectionPool.setupPolicy)
    return this.createBroker({
      logger: this.rootLogger,
      versions: this.versions,
      connectionPool,
      nodeId,
    })
  }

  /**
   * Publishes a Metadata image's brokers into the ordinary table, synchronously, and retires what
   * it replaced or left out. The first image that names a broker detaches the bootstrap broker:
   * requests it already wrote finish within the drain bound, and discovery uses ordinary brokers
   * from then on. An image naming no broker changes neither. The telemetry owner is told after
   * each publication, so it chooses among the ordinary brokers now advertised.
   * @private
   * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>} rows
   * @returns {void}
   */
  publishOrdinary(rows) {
    if (rows.length === 0) return
    const detached = this.topology.publish(rows, (endpoint) => this.createOrdinaryBroker(endpoint))
    for (const broker of detached) this.closeObsolete(broker)
    this.bootstrap.detach()
    this.notifyTelemetryAdvertisements()
  }

  /**
   * Tells the telemetry owner that the ordinary advertisements may have changed. Its listener runs
   * outside the calling scope and a failure never reaches publication.
   * @private
   * @returns {void}
   */
  notifyTelemetryAdvertisements() {
    try {
      this.telemetryAdvertisementListener?.()
    } catch {}
  }

  /**
   * Returns this client's shared `NodeSetupStates`, initializing it from `policy` on first use.
   * @param {import('../network/connectionSetup').ConnectionSetupPolicy} policy
   * @returns {NodeSetupStates}
   */
  ensureSetupStates(policy) {
    if (!this.setupStates) this.setupStates = new NodeSetupStates(policy)
    return this.setupStates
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
   * Reissues slots after transient collector reset for the current ordinary pools, including ready
   * sockets that need no new setup. Only Metadata-named brokers carry a node slot: the bootstrap
   * broker's slot is always null (see `bindTelemetryNode`) and a reset leaves its observer in
   * place, so there is nothing of it to reissue. Retired pools and the dedicated telemetry pool
   * stay fenced.
   * @returns {void} bounded to the current broker inventory; no network or request-path work
   */
  rebindTelemetryNodes() {
    if (!this.telemetryMetrics) return
    for (const broker of values(this.brokers)) {
      if (!this.retiredBrokers.has(broker) && !broker.retired && !broker.connectionPool.retired)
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
   * authenticationTimeout and shared setup state (backoff and authentication blackout), so a pool
   * rebuilt after a connection error keeps both instead of starting over the way a bare
   * `connectionPoolBuilder.build()` call would.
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
  async buildConnectionPool(destination, { fence, guard, isCurrent = () => true } = {}) {
    const owner = currentDeadline()
    const buildGuard =
      fence || owner || guard
        ? () => evaluateGuard(fence?.guard) || evaluateGuard(owner?.guard) || evaluateGuard(guard)
        : null
    fence?.check()
    owner?.check()
    throwIfRefused(guard)
    const connectionPool = await (buildGuard
      ? this.connectionPoolBuilder.build(destination, { guard: buildGuard })
      : this.connectionPoolBuilder.build(destination))
    try {
      fence?.check()
      owner?.check()
      throwIfRefused(guard)
    } catch (error) {
      this.closePool(connectionPool)
      throw error
    }
    if (!isCurrent()) {
      this.closePool(connectionPool)
      return null
    }
    connectionPool.authenticationTimeout = this.authenticationTimeout
    connectionPool.setupStates = this.ensureSetupStates(connectionPool.setupPolicy)
    return connectionPool
  }

  /**
   * Captures what an answer's leader hints are judged against. Called at the request's physical
   * write.
   * @returns {HintWrite}
   */
  hintWrite() {
    return {
      disconnects: this.disconnects,
      recoveries: this.recoveries,
      revision: this.topology.revision,
    }
  }

  /**
   * Commits the leader hints of one answer (KIP-951) as one synchronous publication.
   *
   * Nothing moves unless the answer's request was written in this lifecycle and the table is not
   * empty: a hint updates a cluster an image already named and never makes the first broker. A
   * partition moves when its hint names a leader and an epoch, its topic is still the incarnation
   * the request was written for, the epoch is newer than the cached one, and the leader is
   * routable: by its endpoint in the answer, or, with none, by its current handle. An id the
   * answer names at two addresses, or a partition it names twice differently, moves nothing. An
   * endpoint that would add or move a broker is used only when the table's revision is still the
   * one of the write; otherwise the partition stays as it is, and the Metadata refresh the
   * leadership error asks for recovers it. Only the endpoints of the accepted leaders are
   * published.
   *
   * The table and the cache are written first, then the replaced handles retire (they refuse
   * queued work and reserve their drains), and only then are the partition listeners, the
   * telemetry owner and the routing listeners told, so a disconnect a listener starts awaits the
   * replaced handles' drains. A broker that only hints added retires once no cached partition is
   * led by it.
   *
   * A hinted address is not bound to its epoch: a later image that names the broker elsewhere
   * moves it, even when the image is behind on the hinted partition's epoch. The cache never
   * installs that lower epoch; when such an image does not name the hinted leader at all, the
   * partition's leader becomes unknown until an image at that epoch or later. A broker reads an
   * answer's broker list after its topic rows, each from its then current metadata, so an older
   * epoch in the rows does not make the broker list older than the hint. The Java client lets
   * every image set node addresses too.
   *
   * Cost: per call one map of endpoints, one of hints per partition, the distinct-hint array, a
   * key string per hint and the accepted and retired lists. The sweep for hint-only brokers runs
   * only while some exist and scans every cached partition once for each of them.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-951%3A+Leader+discovery+optimisations+for+the+client
   * @param {Array<{ topic: string, partition: number, leaderId: number, leaderEpoch: number }>} hints
   * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>} [nodeEndpoints]
   * @param {object} request what the hinted request was written under
   * @param {HintWrite} request.write
   * @param {Map<string, string|null>} request.topicIds each topic's id when the request was
   *   handed to the broker, null when unknown
   * @returns {number} how many partitions moved
   */
  publishLeaderHints(hints, nodeEndpoints, { write, topicIds }) {
    if (
      write.disconnects !== this.disconnects ||
      write.recoveries !== this.recoveries ||
      keys(this.topology.brokers).length === 0
    ) {
      return 0
    }
    const endpoints = hintEndpoints(nodeEndpoints)
    const unchanged = write.revision === this.topology.revision
    const accepted = []
    for (const { topic, partition, leaderId, leaderEpoch } of distinctHints(hints)) {
      if (!Number.isInteger(leaderId) || leaderId < 0 || !Number.isInteger(leaderEpoch)) continue
      if (leaderEpoch < 0) continue
      const cached = this.metadataCache.hintTarget(
        topic,
        partition,
        topicIds.get(topic) ?? null,
        leaderEpoch
      )
      const endpoint = endpoints.get(String(leaderId))
      if (!cached || endpoint === null) continue
      const routable =
        endpoint === undefined
          ? this.topology.brokers[leaderId] !== undefined
          : unchanged || this.topology.holds(endpoint)
      if (routable) accepted.push({ topic, partition, cached, leaderId, leaderEpoch, endpoint })
    }
    if (accepted.length === 0) return 0

    const retired = []
    let advertised = false
    for (const { endpoint } of accepted) {
      if (!endpoint) continue
      const hinted = this.topology.hint(endpoint, (address) => this.createOrdinaryBroker(address))
      advertised ||= hinted.changed
      if (hinted.replaced) retired.push(hinted.replaced)
    }
    const moved = accepted.filter(({ cached, leaderId, leaderEpoch }) =>
      this.metadataCache.storeLeader(cached, leaderId, leaderEpoch)
    )
    for (const id of this.topology.hintOnly) {
      if (this.metadataCache.leads(Number(id))) continue
      retired.push(this.topology.brokers[id])
      advertised = true
    }
    for (const broker of retired) this.closeObsolete(broker)
    for (const { topic, partition } of moved) {
      this.metadataCache.publishPartitionRouted(topic, partition)
    }
    if (advertised) this.notifyTelemetryAdvertisements()
    this.metadataCache.publishRoutingChange()
    return accepted.length
  }

  /**
   * Detaches only aliases of this obsolete identity and retires it once, recording the drain so a
   * later disconnect reaches it. The attached bootstrap broker must be taken out of its slot first.
   * @private
   * @param {import('../broker')|undefined} broker replaced broker
   * @returns {void}
   */
  closeObsolete(broker) {
    if (!broker || broker === this.seedBroker) return
    this.topology.remove(broker)
    if (this.retiredBrokers.has(broker)) return
    this.retiredBrokers.add(broker)
    this.retireTelemetryNode(broker.connectionPool)
    const complete = this.reserveDrain(broker)
    const drain = complete((async () => broker.retire({ drainTimeout: this.drainTimeout }))())
    this.closeInBackground(drain)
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
   * Lists where telemetry may open its own connection, read from memory: no request and no dial on
   * any application connection, so the application's requests are the same with telemetry on or off.
   *
   * - an ordinary broker is connected: the advertisements of the connected ordinary brokers;
   * - else the bootstrap broker is connected and no Metadata request of this pool is about to be
   *   sent by a refresh attempt, queued or unanswered: its advertisement alone (node id null), the
   *   address and versions it already negotiated, used only as the address of telemetry's own
   *   connection;
   * - else none: telemetry waits until the application connects a broker, or until the Metadata in
   *   flight settles. An answer that names brokers detaches the bootstrap broker, so telemetry then
   *   waits for a listed broker and opens its own connection to it as soon as the application
   *   connects one; it never opens a connection on the bootstrap address only to leave it when
   *   that answer arrives. Once the last request settles without naming a broker, telemetry is
   *   woken and the bootstrap broker is offered again. With no Metadata in flight (an idle
   *   producer) the bootstrap broker is offered at once, and after a rebootstrap the same rule
   *   applies to the new one.
   *
   * Revisions are issued on pool/generation/node changes and never reused on this owner, so a
   * rebuilt or rotated bootstrap broker is a new endpoint.
   * @returns {ReadonlyArray<object>} immutable endpoint hints; no application-owned objects
   * @throws {Error} internal invalid advertisement; contained by the telemetry owner
   */
  telemetryCandidates() {
    const result = []
    for (const broker of new Set(Object.values(this.brokers))) {
      const advertisement = this.advertisementOf(broker)
      if (advertisement) result.push(advertisement)
    }
    const bootstrap = result.length === 0 && !this.metadataHold.held && this.seedBroker
    const advertisement = bootstrap ? this.advertisementOf(bootstrap) : null
    return Object.freeze(advertisement ? [advertisement] : result)
  }

  /**
   * Whether Metadata still advertises a telemetry candidate's endpoint, read from memory. While the
   * table is empty (before the first image, or after a rebootstrap before the next) nothing is
   * withdrawn; otherwise the table must still hold the candidate's node at its host and port, so
   * the bootstrap address (node id null) is withdrawn by the first image that names brokers.
   * @param {{ nodeId: number|null, host: string, port: number }} candidate
   * @returns {boolean} false once a Metadata image or hint moved or removed that node
   */
  telemetryAdvertised({ nodeId, host, port }) {
    if (keys(this.brokers).length === 0) return true
    if (nodeId === null) return false
    const pool = this.brokers[nodeId]?.connectionPool
    return pool?.host === host && pool?.port === port
  }

  /**
   * Copies one connected broker's current advertisement. Revisions are issued on
   * pool/generation/node changes and never reused on this owner.
   * @private
   * @param {Broker} broker
   * @returns {Readonly<object>|null} the immutable advertisement, null while the broker is not ready
   */
  advertisementOf(broker) {
    // A connected broker has a slot negotiated on its current socket, so `versions` is current.
    if (broker.retired || !broker.isConnected()) return null
    const pool = broker.connectionPool
    if (pool.retired) return null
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
    return Object.freeze({
      nodeId: broker.nodeId,
      host: pool.host,
      port: pool.port,
      versions,
      endpointRevision: entry.revision,
    })
  }

  /**
   * @public
   * @returns {Boolean}
   */
  hasConnectedBrokers() {
    return this.connectedBroker() !== null
  }

  /**
   * @private
   * @returns {Broker|null} an ordinary broker whose request connection is up, one that answers
   *   before one that `isSilent`, else the bootstrap broker when it is connected, else null
   */
  connectedBroker() {
    const ordinary = values(this.brokers).filter((broker) =>
      broker.isConnected(METADATA_CONNECTION)
    )
    if (ordinary.length > 0) return ordinary.find((broker) => !this.isSilent(broker)) ?? ordinary[0]
    return this.seedBroker?.isConnected() ? this.seedBroker : null
  }

  /**
   * Connects a broker discovery can use, retrying: an ordinary broker once Metadata named any (each
   * attempt tries all of them, those in setup backoff last), else the bootstrap broker, built on the
   * next configured seed when the slot is empty and rotated to the next seed on a connection failure.
   * Nothing happens when a broker is connected already.
   *
   * The table and the slot are read anew in every attempt: a Metadata image, a rebootstrap or a
   * removal can change either between two attempts. A bootstrap broker replaced or detached while
   * it connected neither rotates the list nor writes its versions; the next attempt decides again.
   * An attempt whose every ordinary broker fails to connect may rebootstrap; see `discoverOnce`.
   *
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: its
   *   close ends the retries and opens no socket afterwards
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async connect(options) {
    await this.connectDiscovery(options)
  }

  /**
   * `connect`, resolving with the broker it connected or found connected.
   * @private
   * @param {object} [options] see `connect`
   * @returns {Promise<Broker>}
   * @throws {Error} the lifecycle's close error, the caller's refusal or the failure the last
   *   attempt reported (see `connectOrdinary`)
   */
  async connectDiscovery({ fence, guard, retryScope, preDialGuard, preDialCancel } = {}) {
    const disconnects = this.disconnects
    fence?.check()
    checked(null)
    throwIfRefused(guard)
    await this.awaitBootstrapReady({ fence, guard })
    const connected = this.connectedBroker()
    if (connected && !this.isSilent(connected)) return connected

    fence?.check()
    checked(null)
    throwIfRefused(guard)
    if (keys(this.brokers).length === 0 && !this.seedBroker && this.disconnects === disconnects) {
      await this.bootstrap.replace(null, { fence, guard })
    }

    return this.retryFor(fence)(
      (bail, retryCount, retryTime) =>
        this.discoverOnce(bail, {
          fence,
          guard,
          retryScope,
          preDialGuard,
          preDialCancel,
          retryCount,
          retryTime,
          disconnects,
        }),
      retryScope
    )
  }

  /**
   * Waits until the bootstrap addresses are resolved, so no discovery dial runs before DNS is
   * ready. It does nothing without a resolution (`bootstrapResolveTimeout` 0). Once open the gate
   * stays open, so later calls return at once.
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking
   * @param {() => Error|null} [options.guard] caller refusal, checked before and after the wait
   * @returns {Promise<void>}
   * @throws {Error} the cached `KafkaJSBootstrapResolutionError`, or the lifecycle's close error or
   *   the caller's refusal when either ended the wait
   */
  async awaitBootstrapReady({ fence, guard } = {}) {
    if (!this.bootstrapResolution) return
    try {
      await this.bootstrapResolution.wait()
    } catch (error) {
      fence?.check()
      checked(null)
      throwIfRefused(guard)
      throw error
    }
    fence?.check()
    checked(null)
    throwIfRefused(guard)
  }

  /**
   * One pass of discovery, with no retry and no timer: over the ordinary table when Metadata named
   * brokers (`connectOrdinary`), else over the bootstrap broker, built on the next configured seed
   * when the slot is empty and rotated to the next seed on a connection failure. It is the single
   * implementation behind `connectDiscovery`'s retries and behind callers that own their own retry
   * loop or deadline (`Cluster#stageMetadata`, `Cluster#groupMetadata`).
   *
   * A disconnect since the caller's operation began ends the pass before it builds or dials a
   * bootstrap broker, so no retry of an operation of a closed pool opens a socket on it.
   *
   * It is the one place of trigger (c), KIP-899's "all brokers unavailable": when every ordinary
   * broker is unreachable, the pass rebootstraps under `shouldRebootstrapOnAllBrokersUnavailable`
   * and goes on to the new bootstrap broker, so a client whose whole cluster moved reaches the
   * configured list instead of retrying brokers that are gone (see `connectOrdinary`).
   * @public
   * @param {(error: Error) => any} bail the caller retrier's bail: ends the attempt with a final
   *   error and returns
   * @param {object} options
   * @param {number} options.disconnects the pool's `disconnects` when the caller's operation (its
   *   whole retry loop) began; required
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking
   * @param {() => Error|null} [options.guard] caller refusal, checked before and after every step
   * @param {object} [options.retryScope] private call scope that owns the dial's cancellation
   * @param {Function} [options.preDialGuard] extra refusal checked before each dial
   * @param {Function} [options.preDialCancel] dial cancellation hook
   * @param {number} [options.retryCount] the caller's attempt number, for log context
   * @param {number} [options.retryTime] the caller's current backoff, for log context
   * @returns {Promise<Broker|undefined>} the connected broker; undefined once `bail` was called
   * @throws {Error} a retriable failure of this pass, for the caller's retrier to retry
   * @throws {TypeError} when `disconnects` is missing
   */
  async discoverOnce(
    bail,
    {
      fence,
      guard,
      retryScope,
      preDialGuard,
      preDialCancel,
      retryCount = 0,
      retryTime = 0,
      disconnects,
    } = {}
  ) {
    if (!Number.isInteger(disconnects)) {
      throw new TypeError('discoverOnce needs the disconnect count its operation began with')
    }
    const effectivePreDialGuard =
      guard && preDialGuard
        ? (frameLength) =>
            evaluateGuard(guard, frameLength) || evaluateGuard(preDialGuard, frameLength)
        : guard || preDialGuard
    const effectivePreDialCancel =
      preDialCancel || (guard && retryScope?.own ? (fn) => retryScope.own(fn) : null)
    const connectOptions =
      fence || effectivePreDialGuard || effectivePreDialCancel
        ? {
            ...(fence ? { guard: fence.guard } : null),
            ...(effectivePreDialGuard ? { preDialGuard: effectivePreDialGuard } : null),
            ...(effectivePreDialCancel ? { preDialCancel: effectivePreDialCancel } : null),
          }
        : null

    fence?.check()
    checked(null)
    const entryRefusal = evaluateGuard(guard)
    if (entryRefusal) return bail(entryRefusal)
    if (this.disconnects !== disconnects) {
      return bail(new KafkaJSConnectionError('The cluster was disconnected during discovery'))
    }
    const attempt = {
      fence,
      guard,
      connectOptions,
      retryCount,
      retryTime,
      disconnects,
    }
    if (keys(this.brokers).length === 0) return this.connectBootstrap(bail, attempt)
    return this.connectOrdinary(bail, {
      ...attempt,
      preDialGuard: effectivePreDialGuard,
      preDialCancel: effectivePreDialCancel,
    })
  }

  /**
   * One attempt of `discoverOnce` over the bootstrap broker, built on the next configured seed when
   * the slot is empty and rotated to the next seed on a connection failure.
   * @private
   * @param {Function} bail the retrier's bail
   * @param {object} options
   * @param {import('../producer/generation')} [options.fence]
   * @param {() => Error|null} [options.guard] caller refusal
   * @param {object|null} options.connectOptions what the bootstrap broker's `connect` gets
   * @param {number} options.retryCount
   * @param {number} options.retryTime
   * @param {number} options.disconnects the pool's disconnect count when the caller's operation
   *   began; a disconnect since then ends the pass (a bail, not a retry) before it builds or dials,
   *   so it never creates a broker or opens a socket on a pool that was closed under it
   * @returns {Promise<Broker|undefined>} the connected broker; undefined once `bail` was called
   * @throws {Error} a retriable failure, for the caller's retrier
   */
  async connectBootstrap(
    bail,
    { fence, guard, connectOptions, retryCount, retryTime, disconnects }
  ) {
    const disconnected = () =>
      this.disconnects !== disconnects &&
      new KafkaJSConnectionError('The cluster was disconnected during discovery')
    const before = disconnected()
    if (before) return bail(before)

    let seedBroker = this.seedBroker
    if (!seedBroker) {
      try {
        seedBroker = await this.bootstrap.replace(null, { fence, guard })
      } catch (buildError) {
        const buildRefusal = evaluateGuard(guard) || disconnected()
        if (buildRefusal) return bail(buildRefusal)
        if (describeThrown(buildError, 'retriable') === 'true') throw buildError
        return bail(buildError)
      }
    }

    const afterBuild = disconnected()
    if (afterBuild) return bail(afterBuild)

    try {
      await seedBroker.connect(...(connectOptions ? [connectOptions] : []))
      fence?.check()
      checked(null)
      const afterRefusal = evaluateGuard(guard)
      if (afterRefusal) return bail(afterRefusal)
    } catch (caught) {
      fence?.check()
      checked(null)
      const catchRefusal = evaluateGuard(guard)
      if (catchRefusal) return bail(catchRefusal)
      const e = isNativeError(caught)
        ? caught
        : new KafkaJSNonRetriableError(describeThrown(caught), { cause: caught })
      if (isConnectionFailure(e) || isIllegalSaslState(e)) {
        // The builder rotates to the next seed, unless the slot changed meanwhile
        if (this.seedBroker === seedBroker) {
          try {
            await this.bootstrap.replace(seedBroker, { fence, guard })
          } catch (rotateError) {
            const rotateRefusal = evaluateGuard(guard)
            if (rotateRefusal) return bail(rotateRefusal)
            throw rotateError
          }
        }
        const rotateRefusal = evaluateGuard(guard)
        if (rotateRefusal) return bail(rotateRefusal)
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
    // Replaced or detached while it connected: the next attempt decides again.
    if (this.seedBroker !== seedBroker)
      throw new KafkaJSConnectionError('Bootstrap broker was replaced')
    this.versions = seedBroker.versions
    return seedBroker
  }

  /**
   * The table's node ids in the order a discovery pass and `withBroker` try them: shuffled, those
   * that left their last request unanswered last (`isSilent`), then by remaining setup backoff, so a
   * broker that can be dialled now comes before one that would first wait out its backoff. The Java
   * client's `NetworkClient#leastLoadedNode` likewise never picks a node in reconnect backoff while
   * another can connect. A SASL authentication blackout does not move a broker: dialling it fails at
   * once with the credentials error, which ends the pass.
   * @private
   * @returns {string[]}
   */
  discoveryOrder() {
    const nodeIds = shuffle(keys(this.brokers))
    const states = this.setupStates
    if (!states) return nodeIds
    const now = states.now()
    const wait = new Map(
      nodeIds.map((nodeId) => {
        const address = this.brokers[nodeId].connectionPool?.brokerAddress
        return [nodeId, address ? states.state(address, now).waitMs : 0]
      })
    )
    const silent = (nodeId) => Number(this.isSilent(this.brokers[nodeId]))
    return nodeIds.sort((a, b) => silent(a) - silent(b) || wait.get(a) - wait.get(b))
  }

  /**
   * @param {Broker} broker
   * @returns {boolean} whether the broker recently left its last request unanswered, on
   *   any connection of this client; one of its other connections can still look healthy
   */
  isSilent(broker) {
    return this.setupStates?.isSilent(broker.connectionPool?.brokerAddress) ?? false
  }

  /**
   * One attempt of `discoverOnce` over the ordinary table: tries the brokers in `discoveryOrder` and
   * resolves with the first that connects. A broker that fails to connect is logged and skipped,
   * whatever the failure, except one that `stopsThePass`: a rejected credential or a failed token
   * provider is this client's, and `REBOOTSTRAP_REQUIRED` is the whole client's, not one broker's,
   * so either ends the loop. A credentials failure ends the attempt with that error. The 129 has
   * already run its rebootstrap (`Broker#connect` awaits it before it throws): when that rebootstrap
   * succeeded and left the table empty, the same attempt goes on to the new bootstrap broker, as the
   * Java client does; a Metadata image published meanwhile ends the attempt retriably, for the next
   * one to use; a rebootstrap that was skipped or failed ends it with the 129. A 129 from the
   * bootstrap broker itself ends the attempt (`connectBootstrap`), so an attempt goes on at most
   * once. A broker another caller connected meanwhile is returned as it is.
   *
   * When every broker failed, the attempt ends with one failure that does not depend on the
   * shuffle (`chooseFailure`). Each skipped broker is logged at warn and that failure at error.
   *
   * Trigger (c) lives here: when every broker of the pass was unreachable (`isBrokerUnreachable`)
   * and `shouldRebootstrapOnAllBrokersUnavailable` allows it, the pass rebootstraps. Once the table
   * is empty, by this rebootstrap or by another one, and a broker failed to connect or left the
   * table, the same attempt goes on to the bootstrap broker, also after a rebootstrap that failed
   * retriably; a Metadata image published meanwhile leaves the failure for the next attempt.
   * @private
   * @param {Function} bail the retrier's bail
   * @param {object} attempt
   * @param {import('../producer/generation')} [attempt.fence]
   * @param {() => Error|null} [attempt.guard] caller refusal
   * @param {Function} [attempt.preDialGuard]
   * @param {Function} [attempt.preDialCancel]
   * @param {object|null} attempt.connectOptions see `connectBootstrap`
   * @param {number} attempt.retryCount
   * @param {number} attempt.retryTime
   * @returns {Promise<Broker|undefined>} the connected broker; undefined once `bail` was called
   * @throws {Error} the chosen failure, or a failed rebootstrap, when it is retriable
   * @throws {KafkaJSConnectionError} retriable, when a Metadata image refilled the table during the
   *   rebootstrap a 129 ran
   */
  async connectOrdinary(bail, attempt) {
    const { fence, guard, preDialGuard, preDialCancel, retryCount, retryTime } = attempt
    const preDial = {
      ...(preDialGuard ? { preDialGuard } : null),
      ...(preDialCancel ? { preDialCancel } : null),
    }
    const pass = {
      nodeIds: this.discoveryOrder(),
      recoveries: this.recoveries,
      publications: this.metadataPublications,
    }
    const failures = []
    let stoppingFailure = null
    for (const nodeId of pass.nodeIds) {
      try {
        const broker = await this.findBroker({
          nodeId,
          fence,
          ...preDial,
          ...METADATA_CONNECTION,
          discovering: true,
        })
        const refusal = evaluateGuard(guard)
        if (refusal) return bail(refusal)
        this.versions = broker.versions
        return broker
      } catch (caught) {
        fence?.check()
        checked(null)
        const refusal = evaluateGuard(guard)
        if (refusal) return bail(refusal)
        const failed = isNativeError(caught)
          ? caught
          : new KafkaJSNonRetriableError(describeThrown(caught), { cause: caught })
        const ends = stopsThePass(failed, this.metadataRecoveryStrategy)
        try {
          this.logger[ends && !this.hasRecovered(failed, pass) ? 'error' : 'warn'](
            `Failed to connect to a known broker: ${describeThrown(failed)}`,
            { nodeId, retryCount, retryTime }
          )
        } catch {}
        if (ends) {
          stoppingFailure = failed
          break
        }
        failures.push({ nodeId, failure: failed })
      }
    }
    if (stoppingFailure) {
      if (!this.hasRecovered(stoppingFailure, pass)) {
        return this.settleFailure(bail, stoppingFailure)
      }
      if (keys(this.brokers).length > 0) {
        throw new KafkaJSConnectionError('Broker discovery was overtaken by a rebootstrap')
      }
      return this.connectBootstrap(bail, attempt)
    }

    const connected = this.connectedBroker()
    if (connected && (connected !== this.seedBroker || keys(this.brokers).length === 0)) {
      const refusal = evaluateGuard(guard)
      if (refusal) return bail(refusal)
      this.versions = connected.versions
      return connected
    }

    let outcome = this.chooseFailure(failures)
    if (
      failures.every(({ failure }) => isBrokerUnreachable(failure)) &&
      this.shouldRebootstrapOnAllBrokersUnavailable(pass)
    ) {
      const recovery = await this.rebootstrap('all-brokers-unavailable', { fence }).then(
        () => null,
        (error) => ({ error })
      )
      fence?.check()
      checked(null)
      const refusal = evaluateGuard(guard)
      if (refusal) return bail(refusal)
      if (recovery) {
        if (describeThrown(recovery.error, 'retriable') !== 'true') return bail(recovery.error)
        outcome = recovery.error
      }
    }
    if (
      failures.some(({ failure }) => isSeedFallback(failure)) &&
      keys(this.brokers).length === 0
    ) {
      return this.connectBootstrap(bail, attempt)
    }
    if (outcome) {
      try {
        this.logger.error(`Failed to connect to every known broker: ${describeThrown(outcome)}`, {
          retryCount,
          retryTime,
        })
      } catch {}
    }
    return this.settleFailure(bail, outcome)
  }

  /**
   * The failure a pass that skipped every broker reports, the same whatever the shuffle order: a
   * retriable one, a connection failure first, else any; ties go to the lowest node id.
   * @private
   * @param {{ nodeId: string, failure: Error }[]} failures one per broker tried
   * @returns {Error|undefined} undefined when no broker was tried
   */
  chooseFailure(failures) {
    const ordered = failures
      .slice()
      .sort((a, b) => Number(a.nodeId) - Number(b.nodeId))
      .map(({ failure }) => failure)
    const retriable = ordered.filter((failure) => describeThrown(failure, 'retriable') === 'true')
    return retriable.find(isConnectionFailure) ?? retriable[0] ?? ordered[0]
  }

  /**
   * Whether `error` carries a `REBOOTSTRAP_REQUIRED` answer and a rebootstrap succeeded for it:
   * either its own (`onApiVersionsFailure` records only a successful one) or any other that
   * succeeded since the pass began, such as one a concurrent caller ran for a broker it had already
   * retired. Either way the cluster identity is fresh and a retry works.
   * @private
   * @param {Error} error
   * @param {{ recoveries: number }} pass the discovery pass the error ended
   * @returns {boolean}
   */
  hasRecovered(error, pass) {
    const recoveredSincePass = this.recoveries !== pass.recoveries
    return causeChainHas(
      error,
      (link) =>
        link.type === 'REBOOTSTRAP_REQUIRED' &&
        (recoveredSincePass || this.recoveredFailures.has(link))
    )
  }

  /**
   * Ends an attempt with a failure: thrown for the retrier when retriable, else bailed as it is.
   * @private
   * @param {Function} bail the retrier's bail
   * @param {Error} failure
   * @returns {undefined} after `bail`
   * @throws {Error} `failure` when it is retriable
   */
  settleFailure(bail, failure) {
    if (describeThrown(failure, 'retriable') === 'true') throw failure
    return bail(failure)
  }

  /**
   * Retires the bootstrap broker, every broker in the table, every broker an earlier disconnect, a
   * failure removal or a replacement detached that is still draining, and every replaced pool still
   * draining, starting all drains concurrently, so a shorter `drainTimeout` reaches a drain already
   * in progress. Empties the bootstrap slot and the table before draining, so a stale lookup cannot
   * reconnect an orphan and a bootstrap build in progress installs nothing; the next `connect`
   * builds a new bootstrap broker. Work resumed during the drain builds a new bootstrap broker and
   * table, which this call leaves intact. Resolves once every drain
   * of those brokers and pools, earlier ones included, has settled; if one of this call's drains
   * failed, it then rejects with the first failure.
   * @public
   * @param {object} [options]
   * @param {boolean} [options.preserveSetupState] keep setup backoff and authentication blackout
   *   (a consumer crash restart); a final disconnect clears both
   * @param {number} [options.drainTimeout] ms each connection waits for its requests, 0 closing
   *   at once; each pool's own bound when omitted
   * @returns {Promise<void>} resolves when every broker has disconnected
   * @throws {Error} when a broker's disconnect fails
   */
  async disconnect(options) {
    if (!options?.preserveSetupState) {
      this.setupStates?.clear()
    }
    const brokers = new Set([...this.topology.clear(), ...this.draining.keys()])
    const pools = [...this.drainingPools.keys()]
    const bootstrap = this.bootstrap.take()
    if (bootstrap) brokers.add(bootstrap)
    this.disconnects++
    this.closeMetadataLine()
    this.metadata = null
    this.versions = null

    const args = options ? [options] : []
    // All recorded before any starts, so a disconnect one of them starts sees the whole batch.
    const brokerRecords = [...brokers].map((broker) => this.reserveDrain(broker))
    const poolRecords = pools.map((pool) => this.reserveDrain(pool, this.drainingPools))
    const drains = [...brokers].map((broker, index) =>
      brokerRecords[index]((async () => broker.retire(...args))())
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
   * The bootstrap broker is never in the table, so it is never removed here; once the last
   * ordinary broker is removed, the next connect builds a new bootstrap broker.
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
    this.metadataExpireAt = null
    this.closeObsolete(broker)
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
   * The response's brokers are published into the ordinary table and its topics into
   * `metadataCache` synchronously, right after the `this.metadata` assignment and before any
   * listener runs, so every route sees one consistent view. A broker whose host and port the
   * response repeats keeps its object, and with it every reference a caller holds, and takes the
   * new rack. A new or moved broker gets a fresh unconnected object and the moved one retires. The
   * first response naming a broker detaches the bootstrap broker. Overlapping refreshes take turns:
   * one Metadata request is on the wire at a time, and the refreshes that arrive meanwhile share one
   * follow-up per request shape (see `requestMetadata`).
   *
   * `findConnectedBroker()` is called **inside** the retry callback: a rebootstrap partway
   * through this method (trigger (c), fired by the discovery pass `findConnectedBroker()` runs,
   * or a concurrent direct `rebootstrap()` call) retires the broker table and the bootstrap
   * broker, so re-resolving on every iteration is what keeps an attempt from calling a retired
   * object. A rebootstrap during the first selection lets the request go to a current broker; once
   * a request was sent, a rebootstrap stops the refresh, which rejects as retriable instead of
   * trying again. `findConnectedBroker()`'s own throw is `bail()`ed
   * immediately rather than left for the retrier to reclassify - the retrier's generic
   * catch-and-wrap would otherwise turn e.g. a `KafkaJSSASLAuthenticationError` into a
   * `KafkaJSNonRetriableError` and replace its `retryCount`/`retryTime`, breaking callers (the
   * consumer's own restart backoff among them) that pattern-match the original error shape.
   *
   * The whole method body is wrapped in one `try`/`catch` so failure is observed once per call,
   * not once per retrier iteration - this is what lets a `findConnectedBroker()` throw (nothing
   * reachable at all) start trigger (a)'s clock, and what lets trigger (b)'s `REBOOTSTRAP_REQUIRED`
   * (raised by `bail()` with the raw error) reach `onMetadataFailure` after the retrier settles.
   * Once the rebootstrap that a 129 answer to this call's own request started has succeeded, the
   * call rejects as overtaken (retriable), so the caller's retry asks the rebuilt cluster; the 129
   * is thrown as it is when no rebootstrap followed (`'none'`, say). When the rebootstrap that
   * answer started fails, the call rejects with that failure. A 129 that ended discovery, because a
   * known broker answered it and no rebootstrap worked, is thrown as it is.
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
      this.unavailableTopics !== null && topics?.length > 0
        ? this.ownEstablishment(this.captureEstablishment(), topics)
        : null
    const refusal = () =>
      evaluateGuard(fence?.guard) ||
      evaluateGuard(guard) ||
      (applicable() ? null : new KafkaJSNonRetriableError('Metadata refresh is no longer current'))
    const metadataEpisode = currentDeadline()
    const episodePreDial =
      metadataEpisode instanceof MetadataDiscovery
        ? {
            preDialGuard: metadataEpisode.guard,
            preDialCancel: (fn) => metadataEpisode.own(fn),
          }
        : null
    const findBrokerOptions =
      fence || episodePreDial
        ? {
            ...(fence ? { fence } : null),
            ...episodePreDial,
          }
        : null
    let dispatched = false
    let requestFailure = null
    try {
      const attempt = async (bail) => {
        // One attempt selects again once, uncharged, when the line had no broker to send on for it;
        // a second such failure is a charged retry, so the backoff and the budget end the loop.
        let reselects = 0
        for (;;) {
          if (!applicable()) return
          let broker
          try {
            check()
            broker = await this.findConnectedBroker(
              ...(findBrokerOptions ? [findBrokerOptions] : [])
            )
            check()
          } catch (err) {
            return bail(err)
          }
          if (this.recoveries !== recoveries) {
            // A rebootstrap during the first selection: nothing was sent yet, so a current broker
            // asks anew. A refresh that already sent a request is overtaken.
            if (dispatched || !this.isCurrentBroker(broker)) return bail(this.overtaken())
            recoveries = this.recoveries
          }
          fence?.check()
          checked(null)

          if (!applicable()) return

          const demand = {
            topics: topics?.length > 0 ? topics : null,
            allowAutoTopicCreation: allowAutoTopicCreation ?? broker.allowAutoTopicCreation,
            broker,
            refusal,
            judge: (response) => {
              fence?.check()
              const refused = guard?.()
              if (refused) throw refused
              if (!applicable()) return null
              return this.judgeMetadata(response, {
                topics,
                accept,
                establishment,
                allowLeaderless,
              })
            },
            published: (metadata, publication) => {
              const isLatest = () =>
                applicable() &&
                this.metadataPublications === publication &&
                !fence?.closed &&
                !guard?.()
              if (!isLatest()) return
              onMetadata?.(metadata)
              if (!isLatest()) return
              this.metadataExpireAt = performance.now() + this.metadataMaxAge
            },
          }
          try {
            const failed = await this.requestMetadata(demand)
            check()
            if (failed) throw failed
            return
          } catch (e) {
            fence?.check()
            if (guard?.()) return bail(e)
            if (
              !dispatched &&
              !demand.sent &&
              this.disconnects === disconnects &&
              this.recoveries !== recoveries &&
              reselects++ === 0
            ) {
              // A rebootstrap closed the line while this refresh waited and nothing was sent: the
              // new lifecycle's broker asks anew, as after a rebootstrap during the selection.
              recoveries = this.recoveries
              continue
            }
            if (!applicable() && !this.recoveredFailures.has(e)) return
            if (MetadataRequests.isReselect(e)) {
              if (reselects++ === 0) continue
              throw MetadataRequests.retry('No current broker can send metadata')
            }
            if (
              MetadataRequests.isRetry(e) ||
              e.type === 'LEADER_NOT_AVAILABLE' ||
              ((allowAutoTopicCreation ?? broker.allowAutoTopicCreation) &&
                e.type === 'UNKNOWN_TOPIC_OR_PARTITION')
            ) {
              throw e
            }

            requestFailure = e
            return bail(e)
          } finally {
            dispatched ||= Boolean(demand.sent)
          }
        }
      }
      // The whole attempt counts as Metadata in flight, from before the seed is dialled, so the
      // seed's ready signal cannot offer telemetry the bootstrap address ahead of this request.
      // Released per attempt: the backoff between attempts holds nothing.
      await this.retryFor(fence)(async (bail) => {
        this.metadataHold.enter()
        try {
          return await attempt(bail)
        } finally {
          this.metadataHold.leave()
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
        throw this.recoveredFailures.has(e) && e !== requestFailure ? e : this.overtaken()
      }
      if (!applicable()) return
      if (!fence?.closed) await this.onMetadataFailure(e, { fence })
      const recovered =
        e === requestFailure && e.type === 'REBOOTSTRAP_REQUIRED' && this.recoveries !== recoveries
      throw recovered ? this.overtaken() : e
    }
  }

  /**
   * This lifecycle's line of Metadata requests: one on the wire at a time. A disconnect or a
   * rebootstrap starts a new line, so a refresh of the new lifecycle never waits behind a request
   * of the old one.
   * @private
   * @returns {MetadataRequests}
   */
  metadataRequests() {
    const lifecycle = `${this.disconnects}/${this.recoveries}`
    if (this.metadataLine?.lifecycle !== lifecycle) {
      this.metadataLine = {
        lifecycle,
        requests: new MetadataRequests({
          revision: () => this.topology.revision,
          select: (preferred, avoided) => this.metadataSender(preferred, avoided),
          bound: this.requestTimeout + METADATA_BOUND_MARGIN_MS,
          timeout: this.requestTimeout,
          publish: (answer, demands) => this.publishAnswer(answer, demands),
          hold: this.metadataHold,
        }),
      }
    }
    return this.metadataLine.requests
  }

  /**
   * Closes this lifecycle's line, so its request on the wire and its timer end with the lifecycle;
   * the next refresh starts a new line.
   * @private
   * @returns {void}
   */
  closeMetadataLine() {
    this.metadataLine?.requests.close()
    this.metadataLine = null
  }

  /**
   * The broker a Metadata request goes out on when it starts. A broker is eligible while it is not
   * retired and no send of these demands failed on it; the one rule serves both choices, so a
   * broker `findConnectedBroker` hands a demand is never refused here unless it was retired or
   * failed since. The first eligible broker one of the demands selected comes first: it connected
   * and negotiated when selected, and reconnects on send if it must. Otherwise any eligible
   * connected ordinary broker, as the Java client's least loaded node, or the connected bootstrap
   * broker while the ordinary table is empty. A broker that never connected is not chosen on the
   * line's own, since its request versions are unknown.
   * @private
   * @param {Broker[]} preferred the brokers the request's demands selected, in arrival order
   * @param {Set<Broker>} avoided brokers a send of these demands already failed on
   * @returns {Broker|null} null when no current broker qualifies
   */
  metadataSender(preferred, avoided) {
    const ordinary = values(this.brokers)
    const seed = this.seedBroker
    const eligible = (broker) =>
      !broker.retired && !this.retiredBrokers.has(broker) && !avoided.has(broker)
    const candidates = ordinary.length > 0 ? ordinary : seed ? [seed] : []
    return (
      preferred.find(eligible) ??
      candidates.find((broker) => eligible(broker) && broker.isConnected(METADATA_CONNECTION)) ??
      null
    )
  }

  /**
   * @private
   * @param {Broker|undefined} broker
   * @returns {boolean} whether `broker` still serves the ordinary table or the bootstrap slot
   */
  isCurrentBroker(broker) {
    return (
      !!broker &&
      !broker.retired &&
      (broker === this.seedBroker || values(this.brokers).includes(broker))
    )
  }

  /**
   * Sends one refresh's Metadata request on this lifecycle's line and takes what the line's one
   * publication of the answer (`publishAnswer`) gave it. An image that a leader hint overtook
   * after the request was written is not published: the refresh joins the next request once, and
   * fails as retriable, for its own retrier, when that image was overtaken too.
   * @private
   * @param {import('./metadataRequests').MetadataDemand} demand
   * @returns {Promise<Error|null>} the refresh's own failure in that publication, else null
   * @throws {Error} the request's failure, the demand's refusal, or the overtaken image's failure
   */
  async requestMetadata(demand) {
    const requests = this.metadataRequests()
    let ticket = requests.enroll(demand)
    try {
      let answer = await waitOf(() => ticket.answer)
      if (answer.published.overtaken) {
        const stale = ticket
        ticket = requests.enroll(demand)
        stale.release()
        answer = await waitOf(() => ticket.answer)
        if (answer.published.overtaken) {
          throw MetadataRequests.retry('A leader hint overtook the metadata image')
        }
      }
      return answer.published.failures.get(demand) ?? null
    } finally {
      ticket.release()
    }
  }

  /**
   * Publishes one Metadata answer once for every refresh still waiting on it, before any of them
   * resumes. An image a leader hint overtook after the request was written publishes nothing.
   * Each refresh judges its own topics by its own rules (`judgeMetadata`); one that refuses or is
   * no longer current installs nothing and keeps its own failure. The rows the others accept form
   * one image: `this.metadata`, the broker table and the cache are written once, in that order and
   * synchronously, and the telemetry owner and the routing listeners are told once. Then each of
   * those refreshes takes the image (`published`), in the order they joined. It serves several
   * callers, so it runs outside the scope of each.
   * @private
   * @param {{ response: object, writtenAt: number|null }} answer the decoded answer, topic and
   *   partition errors retained for a request that named topics, and the endpoint revision at its
   *   write
   * @param {import('./metadataRequests').MetadataDemand[]} demands the refreshes still waiting
   * @returns {{ overtaken: boolean, failures?: Map<object, Error> }} whether a hint overtook the
   *   image, and each refresh's own failure
   */
  publishAnswer({ response, writtenAt }, demands) {
    if (writtenAt !== null && this.topology.conflicts(response.brokers ?? [], writtenAt)) {
      return { overtaken: true }
    }
    return sharedSetup(() => {
      const failures = new Map()
      const accepted = []
      const rows = new Set()
      let merge = false
      let full = false
      for (const demand of demands) {
        let judged
        try {
          judged = demand.judge(response)
        } catch (error) {
          failures.set(demand, error)
          continue
        }
        if (!judged) continue
        accepted.push(demand)
        merge ||= judged.merge
        full ||= judged.full
        for (const row of judged.rows) rows.add(row)
      }
      if (accepted.length === 0) return { overtaken: false, failures }

      const own = response.topicMetadata.filter((row) => rows.has(row))
      if (merge) {
        const replaced = new Set(own.map(({ topic }) => topic))
        const retained = (this.metadata?.topicMetadata || []).filter(
          ({ topic }) => !replaced.has(topic)
        )
        this.metadata = { ...response, topicMetadata: [...retained, ...own] }
      } else {
        this.metadata =
          own.length === response.topicMetadata.length
            ? response
            : { ...response, topicMetadata: own }
      }
      // Read once: a listener below can start a rebootstrap that nulls `this.metadata`.
      const metadata = this.metadata
      const publication = ++this.metadataPublications
      // The broker table first, so the routing listeners the cache wakes find every broker the
      // image names; neither step awaits. Only an answer to a request for every topic, installed
      // whole, is full: the cache prunes what it does not carry.
      this.publishOrdinary(metadata.brokers)
      this.metadataCache.update(metadata, { full: full && !merge })
      for (const demand of accepted) {
        try {
          demand.published(metadata, publication)
        } catch (error) {
          failures.set(demand, error)
        }
      }
      return { overtaken: false, failures }
    })
  }

  /**
   * What one refresh installs from an answer, by its own rules: a producer's targets with their
   * topic errors settled (kept beside the earlier image's other rows), a consumer's established
   * targets, a plain refresh's own named topics, or the whole answer of a request for every
   * topic.
   * @private
   * @param {object} response decoded answer, topic and partition errors retained
   * @param {object} refresh the refresh's captured rules, see `refreshMetadataUnshared`
   * @returns {{ rows: object[], merge: boolean, full: boolean }} the answer's rows it installs,
   *   whether the earlier image's other rows stay, and whether it is a whole answer for every topic
   * @throws {import('../errors').KafkaJSProtocolError} the refresh's first topic or partition error
   */
  judgeMetadata(response, { topics, accept, establishment, allowLeaderless }) {
    if (accept) {
      const settled = this.settleTopicErrors(response.topicMetadata, accept)
      // One offline partition must not keep a producer's other targets from their new leaders.
      checkPartitions(settled, { allowLeaderless: true })
      const rows = settled.filter(({ topic }) => accept(topic))
      return { rows, merge: true, full: false }
    }
    if (establishment) {
      const rows = this.isolateUnknownTopics(response.topicMetadata, establishment, {
        allowLeaderless,
      })
      return { rows, merge: false, full: false }
    }
    if (topics?.length > 0) {
      const rows = this.ownTopics(response, topics, { allowLeaderless })
      return { rows, merge: false, full: false }
    }
    return { rows: response.topicMetadata, merge: false, full: true }
  }

  /**
   * Judges a plain refresh's own topics as a request naming only them would have been parsed: the
   * first topic error in wire order, then the first partition error, a partition without a leader
   * passing only with `allowLeaderless`. A shared request also carried other refreshes' topics;
   * this refresh installs none of their rows, healthy or not: each of those refreshes installs
   * its own from the same answer.
   * @private
   * @param {object} response decoded answer, topic and partition errors retained
   * @param {string[]} topics this refresh's names
   * @param {{ allowLeaderless?: boolean }} options
   * @returns {object[]} this refresh's rows
   * @throws {import('../errors').KafkaJSProtocolError} this refresh's first topic or partition error
   */
  ownTopics(response, topics, { allowLeaderless }) {
    const own = new Set(topics)
    const mine = response.topicMetadata.filter(({ topic }) => own.has(topic))
    const refused = mine.find(
      ({ topicErrorCode }) => topicErrorCode != null && failure(topicErrorCode)
    )
    if (refused) throw createErrorFromCode(refused.topicErrorCode)
    checkPartitions(mine, { allowLeaderless })
    return mine
  }

  /**
   * Narrows a consumer refresh's establishment to the topics it asked for. A shared request also
   * names the targets other refreshes added later; as in a request of its own, this refresh never
   * judges, installs or establishes those.
   * @private
   * @param {TargetEstablishment} establishment
   * @param {string[]} topics this refresh's names
   * @returns {TargetEstablishment}
   */
  ownEstablishment(establishment, topics) {
    const own = new Set(topics)
    return {
      ...establishment,
      isTarget: (topic) => own.has(topic) && establishment.isTarget(topic),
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
   * parse, and nothing changes before the whole answer passed. A partition without a leader is
   * installed as leader -1 for an established target, so it does not keep the consumer's other
   * partitions from their new leaders; for a topic no answer accepted yet it is an error, so
   * `subscribe()` reports it. Then the healthy topics are
   * established and installed. A topic that stopped being a target since the refresh began (a
   * withdrawn first-add row, say), or that the refresh did not ask for, is left out first: it is
   * neither judged, installed nor reported.
   * The Java consumer and franz-go keep a missing topic per topic too.
   *
   * A status is reported only when it changes: once when a topic becomes unavailable, once when a
   * refresh answers it again. The state is bounded by the targets; `forgetTopic` drops it. An
   * isolated topic is asked for again within a second (see `refreshMetadataIfNecessary`), so a
   * recreation is seen against its kept id and reset as any recreation is.
   * @param {object[]} answered the answer's topics, topic and partition errors retained
   * @param {TargetEstablishment} establishment captured when the refresh began
   * @param {{ allowLeaderless?: boolean }} options lets a partition of any topic without a leader
   *   through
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
    checkPartitions(healthy, { allowLeaderless: true })
    if (!allowLeaderless) checkPartitions(healthy.filter(({ topic }) => !isEstablished(topic)))
    establish(healthy.map(({ topic }) => topic))
    this.isolatedRecheckAt = performance.now() + Math.min(this.metadataMaxAge, ISOLATED_RECHECK_MS)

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
    const now = performance.now()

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
    const now = performance.now()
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
   * @param {number} [options.apiKey] readies only the connection this API's requests use (see
   *   `Broker#connect`), so a broker used only for fetching opens no other socket
   * @returns {Promise<Broker>}
   * @throws {Error} the lifecycle's close error
   */
  async findBroker({ nodeId, fence, preDialGuard, preDialCancel, apiKey, discovering }) {
    fence?.check()
    checked(null)
    const broker = this.brokers[nodeId]

    if (!broker) {
      throw new KafkaJSBrokerNotFound(`Broker ${nodeId} not found in the cached metadata`)
    }

    const connectOptions =
      fence || preDialGuard || preDialCancel || apiKey !== undefined
        ? {
            ...(fence ? { fence } : null),
            ...(preDialGuard ? { preDialGuard } : null),
            ...(preDialCancel ? { preDialCancel } : null),
            ...(apiKey !== undefined ? { apiKey } : null),
            ...(discovering ? { discovering } : null),
          }
        : null
    await this.connectBroker(broker, ...(connectOptions ? [connectOptions] : []))
    fence?.check()
    checked(null)
    return broker
  }

  /**
   * Tries brokers in `discoveryOrder`, skipping connection failures as well as callback failures.
   * Other lookup failures propagate immediately. If no callback succeeds, the last connection
   * failure is thrown if any broker failed to connect; otherwise returns null.
   * @public
   * @param {(params: { nodeId: string, broker: Broker }) => Promise<T>} callback
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, no further broker is tried
   * @param {(() => Error|null)|null} [options.guard] optional authority check evaluated before
   *   each peer acquisition, before arming a peer dial, and before invoking `callback`; throws its
   *   refusal without starting further peer connections
   * @param {((fn: (error: Error) => void) => () => void)|null} [options.preDialCancel] optional
   *   unarmed pre-dial cancellation registrar forwarded to peer acquisition
   * @returns {Promise<T|null>}
   * @throws {Error} a lookup failure, the last connection failure, a guard refusal, or the
   *   lifecycle's close error
   * @template T
   */
  async withBroker(callback, { fence, guard, preDialCancel } = {}) {
    throwIfRefused(guard)
    const brokers = this.discoveryOrder()
    if (brokers.length === 0) {
      throw new KafkaJSBrokerNotFound('No brokers in the broker pool')
    }

    const brokerPreDial =
      guard || preDialCancel
        ? {
            ...(guard ? { preDialGuard: guard } : null),
            ...(preDialCancel ? { preDialCancel } : null),
          }
        : null

    let connectionError = null
    for (const nodeId of brokers) {
      throwIfRefused(guard)
      let broker
      try {
        broker = await this.findBroker({ nodeId, fence, ...brokerPreDial })
      } catch (e) {
        fence?.check()
        checked(null)
        throwIfRefused(guard)
        if (!isConnectionFailure(e)) throw e
        connectionError = e
        continue
      }
      throwIfRefused(guard)
      try {
        return await callback({ nodeId, broker })
      } catch (e) {
        fence?.check()
        checked(null)
        throwIfRefused(guard)
      }
    }

    if (connectionError) throw connectionError
    return null
  }

  /**
   * An ordinary broker that answers and whose request connection is up, else the broker discovery
   * connects (`connectDiscovery`), under the retry policy; discovery owns the
   * all-brokers-unavailable rebootstrap.
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, no broker is tried, no socket opens, and a rebootstrap it started installs no pool
   * @param {() => Error|null} [options.guard] caller refusal
   * @param {object} [options.retryScope] private call scope that owns the dial's cancellation
   * @param {Function} [options.preDialGuard] extra refusal checked before each dial
   * @param {Function} [options.preDialCancel] dial cancellation hook
   * @returns {Promise<Broker>}
   * @throws {Error} the lifecycle's close error, the caller's refusal or the failure the last
   *   attempt reported (see `connectOrdinary`)
   */
  async findConnectedBroker({ fence, guard, retryScope, preDialGuard, preDialCancel } = {}) {
    fence?.check()
    checked(null)
    throwIfRefused(guard)
    const brokerPreDial =
      preDialGuard || preDialCancel
        ? {
            ...(preDialGuard ? { preDialGuard } : null),
            ...(preDialCancel ? { preDialCancel } : null),
          }
        : null
    const connectedBrokerId = shuffle(keys(this.brokers)).find(
      (nodeId) =>
        this.brokers[nodeId].isConnected(METADATA_CONNECTION) &&
        !this.isSilent(this.brokers[nodeId])
    )
    if (connectedBrokerId) {
      return await this.findBroker({ nodeId: connectedBrokerId, fence, ...brokerPreDial })
    }

    const broker = await this.connectDiscovery({
      ...(fence ? { fence } : null),
      ...(guard ? { guard } : null),
      ...(retryScope ? { retryScope } : null),
      ...brokerPreDial,
    })
    fence?.check()
    checked(null)
    throwIfRefused(guard)
    return broker
  }

  /**
   * @private
   * @param {Broker} broker
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] see `findBroker`
   * @param {number} [options.apiKey] see `findBroker`
   * @param {boolean} [options.discovering] a discovery pass asks, which has other brokers to try: a
   *   setup that lost its connection, a request timeout included, is not tried again here, and the
   *   broker's other connections stay open. The failed connection has closed itself.
   * @returns {Promise<void>}
   */
  async connectBroker(broker, options = {}) {
    const { fence, preDialGuard, preDialCancel, apiKey, discovering = false } = options
    if (broker.isConnected(apiKey === undefined ? undefined : { apiKey })) {
      return
    }

    const connectOptions =
      fence || preDialGuard || preDialCancel || apiKey !== undefined
        ? {
            ...(fence ? { guard: fence.guard } : null),
            ...(preDialGuard ? { preDialGuard } : null),
            ...(preDialCancel ? { preDialCancel } : null),
            ...(apiKey !== undefined ? { apiKey } : null),
          }
        : null

    const connect = async (bail, retryCount, retryTime) => {
      try {
        fence?.check()
        checked(null)
        const preDialRefusal = evaluateGuard(preDialGuard)
        if (preDialRefusal) return bail(preDialRefusal)
        await broker.connect(...(connectOptions ? [connectOptions] : []))
        fence?.check()
        checked(null)
      } catch (caught) {
        fence?.check()
        checked(null)
        const preDialRefusal = evaluateGuard(preDialGuard)
        if (preDialRefusal) return bail(preDialRefusal)
        const e = isNativeError(caught)
          ? caught
          : new KafkaJSNonRetriableError(describeThrown(caught), { cause: caught })
        if ((isConnectionFailure(e) && !discovering) || isIllegalSaslState(e)) {
          try {
            await broker.disconnect()
          } catch (closeError) {
            // The setup failure stays the outcome; a failed close must not replace it.
            this.logger.debug('Dropping a failed broker connection failed', {
              nodeId: broker.nodeId,
              error: describeThrown(closeError),
            })
          }
        }

        // To avoid reconnecting to an unavailable host, we bail on connection errors
        // and refresh metadata on a higher level before reconnecting
        if (isConnectionFailure(e) || (discovering && isConnectionLoss(e))) {
          return bail(e)
        }

        if (isIllegalSaslState(e)) {
          // Rebuild the connection pool since it can't recover from illegal SASL state.
          // replaceConnectionPool also drops the slot tables, so each socket of the replacement
          // pool negotiates on itself (KIP-35 rule 7) rather than reusing the old pool's tables.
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
          throw illegalSaslStateFailure(e)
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

    return this.retryFor(fence)(connect)
  }

  /**
   * Gate for trigger (c) (KIP-899's "all brokers unavailable"), asked once every broker of a
   * discovery pass was unreachable. True only when the strategy allows it, the pass had brokers to
   * exhaust, a Metadata success since the last rebootstrap armed it, and the pass is still current:
   * no rebootstrap and no published Metadata image since it began, and no connected broker now,
   * at the end of the pass. A pass that outlived a recovery must not tear down the healthy table
   * that recovery built.
   *
   * The arm is a deliberate difference from the Java client, which rebootstraps whenever no broker
   * is available or connecting: here a cluster that stays unreachable costs one rebootstrap per
   * Metadata success, never one per retry, and trigger (a) covers a cluster that never answers.
   * @private
   * @param {object} pass captured when the pass began
   * @param {string[]} pass.nodeIds the broker ids it tried
   * @param {number} pass.recoveries `this.recoveries` then
   * @param {number} pass.publications `this.metadataPublications` then
   * @returns {boolean}
   */
  shouldRebootstrapOnAllBrokersUnavailable({ nodeIds, recoveries, publications }) {
    return (
      this.metadataRecoveryStrategy === 'rebootstrap' &&
      nodeIds.length > 0 &&
      this.rebootstrapArmed &&
      this.recoveries === recoveries &&
      this.metadataPublications === publications &&
      this.connectedBroker() === null &&
      !values(this.brokers).some((broker) => broker.isConnected())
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
