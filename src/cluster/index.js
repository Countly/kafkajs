const Broker = require('../broker')
const { checked, waitOf, shareMetadata, retrierOf, sharedSetup } = require('../admin/deadline')
const describeThrown = require('../network/describeThrown')
const BrokerPool = require('./brokerPool')
const CoordinatorRegistry = require('./coordinatorRegistry')
const CoordinatorBroker = require('./coordinatorBrokerFacade')
const MetadataCache = require('./metadataCache')
const { joinDeadlineError, isFatalTopicError } = require('../consumer/rebalanceErrorContract')
const { CLUSTER_TOPIC_RECREATED } = require('./instrumentationEvents')
const Lock = require('../utils/lock')
const {
  isConnectionFailure,
  isConnectionLoss,
  isRetriableSetupFailure,
} = require('../network/connectionFailure')
const createRetry = require('../retry')
const CancellableDelays = require('../retry/cancellableDelays')
const connectionPoolBuilder = require('./connectionPoolBuilder')
const BootstrapResolution = require('./bootstrapResolution')
const GroupRegistry = require('./groupRegistry')
const { EARLIEST_OFFSET, LATEST_OFFSET } = require('../constants')
const {
  KafkaJSError,
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSRequestTimeoutError,
  KafkaJSMetadataNotLoaded,
  KafkaJSTopicMetadataNotLoaded,
  KafkaJSServerDoesNotSupportApiKey,
  KafkaJSNonRetriableError,
  spentLookup,
} = require('../errors')
const LookupFailures = require('./lookupFailures')
const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const apiKeys = require('../protocol/requests/apiKeys')
const { requests } = require('../protocol/requests')
const { staleLeaderEpoch, createErrorFromCode } = require('../protocol/error')

const dictionary = require('../utils/dictionary')

const { keys } = Object

/** @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java */
const LEADER_NOT_AVAILABLE = 5
/** Least ms between two failed background refreshes, see `serveFromCache`. */
const MIN_BACKGROUND_BACKOFF_MS = 10

/**
 * Appends one response topic's partitions to the accumulator in place, so merging B broker
 * responses over T topics stays linear instead of copying the accumulator per topic.
 * @param {object} obj the accumulator, a dictionary of topic to partitions
 * @param {{ topic: string, partitions: object[] }} response one topic of one broker's response
 * @returns {object} the accumulator
 */
const mergeTopics = (obj, { topic, partitions }) => {
  const merged = obj[topic]
  if (merged) {
    for (const partition of partitions) merged.push(partition)
  } else {
    obj[topic] = [...partitions]
  }
  return obj
}

/**
 * Metadata error codes that describe ONE topic rather than the request: the response carries them
 * per topic, and the client's `parse` throws on the first one it meets, taking the whole batch
 * with it.
 * @see clients/src/main/java/org/apache/kafka/common/protocol/Errors.java
 */
const PER_TOPIC_METADATA_ERRORS = [
  'UNKNOWN_TOPIC_ID',
  'TOPIC_AUTHORIZATION_FAILED',
  'UNKNOWN_TOPIC_OR_PARTITION',
]

/**
 * @param {Error} e
 * @returns {boolean} whether the failure is about one topic in the request, not the request
 */
const isPerTopicError = (e) => PER_TOPIC_METADATA_ERRORS.includes(e.type)

/**
 * @param {Error} e
 * @param {boolean} surface whether the caller asked for fatal topic errors
 * @returns {boolean}
 */
const surfaced = (e, surface) => surface && isFatalTopicError(e)

/** A broker was asked by id and its answer reached the metadata cache. */
const RESOLVED = 'resolved'
/** The negotiated Metadata version cannot carry a topic id, so the ids need another route. */
const TOO_OLD = 'too-old'
/** The broker was asked, but nothing usable came back. */
const FAILED = 'failed'

/**
 * A producer lifecycle as the trailing argument of a call, or no argument at all: an unfenced
 * call keeps the shape it always had.
 * @param {import('../producer/generation')} [fence]
 * @returns {[{ fence: import('../producer/generation') }]|[]}
 */
const fenceArgs = (fence) => (fence ? [{ fence }] : [])

/** @type {WeakMap<object[], Map<number, object>>} see `partitionsById` */
const partitionIndexes = new WeakMap()

/**
 * A topic's partitions by id; of two with one id, the first wins, as a search would find it.
 * Cached per `partitionMetadata` array: an answer installs new arrays, and what is written onto an
 * installed partition in place (a leader hint, a kept leader) is read through the indexed object,
 * so a new array is the one invalidation point. Held weakly by that array.
 * @param {object[]} partitionMetadata
 * @returns {Map<number, object>}
 */
const partitionsById = (partitionMetadata) => {
  let byId = partitionIndexes.get(partitionMetadata)
  if (!byId) {
    byId = new Map()
    for (const partition of partitionMetadata) {
      const { partitionId } = partition
      if (!byId.has(partitionId)) byId.set(partitionId, partition)
    }
    partitionIndexes.set(partitionMetadata, byId)
  }
  return byId
}

/**
 * A refresh's context as the trailing argument of a broker-pool call, or no argument at all: only
 * the fields the caller set are forwarded, so an ordinary call keeps the shape it always had.
 * @param {object} [context] fence, metadataScope, isCurrent, allowAutoTopicCreation, onMetadata
 * @returns {[object]|[]}
 */
const refreshArgs = (context = {}) => {
  const set = Object.fromEntries(Object.entries(context).filter(([, value]) => value !== undefined))
  return Object.keys(set).length ? [set] : []
}

const PRIVATE = {
  CONNECT: Symbol('private:Cluster:connect'),
  REFRESH_METADATA: Symbol('private:Cluster:refreshMetadata'),
  REFRESH_METADATA_IF_NECESSARY: Symbol('private:Cluster:refreshMetadataIfNecessary'),
  FIND_CONTROLLER_BROKER: Symbol('private:Cluster:findControllerBroker'),
}

module.exports = class Cluster {
  /**
   * Owns broker discovery and routing, with producer-only pins protecting live topic work.
   * @param {Object} options
   * @param {Array<string>} options.brokers example: ['127.0.0.1:9092', '127.0.0.1:9094']
   * @param {Object} options.ssl
   * @param {Object} options.sasl
   * @param {string} options.clientId
   * @param {number} options.connectionTimeout - in milliseconds
   * @param {number} options.authenticationTimeout - in milliseconds
   * @param {number} [options.connectionsMaxIdle] Idle milliseconds carried unchanged to each socket
   * @param {number} options.reauthenticationThreshold - in milliseconds
   * @param {number} [options.requestTimeout=30000] - in milliseconds
   * @param {boolean} [options.enforceRequestTimeout]
   * @param {number} options.metadataMaxAge - in milliseconds
   * @param {number} [options.metadataMaxIdle] producer-only idle expiry; undefined disables tracking
   * @param {boolean} options.allowAutoTopicCreation
   * @param {number|null} options.maxInFlightRequests
   * @param {number} options.isolationLevel
   * @param {import("../../types").RetryOptions} options.retry
   * @param {import("../../types").Logger} options.logger
   * @param {import("../../types").ISocketFactory} options.socketFactory
   * @param {object|null} [options.telemetryMetrics=null] private numeric collector of the returned
   *   client, handed to its normal sockets and node slots; the dedicated telemetry socket never
   *   receives it
   * @param {Map} [options.offsets]
   * @param {Map} [options.operations] the per-group store of offset operations the `Kafka`
   *   instance shares between its clusters; kept as `operationsByGroup`, the way `offsets` is kept
   *   as `committedOffsetsByGroup`.
   * @param {number} [options.maxResponseSize] the response-size limit handed to every connection
   *   pool unchanged.
   * @param {'rebootstrap'|'none'} [options.metadataRecoveryStrategy] forwarded to `BrokerPool`
   *   unchanged; `Cluster` stores neither this nor the trigger window.
   * @param {boolean} [options.metadataClusterCheck] forwarded to `BrokerPool` unchanged.
   * @param {number} [options.metadataRecoveryRebootstrapTriggerMs] forwarded to `BrokerPool`
   *   unchanged.
   * @param {number} [options.bootstrapResolveTimeout=0] milliseconds `connect()` waits for a
   *   bootstrap hostname to resolve in DNS before dialing; 0 skips the check. The gate belongs to
   *   this cluster, so each client has its own; `disconnect()` cancels a pending wait.
   * @param {import("../instrumentation/emitter")} [options.instrumentationEmitter=null] stored on
   *   the instance (`this.instrumentationEmitter`) and shared with the `MetadataCache` and the
   *   `BrokerPool`, so a topic recreation seen by either surfaces on the same emitter the client
   *   already wraps for its public `on()`.
   * @param {(status: import('./brokerPool').TopicMetadataStatus) => void} [options.onTopicMetadataStatus]
   *   given by a consumer for the cluster it owns: a refresh of the targets then isolates an
   *   established target the broker answers `UNKNOWN_TOPIC_OR_PARTITION`, instead of failing for
   *   every topic, and reports each change of that topic's status here (see
   *   `BrokerPool#isolateUnknownTopics`). Producer and admin clusters do not pass it.
   */
  constructor({
    logger: rootLogger,
    telemetryMetrics = null,
    socketFactory,
    brokers,
    ssl,
    sasl,
    clientId,
    connectionTimeout,
    connectionTimeoutMax,
    reconnectBackoff,
    reconnectBackoffMax,
    setupPolicy,
    authenticationTimeout,
    connectionsMaxIdle,
    reauthenticationThreshold,
    requestTimeout = 30000,
    enforceRequestTimeout,
    metadataMaxAge,
    metadataMaxIdle,
    retry,
    allowAutoTopicCreation,
    maxInFlightRequests,
    isolationLevel,
    instrumentationEmitter = null,
    offsets = new Map(),
    operations = new Map(),
    maxResponseSize,
    metadataRecoveryStrategy,
    metadataClusterCheck,
    metadataRecoveryRebootstrapTriggerMs,
    bootstrapResolveTimeout = 0,
    onTopicMetadataStatus,
  }) {
    this.rootLogger = rootLogger
    this.logger = rootLogger.namespace('Cluster')
    this.retryOptions = { ...retry }
    this.retrier = (action, scope) => retrierOf(this.retryOptions)(action, scope)
    /**
     * The request timeout when the connections do not enforce it (`enforceRequestTimeout: false`),
     * else null: a stopping consumer bounds its own wait for a coordinator answer by it.
     * @type {number|null}
     */
    this.unenforcedRequestTimeout = enforceRequestTimeout === false ? requestTimeout : null
    this.connectionPoolBuilder = connectionPoolBuilder({
      telemetryMetrics,
      logger: rootLogger,
      instrumentationEmitter,
      socketFactory,
      brokers,
      ssl,
      sasl,
      clientId,
      connectionTimeout,
      connectionTimeoutMax,
      reconnectBackoff,
      reconnectBackoffMax,
      setupPolicy,
      authenticationTimeout,
      connectionsMaxIdle,
      requestTimeout,
      drainTimeout: requestTimeout,
      enforceRequestTimeout,
      maxInFlightRequests,
      maxResponseSize,
      reauthenticationThreshold,
    })

    this.bootstrapResolution = new BootstrapResolution({
      timeout: bootstrapResolveTimeout,
      resolveHosts: () => this.connectionPoolBuilder.bootstrapHosts(),
      retry,
    })

    this.targetTopics = new Set()
    /**
     * See `serveFromCache`; `retryAt` is on the `performance.now()` clock.
     * @type {?{ fence: object, running: boolean, retryAt: number, backoff: number }}
     */
    this.backgroundRefresh = null
    this.metadataMaxIdle = metadataMaxIdle
    this.targetTopicState = metadataMaxIdle === undefined ? null : new Map()
    this.topicPins = metadataMaxIdle === undefined ? null : new Map()
    this.nextTopicIncarnation = 0
    /** @type {Set<string>|null} the targets the `addMultipleTargetTopics` call in progress adds */
    this.addingTopics = null
    /** @type {Set<string>} the targets a metadata answer accepted since they were declared */
    this.establishedTopics = new Set()
    /** @type {Set<string>} assigned targets `registerAssignedTopics` added that no answer accepted */
    this.firstAddTopics = new Set()
    /** Counts the removals of targets, so an answer to an earlier declaration establishes nothing. */
    this.targetRevision = 0
    /**
     * Counts the additions of targets: a refresh never joins one that began before a target was
     * added, since that one's request cannot name it.
     */
    this.targetAdditions = 0
    this.mutatingTargetTopics = new Lock({
      description: `updating target topics`,
      timeout: requestTimeout,
    })
    this.isolationLevel = isolationLevel
    // Exposed so callers (e.g. Admin#fetchTopicMetadata) can decide whether an
    // UNKNOWN_TOPIC_OR_PARTITION response is a still-propagating auto-created topic worth
    // retrying, rather than a real "no such topic".
    this.allowAutoTopicCreation = allowAutoTopicCreation
    this.instrumentationEmitter = instrumentationEmitter
    this.metadataCache = new MetadataCache({
      logger: rootLogger,
      instrumentationEmitter,
      isWanted: (topic) => this.targetTopics.has(topic),
    })
    this.brokerPool = new BrokerPool({
      telemetryMetrics,
      connectionPoolBuilder: this.connectionPoolBuilder,
      bootstrapResolution: bootstrapResolveTimeout > 0 ? this.bootstrapResolution : null,
      logger: this.rootLogger,
      metadataCache: this.metadataCache,
      captureTopics:
        this.targetTopicState === null ? undefined : (topics) => this.captureTopics(topics),
      dropTopic:
        this.targetTopicState === null ? undefined : (topic) => this.dropTargetTopic(topic),
      isNewTarget:
        this.targetTopicState === null ? undefined : (topic) => !!this.addingTopics?.has(topic),
      onTopicMetadataStatus,
      captureEstablishment: () => this.captureEstablishment(),
      instrumentationEmitter,
      retry,
      allowAutoTopicCreation,
      authenticationTimeout,
      metadataMaxAge,
      metadataRecoveryStrategy,
      metadataClusterCheck,
      metadataRecoveryRebootstrapTriggerMs,
      drainTimeout: requestTimeout,
      requestTimeout,
      onRebootstrap: () => this.coordinatorRegistry?.reset(),
    })
    this.coordinatorRegistry = new CoordinatorRegistry({
      cluster: this,
      logger: this.rootLogger,
      ssl,
      sasl,
      drainTimeout: requestTimeout,
    })
    this.committedOffsetsByGroup = offsets
    this.operationsByGroup = operations
    this.groupRegistry = GroupRegistry.forStores(offsets, operations)
    this.groupEntries = new Map()
    this.groupScopes = new Map()

    // A producer lifecycle's call shares nothing with another lifecycle's: each is scoped by its fence.
    const fenceOf = ({ fence } = {}) => fence
    // Nor does a call join one started before the pool's last disconnect, which installs nothing.
    const disconnectsOf = () => this.brokerPool.disconnects
    // A refresh asks for the targets as its work starts, so it never covers one added later.
    const coverageOf = () => `${this.brokerPool.recoveries}/${this.targetAdditions}`

    this[PRIVATE.CONNECT] = shareMetadata(
      async ({ fence } = {}) => {
        return await this.brokerPool.connect(...fenceArgs(fence))
      },
      fenceOf,
      disconnectsOf
    )

    // A refresh joins only calls of its own scope: a producer's fence, else the consumer's
    // subscription key (it moves with the generation and the declaration revision), else the
    // registration generation, so nothing joins a refresh begun before a mode change.
    const shareScopeOf = ({ fence, metadataScope } = {}) =>
      fence ??
      (metadataScope ?? this.brokerPool.consumerMetadataScope)?.shareKey() ??
      this.brokerPool.consumerMetadataGeneration ??
      0

    this[PRIVATE.REFRESH_METADATA] = shareMetadata(
      async ({ fence, ...scope } = {}) => {
        fence?.check()
        checked(null)
        this.pruneTargetTopics()
        if (this.targetTopicState !== null && this.targetTopics.size === 0) return
        return await this.brokerPool.refreshMetadata(
          Array.from(this.targetTopics),
          ...refreshArgs({ fence, ...scope })
        )
      },
      shareScopeOf,
      disconnectsOf,
      coverageOf
    )

    this[PRIVATE.REFRESH_METADATA_IF_NECESSARY] = shareMetadata(
      async ({ fence, ...scope } = {}) => {
        fence?.check()
        checked(null)
        this.pruneTargetTopics()
        if (this.targetTopicState !== null && this.targetTopics.size === 0) return
        return await this.brokerPool.refreshMetadataIfNecessary(
          Array.from(this.targetTopics),
          ...refreshArgs({ fence, ...scope })
        )
      },
      shareScopeOf,
      disconnectsOf,
      coverageOf
    )

    this[PRIVATE.FIND_CONTROLLER_BROKER] = shareMetadata(async () => {
      const { metadata } = this.brokerPool

      if (!metadata || metadata.controllerId == null) {
        throw new KafkaJSMetadataNotLoaded('Topic metadata not loaded')
      }

      const broker = await this.findBroker({ nodeId: metadata.controllerId })

      if (!broker) {
        throw new KafkaJSBrokerNotFound(
          `Controller broker with id ${metadata.controllerId} not found in the cached metadata`
        )
      }

      return broker
    })
  }

  isConnected() {
    return this.brokerPool.hasConnectedBrokers()
  }

  /**
   * The retrier of work that belongs to one producer lifecycle: it stops at once, with the
   * lifecycle's close error, when the lifecycle closes. Counts and delays are the cluster's own.
   * @public
   * @param {import('../producer/generation')} [fence] the captured producer lifecycle
   * @returns {import('../retry').Retrier} the cluster's own retrier when there is no lifecycle
   */
  retryFor(fence) {
    return fence ? createRetry({ ...this.retryOptions, fence }) : this.retrier
  }

  /**
   * Creates one private adapter per returned client, with isolated failure and supplier state.
   * Notifications and transport work leave any calling admin/discovery scope; explicit guards remain.
   * @param {{now:Function}} clock monotonic millisecond clock shared with its owner
   * @returns {object} candidates/open adapter; foreground discovery and maps are untouched
   * @throws {Error} only from awaited private open; foreground callers do not await it
   */
  createTelemetryTransport(clock) {
    const builder = this.connectionPoolBuilder
    const source = this.brokerPool
    let active = null
    let retiring = Promise.resolve()
    const supplier = {
      pending: null,
      /**
       * Holds the client shell until the underlying authentication truly settles, even after cancellation.
       * @param {Function} authenticate lazy whole-mechanism invocation, including built-in suppliers
       * @param {Function} guard fixed invocation authority, never a replacement request
       * @returns {Promise<void>} underlying completion, not the local cancellation race
       * @throws {Error} occupied shell, revoked authority or original authentication error
       */
      async run(authenticate, guard) {
        if (this.pending)
          throw new KafkaJSConnectionError('Telemetry authentication remains pending')
        const pending = Promise.resolve().then(() => {
          const refusal = guard()
          if (refusal) throw refusal
          return authenticate()
        })
        this.pending = pending
        try {
          await pending
        } finally {
          if (this.pending === pending) this.pending = null
        }
      },
    }
    return {
      /**
       * @returns {ReadonlyArray<object>} ready endpoint hints read from memory, with no request on
       *   any application connection; see `BrokerPool#telemetryCandidates`
       */
      candidates: () => source.telemetryCandidates(),
      /**
       * @param {object} candidate an advertisement `candidates` returned
       * @returns {boolean} whether Metadata still advertises it; see `BrokerPool#telemetryAdvertised`
       */
      isAdvertised: (candidate) => source.telemetryAdvertised(candidate),
      /** @param {Function|null} listener private owner callback @returns {void} outside the calling scope */
      onCandidatesChanged: (listener) => {
        source.telemetryAdvertisementListener = listener ? () => sharedSetup(listener) : null
      },
      /**
       * Retires the previous socket before opening index zero and renegotiating on that socket.
       * @param {object} candidate known immutable endpoint
       * @param {{guard:Function,deadline:number,onAllocated:Function}} options captured authority
       * @returns {Promise<object>} isolated Get/Push/retire handle after actual ApiVersions
       * @throws {Error} stale authority, setup/auth failure or missing paired APIs
       */
      open: (candidate, { guard, deadline, onAllocated }) =>
        sharedSetup(async () => {
          const entryRefusal = guard()
          if (entryRefusal) throw entryRefusal
          if (supplier.pending)
            throw new KafkaJSConnectionError('Telemetry authentication remains pending')
          if (active) await active.retire({ drainTimeout: 0 })
          await retiring
          const refusal = guard()
          if (refusal) throw refusal
          const sasl = builder.telemetrySasl()
          const pool = builder.buildTelemetry(candidate, {
            guard,
            remaining: () => deadline - clock.now(),
            sasl,
            authenticationOwner: supplier,
          })
          const broker = new Broker({
            connectionPool: pool,
            logger: pool.pool[0].logger,
            authenticationTimeout: pool.authenticationTimeout,
            nodeId: candidate.nodeId,
          })
          let retired = false
          const handle = {
            /** @returns {boolean} live dedicated index zero, no socket acquisition */
            isConnected: () => !retired && broker.isConnected(),
            /** @param {object} payload UUID @param {object} options authority @returns {Promise<object>} response */
            get: (payload, options) =>
              sharedSetup(() => broker.getTelemetrySubscriptions(payload, options)),
            /** @param {object} payload Metrics @param {object} options authority @returns {Promise<object>} response */
            push: (payload, options) => sharedSetup(() => broker.pushTelemetry(payload, options)),
            /** @param {object} options inherited forced drain @returns {Promise<void>} captured cleanup only */
            retire: (options = { drainTimeout: 0 }) =>
              sharedSetup(() => {
                if (retired) return retiring
                retired = true
                pool.retire()
                const done = pool.destroy(options)
                retiring = done.catch(() => {})
                if (active === handle) active = null
                return retiring
              }),
          }
          active = handle
          onAllocated(handle)
          try {
            await broker.connect({ guard })
            const refusal = guard()
            if (refusal) throw refusal
            const paired = [71, 72].every((key) => {
              const range = broker.versionsFor(key)?.[key]
              return range?.minVersion <= 0 && range?.maxVersion >= 0
            })
            if (!paired)
              throw Object.assign(new KafkaJSConnectionError('Telemetry APIs unavailable'), {
                code: 35,
              })
            return handle
          } catch (error) {
            await handle.retire({ drainTimeout: 0 })
            throw error
          }
        }),
    }
  }

  /**
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: its
   *   close ends the retries and opens no socket afterwards
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async connect({ fence } = {}) {
    await this[PRIVATE.CONNECT]({ fence })
  }

  /**
   * @public
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms each connection waits for its requests, 0 closing
   *   at once; the pools' own bound when omitted, which keeps a reusable client's close as it was
   * @returns {Promise<void>}
   */
  async disconnect(options) {
    this.cancelPendingBootstrapResolution()
    try {
      const args = options ? [options] : []
      // Revoke coordinator lifecycle and slots synchronously before ordinary drain callbacks can run.
      const coordinatorDisconnect = this.coordinatorRegistry?.disconnect(...args)
      const ordinaryDisconnect = this.brokerPool.disconnect(...args)
      const results = await Promise.allSettled([ordinaryDisconnect, coordinatorDisconnect])
      const failure = results.find(({ status }) => status === 'rejected')
      if (failure) throw failure.reason
    } finally {
      for (const groupId of this.groupEntries.keys()) this.groupRegistry.release(groupId, this)
      this.groupEntries.clear()
    }
  }

  /**
   * Cancels bootstrap readiness before a client drains calls waiting for it. Transport draining
   * remains the disconnect caller's responsibility; an open or terminal gate is unchanged.
   * @returns {void}
   * @throws Never.
   */
  cancelPendingBootstrapResolution() {
    this.bootstrapResolution.cancel(
      new KafkaJSConnectionError('Disconnected while waiting for bootstrap DNS resolution')
    )
  }

  /**
   * Forwards a failed broker's private provenance unchanged. A sourced stale failure never
   * falls back to address matching; the pool controller owns the current-generation fence.
   * @public
   * @param {object} destination failed endpoint and optional private source
   * @param {string} destination.host endpoint host
   * @param {number} destination.port endpoint port
   * @param {{broker: object, generation: number}} [destination.source] captured failure source
   * @returns {void}
   */
  removeBroker({ host, port, source }) {
    this.brokerPool.removeBroker({ host, port, source })
  }

  /**
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, the retries stop, no socket opens and a late response publishes nothing
   * @param {() => Error|null} [options.guard] a guarded refresh does not share an unguarded promise
   * @param {object} [options.metadataScope] the subscription that issues scope and sequence tickets;
   *   a registered default applies when omitted
   * @param {() => boolean} [options.isCurrent] additional membership, target or lifecycle guard
   * @param {boolean} [options.allowAutoTopicCreation] per-call creation override
   * @param {boolean} [options.allowLeaderless] see `BrokerPool#refreshMetadata`
   * @param {(metadata: object) => void} [options.onMetadata] synchronous accepted-snapshot observer
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   * @throws {Error} original refresh failure or captured scope refusal
   */
  async refreshMetadata({ fence, guard, ...scope } = {}) {
    if (guard) {
      return this.brokerPool.refreshMetadata(Array.from(this.targetTopics), {
        fence,
        guard,
        ...scope,
      })
    }
    await this[PRIVATE.REFRESH_METADATA]({ fence, ...scope })
  }

  /**
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] see `refreshMetadata`
   * @param {object} [options.metadataScope] see `refreshMetadata`
   * @param {() => boolean} [options.isCurrent] see `refreshMetadata`
   * @param {boolean} [options.allowAutoTopicCreation] see `refreshMetadata`
   * @param {(metadata: object) => void} [options.onMetadata] see `refreshMetadata`
   * @param {boolean} [options.background] producer sends only: when every target is in the cached
   *   metadata, return at once, and when that metadata is only past `metadataMaxAge`, refresh it in
   *   the background, as the Java producer's `waitOnMetadata` does; see `serveFromCache`
   * @returns {Promise<void>}
   * @throws {Error} the lifecycle's close error
   */
  async refreshMetadataIfNecessary({ fence, background = false, ...scope } = {}) {
    if (background && this.serveFromCache(fence)) return
    await this[PRIVATE.REFRESH_METADATA_IF_NECESSARY]({ fence, ...scope })
  }

  /**
   * Serves a call from the cached metadata when it names every target: at once when it is fresh,
   * and when it is only aged, after starting the shared conditional refresh without waiting for
   * it. At most one is started per lifecycle at a time; a call while it runs starts nothing and
   * waits for nothing. Its failure is logged at debug level and delays the next start by a
   * backoff: `initialRetryTime`, doubling on each failure up to ten times `initialRetryTime` (the
   * ratio of the Java client's `retry.backoff.ms` to `retry.backoff.max.ms`) or `maxRetryTime` when
   * lower, and never under `MIN_BACKGROUND_BACKOFF_MS` (10 ms), so an `initialRetryTime` of 0 does
   * not ask a failing broker back to back; a success clears it. The backoff runs on the monotonic
   * clock (`performance.now()`), so a wall clock stepped back does not stall it. A refresh fenced
   * by its lifecycle's close, or begun before the pool's last disconnect, installs nothing, as any
   * fenced refresh. The state is one object, replaced when the lifecycle changes, and holds no
   * timer.
   * @private
   * @param {import('../producer/generation')} [fence] the sending lifecycle
   * @returns {boolean} whether the call was served from the cache; false sends it the awaited way
   */
  serveFromCache(fence) {
    fence?.check()
    this.pruneTargetTopics()
    const cached = this.brokerPool.metadataState(Array.from(this.targetTopics))
    if (cached !== 'aged') return cached === 'fresh'
    let state = this.backgroundRefresh
    if (!state || state.fence !== fence) {
      state = this.backgroundRefresh = { fence, running: false, retryAt: 0, backoff: 0 }
    }
    if (state.running || performance.now() < state.retryAt) return true
    state.running = true
    this[PRIVATE.REFRESH_METADATA_IF_NECESSARY]({ fence }).then(
      () => {
        state.running = false
        state.backoff = 0
        state.retryAt = 0
      },
      (error) => {
        const {
          initialRetryTime = createRetry.defaults.initialRetryTime,
          maxRetryTime = createRetry.defaults.maxRetryTime,
        } = this.retryOptions
        const initial = Math.max(initialRetryTime, MIN_BACKGROUND_BACKOFF_MS)
        state.running = false
        state.backoff = Math.max(
          Math.min(state.backoff * 2 || initial, initial * 10, maxRetryTime),
          MIN_BACKGROUND_BACKOFF_MS
        )
        state.retryAt = performance.now() + state.backoff
        try {
          this.logger.debug('Background metadata refresh failed', {
            error: describeThrown(error),
            retryInMs: state.backoff,
          })
        } catch {}
      }
    )
    return true
  }

  /**
   * Fetches metadata for topics identified only by their id, so their names can be resolved.
   *
   * An assignment computed by the group coordinator names topics by uuid, and nothing in this
   * client can fetch from a topic it cannot name. `TopicId` appears in the request schema at v10,
   * but `MetadataRequest.json` says the server never implemented it there: "Versions 10 and 11
   * should not use the topicId field or set topic name to null. Version 12 supports topic Id." So
   * v12 is the floor, and on an older negotiated version this falls back to a full refresh by name
   * and leaves the ids to the caller's own retry.
   *
   * Deliberately NOT routed through `BrokerPool#refreshMetadata`: that method replaces
   * `brokerPool.metadata` with its response, and `findTopicPartitionMetadata` reads that object
   * for every topic - so a two-id refresh would make the client believe the cluster has two
   * topics. The response feeds `MetadataCache#updateTopicsById`, the entry point for a response that
   * routes nowhere, which records the named topics without disturbing the write-through of any
   * other one; the names it resolves are registered as target topics by the caller, and that
   * registration triggers an ordinary complete refresh.
   *
   * Not wrapped in `sharedPromiseTo` either, unlike every other refresh here: those all ask the
   * same question, this one takes an argument, and de-duplicating two different id sets would
   * silently drop one.
   *
   * Best effort by design: it never throws, whatever happened. It is called from the heartbeat
   * path, where a throw would take the membership down over a metadata hiccup the next tick
   * retries anyway. Two consequences of "best effort" worth stating: a *response* failure is not
   * retried against a second broker (the callback returns rather than throws, so `withBroker`'s
   * fan-out never runs), and `unresolved` says only that the cache still cannot name the id - not
   * whether the cluster refused it or the client never managed to ask.
   *
   * While the ordinary broker table is empty (before the first image, after a disconnect or a
   * rebootstrap) the request goes to the bootstrap broker, as by-name discovery does; coordinator
   * connections never fill that table. With `isCurrent`, every broker dial and its retries end as
   * soon as it turns false, so a lookup outlived by its caller opens no socket afterwards.
   *
   * @see https://kafka.apache.org/43/design/protocol
   * @see clients/src/main/resources/common/message/MetadataRequest.json
   * @public
   * @param {string[]} topicIds canonical uuid strings
   * @param {{ isCurrent?: () => boolean, surface?: boolean }} [options] `isCurrent` is checked
   *   before requests and cache installs; guarded old-version discovery reads names without
   *   installing global routing metadata. `surface` makes code 17 or 29 for an id throw, for a
   *   consumer resolving its own current target
   * @returns {Promise<{ resolved: string[], unresolved: string[] }>} the requested ids, split by
   *   whether the cache can name them now. Duplicates and nulls are dropped from both lists.
   * @throws {Error} only with `surface`: an id answered 17 or 29
   */
  async refreshMetadataForTopicIds(topicIds, { isCurrent = () => true, surface = false } = {}) {
    const ids = [...new Set(topicIds)].filter((topicId) => topicId != null)

    if (!isCurrent() || ids.length === 0) {
      return { resolved: [], unresolved: [] }
    }

    const guarded = arguments[1]?.isCurrent !== undefined
    const dial = guarded
      ? {
          guard: () =>
            isCurrent()
              ? null
              : new KafkaJSNonRetriableError('Topic-id lookup is no longer current'),
        }
      : {}
    let outcome = null
    let fatal = null

    try {
      const resolve = async ({ broker }) => {
        if (!isCurrent()) return FAILED
        const version = broker.negotiatedVersion(apiKeys.Metadata, requests.Metadata)

        if (version == null || version < 12) {
          if (!guarded) return TOO_OLD
          const response = await broker.metadata()
          if (!isCurrent()) return FAILED
          this.metadataCache.updateTopicsById(response)
          return RESOLVED
        }

        try {
          return await this.fetchMetadataByTopicIds(broker, ids, { isCurrent, surface })
        } catch (e) {
          // `withBroker` would try the next broker and drop the error: the answer is the verdict.
          if (!surfaced(e, surface)) throw e
          fatal = e
          return FAILED
        }
      }
      outcome =
        this.brokerPool.getNodeIds().length > 0
          ? await this.brokerPool.withBroker(resolve, dial)
          : await resolve({ broker: await this.findConnectedBroker(dial) })

      if (outcome === TOO_OLD && isCurrent()) {
        this.logger.debug('Cannot request metadata by topic id; refreshing by name instead', {
          topicIds: ids,
        })
        await this.refreshMetadata()
      }
    } catch (e) {
      // No reachable bootstrap broker, or `refreshMetadata` rejecting for any transport reason:
      // both are reachable from the heartbeat path.
      this.logger.debug('Could not refresh metadata for topic ids', {
        topicIds: ids,
        error: e.message,
      })
    }

    if (!isCurrent()) return { resolved: [], unresolved: [] }
    if (fatal) throw fatal

    const resolution = {
      resolved: ids.filter((topicId) => this.metadataCache.topicName(topicId) != null),
      unresolved: ids.filter((topicId) => this.metadataCache.topicName(topicId) == null),
    }

    if (resolution.unresolved.length > 0) {
      this.logger.debug('Some topic ids could not be resolved to a name', {
        ...resolution,
        outcome,
      })
    }

    return resolution
  }

  /**
   * One broker's answer to a by-id metadata request, with a per-id retry on a topic-level failure.
   *
   * `MetadataResponse`'s `parse` throws on the **first** topic carrying an error code, so a batch
   * holding one id the cluster will never resolve - a deleted topic (`UNKNOWN_TOPIC_ID`), one the
   * member may not describe (`TOPIC_AUTHORIZATION_FAILED`) - discards the ids that decoded
   * perfectly alongside it. Left alone, that one id would block every other id in the set for as
   * long as the membership holds it. So a topic-level failure is re-asked one id at a time: the
   * healthy ids resolve, the bad ones fail on their own and are simply left unnamed. The extra
   * round trips are paid only on that path.
   *
   * A transport failure is not retried per id - it says nothing about any particular id - and is
   * logged and swallowed like everything else here.
   *
   * @private
   * @param {import("../broker")} broker
   * @param {string[]} ids
   * @param {{ isCurrent?: () => boolean, surface?: boolean }} [options] stale responses have no
   *   cache effects; `surface` throws an id's code 17 or 29
   * @returns {Promise<'resolved'|'failed'>} whether the client managed to ask at all
   * @throws {Error} only with `surface`: an id answered 17 or 29
   */
  async fetchMetadataByTopicIds(broker, ids, { isCurrent = () => true, surface = false } = {}) {
    try {
      if (!isCurrent()) return FAILED
      const response = await broker.metadata(ids.map((topicId) => ({ topicId })))
      if (!isCurrent()) return FAILED
      this.metadataCache.updateTopicsById(response)
      return RESOLVED
    } catch (e) {
      if (!isCurrent()) return FAILED
      if (ids.length === 1 && surfaced(e, surface)) throw e
      if (ids.length === 1 || !isPerTopicError(e)) {
        this.logger.debug('Metadata by topic id failed; leaving the ids unresolved', {
          topicIds: ids,
          error: e.message,
        })
        return FAILED
      }

      this.logger.debug('A topic id in the batch failed; asking for each one separately', {
        topicIds: ids,
        error: e.message,
      })

      for (const topicId of ids) {
        if (!isCurrent()) return FAILED
        try {
          const response = await broker.metadata([{ topicId }])
          if (!isCurrent()) return FAILED
          this.metadataCache.updateTopicsById(response)
        } catch (topicError) {
          if (!isCurrent()) return FAILED
          if (surfaced(topicError, surface)) throw topicError
          this.logger.debug('Topic id could not be resolved to a name', {
            topicId,
            error: topicError.message,
          })
        }
      }

      return RESOLVED
    }
  }

  /**
   * Reads a one-broker leader snapshot without installing metadata or changing targets.
   * @param {object} options per-attempt scope
   * @param {string[]} options.topics missing union names
   * @param {boolean} options.allowAutoTopicCreation effective subscription policy
   * @param {number} options.deadlineAt absolute performance.now() deadline
   * @param {() => Error|null} options.guard captured run and leader-attempt refusal
   * @returns {Promise<object>} decoded snapshot, with topic/partition errors retained
   * @throws {Error} original acquisition/auth/transport failure, or retriable join expiry
   */
  async groupMetadata({ topics, allowAutoTopicCreation, deadlineAt, guard }) {
    const startedAt = performance.now()
    const expired = joinDeadlineError({
      rebalanceTimeoutMs: Math.max(0, deadlineAt - startedAt),
    })
    let finished = false
    const refusal = () => guard() || (finished || performance.now() >= deadlineAt ? expired : null)
    const check = () => {
      const error = refusal()
      if (error) throw error
    }
    check()
    const known = Object.values(this.brokerPool.brokers).find(
      (broker) =>
        broker.isConnected({ apiKey: apiKeys.Metadata }) && !this.brokerPool.isSilent(broker)
    )
    let timer
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(expired), Math.max(0, deadlineAt - performance.now()))
    })
    const naps = new CancellableDelays()
    const scope = {
      guard: refusal,
      wait: (run) => run(),
      delay: (ms) => naps.delay(ms),
    }
    const discover = async () => {
      const disconnects = this.brokerPool.disconnects
      await this.brokerPool.awaitBootstrapReady({ guard: refusal })
      return createRetry(this.retryOptions)(
        (bail, retryCount, retryTime) =>
          this.brokerPool.discoverOnce(bail, {
            guard: refusal,
            retryCount,
            retryTime,
            disconnects,
          }),
        scope
      )
    }
    const read = async () => {
      check()
      const broker = known ?? (await discover())
      check()
      await broker.connect()
      check()
      const result = await broker.metadata(topics, {
        allowAutoTopicCreation,
        lenient: true,
        guard: refusal,
      })
      check()
      return result
    }
    try {
      return await Promise.race([read(), timeout])
    } finally {
      finished = true
      clearTimeout(timer)
      naps.cancel(expired)
    }
  }

  /**
   * The cluster's metadata for `topics` (every topic when empty), as a broker answers it now. In
   * three stages for named topics. An all-topics snapshot skips the cache refresh, so listing sends
   * one Metadata request. It starts with a connected broker, or with discovery when there is none,
   * which rebootstraps once every known broker is gone; while no broker is known it asks the seed.
   * 1. The refresh pre-step, `refreshMetadataIfNecessary`, which writes the metadata cache and
   *    emits `TOPIC_RECREATED` as any other route does, but only when the cache is missing,
   *    expired or lacks a named topic. The refresh retries `LEADER_NOT_AVAILABLE` on its own
   *    `retry` budget; once that is spent it throws a non-retriable `KafkaJSNumberOfRetriesExceeded`
   *    (`type` `LEADER_NOT_AVAILABLE`), which this method does not retry: it rejects at once with a
   *    `KafkaJSNonRetriableError` whose `cause` is the broker's error. A raw `LEADER_NOT_AVAILABLE`
   *    that escapes the refresh would be retried here. Any other refresh error is thrown as it is.
   * 2. Broker selection, `withBroker`: a connection failure skips to the next broker within the
   *    same attempt. If no call succeeds and any broker failed to connect, or a broker cannot be
   *    found, the retriable error is retried within the `retry` budget, ending in
   *    `KafkaJSNumberOfRetriesExceeded`, or `KafkaJSDeliveryTimeout` when `retry.maxTotalTime`
   *    passes first. A selection or connection error that cannot succeed, a SASL authentication
   *    failure for example, rejects at once with a `KafkaJSNonRetriableError`.
   * 3. The call on each broker in turn: a failure moves on to the next broker, and the first
   *    answer is returned. When every broker is connected to and every call fails, the last
   *    broker's error is thrown as it is (class and cause kept) after that one pass, never retried
   *    here. When no call succeeds and any broker failed to connect, the last connection failure
   *    ends the attempt as in stage 2 (`KafkaJSNumberOfRetriesExceeded` after the budget), and the
   *    call errors are lost.
   *
   * The answer is a snapshot: it is never merged into the metadata cache, never emits
   * `TOPIC_RECREATED` and never changes the target topics.
   * @public
   * @param {{ topics?: string[], includeTopicAuthorizedOperations?: boolean }} [options]
   * @returns {Promise<import("../../types").BrokerMetadata>}
   * @throws {Error} the last broker error, once every broker is connected to and has failed; or a
   *   refresh or discovery error other than `LEADER_NOT_AVAILABLE`, as it is
   * @throws {import("../errors").KafkaJSNumberOfRetriesExceeded} when brokers cannot be found or
   *   connected to for the whole `retry` budget
   * @throws {import("../errors").KafkaJSDeliveryTimeout} when `retry.maxTotalTime` passes before
   *   that budget is spent
   * @throws {import("../errors").KafkaJSNonRetriableError} when the refresh spent its budget on
   *   `LEADER_NOT_AVAILABLE`, or broker selection fails in a way that cannot succeed
   */
  async metadata({ topics = [], includeTopicAuthorizedOperations = false } = {}) {
    return this.retrier(async (bail, retryCount, retryTime) => {
      try {
        if (topics.length === 0) {
          const broker = checked(await waitOf(() => this.findConnectedBroker()))
          if (this.brokerPool.getNodeIds().length === 0) {
            return checked(
              await waitOf(() => broker.metadata(topics, { includeTopicAuthorizedOperations }))
            )
          }
        } else {
          await this.brokerPool.refreshMetadataIfNecessary(topics)
        }
      } catch (e) {
        if (e.type === 'LEADER_NOT_AVAILABLE') {
          throw e
        }

        return bail(e)
      }

      let lastError
      const metadata = await this.brokerPool.withBroker(async ({ broker }) => {
        try {
          return await broker.metadata(topics, { includeTopicAuthorizedOperations })
        } catch (e) {
          lastError = e
          throw e
        }
      })

      if (metadata === null) {
        return bail(lastError)
      }

      return metadata
    })
  }

  /**
   * Reads the metadata of `topics` as a broker answers now, installing nothing: no cache write, no
   * `TOPIC_RECREATED`, no target change. It skips `metadata()`'s refresh pre-step, so a candidate
   * that is later rejected leaves no effect behind. Unknown topics follow the client's configured
   * auto-creation setting, and a topic-level error rejects.
   * @public
   * @param {object} options
   * @param {string[]} options.topics the names to describe
   * @param {() => Error|null} [options.guard] a caller's currentness check, evaluated before every
   *   attempt, broker connection and request write and after the answer; its refusal replaces the
   *   answer and any failure of the attempt, so a refused caller never reconnects or retries
   * @returns {Promise<import("../../types").BrokerMetadata>} the decoded snapshot
   * @throws {Error} the guard's refusal, the cached `KafkaJSBootstrapResolutionError` when the
   *   bootstrap addresses never resolve (not retried), or the last broker error once the retry
   *   budget is spent
   */
  async stageMetadata({ topics, guard }) {
    const disconnects = this.brokerPool.disconnects
    await this.brokerPool.awaitBootstrapReady({ guard })
    return this.retrier(async (bail) => {
      const before = guard?.()
      if (before) return bail(before)

      try {
        // discovery makes one pass per attempt, so this loop alone owns the retry budget
        const broker =
          Object.values(this.brokerPool.brokers).find(
            (candidate) =>
              candidate.isConnected({ apiKey: apiKeys.Metadata }) &&
              !this.brokerPool.isSilent(candidate)
          ) || (await this.brokerPool.discoverOnce(bail, { guard, disconnects }))
        if (!broker) return undefined

        const brokerGuard = guard && (() => guard())
        await broker.connect({ guard: brokerGuard })
        const metadata = await broker.metadata(topics, { guard: brokerGuard })
        const after = guard?.()
        if (after) return bail(after)
        return metadata
      } catch (error) {
        const refusal = guard?.()
        if (refusal) return bail(refusal)
        throw error
      }
    })
  }

  /**
   * @public
   * @param {string} topic
   * @return {Promise}
   */
  async addTargetTopic(topic) {
    return this.addMultipleTargetTopics([topic])
  }

  /**
   * Adds topics to the targets and refreshes metadata when that changed them. On a producer
   * cluster, roll back additions on a failed refresh when cached targets can still be served.
   * A broker refusal of an earlier target affects only that topic (see `BrokerPool#settleTopicErrors`).
   * A call whose topics are all targets already, with metadata loaded and the target lock neither
   * held nor awaited, only stamps them, without taking the lock: under the lock it would change
   * nothing else. Any other call takes the lock as before.
   * @public
   * @param {string[]} topics
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, nothing is added, and a failed add rolls nothing back, so it never touches the
   *   state of a lifecycle that began after it; its own lock is released either way
   * @return {Promise}
   * @throws {Error} the lifecycle's close error
   */
  async addMultipleTargetTopics(topics, { fence } = {}) {
    fence?.check()
    checked(null)
    if (
      this.brokerPool.metadata &&
      !this.mutatingTargetTopics.isBusy() &&
      topics.every((topic) => this.targetTopics.has(topic))
    ) {
      for (const topic of topics) this.touchTargetTopic(topic)
      return
    }
    await this.mutatingTargetTopics.acquire()

    try {
      checked(null)
      fence?.check()
      checked(null)
      this.addingTopics = new Set(topics.filter((topic) => !this.targetTopics.has(topic)))
      if (this.addingTopics.size > 0) this.targetAdditions++
      const hasChanged = this.addingTopics.size > 0 || !this.brokerPool.metadata
      const previousTopics = hasChanged ? new Set(this.targetTopics) : null
      for (const topic of topics) {
        this.targetTopics.add(topic)
        this.touchTargetTopic(topic)
      }

      if (hasChanged) {
        try {
          await this.refreshMetadata(...fenceArgs(fence))
        } catch (e) {
          fence?.check()
          checked(null)
          if (
            (this.targetTopicState !== null && this.brokerPool.metadata != null) ||
            e.type === 'INVALID_TOPIC_EXCEPTION' ||
            e.type === 'UNKNOWN_TOPIC_OR_PARTITION' ||
            e.type === 'TOPIC_AUTHORIZATION_FAILED'
          ) {
            if (this.targetTopicState === null) {
              for (const topic of this.addingTopics) {
                this.targetTopics.delete(topic)
                this.establishedTopics.delete(topic)
              }
              this.targetRevision++
            } else {
              for (const topic of this.targetTopics) {
                if (!previousTopics.has(topic)) this.forgetTargetTopic(topic)
              }
            }
          }

          throw e
        }
      }
    } finally {
      this.addingTopics = null
      await this.mutatingTargetTopics.release()
    }
  }

  /**
   * Registers names a consumer-protocol coordinator assigned, each on its own: one answer accepts
   * some and refuses others with `UNKNOWN_TOPIC_OR_PARTITION`. A refused name stays a target
   * without routing (a first-add row), reported unavailable once and asked for again by the
   * consumer's refreshes until an answer accepts it, as an established target is. Only this call
   * creates such rows; `retireFirstAddTopics` ends them. The target lock is held for the
   * declaration only, never across the request, so a withdrawal never waits behind it. A name
   * already accepted needs no request. The creation bit is the cluster's, as for any target, so it
   * is off under a broker-side regex (see `useBrokerRegex`).
   * @param {string[]} names assigned names
   * @returns {Promise<string[]>} the names an answer has accepted; the others are pending
   * @throws {Error} any other topic error of the answer (17 or 29, say) after this call's own
   *   rows are retired, or the refresh's failure
   */
  async registerAssignedTopics(names) {
    const fresh = names.filter((name) => !this.establishedTopics.has(name))
    const added = []
    if (fresh.length) {
      await this.mutatingTargetTopics.acquire()
      try {
        for (const name of fresh) {
          if (this.firstAddTopics.has(name)) continue
          this.targetTopics.add(name)
          this.firstAddTopics.add(name)
          added.push(name)
        }
        if (added.length) this.targetAdditions++
      } finally {
        await this.mutatingTargetTopics.release()
      }
    }
    if (added.length) {
      try {
        await this.refreshMetadata()
      } catch (error) {
        const own = new Set(added)
        this.retireFirstAddTopics([...this.firstAddTopics].filter((name) => !own.has(name)))
        throw error
      }
    }
    return names.filter((name) => this.establishedTopics.has(name))
  }

  /**
   * Ends every first-add row not in `keep`, synchronously and without the target lock: the name
   * stops being a target, its pending status is dropped without a report, and a late answer that
   * names it installs and reports nothing. Releases the cache's pending id resolutions not in
   * `keep` too (`MetadataCache#releasePending`).
   * @param {Iterable<string>} [keep] names still assigned
   * @returns {void}
   */
  retireFirstAddTopics(keep = []) {
    const kept = new Set(keep)
    for (const topic of this.firstAddTopics) {
      if (kept.has(topic)) continue
      this.firstAddTopics.delete(topic)
      this.targetTopics.delete(topic)
      this.metadataCache.forget(topic)
      this.brokerPool.forgetTopic(topic)
    }
    this.metadataCache.releasePending(kept)
  }

  /**
   * @param {string} topic
   * @returns {boolean} whether the name is a first-add row: registered, not yet accepted
   */
  isTopicPending(topic) {
    return this.firstAddTopics.has(topic)
  }

  /**
   * Stamps an active producer target, allocating an incarnation only on its first use.
   * Other client kinds keep no tracking state.
   * @param {string} topic active target name
   * @returns {void}
   */
  touchTargetTopic(topic) {
    if (this.targetTopicState === null || !this.targetTopics.has(topic)) return
    const previous = this.targetTopicState.get(topic)
    this.targetTopicState.set(topic, {
      lastUsed: performance.now(),
      incarnation: previous?.incarnation ?? ++this.nextTopicIncarnation,
    })
  }

  /**
   * Protects a producer topic while an owner holds charged storage or awaits admission: one
   * count per call, ended by one `releaseTopic`. Other client kinds keep no pins.
   * @param {string} topic name owned by the send
   * @returns {void}
   */
  holdTopic(topic) {
    if (this.topicPins === null) return
    this.topicPins.set(topic, (this.topicPins.get(topic) ?? 0) + 1)
  }

  /**
   * Ends one `holdTopic` count; the owner calls it once per hold. Issues no metadata request.
   * @param {string} topic name the owner held
   * @returns {void}
   */
  releaseTopic(topic) {
    const pins = this.topicPins?.get(topic)
    if (pins === undefined) return
    if (pins === 1) this.topicPins.delete(topic)
    else this.topicPins.set(topic, pins - 1)
  }

  /**
   * Forgets only idle, unpinned producer targets and both cached representations.
   * Runs once before a refresh; no timer or retired-name history is kept.
   * @returns {void}
   */
  pruneTargetTopics() {
    if (this.targetTopicState === null) return
    const now = performance.now()
    for (const [topic, { lastUsed }] of this.targetTopicState) {
      if (this.topicPins.has(topic) || now - lastUsed < this.metadataMaxIdle) continue
      this.forgetTargetTopic(topic)
    }
  }

  /**
   * Forgets a producer target the broker no longer serves, unless a send still holds it: its
   * queued and retried batches need its routing and its later refreshes. A later send adds a
   * forgotten target again as a new incarnation.
   * @param {string} topic target name
   * @returns {boolean} whether it was forgotten
   */
  dropTargetTopic(topic) {
    if (this.topicPins.has(topic)) return false
    this.forgetTargetTopic(topic)
    return true
  }

  /**
   * Forgets one producer target, its incarnation and both cached representations; its pins stay
   * with their owners. Used for idle expiry, a refused add, and `dropTargetTopic`.
   * @param {string} topic target name
   * @returns {void}
   */
  forgetTargetTopic(topic) {
    this.targetTopics.delete(topic)
    this.establishedTopics.delete(topic)
    this.firstAddTopics.delete(topic)
    this.targetRevision++
    this.targetTopicState.delete(topic)
    this.metadataCache.forget(topic)
    this.brokerPool.forgetTopic(topic)
  }

  /**
   * Captures, when a consumer's named refresh begins, what its answer may judge and establish. A
   * topic is established once a metadata answer accepted it for its current declaration: the
   * answer to an add or a refresh that named it, or the answer a manual assignment was validated
   * with (see `resetTargetTopics`). Only an established target answered
   * `UNKNOWN_TOPIC_OR_PARTITION` is isolated; any other target keeps the strict error, so a
   * subscription whose validation failed still fails. A first-add row is judged as established
   * and is accepted by any answer naming it while it is still a row. Otherwise an answer
   * establishes nothing once a target was removed after the capture, since its names may have been
   * declared again since.
   * @returns {import('./brokerPool').TargetEstablishment}
   */
  captureEstablishment() {
    const revision = this.targetRevision
    return {
      isEstablished: (topic) => this.establishedTopics.has(topic) || this.firstAddTopics.has(topic),
      isTarget: (topic) => this.targetTopics.has(topic),
      establish: (topics) => {
        for (const topic of topics) {
          if (!this.targetTopics.has(topic)) continue
          if (this.firstAddTopics.delete(topic) || revision === this.targetRevision) {
            this.establishedTopics.add(topic)
          }
        }
      },
    }
  }

  /**
   * Captures the active incarnations requested by one scoped refresh before it awaits.
   * A late answer cannot publish a forgotten topic or overwrite its replacement.
   * @param {string[]} topics requested names
   * @returns {(topic: string) => boolean} synchronous publication predicate
   */
  captureTopics(topics) {
    const captured = new Map(
      topics.map((topic) => [topic, this.targetTopicState.get(topic)?.incarnation])
    )
    return (topic) => {
      const incarnation = captured.get(topic)
      return (
        incarnation !== undefined && this.targetTopicState.get(topic)?.incarnation === incarnation
      )
    }
  }

  /**
   * Registers the first client-pattern scope on its owning consumer cluster. This also fences
   * earlier unscoped snapshot pre-steps. Literal-only temporary admin consumers do not register.
   * @param {object} scope the consumer's stable subscription owner
   * @returns {void}
   */
  useConsumerMetadataScope(scope) {
    if (this.brokerPool.consumerMetadataScope === scope) return
    this.brokerPool.consumerMetadataScope = scope
    this.brokerPool.consumerMetadataGeneration =
      (this.brokerPool.consumerMetadataGeneration ?? 0) + 1
  }

  /**
   * Records whether this consumer cluster's subscription is a broker-side regex. While it is, no
   * Metadata request by name asks the broker to create a topic: every name came from the pattern,
   * so a deleted match stays deleted, as under a client-side pattern.
   * @param {boolean} active whether the regex subscription is in place
   * @returns {void}
   */
  useBrokerRegex(active) {
    this.brokerPool.consumerBrokerRegex = active
  }

  /**
   * Releases only the captured owner's default scope and fences every earlier refresh.
   * A late old consumer cannot detach a replacement owner's scope.
   * @param {object} scope the owner being disposed
   * @returns {void}
   */
  releaseConsumerMetadataScope(scope) {
    if (this.brokerPool.consumerMetadataScope !== scope) return
    this.brokerPool.consumerMetadataScope = null
    this.brokerPool.consumerMetadataGeneration =
      (this.brokerPool.consumerMetadataGeneration ?? 0) + 1
  }

  /**
   * Replaces consumer targets and prunes removed decoded/id state without issuing a request.
   * Pattern callers pass an empty list. Captured guards are rechecked after the target lock.
   * `publish` runs under that lock right after the replacement with no await between them, so a
   * caller can make its own state and the targets change together or not at all. A kept target
   * stays established; a target named in `accepted`, the answer that validated the call, is
   * established and its id recorded, so a deletion and recreation before the first refresh is
   * still seen as a recreation; any other new target is established by the first refresh that
   * answers it.
   * @param {string[]} names accepted desired target names
   * @param {{isCurrent?: () => boolean, publish?: () => void, accepted?: object}} [options]
   *   `accepted` is the decoded Metadata answer that validated `names`
   * @returns {Promise<boolean>} whether the replacement and `publish` ran; false when `isCurrent`
   *   refused before or after the lock, in which case nothing changed
   * @throws {Error} when acquiring the existing target lock fails
   */
  async resetTargetTopics(names, { isCurrent = () => true, publish, accepted } = {}) {
    const next = new Set(names)
    if (!isCurrent()) return false
    await this.mutatingTargetTopics.acquire()
    try {
      if (!isCurrent()) return false
      for (const topic of this.targetTopics) {
        if (next.has(topic)) continue
        this.metadataCache.forget(topic)
        this.brokerPool.forgetTopic(topic)
        this.establishedTopics.delete(topic)
        this.firstAddTopics.delete(topic)
      }
      this.targetTopics = next
      this.targetRevision++
      this.targetAdditions++
      publish?.()
      if (accepted) {
        const topicMetadata = accepted.topicMetadata.filter(({ topic }) => next.has(topic))
        for (const { topic } of topicMetadata) this.establishedTopics.add(topic)
        this.metadataCache.updateTopicsById({ ...accepted, topicMetadata })
      }
      return true
    } finally {
      await this.mutatingTargetTopics.release()
    }
  }

  /** @type {() => string[]} */
  getNodeIds() {
    return this.brokerPool.getNodeIds()
  }

  /**
   * Calls `refreshMetadata()` for its side effect only, swallowing whatever it rejects with.
   *
   * Every caller of this helper is already inside its own `catch` block, refreshing metadata as a
   * best-effort attempt to fix staleness before its *own* error is rethrown (or before a
   * surrounding retrier tries again). If the refresh itself fails (e.g.
   * `KafkaJSNumberOfRetriesExceeded` while the pool cannot reach anything right now), that failure
   * must never replace the original error the caller is already handling - an unguarded `await`
   * here would let it do exactly that, silently changing the error class, `retryCount`/`retryTime`
   * and any `instanceof`/name check downstream depends on.
   *
   * @private
   * @param {import('../producer/generation')} [fence] the producer lifecycle asking
   * @returns {Promise<void>}
   */
  async refreshMetadataBestEffort(fence) {
    // `Promise.resolve(...)` tolerates a test double that returns `undefined` instead of a
    // promise (several specs stub `refreshMetadata` with a bare `jest.fn()`); the real,
    // production `refreshMetadata()` is an `async` method and always returns a genuine promise,
    // so this changes nothing there.
    await Promise.resolve(this.refreshMetadata(...fenceArgs(fence))).catch((refreshError) => {
      this.logger.debug('Best-effort metadata refresh failed, continuing with the original error', {
        error: refreshError.message,
      })
    })
  }

  /**
   * @public
   * @param {object} options
   * @param {string} options.nodeId
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: its
   *   close ends the connection attempts and the refresh a failure would start
   * @param {number} [options.apiKey] private: readies only the connection this API's requests
   *   use, so a broker used only for fetching opens no other socket
   * @returns {Promise<import("../../types").Broker>}
   * @throws {Error} the lifecycle's close error
   */
  async findBroker({ nodeId, fence, apiKey }) {
    try {
      return await this.brokerPool.findBroker(
        apiKey === undefined ? { nodeId, fence } : { nodeId, fence, apiKey }
      )
    } catch (e) {
      fence?.check()
      checked(null)
      // The client probably has stale metadata
      if (
        describeThrown(e, 'name') === 'KafkaJSBrokerNotFound' ||
        describeThrown(e, 'name') === 'KafkaJSLockTimeout' ||
        isConnectionFailure(e)
      ) {
        await this.refreshMetadataBestEffort(fence)
      }

      throw e
    }
  }

  /**
   * @public
   * @returns {Promise<import("../../types").Broker>}
   */
  async findControllerBroker() {
    return await this[PRIVATE.FIND_CONTROLLER_BROKER]()
  }

  /**
   * Any connected broker: a cached one already connected, else the first cached one that
   * connects, else the seed broker. Needs no metadata, so it serves a request any broker answers,
   * such as a non-transactional InitProducerId, which the Java producer sends to its least loaded
   * node.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java
   * @public
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, no broker is tried and no socket opens
   * @param {() => Error|null} [options.guard] the caller's authority: once it refuses, no further
   *   broker or seed dial starts and the retries end with its refusal
   * @returns {Promise<import("../../types").Broker>}
   * @throws {Error} the seed broker's connection error, when no broker connects, the
   *   lifecycle's close error, or the guard's refusal
   */
  async findConnectedBroker({ fence, guard } = {}) {
    if (!guard) return await this.brokerPool.findConnectedBroker(...fenceArgs(fence))
    return await this.brokerPool.findConnectedBroker({ ...(fence && { fence }), guard })
  }

  /**
   * The first known broker, in ascending node id order, that negotiated a version of an API this
   * client implements. For requests that are not routed to the controller or a coordinator.
   * @public
   * @param {number} apiKey the protocol key
   * @param {import('../protocol/requests').RequestDefinitions} definitions the implemented versions
   * @returns {Promise<import("../../types").Broker>} a connected broker offering the API
   * @throws {KafkaJSBrokerNotFound} when the cluster lists no broker
   * @throws {KafkaJSServerDoesNotSupportApiKey} once every known broker lacks an overlapping version
   * @throws {Error} a connection or authentication failure of the broker being tried, unchanged
   */
  async findBrokerSupporting(apiKey, definitions) {
    await this.refreshMetadataIfNecessary()
    const nodeIds = this.getNodeIds().sort((a, b) => Number(a) - Number(b))
    if (nodeIds.length === 0) throw new KafkaJSBrokerNotFound('No brokers in the broker pool')

    for (const nodeId of nodeIds) {
      const broker = await this.findBroker({ nodeId })
      if (broker.negotiatedVersion(apiKey, definitions) !== null) return broker
    }

    const apiName = Object.keys(apiKeys).find((name) => apiKeys[name] === apiKey)
    throw new KafkaJSServerDoesNotSupportApiKey(
      `No known broker supports ${apiName}; client implements v${definitions.versions.join(', v')}`,
      { apiKey, apiName }
    )
  }

  /**
   * @public
   * @param {string} topic
   * @returns {import("../../types").PartitionMetadata[]} Example:
   *                   [{
   *                     isr: [2],
   *                     leader: 2,
   *                     partitionErrorCode: 0,
   *                     partitionId: 0,
   *                     replicas: [2],
   *                   }]
   */
  findTopicPartitionMetadata(topic) {
    const { metadata } = this.brokerPool
    if (!metadata || !metadata.topicMetadata) {
      throw new KafkaJSTopicMetadataNotLoaded('Topic metadata not loaded', {
        topic,
      })
    }

    return BrokerPool.topicRowsByName(metadata).get(topic)?.partitionMetadata ?? []
  }

  /**
   * The current id of a topic, as of the last Metadata response that mentioned it.
   *
   * Internal: this is the seam the consumer's topic-recreation reset uses to tell one
   * incarnation of a topic from another. It is not part of the public Cluster surface.
   *
   * @param {string} topic
   * @returns {string|undefined} the topic id, or undefined when the cache has not seen it
   */
  topicId(topic) {
    return this.metadataCache.topicId(topic)
  }

  /**
   * The name of a topic, as of the last Metadata response that mentioned it.
   *
   * Internal: the read half of the id-to-name seam, mirroring `topicId(topic)` above. A
   * broker-computed assignment names topics by uuid, and this is how the consumer resolves one
   * without reaching into the metadata cache itself.
   *
   * @param {string} topicId
   * @returns {string|undefined} the topic's name, or undefined when the cache has not seen it
   */
  topicName(topicId) {
    return this.metadataCache.topicName(topicId)
  }

  /**
   * The cached leader epoch of one partition, as of the last Metadata response or accepted leader
   * hint. Internal seam for the consumer's fetch path; not on the public Cluster surface.
   * @param {string} topic
   * @param {number} partition
   * @returns {number} the epoch, or -1 when unknown
   */
  leaderEpoch(topic, partition) {
    return this.metadataCache.leaderEpoch(topic, partition)
  }

  /**
   * The cached leader of one partition, as of the last Metadata response or accepted leader hint:
   * a map lookup, never a refresh. Internal seam for the producer's accumulator; not on the public
   * Cluster surface.
   * @param {string} topic
   * @param {number} partition
   * @returns {number} the node id, or -1 when the partition is unknown or has no leader
   */
  cachedLeader(topic, partition) {
    return this.metadataCache.leader(topic, partition)
  }

  /**
   * Forgets one partition's cached leader epoch. Called when a broker reports the client is ahead
   * of it (`UNKNOWN_LEADER_EPOCH`), so the next request stops fencing on an epoch the broker does
   * not have and the next metadata response converges.
   * @param {string} topic
   * @param {number} partition
   * @returns {boolean} true when a cached entry existed and was forgotten
   */
  forgetLeaderEpoch(topic, partition) {
    return this.metadataCache.forgetLeaderEpoch(topic, partition)
  }

  /**
   * Subscribes to routing changes, synchronously after each is visible: an accepted metadata
   * install, an accepted leader hint, a by-ID write-through or an invalidation. Internal, and
   * independent of the instrumentation events.
   * @param {() => void} handler called once per change
   * @returns {() => void} idempotent unsubscribe
   */
  onRoutingChange(handler) {
    return this.metadataCache.onRoutingChange(handler)
  }

  /**
   * Subscribes to the routing of single partitions (`MetadataCache#onPartitionRouted`): the handler
   * runs synchronously at the write, before the routing listeners of the same change, each time the
   * cache accepts another leader or leader epoch for a partition or learns it; with no partition
   * for a whole topic and with no arguments for everything. Internal: the consumer ends a
   * partition's fetch admission there.
   * @param {(topic?: string, partition?: number) => void} handler must only record
   * @returns {() => void} idempotent unsubscribe
   */
  onPartitionRouted(handler) {
    return this.metadataCache.onPartitionRouted(handler)
  }

  /**
   * Whether the broker table currently holds a node with this id. Used before trusting a leader
   * hint that carries no endpoint for the node it names.
   * @param {number|string} nodeId
   * @returns {boolean}
   */
  hasNode(nodeId) {
    return this.brokerPool.hasNode(nodeId)
  }

  /**
   * The rack the latest Metadata gave an ordinary broker; a coordinator answer never changes it.
   * @param {number|string} nodeId
   * @returns {string|undefined} undefined when the broker has no rack or is not in the table
   */
  rackOf(nodeId) {
    return this.brokerPool.rackOf(nodeId)
  }

  /**
   * Captures what the leader hints of a request's answer are judged against: the lifecycle and the
   * broker table's revision. Called at the request's physical write.
   * @returns {import('./brokerPool').HintWrite}
   */
  hintWrite() {
    return this.brokerPool.hintWrite()
  }

  /**
   * Commits the leader hints of one answer (KIP-951) as one synchronous publication: the partitions
   * it accepts, the endpoints of their leaders and the routing they read become visible together,
   * and the routing listeners are told once. See `BrokerPool#publishLeaderHints` for which hints it
   * accepts.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-951%3A+Leader+discovery+optimisations+for+the+client
   * @param {object} answer
   * @param {Array<{ topic: string, partition: number, leaderId: number, leaderEpoch: number }>} answer.hints
   * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>|null} [answer.nodeEndpoints]
   * @param {object} request what the hinted request was written under
   * @param {import('./brokerPool').HintWrite|null} request.write captured at its write; null when
   *   it was never written, which publishes nothing
   * @param {Map<string, string|null>} request.topicIds each topic's id when the request was handed
   *   to the broker, null when unknown
   * @param {{ closed: boolean }} [request.fence] the lifecycle of the caller that sent the request
   *   (a producer's, a consumer's fetch authority, a share session's open); a closed one publishes
   *   nothing
   * @returns {number} how many partitions moved
   */
  publishLeaderHints({ hints, nodeEndpoints }, { write, topicIds, fence }) {
    if (write === null || fence?.closed) return 0
    return this.brokerPool.publishLeaderHints(hints, nodeEndpoints, { write, topicIds })
  }

  /**
   * Subscribes to the cluster-level "a known topic name came back with a different id" event.
   *
   * Internal: the consumer uses it to schedule a one-shot offset reset. Applications observe the
   * same event through `consumer.events.TOPIC_RECREATED` and its producer/admin equivalents.
   *
   * @param {(event: import('../instrumentation/event')) => void} handler
   * @returns {() => void} removes the listener
   */
  onTopicRecreated(handler) {
    if (!this.instrumentationEmitter) {
      return () => {}
    }

    return this.instrumentationEmitter.addListener(CLUSTER_TOPIC_RECREATED, handler)
  }

  /**
   * The leader of each partition, from the cached metadata; a partition the cache does not know is
   * left out. A negative leader (`-1`) means the partition has none: an answer to a request for
   * every topic keeps such a partition, so the cache can hold one. It is reported as the broker
   * reports it, with the retriable `LEADER_NOT_AVAILABLE` every caller refreshes the metadata on,
   * and never routed to a node that does not exist, as the Java client looks a partition with a
   * negative leader up again.
   * @public
   * @param {string} topic
   * @param {(number|string)[]} partitions
   * @returns {Object} Object with leader and partitions. For partitions 0 and 5
   *                   the result could be:
   *                     { '0': [0], '2': [5] }
   *
   *                   where the key is the nodeId.
   * @throws {import('../errors').KafkaJSProtocolError} `LEADER_NOT_AVAILABLE`, for a requested
   *   partition whose leader is negative
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/admin/internals/PartitionLeaderStrategy.java
   */
  findLeaderForPartitions(topic, partitions) {
    const byId = partitionsById(this.findTopicPartitionMetadata(topic))
    const result = {}
    for (const id of partitions) {
      const partitionId = parseInt(id, 10)
      const metadata = byId.get(partitionId)

      if (!metadata) continue

      if (metadata.leader === null || metadata.leader === undefined) {
        throw new KafkaJSError('Invalid partition metadata', { topic, partitionId, metadata })
      }

      if (metadata.leader < 0) {
        throw createErrorFromCode(LEADER_NOT_AVAILABLE)
      }

      ;(result[metadata.leader] ??= []).push(partitionId)
    }
    return result
  }

  /**
   * The broker coordinating a group or a transactional id, resolved once FindCoordinator answered
   * with a valid destination and a connection to it was set up. The coordinator is reached at
   * the address it was answered with, as the Java client reaches it, and is never added to the
   * ordinary broker table. A retriable failure (a setup that was refused, reset, closed or timed
   * out) is retried under the client's retry policy; a discovery that spent its own retries or was
   * refused is not. A lookup the cluster's disconnect or rebootstrap overtakes rejects at once and
   * starts no further work.
   *
   * The returned Broker belongs to the caller and holds no connection of its own: each group or
   * transaction request takes the coordinator for its duration (and may discover it again), other
   * requests go to that broker's ordinary connection, and an explicit `connect()` holds the
   * coordinator until `disconnect()`. It rejects every request after the cluster disconnects or
   * rebootstraps.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java
   * @public
   * @param {object} params
   * @param {string} params.groupId
   * @param {import("../protocol/coordinatorTypes").CoordinatorType} [params.coordinatorType=0]
   * @param {import('../producer/generation')} [params.fence] the producer lifecycle asking: its
   *   close ends the retries, and an answer that arrives after it is not used
   * @returns {Promise<import("../../types").Broker>}
   * @throws {KafkaJSNumberOfRetriesExceeded} when setup kept failing through the retries
   * @throws {KafkaJSConnectionError} when the cluster disconnected or rebootstrapped meanwhile
   * @throws {Error} the discovery failure, or the lifecycle's close error
   */
  async findGroupCoordinator({ groupId, coordinatorType = COORDINATOR_TYPES.GROUP, fence }) {
    const registry = this.coordinatorRegistry
    const lifecycle = registry.lifecycle
    const ended = () =>
      registry.lifecycle !== lifecycle
        ? new KafkaJSConnectionError(
            `The cluster disconnected while looking up the coordinator of "${groupId}"`
          )
        : null
    let forwarded
    const retried = this.retryFor(fence)(async (bailWith) => {
      const bail = (error) => {
        forwarded = error
        return bailWith(error)
      }
      const before = ended()
      if (before) return bail(before)
      const lease = registry.acquireLease({ coordinatorType, key: groupId })
      try {
        const binding = await registry.resolve(lease, { fence })
        return new CoordinatorBroker({
          cluster: this,
          registry,
          coordinatorType,
          key: groupId,
          binding,
        })
      } catch (e) {
        fence?.check()
        checked(null)
        if (ended()) return bail(e)
        if (isRetriableSetupFailure(e)) throw e
        bail(e)
      } finally {
        lease.release()
      }
    })
    // Only what this retrier spent is marked; a bailed error, and the lifecycle's own close error,
    // keep their own outcome or none.
    return retried.catch((error) => {
      throw error === forwarded || (fence != null && error === fence.error)
        ? error
        : spentLookup(error)
    })
  }

  /**
   * Acquires an internal coordinator lease for `(coordinatorType, key)`.
   * @param {object} params
   * @param {import("../protocol/coordinatorTypes").CoordinatorType} [params.coordinatorType=0]
   * @param {string} params.key
   * @returns {object}
   */
  acquireCoordinatorLease({ coordinatorType = COORDINATOR_TYPES.GROUP, key }) {
    return this.coordinatorRegistry.acquireLease({ coordinatorType, key })
  }

  /**
   * Resolves a validated, connected coordinator binding for `lease`.
   * @param {object} lease
   * @param {object} [options]
   * @returns {Promise<object>}
   */
  resolveCoordinator(lease, options) {
    return this.coordinatorRegistry.resolve(lease, options)
  }

  /**
   * Invalidates `binding` when it still matches `lease`'s active slot and lifecycle.
   * @param {object} lease
   * @param {object} binding
   * @param {Error} [error]
   * @returns {boolean}
   */
  invalidateCoordinatorBinding(lease, binding, error) {
    return this.coordinatorRegistry.invalidateBinding(lease, binding, error)
  }

  /**
   * Sends a guarded request on `lease`'s dedicated coordinator transport.
   * @template T
   * @param {object} lease
   * @param {(broker: import('../broker'), binding: object) => Promise<T>} work
   * @param {object} [options]
   * @returns {Promise<T>}
   */
  sendToCoordinator(lease, work, options) {
    return this.coordinatorRegistry.send(lease, work, options)
  }

  /**
   * Sends a batched guarded request covering multiple `{ lease, binding }` entries on their
   * shared coordinator transport.
   * @template T
   * @param {Array<{ lease: object, binding: object }>} entries
   * @param {(broker: import('../broker'), entries: ReadonlyArray<Readonly<{ lease: object, binding: object }>>) => Promise<T>} work
   * @param {object} [options]
   * @returns {Promise<T>}
   */
  sendCoordinatorBatch(entries, work, options) {
    return this.coordinatorRegistry.sendBatch(entries, work, options)
  }

  /**
   * One FindCoordinator answer, from the first cached broker that gives one. Before the first
   * Metadata response the broker table is empty, and the seed broker is asked instead; a
   * connection failure or a timeout there is retriable, as the next cached broker would be.
   * @public
   * @param {object} params
   * @param {string} params.groupId
   * @param {import("../protocol/coordinatorTypes").CoordinatorType} [params.coordinatorType=0]
   * @param {import('../producer/generation')} [params.fence] the producer lifecycle asking: once
   *   it closed, no broker is asked and no socket opens
   * @returns {Promise<Object>}
   * @throws {KafkaJSBrokerNotFound} when the seed broker's connection failed or timed out
   * @throws {Error} when no broker answered, as `LookupFailures#end` says: the last transient
   *   failure (a lost connection, else COORDINATOR_NOT_AVAILABLE after its retries), or
   *   `KafkaJSGroupCoordinatorNotFound` when a permanent failure (an error answer, a rejected
   *   login, also on a broker's dial) decided the lookup; a dial whose connection retrier gave up
   *   on a transient failure rejects with that retrier's error
   * @throws {Error} the lifecycle's close error
   */
  async findGroupCoordinatorMetadata({ groupId, coordinatorType, fence }) {
    const failures = new LookupFailures()
    const findCoordinator = async ({ nodeId, broker }) => {
      return await this.retryFor(fence)(async (bail, retryCount, retryTime) => {
        try {
          fence?.check()
          checked(null)
          const brokerMetadata = await broker.findGroupCoordinator({
            groupId,
            coordinatorType,
            ...(fence ? { guard: fence.guard } : {}),
          })
          fence?.check()
          checked(null)
          this.logger.debug('Found group coordinator', {
            broker: brokerMetadata.host,
            nodeId: brokerMetadata.coordinator.nodeId,
          })
          return brokerMetadata
        } catch (e) {
          fence?.check()
          checked(null)
          this.logger.debug('Tried to find group coordinator', {
            nodeId,
            groupId,
            error: e,
          })
          const failure = failures.record(e, nodeId)

          if (failure.type === 'GROUP_COORDINATOR_NOT_AVAILABLE') {
            this.logger.debug('Group coordinator not available, retrying...', {
              nodeId,
              retryCount,
              retryTime,
            })

            throw failure
          }

          bail(failure)
        }
      })
    }

    let brokerMetadata
    if (this.brokerPool.getNodeIds().length > 0) {
      brokerMetadata = await this.brokerPool
        .withBroker(findCoordinator, ...fenceArgs(fence))
        .catch((e) => {
          fence?.check()
          checked(null)
          failures.recordDial(e)
          return null
        })
    } else {
      const broker = await this.brokerPool.findConnectedBroker(...fenceArgs(fence)).catch((e) => {
        fence?.check()
        checked(null)
        if (isConnectionLoss(e)) throw e
        failures.recordDial(e)
        failures.end()
      })
      brokerMetadata = await findCoordinator({
        nodeId: broker.nodeId,
        broker,
      }).catch((e) => {
        fence?.check()
        checked(null)
        if (e instanceof KafkaJSConnectionError || e instanceof KafkaJSRequestTimeoutError) {
          const message = `FindCoordinator failed on the seed broker: ${e.message}`
          throw new KafkaJSBrokerNotFound(message, { cause: e })
        }

        return null
      })
    }

    if (brokerMetadata) {
      return brokerMetadata
    }
    failures.end()
  }

  /**
   * @param {object} topicConfiguration
   * @returns {number}
   */
  defaultOffset({ fromBeginning }) {
    return fromBeginning ? EARLIEST_OFFSET : LATEST_OFFSET
  }

  /**
   * @public
   * @param {Array<Object>} topics
   *                          [
   *                            {
   *                              topic: 'my-topic-name',
   *                              partitions: [{ partition: 0, timestamp: -2 }],
   *                              fromBeginning: false
   *                            }
   *                          ]
   * @returns {Promise<import("../../types").TopicOffsets[]>} example:
   *                          [
   *                            {
   *                              topic: 'my-topic-name',
   *                              partitions: [
   *                                { partition: 0, offset: '1' },
   *                                { partition: 1, offset: '2' },
   *                                { partition: 2, offset: '1' },
   *                              ],
   *                            },
   *                          ]
   *
   * An optional per-partition `timestamp` overrides the topic's timestamp/default, so one request
   * can resolve explicit earliest and latest seeks independently. Zero remains a valid timestamp.
   * Each requested partition carries `currentLeaderEpoch`, the client's current view of that
   * partition's leader epoch from `MetadataCache#leaderEpoch` (-1 when the cache has not seen
   * the partition), letting the broker fence a request built on metadata that has since moved.
   *
   * When the broker does fence it (`FENCED_LEADER_EPOCH`/`UNKNOWN_LEADER_EPOCH`, both retriable),
   * metadata is refreshed here and the original error is rethrown, so the caller's own retrier
   * makes the next attempt with the epoch that refresh produced. The refresh is best-effort: a
   * failing refresh must not replace the retriable error the caller is about to retry on.
   *
   * @param {object[]} topics see above
   * @param {object} [options] per-call isolation and private consumer preparation guards
   * @param {number} [options.isolationLevel=this.isolationLevel] wire isolation byte; leaves the default unchanged
   * @param {import('../producer/generation')} [options.fence] the caller's terminal fence, for the broker lookups
   *   and the metadata refresh a stale leader epoch starts
   * @param {() => Error|null} [options.guard] the caller's immutable identity: checked before each
   *   request is written and before any side effect of a failure, so a refused caller causes none
   * @param {number} [options.minVersion] named specification capability floor
   * @param {number} [options.maxVersion] explicit named-read ceiling; omitted keeps broker default v9
   * @param {number} [options.timeout] remote-read broker timeout
   * @returns {Promise<object[]>} the offsets per topic
   * @throws {Error} the guard's refusal, when it refuses
   */
  async fetchTopicsOffset(
    topics,
    { fence, guard, isolationLevel = this.isolationLevel, minVersion, maxVersion, timeout } = {}
  ) {
    const partitionsPerBroker = {}
    const topicConfigurations = dictionary()

    const addDefaultOffset = (topic) => (partition) => {
      const { timestamp } = topicConfigurations[topic]
      return {
        ...partition,
        timestamp: partition.timestamp ?? timestamp,
        currentLeaderEpoch: this.metadataCache.leaderEpoch(topic, partition.partition),
      }
    }

    // Index all topics and partitions per leader (nodeId)
    for (const topicData of topics) {
      const { topic, partitions, fromBeginning, fromTimestamp } = topicData
      const partitionsPerLeader = this.findLeaderForPartitions(
        topic,
        partitions.map((p) => p.partition)
      )
      const timestamp =
        fromTimestamp != null ? fromTimestamp : this.defaultOffset({ fromBeginning })

      topicConfigurations[topic] = { timestamp }

      const leaderOf = new Map()
      for (const nodeId of keys(partitionsPerLeader)) {
        partitionsPerBroker[nodeId] = partitionsPerBroker[nodeId] || dictionary()
        partitionsPerBroker[nodeId][topic] = []
        for (const partitionId of partitionsPerLeader[nodeId]) {
          if (!leaderOf.has(partitionId)) leaderOf.set(partitionId, nodeId)
        }
      }
      for (const p of partitions) {
        const nodeId = leaderOf.get(p.partition)
        if (nodeId !== undefined) partitionsPerBroker[nodeId][topic].push(p)
      }
    }

    // Create a list of requests to fetch the offset of all partitions
    const offsetRequests = keys(partitionsPerBroker).map(async (nodeId) => {
      const broker = await this.findBroker({ nodeId, fence })
      const partitions = partitionsPerBroker[nodeId]

      const { responses: topicOffsets } = await broker.listOffsets({
        minVersion,
        maxVersion,
        timeout,
        guard,
        isolationLevel,
        topics: keys(partitions).map((topic) => ({
          topic,
          partitions: partitions[topic].map(addDefaultOffset(topic)),
        })),
      })

      return topicOffsets
    })

    // Execute all requests, merge and normalize the responses
    const responses = await Promise.all(offsetRequests).catch(async (e) => {
      const refusal = guard?.()
      if (refusal) throw refusal

      if (staleLeaderEpoch(e)) {
        // UNKNOWN_LEADER_EPOCH means this client is *ahead* of the broker, so defending the
        // cached epoch makes every retry resend the same rejected value. FENCED_LEADER_EPOCH is
        // the opposite - the client is behind - and a refresh converges on its own, so the epoch
        // is kept there. This catch runs on a Promise.all and has no per-partition information,
        // so it forgets the epoch of every partition in the request; the cost is one unfenced
        // round for partitions that were not at fault, and the next metadata response
        // repopulates them.
        if (e.type === 'UNKNOWN_LEADER_EPOCH') {
          for (const topicData of topics) {
            for (const { partition } of topicData.partitions) {
              this.metadataCache.forgetLeaderEpoch(topicData.topic, partition)
            }
          }
        }

        await this.refreshMetadataBestEffort(fence)
      }

      throw e
    })
    const partitionsPerTopic = responses.flat().reduce(mergeTopics, dictionary())

    return keys(partitionsPerTopic).map((topic) => ({
      topic,
      partitions: partitionsPerTopic[topic].map(({ partition, offset }) => ({
        partition,
        offset,
      })),
    }))
  }

  /**
   * Retrieve the object mapping for committed offsets for a single consumer group
   * @param {object} options
   * @param {string} options.groupId
   * @returns {Object}
   */
  committedOffsets({ groupId }) {
    return this.groupEntry(groupId).offsets
  }

  /**
   * Retrieve the ledger that orders every write to a consumer group's committed offsets. It is
   * shared by every cluster the same `Kafka` instance creates, so a producer's transaction and a
   * consumer's seek or commit for one group see each other.
   * @param {object} options
   * @param {string} options.groupId
   * @returns {OffsetOperations}
   */
  offsetOperations({ groupId }) {
    return this.groupEntry(groupId).ledger
  }

  /**
   * Keeps admin offset work on one shared pair until the last overlapping operation settles.
   * Ordinary consumer and producer cluster holders retain their existing lifetime.
   * @param {string} groupId validated consumer group
   * @param {() => Promise<*>} work offset work including temporary-member cleanup
   * @returns {Promise<*>} original result
   * @throws {Error} original work failure; registry release is synchronous
   */
  async withGroup(groupId, work) {
    let scope = this.groupScopes.get(groupId)
    if (!scope) {
      scope = { count: 0, entry: null }
      scope.entry = this.groupRegistry.acquire(groupId, scope)
      this.groupScopes.set(groupId, scope)
    }
    scope.count += 1
    try {
      return await work()
    } finally {
      if (--scope.count === 0) {
        if (this.groupScopes.get(groupId) === scope) this.groupScopes.delete(groupId)
        if (this.groupEntries.get(groupId) === scope.entry) {
          this.groupEntries.delete(groupId)
          this.groupRegistry.release(groupId, this)
        }
        this.groupRegistry.release(groupId, scope)
      }
    }
  }

  /**
   * Acquires the cache/ledger pair once for this Cluster and group lifetime.
   * @param {string} groupId consumer group
   * @returns {object} the shared pair
   */
  groupEntry(groupId) {
    let entry = this.groupEntries.get(groupId)
    if (!entry) {
      entry = this.groupRegistry.acquire(groupId, this)
      this.groupEntries.set(groupId, entry)
    }
    return entry
  }

  /**
   * Mark offset as committed for a single consumer group's topic-partition
   * @param {object} options
   * @param {string} options.groupId
   * @param {string} options.topic
   * @param {string|number} options.partition
   * @param {string} options.offset
   * @param {object|null} [ticket=null] the publishing mutation's ledger ticket, which makes the
   *   offset the cell's durable winner when it outranks it
   * @returns {void} the write goes through the group's ledger, the cache's one writer
   */
  markOffsetAsCommitted({ groupId, topic, partition, offset }, ticket = null) {
    this.offsetOperations({ groupId }).publish(ticket, topic, partition, offset)
  }
}
