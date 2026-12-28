const { assertPartitionId, parsePartitionId, tryParsePartitionId } = require('../utils/partitionId')
const describeThrown = require('../network/describeThrown')
const { failureSourceOf } = require('../broker/failureSource')
const Long = require('../utils/long')
const { parseOffset, parseCommitOffset, parseLeaderEpoch } = require('../utils/offset')
const dictionary = require('../utils/dictionary')
const seq = require('../utils/seq')
const { initialRetryTime } = require('../retry/defaults')
const ConsumerGroup = require('./consumerGroup')
const ManualGroupProtocol = require('./groupProtocol/manual')
const CommittedOffsetReader = require('./committedOffsets')
const handlerContext = require('./handlerContext')
const OffsetOperations = require('./offsetManager/offsetOperations')
const CommittedOffsetRevisions = require('../cluster/committedOffsetRevisions')
const Subscription = require('./subscription')
const ControlLifetime = require('./controlLifetime')
const { normalizeResetPolicy } = require('./offsetReset')
const { createGroupDescriptions } = require('../admin/groupDescriptions')
const resolveGroupTimeouts = require('./groupTimeouts')
const {
  selectRebalanceProtocol,
  ConsumerOperation,
  markCallDeadline,
} = require('./groupProtocol/interface')
const Runner = require('./runner')
const RebalanceHooks = require('./rebalanceHooks')
const { events, wrap: wrapEvent, unwrap: unwrapEvent } = require('./instrumentationEvents')
const InstrumentationEventEmitter = require('../instrumentation/emitter')
const {
  KafkaJSNonRetriableError,
  KafkaJSInvalidConfigurationError,
  KafkaJSDeliveryTimeout,
  KafkaJSTopicRecreatedError,
  isFencedInstance,
} = require('../errors')
const {
  isConsumerProtocolFatal,
  membershipCrashFatal,
  isHandlerCrash,
  isJoinDeadline,
  consumerStoppingError,
  stampOwnership,
} = require('./rebalanceErrorContract')
const { roundRobin } = require('./assigners')
const AssignerOffers = require('./groupProtocol/assignerOffers')
const {
  EARLIEST_OFFSET,
  LATEST_OFFSET,
  DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES,
} = require('../constants')
const ISOLATION_LEVEL = require('../protocol/isolationLevel')
const { registerDisposer } = require('./disposal')

const { keys, values } = Object
const { CONNECT, DISCONNECT, STOP, CRASH } = events

const eventNames = values(events)
const eventKeys = keys(events)
  .map((key) => `consumer.events.${key}`)
  .join(', ')

const GROUP_REQUIRED = 'Consumer groupId must be a non-empty string.'

/**
 * A promise settled from outside, so it can be published before the work that settles it runs.
 * @returns {{ promise: Promise<void>, resolve: (value?: void) => void, reject: (error: Error) => void }}
 */
const deferred = () => {
  const settle = {}
  settle.promise = new Promise((resolve, reject) => Object.assign(settle, { resolve, reject }))
  return settle
}

/**
 * Walks a crash's cause chain once. Every link is followed, whether or not it is an `Error` of
 * this realm (a plain object or another realm's error may sit in the middle); the walk stops at a
 * link it has seen, a missing cause or a link that throws when inspected, so a loop ends it.
 * @param {Error} error the crash's error
 * @returns {{ deepest: unknown, recreated: boolean }} the deepest distinct link, and whether any
 *   link is a `KafkaJSTopicRecreatedError`
 */
const walkCauses = (error) => {
  const seen = new Set()
  let deepest = error
  let recreated = false
  for (let link = error; link && !seen.has(link);) {
    seen.add(link)
    deepest = link
    try {
      if (link instanceof KafkaJSTopicRecreatedError) recreated = true
      link = link.cause
    } catch {
      break
    }
  }
  return { deepest, recreated }
}

const specialOffsets = [
  Long.fromValue(EARLIEST_OFFSET).toString(),
  Long.fromValue(LATEST_OFFSET).toString(),
]

/**
 * Keys the classic protocol owns, in the order the Java client lists them, so a rejection naming
 * several reads the same way theirs does.
 */
const CLASSIC_ONLY_KEYS = ['partitionAssigners', 'heartbeatInterval', 'sessionTimeout']

/**
 * Whether the user actually set this option.
 *
 * Presence alone carries no intent: `Kafka#consumer()` rebuilds its argument as a fresh object
 * literal, so every option it forwards is an own key holding `undefined` when nothing was set.
 * @param {object} params
 * @param {string} key
 * @returns {boolean}
 */
const isExplicit = (params, key) => Object.hasOwn(params, key) && params[key] !== undefined

/**
 * Whether the user actually set a NULLABLE option.
 *
 * `groupRemoteAssignor`'s documented default is `null` - "let the coordinator pick its first
 * configured assignor" - so `null` has to read as "not set", both for the classic rejection and
 * for the non-empty-string rule. Threading an optional config value that is `null` when absent
 * must not make a consumer unconstructible.
 * @param {object} params
 * @param {string} key
 * @returns {boolean}
 */
const isExplicitAndNotNull = (params, key) => isExplicit(params, key) && params[key] !== null

/**
 * Rejects a configuration that mixes options from the two group protocols, and a prefetch depth
 * this release does not implement.
 *
 * The broker owns the session timeout, the heartbeat interval and the assignment under the consumer
 * protocol, so accepting those options would silently ignore them; and a `maxPrefetchBatches` above
 * 1 is rejected rather than clamped, so a value whose semantics do not exist yet cannot freeze the
 * wrong contract when deeper prefetch lands.
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
 * @param {object} params the raw options object, before any default is applied
 * @returns {void}
 * @throws {KafkaJSNonRetriableError}
 */
const validateGroupProtocolOptions = (params) => {
  const groupProtocol = isExplicit(params, 'groupProtocol') ? params.groupProtocol : 'classic'

  if (groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaJSNonRetriableError('groupProtocol must be one of "classic" or "consumer"')
  }

  if (groupProtocol === 'consumer') {
    const offending = CLASSIC_ONLY_KEYS.filter((key) => isExplicit(params, key))

    if (offending.length) {
      throw new KafkaJSNonRetriableError(
        `${offending.join(', ')} cannot be set when groupProtocol=consumer`
      )
    }
  } else if (isExplicitAndNotNull(params, 'groupRemoteAssignor')) {
    throw new KafkaJSNonRetriableError(
      'groupRemoteAssignor cannot be set when groupProtocol=classic'
    )
  }

  if (
    isExplicitAndNotNull(params, 'groupRemoteAssignor') &&
    (typeof params.groupRemoteAssignor !== 'string' || params.groupRemoteAssignor.length === 0)
  ) {
    throw new KafkaJSNonRetriableError('Argument "groupRemoteAssignor" must be a non-empty string')
  }

  if (isExplicit(params, 'maxPrefetchBatches') && ![0, 1].includes(params.maxPrefetchBatches)) {
    throw new KafkaJSNonRetriableError(
      'maxPrefetchBatches must be 0 or 1; deeper prefetch is not supported yet'
    )
  }
}

/**
 * Reads a `disconnect()` argument: an options object with leaveGroup and timeout, or nothing.
 *
 * Anything that is not an object is ignored, exactly as kafkajs 2.2.4's `disconnect()` ignored
 * every argument: `process.on('SIGTERM', consumer.disconnect)` passes the signal name, and
 * rejecting it would surface as an unhandled rejection inside a signal handler.
 * @param {*} [options]
 * @returns {{ leaveGroup?: boolean, timeout?: number }|undefined} what to hand to the stop: `undefined` when
 *   `options` is absent (`null` included) or is not an object, so everything below sees an object
 *   or nothing
 * @throws {KafkaJSNonRetriableError} when `options` is an object whose `leaveGroup` is neither
 *   `undefined` nor a boolean
 * @throws {KafkaJSInvalidConfigurationError} when timeout is not an integer from 0 to 2147483647
 */
const parseDisconnectOptions = (options) => {
  if (options == null || typeof options !== 'object') {
    return undefined
  }

  const { leaveGroup, timeout } = options
  if (leaveGroup !== undefined && typeof leaveGroup !== 'boolean') {
    throw new KafkaJSNonRetriableError('Argument "leaveGroup" must be a boolean')
  }

  if (
    timeout !== undefined &&
    (!Number.isInteger(timeout) || timeout < 0 || timeout > 2147483647)
  ) {
    throw new KafkaJSInvalidConfigurationError(
      'Argument "timeout" must be an integer from 0 to 2147483647'
    )
  }

  return { leaveGroup, timeout }
}

/**
 * @param {Object} params
 * @param {import("../../types").Cluster} params.cluster
 * @param {import('../telemetry/factory').TelemetryFactory|null} [params.telemetry=null] private
 *   telemetry binding: its three public methods are added to the consumer, it resumes once a
 *   connect or run is usable, is suspended by crash cleanup only and joins the one close
 * @param {String} [params.groupId] required to subscribe and for every group offset API; a
 *                                consumer that only assigns partitions may omit it, and then keeps
 *                                its offsets private, never contacts a coordinator and defaults
 *                                `autoCommit` to false
 * @param {import('../../types').RetryOptions} [params.retry]
 * @param {import('../../types').Logger} params.logger
 * @param {import('../../types').PartitionAssigner[]} [params.partitionAssigners]
 * @param {number} [params.sessionTimeout=45000] Integer from 1 to 2147483647; classic only.
 * @param {number} [params.maxPollInterval=300000] The maximum time between two batches handed to
 *                                your handler, and the rebalance timeout sent on the wire. A
 *                                handler that exceeds it loses its partitions and the consumer
 *                                rejoins, as in the Java client's `max.poll.interval.ms`.
 * @param {number} [params.rebalanceTimeout] Deprecated alias for the wire rebalance timeout only.
 *                                It is sent as configured, but never lowers the poll deadline,
 *                                which stays at least 300000 ms.
 * @param {number} [params.heartbeatInterval=3000] Positive integer below sessionTimeout; classic only.
 * @param {number} [params.maxBytesPerPartition]
 * @param {number} [params.minBytes]
 * @param {number} [params.maxBytes]
 * @param {number} [params.maxWaitTimeInMs]
 * @param {number} [params.isolationLevel]
 * @param {boolean} [params.rackAwareAssignment=false] opt-in range rack matching; other assigners ignore it
 * @param {string} [params.rackId]
 * @param {boolean} [params.fetchSessions=false] Enable incremental Fetch sessions (KIP-227). The
 *   default is false, which preserves full requests.
 * @param {number} [params.requestTimeout=30000] The client's request timeout, which caps a session
 *   close that has no disconnect deadline.
 * @param {boolean} [params.checkCrcs=true] Verify the CRC32C checksum of every record batch and the
 *                                CRC-32 of every message of an old-format (magic 0 or 1) message
 *                                set received (Java's `check.crcs`). A mismatch halts the partition
 *                                like any corrupt batch (`consumer.partition_halted`, reason
 *                                `checksum`); its other partitions keep delivering.
 * @param {number} [params.maxDecompressedBatchBytes=1073741824] The most a record batch may
 *                                decompress to, in bytes, for every codec; it also sets a ceiling of
 *                                `max(1, floor(bytes / 512))` records per batch. A batch past
 *                                either halts the partition.
 * @param {String} [params.groupInstanceId=null] Static membership id (KIP-345). When set, this
 *                                consumer keeps its group slot across a `disconnect()`/reconnect
 *                                within `sessionTimeout` instead of triggering a rebalance, and
 *                                does not send LeaveGroup on a normal shutdown. A duplicate
 *                                `groupInstanceId` in the same group admits the new joiner and
 *                                fences the *existing* member instead (`FENCED_INSTANCE_ID`, code
 *                                82); the fenced consumer crashes without restarting rather than
 *                                loop against a fencing broker.
 * @param {InstrumentationEventEmitter} [params.instrumentationEmitter]
 * @param {boolean} [params.ownsCluster=true] private factory ownership; borrowed consumers never
 *                                disconnect shared transport or restart after a crash
 * @param {number} params.metadataMaxAge
 * @param {'classic'|'consumer'} [params.groupProtocol='classic'] The group membership protocol.
 *                                `'consumer'` (KIP-848) lets the coordinator compute the
 *                                assignment, so `partitionAssigners`, `heartbeatInterval` and
 *                                `sessionTimeout` are rejected with it.
 * @param {string|null} [params.groupRemoteAssignor=null] The server-side assignor to ask for under
 *                                the consumer protocol; `null` lets the coordinator choose.
 *                                Rejected under the classic protocol.
 * @param {0|1} [params.maxPrefetchBatches=0] How many fetch responses may be in flight ahead of the
 *                                batch being processed. Anything else is rejected rather than
 *                                clamped.
 *
 * @returns {import("../../types").Consumer}
 */
module.exports = (params) => {
  if (params.fetchSessions !== undefined && typeof params.fetchSessions !== 'boolean') {
    throw new KafkaJSNonRetriableError('fetchSessions must be a boolean')
  }
  validateGroupProtocolOptions(params)

  const {
    cluster,
    telemetry = null,
    groupId,
    ownsCluster = true,
    retry,
    logger: rootLogger,
    partitionAssigners = [roundRobin],
    sessionTimeout = 45000,
    maxPollInterval,
    rebalanceTimeout,
    heartbeatInterval = 3000,
    maxBytesPerPartition = 1048576, // 1MB
    minBytes = 1,
    maxBytes = 10485760, // 10MB
    maxWaitTimeInMs = 5000,
    isolationLevel = ISOLATION_LEVEL.READ_COMMITTED,
    rackId = '',
    rackAwareAssignment = false,
    checkCrcs = true,
    maxDecompressedBatchBytes = DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES,
    groupInstanceId = null,
    instrumentationEmitter: rootInstrumentationEmitter,
    metadataMaxAge,
    groupProtocol = 'classic',
    groupRemoteAssignor = null,
    maxPrefetchBatches = 0,
    fetchSessions = false,
    requestTimeout = 30000,
  } = params

  if (groupId !== undefined && (typeof groupId !== 'string' || groupId.length === 0)) {
    throw new KafkaJSNonRetriableError(GROUP_REQUIRED)
  }

  const logger = rootLogger.namespace('Consumer')
  const instrumentationEmitter = rootInstrumentationEmitter || new InstrumentationEventEmitter()
  const isConsumerProtocol = groupProtocol === 'consumer'

  // The coordinator computes the assignment under the consumer protocol, so there is nothing to
  // build and no protocol to select from an empty list.
  const assigners = isConsumerProtocol
    ? []
    : partitionAssigners.map((createAssigner) =>
        createAssigner({ groupId, logger, cluster, rackAware: rackAwareAssignment })
      )
  // The names the assigners declare must already be apart; what each one offers at join is
  // checked again where JoinGroup is written.
  AssignerOffers.declared(assigners)

  /** @type {Record<string, { fromBeginning?: boolean, resetPolicy?: object }>} */
  const topics = dictionary()
  /**
   * Names subscribed under the consumer protocol while their topic did not exist, so the cluster
   * could not register them as targets. The group registers each once the coordinator assigns it.
   * @type {Set<string>}
   */
  const unregisteredTopics = new Set()
  /**
   * Every subscription declaration for the life of this consumer: names, cloned patterns and the
   * policy each carried. A client-side pattern makes discovery re-evaluate it at metadata
   * refreshes; literal-only consumers keep their names in `topics`.
   */
  const declared = new Subscription()
  /** @type {string|null} the RE2 pattern a regex subscription sent, verbatim */
  let subscribedTopicRegex = null
  /** @type {{ fromBeginning: boolean, resetPolicy: object }|null} the options that subscription was made with */
  let regexSubscription = null
  let runner = null
  /** @type {ConsumerGroup} */
  let consumerGroup = null
  // Bumped on every stop() and disconnect() invocation (including the disconnect onCrash triggers
  // internally as part of its own cleanup), so onCrash can tell whether a *separate* stop happened
  // while it was still deciding whether to restart (e.g. a slow restartOnFailure callback).
  let stopGeneration = 0
  /**
   * Counts admitted `run()` calls, so a crash report can tell that an explicit run was admitted
   * while it was reported: that run supersedes the automatic restart. A call refused as already
   * running is not counted.
   */
  let runRequests = 0
  /**
   * The one pending automatic restart after a crash: its timer and the lifetime that crashed. The
   * object is the restart's identity, so a restart that was cancelled or superseded can tell. It
   * acquires nothing, so cancelling it has nothing of the restart to release.
   * @type {{ timer: ReturnType<typeof setTimeout>|null, crashed: ControlLifetime }|null}
   */
  let restart = null
  /**
   * The cleanup of the crash being reported, published before its first diagnostic and settled
   * once its stop, cluster disconnect and forced `loss` callback are done, before the restart
   * decision. Every public close joins it, so it returns only after that cleanup's transport and
   * registry work. `teardown` is its cluster disconnect once started; a later close leaves
   * DISCONNECT to it.
   * @type {{ promise: Promise<void>, loss?: import('./runner').ForcedLoss,
   *   teardown?: Promise<void> }|null}
   */
  let crashCleanup = null

  /**
   * Retires a forced crash's loss callback at a close's absolute deadline, if that is finite. The
   * wake is a timer even when the deadline has passed, so the callback is entered first.
   * @param {import('./runner').ForcedLoss|undefined} loss
   * @param {ConsumerOperation} operation the close; read for its deadline only
   * @returns {void}
   */
  const boundLoss = (loss, operation) => {
    if (!loss || operation.deadlineAt === Infinity) return
    const timer = setTimeout(loss.retire, Math.min(2147483647, Math.ceil(operation.remaining())))
    const clear = () => clearTimeout(timer)
    loss.promise.then(clear, clear)
  }

  /**
   * Cancels the pending crash restart, both while its timer is armed and while it waits for a close.
   * @returns {void}
   */
  const cancelRestart = () => {
    if (restart) clearTimeout(restart.timer)
    restart = null
  }

  /**
   * Records that a stop or disconnect was asked, which cancels the pending crash restart.
   * @returns {void}
   */
  const noteStop = () => {
    stopGeneration++
    cancelRestart()
  }
  /**
   * The close in progress. Concurrent disconnects join its whole cleanup, so the first call's
   * timeout and leave choice govern; it is cleared when the cleanup settles.
   * @type {{ operation: ConsumerOperation, promise: Promise<void> }|null}
   */
  let closing = null
  /** Counts every `disconnect()` call, joined or not, so a waiting caller can tell one was asked. */
  let closeRequests = 0
  /**
   * What the current explicit connection owns. An explicit disconnect marks it ending; the next
   * connect, run or start then begins a new one, so a close settling late never touches it.
   * @type {ControlLifetime}
   */
  let life = new ControlLifetime()

  const hasGroup = groupId !== undefined
  /**
   * The offsets and ledger of a consumer without a group, kept for the consumer's lifetime across
   * restarts and never registered on the cluster, so two such consumers cannot see each other.
   * @type {{ offsets: Record<string, object>, operations: OffsetOperations }|null}
   */
  const privateOffsets = hasGroup ? null : dictionary()
  const privateState = hasGroup
    ? null
    : { offsets: privateOffsets, operations: new OffsetOperations(privateOffsets) }
  /** @returns {OffsetOperations} the private ledger, or the group's shared one */
  const offsetOperations = () =>
    privateState ? privateState.operations : cluster.offsetOperations({ groupId })

  /**
   * The manual selection, or null: its normalized partitions and per-topic reset configuration.
   * Kept apart from `topics`, so `subscription()` stays empty for a manual consumer.
   * @type {{ partitions: {topic: string, partitions: number[]}[], configurations: Record<string, object> }|null}
   */
  let manual = null
  /** @type {Map<string, {topic: string, partition: number, offset: string}>} seeks queued before the first start */
  const queuedSeeks = new Map()
  /** The token of the current run, or null; each start, restart included, replaces it. */
  let runSlot = null
  /** Advances on every accepted selection change, so an older staged candidate cannot publish. */
  let selectionRevision = 0

  /**
   * @throws {KafkaJSNonRetriableError} when this consumer was built without a group
   * @returns {void}
   */
  const requireGroup = () => {
    if (!hasGroup) throw new KafkaJSNonRetriableError(GROUP_REQUIRED)
  }

  /**
   * The run identities and rebalance callback tables of this consumer's runs, current and retired.
   * The handler and callback stores are shared by every client in the process, so a store another
   * consumer set is ignored here and its calls count as calls from outside.
   * @type {WeakSet<object>}
   */
  const ownRuns = new WeakSet()

  /**
   * @returns {object|null} the calling handler's batch identity, when one of this consumer's runs
   *   set it; `null` otherwise, never `undefined`, so a default argument cannot read the store again
   */
  const ownHandler = () => {
    const identity = handlerContext.current()
    return identity && ownRuns.has(identity.runIdentity) ? identity : null
  }

  /**
   * @returns {object|null} the calling rebalance callback's invocation, when one of this consumer's
   *   runs made it; `null` otherwise, never `undefined`
   */
  const ownHook = () => {
    const record = RebalanceHooks.current()
    return record && ownRuns.has(record.owner) ? record : null
  }

  /**
   * Refuses a call made from a rebalance callback invocation that is settled, expired or retired.
   * @throws {Error} the callback's own refusal
   * @returns {void}
   */
  const refuseEndedCallback = () => {
    const refusal = RebalanceHooks.refusal(ownHook())
    if (refusal) throw refusal
  }

  /**
   * Refuses a call made from a handler of a run that has since been retired, or from a rebalance
   * callback invocation that is settled, expired or retired, before it can read or change a
   * replacement run's state. Detached callers, the current run's handlers, a current callback and
   * every handler or callback of another consumer pass.
   * @throws {Error} `CONSUMER_STOPPING` or the callback's own refusal
   * @returns {void}
   */
  const refuseRetiredCaller = () => {
    refuseEndedCallback()
    const identity = ownHandler()?.runIdentity
    if (identity && !identity.isCurrent()) throw consumerStoppingError()
  }

  /**
   * Opens the one deadline scope of a public call, captured at its entry before any lookup: it ends
   * at `retry.maxTotalTime` when that is set, at the calling rebalance callback's own deadline when
   * the call is made from one, and when a forced close retires the call or the calling handler's
   * run is retired. With none of these it never expires on its own, so an unset deadline keeps the
   * call's natural wait. The caller must `finish` it in a `finally`.
   * @param {Set<ConsumerOperation>} calls the in-flight set of the lifetime the call belongs to, so
   *   only that lifetime's forced close retires it
   * @param {boolean} [bounded=true] whether `retry.maxTotalTime` ends the call; false keeps only
   *   the lifetime, handler-run and rebalance-callback limits
   * @returns {ConsumerOperation} the call's scope
   */
  const beginCall = (calls, bounded = true) => {
    const invocation = ownHook()
    const identity = ownHandler()?.runIdentity
    const maxTotalTime = bounded ? retry?.maxTotalTime : undefined
    const operation = new ConsumerOperation({
      deadlineAt: Math.min(
        maxTotalTime == null ? Infinity : performance.now() + maxTotalTime,
        invocation?.context.deadlineAt ?? Infinity
      ),
      guard: () =>
        RebalanceHooks.refusal(invocation) ||
        (identity && !identity.isCurrent() ? consumerStoppingError() : null),
      onTimeout: (cause) =>
        markCallDeadline(
          new KafkaJSDeliveryTimeout('The consumer call exceeded retry.maxTotalTime', { cause })
        ),
    })
    calls.add(operation)
    return operation
  }

  /**
   * Runs a public call's work under its own deadline scope and releases the scope however it ends.
   * @template T
   * @param {(operation: ConsumerOperation) => T|Promise<T>} work the call's body
   * @param {ControlLifetime} [owned] the lifetime the call belongs to, the current one by default
   * @param {boolean} [bounded=true] whether `retry.maxTotalTime` ends the call
   * @returns {Promise<T>} the body's result, or the scope's refusal if it expired first
   * @throws {Error} the body's failure or the scope's refusal
   */
  const withinCall = async (work, owned = life, bounded = true) => {
    const { calls } = owned
    const operation = beginCall(calls, bounded)
    try {
      return await operation.wait(() => work(operation))
    } finally {
      calls.delete(operation)
      operation.finish()
    }
  }

  /**
   * Subscribed mode exists from the declaration on: a client pattern counts whether or not it
   * currently matches a topic, because matches are observations that come and go.
   * @returns {boolean} whether any topic, broker regex or client pattern is subscribed
   */
  const isSubscribed = () =>
    keys(topics).length > 0 || subscribedTopicRegex != null || declared.hasPatterns()

  /**
   * The generation and member id of this consumer's last completed join, or null before its
   * first. `groupMetadata()` reports the classic pair from here because the live classic
   * membership drops both when a generation is lost (a poll-interval overrun, UNKNOWN_MEMBER_ID),
   * and a classic group accepts a transactional offset commit carrying no generation and no member
   * id without fencing it. Java's classic consumer keeps its group metadata from the last join the
   * same way.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java
   * @see https://github.com/apache/kafka/blob/4.3/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/classic/ClassicGroup.java
   * @type {{ generationId: number, memberId: string }|null}
   */
  let lastJoin = null

  /**
   * Records the pair of the join that just completed. The runner calls it before `GROUP_JOIN`
   * is delivered, so a `kafkajs.consumer.group_join` subscriber and an `on()` listener both read
   * the new pair from `groupMetadata()`. A join of a run that has since been replaced records nothing.
   * @param {ConsumerGroup} group the group of the run that joined
   * @returns {void}
   */
  const recordJoin = (group) => {
    if (consumerGroup && consumerGroup === group) {
      lastJoin = { generationId: group.generationId, memberId: group.memberId }
    }
  }

  const groupTimeouts = resolveGroupTimeouts({
    maxPollInterval,
    rebalanceTimeout,
    sessionTimeout,
    heartbeatInterval,
    logger,
  })

  const rebalanceProtocol = isConsumerProtocol ? undefined : selectRebalanceProtocol(assigners)

  if (!isConsumerProtocol) {
    logger.info('Rebalance protocol selected', {
      groupId,
      rebalanceProtocol,
      assigners: assigners.map(({ name }) => name),
      reason: 'the highest protocol every configured assigner supports',
    })
  }

  /**
   * The resets this consumer owes the topics deleted and recreated while it was subscribed. Owned
   * here rather than on the ConsumerGroup or the OffsetManager because both of those are rebuilt -
   * the group on every crash restart, the manager on every sync - and a rebalance is exactly what
   * a recreation provokes. A crash restart unlinks them from the group's ledger and keeps them; a
   * user disconnect empties them.
   * @type {ResetObligations}
   */
  let pendingStart = Promise.resolve()

  /**
   * Returns the lifetime that serves a connect, run or start, beginning a new one when an explicit
   * disconnect has started on the current one, and subscribes it to the cluster's topic-recreation
   * event, at most once per lifetime. A recreation of any selected topic is recorded, and owed a
   * reset on the partitions this consumer holds at that moment (`ResetObligations#owe`): a
   * subscribed name, a client-pattern match, an assigned topic, or a name a broker-side pattern
   * resolved to. A partition whose position returns with an id the topic had before, after a late
   * answer of a broker that lags behind, owes nothing new. Called at construction and again from
   * connect(), run() and start(), so a consumer reused after disconnect() - including the restart onCrash schedules,
   * which reaches start() alone - re-arms rather than running with the reset silently inert.
   *
   * The handler body is wrapped in try/catch: it runs synchronously inside the cluster's
   * `emit()`, called from `BrokerPool#refreshMetadata` - an uncaught throw here would escape as
   * a metadata-refresh failure and could itself trigger a rebootstrap, turning a topic
   * recreation into a connection storm.
   * @returns {ControlLifetime} the lifetime now serving the caller
   */
  const acquireLife = () => {
    if (life.ending) life = new ControlLifetime(life.released ? life.obligations : undefined)
    const owned = life
    if (owned.removeListener) return owned

    owned.removeListener = cluster.onTopicRecreated(({ payload }) => {
      try {
        const { topic, topicId, previousTopicId } = payload

        // A broker-side pattern's matched names exist only as the targets it grew.
        if (
          !Object.hasOwn(topics, topic) &&
          !declared.desired.topicConfigurations.has(topic) &&
          !(manual && Object.hasOwn(manual.configurations, topic)) &&
          !(subscribedTopicRegex != null && cluster.targetTopics.has(topic))
        ) {
          return
        }

        // A manual assignment is held from assign() on, also while no run is live.
        const assigned = manual
          ? manual.partitions.find((row) => row.topic === topic)?.partitions
          : consumerGroup?.readPartitions(topic)
        const returning = consumerGroup?.offsetManager?.positionsLeftUnder(topic, topicId)
        owned.obligations.owe(
          topic,
          topicId,
          assigned?.filter((partition) => !returning?.has(partition))
        )
        // The next discovery then does not take the same recreation for another one.
        if (declared.observed.has(topic)) declared.observed.set(topic, topicId)
        offsetOperations().touchTopic(topic)
        consumerGroup && consumerGroup.invalidateTopic(topic, { previousTopicId, topicId })
      } catch (e) {
        logger.error(`Failed to handle topic recreation: ${e.message}`, {
          groupId,
          stack: e.stack,
          payload,
        })
      }
    })
    return owned
  }

  acquireLife()

  /**
   * Makes this consumer's subscription the default metadata scope of its cluster while it holds a
   * client-side pattern, so every refresh on the cluster asks for all topics and creates none.
   * Idempotent; a literal-only consumer, which may borrow its creator's cluster, registers nothing.
   * @returns {void}
   */
  const registerDiscoveryScope = () => {
    if (declared.hasPatterns()) cluster.useConsumerMetadataScope(declared)
  }

  /**
   * Gives the cluster's default scope back, only if this consumer registered it.
   * @returns {void}
   */
  const releaseDiscoveryScope = () => {
    if (declared.hasPatterns()) cluster.releaseConsumerMetadataScope(declared)
  }

  /**
   * Ends a lifetime when its explicit disconnect or disposal settles: its connect fence retires, and
   * its listener and debt are released. The discovery scope goes back only while no
   * replacement lifetime has begun, because a replacement registered the same declarations.
   * @param {ControlLifetime} owned the lifetime the close began on
   * @returns {void}
   */
  const endLife = (owned) => {
    owned.ending = true
    owned.fence.retire(consumerStoppingError())
    owned.release()
    if (life === owned) releaseDiscoveryScope()
  }

  /**
   * The wait a connect, run or start owes the close or crash cleanup that was already running
   * when it began, so it can never tear down the connection that replaces it: its cluster
   * disconnect, group-registry cleanup and a forced crash's loss callback finish first. A close
   * joins the crash cleanup it overlaps, so waiting for the close covers both. A forced close
   * bounds the wait by its own deadline; a plain one waits naturally, which is the order
   * `disconnect()` then `connect()` always had. A close's own failure is its caller's to see, not
   * the replacement's. A caller that is part of the run being closed (a handler or a rebalance
   * callback) does not wait, because that close is waiting for it; a CRASH listener or
   * `restartOnFailure` runs after its cleanup has settled. Returns null with nothing to wait for,
   * so the caller stays synchronous up to the lifetime it acquires and a `disconnect()` made right
   * after still retires it.
   * The caller passes the resolved value to `refuseLaterClose` before it acquires a lifetime.
   * @returns {Promise<number>|null} resolves, never rejects, when that close has settled, to the
   *   `disconnect()` count taken at this call
   */
  const earlierClose = () => {
    const earlier = closing ?? crashCleanup
    if (!earlier || ownHook() || ownHandler()) return null
    const asked = closeRequests
    return earlier.promise.catch(() => {}).then(() => asked)
  }

  /**
   * Refuses a caller that waited for a close when a `disconnect()` was asked meanwhile, joining
   * that close or starting a later one, because it was asked after the caller. Synchronous, so the
   * caller calls it in the same step that acquires its lifetime and no close can slip in between.
   * @param {number} asked the count `earlierClose` resolved to
   * @throws {Error} `CONSUMER_STOPPING` when a `disconnect()` was asked since
   * @returns {void}
   */
  const refuseLaterClose = (asked) => {
    if (closeRequests !== asked) throw consumerStoppingError()
  }

  /**
   * @type {import("../../types").Consumer["connect"]}
   * @throws {Error} `CONSUMER_STOPPING` from a handler of a retired run, when a `disconnect()` was
   *   asked while it waited for an earlier close, or when a close ended this connect's lifetime
   *   before it completed; no `CONNECT` is published then
   */
  const connect = async () => {
    refuseRetiredCaller()
    const waiting = earlierClose()
    if (waiting) refuseLaterClose(await waiting)
    const owned = acquireLife()
    registerDiscoveryScope()
    await cluster.connect({ fence: owned.fence })
    owned.fence.check()
    telemetry?.resume()
    instrumentationEmitter.emit(CONNECT)
  }

  /**
   * Stops the runner and disconnects the cluster, for `disconnect()` and for the crash handler.
   * A user disconnect ends the consumer, so its reset obligations are emptied. A crash restart
   * unlinks them and keeps them: the topics still owe those resets to the group it builds next.
   * A close and a crash cleanup that overlap emit one DISCONNECT: a close admitted before the
   * crash cleanup's disconnect starts owns the disconnect, and a later close only bounds it.
   * @param {{ leaveGroup?: boolean }} [stopOptions]
   * @param {{ keepResets?: boolean, cleanup?: object }} [shutDownOptions] `true` and the crash's
   *   cleanup record for the crash handler, whose disconnect keeps the cluster's setup state
   * @param {ConsumerOperation} [operation] the close that bounds this shutdown; absent for the
   *   crash handler, which waits naturally
   * @returns {Promise<{ promise: Promise<void> }|undefined>} for the crash handler, the close it
   *   left the disconnect to, which its report then waits for
   */
  const shutDown = async (stopOptions, { keepResets = false, cleanup } = {}, operation) => {
    if (keepResets) telemetry?.suspend()
    noteStop()
    const owned = life

    try {
      if (operation) {
        if (!(await closeWithin(operation, stopOptions, owned))) return
      } else {
        await stopShared(stopOptions)
        if (closing) return closing
        let spent = false
        if (drainingLookups.size > 0) {
          spent = await drainLookups()
          if (closing) return closing
        }
        const disconnectOptions = { preserveSetupState: true, ...(spent && { drainTimeout: 0 }) }
        // Published before its diagnostic and transport run, so a close they start joins it.
        const teardown = Promise.resolve().then(async () => {
          logger.debug('consumer has stopped, disconnecting', { groupId })
          if (ownsCluster) await cluster.disconnect(disconnectOptions)
        })
        cleanup.teardown = teardown
        await teardown
      }
      instrumentationEmitter.emit(DISCONNECT)
    } catch (e) {
      logger.error(`Caught error when disconnecting the consumer: ${e.message}`, {
        stack: e.stack,
        groupId,
      })
      throw e
    } finally {
      if (keepResets) owned.obligations.unlink()
      else endLife(owned)
    }
  }

  /**
   * The stop and the cluster teardown of one close, under that close's operation. At its deadline,
   * or at once for zero, the close is forced in one synchronous step: the captured run is retired
   * (its stop, timers, rounds, hooks and waits end, and later commits and heartbeats of its
   * handlers are refused), the public calls in flight are retired, and the connections close
   * without draining. The close then resolves once that run is uninstalled and the connections have
   * closed, whatever failed on the way; what a forced close settles claims no remote outcome,
   * because a transmitted commit can still apply.
   * @param {ConsumerOperation} operation the close scope
   * @param {{ leaveGroup?: boolean }} [stopOptions]
   * @param {ControlLifetime} owned the lifetime this close ends; its calls and connect are retired
   * @returns {Promise<boolean>} whether this close owns the DISCONNECT: false when a crash
   *   cleanup it overlaps had already started its disconnect and that disconnect succeeded;
   *   rejects only for an ordinary failure of a close that was not forced
   */
  const closeWithin = async (operation, stopOptions, owned) => {
    const captured = runner
    // A disconnect the crash cleanup already started owns DISCONNECT; this close only bounds it.
    const joined = crashCleanup?.teardown
    /** @type {Promise<void>[]} every cluster disconnect this close made, in order */
    const transport = []
    let lastDrain = null
    /** Starts one cluster disconnect; a shorter one reaches the drains the earlier one started. */
    const disconnectCluster = (drainTimeout) => {
      if (!ownsCluster) return
      lastDrain = drainTimeout
      const call = cluster.disconnect(...(drainTimeout === undefined ? [] : [{ drainTimeout }]))
      call.catch(() => {})
      transport.push(call)
    }
    let forced = false
    const unregister = operation.register(() => {
      forced = true
      captured?.retire(consumerStoppingError())
      for (const lookup of [...drainingLookups]) lookup.retire(consumerStoppingError())
      owned.retire(consumerStoppingError())
      if (restart?.crashed === owned) cancelRestart()
      if (transport.length === 0 || lastDrain !== 0) disconnectCluster(0)
    })

    try {
      await stopShared(stopOptions, operation).catch((error) => {
        if (!forced) throw error
      })
      let spent = false
      if (!forced && drainingLookups.size > 0) {
        // `drainLookups` never rejects: only the forced close's retirement ends this wait early.
        spent = await operation.wait(drainLookups).catch(() => false)
      }
      logger.debug('consumer has stopped, disconnecting', { groupId })
      const { deadlineAt } = operation
      if (transport.length === 0)
        disconnectCluster(spent ? 0 : deadlineAt === Infinity ? undefined : operation.remaining())
      const results = await Promise.allSettled(transport)
      // Covers the crash cleanup it overlaps, never the crash report, which may await this close.
      await crashCleanup?.promise
      const failure = results.find(({ status }) => status === 'rejected')
      if (failure && !forced) throw failure.reason
      if (failure)
        logger.warn('Disconnecting the cluster failed', { error: describeThrown(failure.reason) })
      // That disconnect emitted DISCONNECT only if it succeeded; it has settled by now.
      const crashFailed = await joined?.then(() => false).catch(() => true)
      return !joined || crashFailed
    } finally {
      unregister()
    }
  }

  /**
   * Starts the one close of this consumer, or joins the one in progress. The first call captures
   * the deadline from its `timeout` (none when omitted) and its leave choice; a later call, with
   * or without options, neither renews nor shortens them. The close is published before its body
   * runs, so a call made from a log sink or telemetry inside that body joins it.
   * @param {{ leaveGroup?: boolean, timeout?: number }|undefined} options the validated options
   * @returns {Promise<void>} the shared close
   */
  const closeShared = (options) => {
    closeRequests++
    if (closing) {
      noteStop()
      return closing.promise
    }

    const timeout = options?.timeout
    const operation = new ConsumerOperation({
      deadlineAt: timeout === undefined ? Infinity : performance.now() + timeout,
    })
    boundLoss(crashCleanup?.loss, operation)
    const { promise, resolve, reject } = deferred()
    const record = {
      operation,
      promise: promise.finally(() => {
        if (closing === record) closing = null
        operation.finish()
      }),
    }
    closing = record
    const body = async () => {
      // Runs concurrently with the core close and never shortens or extends its budget.
      const finalTelemetry =
        telemetry?.close({
          deadline: operation.deadlineAt,
          remaining: () => operation.remaining(),
          zero: timeout === 0,
        }) ?? null
      life.ending = true
      const cleanup = shutDown(options, {}, operation)
      await (finalTelemetry ? cleanup.finally(() => finalTelemetry) : cleanup)
    }
    body().then(resolve, reject)
    return record.promise
  }

  /**
   * A callback cannot wait for its own run to drain. Other callers retain the full cleanup promise.
   * @param {Promise<void>} cleanup
   * @returns {Promise<void>|undefined} the pending cleanup for outside callers
   */
  const awaitCleanup = (cleanup) => {
    const hook = ownHook()
    if (!hook && !handlerContext.isActive(ownHandler()?.runIdentity)) return cleanup
    cleanup.catch((e) => {
      const source = hook ? 'rebalance callback' : 'handler'
      logger.error(`Caught error while stopping from a ${source}: ${e.message}`, {
        stack: e.stack,
        groupId,
      })
    })
  }

  /**
   * Stops the consumer and disconnects the cluster. `leaveGroup` (KIP-1092) overrides whether the
   * member leaves its group: `true` removes it at once, whatever its kind, `false` keeps it in the
   * group until its session expires, and `undefined` is the default (a dynamic member leaves, a
   * static one stays). A call that joins a stop already in flight keeps the first caller's choice.
   * Crashes and restarts always use the default, and so does a call whose argument is not an
   * options object.
   *
   * The first concurrent call governs the whole close, `timeout` included: with `timeout` (ms,
   * integer 0 to 2147483647) the close is bounded, and at the deadline the captured run is retired
   * and the call resolves after the connections close; zero starts no final commit or leave, and
   * omitted keeps the natural wait. A transmitted commit can still apply after the deadline.
   *
   * @type {import("../../types").Consumer["disconnect"]}
   * @param {{ leaveGroup?: boolean, timeout?: number }} [options]
   * @throws {KafkaJSNonRetriableError} before anything is stopped, when `options` is an object
   *   whose `leaveGroup` is neither `undefined` nor a boolean
   * @throws {KafkaJSInvalidConfigurationError} before anything is stopped, when `timeout` is not an
   *   integer from 0 to 2147483647
   * @throws {Error} `CONSUMER_STOPPING` from a handler of a retired run, before anything is stopped
   */
  const disconnect = async (options) => {
    refuseRetiredCaller()
    const parsed = parseDisconnectOptions(options)
    // Option getters are user code and may have retired the calling run meanwhile.
    refuseRetiredCaller()
    const cleanup = closeShared(parsed)
    return awaitCleanup(cleanup)
  }

  /**
   * The stop in flight and the run it stops, or null once it has settled.
   * @type {{ target: Runner|null, promise: Promise<void> }|null}
   */
  let stopping = null

  /**
   * Membership coordinator lookups whose graceful stop deferred physical lease release while
   * already-admitted calls remain in flight; drained before cluster disconnect and retired on
   * forced close.
   * @type {Set<import('./coordinatorLookup')>}
   */
  const drainingLookups = new Set()

  /**
   * Waits, for at most `requestTimeout`, for the coordinator calls of stopped runs that a caller
   * still waits for (a commit admitted before the stop, a heartbeat already written), then
   * releases those runs' coordinator leases. A call whose caller has left (a retired round's
   * JoinGroup, a heartbeat the stop refused before its write) is not waited for: the cluster
   * disconnect that follows closes its connection at once. When the bound passes, or the lookup's
   * own stop bound gave up on a call (`enforceRequestTimeout: false`), logs how many calls are
   * left behind and reports that the bound is spent: the cluster disconnect that follows must
   * close at once, not wait for them again.
   * @returns {Promise<boolean>} whether a call was left unanswered; never rejects
   */
  const drainLookups = async () => {
    const lookups = [...drainingLookups]
    const pending = await Promise.all(lookups.map((lookup) => lookup.drain(requestTimeout)))
    for (const lookup of lookups) {
      lookup.release(consumerStoppingError(), { immediate: true })
      drainingLookups.delete(lookup)
    }
    const abandoned = pending.reduce((sum, count) => sum + count, 0)
    if (abandoned > 0) {
      logger.warn('Disconnecting with coordinator requests still in flight', {
        groupId,
        abandoned,
        timeout: requestTimeout,
      })
    }
    return abandoned > 0
  }

  /**
   * Tracks a stopped run's coordinator lookup until its deferred in-flight lease work drains.
   * @param {import('./coordinatorLookup')|null|undefined} lookup
   * @returns {void}
   */
  const trackDrainingLookup = (lookup) => {
    if (!lookup?.hasUnanswered) return
    drainingLookups.add(lookup)
    lookup.drain().then((unanswered) => {
      if (unanswered === 0) drainingLookups.delete(lookup)
    })
  }

  /**
   * Whether a stopped classic run ended without telling the assigners to forget their state,
   * because its close deadline cut its stop or had passed before the stop began; the next classic
   * run tells them before its first join, and a manual-assignment run in between leaves it owed.
   */
  let assignersOwed = false

  /**
   * The one stop of the current run, shared by every caller. It is published before its body
   * runs, so a caller reentering from a log sink or a listener joins it, and it is keyed by the
   * run it stops: a replacement run gets its own stop.
   * @param {{ leaveGroup?: boolean }} [options] the first caller's leave choice
   * @param {ConsumerOperation} [operation] the close that bounds the stop, absent for a natural wait
   * @returns {Promise<void>}
   */
  const stopShared = (options, operation) => {
    const target = runner
    if (stopping?.target === target) return stopping.promise
    const { promise, resolve, reject } = deferred()
    const record = {
      target,
      promise: promise.finally(() => {
        if (stopping === record) stopping = null
      }),
    }
    stopping = record
    stopRun(target, options, operation).then(resolve, reject)
    return record.promise
  }

  /**
   * Stops one run. The factory's references are cleared, and STOP emitted, only while they are
   * still that run's, so a replacement started meanwhile is never touched by an old stop.
   * @param {Runner|null} target the run to stop
   * @param {{ leaveGroup?: boolean }} [options]
   * @param {ConsumerOperation} [operation]
   * @returns {Promise<void>}
   */
  const stopRun = async (target, options, operation) => {
    runSlot = null
    try {
      if (target) {
        try {
          await target.stop(options, operation)
        } finally {
          trackDrainingLookup(target.consumerGroup?.coordinatorLookup)
        }
        if (target.assignersOwed) assignersOwed = true
        if (runner === target) {
          runner = null
          consumerGroup = null
          declared.retireRun()
          life.obligations.releaseAssignment()
          instrumentationEmitter.emit(STOP)
        }
      }

      logger.info('Stopped', { groupId })
    } catch (e) {
      logger.error(`Caught error when stopping the consumer: ${e.message}`, {
        stack: e.stack,
        groupId,
      })

      throw e
    }
  }

  /**
   * Every call bumps the stop generation, even when it joins an in-flight stop, so a crash
   * handler deciding whether to restart can tell that the user asked for a stop meanwhile. It takes
   * no options: only `disconnect()` can override how the member leaves its group. A call from a
   * handler of a retired run rejects with `CONSUMER_STOPPING` and changes nothing, so it cannot end
   * the replacement run.
   * @type {import("../../types").Consumer["stop"]}
   */
  const stop = () => {
    try {
      refuseRetiredCaller()
    } catch (error) {
      return Promise.reject(error)
    }
    noteStop()
    return awaitCleanup(stopShared()) ?? Promise.resolve()
  }

  /**
   * Ends a consumer that borrows its creator's cluster (see `disposeConsumer`): requests the stop
   * first, so a start that is still connecting joins nothing, then waits for that start to settle;
   * then gives up what it registered on the cluster, the topic-recreation listener and its reset
   * obligations. Unlike `disconnect()` it leaves the cluster connected, because the cluster is
   * shared with the operations around it. The consumer is not reused. Idempotent. The listener is
   * released even when the stop fails, and the failure is rethrown.
   * @returns {Promise<void>}
   */
  const dispose = async () => {
    noteStop()
    const owned = life
    owned.ending = true

    try {
      await Promise.all([stopShared(), pendingStart])
    } finally {
      endLife(owned)
    }
  }

  /**
   * Declares a call that holds a client-side pattern, or follows one, and evaluates the
   * declarations against one all-topic metadata refresh. The cluster's targets become empty: while
   * a pattern is declared every refresh asks for all topics and creates none. A failure puts the
   * declarations back as they were.
   * @param {Array<string|RegExp>} subscriptions the validated names and patterns of the call
   * @param {{kind: string, durationMs?: number}} policy the call's normalized reset policy
   * @param {ControlLifetime} owned the lifetime the call began under; once its close is forced the
   *   refresh stops, nothing reconnects and the targets are not replaced
   * @returns {Promise<void>}
   * @throws {Error} the refresh's own failure, or the close's refusal
   */
  const declarePatterns = async (subscriptions, policy, owned) => {
    const checkpoint = declared.checkpoint()
    declared.add({ topics: subscriptions, policy })
    cluster.useConsumerMetadataScope(declared)

    try {
      await cluster.refreshMetadata({
        fence: owned.fence,
        metadataScope: declared,
        onMetadata: (metadata) => declared.evaluate(metadata),
      })
      const replaced = await cluster.resetTargetTopics([], {
        isCurrent: () => !owned.fence.closed,
      })
      if (!replaced) owned.fence.check()
    } catch (error) {
      declared.restore(checkpoint)
      if (!declared.hasPatterns()) cluster.releaseConsumerMetadataScope(declared)
      throw error
    }

    logger.debug('Subscription based on RegExp', {
      groupId,
      patterns: subscriptions.filter((entry) => entry instanceof RegExp).map(String),
      matchedTopics: declared.desired.names,
    })
  }

  /**
   * Refuses an API that no rebalance callback may call, even a current one, because it would
   * replace the run that is waiting for that callback; a retired or expired caller is refused first.
   * @param {string} api the public method name, for the message
   * @returns {void}
   * @throws {KafkaJSNonRetriableError} when called from inside a rebalance callback
   * @throws {Error} `CONSUMER_STOPPING` or the callback refusal from a retired caller
   */
  const refuseFromHook = (api) => {
    refuseRetiredCaller()
    if (ownHook()) {
      throw new KafkaJSNonRetriableError(
        `consumer#${api} cannot be called from a rebalance callback`
      )
    }
  }

  /**
   * A subscription that reaches the cluster belongs to the control lifetime it starts under: once a
   * forced close retires that lifetime, the call stops, so it neither reconnects nor changes the
   * targets afterwards.
   * @type {import("../../types").Consumer["subscribe"]}
   * @throws {Error} `CONSUMER_STOPPING` from a handler of a retired run, or when a forced close
   *   ended the call's lifetime meanwhile
   */
  const subscribe = async (subscription = {}) => {
    refuseFromHook('subscribe')
    requireGroup()
    const { topic, topics: subscriptionTopics, regex } = subscription
    const resetPolicy = normalizeResetPolicy(subscription)
    const fromBeginning = resetPolicy.kind === 'earliest'

    if (consumerGroup) {
      throw new KafkaJSNonRetriableError('Cannot subscribe to topic while consumer is running')
    }

    if (manual) {
      throw new KafkaJSNonRetriableError(
        'Cannot subscribe while a manual assignment is active; call unsubscribe() first'
      )
    }

    const wantsRegex = isExplicit(subscription, 'regex')
    const wantsNames = topic != null || subscriptionTopics != null

    // The combination rule comes first, so a call that is wrong several ways reports the thing the
    // user has to change: you subscribe one way or the other, not both.
    if (
      (wantsRegex && (wantsNames || keys(topics).length > 0 || declared.hasPatterns())) ||
      (wantsNames && subscribedTopicRegex != null)
    ) {
      throw new KafkaJSNonRetriableError('Subscribe to topics or to a regex, not both')
    }

    if (wantsRegex) {
      if (!isConsumerProtocol) {
        throw new KafkaJSNonRetriableError(
          "A regex subscription requires groupProtocol: 'consumer'"
        )
      }

      if (typeof regex !== 'string' || regex.length === 0) {
        throw new KafkaJSNonRetriableError('Argument "regex" must be a non-empty string')
      }

      // Sent to the coordinator verbatim: RE2 is the broker's dialect, not JavaScript's, so there
      // is nothing this client can usefully validate about the pattern itself.
      subscribedTopicRegex = regex
      regexSubscription = { fromBeginning, resetPolicy }
      cluster.useBrokerRegex(true)
      return
    }

    if (!topic && !subscriptionTopics) {
      throw new KafkaJSNonRetriableError('Missing required argument "topics"')
    }

    if (subscriptionTopics != null && !Array.isArray(subscriptionTopics)) {
      throw new KafkaJSNonRetriableError('Argument "topics" must be an array')
    }

    const subscriptions = subscriptionTopics || [topic]

    for (const subscription of subscriptions) {
      if (typeof subscription !== 'string' && !(subscription instanceof RegExp)) {
        throw new KafkaJSNonRetriableError(
          `Invalid topic ${subscription} (${typeof subscription}), the topic name has to be a String or a RegExp`
        )
      }
    }

    const owned = acquireLife()
    if (!subscriptions.some((entry) => entry instanceof RegExp) && !declared.hasPatterns()) {
      declared.add({ topics: subscriptions, policy: resetPolicy })
      for (const t of subscriptions) {
        topics[t] = { fromBeginning, resetPolicy }
      }

      try {
        await cluster.addMultipleTargetTopics(subscriptions, { fence: owned.fence })
        for (const name of subscriptions) unregisteredTopics.delete(name)
      } catch (error) {
        if (!isConsumerProtocol || error.type !== 'UNKNOWN_TOPIC_OR_PARTITION') throw error
        for (const name of subscriptions) unregisteredTopics.add(name)
      }
      return
    }

    await declarePatterns(subscriptions, resetPolicy, owned)
  }

  /**
   * @type {import("../../types").Consumer["run"]}
   * @throws {Error} `CONSUMER_STOPPING` from a handler of a retired run, or when a `disconnect()`
   *   was asked while it waited for an earlier close
   * @throws {KafkaJSNonRetriableError} from a rebalance callback, or for an invalid
   *   `rebalanceListener` (a manual consumer, a missing group, a non-object, a non-function hook)
   */
  const run = async (runOptions = {}) => {
    refuseFromHook('run')
    const {
      autoCommitInterval = null,
      autoCommitThreshold = null,
      eachBatchAutoResolve = true,
      partitionsConsumedConcurrently: concurrency = 1,
      eachBatch = null,
      eachMessage = null,
      rebalanceListener,
    } = runOptions
    // Presence, not truthiness: a consumer without a group commits nothing unless told otherwise,
    // and is refused when it asks to.
    const autoCommit = runOptions.autoCommit === undefined ? hasGroup : runOptions.autoCommit
    if (!hasGroup && autoCommit) {
      throw new KafkaJSNonRetriableError(
        'autoCommit requires a groupId; a consumer without a group keeps its offsets private'
      )
    }

    const listener = RebalanceHooks.validate(
      rebalanceListener,
      manual ? 'manual' : groupProtocol,
      hasGroup
    )
    // The worker pool's own RangeError for an invalid count, before this call changes any state.
    seq(concurrency)
    const waiting = earlierClose()
    if (waiting) {
      // An explicit run supersedes a pending automatic restart, even one waiting on the same close.
      if (!consumerGroup) cancelRestart()
      refuseLaterClose(await waiting)
    }
    acquireLife()

    if (consumerGroup) {
      logger.warn('consumer#run was called, but the consumer is already running', { groupId })
      return
    }

    /** The classic member id a crash by a round's join deadline hands to the restart. */
    let retainedMemberId = null

    /**
     * Builds and publishes a run, then starts it. An explicit run is admitted only once its group
     * and runner are built: it then supersedes the crash being reported and any restart published
     * meanwhile, and a construction that throws leaves the consumer and its pending restart as they were.
     * @param {Function} onCrash the crash handler the run reports to
     * @param {boolean} [explicit=false] whether a public `run()` starts it
     * @returns {Promise<void>}
     */
    const start = async (onCrash, explicit = false) => {
      const owned = acquireLife()
      const startGeneration = stopGeneration

      registerDiscoveryScope()
      const discovering = declared.hasPatterns()

      const token = {}
      runSlot = token
      selectionRevision++
      const runIdentity = { isCurrent: () => runSlot === token }
      ownRuns.add(runIdentity)
      // Taken before the first await, so a crash restart cannot replay a queued seek.
      const seeks = [...queuedSeeks.values()]
      queuedSeeks.clear()

      const group = new ConsumerGroup({
        logger: rootLogger,
        topics: manual
          ? manual.partitions.map(({ topic }) => topic)
          : discovering
            ? declared.desired.names
            : keys(topics),
        topicConfigurations: manual
          ? manual.configurations
          : discovering
            ? Subscription.configurationsOf(declared.desired)
            : topics,
        subscription: discovering ? declared : null,
        manual: manual ? manual.partitions : null,
        runIdentity,
        privateOffsets: privateState?.offsets,
        retry,
        cluster,
        groupId,
        assigners,
        sessionTimeout: groupTimeouts.sessionTimeout,
        rebalanceTimeout: groupTimeouts.rebalanceTimeout,
        // The classic membership owns the heartbeat cadence and the timer reads it from there, so
        // without this line every classic consumer would silently drop to the membership's own
        // 3000 ms default whatever the user configured.
        heartbeatInterval: groupTimeouts.heartbeatInterval,
        maxBytesPerPartition,
        minBytes,
        maxBytes,
        maxWaitTimeInMs,
        instrumentationEmitter,
        isolationLevel,
        rackId,
        checkCrcs,
        maxDecompressedBatchBytes,
        fetchSessions,
        requestTimeout,
        groupInstanceId,
        retainedMemberId,
        rebalanceProtocol,
        groupProtocol,
        groupRemoteAssignor,
        subscribedTopicRegex,
        regexSubscription,
        unregisteredTopics,
        maxPrefetchBatches,
        metadataMaxAge,
        autoCommit,
        autoCommitInterval,
        autoCommitThreshold,
        operations: offsetOperations(),
        obligations: owned.obligations,
        rebalanceListener: listener,
      })
      if (group.rebalanceHooks) ownRuns.add(group.rebalanceHooks)
      for (const seekEntry of seeks) group.seek(seekEntry)

      // A background chain and the fetch loop can both await one failed chain: the run reports
      // its crash once, so the crash policy and its restart decision run once.
      let crashReport = null
      const created = new Runner({
        logger: rootLogger,
        consumerGroup: group,
        instrumentationEmitter,
        heartbeatInterval: groupTimeouts.heartbeatInterval,
        maxPollInterval: groupTimeouts.pollDeadline,
        sessionTimeout: groupTimeouts.sessionTimeout,
        retry,
        autoCommit,
        eachBatchAutoResolve,
        eachBatch,
        eachMessage,
        onCrash: (error, claim) => (crashReport ??= onCrash(error, owned, startGeneration, claim)),
        onJoinComplete: () => recordJoin(group),
        concurrency,
        maxPrefetchBatches,
      })
      consumerGroup = group
      runner = created
      retainedMemberId = null
      if (explicit) {
        runRequests++
        cancelRestart()
      }

      // Logged once the run is published, so a run(), stop() or disconnect() from the sink finds it.
      logger.info('Starting', { groupId })
      const startedRunner = runner
      // Outside any handler or callback store: the owed assigner clear, the runner and the work they
      // start must not inherit the authority of whoever called run().
      const started = handlerContext.run(null, () =>
        RebalanceHooks.outside(() => {
          // After the runner is published: an assigner that stops or disconnects the consumer from
          // this callback latches that runner, so its start joins nothing.
          if (assignersOwed && group.kind === 'classic') {
            assignersOwed = false
            try {
              group.clearAssignerState()
            } catch (e) {
              logger.error('Error while clearing the assigner state', {
                groupId,
                error: describeThrown(e),
              })
            }
          }
          return startedRunner.start()
        })
      )
      pendingStart = started.catch(() => {})
      await started
      if (
        runner === startedRunner &&
        consumerGroup === group &&
        runSlot === token &&
        startedRunner.running &&
        !startedRunner.stopRequested &&
        !owned.fence.closed &&
        closing === null
      )
        telemetry?.resume()
    }

    /**
     * Restarts the run once the crash's restart timer fires. A close that a CRASH listener started
     * finishes its cluster and group cleanup first, as for a public connect or run. A stop, a
     * forced or expired close of the crashed connection, or an explicit run supersedes the restart,
     * so it is dropped unless it is still the pending one and no run exists.
     * @param {Function} onCrash the crash handler the new run reports to
     * @param {{ crashed: ControlLifetime }} pending the restart's identity
     * @returns {Promise<void>}
     */
    const restartAfterCrash = async (onCrash, pending) => {
      const waiting = earlierClose()
      if (waiting) await waiting
      if (restart !== pending || pending.crashed.forced) return
      restart = null
      if (!consumerGroup) start(onCrash)
    }

    /**
     * Reports a run's crash: cleans the run up, decides on a restart (the error's retriability,
     * `restartOnFailure`, and the fatal membership errors that override it), emits `CRASH` and arms
     * the restart. A stop or disconnect asked at any time after the run started - before this
     * handler ran included - cancels the restart, and so does an explicit `run()` admitted while the
     * crash is reported, even from its log line or its CRASH listener: that run owns the consumer.
     * The restart is published before its delay is read and its log line, so a call made from
     * either finds it.
     * @param {Error} e what the run failed with
     * @param {ControlLifetime} owned the lifetime the run belongs to
     * @param {number} startGeneration `stopGeneration` when the run started
     * @param {{ forced?: boolean, loss?: import('./runner').ForcedLoss }} [claim] `forced` when a
     *   fatal deadline retired the run while a handler may still run: such a crash never restarts.
     *   Every crash joins a close already in progress instead of tearing down beside it, and
     *   leaves the disconnect to a close admitted while it stops; either way it is reported only
     *   after that close. Its cleanup also waits for
     *   `loss`, the close callback the claim delivered, which the first close's deadline retires
     *   early.
     * @returns {Promise<void>}
     */
    const onCrash = async (e, owned, startGeneration, { forced = false, loss } = {}) => {
      const admitted = !owned.fence.closed
      // Published before the first diagnostic, so a close that diagnostic starts joins the cleanup.
      const cleaned = admitted ? { ...deferred(), loss } : null
      if (cleaned) {
        crashCleanup = cleaned
        if (closing) boundLoss(loss, closing.operation)
      }
      const settleCleanup = () => {
        cleaned?.resolve()
        if (crashCleanup === cleaned) crashCleanup = null
      }
      let joining = null
      const { deepest: originalCause, recreated } = walkCauses(e)
      const crashStopGeneration = startGeneration + 1
      const runsBefore = runRequests

      // Cleaning up must never suppress the CRASH event: it is the only supervision signal a
      // user gets, because consumer.run() has already resolved by the time the runner dies.
      // shutDown() already logs this failure itself (and rethrows), so there is nothing
      // further to log here; just make sure it cannot stop the CRASH event from firing.
      try {
        logger.error(`Crash: ${e.name}: ${e.message}`, {
          groupId,
          retryCount: e.retryCount,
          stack: e.stack,
        })

        if (!admitted) {
          logger.warn('A run of a closed connection crashed late; nothing more is done for it', {
            groupId,
          })
          return
        }

        // The restart rejoins under the id the expired round held, read before the shutdown forgets it.
        if (isJoinDeadline(originalCause)) retainedMemberId = consumerGroup?.retainableMemberId()

        if (e.name === 'KafkaJSConnectionClosedError') {
          cluster.removeBroker({ host: e.host, port: e.port, source: failureSourceOf(e) })
        }
        // Read after the diagnostic: a crash joins a close admitted before or during it, for one
        // stop and one teardown. That close joins this cleanup, so it is awaited only after.
        joining = closing
        if (!joining) joining = await shutDown(undefined, { keepResets: true, cleanup: cleaned })
      } catch {
      } finally {
        if (loss) await loss.promise.catch(() => {})
        settleCleanup()
      }
      if (joining) await joining.promise.catch(() => {})

      const isErrorRetriable =
        e.name === 'KafkaJSNumberOfRetriesExceeded' || originalCause?.retriable === true

      let shouldRestart = isErrorRetriable
      if (retry && retry.restartOnFailure) {
        // The user callback is authoritative for every terminal death, retriable or not.
        try {
          shouldRestart = await retry.restartOnFailure(e)
        } catch (callbackError) {
          shouldRestart = true
          logger.error(
            'Caught error when invoking user-provided "restartOnFailure" callback. Defaulting to restarting.',
            { error: describeThrown(callbackError), cause: e.message || e, groupId }
          )
        }
      }

      const boundedFatal = membershipCrashFatal(e)
      const cannotRestart =
        boundedFatal !== undefined
          ? isFencedInstance(e) || (isConsumerProtocol && boundedFatal)
          : isFencedInstance(e) || (isConsumerProtocol && isConsumerProtocolFatal(e))
      if (!isHandlerCrash(e) && cannotRestart) {
        // A fenced static member (82) has been evicted by a duplicate groupInstanceId elsewhere,
        // and a fatal membership error - unsupported assignor, invalid subscription regex,
        // unreleased instance id, group at capacity, a revoked group ACL, a malformed request, a
        // cluster without the consumer protocol - will answer the same way to every rejoin. Both
        // override restartOnFailure, unlike every other terminal error. The predicate is the
        // error contract's own consumer-protocol set, so the CRASH event's `restart` flag agrees
        // with the verdict that produced it.
        shouldRestart = false
      }

      // A recreated topic has its own offsets: the application reconciles them before it starts
      // the consumer again, so no restart policy may resume it.
      if (recreated) shouldRestart = false

      if (!ownsCluster) shouldRestart = false
      // Two handlers must never process one partition at once.
      if (forced) shouldRestart = false

      if (shouldRestart && (stopGeneration !== crashStopGeneration || owned.fence.closed)) {
        // The user called disconnect()/stop() after the run started - before the crash was
        // reported, during its cleanup or while restartOnFailure was deciding: do not resurrect a
        // consumer they believe is gone.
        logger.warn(
          'Consumer was stopped while deciding whether to restart after a crash; not restarting',
          { groupId }
        )
        shouldRestart = false
      }

      // An explicit run() admitted while this crash was reported supersedes the automatic restart.
      if (runRequests !== runsBefore) shouldRestart = false

      instrumentationEmitter.emit(CRASH, {
        error: e,
        groupId: groupId ?? null,
        restart: shouldRestart,
      })

      if (shouldRestart && !owned.forced && runRequests === runsBefore) {
        const pending = { timer: null, crashed: owned }
        // Published before the delay is read and before its log line, so a call made from a getter
        // on the error or from the log sink cancels or supersedes it.
        restart = pending
        try {
          const retryTime = e.retryTime || (retry && retry.initialRetryTime) || initialRetryTime
          // Converted as the timer would, so nothing after the last check can run user code.
          const delay = retryTime * 1
          if (restart !== pending) return
          logger.error(`Restarting the consumer in ${retryTime}ms`, {
            retryCount: e.retryCount,
            retryTime,
            groupId,
          })
          if (restart !== pending) return

          // Created outside any handler or callback store: the restart must not inherit its authority.
          pending.timer = handlerContext.run(null, () =>
            RebalanceHooks.outside(() =>
              setTimeout(() => restartAfterCrash(onCrash, pending), delay)
            )
          )
        } catch (error) {
          if (restart === pending) cancelRestart()
          throw error
        }
      }
    }

    await start(onCrash, true)
  }

  /**
   * Subscribes to a consumer event. A listener that throws or rejects is logged and never
   * reaches the code that emitted the event, and later listeners still run.
   * @type {import("../../types").Consumer["on"]}
   */
  const on = (eventName, listener) => {
    if (!eventNames.includes(eventName)) {
      throw new KafkaJSNonRetriableError(`Event name should be one of ${eventKeys}`)
    }

    const report = (e) =>
      logger.error(`Failed to execute listener: ${describeThrown(e)}`, {
        eventName,
        stack: describeThrown(e, 'stack'),
      })
    // Called inline so a listener that stops or disconnects keeps its synchronous position.
    return instrumentationEmitter.addListener(unwrapEvent(eventName), (event) => {
      event.type = wrapEvent(event.type)
      try {
        Promise.resolve(listener(event)).catch(report)
      } catch (e) {
        report(e)
      }
    })
  }

  /**
   * @type {import("../../types").Consumer["commitOffsets"]}
   * @param topicPartitions
   *   Example: [{ topic: 'topic-name', partition: 0, offset: '1', metadata: 'event-id-3' }]
   */
  const commitOffsets = async (topicPartitions = []) => {
    requireGroup()
    refuseRetiredCaller()
    const commitsByTopic = topicPartitions.reduce(
      (payload, { topic, partition, offset, metadata = null, leaderEpoch }) => {
        if (!topic) {
          throw new KafkaJSNonRetriableError(`Invalid topic ${topic}`)
        }

        const partitionId = parsePartitionId(partition)
        const commitOffset = parseCommitOffset(offset)

        if (metadata !== null && typeof metadata !== 'string') {
          throw new KafkaJSNonRetriableError(
            `Invalid offset metadata, expected string or null, received ${metadata}`
          )
        }

        const commitLeaderEpoch = parseLeaderEpoch(leaderEpoch)

        const topicCommits = payload[topic] || []
        const entry = { partition: partitionId, offset: commitOffset, metadata }
        if (commitLeaderEpoch !== undefined) {
          entry.leaderEpoch = commitLeaderEpoch
        }

        topicCommits.push(entry)

        return Object.assign(dictionary(), payload, { [topic]: topicCommits })
      },
      dictionary()
    )

    if (!consumerGroup) {
      throw new KafkaJSNonRetriableError(
        'Consumer group was not initialized, consumer#run must be called first'
      )
    }

    const topics = Object.keys(commitsByTopic)
    const offsets = {
      topics: topics.map((topic) => {
        return {
          topic,
          partitions: commitsByTopic[topic],
        }
      }),
    }
    const committing = runner

    return withinCall((operation) =>
      committing.commitOffsets(offsets, ownHandler(), { operation, invocation: ownHook() })
    )
  }

  /**
   * Requests a seek of one partition. Every argument is checked before any state changes: a
   * missing topic, a partition that is not a Kafka partition id (an integer from 0 to 2^31 - 1; a
   * numeric string such as `'0'`, `NaN`, a fraction or a negative number is not) and an offset
   * that is not a safe-integer number, a bigint, a `Long` or a decimal integer string, that is
   * above the int64 range, or that is negative and not a `-1`/`-2` sentinel throw
   * `KafkaJSNonRetriableError`. `admin.setOffsets` seeks through here and is checked the same way.
   * @type {import("../../types").Consumer["seek"]}
   */
  const seek = ({ topic, partition, offset }) => {
    if (!topic) {
      throw new KafkaJSNonRetriableError(`Invalid topic ${topic}`)
    }

    assertPartitionId(partition)

    const seekOffset = parseOffset(offset)

    if (seekOffset.lessThan(0) && !specialOffsets.includes(seekOffset.toString())) {
      throw new KafkaJSNonRetriableError('Offset must not be a negative number')
    }

    refuseRetiredCaller()

    if (!consumerGroup) {
      if (!manual) {
        throw new KafkaJSNonRetriableError(
          'Consumer group was not initialized, consumer#run must be called first'
        )
      }

      if (
        !manual.partitions.some((row) => row.topic === topic && row.partitions.includes(partition))
      ) {
        throw new KafkaJSNonRetriableError(
          `Cannot seek ${topic}[${partition}]: it is not in the manual assignment`
        )
      }

      queuedSeeks.set(JSON.stringify([topic, partition]), {
        topic,
        partition,
        offset: seekOffset.toString(),
      })
      return
    }

    consumerGroup.seek({ topic, partition, offset: seekOffset.toString() })
  }

  /**
   * Requests one classic rejoin without waiting for it: an eager member commits and stops the world,
   * a cooperative one runs a background round, and a call while a round runs is a no-op. The
   * assigners' `protocol()` is rebuilt by the round itself, so changed user data is sent.
   * @param {string} [reason='enforced-rebalance'] reported as the rebalance reason
   * @returns {Promise<void>} resolves once the request is accepted, not when the round ends
   * @throws {KafkaJSNonRetriableError} for a non-string reason, the consumer protocol, a manual
   *   assignment, or a consumer that is not running
   * @throws {Error} `CONSUMER_STOPPING` or the callback's refusal from a retired caller
   */
  const enforceRebalance = async (reason = 'enforced-rebalance') => {
    refuseRetiredCaller()
    if (typeof reason !== 'string') {
      throw new KafkaJSNonRetriableError('enforceRebalance reason must be a string')
    }
    if (isConsumerProtocol) {
      throw new KafkaJSNonRetriableError(
        `enforceRebalance is not supported with groupProtocol 'consumer' (reason: ${reason})`
      )
    }
    if (manual) {
      throw new KafkaJSNonRetriableError(
        `enforceRebalance is unavailable with manual assignment (reason: ${reason})`
      )
    }
    if (!consumerGroup || !runner) {
      throw new KafkaJSNonRetriableError(
        `enforceRebalance requires a running group consumer (reason: ${reason})`
      )
    }
    const { rebalanceCoordinator } = runner
    if (rebalanceCoordinator.isRebalancing()) return
    const error = stampOwnership(
      new KafkaJSNonRetriableError(reason),
      consumerGroup.ownership.token()
    )
    rebalanceCoordinator.requestRejoin({ kind: 'revoked', reason, error })
  }

  /**
   * Describes the group this consumer belongs to, whatever protocol runs it.
   *
   * Routed through the same describer `admin.describeGroups` uses, so a KIP-848 group is described
   * through ConsumerGroupDescribe and a classic one through DescribeGroups. Asking DescribeGroups
   * directly - which is what this did - answers `GROUP_ID_NOT_FOUND` for a consumer-protocol group
   * and reports it as `Dead` with no members.
   *
   * With `retry.maxTotalTime` set, one deadline from the call's entry covers the lookup, fallback,
   * refresh and retries, and an expired call sends and installs nothing more.
   *
   * @type {import("../../types").Consumer["describeGroup"]}
   */
  const describeGroup = async () => {
    requireGroup()
    const { groups } = await withinCall((operation) =>
      createGroupDescriptions({
        cluster,
        retry,
        logger: rootLogger,
      }).describe([groupId], { operation })
    )

    return groups.find((group) => group.groupId === groupId)
  }

  /**
   * The group `pause` and `resume` act on. They move no position and commit nothing, so work that a
   * handler of an ended run left behind, such as a timer, may still call them: it acts on the
   * current run, as in kafkajs 2.2.4, and has nothing to act on once the consumer has stopped.
   * @returns {ConsumerGroup|null} `null` only for such a call without a current run
   * @throws {KafkaJSNonRetriableError} for any other call without a current run
   */
  const flowControlGroup = () => {
    if (!consumerGroup && !ownHandler()) {
      throw new KafkaJSNonRetriableError(
        'Consumer group was not initialized, consumer#run must be called first'
      )
    }
    return consumerGroup
  }

  /**
   * Validates and normalizes `pause`/`resume` topic-partition entries, converting valid decimal
   * partition strings to numbers and refusing anything that is not a whole partition id.
   * @param {Array<{ topic?: string, partitions?: Array<number|string> }>} topicPartitions
   * @param {'pause'|'resume'} verb
   * @returns {Array<{ topic: string, partitions?: number[] }>}
   */
  const normalizeFlowControl = (topicPartitions, verb) => {
    const normalized = []
    for (const topicPartition of topicPartitions) {
      if (!topicPartition || !topicPartition.topic) {
        throw new KafkaJSNonRetriableError(
          `Invalid topic ${(topicPartition && topicPartition.topic) || topicPartition}`
        )
      }
      if (typeof topicPartition.partitions !== 'undefined') {
        if (!Array.isArray(topicPartition.partitions)) {
          throw new KafkaJSNonRetriableError(
            `Array of valid partitions required to ${verb} specific partitions instead of ${topicPartition.partitions}`
          )
        }
        const partitions = []
        for (const partition of topicPartition.partitions) {
          const parsed = tryParsePartitionId(partition)
          if (parsed === null) {
            throw new KafkaJSNonRetriableError(
              `Array of valid partitions required to ${verb} specific partitions instead of ${topicPartition.partitions}`
            )
          }
          partitions.push(parsed)
        }
        normalized.push({ topic: topicPartition.topic, partitions })
      } else {
        normalized.push({ topic: topicPartition.topic })
      }
    }
    return normalized
  }

  /**
   * @type {import("../../types").Consumer["pause"]}
   * @throws {Error} the refusal of a rebalance callback that has ended
   * @param topicPartitions
   *   Example: [{ topic: 'topic-name', partitions: [1, 2] }]
   */
  const pause = (topicPartitions = []) => {
    refuseEndedCallback()
    const normalized = normalizeFlowControl(topicPartitions, 'pause')
    flowControlGroup()?.pause(normalized)
  }

  /**
   * Returns the list of topic partitions paused on this consumer
   *
   * @type {import("../../types").Consumer["paused"]}
   */
  const paused = () => {
    if (!consumerGroup) {
      return []
    }

    return consumerGroup.paused()
  }

  /**
   * @type {import("../../types").Consumer["resume"]}
   * @throws {Error} the refusal of a rebalance callback that has ended
   * @param topicPartitions
   *  Example: [{ topic: 'topic-name', partitions: [1, 2] }]
   */
  const resume = (topicPartitions = []) => {
    refuseEndedCallback()
    const normalized = normalizeFlowControl(topicPartitions, 'resume')
    flowControlGroup()?.resume(normalized)
  }

  /**
   * This consumer's group membership, for a transactional offset commit the group coordinator can
   * fence (KIP-447): pass it to `transaction.sendOffsets({ consumerGroupMetadata, topics })`. It is
   * a snapshot taken at the call, so read it again after every rebalance.
   *
   * Before the consumer's first completed join it reports generation -1 and an empty member id,
   * as the Java client does. Under the classic protocol it then reports the generation and member
   * id of the last completed join, which a lost generation does not erase. Under
   * `groupProtocol: 'consumer'` `generationId` is the live member epoch and `memberId` the live
   * member id, the same pair OffsetCommit v9 carries. The last joined pair is kept across
   * `stop()`/`run()` and a crash restart until the next join; under `groupProtocol: 'consumer'`
   * the new membership is read live. A `GROUP_JOIN` observer, on its channel or through `on()`,
   * reads the pair of the join that event reports.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics
   * @returns {{ groupId: string, generationId: number, memberId: string, groupInstanceId: string|null }}
   * @throws {KafkaJSNonRetriableError} before `run()` and after `stop()`
   */
  const groupMetadata = () => {
    requireGroup()
    if (!consumerGroup) {
      throw new KafkaJSNonRetriableError(
        'Consumer group was not initialized, consumer#run must be called first'
      )
    }

    if (consumerGroup.kind === 'manual') {
      return { groupId, generationId: -1, memberId: '', groupInstanceId: null }
    }

    const { groupInstanceId } = consumerGroup
    if (lastJoin === null) {
      return { groupId, generationId: -1, memberId: '', groupInstanceId }
    }

    if (consumerGroup.kind === 'consumer') {
      return {
        groupId,
        generationId: consumerGroup.memberEpoch,
        memberId: consumerGroup.memberId,
        groupInstanceId,
      }
    }

    return { groupId, ...lastJoin, groupInstanceId }
  }

  /**
   * Replaces the manual selection before `run()`. The whole input is validated and snapshotted
   * first. The topics' metadata is then read without installing anything, fenced by a metadata
   * ticket of the lifetime subscription, and every named partition is checked against it. A
   * candidate that is still current then publishes, under the cluster's target lock and with no
   * await between the steps: the targets are replaced (the old ones pruned), the old metadata scope
   * retired, and the manual selection, its reset policy dictionary and the revision change
   * together. Topics that left the selection lose their recreation debt, queued seeks and private
   * offsets; the selected ones keep them. A rejected or superseded candidate changes nothing, so
   * the previous selection stays usable. Exclusive with a subscription until `unsubscribe()`.
   *
   * The call belongs to the control lifetime it starts under, after any close already running has
   * settled, so it is one of that lifetime's calls in flight: a forced close ends it with the
   * close's refusal, and nothing it was still waiting for (a broker, a connection, the Metadata
   * write, the target lock) reconnects or publishes afterwards. It carries no `retry.maxTotalTime`
   * deadline of its own: that public-entry deadline covers only `commitOffsets`, `committed`,
   * `position` and `describeGroup`.
   * @type {import("../../types").Consumer["assign"]}
   * @throws {KafkaJSNonRetriableError} for malformed input, a running consumer, an active
   *   subscription, an unknown partition, or a candidate superseded while it was validated
   * @throws {Error} `CONSUMER_STOPPING` when a forced close ended its lifetime meanwhile, or when a
   *   `disconnect()` was asked while it waited for an earlier close
   */
  const assign = async (topicPartitions, options) => {
    refuseRetiredCaller()
    if (
      options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))
    ) {
      throw new KafkaJSNonRetriableError('assign options must be an object')
    }
    if (options?.fromBeginning !== undefined && typeof options.fromBeginning !== 'boolean') {
      throw new KafkaJSNonRetriableError('Argument "fromBeginning" must be a boolean')
    }
    ManualGroupProtocol.validateAssignment(topicPartitions)
    const partitions = ManualGroupProtocol.snapshot(topicPartitions)
    const resetPolicy = normalizeResetPolicy(options || {})
    const fromBeginning = resetPolicy.kind === 'earliest'
    const names = partitions.map(({ topic }) => topic)

    const refusal = () => {
      if (consumerGroup) {
        return new KafkaJSNonRetriableError(
          'Cannot assign while the consumer is running; call stop() first'
        )
      }
      if (isSubscribed()) {
        return new KafkaJSNonRetriableError(
          'Cannot assign while subscribed; call unsubscribe() first'
        )
      }
      return null
    }
    const first = refusal()
    if (first) throw first

    const waiting = earlierClose()
    if (waiting) refuseLaterClose(await waiting)
    const owned = acquireLife()
    return withinCall(
      async (operation) => {
        const revision = selectionRevision
        const ticket = declared.captureMetadata()
        const stale = () =>
          refusal() ||
          operation.guard() ||
          owned.fence.guard() ||
          (revision !== selectionRevision || !ticket.isCurrent()
            ? new KafkaJSNonRetriableError('The assignment was superseded while it was validated')
            : null)

        const metadata = await cluster.stageMetadata({ topics: names, guard: stale })
        for (const { topic, partitions: wanted } of partitions) {
          const known = new Set(
            metadata.topicMetadata
              .filter((entry) => entry.topic === topic)
              .flatMap((entry) => entry.partitionMetadata.map(({ partitionId }) => partitionId))
          )
          const unknown = wanted.filter((partition) => !known.has(partition))
          if (unknown.length > 0) {
            throw new KafkaJSNonRetriableError(
              `Topic ${topic} has no partition ${unknown.join(', ')}`
            )
          }
        }

        const published = await cluster.resetTargetTopics(names, {
          accepted: metadata,
          isCurrent: () => stale() === null,
          publish: () => {
            declared.retireMetadata()
            manual = {
              partitions,
              configurations: Subscription.configurationsOf({
                topicConfigurations: new Map(
                  names.map((name) => [name, { fromBeginning, offsetReset: resetPolicy }])
                ),
              }),
            }
            for (const [key, { topic, partition }] of queuedSeeks) {
              const selected = partitions.some(
                (row) => row.topic === topic && row.partitions.includes(partition)
              )
              if (!selected) queuedSeeks.delete(key)
            }
            retainTopics(new Set(names))
            lastJoin = null
            selectionRevision++
          },
        })
        if (published === false) throw stale() || consumerStoppingError()
      },
      owned,
      false
    )
  }

  /**
   * Drops the recreation debt and the private offsets of every topic outside `keep`, the topic-local
   * state a consumer holds while stopped, and makes `keep` the subscribed names its group's shared
   * offset state is kept for. A name that returns owes anew, as after a subscription change.
   * @param {Set<string>} keep the names that keep their state
   * @returns {void}
   */
  const retainTopics = (keep) => {
    life.obligations.retain(keep)
    life.obligations.claimSubscription(keep)
    if (privateState) {
      const revisions = CommittedOffsetRevisions.peek(privateState.offsets)
      for (const topic of keys(privateState.offsets)) {
        if (keep.has(topic)) continue
        delete privateState.offsets[topic]
        revisions?.clearTopic(topic)
      }
    }
  }

  /**
   * Stops the run first, then clears the subscription or manual selection with its targets, queued
   * seeks, reset debts and metadata scope, keeping the connection. A failed stop propagates and
   * leaves the selection as it was. Idempotent. From a current rebalance callback it requests that
   * cleanup and settles without awaiting it, as `stop()` does. The clearing happens only if no
   * later selection change or run start replaced the control this call began under.
   * @type {import("../../types").Consumer["unsubscribe"]}
   * @throws {Error} what the stop failed with
   */
  const unsubscribe = async () => {
    refuseRetiredCaller()
    const revision = ++selectionRevision
    noteStop()
    const cleanup = stopShared().then(() =>
      cluster.resetTargetTopics([], {
        isCurrent: () => selectionRevision === revision,
        publish: () => {
          releaseDiscoveryScope()
          declared.clear()
          manual = null
          queuedSeeks.clear()
          for (const name of keys(topics)) delete topics[name]
          unregisteredTopics.clear()
          if (subscribedTopicRegex) cluster.useBrokerRegex(false)
          subscribedTopicRegex = null
          regexSubscription = null
          retainTopics(new Set())
          lastJoin = null
          selectionRevision++
        },
      })
    )
    return awaitCleanup(cleanup)
  }

  /**
   * The acquired assignment, sorted, as a defensive copy. Empty before the first acquisition and
   * from the moment a stop begins.
   * @type {import("../../types").Consumer["assignment"]}
   */
  const assignment = () => {
    if (!runSlot || !consumerGroup) return []
    return consumerGroup
      .assigned()
      .map(({ topic, partitions }) => ({
        topic,
        partitions: [...partitions].sort((a, b) => a - b),
      }))
      .sort((a, b) => (a.topic < b.topic ? -1 : a.topic > b.topic ? 1 : 0))
  }

  /**
   * The subscribed topic names, sorted, as a defensive copy: the literals and the names a client
   * pattern currently matches. Empty for a manual consumer.
   * @type {import("../../types").Consumer["subscription"]}
   */
  const subscription = () =>
    manual ? [] : [...new Set([...keys(topics), ...declared.desired.names])].sort()

  /**
   * The next position of one acquired partition after pending seek and reset work resolves.
   * @type {import("../../types").Consumer["position"]}
   * @throws {KafkaJSNonRetriableError} for an invalid argument or a consumer that is not running
   * @throws {Error} `CONSUMER_STOPPING` when the acquisition is retired meanwhile, or the stored
   *   reset refusal
   */
  const position = async (entry) => {
    ManualGroupProtocol.validateTopicPartition(entry)
    refuseRetiredCaller()
    const group = consumerGroup
    if (!group) {
      throw new KafkaJSNonRetriableError(
        'Consumer group was not initialized, consumer#run must be called first'
      )
    }
    return withinCall((operation) =>
      group.position(
        { topic: entry.topic, partition: entry.partition },
        { operation, invocation: ownHook() }
      )
    )
  }

  /**
   * Reads the group's stable committed offsets from the broker for any valid pairs, assigned or
   * not. An observation only: it moves no local position and fills no cache.
   * @type {import("../../types").Consumer["committed"]}
   * @throws {KafkaJSNonRetriableError} without a group, or for invalid or duplicate pairs
   */
  const committed = async (topicPartitions) => {
    requireGroup()
    refuseRetiredCaller()
    // A rebalance callback runs inside the round after its SyncGroup: the join window admits its read.
    const origin = ownHook() ? 'round' : 'user'
    if (!Array.isArray(topicPartitions)) {
      throw new KafkaJSNonRetriableError('committed requires an array of topic partitions')
    }
    const seen = new Set()
    const entries = topicPartitions.map((entry) => {
      ManualGroupProtocol.validateTopicPartition(entry)
      const key = JSON.stringify([entry.topic, entry.partition])
      if (seen.has(key)) {
        throw new KafkaJSNonRetriableError('committed requires unique topic-partition pairs')
      }
      seen.add(key)
      return { topic: entry.topic, partition: entry.partition }
    })
    if (entries.length === 0) return []
    return withinCall((operation) =>
      new CommittedOffsetReader({
        cluster,
        groupId,
        retry,
        coordinatorLookup: consumerGroup?.coordinatorLookup ?? null,
        joinWindow: consumerGroup?.joinWindow ?? null,
        origin,
      }).read(entries, { operation })
    )
  }

  /**
   * @return {Object} logger
   */
  const getLogger = () => logger

  /**
   * Gives telemetry the current member values of the active run and the authority they were read
   * under. A manual run has no group, so every group field is blanked. Equal member strings after a
   * new membership still invalidate an older snapshot, through the run's membership identity.
   * @returns {{values: object, isCurrent: () => boolean}|null} null while no run exists
   */
  const readTelemetryResources = () => {
    const group = consumerGroup
    if (!group) return null
    if (group.kind === 'manual') {
      return {
        values: { group_id: '', group_instance_id: '', group_member_id: '' },
        isCurrent: () => consumerGroup === group,
      }
    }
    const { memberId } = group
    const token = group.ownership?.token()
    return {
      values: { group_member_id: memberId },
      isCurrent: () =>
        consumerGroup === group &&
        group.memberId === memberId &&
        group.ownership?.token() === token,
    }
  }
  telemetry?.setResourceReader(readTelemetryResources)

  const consumer = {
    ...telemetry?.methods(),
    connect,
    disconnect,
    subscribe,
    assign,
    unsubscribe,
    assignment,
    subscription,
    position,
    committed,
    stop,
    run,
    enforceRebalance,
    commitOffsets,
    seek,
    describeGroup,
    pause,
    paused,
    resume,
    groupMetadata,
    on,
    events,
    logger: getLogger,
  }

  registerDisposer(consumer, dispose)
  return consumer
}
