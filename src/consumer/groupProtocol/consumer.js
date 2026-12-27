const sharedPromiseTo = require('../../utils/sharedPromiseTo')
const dictionary = require('../../utils/dictionary')
const HeartbeatBackoff = require('./heartbeatBackoff')
const apiKeys = require('../../protocol/requests/apiKeys')
const { COOPERATIVE, ConsumerOperation } = require('./interface')
const { generateMemberId } = require('./memberId')
const CoordinatorLookup = require('../coordinatorLookup')
const losesCoordinator = require('../../cluster/coordinatorLoss')
const { SentFields, buildRequest } = require('./heartbeatState')
const describeThrown = require('../../network/describeThrown')
const { LOOKUP_OUTCOMES, lookupOutcomeOf } = require('../../errors')
const { exchangeAuthority } = require('../lookupRefusals')
const {
  MEMBER_STATES,
  transition,
  canHandleNewAssignment,
  shouldHeartbeatNow,
  shouldSkipHeartbeat,
  isNotInGroup,
  isLeavingGroup,
} = require('./memberState')
const {
  stampGeneration,
  stampOwnership,
  obsoleteOwnership,
  isObsoleteVerdict,
  learnOwnershipLoss,
  resolveRebalanceAction,
  assignmentChangedError,
  consumerStoppingError,
  joinDeadlineError,
  unsupportedConsumerProtocolError,
  isConsumerProtocolFatal,
  isFatalTopicError,
  stampHeartbeatFatal,
  REBALANCE_PATHS,
} = require('../rebalanceErrorContract')
const {
  events: { HEARTBEAT, PARTITIONS_REVOKED, PARTITIONS_LOST },
} = require('../instrumentationEvents')

const {
  UNSUBSCRIBED,
  JOINING,
  RECONCILING,
  ACKNOWLEDGING,
  STABLE,
  PREPARE_LEAVING,
  LEAVING,
  FENCED,
  FATAL,
  STALE,
} = MEMBER_STATES

/**
 * Until the coordinator has answered once there is no interval; a bounded default keeps the join
 * retry alive. Named for what it is - the interval before the first response - so it cannot be
 * read as this protocol's steady-state cadence, which is always the server's own value.
 */
const INITIAL_HEARTBEAT_INTERVAL_MS = 1000

const LEAVE_EPOCH_DYNAMIC = -1
const LEAVE_EPOCH_STATIC = -2

/**
 * The member epoch a leave carries. A static member says it is only going away for now (-2) unless
 * the caller asked for it to leave (`leaveGroup: true`), which has to use -1: the coordinator
 * removes a static member that leaves at -1 and keeps its slot for one that leaves at -2.
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMembershipManager.java
 * @param {boolean} isStatic whether the member has a `groupInstanceId`
 * @param {boolean} [leaveGroup] the caller's choice, `undefined` for the default
 * @returns {number}
 */
const leaveEpochFor = (isStatic, leaveGroup) =>
  isStatic && leaveGroup !== true ? LEAVE_EPOCH_STATIC : LEAVE_EPOCH_DYNAMIC

/**
 * How many immediate misses are allowed before unknown ids use metadata-age retries.
 * An id may become resolvable later, so the fast budget never ends periodic discovery.
 */
const MAX_UNRESOLVED_ATTEMPTS = 2

/**
 * The shortest wait before a join the coordinator fenced is sent again, whatever the retry settings
 * compute: the same floor as the wait between two reconciliation rounds.
 */
const MIN_FENCED_JOIN_BACKOFF_MS = 100

/** The longest delay a Node.js timer takes; a longer one fires after 1 ms. */
const MAX_TIMER_MS = 2147483647

const COORDINATOR_LOAD_IN_PROGRESS = 14
const UNKNOWN_MEMBER_ID = 25
const TOPIC_AUTHORIZATION_FAILED = 29
const UNSUPPORTED_VERSION = 35
const GROUP_ID_NOT_FOUND = 69
const FENCED_MEMBER_EPOCH = 110
const INVALID_REGULAR_EXPRESSION = 128

/**
 * The prefix the Java client puts in front of a broker-rejected pattern, kept verbatim so the same
 * subscription produces the same message text in both clients.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMembershipManager.java
 */
const INVALID_REGEX_PREFIX = 'Invalid RE2J SubscriptionPattern provided in the call to subscribe. '

/**
 * A promise plus its settlers, so a heartbeat response can complete a join the round is awaiting.
 * The spare `catch` observes the rejection on a DIFFERENT promise, which keeps a rejection that
 * settles before the round awaits from reaching the process as unhandled without swallowing it.
 * @returns {{ promise: Promise<void>, resolve: () => void, reject: (e: Error) => void }}
 */
const deferred = () => {
  let resolve
  let reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  promise.catch(() => {})
  return { promise, resolve, reject }
}

/**
 * @param {import('./interface').TopicPartitions[]} topicPartitions
 * @returns {Map<string, Set<number>>}
 */
const indexByTopic = (topicPartitions) => {
  const map = new Map()
  for (const { topic, partitions } of topicPartitions) {
    map.set(topic, new Set(partitions))
  }
  return map
}

/**
 * @param {Map<string, Set<number>>} from
 * @param {Map<string, Set<number>>} minus
 * @returns {import('./interface').TopicPartitions[]}
 */
const subtract = (from, minus) => {
  const result = []
  for (const [topic, partitions] of from) {
    const other = minus.get(topic)
    const remaining = [...partitions].filter((partition) => !other || !other.has(partition))
    if (remaining.length > 0) {
      result.push({ topic, partitions: remaining.sort((a, b) => a - b) })
    }
  }
  return result
}

/**
 * The payload `Broker#consumerGroupHeartbeat` takes, from a request built in wire field names.
 *
 * The two shapes differ on purpose: the diff and `SentFields` are written against the wire's own
 * names, while the broker method takes the repo's camelCase form and turns an omitted key into the
 * protocol's "unchanged since the last heartbeat" default. Translating here keeps that to one
 * place - the single call site - rather than teaching either side about the other.
 * @param {Object} request
 * @returns {Object}
 */
const toBrokerPayload = (request) => {
  const payload = {
    groupId: request.GroupId,
    memberId: request.MemberId,
    memberEpoch: request.MemberEpoch,
  }

  if (request.InstanceId !== undefined) {
    payload.instanceId = request.InstanceId
  }

  if (request.RackId !== undefined) {
    payload.rackId = request.RackId
  }

  if (request.RebalanceTimeoutMs !== undefined) {
    payload.rebalanceTimeoutMs = request.RebalanceTimeoutMs
  }

  if (request.SubscribedTopicNames !== undefined) {
    payload.subscribedTopicNames = request.SubscribedTopicNames
  }

  if (request.SubscribedTopicRegex !== undefined) {
    payload.subscribedTopicRegex = request.SubscribedTopicRegex
  }

  if (request.ServerAssignor !== undefined) {
    payload.serverAssignor = request.ServerAssignor
  }

  if (request.TopicPartitions !== undefined) {
    payload.topicPartitions = request.TopicPartitions.map(({ TopicId, Partitions }) => ({
      topicId: TopicId,
      partitions: Partitions,
    }))
  }

  return payload
}

/**
 * Membership over the ConsumerGroupHeartbeat protocol, where the coordinator computes the
 * assignment and the member reconciles towards it one step at a time.
 *
 * One heartbeat carries what changed since the last one and comes back with a member epoch and,
 * when the coordinator wants something different, a target assignment keyed by topic id. The
 * member applies what it can, acknowledges by sending the partitions it now owns, and the epoch
 * moves. There is no JoinGroup, no SyncGroup, no leader and no client-side assignor.
 *
 * It owns no round loop and emits no rebalance event: `rebalance()` is ONE reconciliation step and
 * the rebalance coordinator owns the rest, exactly as it does for the classic protocol.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMembershipManager.java
 * @implements {import('./interface').GroupProtocol}
 */
module.exports = class ConsumerGroupProtocol {
  /** The join deferred, private so nothing outside this class can settle it. */
  #firstMembership = null
  /** Whether this attempt's first positive-epoch answer was counted; reset when membership drops. */
  #membershipAccepted = false

  /**
   * @param {object} options
   * @param {import('../groupOwnership')} [options.ownership=null] fences obsolete answers before membership changes
   * @param {import('../../../types').Cluster} options.cluster
   * @param {string} options.groupId
   * @param {string|null} [options.groupInstanceId] static membership id
   * @param {number} options.rebalanceTimeout the value sent as RebalanceTimeoutMs, and the deadline
   *   a join is allowed to take
   * @param {string} [options.rackId] the consumer's rack; the empty string means "no rack"
   * @param {string|null} [options.serverAssignor] the coordinator-side assignor to ask for
   * @param {string[]} [options.topics] the subscribed topic names
   * @param {string|null} [options.subscribedTopicRegex] the broker-side pattern, when there is one
   * @param {import('../subscription')|null} [options.subscription] the consumer's declarations when it
   *   holds a client-side pattern; a reply is current only while its scope is
   * @param {number} [options.metadataMaxAge] how often an unresolved topic id may trigger a refresh
   * @param {object} [options.retry] the client's retry configuration, for the heartbeat backoff
   * @param {number} [options.requestTimeout=30000] caps a stop's leave lookup when its close has no
   *   deadline
   * @param {import('../coordinatorLookup')} [options.coordinatorLookup] the membership's one
   *   pending coordinator lookup, shared with its commits; this protocol's own when absent
   * @param {import('../../instrumentation/emitter')} options.instrumentationEmitter
   * @param {import('../../../types').Logger} options.logger
   */
  constructor({
    cluster,
    groupId,
    groupInstanceId = null,
    rebalanceTimeout,
    rackId = '',
    serverAssignor = null,
    topics = [],
    subscribedTopicRegex = null,
    subscription = null,
    metadataMaxAge = 300000,
    ownership = null,
    retry = {},
    requestTimeout = 30000,
    coordinatorLookup = new CoordinatorLookup({ cluster, groupId }),
    instrumentationEmitter,
    logger,
  }) {
    this.cluster = cluster
    this.coordinatorLookup = coordinatorLookup
    this.requestTimeout = requestTimeout
    this.ownership = ownership
    this.groupId = groupId
    this.groupInstanceId = groupInstanceId
    this.rebalanceTimeoutMs = rebalanceTimeout
    // The empty string is the shipped default and means "no rack", which on the wire is null.
    this.rackId = rackId === '' ? null : rackId
    this.serverAssignor = serverAssignor
    this.metadataMaxAge = metadataMaxAge
    this.instrumentationEmitter = instrumentationEmitter
    // The group's own logger object, NOT a new namespace: existing spies on the group's logger
    // must keep observing what is logged here.
    this.logger = logger

    this.state = UNSUBSCRIBED
    this.memberEpoch = 0
    /**
     * How many joins the coordinator has accepted. Only ever goes up: a rejoin can come back at the
     * epoch the member left, and the member id never changes, so the count is the only thing that
     * tells a replacing membership from the one it replaced.
     */
    this.joinCount = 0
    this.coordinator = null
    this.heartbeatIntervalMs = INITIAL_HEARTBEAT_INTERVAL_MS
    this.generatedMemberId = generateMemberId()
    this.fatalError = null
    this.pollTimerExpired = false

    this.subscribedTopicNames = [...topics].sort()
    this.subscribedTopicRegex = subscribedTopicRegex
    this.subscription = subscription
    this.regexUpdated = subscribedTopicRegex != null

    /** @type {{ localEpoch: number, byTopicId: Map<string, number[]> }|null} what the coordinator wants */
    this.membershipRevision = Symbol('membership')
    this.targetRevision = Symbol('target')
    this.resultTargetRevisions = new WeakMap()
    /** @type {WeakSet<object>} the step results that may leave out a topic the coordinator kept */
    this.partialResults = new WeakSet()
    this.immediateResolutionRevision = null
    this.resolutionInFlight = null
    this.target = null
    /** @type {import('./interface').TopicPartitions[]} what this member has */
    this.ownedPartitions = []
    /** @type {{ localEpoch: number, byTopicId: Map<string, number[]> }} what was last acknowledged */
    this.localAssignment = { localEpoch: 0, byTopicId: new Map() }
    /** @type {Set<string>} target ids whose topic name is not known yet */
    this.unresolvedTopicIds = new Set()
    /** @type {Map<string, number>} how often a refresh has reported an id still unresolved */
    this.unresolvedAttempts = new Map()
    /** @type {Map<string, string>} id to name, so a topic flushed from metadata still resolves */
    this.assignedTopicNames = new Map()
    /** @type {Set<string>} names already handed to the subscription, so it is widened once each */
    this.grownTopicNames = new Set()
    /** Whether the last recorded projection held a target id out (see `resolveFromCache`). */
    this.holdsTopics = false
    /** The resolvable subset the current step returned, adopted when the apply acknowledges it. */
    this.pendingResolved = null

    this.sentFields = new SentFields()
    /** When the last heartbeat was admitted; 0 owes the next tick one at once (`withdrawOwned`). */
    this.lastRequestAt = -Infinity
    this.immediatePending = false
    this.backoff = new HeartbeatBackoff(retry)
    // Seeded to now, not to 0: zero reads as "refreshed at the epoch", which makes the very first
    // heartbeat's staleness check fire a metadata request the reconciliation step is about to make
    // anyway. The heartbeat-path refresh is the slow retry for ids that stay unresolved.
    this.lastMetadataRefreshAt = performance.now()
    this.unauthorizedMessage = null

    /** @type {Object|null} set by `attach` */
    this.rebalanceCoordinator = null
    /** @type {Object|null} set by `attach` */
    this.heartbeatManager = null
    /** @type {((partitions: import('./interface').TopicPartitions[], options?: object) => Promise<void>)|null} */
    this.commitBeforeRelease = null
    /** @type {((error: Error) => void)|null} the run's handoff for a current fatal heartbeat answer */
    this.onHeartbeatFatal = null
    /** @type {Promise<void>|null} the leave on the wire, whichever entry point started it */
    this.inFlightLeave = null

    // The classic protocol wraps its heartbeat the same way: `Runner#heartbeat()` is called per
    // message, per batch and on every empty fetch round, so without the single flight AND the
    // interval gate below a busy consumer would issue one request per record. The single flight is
    // scoped by the membership it serves: a heartbeat for a replacement membership never joins one
    // still awaiting its answer for the replaced membership, whose answer would be dropped.
    this.sharedHeartbeat = sharedPromiseTo(
      async ({ interval, guard, onAccepted, onRefused }) => {
        if (shouldSkipHeartbeat(this.state)) {
          return false
        }

        const now = performance.now()

        if (this.backoff.pending(now)) {
          return false
        }

        const effects = { guard, onAccepted, onRefused }
        if (this.immediatePending && shouldHeartbeatNow(this.state)) {
          return this.sendHeartbeat({ sendAllFields: this.state === JOINING, ...effects })
        }

        // A backoff that has ELAPSED is itself the schedule. The interval gate is measured from the
        // last request, which is always more recent than the shorter backoff, so leaving the gate in
        // front of a due retry would swallow it until the ordinary interval came round anyway - and
        // the backoff would never grow past its first step. It is ONE request, consumed by the send
        // below: this is the retry the backoff owed, not a mode the gate stays off in.
        if (this.backoff.isDue(now)) {
          return this.sendHeartbeat({ sendAllFields: this.state === JOINING, ...effects })
        }

        if (now < this.lastRequestAt + Math.max(interval, this.heartbeatIntervalMs)) {
          return false
        }

        return this.sendHeartbeat({ sendAllFields: false, ...effects })
      },
      () => this.membershipRevision
    )

    this.sharedLeave = sharedPromiseTo((options) => this.performLeave(options))
  }

  /** @returns {'consumer'} */
  get kind() {
    return 'consumer'
  }

  /**
   * The member id, generated once and kept for the life of this membership.
   * @returns {string}
   */
  get memberId() {
    return this.generatedMemberId
  }

  /**
   * Ignored. The coordinator identifies this member by an id the client generated, so dropping it
   * on a lost generation - which the classic protocol does - would make the member unrecognisable
   * rather than re-registerable.
   * @param {string|null} value
   */
  set memberId(value) {
    this.logger.debug('Ignoring a member id assignment; this protocol keeps its own id', {
      groupId: this.groupId,
      memberId: this.generatedMemberId,
      attempted: value,
    })
  }

  /**
   * Ignored, like the `memberId` setter: the generated id outlives every lost generation.
   * @returns {boolean} false, nothing was forgotten
   */
  forgetMemberId() {
    this.memberId = null
    return false
  }

  /**
   * The member epoch, reported under the name every existing consumer of a generation uses, so
   * events, offset commits and the stale-answer guard all carry the epoch without change.
   * @returns {number}
   */
  get generationId() {
    return this.memberEpoch
  }

  /** Ignored: only the coordinator moves the epoch. @param {number|null} value */
  set generationId(value) {
    this.logger.debug('Ignoring a generation assignment; the member epoch is the coordinator’s', {
      groupId: this.groupId,
      attempted: value,
    })
  }

  /** @returns {null} there is no leader under this protocol */
  get leaderId() {
    return null
  }

  /** @returns {null} the member list is the coordinator's, and is not sent to members */
  get members() {
    return null
  }

  /** @returns {string} the server-side assignor once one is known, never null */
  get groupProtocol() {
    return this.serverAssignor || ''
  }

  /** @returns {boolean} */
  isLeader() {
    return false
  }

  /** @returns {import('./interface').RebalanceProtocol} */
  rebalanceProtocol() {
    return COOPERATIVE
  }

  /**
   * Late-bound collaborators.
   * @param {{ rebalanceCoordinator: Object, heartbeatManager: Object,
   *   commitBeforeRelease?: ((partitions: import('./interface').TopicPartitions[], options?: object) => Promise<void>)|null,
   *   onHeartbeatFatal?: ((error: Error) => void)|null }} deps `onHeartbeatFatal` receives a fatal
   *   heartbeat answer to the current membership before any diagnostic of it
   * @returns {void}
   */
  attach({
    rebalanceCoordinator,
    heartbeatManager,
    commitBeforeRelease = null,
    onHeartbeatFatal = null,
  }) {
    this.rebalanceCoordinator = rebalanceCoordinator
    this.heartbeatManager = heartbeatManager
    this.commitBeforeRelease = commitBeforeRelease
    this.onHeartbeatFatal = onHeartbeatFatal
  }

  /**
   * Invalidates `binding` only when it still matches the active coordinator binding on this
   * membership's lease. A stale failure from an earlier binding cannot invalidate a newer rebound
   * binding.
   * @private
   * @param {object|null} binding
   * @param {Error} error
   * @returns {boolean} whether the current coordinator binding was invalidated
   */
  invalidateCoordinatorBinding(binding, error) {
    if (binding) {
      if (this.coordinatorLookup.invalidate(binding, error)) {
        if (this.coordinator === binding.transport.broker) this.coordinator = null
        return true
      }
      if (!this.coordinatorLookup.currentBinding) {
        this.coordinator = null
        return true
      }
      return false
    }

    if (!this.coordinatorLookup.currentBinding) {
      this.coordinator = null
      return true
    }

    return false
  }

  /**
   * Resolves the group coordinator, through the membership's one pending lookup. A lookup that
   * finishes after its membership was replaced publishes nothing: the answer may be older than
   * what the replacement already learned. Offset-manager discovery uses the same path so a
   * commit restores the coordinator known to membership, including for a later leave.
   * @param {number} [ownershipToken] the membership the lookup serves, captured before the first
   *   await; defaults to the current one
   * @param {import('../../producer/generation')|import('./interface').ConsumerOperation} [fence]
   *   the caller's fence; its refusal ends the wait and prevents publication. Without one the
   *   lookup waits only until the stop, as the heartbeat it serves does
   * @param {() => Error|null} [guard] the originating offset operation's immutable guard,
   *   retained through recovery and checked immediately before publication
   * @returns {Promise<import('../../../types').Broker>} the discovered coordinator, even if the
   *   membership was replaced and the caller must refuse it under its own ownership guard
   * @throws {Error} the lookup's failure or caller fence's or guard's refusal; the caller stamps
   *   membership
   */
  async connect(ownershipToken = this.ownership?.token(), fence, guard) {
    // Discovery backs off no longer than the heartbeat does, as Java caps FindCoordinator retries
    // at retry.backoff.max.ms.
    const { transport } = await this.coordinatorLookup.resolve({
      fence,
      guard,
      untilStop: true,
      maxRetryTime: this.backoff.maxRetryTime,
    })
    const coordinator = transport.broker
    fence?.check()
    const refusal = guard?.()
    if (refusal) throw refusal
    if (!this.ownershipReplaced(ownershipToken)) this.coordinator = coordinator
    return coordinator
  }

  /**
   * @private
   * @param {number|undefined} ownershipToken the membership an operation began under
   * @returns {boolean} whether that membership has since been replaced
   */
  ownershipReplaced(ownershipToken) {
    return this.ownership != null && ownershipToken !== this.ownership.token()
  }

  /**
   * How long until the next heartbeat should go out. While a backoff is armed this is its
   * remaining delay, which is how a backoff takes effect at all: the heartbeat manager reads this
   * and nothing else when it schedules.
   * @returns {number}
   */
  heartbeatInterval() {
    const remaining = this.backoff.remaining(performance.now())
    return remaining > 0 ? remaining : this.heartbeatIntervalMs
  }

  /**
   * The deadline of a join started now: the rebalance timeout counted from the end of the backoff
   * still armed (after a fenced join, for example), so the wait does not use it up. Only a member
   * that will join gets the extra time, and the sum is held to the longest timer delay.
   * @param {number} timeoutMs the rebalance timeout
   * @returns {number} milliseconds, at most 2147483647
   */
  joinBudget(timeoutMs) {
    const joins = this.memberEpoch <= 0 || isNotInGroup(this.state) || this.state === JOINING
    const delay = joins ? this.backoff.remaining(performance.now()) : 0
    return Math.min(MAX_TIMER_MS, timeoutMs + delay)
  }

  /**
   * Whether the coordinator wants something this member does not have yet - counting only the
   * partitions a round's apply would keep: those whose topic name is known and, under a client
   * pattern, is in the desired subscription. An unresolved topic id deliberately does NOT make
   * this true: an id that can never resolve would otherwise ask for a rebalance round forever. Nor
   * does a target that still names a topic the subscription dropped: the apply filters it, so no
   * round could ever converge on it. The target itself is kept whole.
   * @returns {boolean}
   */
  needsReconciliation() {
    return (
      this.target != null &&
      !this.matchesOwned(this.resolveFromCache(this.target), this.eligibleTopics())
    )
  }

  /**
   * Whether a rebalance step result was superseded by a newer target before its apply published.
   * @param {Object|null|undefined} result
   * @returns {boolean}
   */
  isResultSuperseded(result) {
    const revision =
      result != null && typeof result === 'object'
        ? this.resultTargetRevisions.get(result)
        : undefined
    return revision !== undefined && revision !== this.targetRevision
  }

  /**
   * The names a round's apply would keep from a target, or null when it keeps every resolvable
   * one. A client-pattern round pins the desired subscription and drops the rest; every other
   * subscription is widened with the assigned names before the apply.
   * @private
   * @returns {Map<string, object>|null} keyed by topic name
   */
  eligibleTopics() {
    return this.subscription ? this.subscription.desired.topicConfigurations : null
  }

  /**
   * ONE reconciliation step.
   *
   * The round loop calls this through the group's retrier. It joins when the member is not in the
   * group, resolves the target's topic ids, widens the subscription with any name the coordinator
   * assigned that this consumer has not seen, and returns the resolvable subset for the caller to
   * apply. It never applies anything itself and never sends the acknowledgement: the apply calls
   * `setOwned`, and that is where the acknowledgement is triggered.
   *
   * Owns one invariant: a step returns only a result to apply. When a newer target, or the rollback
   * of a failed `subscribe()` (or a mode change) retiring the metadata scope, replaces what the
   * step is resolving while its membership still holds a target, the step resolves again against
   * the live target under the current scope. It stops at the round's own refusal: at the round
   * deadline the round fails with its join deadline error, as for any step that outlives it.
   *
   * @param {{ topics: string[], topicsSubscribed: string[], beforeSync: () => void,
   *   growSubscription?: (names: string[]) => Promise<void>, round?: { guard: () => Error|null } }}
   *   context `round` is the round attempt the step runs for
   * @returns {Promise<{ assignment: Object, userData: null }>} the assignment in the name-keyed
   *   shape the apply expects
   * @throws {Error} the stored fatal error when this member may never rejoin; `ASSIGNMENT_CHANGED`
   *   when a fencing, a fatal error, a leave or a rejoin retired the membership during the step;
   *   the round's refusal; whatever the join failed with otherwise
   */
  async rebalance(context) {
    if (isLeavingGroup(this.state) && this.inFlightLeave) await this.inFlightLeave
    const { beforeSync, growSubscription, round } = context

    if (this.state === FATAL) {
      throw this.fatalError
    }

    // State as well as epoch: a fenced member keeps the epoch it was fenced at on purpose, so an
    // epoch-only gate would skip the join and report a successful round for a member that is not
    // in the group and sends nothing.
    if (this.memberEpoch <= 0 || isNotInGroup(this.state) || this.state === JOINING) {
      if (this.state !== JOINING) {
        // Entering JOINING from anywhere else starts a NEW join, so any deferred left over from a
        // previous one is cleared first. Reusing it would skip `armFirstMembership` - and with it
        // `immediatePending` and `requestTick()` - so no joining heartbeat would ever go out and
        // this round would wait on the abandoned attempt's deadline instead of its own.
        this.clearFirstMembership()
        this.transitionTo(JOINING)
        this.memberEpoch = 0
        this.pollTimerExpired = false
        this.sentFields.reset()
        this.clearTarget()
        this.localAssignment = { localEpoch: 0, byTopicId: new Map() }
      }

      await (this.#firstMembership || this.armFirstMembership()).promise
    }

    if (this.target == null) {
      return this.stepResult(this.ownedAsObject(), this.targetRevision, true)
    }

    let isCurrent, resolved
    for (;;) {
      isCurrent = this.targetGuard()
      try {
        resolved = await this.resolveAssignmentTopicNames(this.target, isCurrent)
        await this.growSubscriptionWith(growSubscription, resolved.names, isCurrent)
        if (isCurrent()) break
      } catch (error) {
        if (error?.type !== 'ASSIGNMENT_CHANGED') throw error
      }
      if (!isCurrent.member()) throw assignmentChangedError()
      const refusal = round?.guard()
      if (refusal) throw refusal
    }
    const stopped = round?.guard()
    if (stopped) throw stopped
    // Growth may have left names pending: what is applied and acknowledged is what remains.
    const targetRevision = this.targetRevision
    const targetLocalEpoch = this.target.localEpoch
    resolved = this.resolveFromCache(this.target)
    this.recordResolution(resolved)
    const partial = resolved.unresolved.length + resolved.held.length > 0
    this.cluster.retireFirstAddTopics?.([
      ...resolved.names,
      ...resolved.held.map(([, name]) => name),
    ])

    // The coordinator sees no progress unless something is acknowledged, and an apply that changes
    // nothing never calls `setOwned` with a difference - so a subset that already equals what is
    // owned is acknowledged here, under the target's bumped local epoch.
    if (this.matchesOwned(resolved, this.eligibleTopics())) {
      this.pendingResolved = null
      const unacknowledged = this.localAssignment.localEpoch !== targetLocalEpoch
      this.adoptLocalAssignment(
        targetLocalEpoch,
        this.appliedSubsetOf(resolved, this.ownedPartitions)
      )

      if (this.state === RECONCILING) {
        this.acknowledge()
      } else if (
        this.ownership?.isWithheld &&
        unacknowledged &&
        canHandleNewAssignment(this.state)
      ) {
        this.transitionTo(RECONCILING)
        this.acknowledge()
      }

      return this.stepResult(this.ownedAsObject(), targetRevision, partial)
    }

    // Owned partitions the subscription dropped while the target still names them: the apply
    // releases them, and only an acknowledgement tells the coordinator.
    if (this.state !== RECONCILING && canHandleNewAssignment(this.state)) {
      this.transitionTo(RECONCILING)
    }
    this.pendingResolved = { ...resolved, targetRevision }
    beforeSync()

    return this.stepResult(resolved.assignment, targetRevision, partial)
  }

  /**
   * @private
   * @param {Object} assignment
   * @param {symbol} targetRevision the target it was resolved from
   * @param {boolean} partial whether it may leave out a topic the coordinator did not take away:
   *   there is no target yet, or one of its ids has no accepted name yet
   * @returns {{ assignment: Object, userData: null }}
   */
  stepResult(assignment, targetRevision, partial) {
    const result = { assignment, userData: null }
    this.resultTargetRevisions.set(result, targetRevision)
    if (partial) this.partialResults.add(result)
    return result
  }

  /**
   * Replaces the names the next heartbeat declares. Ownership, the local assignment, the target and
   * what was last sent stay as they are: the heartbeat copies the names when it builds a request
   * and remembers what that request carried, so a change made while one is in flight goes out on
   * the following tick. No heartbeat is requested here.
   * @param {{names: string[]}} snapshot the newest desired subscription
   * @returns {void}
   */
  updateSubscription({ names }) {
    this.subscribedTopicNames = [...names].sort()
  }

  /**
   * Arms a fresh join attempt: a deferred that a heartbeat response resolves, a deadline that
   * bounds it, and one immediate joining heartbeat.
   *
   * The deadline is not optional. Without it a coordinator that keeps answering
   * `COORDINATOR_LOAD_IN_PROGRESS` - which is swallowed rather than raised - leaves the retrier
   * with nothing to retry and the round never settles, which holds a `stop()` open forever. It is
   * `joinBudget` of the rebalance timeout.
   *
   * @private
   * @returns {{ promise: Promise<void>, resolve: Function, reject: Function }}
   */
  armFirstMembership() {
    this.#membershipAccepted = false
    const record = deferred()
    record.deadline = setTimeout(
      () =>
        this.rejectFirstMembership(
          joinDeadlineError({ rebalanceTimeoutMs: this.rebalanceTimeoutMs })
        ),
      this.joinBudget(this.rebalanceTimeoutMs)
    )

    this.#firstMembership = record
    this.immediatePending = true
    this.requestTick()

    return record
  }

  /**
   * Settles the waiting join once. Acceptance is counted in onSuccess, including late answers.
   * Clearing the deferred keeps a later attempt from awaiting a settled promise.
   * @private
   * @returns {void}
   */
  resolveFirstMembership() {
    const record = this.#firstMembership
    if (!record) return

    this.#firstMembership = null
    clearTimeout(record.deadline)
    record.resolve()
  }

  /**
   * Fails the join, once. Whatever settles the deferred with a rejection also clears it: re-awaiting
   * a settled rejection would burn every retry synchronously on a stale error, and a heartbeat that
   * succeeded meanwhile could not resolve a settled promise, so a member that IS in the group could
   * never report a join.
   * @private
   * @param {Error} error
   * @returns {boolean} whether a waiting join was failed
   */
  rejectFirstMembership(error) {
    const record = this.#firstMembership
    if (!record) return false

    this.#firstMembership = null
    clearTimeout(record.deadline)
    record.reject(error)
    return true
  }

  /**
   * Reports a current heartbeat exchange whose coordinator lookup a broker refused, once: a waiting
   * join or rejoin fails with it at once, before its join deadline, and the runner's `onRefused`
   * is told under the membership the exchange began under and whether the join took it. Anything
   * else is left alone.
   * @private
   * @param {Error} error the heartbeat's failure
   * @param {import('../lookupRefusals').MembershipIdentity} authority the exchange's membership
   * @param {Function} [onRefused] the runner's effect
   * @returns {void}
   */
  reportRefusal(error, authority, onRefused) {
    if (lookupOutcomeOf(error) !== LOOKUP_OUTCOMES.REFUSED) return
    const joinFailed = this.rejectFirstMembership(error)
    onRefused?.(error, authority, joinFailed)
  }

  /**
   * Drops an outstanding join attempt without failing anything: its deadline is cleared and its
   * promise is RESOLVED, not rejected.
   *
   * Called when a new join begins and when a poll overrun parks the member, both of which abandon
   * whatever attempt was in flight without the consumer going away. A caller that is still waiting
   * continues into the "no target yet" branch and gets an empty round, which the coordinator simply
   * runs again.
   * @private
   * @returns {void}
   */
  clearFirstMembership() {
    const record = this.#firstMembership
    if (!record) return

    this.#firstMembership = null
    clearTimeout(record.deadline)
    record.resolve()
  }

  /**
   * Fails an outstanding join because the consumer is stopping. Pushed by the runner rather than
   * polled: without it a `stop()` that lands while the join is in flight cancels the heartbeat
   * chain, so nothing can retry the joining heartbeat and the round never settles.
   * @returns {void}
   */
  onStopRequested() {
    this.rejectFirstMembership(consumerStoppingError())
  }

  /**
   * Resolves the target's topic ids to names, asking the cluster for metadata BY ID once when some
   * are unknown. Ids that stay unresolved are kept in the target and retried from the heartbeat
   * path; the member reconciles and acknowledges the resolvable subset meanwhile.
   * @private
   * @param {{ localEpoch: number, byTopicId: Map<string, number[]> }} target
   * @param {() => boolean} [isCurrent] captured target lifetime
   * @throws {Error} assignment changed while resolution was awaiting metadata
   * @returns {Promise<{ assignment: Object, byTopicId: Map<string, number[]>, names: string[], unresolved: string[] }>}
   */
  async resolveAssignmentTopicNames(target, isCurrent = this.targetGuard()) {
    let resolved = this.resolveFromCache(target)

    if (resolved.unresolved.length) {
      await this.refreshMetadataForTopicIds(resolved.unresolved)
      if (!isCurrent()) throw assignmentChangedError()
      resolved = this.resolveFromCache(target)
    }

    if (!isCurrent()) throw assignmentChangedError()
    this.recordResolution(resolved)
    return resolved
  }

  /**
   * The same resolution against what is already known, without any request. Pure: the caches are
   * written by `recordResolution`, so this can be called from a predicate.
   *
   * Projects by id AND name: an id whose name is still pending registration (a lookup by name has
   * not accepted it), or whose name an accepted answer now gives another id while this member owns
   * none of it (the topic was recreated and the coordinator still assigns the old id), is held: it
   * is neither applied, acknowledged nor fetched, and it asks for no round, as the Java consumer
   * leaves an id it cannot resolve out of the subset it reconciles.
   * @private
   * @param {{ byTopicId: Map<string, number[]> }} target
   * @returns {{ assignment: Object, byTopicId: Map<string, number[]>, names: string[],
   *   unresolved: string[], held: Array<[string, string]> }} `held` lists `[topicId, name]` pairs
   */
  resolveFromCache(target) {
    const assignment = dictionary()
    const byTopicId = new Map()
    const names = []
    const unresolved = []
    const held = []
    let owned = null

    for (const [topicId, partitions] of target.byTopicId) {
      const name = this.cluster.topicName(topicId) || this.assignedTopicNames.get(topicId)

      if (name && this.cluster.isTopicPending?.(name)) {
        held.push([topicId, name])
      } else if (
        name &&
        (this.cluster.topicId?.(name) ?? topicId) !== topicId &&
        !(owned ??= indexByTopic(this.ownedPartitions)).has(name)
      ) {
        held.push([topicId, name])
      } else if (name) {
        const sorted = [...partitions].sort((a, b) => a - b)
        byTopicId.set(topicId, sorted)
        assignment[name] = sorted
        names.push(name)
      } else {
        unresolved.push(topicId)
      }
    }

    return { assignment, byTopicId, names, unresolved, held }
  }

  /**
   * Remembers what resolved, what did not and what is held.
   * @private
   * @param {{ byTopicId: Map<string, number[]>, names: string[], unresolved: string[],
   *   held: Array<[string, string]> }} resolved a `resolveFromCache` result
   * @returns {boolean} whether a name resolved that had not resolved before
   */
  recordResolution(resolved) {
    let grew = false
    let index = 0

    for (const topicId of resolved.byTopicId.keys()) {
      if (!this.assignedTopicNames.has(topicId)) {
        grew = true
      }
      this.assignedTopicNames.set(topicId, resolved.names[index++])
      this.unresolvedTopicIds.delete(topicId)
      this.unresolvedAttempts.delete(topicId)
    }

    for (const topicId of resolved.unresolved) {
      this.unresolvedTopicIds.add(topicId)
    }

    for (const [topicId, name] of resolved.held) {
      this.assignedTopicNames.set(topicId, name)
      this.unresolvedTopicIds.delete(topicId)
      this.unresolvedAttempts.delete(topicId)
    }
    this.holdsTopics = resolved.held.length > 0

    return grew
  }

  /**
   * Captures a membership and target identity that is never reused, even at equal local epochs,
   * and, for a client-pattern consumer, the metadata scope: an accepted mode change and the
   * rollback of a failed `subscribe()` retire it.
   * @private
   * @returns {(() => boolean) & { member: () => boolean }} true only while this member may use the
   *   captured target; `member()` true while the captured membership still holds a target, whatever
   *   became of the target revision and the scope (a fencing, a fatal error and a leave clear the
   *   target, a leave only after its commit, hence the state check), and the run was not ended
   *   for good
   */
  targetGuard() {
    const membership = this.membershipRevision
    const target = this.targetRevision
    const scope = this.subscription?.captureScope()
    const member = () =>
      !this.ownership?.permanent &&
      membership === this.membershipRevision &&
      this.target != null &&
      !isNotInGroup(this.state) &&
      !isLeavingGroup(this.state)
    return Object.assign(() => (!scope || scope()) && target === this.targetRevision && member(), {
      member,
    })
  }

  /**
   * Resolves unknown ids once at a time per target. Two fast misses switch to metadata-age retries;
   * they never permanently abandon an id. The second miss of an id is logged at WARN, once until
   * the id resolves or leaves the target. Retired work cannot install metadata or update counters.
   * @private
   * @param {string[]} topicIds ids still unnamed
   * @param {{ periodic?: boolean }} [options] permits one slow retry after the fast budget
   * @returns {Promise<void>} best effort; transport failures are logged and swallowed
   * @throws {Error} code 17 or 29 answered for a current target id
   */
  async refreshMetadataForTopicIds(topicIds, { periodic = false } = {}) {
    const revision = this.targetRevision
    if (this.resolutionInFlight?.revision === revision) {
      await this.resolutionInFlight.promise
      return
    }
    const isCurrent = this.targetGuard()
    if (!isCurrent()) return
    const askable = topicIds.filter(
      (topicId) => periodic || (this.unresolvedAttempts.get(topicId) || 0) < MAX_UNRESOLVED_ATTEMPTS
    )
    if (!askable.length) return
    this.lastMetadataRefreshAt = performance.now()
    const record = { revision, promise: null }
    this.resolutionInFlight = record
    record.promise = Promise.resolve().then(async () => {
      if (!isCurrent()) return
      try {
        const outcome = await this.cluster.refreshMetadataForTopicIds(askable, {
          isCurrent,
          surface: true,
        })
        if (!isCurrent()) return
        const stalled = []
        for (const topicId of outcome?.unresolved || []) {
          const attempts = (this.unresolvedAttempts.get(topicId) || 0) + 1
          if (attempts === MAX_UNRESOLVED_ATTEMPTS) stalled.push(topicId)
          this.unresolvedAttempts.set(topicId, Math.min(MAX_UNRESOLVED_ATTEMPTS, attempts))
        }
        if (stalled.length) {
          this.logger.warn(
            'Assigned topic ids are still unresolved; their partitions are not consumed until metadata names them',
            { groupId: this.groupId, topicIds: stalled }
          )
        }
      } catch (error) {
        if (isCurrent() && isFatalTopicError(error)) throw error
        if (isCurrent())
          this.logger.debug('Could not refresh metadata for the assigned topic ids', {
            groupId: this.groupId,
            topicIds: askable,
            error: error.message,
          })
      }
    })
    try {
      await record.promise
    } finally {
      if (this.resolutionInFlight === record) this.resolutionInFlight = null
    }
  }

  /**
   * Widens the consumer's subscription with names the coordinator assigned, once per name. Under a
   * pattern subscription this is what puts the topic into the subscribed set, into the offset
   * manager's per-topic configuration and into the cluster's target topics - without it the apply
   * would strip the whole assignment as unsubscribed.
   * @private
   * A name the cluster could not register yet stays pending: it is not counted as grown, so the
   * step after an answer accepts it widens the subscription with it then.
   * @param {((names: string[]) => Promise<string[]|void>)|undefined} growSubscription resolves
   *   with the names it registered; nothing means all of them
   * @param {string[]} names
   * @param {() => boolean} [isCurrent] captured target lifetime
   * @throws {Error} assignment changed during subscription growth
   * @returns {Promise<void>}
   */
  async growSubscriptionWith(growSubscription, names, isCurrent = this.targetGuard()) {
    if (!growSubscription) return

    const fresh = names.filter((name) => !this.grownTopicNames.has(name))
    if (!fresh.length) return

    if (!isCurrent()) throw assignmentChangedError()
    const registered = (await growSubscription(fresh)) ?? fresh
    if (!isCurrent()) throw assignmentChangedError()
    for (const name of registered) {
      this.grownTopicNames.add(name)
    }
  }

  /**
   * Records what was acknowledged, and prunes the id caches to the current target so a churning
   * pattern subscription does not grow them for the life of the consumer.
   * @private
   * @param {number} localEpoch
   * @param {{ byTopicId: Map<string, number[]> }} resolved
   * @returns {void}
   */
  adoptLocalAssignment(localEpoch, resolved) {
    this.localAssignment = {
      localEpoch,
      byTopicId: new Map(resolved.byTopicId),
    }

    const live = this.target ? new Set(this.target.byTopicId.keys()) : new Set()

    for (const topicId of [...this.assignedTopicNames.keys()]) {
      if (!live.has(topicId)) this.assignedTopicNames.delete(topicId)
    }

    for (const topicId of [...this.unresolvedTopicIds]) {
      if (!live.has(topicId)) this.unresolvedTopicIds.delete(topicId)
    }

    for (const topicId of [...this.unresolvedAttempts.keys()]) {
      if (!live.has(topicId)) this.unresolvedAttempts.delete(topicId)
    }
    const names = new Set(this.subscribedTopicNames)
    for (const topicId of live) {
      const name = this.assignedTopicNames.get(topicId)
      if (name !== undefined) names.add(name)
    }
    for (const name of this.grownTopicNames) {
      if (!names.has(name)) this.grownTopicNames.delete(name)
    }
  }

  /**
   * Enters the acknowledging state and makes the next heartbeat go out now, carrying the owned set.
   * @private
   * @returns {void}
   */
  acknowledge() {
    this.transitionTo(ACKNOWLEDGING)
    this.immediatePending = true
    this.requestTick()
  }

  /**
   * Asks for the next heartbeat to go out now. Tolerates an unattached manager: the join arms its
   * first heartbeat before the runner exists, and that window is exactly what the guard covers.
   * @private
   * @returns {void}
   */
  requestTick() {
    if (this.heartbeatManager) {
      this.heartbeatManager.requestTick()
    }
  }

  /**
   * Moves the member state, raising an invariant violation on an edge the table forbids.
   * @private
   * @param {string} state
   * @returns {void}
   */
  transitionTo(state) {
    this.state = transition(this.state, state)
  }

  /**
   * Forgets the outstanding target and everything derived from it, so no later step can reconcile
   * against an assignment this member is no longer entitled to.
   * @private
   * @returns {void}
   */
  clearTarget() {
    this.membershipRevision = Symbol('membership')
    this.targetRevision = Symbol('target')
    this.immediateResolutionRevision = null
    this.resolutionInFlight = null
    this.lastMetadataRefreshAt = performance.now()
    this.#membershipAccepted = false
    this.target = null
    this.pendingResolved = null
    this.unresolvedTopicIds.clear()
    this.unresolvedAttempts.clear()
    this.assignedTopicNames.clear()
    // Cleared here and nowhere else, so it moves in lockstep with the subscription the consumer
    // resets on a fencing, a leave or a generation reset: a name still remembered as "already
    // grown" after that reset would never be handed back, and the apply would strip the whole
    // assignment as unsubscribed.
    this.grownTopicNames.clear()
    this.holdsTopics = false
    this.cluster.retireFirstAddTopics?.()
  }

  /**
   * Asks for a round when a name the current target held out has since been accepted, at a fetch
   * opportunity: no heartbeat answer reports it, since the coordinator sends nothing new. Only a
   * STABLE member checks; a member mid-round re-reads the target anyway.
   * @returns {void}
   */
  recheckHeldTopics() {
    if (this.state !== STABLE || !this.holdsTopics || this.target == null) return
    if (this.needsReconciliation()) this.evaluateTarget({ targetChanged: false })
  }

  /** @private @returns {Object} the owned set in the name-keyed shape the apply expects */
  ownedAsObject() {
    return Object.fromEntries(
      this.ownedPartitions.map(({ topic, partitions }) => [topic, partitions])
    )
  }

  /**
   * @private
   * @param {{ assignment: Object }} resolved
   * @param {Map<string, object>|null} [eligible] when given, only these topics of `resolved` count
   * @returns {boolean} whether the resolvable (and eligible) subset is exactly what this member owns
   */
  matchesOwned({ assignment }, eligible = null) {
    const owned = indexByTopic(this.ownedPartitions)
    let matched = 0

    for (const topic of Object.keys(assignment)) {
      if (eligible && !eligible.has(topic)) continue
      const partitions = owned.get(topic)
      if (
        partitions == null ||
        partitions.size !== assignment[topic].length ||
        !assignment[topic].every((partition) => partitions.has(partition))
      ) {
        return false
      }
      matched++
    }

    return matched === owned.size
  }

  /**
   * One heartbeat, gated exactly as the classic protocol's is: single-flight, and interval-gated
   * unless the state owes an immediate one or a backoff has come due. The gate is load-bearing -
   * the runner calls this per message, per batch and on every empty fetch round.
   *
   * Within one membership the runner's handler heartbeat and its timer share the one exchange,
   * and the first caller's `guard`, `onAccepted` and `onRefused` govern it. Both callers pass the
   * same live-run guard and the runner's callbacks, so each outcome reaches the runner exactly
   * once, before either caller resumes, whichever caller started it.
   * @param {{ interval: number, guard?: () => Error|null, onAccepted?: Function,
   *   onRefused?: Function }} options `guard` is the live run's refusal, checked at every effect
   *   boundary of the exchange; see `sendHeartbeat` for the callbacks
   * @returns {Promise<boolean>} true only when a heartbeat was sent and answered with success for
   *   the membership the member still holds; false when none was sent, the run was retired or its
   *   answer was dropped
   */
  async heartbeat({ interval, guard, onAccepted, onRefused }) {
    return this.sharedHeartbeat({ interval, guard, onAccepted, onRefused })
  }

  /**
   * Whether {@link ConsumerGroupProtocol#heartbeat} would do nothing now: no exchange is in flight
   * to join and its gate would send none (a state that sends no heartbeat, a pending backoff, or
   * the interval not yet passed with no immediate heartbeat owed and no backoff due). The gate's
   * own checks in its order, side-effect free, so a caller that checks it once per message can
   * skip the call; whenever it is false the call must be made.
   * @param {number} interval the interval the call would pass
   * @returns {boolean}
   */
  heartbeatIdle(interval) {
    if (this.sharedHeartbeat.isRunning()) return false
    if (shouldSkipHeartbeat(this.state)) return true
    const now = performance.now()
    if (this.backoff.pending(now)) return true
    if (this.immediatePending && shouldHeartbeatNow(this.state)) return false
    if (this.backoff.isDue(now)) return false
    return now < this.lastRequestAt + Math.max(interval, this.heartbeatIntervalMs)
  }

  /**
   * Sends one heartbeat, gate-free. Also the leave path: `leaveEpoch` replaces the member epoch and
   * makes the response irrelevant.
   *
   * The "on generated" transitions run against the state the request was BUILT in, not the state
   * its answer arrives in, which is where `onHeartbeatRequestGenerated` runs them upstream: an
   * acknowledgement that failed has still moved the state, and a heartbeat already on the wire when
   * the acknowledgement was decided must not consume it.
   *
   * The membership the call began under (its ownership token and `membershipRevision`) is fixed
   * before the coordinator lookup. For an ordinary heartbeat one refusal - that revision moved, or
   * `guard` refuses - reaches the lookup's publication and the transport's final write check, so
   * a lookup that finishes after the membership was replaced ends the call: nothing is published,
   * built or sent, and its failure is not counted against the replacement. A leave's write is
   * governed by its close operation's `guard` alone.
   *
   * Owns one invariant: an answer is valid if and only if the broker membership the request was
   * sent under (`membershipRevision`, moved by a fencing, a fatal error, a leave or a new join, and
   * never by an assignment apply) is still the member's. An answer to a replaced membership has no
   * effect, even when the rejoin reused the member id and epoch. A valid refusal is charged to the
   * ownership current when it arrives, so an apply between send and answer cannot hide it. A leave
   * completes by its own state rule.
   *
   * One effect guard: `guard` is the caller's authority (the live run for an ordinary heartbeat,
   * the close operation for a leave). Every effect after a suspension - the lookup result, the
   * write, the answer, the backoff, the error's classification, the clock and the `finally` - runs
   * only while the sent membership is still the member's and `guard` does not refuse; a retired
   * ordinary call returns false. Only the wire outcome is classified: a HEARTBEAT listener's throw,
   * of any value, is logged, and the guard is checked again after it before the success applies.
   *
   * The frame is built at its write, from the member's state at that instant (`prepareAtWrite`), so
   * it keeps its place in the connection's queue and states what the member owns when it leaves:
   * a withdrawal while it waits is reported by the frame itself. What is remembered, the epoch an
   * error is judged under and the "on generated" transition all belong to that written frame. A
   * frame that failed before its write acknowledged nothing: its error is classified without an
   * epoch and moves no state, except that a leave completes as it does without a coordinator.
   *
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractHeartbeatRequestManager.java
   * @param {{ sendAllFields?: boolean, leaveEpoch?: number|null, leaveBinding?: object|null,
   *   guard?: () => Error|null, onAccepted?: Function, onRefused?: Function,
   *   fenced?: boolean }} options `guard` is the caller's pre-write and effect refusal; it never
   *   reaches the request. `leaveBinding`: the binding a leave is sent on, never looked up again;
   *   without one the leave is not sent. The callbacks run at most once, with the membership the
   *   exchange began under: `onAccepted(authority, applied)` on a current success that is not a
   *   leave, `applied` when `onSuccess` took the answer; `onRefused(error, authority, joinFailed)`
   *   when a broker refused the coordinator lookup of a current exchange (`reportRefusal`).
   *   `fenced`: a leave `guard` refused also completes nothing
   * @returns {Promise<boolean>} true only for a success answered to the membership the member still
   *   holds (never for a leave); false when nothing was sent or the answer had no effect
   * @throws {Error} the classified error, for every path except a leave, whose errors are swallowed
   */
  async sendHeartbeat({
    sendAllFields = false,
    leaveEpoch = null,
    leaveBinding = null,
    guard,
    onAccepted,
    onRefused,
    fenced,
  }) {
    const authority = exchangeAuthority(this)
    const { token: ownershipToken, revision: membershipAtRequest } = authority
    const current = () => membershipAtRequest === this.membershipRevision && !guard?.()
    // A leave finishes whatever its close now says; a fenced one only while its caller allows.
    const leaveOwned = () => !(fenced && guard?.())
    const refusal =
      leaveEpoch == null
        ? () =>
            membershipAtRequest === this.membershipRevision
              ? (guard?.() ?? null)
              : assignmentChangedError()
        : guard
    const hasCoordinator =
      leaveEpoch != null ? Boolean(leaveBinding) : Boolean(this.coordinatorLookup.currentBinding)

    if (!hasCoordinator) {
      // A leave never waits on `connect()`: it goes through the cluster's retrier and would hold
      // the stop open for tens of seconds. The stop's leave has already had its one bounded lookup
      // (`findLeaveCoordinator`); an unsent leave costs only the session timeout.
      if (leaveEpoch != null) {
        this.logger.debug('Leaving without a heartbeat: no coordinator is known', {
          groupId: this.groupId,
        })
        if (!leaveOwned()) return false
        this.onRequestGenerated({ leaveEpoch, stateAtRequest: this.state })
        return false
      }

      try {
        await this.connect(ownershipToken, undefined, refusal)
      } catch (error) {
        if (!current()) return false
        stampOwnership(error, ownershipToken)
        if (!obsoleteOwnership(this.ownership, error)) {
          this.backoff.onFailedAttempt(performance.now())
          this.reportRefusal(error, authority, onRefused)
        }
        throw error
      }

      if (this.ownershipReplaced(ownershipToken) || !current()) return false
    }

    /**
     * One frame from the member's state at this instant. An epoch-0 frame always states every field.
     * @returns {{ request: object, stateAtRequest: string, assignmentAtRequest: object }}
     */
    const frame = () => ({
      request: buildRequest(this, {
        sendAllFields: sendAllFields || (leaveEpoch == null && this.memberEpoch === 0),
        leaveEpoch,
      }),
      stateAtRequest: this.state,
      assignmentAtRequest: this.localAssignment,
    })
    const admitted = frame()
    if (leaveEpoch === -1 || leaveEpoch === -2) this.sentFields.reset()
    // The transport builds the frame it writes again at that instant, from the same live state, so
    // a frame that waited in the queue states what the member owns at its write. `provisional`
    // becomes `written` only when the connection reports the frame was handed to the socket
    // (`onSent`), so a frame that fails before its write — framing error, queue collision,
    // synchronous socket failure, or a transport that never built it — stamps no epoch and
    // acknowledges nothing. A leave states no ownership, so it is written as admitted.
    let provisional = null
    let written = null
    let answered = false
    const prepareAtWrite = () => {
      provisional = frame()
      return toBrokerPayload(provisional.request)
    }
    const onSent = () => {
      written = provisional
      provisional = null
    }

    this.lastRequestAt = performance.now()
    this.immediatePending = false
    this.backoff.takeDue()

    try {
      let response
      let usedBinding = leaveBinding
      try {
        const heartbeatRequest = {
          ...toBrokerPayload(admitted.request),
          ...(leaveEpoch == null && { prepareAtWrite, onSent }),
          ...(refusal && { guard: refusal }),
        }
        response = await this.coordinatorLookup.send(
          async (broker, binding) => {
            usedBinding = binding
            if (leaveEpoch == null && !this.ownershipReplaced(ownershipToken)) {
              this.coordinator = broker
            }
            return await broker.consumerGroupHeartbeat(heartbeatRequest)
          },
          // An ordinary heartbeat ends at the stop; the leave is the stop's own and is waited for.
          leaveEpoch == null
            ? { guard: refusal, untilStop: true }
            : { binding: leaveBinding, guard: refusal }
        )
        answered = true
      } catch (error) {
        const owned =
          leaveEpoch == null
            ? current()
            : membershipAtRequest === this.membershipRevision && leaveOwned()
        if (!owned) return false
        stampOwnership(error, this.ownership?.token())
        this.sentFields.reset()

        if (leaveEpoch != null) {
          // A leave's answer is deliberately NOT classified. The classification exists to produce a
          // verdict and a state move, and a leave raises no verdict: running the table here would
          // move a leaving member to FATAL or FENCED - states the leave cannot complete out of - and
          // could ask the stopped heartbeat manager for a tick on the way.
          this.logger.debug('The leave heartbeat failed; leaving anyway', {
            groupId: this.groupId,
            error: error.message,
          })
          return false
        }

        // A frame never written carries no epoch the coordinator could have answered about.
        if (!written) {
          const failure = this.classifyHeartbeatError(error, usedBinding)
          this.reportRefusal(failure, authority, onRefused)
          throw failure
        }
        const fencing = error.code === UNKNOWN_MEMBER_ID || error.code === FENCED_MEMBER_EPOCH
        // A fenced join is retried by the next LOST round at once; the backoff paces those joins.
        if (fencing && written.request.MemberEpoch === 0) {
          this.backoff.onFailedAttempt(performance.now(), MIN_FENCED_JOIN_BACKOFF_MS)
        }

        const failure = this.classifyHeartbeatError(
          stampGeneration(error, written.request.MemberEpoch),
          usedBinding
        )
        this.reportRefusal(failure, authority, onRefused)
        throw failure
      }

      if (!current()) return false
      const { request } = written ?? admitted
      this.sentFields.remember(request)
      if (request.SubscribedTopicRegex !== undefined) {
        this.regexUpdated = false
      }
      this.backoff.reset()
      this.emitHeartbeat(request.MemberEpoch)
      if (!current()) return false

      const applied = this.onSuccess(response)
      if (leaveEpoch != null) return false
      onAccepted?.(authority, applied)
      return true
    } finally {
      // A leave completes whatever happened to its frame, as without a coordinator; an unwritten
      // ordinary frame acknowledged nothing, so it moves no state. A successful response from a
      // transport double that resolved without invoking `prepareAtWrite`/`onSent` stands for the
      // admitted frame.
      const sent = written ?? (answered || leaveEpoch != null ? admitted : null)
      if (sent && (leaveEpoch != null ? leaveOwned() : current())) {
        const { stateAtRequest, assignmentAtRequest } = sent
        this.onRequestGenerated({ leaveEpoch, stateAtRequest, assignmentAtRequest })
      }
    }
  }

  /**
   * Emits HEARTBEAT for an answered heartbeat. A listener's throw, whatever value it throws, is
   * logged, never classified: it is not the coordinator's answer.
   * @private
   * @param {number} sentUnderEpoch
   * @returns {void}
   */
  emitHeartbeat(sentUnderEpoch) {
    try {
      this.instrumentationEmitter.emit(HEARTBEAT, {
        groupId: this.groupId,
        memberId: this.memberId,
        groupGenerationId: sentUnderEpoch,
        groupInstanceId: this.groupInstanceId,
      })
    } catch (error) {
      this.logger.error('A HEARTBEAT listener failed', {
        groupId: this.groupId,
        error: describeThrown(error),
      })
    }
  }

  /**
   * The state moves that belong to a request having been GENERATED rather than answered. Only a
   * request that carried the local assignment still owed ends ACKNOWLEDGING: one built before a
   * later apply leaves that apply's acknowledgement to the next heartbeat, which goes out at once.
   * @private
   * @param {{ leaveEpoch: number|null, stateAtRequest: string, assignmentAtRequest?: object }}
   *   options `assignmentAtRequest` is the local assignment the request was built from
   * @returns {void}
   */
  onRequestGenerated({ leaveEpoch, stateAtRequest, assignmentAtRequest }) {
    if (leaveEpoch != null) {
      this.sentFields.reset()
      if (stateAtRequest === LEAVING && this.state === LEAVING) {
        this.transitionTo(this.pollTimerExpired ? STALE : UNSUBSCRIBED)
      }
      return
    }

    // Both halves matter: the request must have been the acknowledgement, and nothing since
    // (a fencing, a fatal answer) may have moved the member out of ACKNOWLEDGING.
    if (
      stateAtRequest !== ACKNOWLEDGING ||
      this.state !== ACKNOWLEDGING ||
      assignmentAtRequest !== this.localAssignment
    ) {
      return
    }

    if (this.needsReconciliation()) {
      this.transitionTo(RECONCILING)
      this.requestRejoinForAssignmentChange()
    } else {
      this.transitionTo(STABLE)
    }
  }

  /**
   * A successful heartbeat response: the interval, the epoch, and possibly a new target. An answer
   * with epoch 0 or below, or with an epoch lower than the member holds, changes nothing but a
   * positive interval.
   * @private
   * @param {{ memberEpoch: number, heartbeatIntervalMs: number, assignment: Object|null }} response
   * @returns {boolean} whether the answer was taken as the membership's, not ignored
   */
  onSuccess(response) {
    if (response.heartbeatIntervalMs > 0) {
      this.heartbeatIntervalMs = response.heartbeatIntervalMs
    }

    // The response's own MemberId is ignored on every version: this client generates its id and
    // keeps it.
    // Epoch 0 is what this member sends to JOIN, never what a coordinator that accepted it answers.
    // Taken as a membership it would install a target and move the machine to RECONCILING, from
    // which the next round's step-0 gate (`memberEpoch <= 0`) would attempt an illegal rejoin.
    if (isNotInGroup(this.state) || isLeavingGroup(this.state) || response.memberEpoch <= 0) {
      this.logger.debug('Ignoring a heartbeat response this member has no use for', {
        groupId: this.groupId,
        state: this.state,
        memberEpoch: response.memberEpoch,
      })
      return false
    }

    // Epochs only grow within one membership, and only one heartbeat is in flight; a rejoin starts
    // from 0, so this never refuses the first epoch of a new membership.
    if (this.memberEpoch > 0 && response.memberEpoch < this.memberEpoch) {
      this.logger.warn(
        'Ignoring a heartbeat response with a lower member epoch than this member holds',
        {
          groupId: this.groupId,
          memberEpoch: response.memberEpoch,
          currentEpoch: this.memberEpoch,
        }
      )
      return false
    }

    this.memberEpoch = response.memberEpoch
    if (!this.#membershipAccepted) {
      this.#membershipAccepted = true
      this.joinCount += 1
    }

    if (this.memberEpoch > 0) {
      this.resolveFirstMembership()
    }

    const targetChanged =
      response.assignment != null && canHandleNewAssignment(this.state)
        ? this.replaceTarget(response.assignment)
        : false

    if (this.target != null) {
      this.evaluateTarget({ targetChanged })
    }
    return true
  }

  /**
   * Replaces the target with what the coordinator sent, bumping its local epoch only when the
   * partitions actually changed. The epoch is what makes a re-acknowledgement of an unchanged
   * partition set visible to the coordinator.
   * @private
   * @param {{ topicPartitions: Array<{ topicId: string, partitions: number[] }> }} assignment
   * @returns {boolean} whether the partitions changed
   */
  replaceTarget(assignment) {
    const byTopicId = new Map(
      assignment.topicPartitions.map(({ topicId, partitions }) => [
        topicId,
        [...partitions].sort((a, b) => a - b),
      ])
    )

    const previous = this.target
    const changed =
      previous == null ||
      previous.byTopicId.size !== byTopicId.size ||
      [...byTopicId].some(([topicId, partitions]) => {
        const before = previous.byTopicId.get(topicId)
        return (
          before == null ||
          before.length !== partitions.length ||
          before.some((partition, index) => partition !== partitions[index])
        )
      })

    this.target = {
      localEpoch: changed ? (previous ? previous.localEpoch : 0) + 1 : previous.localEpoch,
      byTopicId,
    }

    if (changed) {
      this.targetRevision = Symbol('target')
      this.immediateResolutionRevision = null
      this.cluster.retireFirstAddTopics?.(
        [...byTopicId.keys()].map(
          (topicId) => this.cluster.topicName(topicId) || this.assignedTopicNames.get(topicId)
        )
      )
      // A new target is the coordinator asserting these ids exist, so the attempt budget starts
      // over: an id given up on under an older target is worth asking about again.
      for (const topicId of byTopicId.keys()) {
        this.unresolvedAttempts.delete(topicId)
      }
    }

    return changed
  }

  /**
   * Decides what the current target means for the state machine, from live state: whether the
   * member is where the coordinator wants it, and whether a round has to be asked for. A changed
   * target whose resolvable part already equals what a settled member owns is acknowledged under
   * its local epoch with no round, as the Java consumer acknowledges a partially resolved target.
   * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractMembershipManager.java
   * @private
   * @param {{ targetChanged: boolean }} options
   * @returns {void}
   */
  evaluateTarget({ targetChanged }) {
    const wasJoining = this.state === JOINING
    const wasReconciling = this.state === RECONCILING
    const resolved = this.resolveFromCache(this.target)
    const grew = this.recordResolution(resolved)
    const converged = this.matchesOwned(resolved, this.eligibleTopics())

    if (
      converged &&
      targetChanged &&
      (this.state === STABLE || this.state === ACKNOWLEDGING) &&
      this.localAssignment.localEpoch !== this.target.localEpoch
    ) {
      // The coordinator keeps a dropped partition pending revocation until a heartbeat reports
      // owned partitions without it, so a new target is acknowledged even when nothing is applied.
      this.transitionTo(RECONCILING)
      this.adoptLocalAssignment(
        this.target.localEpoch,
        this.appliedSubsetOf(resolved, this.ownedPartitions)
      )
      this.acknowledge()
    } else if (converged) {
      // An apply still running stays RECONCILING, so its `setOwned` acknowledges what it applied.
      if ((wasReconciling && this.pendingResolved == null) || wasJoining) {
        this.transitionTo(STABLE)
      }
    } else {
      if (!wasReconciling && canHandleNewAssignment(this.state)) {
        this.transitionTo(RECONCILING)
      }

      if (targetChanged || grew || !wasReconciling) {
        this.requestRejoinForAssignmentChange()
      }
    }

    const immediate = converged && this.immediateResolutionRevision !== this.targetRevision
    if (converged) this.immediateResolutionRevision = this.targetRevision
    else this.immediateResolutionRevision = null
    this.refreshUnresolvedTopicIds({ immediate })
  }

  /**
   * Asks the cluster to name the target's unknown topic ids, and re-reads the target when a name
   * arrives.
   *
   * Immediately when the coordinator has just handed over ids this member cannot name and no
   * reconciliation step is coming to resolve them - the case nothing else covers, and without it a
   * topic assigned after the member reached its steady state (a regex match, or a subscribed name
   * whose topic was created later) is picked up only after a whole metadata max age. Otherwise on
   * the metadata max age, as the slow retry for ids that stayed unresolved, at most once per
   * metadata max age after the fast attempt budget.
   *
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractMembershipManager.java
   * @private
   * @param {{ immediate: boolean }} options
   * @returns {void}
   */
  refreshUnresolvedTopicIds({ immediate }) {
    if (!this.target || !this.unresolvedTopicIds.size) return
    if (this.resolutionInFlight?.revision === this.targetRevision) return
    const periodic = performance.now() - this.lastMetadataRefreshAt >= this.metadataMaxAge
    if (!immediate && !periodic) return
    const topicIds = [...this.unresolvedTopicIds]
    const isCurrent = this.targetGuard()
    this.refreshMetadataForTopicIds(topicIds, { periodic })
      .then(() => this.onTopicIdsRefreshed(topicIds, isCurrent))
      .catch((error) => {
        if (isCurrent() && isFatalTopicError(error)) {
          this.transitionToFatal(error)
          this.requestRejoinForAssignmentChange()
          return
        }
        if (isCurrent())
          this.logger.debug('Could not re-read the target after refreshing its topic ids', {
            groupId: this.groupId,
            error: error.message,
          })
      })
  }

  /**
   * Schedules reconciliation only for a current response that named a requested target id.
   * @private
   * @param {string[]} topicIds requested ids
   * @param {() => boolean} isCurrent captured membership/target predicate
   * @returns {void}
   */
  onTopicIdsRefreshed(topicIds, isCurrent) {
    if (!isCurrent()) return
    if (!topicIds.some((topicId) => this.cluster.topicName(topicId) != null)) return
    this.evaluateTarget({ targetChanged: false })
  }

  /**
   * Tells the round loop that the coordinator wants a different assignment, so a reconciliation
   * step runs. A no-op before the coordinator is attached: the join itself will reconcile.
   * @private
   * @returns {void}
   */
  requestRejoinForAssignmentChange() {
    if (!this.rebalanceCoordinator) return

    this.rebalanceCoordinator.requestRejoin({
      kind: 'revoked',
      reason: 'assignment-changed',
      error: assignmentChangedError(),
    })
  }

  /**
   * Whether this failure is "the cluster cannot serve ConsumerGroupHeartbeat at all".
   *
   * Version negotiation raises `KafkaJSServerDoesNotSupportApiKey` before a request is ever framed,
   * so the failure carries no protocol error code: without this test it reads as a transport
   * failure and the member retries a request the cluster can never answer, for as long as the
   * process runs.
   * @private
   * @param {Error} error
   * @returns {boolean}
   */
  isUnsupportedApi(error) {
    return (
      error.name === 'KafkaJSServerDoesNotSupportApiKey' &&
      error.apiKey === apiKeys.ConsumerGroupHeartbeat
    )
  }

  /**
   * Turns a failed heartbeat into a state move plus the error the verdict path will read.
   *
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractHeartbeatRequestManager.java
   * @private
   * @param {Error} error
   * @returns {Error} the error to raise
   */
  classifyHeartbeatError(error, usedBinding = null) {
    // The stop's refusal is this member's own, neither an answer nor a lost connection.
    if (error?.type === 'CONSUMER_STOPPING') return error
    if (obsoleteOwnership(this.ownership, error)) return error
    learnOwnershipLoss(this.ownership, error, REBALANCE_PATHS.HEARTBEAT, 'consumer')
    const { code } = error

    // A coordinator lookup that ended is no answer, whatever code its wrapper copied: the member
    // keeps its membership and backs off, as connect() does, also when the lookup was refused
    // (`reportRefusal` hands a refusal to the runner's crash path; Java reports it from poll()).
    if (lookupOutcomeOf(error) !== null) {
      this.invalidateCoordinatorBinding(usedBinding, error)
      this.backoff.onFailedAttempt(performance.now())
      return error
    }

    if (losesCoordinator(error)) {
      // Only the failed binding is invalidated, so a stale failure cannot drop a newer one. A
      // NOT_COORDINATOR or COORDINATOR_NOT_AVAILABLE answer is re-found at once and marked due
      // rather than merely scheduled: `immediatePending` is honoured only in the three states that
      // owe a heartbeat now, and a coordinator move is likeliest to land in STABLE or RECONCILING,
      // where the tick armed below would send nothing. A transport failure backs off instead.
      if (this.invalidateCoordinatorBinding(usedBinding, error)) {
        if (typeof code === 'number') {
          this.backoff.retryNow()
          this.requestTick()
        } else {
          this.backoff.onFailedAttempt(performance.now())
        }
      }
      return error
    }

    if (code === COORDINATOR_LOAD_IN_PROGRESS) {
      this.logger.info('The group coordinator is still loading; retrying the heartbeat', {
        groupId: this.groupId,
      })
      this.backoff.onFailedAttempt(performance.now())
      return error
    }

    if (code === UNKNOWN_MEMBER_ID || code === FENCED_MEMBER_EPOCH) {
      this.transitionToFenced(error)
      return error
    }

    if (code === UNSUPPORTED_VERSION || this.isUnsupportedApi(error)) {
      const unsupported = unsupportedConsumerProtocolError(error)
      learnOwnershipLoss(this.ownership, unsupported, REBALANCE_PATHS.HEARTBEAT, 'consumer')
      return this.transitionToFatal(unsupported, true)
    }

    if (code === INVALID_REGULAR_EXPRESSION) {
      if (!error.message.startsWith(INVALID_REGEX_PREFIX)) {
        error.message = `${INVALID_REGEX_PREFIX}${error.message}`
      }
      return this.transitionToFatal(error, true)
    }

    if (code === TOPIC_AUTHORIZATION_FAILED) {
      // Deliberately not fatal and not a verdict: the member stays where it is so it recovers on
      // its own if the missing ACLs are added.
      if (this.unauthorizedMessage !== error.message) {
        this.unauthorizedMessage = error.message
        this.logger.error(
          'Not authorized to read an assigned topic; the member stays in the group',
          {
            groupId: this.groupId,
            error: error.message,
          }
        )
      }
      return error
    }

    if (code === GROUP_ID_NOT_FOUND) {
      return this.state === UNSUBSCRIBED ? error : this.heartbeatFatal(error)
    }

    if (isConsumerProtocolFatal(error)) {
      return this.transitionToFatal(error, true)
    }

    if (error.name === 'KafkaJSInvariantViolation') {
      // This client's own bug, raised on the request path. Backing off and dropping
      // the coordinator would treat a defect that recurs on every heartbeat as a network problem.
      return error
    }

    if (typeof code !== 'number') {
      // Not an answer and of no known kind: handled like a transport failure.
      if (this.invalidateCoordinatorBinding(usedBinding, error)) {
        this.backoff.onFailedAttempt(performance.now())
      }
      return error
    }

    return this.heartbeatFatal(error)
  }

  /**
   * Ends the membership for a current answer the code table does not call fatal. The mark lets
   * the verdict, the runner and the restart policy agree with this decision, and the loss is
   * learned before any of them can await.
   * @private
   * @param {Error} error the decoded answer
   * @returns {Error} the same error, marked
   */
  heartbeatFatal(error) {
    stampHeartbeatFatal(error)
    learnOwnershipLoss(this.ownership, error, REBALANCE_PATHS.HEARTBEAT, 'consumer')
    return this.transitionToFatal(error, true)
  }

  /**
   * Performs the state move a fencing implies, wherever it was learned - the heartbeat, an offset
   * commit or a fetch. Idempotent, because the same fencing can arrive twice.
   *
   * The epoch is deliberately NOT zeroed here: the stale-answer guard compares the epoch an error
   * was sent under against the one the member holds, so zeroing it now would make every fencing
   * verdict look stale and be dropped, leaving a member that sends nothing and never rejoins. The
   * rejoin zeroes it when it consumes the verdict.
   * @param {Error} error
   * @param {import('../rebalanceCoordinator').Verdict} [verdict] already-bounded verdict, when available
   * @returns {void}
   */
  onMembershipError(error, verdict) {
    if (verdict) {
      if (isObsoleteVerdict(this.ownership, verdict)) return
      learnOwnershipLoss(this.ownership, error, REBALANCE_PATHS.MEMBERSHIP, 'consumer', verdict)

      const fatal =
        typeof verdict.fatal === 'boolean' ? verdict.fatal : isConsumerProtocolFatal(error)
      if (verdict.kind === 'lost' && !fatal) {
        this.transitionToFenced(error)
        return
      }

      if (fatal) {
        this.transitionToFatal(error)
      }
      return
    }

    if (obsoleteOwnership(this.ownership, error)) return
    const resolved = resolveRebalanceAction(error, REBALANCE_PATHS.MEMBERSHIP, {
      kind: 'consumer',
    })
    learnOwnershipLoss(this.ownership, error, REBALANCE_PATHS.MEMBERSHIP, 'consumer')

    if (resolved?.action === 'lost' && !resolved.fatal) {
      this.transitionToFenced(error)
      return
    }

    if (resolved?.fatal ?? isConsumerProtocolFatal(error)) {
      this.transitionToFatal(error)
    }
  }

  /**
   * @private
   * @param {Error} error the fencing that caused it, which also fails an outstanding join
   * @returns {void}
   */
  transitionToFenced(error) {
    if (isNotInGroup(this.state)) return

    this.transitionTo(FENCED)
    this.sentFields.reset()
    this.clearTarget()
    // A fencing that lands while the join is awaited has to reach the round, or the step would sit
    // there until its deadline for an error the round knows how to recover from.
    this.rejectFirstMembership(error)
  }

  /**
   * @private
   * @param {Error} error
   * @param {boolean} [heartbeat=false] whether `error` is a current heartbeat answer, which the run
   *   receives before the diagnostic below, so no observer of it can run first
   * @returns {Error} the same error, so callers can `return this.transitionToFatal(e)`
   */
  transitionToFatal(error, heartbeat = false) {
    this.fatalError = error

    // FENCED and STALE included: a fatal error learned on the commit or fetch path while the
    // member is out of the group must still end the membership, or `rebalance()` - which only
    // throws `fatalError` from FATAL - would rejoin straight back into it.
    if (this.state !== FATAL) {
      this.transitionTo(FATAL)
      this.sentFields.reset()
      this.clearTarget()
    }
    if (heartbeat) this.onHeartbeatFatal?.(error)

    this.logger.error('The consumer group membership failed fatally', {
      groupId: this.groupId,
      memberId: this.memberId,
      error: error.message,
    })

    this.rejectFirstMembership(error)

    return error
  }

  /**
   * Leaves the group: commit what is owned, report it, and send a heartbeat carrying the leave
   * epoch. Legal from every state - a member that is already out sends nothing rather than
   * throwing, which matters because a poll-interval overrun is the commonest way a consumer ends
   * up being stopped.
   *
   * `leaveGroup` picks the leave heartbeat's epoch and whether it is sent at all: `true` is -1 for
   * every member, `undefined` is -1 for a dynamic member and -2 for a static one, and `false` is -2
   * for a static member and nothing for a dynamic one, which is then left to expire. Everything
   * else a leave does (the commit, the revocation, the clearing) happens whatever its value. A call
   * that joins a leave already under way keeps that leave's choice.
   * @param {{ leaveGroup?: boolean, operation?: import('./interface').ConsumerOperation }} [options]
   *   the close `operation`, when given, refuses the leave heartbeat's write once it expires
   * @returns {Promise<void>}
   */
  async leave(options) {
    if (isLeavingGroup(this.state)) {
      return this.joinInFlightLeave()
    }

    return this.trackLeave(this.sharedLeave(options))
  }

  /**
   * Waits for the leave that is already on the wire instead of starting a second one.
   *
   * The two leave paths are different entry points, so the single flight around `leave()` does not
   * cover a stop that lands while a poll-expiry leave is in flight - and a second leave would run
   * `PREPARE_LEAVING` from `LEAVING`, an edge the machine forbids. The invariant violation it
   * raised was swallowed by the runner's shutdown catch, so the stop looked clean.
   * @private
   * @returns {Promise<void>}
   */
  async joinInFlightLeave() {
    await this.inFlightLeave
  }

  /**
   * Records the leave that is on the wire, so the other entry point can join it. Both paths go
   * through this, and the field is cleared however the leave settles.
   * @private
   * @param {Promise<void>} leaving
   * @returns {Promise<void>}
   */
  trackLeave(leaving) {
    this.inFlightLeave = leaving.finally(() => {
      this.inFlightLeave = null
    })

    return this.inFlightLeave
  }

  /**
   * The leave itself, run once however many callers asked for it: commit, report the partitions,
   * send the leave heartbeat, park the member out of the group. Under a close `operation` the
   * commit is bounded and fenced by it, and once it expires nothing further is reported, mutated or
   * sent from this abandoned continuation.
   * @private
   * @param {{ leaveGroup?: boolean, operation?: import('./interface').ConsumerOperation }} [options]
   *   see `leave`
   * @returns {Promise<void>}
   * @throws {Error} the operation's refusal, when it expired during the commit
   */
  async performLeave(options) {
    // Whatever join was in flight is abandoned by the leave, from every state, and it is FAILED
    // rather than quietly resolved: a leave runs only from a stop, and a round told the join
    // succeeded would go on to apply an assignment for a member that is on its way out. The
    // deferred carries its own `catch`, so a rejection nobody awaits stays observed.
    this.rejectFirstMembership(consumerStoppingError())

    if (this.state === FENCED) {
      this.clearTarget()
      this.ownedPartitions = []
      this.transitionTo(UNSUBSCRIBED)
      return
    }

    if (isNotInGroup(this.state)) {
      return
    }

    this.transitionTo(PREPARE_LEAVING)

    const releasing = this.ownedPartitions

    const operation = options?.operation

    if (this.memberEpoch > 0) {
      await this.releaseOwnedPartitions(releasing, operation)
      operation?.check()
      this.emitPartitions(PARTITIONS_REVOKED, releasing)
    } else if (releasing.length) {
      // Already out of the group: nothing may be committed under an epoch the coordinator dropped.
      this.emitPartitions(PARTITIONS_LOST, releasing)
    }

    await this.sendLeaveHeartbeat(options?.leaveGroup, operation, { lookUp: true })
  }

  /**
   * The poll-expiry variant: no commit, no partition events, the response ignored, and the member
   * parks in a state that sends nothing until the recovering round rejoins it.
   * @param {import('./interface').ConsumerOperation} [operation] refuses the leave's write and its
   *   answer
   * @returns {Promise<void>}
   */
  async leaveForPollExpiry(operation) {
    if (isNotInGroup(this.state)) return

    if (isLeavingGroup(this.state)) {
      return this.joinInFlightLeave()
    }

    return this.trackLeave(this.performPollExpiryLeave(operation))
  }

  /**
   * The poll-expiry leave itself, once the guards have let it start.
   * @private
   * @param {import('./interface').ConsumerOperation} [operation] refuses the leave's write and its
   *   answer
   * @returns {Promise<void>}
   */
  async performPollExpiryLeave(operation) {
    this.clearFirstMembership()
    this.pollTimerExpired = true
    this.transitionTo(PREPARE_LEAVING)
    this.ownedPartitions = []

    await this.sendLeaveHeartbeat(undefined, operation, { fenced: true })
  }

  /**
   * Sends the one heartbeat that announces the leave, at the negative epoch the member's kind of
   * membership calls for, and clears everything the membership held. A dynamic member that was told
   * to remain in the group (`leaveGroup: false`) clears the same things and sends nothing, and the
   * leave ends the way one does when no coordinator is known.
   * @private
   * @param {boolean} [leaveGroup] the caller's choice, `undefined` for the default
   * @param {import('./interface').ConsumerOperation} [operation] the close that owns this leave
   * @param {{ fenced?: boolean, lookUp?: boolean }} [options] `fenced`: once `operation` refuses,
   *   the answer completes nothing. `lookUp`: a coordinator the membership has no connected binding
   *   for (`CoordinatorLookup#connectedBinding`) is looked up once before the leave is sent
   *   (`findLeaveCoordinator`), and the leave goes out only on a connected binding; the stop's
   *   leave asks for it
   * @returns {Promise<void>}
   */
  async sendLeaveHeartbeat(leaveGroup, operation, { fenced = false, lookUp = false } = {}) {
    this.#membershipAccepted = false
    this.ownedPartitions = []
    this.clearTarget()
    this.localAssignment = { localEpoch: 0, byTopicId: new Map() }
    const isStatic = Boolean(this.groupInstanceId)
    this.memberEpoch = leaveEpochFor(isStatic, leaveGroup)
    this.transitionTo(LEAVING)

    if (leaveGroup === false && !isStatic) {
      this.logger.debug('Leaving without a heartbeat: the member was told to remain in the group', {
        groupId: this.groupId,
      })
      this.onRequestGenerated({
        leaveEpoch: this.memberEpoch,
        stateAtRequest: LEAVING,
      })
      return
    }

    this.immediatePending = true
    // A heartbeat lookup the stop cut short publishes its binding before the connection opens.
    if (lookUp && !this.coordinatorLookup.connectedBinding) {
      await this.findLeaveCoordinator(operation)
    }

    // Sent directly, never through the heartbeat manager: by the time a leave runs the chain has
    // already been cancelled, and re-arming it would leave heartbeats running after the member has
    // gone and a timer holding the process open.
    await this.sendHeartbeat({
      sendAllFields: false,
      leaveEpoch: this.memberEpoch,
      leaveBinding: lookUp
        ? this.coordinatorLookup.connectedBinding
        : this.coordinatorLookup.currentBinding,
      guard: operation?.guard,
      fenced,
    })
  }

  /**
   * Looks up the coordinator a stop's leave has lost, once. The wait ends at the close deadline
   * and at most `requestTimeout` from now, so the stop never waits out the cluster's retrier, and
   * a forced close ends it at once. When no coordinator is found the leave goes on without its
   * heartbeat after one warning, and the coordinator removes the member when its session expires.
   * Once found, the leave waits, within the same bound, for the calls the membership still has in
   * flight: a commit the stop accepted shared this lookup and is written before the leave, so the
   * coordinator never sees the leave first and refuses the commit as from an unknown member.
   * @private
   * @param {import('./interface').ConsumerOperation} [operation] the close that owns this leave
   * @returns {Promise<void>} resolves also when the lookup failed
   */
  async findLeaveCoordinator(operation) {
    const now = operation?.now ?? (() => performance.now())
    const bound = new ConsumerOperation({
      deadlineAt: Math.min(operation?.deadlineAt ?? Infinity, now() + this.requestTimeout),
      guard: operation?.guard,
      now,
    })
    const unlink = operation?.register((error) => bound.retire(error))
    try {
      await this.coordinatorLookup.resolve({
        fence: bound,
        maxRetryTime: this.backoff.maxRetryTime,
      })
      await this.coordinatorLookup.drain(bound.remaining())
    } catch (error) {
      this.logger.warn('Leaving without a heartbeat: no coordinator was found before the close', {
        groupId: this.groupId,
        memberId: this.memberId,
        error: error.message,
      })
    } finally {
      unlink?.()
      bound.finish()
    }
  }

  /**
   * Commits what the member owns before it gives the partitions up. A failure is logged and the
   * leave goes on, unless the close `operation` expired, which the caller checks next.
   * @private
   * @param {import('./interface').TopicPartitions[]} partitions
   * @param {import('./interface').ConsumerOperation} [operation] the close that owns this leave
   * @returns {Promise<void>}
   */
  async releaseOwnedPartitions(partitions, operation) {
    if (!this.commitBeforeRelease || !partitions.length) return

    try {
      await (operation
        ? this.commitBeforeRelease(partitions, { operation })
        : this.commitBeforeRelease(partitions))
    } catch (error) {
      this.logger.warn('Commit before leaving the group failed; leaving anyway', {
        groupId: this.groupId,
        error: error.message,
      })
    }
  }

  /**
   * @private
   * @param {string} event
   * @param {import('./interface').TopicPartitions[]} partitions
   * @returns {void}
   */
  emitPartitions(event, partitions) {
    if (!this.rebalanceCoordinator || !partitions.length) return

    this.rebalanceCoordinator.emitPartitions(event, partitions)
  }

  /**
   * Drops this member's epoch and everything held under it. The member id is kept whatever the
   * caller asks: the coordinator knows this member by an id the client generated, and a new one
   * would be a new member.
   * @param {{ clearMemberId?: boolean }} [options]
   * @returns {void}
   */
  resetGeneration({ clearMemberId = false } = {}) {
    if (clearMemberId) {
      this.logger.debug('Keeping the member id: this protocol generates it once per membership', {
        groupId: this.groupId,
        memberId: this.memberId,
      })
    }

    this.memberEpoch = 0
    this.ownedPartitions = []
    this.localAssignment = { localEpoch: 0, byTopicId: new Map() }
    this.clearTarget()
    this.sentFields.reset()
  }

  /** @returns {import('./interface').TopicPartitions[]} */
  owned() {
    return this.ownedPartitions
  }

  /**
   * Shrinks `owned` to its intersection with the given set - it never widens. Called before the
   * apply touches the offset manager, so a revoked partition stops being advertised before an
   * offset can be resolved for it.
   * @param {import('./interface').TopicPartitions[]} topicPartitions
   * @returns {void}
   */
  narrowOwned(topicPartitions) {
    const keep = indexByTopic(topicPartitions)

    this.ownedPartitions = this.ownedPartitions
      .map(({ topic, partitions }) => ({
        topic,
        partitions: partitions.filter((partition) => {
          const kept = keep.get(topic)
          return kept !== undefined && kept.has(partition)
        }),
      }))
      .filter(({ partitions }) => partitions.length > 0)
  }

  /**
   * Widens `owned` to what was applied AND, when a reconciliation was under way, acknowledges it.
   * Called only by a usable install, an empty one included.
   *
   * What is acknowledged is what was **applied**, which is not always what the step returned: the
   * apply legitimately drops topics the consumer is no longer subscribed to before it calls back
   * here. Acknowledging the returned set instead would tell the coordinator this member holds
   * partitions it does not, and the coordinator would never reassign them.
   *
   * Outside a reconciliation nothing is acknowledged, since no step result is owed.
   * @param {import('./interface').TopicPartitions[]} topicPartitions the set actually applied
   * @returns {void}
   */
  setOwned(topicPartitions) {
    const resolved = this.pendingResolved
    if (
      this.ownership?.isWithheld &&
      resolved?.targetRevision !== undefined &&
      resolved.targetRevision !== this.targetRevision
    ) {
      return
    }

    this.ownedPartitions = topicPartitions
    this.pendingResolved = null

    if (this.state !== RECONCILING) {
      return
    }

    if (resolved) {
      this.adoptLocalAssignment(
        this.target ? this.target.localEpoch : this.localAssignment.localEpoch,
        this.appliedSubsetOf(resolved, topicPartitions)
      )
    }

    this.acknowledge()
  }

  /**
   * Stops advertising ownership before the join of a round that gives everything up. It is not an
   * apply: nothing is acknowledged, and a withheld member stays withheld (`GroupOwnership`).
   * @returns {void}
   */
  clearOwnedForRejoin() {
    this.ownedPartitions = []
    this.pendingResolved = null
  }

  /**
   * Gives up the whole owned set for a withheld assignment, without acknowledging anything. The
   * owned partitions and the local assignment become empty under the same local epoch, so the next
   * heartbeat reports no owned partitions, and the member epoch is kept. A step result not applied
   * yet is dropped: only a later successful apply (`setOwned`) acknowledges the target.
   *
   * Until the next usable install (`GroupOwnership#isWithheld`), through any loss and rejoin, every
   * heartbeat carries the empty owned set explicitly: the coordinator reads an omitted set as
   * "unchanged" and, for partitions it later revokes, as still owned (Kafka 4.0.0 to 4.4.0
   * `CurrentAssignmentBuilder#ownsRevokedPartitions`), so only the explicit empty set lets it
   * complete a revocation before its rebalance timeout.
   *
   * A member in the group that still holds a target it no longer owns moves to RECONCILING, so an
   * acknowledgement in flight cannot settle it as STABLE. When partitions were advertised, the
   * interval since the last heartbeat counts as elapsed, so the next tick sends one in whatever
   * in-group state the member is, also after a heartbeat in flight answers; an armed backoff still
   * paces it. No round is asked for.
   * @returns {void}
   */
  withdrawOwned() {
    const advertised = this.localAssignment.byTopicId.size > 0
    this.ownedPartitions = []
    this.pendingResolved = null
    this.localAssignment = { localEpoch: this.localAssignment.localEpoch, byTopicId: new Map() }
    if (this.state !== STABLE && this.state !== RECONCILING && this.state !== ACKNOWLEDGING) return
    if (this.needsReconciliation()) this.transitionTo(RECONCILING)
    if (!advertised) return
    this.lastRequestAt = -Infinity
    this.requestTick()
  }

  /**
   * Narrows a resolved subset to the partitions that were actually applied, keeping the topic-id
   * keys the wire form needs. A topic left with nothing applied drops out entirely.
   * @private
   * @param {{ byTopicId: Map<string, number[]> }} resolved what the step returned
   * @param {import('./interface').TopicPartitions[]} topicPartitions what the apply kept
   * @returns {{ byTopicId: Map<string, number[]> }}
   */
  appliedSubsetOf(resolved, topicPartitions) {
    const applied = indexByTopic(topicPartitions)
    const byTopicId = new Map()

    for (const [topicId, partitions] of resolved.byTopicId) {
      const name = this.cluster.topicName(topicId) || this.assignedTopicNames.get(topicId)
      const kept = name ? applied.get(name) : undefined
      const keptPartitions = kept ? partitions.filter((partition) => kept.has(partition)) : []

      if (keptPartitions.length) byTopicId.set(topicId, keptPartitions)
    }

    return { byTopicId }
  }

  /**
   * The difference between what this member owns and what it was just assigned.
   * @param {import('./interface').TopicPartitions[]} assignment
   * @returns {{ added: import('./interface').TopicPartitions[],
   *   revoked: import('./interface').TopicPartitions[] }}
   */
  diffAssignment(assignment) {
    const assigned = indexByTopic(assignment)
    const owned = indexByTopic(this.ownedPartitions)

    return {
      added: subtract(assigned, owned),
      revoked: subtract(owned, assigned),
    }
  }

  /** Static membership is available from the first version of this protocol. @returns {void} */
  warnIfStaticMembershipInactive() {}

  /** There is no client-side assignor to notify. @returns {void} */
  notifyAssignment() {}

  /** There is no client-side assignor state to clear. @returns {void} */
  clearAssignerState() {}
}
