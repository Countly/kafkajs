const partitionMetadata = require('../assigners/partitionMetadata')
const describeThrown = require('../../network/describeThrown')
const sharedPromiseTo = require('../../utils/sharedPromiseTo')
const apiKeys = require('../../protocol/requests/apiKeys')
const { requests } = require('../../protocol/requests')
const Encoder = require('../../protocol/encoder')
const { readAssignmentRows, readSyncAssignment, decodeApplied } = require('../assignmentRows')
const {
  isMalformedGroupAnswer,
  INVALID_ASSIGNER_OUTPUT,
} = require('../../protocol/requests/groupProtocolCheck')
const {
  KafkaJSError,
  KafkaJSNonRetriableError,
  KafkaJSPartialMessageError,
  KafkaJSConnectionError,
  KafkaJSRequestTimeoutError,
  isStaleCoordinator,
} = require('../../errors')
const {
  events: { HEARTBEAT },
} = require('../instrumentationEvents')
const { EAGER, COOPERATIVE } = require('./interface')
const AssignerOffers = require('./assignerOffers')
const OwnedPartitionClaims = require('./ownedPartitionClaims')
const privateBytes = require('./privateBytes')
const { readTopics, readOwnedPartitions } = require('./subscriptionReaders')
const LeaderUnionWatch = require('../leaderUnionWatch')
const CoordinatorLookup = require('../coordinatorLookup')
const {
  stampGeneration,
  stampOwnership,
  stampMembership,
  joinDeadlineError,
} = require('../rebalanceErrorContract')

/** The protocol type of every consumer group, sent on JoinGroup. */
const PROTOCOL_TYPE = 'consumer'

/**
 * What the coordinator logs when the consumer leaves; the Java client sends the same text.
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 */
const LEAVE_REASON = 'the consumer is being closed'

/**
 * Whether a heartbeat error leaves the cached coordinator unusable: the connection to it failed,
 * closed or timed out, or it answered that it is not, or not yet, the coordinator. The Java client
 * marks its coordinator unknown on the same errors and looks it up before the next heartbeat.
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 * @param {Error} error
 * @returns {boolean}
 */
const losesCoordinator = (error) =>
  error instanceof KafkaJSConnectionError ||
  error instanceof KafkaJSRequestTimeoutError ||
  isStaleCoordinator(error)

/** Maximum valid JavaScript array length (2^32 - 1). */
const MAX_ARRAY_LENGTH = 0xffffffff

/**
 * Captures one assignment row into a frozen plain object with a normalized wire member id and
 * private unpooled assignment bytes. Validation and copying of `memberAssignment` happen in one
 * strict operation (`privateBytes.strict`) so non-byte TypedArrays and prototype-chain proxies
 * are rejected without reaching traps or string conversion hooks, and `null`/`undefined`
 * normalizes to a zero-length `Buffer` for Kafka's non-nullable SyncGroup assignment schema.
 * @param {{ memberId: string, memberAssignment: Buffer|string|null|undefined }} row
 * @returns {Readonly<{ memberId: string, memberAssignment: Buffer }>}
 * @throws {TypeError} when `row` is not an object, `memberId` is not a string, or
 *   `memberAssignment` is not a genuine `Buffer`, a string, or nullish
 */
const capturePlanRow = (row) => {
  if (row == null || typeof row !== 'object') {
    throw new TypeError('Each assignment row must be an object')
  }
  const { memberId, memberAssignment } = row
  if (typeof memberId !== 'string') {
    throw new TypeError('Each assignment row must have a string memberId')
  }
  return Object.freeze({
    memberId: Encoder.sentForm(memberId),
    memberAssignment: privateBytes.strict(memberAssignment),
  })
}

/**
 * Refuses any decoded assignment row that assigns partitions under a null topic name. The classic
 * receive path (`decodeApplied` / `readSyncAssignment`) rejects null topic names on SyncGroup
 * receipt while public `MemberAssignment.decode` turns a null topic key into `"null"`, so both
 * eager and cooperative leader plans must reject null topics with partitions before `beforeSync`
 * and before any SyncGroup is written.
 * @param {string} memberId normalized wire member id
 * @param {{ topics: Array<{ topic: string|null, partitions: number[]|null }>|null }|null} decoded
 * @returns {void}
 * @throws {TypeError} when a topic row has `topic === null` and one or more partitions
 */
const assertNoNullTopicWithPartitions = (memberId, decoded) => {
  for (const { topic, partitions } of (decoded && decoded.topics) || []) {
    if (!partitions || partitions.length === 0) continue
    if (topic === null) {
      const error = new TypeError(
        `Assignment for member "${memberId}" names a null topic with partitions [${partitions.join(', ')}]; every assigned topic row must name a topic`
      )
      error.type = INVALID_ASSIGNER_OUTPUT
      throw error
    }
  }
}

/**
 * The leader's own copy of the plan an assigner returned, read in one ascending indexed pass into
 * a frozen array of frozen rows with private unpooled `Buffer` storage, so nothing the assigner
 * keeps (including a `Buffer` subclass, a retained pool slab or a `SharedArrayBuffer`) can change
 * the plan that is checked and written. Never reads or invokes `map`, `forEach`, an iterator,
 * species, or any `Buffer` method or conversion hook on the assigner's return value.
 *
 * Validation precedence and cost:
 * 1. Collection and row capture (O(M) single ascending pass): requires a real `Array`, a valid
 *    non-negative integer `length` (0..2^32-1), an own property at each index (refusing holes and
 *    inherited sparse slots), an object row, a string `memberId`, and a strict `Buffer`/string/
 *    nullish `memberAssignment`, freezing each row and the array (`TypeError` on any violation).
 * 2. Assignment row decoding and null-topic check (O(total assignment bytes) single pass): decodes
 *    each non-null `memberAssignment` once and refuses any null topic carrying partitions with
 *    `TypeError` in both eager and cooperative modes. In eager mode (`requireDecodable: false`),
 *    opaque bytes that are not valid `ConsumerProtocolAssignment` frames are preserved; in
 *    cooperative mode (`requireDecodable: true`), truncated assignments throw
 *    `KafkaJSPartialMessageError`. The decoded rows are returned for reuse by
 *    {@link OwnedPartitionClaims#assertPlan} so cooperative R1/R2 validation never decodes twice.
 *
 * @param {Array<{ memberId: string, memberAssignment: Buffer|string|null|undefined }>} rows as
 *   returned by the assigner
 * @param {{ requireDecodable?: boolean }} [options]
 * @returns {{
 *   plan: ReadonlyArray<Readonly<{ memberId: string, memberAssignment: Buffer }>>,
 *   decodedRows: Array<{ version: number, topics: Array<{ topic: string|null, partitions: number[]|null }>|null, userData: Buffer|null }|null>
 * }}
 * @throws {TypeError} when `rows` is not a real Array, has an invalid length, contains a hole or
 *   inherited slot, has a non-object row, has a non-string `memberId`, has an unsupported
 *   `memberAssignment`, or assigns partitions under a null topic name
 * @throws {KafkaJSPartialMessageError} in cooperative mode (`requireDecodable: true`) when an
 *   assignment buffer is truncated
 */
const ownPlan = (rows, { requireDecodable = false } = {}) => {
  if (!Array.isArray(rows)) {
    throw new TypeError('A partition assigner must return an array of member assignments')
  }
  const { length } = rows
  if (
    typeof length !== 'number' ||
    !Number.isInteger(length) ||
    length < 0 ||
    length > MAX_ARRAY_LENGTH
  ) {
    throw new TypeError('A partition assigner must return an array with a valid length')
  }
  const plan = new Array(length)
  for (let index = 0; index < length; index++) {
    if (!Object.prototype.hasOwnProperty.call(rows, index)) {
      throw new TypeError(`Assignment plan is missing an own row at index ${index}`)
    }
    plan[index] = capturePlanRow(rows[index])
  }
  Object.freeze(plan)

  const decodedRows = new Array(length)
  for (let index = 0; index < length; index++) {
    const { memberId, memberAssignment } = plan[index]
    let decoded = null
    if (memberAssignment.length > 0) {
      try {
        decoded = readAssignmentRows(memberAssignment)
      } catch (error) {
        if (requireDecodable || !(error instanceof KafkaJSPartialMessageError)) {
          throw error
        }
      }
    }
    assertNoNullTopicWithPartitions(memberId, decoded)
    decodedRows[index] = decoded
  }

  return { plan, decodedRows }
}

/**
 * Reads a peer subscription's topic list for the leader union, returning an empty list when the
 * peer's topic list cannot be decoded so eager rounds are never blocked by opaque peer metadata.
 * @param {Buffer|null|undefined} memberMetadata
 * @returns {string[]}
 */
const readPeerTopics = (memberMetadata) => {
  try {
    return readTopics(memberMetadata)
  } catch (error) {
    if (error instanceof KafkaJSPartialMessageError) return []
    throw error
  }
}

/**
 * Membership over the classic JoinGroup/SyncGroup protocol.
 *
 * Owns the coordinator handle, the four classic group requests, the membership fields the
 * coordinator hands back, the set of partitions this member currently owns, and the assignor
 * selection the leader performs. It owns no loop, no retry policy and no rebalance event: one
 * call to `rebalance()` is exactly one JoinGroup followed by one SyncGroup.
 *
 * @see https://kafka.apache.org/43/design/protocol
 * @implements {import('./interface').GroupProtocol}
 */
module.exports = class ClassicGroupProtocol {
  /**
   * @param {object} options
   * @param {import('../groupOwnership')} [options.ownership=null] fences obsolete answers before membership changes
   * @param {import('../../../types').Cluster} options.cluster
   * @param {string} options.groupId
   * @param {string|null} options.groupInstanceId static membership id (KIP-345)
   * @param {number} options.sessionTimeout
   * @param {number|null} [options.heartbeatInterval] how long between heartbeats, in
   *   milliseconds; null leaves the cadence to whoever schedules the heartbeats
   * @param {number} options.rebalanceTimeout the value sent on the wire as RebalanceTimeoutMs
   * @param {import('../../../types').Assigner[]} options.assigners
   * @param {import('./interface').RebalanceProtocol} [options.mode]
   * @param {string} [options.rackId] the consumer's rack; the empty string means "no rack"
   * @param {string|null} [options.retainedMemberId] an id a crashed membership of this consumer held;
   *   the first JoinGroup sends it, as it would a pending id
   * @param {import('../coordinatorLookup')} [options.coordinatorLookup] the membership's one
   *   pending coordinator lookup, shared with its commits; this protocol's own when absent
   * @param {import('../../instrumentation/emitter')} options.instrumentationEmitter
   * @param {import('../../../types').Logger} options.logger
   */
  constructor({
    cluster,
    groupId,
    groupInstanceId = null,
    sessionTimeout,
    rebalanceTimeout,
    heartbeatInterval = null,
    ownership = null,
    assigners,
    mode = EAGER,
    rackId = '',
    retainedMemberId = null,
    coordinatorLookup = new CoordinatorLookup({ cluster, groupId }),
    instrumentationEmitter,
    logger,
  }) {
    this.cluster = cluster
    this.coordinatorLookup = coordinatorLookup
    this.ownership = ownership
    this.groupId = groupId
    this.groupInstanceId = groupInstanceId
    this.sessionTimeout = sessionTimeout
    this.rebalanceTimeout = rebalanceTimeout
    this.heartbeatIntervalMs = heartbeatInterval
    this.assigners = assigners
    this.mode = mode
    // The empty string is the shipped default and means "no rack", which on the wire is null.
    this.rackId = rackId === '' ? null : rackId
    this.instrumentationEmitter = instrumentationEmitter
    // The group's own logger object, NOT a new namespace: `logger.namespace()` returns a fresh
    // object, and existing spies on the group's logger must keep observing what is logged here.
    this.logger = logger

    this.coordinator = null
    /** Whether the last heartbeat lost the coordinator, so the next one looks it up first. */
    this.coordinatorUnknown = false
    /** @type {number|null} the generation of the joined membership; see the `generationId` accessor */
    this.currentGenerationId = null
    /**
     * How many JoinGroups the coordinator has accepted. Only ever goes up: the generation and the
     * member id can come back unchanged on a rejoin, so a membership that replaced another can be
     * told apart only by this count.
     */
    this.joinCount = 0
    this.leaderId = null
    /** @type {string|null} the member id of the joined membership; see the `memberId` accessor */
    this.currentMemberId = null
    /** @type {string|null} the id a MEMBER_ID_REQUIRED answer assigned, not yet joined under */
    this.pendingMemberId = retainedMemberId
    /**
     * Counts the memberships retired so far. Work captures it when its request starts and
     * `changeIdentity` compares it before any write, so an obsolete answer cannot touch a later
     * membership.
     */
    this.membershipRevision = 0
    this.members = null
    this.groupProtocol = null
    /**
     * @type {import('../../../types').Assigner|null} the assigner whose offer the coordinator
     *   selected in the JoinGroup that joined the current membership
     */
    this.selectedAssigner = null
    this.protocolType = null
    this.lastRequest = Date.now()
    this.staticMembershipInactiveWarned = false
    /** @type {object|null} token of the join attempt currently suspending heartbeats */
    this.heartbeatSuspension = null

    /** @type {import('./interface').TopicPartitions[]} */
    this.ownedPartitions = []
    /** Moves with every change of `ownedPartitions`, so prepared JoinGroup metadata can be matched. */
    this.ownedRevision = 0
    /** Unique token for the currently live JoinGroup invocation, fencing late handshake callbacks. */
    this.activeJoin = null
    /** The prepared metadata of the JoinGroup waiting for its write, while there is one. */
    this.pendingJoin = null

    /** @type {Object|null} set by `attach`, absent until a `Runner` exists */
    this.rebalanceCoordinator = null
    /** @type {Object|null} set by `attach`, absent until a `Runner` exists */
    this.heartbeatManager = null

    this.sharedHeartbeat = sharedPromiseTo(async ({ interval, guard }) => {
      const { groupId, generationId, memberId } = this
      const token = this.ownership?.token()
      const { membershipRevision } = this

      if (this.heartbeatDue(interval)) {
        const payload = {
          groupId,
          memberId,
          groupGenerationId: generationId,
          groupInstanceId: this.groupInstanceId,
        }

        let usedBinding = null
        try {
          if (this.coordinatorLookup?.hasLeaseApi) {
            await this.coordinatorLookup.send(
              async (broker, binding) => {
                usedBinding = binding
                this.coordinator = broker
                this.coordinatorUnknown = false
                const refusal = guard?.()
                if (refusal) throw refusal
                await broker.heartbeat(guard ? { ...payload, guard } : payload)
              },
              {
                force: this.coordinatorUnknown && Boolean(this.coordinatorLookup.currentBinding),
                guard,
              }
            )
          } else {
            const coordinator = await this.liveCoordinator()
            const refusal = guard?.()
            if (refusal) throw refusal
            await coordinator.heartbeat(guard ? { ...payload, guard } : payload)
          }
        } catch (e) {
          // A refusal, also the one this write was refused with, is the caller's, not the broker's.
          const late = guard?.()
          if (late) throw late
          if (losesCoordinator(e)) {
            this.invalidateCoordinatorBinding(usedBinding, e)
          }
          // A heartbeat sent before a rebalance and answered after it is answered about the
          // generation it was sent under, not the one this member holds by then.
          throw stampMembership(
            stampOwnership(stampGeneration(e, generationId), token),
            membershipRevision
          )
        }

        // A caller that refused while the answer was in flight takes no effect from it.
        const late = guard?.()
        if (late) throw late
        this.instrumentationEmitter.emit(HEARTBEAT, payload)
        this.lastRequest = Date.now()
      }
    })
  }

  /**
   * Late-bound collaborators. The `Runner` builds both and cannot pass them through this object's
   * constructor, which runs earlier.
   * @param {{ rebalanceCoordinator: Object, heartbeatManager: Object }} deps
   * @returns {void}
   */
  attach({ rebalanceCoordinator, heartbeatManager }) {
    this.rebalanceCoordinator = rebalanceCoordinator
    this.heartbeatManager = heartbeatManager
  }

  /** @returns {import('./interface').RebalanceProtocol} */
  rebalanceProtocol() {
    return this.mode
  }

  /** @returns {'classic'} */
  get kind() {
    return 'classic'
  }

  /**
   * How long until the next heartbeat should go out: the configured interval, always. The heartbeat
   * manager reads this rather than its own constructor value so both membership implementations
   * answer the same question, and this one's answer is the one it always was.
   *
   * Null until a caller configures it, which is not a gap: the manager falls back to the interval
   * it was built with for a membership that does not answer a usable number, so an unconfigured
   * protocol keeps exactly the cadence it had rather than substituting a default of its own.
   * @returns {number|null}
   */
  heartbeatInterval() {
    return this.heartbeatIntervalMs
  }

  /** No-op: a lost membership is handled by the round, not by a state machine. @returns {void} */
  onMembershipError() {}

  /** No-op: nothing is awaited across a stop. @returns {void} */
  onStopRequested() {}

  /** No-op: a poll overrun leaves through the ordinary leave path. @returns {Promise<void>} */
  async leaveForPollExpiry() {}

  /** @returns {false} the assignment is decided at join time, so nothing is ever outstanding */
  needsReconciliation() {
    return false
  }

  /**
   * The id of the joined membership. A pending id is not one: heartbeats, commits and ownership
   * read this, and none of them may act on an id that has not joined.
   * @returns {string|null}
   */
  get memberId() {
    return this.currentMemberId
  }

  /**
   * Local reset or fixture write of the joined id, applied to the current membership; `null`
   * retires it. A response path uses `changeIdentity` with the revision its request began under.
   * @param {string|null} value
   */
  set memberId(value) {
    this.changeIdentity(this.membershipRevision, { memberId: value })
  }

  /**
   * The generation of the joined membership.
   * @returns {number|null}
   */
  get generationId() {
    return this.currentGenerationId
  }

  /**
   * The id a rejoin of this membership would send: the joined one, else the pending one.
   * @returns {string|null}
   */
  retainableMemberId() {
    return this.memberId || this.pendingMemberId
  }

  /**
   * Local write of the generation, applied to the current membership.
   * @param {number|null} value
   */
  set generationId(value) {
    this.changeIdentity(this.membershipRevision, { generationId: value })
  }

  /**
   * The one place classic member identity is written: the joined id and generation, the pending
   * id and the revision. Every response path captures `membershipRevision` when its request
   * starts and passes it here, so an answer that outlived its membership changes nothing.
   *
   * A `memberId` of `null` retires the membership: it drops the pending id with the joined one and
   * moves the revision on, so every reset forgets both.
   * @param {number} revision the membership revision the caller's request began under
   * @param {{ memberId?: string|null, pendingMemberId?: string|null, generationId?: number|null }} change
   *   the fields to write; an absent field is left alone
   * @returns {boolean} false when the membership was retired since `revision` and nothing was written
   */
  changeIdentity(revision, { memberId, pendingMemberId, generationId }) {
    if (revision !== this.membershipRevision) return false
    if (memberId !== undefined) {
      this.currentMemberId = memberId
      if (memberId === null) {
        this.pendingMemberId = null
        this.membershipRevision += 1
        this.coordinatorLookup.detach()
      }
    }
    if (pendingMemberId !== undefined) this.pendingMemberId = pendingMemberId
    if (generationId !== undefined) this.currentGenerationId = generationId
    return true
  }

  /**
   * Keeps the id a MEMBER_ID_REQUIRED answer assigned, for the next JoinGroup of the same
   * membership. A notification from a membership retired since its join began is dropped.
   * @private
   * @param {string} memberId
   * @param {number} revision the membership revision the join began under
   * @returns {boolean} whether it was kept
   */
  keepPendingMemberId(memberId, revision) {
    return this.changeIdentity(revision, { pendingMemberId: memberId })
  }

  /**
   * Forgets the joined and the pending id, for an UNKNOWN_MEMBER_ID answer or a local discard.
   * @param {number} [revision] the revision the answered request began under; the current
   *   membership when absent
   * @returns {boolean} whether the membership was current and forgotten
   */
  forgetMemberId(revision = this.membershipRevision) {
    return this.changeIdentity(revision, { memberId: null })
  }

  /** @returns {boolean} */
  isLeader() {
    return this.leaderId && this.memberId === this.leaderId
  }

  /**
   * Invalidates `binding` only if it is still the active coordinator binding. A stale failure from
   * an earlier binding cannot invalidate a newer rebound binding or mark the coordinator unknown.
   * @private
   * @param {object|null} binding
   * @param {Error} error
   * @returns {boolean} whether the current coordinator binding was invalidated
   */
  invalidateCoordinatorBinding(binding, error) {
    if (!this.coordinatorLookup?.hasLeaseApi) {
      this.coordinatorUnknown = true
      return true
    }

    if (binding) {
      if (this.coordinatorLookup.invalidate(binding, error)) {
        this.coordinatorUnknown = true
        if (this.coordinator === binding.transport.broker) this.coordinator = null
        return true
      }
      if (!this.coordinatorLookup.currentBinding) {
        this.coordinatorUnknown = true
        this.coordinator = null
        return true
      }
      return false
    }

    if (!this.coordinatorLookup.currentBinding) {
      this.coordinatorUnknown = true
      this.coordinator = null
      return true
    }

    return false
  }

  /**
   * Resolves the group coordinator. Re-run on every join, so a coordinator that moved is
   * re-discovered rather than reused, but it waits for the membership's pending lookup when there
   * is one instead of starting another. With a round, its fence ends this caller's wait, and the
   * lookup itself when no other caller is left. Offset-manager discovery uses the same path so
   * a commit restores the coordinator known to membership, including for a later leave.
   * @param {{ fence?: import('../../producer/generation')|import('./interface').ConsumerOperation,
   *   guard?: () => Error|null }} [round] the join's round or an offset operation's fence and
   *   originating guard, checked before publication; absent for an unfenced lookup
   * @returns {Promise<import('../../../types').Broker>} the discovered coordinator
   * @throws {KafkaJSError} the retriable join-deadline error when the membership was retired or
   *   replaced while the lookup ran: its answer is installed for no one
   * @throws {Error} the lookup's failure or caller fence's or guard's refusal
   */
  async connect(round) {
    const { membershipRevision } = this
    const ownershipToken = this.ownership?.token()
    const coordinator = this.coordinatorLookup?.hasLeaseApi
      ? (
          await this.coordinatorLookup.resolve({
            force: this.coordinatorUnknown && Boolean(this.coordinatorLookup.currentBinding),
            fence: round?.fence,
            guard: round?.guard,
          })
        ).transport.broker
      : await this.coordinatorLookup.find(round?.fence)
    round?.fence?.check()
    const refusal = round?.guard?.()
    if (refusal) throw refusal
    if (
      this.membershipRevision !== membershipRevision ||
      this.ownership?.token() !== ownershipToken
    ) {
      throw joinDeadlineError({ rebalanceTimeoutMs: this.rebalanceTimeout })
    }
    this.coordinator = coordinator
    this.coordinatorUnknown = false
    return coordinator
  }

  /**
   * The cached coordinator, found again first when it was retired since, the last heartbeat lost
   * it, or its connection is no longer open: a retired broker refuses every request, a dead or
   * moved coordinator answers nothing useful, and a broker another user of the cluster disconnected
   * would reconnect outside the cluster's broker pool, where no later disconnect closes it. Between
   * joins offset operations can also rediscover it through `connect()`. Otherwise it is returned
   * untouched. The Java client checks the connection the same way (`checkAndGetCoordinator`).
   * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
   * @private
   * @param {import('./interface').ConsumerOperation} [operation] a caller operation whose close ends
   *   the lookup's retries and dials; absent for the ordinary lookup
   * @returns {Promise<import('../../../types').Broker>}
   */
  async liveCoordinator(operation) {
    if (
      this.coordinatorUnknown ||
      !this.coordinator ||
      this.coordinator.retired === true ||
      !this.coordinator.isConnected()
    ) {
      await this.connect(operation && { fence: operation })
    }

    return this.coordinator
  }

  /**
   * Takes the newest desired subscription. The classic protocol states its names in JoinGroup
   * only, and a join reads the round's pinned names, so there is nothing to keep here.
   * @param {{names: string[], revision: number}} snapshot the newest desired subscription
   * @returns {void}
   */
  updateSubscription() {}

  /**
   * One JoinGroup followed by one SyncGroup.
   * @param {{ topics: string[], topicsSubscribed: string[], beforeSync: () => void, round: object,
   *   onJoinAnswer?: (refusal: Error|null) => void }} context
   * @returns {Promise<{ assignment: Object, userData: Buffer|null }|{ refused: Error }>} the
   *   decoded member assignment, `{}` when the coordinator assigned nothing, or the refusal of an
   *   assignment this member cannot use (see `sync`)
   */
  async rebalance({ topics, topicsSubscribed, beforeSync, round, onJoinAnswer }) {
    await round.wait(() => this.join({ topicsSubscribed, round, onJoinAnswer }))
    return this.sync({ topics, topicsSubscribed, beforeSync, round })
  }

  /**
   * The JoinGroup half. Resolves the coordinator first, so a coordinator that moved between
   * rounds is found before the request rather than after it fails.
   *
   * The id a MEMBER_ID_REQUIRED answer assigns is kept as the pending id the moment the broker
   * reports it, so a follow-up JoinGroup that fails still leaves the next join of the same
   * membership sending it instead of asking for another. A successful join makes it the member id,
   * unless the membership was retired while the request was in flight: that success is refused
   * with the retriable join-deadline error, so a late response never restores a departed identity.
   * The same check guards both sends of the handshake, so a membership retired before the
   * MEMBER_ID_REQUIRED answer arrives writes no follow-up JoinGroup that could acquire a member
   * nothing owns.
   *
   * The subscription metadata is prepared before the request (`prepareSubscriptions`), so no
   * assigner code runs inside the connection's queue, and chosen at each write, the
   * MEMBER_ID_REQUIRED resend included (`selectSubscriptions`): a request that waited while the
   * owned partitions were withdrawn claims none.
   *
   * The attached heartbeat manager, when there is one, is disabled for the duration of the
   * JoinGroup request and re-enabled in a `finally`, so a join that throws or is retried keeps
   * heartbeating.
   *
   * @param {{ topicsSubscribed: string[], round?: object,
   *   onJoinAnswer?: (refusal: Error|null) => void }} context
   * @returns {Promise<void>}
   * @throws {KafkaJSNonRetriableError} for a session timeout refused by the broker, naming
   *   the client option and broker settings, and, before anything is written, for two assigners
   *   whose different offered names are written as the same bytes; other failures retain their
   *   original identity.
   */
  async join({ topicsSubscribed, round, onJoinAnswer }) {
    const { groupId, sessionTimeout, rebalanceTimeout, groupInstanceId, membershipRevision } = this

    await this.connect(round)

    if (groupInstanceId) {
      this.warnIfStaticMembershipInactive()
    }

    let groupData

    /** @returns {Error|null} the round's refusal, else the join-deadline error of a retired membership */
    const joinRefusal = () =>
      round?.guard() ||
      (this.membershipRevision === membershipRevision
        ? null
        : joinDeadlineError({ rebalanceTimeoutMs: rebalanceTimeout }))

    const joinToken = Symbol('join')
    let attempt = null
    let usedBinding = null
    const suspension = {}
    let heartbeatsReleased = false
    const releaseHeartbeats = () => {
      if (heartbeatsReleased) return
      heartbeatsReleased = true
      if (this.heartbeatSuspension === suspension) {
        this.heartbeatSuspension = null
        this.heartbeatManager?.enable()
      }
    }
    let unregisterFence = null
    try {
      this.activeJoin = joinToken
      // Heartbeats are suspended for exactly this request and no longer. The broker keeps an
      // existing member alive only while a join or sync future is pending, and the Java client
      // re-enables its heartbeat thread on the JoinGroup response - before SyncGroup - so
      // everything after this call, including the leader's assign window and any retry backoff,
      // must keep heartbeating.
      // @see https://github.com/apache/kafka/blob/4.3/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/classic/ClassicGroupMember.java
      // @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
      if (this.heartbeatManager) {
        this.heartbeatSuspension = suspension
        this.heartbeatManager.disable()
        unregisterFence = round?.fence?.register?.(() => releaseHeartbeats()) ?? null
      }

      attempt = this.prepareSubscriptions(topicsSubscribed, joinToken, joinRefusal)
      if (this.activeJoin !== joinToken || joinRefusal()) {
        throw joinRefusal() || joinDeadlineError({ rebalanceTimeoutMs: rebalanceTimeout })
      }
      this.pendingJoin = attempt
      const joinRequest = {
        groupId,
        sessionTimeout,
        rebalanceTimeout,
        memberId: this.memberId || this.pendingMemberId || '',
        groupInstanceId,
        protocolType: PROTOCOL_TYPE,
        groupProtocols: attempt.owned.rows,
      }
      const joinOptions = {
        guard: joinRefusal,
        onMemberIdRequired: (assigned) => {
          onJoinAnswer?.(null)
          if (this.activeJoin !== joinToken || joinRefusal()) return
          if (!this.keepPendingMemberId(assigned, membershipRevision)) return
          attempt = this.prepareResendAttempt(attempt, joinToken, joinRefusal)
        },
        onResponse: onJoinAnswer,
        selectGroupProtocols: () => this.selectSubscriptions(attempt, joinToken),
      }
      try {
        groupData = this.coordinatorLookup?.hasLeaseApi
          ? await this.coordinatorLookup.send(
              async (broker, binding) => {
                usedBinding = binding
                this.coordinator = broker
                this.coordinatorUnknown = false
                return await broker.joinGroup(joinRequest, joinOptions)
              },
              { fence: round?.fence, guard: joinRefusal }
            )
          : await this.coordinator.joinGroup(joinRequest, joinOptions)
        onJoinAnswer?.(null)
      } catch (joinError) {
        if (isMalformedGroupAnswer(joinError)) {
          onJoinAnswer?.(joinError)
        }
        throw joinError
      }
      const stale = joinRefusal()
      if (stale) throw stale
      if (this.activeJoin !== joinToken) {
        throw joinDeadlineError({ rebalanceTimeoutMs: rebalanceTimeout })
      }
      const installed = this.changeIdentity(membershipRevision, {
        memberId: groupData.memberId,
        pendingMemberId: null,
        generationId: groupData.generationId,
      })
      if (!installed) throw joinDeadlineError({ rebalanceTimeoutMs: rebalanceTimeout })
      this.joinCount += 1
      this.installJoined(groupData, attempt.sentOffers || attempt.owned)
      // JoinGroup v5's response carries no group_instance_id for this member: it only appears
      // per-entry in `members`, populated for the leader. `this.groupInstanceId` is the value the
      // caller configured and must not be overwritten with undefined here.
    } catch (error) {
      if (this.coordinatorLookup?.hasLeaseApi && !joinRefusal() && losesCoordinator(error)) {
        this.invalidateCoordinatorBinding(usedBinding, error)
      }
      if (error.type === 'INVALID_SESSION_TIMEOUT' && error.code === 26) {
        const refusal = new KafkaJSNonRetriableError(error, { cause: error })
        refusal.message = `Consumer sessionTimeout (${sessionTimeout}) was refused by the broker; check the broker settings group.min.session.timeout.ms and group.max.session.timeout.ms.`
        throw refusal
      }
      throw error
    } finally {
      if (this.pendingJoin === attempt) {
        this.pendingJoin = null
      }
      if (this.activeJoin === joinToken) {
        this.activeJoin = null
      }
      // In the `finally` (and on round retirement via `fence`), so a join that threw, bailed,
      // timed out or is about to be retried heartbeats through its own backoff - while a late
      // settlement of a retired attempt never disturbs a newer suspension.
      unregisterFence?.()
      releaseHeartbeats()
    }
  }

  /**
   * Keeps what a JoinGroup answer decided about the joined membership: who leads, the members the
   * leader will assign, the protocol the coordinator selected and the assigner that offered it,
   * resolved against the offers this JoinGroup sent. They are set together so a leader's SyncGroup
   * never reads a selection resolved against another join. The offers themselves, with their
   * metadata bytes, are not kept.
   * @param {{ leaderId: string, members: object[], groupProtocol: string, protocolType: string }} groupData
   * @param {AssignerOffers} offers the offers the JoinGroup sent
   * @returns {void}
   */
  installJoined(groupData, offers) {
    this.leaderId = groupData.leaderId
    this.members = groupData.members
    this.groupProtocol = groupData.groupProtocol
    this.selectedAssigner = offers.assignerFor(groupData.groupProtocol) ?? null
    this.protocolType = groupData.protocolType
  }

  /**
   * The subscription entry one assigner contributes to JoinGroup, in configuration order.
   *
   * The argument is widened additively: an assigner that reads only `topics` emits exactly the
   * bytes it emitted before IF it declares version 0; the subscription codec is positional, so
   * the version it declares - not which keys it forwards - decides the layout.
   * `subscriptionUserData` is deliberately NOT consulted here - it is an input to bytes
   * `protocol()` owns, and the built-in assigners call their own from inside their own
   * `protocol()`.
   * @private
   * @param {import('../../../types').Assigner} assigner
   * @param {string[]} topicsSubscribed
   * @param {import('./interface').TopicPartitions[]} [owned=this.ownedPartitions] the owned set
   *   the subscription advertises
   * @param {number|null} [generationId=this.generationId] the generation the subscription advertises
   * @returns {{ name: string, metadata: Buffer }}
   */
  subscriptionFor(
    assigner,
    topicsSubscribed,
    owned = this.ownedPartitions,
    generationId = this.generationId
  ) {
    return assigner.protocol({
      topics: topicsSubscribed,
      // A copy: `ownedPartitions` reaches third-party code here, and an assigner that sorts or
      // splices its argument would otherwise corrupt the ownership set this object rebalances on.
      ownedPartitions: owned.map(({ topic, partitions }) => ({
        topic,
        partitions: [...partitions],
      })),
      generationId: generationId == null ? -1 : generationId,
      rackId: this.rackId,
    })
  }

  /**
   * Builds an immutable `AssignerOffers` snapshot for one captured ownership/identity state,
   * validating that ownership did not change across any third-party `protocol()` call and
   * isolating offer metadata bytes via `privateBytes`.
   * @private
   * @param {string[]} topicsSubscribed
   * @param {import('./interface').TopicPartitions[]} ownedSnapshot
   * @param {number} revisionBefore
   * @param {number|null} generationId
   * @param {() => boolean} [stillCurrent] optional extra check after each assigner call
   * @returns {AssignerOffers|null} null when ownership or identity changed during preparation
   * @throws {KafkaJSNonRetriableError} when two different offered names are written as the same bytes
   */
  buildSubscriptionSnapshot(
    topicsSubscribed,
    ownedSnapshot,
    revisionBefore,
    generationId,
    stillCurrent = () => true
  ) {
    return AssignerOffers.collect(
      this.assigners,
      (assigner) => this.subscriptionFor(assigner, topicsSubscribed, ownedSnapshot, generationId),
      () =>
        this.ownedRevision === revisionBefore &&
        this.generationId === generationId &&
        stillCurrent()
    )
  }

  /**
   * Prepares, before a JoinGroup is sent, the immutable subscription metadata it carries: one
   * `AssignerOffers` snapshot for the owned set as it is now, bound to the owned-set revision and
   * live join invocation identity. With no owned partitions the same offers also serve as the
   * empty-ownership metadata; otherwise that is prepared only if the owned set is emptied while
   * the request waits (`emptyOwned`). If an assigner re-enters and changes ownership or supersedes
   * the join during preparation, this throws a retriable error rather than publishing stale bytes.
   * @private
   * @param {string[]} topicsSubscribed
   * @param {symbol} joinToken identity of the live join invocation
   * @param {() => Error|null} [joinRefusal] round/membership refusal check
   * @returns {{ joinToken: symbol, guard: () => Error|null, topicsSubscribed: string[],
   *   revision: number, owned: AssignerOffers, empty: AssignerOffers|null,
   *   emptyRevision: number|null, sentOffers: AssignerOffers|null, preparing: boolean }}
   * @throws {KafkaJSError} retriable, when ownership changed during assigner preparation
   * @throws {KafkaJSNonRetriableError} when two different offered names are written as the same bytes
   */
  prepareSubscriptions(topicsSubscribed, joinToken, joinRefusal = () => null) {
    const revision = this.ownedRevision
    const generationId = this.generationId
    const ownedSnapshot = this.ownedPartitions
    const owned = this.buildSubscriptionSnapshot(
      topicsSubscribed,
      ownedSnapshot,
      revision,
      generationId,
      () => this.activeJoin === joinToken && !joinRefusal()
    )
    if (!owned) {
      throw new KafkaJSError('The owned partitions changed while preparing JoinGroup metadata', {
        retriable: true,
      })
    }
    const empty = ownedSnapshot.length === 0 ? owned : null
    const emptyRevision = empty ? revision : null
    return {
      joinToken,
      guard: joinRefusal,
      topicsSubscribed,
      revision,
      owned,
      empty,
      emptyRevision,
      sentOffers: null,
      preparing: false,
    }
  }

  /**
   * Creates a fresh pending attempt for the `MEMBER_ID_REQUIRED` handshake resend when this join
   * invocation and round are still live, reusing the prior attempt's immutable offers when the
   * owned set still matches (or is empty with a valid empty snapshot for the current revision). If
   * the owned set was emptied while waiting for the first response, prepares the empty-ownership
   * variant now, outside the queue.
   * @private
   * @param {{ joinToken: symbol, guard?: () => Error|null, topicsSubscribed: string[],
   *   revision: number, owned: AssignerOffers, empty: AssignerOffers|null,
   *   emptyRevision: number|null }} previous
   * @param {symbol} joinToken identity of the live join invocation
   * @param {() => Error|null} joinRefusal round/membership refusal check
   * @returns {{ joinToken: symbol, guard: () => Error|null, topicsSubscribed: string[],
   *   revision: number, owned: AssignerOffers, empty: AssignerOffers|null,
   *   emptyRevision: number|null, sentOffers: AssignerOffers|null, preparing: boolean }|null}
   */
  prepareResendAttempt(previous, joinToken, joinRefusal) {
    if (!previous || this.activeJoin !== joinToken || joinRefusal()) return null
    const validEmpty = previous.empty && previous.emptyRevision === this.ownedRevision
    const next = {
      joinToken,
      guard: joinRefusal,
      topicsSubscribed: previous.topicsSubscribed,
      revision: previous.revision,
      owned: previous.owned,
      empty: validEmpty ? previous.empty : null,
      emptyRevision: validEmpty ? previous.emptyRevision : null,
      sentOffers: null,
      preparing: false,
    }
    this.pendingJoin = next
    if (this.ownedRevision !== next.revision && this.ownedPartitions.length === 0 && !next.empty) {
      this.prepareEmptyVariant(next)
    }
    return next
  }

  /**
   * Chooses, at a JoinGroup's write, the prepared immutable metadata that states what the member
   * owns then: the owned entries while the owned set is the one they were prepared for, the empty
   * ones once it was emptied at their matching revision. Records the selected `AssignerOffers`
   * snapshot on `prepared.sentOffers` and clears this attempt's pending slot so a withdrawal while
   * awaiting the broker's response does not prepare an unnecessary variant. A write for a
   * superseded invocation, any other owned set, or with no matching empty entries prepared, is
   * refused unwritten with a retriable error.
   * @private
   * @param {{ joinToken: symbol, guard?: () => Error|null, revision: number, owned: AssignerOffers,
   *   empty: AssignerOffers|null, emptyRevision: number|null,
   *   sentOffers: AssignerOffers|null }|null} prepared
   * @param {symbol} joinToken identity of the live join invocation
   * @returns {ReadonlyArray<{ name: string, metadata?: Buffer }>} the immutable entries to write
   * @throws {KafkaJSError} retriable, when the attempt was superseded or no prepared entry matches
   */
  selectSubscriptions(prepared, joinToken) {
    if (!prepared || this.activeJoin !== joinToken || prepared.joinToken !== joinToken) {
      throw new KafkaJSError('The JoinGroup attempt was superseded before it was written', {
        retriable: true,
      })
    }
    const refusal = prepared.guard?.()
    if (refusal) throw refusal
    if (this.pendingJoin === prepared) {
      this.pendingJoin = null
    }
    if (this.ownedRevision === prepared.revision) {
      prepared.sentOffers = prepared.owned
      return prepared.owned.rows
    }
    if (
      this.ownedPartitions.length === 0 &&
      prepared.empty &&
      prepared.emptyRevision === this.ownedRevision
    ) {
      prepared.sentOffers = prepared.empty
      return prepared.empty.rows
    }
    throw new KafkaJSError('The owned partitions changed before the JoinGroup was written', {
      retriable: true,
    })
  }

  /**
   * Prepares and publishes the empty-ownership variant onto `pending` outside the queue,
   * validating that ownership, round guard, and attempt identity stay intact across every assigner
   * callback and containing all thrown values and logger failures.
   * @private
   * @param {{ joinToken: symbol, guard?: () => Error|null, topicsSubscribed: string[],
   *   empty: AssignerOffers|null, emptyRevision: number|null, preparing: boolean }} pending
   * @returns {void}
   */
  prepareEmptyVariant(pending) {
    if (
      !pending ||
      pending.preparing ||
      this.activeJoin !== pending.joinToken ||
      pending.guard?.()
    ) {
      return
    }
    if (pending.empty && pending.emptyRevision === this.ownedRevision) return
    const revisionBefore = this.ownedRevision
    const generationId = this.generationId
    pending.preparing = true
    try {
      const offers = this.buildSubscriptionSnapshot(
        pending.topicsSubscribed,
        [],
        revisionBefore,
        generationId,
        () =>
          this.ownedPartitions.length === 0 &&
          this.activeJoin === pending.joinToken &&
          this.pendingJoin === pending &&
          !pending.guard?.()
      )
      if (
        offers &&
        this.activeJoin === pending.joinToken &&
        this.pendingJoin === pending &&
        !pending.guard?.() &&
        this.ownedRevision === revisionBefore &&
        this.ownedPartitions.length === 0
      ) {
        pending.empty = offers
        pending.emptyRevision = revisionBefore
      }
    } catch (error) {
      try {
        this.logger.warn(
          'An assigner failed to state no owned partitions for a waiting JoinGroup',
          {
            groupId: this.groupId,
            error: describeThrown(error, 'message'),
          }
        )
      } catch {}
    } finally {
      pending.preparing = false
    }
  }

  /**
   * Empties the owned set. When a JoinGroup is waiting for its write without empty-ownership
   * metadata for the new revision, prepares it now, outside the connection's queue, so that
   * request claims nothing. An assigner that throws, or that re-enters while it is called, leaves
   * none prepared and the request is refused at its write (`selectSubscriptions`).
   * @private
   * @returns {void}
   */
  emptyOwned() {
    this.ownedPartitions = []
    this.ownedRevision += 1
    const pending = this.pendingJoin
    if (!pending || pending.preparing || this.activeJoin !== pending.joinToken) return
    if (pending.empty && pending.emptyRevision === this.ownedRevision) return
    pending.empty = null
    pending.emptyRevision = null
    this.prepareEmptyVariant(pending)
  }

  /**
   * Builds the leader union and its authoritative partition snapshot. A peer whose subscription's
   * topic list is absent, shorter than its version header, or unreadable contributes no topics.
   * @param {object[]} members decoded JoinGroup members
   * @param {string[]} topicsSubscribed leader subscription, never mutated
   * @param {object} round captured run/attempt, guard and remaining-time wait
   * @returns {Promise<{groupTopics: string[], groupTopicMetadata: Map<string, object[]>}>} round-only data
   * @throws {Error} original snapshot failure or retriable round expiry
   */
  async leaderMetadata(members, topicsSubscribed, round) {
    const refused = round.guard()
    if (refused) throw refused
    const groupTopics = [
      ...new Set([
        ...topicsSubscribed,
        ...members.flatMap(({ memberMetadata }) => readPeerTopics(memberMetadata)),
      ]),
    ].sort()
    const own = new Set(topicsSubscribed)
    const groupTopicMetadata = new Map()
    for (const topic of topicsSubscribed) {
      const rows = this.cluster.findTopicPartitionMetadata(topic)
      groupTopicMetadata.set(
        topic,
        partitionMetadata.withReplicaRacks(rows, this.cluster.brokerPool?.metadata?.brokers || [])
      )
    }
    const missing = groupTopics.filter((topic) => !own.has(topic))
    if (missing.length) {
      const now = performance.now()
      const remaining = round.roundDeadlineAt - now
      if (remaining <= 0) throw round.guard()
      const snapshot = await round.wait(() =>
        this.cluster.groupMetadata({
          topics: missing,
          allowAutoTopicCreation: round.allowAutoTopicCreation,
          deadlineAt: now + remaining / 2,
          guard: round.guard,
        })
      )
      const wanted = new Set(missing)
      for (const {
        topic,
        topicErrorCode,
        partitionMetadata: partitions,
      } of snapshot.topicMetadata) {
        if (!wanted.has(topic)) continue
        if (topicErrorCode) {
          this.logger.warn('Skipping unavailable group topic', {
            topic,
            topicErrorCode,
          })
          continue
        }
        groupTopicMetadata.set(
          topic,
          partitionMetadata.withReplicaRacks(partitions, snapshot.brokers || [])
        )
      }
    }
    const error = round.guard()
    if (error) throw error
    return { groupTopics, groupTopicMetadata }
  }

  /**
   * The SyncGroup half: the leader computes and uploads the assignment, every member reads its
   * own back. `beforeSync` runs between the leader's `assign()` and the request, which is where
   * the caller refreshes the partitions it knows about for its subscribed topics.
   * @param {{ topics: string[], topicsSubscribed: string[], beforeSync: () => void, round: object }} context
   * @returns {Promise<{ assignment: Object, userData: Buffer|null,
   *   unionSnapshot: Map<string, number[]>|null }|{ refused: Error,
   *   unionSnapshot: Map<string, number[]>|null }>} `unionSnapshot` is the leader's partition sets
   *   of the topics only other members subscribe to, for `LeaderUnionWatch`; null for a follower
   *   or when every member shares the leader's subscription. `refused` replaces the assignment
   *   when this member cannot use the bytes it was sent (see `readAssignment`)
   * @throws {KafkaJSNonRetriableError} when the coordinator picked an assignor this member does
   *   not have, with the type `INVALID_ASSIGNER_OUTPUT` when this leader's own assigner wrote an
   *   assignment no member could use (see `readAssignerOutput`), and, under the cooperative
   *   protocol, when the plan breaks the {@link OwnedPartitionClaims} check; no SyncGroup is
   *   written then
   */
  async sync({ topics, topicsSubscribed, beforeSync, round }) {
    let assignment = []
    let unionSnapshot = null
    const {
      groupId,
      generationId,
      memberId,
      members,
      groupProtocol,
      protocolType,
      coordinator,
      sessionTimeout,
      rebalanceTimeout,
      groupInstanceId,
    } = this

    if (this.isLeader()) {
      this.logger.debug('Chosen as group leader', {
        groupId,
        generationId,
        memberId,
        topics,
      })
      const assigner = this.selectedAssigner

      if (!assigner) {
        throw new KafkaJSNonRetriableError(
          `Unsupported partition assigner "${groupProtocol}", the assigner wasn't found in the assigners list`
        )
      }

      // An incremental rebalance must never hand a partition to a member while another member
      // still owns it: the new owner would fetch it while the old one is still delivering. Every
      // plan is checked against claims read before `assign` runs, and the plan checked is the
      // copy that is sent.
      const ownership = this.mode === COOPERATIVE ? this.ownershipOf(members) : null

      await round.wait(() => this.cluster.refreshMetadata({ guard: round.guard }))
      const { groupTopics, groupTopicMetadata } = await this.leaderMetadata(
        members,
        topicsSubscribed,
        round
      )
      const own = new Set(topicsSubscribed)
      unionSnapshot = LeaderUnionWatch.snapshotOf(
        groupTopics.filter((topic) => !own.has(topic)),
        groupTopicMetadata
      )
      const returned = await round.wait(() =>
        assigner.assign({
          members,
          topics: topicsSubscribed,
          groupTopics,
          groupTopicMetadata,
        })
      )
      const captured = ownPlan(returned)
      assignment = captured.plan
      this.readAssignerOutput(assigner, assignment)
      if (ownership) ownership.assertPlan(assignment, captured.decodedRows)

      if (this.logger.debugEnabled?.() !== false) {
        this.logger.debug('Group assignment', {
          groupId,
          generationId,
          groupProtocol,
          assignment: assignment.map(({ memberId: assignedMemberId, memberAssignment }) => ({
            memberId: assignedMemberId,
            memberAssignmentBytes: memberAssignment.length,
          })),
          topics: topicsSubscribed,
        })
      }
    }

    const refusal = round.guard()
    if (refusal) throw refusal
    beforeSync()

    const syncPayload = {
      groupId,
      generationId,
      memberId,
      groupInstanceId,
      protocolType,
      protocolName: groupProtocol,
      groupAssignment: assignment,
      sessionTimeout,
      rebalanceTimeout,
    }
    let usedBinding = null
    let memberAssignment
    try {
      ;({ memberAssignment } = await round.wait(() =>
        this.coordinatorLookup?.hasLeaseApi
          ? this.coordinatorLookup.send(
              async (broker, binding) => {
                usedBinding = binding
                this.coordinator = broker
                this.coordinatorUnknown = false
                return await broker.syncGroup(syncPayload, { guard: round.guard })
              },
              { fence: round.fence, guard: round.guard }
            )
          : coordinator.syncGroup(syncPayload, { guard: round.guard })
      ))
    } catch (error) {
      if (this.coordinatorLookup?.hasLeaseApi && !round.guard() && losesCoordinator(error)) {
        this.invalidateCoordinatorBinding(usedBinding, error)
      }
      throw error
    }

    return this.readAssignment(memberAssignment, unionSnapshot)
  }

  /**
   * Asks the coordinator once more for this member's assignment in the generation it holds: a
   * SyncGroup that uploads no assignments. A stable group answers with the bytes it stored for this
   * member and does not rebalance; a group already rebalancing answers with an error.
   * @see https://github.com/apache/kafka/blob/4.4.0/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java
   * @param {{ round: object }} context the round the refused assignment belongs to
   * @returns {Promise<{ assignment: Object, userData: Buffer|null, unionSnapshot: null }|
   *   { refused: Error, unionSnapshot: null }>} as `sync`
   * @throws {Error} the coordinator's error or the round's refusal
   */
  async syncAgain({ round }) {
    const {
      groupId,
      generationId,
      memberId,
      groupProtocol,
      protocolType,
      coordinator,
      sessionTimeout,
      rebalanceTimeout,
      groupInstanceId,
    } = this
    const syncPayload = {
      groupId,
      generationId,
      memberId,
      groupInstanceId,
      protocolType,
      protocolName: groupProtocol,
      groupAssignment: [],
      sessionTimeout,
      rebalanceTimeout,
    }
    let usedBinding = null
    let memberAssignment
    try {
      ;({ memberAssignment } = await round.wait(() =>
        this.coordinatorLookup?.hasLeaseApi
          ? this.coordinatorLookup.send(
              async (broker, binding) => {
                usedBinding = binding
                this.coordinator = broker
                this.coordinatorUnknown = false
                return await broker.syncGroup(syncPayload, { guard: round.guard })
              },
              { fence: round.fence, guard: round.guard }
            )
          : coordinator.syncGroup(syncPayload, { guard: round.guard })
      ))
    } catch (error) {
      if (this.coordinatorLookup?.hasLeaseApi && !round.guard() && losesCoordinator(error)) {
        this.invalidateCoordinatorBinding(usedBinding, error)
      }
      throw error
    }
    return this.readAssignment(memberAssignment, null)
  }

  /**
   * Decides whether this member can use the assignment bytes a SyncGroup answer handed it
   * (`decodeApplied` / `readSyncAssignment`). Repeated topics or partitions are kept once, with a
   * warning.
   * @private
   * @param {Buffer|null} memberAssignment the answer's assignment
   * @param {Map<string, number[]>|null} unionSnapshot passed through, see `sync`
   * @returns {{ assignment: Object, userData: Buffer|null, unionSnapshot: Map|null }|
   *   { refused: Error, unionSnapshot: Map|null }} `refused` is the retriable
   *   `MALFORMED_GROUP_ANSWER` error naming what is wrong; nothing of the bytes is returned
   */
  readAssignment(memberAssignment, unionSnapshot) {
    const { groupId, memberId, generationId, groupProtocol } = this
    try {
      const { assignment, userData } = decodeApplied(memberAssignment, this.logger, {
        groupId,
        memberId,
        generationId,
        groupProtocol,
      })
      return { assignment, userData, unionSnapshot }
    } catch (error) {
      if (!isMalformedGroupAnswer(error)) throw error
      return { refused: error, unionSnapshot }
    }
  }

  /**
   * Reads every assignment this leader's assigner wrote with the reader each member applies to
   * what it is sent (`readSyncAssignment`), before any of it is sent: a defect in the assigner is
   * reported by the member that runs it, and no member is sent bytes it would refuse.
   * @param {{ name: string }} assigner the assigner the coordinator chose
   * @param {Array<{memberId: string, memberAssignment: Buffer}>} assignment what it wrote
   * @returns {Array<{ memberId: string, assignment: Object<string, number[]> }>} each member's
   *   assignment as that member reads it
   * @throws {KafkaJSNonRetriableError} type `INVALID_ASSIGNER_OUTPUT`, naming the assigner, the
   *   member and what is wrong
   */
  readAssignerOutput(assigner, assignment) {
    return assignment.map(({ memberId, memberAssignment }) => {
      try {
        const subject = `its output for member ${memberId}`
        return { memberId, assignment: readSyncAssignment(memberAssignment, subject).assignment }
      } catch (error) {
        if (!isMalformedGroupAnswer(error)) throw error
        const failure = new KafkaJSNonRetriableError(
          `Partition assigner "${assigner.name}" produced an unusable assignment: ${error.message}`
        )
        failure.type = INVALID_ASSIGNER_OUTPUT
        throw failure
      }
    })
  }

  /**
   * The leader's own reading of what each joined member claims to own, taken before any assigner
   * sees the members, so an assigner that edits its input cannot change what its plan is checked
   * against.
   *
   * Members are examined in ascending written-id order so the same offending member is named
   * regardless of the order the broker listed members in. Only the owned partitions are read
   * (`readOwnedPartitions`), so a field after them, such as the rack, cannot block a plan. A
   * version-0 subscription, and a legacy version-1 subscription ending cleanly right after
   * `userData`, claim nothing; every other unreadable shape fails the round with a retriable
   * `UNREADABLE_MEMBER_SUBSCRIPTION` error carrying no `cause` so the consumer's retry and default
   * restart path apply.
   *
   * @private
   * @param {Array<{memberId: string, memberMetadata: Buffer}>} members the JoinGroup members
   * @returns {OwnedPartitionClaims}
   * @throws {KafkaJSError} retriable (`type: 'UNREADABLE_MEMBER_SUBSCRIPTION'`) naming the first
   *   member in sorted written-id order whose owned partitions cannot be read
   */
  ownershipOf(members) {
    const ordered = members
      .map(({ memberId, memberMetadata }) => ({
        memberId: Encoder.sentForm(memberId),
        memberMetadata,
      }))
      .sort((a, b) => (a.memberId < b.memberId ? -1 : a.memberId > b.memberId ? 1 : 0))

    const claims = new Array(ordered.length)
    for (let i = 0; i < ordered.length; i++) {
      const { memberId, memberMetadata } = ordered[i]
      try {
        claims[i] = {
          memberId,
          ownedPartitions: readOwnedPartitions(memberMetadata),
        }
      } catch (error) {
        if (!(error instanceof KafkaJSPartialMessageError)) throw error
        const reason = String(error.message)
        const refusal = new KafkaJSError(
          `Cannot read owned partitions from subscription of member "${memberId}": ${reason}`,
          { retriable: true }
        )
        refusal.type = 'UNREADABLE_MEMBER_SUBSCRIPTION'
        refusal.memberId = memberId
        refusal.reason = reason
        this.logger.error('Cannot read owned partitions from member subscription', {
          groupId: this.groupId,
          generationId: this.generationId,
          memberId,
          reason,
        })
        throw refusal
      }
    }
    return new OwnedPartitionClaims(claims)
  }

  /**
   * Sends a heartbeat when the interval has passed, on a coordinator found again if the cached one
   * was retired. Concurrent calls share one request, and the first caller's `guard` governs it.
   * @param {{ interval: number, guard?: () => Error|null }} options `guard` is the caller's refusal,
   *   checked again after the coordinator lookup and before the write
   * @returns {Promise<void>}
   * @throws {Error} the guard's refusal, when it refuses after the lookup
   */
  async heartbeat({ interval, guard }) {
    return this.sharedHeartbeat({ interval, guard })
  }

  /**
   * Whether a joined member's interval has passed, so a heartbeat call would send one.
   * @private
   * @param {number} interval milliseconds since the last request
   * @returns {boolean}
   */
  heartbeatDue(interval) {
    return Boolean(this.memberId) && Date.now() >= this.lastRequest + interval
  }

  /**
   * Whether {@link ClassicGroupProtocol#heartbeat} would do nothing now: no heartbeat is in flight
   * to join and none is due. Side-effect free, so a caller that checks it once per message can skip
   * the call; whenever it is false the call must be made.
   * @param {number} interval the interval the call would pass
   * @returns {boolean}
   */
  heartbeatIdle(interval) {
    return !this.sharedHeartbeat.isRunning() && !this.heartbeatDue(interval)
  }

  /**
   * Hands the applied assignment to every assigner that wants it. Assigners are built once per
   * consumer and reused across every run and restart, so a stateful one (the sticky family)
   * learns what it owns only through this callback.
   * @param {{ partitions: import('./interface').TopicPartitions[], userData: Buffer|null }} assignment
   * @param {() => boolean} [isCurrent] checked before each assigner: false stops the notification,
   *   as when an earlier assigner withheld the assignment
   * @returns {void}
   */
  notifyAssignment(assignment, isCurrent = () => true) {
    for (const assigner of this.assigners) {
      if (!isCurrent()) return
      if (assigner.onAssignment) {
        assigner.onAssignment(assignment, {
          generationId: this.generationId,
          groupProtocol: this.groupProtocol,
        })
      }
    }
  }

  /**
   * Tells every assigner to forget what it retained. Called once by the stop of a running classic
   * run (or, when a close deadline prevented that, at the next classic run's startup) and when a
   * poll-interval expiry resets the generation: retained state from a generation that no longer
   * exists would otherwise be used to compute the next assignment.
   * @returns {void}
   * @throws {*} the first assigner's failure, whatever value it threw, once every assigner was told
   */
  clearAssignerState() {
    let failed = false
    let failure
    for (const assigner of this.assigners) {
      try {
        assigner.onAssignment?.(null, { generationId: -1, groupProtocol: null })
      } catch (error) {
        if (!failed) failure = error
        failed = true
      }
    }
    if (failed) throw failure
  }

  /**
   * Leaves the group with the reason `the consumer is being closed`, then forgets the member id.
   * Sends nothing without a member id. The assigners' retained state is the caller's to clear, once:
   * a stop clears it before it leaves, and a poll-expiry leave by the generation reset after it.
   *
   * The forgetting is skipped when a join was accepted meanwhile. The request is awaited, so a
   * rebalance round can join during it - after a poll-interval overrun, the heartbeat failure that
   * follows starts one - and the answer is about the old membership: forgetting then would strip
   * the new one of its member id, which silences every heartbeat. The count of accepted joins
   * decides, not the ids: a rejoin can return the same member id and the same generation.
   *
   * A static member's request carries both ids, so the coordinator checks the pair and removes the
   * instance's current member, or answers `FENCED_INSTANCE_ID` for a stale member id; Java's
   * classic leave sends the member id alone.
   *
   * The request is skipped while the last heartbeat left the coordinator unknown, as in the Java
   * client: looking for one would hold up a stop, and an unsent leave costs only the session
   * timeout. Otherwise it goes to the cached coordinator, found again first if it was retired or
   * its connection is closed.
   * The member id, joined or pending, is forgotten whether the request succeeds, fails or is not
   * sent, unless a newer membership replaced it while the request was in flight.
   * @param {{ leaveGroup?: boolean, operation?: import('./interface').ConsumerOperation,
   *   fenced?: boolean }} [options] `leaveGroup: false` sends no request and only forgets the
   *   member id; `true` and `undefined` send it (nothing calls this for a static member that leaves
   *   by default). The close `operation`, when given, bounds the coordinator lookup and refuses
   *   the write once it expires. `fenced`: once that operation refuses, nothing is forgotten
   *   either, because the run that asked has ended (a poll-expiry leave)
   * @returns {Promise<void>}
   * @throws {import('../../errors').KafkaJSProtocolError} the coordinator's error for this member
   * @throws {Error} the operation's refusal
   */
  async leave({ leaveGroup, operation, fenced = false } = {}) {
    const { groupId, groupInstanceId, joinCount, membershipRevision } = this
    const memberId = this.memberId || this.pendingMemberId

    let usedBinding = null
    try {
      if (memberId && leaveGroup !== false) {
        const hasKnownCoordinator = this.coordinatorLookup?.hasLeaseApi
          ? Boolean(this.coordinatorLookup.currentBinding)
          : !this.coordinatorUnknown
        if (!hasKnownCoordinator) {
          this.logger.debug('Leaving without a LeaveGroup: no coordinator is known', { groupId })
        } else if (this.coordinatorLookup?.hasLeaseApi) {
          await this.coordinatorLookup.send(
            async (broker, binding) => {
              usedBinding = binding
              this.coordinator = broker
              operation?.check()
              await broker.leaveGroup({
                groupId,
                memberId,
                groupInstanceId,
                reason: LEAVE_REASON,
                ...(operation && { guard: operation.guard }),
              })
            },
            { fence: operation, guard: operation?.guard }
          )
        } else {
          const coordinator = await this.liveCoordinator(operation)
          operation?.check()
          await coordinator.leaveGroup({
            groupId,
            memberId,
            groupInstanceId,
            reason: LEAVE_REASON,
            ...(operation && { guard: operation.guard }),
          })
        }
      }
    } catch (error) {
      if (this.coordinatorLookup?.hasLeaseApi && !operation?.guard() && losesCoordinator(error)) {
        this.invalidateCoordinatorBinding(usedBinding, error)
      }
      throw error
    } finally {
      if (!(fenced && operation.guard()) && this.joinCount === joinCount) {
        this.forgetMemberId(membershipRevision)
      }
    }
  }

  /**
   * Drops this member's generation so the next round joins as a new one. The member id is kept
   * unless the caller says otherwise: a stale generation does not invalidate the id, and clearing
   * it costs an extra MEMBER_ID_REQUIRED round trip.
   * @param {{ clearMemberId?: boolean }} [options]
   * @returns {void}
   */
  resetGeneration({ clearMemberId = false } = {}) {
    this.pendingJoin = null
    this.changeIdentity(this.membershipRevision, {
      generationId: null,
      ...(clearMemberId && { memberId: null }),
    })
    this.leaderId = null
    this.members = null
    this.groupProtocol = null
    this.selectedAssigner = null
    this.protocolType = null
    this.emptyOwned()
    this.clearAssignerState()
  }

  /** @returns {import('./interface').TopicPartitions[]} */
  owned() {
    return this.ownedPartitions
  }

  /** @returns {boolean} false: classic assignments are decided at sync time */
  isResultSuperseded() {
    return false
  }

  /**
   * Shrinks `owned` to its intersection with the given set — it never widens. Called before the
   * cooperative apply touches the offset manager or the subscription state, so a revoked partition
   * stops being advertised before anything can resolve an offset for it, while a partition this
   * member is only about to GAIN is not claimed before the apply has actually happened. The
   * widening half is `setOwned`, after the apply.
   * @param {import('./interface').TopicPartitions[]} topicPartitions
   * @returns {void}
   */
  narrowOwned(topicPartitions) {
    const keep = new Map(
      topicPartitions.map(({ topic, partitions }) => [topic, new Set(partitions)])
    )

    this.ownedPartitions = this.ownedPartitions
      .map(({ topic, partitions }) => ({
        topic,
        partitions: partitions.filter((partition) => {
          const kept = keep.get(topic)
          return kept !== undefined && kept.has(partition)
        }),
      }))
      .filter(({ partitions }) => partitions.length > 0)
    this.ownedRevision += 1
  }

  /**
   * Widens `owned` to what was actually applied, by a usable install. Both the next JoinGroup's
   * OwnedPartitions and the next round's `added = assigned - owned` read the result, so an apply
   * that only ever narrowed would advertise a stale set and over-report what it gained.
   * @param {import('./interface').TopicPartitions[]} topicPartitions
   * @returns {void}
   */
  setOwned(topicPartitions) {
    this.ownedPartitions = topicPartitions
    this.ownedRevision += 1
    if (this.pendingJoin) {
      this.pendingJoin.empty = null
      this.pendingJoin.emptyRevision = null
    }
  }

  /**
   * Stops advertising ownership before the JoinGroup of a round that gives everything up. It is
   * not an apply.
   * @returns {void}
   */
  clearOwnedForRejoin() {
    this.emptyOwned()
  }

  /**
   * Gives up the whole owned set for a withheld assignment: the next JoinGroup advertises no owned
   * partitions, and the next round counts everything it is assigned as added. A JoinGroup waiting
   * for its write claims none: its empty-ownership metadata is prepared here (`emptyOwned`), so
   * each assigner's `protocol()` is called once more.
   * @returns {void}
   */
  withdrawOwned() {
    this.emptyOwned()
  }

  /**
   * The difference between what this member owns and what it was just assigned.
   * @param {import('./interface').TopicPartitions[]} assignment
   * @returns {{ added: import('./interface').TopicPartitions[],
   *   revoked: import('./interface').TopicPartitions[] }}
   */
  diffAssignment(assignment) {
    const index = (topicPartitions) => {
      const map = new Map()
      for (const { topic, partitions } of topicPartitions) {
        map.set(topic, new Set(partitions))
      }
      return map
    }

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

    const assigned = index(assignment)
    const owned = index(this.ownedPartitions)

    return {
      added: subtract(assigned, owned),
      revoked: subtract(owned, assigned),
    }
  }

  /**
   * Warns once when `groupInstanceId` is configured but the coordinator negotiated a JoinGroup
   * below v5: only v5+ carries `group_instance_id` on the wire, so static membership is silently
   * inactive on an older negotiated version.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances
   * @returns {void}
   */
  warnIfStaticMembershipInactive() {
    if (this.staticMembershipInactiveWarned) {
      return
    }

    const negotiatedVersion = this.coordinator.negotiatedVersion(
      apiKeys.JoinGroup,
      requests.JoinGroup
    )

    if (negotiatedVersion == null) {
      return
    }

    if (negotiatedVersion < 5) {
      this.logger.warn(
        `groupInstanceId is set but the broker negotiated JoinGroup v${negotiatedVersion} - static membership is inactive`,
        {
          groupId: this.groupId,
          groupInstanceId: this.groupInstanceId,
          negotiatedVersion,
        }
      )
    }

    this.staticMembershipInactiveWarned = true
  }
}
