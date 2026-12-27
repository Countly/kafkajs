const CommittedOffsetRevisions = require('../../cluster/committedOffsetRevisions')
const Long = require('../../utils/long')
const sleep = require('../../utils/sleep')
const dictionary = require('../../utils/dictionary')
const isInvalidOffset = require('./isInvalidOffset')
const OffsetOperations = require('./offsetOperations')
const { fencedDelay } = require('../fetchPreparation')
const { isStaleBatch } = require('../handlerContext')
const GroupOwnership = require('../groupOwnership')
const ResetObligations = require('./resetObligations')
const { ResetResolver } = require('../offsetReset')
const { JoinWindowDeferral } = require('../joinWindow')
const {
  KafkaJSError,
  KafkaJSCommitFailedError,
  KafkaJSNonRetriableError,
  isStaleCoordinator,
} = require('../../errors')
const losesCoordinator = require('../../cluster/coordinatorLoss')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const CoordinatorLookup = require('../coordinatorLookup')
const leaderlessPartitions = require('../leaderlessPartitions')
const { isCallDeadline } = require('../groupProtocol/interface')
const { ON_WRITE, ON_DECODED, acceptedIndex } = require('../../broker/privateOptions')
const {
  stampGeneration,
  sentGeneration,
  stampOffsetCommit,
  stampOwnership,
  stampMembership,
  learnOwnershipLoss,
  REBALANCE_PATHS,
} = require('../rebalanceErrorContract')
const {
  events: { COMMIT_OFFSETS },
} = require('../instrumentationEvents')

const { keys } = Object
const indexTopics = (topics) => dictionary(topics.map((topic) => [topic, {}]))
const NO_REFUSALS = Object.freeze([])

/** @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java */
const STALE_MEMBER_EPOCH = 'STALE_MEMBER_EPOCH'
const UNSTABLE_OFFSET_COMMIT = 'UNSTABLE_OFFSET_COMMIT'
const UNKNOWN_TOPIC_ID = 'UNKNOWN_TOPIC_ID'

/**
 * How long a retried offset fetch first waits before it is sent again, and the ceiling an
 * UNSTABLE_OFFSET_COMMIT wait doubles up to: the Java client's `retry.backoff.ms` and
 * `retry.backoff.max.ms` defaults.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/CommonClientConfigs.java
 */
const RETRY_INTERVAL = 100
const SEEK_REFUSAL = Symbol('private:OffsetManager:seekRefusal')

/**
 * What a seek's OffsetCommit did on the wire, recorded before any caller check runs on its
 * answer: `accepted` once the broker's answer accepted the seek's cell. `refusal` is the attempt's
 * own pre-write check, and `superseded` the refusal it returned, which ends a seek without failing
 * it. `mayTakeEffect`
 * tells whether an accepted seek may still change the partition here (its run, acquisition and
 * incarnation are current), and `settle` lets the caller settle it; both run in the same step as
 * the local publication, before `release`, which is called once the commit request has settled on
 * the wire or was never made, before any recovery or diagnostic.
 * @typedef {{accepted?: boolean, refusal?: () => Error|null,
 *   superseded?: Error, mayTakeEffect?: () => boolean, settle?: () => void,
 *   release?: () => void}} CommitAttempt
 */
const UNSTABLE_RETRY_MAX_INTERVAL = 1000

/**
 * Refuses a consumer-protocol commit built under a member epoch of 0 or below. Such a member is not
 * in the group: 0 is a member joining or rejoining, and -1 or -2 a dynamic or static member that
 * left, whose epoch the coordinator can accept and so overwrite the final commit. Other protocols
 * send the generation they hold.
 * @param {'classic'|'consumer'|'manual'} membershipProtocol
 * @param {{groupGenerationId: number}} payload the OffsetCommit payload
 * @returns {KafkaJSCommitFailedError|null}
 */
const memberEpochRefusal = (membershipProtocol, { groupGenerationId }) =>
  membershipProtocol === 'consumer' && !(groupGenerationId > 0)
    ? new KafkaJSCommitFailedError('The commit outlived its assignment', {
        reason: 'stale-assignment',
      })
    : null

/**
 * @param {{topic: string, partitions: object[]}[]} topics the cells of an OffsetCommit
 * @returns {{topic: string, partitions: object[]}[]} a copy down to each cell and its `Long`
 */
const copyCells = (topics) =>
  topics.map((entry) => ({
    ...entry,
    partitions: entry.partitions.map((cell) => ({
      ...cell,
      offset: typeof cell.offset === 'object' ? Long.fromValue(cell.offset) : cell.offset,
    })),
  }))

/**
 * The cells of an OffsetCommit that its decoded reply accepted (`acceptedIndex`), in one pass over
 * the reply and one over the cells.
 * @param {{topic: string, partitions: {partition: number}[]}[]} topics the cells sent
 * @param {object} decoded the decoded reply
 * @returns {{topic: string, partitions: object[]}[]} the accepted cells; topics left with none are
 *   dropped
 */
const acceptedCells = (topics, decoded) => {
  const index = acceptedIndex(decoded)
  return topics
    .map((entry) => {
      const accepted = index.get(entry.topic)
      return {
        ...entry,
        partitions: accepted
          ? entry.partitions.filter(({ partition }) => accepted.has(Number(partition)))
          : [],
      }
    })
    .filter(({ partitions }) => partitions.length > 0)
}

/**
 * How far a partition resolved beyond its committed offset, as `countResolvedOffsets` adds it up.
 * @param {string|undefined} resolved the resolved offset; a key with no value counts as nothing
 * @param {string|undefined} committed the held committed offset; an invalid one counts as 0
 * @returns {Long}
 */
const resolvedProgress = (resolved, committed) => {
  if (resolved == null) return Long.fromValue(0)
  const value = Long.fromValue(resolved)
  return isInvalidOffset(committed) ? value : value.subtract(Long.fromValue(committed))
}

/** Used when no logger is injected, so a manager built without one still runs and logs nothing. */
const SILENT_LOGGER = { debug() {}, info() {}, warn() {}, error() {} }

const PRIVATE = {
  COMMITTED_OFFSETS: Symbol('private:OffsetManager:committedOffsets'),
}

/**
 * One member's view of a consumer group's offsets for one assignment: the position each assigned
 * partition fetches from next, its tracked leader epochs, the sentinel seeks still waiting for a
 * boundary, and every write to them and to the group's committed-offset cache.
 *
 * A `ConsumerGroup` builds a manager when it rebuilds the whole assignment and moves the existing
 * one with `updateAssignment` for an incremental (cooperative) change; a stop or a full rebuild
 * retires it (`clearPendingSeeks`). It owns only consumer-local state. The committed-offset cache
 * and the operation ledger are shared by every participant of the group on one `Kafka` instance,
 * and the reset obligations belong to the long-lived `Consumer`; all three are injected.
 *
 * A position a reset policy, a sentinel seek or a local seek derives is this manager's own: it is
 * never written into the shared cache as if committed and no sibling reads it, so members of one
 * group with different policies each fetch from their own answer. Only commits (the coordinator's
 * answer, an auto-commit, a transactional publication) are shared.
 *
 * Writes are ordered through the ledger, not by arrival: `resolveOffsets` is a read that fills
 * unresolved cells from the coordinator or ListOffsets, while `seek`, `setDefaultOffset` and the
 * commits are mutations, and a stale answer never overwrites a newer operation. Every OffsetCommit
 * leaves through one sender that checks the membership before it writes. The kafkajs 2.2.4
 * contract of `seek`, `resolveOffset` and `commitOffsets` is kept apart from the documented
 * behavior changes: explicit sentinel boundaries, ordered offset writes and the refusal of
 * commits after a lost membership.
 */
module.exports = class OffsetManager {
  /**
   * @private
   * @param {import("../../../types").IMemberAssignment} memberAssignment
   * @returns {Map<string, Set<number>>}
   */
  static indexAssignment(memberAssignment) {
    return new Map(keys(memberAssignment).map((topic) => [topic, new Set(memberAssignment[topic])]))
  }

  /**
   * @param {Object} options
   * @param {import("../../../types").Cluster} options.cluster
   * @param {import("../../../types").IMemberAssignment} options.memberAssignment
   * @param {boolean} options.autoCommit
   * @param {number | null} options.autoCommitInterval
   * @param {number | null} options.autoCommitThreshold
   * @param {{[topic: string]: { fromBeginning: boolean }}} options.topicConfigurations
   * @param {import("../../instrumentation/emitter")} options.instrumentationEmitter
   * @param {string} [options.groupId] absent for a consumer without a group: no coordinator,
   *                                OffsetFetch or OffsetCommit is ever used, and every position is local
   * @param {Record<string, Record<number, string>>} [options.offsets] the private committed-offset
   *                                cache of a consumer without a group; unused when a group is set
   * @param {number} options.generationId
   * @param {string} options.memberId
   * @param {string} [options.groupInstanceId=null] Static membership id (KIP-345); carried on
   *                                every offset commit so the coordinator can identify this
   *                                member across restarts.
   * @param {(error: Error) => void} [options.onCommitError=null] raises a current lost commit's rejoin obligation before rejecting its caller
   * @param {import('../groupOwnership')} [options.ownership=null] membership fence for this run; absent in isolated managers
   * @param {OffsetOperations} [options.operations] The ledger that orders this group's writes to
   *                                the committed-offset cache (owned by the `Kafka` instance and
   *                                shared by every participant in the group; a private one by
   *                                default).
   * @param {ResetObligations} [options.obligations] The resets this consumer owes recreated topics
   *                                (owned by the long-lived `Consumer`; shared by reference across
   *                                every `OffsetManager` a session builds).
   * @param {'classic'|'consumer'|'manual'} [options.membershipProtocol='classic'] which group
   *                                protocol this member runs; `'manual'` sends simple-consumer
   *                                identity and never a member id or epoch. Under `'consumer'` the offset fetch carries the
   *                                member id and epoch, which is how the coordinator validates a
   *                                read against a live member (KIP-848).
   * @param {number} [options.staleEpochTimeout=300000] how long an offset fetch answered with
   *                                UNSTABLE_OFFSET_COMMIT, or with a stale member epoch, keeps
   *                                being re-sent.
   * @param {() => {generationId: number, memberId: string,
   *                                coordinator: import("../../../types").Broker}} [options.membership]
   *                                a LIVE read of the membership this manager should send under.
   *                                Under the consumer protocol every new commit and offset fetch
   *                                takes its member epoch from it, because the heartbeats install
   *                                the epoch, also with no assignment change, and the offset-fetch
   *                                retry consults it before every attempt - a snapshot would
   *                                re-send a rejected epoch forever. Defaults to this manager's own
   *                                snapshot, which is what every caller that has no membership to
   *                                offer wants.
   * @param {() => boolean} [options.isStopping] whether the consumer has been asked to stop. The
   *                                offset-fetch retry abandons its deadline the moment this is
   *                                true, because the fetch loop it runs inside is one
   *                                `Runner#stop()` waits for.
   * @param {(error: Error) => void} [options.stopRun] ends the consumer's run for good and reports
   *                                `error` once as its crash. Defaults to a no-op.
   * @param {() => boolean} [options.isRebalancePending] whether a rebalance is waiting for the
   *                                current fetch round to end. The offset-fetch retry abandons its
   *                                deadline the moment this is true, so the member can rejoin.
   *                                Defaults to never.
   * @param {() => void} [options.markPolled] called before each UNSTABLE_OFFSET_COMMIT re-send: a
   *                                fetch round waiting on an open transaction is still polling, as
   *                                an empty round is. Defaults to a no-op.
   * @param {(topic: string, partition: number, manager: OffsetManager, preparation?: object) => object} [options.captureResetContext=null]
   *                                captures the group's identity for one cell (run, membership,
   *                                assignment, acquisition, clock and topic id) before an offset
   *                                resolution awaits anything; it travels with a `none` refusal so
   *                                the group can tell a current answer from a stale one. Absent in
   *                                isolated managers, whose refusals then carry no context.
   * @param {import('../coordinatorLookup')|null} [options.coordinatorLookup] the membership's
   *                                coordinator lease owner, shared with its heartbeat, joins and
   *                                other commits. Absent in isolated managers, which take a lease
   *                                of their own for each request.
   * @param {{clock: () => number, changedSince: (since: number) => boolean,
   *   isStaleSince: (topic: string, partition: number|string, since: number) => boolean,
   *   isGated: (topic: string, partition: number|string) => boolean}}
   *   [options.seeks] the consumer group's seek state: the clock a default selection is stamped
   *                                with, whether anything was sought or acquired since a clock
   *                                (constant time), and the one per-cell authority check
   *                                (`isStaleSince`): a cell sought or acquired again after it is
   *                                left out of the selection and of the request at its write;
   *                                and whether a seek gates a cell (`isGated`), which ordinary
   *                                resolution then leaves alone. Absent in isolated managers,
   *                                which never check.
   * @param {import('../../../types').Logger} [options.logger] where this manager reports a stale
   *                                member epoch and why an offset fetch is re-sent. Optional and
   *                                silent by default: the consumer group is the only production
   *                                caller and passes its own namespaced logger, while every test
   *                                that constructs a manager directly cares about offsets rather
   *                                than log lines.
   */
  constructor({
    cluster,
    memberAssignment,
    autoCommit,
    autoCommitInterval,
    autoCommitThreshold,
    topicConfigurations,
    instrumentationEmitter,
    groupId,
    offsets,
    generationId,
    memberId,
    groupInstanceId = null,
    operations = new OffsetOperations(),
    ownership = null,
    onCommitError = null,
    obligations = new ResetObligations(),
    partial = false,
    membershipProtocol = 'classic',
    staleEpochTimeout = 300000,
    membership = null,
    isStopping = null,
    stopRun = null,
    isRebalancePending = null,
    markPolled = null,
    captureResetContext = null,
    seeks = null,
    coordinatorLookup = null,
    logger = SILENT_LOGGER,
  }) {
    this.cluster = cluster
    this.coordinatorLookup = coordinatorLookup
    this.groupId = groupId

    // memberAssignment format:
    // {
    //   'topic1': [0, 1, 2, 3],
    //   'topic2': [0, 1, 2, 3, 4, 5],
    // }
    this.memberAssignment = memberAssignment

    /**
     * The assignment as a lookup, so the ownership guard on the resolve path is a Set membership
     * test rather than a linear scan of a partition array on every resolved offset.
     * @type {Map<string, Set<number>>}
     */
    this.assignedPartitions = OffsetManager.indexAssignment(memberAssignment)

    this.topicConfigurations = topicConfigurations
    this.instrumentationEmitter = instrumentationEmitter
    this.privateOffsets = offsets
    this.generationId = generationId
    this.memberId = memberId
    this.groupInstanceId = groupInstanceId
    this.operations = operations
    this.ownership = ownership
    this.onCommitError = onCommitError
    this.obligations = obligations
    this.membershipProtocol = membershipProtocol
    this.staleEpochTimeout = staleEpochTimeout
    this.membership =
      membership ||
      (() => ({
        generationId: this.snapshotGenerationId,
        memberId: this.memberId,
      }))
    this.isStopping = isStopping || (() => false)
    this.stopRun = stopRun || (() => {})
    this.isRebalancePending = isRebalancePending || (() => false)
    this.markPolled = markPolled || (() => {})
    this.captureResetContext = captureResetContext
    this.seeks = seeks
    this.logger = logger

    this.autoCommit = autoCommit
    this.autoCommitInterval = autoCommitInterval
    this.autoCommitThreshold = autoCommitThreshold
    this.lastCommit = performance.now()

    /** @type {Map<string, Map<number, {timestamp: number, ticket: object}>>} */
    this.pendingSeeks = new Map()
    /**
     * The `none` refusals of the cells this manager holds, keyed by `topic|partition`, until a
     * seek, a revoke, a recreation or the manager's retirement ends them. `taken` marks the ones
     * `takeResetRefusals` already handed out.
     * @type {Map<string, {refusal: object, taken: boolean}>}
     */
    this.resetRefusals = new Map()
    /**
     * The positions a topic had under the topic id it left last, because a broker that lags behind
     * can answer with an old id once more: they are valid again when the topic returns to that id.
     * `superseded` says that the id was seen before the one that replaced it.
     * @type {Map<string, {topicId: string, superseded: boolean, positions: Map<number, {offset: string, epoch: number, committable: boolean}>}>}
     */
    this.leftPositions = new Map()
    this.topics = keys(memberAssignment)
    this.obligations.claimAssignment(this.assignedPartitions, partial)
    this.clearAllOffsets()
    this.obligations.retireUnowned()
  }

  /**
   * The offset this partition would be fetched from next, seeding the resolved offset from the
   * committed one the first time. For a topic this manager no longer holds it returns the same
   * baseline without storing anything.
   *
   * The seeding is skipped when there is no committed offset: writing one in would leave an own,
   * enumerable key holding `undefined`, which `countResolvedOffsets()` and `uncommittedOffsets()`
   * both walk. Such a partition is not fetched this round anyway.
   *
   * @param {string} topic
   * @param {number} partition
   * @param {string} [committedOffset] baseline already read by the fetch builder
   * @returns {Long} the committed offset, or 0 when there is none or it is invalid
   */
  nextOffset(topic, partition, committedOffset = this.heldOffsetAt(topic, partition)) {
    const resolved = this.resolvedOffsets[topic]
    if (!resolved) {
      return Long.fromValue(isInvalidOffset(committedOffset) ? '0' : committedOffset)
    }

    if (resolved[partition] == null && committedOffset != null) {
      resolved[partition] = committedOffset
      this.resolvedCount = null
    }

    let offset = resolved[partition]
    if (isInvalidOffset(offset)) {
      offset = '0'
    }

    return Long.fromValue(offset)
  }

  /**
   * The offset `nextOffset` would return, read without seeding the resolved offset.
   *
   * For an observer such as position validation: a seeded committed offset would count as
   * resolved progress, and a seek being applied has just forgotten that progress on purpose.
   * @param {string} topic
   * @param {number} partition
   * @returns {Long} the resolved offset, else the committed one, else 0 when neither is valid
   */
  peekNextOffset(topic, partition) {
    let offset = this.resolvedOffsets[topic][partition] ?? this.heldOffsetAt(topic, partition)
    if (isInvalidOffset(offset)) {
      offset = '0'
    }

    return Long.fromValue(offset)
  }

  /**
   * The position a Fetch built now would ask this partition for, as a decimal string: what
   * `nextOffset` returns, read without seeding and without throwing for a topic this manager no
   * longer holds. Read once per fetched partition, to tell an answer for the position asked for
   * from one for a position the partition has left.
   * @param {string} topic
   * @param {number} partition
   * @returns {string|null} the resolved offset, else the committed one, `'0'` when that is invalid,
   *   and `null` when the partition holds neither
   */
  positionOf(topic, partition) {
    const offset = this.resolvedOffsets[topic]?.[partition] ?? this.heldOffsetAt(topic, partition)
    if (offset == null) return null
    return isInvalidOffset(offset) ? '0' : String(offset)
  }

  /**
   * The offset this partition has resolved to, exactly as stored.
   *
   * A pure read, on the fetch hot path: no seeding (unlike `nextOffset`, which writes
   * `resolvedOffsets` when it seeds from the committed offset), no allocation, and no throw for a
   * topic whose entries were pruned or never created.
   * @param {string} topic
   * @param {number} partition
   * @returns {string|undefined} the decimal string, or undefined when nothing is resolved
   */
  resolvedOffsetAt(topic, partition) {
    const offsets = this.resolvedOffsets[topic]
    return offsets ? offsets[partition] : undefined
  }

  /**
   * One OffsetCommit, with every failure marked as raised on the commit path.
   *
   * Every commit this manager sends goes through here - the periodic auto-commit, a user's
   * `commitOffsets`, the pre-release commit, `seek` and the out-of-range reset - so the stamp is
   * on the error however it later reaches the rebalance contract. It has to be recorded here
   * because the contract classifies a commit failure far from where it was raised: an
   * auto-commit's error surfaces out of the fetch round and is classified on the FETCH path.
   *
   * Under the consumer protocol each topic carries its id (see `withTopicIds`). A commit answered
   * `UNKNOWN_TOPIC_ID` refreshes the metadata before the retriable error is rethrown, so the retry
   * reads the topic's current id.
   * @private
   * @param {object} payload the `Broker#offsetCommit` payload
   * @param {{guard?: Function, fence?: import('../../producer/generation'), since?: number,
   *   attempt?: CommitAttempt, onAccepted?: Function, onWrite?: () => void,
   *   origin?: import('../joinWindow').RequestOrigin, claim?: { token: number }}} [options] the
   *   origin the join window admits the request as (`CoordinatorLookup#send`); the membership
   *   identity the request is checked and stamped under, as it stands (`commitOffsets`), the one
   *   current at the call by default; an immutable caller identity, checked through
   *   transmission and settlement; the terminal fence that binds the coordinator discovery and
   *   the metadata refresh a refused topic id starts; for a default selection, the seek clock it
   *   was selected at, so a cell no longer authorized refuses the request before it is written
   *   (`seekRefusal`); `onWrite`, called when the request is handed to the socket and again once
   *   an answer proves it was; the seek attempt that records what happened on the wire, whose own
   *   `refusal`,
   *   like `seekRefusal`, is checked only until the write and never replaces an answer; and
   *   `onAccepted`, called once with the cells the broker accepted as soon as the raw request has
   *   an answer: the cells its decoded reply accepted, also when the caller is refused after the
   *   reply was decoded or another cell carried an error, or every sent cell when the request
   *   resolved and no decoded reply was observed. It runs before the attempt's `release`, the
   *   caller checks and any recovery, and a throw from it still releases the attempt
   * @returns {Promise<object>} the decoded response
   * @throws {Error} whatever the coordinator answered, stamped; a refusal from the caller's guard
   *   replaces it. Two caller refusals first let the original answer's ownership loss be learned
   *   for its own token: a public call's expired deadline (`isCallDeadline`), and a withheld
   *   assignment (`assignment-refused`), whose membership is still current; the caller still gets
   *   the refusal its guard gave before the loss was learned. A retired run or a forced close
   *   publishes nothing. `KafkaJSCommitFailedError` before any lookup or write for a
   *   consumer-protocol payload whose member epoch is not positive (`memberEpochRefusal`)
   */
  async sendOffsetCommit(
    payload,
    {
      guard = null,
      callerGuard = guard,
      fence,
      since,
      attempt,
      onAccepted,
      onWrite,
      origin,
      claim,
    } = {}
  ) {
    const token = this.ownership?.token()
    const owner = claim ?? { token }
    const { revision } = this.membership()
    const release = this.ownership?.retain(token)
    let beforeWrite = true
    let decoded = null
    let answered = false
    const check = () =>
      this.ownership?.refusal(owner.token) ||
      guard?.() ||
      (beforeWrite &&
        ((since !== undefined && this.seekRefusal(payload.topics, since)) ||
          attempt?.refusal?.())) ||
      null
    const settle = (resolved) => {
      if (answered) return
      answered = true
      try {
        const cells = decoded ? acceptedCells(payload.topics, decoded) : resolved && payload.topics
        if (onAccepted && cells && cells.length > 0) onAccepted(cells)
      } finally {
        attempt?.release?.()
      }
    }

    const observed = attempt || onWrite || this.ownership || guard || since !== undefined
    const decodes = Boolean(onAccepted && observed)
    try {
      let refusal = check() || memberEpochRefusal(this.membershipProtocol, payload)
      if (refusal) throw refusal
      const result = await this.sendWithCoordinatorLease(
        async (coordinator) => {
          refusal = check()
          if (refusal) throw refusal
          const request = { ...payload, topics: this.withTopicIds(payload.topics) }
          // One literal: a closure added to `options` after creation kept this call's scope, and
          // so the caller's guard, reachable for young-generation collections after the commit
          // settled.
          const options = {
            guard: check,
            [ON_WRITE]: onWrite,
            [ON_DECODED]: decodes
              ? (reply) => {
                  decoded = reply
                }
              : undefined,
          }
          return observed
            ? await coordinator.offsetCommit(request, options)
            : await coordinator.offsetCommit(request)
        },
        // Once written, the answer is read even after the fence closed: an ownership loss it
        // carries is learned and, with `onAccepted`, its accepted cells are recorded.
        { fence, guard: check, observesReply: true, origin }
      )
      onWrite?.()
      beforeWrite = false
      settle(true)
      refusal = check()
      if (refusal) throw refusal
      return result
    } catch (error) {
      beforeWrite = false
      settle(false)
      const stampRefusal = (refusal) =>
        stampOwnership(
          stampGeneration(stampOffsetCommit(refusal, this.ownership), payload.groupGenerationId),
          owner.token
        )
      const stamped = stampMembership(
        stampOwnership(
          stampGeneration(stampOffsetCommit(error, this.ownership), payload.groupGenerationId),
          owner.token
        ),
        revision
      )
      const callerRefusal = guard?.()
      const externalRefusal = callerGuard?.()
      const mayLearn = (refusal) =>
        !refusal ||
        isCallDeadline(refusal) ||
        (GroupOwnership.isAssignmentRefusal(refusal) &&
          !(error instanceof KafkaJSCommitFailedError))
      // A withheld assignment keeps its membership current, so a loss the broker answered is
      // learned unless run or callback retirement already ended authority; the caller's own
      // refusal, saved above, is still what it gets.
      if (mayLearn(externalRefusal) && mayLearn(callerRefusal)) {
        const lost = learnOwnershipLoss(
          this.ownership,
          stamped,
          REBALANCE_PATHS.OFFSET_COMMIT,
          this.membershipProtocol
        )
        if (lost) this.onCommitError?.(stamped)
      }
      if (
        externalRefusal &&
        !isCallDeadline(externalRefusal) &&
        !isStaleBatch(externalRefusal) &&
        (!callerRefusal || GroupOwnership.isAssignmentRefusal(callerRefusal))
      ) {
        throw stampRefusal(externalRefusal)
      }
      if (callerRefusal) throw stampRefusal(callerRefusal)
      const refusal = check()
      if (refusal) throw stampRefusal(refusal)
      if (error.type === UNKNOWN_TOPIC_ID) await this.refreshAfterUnknownTopicId(fence)
      throw stamped
    } finally {
      release?.()
    }
  }

  /**
   * The topic entries of a request, each with its topic's id under the consumer group protocol, so
   * the broker can key the request by id (OffsetCommit and OffsetFetch v10) when it knows every
   * one. The classic protocol and every admin read send names, as they always did. Returns a new
   * list and new entries: the originals are the `COMMIT_OFFSETS` payload a listener receives, which
   * stays as it was. An id the metadata cache has not seen is `undefined`, which keeps the whole
   * request by name.
   * @private
   * @param {{topic: string}[]} topics
   * @returns {object[]}
   */
  withTopicIds(topics) {
    return this.membershipProtocol === 'consumer'
      ? topics.map((entry) => ({ ...entry, topicId: this.cluster.topicId(entry.topic) }))
      : topics
  }

  /**
   * Refreshes the metadata after a request keyed by id was refused, so that the next attempt reads
   * the id the topic has now (or none, which sends by name). Best-effort: a refresh that fails must
   * not replace the retriable error the caller is waiting for.
   * @private
   * @param {import('../../producer/generation')} [fence] the caller's terminal fence: its close
   *   ends the refresh and a late answer installs nothing
   * @returns {Promise<void>}
   */
  async refreshAfterUnknownTopicId(fence) {
    try {
      await this.cluster.refreshMetadata(...(fence ? [{ fence }] : []))
    } catch (_) {
      // see above
    }
  }

  /**
   * Executes one guarded offset RPC against the shared membership coordinator lease when present,
   * or a single-operation lease released in `finally` when standalone. Invalidates only the exact
   * binding that failed on coordinator-losing errors so a stale failure cannot disturb a newer
   * rebound binding.
   * @private
   * @template T
   * @param {(coordinator: import("../../../types").Broker, binding: object) => Promise<T>} work
   * @param {{ fence?: object, guard?: () => Error|null, observesReply?: boolean,
   *   origin?: import('../joinWindow').RequestOrigin }} [options]
   *   `observesReply`: the work records its reply even after `fence` closed, so the caller waits
   *   for it and the connection's close waits for it as for any awaited call; `origin`: what the
   *   membership's join window admits the request as
   * @returns {Promise<T>}
   */
  async sendWithCoordinatorLease(work, { fence, guard, observesReply = false, origin } = {}) {
    const observing = observesReply ? { observesReply } : null
    if (this.coordinatorLookup) {
      let usedBinding = null
      try {
        return await this.coordinatorLookup.send(
          async (broker, binding) => {
            usedBinding = binding
            return await work(broker, binding)
          },
          { fence, guard, ...observing, origin }
        )
      } catch (error) {
        if (!guard?.() && losesCoordinator(error)) {
          this.coordinatorLookup.invalidate(usedBinding, error)
        }
        throw error
      }
    }

    const adapted = CoordinatorLookup.adaptWaiterFence(fence)
    const composedGuard =
      adapted.guard && guard ? () => adapted.guard() || guard() : adapted.guard || guard || null
    const lease = this.cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: this.groupId,
    })
    let usedBinding = null
    try {
      return await this.cluster.sendToCoordinator(
        lease,
        async (broker, binding) => {
          usedBinding = binding
          return await work(broker, binding)
        },
        { fence: adapted.fence, guard: composedGuard, ...(observesReply && { replyFence: null }) }
      )
    } catch (error) {
      if (!composedGuard?.() && losesCoordinator(error) && usedBinding) {
        this.cluster.invalidateCoordinatorBinding(lease, usedBinding, error)
      }
      throw error
    } finally {
      adapted.cleanup()
      lease.release()
    }
  }

  /**
   * Rewinds the resolved offset back to the committed one, dropping the tracked epoch with it: the
   * position moves without a record behind it, and keeping the epoch of a record further ahead
   * would overstate where this partition actually is. A no-op for a topic this manager no longer
   * holds.
   * @param {import("../../../types").TopicPartition} topicPartition
   * @returns {void}
   */
  resetOffset({ topic, partition }) {
    if (!this.resolvedOffsets[topic]) return
    this.resolvedOffsets[topic][partition] = this.heldOffsetAt(topic, partition)
    this.resolvedCount = null
    this.resolvedEpochs[topic][partition] = -1
  }

  /**
   * The positions this member held when the topic last left this topic id.
   * @param {string} topic
   * @param {string} [topicId]
   * @returns {Map<number, {offset: string, epoch: number, committable: boolean}>} by partition, empty for any other id
   */
  positionsLeftUnder(topic, topicId) {
    const left = this.leftPositions.get(topic)
    return left !== undefined && left.topicId === topicId ? left.positions : new Map()
  }

  /**
   * Forgets every offset this member holds for one topic, re-seeding rather than deleting: the
   * topic stays assigned, so its local keys stay in place for the fetch loop and `nextOffset`.
   * Given the ids of a recreation, it keeps the positions under the id the topic leaves and holds
   * those it left under the new one again. Only progress eligible for commit before the switch
   * stays committable, and only if that id was not already superseded.
   * @param {string} topic
   * @param {{previousTopicId?: string, topicId?: string}} [recreation]
   * @returns {void}
   */
  resetOffsetsForTopic(topic, { previousTopicId, topicId } = {}) {
    const returning = this.positionsLeftUnder(topic, topicId)
    const wasSuperseded = this.leftPositions.get(topic)?.superseded ?? false
    if (previousTopicId) {
      const superseded = !(wasSuperseded && this.leftPositions.get(topic).topicId === topicId)
      const positions = new Map()
      for (const partition of this.memberAssignment[topic] || []) {
        const resolved = this.resolvedOffsets[topic]?.[partition]
        const offset = resolved ?? this.heldOffsetAt(topic, partition)
        if (!isInvalidOffset(offset)) {
          positions.set(partition, {
            offset: String(offset),
            committable:
              resolved != null &&
              String(resolved) !== String(this.committedBaselineAt(topic, partition)),
            epoch: this.lastConsumedEpoch(topic, partition),
          })
        }
      }
      this.leftPositions.set(topic, { topicId: previousTopicId, superseded, positions })
    }

    this.committedOffsets()
    this.operations.invalidateTopic(topic)
    this.retireResetRefusals(topic)
    for (const partition of this.pendingSeeks.get(topic)?.keys() || []) {
      this.clearPendingSeek(topic, partition)
    }
    this.resetPositions[topic] = {}
    this.resolvedOffsets[topic] = {}
    this.resolvedEpochs[topic] = {}
    this.resolvedCount = null
    for (const [partition, { offset, epoch, committable }] of returning) {
      if (wasSuperseded) this.holdResetPosition(topic, partition, offset)
      else this.installSeekPosition(topic, partition, offset, { local: committable, epoch })
    }
  }

  /**
   * @param {import("../../../types").TopicPartitionOffset & { leaderEpoch?: number }} topicPartitionOffset
   *   `leaderEpoch` is the epoch of the record at `offset`, or -1 when no record backs it - a
   *   position advanced past a log-compacted batch, an offset outside the batch a handler
   *   resolved, or a seek. It defaults to -1 so an omission is safe rather than stale: keeping a
   *   previous epoch would understate the position and could seek the partition backwards.
   * @returns {boolean} whether the offset was recorded (`false` when the partition is no longer
   *   owned)
   */
  resolveOffset({ topic, partition, offset, leaderEpoch = -1 }) {
    // A handler can still be running for a partition this member lost during a cooperative
    // round. Writing its position back would resolve an offset against a generation that no
    // longer owns the partition, and the commit would then roll the new owner back.
    if (!this.owns(topic, partition)) return false

    const offsets = this.resolvedOffsets[topic]
    const previous = offsets[partition]
    offsets[partition] = Long.fromValue(offset).add(Long.ONE).toString()
    this.resolvedEpochs[topic][partition] = leaderEpoch

    const count = this.resolvedCount
    if (count && count.stamp === this.committedRevision()) {
      const committed = this.heldOffsetAt(topic, partition)
      count.sum = count.sum
        .add(resolvedProgress(offsets[partition], committed))
        .subtract(resolvedProgress(previous, committed))
    }
    return true
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {boolean} whether this member holds this partition at the current generation
   */
  owns(topic, partition) {
    const partitions = this.assignedPartitions.get(topic)
    return partitions !== undefined && partitions.has(partition)
  }

  /**
   * Moves this manager to a new assignment without discarding what the retained partitions know.
   *
   * Only the incremental (cooperative) apply calls this; an apply that revokes everything builds a
   * fresh manager instead. Revoked partitions are pruned first; a topic of which this member keeps
   * any partition keeps its keys, so a kept position is never rewound. A topic left with no assigned
   * partition then loses its local keys, and the claimed assignment moves with it so the group's
   * shared state can retire a topic nobody owns. A late call for a pruned topic recreates nothing.
   *
   * @param {object} options
   * @param {Array<{topic: string, partitions: number[]}>} options.revoked partitions to prune
   * @param {import("../../../types").IMemberAssignment} options.memberAssignment the full new one;
   *   it already names every added topic, so the keys they need are created from it
   * @param {number} options.generationId
   * @param {string} options.memberId
   * @param {boolean} [options.partial] see `ResetObligations#claimAssignment`
   * @returns {void}
   */
  updateAssignment({ revoked, memberAssignment, generationId, memberId, partial = false }) {
    this.memberAssignment = memberAssignment
    this.assignedPartitions = OffsetManager.indexAssignment(memberAssignment)
    this.topics = keys(memberAssignment)
    this.obligations.claimAssignment(this.assignedPartitions, partial)
    this.resolvedCount = null
    this.generationId = generationId
    this.memberId = memberId

    // Keys first, prune second: another consumer of this group on the same client shares the
    // committed-offsets object and may have removed a topic key since the last round.
    this.committedOffsets()
    for (const topic of this.topics) {
      this.operations.topicCells(topic)
      this.resetPositions[topic] = this.resetPositions[topic] || {}
      this.resolvedOffsets[topic] = this.resolvedOffsets[topic] || {}
      this.resolvedEpochs[topic] = this.resolvedEpochs[topic] || {}
    }

    for (const { topic, partitions } of revoked) {
      for (const partition of partitions) {
        this.clearOffsets({ topic, partition })
        this.retireResetRefusals(topic, partition)
        this.operations.touch(topic, partition)
        this.leftPositions.get(topic)?.positions.delete(partition)
      }
    }

    for (const table of [this.resetPositions, this.resolvedOffsets, this.resolvedEpochs]) {
      for (const topic of keys(table)) {
        if (!this.assignedPartitions.has(topic)) delete table[topic]
      }
    }
    for (const topic of this.leftPositions.keys()) {
      if (!this.assignedPartitions.has(topic)) this.leftPositions.delete(topic)
    }
    this.obligations.retireUnowned()
  }

  /**
   * Points this manager at the membership it should send under, without touching the assignment,
   * the resolved offsets or the committed cache.
   *
   * `updateAssignment` is the wrong tool for this: it prunes offsets and rebuilds the topic index.
   * A commit issued between two rebalances - the pre-release commit, above all - only needs the
   * generation and the member id to be current, because a request built from a
   * stale generation draws ILLEGAL_GENERATION under the classic protocol and STALE_MEMBER_EPOCH
   * under the consumer one.
   *
   * Under the consumer protocol `generationId` IS the member epoch: `ConsumerGroup.generationId`
   * aliases it, so the same field carries `GenerationIdOrMemberEpoch` on the wire. That epoch is
   * read from `membership()` (see `generationId`), so the value written here is what the default
   * accessor reports.
   *
   * @param {object} membership
   * @param {number} membership.generationId
   * @param {string} membership.memberId
   * @returns {void}
   */
  useMembership({ generationId, memberId }) {
    this.generationId = generationId
    this.memberId = memberId
  }

  /**
   * The generation, or under the consumer protocol the member epoch, a new request is built with.
   *
   * Under the consumer protocol it is read from `membership()` on every call: a heartbeat can move
   * the member to a new epoch without changing its assignment, so no `updateAssignment` follows,
   * and the coordinator rejects any other epoch with STALE_MEMBER_EPOCH. A request keeps the
   * epoch it was built with. Under the classic protocol it is the snapshot taken at construction,
   * `updateAssignment` and `useMembership`.
   * @type {number}
   */
  get generationId() {
    return this.membershipProtocol === 'consumer'
      ? this.membership().generationId
      : this.snapshotGenerationId
  }

  set generationId(value) {
    this.snapshotGenerationId = value
  }

  /**
   * Re-reads the membership this manager sends under from the injected accessor.
   * @private
   * @returns {void}
   */
  refreshMembership() {
    const { generationId, memberId } = this.membership()
    this.useMembership({ generationId, memberId })
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {number} the leader epoch of the last record consumed on this partition, -1 when unknown
   */
  lastConsumedEpoch(topic, partition) {
    const epoch = this.resolvedEpochs[topic] && this.resolvedEpochs[topic][partition]
    return typeof epoch === 'number' ? epoch : -1
  }

  /**
   * The sum, over every resolved partition of the assignment, of how far it resolved beyond its
   * held committed offset: what `autoCommitThreshold` is compared with after every message.
   *
   * The sum is kept between calls, so the per-message check is O(1) instead of a walk of the whole
   * assignment. `resolveOffset` adds its own change to it. Anything else that changes a resolved
   * offset, the held baselines or the assignment drops it, and the next call walks again: every
   * write to the group's shared cache (it advances the cache's revision, `committedRevision`), and
   * this manager's own `nextOffset` seeding, `resetOffset`, `resetOffsetsForTopic`,
   * `forgetResolved`, `installSeekPosition`, `holdResetPosition`, `updateAssignment`,
   * `clearAllOffsets` and an automatic commit. Its size is one number and one `Long`.
   * @returns {Long}
   */
  countResolvedOffsets() {
    const stamp = this.committedRevision()
    if (this.resolvedCount?.stamp !== stamp || stamp === null) {
      let sum = Long.fromValue(0)
      for (const topic of this.topics) {
        for (const partition of keys(this.resolvedOffsets[topic])) {
          sum = sum.add(
            resolvedProgress(
              this.resolvedOffsets[topic][partition],
              this.heldOffsetAt(topic, partition)
            )
          )
        }
      }
      this.resolvedCount = { stamp, sum }
    }
    return this.resolvedCount.sum
  }

  /**
   * The revision counter of the group's shared committed cache, which every write to it advances.
   * @private
   * @returns {number|null} null once the counter stopped advancing, so no kept sum is trusted
   */
  committedRevision() {
    const seq = CommittedOffsetRevisions.peek(this.committedOffsets())?.seq ?? 0
    return seq < Number.MAX_SAFE_INTEGER ? seq : null
  }

  /**
   * Commits the topic's default offset for one partition, then forgets what this member holds for
   * it, so the next resolution reads the committed offset back. The forgetting is skipped when a
   * newer operation or a barrier (a revoke, a recreation) reached the partition while the commit
   * was in flight. A `by_duration` topic is reset by `resetByDuration` instead: its timestamp is
   * resolved to an actual offset, which is committed only with auto-commit enabled.
   * @param {import("../../../types").TopicPartition} topicPartition
   * @param {{guard: () => Error|null, fence: import('../../producer/generation')}} [preparation]
   *   the caller's immutable preparation identity; see `seek`
   * @returns {Promise<void>}
   */
  async setDefaultOffset({ topic, partition }, preparation) {
    if (this.topicConfigurations[topic].resetPolicy?.kind === 'by_duration') {
      return this.resetByDuration({ topic, partition }, preparation)
    }
    const defaultOffset = this.cluster.defaultOffset(this.topicConfigurations[topic])
    await this.commitAndClear({ topic, partition, offset: defaultOffset }, preparation)
  }

  /**
   * Resolves a duration reset under the mutation intent captured before lookup.
   * Local resets fence older work; only a confirmed concrete commit discharges debt. The ticket is
   * owned by this manager, so its own later seek without a commit supersedes it.
   * @private
   * @param {{topic:string,partition:number}} topicPartition current assigned cell
   * @param {{guard: () => Error|null, fence: import('../../producer/generation')}} [preparation]
   *   the caller's round identity: refused before the ticket begins, part of every currentness
   *   check, and handed to both lookups and the commit; absent, behaves as without a round
   * @returns {Promise<boolean>} false when superseded, including a commit refused at its write
   *   because the reset stopped being current (a seek overtook it); otherwise the actual position
   *   installed
   * @throws {Error} lookup or identity-valid commit failure, the preparation's refusal, or
   *   `JoinWindowDeferral` with the commit unwritten while a join window is open
   */
  async resetByDuration({ topic, partition }, preparation) {
    this.refuse(preparation)
    const ticket = this.operations.begin([{ topic, partition }], { mutation: true, owner: this })
    const requestedId = this.cluster.topicId(topic)
    const token = this.ownership?.token()
    const release = this.ownership?.retain(token)
    const current = () => {
      const known = this.cluster.topicId(topic)
      return (
        this.owns(topic, partition) &&
        !this.isStopping() &&
        !preparation?.guard() &&
        !this.ownership?.refusal(token) &&
        !this.operations.isSuperseded(ticket, topic, partition) &&
        !(requestedId !== undefined && known !== undefined && requestedId !== known)
      )
    }
    const guard = () =>
      current() ? null : new KafkaJSCommitFailedError('Offset reset was superseded')
    try {
      if (!current()) return false
      const { offsets } = await new ResetResolver(this.cluster).resolve(
        [{ topic, partitions: [{ partition, offset: '-1' }] }],
        this.topicConfigurations,
        current,
        () => null,
        undefined,
        preparation
      )
      if (!current()) return false
      const actualOffset = offsets[0]?.partitions[0]?.offset
      if (!/^[0-9]+$/.test(actualOffset || ''))
        throw new KafkaJSError('Reset returned no actual offset')
      if (this.autoCommit) {
        const payload = {
          groupId: this.groupId,
          memberId: this.memberId,
          groupGenerationId: this.generationId,
          groupInstanceId: this.groupInstanceId,
          topics: [{ topic, partitions: [{ partition, offset: actualOffset }] }],
        }
        try {
          await this.sendOffsetCommit(payload, {
            guard,
            origin: preparation?.origin ?? 'loop',
            ...(preparation && { fence: preparation.fence }),
          })
        } catch (error) {
          if (error instanceof KafkaJSCommitFailedError && !current()) return false
          throw error
        }
        if (!current()) return false
        this.instrumentationEmitter.emit(COMMIT_OFFSETS, payload)
      }
      if (!current()) return false
      this.clearPendingSeek(topic, partition)
      if (this.autoCommit) {
        this.committedOffsets()
        this.operations.publish(ticket, topic, partition, actualOffset)
        delete this.resetPositions[topic]?.[partition]
      } else this.holdResetPosition(topic, partition, actualOffset)
      this.resolveOffset({
        topic,
        partition,
        offset: Long.fromValue(actualOffset).subtract(1).toString(),
        leaderEpoch: -1,
      })
      const confirmed =
        this.autoCommit && requestedId !== undefined && requestedId === this.cluster.topicId(topic)
      if (confirmed) this.operations.apply(ticket, topic, partition)
      else this.operations.fence(ticket, topic, partition)
      return true
    } finally {
      release?.()
      this.operations.end(ticket)
    }
  }

  /**
   * Refuses work for a caller whose identity was retired or replaced.
   * @private
   * @param {{guard: () => Error|null}} [preparation] absent for an unguarded caller
   * @returns {void}
   * @throws {Error} what the caller's guard returned
   */
  refuse(preparation) {
    const refusal = preparation?.guard()
    if (refusal) throw refusal
  }

  /**
   * Seeks an assigned partition. A concrete offset retains the existing auto-commit behavior.
   * A -2 or -1 sentinel is a local intent for the next ListOffsets resolution, independent of
   * subscription defaults and auto-commit; it is never sent as a committed offset. An unassigned
   * partition is a no-op. Pending intent ends on concrete publication, cancellation or stop.
   *
   * A seek is a mutation of the offset ledger: it is applied unless a seek or commit that began
   * after it was applied first, or a barrier reached the partition while its commit was in
   * flight. A concrete seek without auto-commit changes only the local position and fences only
   * this manager's own older work, so a commit the broker accepts meanwhile is still cached. A
   * sentinel seek fences older answers at once; publishing its boundary remains local.
   * Recreation debt settles only after a successful concrete commit. Cancellation before
   * publication (stop or rebuild) leaves the reset owed; a failed
   * ListOffsets leaves both the reset and the pending sentinel for the next resolution.
   *
   * @param {import("../../../types").TopicPartitionOffset} topicPartitionOffset
   * @param {{guard: () => Error|null, fence: import('../../producer/generation')}} [preparation]
   *   a fetch round's immutable identity, checked before the commit is written and after it
   *   settles; absent for an unguarded caller, which behaves as before
   * @param {CommitAttempt} [attempt] records what the seek's own commit did on the wire, for the
   *   caller that settles the seek
   * @returns {Promise<boolean>} whether the seek was applied: `false` when the partition is not
   *   currently assigned to this member, when this member had lost its membership before the
   *   seek, when a newer seek refused it before its write, or when a newer operation or barrier
   *   superseded it while its commit was in flight
   * @throws {Error} whatever the offset conversion or the commit raised, a membership loss its
   *   commit learned included, or the preparation's refusal; the ticket ends either way
   */
  async seek({ topic, partition, offset }, preparation, attempt = {}) {
    this.refuse(preparation)
    if (this.ownership?.refusal(this.ownership.token())) return false
    if (!this.memberAssignment[topic] || !this.memberAssignment[topic].includes(partition)) {
      return false
    }

    if (offset === '-2' || offset === '-1') {
      this.holdPendingSeek(topic, partition, Number(offset))
      return true
    }

    if (!this.autoCommit || this.groupId === undefined)
      return this.seekLocally(topic, partition, offset)
    return this.commitSeek({ topic, partition, offset }, preparation, attempt)
  }

  /**
   * Drops a partition's position for a reset that the next offset resolution resolves by the
   * topic's reset policy (earliest, latest, or a duration with its latest fallback), ignoring the
   * coordinator's committed offset, as a pending `'-1'`/`'-2'` seek does. Commits nothing and
   * fences this manager's older work on the cell at once. Used by position validation when the
   * divergence point is unknown; the caller has checked that it owns the partition.
   * @param {string} topic
   * @param {number} partition
   * @returns {void}
   */
  resetLocally(topic, partition) {
    this.holdPendingSeek(topic, partition, null)
  }

  /**
   * Replaces a cell's position with a pending reset intent under a mutation ticket that stays open
   * until the intent is resolved, cancelled or replaced: the committed offset, position and epoch
   * are forgotten, older work on the cell is fenced, and its held reset refusal ends.
   * @private
   * @param {string} topic
   * @param {number} partition
   * @param {number|null} timestamp `-2` (earliest), `-1` (latest), or `null` for the topic's policy
   * @returns {void}
   */
  holdPendingSeek(topic, partition, timestamp) {
    const ticket = this.operations.begin([{ topic, partition }], { mutation: true })
    this.clearOffsets({ topic, partition })
    this.operations.fence(ticket, topic, partition)
    let partitions = this.pendingSeeks.get(topic)
    if (!partitions) {
      partitions = new Map()
      this.pendingSeeks.set(topic, partitions)
    }
    partitions.set(partition, { timestamp, ticket })
    this.retireResetRefusals(topic, partition)
  }

  /**
   * Applies a concrete offset without a commit: the position and its private fallback, with the
   * given epoch; the pending sentinel and reset refusal of the cell end. It writes nothing shared,
   * so it fences only this manager's own older work on the cell (an owner barrier: its resolutions
   * and duration resets), never another participant's or a commit, whose accepted value still
   * reaches the committed cache.
   * @param {string} topic
   * @param {number} partition
   * @param {string} offset
   * @param {number} [epoch=-1] the tracked epoch of the new position: -1 for a seek, the epoch the
   *   leader answered for a position validation rewind
   * @returns {true}
   */
  seekLocally(topic, partition, offset, epoch = -1) {
    this.clearPendingSeek(topic, partition)
    this.installSeekPosition(topic, partition, offset, { local: true, epoch })
    this.operations.touchOwned(this, topic, partition)
    this.retireResetRefusals(topic, partition)
    return true
  }

  /**
   * A seek's one OffsetCommit, under a mutation ticket. The broker's acceptance of its cell (read
   * from the decoded reply, so a caller refused after the reply still sees it) is published in the
   * same step, before the attempt's reservation is released: `publishSeek` here, then the
   * caller's `settle`. A failure changes nothing: the error reaches the caller and the cached
   * committed offset, position, pending sentinel and halt stay as they were. A reply that resolves
   * without accepting the cell (a v10 answer for a topic id it does not know) is a failure too.
   * A refusal by the attempt's own check (a newer seek owns the partition) ends it with `false`,
   * and so does an accepted seek that had no effect here (`publishSeek`). Without the attempt's
   * `mayTakeEffect`, any barrier that reached the cell since it began leaves no effect either.
   * @private
   * @param {import("../../../types").TopicPartitionOffset} topicPartitionOffset
   * @param {{guard: () => Error|null, fence: object}} [preparation] the caller's identity,
   *   conjoined with this manager's own ownership guard; its refusal is thrown
   * @param {CommitAttempt} attempt filled with what the commit did on the wire
   * @returns {Promise<boolean>} whether the broker accepted the seek and it was published here
   * @throws {Error} whatever the commit raised, `KafkaJSNonRetriableError` for a reply that did
   *   not accept the cell, or `JoinWindowDeferral` unwritten while a join window is open
   */
  async commitSeek({ topic, partition, offset }, preparation, attempt) {
    const { groupId, generationId, memberId, groupInstanceId } = this
    const token = this.ownership?.token()
    const guard =
      this.ownership || preparation
        ? () => preparation?.guard() || this.ownership?.refusal(token) || null
        : null
    this.refuse(preparation)
    const ticket = this.operations.begin([{ topic, partition }], { mutation: true })
    const requestedId = this.cluster.topicId(topic)
    const release = this.ownership?.retain(token)
    let published = false

    try {
      await this.sendOffsetCommit(
        {
          groupId,
          memberId,
          groupGenerationId: generationId,
          groupInstanceId,
          topics: [{ topic, partitions: [{ partition, offset }] }],
        },
        {
          guard,
          attempt,
          origin: preparation?.origin ?? 'loop',
          ...(preparation && { fence: preparation.fence }),
          onAccepted: (cells) => {
            if (!cells.some((cell) => cell.topic === topic)) return
            attempt.accepted = true
            const current = attempt.mayTakeEffect
              ? attempt.mayTakeEffect()
              : !this.operations.isSuperseded(ticket, topic, partition)
            if (current) published = this.publishSeek(ticket, topic, partition, offset, requestedId)
            attempt.settle?.()
          },
        }
      )
      if (!attempt.accepted) {
        throw new KafkaJSNonRetriableError(
          `The coordinator did not accept the seek of ${topic}[${partition}] to ${offset}`
        )
      }
      return published
    } catch (error) {
      if (error === attempt.superseded) return false
      throw error
    } finally {
      release?.()
      this.operations.end(ticket)
    }
  }

  /**
   * Publishes a seek the broker accepted, in the step that saw the acceptance, while its ticket is
   * open. It crosses an ordinary eviction of the cell (a sibling's revoke or rebuild); a hard
   * barrier (topic reset or recreation) after it began leaves no effect. A mutation that began
   * after it and was already applied owns the cell: a later seek (or a local one) set its own
   * position, which the seek leaves alone, while a later deliberate commit's value becomes the
   * position in the seek's place, and is put back in the cache when an eviction removed it
   * since. Otherwise the seek's offset becomes the cell's
   * committed offset and this manager's position with an unknown epoch, and its private fallback
   * (`installSeekPosition`); a pending sentinel and the cell's reset refusal end, and a concrete
   * offset sent for the topic's current incarnation settles its recreation reset. Either way the
   * seek fences reads and lower-intent mutations that began before it.
   * @private
   * @param {object} ticket the seek's mutation ticket
   * @param {string} topic
   * @param {number} partition
   * @param {string} offset the sought offset
   * @param {string|undefined} requestedId the topic's id when the seek was sent
   * @returns {boolean} whether the seek became the cell's value and position
   */
  publishSeek(ticket, topic, partition, offset, requestedId) {
    if (this.operations.isHardBarred(ticket, topic, partition)) return false
    const cache = this.committedOffsets()
    if (this.operations.isOutranked(ticket, topic, partition)) {
      const durable = this.operations.durable(topic, partition)
      this.operations.fence(ticket, topic, partition)
      if (durable === null || durable.intent < ticket.intent) return false
      if (cache[topic]?.[partition] == null) {
        this.operations.publish(ticket, topic, partition, durable.offset)
      }
      this.clearPendingSeek(topic, partition)
      this.installSeekPosition(topic, partition, String(durable.offset))
      this.retireResetRefusals(topic, partition)
      return false
    }
    this.clearPendingSeek(topic, partition)
    this.operations.publish(ticket, topic, partition, offset)
    if (this.isConfirmedIncarnation(topic, requestedId)) {
      this.operations.apply(ticket, topic, partition)
    } else this.operations.fence(ticket, topic, partition)
    this.installSeekPosition(topic, partition, offset)
    this.retireResetRefusals(topic, partition)
    return true
  }

  /**
   * Makes a sought offset this manager's position, with the given epoch (unknown by default), and
   * its private fallback baseline: `heldOffsetAt` reads it while the shared cell holds no valid
   * commit, so an eviction alone neither loses the position nor makes it look uncommitted.
   * Replaced or dropped by this manager's own later commit, read fill, reset, seek or retirement.
   * A local seek's fallback (`local`) is no commit: a default commit still sends its position.
   * @private
   * @param {string} topic
   * @param {number} partition
   * @param {string} offset the sought offset
   * @param {{local?: boolean, epoch?: number}} [options] whether the seek was applied without a
   *   commit, and the position's tracked epoch: -1 for a seek, which names a position rather than
   *   a consumed record; a position validation rewind keeps the epoch the leader answered
   * @returns {void}
   */
  installSeekPosition(topic, partition, offset, { local = false, epoch = -1 } = {}) {
    this.resolveOffset({
      topic,
      partition,
      offset: Long.fromValue(offset).subtract(1).toString(),
      leaderEpoch: epoch,
    })
    const positions = this.resetPositions[topic]
    if (positions && this.owns(topic, partition)) {
      positions[partition] = local ? { offset, seek: true, local } : { offset, seek: true }
      this.resolvedCount = null
    }
  }

  /**
   * One OffsetCommit for a single partition followed by the clear of its cached offset, position
   * and epoch, under a mutation ticket: the inline reset's commit. The clear is a post-await write,
   * so it is applied only while the ticket is still current. The offset is always the topic's
   * default sentinel (`Cluster#defaultOffset`), so the clear fences the partition and never settles
   * a recreation reset.
   *
   * A commit failure ends it with `false`; one that was written and did not clear forgets the
   * cached offset, so the position is read back.
   * @private
   * @param {import("../../../types").TopicPartitionOffset} topicPartitionOffset
   * @param {{guard: () => Error|null}} [preparation] the caller's identity, conjoined with this
   *   manager's own ownership guard; its refusal is thrown, not reported as `false`
   * @returns {Promise<boolean>} whether the clear was applied
   * @throws {Error} whatever the commit raised, or `JoinWindowDeferral` unwritten while a join
   *   window is open
   */
  async commitAndClear({ topic, partition, offset }, preparation) {
    let written = false
    const { groupId, generationId, memberId, groupInstanceId } = this
    const token = this.ownership?.token()
    const guard =
      this.ownership || preparation
        ? () => preparation?.guard() || this.ownership?.refusal(token) || null
        : null
    this.refuse(preparation)
    const ticket = this.operations.begin([{ topic, partition }], { mutation: true })
    const release = this.ownership?.retain(token)
    let cleared = false

    try {
      if (groupId !== undefined) {
        await this.sendOffsetCommit(
          {
            groupId,
            memberId,
            groupGenerationId: generationId,
            groupInstanceId,
            topics: [{ topic, partitions: [{ partition, offset }] }],
          },
          {
            guard,
            origin: preparation?.origin ?? 'loop',
            onWrite: () => {
              written = true
            },
            ...(preparation && { fence: preparation.fence }),
          }
        )
      }

      if (guard?.() || this.operations.isSuperseded(ticket, topic, partition)) return false

      this.clearOffsets({ topic, partition })
      cleared = true
      this.operations.fence(ticket, topic, partition)
      return true
    } catch (error) {
      if (error instanceof KafkaJSCommitFailedError) return false
      throw error
    } finally {
      if (written && !cleared && !this.operations.isSuperseded(ticket, topic, partition)) {
        this.forgetCommitted(topic, partition)
      }
      release?.()
      this.operations.end(ticket)
    }
  }

  /**
   * Forgets a partition's resolved position and tracked epoch: whatever resolved before this call
   * belongs to a position that is being replaced. Anything resolved afterwards is new.
   * @param {string} topic
   * @param {number|string} partition
   * @returns {void}
   */
  forgetResolved(topic, partition) {
    if (this.resolvedOffsets[topic]) delete this.resolvedOffsets[topic][partition]
    if (this.resolvedEpochs[topic]) delete this.resolvedEpochs[topic][partition]
    this.resolvedCount = null
  }

  /**
   * Forgets the committed offset this manager's group cache holds for a cell, so the next
   * resolution reads it from the coordinator. Advances the cell's revision, as every clear does.
   * @private
   * @param {string} topic
   * @param {number|string} partition
   * @returns {void}
   */
  forgetCommitted(topic, partition) {
    this.committedOffsets()
    this.operations.forget(topic, partition)
  }

  /**
   * Auto-commits the resolved offsets when the interval has elapsed or the offsets resolved beyond
   * the committed ones add up to the threshold, and does nothing otherwise. Either trigger is
   * optional (a null or undefined interval or threshold never fires) and one is enough.
   *
   * The commit is automatic (`auto: true`): a lost ownership and a stale member epoch are logged
   * and skipped, not thrown. `lastCommit` restarts the interval when the commit succeeded, when
   * there was nothing to commit and when a stale member epoch was skipped, but not when an
   * ownership refusal was.
   * @param {{partitions?: import('../groupProtocol/interface').TopicPartitions[]|null,
   *   guard?: () => Error|null}} [options] forwarded to `commitOffsets`: the topic-partitions to
   *   narrow the selection to, and the caller's identity guard
   * @returns {Promise<void>} settles once the commit did; at once when neither trigger fired
   * @throws {Error} what an automatic commit still raises: a broker error that is neither an
   *   ownership refusal nor a stale member epoch
   */
  async commitOffsetsIfNecessary(options) {
    if (this.commitDue()) {
      this.resolvedCount = null
      return this.commitOffsets({}, { ...options, auto: true })
    }
  }

  /**
   * Whether `commitOffsetsIfNecessary` would commit now: the interval has elapsed or the resolved
   * offsets reach the threshold.
   * @returns {boolean}
   */
  commitDue() {
    const timeoutReached =
      this.autoCommitInterval != null &&
      performance.now() >= this.lastCommit + this.autoCommitInterval

    return (
      timeoutReached ||
      (this.autoCommitThreshold != null &&
        this.countResolvedOffsets().gte(Long.fromValue(this.autoCommitThreshold)))
    )
  }

  /**
   * Return all locally resolved offsets which are not marked as committed, by topic-partition.
   * @returns {import('../../../types').OffsetsByTopicPartition}
   */
  uncommittedOffsets() {
    const offsets = (topic) => keys(this.resolvedOffsets[topic])
    const emptyPartitions = ({ partitions }) => partitions.length > 0
    const toPartitions = (topic) => (partition) => ({
      partition,
      offset: this.resolvedOffsets[topic][partition],
      leaderEpoch: this.lastConsumedEpoch(topic, partition),
    })
    const changedOffsets =
      (topic) =>
      ({ partition, offset }) => {
        const committed = this.committedBaselineAt(topic, partition)
        return (
          offset != null &&
          offset !== committed &&
          (committed == null || String(offset) !== String(committed)) &&
          Long.fromValue(offset).greaterThanOrEqual(0)
        )
      }

    // Select and format updated partitions
    const topicsWithPartitionsToCommit = this.topics
      .map((topic) => ({
        topic,
        partitions: offsets(topic).map(toPartitions(topic)).filter(changedOffsets(topic)),
      }))
      .filter(emptyPartitions)

    return { topics: topicsWithPartitionsToCommit }
  }

  /**
   * `uncommittedOffsets().topics`, optionally narrowed to a set of topic-partitions.
   * @private
   * @param {import('../groupProtocol/interface').TopicPartitions[]|null} partitions
   * @returns {import('../../../types').OffsetsByTopicPartition["topics"]}
   */
  selectUncommitted(partitions) {
    const { topics } = this.uncommittedOffsets()

    if (!partitions) {
      return topics
    }

    const wanted = new Map(partitions.map(({ topic, partitions: ps }) => [topic, new Set(ps)]))

    return topics
      .map(({ topic, partitions: entries }) => ({
        topic,
        partitions: entries.filter(({ partition }) => {
          const selected = wanted.get(topic)
          return selected !== undefined && selected.has(Number(partition))
        }),
      }))
      .filter(({ partitions: entries }) => entries.length > 0)
  }

  /**
   * The refusal of a default selection with a cell that is no longer authorized (`isStaleSince`).
   * The refusal is marked, so the commit that raised it rebuilds its request without those cells
   * (`sendAndRecordCommit`).
   * @private
   * @param {{topic: string, partitions: {partition: number|string}[]}[]} topics the cells to send
   * @param {number} since the seek clock at selection
   * @returns {Error|null}
   */
  seekRefusal(topics, since) {
    if (!this.seeks.changedSince(since)) return null
    const stale = topics.some(({ topic, partitions }) =>
      partitions.some(({ partition }) => this.seeks.isStaleSince(topic, partition, since))
    )
    if (!stale) return null
    const refusal = new KafkaJSCommitFailedError('A seek superseded the selected offsets', {
      reason: 'stale-assignment',
    })
    refusal[SEEK_REFUSAL] = true
    return refusal
  }

  /**
   * The cells of a default selection that are still authorized (`isStaleSince`), at their
   * selected offsets; topics left with no cell are dropped.
   * @private
   * @param {{topic: string, partitions: {partition: number|string}[]}[]} topics
   * @param {number} since the seek clock at selection
   * @returns {{topic: string, partitions: {partition: number|string}[]}[]}
   */
  authorizedCells(topics, since) {
    return topics
      .map(({ topic, partitions }) => ({
        topic,
        partitions: partitions.filter(
          ({ partition }) => !this.seeks.isStaleSince(topic, partition, since)
        ),
      }))
      .filter(({ partitions }) => partitions.length > 0)
  }

  /**
   * Commits `offsets.topics`, defaulting to everything resolved since the last commit, and emits
   * `COMMIT_OFFSETS` with the payload that was sent.
   *
   * When the offsets come from `uncommittedOffsets()` each partition entry carries `leaderEpoch`
   * (-1 when no record backs the offset), so that key is visible on the emitted payload too.
   * Offsets a caller supplies are forwarded untouched and carry whatever they were given.
   *
   * @param {import('../../../types').Offsets} [offsets]
   * @param {object} [options]
   * @param {import('../groupProtocol/interface').TopicPartitions[]|null} [options.partitions=null]
   *   restrict the default (uncommitted) selection to these topic-partitions. Applied HERE rather
   *   than by the caller, so a retry re-reads what is uncommitted now instead of replaying a list
   *   built before the last batch resolved. Ignored when `offsets.topics` is given.
   * @param {() => Error|null} [options.guard] immutable caller identity retained across retries
   * @param {import('../../producer/generation')} [options.fence] the caller's terminal fence: its
   *   close ends the coordinator discovery this commit starts
   * @param {boolean} [options.auto=false] this is the interval/threshold auto-commit rather than a
   *   deliberate one. A stale member epoch is logged and swallowed for it, because the next
   *   interval carries whatever epoch the heartbeats have installed by then; every other caller
   *   sees the error.
   * @param {import('../joinWindow').RequestOrigin} [options.origin] what the join window admits
   *   the commit as: `auto` for an automatic one, `user` otherwise, unless given
   * @param {{ token: number }} [options.claim] the caller's membership identity, which the caller
   *   may move to the ownership a round renews while the commit is in flight; checked as it stands
   *   at each check. The identity current at the call, by default
   * @returns {Promise<void>}
   * @throws {Error} the commit's failure, or `JoinWindowDeferral`, unwritten, when the join window
   *   does not admit it
   */
  async commitOffsets(offsets = {}, options = {}) {
    if (this.groupId === undefined) return
    if (!this.ownership && !options.guard) return this.commitWithOwnership(offsets, options)
    const token = this.ownership?.token()
    const release = this.ownership?.retain(token)
    const owner = options.claim ?? { token }
    const callerGuard = options.guard || null
    const guard = () => this.ownership?.refusal(owner.token) || callerGuard?.() || null
    try {
      return await this.commitWithOwnership(offsets, { ...options, guard, callerGuard, token })
    } finally {
      release?.()
    }
  }

  /**
   * Completes a commit while its outer operation retains the original membership identity.
   *
   * A default selection (no `offsets.topics`) is made once, without the cells a seek gates, and
   * stamped with the seek clock; what is sent is always a subset of it at the selected offsets
   * (`sendAndRecordCommit`). A broker
   * error reaches the caller unchanged.
   * @private
   * @param {object} offsets the selected offsets
   * @param {{partitions?: object[], auto?: boolean, guard: Function, fence?: object,
   *   token?: number, claim?: { token: number }, origin?: import('../joinWindow').RequestOrigin}}
   *   options the immutable guard and the caller's optional terminal fence, retained through
   *   recovery so a replaced caller publishes no coordinator to either the manager or membership;
   *   the membership identity the commit began under, and the one it is checked under (`claim`,
   *   `commitOffsets`); what the join window admits the commit as (`auto` or `user` by default)
   * @returns {Promise<void>} automatic refusals resolve without publishing
   * @throws {Error} explicit refusals or the original broker error
   */
  async commitWithOwnership(
    offsets,
    {
      partitions = null,
      auto = false,
      guard,
      callerGuard,
      fence,
      token,
      claim,
      origin = auto ? 'auto' : 'user',
    } = {}
  ) {
    const refusal = this.ownership?.refusal(this.ownership.token()) || guard?.()
    if (refusal) {
      if (auto) {
        this.logger.debug('Skipping a commit without membership ownership')
        return
      }
      throw refusal
    }
    const { groupId, generationId, memberId, groupInstanceId } = this
    const selected = offsets.topics === undefined
    const since = selected ? this.seeks?.clock() : undefined
    let topics = selected ? this.selectUncommitted(partitions) : offsets.topics
    if (selected && this.seeks?.changedSince(since)) topics = this.authorizedCells(topics, since)

    if (topics.length === 0) {
      this.lastCommit = performance.now()
      return
    }

    const payload = {
      groupId,
      memberId,
      groupGenerationId: generationId,
      groupInstanceId,
      topics,
    }

    try {
      await this.sendAndRecordCommit(payload, topics, {
        guard,
        callerGuard,
        fence,
        since,
        token,
        claim,
        origin,
      })
      const refusal = guard?.()
      if (refusal) throw refusal
      this.lastCommit = performance.now()
    } catch (e) {
      // The join window refused it unsent and owes one flush for it.
      if (e instanceof JoinWindowDeferral && origin === 'auto') return
      if (e instanceof KafkaJSCommitFailedError) {
        if (auto) {
          this.logger.debug('Skipping a commit without membership ownership')
          return
        }
        throw e
      }
      // A remainder rebuilt before its write was sent under a newer epoch (`sendAndRecordCommit`).
      const sentEpoch = sentGeneration(e) ?? generationId
      // The coordinator has changed due to a restart or broker reassignment; refresh the
      // metadata *and* re-discover the coordinator so the next attempt targets the right broker.
      // Best-effort: if the coordinator lookup's retrier exhausts, it rejects with a
      // non-retriable KafkaJSNumberOfRetriesExceeded, which must not replace the retriable `e`
      // the caller is waiting for -- the next retry of `e` will attempt discovery again anyway.
      if (isStaleCoordinator(e)) {
        try {
          await this.cluster.refreshMetadata(...(fence ? [{ fence }] : []))
          this.refuse(guard && { guard })
          fence?.check()
          if (this.coordinatorLookup) {
            await this.coordinatorLookup.resolve({ fence, guard })
            this.refuse(guard && { guard })
            fence?.check()
          }
        } catch (_) {
          // best-effort recovery, see above -- fall through to rethrow the original `e`
        }
      }

      if (e.type === STALE_MEMBER_EPOCH) {
        stampGeneration(e, sentEpoch)

        if (auto) {
          // Java does not even back this off: the epoch is not retriable, and the next interval
          // commit is built from whatever epoch the heartbeats have installed by then.
          // @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CommitRequestManager.java
          this.logger.error('Auto-commit rejected with a stale member epoch; skipping this one', {
            groupId,
            memberId,
            memberEpoch: sentEpoch,
          })

          this.lastCommit = performance.now()
          return
        }

        throw stampGeneration(
          stampOffsetCommit(
            new KafkaJSError(
              {
                message: `OffsetCommit failed with stale member epoch. ${e.message}`,
                type: e.type,
                code: e.code,
                helpUrl: e.helpUrl,
              },
              { retriable: false, cause: e }
            )
          ),
          sentEpoch
        )
      }

      // A commit issued before a rebalance and answered after it is answered about the generation
      // it was sent under, not the one this member holds by then.
      throw stampGeneration(e, sentEpoch)
    }
  }

  /**
   * Sends one OffsetCommit and records what the coordinator accepted in the committed cache, cell
   * by cell, under a mutation ticket. A cell that a newer commit or seek, or a barrier, reached
   * while the request was in flight keeps its newer value, whichever answer arrived first. The
   * cache write never moves a resolved position. What the broker accepted is recorded also when
   * another cell of the reply carried an error, or when the only refusal of the caller is that its
   * batch was superseded (`handlerContext.isStaleBatch`), so the cache does not stay behind the
   * broker; the caller still gets its refusal or error. A caller whose membership was lost or whose
   * run or operation ended records nothing. Emits
   * `COMMIT_OFFSETS` with a copy of the payload sent, down to each cell, once the request
   * succeeds, unless the caller refuses and its token may no longer report
   * (`GroupOwnership#publishes`: the run ended for good, or the token's assignment was withheld,
   * also when a loss followed); a loss alone still reports the commit. It records after the emit,
   * so a listener that replaces or edits the reported cells changes nothing recorded. The copy is
   * made only when something listens: one object per topic, per cell and per `Long` offset.
   *
   * A default selection (`since`) is sent once, under this one ticket, with only its cells that
   * are still authorized at the write: a cell sought or acquired again since the selection is
   * removed and the request rebuilt from the rest, under the consumer protocol with the member
   * epoch current then. Only a request refused before its write is rebuilt. Every rebuild removes
   * at least one cell, so it ends by itself; with no cell left nothing is sent and the commit
   * completes.
   * @private
   * @param {object} payload the `Broker#offsetCommit` payload
   * @param {{topic: string, partitions: {partition: number|string, offset: string}[]}[]} topics
   * @param {{guard?: Function, fence?: object, since?: number, token?: number,
   *   claim?: { token: number }}} [options] the guard is checked again before local publication;
   *   the fence binds the coordinator discovery; `since` is the seek clock of a default selection;
   *   `token` is the membership identity the commit began under and retains, whose history
   *   decides whether the commit is reported; `claim`, the one it is sent under (`sendOffsetCommit`)
   * @returns {Promise<void>}
   * @throws {Error} whatever the commit raised; nothing is recorded then
   */
  async sendAndRecordCommit(payload, topics, options) {
    const ticket = this.operations.begin(this.coveredCells(topics), { mutation: true })
    const requestedIds = new Map(topics.map(({ topic }) => [topic, this.cluster.topicId(topic)]))
    let sent = payload
    let accepted = null
    const sending = {
      ...options,
      onAccepted: (cells) => {
        accepted = cells
      },
    }

    try {
      for (;;) {
        try {
          await this.sendOffsetCommit(sent, sending)
          break
        } catch (error) {
          if (accepted !== null || error?.[SEEK_REFUSAL] !== true) throw error
          const cells = this.authorizedCells(sent.topics, options.since)
          if (cells.length === 0) return
          sent = { ...payload, topics: cells }
          // Nothing was written, so the remainder is a new request: it takes the epoch current now.
          if (this.membershipProtocol === 'consumer') sent.groupGenerationId = this.generationId
        }
      }
      // A run ended for good, or an assignment withheld (even if a loss followed), while the answer
      // was on its way reports no commit.
      const ended =
        this.ownership && !this.ownership.publishes(options?.token) && options?.guard?.()
      if (ended) throw ended
      if (this.instrumentationEmitter.hasListeners(COMMIT_OFFSETS)) {
        this.instrumentationEmitter.emit(COMMIT_OFFSETS, {
          ...sent,
          topics: copyCells(sent.topics),
        })
      }
    } finally {
      try {
        const refusal = accepted !== null && options?.guard?.()
        if (accepted !== null && (!refusal || isStaleBatch(refusal))) {
          this.recordCommitted(ticket, accepted, requestedIds)
        }
      } finally {
        this.operations.end(ticket)
      }
    }
    const refusal = options?.guard?.()
    if (refusal) throw refusal
  }

  /**
   * Writes the accepted offsets of a commit into the committed cache and applies the ticket to
   * each written cell, which settles the cell's reset obligation for every consumer of the group
   * when the topic is provably the incarnation the commit was sent for. Otherwise the cell is
   * only fenced and the debt stays owed. The ledger alone decides which cells are written: a cell
   * a newer mutation or a barrier reached since the ticket began keeps its value.
   * @private
   * @param {object} ticket
   * @param {{topic: string, partitions: {partition: number|string, offset: string}[]}[]} topics
   * @param {Map<string, string|undefined>} [requestedIds] each topic's id when the commit was sent;
   *   absent, nothing proves the incarnation
   * @returns {void}
   */
  recordCommitted(ticket, topics, requestedIds = new Map()) {
    this.committedOffsets()

    for (const { topic, partitions } of topics) {
      const written = []

      for (const { partition, offset } of partitions) {
        if (this.operations.isSuperseded(ticket, topic, partition)) continue
        this.operations.publish(ticket, topic, partition, offset)
        written.push(partition)
      }

      if (written.length > 0) {
        for (const partition of written) {
          delete this.resetPositions[topic]?.[partition]
        }
        const confirmed = this.isConfirmedIncarnation(topic, requestedIds.get(topic))
        written.forEach((partition) =>
          confirmed
            ? this.operations.apply(ticket, topic, partition)
            : this.operations.fence(ticket, topic, partition)
        )
      }
    }
  }

  /**
   * Whether a write sent under `requestedId` provably belongs to the topic incarnation known now.
   * An id unknown when the write began, or unknown or different now, proves nothing.
   * @private
   * @param {string} topic
   * @param {string|undefined} requestedId the topic's id when the write was sent
   * @returns {boolean}
   */
  isConfirmedIncarnation(topic, requestedId) {
    return requestedId !== undefined && requestedId === this.cluster.topicId(topic)
  }

  /**
   * @private
   * @param {{topic: string, partitions: {partition: number|string}[]}[]} topics
   * @returns {{topic: string, partition: number|string}[]} the ledger cells these entries cover
   */
  coveredCells(topics) {
    return topics.flatMap(({ topic, partitions }) =>
      partitions.map(({ partition }) => ({ topic, partition }))
    )
  }

  /**
   * Resolves the partitions of the assignment that hold no valid offset: the group's committed
   * offset, else the topic's own `fromBeginning` choice through ListOffsets. A partition a seek
   * gates (queued or in flight) is left alone: the seek decides its position. A current explicit
   * sentinel seek overrides the committed answer and supplies a per-partition timestamp.
   *
   * A resolution is a read of the offset ledger: it takes a ticket over the cells it resolves and
   * fills them in one synchronous final step after both awaits. It never supersedes anything. Its
   * ticket is owned by this manager, so cancelling this manager's sentinel seeks can fence it
   * without fencing any other participant's. An answer is written only for a cell that no seek,
   * commit or barrier (a revoke, a reset, a recreation) reached since the ticket began and that
   * is still unresolved, so a newer operation's value is never overwritten and a resolver never
   * replaces a sibling's commit. A position the reset policy, a sentinel seek or the none policy's
   * local position supplies stays private to this manager. The leader epochs the coordinator committed are seeded in the same
   * step, under the same check.
   *
   * A topic recreated while this member is subscribed owes a reset on the partitions the member
   * held at that moment and still holds (see `ResetObligations`); any other partition of it starts
   * from the group's committed offset. The reset is applied here, after the OffsetFetch answer, to
   * the owed partitions: their offset becomes the invalid sentinel, so they resolve through ListOffsets per
   * the topic's `fromBeginning`. Reading an obligation does not consume it: a partition settles
   * only when a concrete new-incarnation commit is confirmed, so local publication, local seek
   * and a failed ListOffsets leave the reset owed.
   *
   * A partition without a leader is left alone until it has one: ListOffsets has no broker to ask,
   * and its failure would keep the other partitions without a position.
   *
   * A cell whose answer was dropped keeps its invalid offset and is resolved again, at once by the
   * caller (`ConsumerGroup#seekOffsets`) and at the latest by the next fetch round.
   *
   * While a join window is open the coordinator refuses the OffsetFetch unsent
   * (`JoinWindowDeferral`) and nothing is resolved, whatever cleared the cell, so none waits behind
   * the round. An unresolved cell is left out of Fetch meanwhile, and the window's end wakes the
   * fetchers that resolve it. A rebalance callback's read (origin `round`) is let through: it runs
   * after the round's SyncGroup.
   *
   * Unresolved cells go through `ResetResolver`, which applies each topic's reset policy. A cell
   * the none policy refuses gets no position and no ListOffsets request: its refusal, carrying the
   * identity captured before the first await, is held for `takeResetRefusals` and the cell is
   * skipped until a seek, a revoke, a recreation or this manager's retirement ends it. A refusal
   * is handled, not a dropped answer.
   *
   * @param {{guard: () => Error|null, fence: import('../../producer/generation')}} [preparation]
   *   a fetch round's immutable identity: checked after each await and before each request, reset
   *   marking and publication, so a refused round leaves no trace; absent, nothing changes
   * @returns {Promise<boolean>} `false` when an answer was dropped because the cell was superseded
   *                              or the topic was recreated while a request was in flight, `true`
   *                              otherwise (a cell a sibling had already resolved is not a drop,
   *                              nor is one a join window defers)
   * @throws {Error} the preparation's refusal; the ticket ends either way
   */
  async resolveOffsets(preparation) {
    this.refuse(preparation)
    const withoutLeader = new Map(
      preparation?.leaderless
        ? this.topics.map((topic) => [topic, leaderlessPartitions(this.cluster, topic)])
        : []
    )
    const invalidOffset = (topic) => (partition) => {
      return (
        !withoutLeader.get(topic)?.has(partition) &&
        !this.resetRefusals.get(topic)?.has(partition) &&
        (this.pendingSeekTimestamp(topic, partition) !== undefined ||
          isInvalidOffset(this.heldOffsetAt(topic, partition))) &&
        !this.seeks?.isGated(topic, partition)
      )
    }

    const pendingPartitions = this.topics
      .filter((topic) => this.obligations.current(topic) !== null)
      .map((topic) => ({
        topic,
        partitions: this.memberAssignment[topic]
          .filter(invalidOffset(topic))
          .map((partition) => ({ partition })),
      }))
      .filter((t) => t.partitions.length > 0)

    if (pendingPartitions.length === 0) return true

    const ticket = this.operations.begin(this.coveredCells(pendingPartitions), { owner: this })

    try {
      const requestedIds = new Map(
        pendingPartitions.map(({ topic }) => [topic, this.cluster.topicId(topic)])
      )
      const contexts = this.captureResetContexts(pendingPartitions, preparation)
      let responses
      try {
        ;({ responses } = await this.fetchCommittedOffsets(pendingPartitions, preparation))
      } catch (error) {
        if (error instanceof JoinWindowDeferral) return true
        throw error
      }
      this.refuse(preparation)

      let complete = true
      const consumerOffsets = []
      for (const { topic, partitions } of responses) {
        const current = partitions.filter(
          ({ partition }) => !this.isStale(ticket, topic, partition, requestedIds)
        )
        complete = complete && current.length === partitions.length
        if (current.length > 0) {
          consumerOffsets.push({ topic, partitions: current })
        }
      }

      this.markOwedResets(consumerOffsets)
      this.markPendingSeeks(consumerOffsets)
      const derived = this.derivedCells(consumerOffsets)
      this.adoptLocalPositions(consumerOffsets)
      const epochSeeds = this.collectEpochSeeds(consumerOffsets)

      let offsets = consumerOffsets
      if (
        consumerOffsets.some(({ partitions }) => partitions.some((p) => isInvalidOffset(p.offset)))
      ) {
        const current = (topic, partition) =>
          this.owns(topic, partition) &&
          !preparation?.guard() &&
          !this.isStale(ticket, topic, partition, requestedIds)
        const resolved = await new ResetResolver(this.cluster, {
          logger: this.logger,
          groupId: this.groupId,
        }).resolve(
          consumerOffsets,
          this.topicConfigurations,
          current,
          (topic, partition) => contexts?.get(`${topic}|${partition}`) ?? null,
          (topic, partition) => this.pendingSeekTimestamp(topic, partition) ?? undefined,
          preparation
        )
        this.refuse(preparation)
        offsets = resolved.offsets.map(({ topic, partitions }) => ({
          topic,
          partitions: partitions.map(({ partition, offset }) => ({
            partition,
            offset: isInvalidOffset(offset) ? undefined : offset,
          })),
        }))
        this.holdResetRefusals(resolved.refusals, requestedIds)
        const total = consumerOffsets.reduce((sum, t) => sum + t.partitions.length, 0)
        const handled = offsets.reduce((sum, t) => sum + t.partitions.length, 0)
        complete = complete && handled + resolved.refusals.length === total
      }

      return this.applyResolution(ticket, offsets, epochSeeds, requestedIds, derived) && complete
    } finally {
      this.operations.end(ticket)
    }
  }

  /**
   * The timestamp of a still-current pending reset intent: an explicit sentinel seek, or a local
   * reset by policy (`resetLocally`). A retained mutation ticket lets a newer commit, seek or
   * barrier cancel the intent even between resolution attempts.
   * @private
   * @param {string} topic
   * @param {number} partition
   * @returns {number|null|undefined} -2 or -1 for a sentinel seek, null for a reset by the topic's
   *   policy, or undefined when no current intent remains
   * @throws Never.
   */
  pendingSeekTimestamp(topic, partition) {
    const pending = this.pendingSeeks.get(topic)?.get(partition)
    if (!pending) {
      return undefined
    }
    if (
      !this.owns(topic, partition) ||
      this.isStopping() ||
      this.operations.isSuperseded(pending.ticket, topic, partition)
    ) {
      this.clearPendingSeek(topic, partition)
      return undefined
    }
    return pending.timestamp
  }

  /**
   * Makes an explicit sentinel override a coordinator's committed offset for this partition.
   * The concrete ListOffsets result is published under the resolution's existing read ticket.
   * @private
   * @param {{topic: string, partitions: {partition: number, offset: string}[]}[]} entries mutated
   * @returns {void}
   * @throws Never.
   */
  markPendingSeeks(entries) {
    for (const { topic, partitions } of entries) {
      for (const entry of partitions) {
        if (this.pendingSeekTimestamp(topic, entry.partition) !== undefined) {
          entry.offset = '-1'
        }
      }
    }
  }

  /**
   * Under the none policy, treats an invalid answer for a cell this member already positioned (a
   * local seek without auto-commit) as that position, so the cell is neither refused nor looked up
   * and the committed cache can hold the position the fetch starts from. A cell with no local
   * position is left for the resolver to refuse.
   * @private
   * @param {{topic: string, partitions: {partition: number, offset: string}[]}[]} entries mutated
   *   in place
   * @returns {void}
   */
  adoptLocalPositions(entries) {
    for (const { topic, partitions } of entries) {
      if (this.topicConfigurations[topic]?.resetPolicy?.kind !== 'none') continue
      for (const entry of partitions) {
        const position = this.resolvedOffsetAt(topic, entry.partition)
        if (isInvalidOffset(entry.offset) && position != null && !isInvalidOffset(position)) {
          entry.offset = position
        }
      }
    }
  }

  /**
   * Releases one sentinel intent and its ledger ticket. Idempotent; does not fence a resolver.
   * @private
   * @param {string} topic
   * @param {number} partition
   * @returns {void}
   * @throws Never.
   */
  clearPendingSeek(topic, partition) {
    const partitions = this.pendingSeeks.get(topic)
    const pending = partitions?.get(partition)
    if (!pending) {
      return
    }
    this.operations.end(pending.ticket)
    partitions.delete(partition)
    if (partitions.size === 0) {
      this.pendingSeeks.delete(topic)
    }
  }

  /**
   * Ends a pending sentinel whose concrete boundary was just published. Local publication
   * leaves recreation debt owed until a concrete offset is durably committed. A no-op for a cell without a pending
   * sentinel. Only the resolution's final step calls it, after it checked the cell is current, so
   * the boundary never belongs to an earlier incarnation.
   * @private
   * @param {string} topic
   * @param {number} partition
   * @returns {void}
   * @throws Never.
   */
  settleSentinel(topic, partition) {
    if (!this.pendingSeeks.get(topic)?.has(partition)) {
      return
    }
    this.clearPendingSeek(topic, partition)
  }

  /**
   * Captures the group's identity for every cell a resolution is about to ask about, before its
   * first await, so an answer is judged by the identity it was asked under. Nothing is allocated
   * for a manager without a capture callback.
   * @private
   * @param {{topic: string, partitions: {partition: number}[]}[]} pendingPartitions
   * @param {object} [preparation] the fetch round's identity, captured with each cell
   * @returns {Map<string, object>|null} the contexts by `topic|partition`, null without a callback
   */
  captureResetContexts(pendingPartitions, preparation) {
    if (!this.captureResetContext) return null
    const contexts = new Map()
    for (const { topic, partitions } of pendingPartitions) {
      for (const { partition } of partitions) {
        contexts.set(
          `${topic}|${partition}`,
          this.captureResetContext(topic, partition, this, preparation)
        )
      }
    }
    return contexts
  }

  /**
   * Keeps the refusals a resolution just produced, and skips their cells until a seek, a revoke,
   * a recreation or this manager's retirement ends them. A refusal is never a position: nothing
   * reaches the committed cache, the resolved offsets or the ledger. Synchronous, so it runs under
   * the identity the resolver last checked.
   * @private
   * @param {{topic: string, partition: number}[]} refusals current refusals from the resolver
   * @param {Map<string, string|undefined>} requestedIds each topic's id when the request went out
   * @returns {void}
   */
  holdResetRefusals(refusals, requestedIds) {
    for (const refusal of refusals) {
      const { topic, partition } = refusal
      const partitions = this.resetRefusals.get(topic) ?? new Map()
      this.resetRefusals.set(topic, partitions)
      partitions.set(partition, { refusal, taken: false, topicId: requestedIds.get(topic) })
    }
  }

  /**
   * Hands out the refusals no caller has taken yet. They stay held (the cells are skipped by later
   * resolutions) until retired.
   * @returns {ReadonlyArray<object>} each `{ topic, partition, offset, reason, error, context }`;
   *   a shared empty array when there is nothing new
   * @throws Never.
   */
  takeResetRefusals() {
    if (this.resetRefusals.size === 0) return NO_REFUSALS
    const fresh = []
    for (const partitions of this.resetRefusals.values()) {
      for (const entry of partitions.values()) {
        if (!entry.taken) {
          entry.taken = true
          fresh.push(entry.refusal)
        }
      }
    }
    return fresh.length > 0 ? fresh : NO_REFUSALS
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {object|null} the held refusal while this member still owns the partition and the
   *   topic is the incarnation it was raised for; a stale one is dropped
   * @throws Never.
   */
  currentResetRefusal(topic, partition) {
    const entry = this.resetRefusals.get(topic)?.get(partition)
    if (!entry) return null
    const known = this.cluster.topicId(topic)
    if (
      this.owns(topic, partition) &&
      !(entry.topicId !== undefined && known !== undefined && entry.topicId !== known)
    ) {
      return entry.refusal
    }
    this.retireResetRefusals(topic, partition)
    return null
  }

  /**
   * Ends the held refusals of one partition, or of a whole topic, so the cell is resolved again.
   * Called when a seek, a revoke or a recreation reaches it, and by the group for a refusal whose
   * identity is no longer current.
   * @param {string} topic
   * @param {number} [partition] every partition of the topic when absent
   * @returns {void}
   */
  retireResetRefusals(topic, partition) {
    const partitions = this.resetRefusals.get(topic)
    if (!partitions) return
    if (partition === undefined) partitions.clear()
    else partitions.delete(partition)
    if (partitions.size === 0) this.resetRefusals.delete(topic)
  }

  /**
   * Cancels all explicit sentinel seeks on stop or rebuild and fences this manager's own in-flight
   * resolutions of their cells, so a held boundary is never published for a cancelled intent. The
   * fence is an owner barrier: no other participant's ticket is affected. A cancelled sentinel
   * settles no reset. Also ends the held `none` refusals, which belong to this manager's run.
   * Retains no ledger ticket, topic or partition after returning.
   * @returns {void}
   * @throws Never.
   */
  clearPendingSeeks() {
    for (const [topic, partitions] of this.pendingSeeks) {
      for (const [partition, pending] of partitions) {
        this.operations.touchOwned(this, topic, partition)
        this.operations.end(pending.ticket)
      }
    }
    this.pendingSeeks.clear()
    this.resetRefusals.clear()
  }

  /**
   * Whether an answer for a cell no longer describes it: the topic was recreated (its id was known
   * when the request went out and is known now, and the two differ, or a barrier reached the
   * cell) or a newer operation was applied since the ticket began. An id that was merely learned
   * or lost (a cleared cache) is not a recreation.
   * @private
   * @param {object} ticket the resolution's read ticket
   * @param {string} topic
   * @param {number} partition
   * @param {Map<string, string|undefined>} requestedIds each requested topic's cached id when the
   *   request went out
   * @returns {boolean}
   */
  isStale(ticket, topic, partition, requestedIds) {
    const requestedId = requestedIds.get(topic)
    const currentId = this.cluster.topicId(topic)
    const recreated =
      requestedId !== undefined && currentId !== undefined && requestedId !== currentId

    return recreated || this.operations.isSuperseded(ticket, topic, partition)
  }

  /**
   * Turns every owed partition of the answered topics into "no committed offset", so it falls
   * through to ListOffsets. Runs after the OffsetFetch answer, so a reset a sibling settled while
   * the request was in flight is respected. A reset that the cached topic id contradicts is
   * disposed of and never applied (`ResetObligations#current`).
   * @private
   * @param {{topic: string, partitions: {partition: number, offset: string}[]}[]} entries mutated
   *   in place: an owed partition's offset becomes `'-1'`
   * @returns {void}
   */
  markOwedResets(entries) {
    for (const { topic, partitions } of entries) {
      if (this.obligations.current(topic, this.cluster.topicId(topic)) === undefined) {
        continue
      }

      for (const entry of partitions) {
        if (this.obligations.isOwed(topic, entry.partition)) {
          entry.offset = '-1'
        }
      }
    }
  }

  /**
   * The leader epochs the coordinator committed with the valid offsets an answer carries. An
   * offset marked for reset is invalid here, so its stale epoch is deliberately not collected.
   * @private
   * @param {{topic: string, partitions: {partition: number, offset: string,
   *   committedLeaderEpoch?: number}[]}[]} entries
   * @returns {{topic: string, partition: number, offset: string, epoch: number}[]}
   */
  collectEpochSeeds(entries) {
    const seeds = []

    for (const { topic, partitions } of entries) {
      for (const { partition, offset, committedLeaderEpoch } of partitions) {
        if (!isInvalidOffset(offset) && typeof committedLeaderEpoch === 'number') {
          seeds.push({ topic, partition, offset, epoch: committedLeaderEpoch })
        }
      }
    }

    return seeds
  }

  /**
   * The resolution's single final step, synchronous after both awaits: writes each answered cell
   * that is still current and unresolved, retains recreation debt until a concrete commit, and
   * seeds epochs.
   * @private
   * @param {object} ticket the resolution's read ticket
   * @param {{topic: string, partitions: {partition: number, offset: string}[]}[]} offsets
   * @param {{topic: string, partition: number, offset: string, epoch: number}[]} epochSeeds
   * @param {Map<string, string|undefined>} requestedIds
   * @param {Set<string>} [derived] the `topic|partition` cells whose answer comes from a reset
   *   policy, a sentinel seek or a local position rather than from a commit. Those stay private to
   *   this manager (`holdResetPosition`); only a commit the coordinator answered reaches the
   *   group's shared cache. Defaults to none.
   * @returns {boolean} `false` when a cell was dropped as stale
   */
  applyResolution(ticket, offsets, epochSeeds, requestedIds, derived = new Set()) {
    this.committedOffsets()
    let complete = true

    for (const { topic, partitions } of offsets) {
      this.operations.topicCells(topic)
      const written = []

      for (const { partition, offset } of partitions) {
        if (this.isStale(ticket, topic, partition, requestedIds)) {
          complete = false
        } else if (
          isInvalidOffset(this.heldOffsetAt(topic, partition)) ||
          this.pendingSeekTimestamp(topic, partition) !== undefined
        ) {
          if (derived.has(`${topic}|${partition}`)) this.holdResetPosition(topic, partition, offset)
          else this.operations.fill(topic, partition, offset)
          written.push(partition)
        }
      }

      for (const partition of written) {
        if (!isInvalidOffset(this.heldOffsetAt(topic, partition))) {
          this.settleSentinel(topic, partition)
        }
      }
    }

    this.seedConsumedEpochs(ticket, epochSeeds, requestedIds)
    return complete
  }

  /**
   * Seeds the tracked epoch from what the coordinator committed, for every answered partition and
   * not only the ones this resolution wrote. The epoch belongs to the offset it was committed
   * with, so it is skipped for a cell that was superseded (the newer operation owns its epoch),
   * for a position that has moved off that offset since the request was sent (one fetcher per
   * broker runs this over the whole assignment, so a reply can land after a record was consumed),
   * for an unset position when the cell holds another offset (a sibling's reset or a commit got
   * there first), and when an unknown committed epoch (-1) would replace a known one.
   * @private
   * @param {object} ticket
   * @param {{topic: string, partition: number, offset: string, epoch: number}[]} seeds
   * @param {Map<string, string|undefined>} requestedIds
   * @returns {void}
   */
  seedConsumedEpochs(ticket, seeds, requestedIds) {
    for (const { topic, partition, offset, epoch } of seeds) {
      const epochs = this.resolvedEpochs[topic]
      if (!epochs || this.isStale(ticket, topic, partition, requestedIds)) {
        continue
      }

      const position = this.resolvedOffsets[topic] && this.resolvedOffsets[topic][partition]
      const current = position ?? this.heldOffsetAt(topic, partition)
      if (current == null || !Long.fromValue(current).equals(Long.fromValue(offset))) {
        continue
      }

      if (epoch < 0 && epochs[partition] >= 0) {
        continue
      }

      epochs[partition] = epoch
    }
  }

  /**
   * One OffsetFetch, carrying this member's identity when the coordinator wants it, and asking for
   * stable offsets only.
   *
   * Under the consumer group protocol the coordinator validates the read against a live member, so
   * the request carries `MemberId` and `MemberEpoch` (OffsetFetch v9). Under the classic protocol -
   * and for every admin read - nothing is sent and the request is byte-identical to what it was.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/resources/common/message/OffsetFetchRequest.json
   *
   * Every request sets `RequireStable` (OffsetFetch v7+; dropped below), under both protocols and
   * whatever the isolation level, as the Java consumer does: a partition with a transactional
   * offset commit still open answers UNSTABLE_OFFSET_COMMIT instead of an offset the transaction
   * may yet roll back (KIP-447).
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics
   *
   * Two answers are re-sent until the deadline (`staleEpochTimeout`, on a monotonic clock)
   * passes. UNSTABLE_OFFSET_COMMIT, under both protocols, until the transaction resolves: 100 ms
   * apart at first, doubling to a 1 000 ms ceiling, and each re-send counts as a poll
   * (`markPolled`) so a member waiting on a transaction is not evicted for it. A stale member
   * epoch, under the consumer protocol while the member holds an epoch, 100 ms apart - Java's
   * `isStaleEpochErrorAndValidEpochAvailable`. Under the consumer protocol the membership is
   * re-read from the injected `membership` accessor before EVERY attempt, because it is the
   * heartbeat chain that installs a fresh epoch while this loop is sleeping; re-sending this
   * manager's construction-time snapshot would draw the same answer until the deadline. A stop or
   * a pending rebalance abandons the loop within one interval: the fetch round it runs inside is
   * one that `Runner#stop()` and the rejoin both wait for. Neither error is made retriable in the
   * error table: that would change every other decoder of them, including the admin client's.
   * @private
   * @param {{topic: string, partitions: {partition: number}[]}[]} topics
   * @param {{guard: () => Error|null, fence: import('../../producer/generation')}} [preparation]
   *   a fetch round's identity: checked before every attempt and after every await, forwarded to
   *   the request, and the re-send delay is bound to its fence so cancelling clears the timer
   * @returns {Promise<{responses: Array}>}
   * @throws {Error} the last error, once the deadline passes, the consumer is stopping, a
   *   rebalance is pending, or - for a stale epoch - the member has no epoch; the preparation's
   *   refusal; or `JoinWindowDeferral`, unsent, once a join window has opened
   */
  async fetchCommittedOffsets(topics, preparation) {
    if (this.groupId === undefined) {
      this.refuse(preparation)
      return {
        responses: topics.map(({ topic, partitions }) => ({
          topic,
          partitions: partitions.map(({ partition }) => ({
            partition,
            offset: '-1',
            committedLeaderEpoch: -1,
            metadata: null,
            errorCode: 0,
          })),
        })),
      }
    }

    const deadline = performance.now() + this.staleEpochTimeout
    let unstableInterval = RETRY_INTERVAL

    for (;;) {
      this.refuse(preparation)
      if (this.membershipProtocol === 'consumer') {
        this.refreshMembership()
      }

      const memberFields =
        this.membershipProtocol === 'consumer'
          ? { memberId: this.memberId, memberEpoch: this.generationId }
          : undefined

      try {
        return await this.sendWithCoordinatorLease(
          async (coordinator) => {
            this.refuse(preparation)
            return await coordinator.offsetFetch({
              groupId: this.groupId,
              topics: this.withTopicIds(topics),
              ...memberFields,
              requireStable: true,
              ...(preparation && { guard: preparation.guard }),
            })
          },
          {
            fence: preparation?.fence,
            guard: preparation?.guard,
            origin: preparation?.origin ?? 'loop',
          }
        )
      } catch (e) {
        this.refuse(preparation)
        const unstable = e.type === UNSTABLE_OFFSET_COMMIT
        const staleEpoch =
          e.type === STALE_MEMBER_EPOCH &&
          this.membershipProtocol === 'consumer' &&
          this.generationId > 0

        if (
          !(unstable || staleEpoch) ||
          this.isStopping() ||
          this.isRebalancePending() ||
          performance.now() >= deadline
        ) {
          throw e
        }

        this.logger.debug(
          unstable
            ? 'OffsetFetch answered while a transactional offset commit is open, re-sending'
            : 'OffsetFetch rejected with a stale member epoch, re-sending',
          {
            groupId: this.groupId,
            memberId: this.memberId,
            memberEpoch: this.generationId,
          }
        )

        const interval = unstable ? unstableInterval : RETRY_INTERVAL
        await (preparation ? fencedDelay(preparation.fence, interval) : sleep(interval))
        this.refuse(preparation)

        if (this.isStopping() || this.isRebalancePending()) {
          throw e
        }

        if (unstable) {
          unstableInterval = Math.min(unstableInterval * 2, UNSTABLE_RETRY_MAX_INTERVAL)
          this.markPolled()
        }
      }
    }
  }

  /**
   * @private
   * @param {import("../../../types").TopicPartition} topicPartition
   */
  clearOffsets({ topic, partition }) {
    this.clearPendingSeek(topic, partition)
    this.forgetCommitted(topic, partition)

    if (this.resetPositions[topic]) {
      delete this.resetPositions[topic][partition]
    }

    this.forgetResolved(topic, partition)
  }

  /**
   * Forgets everything this member holds for its assignment. It still deletes the assigned cells
   * of the shared cache: a rebuilt assignment must read the coordinator again rather than resume
   * from a cell written under the previous one, and only commits live there, so a sibling loses at
   * most a cell it re-reads from the coordinator. Clearing a cell advances its revision, so this
   * member's reset positions for it go stale and are resolved again, as they were when they lived in
   * the cell.
   * @private
   */
  clearAllOffsets() {
    this.clearPendingSeeks()
    this.committedOffsets()

    for (const topic of this.topics) {
      this.operations.topicCells(topic)
      for (const partition of this.memberAssignment[topic]) {
        this.operations.evict(topic, partition)
      }
    }

    this.resolvedOffsets = indexTopics(this.topics)

    /**
     * The kept `countResolvedOffsets` sum with the cache revision it was walked at, or null when
     * the next call must walk.
     * @type {{stamp: number|null, sum: Long}|null}
     */
    this.resolvedCount = null

    /**
     * The positions this member's own reset policy, sentinel seek or local seek gave a cell, which
     * no other consumer of the group may read, and a seek's fallback. See `holdResetPosition` and
     * `installSeekPosition`.
     * @type {{[topic: string]: {[partition: number]: {offset: string|undefined, revision?: number|object, seek?: true, local?: true}}}}
     */
    this.resetPositions = indexTopics(this.topics)

    /**
     * The leader epoch of the last record consumed on each partition, beside its resolved offset.
     * -1 means unknown, which disables position validation for that partition until it consumes a
     * record again. Cleared with the offset by every path that clears an offset.
     * @type {{[topic: string]: {[partition: number]: number}}}
     */
    this.resolvedEpochs = indexTopics(this.topics)
  }

  /**
   * The group's committed-offset cache: a topic to partition to offset-string dictionary.
   *
   * The cache this manager's ledger is bound to, so every participant of the group on one `Kafka`
   * instance (other consumers, a producer's transactional publication) reads the same object, and
   * every write to it goes through that ledger. A ledger not yet bound is bound here to the
   * cluster's cache for the group or, without a `groupId`, to the private cache this manager was
   * given, or an empty one.
   * @returns {{[topic: string]: {[partition: number|string]: string}}}
   */
  committedOffsets() {
    if (!this[PRIVATE.COMMITTED_OFFSETS]) {
      this[PRIVATE.COMMITTED_OFFSETS] =
        this.operations.cache ??
        this.operations.bind(
          this.groupId === undefined
            ? this.privateOffsets || dictionary()
            : this.cluster.committedOffsets({ groupId: this.groupId })
        )
    }

    return this[PRIVATE.COMMITTED_OFFSETS]
  }

  /**
   * The offset this member treats as committed for a cell: the position its own reset gave it
   * (`holdResetPosition`) while the shared cell revision is unchanged, else what the group's shared
   * cache holds. A seek's private fallback (`installSeekPosition`) is read only while the shared
   * cell holds no valid commit, so it outlives an eviction. A commit any participant writes to the shared cell afterwards (an auto-commit, a
   * transactional publication) therefore takes over, as it did when the reset itself was written
   * there. Every read of the fetch position's baseline goes through here; writes of real commits
   * still go to `committedOffsets()`.
   * @param {string} topic
   * @param {number|string} partition
   * @returns {string|undefined} the offset string, or undefined (or an invalid offset) when none
   */
  heldOffsetAt(topic, partition) {
    const shared = this.committedOffsets()[topic]?.[partition]
    const own = this.resetPositions[topic]?.[partition]
    if (own?.seek) return shared === undefined || isInvalidOffset(shared) ? own.offset : shared
    if (own !== undefined) {
      const revisions = CommittedOffsetRevisions.forCache(this.committedOffsets())
      if (revisions.isCurrent(topic, partition, own.revision)) return own.offset
      delete this.resetPositions[topic][partition]
    }
    return shared
  }

  /**
   * The offset a default commit compares a position with: `heldOffsetAt`, except that a local
   * seek's fallback is not a commit, so a position a seek applied without a commit stays
   * uncommitted, as in kafkajs 2.2.4.
   * @private
   * @param {string} topic
   * @param {number|string} partition
   * @returns {string|undefined}
   */
  committedBaselineAt(topic, partition) {
    const own = this.resetPositions[topic]?.[partition]
    return own?.local
      ? this.committedOffsets()[topic]?.[partition]
      : this.heldOffsetAt(topic, partition)
  }

  /**
   * Keeps a position derived from a reset policy, a sentinel seek or a local seek in this manager
   * only, with the shared cell's revision at that moment so a later commit in the shared cell can be
   * told apart from it. A sibling consumer of the same group never reads it, so two members with
   * different reset policies each fetch from their own answer. Replaced by the next one, and
   * dropped with the cell by `clearOffsets`, `resetOffsetsForTopic` and this manager's own commit.
   * Ignored for a topic this manager no longer holds, so a late answer recreates no key.
   * @private
   * @param {string} topic
   * @param {number|string} partition
   * @param {string|undefined} offset the derived position; undefined when it could not be resolved
   * @returns {void}
   */
  holdResetPosition(topic, partition, offset) {
    const positions = this.resetPositions[topic]
    if (!positions) return
    this.resolvedCount = null
    positions[partition] = {
      offset,
      revision: CommittedOffsetRevisions.forCache(this.committedOffsets()).capture(
        topic,
        partition
      ),
    }
  }

  /**
   * The cells of an OffsetFetch answer that carry no concrete committed offset (none, or marked
   * for a reset or a sentinel seek), whose position will come from this member alone.
   * @private
   * @param {{topic: string, partitions: {partition: number, offset: string}[]}[]} entries
   * @returns {Set<string>} `topic|partition` keys
   */
  derivedCells(entries) {
    const cells = new Set()
    for (const { topic, partitions } of entries) {
      for (const { partition, offset } of partitions) {
        if (isInvalidOffset(offset)) cells.add(`${topic}|${partition}`)
      }
    }
    return cells
  }
}
