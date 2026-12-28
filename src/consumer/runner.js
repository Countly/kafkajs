const { EventEmitter } = require('events')
const Long = require('../utils/long')
const { parseOffset, checkedCommitTopics } = require('../utils/offset')
const createRetry = require('../retry')
const sleep = require('../utils/sleep')
const describeThrown = require('../network/describeThrown')
const {
  isKafkaJSError,
  isUnknownMemberId,
  KafkaJSCommitFailedError,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSRebalanceListenerError,
  KafkaJSRebalanceNotConvergedError,
  LOOKUP_OUTCOMES,
  endedLookupOf,
  lookupOutcomeOf,
  nonRetriableOver,
} = require('../errors')
const Batch = require('./batch')
const handlerContext = require('./handlerContext')
const RebalanceHooks = require('./rebalanceHooks')

const {
  events: { FETCH, FETCH_START, START_BATCH_PROCESS, END_BATCH_PROCESS, HANDLER_WAIT_EXCEEDED },
} = require('./instrumentationEvents')
const createFetchManager = require('./fetchManager')
const RebalanceCoordinator = require('./rebalanceCoordinator')
const PollTimer = require('./pollTimer')
const RefusalEpisode = require('./refusalEpisode')
const Outage = require('./outage')
const { FetchOutage } = Outage
const HeartbeatManager = require('./heartbeatManager')
const { LookupRefusals, exchangeAuthority, sameMembership } = require('./lookupRefusals')
const {
  REBALANCE_PATHS,
  walkAttributedCauses,
  attributedOffsetCommit,
  rebalanceReason,
  handlerRebalanceDisposition,
  ownCoordinatorOutage,
  hasObsoleteAttributedOwnership,
  isObsoleteLoopError,
  markHandlerCrash,
  markMembershipCrashFatal,
  stampCommitRefusal,
  stampHeartbeat,
  isConsumerProtocolFatal,
  isHeartbeatFatal,
  isJoinDeadline,
  verdictOwnership,
  verdictMembership,
  isObsoleteVerdict,
  consumerStoppingError,
} = require('./rebalanceErrorContract')
const { COOPERATIVE, ConsumerOperation, isCallDeadline } = require('./groupProtocol/interface')

/** A coordinator that is not, or no longer, the group's (Kafka error code 16). */
const NOT_COORDINATOR = 16
const ILLEGAL_GENERATION = 22
const REBALANCE_IN_PROGRESS = 27

const isSameOffset = (offsetA, offsetB) => Long.fromValue(offsetA).equals(Long.fromValue(offsetB))

/** The admission of a batch built outside a fetch, which never lapses. */
const ALWAYS_ADMITTED = Object.freeze({ admitted: true })

/**
 * The admission of a batch, read live at each delivery check: the position validation entry its
 * Fetch was built under (`Batch.admissionOf`). Its `admitted` field turns false for good when the
 * partition's leader or leader epoch changes, a leader moves away and back, or the position is
 * validated again (`ConsumerGroup#admissionEntry`).
 * @param {import('./batch')} batch
 * @returns {{admitted: boolean}}
 */
const admissionOf = (batch) => Batch.admissionOf(batch) ?? ALWAYS_ADMITTED

const CONSUMING_START = 'consuming-start'
const CONSUMING_STOP = 'consuming-stop'
const HANDLERS_IDLE = 'handlers-idle'
const HANDLER_DELIVERY = Symbol('handler delivery')

/**
 * What decided a refused coordinator lookup, safe to log: the class name, protocol type and code
 * of its `cause`, never its message or other fields (a login error may carry credentials).
 * @param {Error} ended the error that ended the lookup
 * @returns {{ name: string, type: string, code: string }}
 */
const refusalOf = (ended) => {
  const cause = ended?.cause
  return {
    name: describeThrown(cause, 'name'),
    type: describeThrown(cause, 'type'),
    code: describeThrown(cause, 'code'),
  }
}

/**
 * Resolves the outage request class and the error object whose status `Outage#absorbs` inspects.
 * For a handler error, the consumer's request stamp and the outage code must sit on the same
 * error object in the cause chain.
 * @param {Runner} runner
 * @param {unknown} error
 * @returns {{ requestClass: 'fetch'|'heartbeat'|'commit', error: Error }|null}
 */
const resolveOutageTarget = (runner, error) => {
  const requestClass = runner.requestClasses.get(error)
  if (requestClass === 'handler') {
    return ownCoordinatorOutage(error, runner.consumerGroup.ownership)
  }
  if (requestClass) return { requestClass, error }
  const marked = walkAttributedCauses(error, (cause) => {
    const causeClass = runner.requestClasses.get(cause)
    return causeClass === 'fetch' || causeClass === 'heartbeat'
      ? { requestClass: causeClass, error: cause }
      : null
  })
  if (marked) return marked
  const commitCause = attributedOffsetCommit(error)
  return commitCause ? { requestClass: 'commit', error: commitCause } : null
}

/**
 * The close callback a forced fatal claim delivered.
 * @typedef {object} ForcedLoss
 * @property {Promise<void>} promise settles once the callback has ended, expired or been retired
 * @property {() => void} retire ends the wait for the callback and its authority, at once
 */

module.exports = class Runner extends EventEmitter {
  /**
   * @param {object} options
   * @param {import("../../types").Logger} options.logger
   * @param {import("./consumerGroup")} options.consumerGroup
   * @param {import("../instrumentation/emitter")} options.instrumentationEmitter
   * @param {boolean} [options.eachBatchAutoResolve=true]
   * @param {number} options.concurrency
   * @param {(payload: import("../../types").EachBatchPayload) => Promise<void>} [options.eachBatch]
   * @param {(payload: import("../../types").EachMessagePayload) => Promise<void>} [options.eachMessage]
   * @param {number} [options.heartbeatInterval]
   * @param {number} options.maxPollInterval the resolved poll deadline, in milliseconds
   * @param {number} [options.sessionTimeout=30000] how long a classic member's fetch loop rides
   *   out lost connections and coordinator moves before they count against `retry.retries`
   * @param {(reason: Error, claim?: { forced: boolean, loss?: ForcedLoss }) => Promise<void>} options.onCrash
   *   the crash report; `forced` when a deadline retired the run while its handlers may still run,
   *   with the `loss` callback that claim delivered when the run has a listener
   * @param {() => void} [options.onJoinComplete] forwarded to the rebalance coordinator
   * @param {import("../../types").RetryOptions} [options.retry]
   * @param {boolean} [options.autoCommit=true]
   * @param {0|1} [options.maxPrefetchBatches=0] reserved for a fetch layer that runs one Fetch
   *   ahead of the workers. Accepted and stored; inert in this release, and read by nothing.
   */
  constructor({
    logger,
    consumerGroup,
    instrumentationEmitter,
    eachBatchAutoResolve = true,
    concurrency,
    eachBatch,
    eachMessage,
    heartbeatInterval,
    maxPollInterval,
    sessionTimeout = 30000,
    onCrash,
    onJoinComplete,
    retry,
    autoCommit = true,
    maxPrefetchBatches = 0,
  }) {
    super()
    this.logger = logger.namespace('Runner')
    this.consumerGroup = consumerGroup
    this.instrumentationEmitter = instrumentationEmitter
    this.eachBatchAutoResolve = eachBatchAutoResolve
    this.eachBatch = eachBatch
    this.eachMessage = eachMessage
    this.heartbeatInterval = heartbeatInterval
    // The fetch loop is one retrier call for as long as the consumer runs, so a total-time
    // deadline would crash it on the first failure after that time. Every other retried
    // operation of the runner keeps the deadline.
    this.fetchRetrier = createRetry(Object.assign({}, retry, { maxTotalTime: undefined }))
    this.commitRetrier = createRetry(Object.assign({}, retry))
    this.retryOptions = Object.assign({}, retry)
    this.backoff = createRetry.backoff(retry)
    /**
     * The transport outages a group member's fetch loop rides out, one per class of the client's own
     * requests in it: each ends only when a request of its own class succeeds. The loop ignores
     * `retry.maxTotalTime`, so a request that gave up at it is judged by what it gave up on.
     */
    const outageLimit = consumerGroup.kind === 'consumer' ? Infinity : sessionTimeout
    const outageOptions = { ignoresDeadline: true }
    this.outages = {
      fetch: new FetchOutage(outageLimit, outageOptions),
      heartbeat: new Outage(outageLimit, outageOptions),
      commit: new Outage(outageLimit, outageOptions),
    }
    /** @type {WeakMap<object, 'fetch'|'heartbeat'|'handler'>} where an error left the loop's work */
    this.requestClasses = new WeakMap()
    /** @type {WeakMap<Error, number>} the broker whose Fetch raised an error, across manager retries */
    this.fetchNodes = new WeakMap()
    this.onCrash = onCrash
    this.autoCommit = autoCommit
    this.maxPrefetchBatches = maxPrefetchBatches
    this.fetchManager = createFetchManager({
      logger: this.logger,
      getNodeIds: () => this.consumerGroup.getNodeIds(),
      fetch: (nodeId) => this.fetch(nodeId),
      retryDelay: (error, nodeId) => this.fetchRetryDelay(error, nodeId),
      onRetire: (nodeId) => this.outages.fetch.end(nodeId),
      onPartitionRelease: (topic, partition) =>
        this.consumerGroup.onPartitionReleased?.(topic, partition),
      handler: (batch) => this.handleBatch(batch, true),
      concurrency,
    })
    consumerGroup.onNodesRouted = () => this.fetchManager.syncNodes()
    consumerGroup.isPartitionBusy = (topic, partition) =>
      this.fetchManager.isPartitionBusy(topic, partition)

    /**
     * The run's awaited rebalance callbacks, or null without a listener: every listener-only branch
     * below is gated on it, so a run without one keeps its existing paths.
     * @type {import('./rebalanceHooks')|null}
     */
    this.rebalanceHooks = consumerGroup.rebalanceHooks ?? null
    /** Admission-only stop used by a listener's eager round; unlike `quiescing` it is not a loss. */
    this.admissionQuiescing = false

    this.running = false
    this.consuming = false
    this.stopRequested = false
    /** Whether the synchronous half of a stop has run; it runs once. */
    this.stopLatched = false
    /** @type {Error|null} the first terminal reason of a forced close; the run refuses all later work */
    this.retirement = null
    /** @type {ConsumerOperation|null} the scope of this run's one stop, which `retire` ends */
    this.stopScope = null
    /** @type {ConsumerOperation|null} the close an ordinary stop runs under */
    this.stopClose = null
    /** @type {Error|null} a close deadline that passed after the run was retired */
    this.stopRetired = null
    /** Whether `terminate` owns this run's crash, so its stop drains instead of returning. */
    this.terminated = false
    /** Whether a refusal-episode expiry forced crash cleanup while a retired handler was still pending. */
    this.refusalForced = false
    /** Whether a refusal's holdNothing already dispatched onPartitionsLost before clearing assignment. */
    this.refusalLostDispatched = false
    /** Whether a stop of this run has told the assigners to forget their state. */
    this.assignersCleared = false
    /**
     * Whether this classic run has run and the assigners have not been cleared since. Once its stop
     * settles this is the clear it leaves to the next run: a stop cut by its close deadline, or
     * one that found the run already retired, did not clear them.
     */
    this.assignersOwed = false
    /** @type {{ previous: Array<import('../../types').TopicPartitions>, invoked?: boolean }|null} */
    this.episode = null
    /**
     * The fatal heartbeat answer this run accepted and the deadline that claims it, or null.
     * @type {{ error: Error, timer: ReturnType<typeof setTimeout>, claimed: boolean }|null}
     */
    this.fatal = null
    /** Handlers currently inside `eachMessage`/`eachBatch`. */
    this.inFlightHandlers = 0
    /** @type {Map<string, { clearOffset: Long, retryCount: number, retryTime: number, assignmentToken: symbol }>} */
    this.partitionRetries = new Map()
    this.roundHandlerFailures = null
    /** Non-handler errors observed during the round: failed Fetches or workers' own requests, in arrival order. */
    this.roundLoopErrors = null
    /** Highest-precedence Fetch verdict learned during the round's drain. */
    this.roundFetchVerdict = null
    this.handlerRetryDelay = 0
    this.cancelHandlerBackoff = null
    /** Set while an eager rebalance is stopping the world; see `handleRebalanceError`. */
    this.quiescing = false
    this.pollTimer = new PollTimer({ pollDeadline: maxPollInterval })
    /** Heartbeat coordinator lookups a broker refused, held for the fetch loop to report. */
    this.lookupRefusals = new LookupRefusals()
    /**
     * The refused heartbeat lookup the fetch loop claimed, as the non-retriable error the run ends
     * with; while set, no new Fetch, delivery or handler call is admitted (`admitWork`).
     * @type {Error|null}
     */
    this.lookupFailure = null
    /** The run's episode of assignments this classic member cannot use. */
    this.refusal = new RefusalEpisode({
      maxPollInterval,
      groupId: consumerGroup.groupId,
      logger: this.logger,
      onExpired: (error) => this.expireRefusal(error),
    })
    this.heartbeatManager = new HeartbeatManager({
      groupMembership: consumerGroup,
      pollTimer: this.pollTimer,
      heartbeatInterval,
      logger: this.logger,
      // Closures, not references: the coordinator is built on the next line and the manager is
      // its collaborator, so the two can only be tied together at call time.
      onError: (error) => this.onHeartbeatError(error),
      onPollExpired: ({ elapsedMs }) =>
        this.rebalanceCoordinator.onPollExpired({
          elapsedMs,
          isStatic: Boolean(this.consumerGroup.groupInstanceId),
        }),
      isRebalancing: () =>
        this.rebalanceCoordinator.isRebalancing() || this.refusal.suspendsPollDeadline,
      guard: () => this.retirement ?? null,
      onAccepted: (authority, applied) => this.heartbeatAccepted(authority, applied),
      onRefused: (error, authority, joinFailed) =>
        this.noteLookupRefusal(error, authority, joinFailed),
      detachOnStop: consumerGroup.kind === 'consumer',
    })
    this.rebalanceCoordinator = new RebalanceCoordinator({
      runner: this,
      consumerGroup,
      fetchManager: this.fetchManager,
      heartbeatManager: this.heartbeatManager,
      pollTimer: this.pollTimer,
      instrumentationEmitter,
      logger: this.logger,
      groupId: consumerGroup.groupId,
      onJoinComplete: () => {
        this.prunePartitionRetries()
        onJoinComplete?.()
      },
      retryJoin: (attempt, round, step) => this.fetchRetrier(attempt, round, step),
    })

    consumerGroup.attach({
      clearPartitionRetry: (key) => this.partitionRetries.delete(key),
      rebalanceCoordinator: this.rebalanceCoordinator,
      heartbeatManager: this.heartbeatManager,
      onHeartbeatFatal: (error) => this.reserveFatal(error),
      refusal: this.refusal,
    })
  }

  /**
   * Ends a run whose wait for a usable assignment passed its deadline: a round in flight is
   * retired with `error`, so it installs nothing, and the fetch loop is stopped and its idle fetch
   * rounds and handler retry waits woken, so it ends with `error`. The crash report that follows
   * stops the run, and its stop leaves the group once.
   * @private
   * @param {Error} error the non-retriable error the episode ended with
   * @returns {void}
   */
  expireRefusal(error) {
    if (!this.running || this.stopRequested) return
    const round = this.consumerGroup.roundContext
    round?.retire(error)
    if (round) this.consumerGroup.rebalanceHooks?.retire({ run: round.run, round }, error)
    this.fetchManager.stop().catch((failure) =>
      this.logger.debug('Error while stopping the fetch manager after a refused assignment', {
        error: describeThrown(failure),
      })
    )
    this.consumerGroup.idleWait.wake()
    this.clearHandlerRetries()
    if (this.inFlightHandlers > 0 && this.consuming && !this.refusalForced) {
      this.claimRefusalStop(error)
    }
  }

  /**
   * Whether a terminal rebalance-chain failure should unwind through the forced refusal path
   * rather than waiting on `fetchManager.stop()` for a pre-refusal cooperative handler whose
   * ownership was already lost.
   * @param {Error} error
   * @returns {boolean}
   */
  shouldForceRefusalStop(error) {
    if (
      !this.running ||
      this.stopRequested ||
      this.refusalForced ||
      !this.consuming ||
      this.inFlightHandlers === 0
    ) {
      return false
    }
    return (
      this.refusal.last !== null &&
      (this.refusal.open || (this.refusal.error !== null && this.refusal.error === error))
    )
  }

  /**
   * Forces terminal cleanup when a refusal episode ends while a retired cooperative handler is
   * still awaiting an unresolved promise: closes the episode with `error`, stops the fetch manager
   * without awaiting the blocked handler, abandons ownership, marks the fetch loop no longer
   * consuming so stop does not deadlock on the handler, and reports the crash once (`forced: true`).
   * @param {Error} error the terminal error the run ended with
   * @returns {void}
   */
  claimRefusalStop(error) {
    if (this.refusalForced) return
    this.refusalForced = true
    this.refusal.end(error)
    this.consuming = false
    this.disarmFatal()
    this.clearHandlerRetries()
    this.consumerGroup.ownership?.abandon(error, this.consumerGroup.ownership.token())
    this.fetchManager.stop().catch((failure) =>
      this.logger.debug('Error while stopping the fetch manager after a refused assignment', {
        error: describeThrown(failure),
      })
    )
    this.consumerGroup.idleWait.wake()
    this.rebalanceCoordinator.runInternal(() =>
      new Promise((resolve) => resolve(this.onCrash(error, { forced: true })))
        .catch((failure) =>
          this.logger.error('Crash handler failed', {
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            error: describeThrown(failure),
            cause: error.message || error,
          })
        )
        .finally(() => {
          this.running = false
          this.heartbeatManager.shutdown()
          this.pollTimer.stop()
        })
    )
  }

  /**
   * Routes whatever a background heartbeat threw. Classification lives here rather than in the
   * manager, because it needs the error contract and the rebalance mode.
   * @param {Error} error
   * @returns {void}
   */
  onHeartbeatError(error) {
    const verdict = this.rebalanceCoordinator.classify(error, REBALANCE_PATHS.HEARTBEAT)

    if (!verdict) {
      // Its exchange already handed a refused lookup to `noteLookupRefusal`, or dropped it.
      if (lookupOutcomeOf(error) === LOOKUP_OUTCOMES.REFUSED) return
      // Nothing else reports this one: the timer discards the tick's promise, so a connection error
      // on the heartbeat path would otherwise be silent until the fetch loop hits the same error.
      this.logger.debug('Background heartbeat failed without a rebalance verdict', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        path: REBALANCE_PATHS.HEARTBEAT,
        membershipProtocol: this.consumerGroup.kind || 'classic',
        error: error.message || error,
        type: error.type,
        name: error.name,
      })

      return
    }

    this.rebalanceCoordinator.requestRejoin(verdict)
  }

  /**
   * @private
   * @returns {import('./lookupRefusals').MembershipIdentity} the membership the run holds now; a
   *   later one, even under a reused member id or epoch, has another revision or ownership identity
   */
  membershipIdentity() {
    return exchangeAuthority(this.consumerGroup.groupMembership)
  }

  /**
   * A heartbeat exchange whose coordinator lookup a broker refused (a group authorization failure,
   * a rejected login; only a lookup that ended `refused`, never a single probe or a copied code).
   * The exchange calls this once, inside itself, with the membership it was sent under, before
   * any caller resumes. It is logged at ERROR, rate limited per membership, and unless a waiting
   * join already failed with it, held for the fetch loop: the next admission reports it through
   * the run's crash (`admitWork`), and idle waits and a handler retry wait end so that comes at
   * once (the fetch attempt claims it right after its wait). The member
   * keeps its membership until then; a heartbeat of that membership applied before that cancels
   * it. A refusal of a stopped or retired run, or of a membership it no longer holds, is dropped.
   * @private
   * @param {Error} error the exchange's rejection
   * @param {import('./lookupRefusals').MembershipIdentity} authority the membership it was sent under
   * @param {boolean} joinFailed whether a waiting join already failed with it
   * @returns {void}
   */
  noteLookupRefusal(error, authority, joinFailed) {
    if (!this.running || this.stopRequested || this.retirement || this.lookupFailure) return
    if (!sameMembership(authority, this.membershipIdentity())) return

    stampHeartbeat(error, this.consumerGroup.ownership)
    const fields = {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
      membershipProtocol: this.consumerGroup.kind || 'classic',
      operation: 'heartbeat',
      refusedBy: refusalOf(endedLookupOf(error)),
    }
    if (this.lookupRefusals.logs(authority)) {
      this.logger.error('A broker refused the coordinator lookup of a group heartbeat', fields)
    } else {
      this.logger.debug(
        'A broker refused the coordinator lookup of a group heartbeat again',
        fields
      )
    }
    if (joinFailed) return
    this.lookupRefusals.hold(error, authority)
    this.consumerGroup.idleWait.interrupt()
    this.cancelHandlerBackoff?.()
  }

  /**
   * The refused heartbeat lookup this run ends with. The first call that finds a held refusal of
   * the membership the run holds now claims it, once: it becomes the run's failure, which every
   * later admission refuses work with. A held refusal of another membership, or found while the
   * run stops, is dropped and idle waits sleep again.
   * @private
   * @returns {Error|null} the run's failure, non-retriable over the refusal; null while none
   */
  claimLookupFailure() {
    if (!this.lookupFailure && this.lookupRefusals.pending) {
      const live = this.running && !this.stopRequested && !this.retirement
      const refusal = this.lookupRefusals.claim(live ? this.membershipIdentity() : null)
      if (refusal) {
        this.lookupFailure = this.markOwnRequest(nonRetriableOver(refusal), 'heartbeat')
      } else {
        this.consumerGroup.idleWait.resume()
      }
    }
    return this.lookupFailure
  }

  /**
   * The run's one admission check for new work: every Fetch (a fetcher's local retry included),
   * every queued batch, every handler call and the loop's own heartbeats (`heartbeat(true)`) pass
   * it. Work already running finishes; the round then ends with the failure
   * (`scheduleFetchManager`).
   * @private
   * @returns {void}
   * @throws {Error} the run's claimed lookup failure (`claimLookupFailure`)
   */
  admitWork() {
    const failure = this.claimLookupFailure()
    if (failure) throw failure
  }

  /**
   * Reserves the run's one fatal deadline for a fatal heartbeat answer to the current membership,
   * at its receipt and before any diagnostic or observer of it runs: if the fetch loop has not
   * claimed the answer one poll interval later, because a handler is still running, the run is
   * retired and the crash reported without it.
   * @private
   * @param {Error} error the answer
   * @returns {void}
   */
  reserveFatal(error) {
    if (this.fatal || !this.running || !isConsumerProtocolFatal(error)) return
    const fatal = { error, timer: null, claimed: false }
    // Outside any handler or callback store: the crash it reports must not inherit their authority.
    fatal.timer = this.rebalanceCoordinator.runInternal(() =>
      setTimeout(() => this.retire(consumerStoppingError()), this.pollTimer.deadline())
    )
    this.fatal = fatal
  }

  /**
   * Claims the accepted fatal answer for the crash report, once: the forced claim when the run is
   * retired before the fetch loop took it, so the crash names the original answer. That claim
   * delivers the loss without waiting for the handler and hands the crash report its `loss`: a
   * promise settling once the callback has ended, and `retire`, which ends that wait and the
   * callback's authority before the rebalance timeout does.
   * @private
   * @returns {void}
   */
  claimFatal() {
    const { fatal } = this
    if (!fatal || fatal.claimed) return
    this.disarmFatal()
    const episode = this.rebalanceHooks ? this.closeEpisode() : null
    const scope = episode && new ConsumerOperation()
    let deliver
    const loss = episode && {
      promise: new Promise((resolve) => (deliver = resolve)),
      retire: () => scope.retire(consumerStoppingError()),
    }
    const claim = { forced: true, loss }
    this.rebalanceCoordinator.runInternal(() => {
      // Wrapped as the fetch retrier wraps it on the prompt claim, so both claims report one shape.
      const error = new KafkaJSNonRetriableError(fatal.error, {
        cause: fatal.error.cause || fatal.error,
      })
      const report = Promise.resolve(this.onCrash(error, claim)).catch((failure) =>
        this.logger.error('Crash handler failed', {
          groupId: this.consumerGroup.groupId,
          error: describeThrown(failure),
          cause: fatal.error.message,
        })
      )
      if (episode) deliver(this.invokeCloseHook(episode, scope))
      return report
    })
  }

  /**
   * Ends the fatal deadline without claiming: the fetch loop's own crash or the run's finished stop
   * owns the outcome.
   * @private
   * @returns {void}
   */
  disarmFatal() {
    if (!this.fatal) return
    this.fatal.claimed = true
    clearTimeout(this.fatal.timer)
  }

  get consuming() {
    return this._consuming
  }

  set consuming(value) {
    if (this._consuming !== value) {
      this._consuming = value
      this.emit(value ? CONSUMING_START : CONSUMING_STOP)
    }
  }

  /**
   * Starts the run: connects, joins the group (or applies the local manual selection) and starts
   * fetching. A manual run sends no membership request and arms neither the heartbeat nor any
   * membership timer.
   * A stop requested while the connection is still being made ends this start: it joins nothing.
   * @returns {Promise<void>} settles once the first round's apply is done and fetching is scheduled
   */
  async start() {
    if (this.running || this.stopRequested) {
      return
    }

    const { fence } = this.consumerGroup.startIdleWait()
    try {
      await this.consumerGroup.connect({ fence })
      // A stop that landed while connecting has retired this run: it must not start running.
      if (this.stopRequested) return
      // `running` is set BEFORE the first round: the round guard is `stopRequested`, which only
      // `stop()` sets, and guarding on `running` would have made the initial round dead code.
      this.running = true
      this.assignersOwed = this.consumerGroup.kind === 'classic'
      await this.runInitialRound()
    } catch (e) {
      // `running` stays true until `onCrash` is done, as in the fetch loop's crash path: the
      // cleanup's `stop()` then runs in full, so a member that joined leaves the group.
      this.disarmFatal()
      if (this.stopRequested && e?.type === 'CONSUMER_STOPPING') return

      try {
        return await this.onCrash(e)
      } catch (crashHandlerError) {
        // onCrash owns the CRASH event; if it still throws there is nothing left to notify
        // with, so at least make the failure visible instead of an unhandled rejection.
        this.logger.error('Crash handler failed', {
          groupId: this.consumerGroup.groupId,
          memberId: this.consumerGroup.memberId,
          error: describeThrown(crashHandlerError),
          cause: e.message || e,
        })
        return
      } finally {
        // A crash handler that did not stop the run leaves it running and the manager armed, and
        // the handle is not unref'd. Latched rather than merely cancelled, so a settling
        // reconciliation cannot arm it again. Last word deliberately: it runs after `onCrash` (and
        // the disconnect/stop inside it), so a late re-arm is undone too.
        this.running = false
        this.heartbeatManager.shutdown()
        this.pollTimer.stop()
      }
    }

    // A `stop()` that landed while the initial join was in flight has already cancelled the
    // manager and sent LeaveGroup. Re-arming here would keep heartbeating - and hold the event
    // loop open, since the handle is deliberately not unref'd - for a member that has left.
    if (this.stopRequested) {
      return
    }

    if (this.consumerGroup.kind !== 'manual') this.heartbeatManager.ensureStarted()
    this.scheduleFetchManager()
  }

  /**
   * The first assignment: a group round, or for a manual run the local apply, whose abandonment by
   * a stop is not a crash.
   * @private
   * @returns {Promise<void>}
   * @throws {Error} what the round or the local apply failed with
   */
  async runInitialRound() {
    if (this.consumerGroup.kind !== 'manual') {
      return this.rebalanceCoordinator.runRound(null, 'initial')
    }

    try {
      await this.consumerGroup.applyManualAssignment()
    } catch (error) {
      if (error?.type !== 'CONSUMER_STOPPING' || !this.stopRequested) throw error
    }
  }

  /**
   * Runs the fetch manager under the fetch retrier, one call per fetch loop, and chains the next
   * call when the retrier settles.
   *
   * Each attempt first takes a verdict that is already waiting in the slot and runs its round
   * instead of starting the fetch manager. A verdict can land while the loop sits between two
   * `start()` calls - in the retrier's backoff after a heartbeat failure that carried no verdict,
   * say - and nothing else reads the slot then: `start()` clears the stop latch the verdict set, so
   * a loop that started anyway would keep fetching for a member that has already left its group.
   *
   * An error from a membership a completed round already replaced is dropped after any waiting
   * verdict is handled, and the loop restarts instead of crashing the consumer. So does, for a
   * group member, a lost connection or a moved coordinator raised by one of the loop's own
   * requests (a Fetch round, a heartbeat, an automatic commit), after the retrier's first delay and
   * without spending a retry, until that class of request has failed for a session timeout with no
   * success (see `Outage`): the next round reconnects, and the heartbeat and the commit look the
   * coordinator up again. The ride runs the attempt again inside the same retrier attempt, so it
   * does not refill the retries that other errors have spent. A handler's errors, whatever they
   * are, count as before, also when a rebalance verdict the failure did not cause was waiting:
   * that rebalance runs first.
   *
   * A completed rebalance closes the Fetch attempt. Each failing partition owns its handler retry
   * budget for as long as the assignment and failed position remain current.
   * @returns {void}
   */
  scheduleFetchManager() {
    if (!this.running) {
      this.consuming = false

      this.logger.info('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      })

      return
    }

    this.consuming = true

    /**
     * One attempt of the fetch loop under the fetch retrier.
     * @param {(error: Error) => void} bail
     * @param {number} retryCount
     * @param {number} retryTime
     * @returns {Promise<true|undefined>} true to continue the attempt after a ridden outage
     */
    const attempt = async (bail, retryCount, retryTime) => {
      if (!this.running) {
        return
      }
      // A run its refused assignments ended reports that error, unwrapped.
      if (this.refusal.error) return bail(this.refusal.error)

      /**
       * Runs one foreground rebalance, and a fatal verdict that replaced it, before any more Fetch
       * requests are admitted. A verdict the rebalance leaves behind stays queued: the caller decides
       * first, and the next attempt recovers it before it fetches. Every error that escapes ends the
       * run through `bail`: the typed rebalance outcomes and the end of the run's refusal episode
       * unchanged, anything else wrapped as the fetch retrier wraps a non-retriable error.
       * @param {import('./rebalanceCoordinator').Verdict} verdict the verdict to recover
       * @returns {Promise<boolean>} true when recovery bailed or the run stopped
       */
      const recover = async (verdict) => {
        for (;;) {
          const terminal = { verdict: null }
          try {
            await this.handleRebalanceError(verdict, { retryCount, retryTime }, terminal)
            if (this.refusalForced || this.stopRequested || this.retirement) return true
            if (this.refusal.error) {
              bail(this.refusal.error)
              return true
            }
            return !this.running
          } catch (error) {
            if (this.refusalForced) return true
            if (error?.type === 'CONSUMER_STOPPING' && this.stopRequested) return true
            if (this.refusal.error) {
              if (this.stopRequested || this.retirement) return true
              bail(this.refusal.error)
              return true
            }
            const resolvedVerdict = terminal.verdict ?? verdict
            const sameVerdictError = error === resolvedVerdict?.error
            const heartbeatFatal =
              sameVerdictError && typeof resolvedVerdict.heartbeatFatal === 'boolean'
                ? resolvedVerdict.heartbeatFatal
                : isHeartbeatFatal(error)
            if (!heartbeatFatal && this.rebalanceCoordinator.hasFatalVerdict()) {
              verdict = this.rebalanceCoordinator.takeVerdict()
              continue
            }
            const typed =
              error instanceof KafkaJSRebalanceListenerError ||
              error instanceof KafkaJSRebalanceNotConvergedError ||
              error instanceof KafkaJSNumberOfRetriesExceeded ||
              heartbeatFatal ||
              isJoinDeadline(error)
            const outcome = typed ? error : new KafkaJSNonRetriableError(error, { cause: error })
            if (sameVerdictError && typeof resolvedVerdict.fatal === 'boolean') {
              markMembershipCrashFatal(outcome, resolvedVerdict.fatal)
            }
            bail(outcome)
            return true
          }
        }
      }

      /**
       * Ends the attempt with the run's claimed lookup failure (`claimLookupFailure`), whichever
       * error the round's work met: no handler or loop error can outrank, ride out or count it.
       * A fatal membership verdict waiting beside it is recovered first and keeps its veto.
       * @returns {Promise<boolean>} true when the attempt ended
       */
      const endOnLookupFailure = async () => {
        const failure = this.claimLookupFailure()
        if (!failure) return false
        if (this.rebalanceCoordinator.hasFatalVerdict()) {
          await recover(this.rebalanceCoordinator.takeVerdict())
        } else {
          bail(failure)
        }
        return true
      }

      /**
       * The attempt's check after each await that can outlast a stop: a stopped, retired or force
       * stopped run ends it quietly, a refused assignment and the run's lookup failure end it.
       * @returns {Promise<boolean>} true when the attempt ended
       */
      const checkpoint = async () => {
        if (this.refusalForced || this.stopRequested || this.retirement) return true
        if (this.refusal.error) {
          bail(this.refusal.error)
          return true
        }
        return endOnLookupFailure()
      }

      if (await endOnLookupFailure()) return
      const coordinator = this.rebalanceCoordinator
      const waiting = coordinator.takeVerdict()
      if (waiting) {
        await recover(waiting)
        return
      }

      this.roundHandlerFailures = []
      this.roundLoopErrors = []
      this.roundFetchVerdict = null
      let handlers
      let drainedFetchVerdict
      let failure = null
      try {
        let failed = false
        let caught = null
        try {
          this.pollTimer.reset()
          await this.fetchManager.start()
        } catch (error) {
          failed = true
          caught = error
        }
        if (caught?.name === 'KafkaJSNoBrokerAvailableError') {
          try {
            // A stop or a rebalance may have come meanwhile, so the attempt starts over.
            if (await this.recoverNodes()) return true
          } catch (error) {
            caught = error
          }
        }
        handlers = this.roundHandlerFailures
        drainedFetchVerdict = this.roundFetchVerdict
        if (!handlers?.length) this.handlerRetryDelay = 0
        if (this.refusalForced || this.stopRequested || this.retirement) return
        if (this.refusal.error) return bail(this.refusal.error)
        if (!handlers) return
        if (failed) failure = this.selectRoundLoopError(caught)
      } finally {
        this.roundHandlerFailures = null
        this.roundLoopErrors = null
        this.roundFetchVerdict = null
      }

      if (await endOnLookupFailure()) return
      const pending = coordinator.takeVerdict()
      const group = this.consumerGroup
      // Freeze the selected failure's pre-recovery disposition before awaiting foreground recovery,
      // so an independent terminal error remains visible after recovery replaces ownership.
      const selectedFetchVerdict =
        failure && coordinator.classify(failure.error, REBALANCE_PATHS.FETCH)
      let fetchVerdict = selectedFetchVerdict
      if (
        drainedFetchVerdict &&
        !isObsoleteVerdict(group.ownership, drainedFetchVerdict) &&
        !coordinator.isStaleGenerationVerdict(drainedFetchVerdict)
      ) {
        fetchVerdict = fetchVerdict
          ? coordinator.mergeVerdict(fetchVerdict, drainedFetchVerdict)
          : drainedFetchVerdict
      }
      let verdict = fetchVerdict ? coordinator.mergeVerdict(pending, fetchVerdict) : pending
      const independent = []
      for (const delivery of handlers) {
        const disposition = handlerRebalanceDisposition(delivery.error, pending, group)
        if (!disposition) {
          independent.push(delivery)
        } else if (typeof disposition === 'object') {
          const membership = coordinator.classify(delivery.error, disposition.path)
          if (membership) verdict = coordinator.mergeVerdict(verdict, membership)
        }
      }

      if (verdict && (await recover(verdict))) return
      if (await checkpoint()) return
      if (coordinator.hasFatalVerdict()) {
        await recover(coordinator.takeVerdict())
        return
      }

      const result = this.accountHandlerFailures(independent, verdict)
      if (result.error) return bail(markHandlerCrash(result.error))
      const loopError =
        failure &&
        !selectedFetchVerdict &&
        failure.error !== verdict?.error &&
        !isObsoleteLoopError(failure.error, group)
          ? failure.error
          : null
      const error =
        loopError ??
        (result.outage && !isObsoleteLoopError(result.outage, group) ? result.outage : null)
      const ride = error ? this.rideOutage(error) : undefined

      // The handler round's backoff holds whichever way this attempt ends, so a ridden, counted,
      // or terminal loop error never outpaces the handler failures' delay.
      if (result.delay !== undefined)
        await this.waitForHandlerRetry(Math.max(result.delay, ride ?? 0))
      else if (ride !== undefined) await sleep(ride)
      if (await checkpoint()) return
      // A fatal membership answer that arrived during the wait outranks every loop error.
      if (coordinator.hasFatalVerdict()) {
        await recover(coordinator.takeVerdict())
        return
      }
      if (ride !== undefined) return true
      // Membership can renew during the wait (for example, a background cooperative SyncGroup
      // accepting); recheck membership-dependent errors before bailing or spending a Fetch retry.
      const activeError = error && !isObsoleteLoopError(error, group) ? error : null
      if (
        activeError?.name === 'KafkaJSNotImplemented' ||
        activeError?.name === 'KafkaJSNoBrokerAvailableError'
      ) {
        return bail(activeError)
      }
      if (activeError) {
        this.logger.debug('Error while scheduling fetch manager, trying again...', {
          groupId: group.groupId,
          memberId: group.memberId,
          error: activeError.message,
          stack: activeError.stack,
          retryCount,
          retryTime,
        })
        throw activeError
      }

      const queued = coordinator.takeVerdict()
      if (queued) await recover(queued)
    }

    this.fetchRetrier(async (bail, retryCount, retryTime) => {
      while (await attempt(bail, retryCount, retryTime));
    })
      .then(() => {
        this.scheduleFetchManager()
      })
      .catch(async (e) => {
        if (this.refusalForced) return
        // consuming must be false before onCrash runs, or waitForConsumer() inside the
        // onCrash -> disconnect() -> stop() chain would await a CONSUMING_STOP that can only
        // be emitted after onCrash itself returns (deadlock). running, however, must stay
        // true until onCrash is done: onCrash's own stop() call needs it true to actually
        // stop the fetch manager and send LeaveGroup, instead of treating the runner as
        // already stopped and skipping both.
        this.consuming = false
        this.disarmFatal()
        this.clearHandlerRetries()

        try {
          await this.onCrash(e)
        } catch (crashHandlerError) {
          // onCrash owns the CRASH event; if it still throws there is nothing left to notify
          // with, so at least make the failure visible instead of an unhandled rejection.
          this.logger.error('Crash handler failed', {
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            error: describeThrown(crashHandlerError),
            cause: e.message || e,
          })
        } finally {
          this.running = false
          // A crashed runner is done: nothing will call `stop()` on it if the crash handler
          // decided not to, and its heartbeat handle is not unref'd, so it would keep the whole
          // cluster graph alive. A restart builds a new runner and arms its own.
          this.heartbeatManager.shutdown()
          this.pollTimer.stop()
        }
      })
  }

  /**
   * The one place a rebalance discards or auto-commits.
   *
   * LOST means the generation or member id the offsets belong to no longer exists, so committing
   * them would fail forever; REVOKED means the generation is still good and a final commit is
   * allowed. A fenced static member does both halves of LOST and then dies: rejoining under a
   * fresh member id would walk straight back into the same fencing loop.
   *
   * @param {import('./rebalanceCoordinator').Verdict|Error} verdictOrError
   * @param {{ retryCount: number, retryTime: number }} [retryJoin] the foreground retry step
   * @returns {Promise<void>}
   * @throws {Error} `e` itself for a fenced member, and for anything that is not a rebalance
   */
  async handleRebalanceError(verdictOrError, retryJoin = false, terminal = null) {
    const verdict = this.toVerdict(verdictOrError)

    if (
      isObsoleteVerdict(this.consumerGroup.ownership, verdict) ||
      this.rebalanceCoordinator.isStaleGenerationVerdict(verdict)
    ) {
      this.logger.debug('Ignoring a lost-membership answer for a generation already left', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        error: verdict.error.message,
      })

      return
    }

    const lost = verdict.kind === 'lost'
    if (lost) {
      const ownership = this.consumerGroup.ownership
      ownership?.lose(verdict.error, verdictOwnership(verdict) ?? ownership.token(), verdict)
      if (this.consumerGroup.kind === 'consumer') {
        this.rebalanceCoordinator.retireRound(verdict)
        await this.rebalanceCoordinator.idle()
      }
    }

    if (lost) {
      // The heartbeat response handler is the only thing that moves the membership state machine
      // on its own; a fencing learned on the commit or the fetch path has to be told. Idempotent,
      // because the same fencing can arrive on two paths at once. A no-op under classic.
      if (Object.hasOwn(verdict, 'fatal')) {
        this.consumerGroup.onMembershipError(verdict.error, verdict)
      } else {
        this.consumerGroup.onMembershipError(verdict.error)
      }
    }

    const stopsTheWorld =
      lost || (verdict.kind === 'revoked' && this.consumerGroup.rebalanceProtocol() !== COOPERATIVE)

    if (!stopsTheWorld) {
      return this.resolveRebalanceVerdict(verdict, retryJoin, terminal)
    }

    if (this.rebalanceHooks) {
      // A listener's round prepares itself under its own budget: a loss dispatches the lost
      // callback without waiting for handlers, an eager revoke quiesces before its revoked callback.
      this.quiescing = lost
      try {
        return await this.resolveRebalanceVerdict(
          { ...verdict, membershipNotified: lost },
          retryJoin,
          terminal
        )
      } finally {
        this.quiescing = false
      }
    }

    // Java runs onJoinPrepare between polls, never under a running handler. The round below
    // replaces the offsets, so anything a handler resolves after that point lands in a manager
    // that is about to be discarded - and is re-delivered. Stopping the world first is what makes
    // the discard/auto-commit below see everything the handlers actually processed, and nothing
    // they had not.
    //
    // Neither await can wait on its own caller: `stop()` is latching and idempotent, and a
    // handler that threw the error being handled here has already returned.
    this.quiescing = true

    try {
      await this.watchHandlerWait(async () => {
        await this.fetchManager.stop()
        await this.waitForHandlers()
      })

      return await this.resolveRebalanceVerdict(
        { ...verdict, membershipNotified: lost },
        retryJoin,
        terminal
      )
    } finally {
      this.quiescing = false
    }
  }

  /**
   * Normalises whatever reached `handleRebalanceError` into a verdict.
   *
   * A verdict raised by a path that knows why it is rebalancing - a stale assignment, say -
   * carries a `kind` and a `reason` the error itself does not have, and re-deriving them from the
   * error would lose both. An error arriving on its own is classified as it always was.
   *
   * @private
   * @param {import('./rebalanceCoordinator').Verdict|Error} input
   * @returns {{ kind: string|null, reason: string|null, error: Error }}
   */
  toVerdict(input) {
    if (input && input.kind && input.error) {
      return input
    }

    const classified = this.rebalanceCoordinator.classify(input, REBALANCE_PATHS.FETCH)

    return (
      classified || {
        kind: null,
        reason: rebalanceReason(input, { kind: this.consumerGroup.kind }),
        error: input,
      }
    )
  }

  /**
   * The verdict half of `handleRebalanceError`: discard or auto-commit, then rejoin.
   * @private
   * @param {{ kind: string|null, reason: string|null, error: Error }} verdict
   * @returns {Promise<void>}
   * @throws {Error} the verdict's error for a fenced member, and for anything that is not a
   *   rebalance
   * @param {{ retryCount: number, retryTime: number }} [retryJoin] the foreground retry step
   */
  async resolveRebalanceVerdict(verdict, retryJoin, terminal = null) {
    const { kind, reason, error: e, membershipNotified = false } = verdict
    if (this.retirement) return
    const ownership = this.consumerGroup.ownership
    if (isObsoleteVerdict(ownership, verdict)) return
    const token = verdictOwnership(verdict)
    const runRound = (kind) =>
      retryJoin
        ? this.rebalanceCoordinator.runRound(reason, kind, retryJoin)
        : this.rebalanceCoordinator.runRound(reason, kind)
    if (kind === 'lost') {
      ownership?.lose(e, token ?? ownership.token(), verdict)
      if (!membershipNotified) {
        if (Object.hasOwn(verdict, 'fatal')) {
          this.consumerGroup.onMembershipError(e, verdict)
        } else {
          this.consumerGroup.onMembershipError(e)
        }
      }
      this.logger.error('Membership lost, discarding uncommitted offsets and re-joining', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        error: e.message,
      })

      this.consumerGroup.discardUncommittedOffsets()

      // A fatal membership error must never rejoin: an unsupported assignor, an invalid regex, a
      // duplicate instance id, a group at capacity, a revoked group ACL or a malformed request
      // would loop straight back into itself. Using `isFatalVerdict` preserves the bounded
      // attribution resolved at classification so recovery cannot disagree with `classify`.
      if (this.rebalanceCoordinator.isFatalVerdict(verdict)) {
        ownership?.abandon(e, token ?? ownership.token(), verdict)
        this.rebalanceCoordinator.abandon('lost')
        if (terminal) terminal.verdict = verdict
        throw e
      }

      if (isUnknownMemberId(e)) {
        // Only an unrecognized member id needs a fresh one. A stale generation
        // (ILLEGAL_GENERATION) does not invalidate the member id itself, so keep it and avoid an
        // extra MEMBER_ID_REQUIRED round-trip.
        const revision = verdictMembership(verdict)
        this.consumerGroup.forgetMemberId(revision ?? undefined)
      }

      await runRound('lost')
      return
    }

    if (kind === 'revoked') {
      this.logger.warn('The group is rebalancing, re-joining', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        error: e.message,
      })

      try {
        if (!(this.rebalanceHooks && this.consumerGroup.rebalanceProtocol() !== COOPERATIVE)) {
          await this.autoCommitOffsets(null)
        }
      } catch (error) {
        const failure = this.rebalanceCoordinator.classify(error, REBALANCE_PATHS.OFFSET_COMMIT)
        if (failure?.kind === 'lost') {
          return this.resolveRebalanceVerdict(failure, retryJoin, terminal)
        }
        this.logger.warn('Pre-rebalance offset commit failed; rejoining anyway', {
          error: error.message,
        })
      }
      if (ownership?.lost(ownership.token())) {
        const refusal = ownership.refusal(ownership.token())
        const queued =
          this.rebalanceCoordinator.verdict?.error === refusal.cause
            ? this.rebalanceCoordinator.verdict
            : null
        return this.resolveRebalanceVerdict(
          queued ?? {
            kind: 'lost',
            reason: 'lost',
            error: refusal,
            sentOwnership: ownership.token(),
          },
          retryJoin,
          terminal
        )
      }
      await runRound('revoked')
      return
    }

    if (terminal) terminal.verdict = verdict
    throw e
  }

  /**
   * Stop the runner: halt fetching, wait for in-flight processing, then leave the group.
   *
   * By default, under the classic protocol, a static member (`groupInstanceId` set) keeps its
   * group slot across a normal shutdown (KIP-345: Java gates this the same way via
   * `AbstractCoordinator.shouldSendLeaveGroupRequest = LEAVE_GROUP || isDynamicMember()`), so no
   * LeaveGroup is sent for it. Under the consumer protocol a static member leaves by default with
   * the static leave epoch (-2), so the coordinator can hand its partitions to a returning
   * instance without waiting.
   *
   * The stop of a run that refused assignments ended (`RefusalEpisode`: its wait passed, a join
   * ended on a refused JoinGroup answer, or the leader's own assigner wrote an unusable assignment)
   * leaves by default under the classic protocol, a static member included, so the rest of the
   * group takes its partitions at once; the leave is sent once and sends nothing without a member id.
   *
   * `options.leaveGroup` overrides the default (KIP-1092): `true` removes the member from the
   * group at once, `false` keeps it there until its session expires, `undefined` is the default.
   * Every value but `undefined` goes to the group's own `leave`, which knows what it means for its
   * protocol.
   *
   * After the close callback a classic member makes one eligible final automatic commit, tells the
   * assigners once to forget their state (an assigner's failure is logged), then leaves. Every
   * awaited stage runs under one operation: a close deadline ends the wait, skips
   * the stages that did not start and refuses the write of the ones that are queued. A stop
   * requested before the run started only latches, so that start joins nothing. A stop that finds
   * the run retired by a close deadline that had already passed also only latches; the next run
   * then clears the assigners, as after a stop that a deadline cuts.
   *
   * @param {{ leaveGroup?: boolean }} [options]
   * @param {import('./groupProtocol/interface').ConsumerOperation} [operation] the close that owns
   *   this stop; its deadline and identity bound every stage, none when the stop waits naturally
   * @returns {Promise<void>} resolves also when the close deadline ended the stages
   */
  async stop(options, operation) {
    if (this.terminated) return this.drainTerminated(operation)
    if (!this.running) {
      this.latchStop()
      this.consumerGroup.releaseCoordinatorLease?.()
      return
    }

    // Published before the first diagnostic, so a close a log sink starts can retire it. The stages
    // get their own scope within the close's budget, so a terminal stop can end them alone; at the
    // deadline the close itself expires first.
    const scope = (this.stopScope = new ConsumerOperation({
      deadlineAt: operation?.deadlineAt,
      guard: () => operation?.guard() ?? null,
      onTimeout: () => operation.guard(),
    }))
    this.stopClose = operation ?? null
    const unlink = operation?.register((error) => scope.retire(error))
    this.logger.debug('stop consumer group', {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
    })

    const closing = this.rebalanceHooks ? this.closeEpisode() : null
    this.latchStop()
    // A LeaveGroup that never reached the coordinator costs the whole session timeout before the
    // group reassigns, so a failure is logged, not swallowed. A close deadline is the caller's own
    // bound, reported by the close, not an error of the stop.
    const failed = (e) => {
      if (scope.guard()) return
      this.logger.error('Error while stopping the consumer group', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        error: describeThrown(e),
      })
    }

    try {
      // The fetch layer goes first: with `running` already false every fetch returns [] without
      // awaiting anything, so a fetcher left spinning would resolve in microtasks only and starve
      // the event loop the background round needs to make progress on the wire.
      if (!this.refusalForced) {
        await scope.wait(() => this.watchHandlerWait(() => this.fetchManager.stop(), scope))
      }
      // Fetch sessions close only once no fetcher can still send, and within this close's budget.
      await scope.wait(() =>
        this.consumerGroup.closeFetchSessions({
          deadlineAt: scope.deadlineAt,
          guard: scope.guard,
        })
      )
      // A background cooperative round must finish before LeaveGroup, or its JoinGroup would
      // re-register a member this runner has just left. Bounded by the current round, which is
      // the property waitForConsumer() already has. Nothing in that round re-arms the fetch
      // manager, so stopping it first cannot strand the round.
      await scope.wait(() =>
        this.rebalanceCoordinator.idle().catch((error) => {
          if (error !== this.refusal.error) throw error
        })
      )
      await scope.wait(() => this.waitForConsumer(scope))
      this.disarmFatal()
      if (closing) await scope.wait(() => this.invokeCloseHook(closing, scope))

      await this.commitFinalOffsetsContained(scope)
      scope.check()

      // The stop's one clear: a classic leave forgets only the member id, and an assigner that
      // throws here does not keep the member from leaving.
      try {
        this.clearAssignersOnce()
      } catch (e) {
        failed(e)
      }

      // KIP-345's "a static member sends no LeaveGroup" is a CLASSIC rule. A KIP-848 member tells
      // the coordinator it is gone by default; the protocol picks epoch -1 or -2 from
      // `groupInstanceId`. A run its refused assignments ended leaves by default, static or not,
      // so the rest of the group takes its partitions at once.
      // @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
      const leaveGroup = options?.leaveGroup ?? (this.refusal.error ? true : undefined)
      if (
        leaveGroup === undefined &&
        this.consumerGroup.kind === 'classic' &&
        this.consumerGroup.groupInstanceId
      ) {
        // An assigner callback can end the run.
        scope.check()
        this.consumerGroup.forgetMemberId()
      } else {
        await scope.wait(() => this.consumerGroup.leave({ leaveGroup, operation: scope }))
      }
    } catch (e) {
      // The shutdown continues either way: the runner is already stopped by this point.
      failed(e)
    } finally {
      this.disarmFatal()
      this.consumerGroup.retireAcquisitions?.()
      this.consumerGroup.releaseCoordinatorLease?.()
      unlink?.()
      scope.finish()
    }
    // A terminal stop that ended these stages takes the stop over, under the same close.
    if (this.terminated) await this.drainTerminated(operation)
  }

  /**
   * The stop of a run `terminate` ended: waits, under the stop's scope, for the fetch manager, the
   * rebalance chain and the running handlers, then clears the assigner state unless the stop it
   * took over already did. It closes no fetch session, calls no close callback, commits nothing
   * and does not leave the group. A close
   * deadline, also one that passed before this stop began, ends the wait. A stage that fails is
   * logged and the next one still runs, so the stop always settles and the run can be uninstalled.
   * @private
   * @param {ConsumerOperation} [operation] the close that bounds the drain
   * @returns {Promise<void>} resolves also when a stage failed
   */
  async drainTerminated(operation) {
    const scope = (this.stopScope = operation ?? new ConsumerOperation())
    if (this.stopRetired) scope.retire(this.stopRetired)
    const failed = (error) =>
      this.logger.error('Error while draining the consumer group', {
        groupId: this.consumerGroup.groupId,
        error: describeThrown(error),
      })
    try {
      for (const stage of [
        () => this.watchHandlerWait(() => this.fetchManager.stop(), scope),
        () => this.rebalanceCoordinator.idle(),
        () => this.watchHandlerWait(() => this.waitForHandlers(scope), scope),
      ]) {
        await scope.wait(stage).catch((error) => scope.guard() || failed(error))
      }
      this.clearAssignersOnce()
    } catch (error) {
      failed(error)
    } finally {
      this.terminated = false
      this.consumerGroup.releaseCoordinatorLease?.()
      if (!operation) scope.finish()
    }
  }

  /**
   * Tells the assigners to forget their retained state, once per run: marked before their
   * callbacks run, so a terminal stop a callback starts does not clear them a second time.
   * @private
   * @returns {void}
   * @throws {*} the first assigner's failure
   */
  clearAssignersOnce() {
    if (this.assignersCleared) return
    this.assignersCleared = true
    this.assignersOwed = false
    this.consumerGroup.clearAssignerState()
  }

  /**
   * Ends this run for good with `error`, as a forced close does, and reports `error` once as its
   * crash: no fetch, commit, heartbeat, rebalance or LeaveGroup follows, and the crash cleanup's
   * stop waits for running handlers before the crash is reported. A stop already in progress is
   * taken over: its stages end and it drains instead, within its close's deadline, which only that
   * close's own expiry ends. A run already retired keeps its first cause; a pending fatal heartbeat
   * answer wins and is reported by its own forced claim. A crash handler that throws or rejects
   * is logged.
   * @param {Error} error the reason the run ends, reported unwrapped through `CRASH`
   * @returns {void}
   */
  terminate(error) {
    if (this.retirement) return
    const ownership = this.consumerGroup.ownership
    ownership?.abandon(error, ownership.token())
    if (this.fatal && !this.fatal.claimed) return this.retire(error)
    this.terminated = true
    this.retire(error)
    this.rebalanceCoordinator.runInternal(() =>
      new Promise((resolve) => resolve(this.onCrash(error))).catch((failure) =>
        this.logger.error('Crash handler failed', {
          groupId: this.consumerGroup.groupId,
          error: describeThrown(failure),
          cause: error.message,
        })
      )
    )
  }

  /**
   * The synchronous half of a stop, run once: refuses new batches, ends the inter-round yield and
   * the heartbeat and poll timers, retires the run's idle state and rounds and clears a waiting
   * verdict. A stop that finds no running run still latches, so a start in flight joins nothing.
   * @private
   * @returns {void}
   */
  latchStop() {
    if (this.stopLatched) return
    this.stopLatched = true
    this.stopRequested = true
    this.running = false
    this.clearHandlerRetries()
    this.lookupRefusals.clear()
    // Ends the inter-round yield at once, so a chain waiting one out does not hold this stop open.
    this.rebalanceCoordinator.notifyStopRequested()
    this.refusal.close()
    // Before the manager is stopped, deliberately: a join waiting on its first heartbeat response
    // is only retried by the chain this next line cancels, so the rejection has to be in flight
    // first or `idle()` never resolves.
    this.consumerGroup.onStopRequested()
    // Latched, not merely cancelled: the rebalance chain awaited by `stop` can still reach
    // `requestTick()` through an acknowledgement or a coordinator move, and a chain armed there
    // would outlive LeaveGroup and hold the event loop open after `disconnect()` resolved.
    this.heartbeatManager.shutdown()
    this.pollTimer.stop()
    this.rebalanceCoordinator.clearVerdict()
  }

  /**
   * Retires this run for good when its close deadline or its fatal deadline passes: claims an
   * accepted fatal answer for the crash report, latches the stop, ends the close of a stop in
   * progress so it unwinds (for `terminate`, only that stop's stages, so it can drain within the
   * close's deadline), and refuses every later commit, heartbeat and hook wait of the run, so
   * a handler or callback that outlives it changes nothing. Also stops the fetch manager, which
   * never rejects: the close's own stop never reaches it once its deadline has passed, and with
   * `running` false every fetch returns [] in microtasks, so a fetcher left running would spin on
   * `setImmediate` for the life of the process.
   * Synchronous and idempotent; application promises are left as they are. A later call, such as
   * a forced close's, keeps the first reason and only ends the stop in progress: an ordinary drain
   * waits for handlers, and a close deadline cuts that wait.
   * @param {Error} error the first terminal reason, or a later one that ends the stop in progress
   * @returns {void}
   */
  retire(error) {
    if (this.retirement) {
      this.stopRetired ??= error
      this.stopScope?.retire(error)
      return
    }
    this.retirement = error
    this.claimFatal()
    this.latchStop()
    this.consumerGroup.retireAcquisitions?.()
    // A terminal stop ends only the stop's stages, which then drain within the close's budget.
    ;(this.terminated ? this.stopScope : (this.stopClose ?? this.stopScope))?.retire(error)
    this.consumerGroup.retireCoordinatorLookup(error)
    this.consumerGroup.retireFetchSessions()
    this.fetchManager.stop()
    for (const check of this.hookWaiters || []) check()
  }

  /**
   * Captures, before the stop latches, the assignment a listener's close callback names, once per
   * run: the stop and a forced fatal claim share it, so the callback runs at most once. Whether
   * that callback is lost or revoked is decided only when it runs, after any round has settled.
   * @private
   * @returns {{ previous: Array<import('../../types').TopicPartitions>, invoked?: boolean }}
   */
  closeEpisode() {
    return (this.episode ??= {
      previous: this.refusalLostDispatched ? [] : this.consumerGroup.assigned(),
    })
  }

  /**
   * Calls the revoked callback for a close whose membership is intact, or the lost callback for one
   * whose membership is already lost, once per episode and only for a nonempty assignment, before the final
   * commit and leave. A round still joining when the stop began does not make the close lost: the
   * stop waits for it, and Java reads its own rebalance state only after a poll has finished. The
   * callback shares the group's rebalance timeout and runs outside the stop requester's handler and
   * callback context; a failure is logged and the close goes on.
   * @private
   * @param {{ previous: Array<import('../../types').TopicPartitions>, invoked?: boolean }} episode
   * @param {import('./groupProtocol/interface').ConsumerOperation} [operation] the close that owns
   *   the callback: its deadline shortens the rebalance timeout, its retirement expires the callback
   * @returns {Promise<void>} always resolves
   */
  async invokeCloseHook(episode, operation) {
    const { previous } = episode
    if (episode.invoked || previous.length === 0) return
    episode.invoked = true
    const group = this.consumerGroup
    const { ownership } = group
    const lost = Boolean(ownership?.lost(ownership.token()))
    const deadlineAt = Math.min(
      performance.now() + group.rebalanceTimeout,
      operation?.deadlineAt ?? Infinity
    )
    let retired = null
    const round = {
      run: {},
      roundDeadlineAt: deadlineAt,
      guard: () =>
        retired ||
        operation?.guard() ||
        (performance.now() >= deadlineAt ? consumerStoppingError() : null),
      retire: (error) => {
        retired ||= error
      },
      wait: (work) => work(),
    }
    const unregister =
      operation?.register((error) => {
        round.retire(error)
        group.rebalanceHooks.retire({ run: round.run }, error)
      }) ?? (() => {})
    try {
      // Whoever requested the stop, a handler or another callback, the close callback runs on its
      // own authority: it must neither inherit nor be refused by the requester's identity.
      await handlerContext.run(null, () =>
        RebalanceHooks.outside(() =>
          group.invokeHook(
            round,
            lost ? 'onPartitionsLost' : 'onPartitionsRevoked',
            previous,
            group.hookIdentity(round, previous)
          )
        )
      )
      const failure = group.takeListenerFailure(round)
      if (failure) throw failure
    } catch (error) {
      this.logger.error('Rebalance callback failed while closing', {
        groupId: group.groupId,
        memberId: group.memberId,
        error: describeThrown(error),
      })
    } finally {
      unregister()
      round.retire(consumerStoppingError())
      group.rebalanceHooks.retire({ run: round.run }, consumerStoppingError())
    }
  }

  /**
   * Resolves once the fetch loop has finished.
   * @param {import('./groupProtocol/interface').ConsumerOperation} [operation] the close that owns
   *   the wait: its retirement removes this wait's listener, so none outlives a forced close
   * @returns {Promise<void>}
   */
  waitForConsumer(operation) {
    return new Promise((resolve) => {
      if (!this.consuming) {
        return resolve()
      }

      this.logger.debug('waiting for consumer to finish...', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      })

      let unregister = () => {}
      const done = () => {
        unregister()
        this.off(CONSUMING_STOP, done)
        resolve()
      }
      this.on(CONSUMING_STOP, done)
      if (operation) unregister = operation.register(() => this.off(CONSUMING_STOP, done))
    })
  }

  /**
   * The user-facing heartbeat, shared with the timer through the group's own promise.
   *
   * It classifies and routes, and does no offset work: that belongs to `handleRebalanceError`,
   * which is reached once per rebalance. Under cooperative rebalancing a revocation RESOLVES
   * instead of throwing, so the error never reaches the worker, the fetcher or the fetch manager's
   * own teardown - which is the whole point of not stopping the world. It marks the error's request
   * class as `heartbeat` and resolves a cooperative classic member's `NOT_COORDINATOR` while the
   * heartbeat outage is absorbed.
   *
   * The runner owns the heartbeat outage clock. A classic or manual call ends it whenever the group
   * heartbeat resolves, including a call the interval gate holds back; the classic timer's calls
   * go straight to the group and leave it alone. Under the consumer protocol the handler and the
   * timer share one exchange, which ends it through {@link Runner#heartbeatAccepted} once, on a
   * success the live run accepted.
   *
   * A call the group reports idle (classic or consumer protocol, none in flight, none due) skips
   * the group call and only ends a classic outage, as the group call would have: the eachMessage
   * loop pays one check per message (`loopHeartbeat`).
   * A group without the probe always gets the call.
   *
   * The fetch loop's own call (`loop`) is admitted before and after (`admitWork`), and reports a
   * refused lookup only through that admission: a refusal its exchange dropped as stale, or gave
   * to a waiting join, ends nothing there. The handler's `heartbeat()` rejects with it.
   * @param {boolean} [loop=false] whether the fetch loop itself is calling
   * @returns {Promise<void>}
   * @throws {Error} the retirement reason, the run's lookup failure (`loop` only), or the
   *   heartbeat's classified error
   */
  async heartbeat(loop = false) {
    if (loop) this.admitWork()
    if (this.retirement) throw this.retirement
    // Stop ends ordinary heartbeats; eligible commits retain their own coordinator lookup.
    if (!this.running) return
    // Inside a join window the round's own requests and the heartbeat manager's timer, re-armed by
    // the JoinGroup answer, keep the membership alive; the handler path sends none, so it never
    // waits behind the round's JoinGroup or SyncGroup. The gate cannot tell it from the timer's
    // beat, whose request it shares, so this is the one caller-side check (`JoinWindow`); a beat
    // admitted before the window is written before the JoinGroup.
    if (this.consumerGroup.joinWindow?.active) return

    try {
      const interval = this.consumerGroup.heartbeatInterval()
      if (!this.consumerGroup.heartbeatIdle?.(interval)) {
        await this.consumerGroup.heartbeat({
          interval,
          guard: () => this.retirement ?? null,
          onAccepted: (authority, applied) => this.heartbeatAccepted(authority, applied),
          onRefused: (error, authority, joinFailed) =>
            this.noteLookupRefusal(error, authority, joinFailed),
        })
      }
      if (this.consumerGroup.kind !== 'consumer') this.outages.heartbeat.end()
    } catch (e) {
      const verdict = this.rebalanceCoordinator.classify(e, REBALANCE_PATHS.HEARTBEAT)

      if (verdict) {
        this.rebalanceCoordinator.requestRejoin(verdict)
      }

      if (this.consumerGroup.kind === 'consumer' && e.code === 29) return

      if (
        this.consumerGroup.rebalanceProtocol() === COOPERATIVE &&
        ((verdict && verdict.kind === 'revoked') ||
          (this.isClassicNotCoordinator(e) && this.outages.heartbeat.absorbs(e)))
      ) {
        return
      }

      if (loop) {
        this.admitWork()
        if (lookupOutcomeOf(e) === LOOKUP_OUTCOMES.REFUSED) return
      }
      throw this.markOwnRequest(stampHeartbeat(e, this.consumerGroup.ownership), 'heartbeat')
    }
    if (loop) this.admitWork()
  }

  /**
   * `heartbeat(true)` for the per-message loop, without a promise when it would do nothing: a
   * live run outside a join window whose group reports the heartbeat idle runs the same admission
   * checks and outage end synchronously and returns undefined. Any other case, and a probe that
   * throws, is `heartbeat(true)` itself, so its classification is unchanged.
   * @returns {Promise<void>|undefined} the heartbeat's promise, or undefined when it was idle
   * @throws {Error} the run's lookup failure (`admitWork`), as `heartbeat(true)` rejects with it
   */
  loopHeartbeat() {
    const group = this.consumerGroup
    if (!this.running || this.retirement || group.joinWindow?.active || !this.heartbeatIsIdle()) {
      return this.heartbeat(true)
    }
    this.admitWork()
    if (group.kind !== 'consumer') this.outages.heartbeat.end()
    this.admitWork()
    return undefined
  }

  /**
   * @private
   * @returns {boolean} whether the group reports a heartbeat call idle now; false when it has no
   *   probe or the probe throws, so the caller makes the call and classifies what it throws
   */
  heartbeatIsIdle() {
    const group = this.consumerGroup
    try {
      return group.heartbeatIdle?.(group.heartbeatInterval()) === true
    } catch {
      return false
    }
  }

  /**
   * A heartbeat answered with success: its shared exchange calls this once, before either waiting
   * caller resumes, whether the handler or the timer started it. Under the consumer protocol it
   * ends the heartbeat outage; a classic member's outage clock keeps its own rule (see
   * `heartbeat`). An answer the membership applied also ends that membership's held lookup refusal,
   * unless the loop already claimed it, and its log episode.
   * @private
   * @param {import('./lookupRefusals').MembershipIdentity} authority the membership it was sent under
   * @param {boolean} applied whether the membership took the answer: false for one it ignored, or
   *   one answered after the membership was replaced
   * @returns {void}
   */
  heartbeatAccepted(authority, applied) {
    if (this.consumerGroup.kind === 'consumer') this.outages.heartbeat.end()
    if (!applied) return
    this.lookupRefusals.accept(authority)
    if (!this.lookupRefusals.pending && !this.lookupFailure) this.consumerGroup.idleWait.resume()
  }

  /**
   * Whether a classic member's heartbeat was answered `NOT_COORDINATOR`. A cooperative classic
   * member's callback resolved on it when it was a revocation, and still does now that the member
   * looks the coordinator up again instead of rejoining, while its heartbeat outage lasts less than
   * the session timeout.
   * @private
   * @param {Error} error
   * @returns {boolean}
   */
  isClassicNotCoordinator(error) {
    return (
      (this.consumerGroup.kind || 'classic') === 'classic' &&
      error.code === NOT_COORDINATOR &&
      lookupOutcomeOf(error) === null
    )
  }

  /**
   * Which class of the fetch loop's own requests raised `error`.
   *
   * A handler rethrowing a coordinator outage of this consumer's own request keeps that request's
   * provenance, read from the request's stamp, not from the code: a `NOT_COORDINATOR` (16) or
   * loading answer to its own OffsetCommit rides in the commit class, a 16 answer to its own
   * heartbeat in the heartbeat class. Any other handler error, including the same code from another
   * client, is a handler failure with counted retries under both group protocols.
   * @private
   * @param {unknown} error
   * @returns {'fetch'|'heartbeat'|'commit'|undefined} undefined for other handler errors and for
   *   errors the loop's own requests did not raise
   */
  requestClassOf(error) {
    return resolveOutageTarget(this, error)?.requestClass
  }

  /**
   * Decides whether the loop rides `error` out as an outage of its own requests: the error's
   * request class is one the group protocol rides and its outage still absorbs it. The caller
   * waits the returned delay and tries again. Logs the warning the ride is reported with.
   * @private
   * @param {Error} error
   * @param {number} [nodeId] the failed Fetch broker; inferred from its error in the outer loop
   * @returns {number|undefined} the backoff delay in milliseconds; undefined when the error is not
   *   ridden out, which leaves it to the retrier's counted retries
   */
  rideOutage(error, nodeId = this.fetchNodes.get(error)) {
    const target = resolveOutageTarget(this, error)
    if (
      !target ||
      !this.ridesOutages() ||
      !this.outages[target.requestClass].absorbs(target.error, performance.now(), nodeId)
    ) {
      return undefined
    }

    const delay = this.backoff.initial()
    this.logger.warn('Lost a connection while fetching, trying again', {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
      error: error.message,
      requestClass: target.requestClass,
      delay,
    })
    return delay
  }

  /**
   * Whether a non-handler loop error belongs to the current membership and epoch before foreground
   * recovery runs. A candidate whose attributed ownership was replaced during drain (for example,
   * by a background cooperative apply) or whose membership answer is already obsolete is not
   * eligible. Conflicting status codes in the cause chain break attribution end to end.
   * @private
   * @param {Error} error
   * @returns {boolean}
   */
  isEligibleRoundLoopError(error) {
    const group = this.consumerGroup
    return (
      !hasObsoleteAttributedOwnership(error, group.ownership) && !isObsoleteLoopError(error, group)
    )
  }

  /**
   * Collects eligible non-handler errors of a drained round in arrival order so selection at the
   * end of drain can evaluate candidates against the authority in force once every worker has
   * settled, preserving later candidates that outlive an earlier candidate's ownership.
   * @private
   * @param {Error} error
   * @returns {void}
   */
  recordRoundLoopError(error) {
    if (!this.roundHandlerFailures || !this.roundLoopErrors || !error) return
    if (!this.isEligibleRoundLoopError(error)) return
    if (!this.roundLoopErrors.includes(error)) {
      this.roundLoopErrors.push(error)
    }
  }

  /**
   * Selects the first eligible non-handler loop error at the end of a drained round, before any
   * foreground recovery runs. Scans collected candidates and the caught fallback in order against
   * current authority, skipping any candidate whose authority became obsolete during drain.
   * @private
   * @param {unknown} caught the rejection returned by `fetchManager.start()`
   * @returns {{ error: Error }|null}
   */
  selectRoundLoopError(caught) {
    const candidates = this.roundLoopErrors ? [...this.roundLoopErrors] : []
    if (caught && !caught[HANDLER_DELIVERY] && !candidates.includes(caught)) {
      candidates.push(caught)
    }
    for (const candidate of candidates) {
      if (this.isEligibleRoundLoopError(candidate)) {
        return { error: candidate }
      }
    }
    return null
  }

  /**
   * Decides whether one node's failed Fetch stays on that node's fetcher. It does when the fetch
   * loop would ride the error out (`rideOutage`) and would not first turn it into a rebalance or
   * drop it as an answer for a replaced membership, or find a verdict already waiting. Everything
   * else reaches the loop through the fetch manager, as before. While no handler runs, the wait
   * counts as a poll, as the fetch manager's restart did, so an outage does not expire the poll
   * interval.
   * @private
   * @param {Error} error what a fetcher's Fetch threw
   * @param {number} nodeId the failed broker
   * @returns {number|undefined} the fetcher's backoff delay in milliseconds, or undefined
   */
  fetchRetryDelay(error, nodeId) {
    if (this.requestClassOf(error) === 'fetch') {
      const verdict = this.rebalanceCoordinator.classify(error, REBALANCE_PATHS.FETCH)
      if (verdict) {
        this.recordRoundFetchVerdict(verdict)
        return undefined
      }
    }
    const delay = this.fetchOutageDelay(error, nodeId)
    if (delay === undefined) this.recordRoundLoopError(error)
    return delay
  }

  /**
   * Loads the brokers again when the client knows none. A lost connection meanwhile is an outage of
   * the loop's own Fetch work, as when a fetcher loads metadata.
   * @private
   * @returns {Promise<boolean>} whether the brokers were gone and are known again
   * @throws {Error} what the refresh failed with
   */
  async recoverNodes() {
    try {
      const recovered = await this.consumerGroup.recoverNodes()
      if (recovered) this.outages.fetch.end(undefined)
      return recovered
    } catch (error) {
      throw this.markOwnRequest(error, 'fetch')
    }
  }

  /**
   * Captures an actionable Fetch verdict learned during drain, merging by membership precedence so
   * a later Fetch's fatal or recoverable membership decision is never lost behind an earlier
   * independent Fetch error.
   * @private
   * @param {import('./rebalanceCoordinator').Verdict|null} verdict
   * @returns {void}
   */
  recordRoundFetchVerdict(verdict) {
    if (!this.roundHandlerFailures || !verdict) return
    this.roundFetchVerdict = this.rebalanceCoordinator.mergeVerdict(this.roundFetchVerdict, verdict)
  }

  /**
   * Decides whether a failed Fetch can be retried by its own broker fetcher.
   * @param {Error} error the Fetch failure
   * @param {number} nodeId the broker that failed
   * @returns {number|undefined} the local retry delay, or undefined to end the fetcher
   */
  fetchOutageDelay(error, nodeId) {
    if (this.requestClassOf(error) !== 'fetch') {
      return undefined
    }
    if (
      this.rebalanceCoordinator.hasVerdict() ||
      hasObsoleteAttributedOwnership(error, this.consumerGroup.ownership)
    ) {
      return undefined
    }

    const delay = this.rideOutage(error, nodeId)
    if (delay !== undefined && this.inFlightHandlers === 0) this.pollTimer.poll()
    return delay
  }

  /**
   * Whether the loop retries its own transport/coordinator outage without consuming retries.
   * Classic uses the configured session window. Consumer protocol has no client session window:
   * a learned fence, fatal error, poll expiry or explicit stop still ends or replaces membership.
   * @private
   * @returns {boolean}
   */
  ridesOutages() {
    const kind = this.consumerGroup.kind || 'classic'
    return kind === 'classic' || kind === 'consumer'
  }

  /**
   * Remembers which class of the fetch loop's own requests raised `error` (`fetch`, `heartbeat`),
   * or that it left through a handler (`handler`), so the loop rides out a lost connection only
   * where the client itself made the request. An OffsetCommit's error needs no mark: it carries
   * its own (`isOffsetCommitError`).
   * @private
   * @param {unknown} error
   * @param {'fetch'|'heartbeat'|'handler'} requestClass
   * @returns {unknown} the same error
   */
  markOwnRequest(error, requestClass) {
    if (error !== null && (typeof error === 'object' || typeof error === 'function')) {
      this.requestClasses.set(error, requestClass)
    }
    return error
  }

  /**
   * Carries the visible delivery range with the failure across the fetch workers. Each rejection
   * has its own envelope, even when concurrently failing handlers throw the same error object.
   * Everything it records was read before the handler ran: the batch and its records are the
   * application's to change.
   * @param {Error} error thrown by the handler
   * @param {import('./handlerContext').BatchIdentity} identity the batch identity taken at hand-off
   * @param {string} first first visible offset in this callback
   * @param {string} last last visible offset in this callback
   * @param {boolean} captureDelivery whether the fetch loop owns the rejection
   * @returns {Error} the original failure or the private fetch-loop envelope
   */
  handlerFailure(error, identity, first, last, captureDelivery) {
    this.markOwnRequest(error, 'handler')
    if (!captureDelivery) return error
    const { topic, partition, acquisition, acquireClock } = identity
    const assignmentToken =
      acquisition?.positionChangedAt > acquireClock ? undefined : acquisition?.assignmentToken
    this.roundHandlerFailures?.push({
      topic,
      partition,
      assignmentToken,
      acquireClock,
      first,
      last,
      error,
    })
    const failure = new Error('Handler delivery failed', { cause: error })
    failure[HANDLER_DELIVERY] = true
    return failure
  }

  /**
   * Drops retries whose continuous assignment no longer holds.
   * @returns {void}
   */
  prunePartitionRetries() {
    for (const [key, entry] of this.partitionRetries) {
      if (this.consumerGroup.acquired.get(key)?.assignmentToken !== entry.assignmentToken) {
        this.partitionRetries.delete(key)
      }
    }
  }

  /**
   * Charges independent failures before the loop can sleep or process a later assignment.
   *
   * A failure is charged to the record of the assignment its batch was acquired under. A failure
   * whose position was replaced (seek, reset, recreation) or whose partition is no longer held has
   * no record to charge: it is judged on a fresh budget and stores nothing, so it still crashes
   * when non-retriable or when `retries` is 0, and still backs off otherwise. A coordinator outage
   * the handler propagated from its own client call keeps the loop's outage handling instead.
   * @param {object[]} deliveries handler failures retained through worker drain
   * @param {import('./rebalanceCoordinator').Verdict|null} verdict the recovered verdict
   * @returns {{ error?: Error, delay?: number, outage?: Error }} the highest-priority handler
   *   outcome, the backoff before the next Fetch, and the first propagated coordinator outage when
   *   no verdict was recovered
   */
  accountHandlerFailures(deliveries, verdict) {
    let nonRetriable
    let exhausted
    let delay
    let outage
    const retries = this.retryOptions.retries ?? createRetry.defaults.retries
    const group = this.consumerGroup
    for (const delivery of deliveries) {
      const { topic, partition, assignmentToken, acquireClock, first, last, error } = delivery
      if (handlerRebalanceDisposition(error, verdict, group)) continue
      if (this.requestClassOf(error)) {
        if (!verdict) outage ??= error
        continue
      }
      if (!createRetry.isRetriable(error)) {
        // As the retrier flattens it, so a coordinator lookup outcome stays readable at the crash.
        nonRetriable ??= nonRetriableOver(error)
        continue
      }
      const key = `${topic}|${partition}`
      const current = group.acquired.get(key)
      const owner = current?.positionChangedAt > acquireClock ? undefined : assignmentToken
      const previous = owner === undefined ? undefined : this.partitionRetries.get(key)
      const end = Long.fromValue(last)
      const entry =
        previous !== undefined &&
        previous.assignmentToken === owner &&
        Long.fromValue(first).compare(previous.clearOffset) <= 0
          ? previous
          : undefined
      const retryCount = entry?.retryCount ?? 0
      const retryTime = entry?.retryTime ?? this.backoff.initial()
      if (retryCount >= retries) {
        exhausted ??= new KafkaJSNumberOfRetriesExceeded(error, { retryCount, retryTime })
        continue
      }

      if (owner !== undefined && current?.assignmentToken === owner) {
        this.partitionRetries.set(key, {
          clearOffset: entry && entry.clearOffset.compare(end) > 0 ? entry.clearOffset : end,
          retryCount: retryCount + 1,
          retryTime: this.backoff.next(retryTime),
          assignmentToken: owner,
        })
      }
      delay = Math.max(delay ?? this.handlerRetryDelay, retryTime)
    }
    return { error: nonRetriable ?? exhausted, delay, outage }
  }

  /**
   * Delays the next Fetch for a failed handler round. Stop, retirement, or refusal expiry ends the
   * wait; a verdict queued meanwhile is recovered once it ends.
   * @param {number} delay milliseconds to wait
   * @returns {Promise<void>}
   */
  waitForHandlerRetry(delay) {
    this.handlerRetryDelay = delay
    return new Promise((resolve) => {
      const timer = setTimeout(() => this.cancelHandlerBackoff(), delay)
      this.cancelHandlerBackoff = () => {
        clearTimeout(timer)
        this.cancelHandlerBackoff = null
        resolve()
      }
    })
  }

  /**
   * Releases retry state and any pending wait when this run ends.
   * @returns {void}
   */
  clearHandlerRetries() {
    this.partitionRetries.clear()
    this.roundHandlerFailures = null
    this.roundLoopErrors = null
    this.roundFetchVerdict = null
    this.handlerRetryDelay = 0
    this.cancelHandlerBackoff?.()
  }

  /**
   * @param {import('./batch')} batch the delivered records
   * @param {import('./handlerContext').BatchIdentity} identity the batch identity at hand-off
   * @param {boolean} [captureDelivery] whether to carry the delivery in a failure
   */
  async processEachMessage(batch, identity, captureDelivery) {
    const { topic, partition } = batch
    const authority = this.resolutionAuthority(batch)
    const admission = admissionOf(batch)

    const pause = () => {
      this.consumerGroup.pause([{ topic, partitions: [partition] }])
      return () => this.consumerGroup.resume([{ topic, partitions: [partition] }])
    }
    for (const message of batch.messages) {
      // A lapsed admission stops delivery only: the offsets already resolved stay resolved, and the
      // rest is fetched again once the position is validated at the new leader epoch.
      if (
        !this.running ||
        this.consumerGroup.hasSeekOffset({ topic, partition }) ||
        this.isBatchStale(batch) ||
        !admission.admitted
      ) {
        break
      }

      // Outside the handler's catch: a refused admission is the run's failure, not the handler's.
      this.admitWork()
      const { offset } = message
      try {
        await handlerContext.invoke(identity?.runIdentity, this, this.eachMessage, {
          topic,
          partition,
          message,
          heartbeat: () => this.heartbeat(),
          pause,
        })
      } catch (e) {
        const failure = this.handlerFailure(e, identity, offset, offset, captureDelivery)
        if (!isKafkaJSError(e)) {
          this.logger.error(`Error when calling eachMessage`, {
            topic,
            partition,
            offset,
            stack: e?.stack,
            error: e,
          })
        }

        // In case of errors, commit the previously consumed offsets unless autoCommit is disabled
        await this.commitAfterHandlerError(batch)
        throw failure
      }

      this.resolveBatchOffset(
        batch,
        message.offset,
        message.batchContext ? message.batchContext.partitionLeaderEpoch : -1,
        authority
      )

      // The offset stays resolved - an EAGER quiesce still commits it through
      // `resolveRebalanceVerdict` - but a membership dropped while this message ran cannot carry
      // a heartbeat or a commit of its own.
      if (this.isBatchStale(batch)) {
        break
      }

      const beat = this.loopHeartbeat()
      if (beat) await beat
      const commit = this.autoCommitDelivered(undefined, true)
      if (commit) await commit

      if (this.consumerGroup.isPaused(topic, partition)) {
        break
      }
    }
  }

  /**
   * @param {import('./batch')} batch the delivered records
   * @param {import('./handlerContext').BatchIdentity} identity the batch identity at hand-off
   * @param {boolean} [captureDelivery] whether to carry the delivery in a failure
   */
  async processEachBatch(batch, identity, captureDelivery) {
    const { topic, partition } = batch
    const authority = this.resolutionAuthority(batch)
    const lastFilteredMessage = batch.messages[batch.messages.length - 1]
    // The delivered range, read before the handler can change `batch.messages`.
    const deliveredFirst = batch.messages[0].offset
    const deliveredLast = lastFilteredMessage.offset

    const pause = () => {
      this.consumerGroup.pause([{ topic, partitions: [partition] }])
      return () => this.consumerGroup.resume([{ topic, partitions: [partition] }])
    }

    this.admitWork()
    try {
      await handlerContext.invoke(identity?.runIdentity, this, this.eachBatch, {
        batch,
        resolveOffset: (offset) => {
          parseOffset(offset)

          /**
           * The transactional producer generates a control record after committing the transaction.
           * The control record is the last record on the RecordBatch, and it is filtered before it
           * reaches the eachBatch callback. When disabling auto-resolve, the user-land code won't
           * be able to resolve the control record offset, since it never reaches the callback,
           * causing stuck consumers as the consumer will never move the offset marker.
           *
           * When the last offset of the batch is resolved, we should automatically resolve
           * the control record offset as this entry doesn't have any meaning to the user-land code,
           * and won't interfere with the stream processing.
           *
           * @see https://github.com/apache/kafka/blob/9aa660786e46c1efbf5605a6a69136a1dac6edb9/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L1499-L1505
           */
          const offsetToResolve =
            lastFilteredMessage && isSameOffset(offset, lastFilteredMessage.offset)
              ? batch.lastOffset()
              : offset

          this.resolveBatchOffset(
            batch,
            offsetToResolve,
            batch.leaderEpochAt(offsetToResolve),
            authority
          )
        },
        heartbeat: () => this.heartbeat(),
        /**
         * Pause consumption for the current topic-partition being processed
         */
        pause,
        /**
         * Commit offsets if provided. Otherwise commit most recent resolved offsets
         * if the autoCommit conditions are met.
         *
         * @param {import('../../types').OffsetsByTopicPartition} [offsets] Optional.
         */
        commitOffsetsIfNecessary: async (offsets) => {
          if (offsets) {
            return this.commitOwnedOffsets(offsets, batch)
          }

          // The no-argument form commits on this batch's behalf, so it follows this batch's
          // partition: a handler still running for one a rebalance revoked must not move an
          // offset the new owner controls.
          if (
            this.isBatchStale(batch) ||
            this.consumerGroup.ownership?.refusal(this.consumerGroup.ownership.token())
          ) {
            this.logger.debug('Skipping a commit for a partition this member no longer holds', {
              groupId: this.consumerGroup.groupId,
              memberId: this.consumerGroup.memberId,
              topic,
              partition,
            })

            return
          }

          return this.consumerGroup.commitOffsetsIfNecessary({
            guard: () => this.commitRefusal(undefined, batch),
            refuseHeld: (revoked) => this.heldCommitRefusal(revoked, undefined, batch),
          })
        },
        uncommittedOffsets: () => this.consumerGroup.uncommittedOffsets(),
        isRunning: () => this.running,
        /**
         * Whether a seek made this batch's records stale: one of the partition is queued, or one
         * was admitted after the batch was fetched (`isSought`), which lasts for the batch's life.
         * A revoke or a topic recreation without a seek leaves it false.
         * @returns {boolean}
         */
        isStale: () =>
          this.consumerGroup.hasSeekOffset({ topic, partition }) || this.isSought(batch),
      })
    } catch (e) {
      const failure = this.handlerFailure(
        e,
        identity,
        deliveredFirst,
        deliveredLast,
        captureDelivery
      )
      if (!isKafkaJSError(e)) {
        this.logger.error(`Error when calling eachBatch`, {
          topic,
          partition,
          offset: batch.firstOffset(),
          stack: e?.stack,
          error: e,
        })
      }

      // eachBatch has a special resolveOffset which can be used
      // to keep track of the messages
      await this.commitAfterHandlerError(batch)
      throw failure
    }

    // resolveOffset for the last offset can be disabled to allow the users of eachBatch to
    // stop their consumers without resolving unprocessed offsets (issues/18)
    if (this.eachBatchAutoResolve) {
      const lastOffset = batch.lastOffset()
      this.resolveBatchOffset(batch, lastOffset, batch.leaderEpochAt(lastOffset), authority)
    }
  }

  /**
   * Commits a caller-supplied offsets payload, dropping the partitions this member no longer
   * holds.
   *
   * `eachBatch`'s `commitOffsetsIfNecessary(offsets)` takes a full payload, which may name
   * partitions other than the batch's own - so ownership is decided per partition rather than
   * from the batch. A payload naming only partitions that were revoked commits nothing at all,
   * rather than committing an offset the new owner controls. A partition may be a string, as
   * `uncommittedOffsets()` returns it.
   *
   * A payload with no `topics` list means "commit what is resolved", which the offset manager
   * already keeps free of revoked partitions, so it passes through untouched.
   *
   * The payload is checked and copied before anything else (`checkedCommitTopics`): one invalid
   * offset, or a `topics` that is present but not an array, refuses the whole call, and what is
   * sent is the checked copy.
   *
   * One attempt, with the broker's own error, and without the `running` skip of
   * `Runner#commitOffsets`: the final commit of a graceful shutdown still lands. The calling
   * batch fences it through the guard.
   *
   * @param {import('../../types').OffsetsByTopicPartition} offsets
   * @param {object} batch the calling handler's batch
   * @returns {Promise<void>}
   * @throws {KafkaJSCommitFailedError} when the batch or the membership no longer owns the commit
   * @throws {KafkaJSNonRetriableError} when this consumer has no group: an explicit payload is
   *   group-only; when `topics` is present and not an array; or when an offset of the payload is
   *   not a valid, non-negative offset (nothing is sent)
   */
  async commitOwnedOffsets(offsets, batch) {
    const given = offsets.topics
    if (given !== undefined && !Array.isArray(given)) {
      throw new KafkaJSNonRetriableError('Invalid topics, expected an array')
    }
    const checked = given && checkedCommitTopics(given)
    if (this.consumerGroup.groupId === undefined) {
      throw new KafkaJSNonRetriableError('Consumer groupId must be a non-empty string.')
    }
    const guard = () => this.commitRefusal(undefined, batch)
    const refusal = guard()
    if (refusal) throw refusal
    if (!checked) {
      return this.consumerGroup.commitOffsets(offsets, {
        guard,
        refuseHeld: (revoked) => this.heldCommitRefusal(revoked, undefined, batch),
      })
    }

    const topics = checked
      .map((entry) => ({
        ...entry,
        partitions: entry.partitions.filter(({ partition }) =>
          this.consumerGroup.isAssigned(entry.topic, Number(partition))
        ),
      }))
      .filter(({ partitions }) => partitions.length > 0)

    if (topics.length === 0) {
      this.logger.debug('Skipping a commit for partitions this member no longer holds', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        topics: checked.map(({ topic }) => topic),
      })

      return
    }

    return this.consumerGroup.commitOffsets(
      { ...offsets, topics },
      { guard, refuseHeld: (revoked) => this.heldCommitRefusal(revoked, topics, batch) }
    )
  }

  /**
   * The refusal of a commit the join window holds (`JoinWindow`), checked when the round reveals
   * what it revokes: the commit names a revoked partition, or runs for a batch of one. It is the
   * stale-assignment refusal a commit that outlived its assignment gets.
   * @param {Set<string>} revoked the `topic|partition` keys the round revokes
   * @param {Array<{ topic: string, partitions: Array<{ partition: number|string }> }>} [topics]
   *   the partitions the commit names
   * @param {object|null} [batch] the calling handler's batch
   * @param {number} [token] the membership the commit began under
   * @returns {KafkaJSCommitFailedError|null}
   */
  heldCommitRefusal(revoked, topics = [], batch = null, token = undefined) {
    const named = ({ topic, partitions }) =>
      partitions.some(({ partition }) => revoked.has(`${topic}|${Number(partition)}`))
    if (!(batch && revoked.has(`${batch.topic}|${batch.partition}`)) && !topics.some(named)) {
      return null
    }
    const ownership = this.consumerGroup.ownership
    return stampCommitRefusal(
      new KafkaJSCommitFailedError('The commit outlived its assignment', {
        reason: 'stale-assignment',
      }),
      ownership,
      token ?? ownership?.token()
    )
  }

  /**
   * One fetch round against one broker.
   *
   * @param {number} nodeId
   * @returns {Promise<import('./batch')[]>}
   */
  async fetch(nodeId) {
    if (!this.running) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      })

      return []
    }

    this.admitWork()
    const startFetch = performance.now()

    this.instrumentationEmitter.emit(FETCH_START, { nodeId })

    let batches
    try {
      batches = await this.consumerGroup.fetch(nodeId)
    } catch (e) {
      if (e && typeof e === 'object') this.fetchNodes.set(e, nodeId)
      throw this.markOwnRequest(e, 'fetch')
    }

    this.instrumentationEmitter.emit(FETCH, {
      /**
       * PR #570 removed support for the number of batches in this instrumentation event;
       * The new implementation uses an async generation to deliver the batches, which makes
       * this number impossible to get. The number is set to 0 to keep the event backward
       * compatible until we bump KafkaJS to version 2, following the end of node 8 LTS.
       *
       * @since 2019-11-29
       */
      numberOfBatches: 0,
      duration: Math.floor(performance.now() - startFetch),
      nodeId,
    })

    if (batches.length === 0) {
      // An in-flight Fetch can finish empty after stop. The heartbeat checks the run itself,
      // but this guard also keeps a late fetch from advancing the stopped poll timer.
      if (!this.running) return batches

      // A round that produced nothing is still a poll: an idle consumer must not be evicted for
      // not having handed a handler anything.
      this.pollTimer.poll()
      await this.heartbeat(true)
    } else {
      this.outages.fetch.end(nodeId)
    }

    return batches
  }

  /**
   * Whether a batch has outlived the assignment it was fetched under.
   *
   * Five ways it can: the partition moved to another member, it stayed but the offsets were
   * replaced and the new assignment is already re-fetching the same records, the membership
   * itself was lost (a fence, an unknown member id, a poll-interval overrun), its topic was
   * recreated, so the records belong to the old incarnation, or the partition was sought after
   * the batch was fetched, so its records are no longer at the position the application asked
   * for (`isSuperseded`). Either way,
   * delivering it duplicates records and committing for it moves an offset this member no longer
   * controls. Checked when a batch is picked up AND between messages, because a rebalance can
   * land in the middle of a batch a handler is already working through. A lost membership stops
   * delivery the moment the loss is learned, before its round emits `PARTITIONS_LOST`, as the
   * Java client marks a fenced member's partitions pending revocation so that no buffered record
   * of theirs is returned.
   * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMembershipManager.java
   *
   * @param {import('./batch')} batch
   * @returns {boolean}
   */
  isBatchStale(batch) {
    // An eager rebalance is about to replace the offsets, so a batch the worker picks up while it
    // is being handled would resolve into a manager that is already gone. Waiting for the
    // handlers to go idle is not enough on its own: the queue hands the worker the next batch the
    // instant the current one returns.
    if (this.quiescing) {
      return true
    }

    const ownership = this.consumerGroup.ownership
    if (ownership?.refusal(ownership.token())) {
      return true
    }

    if (
      batch.assignmentEpoch != null &&
      batch.assignmentEpoch !== this.consumerGroup.assignmentEpoch
    ) {
      return true
    }

    if (this.isSuperseded(batch)) return true
    const acquired = this.consumerGroup.acquired?.get(
      batch.ownershipKey || `${batch.topic}|${batch.partition}`
    )
    if (batch.acquireClock != null && acquired && acquired.acquiredAt > batch.acquireClock)
      return true
    return !this.consumerGroup.isAssigned(batch.topic, batch.partition)
  }

  /**
   * Whether a seek of the batch's partition was admitted after the batch was fetched. Once true it
   * stays true. A batch identity without an acquisition is checked against the partition's
   * current one.
   * @param {import('./batch')|object} batch a fetched batch or a handler's batch identity
   * @returns {boolean}
   */
  isSought(batch) {
    if (batch.acquisition !== undefined) return handlerContext.isSought(batch)
    const acquired = this.consumerGroup.acquired?.get(
      batch.ownershipKey || `${batch.topic}|${batch.partition}`
    )
    return batch.acquireClock != null && acquired?.soughtAt > batch.acquireClock
  }

  /**
   * Whether the batch's partition is paused now. A group without `isPaused` (a test double; the
   * consumer group always has it) reads as not paused.
   * @param {import('./batch')} batch
   * @returns {boolean}
   */
  #paused(batch) {
    return this.consumerGroup.isPaused?.(batch.topic, batch.partition) === true
  }

  /**
   * Whether the batch's records were superseded after it was fetched: its topic was deleted and
   * recreated, so they belong to an incarnation this member no longer reads, its partition was
   * sought (`ConsumerGroup#seek`), so they are not at the position the application asked for, or
   * the acquisition it was fetched under ended (revoke, rebuild, end of the run), so a later
   * acquisition of the same partition never revives it (`handlerContext.isSuperseded`).
   * Such a batch is stale for delivery and commits (`isBatchStale`), and its offsets are never
   * resolved (`resolveBatchOffset`): they would move the position away from the new log or the
   * sought offset. A handler already running may finish. Java likewise discards fetched data whose
   * topic id no longer matches, and its `seek` clears the records it already fetched.
   *
   * A batch identity without an acquisition is checked against the partition's current one.
   * @param {import('./batch')|object} batch a fetched batch or a handler's batch identity
   * @returns {boolean}
   */
  isSuperseded(batch) {
    if (batch.acquisition !== undefined) return handlerContext.isSuperseded(batch)
    const acquired = this.consumerGroup.acquired?.get(
      batch.ownershipKey || `${batch.topic}|${batch.partition}`
    )
    return (
      batch.acquireClock != null &&
      acquired !== undefined &&
      (acquired.recreatedAt > batch.acquireClock || acquired.soughtAt > batch.acquireClock)
    )
  }

  /**
   * The authority a handler's offset resolution carries, captured when the handler is created: the
   * offset manager installed then and the batch partition's acquisition cell. The run is this
   * runner. A saved `resolveOffset` may run long after, outside the handler's async context, so
   * the resolution never reconstructs its authority from the current group.
   * @param {import('./batch')} batch
   * @returns {{ manager: object|null, acquisition: object|undefined, key: string }}
   */
  resolutionAuthority(batch) {
    const key = batch.ownershipKey || `${batch.topic}|${batch.partition}`
    return {
      manager: this.consumerGroup.offsetManager,
      acquisition: this.consumerGroup.acquired?.get(key),
      key,
    }
  }

  /**
   * Resolves the offset of a record a handler finished, unless the batch was superseded since it
   * was fetched (`isSuperseded`), in which case the offset is dropped.
   *
   * Under the consumer protocol the write needs the authority the handler was created with: this
   * run not forcibly retired (a natural stop's drain still resolves), that same offset manager still
   * installed, a current ownership no loss refuses, and the partition still owned under that same
   * acquisition. It then writes to that manager. An ordinary apply that renews the ownership keeps
   * all of these; a loss, a rebuilt manager or a revoke and reacquire does not. Classic and manual
   * resolution write to the current manager, as before, but a write made while the ownership
   * carries a refusal is not accepted progress.
   * @param {import('./batch')} batch the batch the record came from
   * @param {string} offset the handled record's offset
   * @param {number} leaderEpoch the epoch of the record at `offset`, -1 when none
   * @param {ReturnType<Runner['resolutionAuthority']>} [authority] the handler's authority;
   *   captured now when omitted
   * @returns {boolean} whether the offset was resolved as accepted progress
   */
  resolveBatchOffset(batch, offset, leaderEpoch, authority = this.resolutionAuthority(batch)) {
    if (this.isSuperseded(batch)) return false
    const { topic, partition } = batch
    const group = this.consumerGroup
    if (group.kind === 'consumer') {
      const { manager, acquisition, key } = authority
      if (
        this.retirement ||
        !manager ||
        group.offsetManager !== manager ||
        group.ownership?.refusal(group.ownership.token()) ||
        group.acquired.get(key) !== acquisition ||
        !group.isAssigned(topic, partition)
      ) {
        return false
      }
    }

    const resolved =
      group.kind === 'consumer'
        ? authority.manager.resolveOffset({ topic, partition, offset, leaderEpoch })
        : group.resolveOffset({ topic, partition, offset, leaderEpoch }) === true &&
          !group.ownership?.refused()
    if (resolved && this.partitionRetries.size) this.clearResolvedRetry(batch, offset)
    return resolved === true
  }

  /**
   * Clears a pending failure only when accepted progress covered its failed position.
   * @param {import('./batch')} batch the batch that resolved the offset
   * @param {string} offset the resolved record
   * @returns {void}
   */
  clearResolvedRetry(batch, offset) {
    const { topic, partition, acquireClock } = batch
    const key = batch.ownershipKey ?? `${topic}|${partition}`
    const entry = this.partitionRetries.get(key)
    if (!entry) return
    const group = this.consumerGroup
    const current = group.acquired.get(key)
    if (
      current?.assignmentToken === entry.assignmentToken &&
      !(current.positionChangedAt > acquireClock) &&
      !group.ownership?.refusal(group.ownership.token()) &&
      Long.fromValue(offset).gte(entry.clearOffset)
    ) {
      this.partitionRetries.delete(key)
    }
  }

  /**
   * Runs one fetched batch through the user's handler. The handler's async context carries the
   * batch's ownership identity plus the identity of the run that delivered it, so a public API call
   * made later by that handler can be refused once the run is retired, even when the replacement
   * run's counters happen to equal the old ones.
   * @param {object} batch the fetched batch
   * @param {boolean} [captureDelivery] whether the fetch loop will consume handler failures
   * @returns {Promise<void>}
   */
  async handleBatch(batch, captureDelivery = false) {
    if (!this.running) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      })

      return
    }

    this.admitWork()

    // Once per batch hand-off, before the handler. Deliberately not per message: one
    // `performance.now()` write per batch keeps the hottest path in the client untouched, at the
    // cost of measuring a very large batch as a whole.
    this.pollTimer.poll()

    if (this.isBatchStale(batch)) {
      this.logger.debug('Dropping a batch that outlived the assignment it was fetched under', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        topic: batch.topic,
        partition: batch.partition,
        batchAssignmentEpoch: batch.assignmentEpoch,
        assignmentEpoch: this.consumerGroup.assignmentEpoch,
      })

      return
    }

    // Admission only: a held key or an eager listener round drops queued work here and nowhere
    // else, so a handler that already runs for the key stays valid. Checked before any await and
    // in the same turn as the count below.
    if (
      this.rebalanceHooks &&
      (this.admissionQuiescing ||
        this.consumerGroup.subscriptionState.isHeld(batch.topic, batch.partition))
    ) {
      this.logger.debug('Dropping a queued batch for a partition held by a rebalance', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        topic: batch.topic,
        partition: batch.partition,
      })

      return
    }

    // A partition paused while its batch waited in the queue is not delivered; resume fetches it
    // again from the position it holds, which nothing here has moved.
    if (this.#paused(batch)) {
      this.logger.debug('Dropping a queued batch for a paused partition', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        topic: batch.topic,
        partition: batch.partition,
      })

      return
    }

    // Likewise a batch fetched under a position validation that ended while it waited: its
    // partition's leader or leader epoch changed, or its position was validated again. The next
    // round validates the position at the cached epoch and fetches it again from there.
    const admission = admissionOf(batch)
    if (!admission.admitted) {
      this.logger.debug('Dropping a queued batch whose fetch admission lapsed', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        topic: batch.topic,
        partition: batch.partition,
      })

      return
    }

    /** @param {import('./batch')} batch */
    const onBatch = async (batch) => {
      const startBatchProcess = performance.now()
      const payload = {
        topic: batch.topic,
        partition: batch.partition,
        highWatermark: batch.highWatermark,
        offsetLag: batch.offsetLag(),
        /**
         * @since 2019-06-24 (>= 1.8.0)
         *
         * offsetLag returns the lag based on the latest offset in the batch, to
         * keep the event backward compatible we just introduced "offsetLagLow"
         * which calculates the lag based on the first offset in the batch
         */
        offsetLagLow: batch.offsetLagLow(),
        batchSize: batch.messages.length,
        firstOffset: batch.firstOffset(),
        lastOffset: batch.lastOffset(),
      }

      if (this.logger.debugEnabled()) {
        this.logger.debug('Batch', {
          topic: batch.topic,
          partition: batch.partition,
          fetchedOffset: batch.fetchedOffset,
          rawMessages: batch.rawMessages.length,
          withinOffset: batch.messagesWithinOffset.length,
          messages: batch.messages.length,
          firstOffset: payload.firstOffset,
          lastOffset: payload.lastOffset,
          branch: batch.isEmptyDueToFiltering()
            ? 'empty-due-to-filtering'
            : batch.isEmpty()
              ? 'empty'
              : 'processed',
        })
      }

      /**
       * If the batch contained only control records or only aborted messages then we still
       * need to resolve and auto-commit to ensure the consumer can move forward.
       *
       * We also need to emit batch instrumentation events to allow any listeners keeping
       * track of offsets to know about the latest point of consumption.
       *
       * Added in #1256
       *
       * @see https://github.com/apache/kafka/blob/9aa660786e46c1efbf5605a6a69136a1dac6edb9/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L1499-L1505
       */
      if (batch.isEmptyDueToFiltering()) {
        this.instrumentationEmitter.emit(START_BATCH_PROCESS, payload)

        // A START_BATCH_PROCESS listener can pause the partition or cause a routing change that
        // ends the batch's admission: nothing is resolved, and END_BATCH_PROCESS still pairs with
        // START.
        if (this.#paused(batch) || !admission.admitted) {
          this.instrumentationEmitter.emit(END_BATCH_PROCESS, {
            ...payload,
            duration: Math.floor(performance.now() - startBatchProcess),
          })
          return
        }

        const lastOffset = batch.lastOffset()
        this.resolveBatchOffset(batch, lastOffset, batch.leaderEpochAt(lastOffset))
        await this.autoCommitDelivered(null, true)

        this.instrumentationEmitter.emit(END_BATCH_PROCESS, {
          ...payload,
          duration: Math.floor(performance.now() - startBatchProcess),
        })

        await this.heartbeat(true)
        return
      }

      if (batch.isEmpty()) {
        await this.heartbeat(true)
        return
      }

      this.instrumentationEmitter.emit(START_BATCH_PROCESS, payload)

      const { topic, partition, assignmentEpoch, acquireClock, ownershipKey, acquisition } = batch
      const identity = {
        topic,
        partition,
        assignmentEpoch,
        acquireClock,
        ownershipKey,
        acquisition,
        groupId: this.consumerGroup.groupId,
        runIdentity: this.consumerGroup.runIdentity,
      }
      // A START_BATCH_PROCESS listener can seek or pause the partition, or cause a routing change
      // that ends the batch's admission: such a batch is not handed over, and END_BATCH_PROCESS
      // still pairs with START.
      if (this.isSuperseded(batch)) {
        this.logger.debug('Not handing over a batch a seek superseded', { topic, partition })
      } else if (this.#paused(batch)) {
        this.logger.debug('Not handing over a batch of a partition a listener paused', {
          topic,
          partition,
        })
      } else if (!admission.admitted) {
        this.logger.debug('Not handing over a batch whose fetch admission lapsed', {
          topic,
          partition,
        })
      } else if (this.eachMessage) {
        await handlerContext.run(identity, () =>
          this.processEachMessage(batch, identity, captureDelivery)
        )
      } else if (this.eachBatch) {
        await handlerContext.run(identity, () =>
          this.processEachBatch(batch, identity, captureDelivery)
        )
      }

      this.instrumentationEmitter.emit(END_BATCH_PROCESS, {
        ...payload,
        duration: Math.floor(performance.now() - startBatchProcess),
      })

      // A rebalance can land while the handler runs - a poll-interval overrun drops the
      // membership outright - so the batch that was live on entry may be void by now. Committing
      // or heartbeating for it would use a generation this member no longer holds.
      if (this.isBatchStale(batch)) {
        this.logger.debug('Not committing a batch that outlived the assignment it ran under', {
          groupId: this.consumerGroup.groupId,
          memberId: this.consumerGroup.memberId,
          topic: batch.topic,
          partition: batch.partition,
          batchAssignmentEpoch: batch.assignmentEpoch,
          assignmentEpoch: this.consumerGroup.assignmentEpoch,
        })

        return
      }

      await this.autoCommitDelivered(
        batch,
        this.consumerGroup.offsetManager?.autoCommitInterval != null ||
          this.consumerGroup.offsetManager?.autoCommitThreshold != null
      )
      this.outages.commit.end()
      await this.heartbeat(true)
    }

    this.inFlightHandlers++
    this.beginHookBatch(batch)

    try {
      await onBatch(batch)
    } catch (error) {
      // The worker queue and the fetch manager keep only one rejection; the round keeps the first
      // non-obsolete non-handler one beside the collected handler failures, whatever the order.
      if (captureDelivery && !error?.[HANDLER_DELIVERY]) {
        this.recordRoundLoopError(error)
      }
      throw error
    } finally {
      this.inFlightHandlers--
      this.endHookBatch(batch)

      if (this.inFlightHandlers === 0) {
        this.emit(HANDLERS_IDLE)
      }
    }
  }

  /**
   * Resolves once no handler is inside `eachMessage`/`eachBatch`.
   *
   * The same shape as `waitForConsumer()`, one level down: that one waits for the fetch loop to
   * finish, this one for the handlers it feeds. A handler that is itself the reason a rebalance
   * was raised has already returned by the time anything awaits this, so the wait cannot be on
   * the caller's own stack.
   *
   * @param {ConsumerOperation} [operation] whose retirement removes this wait's listener
   * @returns {Promise<void>}
   */
  waitForHandlers(operation) {
    if (this.inFlightHandlers === 0) {
      return Promise.resolve()
    }

    this.logger.debug('waiting for in-flight handlers to return...', {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
      inFlightHandlers: this.inFlightHandlers,
    })

    return new Promise((resolve) => {
      let unregister = () => {}
      const done = () => {
        unregister()
        resolve()
      }
      this.once(HANDLERS_IDLE, done)
      if (operation) unregister = operation.register(() => this.off(HANDLERS_IDLE, done))
    })
  }

  /**
   * Runs a stop or rebalance wait that blocks on running handlers under the one `maxPollInterval`
   * watchdog, which every such wait goes through: `fetchManager.stop()` is itself that wait, since
   * it settles only once the handlers it feeds have returned. The wait stays unbounded, as in
   * kafkajs 2.2.4; when it has lasted longer than `maxPollInterval` with a handler still running,
   * the watchdog warns and emits `HANDLER_WAIT_EXCEEDED` once, then the wait goes on. The watchdog
   * starts with the wait, is unref'd, and is cleared when `wait` settles or `operation` retires. No
   * watchdog starts when no handler is running as the wait begins.
   * @param {() => Promise<*>} wait the wait to run
   * @param {ConsumerOperation} [operation] whose retirement ends the watchdog
   * @returns {Promise<*>} what `wait` resolves with
   */
  async watchHandlerWait(wait, operation) {
    if (this.inFlightHandlers === 0) return wait()

    const waitedFrom = performance.now()
    const timer = setTimeout(() => {
      if (this.inFlightHandlers > 0) this.reportHandlerWait(performance.now() - waitedFrom)
    }, this.pollTimer.deadline())
    timer.unref()
    const unregister = operation?.register(() => clearTimeout(timer))
    try {
      return await wait()
    } finally {
      clearTimeout(timer)
      unregister?.()
    }
  }

  /**
   * Warns and emits `HANDLER_WAIT_EXCEEDED` for one wait that outlasted `maxPollInterval`.
   * @private
   * @param {number} waitedMs how long the wait has run
   * @returns {void}
   */
  reportHandlerWait(waitedMs) {
    const payload = {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
      inFlightHandlers: this.inFlightHandlers,
      maxPollInterval: this.pollTimer.deadline(),
      waitedMs,
    }
    this.logger.warn(
      'A handler is still running past maxPollInterval; the stop or rebalance keeps waiting for it',
      payload
    )
    this.instrumentationEmitter.emit(HANDLER_WAIT_EXCEEDED, { ...payload })
  }

  /**
   * Counts a batch after its final admission check, only with a revoked callback.
   * @param {object} batch batch identity
   * @returns {void} no per-message bookkeeping
   */
  beginHookBatch(batch) {
    if (!this.rebalanceHooks?.has('onPartitionsRevoked')) return
    this.hookHandlers ||= new Map()
    const key = batch.ownershipKey || `${batch.topic}|${batch.partition}`
    this.hookHandlers.set(key, (this.hookHandlers.get(key) || 0) + 1)
  }

  /**
   * Finishes exactly the batch counted at admission, including failure and loss paths, and lets
   * every quiescence waiter re-check.
   * @param {object} batch batch identity
   * @returns {void} wakes current waiters synchronously
   */
  endHookBatch(batch) {
    if (this.hookHandlers) {
      const key = batch.ownershipKey || `${batch.topic}|${batch.partition}`
      const count = this.hookHandlers.get(key)
      if (count === 1) this.hookHandlers.delete(key)
      else if (count > 1) this.hookHandlers.set(key, count - 1)
    }
    if (this.hookWaiters) for (const check of this.hookWaiters) check()
  }

  /**
   * Awaits only the specified partitions' running handlers under the unchanged round deadline.
   * @param {Array<import('../../types').TopicPartitions>} partitions revoked keys
   * @param {object} options captured invocation boundary
   * @param {number} options.deadlineAt original absolute monotonic deadline
   * @param {object} options.identity original run and round; round supplies guard/wait/retire
   * @returns {Promise<void>} quiescent success, never expiry disguised as success
   * @throws {KafkaJSRebalanceListenerError|Error} typed expiry or owner retirement
   */
  waitForPartitions(partitions, { deadlineAt, identity }) {
    const keys = partitions.flatMap(({ topic, partitions }) =>
      partitions.map((partition) => `${topic}|${partition}`)
    )
    return this.awaitQuiescence(() => keys.some((key) => this.hookHandlers?.has(key)), {
      deadlineAt,
      identity,
    })
  }

  /**
   * Stops the fetch layer and awaits every running handler under the unchanged round deadline.
   * @param {object} options captured invocation boundary, as for `waitForPartitions`
   * @param {number} options.deadlineAt original absolute monotonic deadline
   * @param {object} options.identity original run and round
   * @param {boolean} [options.allowTimeout=false] when true, a round-deadline expiry resolves
   *   instead of failing the round with `KafkaJSRebalanceListenerError`, so an open SyncGroup
   *   refusal episode can finish releasing its assignment and keep its own expiry deadline armed
   * @returns {Promise<void>} quiescent success
   * @throws {KafkaJSRebalanceListenerError|Error} typed expiry or owner retirement
   */
  quiesceRun({ deadlineAt, identity, allowTimeout = false }) {
    let stopped = false
    this.fetchManager.stop().then(() => {
      stopped = true
      for (const check of this.hookWaiters || []) check()
    })
    return this.awaitQuiescence(() => !stopped || this.inFlightHandlers > 0, {
      deadlineAt,
      identity,
      allowTimeout,
    })
  }

  /**
   * A listener's eager preparation, run inside the round's own budget: admission stops, running
   * handlers finish, then the final automatic commit is attempted. A failed commit never blocks the
   * rebalance; a loss it reveals is reported to the caller, which then runs the lost callback.
   * @param {object} round the captured round
   * @returns {Promise<boolean>} whether the membership was lost during the preparation
   * @throws {KafkaJSRebalanceListenerError|Error} typed quiescence expiry or round retirement
   */
  async prepareEagerRound(round) {
    const ownership = this.consumerGroup.ownership
    this.admissionQuiescing = true
    await this.quiesceRun({
      deadlineAt: round.roundDeadlineAt,
      identity: { round, membership: ownership?.token() },
    })
    try {
      await round.wait(() => this.autoCommitOffsets(null, round))
    } catch (error) {
      const refusal = round.guard()
      if (refusal) throw refusal
      this.logger.warn('Pre-rebalance offset commit failed; rejoining anyway', {
        error: error.message,
      })
    }
    return Boolean(ownership?.lost(ownership.token()))
  }

  /** Ends the admission-only stop of an eager listener round. @returns {void} */
  releaseEagerRound() {
    this.admissionQuiescing = false
  }

  /**
   * The shared waiter: resolves once `busy()` is false, rejects with the typed timeout at the
   * deadline (fencing the captured membership and retiring the round) and unlinks its own timer and
   * waiter on every exit. The promise is built lazily inside the round's wait, so a round that is
   * already retired never constructs it.
   * @private
   * @param {() => boolean} busy whether any watched handler still runs
   * @param {{ deadlineAt: number, identity: object }} options captured invocation boundary
   * @returns {Promise<void>} quiescent success
   * @throws {KafkaJSRebalanceListenerError|Error} typed expiry or owner retirement
   */
  async awaitQuiescence(busy, { deadlineAt, identity, allowTimeout = false }) {
    const { round } = identity
    let timer, check, expired
    const timeout = () => {
      const cause = new Error('Revoked handlers did not quiesce within the rebalance deadline')
      return new KafkaJSRebalanceListenerError(cause.message, {
        hook: 'onPartitionsRevoked',
        reason: 'timeout',
        cause,
      })
    }
    const expire = () => {
      if (expired) return
      expired = timeout()
      this.consumerGroup.ownership?.lose(expired, identity.membership)
      round.retire(expired)
    }
    const timedOut = () => performance.now() >= deadlineAt
    const guard = () => {
      if (!allowTimeout && !expired && timedOut()) expire()
      const refusal = expired || round.guard()
      if (allowTimeout && refusal && this.consumerGroup.isRoundDeadlineOnly?.(round, refusal)) {
        return null
      }
      return refusal
    }
    const before = guard()
    if (before) throw before
    if (!busy() || (allowTimeout && timedOut())) return
    this.hookWaiters ||= new Set()
    const pending = () =>
      new Promise((resolve, reject) => {
        check = () => {
          const refusal = guard()
          if (refusal) return reject(refusal)
          if (!busy() || (allowTimeout && timedOut())) resolve()
        }
        this.hookWaiters.add(check)
        timer = setTimeout(
          () => {
            const refusal = guard()
            if (refusal) reject(refusal)
            else check()
          },
          Math.max(0, Math.ceil(deadlineAt - performance.now()))
        )
        check()
      })
    try {
      await round.wait(pending)
      const after = guard()
      if (after) throw after
    } catch (error) {
      if (allowTimeout && this.consumerGroup.isRoundDeadlineOnly?.(round, error)) {
        return
      }
      // The round's own timer can win the race by a rounding step: its expiry is this deadline.
      if (error?.type === 'JOIN_DEADLINE_EXCEEDED') expire()
      throw guard() || error
    } finally {
      clearTimeout(timer)
      this.hookWaiters.delete(check)
    }
  }

  /**
   * Checks the immutable operation identity and the calling handler's original batch.
   * @param {number} [token] the captured token; automatic calls default to current
   * @param {object} [batch] the captured batch; detached callers have no batch
   * @returns {Error|null} a refusal without writing or changing membership; a forced close's own
   *   reason once this run is retired. A refusal of a superseded batch alone is marked
   *   (`handlerContext.markStaleBatch`), so what the broker accepted for it is still recorded
   */
  commitRefusal(token = this.consumerGroup.ownership?.token(), batch = handlerContext.current()) {
    if (this.retirement) return this.retirement
    const ownership = this.consumerGroup.ownership
    const refusal = ownership?.refusal(token)
    if (refusal) return stampCommitRefusal(refusal, ownership, token)
    if (!batch || !this.isBatchStale(batch)) return null
    const stale = handlerContext.markStaleBatch(
      new KafkaJSCommitFailedError(
        handlerContext.isSought(batch)
          ? 'A seek superseded the handler batch'
          : 'The handler outlived its assignment',
        { reason: 'stale-assignment' }
      )
    )
    return stampCommitRefusal(stale, ownership, token)
  }

  /**
   * Best-effort automatic progress on a handler failure; preserves the handler's own error.
   * @param {object} batch the batch whose handler failed
   * @returns {Promise<void>}
   */
  async commitAfterHandlerError(batch) {
    if (this.isBatchStale(batch) || this.commitRefusal()) return
    try {
      await this.autoCommitOffsets()
    } catch (error) {
      this.logger.warn('Offset commit after a handler failure failed', {
        error: error.message,
      })
    }
  }

  /**
   * Commits the resolved offsets unless autoCommit is off or the batch no longer owns the commit.
   * @param {object|null} [batch] the batch committing; defaults to the calling handler's, `null`
   *   for none, as a commit outside any handler passes
   * @param {object|null} [round] the captured rebalance round the commit belongs to; its expiry or
   *   retirement refuses the commit before and after transmission
   * @returns {Promise<void>|undefined} undefined when nothing is attempted
   */
  autoCommitOffsets(batch = handlerContext.current() ?? null, round = null) {
    const refusal = () => round?.guard() || this.commitRefusal(undefined, batch)
    if (this.autoCommit && !refusal()) {
      return this.consumerGroup.commitOffsets({}, { auto: true, guard: refusal })
    }
  }

  /**
   * Commits the resolved offsets when the interval or threshold is due, unless autoCommit is off
   * or the batch no longer owns the commit. The guard keeps the batch it was created for, so a
   * transport that evaluates it later, in another async context, still checks the same batch.
   * @param {object|null} [batch] the batch committing; defaults to the calling handler's, `null`
   *   for none
   * An automatic commit goes straight to the offset manager (`commitThroughWindow`), which commits
   * nothing unless `commitDue()`, so that is asked first and a commit that is not due makes no
   * promise.
   * @returns {Promise<void>|undefined} undefined when nothing is attempted
   */
  autoCommitOffsetsIfNecessary(batch = handlerContext.current() ?? null) {
    if (this.autoCommit && !this.commitRefusal(undefined, batch)) {
      const manager = this.consumerGroup.offsetManager
      if (manager && manager.commitDue?.() === false) return undefined
      return this.consumerGroup.commitOffsetsIfNecessary({
        auto: true,
        guard: () => this.commitRefusal(undefined, batch),
      })
    }
  }

  /**
   * The automatic commit after delivered records: per batch, or by interval or threshold.
   *
   * Under classic cooperative rebalancing a commit answered ILLEGAL_GENERATION (22) or
   * REBALANCE_IN_PROGRESS (27) fails alone: its offsets stay resolved, the answer is handed to
   * the rebalance coordinator as a rejoin request, and the fetchers keep running. Only a lost or
   * eager verdict stops them, through that request; an answer about a generation already left is
   * dropped there.
   * @param {object|null|undefined} batch the batch committing, `null` for none, `undefined` for
   *   the calling handler's
   * @param {boolean} ifNecessary whether the interval or threshold decides (`autoCommitOffsetsIfNecessary`)
   * @returns {Promise<void>|undefined} undefined when nothing is committed; not async, and other
   *   protocols get the commit's own promise, so the per-message path costs no extra promise turn
   * @throws {Error} any other commit failure, as `autoCommitOffsets` raises it
   */
  autoCommitDelivered(batch, ifNecessary) {
    const pending = ifNecessary
      ? this.autoCommitOffsetsIfNecessary(batch)
      : this.autoCommitOffsets(batch)
    if (!pending || !this.isClassicCooperative()) return pending
    return pending.catch((error) => this.absorbRebalanceRefusal(error))
  }

  /**
   * @returns {boolean} whether the group is a classic member with cooperative rebalancing
   */
  isClassicCooperative() {
    const group = this.consumerGroup
    return group.kind === 'classic' && group.rebalanceProtocol() === COOPERATIVE
  }

  /**
   * Fails an automatic commit alone when a cooperative rebalance refused it (see
   * `autoCommitDelivered`); rethrows anything else.
   * @param {Error} error the commit's failure
   * @returns {void}
   * @throws {Error} `error`, unless it is such a refusal
   */
  absorbRebalanceRefusal(error) {
    const group = this.consumerGroup
    const code = attributedOffsetCommit(error)?.code
    if (
      !this.isClassicCooperative() ||
      (code !== ILLEGAL_GENERATION && code !== REBALANCE_IN_PROGRESS)
    ) {
      throw error
    }
    const verdict = this.rebalanceCoordinator.classify(error, REBALANCE_PATHS.OFFSET_COMMIT)
    if (verdict) this.rebalanceCoordinator.requestRejoin(verdict)
    this.logger.debug('Automatic commit refused by a rebalance; its offsets stay resolved', {
      groupId: group.groupId,
      memberId: group.memberId,
      error: error.message,
    })
  }

  /**
   * The close's one final attempt, contained: a failed commit is logged and the close goes on to
   * leave, but a retired close ends the stop at once.
   * @private
   * @param {import('./groupProtocol/interface').ConsumerOperation} operation the close scope
   * @returns {Promise<void>}
   * @throws {Error} the close's own refusal, when it expired during the attempt
   */
  async commitFinalOffsetsContained(operation) {
    try {
      await this.commitFinalOffsets(operation)
    } catch (error) {
      operation.check()
      this.logger.warn('Final automatic commit failed; leaving anyway', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        error: error.message || error,
      })
    }
  }

  /**
   * Attempts eligible classic progress once before leaving the captured closing run.
   * Consumer-protocol leave already owns its final attempt; manual behavior is unchanged.
   * @param {import('./groupProtocol/interface').ConsumerOperation} operation original close scope
   * @returns {Promise<void>} no attempt when automatic progress or ownership is ineligible
   * @throws {Error} commit failure or retirement; the close owner logs and continues cleanup
   */
  async commitFinalOffsets(operation) {
    const group = this.consumerGroup
    const manager = group.offsetManager
    const token = group.ownership?.token()
    if (
      !this.autoCommit ||
      !group.groupId ||
      group.kind !== 'classic' ||
      !manager ||
      operation.remaining() === 0 ||
      operation.guard() ||
      this.commitRefusal(token, null)
    )
      return
    if (manager.selectUncommitted().length === 0) return
    const guard = () =>
      operation.guard() ||
      (this.consumerGroup !== group || group.offsetManager !== manager
        ? new KafkaJSCommitFailedError('The closing assignment was replaced')
        : this.commitRefusal(token, null))
    await operation.wait(() => group.commitOffsets({}, { auto: true, guard, fence: operation }))
  }

  /**
   * Commits the given offsets for `consumer.commitOffsets()`, retrying through the commit retrier:
   * unlike the fetch loop's, it keeps the client's `retry.maxTotalTime`, so it rejects with
   * `KafkaJSDeliveryTimeout` once the deadline passes.
   *
   * With an API `operation` the whole call, first lookup included, runs under its one deadline: it
   * retries on the operation's own cancellable backoff and its guard refuses every later write. An
   * operation with no deadline keeps the ordinary retrier's schedule, as an unset `retry.maxTotalTime`
   * always did, on backoff timers the operation owns: its guard refuses writes once the call is
   * retired, and retirement removes a pending backoff timer and settles the call.
   * A commit made from a close callback runs while the stop is in progress. Any other call that
   * starts while the runner is not running sends nothing and rejects: with `CONSUMER_STOPPING`
   * once a stop or a crash cleanup has begun, otherwise (the run or its restart is still starting)
   * with `KafkaJSNonRetriableError`. 2.2.4 resolved such a call. An empty offsets list sends
   * nothing in any state and still resolves.
   * A call admitted while the runner was running that then fails after the run stopped, whether by
   * `stop()`, `disconnect()` or a crash, rejects with `CONSUMER_STOPPING` (the failure as its
   * `cause`; none after a forced close or an expired deadline, though an attempt may have been
   * sent) and is not retried: a crash stops the run the same way, and a restart is a new run
   * that does not take the call over. A `KafkaJSCommitFailedError` (the membership was lost) still
   * rejects as itself.
   * A commit answered with a rebalance in progress still rejects with that answer, and also asks
   * the group to rejoin, as the same answer to a heartbeat does.
   * @param {Object} offsets the offsets to commit
   * @param {object} [batch] the original handler batch, absent for detached calls
   * @param {{ operation?: import('./groupProtocol/interface').ConsumerOperation, invocation?: object|null }} [context]
   *   the public call's private deadline scope, and the calling rebalance callback's invocation
   *   (`null` for none; the ambient one by default)
   * @returns {Promise<void>|undefined} settles once the offsets are committed; `undefined` for an
   *   empty list on a runner that is not running
   * @throws {import('../errors').KafkaJSDeliveryTimeout|import('../errors').KafkaJSNumberOfRetriesExceeded|import('../errors').KafkaJSCommitFailedError|import('../errors').KafkaJSNonRetriableError|Error}
   *   as a rejection, never synchronously: `CONSUMER_STOPPING` when the call starts during a stop
   *   or a crash cleanup, or an admitted call fails after the run stopped;
   *   `KafkaJSNonRetriableError` when it starts before the run is running
   */
  commitOffsets(
    offsets,
    batch = handlerContext.current() ?? null,
    { operation, invocation = RebalanceHooks.current() } = {}
  ) {
    const ownership = this.consumerGroup.ownership
    // A commit from a rebalance callback keeps that invocation's membership, expiry and original
    // acquisition cells through its retries and the sender; it never adopts what is current at
    // transmission.
    const token = invocation ? invocation.context.membership : ownership?.token()
    /** @type {import('./consumerGroup').CommitClaim} shared with the join window's adoption */
    const claim = { token, release: ownership?.retain(token) }
    // A rebalance callback runs inside the round, so the join window admits its commit.
    const held = invocation
      ? { origin: 'round' }
      : {
          claim,
          refuseHeld: (revoked) =>
            this.heldCommitRefusal(revoked, offsets.topics, batch, claim.token),
        }
    // A close callback commits while the stop runs; its invocation guard still expires it.
    const closing = Boolean(invocation) && this.stopRequested
    const authority = () =>
      RebalanceHooks.refusal(invocation) ||
      this.commitRefusal(claim.token, batch) ||
      (invocation && this.consumerGroup.hookCommitRefusal(invocation.context, offsets.topics)) ||
      null
    // An expired call's deadline stays its caller-facing error but never masks a later stop or
    // retirement: the run's authority is checked first, so a retired run publishes nothing.
    const guard = () => {
      const call = operation?.guard()
      if (!call) return authority()
      if (!isCallDeadline(call)) return call
      return (!this.running && !closing && consumerStoppingError()) || authority() || call
    }
    if (!this.running && !closing) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        offsets,
      })
      claim.release?.()
      if (!offsets.topics?.length) return
      return Promise.reject(
        this.stopRequested
          ? consumerStoppingError()
          : new KafkaJSNonRetriableError(
              'Consumer is not running, wait for consumer#run to resolve first'
            )
      )
    }

    const retrier =
      operation && operation.deadlineAt !== Infinity
        ? (attempt) => operation.retry(attempt, this.retryOptions)
        : (attempt) => this.commitRetrier(attempt, operation?.retryScope())
    return retrier(async (bail, retryCount, retryTime) => {
      try {
        const refusal = guard()
        if (refusal) return bail(refusal)
        await this.consumerGroup.commitOffsets(offsets, {
          guard,
          ...held,
          ...(operation && { fence: operation }),
        })
      } catch (e) {
        if (e instanceof KafkaJSCommitFailedError) return bail(e)
        if (!this.running && !closing) {
          this.logger.debug('consumer not running, the commit failed', {
            error: e.message,
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            offsets,
          })
          return bail(consumerStoppingError(e))
        }

        if (e.name === 'KafkaJSNotImplemented') {
          return bail(e)
        }

        const verdict = this.rebalanceCoordinator.classify(e, REBALANCE_PATHS.OFFSET_COMMIT)
        if (verdict?.kind === 'revoked') this.rebalanceCoordinator.requestRejoin(verdict)

        this.logger.debug('Error while committing offsets, trying again...', {
          groupId: this.consumerGroup.groupId,
          memberId: this.consumerGroup.memberId,
          error: e.message,
          stack: e.stack,
          retryCount,
          retryTime,
          offsets,
        })

        throw e
      }
    }).finally(() => claim.release?.())
  }
}
