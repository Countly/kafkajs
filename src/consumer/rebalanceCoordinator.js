const describeThrown = require('../network/describeThrown')
const handlerContext = require('./handlerContext')
const RebalanceHooks = require('./rebalanceHooks')
const { KafkaJSRebalanceNotConvergedError, isFencedInstance } = require('../errors')
const { isRetriable } = require('../retry')
const {
  REBALANCE_PATHS,
  resolveRebalanceAction,
  rebalanceAction,
  pollIntervalExceededError,
  isStaleMembershipVerdict,
  isConsumerProtocolFatal,
  stampOwnership,
  obsoleteOwnership,
  verdictOwnership,
  isObsoleteVerdict,
} = require('./rebalanceErrorContract')
const { COOPERATIVE, ConsumerOperation } = require('./groupProtocol/interface')
const {
  events: {
    REBALANCING,
    GROUP_JOIN,
    PARTITIONS_ASSIGNED,
    PARTITIONS_REVOKED,
    PARTITIONS_LOST,
    POLL_INTERVAL_EXCEEDED,
  },
} = require('./instrumentationEvents')

/**
 * Consecutive rounds one classic cooperative chain may run before it is treated as non-converging.
 * A cooperative round that revokes something runs a follow-up round at once, with no wait; a pair
 * of members that keep taking partitions from each other would otherwise chain forever.
 */
const MAX_CLASSIC_ROUNDS = 20

/**
 * How many rounds a chain with no round limit completes between two warnings that it is still
 * running: a consumer-protocol chain, which waits before each follow-up round, and a classic eager
 * one, which is paced only by its JoinGroup and SyncGroup round trips.
 */
const RECONCILE_WARN_EVERY = 20

/**
 * The shortest wait between two consumer-protocol rounds. The heartbeat interval the wait follows
 * is supplied by the broker, so a zero or tiny one must not turn a long chain into a spin.
 */
const MIN_RECONCILE_YIELD_MS = 100

/**
 * The longest a chain waits between two rounds of one reconciliation. Matches Kafka's default
 * `group.consumer.heartbeat.interval.ms`: the yield exists to space coordinator trips, not to sleep
 * out a backoff - and the membership's interval IS the backoff remainder while one is armed, which
 * is capped at `retry.maxRetryTime`.
 * @see https://kafka.apache.org/documentation/#consumerconfigs
 */
const MAX_RECONCILE_YIELD_MS = 5000

/**
 * The `type` of the internal error the consumer group protocol rejects its pending join with when
 * the runner asks it to stop. Matched by type rather than by class, as the member-id branch of
 * `ConsumerGroup#joinAndSync` matches `UNKNOWN_MEMBER_ID`.
 */
const CONSUMER_STOPPING = 'CONSUMER_STOPPING'

/** The Java client's message, adapted to this client's option names. */
const POLL_TIMEOUT_WARNING =
  'consumer poll timeout has expired. This means the time between subsequent calls to your ' +
  'eachMessage/eachBatch handler was longer than the configured maxPollInterval, which typically ' +
  'implies that the handler is spending too much time processing messages. Increase ' +
  'maxPollInterval, or reduce the batch size.'

/**
 * @typedef {'lost' | 'revoked'} RebalanceAction the two verdict kinds a rebalance can produce
 *
 * @typedef {Object} Verdict
 * @property {RebalanceAction} kind whether the generation is gone (`lost`) or still good
 * @property {string} reason the `REBALANCING` reason this verdict reports
 * @property {Error} error always error-shaped, because every consumer of a verdict is
 * @property {boolean} [fatal] whether the classified verdict ends the run
 * @property {boolean} [heartbeatFatal] whether a heartbeat-fatal marker was seen within the bounded cause walk
 * @property {number|null} [sentOwnership] membership token resolved within the bounded cause walk
 * @property {number|null} [sentGeneration] generation id resolved within the bounded cause walk
 * @property {number|null} [sentMembership] classic membership revision resolved within the bounded cause walk
 */

/**
 * The single owner of every rebalance.
 *
 * It is the only caller of `consumerGroup.joinAndSync()`, the only emitter of `REBALANCING`,
 * `GROUP_JOIN`, the three partition events and `POLL_INTERVAL_EXCEEDED`, the only holder of the
 * round loop, the round counter, the mid-chain rejoin request and the pending-verdict slot, and
 * the only owner of the poll-expiry sequence.
 *
 * A **round** is one classic JoinGroup and SyncGroup, or one consumer-protocol reconciliation
 * step, plus the apply. Rounds run in a single-flight chain: a trigger that arrives while a chain
 * runs is remembered, never raced.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol
 */
module.exports = class RebalanceCoordinator {
  /**
   * @param {object} options
   * @param {import('./runner')} options.runner read for `stopRequested` and `onCrash`
   * @param {import('./consumerGroup')} options.consumerGroup
   * @param {ReturnType<typeof import('./fetchManager')>} options.fetchManager `fetchManager.js`
   *   exports a factory, not a class
   * @param {import('./heartbeatManager')} options.heartbeatManager
   * @param {import('./pollTimer')} options.pollTimer
   * @param {import('../instrumentation/emitter')} options.instrumentationEmitter
   * @param {import('../../types').Logger} options.logger
   * @param {string} options.groupId
   * @param {() => void} [options.onJoinComplete] called once per completed round, immediately
   *   before `GROUP_JOIN` is delivered, so state it records is visible to every observer of that
   *   event whatever the order public instrumentation reaches them in
   * @param {(attempt: (bail: (error: Error) => void, retryCount: number, retryTime: number) => Promise<any>, round: object, step: { retryCount: number, retryTime: number }) => Promise<any>} [options.retryJoin]
   *   runs `attempt` under the fetch loop's retry policy, scoped to `round` and starting at `step`
   */
  constructor({
    runner,
    consumerGroup,
    fetchManager,
    heartbeatManager,
    pollTimer,
    instrumentationEmitter,
    logger,
    groupId,
    onJoinComplete = () => {},
    retryJoin,
  }) {
    this.runner = runner
    this.consumerGroup = consumerGroup
    this.fetchManager = fetchManager
    this.heartbeatManager = heartbeatManager
    this.pollTimer = pollTimer
    this.instrumentationEmitter = instrumentationEmitter
    this.logger = logger.namespace('RebalanceCoordinator')
    this.groupId = groupId
    this.onJoinComplete = onJoinComplete
    this.retryJoin = retryJoin

    /** @type {Promise<void>|null} the running chain; also the single-flight marker */
    this.inFlight = null
    /** @type {string|null} a reason a trigger left behind while a chain was running */
    this.rejoinRequested = null
    /** @type {'lost'|null} set when the trigger left behind was a LOST */
    this.pendingKind = null
    /** @type {number|null} the group's `joinCount` when that LOST was left behind */
    this.pendingJoinCount = null
    /** @type {Verdict|null} the aborting-path slot */
    this.verdict = null
    /** Consecutive rounds in the current chain. */
    this.rounds = 0
    /** Consecutive classic withdrawal-recovery follow-ups in the current chain. */
    this.withheldRecoveryRounds = 0
    /**
     * Callbacks that end a wait a stop has made pointless, armed by `yieldBetweenRounds` and
     * fired by `notifyStopRequested`.
     * @type {Set<() => void>}
     */
    this.stopWaiters = new Set()
  }

  /**
   * Ends every wait that a requested stop makes pointless.
   *
   * Called by `Runner#stop()` as it sets `stopRequested`. Without it the inter-round yield below
   * runs to its full delay - up to `MAX_RECONCILE_YIELD_MS` - inside the chain `stop()` then
   * awaits through `idle()`, so `consumer.disconnect()` would wait for a pause that no longer has
   * a next round to space out.
   * @returns {void}
   */
  notifyStopRequested() {
    for (const waiter of [...this.stopWaiters]) {
      waiter()
    }
  }

  /**
   * The wait after a consumer-protocol round when another one is owed, so a reconciliation that
   * takes several coordinator trips does not spin the event loop. The first round of a chain does
   * not wait.
   *
   * The wait is the membership's heartbeat interval, at least `MIN_RECONCILE_YIELD_MS` and at most
   * `MAX_RECONCILE_YIELD_MS`. It bounds how often a chain with no round count applies, not the
   * member's whole request rate: periodic heartbeats and request retries run on their own timers.
   *
   * Raced against the stop signal rather than merely guarded before it: a stop landing one tick
   * after the timer is armed would otherwise hold `stop()` open for the whole delay. Deliberately
   * not `unref()`ed - the chain awaits this timer, so an unreferenced one would strand the round
   * whenever nothing else keeps the loop alive.
   * @private
   * @returns {Promise<void>}
   */
  yieldBetweenRounds() {
    const delay = Math.max(
      MIN_RECONCILE_YIELD_MS,
      Math.min(this.consumerGroup.heartbeatInterval(), MAX_RECONCILE_YIELD_MS)
    )

    return new Promise((resolve) => {
      let timer = null
      const finish = () => {
        clearTimeout(timer)
        this.stopWaiters.delete(finish)
        resolve()
      }

      timer = setTimeout(finish, delay)
      this.stopWaiters.add(finish)
    })
  }

  /** @returns {boolean} whether a round is running right now */
  isRebalancing() {
    return this.inFlight !== null
  }

  /**
   * Runs a rebalance round, and any follow-up rounds it turns out to need, as one chain.
   *
   * Re-entering while a chain runs does NOT start a second one: the reason is remembered and the
   * running chain picks it up when it settles. A LOST re-entry additionally carries its kind, so
   * the follow-up round emits `PARTITIONS_LOST` and reports its own reason rather than inheriting
   * the earlier round's.
   *
   * @param {string|null} reason null only for the first round of a run, which emits no
   *   `REBALANCING`
   * @param {'lost'|'revoked'|'initial'} kind
   * @param {object} [retryStep] the foreground retry count and delay at entry
   * @returns {Promise<void>} the chain; the same promise for a re-entrant call
   */
  runRound(reason, kind, retryStep) {
    if (this.inFlight) {
      if (retryStep) this.recovery.step = retryStep
      if (kind === 'lost') {
        this.pendingKind = 'lost'
        this.pendingJoinCount = this.consumerGroup.joinCount
        this.rejoinRequested = reason
      } else {
        this.rejoinRequested = this.mergeReason(this.rejoinRequested, reason)
      }

      return this.inFlight
    }

    const recovery = (this.recovery = { step: retryStep })
    this.inFlight = this.runChain(reason, kind, recovery).finally(() => {
      this.inFlight = null
      this.recovery = null
      this.rounds = 0
      this.withheldRecoveryRounds = 0
      this.pendingKind = null
      this.pendingJoinCount = null
      // A chain that threw must not hand its pending reason to the next one: the trigger belonged
      // to the membership that chain was replacing, and the next chain would run a round for it.
      this.rejoinRequested = null
      // A chain that threw must not leave stale-assignment detection off for the life of the
      // group: the latch is cleared here as well as by a successful apply.
      this.consumerGroup.clearStaleAssignmentPending()
    })

    return this.inFlight
  }

  /**
   * One rebalance chain, with the shutdown rule around it.
   *
   * A join cancelled because the consumer is shutting down is not a crash: `Runner#stop()` rejects
   * the pending join deliberately, so the chain settles and `idle()` resolves. Any other error, and
   * this same error outside a shutdown, still reaches the caller - whose only sink is the
   * consumer's crash handler.
   * @private
   * @param {string|null} reason
   * @param {'lost'|'revoked'|'initial'} kind
   * @param {object} recovery foreground recovery policy, which can be acquired mid-chain
   * @returns {Promise<void>}
   * @throws {KafkaJSRebalanceNotConvergedError} when a classic cooperative chain does not converge
   */
  async runChain(reason, kind, recovery) {
    try {
      await this.runRounds(reason, kind, recovery)
    } catch (error) {
      const round = this.consumerGroup.roundContext
      const latched = round?.retiredVerdict?.() ?? null
      const retired = latched?.error === error ? latched : null
      if (
        this.consumerGroup.kind === 'consumer' &&
        round?.guard() === error &&
        (retired
          ? retired.kind === 'lost' && !isObsoleteVerdict(this.consumerGroup.ownership, retired)
          : !obsoleteOwnership(this.consumerGroup.ownership, error) &&
            rebalanceAction(error, REBALANCE_PATHS.MEMBERSHIP, {
              kind: this.consumerGroup.kind,
            }).action === 'lost')
      ) {
        // The retained LOST verdict owns recovery or termination after this chain settles.
        return
      }
      if (
        (error && error.type === CONSUMER_STOPPING && this.runner.stopRequested) ||
        (this.runner.refusalForced && error === this.consumerGroup.refusal?.error)
      ) {
        this.logger.debug('Rebalance chain abandoned because the consumer is stopping', {
          groupId: this.groupId,
          memberId: this.consumerGroup.memberId,
        })

        return
      }

      throw error
    }
  }

  /**
   * The rounds of one chain. Called only by `runChain`, which owns the shutdown rule.
   * @private
   * @param {string|null} reason
   * @param {'lost'|'revoked'|'initial'} kind
   * @param {{ step?: { retryCount: number, retryTime: number } }} recovery foreground recovery
   *   policy for transient failures of the join and the pre-install metadata
   * @returns {Promise<void>}
   * @throws {KafkaJSRebalanceNotConvergedError} when a classic cooperative chain does not converge
   */
  async runRounds(reason, kind, recovery) {
    let ownsLostRecovery = false
    let ownsWithheldRecovery
    do {
      if (this.runner.stopRequested) {
        return
      }
      // A run whose refused assignments ended it joins no more.
      const ended = this.consumerGroup.refusal?.error
      if (ended) throw ended

      this.chargeRound(reason)

      const round = this.consumerGroup.beginRebalanceRound()
      const group = this.consumerGroup
      const hooks = group.rebalanceHooks
      const additionHold = hooks ? Object.freeze({}) : null
      const isLostRound = kind === 'lost'
      const isLostContinuation = !isLostRound && ownsLostRecovery
      const applyAsLost = isLostRound || isLostContinuation
      if (isLostRound && group.kind === 'consumer') {
        ownsLostRecovery = true
      }
      /** @type {Promise<void>|null} the commit the join window owes once this round applied */
      let heldFlush
      try {
        if (reason) {
          this.instrumentationEmitter.emit(REBALANCING, {
            groupId: this.groupId,
            memberId: this.consumerGroup.memberId,
            membershipProtocol: this.consumerGroup.kind || 'classic',
            reason,
          })
        }

        let previous = this.consumerGroup.assigned()
        const cooperative = this.consumerGroup.rebalanceProtocol() === COOPERATIVE
        // A round that gives everything up rebuilds from scratch: an eager round revoked its whole
        // assignment before joining, and a lost one held its under a membership that is now void,
        // so the incremental apply has nothing valid to keep.
        let rebuildOffsets = kind === 'lost' || !cooperative

        // Java's onPartitionsLost timing: the partitions are gone before the JoinGroup, not after
        // the sync that replaces them.
        // @see clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.java
        if (kind === 'lost' && previous.length) {
          this.emitPartitions(PARTITIONS_LOST, previous)
        }

        if (hooks) {
          await this.prepareListenerRound({ round, kind, previous, rebuildOffsets })
          const stopped = round.guard()
          if (stopped) throw stopped
        }

        // Java's onJoinPrepare: the same rounds stop advertising ownership before they join, so
        // the JoinGroup carries no `OwnedPartitions` and no peer withholds a partition for a
        // member that has already given it up.
        // @see clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java
        if (rebuildOffsets) {
          this.consumerGroup.forgetOwnedPartitions()
        }

        const roundStartedAt = performance.now()
        // From here only the round's own requests go to the coordinator until it knows its
        // assignment, and no loop request until it applied it; the JoinGroup waits for the
        // requests already admitted (`JoinWindow`).
        await group.beginJoinWindow?.(round)
        let result = await this.withRecovery(round, recovery, () =>
          this.consumerGroup.joinAndSync(round)
        )
        if (result?.refused) {
          const action = this.consumerGroup.refusal?.refuse(result.refused, this.consumerGroup)
          // Nothing usable will be applied: what the window held is refused before the release
          // below waits for handlers, which may be the ones holding.
          group.endJoinWindow?.({ applied: false, error: result.refused })
          await this.holdNothing({ round, kind, previous, cooperative, additionHold, result })
          if (action === 'verify') {
            const verified = await this.consumerGroup.verifyAssignment(round)
            if (verified && !verified.refused) {
              result = { ...verified, unionSnapshot: result.unionSnapshot }
              previous = []
              rebuildOffsets = true
            } else {
              this.consumerGroup.refusal.refuse(
                verified ? verified.refused : result.refused,
                this.consumerGroup
              )
              ;({ kind, reason } = await this.followUp(false))
              continue
            }
          } else {
            ;({ kind, reason } = await this.followUp(false))
            continue
          }
        }
        const applyResult = () =>
          this.consumerGroup.applyRebalanceResult(result, {
            rebuildOffsets: rebuildOffsets || isLostContinuation,
            lost: applyAsLost,
            round,
            ...(additionHold && { additionHold }),
            recover: (step, stop) => this.withRecovery(round, recovery, step, stop),
          })
        // A listener's apply awaits user callbacks that carry their own deadline and retirement,
        // so their typed outcome is not raced against the round's wait.
        const applied = await (hooks ? applyResult() : round.wait(applyResult))
        const { revoked, added } = applied
        heldFlush = group.endJoinWindow?.({ applied: !applied.aborted }) ?? null

        // Java's onJoinComplete: the round decides what the two events carry, not the apply. A
        // cooperative round reports the apply's delta; an eager one reports both whole sets; a lost
        // one reports no revocation at all, because `PARTITIONS_LOST` already named those
        // partitions.
        const refusal = round.guard()
        if (refusal) throw refusal
        // A withdrawal since the round began, in user code included, stops every later claim of
        // the round's assignment; what was revoked or lost is still reported, and the round's
        // cleanup below runs either way.
        const withdrawn = () => group.ownership.withholdSeq !== round.withholdSeq
        if (!applied.aborted && !withdrawn()) {
          this.consumerGroup.refusal?.installed()
        }
        // Without a withdrawal since the round began, the member's assignment is this round's
        // captured install result. After one, nothing of it is claimed.
        const assignment = applied.aborted || withdrawn() ? [] : applied.assignment
        const reportsDelta = cooperative && kind !== 'lost'
        const gaveUp = kind === 'lost' ? [] : reportsDelta ? revoked : previous
        const tookOn = reportsDelta ? added : assignment

        if (gaveUp.length) {
          this.emitPartitions(PARTITIONS_REVOKED, gaveUp)
        }

        if (tookOn.length && !withdrawn()) {
          this.emitPartitions(PARTITIONS_ASSIGNED, tookOn)
        }

        if (hooks && !applied.aborted && !withdrawn()) {
          await group.invokeHook(
            round,
            'onPartitionsAssigned',
            tookOn,
            group.hookIdentity(round, tookOn),
            { skip: withdrawn }
          )
          const stale = round.guard()
          if (stale) throw stale
        }

        this.onJoinComplete()
        if (!applied.aborted && !withdrawn()) {
          const payload = {
            groupId: this.groupId,
            memberId: this.consumerGroup.memberId,
            leaderId: this.consumerGroup.leaderId,
            isLeader: this.consumerGroup.isLeader(),
            memberAssignment: Object.fromEntries(
              assignment.map(({ topic, partitions }) => [topic, partitions])
            ),
            groupProtocol: this.consumerGroup.groupProtocol,
            membershipProtocol: this.consumerGroup.kind || 'classic',
            duration: Math.floor(performance.now() - roundStartedAt),
            rebalanceProtocol: this.consumerGroup.rebalanceProtocol(),
          }
          this.instrumentationEmitter.emit(GROUP_JOIN, payload)
          if (!withdrawn()) this.logger.info('Consumer has joined the group', payload)
        }

        this.pollTimer.reset()

        // Never re-arm a manager `Runner.stop()` has just cancelled: that would leave heartbeats
        // running after LeaveGroup and a timer surviving stop().
        if (!this.runner.stopRequested) {
          this.heartbeatManager.ensureStarted()
        }

        // An ordinary callback failure finishes the live transitions above and then ends the chain,
        // unchanged, before fetch admission restarts.
        const listenerFailure = hooks && group.takeListenerFailure(round)
        if (listenerFailure) throw listenerFailure

        if (!applied.aborted) {
          ownsLostRecovery = false
          ownsWithheldRecovery = this.canContinueConsumerWithheldRecovery()
        } else if (applyAsLost && group.kind === 'consumer' && this.canContinueLostRecovery()) {
          ownsLostRecovery = true
          ownsWithheldRecovery = false
        } else if (this.canContinueConsumerWithheldRecovery()) {
          ownsLostRecovery = false
          ownsWithheldRecovery = true
        } else {
          ownsLostRecovery = false
          ownsWithheldRecovery = false
        }

        if (!group.ownership.isWithheld) {
          this.withheldRecoveryRounds = 0
        }

        // Before any follow-up JoinGroup opens the next window: sent under the applied generation.
        await heldFlush

        const next = await this.followUp(revoked.length > 0 && cooperative, {
          lostContinuation: ownsLostRecovery,
          withheldContinuation: ownsWithheldRecovery,
        })
        kind = next.kind
        reason = next.reason
        if (!next.lostContinuation) {
          ownsLostRecovery = false
        }
        if (!next.withheldContinuation) {
          ownsWithheldRecovery = false
        }
      } catch (error) {
        group.endJoinWindow?.({ applied: false, error })
        if (group.refusal?.open && group.isRoundDeadlineOnly?.(round, error)) {
          this.logger.debug(
            'Rebalance round timed out while waiting for a usable assignment; keeping the refusal episode open',
            {
              groupId: this.groupId,
              memberId: group.memberId,
              error: describeThrown(error),
            }
          )
          this.pollTimer.reset()
          if (!this.runner.stopRequested) {
            this.heartbeatManager.ensureStarted()
          }
          ;({ kind, reason } = await this.followUp(false))
          continue
        }
        throw error
      } finally {
        group.endJoinWindow?.({ applied: false })
        if (hooks) this.finishListenerRound(round, additionHold)
        round.retire()
      }
    } while (reason)
  }

  /**
   * Ends a classic round whose assignment this member refused: nothing of it is installed and the
   * member holds no partitions until a later round brings a usable one (see `RefusalEpisode`).
   *
   * What it held is released at once. A cooperative round still held its previous partitions, so
   * they go through the lost path: ownership is lost (no handler may commit for them), then
   * `PARTITIONS_LOST`, the lost callback and its quiescence, and the uncommitted offsets are
   * discarded. An eager round gave them up before it joined, with its final commit and revoked
   * callback, so only `PARTITIONS_REVOKED` is reported, as its apply would have. A lost round
   * reported them before it joined. The empty assignment is then applied as a rebuild, so no batch
   * fetched before is delivered, and the heartbeat is started. No `GROUP_JOIN` is emitted and no
   * assigned callback runs: the round joined nothing usable.
   * @private
   * @param {object} options
   * @param {object} options.round the captured round
   * @param {'lost'|'revoked'|'initial'} options.kind the round kind
   * @param {Array<import('./groupProtocol/interface').TopicPartitions>} options.previous the assignment held before the round
   * @param {boolean} options.cooperative whether the round is cooperative
   * @param {object|null} options.additionHold the listener round's hold token
   * @param {{ refused: Error }} options.result the refused sync result
   * @returns {Promise<void>}
   * @throws {Error} the round's refusal, or a callback failure as a round reports it
   */
  async holdNothing({ round, kind, previous, cooperative, additionHold, result }) {
    const group = this.consumerGroup
    const hooks = group.rebalanceHooks
    if (previous.length && kind !== 'lost') {
      if (cooperative) {
        group.ownership?.lose(result.refused, group.ownership.token())
        this.emitPartitions(PARTITIONS_LOST, previous)
        if (hooks) {
          this.runner.refusalLostDispatched = true
          await group.invokeHook(
            round,
            'onPartitionsLost',
            previous,
            group.hookIdentity(round, previous),
            { allowTimeout: true }
          )
          if (!group.listenerFailures?.has(round)) {
            await this.runner.quiesceRun({
              deadlineAt: round.roundDeadlineAt,
              identity: { round, membership: group.ownership.token() },
              allowTimeout: true,
            })
          }
        }
        group.discardUncommittedOffsets()
      } else {
        this.emitPartitions(PARTITIONS_REVOKED, previous)
      }
    }
    group.forgetOwnedPartitions()

    const holdGuard = () => {
      const refusal = round.guard()
      return refusal && !group.isRoundDeadlineOnly?.(round, refusal) ? refusal : null
    }
    // Keep the round's subscription pin intact for a same-generation verification apply, and avoid
    // publishing an already-abandoned pin if the round expired while releasing.
    const holdRound = { ...round, pin: null, guard: holdGuard }
    const applyNothing = () =>
      group.applyRebalanceResult(
        { assignment: {}, userData: null, unionSnapshot: null, partial: true },
        { round: holdRound, ...(additionHold && { additionHold }) }
      )
    await applyNothing()
    this.runner.refusalLostDispatched = false
    const refusal = holdGuard()
    if (refusal) throw refusal

    this.pollTimer.reset()
    if (!this.runner.stopRequested) {
      this.heartbeatManager.ensureStarted()
    }
    const listenerFailure = hooks && group.takeListenerFailure(round)
    if (listenerFailure) throw listenerFailure
  }

  /**
   * Runs one fallible step of a round that installs nothing (the join, or the metadata the apply
   * needs before it installs the assignment) and, under foreground recovery, retries a retriable
   * error that escaped it with the fetch loop's retry step. The round keeps its deadline,
   * assignment pin and listener state throughout the backoff. A non-retriable error, such as the
   * join's own `KafkaJSNumberOfRetriesExceeded`, ends the step unchanged.
   *
   * The recovery is read when the step fails, so a foreground loss that takes over a round whose
   * step is already running still gets the retry. The steps of one recovery share its allowance:
   * each retried attempt advances the carried step, so a later step continues the count.
   * @template T
   * @param {object} round the active round and its cancellation scope
   * @param {{ step?: { retryCount: number, retryTime: number } }} recovery foreground recovery
   *   policy, which can be acquired mid-round
   * @param {() => Promise<T>} step the step to run again on a retriable failure
   * @param {() => unknown} [stop] returns truthy when the step must stop retrying immediately
   * @returns {Promise<T>} what the step returned
   */
  async withRecovery(round, recovery, step, stop) {
    const terminal = (error) =>
      round.guard() ||
      stop?.() ||
      !isRetriable(error) ||
      (this.consumerGroup.kind === 'consumer' && isConsumerProtocolFatal(error))
    try {
      return await step()
    } catch (firstError) {
      if (!recovery.step || terminal(firstError)) throw firstError
      let first = true
      return this.retryJoin(
        async (bail, retryCount, retryTime) => {
          recovery.step = { retryCount, retryTime }
          try {
            if (first) {
              first = false
              throw firstError
            }
            return await step()
          } catch (error) {
            if (terminal(error)) return bail(error)
            throw error
          }
        },
        round,
        recovery.step
      )
    }
  }

  /**
   * Picks the round after this one; a consumer-protocol chain, and a classic withdrawal-recovery
   * follow-up, wait before it and pick again. Consecutive classic withdrawal-recovery follow-ups
   * are bounded by `MAX_CLASSIC_ROUNDS` so repeated refusals cannot spin indefinitely.
   * @private
   * @param {boolean} revokedCooperatively whether a cooperative apply just revoked something; only
   *   a classic chain follows that up at once
   * @param {{ lostContinuation?: boolean, withheldContinuation?: boolean }} [options]
   *   `lostContinuation` is true when an active consumer-protocol LOST recovery's apply aborted
   *   before renewing membership and still owns the unapplied loss obligation for the current
   *   accepted membership; `withheldContinuation` is true when a live withheld consumer-protocol
   *   round still owes a usable install to reopen fetch authority
   * @returns {Promise<{ kind: 'lost'|'revoked', reason: string|null, lostContinuation?: boolean,
   *   withheldContinuation?: boolean }>} `reason` null ends the chain
   * @throws {KafkaJSRebalanceNotConvergedError} when consecutive classic withdrawal recoveries
   *   reach `MAX_CLASSIC_ROUNDS`
   */
  async followUp(
    revokedCooperatively,
    { lostContinuation = false, withheldContinuation = false } = {}
  ) {
    // The MEMBERSHIP kind, not the round kind. Defaulted, because a group object without the
    // accessor is a classic one.
    const protocol = this.consumerGroup.kind || 'classic'
    let next = this.nextRound(revokedCooperatively && protocol === 'classic', {
      lostContinuation,
      withheldContinuation,
    })
    if (next.yieldBefore && ++this.withheldRecoveryRounds >= MAX_CLASSIC_ROUNDS) {
      throw new KafkaJSRebalanceNotConvergedError(
        `withheld assignment did not converge in ${MAX_CLASSIC_ROUNDS} rounds`
      )
    }
    if (
      next.reason &&
      (protocol === 'consumer' || next.yieldBefore) &&
      !this.runner.stopRequested
    ) {
      await this.yieldBetweenRounds()
      next = this.nextRoundAfterWait(next)
    }
    return next
  }

  /**
   * Charges one round to the running chain. The only place a chain is declared exhausted.
   *
   * Only a classic cooperative chain has a round limit: it has no wait between rounds and its
   * follow-ups come from revocations two members can keep trading, so the round after
   * `MAX_CLASSIC_ROUNDS` completed ones is refused with the retriable
   * `KafkaJSRebalanceNotConvergedError`, which the default crash policy answers with a restart.
   *
   * A consumer-protocol chain (paced by a wait between rounds) and a classic eager chain (paced
   * only by its round trips) keep running while a round is owed, as kafkajs 2.2.4 kept rejoining.
   * When another of their rounds is about to start after a multiple of `RECONCILE_WARN_EVERY`
   * completed rounds, it warns, naming that round's reason, so a loop is visible: `Reconciliation
   * is still running` for a consumer-protocol chain, `Rebalance is still running` for an eager one.
   * @private
   * @param {string|null} reason the reason the round about to run is for
   * @returns {void}
   * @throws {KafkaJSRebalanceNotConvergedError} when a classic cooperative chain needs another
   *   round after `MAX_CLASSIC_ROUNDS`
   */
  chargeRound(reason) {
    const completed = this.rounds++
    if (
      this.consumerGroup.kind === 'consumer' ||
      this.consumerGroup.rebalanceProtocol() !== COOPERATIVE
    ) {
      if (completed > 0 && completed % RECONCILE_WARN_EVERY === 0) {
        const message =
          this.consumerGroup.kind === 'consumer'
            ? 'Reconciliation is still running'
            : 'Rebalance is still running'
        this.logger.warn(message, {
          groupId: this.groupId,
          rounds: completed,
          reason,
        })
      }
      return
    }
    if (completed < MAX_CLASSIC_ROUNDS) return
    throw new KafkaJSRebalanceNotConvergedError(
      `cooperative rebalance did not converge in ${MAX_CLASSIC_ROUNDS} rounds`
    )
  }

  /**
   * Picks the round that follows a completed one, taking what it consumes: a queued LOST first,
   * then an active consumer-protocol LOST recovery's unapplied obligation, a classic cooperative
   * revocation, a target this member does not own yet, a queued re-entry, and last a desired
   * subscription revision not applied yet. The target and the subscription are levels, re-read on
   * every call; the queued requests are events, cleared here.
   * @private
   * @param {boolean} revokedCooperatively whether a classic cooperative apply just revoked something
   * @param {{ lostContinuation?: boolean, withheldContinuation?: boolean }} [options] whether this
   *   chain owns an unapplied consumer-protocol LOST recovery or live withheld-install obligation
   * @returns {{ kind: 'lost'|'revoked', reason: string|null, level: boolean,
   *   yieldBefore?: boolean, lostContinuation?: boolean, withheldContinuation?: boolean }} `reason`
   *   is null when no round is owed; `level` is true when it came from the target, the
   *   subscription, or a withheld/loss obligation
   */
  nextRound(revokedCooperatively, { lostContinuation = false, withheldContinuation = false } = {}) {
    const kind = this.takePendingKind() || 'revoked'
    let reason
    if (kind === 'lost') {
      reason = this.takeRejoinRequested()
    } else if (lostContinuation && this.canContinueLostRecovery()) {
      return {
        kind: 'revoked',
        reason: this.takeRejoinRequested() || 'assignment-changed',
        level: true,
        lostContinuation: true,
      }
    } else if (withheldContinuation && this.canContinueConsumerWithheldRecovery()) {
      return {
        kind: 'revoked',
        reason:
          this.takeRejoinRequested() ||
          (this.consumerGroup.subscriptionPending?.()
            ? 'subscription-changed'
            : 'assignment-changed'),
        level: true,
        withheldContinuation: true,
      }
    } else if (revokedCooperatively) {
      reason = 'partitions-revoked'
    } else if (this.consumerGroup.kind === 'consumer' && this.consumerGroup.needsReconciliation()) {
      return { kind, reason: 'assignment-changed', level: true }
    } else {
      reason = this.takeRejoinRequested()
    }

    // A level, not an event: a request that arrived while this chain ran was dropped, but the
    // unapplied revision it stood for is still there.
    if (!reason && this.consumerGroup.subscriptionPending?.()) {
      return { kind, reason: 'subscription-changed', level: true }
    }
    // A classic member whose assignment was withheld during this round still has an unapplied
    // assignment obligation; schedule a paced, bounded recovery round unless a loss takes
    // precedence.
    if (!reason && this.classicWithheldRecoveryOwed()) {
      return { kind, reason: 'assignment-changed', level: true, yieldBefore: true }
    }
    return { kind, reason, level: false }
  }

  /**
   * Whether an active consumer-protocol LOST recovery still owns an unapplied loss obligation for
   * the current accepted membership, with no stop and no newer loss superseding it.
   * @private
   * @returns {boolean}
   */
  canContinueLostRecovery() {
    if (this.consumerGroup.kind !== 'consumer' || this.runner.stopRequested) return false
    if (!this.lossOwed()) return false
    if (this.pendingKind === 'lost' || this.verdict?.kind === 'lost') return false
    const state = this.consumerGroup.groupMembership?.state
    return state !== 'FENCED' && state !== 'FATAL'
  }

  /**
   * Whether a live withheld consumer-protocol round still owes a usable install to reopen fetch
   * authority, with no stop and no loss superseding it.
   * @private
   * @returns {boolean}
   */
  canContinueConsumerWithheldRecovery() {
    if (this.consumerGroup.kind !== 'consumer' || this.runner.stopRequested) return false
    if (!this.consumerGroup.ownership?.isWithheld) return false
    if (this.lossOwed() || this.pendingKind === 'lost' || this.verdict?.kind === 'lost') {
      return false
    }
    const state = this.consumerGroup.groupMembership?.state
    return state !== 'FENCED' && state !== 'FATAL'
  }

  /**
   * Whether a live classic member is still withheld and needs a recovery round. Loss always takes
   * precedence so a pending LOST verdict runs its own round first.
   * @private
   * @returns {boolean}
   */
  classicWithheldRecoveryOwed() {
    return (
      (this.consumerGroup.kind || 'classic') === 'classic' &&
      Boolean(this.consumerGroup.ownership?.isWithheld) &&
      !this.lossOwed()
    )
  }

  /**
   * Picks again once a consumer-protocol chain has waited, because the wait can change what is
   * owed. A loss owed by the current membership ends a chain that does not owe the LOST round
   * itself: the runner's LOST round (the lost callback or `PARTITIONS_LOST`, and the discard of
   * uncommitted offsets) runs first, and no other apply may renew that membership anyway. A LOST
   * queued during the wait runs next, ahead of anything chosen before; a LOST queued for a
   * membership a later join replaced is dropped. A choice taken from a level is replaced by what is
   * owed now (including a consumer-protocol withdrawal that arrived during the wait), and ends the
   * chain when nothing is. An explicit re-entry or LOST chosen before the wait stays.
   * @private
   * @param {{ kind: string, reason: string, level: boolean, lostContinuation?: boolean,
   *   withheldContinuation?: boolean }} chosen the round picked before the wait
   * @returns {{ kind: 'lost'|'revoked', reason: string|null, level: boolean,
   *   lostContinuation?: boolean, withheldContinuation?: boolean }} the round to run, if any
   */
  nextRoundAfterWait(chosen) {
    if (this.runner.stopRequested) return { kind: chosen.kind, reason: null, level: false }
    const continuesLost = Boolean(chosen.lostContinuation && this.canContinueLostRecovery())
    const continuesWithheld = this.canContinueConsumerWithheldRecovery()
    const owesLost = chosen.kind === 'lost' || this.pendingKind === 'lost' || continuesLost
    if (!owesLost && this.lossOwed()) return { kind: chosen.kind, reason: null, level: false }
    if (chosen.kind === 'lost' || (!chosen.level && this.pendingKind === null)) return chosen
    const now = this.nextRound(false, {
      lostContinuation: continuesLost,
      withheldContinuation: continuesWithheld,
    })
    if (now.reason || (chosen.level && this.verdict === null)) return now
    return chosen
  }

  /**
   * @private
   * @returns {boolean} whether the current membership carries a loss its LOST round has not
   *   handled yet, whether the verdict waits in the slot or the fetch loop has taken it
   */
  lossOwed() {
    const ownership = this.consumerGroup.ownership
    return !!ownership?.lost(ownership.token())
  }

  /**
   * Whether only the runner's LOST round may rejoin this member. True for a consumer-protocol
   * membership that carries a loss: no other apply renews it, and a chain waiting between rounds
   * ends at wake-up. A classic apply renews any membership, so a classic chain always owns its rejoin.
   * @private
   * @returns {boolean}
   */
  lostRoundOwed() {
    return this.consumerGroup.kind === 'consumer' && this.lossOwed()
  }

  /**
   * The listener-only half of a round before it joins. A lost round dispatches the lost callback
   * (the revoked one when absent) without waiting for any handler and only then quiesces for the
   * rebuild. An eager round stops admission, quiesces under the round's budget, attempts the final
   * commit and calls revoked with the whole previous assignment, including an empty one; a loss
   * learned while doing so calls lost instead. A cooperative round does its revoke inside the apply.
   * @private
   * @param {object} options
   * @param {object} options.round the captured round
   * @param {'lost'|'revoked'|'initial'} options.kind the round kind
   * @param {Array<import('./groupProtocol/interface').TopicPartitions>} options.previous the assignment held before the round
   * @param {boolean} options.rebuildOffsets whether the round gives up everything
   * @returns {Promise<void>}
   * @throws {Error} typed quiescence expiry, the round's refusal or a non-ordinary callback failure
   */
  async prepareListenerRound({ round, kind, previous, rebuildOffsets }) {
    const group = this.consumerGroup
    const call = (name) =>
      group.invokeHook(round, name, previous, group.hookIdentity(round, previous))
    const quiesce = () =>
      this.runner.quiesceRun({
        deadlineAt: round.roundDeadlineAt,
        identity: { round, membership: group.ownership.token() },
      })

    if (kind === 'lost') {
      if (previous.length) await call('onPartitionsLost')
      await quiesce()
    } else if (rebuildOffsets) {
      let lost = false
      if (kind !== 'initial') lost = await this.runner.prepareEagerRound(round)
      if (lost) {
        if (previous.length) await call('onPartitionsLost')
      } else {
        await call('onPartitionsRevoked')
      }
    }
  }

  /**
   * Releases only this round's own hold and admission stop, and wakes the captured run when that
   * made work runnable.
   * @private
   * @param {object} round the captured round
   * @param {object} additionHold the round's token for added partitions
   * @returns {void}
   */
  finishListenerRound(round, additionHold) {
    this.runner.releaseEagerRound?.()
    this.consumerGroup.releaseHold(round, additionHold)
  }

  /**
   * A rebalance this member will never join - today only a fenced static member, which must not
   * rejoin into the same fencing loop. Emits the event a round would have emitted and nothing
   * else: no join, no counter, no chain.
   * @param {string} reason
   * @returns {void}
   */
  abandon(reason) {
    this.instrumentationEmitter.emit(REBALANCING, {
      groupId: this.groupId,
      memberId: this.consumerGroup.memberId,
      membershipProtocol: this.consumerGroup.kind || 'classic',
      reason,
    })
  }

  /**
   * Retires an active consumer-protocol round for a lost verdict while preserving its resolved
   * bounded attribution so `runChain` never re-walks `verdict.error` past the original depth limit.
   * @param {Verdict} verdict
   * @returns {void}
   */
  retireRound(verdict) {
    this.consumerGroup.roundContext?.retire(verdict.error, verdict)
  }

  /**
   * The single entry for every rebalance trigger: the heartbeat timer, the user's `heartbeat()`
   * callback, the fetch path and `recoverFromFetch`.
   *
   * A REVOKED arriving while a chain runs is DROPPED, not queued. The rebalance-in-progress
   * answers a coordinator gives across a round's own sync window are received heartbeats, not
   * verdicts - the Java client ignores `REBALANCE_IN_PROGRESS` unless it is STABLE - and queueing
   * them would chain one round per sync window without end. A consumer-protocol REVOKED is also
   * dropped while the current membership owes a loss.
   * A LOST is never dropped.
   *
   * @param {Verdict} verdict
   * @returns {void}
   */
  requestRejoin(verdict) {
    // A manual run has no membership to rejoin: its offset refusals are returned to their caller.
    if (this.consumerGroup.kind === 'manual') return
    if (isObsoleteVerdict(this.consumerGroup.ownership, verdict)) return
    if (verdict.kind === 'lost') {
      const ownership = this.consumerGroup.ownership
      ownership?.lose(verdict.error, verdictOwnership(verdict) ?? ownership.token(), verdict)
    }
    if (this.runner.stopRequested) {
      return
    }

    if (verdict.kind === 'revoked' && this.inFlight) {
      return
    }

    if (this.isStaleGenerationVerdict(verdict)) {
      this.logger.debug('Ignoring a lost-membership answer for a generation already left', {
        groupId: this.groupId,
        memberId: this.consumerGroup.memberId,
        reason: verdict.reason,
        error: verdict.error.message,
      })

      return
    }

    const aborting =
      verdict.kind === 'lost' || this.consumerGroup.rebalanceProtocol() !== COOPERATIVE

    if (aborting) {
      this.verdict = this.mergeVerdict(this.verdict, verdict)
      if (verdict.kind === 'lost' && this.consumerGroup.kind === 'consumer') {
        this.retireRound(verdict)
      }
      // Not awaited: `stop()` resolves only once every in-flight handler has returned, and on a
      // poll expiry that handler is by definition overrunning. The sink is required - an
      // un-awaited rejection terminates the process on Node 22+.
      this.fetchManager.stop().catch((error) => {
        this.logger.debug('Error while stopping the fetch manager for a rebalance', {
          error: error.message,
        })
      })
      return
    }

    if (
      this.verdict &&
      (isObsoleteVerdict(this.consumerGroup.ownership, this.verdict) ||
        this.isStaleGenerationVerdict(this.verdict))
    )
      this.verdict = null

    // The runner's LOST round runs first and its rejoin brings the latest target; a chain opened
    // now could only be refused at its apply, and would take a LOST queued behind it with it.
    if (this.lostRoundOwed()) return

    // Cooperative revocation: nothing stops the fetch manager, so nothing would ever settle
    // `start()` - the round has to be driven from here, in the background.
    // Created outside any handler or callback store, with its catch inside it: the internal chain
    // and its observers must not inherit the triggering callback's authority.
    this.runInternal(() =>
      this.runRound(verdict.reason, verdict.kind).catch(async (error) => {
        if (this.runner.refusalForced) return
        if (this.runner.shouldForceRefusalStop?.(error)) {
          this.runner.claimRefusalStop(error)
          return
        }
        try {
          // `onCrash` owns the CRASH event; if it throws there is nothing left to notify with, and
          // this chain is nobody's `await`, so the rejection would be unobserved.
          await this.runner.onCrash(error)
        } catch (crashHandlerError) {
          this.logger.error('Crash handler failed', {
            groupId: this.groupId,
            memberId: this.consumerGroup.memberId,
            error: crashHandlerError.message || crashHandlerError,
            cause: error.message || error,
          })
        }
      })
    )
  }

  /**
   * Starts internal work outside every handler and callback store, so it and the observers it
   * reaches never inherit the authority of the call that triggered it.
   * @private
   * @param {() => unknown} work internal work, including its failure sink
   * @returns {unknown} the exact result of `work`
   */
  runInternal(work) {
    return handlerContext.run(null, () => RebalanceHooks.outside(work))
  }

  /**
   * Whether a lost-membership verdict is news about a generation this member has already left.
   *
   * Under cooperative rebalancing the delivery path keeps running for the whole round, so a
   * heartbeat or an offset commit issued before the round's JoinGroup answers is still in flight
   * when the coordinator moves the group on. Its answer is `ILLEGAL_GENERATION` or
   * `UNKNOWN_MEMBER_ID` - which, taken at face value, discards this member's uncommitted offsets,
   * stops the world and chains a needless round that reports the partitions it kept as lost.
   *
   * This is the Java client's `generationUnchanged()` rule: a response error only resets the
   * generation when it belongs to the generation the member currently holds. The heartbeat and
   * the offset commit record the generation they were sent under on whatever they throw, which is
   * what makes the comparison possible.
   * @see clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
   *
   * Consumer-protocol epoch changes do not retire membership; ownership tokens do that.
   * Two classic verdicts are never stale by this rule: a fenced static member, which must die rather than
   * rejoin, and any verdict that does not come from a group request's answer - a poll-interval
   * overrun, say, which resets the generation itself on purpose and carries no stamp.
   *
   * @param {Verdict} verdict
   * @returns {boolean}
   */
  isStaleGenerationVerdict(verdict) {
    // -1 is Kafka's "no generation": a stamped verdict is stale against a member that holds none,
    // as it was before the shared predicate; ownership keeps its own null rule.
    return isStaleMembershipVerdict(
      verdict,
      this.consumerGroup.kind,
      this.consumerGroup.generationId ?? -1
    )
  }

  /**
   * Classifies an error into a verdict, or into nothing.
   *
   * A coordinator that must simply be re-discovered is deliberately NOT a verdict: the next
   * round's `join()` re-runs FindCoordinator anyway, which is what the Java client does after
   * `markCoordinatorUnknown`. Raising a rebalance for it would emit a `REBALANCING` for something
   * that is not one.
   *
   * @see clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
   * @param {Error} error
   * @param {string} path one of `REBALANCE_PATHS`
   * @returns {Verdict|null}
   */
  classify(error, path) {
    const ownership = this.consumerGroup.ownership
    const kind = this.consumerGroup.kind
    const resolved = resolveRebalanceAction(error, path, { kind })

    if (
      !resolved ||
      (resolved.action !== 'lost' && resolved.action !== 'revoked') ||
      (ownership && resolved.sentOwnership != null && resolved.sentOwnership !== ownership.token())
    ) {
      return null
    }

    const verdict = {
      kind: resolved.action,
      reason: resolved.reason,
      error: resolved.error,
      fatal: resolved.fatal,
      heartbeatFatal: resolved.heartbeatFatal,
      sentOwnership: resolved.sentOwnership ?? null,
      sentGeneration: resolved.sentGeneration ?? null,
      sentMembership: resolved.sentMembership ?? null,
    }

    if (verdict.kind === 'lost' && ownership) {
      ownership.lose(verdict.error, verdict.sentOwnership ?? ownership.token(), verdict)
    }

    return verdict
  }

  /** @returns {Verdict|null} the slot, cleared */
  takeVerdict() {
    const verdict = this.verdict
    this.verdict = null
    return verdict
  }

  /** @returns {boolean} whether a verdict waits in the slot, which stays untouched */
  hasVerdict() {
    return this.verdict !== null
  }

  /**
   * Whether the slot holds a verdict that ends the run: a fatal consumer-protocol error or classic
   * static-member fencing (`FENCED_INSTANCE_ID`). A recoverable loss only leads to another
   * recovery. The slot stays untouched.
   * @returns {boolean}
   */
  hasFatalVerdict() {
    return this.verdict !== null && this.isFatalVerdict(this.verdict)
  }

  /**
   * Checks whether this membership protocol can recover from a verdict.
   * @param {Verdict} verdict the classified membership failure
   * @returns {boolean} whether the verdict ends the run
   */
  isFatalVerdict(verdict) {
    if (typeof verdict?.fatal === 'boolean') return verdict.fatal
    const error = verdict?.error
    return (
      isFencedInstance(error) ||
      (this.consumerGroup.kind === 'consumer' && isConsumerProtocolFatal(error))
    )
  }

  /** Drops whatever is in the slot, without acting on it. @returns {void} */
  clearVerdict() {
    this.verdict = null
  }

  /**
   * The ordered sequence a poll-interval overrun runs. It lives here because step two emits and
   * the heartbeat manager has no emitter.
   *
   * The LeaveGroup precedes the un-awaited fetch-manager stop deliberately: stopping the fetch
   * layer waits for the running handler to return, and on a poll expiry that handler is by
   * definition overrunning. A protocol action must never queue behind it.
   *
   * The leave is awaited, so a rebalance round can start, join and install a new membership while
   * it is in flight. The count of accepted joins is read before the leave for that reason: the leave
   * answers for the membership it was sent for, so once a round has joined there is nothing left to
   * reset and no verdict to raise, and resetting would void the new membership. The count, not the
   * generation, because a rejoin can come back at the same generation or epoch. A stop that latched
   * during the leave likewise leaves nothing to reset: the answer belongs to an ended run. Otherwise the
   * generation is reset, and a classic round still in flight owns the rejoin, so no LOST verdict is
   * raised. A consumer-protocol chain, waiting between rounds or joining, owns no rejoin of a
   * membership that carries a loss (see `lostRoundOwed`), so the LOST verdict is raised and the
   * runner's LOST round rejoins.
   *
   * @param {{ elapsedMs: number, isStatic: boolean }} details
   * @returns {Promise<void>}
   */
  async onPollExpired({ elapsedMs, isStatic }) {
    if (this.consumerGroup.kind === 'manual') return
    const maxPollInterval = this.pollTimer.deadline()
    const ownership = this.consumerGroup.ownership
    const expiryError = stampOwnership(
      pollIntervalExceededError({ elapsedMs, maxPollInterval }),
      ownership?.token()
    )
    ownership?.lose(expiryError, ownership.token())

    await this.contain('poll warning', () =>
      this.logger.warn(POLL_TIMEOUT_WARNING, {
        groupId: this.groupId,
        memberId: this.consumerGroup.memberId,
        maxPollInterval,
        elapsedMs,
      })
    )

    await this.contain('poll event', () =>
      this.instrumentationEmitter.emit(POLL_INTERVAL_EXCEEDED, {
        groupId: this.groupId,
        memberId: this.consumerGroup.memberId,
        generationId: this.consumerGroup.generationId,
        maxPollInterval,
        elapsedMs,
        isStatic,
      })
    )

    // An accepted fatal answer already ends this membership; nothing here may leave or rejoin it.
    if (this.runner.stopRequested || this.runner.fatal) {
      return
    }

    await this.contain('heartbeat stop', () => this.heartbeatManager.stop())
    if (this.runner.stopRequested || this.runner.fatal) return

    const joinsBefore = this.consumerGroup.joinCount
    // Refuses the leave's write, its answer and everything after it once the run ended for good.
    const leaving = new ConsumerOperation({
      guard: () => this.runner.retirement ?? this.runner.fatal?.error ?? null,
    })

    // KIP-848 members always tell the coordinator they are gone, static or not - the protocol picks
    // epoch -1 or -2 from `groupInstanceId`. KIP-345's "a static member sends nothing" rule is the
    // CLASSIC rule, and staying silent here would leave a static consumer-protocol member out of
    // `STALE`, so it would never rejoin.
    // @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
    if (this.consumerGroup.kind === 'consumer') {
      await this.contain('poll leave', () => this.consumerGroup.leaveForPollExpiry(leaving))
    } else if (!isStatic) {
      await this.contain('poll leave', () =>
        this.consumerGroup.leave({ operation: leaving, fenced: true })
      )
    }

    // A stop latched meanwhile owns this run's teardown and its one assigner clear; the assigners
    // may already serve the run started after it.
    if (
      leaving.guard() ||
      this.runner.stopRequested ||
      this.consumerGroup.joinCount !== joinsBefore
    ) {
      return
    }

    await this.contain('generation reset', () => this.consumerGroup.resetGenerationLocally())

    // A running chain that still renews this membership owns the rejoin, and a second LOST would
    // be an orphan in the slot after it. One that cannot - waiting or joining - gets the LOST,
    // unless the run ended or a fatal answer arrived during the reset.
    if (leaving.guard() || (this.isRebalancing() && !this.lostRoundOwed())) {
      return
    }

    await this.contain('rejoin', () =>
      this.requestRejoin({
        kind: 'lost',
        reason: 'poll-interval-exceeded',
        error: expiryError,
      })
    )
  }

  /**
   * Runs one cleanup step without letting it suppress subsequent steps, even if logging fails.
   * @param {string} label
   * @param {() => unknown} work
   * @returns {Promise<unknown>} undefined after failure
   */
  async contain(label, work) {
    try {
      return await work()
    } catch (error) {
      try {
        this.logger.error(`Poll expiry ${label} failed`, {
          error: describeThrown(error, 'message'),
        })
      } catch {}
    }
  }

  /** @returns {Promise<void>} resolves when no chain is running */
  idle() {
    return this.inFlight || Promise.resolve()
  }

  /**
   * LOST beats REVOKED. The two differ on whether uncommitted offsets may be committed, so a
   * REVOKED must never overwrite a LOST. Two verdicts of the same kind collapse to the first,
   * except that a heartbeat answer marked fatal replaces a pending recoverable LOST: the membership
   * has already ended, so the round the recoverable one would run must not be attempted.
   *
   * A pending verdict that is already stale is replaced, whatever its kind. It would only be dropped
   * when acted on, and keeping it would drop the fresh verdict with it: a heartbeat failure from
   * the generation before a poll-interval overrun parks a LOST first, the overrun then resets the
   * generation, and the overrun's own LOST - the only one that still has to run a round - would
   * collapse into the stale one. A stale LOST still says the generation the offsets were processed
   * under is gone, so a REVOKED replacing it is turned into a LOST that keeps the REVOKED's reason
   * and error: the round still runs, and the offsets are discarded instead of committed.
   *
   * Public, not private: the `Runner`'s retrier calls it to merge a thrown error with whatever
   * is already in the slot, which is what keeps one rebalance to one round.
   * @param {Verdict|null} pending
   * @param {Verdict} incoming
   * @returns {Verdict}
   */
  mergeVerdict(pending, incoming) {
    if (!pending) {
      return incoming
    }

    if (this.isStaleGenerationVerdict(pending)) {
      return incoming.kind === 'revoked' ? { ...incoming, kind: 'lost' } : incoming
    }

    if (this.isFatalVerdict(pending)) return pending
    if (this.isFatalVerdict(incoming)) return incoming
    if (pending.kind === 'lost') return pending

    return incoming.kind === 'lost' ? incoming : pending
  }

  /**
   * Keeps the first pending reason: a second and third trigger during one chain still produce one
   * follow-up round. A different helper from `mergeVerdict` - this one merges reasons, not
   * precedence.
   * @private
   * @param {string|null} pending
   * @param {string|null} incoming
   * @returns {string|null}
   */
  mergeReason(pending, incoming) {
    return pending || incoming
  }

  /** @private @returns {string|null} the pending reason, cleared */
  takeRejoinRequested() {
    const reason = this.rejoinRequested
    this.rejoinRequested = null
    return reason
  }

  /** @private @returns {'lost'|null} the pending kind, cleared */
  takePendingKind() {
    const kind = this.pendingKind
    const stale = kind === 'lost' && this.pendingJoinCount < this.consumerGroup.joinCount
    this.pendingKind = null
    this.pendingJoinCount = null
    if (stale) {
      this.rejoinRequested = null
      return null
    }
    return kind
  }

  /**
   * Emits one of the three partition events with the payload every listener expects.
   *
   * Not private: the group membership emits `PARTITIONS_LOST` through this method for a loss it
   * learns about outside a round, so the coordinator stays the only emitter of these three events.
   * @param {string} event one of the three partition event names
   * @param {import('./groupProtocol/interface').TopicPartitions[]} partitions
   * @returns {void}
   */
  emitPartitions(event, partitions) {
    this.instrumentationEmitter.emit(event, {
      groupId: this.groupId,
      memberId: this.consumerGroup.memberId,
      generationId: this.consumerGroup.generationId,
      // A copy: the arrays behind this are the member's own assignment state, and a listener that
      // sorts or splices the payload must not edit it.
      partitions: partitions.map(({ topic, partitions }) => ({
        topic,
        partitions: [...partitions],
      })),
    })
  }
}
