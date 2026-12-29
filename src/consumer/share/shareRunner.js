const apiKeys = require('../../protocol/requests/apiKeys')
const { requests } = require('../../protocol/requests')
const createRetry = require('../../retry')
const { ConsumerOperation } = require('../groupProtocol/interface')
const shareCapability = require('./shareCapability')
const { capabilityRefusal } = require('./shareRefusal')
const { ShareRun, handlerRunIdentity, outsideHandler } = require('./shareRun')
const handlerContext = require('../handlerContext')
const { ShareHandlerCall } = require('./shareHandlerCall')
const { ShareCloseEpisode } = require('./shareCloseEpisode')
const { events, wrap, unwrap } = require('./instrumentationEvents')
const describeThrown = require('../../network/describeThrown')
const {
  KafkaJSInvalidConfigurationError,
  KafkaJSNonRetriableError,
  KafkaJSSASLAuthenticationError,
  KafkaJSShareAcknowledgementError,
  KafkaJSShareGroupsNotSupportedError,
} = require('../../errors')

const MAX_INT = 2147483647
const REQUIRED = [apiKeys.ShareGroupHeartbeat, apiKeys.ShareFetch, apiKeys.ShareAcknowledge]
const IMPLEMENTED = {
  [apiKeys.ShareGroupHeartbeat]: requests.ShareGroupHeartbeat,
  [apiKeys.ShareFetch]: requests.ShareFetch,
  [apiKeys.ShareAcknowledge]: requests.ShareAcknowledge,
}
const SUBSCRIBE_REJECTED = Object.freeze({
  topic: 'subscribe takes a topics array',
  regex: 'a share group has no regex subscription',
  fromBeginning: 'use the group config share.auto.offset.reset',
  offsetReset: 'use the group config share.auto.offset.reset',
})
/** Protocol codes that end a run for good: authorization, version, request and assignor refusals, group gone. */
const NON_RESTARTABLE_CODES = new Set([29, 30, 31, 35, 42, 69, 81])

/**
 * @param {Error} error A terminal failure.
 * @returns {Error} The deepest `cause` of the chain.
 */
const originalCause = (error) => (error.cause ? originalCause(error.cause) : error)

/**
 * @param {Error} error A terminal failure.
 * @returns {boolean} Whether a link of its `cause` chain is a SASL authentication failure, which
 *   can wrap the broker's answer (`UNSUPPORTED_SASL_MECHANISM`, say) as its cause.
 */
const isSaslAuthenticationFailure = (error) => {
  const seen = new Set()
  for (let link = error; link instanceof Error && !seen.has(link); link = link.cause) {
    if (link instanceof KafkaJSSASLAuthenticationError) return true
    seen.add(link)
  }
  return false
}

/**
 * Reads a `disconnect()` argument: an options object with `timeout`, or nothing. Anything that is
 * not an object is ignored, so `process.on('SIGTERM', share.disconnect)` is safe.
 * @param {*} [options] The argument.
 * @returns {number|undefined} The validated timeout in milliseconds, or undefined for a natural wait.
 * @throws {KafkaJSInvalidConfigurationError} When `timeout` is not an integer from 0 to 2147483647.
 */
const parseDisconnectTimeout = (options) => {
  if (options == null || typeof options !== 'object') return undefined
  const { timeout } = options
  if (timeout !== undefined && (!Number.isInteger(timeout) || timeout < 0 || timeout > MAX_INT)) {
    throw new KafkaJSInvalidConfigurationError(
      'Argument "timeout" must be an integer from 0 to 2147483647'
    )
  }
  return timeout
}

/**
 * Owns one public share client: connection state, the subscription, event publication and the
 * lifecycle entry points. Each `run()` creates a {@link ShareRun} with fresh membership, poll and
 * heartbeat state; this class outlives runs and decides what a run's terminal error means.
 */
class ShareRunner {
  /**
   * @param {object} options Validated factory dependencies.
   * @param {object} options.logger Namespaced logger.
   * @param {import('../../instrumentation/emitter')} options.instrumentationEmitter This client's emitter.
   * @param {object} [options.cluster] This client's own Cluster.
   * @param {number} [options.requestTimeout] Finite root request timeout, the cap of finals and leave.
   * @param {object} [options.retry] Merged retry options, including `restartOnFailure`.
   * @param {import('../../telemetry/factory').TelemetryFactory|null} [options.telemetry] Private
   *   telemetry binding: its methods join the public facade, it resumes once a connect or run is
   *   usable, is suspended by a crash only and joins the first valid disconnect.
   * @returns {ShareRunner} An idle owner; construction creates no sockets or timers.
   */
  constructor(options) {
    this.options = options
    options.telemetry?.setResourceReader(() => this.readTelemetryResources())
    this.current = null
    this.stopGeneration = 0
    this.subscription = []
    this.latestLockDuration = null
    this.connected = false
    this.connecting = null
    this.subscribing = false
    this.disconnecting = null
    this.closingRun = null
    this.disconnectCalls = 0
    this.restartOperation = null
    this.lifecycle = 0
    /** @type {WeakSet<object>} Identifies this client's runs, including ended ones. */
    this.runs = new WeakSet()
  }

  /**
   * @returns {import('../../../types').ShareConsumer} The public facade: bound methods that never
   *   use a caller-supplied `this`, a frozen event table and the namespaced logger. The runner,
   *   its nodes and any seek, commit, pause or manual heartbeat are not exposed.
   */
  api() {
    return Object.freeze({
      ...this.options.telemetry?.methods(),
      connect: () => this.connect(),
      disconnect: (options) => this.disconnect(options),
      subscribe: (subscription) => this.subscribe(subscription),
      subscription: () => this.subscription.slice(),
      assignment: () => this.current?.assignmentSnapshot() ?? [],
      run: (config) => this.run(config),
      stop: () => this.stop(),
      acquisitionLockTimeoutMs: () => this.latestLockDuration,
      on: (eventName, listener) => this.on(eventName, listener),
      logger: () => this.options.logger,
      events: Object.freeze({ ...events }),
    })
  }

  /**
   * Registers a listener whose synchronous throw and rejected return are logged and contained.
   * @param {string} eventName Public name, including its `share_consumer.` prefix.
   * @param {Function} listener Application observer.
   * @returns {Function} Idempotent listener remover.
   * @throws {KafkaJSNonRetriableError} Synchronously for an unknown event name.
   */
  on(eventName, listener) {
    if (!Object.values(events).includes(eventName)) {
      throw new KafkaJSNonRetriableError(
        `Event name should be one of ${Object.keys(events).join(', ')}`
      )
    }
    const { logger } = this.options
    const report = (error) =>
      logger.error(`Failed to execute listener: ${describeThrown(error)}`, {
        eventName,
        stack: describeThrown(error, 'stack'),
      })
    return this.options.instrumentationEmitter.addListener(unwrap(eventName), (event) => {
      event.type = wrap(event.type)
      try {
        Promise.resolve(listener(event)).catch(report)
      } catch (error) {
        report(error)
      }
    })
  }

  /**
   * Publishes one event on this client's emitter and diagnostics channel. Listeners run outside
   * any handler's identity: a listener is not a handler, so its `connect()` waits for a close.
   * @param {string} name Internal event name, one of `events`.
   * @param {object} [payload] The event payload; none for connect, disconnect and stop.
   * @returns {void}
   */
  emit(name, payload) {
    outsideHandler(() => this.options.instrumentationEmitter.emit(name, payload))
  }

  /**
   * Publishes already-committed compact outcomes after ledger state has changed. Reentrant stop
   * cannot cause another settlement or expand a missing-record span.
   * @param {{topic: string, partition: number}} cohort Original topic and partition identity.
   * @param {object[]} results Compact range results, already consumed from the ledger.
   * @returns {void} Listener failures are contained by `on()`.
   */
  publishResults(cohort, results) {
    for (const result of results) {
      this.emit(events.ACKNOWLEDGE, {
        topic: cohort.topic,
        partition: cohort.partition,
        firstOffset: result.firstOffset,
        lastOffset: result.lastOffset,
        type: result.type,
        error: result.error,
      })
    }
  }

  /**
   * Refuses a broker that cannot run the required share APIs, before any share frame is sent.
   * @param {object} broker A connected Broker with its negotiated versions and finalized features.
   * @param {number[]} required The share API keys the caller is about to use.
   * @returns {void}
   * @throws {KafkaJSShareGroupsNotSupportedError} Naming the first refusal, in the order
   *   advertisement, version overlap, finalized feature.
   */
  checkCapability(broker, required) {
    const verdict = shareCapability({
      versions: shareCapability.rangesFor(broker, required),
      finalizedFeatures: broker.finalizedFeatures,
      finalizedFeaturesEpoch: broker.finalizedFeaturesEpoch,
      implemented: IMPLEMENTED,
      required,
    })
    if (!verdict.ok) throw capabilityRefusal(verdict)
  }

  /**
   * Connects the client's Cluster and checks the share capability of the bootstrap broker.
   * Concurrent and repeated calls share one attempt and one `connect` event. A call made while a
   * `disconnect()` is closing the client waits for that close, its `disconnect` event included,
   * and then makes a fresh attempt; it never joins an attempt the close retired. A handler of the
   * run that close is waiting for, or async work it started, is refused at once instead, since the
   * close cannot end before that handler returns.
   * @returns {Promise<void>}
   * @throws {KafkaJSShareGroupsNotSupportedError} When the cluster cannot run share groups; the
   *   newly opened connections are closed and no `connect` event is published.
   * @throws {KafkaJSNonRetriableError} From a handler of an ended run or of the run being closed,
   *   when another `disconnect()` was called while this call waited for a close, or when a close
   *   retired this attempt.
   */
  connect() {
    if (this.calledFromEndedRun()) return Promise.reject(this.endedRunRefusal('connect'))
    if (this.disconnecting) {
      if (this.closingRun !== null && handlerRunIdentity() === this.closingRun.identity)
        return Promise.reject(
          new KafkaJSNonRetriableError(
            'connect() cannot wait for a close from a handler of the run being closed'
          )
        )
      return this.afterClose()
    }
    if (this.connected) return Promise.resolve()
    if (!this.connecting) {
      const attempt = this.connectOnce().finally(() => {
        if (this.connecting === attempt) this.connecting = null
      })
      this.connecting = attempt
    }
    return this.connecting
  }

  /**
   * Waits for the close in progress, whatever its outcome, then connects. A `disconnect()` called
   * meanwhile was asked after the waiting caller, so the caller is refused instead of reconnecting.
   * The check and the fresh attempt run in one continuation, so a later `disconnect()` either
   * refuses this caller or retires the attempt it started.
   * @private
   * @returns {Promise<void>}
   * @throws {KafkaJSNonRetriableError} When another `disconnect()` was called while it waited, or
   *   one retired the fresh attempt.
   */
  async afterClose() {
    const calls = this.disconnectCalls
    await this.disconnecting.catch(() => {})
    if (this.disconnectCalls !== calls)
      throw new KafkaJSNonRetriableError('Share client was disconnected')
    return this.connect()
  }

  /**
   * @private
   * @returns {Promise<void>}
   */
  async connectOnce() {
    const { cluster } = this.options
    const generation = this.lifecycle
    const fence = new ConsumerOperation({
      guard: () =>
        this.lifecycle === generation
          ? null
          : new KafkaJSNonRetriableError('Share client was disconnected'),
    })
    try {
      await cluster.connect({ fence })
      const broker = await cluster.findConnectedBroker({ fence })
      fence.check()
      this.checkCapability(broker, REQUIRED)
      this.connected = true
      this.options.telemetry?.resume()
    } catch (error) {
      if (this.lifecycle === generation)
        await cluster.disconnect({ drainTimeout: 0 }).catch(() => {})
      throw error
    } finally {
      fence.finish()
    }
    this.emit(events.CONNECT)
  }

  /**
   * Replaces the subscription while no run is active. Names are validated and copied before any
   * state or request; target topics are added under an operation fence, and the subscription is
   * committed only if the client was not disconnected meanwhile. A call made while a
   * `disconnect()` is closing the client is refused before any state or request.
   * @param {{topics: string[]}} input Distinct non-empty topic names.
   * @returns {Promise<void>}
   * @throws {KafkaJSInvalidConfigurationError} For any other shape, a regex or a rejected key.
   * @throws {KafkaJSNonRetriableError} From a handler of an ended run or while a run, a close or
   *   another subscribe is active.
   */
  async subscribe(input) {
    const names = this.parseSubscription(input)
    if (this.calledFromEndedRun()) throw this.endedRunRefusal('subscribe')
    if (this.current || this.subscribing || this.disconnecting) {
      throw new KafkaJSNonRetriableError(
        'subscribe() cannot replace the subscription while a run, a close or another subscribe is active'
      )
    }
    this.subscribing = true
    const generation = this.lifecycle
    const fence = new ConsumerOperation({
      guard: () =>
        this.lifecycle === generation
          ? null
          : new KafkaJSNonRetriableError('Share client was disconnected'),
    })
    try {
      await this.connect()
      await this.options.cluster.addMultipleTargetTopics(names, { fence })
      fence.check()
      this.subscription = names
    } finally {
      fence.finish()
      this.subscribing = false
    }
  }

  /**
   * @private
   * @param {*} input The `subscribe` argument.
   * @returns {string[]} A fresh array of the validated names.
   * @throws {KafkaJSInvalidConfigurationError} For an invalid shape or name.
   */
  parseSubscription(input) {
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      throw new KafkaJSInvalidConfigurationError('subscribe requires an object with a topics array')
    }
    for (const [key, equivalent] of Object.entries(SUBSCRIBE_REJECTED)) {
      if (input[key] !== undefined)
        throw new KafkaJSInvalidConfigurationError(`${key} is not supported: ${equivalent}`)
    }
    const { topics } = input
    if (!Array.isArray(topics) || topics.length === 0) {
      throw new KafkaJSInvalidConfigurationError('topics must be a non-empty array of topic names')
    }
    const seen = new Set()
    for (const topic of topics) {
      if (typeof topic !== 'string' || topic.length === 0 || seen.has(topic)) {
        throw new KafkaJSInvalidConfigurationError(
          'topics must be distinct non-empty strings; regular expressions are not supported'
        )
      }
      seen.add(topic)
    }
    return [...seen]
  }

  /**
   * Starts a run with exactly one handler. The run is latched before the first await, so a stop
   * cannot miss a start in progress. Resolves after the first accepted join. A call made while a
   * `disconnect()` is closing the client is refused before any run exists, so no member joins or
   * heartbeats after that close.
   * @param {{eachMessage?: Function, eachBatch?: Function}} config Exactly one handler.
   * @returns {Promise<void>} Settles after the first accepted join; resolves void when stop ends
   *   a retriable pending join; rejects with the original fatal join error.
   * @throws {KafkaJSInvalidConfigurationError} Without exactly one handler function.
   * @throws {KafkaJSNonRetriableError} From a handler of an ended run, without a subscription,
   *   or while a run or close is active.
   */
  async run(config) {
    const eachMessage = config?.eachMessage
    const eachBatch = config?.eachBatch
    const batch = eachMessage === undefined
    const handler = batch ? eachBatch : eachMessage
    if (
      (eachMessage === undefined) === (eachBatch === undefined) ||
      typeof handler !== 'function'
    ) {
      throw new KafkaJSInvalidConfigurationError(
        'run requires exactly one of eachMessage or eachBatch'
      )
    }
    if (this.calledFromEndedRun()) throw this.endedRunRefusal('run')
    if (this.subscription.length === 0)
      throw new KafkaJSNonRetriableError('subscribe() must be called before run()')
    if (this.current || this.subscribing || this.disconnecting) {
      throw new KafkaJSNonRetriableError(
        'run() cannot start while another run, close or subscribe is active'
      )
    }
    const run = this.newRun(handler, batch)
    try {
      await this.connect()
    } catch (error) {
      run.finishRun()
      throw error
    }
    if (!run.stopRequested && this.current === run) {
      if (!this.disconnecting) this.options.telemetry?.resume()
      outsideHandler(() => run.start())
    }
    return run.firstJoin.promise
  }

  /**
   * @private
   * @param {Function} handler The application handler.
   * @param {boolean} batch Whether it is `eachBatch`.
   * @returns {ShareRun} The new current run, with a null lock-duration snapshot.
   */
  newRun(handler, batch) {
    const run = new ShareRun({ runner: this, handler, batch })
    this.current = run
    this.runs.add(run.identity)
    this.latestLockDuration = null
    return run
  }

  /**
   * @private
   * @returns {boolean} Whether this client's calling handler has lost its run, including when
   *   that run is still current during a crash restart delay.
   */
  calledFromEndedRun() {
    const identity = handlerRunIdentity()
    if (identity === undefined || !this.runs.has(identity)) return false
    const run = this.current
    return identity !== run?.identity || run.crashed || run.closed
  }

  /**
   * @private
   * @param {string} api Public method name.
   * @returns {KafkaJSNonRetriableError} Refusal for a caller from this client's ended run.
   */
  endedRunRefusal(api) {
    return new KafkaJSNonRetriableError(
      `${api}() cannot be called from a handler of a run that has ended`
    )
  }

  /**
   * @param {ShareRun|null} run
   * @param {Promise<void>} cleanup
   * @returns {Promise<void>} acceptance for a running handler, full cleanup otherwise
   */
  awaitCleanup(run, cleanup) {
    if (!handlerContext.isActive(run?.identity) || handlerRunIdentity() !== run.identity)
      return cleanup
    cleanup.catch((error) => {
      this.options.logger.error(`Caught error while stopping from a handler: ${error.message}`, {
        stack: error.stack,
        groupId: this.options.groupId,
      })
    })
    return Promise.resolve()
  }

  /**
   * Stops the current run: running handlers finish, then captured finals and one leave go out.
   * From inside a running handler, resolves once the stop is accepted so awaiting it does not hang.
   * @returns {Promise<void>} Resolves when the close ended, once accepted from a running handler,
   *   or at once without a run or from a handler of an ended run.
   */
  stop() {
    if (this.calledFromEndedRun()) return Promise.resolve()
    const run = this.current
    if (!run) return Promise.resolve()
    this.stopGeneration++
    this.restartOperation?.retire(new KafkaJSNonRetriableError('Share client was stopped'))
    return this.awaitCleanup(run, run.stop())
  }

  /**
   * Closes the run, if any, and then this client's sockets. The first valid call fixes the whole
   * deadline; later calls share its close and cannot extend it, and timeout zero revokes unsent
   * closing traffic synchronously. A later call also refuses every `connect()` still waiting for
   * that close, since it was asked after them. The close and the run it closes are published, and
   * the first deadline given to that run, before anything can call application code, so a call
   * made from a listener or log sink inside the close joins it.
   * @param {{timeout?: number}|*} [options] Options object; any other argument is ignored.
   * @returns {Promise<void>} From a handler of an ended run, resolves after validation without
   *   closing the client.
   * @throws {KafkaJSInvalidConfigurationError} For an invalid timeout, before any state changes.
   */
  async disconnect(options) {
    const enteredAt = performance.now()
    const timeout = parseDisconnectTimeout(options)
    if (this.calledFromEndedRun()) return
    this.disconnectCalls++
    if (this.disconnecting) {
      const run = this.closingRun
      if (run !== null && !run.finished) run.beginClose('disconnect', timeout, enteredAt)
      return this.awaitCleanup(run, this.disconnecting)
    }
    const run = this.current
    let resolve, reject
    const promise = new Promise((...settle) => ([resolve, reject] = settle))
    const closing = promise.finally(() => {
      if (this.disconnecting !== closing) return
      this.disconnecting = null
      this.closingRun = null
    })
    this.disconnecting = closing
    this.closingRun = run ?? null
    this.lifecycle++
    this.connecting = null
    this.stopGeneration++
    try {
      const episode = run?.beginClose('disconnect', timeout, enteredAt)
      // Runs concurrently with the core close and never shortens or extends its budget.
      const deadline = timeout === undefined ? Infinity : enteredAt + timeout
      const finalTelemetry =
        this.options.telemetry?.close({
          deadline,
          remaining: () =>
            deadline === Infinity ? Infinity : Math.max(0, deadline - performance.now()),
          zero: timeout === 0,
        }) ?? null
      this.restartOperation?.retire(new KafkaJSNonRetriableError('Share client was disconnected'))
      this.closeClient(episode, finalTelemetry).then(resolve, reject)
    } catch (error) {
      reject(error)
    }
    return this.awaitCleanup(run, closing)
  }

  /**
   * @private
   * @param {import('./shareCloseEpisode').ShareCloseEpisode} [episode] The run's close, if any.
   * @param {Promise<void>|null} [finalTelemetry] The contained telemetry close of this episode.
   * @returns {Promise<void>}
   */
  async closeClient(episode, finalTelemetry = null) {
    let wasConnected
    try {
      await episode?.done
      await this.options.cluster.disconnect({ drainTimeout: 0 })
    } finally {
      if (finalTelemetry) await finalTelemetry
      // Reset even when the close failed: the cluster may have detached its brokers already.
      wasConnected = this.connected
      this.connected = false
    }
    if (wasConnected) this.emit(events.DISCONNECT)
  }

  /**
   * Decides what a terminal run error means: the restart verdict, the crash event, and either
   * the end of the run or a fresh run after a cancellable retry delay. The client's stop
   * generation and ownership are read again after the cleanup, the `restartOnFailure` callback,
   * the CRASH listeners and the delay, so a stop or disconnect from any of them arms no restart.
   * @param {ShareRun} run The crashed run, already cleaned up.
   * @param {Error} error The exact terminal error.
   * @returns {Promise<void>}
   */
  async superviseCrash(run, error) {
    const { logger, retry = {}, groupId } = this.options
    logger.error(`Crash: ${error.name}: ${error.message}`, {
      groupId,
      retryCount: error.retryCount,
      stack: error.stack,
    })
    let restart =
      run.unusableAnswer !== error &&
      (error.name === 'KafkaJSNumberOfRetriesExceeded' || originalCause(error).retriable === true)
    if (retry.restartOnFailure) {
      try {
        restart = await retry.restartOnFailure(error)
      } catch (callbackError) {
        logger.error(
          'Caught error when invoking user-provided "restartOnFailure" callback. Defaulting to restarting.',
          { error: callbackError?.message || callbackError, cause: error.message, groupId }
        )
        restart = true
      }
    }
    if (this.mustNotRestart(error)) restart = false
    const owned = () =>
      this.current === run && run.stopGeneration === this.stopGeneration && !run.stopRequested
    if (restart && !owned()) {
      logger.warn('Share consumer was stopped while deciding whether to restart; not restarting', {
        groupId,
      })
      restart = false
    }
    this.emit(events.CRASH, { error, groupId, restart })
    // A CRASH listener may have stopped or disconnected the client; it found no restart to retire.
    if (!restart || !owned()) {
      run.finishRun()
      return
    }
    const operation = new ConsumerOperation()
    this.restartOperation = operation
    const retryTime =
      error.retryTime || retry.initialRetryTime || createRetry.defaults.initialRetryTime
    logger.error(`Restarting the share consumer in ${retryTime}ms`, { groupId })
    try {
      await operation.sleep(retryTime)
    } catch {
      run.finishRun(false)
      if (this.current === run) this.current = null
      return
    } finally {
      operation.finish()
      if (this.restartOperation === operation) this.restartOperation = null
    }
    run.finishRun(false)
    if (this.current !== run || run.stopGeneration !== this.stopGeneration) {
      if (this.current === run) this.current = null
      return
    }
    this.options.telemetry?.resume()
    outsideHandler(() => this.newRun(run.handler, run.batch).start())
  }

  /**
   * Gives telemetry the member values of the current run and the authority they were read under.
   * Equal member strings after a rejoin still invalidate an older snapshot, through the
   * membership's issued identity.
   * @private
   * @returns {{values: object, isCurrent: () => boolean}|null} null while no live member exists
   */
  readTelemetryResources() {
    const run = this.current
    const membership = run?.membership
    if (!run || run.retired || membership.closed) return null
    const { memberId, token } = membership
    return {
      values: { group_member_id: memberId },
      isCurrent: () => this.current === run && !run.retired && membership.token === token,
    }
  }

  /**
   * @private
   * @param {Error} error A terminal failure.
   * @returns {boolean} True for configuration, authentication, broker-refusal and omission
   *   failures and the fatal membership codes, which override `restartOnFailure`.
   */
  mustNotRestart(error) {
    const cause = originalCause(error)
    return (
      error instanceof KafkaJSInvalidConfigurationError ||
      cause instanceof KafkaJSInvalidConfigurationError ||
      cause instanceof KafkaJSShareGroupsNotSupportedError ||
      isSaslAuthenticationFailure(error) ||
      (error instanceof KafkaJSShareAcknowledgementError && error.reason === 'unacknowledged') ||
      NON_RESTARTABLE_CODES.has(cause.code)
    )
  }
}

module.exports = { ShareRunner, ShareHandlerCall, ShareCloseEpisode }
