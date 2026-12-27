const { currentDeadline, sharedSetup } = require('../../admin/deadline')
const { EventEmitter } = require('events')
const SocketRequest = require('./socketRequest')
const describeThrown = require('../describeThrown')
const events = require('../instrumentationEvents')
const { KafkaJSInvariantViolation, KafkaJSNonRetriableError } = require('../../errors')

const PRIVATE = {
  EMIT_QUEUE_SIZE_EVENT: Symbol('private:RequestQueue:emitQueueSizeEvent'),
  EMIT_REQUEST_QUEUE_EMPTY: Symbol('private:RequestQueue:emitQueueEmpty'),
}

const REQUEST_QUEUE_EMPTY = 'requestQueueEmpty'
const CHECK_PENDING_REQUESTS_INTERVAL = 10
const MAX_THROTTLE_MS = 60000
const MAX_PENDING_REQUESTS = 10000
const MAX_PENDING_BYTES = 128 * 1024 * 1024

/**
 * Manages in-flight and queued requests for a single broker connection, enforcing
 * `maxInFlightRequests`, client-side throttling, per-request timeouts, owner-scoped revocation of
 * unwritten pending entries, and drain notification once all queued, in-flight, and detached
 * settling work finishes.
 */
module.exports = class RequestQueue extends EventEmitter {
  /**
   * @param {Object} options
   * @param {number|null} options.maxInFlightRequests
   * @param {number} options.requestTimeout
   * @param {boolean} options.enforceRequestTimeout
   * @param {string} options.clientId
   * @param {string} options.broker
   * @param {import("../../../types").Logger} options.logger
   * @param {import("../../instrumentation/emitter")} [options.instrumentationEmitter=null]
   * @param {() => boolean} [options.isConnected]
   * @param {(socketRequest: SocketRequest) => void} [options.onRequestTimeout] Called when a request
   *   exceeds its timeout, after that request was rejected with its own timeout error and before
   *   the `NETWORK_REQUEST_TIMEOUT` event. The queue does nothing else about the timeout: the owner
   *   decides what happens to the requests that remain (the connection fails its generation). Also
   *   called, with the request whose write is waiting (it may be settled already), when the socket
   *   has not drained for `requestTimeout` after a write it did not take in full.
   * @param {(error: Error) => void} [options.onDispatchFailure] Called when sending a queued request
   *   from the queue's own dispatch timer threw (the write, or an observer of it); the owner ends
   *   the transport (the connection fails its generation). Whatever the owner leaves unsettled is
   *   then rejected with the same error.
   * @param {((callback: () => void) => () => void)|null} [options.whenDrained] Calls `callback` once
   *   the socket written to has room again (`'drain'`) and returns what removes that listener.
   *   With it, a write that returns `false` closes the queue's gate until then; without it, write
   *   results are ignored.
   */
  constructor({
    instrumentationEmitter = null,
    maxInFlightRequests,
    requestTimeout,
    enforceRequestTimeout,
    clientId,
    broker,
    logger,
    isConnected = () => true,
    onRequestTimeout = () => {},
    onDispatchFailure = () => {},
    whenDrained = null,
  }) {
    super()
    this.instrumentationEmitter = instrumentationEmitter
    this.maxInFlightRequests = maxInFlightRequests
    this.requestTimeout = requestTimeout
    this.enforceRequestTimeout = enforceRequestTimeout
    this.clientId = clientId
    this.broker = broker
    this.logger = logger
    this.isConnected = isConnected
    this.onRequestTimeout = onRequestTimeout
    this.onDispatchFailure = onDispatchFailure
    this.whenDrained = whenDrained

    /**
     * The write the socket did not take in full, while the gate is closed: nothing more is written
     * until the socket drains, the wait ends with its request, or the timeout sweep finds it older
     * than `requestTimeout`. At most one exists.
     * @type {{ socketRequest: SocketRequest, remove: (() => void)|null, since: number }|null}
     */
    this.drainWait = null
    this.afterTimeout = (socketRequest) => {
      this.onRequestTimeout(socketRequest)
      this.emitQueueState()
    }

    this.inflight = new Map()
    this.pending = []
    this.pendingBytes = 0
    this.lastActivityAt = performance.now()

    /**
     * Until when this request queue is throttled and shouldn't send requests
     *
     * The value is the end of the throttling on the monotonic clock (`performance.now()`), so a
     * change of the system clock does not move it. No throttling is active once it has passed.
     *
     * @type {number}
     */
    this.throttledUntil = -1

    /** @type {null|NodeJS.Timeout} Request-timeout handle, present even when checks are disabled. */
    this.requestTimeoutIntervalId = null

    /**
     * Timeout id if we have scheduled a check for pending requests due to client-side throttling
     *
     * @type {null|NodeJS.Timeout}
     */
    this.throttleCheckTimeoutId = null

    /**
     * Number of detached requests currently settling (via `settleDetachedRequests`, reply
     * fulfillment, dispatch settlement, or timeout handling). While nonzero, the queue is not idle
     * and will not publish or resolve drain observers until the outermost settlement finishes and
     * the live queue is empty.
     *
     * @type {number}
     */
    this.settlingCount = 0

    /**
     * Tracks whether an idle `requestQueueEmpty` publication was suppressed while `settlingCount`
     * was nonzero, together with a monotonic publication epoch and target handoff epoch so
     * exceptional outermost releases can coalesce microtask handoffs without duplicating a
     * synchronous publication or discarding a newer exceptional transition.
     */
    this.pendingEmptyPublish = false
    this.emptyPublishEpoch = 0
    this.emptyPublishScheduled = false
    this.emptyHandoffEpoch = null

    this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY] = () => {
      if (this.pending.length === 0 && this.inflight.size === 0) {
        if (this.settlingCount > 0) {
          this.pendingEmptyPublish = true
          return
        }
        this.pendingEmptyPublish = false
        this.emptyPublishEpoch += 1
        this.emptyHandoffEpoch = null
        if (this.listenerCount(REQUEST_QUEUE_EMPTY) === 0) {
          return
        }
        for (const listener of this.rawListeners(REQUEST_QUEUE_EMPTY)) {
          try {
            listener.call(this)
          } catch (error) {
            this.reportObserverFailure(error)
          }
        }
      }
    }

    /** @returns {void} Notifies queue-size observers independently of the requesting scope. */
    this[PRIVATE.EMIT_QUEUE_SIZE_EVENT] = () => {
      if (
        instrumentationEmitter &&
        (instrumentationEmitter.hasListeners?.(events.NETWORK_REQUEST_QUEUE_SIZE) ?? true)
      ) {
        sharedSetup(() =>
          instrumentationEmitter.emit(events.NETWORK_REQUEST_QUEUE_SIZE, {
            broker: this.broker,
            clientId: this.clientId,
            queueSize: this.pending.length,
          })
        )
      }
    }
  }

  /**
   * @public
   */
  scheduleRequestTimeoutCheck() {
    if (this.enforceRequestTimeout) {
      this.destroy()

      this.requestTimeoutIntervalId = setInterval(
        () => {
          this.inflight.forEach((request) => {
            if (performance.now() - request.writtenAt > request.requestTimeout) {
              const startEpoch = this.emptyPublishEpoch
              let threw = false
              this.settlingCount += 1
              try {
                request.timeoutRequest()
              } catch (error) {
                threw = true
                throw error
              } finally {
                this.settlingCount -= 1
                if (threw && (this.pendingEmptyPublish || this.emptyPublishEpoch === startEpoch)) {
                  this.scheduleEmptyHandoff()
                }
              }
              this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
            }
          })

          const wait = this.drainWait
          if (wait !== null && performance.now() - wait.since > this.requestTimeout) {
            this.clearDrainWait()
            this.afterTimeout(wait.socketRequest)
          }

          if (!this.isConnected()) {
            this.destroy()
          }
        },
        Math.min(this.requestTimeout, 100)
      )
    }
  }

  /**
   * Records a broker-requested client-side throttle. The diagnostic runs after the throttle is
   * recorded and is contained, so a throwing logger cannot keep a parsed reply from its caller.
   * @param {number|null} clientSideThrottleTime ms to hold new requests back
   * @returns {void}
   */
  maybeThrottle(clientSideThrottleTime) {
    if (clientSideThrottleTime !== null && clientSideThrottleTime > 0) {
      const delay = Math.min(clientSideThrottleTime, MAX_THROTTLE_MS)
      const minimumThrottledUntil = performance.now() + delay
      this.throttledUntil = Math.max(minimumThrottledUntil, this.throttledUntil)
      this.debugContained(`Client side throttling in effect for ${delay}ms`)
    }
  }

  /**
   * Logs a diagnostic of a request the queue already owns. A throw is reported, never propagated:
   * once a request is enrolled, only its own settlement may reject its promise.
   * @private
   * @param {string} message
   * @param {object} [extra]
   * @returns {void}
   */
  debugContained(message, extra) {
    try {
      this.logger.debug(message, extra)
    } catch (error) {
      this.reportObserverFailure(error)
    }
  }

  /**
   * Builds a `SocketRequest` for a pushed request, forwarding its optional `owner` identity (which
   * `SocketRequest` snapshots when batched and clears on settlement) and capturing `sendRequest`
   * directly so the send closure does not retain `pushedRequest` or its owner after settlement.
   *
   * @param {PushedRequest} pushedRequest
   * @returns {SocketRequest}
   */
  createSocketRequest(pushedRequest) {
    const { correlationId } = pushedRequest.entry
    const { sendRequest } = pushedRequest
    const defaultRequestTimeout = this.requestTimeout
    const customRequestTimeout = pushedRequest.requestTimeout

    // Some protocol requests have custom request timeouts (e.g JoinGroup, Fetch, etc). The custom
    // timeouts are influenced by user configurations, which can be lower than the default requestTimeout
    const requestTimeout = Math.max(defaultRequestTimeout, customRequestTimeout || 0)

    const socketRequest = new SocketRequest({
      entry: pushedRequest.entry,
      expectResponse: pushedRequest.expectResponse,
      broker: this.broker,
      clientId: this.clientId,
      instrumentationEmitter: this.instrumentationEmitter,
      logger: this.logger,
      guard: pushedRequest.guard,
      owner: pushedRequest.owner,
      frameLength: pushedRequest.frameLength,
      telemetrySink: pushedRequest.telemetrySink,
      telemetrySlot: pushedRequest.telemetrySlot,
      onWrite: pushedRequest.onWrite,
      requestTimeout,
      send: () => {
        if (this.inflight.has(correlationId)) {
          throw new KafkaJSInvariantViolation('Correlation id already exists')
        }
        this.inflight.set(correlationId, socketRequest)
        return sendRequest()
      },
      timeout: () => {
        this.inflight.delete(correlationId)
        if (this.drainWait?.socketRequest === socketRequest) {
          this.clearDrainWait()
          this.scheduleCheckPendingRequests()
        }
      },
      afterTimeout: this.afterTimeout,
    })

    return socketRequest
  }

  /**
   * @typedef {Object} PushedRequest
   * @property {import("./socketRequest").RequestEntry} entry
   * @property {boolean} expectResponse
   * @property {number} [frameLength] complete encoded frame bytes, including the length prefix
   * @property {object|null} [telemetrySink] private numeric observer captured at send entry
   * @property {object|null} [telemetrySlot] original node slot, never looked up at completion
   * @property {(() => (() => void)|void)|null} [onWrite] private pre-write hook; a thrown refusal
   *   rejects before in-flight ownership, and an optional returned commit callback runs after a
   *   successful synchronous write and in-flight registration
   * @property {Function} sendRequest
   * @property {number} [requestTimeout]
   * @property {(frameLength?: number) => Error|null} [guard] checked just before the request is written; an error it
   *   returns rejects the request, which is then written nowhere and takes no in-flight slot
   * @property {*|null} [owner] internal attempt or binding identity (or array of identities) for pending eviction
   *
   * @public
   * @param {PushedRequest} pushedRequest
   */
  push(pushedRequest) {
    this.lastActivityAt = performance.now()
    const { correlationId } = pushedRequest.entry
    const operation = currentDeadline()
    operation?.check()
    let unown = () => {}
    if (operation) {
      const entry = pushedRequest.entry
      pushedRequest = {
        ...pushedRequest,
        entry: {
          ...entry,
          resolve: (value) => {
            unown()
            entry.resolve(value)
          },
          reject: (error) => {
            unown()
            entry.reject(error)
          },
        },
      }
    }
    const socketRequest = this.createSocketRequest(pushedRequest)
    let enrolling = true
    let refused = false
    if (operation)
      unown = operation.own((error) => {
        const index = this.pending.indexOf(socketRequest)
        if (index < 0 && !enrolling) return
        refused = true
        if (index >= 0) {
          this.pending.splice(index, 1)
          this.pendingBytes -= socketRequest.frameLength || 0
        }
        this.settleDetachedRequests([socketRequest], error)
        this.emitQueueState()
      })
    if (refused) {
      unown()
      return
    }
    operation?.check()

    if (this.canSendSocketRequestImmediately()) {
      operation?.check()
      enrolling = false
      this.sendSocketRequest(socketRequest)
      return
    }

    operation?.check()
    const bytes = socketRequest.frameLength || 0
    if (
      this.pending.length >= MAX_PENDING_REQUESTS ||
      this.pendingBytes + bytes > MAX_PENDING_BYTES
    ) {
      enrolling = false
      this.settleDetachedRequests(
        [socketRequest],
        new KafkaJSNonRetriableError('Pending request queue limit exceeded')
      )
      this.emitQueueState()
      return
    }
    this.pendingBytes += bytes
    this.pending.push(socketRequest)
    enrolling = false
    this.scheduleCheckPendingRequests()

    this.debugContained(`Request enqueued`, {
      clientId: this.clientId,
      broker: this.broker,
      correlationId,
    })

    try {
      this[PRIVATE.EMIT_QUEUE_SIZE_EVENT]()
    } catch (error) {
      this.reportObserverFailure(error)
    }
  }

  /**
   * Commits private transmission after authority checks and before synchronous send. A failed
   * commit settles only this request, including when dispatch runs inside a timer or response.
   * A send that throws (the socket write, or a correlation collision) withdraws this request's
   * own in-flight entry and rejects it before the throw propagates, so no entry is left that
   * neither a reply nor the timeout sweep can settle; bytes already handed to the socket are
   * indeterminate.
   *
   * When `queued` is true (dispatched from `checkPendingRequests`), normal queue-size and empty
   * publication are left to the caller's post-diagnostic boundary so `NETWORK_REQUEST_QUEUE_SIZE`
   * precedes `requestQueueEmpty` and a throwing dispatch diagnostic lets `dispatchFailed` close
   * the transport before drain observers run. If a queued `onWrite` refusal or write throws, the
   * updated queue size is still published (contained) while `settlingCount` keeps
   * `requestQueueEmpty` gated until the enclosing dispatch finishes or closes the generation. On
   * normal outermost release, any suppressed `requestQueueEmpty` notification (such as a
   * synchronous `rejectAll` inside `sendRequest`) is discharged once the queue is idle.
   *
   * A write the socket did not accept in full (`write()` returned `false`) closes the gate until
   * the socket drains (see `awaitDrain`); a request that expects no answer then completes at the
   * drain, not here. Node returns `false` once its buffer reaches the high-water mark, so a frame
   * that large closes the gate for a tick even on a healthy socket.
   *
   * @param {SocketRequest} socketRequest captured pending request
   * @param {{ queued?: boolean }} [options]
   * @returns {void}
   * @throws {Error} what the send threw, after this request was rejected with it
   */
  sendSocketRequest(socketRequest, { queued = false } = {}) {
    const startEpoch = this.emptyPublishEpoch
    let settling = true
    let threw = false
    this.settlingCount += 1
    const releaseSettling = () => {
      if (settling) {
        settling = false
        this.settlingCount -= 1
      }
    }

    try {
      const refusal = socketRequest.refusal()
      if (refusal) {
        socketRequest.rejected(refusal)
        releaseSettling()
        if (!queued) {
          this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
        }
        return
      }

      let afterWrite = null
      if (socketRequest.onWrite) {
        try {
          afterWrite = socketRequest.onWrite()
        } catch (error) {
          socketRequest.rejected(error)
          releaseSettling()
          this.emitQueueState()
          return
        }
      }

      let written
      try {
        written = socketRequest.send()
      } catch (error) {
        if (this.inflight.get(socketRequest.correlationId) === socketRequest) {
          this.inflight.delete(socketRequest.correlationId)
        }
        socketRequest.rejected(error)
        releaseSettling()
        if (!queued) {
          this.emitQueueState()
        } else {
          try {
            this[PRIVATE.EMIT_QUEUE_SIZE_EVENT]()
          } catch (observerError) {
            this.reportObserverFailure(observerError)
          }
        }
        throw error
      }

      if (typeof afterWrite === 'function') {
        try {
          afterWrite()
        } catch (observerError) {
          this.reportObserverFailure(observerError)
        }
      }

      const waiting = written === false && this.awaitDrain(socketRequest)
      if (
        !waiting &&
        !socketRequest.expectResponse &&
        this.inflight.get(socketRequest.correlationId) === socketRequest
      ) {
        this.lastActivityAt = socketRequest.writtenAt
        this.debugContained(`Request does not expect a response, resolving immediately`, {
          clientId: this.clientId,
          broker: this.broker,
          correlationId: socketRequest.correlationId,
        })

        this.inflight.delete(socketRequest.correlationId)
        socketRequest.completed({ size: 0, payload: null })
      }
      releaseSettling()
      if (
        !queued &&
        (!socketRequest.expectResponse || (this.pendingEmptyPublish && this.isIdle()))
      ) {
        this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
      }
    } catch (error) {
      threw = true
      throw error
    } finally {
      releaseSettling()
      if (threw && (this.pendingEmptyPublish || this.emptyPublishEpoch === startEpoch)) {
        this.scheduleEmptyHandoff()
      }
    }
  }

  /**
   * Closes the gate after a write the socket did not accept in full: nothing more is written until
   * it drains, whatever `maxInFlightRequests` allows. A request that expects no answer stays in
   * flight until then, so the request timeout applies to it; a wait that outlives `requestTimeout`
   * fails the generation even when its request was answered. The listener belongs to the queue:
   * the wait's end removes it, and its timer-free registration does not inherit the requesting
   * invocation's lifetime.
   * @private
   * @param {SocketRequest} socketRequest the request whose write returned `false`
   * @returns {boolean} whether the gate closed: false without `whenDrained`, or when registering
   *   the listener threw, which is reported
   */
  awaitDrain(socketRequest) {
    if (this.whenDrained === null) return false
    const wait = { socketRequest, remove: null, since: performance.now() }
    this.drainWait = wait
    try {
      wait.remove = sharedSetup(() => this.whenDrained(() => this.drained(wait)))
    } catch (error) {
      if (this.drainWait === wait) this.drainWait = null
      this.reportObserverFailure(error)
      return false
    }
    return true
  }

  /**
   * Opens the gate once the socket drained, as `fulfillRequest` frees a slot: sends what waited,
   * then completes the waiting request if it expects no answer. That request is counted in
   * `settlingCount` until it has completed, so no observer hears the queue is empty first. It runs
   * from the socket's event, so nothing escapes: a failing observer of the completion is reported,
   * and a failed send ends the transport (`dispatchFailed`). A drain for a wait already ended does
   * nothing.
   * @private
   * @param {{ socketRequest: SocketRequest, remove: (() => void)|null }} wait
   * @returns {void}
   */
  drained(wait) {
    if (this.drainWait !== wait) return
    this.drainWait = null
    const { socketRequest } = wait
    const completes =
      !socketRequest.expectResponse &&
      this.inflight.get(socketRequest.correlationId) === socketRequest
    if (completes) {
      this.inflight.delete(socketRequest.correlationId)
      this.settlingCount += 1
    }

    try {
      try {
        this.checkPendingRequests()
      } finally {
        if (completes) {
          this.lastActivityAt = performance.now()
          try {
            socketRequest.completed({ size: 0, payload: null })
          } catch (error) {
            this.reportObserverFailure(error)
          } finally {
            this.settlingCount -= 1
          }
        }
      }
    } catch (error) {
      this.dispatchFailed(error)
      return
    }
    this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
  }

  /**
   * Ends the drain wait, if any, and removes its listener; a failing removal is reported.
   * @private
   * @returns {void}
   */
  clearDrainWait() {
    const wait = this.drainWait
    if (wait === null) return
    this.drainWait = null
    try {
      wait.remove?.()
    } catch (error) {
      this.reportObserverFailure(error)
    }
  }

  /**
   * Completes the request the response belongs to, after sending the pending requests the freed
   * slot admits. The request has left the in-flight set by then and no teardown can reach it, so
   * it is completed even when sending a pending request, or an observer of that, throws: the
   * valid response is delivered and the exception then propagates to the caller. While detached
   * and unsettled, the request is accounted for in `settlingCount` so nested callbacks or
   * revocations cannot publish drain before completion finishes. If an exception unwinds the
   * outermost settlement while the queue is idle, drain handoff is scheduled on a microtask so an
   * enclosing transport error handler can close the connection first without stranding waiters.
   * @public
   * @param {object} response
   * @param {number} response.correlationId
   * @param {Buffer} response.payload
   * @param {number} response.size
   * @throws {Error} what sending a pending request, or an observer of that, threw
   */
  fulfillRequest({ correlationId, payload, size }) {
    this.lastActivityAt = performance.now()
    const socketRequest = this.inflight.get(correlationId)
    this.inflight.delete(correlationId)
    const startEpoch = this.emptyPublishEpoch

    if (socketRequest) {
      this.settlingCount += 1
    }

    let threw = false
    try {
      try {
        this.checkPendingRequests()
      } finally {
        if (socketRequest) {
          socketRequest.completed({ size, payload })
        } else {
          this.logger.warn(`Response without match`, {
            clientId: this.clientId,
            broker: this.broker,
            correlationId,
          })
        }
      }
    } catch (error) {
      threw = true
      throw error
    } finally {
      if (socketRequest) {
        this.settlingCount -= 1
      }
      if (threw && (this.pendingEmptyPublish || this.emptyPublishEpoch === startEpoch)) {
        this.scheduleEmptyHandoff()
      }
    }

    this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
  }

  /**
   * @public
   * @param {Error} error
   */
  rejectAll(error) {
    this.settleAll(error)
    this.emitQueueState()
  }

  /**
   * Settles a detached batch of requests with `error`, containing per-entry callback failures so
   * every remaining entry still settles once and throttle timer cleanup always runs in `finally`.
   * While any detached entry is still settling, `isIdle()` remains false so nested callbacks
   * cannot publish or resolve drain observers ahead of remaining entries.
   *
   * @private
   * @param {SocketRequest[]} requests detached entries to reject in order
   * @param {Error|(() => Error)} error rejection reason, or a factory that gives each entry its own
   * @returns {void}
   */
  settleDetachedRequests(requests, error) {
    if (requests.length === 0) {
      return
    }

    this.settlingCount += requests.length
    try {
      for (const socketRequest of requests) {
        try {
          socketRequest.rejected(typeof error === 'function' ? error() : error)
        } catch (callbackError) {
          this.reportObserverFailure(callbackError)
        } finally {
          this.settlingCount -= 1
        }
      }
    } finally {
      if (this.pending.length === 0) {
        clearTimeout(this.throttleCheckTimeoutId)
        this.throttleCheckTimeoutId = null
      }
    }
  }

  /**
   * Rejects every in-flight and pending request, in send order, with `error`, after the queue was
   * emptied. Rejections do not emit queue instrumentation or drain events directly, though a
   * throwing rejection callback is caught and reported to the logger via `reportObserverFailure`
   * before remaining entries finish settling. Throttle timer cleanup runs in `finally`. A drain
   * wait ends first and its listener is removed, so a later drain changes nothing.
   * @public
   * @param {Error} error
   */
  settleAll(error) {
    const requests = [...this.inflight.values(), ...this.pending]
    this.pending = []
    this.pendingBytes = 0
    this.inflight.clear()
    this.clearDrainWait()

    this.settleDetachedRequests(requests, error)
  }

  /**
   * Detaches and rejects every pending (not yet written) request belonging to `owner` with the
   * authoritative unwritten rejection `error`, leaving already-written in-flight requests and
   * other owners' queued requests untouched in their original order.
   *
   * Revocation never invokes an entry's frame-aware pre-write guard or `onWrite` hook: those
   * remain strictly on the dispatch path so an unwritten request can never record write
   * accounting. Matching entries are detached before any rejection callback or observer runs;
   * per-entry rejection callback failures are contained and reported to the logger via
   * `reportObserverFailure` so every remaining entry still settles once with full cleanup; and
   * the throttle timer is cleared in `finally` if no pending entries remain. After each nonempty
   * revocation batch settles, `NETWORK_REQUEST_QUEUE_SIZE` is published immediately (even while
   * an outer settlement is still active or unrelated work remains), whereas drain publication
   * (`requestQueueEmpty`) is gated by `isIdle()` and runs only once the outermost settlement
   * finishes and no queued, in-flight, or settling requests remain.
   *
   * @public
   * @param {*} owner internal attempt or binding identity attached to queued requests
   * @param {Error} error authoritative unwritten rejection reason (required)
   * @returns {number} number of pending requests detached and rejected
   * @throws {KafkaJSInvariantViolation} when `error` is missing
   */
  revokePending(owner, error) {
    if (error == null) {
      throw new KafkaJSInvariantViolation('revokePending requires an error reason')
    }
    if (owner == null || this.pending.length === 0) {
      return 0
    }

    const matched = []
    const remaining = []
    for (const socketRequest of this.pending) {
      if (socketRequest.matchesOwner(owner)) {
        matched.push(socketRequest)
      } else {
        remaining.push(socketRequest)
      }
    }

    if (matched.length === 0) {
      return 0
    }

    this.pending = remaining
    for (const request of matched) this.pendingBytes -= request.frameLength || 0
    this.settleDetachedRequests(matched, error)
    this.emitQueueState()
    return matched.length
  }

  /**
   * Detaches and rejects every pending (not yet written) request, whatever its owner, as
   * `revokePending` does for one owner, each with its own error; in-flight requests keep their
   * reply and deadline.
   * @public
   * @param {() => Error} createError builds one unwritten request's rejection reason (required)
   * @returns {number} number of pending requests detached and rejected
   * @throws {KafkaJSInvariantViolation} when `createError` is not a function
   */
  revokeAllPending(createError) {
    if (typeof createError !== 'function') {
      throw new KafkaJSInvariantViolation('revokeAllPending requires an error factory')
    }
    if (this.pending.length === 0) {
      return 0
    }

    const detached = this.pending
    this.pending = []
    this.pendingBytes = 0
    this.settleDetachedRequests(detached, createError)
    this.emitQueueState()
    return detached.length
  }

  /**
   * Tells the observers the queue changed: the queue-size event, then the queue-empty event that
   * releases `waitForPendingRequests`. Holds `settlingCount` across size publication so reentrant
   * immediate work inside a size listener cannot emit `requestQueueEmpty` ahead of size
   * instrumentation or trigger a duplicate empty notification. Each runs in its own `try`, so a
   * listener that throws stops neither the other nor its caller; the failure is logged.
   * @public
   */
  emitQueueState() {
    this.settlingCount += 1
    try {
      this[PRIVATE.EMIT_QUEUE_SIZE_EVENT]()
    } catch (error) {
      this.reportObserverFailure(error)
    } finally {
      this.settlingCount -= 1
    }

    try {
      this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
    } catch (error) {
      this.reportObserverFailure(error)
    }
  }

  /**
   * Reports an observer failure without allowing a diagnostic to interrupt settlement.
   * @private
   * @param {*} error whatever the observer threw
   * @returns {void}
   */
  reportObserverFailure(error) {
    try {
      this.logger.error('A queue observer failed', {
        broker: this.broker,
        error: describeThrown(error),
        cause: error,
      })
    } catch {}
  }

  /**
   * Hands off a suppressed or interrupted idle transition on the next microtask so an enclosing
   * caller's `catch` handler (such as `Connection#onData` -> `failGeneration`) can close the
   * transport and publish queue state first without stranding drain waiters when no later
   * publication runs. Tracks the latest eligible epoch in `emptyHandoffEpoch` while coalescing
   * microtask scheduling via `emptyPublishScheduled`, so an intervening synchronous empty
   * publication invalidates an older handoff without letting that obsolete callback discard a
   * newer exceptional transition.
   * @private
   * @returns {void}
   */
  scheduleEmptyHandoff() {
    if (!this.isIdle()) {
      return
    }
    this.emptyHandoffEpoch = this.emptyPublishEpoch
    if (this.emptyPublishScheduled) {
      return
    }
    this.emptyPublishScheduled = true
    queueMicrotask(() => {
      this.emptyPublishScheduled = false
      const targetEpoch = this.emptyHandoffEpoch
      this.emptyHandoffEpoch = null
      if (targetEpoch === this.emptyPublishEpoch && this.isIdle()) {
        this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
      }
    })
  }

  /**
   * Reports whether no queued, in-flight, or detached-settling request exists. Encoding belongs
   * to Connection and is checked there before this result permits reaping.
   * @public
   * @returns {boolean} true only when pending, in-flight, and active settlement counts are all zero
   */
  isIdle() {
    return this.pending.length === 0 && this.inflight.size === 0 && this.settlingCount === 0
  }

  /**
   * Resolves once the queue has no pending, in-flight, or detached-settling requests.
   * Registers the drain listener before running the debug diagnostic while deferring fulfillment
   * until the diagnostic returns: if a synchronous logger callback empties the queue and returns
   * normally, the latched notification immediately resolves the promise without stranding the
   * waiter; if a throwing logger object throws (whether before or after emptying the queue), the
   * listener is removed and the promise rejects with the exact thrown value so callers (such as
   * `Connection#disconnect`) receive the original failure without leaking a waiter.
   * @public
   * @returns {Promise<void>}
   */
  waitForPendingRequests() {
    return new Promise((resolve) => {
      if (this.isIdle()) {
        return resolve()
      }

      let inDiagnostic = true
      let emptied = false
      let fired = false
      const onEmpty = () => {
        if (fired) {
          return
        }
        fired = true
        try {
          this.removeListener(REQUEST_QUEUE_EMPTY, onEmpty)
        } catch (cleanupError) {
          this.reportObserverFailure(cleanupError)
        }
        if (inDiagnostic) {
          emptied = true
          return
        }
        resolve()
      }
      this.on(REQUEST_QUEUE_EMPTY, onEmpty)

      try {
        this.logger.debug('Waiting for pending requests', {
          clientId: this.clientId,
          broker: this.broker,
          currentInflightRequests: this.inflight.size,
          currentPendingQueueSize: this.pending.length,
        })
      } catch (error) {
        try {
          this.removeListener(REQUEST_QUEUE_EMPTY, onEmpty)
        } catch (cleanupError) {
          this.reportObserverFailure(cleanupError)
        }
        throw error
      } finally {
        inDiagnostic = false
      }

      if (emptied) {
        resolve()
      }
    })
  }

  /**
   * Clears scheduling handles while keeping the queue reusable.
   * @public
   * @returns {void}
   */
  destroy() {
    clearInterval(this.requestTimeoutIntervalId)
    this.requestTimeoutIntervalId = null
    clearTimeout(this.throttleCheckTimeoutId)
    this.throttleCheckTimeoutId = null
  }

  /**
   * @returns {boolean} whether a request may be written now: the socket is not waiting to drain,
   *   a slot is free and no throttle is in effect
   */
  canSendSocketRequestImmediately() {
    const shouldEnqueue =
      this.drainWait !== null ||
      (this.maxInFlightRequests != null && this.inflight.size >= this.maxInFlightRequests) ||
      (this.throttledUntil > 0 && this.throttledUntil > performance.now())

    return !shouldEnqueue
  }

  /**
   * Sends as many pending requests as throttling and the in-flight limit allow, first in first
   * out, then schedules the next check. Holds `settlingCount` through each queued dispatch's
   * `'Consumed pending request'` diagnostic and `NETWORK_REQUEST_QUEUE_SIZE` publication so
   * reentrant immediate completions cannot publish `requestQueueEmpty` ahead of size
   * instrumentation or before `dispatchFailed` closes a live generation on diagnostic throws.
   * @returns {void}
   * @throws {Error} what sending a pending request, or an observer of that, threw; a failed send
   *   has already rejected its own request
   */
  checkPendingRequests() {
    while (this.pending.length > 0 && this.canSendSocketRequestImmediately()) {
      const pendingRequest = this.pending.shift() // first in first out
      this.pendingBytes -= pendingRequest.frameLength || 0
      const startEpoch = this.emptyPublishEpoch
      let threw = false
      this.settlingCount += 1
      try {
        this.sendSocketRequest(pendingRequest, { queued: true })

        this.logger.debug(`Consumed pending request`, {
          clientId: this.clientId,
          broker: this.broker,
          correlationId: pendingRequest.correlationId,
          pendingDuration: pendingRequest.pendingDuration,
          currentPendingQueueSize: this.pending.length,
        })

        this[PRIVATE.EMIT_QUEUE_SIZE_EVENT]()
      } catch (error) {
        threw = true
        throw error
      } finally {
        this.settlingCount -= 1
        if (threw && (this.pendingEmptyPublish || this.emptyPublishEpoch === startEpoch)) {
          this.scheduleEmptyHandoff()
        }
      }

      this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
    }

    this.scheduleCheckPendingRequests()
  }

  /**
   * Ends the queue's work after its own dispatch timer threw (a send or an observer of it), where
   * no caller can receive the error, as a response's dispatch failure ends the generation: the
   * owner ends the transport, and anything still queued or in flight is then rejected with the
   * same error.
   * @private
   * @param {Error} error what the send threw
   * @returns {void}
   */
  dispatchFailed(error) {
    const emptyPublishEpoch = this.emptyPublishEpoch
    try {
      this.onDispatchFailure(error)
    } catch (failure) {
      this.reportObserverFailure(failure)
    } finally {
      if (!this.isIdle()) {
        this.rejectAll(error)
      } else if (this.emptyPublishEpoch === emptyPublishEpoch) {
        this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
      }
    }
  }

  /**
   * Ensure that pending requests will be checked in the future
   *
   * Reconciles upstream PRs #1755, #1768, #1667 and #1572 with Countly's production patch:
   * an idle, unthrottled queue schedules nothing (#1704/#1556 busy loop) and the delay is
   * always non-negative (#1751 TimeoutNegativeWarning on Node >= 24). The timer belongs to
   * the queue and must not inherit the requesting invocation's lifetime. Nothing is scheduled
   * while the socket is waiting to drain: the drain checks again.
   * @returns {void}
   */
  scheduleCheckPendingRequests() {
    // If there is already something scheduled we assume that it will be fine, and potentially
    // fix up a new timeout if needed at that time.
    if (this.throttleCheckTimeoutId || this.drainWait !== null) {
      return
    }

    const timeUntilUnthrottled =
      this.throttledUntil > 0 ? Math.ceil(this.throttledUntil - performance.now()) : 0
    const isThrottled = timeUntilUnthrottled > 0

    // Nothing is waiting and no throttle to wait out: there is nothing for a future check to do.
    // Note that if we're merely "overloaded" by having too many inflight requests we will
    // anyway check the queue when one of them gets fulfilled.
    if (this.pending.length === 0 && !isThrottled) {
      return
    }

    const scheduleAt = isThrottled
      ? Math.max(timeUntilUnthrottled, CHECK_PENDING_REQUESTS_INTERVAL)
      : CHECK_PENDING_REQUESTS_INTERVAL

    sharedSetup(() => {
      this.throttleCheckTimeoutId = setTimeout(() => {
        this.throttleCheckTimeoutId = null
        try {
          this.checkPendingRequests()
        } catch (error) {
          this.dispatchFailed(error)
        }
      }, scheduleAt)
    })
  }
}
