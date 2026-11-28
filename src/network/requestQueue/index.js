const { currentDeadline, sharedSetup } = require('../../admin/deadline')
const { EventEmitter } = require('events')
const SocketRequest = require('./socketRequest')
const describeThrown = require('../describeThrown')
const events = require('../instrumentationEvents')
const { KafkaJSInvariantViolation } = require('../../errors')

const PRIVATE = {
  EMIT_QUEUE_SIZE_EVENT: Symbol('private:RequestQueue:emitQueueSizeEvent'),
  EMIT_REQUEST_QUEUE_EMPTY: Symbol('private:RequestQueue:emitQueueEmpty'),
}

const REQUEST_QUEUE_EMPTY = 'requestQueueEmpty'
const CHECK_PENDING_REQUESTS_INTERVAL = 10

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
   *   decides what happens to the requests that remain (the connection fails its generation).
   * @param {(error: Error) => void} [options.onDispatchFailure] Called when sending a queued request
   *   from the queue's own dispatch timer threw (the write, or an observer of it); the owner ends
   *   the transport (the connection fails its generation). Whatever the owner leaves unsettled is
   *   then rejected with the same error.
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
    this.afterTimeout = (socketRequest) => {
      this.onRequestTimeout(socketRequest)
      this.emitQueueState()
    }

    this.inflight = new Map()
    this.pending = []
    this.lastActivityAt = Date.now()

    /**
     * Until when this request queue is throttled and shouldn't send requests
     *
     * The value represents the timestamp of the end of the throttling in ms-since-epoch. If the value
     * is smaller than the current timestamp no throttling is active.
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

    this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY] = () => {
      if (this.pending.length === 0 && this.inflight.size === 0) {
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

      this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY]()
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
            if (Date.now() - request.sentAt > request.requestTimeout) {
              request.timeoutRequest()
            }
          })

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
      const minimumThrottledUntil = Date.now() + clientSideThrottleTime
      this.throttledUntil = Math.max(minimumThrottledUntil, this.throttledUntil)
      this.debugContained(`Client side throttling in effect for ${clientSideThrottleTime}ms`)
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

  createSocketRequest(pushedRequest) {
    const { correlationId } = pushedRequest.entry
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
        pushedRequest.sendRequest()
      },
      timeout: () => {
        this.inflight.delete(correlationId)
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
   * @property {Function|null} [onWrite] private commit; a thrown refusal rejects before in-flight ownership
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
    this.lastActivityAt = Date.now()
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
        if (index >= 0) this.pending.splice(index, 1)
        socketRequest.rejected(error)
        if (this.pending.length === 0) {
          clearTimeout(this.throttleCheckTimeoutId)
          this.throttleCheckTimeoutId = null
        }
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
   * @param {SocketRequest} socketRequest captured pending request
   * @returns {void}
   * @throws {Error} what the send threw, after this request was rejected with it
   */
  sendSocketRequest(socketRequest) {
    const refusal = socketRequest.refusal()
    if (refusal) {
      socketRequest.rejected(refusal)
      return
    }

    if (socketRequest.onWrite) {
      try {
        socketRequest.onWrite()
      } catch (error) {
        socketRequest.rejected(error)
        this.emitQueueState()
        return
      }
    }

    try {
      socketRequest.send()
    } catch (error) {
      if (this.inflight.get(socketRequest.correlationId) === socketRequest) {
        this.inflight.delete(socketRequest.correlationId)
      }
      socketRequest.rejected(error)
      this.emitQueueState()
      throw error
    }

    if (!socketRequest.expectResponse) {
      this.lastActivityAt = socketRequest.sentAt
      this.debugContained(`Request does not expect a response, resolving immediately`, {
        clientId: this.clientId,
        broker: this.broker,
        correlationId: socketRequest.correlationId,
      })

      this.inflight.delete(socketRequest.correlationId)
      socketRequest.completed({ size: 0, payload: null })
    }
  }

  /**
   * Completes the request the response belongs to, after sending the pending requests the freed
   * slot admits. The request has left the in-flight set by then and no teardown can reach it, so
   * it is completed even when sending a pending request, or an observer of that, throws: the
   * valid response is delivered and the exception then propagates to the caller.
   * @public
   * @param {object} response
   * @param {number} response.correlationId
   * @param {Buffer} response.payload
   * @param {number} response.size
   * @throws {Error} what sending a pending request, or an observer of that, threw
   */
  fulfillRequest({ correlationId, payload, size }) {
    this.lastActivityAt = Date.now()
    const socketRequest = this.inflight.get(correlationId)
    this.inflight.delete(correlationId)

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
   * Rejects every in-flight and pending request, in send order, with `error`, after the queue was
   * emptied. A rejection runs no observer, so the queue is settled before anything else can run.
   * @public
   * @param {Error} error
   */
  settleAll(error) {
    const requests = [...this.inflight.values(), ...this.pending]
    this.pending = []
    this.inflight.clear()

    for (const socketRequest of requests) {
      socketRequest.rejected(error)
    }
  }

  /**
   * Detaches and rejects every pending (not yet written) request belonging to `owner`, leaving
   * already-written in-flight requests and other owners' queued requests untouched in their
   * original order.
   *
   * Matching entries are detached before any rejection or observer runs, so re-entrant
   * revocations or enqueues observe the post-eviction queue and every entry settles at most once.
   * When an entry's pre-write guard already refuses it, that refusal error wins over `error`. If
   * neither the guard nor `error` supplies a reason, the entry remains queued. When at least one
   * entry is detached, the throttle timer is cleared if no pending entries remain and queue-state
   * observers (including `waitForPendingRequests`) are notified once.
   *
   * @public
   * @param {*} owner internal attempt or binding identity attached to queued requests
   * @param {Error|null} [error=null] fallback rejection reason when an entry's pre-write guard returns null
   * @returns {number} number of pending requests detached and rejected
   */
  revokePending(owner, error = null) {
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

    let revokedCount = 0
    if (error) {
      this.pending = remaining
      revokedCount = matched.length
      for (const socketRequest of matched) {
        socketRequest.rejected(socketRequest.refusal() || error)
      }
    } else {
      const refused = []
      for (const socketRequest of matched) {
        const reason = socketRequest.refusal()
        if (reason) {
          refused.push({ socketRequest, reason })
        }
      }

      if (refused.length === 0) {
        return 0
      }

      const pendingSet = new Set(this.pending)
      const toReject = refused.filter(({ socketRequest }) => pendingSet.has(socketRequest))
      if (toReject.length === 0) {
        return 0
      }

      const refusedSet = new Set(toReject.map(({ socketRequest }) => socketRequest))
      this.pending = this.pending.filter((socketRequest) => !refusedSet.has(socketRequest))
      revokedCount = toReject.length
      for (const { socketRequest, reason } of toReject) {
        socketRequest.rejected(reason)
      }
    }

    if (this.pending.length === 0) {
      clearTimeout(this.throttleCheckTimeoutId)
      this.throttleCheckTimeoutId = null
    }

    this.emitQueueState()
    return revokedCount
  }

  /**
   * Tells the observers the queue changed: the queue-size event, then the queue-empty event that
   * releases `waitForPendingRequests`. Each runs in its own `try`, so a listener that throws
   * stops neither the other nor its caller; the failure is logged.
   * @public
   */
  emitQueueState() {
    for (const emit of [
      this[PRIVATE.EMIT_QUEUE_SIZE_EVENT],
      this[PRIVATE.EMIT_REQUEST_QUEUE_EMPTY],
    ]) {
      try {
        emit()
      } catch (error) {
        this.reportObserverFailure(error)
      }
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
   * Reports whether neither a queued nor an in-flight request exists. Encoding
   * belongs to Connection and is checked there before this result permits reaping.
   * @public
   * @returns {boolean} true only when both populations are empty
   */
  isIdle() {
    return this.pending.length === 0 && this.inflight.size === 0
  }

  /**
   * @public
   */
  waitForPendingRequests() {
    return new Promise((resolve) => {
      if (this.pending.length === 0 && this.inflight.size === 0) {
        return resolve()
      }

      this.logger.debug('Waiting for pending requests', {
        clientId: this.clientId,
        broker: this.broker,
        currentInflightRequests: this.inflight.size,
        currentPendingQueueSize: this.pending.length,
      })

      this.once(REQUEST_QUEUE_EMPTY, () => resolve())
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

  canSendSocketRequestImmediately() {
    const shouldEnqueue =
      (this.maxInFlightRequests != null && this.inflight.size >= this.maxInFlightRequests) ||
      this.throttledUntil > Date.now()

    return !shouldEnqueue
  }

  /**
   * Sends as many pending requests as throttling and the in-flight limit allow, first in first
   * out, then schedules the next check.
   * @returns {void}
   * @throws {Error} what sending a pending request, or an observer of that, threw; a failed send
   *   has already rejected its own request
   */
  checkPendingRequests() {
    while (this.pending.length > 0 && this.canSendSocketRequestImmediately()) {
      const pendingRequest = this.pending.shift() // first in first out
      this.sendSocketRequest(pendingRequest)

      this.logger.debug(`Consumed pending request`, {
        clientId: this.clientId,
        broker: this.broker,
        correlationId: pendingRequest.correlationId,
        pendingDuration: pendingRequest.pendingDuration,
        currentPendingQueueSize: this.pending.length,
      })

      this[PRIVATE.EMIT_QUEUE_SIZE_EVENT]()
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
    try {
      this.onDispatchFailure(error)
    } catch (failure) {
      this.reportObserverFailure(failure)
    } finally {
      if (!this.isIdle()) this.rejectAll(error)
    }
  }

  /**
   * Ensure that pending requests will be checked in the future
   *
   * Reconciles upstream PRs #1755, #1768, #1667 and #1572 with Countly's production patch:
   * an idle, unthrottled queue schedules nothing (#1704/#1556 busy loop) and the delay is
   * always non-negative (#1751 TimeoutNegativeWarning on Node >= 24). The timer belongs to
   * the queue and must not inherit the requesting invocation's lifetime.
   */
  scheduleCheckPendingRequests() {
    // If there is already something scheduled we assume that it will be fine, and potentially
    // fix up a new timeout if needed at that time.
    if (this.throttleCheckTimeoutId) {
      return
    }

    const timeUntilUnthrottled = this.throttledUntil - Date.now()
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
