const { KafkaJSRequestTimeoutError, KafkaJSNonRetriableError } = require('../../errors')
const events = require('../instrumentationEvents')
const describeThrown = require('../describeThrown')
const { evaluateGuard } = require('../evaluateGuard')

const PRIVATE = {
  STATE: Symbol('private:SocketRequest:state'),
  EMIT_EVENT: Symbol('private:SocketRequest:emitEvent'),
}

const REQUEST_STATE = {
  PENDING: Symbol('PENDING'),
  SENT: Symbol('SENT'),
  COMPLETED: Symbol('COMPLETED'),
  REJECTED: Symbol('REJECTED'),
}

/**
 * SocketRequest abstracts the life cycle of a socket request, making it easier to track
 * request durations and to have individual timeouts per request.
 *
 * @typedef {Object} SocketRequest
 * @property {number} createdAt epoch ms, for events and errors only
 * @property {number} sentAt epoch ms, for events and errors only
 * @property {number} queuedAt monotonic ms at creation
 * @property {number} writtenAt monotonic ms at the write; the request timeout counts from it
 * @property {number} pendingDuration
 * @property {number} duration
 * @property {number} requestTimeout
 * @property {string} broker
 * @property {string} clientId
 * @property {RequestEntry} entry
 * @property {boolean} expectResponse
 * @property {Function} send
 * @property {Function} timeout
 * @property {Function} afterTimeout
 * @property {(frameLength?: number) => Error|null} guard
 * @property {*|ReadonlyArray<*>|null} owner
 *
 * @typedef {Object} RequestEntry
 * @property {string} apiKey
 * @property {string} apiName
 * @property {number} apiVersion
 * @property {number} correlationId
 * @property {Function} resolve
 * @property {Function} reject
 */
module.exports = class SocketRequest {
  /**
   * @param {Object} options
   * @param {number} options.requestTimeout
   * @param {string} options.broker - e.g: 127.0.0.1:9092
   * @param {string} options.clientId
   * @param {RequestEntry} options.entry
   * @param {boolean} options.expectResponse
   * @param {number} [options.frameLength] complete frame bytes, supplied to the transmission guard
   * @param {object|null} [options.telemetrySink=null] private numeric collector
   * @param {object|null} [options.telemetrySlot=null] captured slot reference
   * @param {(() => (() => void)|void)|null} [options.onWrite=null] private pre-write hook
   *   immediately before synchronous send; an optional returned commit callback runs after a
   *   successful synchronous write and in-flight registration
   * @param {Function} options.send
   * @param {() => void} options.timeout bookkeeping the queue does when this request times out
   * @param {(socketRequest: SocketRequest) => void} [options.afterTimeout] called once the request was rejected with its own
   *   timeout error, before the `NETWORK_REQUEST_TIMEOUT` event
   * @param {(frameLength?: number) => Error|null} [options.guard] checked by `refusal()` at dispatch just before the request is written
   * @param {*|Array<*>|null} [options.owner=null] internal attempt or binding identity (or array of identities for batched requests; snapshotted into an immutable copy at construction)
   * @param {import("../../instrumentation/emitter")} [options.instrumentationEmitter=null]
   * @param {import("../../../types").Logger} [options.logger] where a failing event listener is logged
   */
  constructor({
    requestTimeout,
    broker,
    clientId,
    entry,
    expectResponse,
    send,
    timeout,
    afterTimeout = null,
    guard = null,
    owner = null,
    frameLength,
    telemetrySink = null,
    telemetrySlot = null,
    onWrite = null,
    instrumentationEmitter = null,
    logger = null,
  }) {
    this.createdAt = Date.now()
    this.queuedAt = performance.now()
    this.requestTimeout = requestTimeout
    this.broker = broker
    this.clientId = clientId
    this.entry = entry
    this.correlationId = entry.correlationId
    this.expectResponse = expectResponse
    this.sendRequest = send
    this.timeoutHandler = timeout
    this.afterTimeout = afterTimeout
    this.guard = guard
    this.owner = Array.isArray(owner) ? Object.freeze(owner.slice()) : owner
    this.frameLength = frameLength
    this.logger = logger
    this.telemetrySink = telemetrySink
    this.telemetrySlot = telemetrySlot
    this.onWrite = onWrite

    this.sentAt = null
    this.writtenAt = null
    this.duration = null
    this.pendingDuration = null

    this[PRIVATE.STATE] = REQUEST_STATE.PENDING
    this[PRIVATE.EMIT_EVENT] = (eventName, payload) =>
      instrumentationEmitter && instrumentationEmitter.emit(eventName, payload)
  }

  /**
   * Reports whether this request belongs to `owner`.
   *
   * Matches either the captured single owner identity or the immutable owner snapshot captured at
   * construction for a batched request. Requests without an owner never match.
   *
   * @param {*} owner internal attempt or binding identity to match
   * @returns {boolean} true when this request is owned by `owner`
   */
  matchesOwner(owner) {
    if (owner == null || this.owner == null) {
      return false
    }
    if (this.owner === owner) {
      return true
    }
    return Array.isArray(this.owner) && this.owner.includes(owner)
  }

  /**
   * Evaluates the frame-aware pre-write guard immediately before dispatch. Must only be called on
   * the transmission path because passing `this.frameLength` permits callers to record write
   * accounting.
   *
   * @returns {Error|null} why this request must not be written, from its guard; null when it may be.
   *   A guard that throws refuses with the Error it threw, or, for another value, with a
   *   `KafkaJSNonRetriableError` it caused.
   */
  refusal() {
    return evaluateGuard(this.guard, this.frameLength)
  }

  /**
   * Writes the request and marks it sent.
   * @returns {*} what the socket write returned: `false` when the socket did not take it all
   * @throws {Error} what the write threw
   */
  send() {
    this.throwIfInvalidState({
      accepted: [REQUEST_STATE.PENDING],
      next: REQUEST_STATE.SENT,
    })

    const written = this.sendRequest()
    // The send closure holds the encoded frame, and the guard's scope may: let both go once the
    // socket has the bytes.
    this.sendRequest = null
    this.guard = null
    this.sentAt = Date.now()
    this.writtenAt = performance.now()
    this.pendingDuration = Math.floor(this.writtenAt - this.queuedAt)
    this[PRIVATE.STATE] = REQUEST_STATE.SENT
    return written
  }

  /**
   * Rejects the request with its own `KafkaJSRequestTimeoutError` first, with no observer run, then
   * lets the owner act (`afterTimeout`), and only then emits `NETWORK_REQUEST_TIMEOUT`, contained.
   */
  timeoutRequest() {
    const { apiName, apiKey, apiVersion } = this.entry
    const requestInfo = `${apiName}(key: ${apiKey}, version: ${apiVersion})`
    const eventData = {
      broker: this.broker,
      clientId: this.clientId,
      correlationId: this.correlationId,
      createdAt: this.createdAt,
      sentAt: this.sentAt,
      pendingDuration: this.pendingDuration,
    }

    this.timeoutHandler()
    this.rejected(new KafkaJSRequestTimeoutError(`Request ${requestInfo} timed out`, eventData))
    this.afterTimeout?.(this)

    try {
      this[PRIVATE.EMIT_EVENT](events.NETWORK_REQUEST_TIMEOUT, {
        ...eventData,
        apiName,
        apiKey,
        apiVersion,
      })
    } catch (error) {
      try {
        this.logger?.error('A request timeout listener failed', {
          broker: this.broker,
          correlationId: this.correlationId,
          error: describeThrown(error),
          cause: error,
        })
      } catch {}
    }
  }

  /**
   * Marks the sent request completed, clears its owner reference so ownership does not outlive
   * settlement, resolves the entry, records telemetry, and emits `NETWORK_REQUEST`.
   *
   * @param {object} result
   * @param {number} result.size decoded payload size in bytes
   * @param {*} result.payload decoded response payload
   * @returns {void}
   */
  completed({ size, payload }) {
    this.throwIfInvalidState({
      accepted: [REQUEST_STATE.SENT],
      next: REQUEST_STATE.COMPLETED,
    })

    const { entry, correlationId, broker, clientId, createdAt, sentAt, pendingDuration } = this

    this[PRIVATE.STATE] = REQUEST_STATE.COMPLETED
    this.duration = Math.floor(performance.now() - this.writtenAt)
    this.owner = null
    entry.resolve({ correlationId, entry, size, payload })

    if (this.expectResponse && this.telemetrySink) {
      try {
        this.telemetrySink.observeRequest(this.telemetrySlot, this.duration)
      } catch {}
    }

    this[PRIVATE.EMIT_EVENT](events.NETWORK_REQUEST, {
      broker,
      clientId,
      correlationId,
      size,
      createdAt,
      sentAt,
      pendingDuration,
      duration: this.duration,
      apiName: entry.apiName,
      apiKey: entry.apiKey,
      apiVersion: entry.apiVersion,
    })
  }

  /**
   * Marks the pending or sent request rejected, clears its owner reference so ownership does not
   * outlive settlement, and invokes the entry's rejection callback.
   *
   * @param {Error} error rejection reason
   * @returns {void}
   */
  rejected(error) {
    this.throwIfInvalidState({
      accepted: [REQUEST_STATE.PENDING, REQUEST_STATE.SENT],
      next: REQUEST_STATE.REJECTED,
    })

    this[PRIVATE.STATE] = REQUEST_STATE.REJECTED
    this.duration = Math.floor(performance.now() - this.writtenAt)
    this.owner = null
    this.sendRequest = null // an unsent request's closure still holds its frame
    this.entry.reject(error)
  }

  /**
   * @private
   */
  throwIfInvalidState({ accepted, next }) {
    if (accepted.includes(this[PRIVATE.STATE])) {
      return
    }

    const current = this[PRIVATE.STATE].toString()

    throw new KafkaJSNonRetriableError(
      `Invalid state, can't transition from ${current} to ${next.toString()}`
    )
  }
}
