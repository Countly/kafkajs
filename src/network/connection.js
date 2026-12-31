const { currentDeadline, sharedSetup } = require('../admin/deadline')
const { isNativeError } = require('util').types
const describeThrown = require('./describeThrown')
const { evaluateGuard, throwIfRefused } = require('./evaluateGuard')
const createSocket = require('./socket')
const { detachSocket } = createSocket
const createRequest = require('../protocol/request')
const { frameSync } = require('../protocol/request')
const Decoder = require('../protocol/decoder')
const { NETWORK_AUTHENTICATION_FAILURE } = require('./instrumentationEvents')
const {
  KafkaJSError,
  KafkaJSConnectionError,
  KafkaJSNonRetriableError,
  KafkaJSConnectionClosedError,
  KafkaJSInvalidFrameError,
} = require('../errors')
const { INT_32_MAX_VALUE, DEFAULT_MAX_RESPONSE_SIZE } = require('../constants')
const FrameBuffer = require('./frameBuffer')
const getEnv = require('../env')
const RequestQueue = require('./requestQueue')
const { CONNECTION_STATUS, CONNECTED_STATUS } = require('./connectionStatus')
const loadDeferred = require('../utils/loadDeferred')
const sharedPromiseTo = require('../utils/sharedPromiseTo')
const Long = require('../utils/long')
const { ConnectionSetupPolicy, SetupAttempt } = require('./connectionSetup')
const { attachResponseSource } = require('../broker/failureSource')
const apiKeys = require('../protocol/requests/apiKeys')
const { responseHeaderVersion, RESPONSE_HEADER_V1 } = require('../protocol/headers')

/** Fulfilled ordering seed shared outside request ownership. */
const EMPTY_QUEUE = sharedSetup(() => Promise.resolve())

const requestInfo = ({ apiName, apiKey, apiVersion }) =>
  `${apiName}(key: ${apiKey}, version: ${apiVersion})`

/**
 * The response header of a flexible version carries a tagged-field buffer after the
 * correlation id. `processData` only knows the correlation id, so the buffer is consumed here,
 * where the request entry says which `(apiKey, apiVersion)` produced this payload. ApiVersions
 * is the standing exception: its response header is always v0.
 * @see https://kafka.apache.org/43/design/protocol
 * @param {{ apiKey: number, apiVersion: number }} entry
 * @param {Buffer} payload the response bytes after the correlation id
 * @returns {Buffer} the body the codec should decode
 */
const responseBody = ({ apiKey, apiVersion }, payload) => {
  if (responseHeaderVersion(apiKey, apiVersion) !== RESPONSE_HEADER_V1) {
    return payload
  }

  // Fast path: no broker sends a non-empty response header tag buffer today, and this runs on
  // every response, so the common case skips allocating a Decoder and a Map to consume one byte.
  if (payload[0] === 0) {
    return payload.slice(1)
  }

  const decoder = new Decoder(payload)
  decoder.readTaggedFields()
  return payload.slice(decoder.offset)
}

/**
 * @param request - request from protocol
 * @returns {boolean}
 */
const isAuthenticatedRequest = (request) => {
  return ![apiKeys.ApiVersions, apiKeys.SaslHandshake, apiKeys.SaslAuthenticate].includes(
    request.apiKey
  )
}

/** APIs whose broker payloads can contain credentials, including echoed error text. */
const SENSITIVE_API_KEYS = new Set([
  apiKeys.SaslAuthenticate,
  apiKeys.CreateDelegationToken,
  apiKeys.RenewDelegationToken,
  apiKeys.ExpireDelegationToken,
  apiKeys.DescribeDelegationToken,
  apiKeys.DescribeUserScramCredentials,
  apiKeys.AlterUserScramCredentials,
])

/** APIs whose responses carry config values, or broker error text that can echo them. */
const CONFIDENTIAL_API_KEYS = new Set([
  apiKeys.DescribeConfigs,
  apiKeys.CreateTopics,
  apiKeys.AlterConfigs,
  apiKeys.IncrementalAlterConfigs,
])

/** Whether this loaded copy of the module has already attempted the extended-dump warning. */
let extendedDumpWarned = false

/** APIs whose responses carry records. */
const CONTENT_API_KEYS = new Set([apiKeys.Fetch, apiKeys.ShareFetch])

/**
 * The only APIs whose frame may be built at the instant of its write: the membership frames, which
 * must state what the member owns when they leave, not when they were queued.
 */
const WRITE_TIME_API_KEYS = new Set([apiKeys.ConsumerGroupHeartbeat, apiKeys.JoinGroup])

/**
 * Builds a write-time frame from the request as it is now. It must keep the API and version the
 * request was admitted and will be decoded under.
 * @param {() => object} prepareAtWrite returns the protocol request, with `encodeSync`
 * @param {{ apiKey: number, apiVersion: number }} admitted the request the entry was queued as
 * @param {number} correlationId
 * @param {string} clientId
 * @returns {import('../protocol/encoder')} the complete frame
 * @throws {KafkaJSNonRetriableError} when the built request is of another API or version
 */
const frameAtWrite = (prepareAtWrite, admitted, correlationId, clientId) => {
  const request = prepareAtWrite()
  if (request.apiKey !== admitted.apiKey || request.apiVersion !== admitted.apiVersion) {
    throw new KafkaJSNonRetriableError('A request built at its write changed its API or version')
  }
  return frameSync({ correlationId, clientId, request })
}

/**
 * Decides what the DEBUG logs of a response may show, for both the decoded data and the raw bytes
 * of a failed one. `sensitive` and `confidential` are never shown; `content` only when both
 * buffer flags are set; `plain` always as data, and as raw bytes with the first flag.
 * @param {number} apiKey
 * @returns {'sensitive'|'confidential'|'content'|'plain'}
 */
const responseLogPolicy = (apiKey) => {
  if (SENSITIVE_API_KEYS.has(apiKey)) return 'sensitive'
  if (CONFIDENTIAL_API_KEYS.has(apiKey)) return 'confidential'
  if (CONTENT_API_KEYS.has(apiKey)) return 'content'
  return 'plain'
}

/**
 * The raw bytes of a failed response as its DEBUG log may show them.
 * @param {'sensitive'|'confidential'|'content'|'plain'} policy see `responseLogPolicy`
 * @param {*} payload the response bytes
 * @param {boolean} showBuffers whether the first buffer flag is set
 * @param {boolean} showContent whether both buffer flags are set
 * @returns {*} the payload, or its filtered stand-in
 */
const loggedPayload = (policy, payload, showBuffers, showContent) => {
  if (policy === 'sensitive' || policy === 'confidential') return '[filtered]'
  const shown = policy === 'content' ? showContent : showBuffers || !Buffer.isBuffer(payload)
  return shown ? payload : { type: 'Buffer', data: '[filtered]' }
}

const PRIVATE = {
  SHOULD_REAUTHENTICATE: Symbol('private:Connection:shouldReauthenticate'),
  SESSION_REFUSAL: Symbol('private:Connection:sessionRefusal'),
  AUTHENTICATE: Symbol('private:Connection:authenticate'),
  PREPARE: Symbol('private:Connection:prepare'),
  PREPARE_AT_WRITE: Symbol('private:Connection:prepareAtWrite'),
  ENQUEUE: Symbol('private:Connection:enqueue'),
  ENQUEUE_AT_WRITE: Symbol('private:Connection:enqueueAtWrite'),
  QUEUED: Symbol('private:Connection:queued'),
  CONNECT: Symbol('private:Connection:connect'),
  CONNECT_ATTEMPT: Symbol('private:Connection:connectAttempt'),
  ABORT_CONNECT: Symbol('private:Connection:abortConnect'),
}

module.exports = class Connection {
  /**
   * @param {Object} options
   * @param {string} options.host
   * @param {number} options.port
   * @param {import("../../types").Logger} options.logger
   * @param {import("../../types").ISocketFactory} options.socketFactory
   * @param {string} [options.clientId='kafkajs']
   * @param {number} options.requestTimeout The maximum amount of time the client will wait for the response of a request,
   *                                in milliseconds
   * @param {string} [options.rack=null]
   * @param {Object} [options.ssl=null] Options for the TLS Secure Context. It accepts all options,
   *                            usually "cert", "key" and "ca". More information at
   *                            https://nodejs.org/api/tls.html#tls_tls_createsecurecontext_options
   * @param {Object} [options.sasl=null] Attributes used for SASL authentication. Options based on the
   *                             key "mechanism". Connection is not actively using the SASL attributes
   *                             but acting as a data object for this information
   * @param {object|null} [options.authenticationOwner=null] private persistent whole-mechanism shell
   * @param {number} [options.reauthenticationThreshold=10000]
   * @param {number} options.connectionTimeout Resolved base in milliseconds
   * @param {number} [options.connectionTimeoutMax] Resolved setup ceiling
   * @param {number} [options.reconnectBackoff] Resolved retry wait base
   * @param {number} [options.reconnectBackoffMax] Resolved retry wait ceiling
   * @param {number} [options.authenticationTimeout] Whole-SASL cap in milliseconds
   * @param {number} [options.connectionsMaxIdle=540000] Idle milliseconds; 0 disables.
   *   Preparation, queued work and in-flight work prevent deliberate reaping.
   * @param {ConnectionSetupPolicy} [options.setupPolicy] Policy resolved before downstream defaults
   * @param {() => SetupAttempt} [options.beginSetup] Current shared node owner callback
   * @param {boolean} [options.enforceRequestTimeout]
   * @param {number} [options.maxResponseSize=104857600] The largest response body accepted, in bytes,
   *                                            the 4-byte length prefix excluded. A larger, negative or
   *                                            impossibly short frame closes the connection with
   *                                            `KafkaJSInvalidFrameError`.
   * @param {number|null} [options.maxInFlightRequests=5] The maximum number of unacknowledged requests on a
   *                                            connection before enqueuing (Java's
   *                                            max.in.flight.requests.per.connection default).
   *                                            Pass null for unbounded (the pre-3.0 behavior).
   * @param {import("../instrumentation/emitter")} [options.instrumentationEmitter=null]
   * @param {object|null} [options.telemetrySink=null] private numeric collector; null on telemetry sockets
   * @param {object|null} [options.telemetrySlot=null] pre-issued node slot, never an endpoint label
   * @param {(errorMessage: string) => void} [options.onAuthenticationFailure=null] Called with a
   *                                            sanitized description (mechanism, broker, stage)
   *                                            when the broker rejects SaslAuthenticate (code 58),
   *                                            after the NETWORK_AUTHENTICATION_FAILURE event is
   *                                            emitted. Used by ConnectionPool to blackout the broker.
   * @param {() => void} [options.onUnanswered=null] Called when a request timed out
   * @param {() => void} [options.onAnswered=null] Called for every response
   */
  constructor({
    host,
    port,
    logger,
    socketFactory,
    requestTimeout,
    reauthenticationThreshold = 10000,
    rack = null,
    ssl = null,
    sasl = null,
    authenticationOwner = null,
    clientId = 'kafkajs',
    connectionTimeout,
    authenticationTimeout,
    connectionsMaxIdle = 540000,
    connectionTimeoutMax,
    reconnectBackoff,
    reconnectBackoffMax,
    setupPolicy,
    beginSetup,
    enforceRequestTimeout = true,
    maxResponseSize = DEFAULT_MAX_RESPONSE_SIZE,
    maxInFlightRequests = 5,
    instrumentationEmitter = null,
    onAuthenticationFailure = null,
    onUnanswered = null,
    onAnswered = null,
    telemetrySink = null,
    telemetrySlot = null,
  }) {
    this.host = host
    this.port = port
    this.rack = rack
    this.clientId = clientId
    this.broker = `${this.host}:${this.port}`
    this.logger = logger.namespace('Connection')

    this.socketFactory = socketFactory
    this.ssl = ssl
    this.sasl = sasl
    this.authenticationOwner = authenticationOwner

    this.requestTimeout = requestTimeout
    this.connectionTimeout = connectionTimeout
    this.connectionsMaxIdle = connectionsMaxIdle
    this.preparing = 0
    this.idleTimer = null
    this.idleReadyAttempt = null
    this.setupPolicy =
      setupPolicy ||
      ConnectionSetupPolicy.resolve({
        connectionTimeout,
        connectionTimeoutMax,
        reconnectBackoff,
        reconnectBackoffMax,
        authenticationTimeout,
      })
    this.connectionTimeout = this.setupPolicy.timeoutBase
    this.connectionTimeoutMax = connectionTimeoutMax ?? this.setupPolicy.timeoutCeiling
    this.reconnectBackoff = reconnectBackoff ?? this.setupPolicy.waitBase
    this.reconnectBackoffMax = reconnectBackoffMax ?? this.setupPolicy.waitCeiling
    this.authenticationTimeout = this.setupPolicy.authenticationTimeout
    this.beginSetup =
      beginSetup || (() => new SetupAttempt({ address: this.broker, policy: this.setupPolicy }))
    this.setupAttempt = null
    this.authEpisode = null
    /** @type {(() => Error)|null} set once by `revokeAdmission`: builds each later request's refusal */
    this.admissionRevoked = null
    this.reauthenticationThreshold = reauthenticationThreshold
    this.instrumentationEmitter = instrumentationEmitter
    this.onAuthenticationFailure = onAuthenticationFailure
    this.onAnswered = onAnswered
    this.telemetrySink = telemetrySink
    this.telemetrySlot = telemetrySlot
    this.telemetryPool = null

    /**
     * Splits what the socket delivers into response frames; reset on every connect and every close.
     * @type {FrameBuffer}
     */
    this.frames = new FrameBuffer({
      maxBodySize: maxResponseSize,
      broker: this.broker,
      onFrame: (body) => this.fulfillFrame(body),
      minBodyOf: (correlationId) => this.minBodyOf(correlationId),
    })

    this.connectionStatus = CONNECTION_STATUS.DISCONNECTED
    this.correlationId = 0

    /**
     * Bumped every time a socket is established. Version information learned over one socket is
     * only valid for that socket (KIP-35), so callers key their caches on this.
     * @type {number}
     */
    this.generation = 0

    /**
     * Identifies the current `connect()` attempt (0 = none yet). Taken before the socket for
     * that attempt is created — not after, and not derived from `this.socket` — so an attempt
     * is recognised as current regardless of when its `socketFactory` calls `onConnect`, and so
     * that `disconnect()` can invalidate a superseded attempt by bumping this counter alone.
     * @type {number}
     */
    this.connectAttempt = 0

    /**
     * Rejects the in-flight `connect()` attempt, if any; set for the lifetime of one attempt and
     * cleared once it settles. `disconnect()` calls it so a caller blocked on `connect()` is
     * rejected immediately when the attempt is superseded, rather than left to its own timeout.
     * @type {((error: Error) => void)|null}
     */
    this[PRIVATE.ABORT_CONNECT] = null

    this.requestQueue = new RequestQueue({
      instrumentationEmitter,
      maxInFlightRequests,
      requestTimeout,
      enforceRequestTimeout,
      clientId,
      broker: this.broker,
      logger: logger.namespace('RequestQueue'),
      isConnected: () => this.isConnected(),
      onRequestTimeout: () => {
        onUnanswered?.()
        const error = new KafkaJSConnectionClosedError('Closed connection', {
          host: this.host,
          port: this.port,
        })
        this.setupAttempt?.fail(error)
        try {
          this.closeGeneration(error)
        } catch (reason) {
          try {
            this.logError('Failed to close the timed-out connection', {
              error: describeThrown(reason),
              cause: reason,
            })
          } catch {}
        }
      },
      onDispatchFailure: (error) => this.failGeneration(error),
      whenDrained: (callback) => {
        const socket = this.socket
        socket.once('drain', callback)
        return () => socket.removeListener('drain', callback)
      },
    })

    this.versions = null

    const log =
      (level) =>
      (message, extra = {}) => {
        const logFn = this.logger[level]
        logFn(message, { broker: this.broker, clientId, ...extra })
      }

    this.logDebug = log('debug')
    this.logWarn = log('warn')
    this.logError = log('error')

    const env = getEnv()
    this.shouldLogBuffers = env.KAFKAJS_DEBUG_PROTOCOL_BUFFERS === '1'
    this.shouldLogFetchBuffer =
      this.shouldLogBuffers && env.KAFKAJS_DEBUG_EXTENDED_PROTOCOL_BUFFERS === '1'
    if (this.shouldLogFetchBuffer && !extendedDumpWarned) {
      extendedDumpWarned = true
      try {
        this.logWarn(
          'KAFKAJS_DEBUG_PROTOCOL_BUFFERS and KAFKAJS_DEBUG_EXTENDED_PROTOCOL_BUFFERS are both set: record keys, values and headers will be written to the log'
        )
      } catch {}
    }

    this.authenticatedAt = null
    this.sessionLifetime = Long.ZERO

    /**
     * Settles once the latest request of the current attempt has reached the request queue,
     * whatever its outcome. Settlement and generation close release the tail's request scope.
     * Each `connect()` attempt starts a fresh order, so an ended attempt never holds up the next.
     */
    this[PRIVATE.QUEUED] = EMPTY_QUEUE

    /**
     * @private
     * @returns {Promise}
     */
    this[PRIVATE.AUTHENTICATE] = (options) => this.authenticate(options)

    this[PRIVATE.CONNECT] = sharedPromiseTo(async (supplied, preDialGuard, preDialCancel) => {
      if (!supplied && this.connectionStatus === CONNECTION_STATUS.CONNECTED) return true
      const attempt = supplied || this.beginSetup()
      this.setupAttempt = attempt
      try {
        if (attempt.waitMs() > 0) {
          const unown = preDialCancel?.((error) => {
            if (attempt.deadline === Infinity) attempt.cancel(error)
          })
          try {
            await attempt.wait()
          } finally {
            unown?.()
          }
        } else {
          attempt.assertCurrent()
        }
        const preDialRefusal = evaluateGuard(preDialGuard)
        if (preDialRefusal) {
          attempt.cancel(preDialRefusal)
          throw preDialRefusal
        }
        attempt.arm((error) => {
          if (this.setupAttempt === attempt) this.failGeneration(error)
        })
        await attempt.guard(this[PRIVATE.CONNECT_ATTEMPT](), {
          phase: 'TCP/TLS',
        })
        if (!supplied && !attempt.brokerManaged) {
          this.finishSetup(attempt)
        }
        return true
      } catch (error) {
        attempt.fail(error)
        throw error
      }
    })
  }

  /**
   * Installs a trusted numeric observer and pre-issued slot outside request completion.
   * The factory adapter never installs one on a dedicated telemetry transport.
   * @param {object|null} sink owned collector, null when disabled
   * @param {object|null} slot current metadata binding
   * @param {object|null} [pool=null] private normal pool, used only to release inactivity on teardown
   * @returns {void} requests already created retain their original observer and slot
   */
  setTelemetryObserver(sink, slot, pool = null) {
    this.telemetrySink = sink
    this.telemetrySlot = slot
    this.telemetryPool = sink ? pool : null
  }

  /**
   * Marks the node inactive once no socket of its normal pool is connected, so collector
   * eviction prefers it. The collector is trusted library code; a failure never reaches teardown.
   * @private
   * @returns {void} a no-op without an installed observer
   */
  releaseTelemetryNode() {
    if (!this.telemetrySink || !this.telemetryPool) return
    try {
      if (!this.telemetryPool.isConnected()) this.telemetrySink.releaseNode(this.telemetrySlot)
    } catch {}
  }

  setVersions(versions) {
    this.versions = versions
  }

  isConnected() {
    return CONNECTED_STATUS.includes(this.connectionStatus)
  }

  /**
   * Connects this connection's socket, negotiating nothing itself. Concurrent callers — the
   * request path calls this whenever a socket looks disconnected, with no lock — share one
   * underlying attempt and settle together, so at most one socket is ever being created at a
   * time for this connection.
   *
   * @public
   * @param {{ attempt?: SetupAttempt }} [options] externally managed broker readiness budget
   * @returns {Promise<boolean>} socket established within its original budget
   * @throws {KafkaJSConnectionError} on cancellation, expiry or transport failure
   */
  connect({ attempt, preDialGuard, preDialCancel } = {}) {
    const operation = currentDeadline()
    if (operation)
      return operation.wait(() =>
        sharedSetup(() => this[PRIVATE.CONNECT](attempt, preDialGuard, preDialCancel))
      )
    return this[PRIVATE.CONNECT](attempt, preDialGuard, preDialCancel)
  }

  /**
   * The actual connect attempt, wrapped by `connect()` in `sharedPromiseTo` so overlapping
   * callers share it. Every socket event handler below is tied to this attempt's token
   * (`this.connectAttempt`), taken *before* `createSocket` runs so a `socketFactory` that
   * invokes `onConnect` synchronously — a documented extension point — is still recognised as
   * current; comparing against `this.socket` instead broke exactly that case. A later attempt,
   * or a `disconnect()` call, bumps `this.connectAttempt` and turns every handler here into a
   * no-op for the attempt it belonged to.
   *
   * @private
   * @returns {Promise}
   */
  [PRIVATE.CONNECT_ATTEMPT]() {
    return new Promise((resolve, reject) => {
      // CONNECTED_STATUS treats DISCONNECTING as "connected" so requests already in flight can
      // still complete while draining — right for send()/RequestQueue, wrong here: resolving
      // `true` while a disconnect() is in progress would hand back a connection that is seconds
      // (or a tick) from being DISCONNECTED, with no new socket ever created for this caller.
      if (this.connectionStatus === CONNECTION_STATUS.DISCONNECTING) {
        return reject(
          new KafkaJSConnectionError('Connection is disconnecting', {
            broker: `${this.host}:${this.port}`,
          })
        )
      }

      if (this.isConnected()) {
        return resolve(true)
      }

      this.authenticatedAt = null

      const attempt = ++this.connectAttempt
      const telemetrySink = this.telemetrySink
      const telemetryAttempt = telemetrySink ? {} : null
      this[PRIVATE.QUEUED] = EMPTY_QUEUE
      const isCurrentAttempt = () => this.connectAttempt === attempt

      const abort = (error) => {
        this[PRIVATE.ABORT_CONNECT] = null
        reject(error)
      }
      this[PRIVATE.ABORT_CONNECT] = abort

      const onConnect = () => {
        if (!isCurrentAttempt()) return
        this[PRIVATE.ABORT_CONNECT] = null
        this.frames.reset()
        this.connectionStatus = CONNECTION_STATUS.CONNECTED
        this.requestQueue.scheduleRequestTimeoutCheck()
        this.generation += 1
        if (telemetrySink) {
          try {
            telemetrySink.observeConnection(telemetryAttempt)
          } catch {}
        }
        resolve(true)
      }

      const onData = (data) => {
        if (!isCurrentAttempt()) return
        try {
          this.processData(data)
        } catch (error) {
          let framed = false
          try {
            framed = isNativeError(error) && error instanceof KafkaJSInvalidFrameError
          } catch {}
          this.failGeneration(
            framed
              ? error
              : new KafkaJSInvalidFrameError('Unreadable response frame', {
                  broker: this.broker,
                  reason: 'unreadable',
                  cause: error,
                }),
            framed ? null : 'Unreadable response frame: '
          )
        }
      }

      const onEnd = () => {
        if (!isCurrentAttempt()) return
        const error = this.isConnected()
          ? new KafkaJSConnectionClosedError('Closed connection', {
              host: this.host,
              port: this.port,
            })
          : new KafkaJSConnectionError('Connection closed while connecting', {
              broker: this.broker,
            })
        const beforeHandshake = this.ssl && !this.isConnected()
        this.failGeneration(error)
        if (beforeHandshake) this.warnPlaintextPeer()
      }

      const onError = (e) => {
        if (!isCurrentAttempt()) return
        const error = new KafkaJSConnectionError(
          `Connection error: ${describeThrown(e) || e.code || 'Socket error'}`,
          { broker: this.broker, code: e.code }
        )
        const beforeHandshake = this.ssl && !this.isConnected() && e.code === 'ECONNRESET'
        this.failGeneration(error)
        try {
          this.logError(error.message, { stack: e.stack })
        } catch {}
        if (beforeHandshake) this.warnPlaintextPeer()
      }

      const onTimeout = () => {
        if (!isCurrentAttempt()) return
        const error = new KafkaJSConnectionError('Connection timeout', {
          broker: this.broker,
        })
        this.failGeneration(error)
        try {
          this.logError(error.message)
        } catch {}
      }

      try {
        this.logDebug('Connecting', { ssl: !!this.ssl, sasl: !!this.sasl })
      } catch (error) {
        const native = isNativeError(error)
        this.failGeneration(
          native
            ? error
            : new KafkaJSNonRetriableError('Failed to connect', {
                cause: error,
              }),
          native ? null : 'Failed to connect: '
        )
        return
      }

      try {
        const socket = createSocket({
          socketFactory: this.socketFactory,
          host: this.host,
          port: this.port,
          ssl: this.ssl,
          onConnect,
          onData,
          onEnd,
          onError,
          onTimeout,
        })
        if (!isCurrentAttempt()) {
          socket.destroy()
        } else {
          this.socket = socket
        }
      } catch (e) {
        this.failGeneration(
          new KafkaJSConnectionError('Failed to connect', {
            broker: this.broker,
            cause: e,
          }),
          'Failed to connect: '
        )
      }
    })
  }

  /**
   * Closes this connection: waits for the pending and in-flight requests, for at most
   * `drainTimeout` when given, then ends the generation with the teardown `failGeneration` shares.
   * It rejects any in-flight `connect()` attempt it supersedes (KIP-35 rule 7 depends on a
   * reconnect never leaving a caller hanging past its timeout) with a plain, retriable
   * `KafkaJSConnectionError` — not `KafkaJSConnectionClosedError`, which several `src/cluster/`
   * branches do not recognise by name, since it would otherwise skip seed-broker rotation and
   * metadata refresh on a connect that was merely superseded, not actually refused.
   *
   * The socket to tear down and the epoch to end are captured up front, before the drain yields: a
   * concurrent `disconnect()`/`connect()` pair can otherwise install a new socket while this call is
   * still draining, and its continuation must act on the socket and epoch it owns. A drain that
   * outlives `drainTimeout` ends with the requests still pending rejected with
   * `KafkaJSConnectionClosedError`; `drainTimeout: 0` closes at once. The socket is destroyed, not
   * ended, so a half-open one cannot linger. The connection stays reusable: the next `connect()`
   * opens a new socket.
   *
   * @public
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms to wait for requests to finish; unbounded when omitted
   * @returns {Promise<true>}
   */
  async disconnect({ drainTimeout } = {}) {
    this.cancelSetup(
      new KafkaJSConnectionError('Connection closed while connecting', { broker: this.broker })
    )
    this.authenticatedAt = null
    this.connectionStatus = CONNECTION_STATUS.DISCONNECTING
    const abortConnect = this[PRIVATE.ABORT_CONNECT]
    this[PRIVATE.ABORT_CONNECT] = null
    if (abortConnect) {
      abortConnect(
        new KafkaJSConnectionError('Connection closed while connecting', {
          broker: `${this.host}:${this.port}`,
        })
      )
    }
    const socket = this.socket
    const epoch = this.connectAttempt

    // In-flight requests still need this socket's data handler, so the drain runs on the
    // current epoch; the epoch ends only afterwards.
    let drainFailed = false
    let drainFailure
    try {
      await this.drain(drainTimeout)
    } catch (error) {
      drainFailed = true
      drainFailure = error
    }

    // A newer connect()/disconnect() pair that ran while the drain was yielding already owns
    // this connection's socket and status; this disconnect() has nothing left to do.
    if (this.connectAttempt !== epoch) {
      return true
    }

    let teardownFailure = null
    try {
      this.closeGeneration(
        new KafkaJSConnectionClosedError('Closed connection', {
          host: this.host,
          port: this.port,
        }),
        socket || this.socket
      )
    } catch (reason) {
      teardownFailure = { reason }
    }
    if (drainFailed) {
      try {
        this.logError('Failed to drain connection', {
          error: describeThrown(drainFailure),
          cause: drainFailure,
        })
      } catch {}
    }
    this.requestQueue.emitQueueState()
    if (teardownFailure) throw teardownFailure.reason
    try {
      this.logDebug('disconnected')
    } catch {}
    return true
  }

  /**
   * Ends the current generation at once, synchronously and idempotently: a call on a connection
   * with no live generation does nothing. The order matters, so that no observer and no promise
   * reaction can see a half-failed connection: the attempt ends and the connection is marked
   * disconnected, the socket is destroyed, the framing state is reset, every other in-flight and
   * pending request is rejected with `error`, and only then do the queue's observers run, each
   * contained. A request still encoding is rejected when its encoder returns, and a late reply on
   * the destroyed socket is dropped. The next request reconnects.
   *
   * @public
   * @param {Error} error what every request left on this connection is rejected with
   * @param {string|null} [messagePrefix=null] describe the original cause after close and settlement,
   *   before observers run; only freshly constructed wrappers supply a prefix
   * @returns {void}
   */
  failGeneration(error, messagePrefix = null) {
    this.setupAttempt?.fail(error)
    if (
      !this.socket &&
      !this[PRIVATE.ABORT_CONNECT] &&
      this.connectionStatus === CONNECTION_STATUS.DISCONNECTED
    ) {
      return
    }

    let teardownFailure = null
    try {
      this.closeGeneration(error)
    } catch (reason) {
      teardownFailure = { reason }
    }
    if (messagePrefix !== null) {
      error.message = messagePrefix + describeThrown(error.cause)
    }
    this.requestQueue.emitQueueState()
    if (teardownFailure) throw teardownFailure.reason
    try {
      this.logDebug('Generation failed', {
        cause: describeThrown(error, 'name'),
        ...this.frames.usage,
      })
    } catch {}
  }

  /**
   * The teardown `failGeneration` and `disconnect()` share, with no queue observer run; the private
   * telemetry inactivity release is contained.
   * @private
   * @param {Error} error what the requests left on the connection are rejected with
   * @param {object} [socket=this.socket] the socket of the generation being ended
   * @returns {void}
   * @throws {*} the first failure detaching or destroying the socket, once the rest of the
   *   teardown has run; callers still run the queue observers, then rethrow or log it
   */
  closeGeneration(error, socket = this.socket) {
    clearTimeout(this.idleTimer)
    this.idleTimer = null
    this.idleReadyAttempt = null
    this.preparing = 0
    this.cancelSetup(error)
    const abortConnect = this[PRIVATE.ABORT_CONNECT]
    this[PRIVATE.ABORT_CONNECT] = null
    this.connectAttempt += 1
    this[PRIVATE.QUEUED] = EMPTY_QUEUE
    this.authenticatedAt = null
    this.connectionStatus = CONNECTION_STATUS.DISCONNECTED
    this.releaseTelemetryNode()
    if (abortConnect) {
      abortConnect(error)
    }

    // `error` stays attached, inert once the attempt is over: a post-close error on the old socket
    // (e.g. ECONNRESET) must not become an uncaught exception. The socket is destroyed even when
    // detaching throws; the failure is boxed, so a falsy reason still counts.
    let failure = null
    if (socket && !socket.destroyed) {
      try {
        detachSocket(socket)
      } catch (reason) {
        failure = { reason }
      }
      try {
        if (!socket.destroyed) socket.destroy()
      } catch (reason) {
        failure ??= { reason }
      }
    }
    if (this.socket === socket) {
      this.socket = null
    }

    this.frames.reset()
    this.requestQueue.settleAll(error)
    this.requestQueue.destroy()
    if (failure) throw failure.reason
  }

  /**
   * Starts idle accounting once this socket has reached its setup-ready boundary.
   * Repeated ready notifications do not extend an existing idle period. The broker's
   * primary socket is ready after versions and authentication; the dedicated Fetch
   * socket uses the setup owner's transport-ready boundary.
   * @private
   * @returns {void}
   */
  markReady() {
    if (!this.isConnected() || this.idleReadyAttempt === this.connectAttempt) return
    this.idleReadyAttempt = this.connectAttempt
    this.requestQueue.lastActivityAt = performance.now()
    if (this.connectionsMaxIdle > 0) this.armIdle(this.connectionsMaxIdle)
  }

  /**
   * Arms the one lazy idle deadline of the current socket. A cancelled callback is
   * inert even when it is delivered after a replacement socket or timer exists.
   * @private
   * @param {number} afterMs milliseconds until the next eligibility check
   * @returns {void}
   */
  armIdle(afterMs) {
    clearTimeout(this.idleTimer)
    const attempt = this.connectAttempt
    const socket = this.socket
    const timer = setTimeout(() => {
      if (attempt !== this.connectAttempt || socket !== this.socket || this.idleTimer !== timer)
        return
      this.idleTimer = null
      this.checkIdle()
    }, afterMs)
    this.idleTimer = timer
    timer.unref()
  }

  /**
   * Reaps only a ready, empty socket with no preparation in progress. Busy sockets
   * wait a full period; recent activity waits only the remaining part. Deliberate
   * reaping uses normal teardown and contributes no setup failure or new event.
   * @private
   * @returns {void}
   */
  checkIdle() {
    if (!this.isConnected() || this.connectionsMaxIdle === 0) return
    if (this.preparing > 0 || !this.requestQueue.isIdle()) {
      this.armIdle(this.connectionsMaxIdle)
      return
    }
    const idleFor = performance.now() - this.requestQueue.lastActivityAt
    if (idleFor < this.connectionsMaxIdle) {
      this.armIdle(this.connectionsMaxIdle - idleFor)
      return
    }
    const closing = this.disconnect()
    closing.catch((error) => {
      try {
        this.logError('Failed to close idle connection', { error })
      } catch {}
    })
    try {
      this.logDebug('Closing idle connection', { idleFor })
    } catch {}
  }

  /**
   * Waits for the requests of this connection to finish, for at most `drainTimeout` when given.
   * The one timer is cleared whichever way the wait ends.
   * @private
   * @param {number} [drainTimeout] ms; unbounded when omitted or Infinity, none when 0; a bound
   *   past the largest timer delay waits that delay
   * @returns {Promise<void>}
   */
  async drain(drainTimeout) {
    if (drainTimeout === undefined || drainTimeout === Infinity) {
      return this.requestQueue.waitForPendingRequests()
    }

    if (drainTimeout === 0) {
      return
    }

    let timer
    const bound = new Promise((resolve) => {
      timer = setTimeout(resolve, Math.min(drainTimeout, INT_32_MAX_VALUE))
    })

    try {
      await Promise.race([this.requestQueue.waitForPendingRequests(), bound])
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * @public
   * @returns {boolean}
   */
  isAuthenticated() {
    return (
      this.authenticatedAt != null &&
      !this[PRIVATE.SHOULD_REAUTHENTICATE](this.reauthenticationThreshold)
    )
  }

  /**
   * Whether less than `margin` milliseconds remain of the session; never for an unlimited one.
   * A negative margin counts as 0, so a session the write would refuse is always renewed first.
   * @private
   * @param {number} margin milliseconds that must still remain
   * @returns {boolean}
   */
  [PRIVATE.SHOULD_REAUTHENTICATE](margin) {
    if (this.sessionLifetime.equals(Long.ZERO)) {
      return false
    }

    const [secondsSince, remainingNanosSince] = process.hrtime(this.authenticatedAt)
    const millisSince = Long.fromValue(secondsSince)
      .multiply(1000)
      .add(Long.fromValue(remainingNanosSince).divide(1000000))

    const withMargin = millisSince.add(margin)
    const reauthenticateAt = withMargin.lessThan(millisSince) ? millisSince : withMargin
    return reauthenticateAt.greaterThanOrEqual(this.sessionLifetime)
  }

  /**
   * Why an ordinary request must not be written on this SASL connection now: a SASL exchange is
   * running, no session is established, or the session has ended. Reads the monotonic clock at
   * the moment of the call, so a request held in the queue is judged when it is due to be written.
   * @private
   * @returns {KafkaJSError|null} a retriable refusal, or null when the request may be written
   */
  [PRIVATE.SESSION_REFUSAL]() {
    if (this.authEpisode || this.authenticatedAt == null || this[PRIVATE.SHOULD_REAUTHENTICATE](0))
      return new KafkaJSError(
        'The SASL session was not valid when the request was due to be written; it was not sent',
        { retriable: true }
      )
    return null
  }

  /** Completes readiness once; idle tracking extends this single boundary.
   * @param {SetupAttempt} attempt original ready attempt
   * @returns {void}
   * @throws {KafkaJSConnectionError} if the original budget ended
   */
  finishSetup(attempt) {
    attempt.ready()
    if (this.setupAttempt === attempt) this.setupAttempt = null
    this.markReady()
  }

  /**
   * Cancels setup and detaches any shared authentication episode before teardown awaits.
   * @param {Error} [error] close reason
   * @returns {void}
   */
  cancelSetup(error) {
    this.setupAttempt?.cancel(error)
    this.setupAttempt = null
    this.authEpisode?.budget.cancel(error)
    this.authEpisode = null
  }

  /**
   * Shares one bounded SASL episode on this socket; never adopts a replacement token.
   * On success, counts the session from the write of the request that set its lifetime.
   * Holds idle preparation once per episode, including token-provider work. An old
   * episode cannot decrement preparation on the replacement connection.
   * @param {{ attempt?: SetupAttempt, requestGuard?: Function|null }} [options] original setup;
   * request authority applies only to the private telemetry authentication owner
   * @returns {Promise<void>}
   * @throws {KafkaJSConnectionError} when the whole SASL phase expires
   */
  authenticate({ attempt = this.setupAttempt, requestGuard = null } = {}) {
    const operation = currentDeadline()
    if (operation)
      return operation.wait(() =>
        sharedSetup(() =>
          this.authenticationOwner
            ? this.authenticate({ attempt, requestGuard })
            : this.authenticate({ attempt })
        )
      )
    if (!this.sasl || this.isAuthenticated()) return Promise.resolve()
    requestGuard = this.authenticationOwner ? requestGuard : null
    const refusal = requestGuard && requestGuard()
    if (refusal) return Promise.reject(refusal)
    if (this.authEpisode) return this.authEpisode.promise
    const epoch = this.connectAttempt
    const socket = this.socket
    const budget =
      attempt ||
      new SetupAttempt({
        address: this.broker,
        policy: this.setupPolicy,
        timeoutMs: this.authenticationTimeout,
      })
    const guard = () =>
      (requestGuard && requestGuard()) ||
      budget.refusal() ||
      (this.connectAttempt !== epoch || this.socket !== socket
        ? new KafkaJSConnectionError('Authentication connection was replaced', {
            broker: this.broker,
          })
        : null)
    const episode = { budget, promise: null }
    this.authEpisode = episode
    this.preparing += 1
    if (!attempt)
      budget.arm((error) => {
        if (this.connectAttempt === epoch && this.socket === socket) this.failGeneration(error)
      })
    episode.promise = (async () => {
      try {
        const SASLAuthenticator = loadDeferred(() => require('../broker/saslAuthenticator'))
        const authenticator = new SASLAuthenticator(this, this.logger, this.versions, guard)
        await budget.guard(
          this.authenticationOwner
            ? this.authenticationOwner.run(() => authenticator.authenticate(), guard)
            : authenticator.authenticate(),
          { phase: 'SASL', cap: this.authenticationTimeout }
        )
        const refusal = guard()
        if (refusal) throw refusal
        this.authenticatedAt = authenticator.sessionStartedAt ?? process.hrtime()
        this.sessionLifetime = Long.fromValue(authenticator.sessionLifetime)
        if (!attempt) budget.ready()
      } catch (error) {
        budget.fail(error)
        if (this.connectAttempt === epoch && this.socket === socket) {
          try {
            this.failGeneration(error)
          } catch {}
        }
        throw error
      } finally {
        if (epoch === this.connectAttempt) this.preparing -= 1
        if (this.authEpisode === episode) this.authEpisode = null
      }
    })()
    return episode.promise
  }

  /**
   * Logs one warning for a TLS socket the peer closed before the handshake finished, which is
   * what a plaintext listener does with a TLS client hello. The connection error itself keeps its
   * class and message.
   * @private
   * @returns {void}
   */
  warnPlaintextPeer() {
    try {
      this.logWarn(
        'The connection closed before the TLS handshake finished: is this a TLS client on a plaintext port?'
      )
    } catch {}
  }

  /**
   * @public
   * Reports a SASL authentication failure diagnosed from the broker's own response
   * (SASL_AUTHENTICATION_FAILED, code 58): emits NETWORK_AUTHENTICATION_FAILURE and lets
   * the owning ConnectionPool blackout this broker before the next connection attempt.
   * @param {string} mechanism
   * @param {string} errorMessage a sanitized description built from stable fields; never the
   *   broker's own text
   */
  reportAuthenticationFailure(mechanism, errorMessage) {
    if (this.instrumentationEmitter) {
      this.instrumentationEmitter.emit(NETWORK_AUTHENTICATION_FAILURE, {
        broker: this.broker,
        mechanism,
        errorMessage,
      })
    }

    if (this.onAuthenticationFailure) {
      this.onAuthenticationFailure(errorMessage)
    }
  }

  /**
   * Sends one request and resolves with its parsed response.
   *
   * Requests reach this connection's request queue - and so the socket - in the order `send()` was
   * called. Each one authenticates (when due) and encodes at once, concurrently with the others,
   * and is pushed into the queue only after the request before it was, so a request that takes
   * longer to encode is never overtaken by a later one. The idempotent producer relies on it, since
   * the batches of one partition must reach the broker in the order they were numbered. The SASL
   * handshake and the ApiVersions exchange that authentication itself sends are not ordered, or the
   * first request would wait for itself.
   *
   * The order belongs to one connection attempt. A request still encoding when `disconnect()` or
   * a closed socket ends its attempt is rejected with a `KafkaJSConnectionError`, once its encoder
   * returns, and is never written - not even to the socket of a later attempt - and it never
   * delays a request sent after the next `connect()`.
   * @public
   * @param {object} protocol
   * @param {object} protocol.request It is defined by the protocol and consists of an object with "apiKey",
   *                         "apiVersion", "apiName" and an "encode" function. The encode function
   *                         must return an instance of Encoder
   *
   * @param {object} protocol.response It is defined by the protocol and consists of an object with two functions:
   *                          "decode" and "parse"
   *
   * @param {number} [protocol.requestTimeout=null] Override for the default requestTimeout
   * @param {boolean} [protocol.logResponseError=true] Whether to log errors
   * @param {(frameLength?: number) => Error|null} [protocol.guard=null] A pre-write check. It runs once the request is
   *                         encoded and again at the instant of transmission; an error it returns
   *                         rejects this one request, which is then written nowhere, takes no
   *                         in-flight slot and leaves the connection open. It receives the frame
   *                         length only at the instant of transmission, after every other refusal,
   *                         so a caller may record the request as written only on that call.
   *                         On a SASL connection an ordinary request is also refused at that
   *                         instant, with a retriable `KafkaJSError`, while a SASL exchange runs or
   *                         once the session has ended; the guard is then called there without a
   *                         frame length, and its own refusal wins.
   * @param {(() => Error|null)|null} [protocol.responseGuard=null] original setup/authentication
   *                         guard, checked after decode and parse before publishing side effects
   * @param {(() => (() => void)|void)|null} [protocol.onWrite=null] trusted private once-only commit
   *                         immediately before socket.write (may return a synchronous post-write
   *                         commit callback); never called at encode, enqueue or response
   * @param {(() => void)|null} [protocol.onQueued=null] trusted private, called once and
   *                         synchronously when an authenticated request takes its place in the
   *                         connection's write order, before it is encoded: its frame is pushed to
   *                         the request queue after the frame of every earlier call, and before any
   *                         later one, unless it is refused or fails unwritten first. The queue may
   *                         still write a later frame first (a freed in-flight slot, the end of a
   *                         throttle), and a connect or close starts a new order, so the caller's
   *                         write guard must refuse a frame that would go ahead
   * @param {((decoded: object) => void)|null} [protocol.onDecoded=null] trusted private observer of
   *                         the decoded reply, called once in the continuation of decode, before
   *                         the response guard, the throttle and parse, so a caller refused after
   *                         the broker answered cannot hide what the broker accepted
   * @param {boolean} [protocol.establishedOnly=false] refuse any authentication start or refresh
   * @param {*|Array<*>|null} [protocol.owner=null] internal attempt or binding identity (or array
   *                         of identities) for pending queue revocation
   * @param {(() => object)|null} [protocol.prepareAtWrite=null] private, membership frames only
   *                         (ConsumerGroupHeartbeat, JoinGroup): returns the protocol request as it
   *                         is at the instant of the write, with a synchronous `encodeSync`. The
   *                         request is then queued in order like any other but framed at its write,
   *                         right after the final guard and before the socket write, so it keeps
   *                         its place and states what is true when it leaves. `request` still gives
   *                         the API and version, which the built request must keep. The guard is
   *                         called without a frame length, so it must not depend on one; the
   *                         request is logged with its actual size after the write
   * @param {(() => void)|null} [protocol.onSent=null] private, write-time frames only: called
   *                         synchronously right after `socket.write` accepts the built frame
   * @returns {Promise<data>} where data is the return of "response#parse"
   * @throws {KafkaJSNonRetriableError} when `prepareAtWrite` is given for another API
   */
  async send({
    request,
    response,
    requestTimeout = null,
    logResponseError = true,
    guard = null,
    responseGuard = null,
    onWrite = null,
    onQueued = null,
    onDecoded = null,
    establishedOnly = false,
    owner = null,
    prepareAtWrite = null,
    onSent = null,
  }) {
    if (prepareAtWrite) {
      if (!WRITE_TIME_API_KEYS.has(request.apiKey)) {
        throw new KafkaJSNonRetriableError(`${request.apiName} cannot be built at its write`)
      }
      return this.sendAtWrite({
        request,
        response,
        requestTimeout,
        logResponseError,
        guard,
        responseGuard,
        onWrite,
        onDecoded,
        establishedOnly,
        owner,
        prepareAtWrite,
        onSent,
      })
    }
    if (establishedOnly) {
      const authority = guard
      guard = (frameLength) => {
        const refusal = authority && authority(frameLength)
        if (refusal) return refusal
        return this.sasl && (!this.isAuthenticated() || this.authEpisode)
          ? new KafkaJSConnectionError('Telemetry final requires established authentication')
          : null
      }
    }
    const attempt = this.connectAttempt
    const telemetrySink = this.telemetrySink
    const telemetrySlot = telemetrySink ? this.telemetrySlot : null
    this.preparing += 1
    let answered
    let expectResponse
    let tail
    try {
      expectResponse = !request.expectResponse || request.expectResponse()
      const prepared = this[PRIVATE.PREPARE]({
        request,
        expectResponse,
        guard,
        establishedOnly,
      })
      // Callers record a write when given the frame length, so a refused session asks without it.
      const writeGuard =
        this.sasl && isAuthenticatedRequest(request)
          ? (frameLength) => {
              const refusal = this[PRIVATE.SESSION_REFUSAL]()
              if (refusal) return (guard && guard()) || refusal
              return guard && guard(frameLength)
            }
          : guard
      const enqueue = (encoded) => {
        if (owner != null) throwIfRefused(guard)
        return this[PRIVATE.ENQUEUE](
          encoded,
          requestTimeout,
          attempt,
          writeGuard,
          telemetrySink,
          telemetrySlot,
          onWrite,
          owner
        )
      }

      let queued
      if (isAuthenticatedRequest(request)) {
        // It may reject before the chain reaches it; marked handled so Node does not report it.
        prepared.catch(() => {})
        queued = this[PRIVATE.QUEUED].then(() => prepared).then(enqueue)
        tail = queued.then(
          () => {},
          () => {}
        )
        this[PRIVATE.QUEUED] = tail
        onQueued?.()
      } else {
        queued = prepared.then(enqueue)
      }

      ;({ answered } = await queued)
    } finally {
      if (this[PRIVATE.QUEUED] === tail) this[PRIVATE.QUEUED] = EMPTY_QUEUE
      if (attempt === this.connectAttempt) this.preparing -= 1
    }
    const { correlationId, size, entry, payload } = await answered

    if (!expectResponse) {
      return
    }

    const policy = responseLogPolicy(request.apiKey)
    try {
      const payloadDecoded = await response.decode(responseBody(entry, payload))
      if (onDecoded) onDecoded(payloadDecoded)
      const decodedRefusal = responseGuard && responseGuard()
      if (decodedRefusal) throw decodedRefusal

      /**
       * @see KIP-219
       * If the response indicates that the client-side needs to throttle, do that.
       */
      this.requestQueue.maybeThrottle(payloadDecoded.clientSideThrottleTime)

      const data = await response.parse(payloadDecoded)
      const parsedRefusal = responseGuard && responseGuard()
      if (parsedRefusal) throw parsedRefusal
      try {
        this.logDebug(`Response ${requestInfo(entry)}`, {
          correlationId,
          size,
          data:
            policy === 'plain' || (policy === 'content' && this.shouldLogFetchBuffer)
              ? data
              : '[filtered]',
        })
      } catch {}

      return data
    } catch (e) {
      attachResponseSource(e, request.apiKey)
      try {
        const failure =
          policy === 'sensitive'
            ? 'Sensitive response failed'
            : this.authenticationOwner
              ? 'Telemetry response failed'
              : e.message
        if (logResponseError) {
          this.logError(`Response ${requestInfo(entry)}`, { error: failure, correlationId, size })
        }

        this.logDebug(`Response ${requestInfo(entry)}`, {
          error: failure,
          correlationId,
          payload: loggedPayload(policy, payload, this.shouldLogBuffers, this.shouldLogFetchBuffer),
        })
      } catch {}

      throw e
    }
  }

  /**
   * Membership-only write-time send strategy: shares authentication, ordered admission, request
   * lifecycle and response decoding with `send`, while deferring synchronous framing to the
   * queue's write commit and reporting transmission right after `socket.write`.
   * @private
   * @param {object} options
   * @returns {Promise<*>}
   */
  async sendAtWrite({
    request,
    response,
    requestTimeout,
    logResponseError,
    guard,
    responseGuard,
    onWrite,
    onDecoded,
    establishedOnly,
    owner = null,
    prepareAtWrite,
    onSent,
  }) {
    if (establishedOnly) {
      const authority = guard
      guard = (frameLength) => {
        const refusal = authority && authority(frameLength)
        if (refusal) return refusal
        return this.sasl && (!this.isAuthenticated() || this.authEpisode)
          ? new KafkaJSConnectionError('Telemetry final requires established authentication')
          : null
      }
    }
    const attempt = this.connectAttempt
    const telemetrySink = this.telemetrySink
    const telemetrySlot = telemetrySink ? this.telemetrySlot : null
    this.preparing += 1
    let answered
    let expectResponse
    let tail
    try {
      expectResponse = !request.expectResponse || request.expectResponse()
      const prepared = this[PRIVATE.PREPARE_AT_WRITE]({
        request,
        expectResponse,
        guard,
        establishedOnly,
      })
      const writeGuard =
        this.sasl && isAuthenticatedRequest(request)
          ? (frameLength) => {
              const refusal = this[PRIVATE.SESSION_REFUSAL]()
              if (refusal) return (guard && guard()) || refusal
              return guard && guard(frameLength)
            }
          : guard
      const enqueue = (encoded) =>
        this[PRIVATE.ENQUEUE_AT_WRITE](
          encoded,
          requestTimeout,
          attempt,
          writeGuard,
          telemetrySink,
          telemetrySlot,
          onWrite,
          prepareAtWrite,
          onSent,
          owner
        )

      let queued
      if (isAuthenticatedRequest(request)) {
        prepared.catch(() => {})
        queued = this[PRIVATE.QUEUED].then(() => prepared).then(enqueue)
        tail = queued.then(
          () => {},
          () => {}
        )
        this[PRIVATE.QUEUED] = tail
      } else {
        queued = prepared.then(enqueue)
      }

      ;({ answered } = await queued)
    } finally {
      if (this[PRIVATE.QUEUED] === tail) this[PRIVATE.QUEUED] = EMPTY_QUEUE
      if (attempt === this.connectAttempt) this.preparing -= 1
    }
    return this.awaitResponse(
      answered,
      request,
      response,
      expectResponse,
      logResponseError,
      responseGuard,
      onDecoded
    )
  }

  /**
   * Decodes, parses, throttles and logs the response to an already-enqueued write-time request.
   * @private
   * @param {Promise<{ correlationId: number, size: number, entry: object, payload: Buffer }>} answered
   * @param {object} request
   * @param {object} response
   * @param {boolean} expectResponse
   * @param {boolean} logResponseError
   * @param {(() => Error|null)|null} responseGuard
   * @param {((payload: object) => void)|null} onDecoded
   * @returns {Promise<*>}
   */
  async awaitResponse(
    answered,
    request,
    response,
    expectResponse,
    logResponseError,
    responseGuard,
    onDecoded
  ) {
    const { correlationId, size, entry, payload } = await answered

    if (!expectResponse) {
      return
    }

    const policy = responseLogPolicy(request.apiKey)
    try {
      const payloadDecoded = await response.decode(responseBody(entry, payload))
      if (onDecoded) onDecoded(payloadDecoded)
      const decodedRefusal = responseGuard && responseGuard()
      if (decodedRefusal) throw decodedRefusal

      /**
       * @see KIP-219
       * If the response indicates that the client-side needs to throttle, do that.
       */
      this.requestQueue.maybeThrottle(payloadDecoded.clientSideThrottleTime)

      const data = await response.parse(payloadDecoded)
      const parsedRefusal = responseGuard && responseGuard()
      if (parsedRefusal) throw parsedRefusal
      try {
        this.logDebug(`Response ${requestInfo(entry)}`, {
          correlationId,
          size,
          data:
            policy === 'plain' || (policy === 'content' && this.shouldLogFetchBuffer)
              ? data
              : '[filtered]',
        })
      } catch {}

      return data
    } catch (e) {
      attachResponseSource(e, request.apiKey)
      try {
        const failure =
          policy === 'sensitive'
            ? 'Sensitive response failed'
            : this.authenticationOwner
              ? 'Telemetry response failed'
              : e.message
        if (logResponseError) {
          this.logError(`Response ${requestInfo(entry)}`, { error: failure, correlationId, size })
        }

        this.logDebug(`Response ${requestInfo(entry)}`, {
          error: failure,
          correlationId,
          payload: loggedPayload(policy, payload, this.shouldLogBuffers, this.shouldLogFetchBuffer),
        })
      } catch {}

      throw e
    }
  }

  /**
   * Authenticates when needed and encodes the request under the next correlation id.
   * @private
   * @param {{ request: object, expectResponse: boolean, guard: ((frameLength?: number) => Error|null)|null, establishedOnly: boolean }} options
   * @returns {Promise<{ request: object, expectResponse: boolean, correlationId: number,
   *   requestPayload: object }>}
   * @throws {Error} guard refusal after encoding; private requests also check before preparation
   * and after authentication so obsolete private work cannot enter the encoder
   */
  async [PRIVATE.PREPARE]({ request, expectResponse, guard, establishedOnly }) {
    currentDeadline()?.check()
    if (this.authenticationOwner && guard) {
      throwIfRefused(guard)
    }
    if (establishedOnly && this.sasl && (!this.isAuthenticated() || this.authEpisode))
      throw new KafkaJSConnectionError('Telemetry final requires established authentication')
    if (!this.isAuthenticated() && isAuthenticatedRequest(request)) {
      if (this.authenticationOwner) await this[PRIVATE.AUTHENTICATE]({ requestGuard: guard })
      else await this[PRIVATE.AUTHENTICATE]()
    }

    currentDeadline()?.check()
    if (this.authenticationOwner && guard) {
      throwIfRefused(guard)
    }
    this.failIfNotConnected()

    const { clientId } = this
    const correlationId = this.nextCorrelationId()
    const requestPayload = await createRequest({
      request,
      correlationId,
      clientId,
    })

    this.logDebug(`Request ${requestInfo(request)}`, {
      correlationId,
      expectResponse,
      size: Buffer.byteLength(requestPayload.buffer),
    })

    throwIfRefused(guard)

    return { request, expectResponse, correlationId, requestPayload }
  }

  /**
   * Authenticates when needed and reserves a correlation id for a membership request framed at
   * its write.
   * @private
   * @param {{ request: object, expectResponse: boolean, guard: ((frameLength?: number) => Error|null)|null, establishedOnly: boolean }} options
   * @returns {Promise<{ request: object, expectResponse: boolean, correlationId: number }>}
   */
  async [PRIVATE.PREPARE_AT_WRITE]({ request, expectResponse, guard, establishedOnly }) {
    currentDeadline()?.check()
    if (this.authenticationOwner && guard) {
      throwIfRefused(guard)
    }
    if (establishedOnly && this.sasl && (!this.isAuthenticated() || this.authEpisode))
      throw new KafkaJSConnectionError('Telemetry final requires established authentication')
    if (!this.isAuthenticated() && isAuthenticatedRequest(request)) {
      if (this.authenticationOwner) await this[PRIVATE.AUTHENTICATE]({ requestGuard: guard })
      else await this[PRIVATE.AUTHENTICATE]()
    }

    currentDeadline()?.check()
    if (this.authenticationOwner && guard) {
      throwIfRefused(guard)
    }
    this.failIfNotConnected()

    const correlationId = this.nextCorrelationId()
    throwIfRefused(guard)

    return { request, expectResponse, correlationId }
  }

  /**
   * Pushes an encoded request into the request queue.
   * @private
   * @param {{ request: object, expectResponse: boolean, correlationId: number,
   *   requestPayload: object }} encoded what `PREPARE` resolved with
   * @param {number|null} requestTimeout
   * @param {number} attempt the `connectAttempt` the request was sent under; a request of an older
   *   attempt is refused
   * @param {((frameLength?: number) => Error|null)|null} guard checked again by the queue at transmission
   * @param {object|null} telemetrySink collector captured at send entry
   * @param {object|null} telemetrySlot slot captured before authentication and encoding
   * @param {(() => (() => void)|void)|null} onWrite private transmission commit, after the final guard
   * @param {*|Array<*>|null} owner internal attempt or binding identity for pending revocation
   * @returns {{ answered: Promise<{ correlationId: number, size: number, entry: object,
   *   payload: Buffer }> }} `answered` settles with the response frame; wrapped so that waiting
   *   for the push does not wait for the response
   */
  [PRIVATE.ENQUEUE](
    { request, expectResponse, correlationId, requestPayload },
    requestTimeout,
    attempt,
    guard,
    telemetrySink,
    telemetrySlot,
    onWrite,
    owner = null
  ) {
    const { apiKey, apiName, apiVersion } = request
    const answered = new Promise((resolve, reject) => {
      try {
        this.failIfNotAdmitted(attempt)
        const entry = {
          apiKey,
          apiName,
          apiVersion,
          correlationId,
          resolve,
          reject,
        }

        this.requestQueue.push({
          entry,
          expectResponse,
          requestTimeout,
          guard,
          owner,
          frameLength: requestPayload.buffer.length,
          telemetrySink,
          telemetrySlot,
          onWrite,
          sendRequest: () => this.socket.write(requestPayload.buffer, 'binary'),
        })
      } catch (e) {
        reject(e)
      }
    })

    return { answered }
  }

  /**
   * Detaches and rejects every unwritten pending request owned by `owner` on this connection's
   * request queue.
   * @public
   * @param {*} owner internal attempt or binding identity
   * @param {Error} error authoritative unwritten rejection reason
   * @returns {number} number of pending requests detached and rejected
   */
  revokePending(owner, error) {
    return this.requestQueue.revokePending(owner, error)
  }

  /**
   * Ends this connection's admission for good: every request still queued unwritten is rejected
   * now, and every request that reaches the queue later is rejected before any write, each with
   * its own error from `createRefusal`. Requests already written keep their reply and deadline,
   * so a drain still settles them on this socket. The first call's `createRefusal` stays.
   * @public
   * @param {() => Error} createRefusal builds the retriable refusal of one unwritten request
   * @returns {number} number of pending requests detached and rejected
   */
  revokeAdmission(createRefusal) {
    this.admissionRevoked ??= createRefusal
    return this.requestQueue.revokeAllPending(this.admissionRevoked)
  }

  /**
   * @private
   * @param {number} attempt the `connectAttempt` a request was sent under
   * @throws {KafkaJSConnectionError} see `failIfNotConnected`
   * @throws {Error} a new refusal from the factory `revokeAdmission` recorded
   */
  failIfNotAdmitted(attempt) {
    this.failIfNotConnected(attempt)
    if (this.admissionRevoked) throw this.admissionRevoked()
  }

  /**
   * Pushes a membership request framed synchronously at dispatch into the request queue. Releases
   * the built frame immediately at write and invokes `onSent` right after `socket.write` accepts
   * the bytes.
   * @private
   * @param {{ request: object, expectResponse: boolean, correlationId: number }} prepared
   * @param {number|null} requestTimeout
   * @param {number} attempt
   * @param {((frameLength?: number) => Error|null)|null} guard
   * @param {object|null} telemetrySink
   * @param {object|null} telemetrySlot
   * @param {(() => (() => void)|void)|null} onWrite
   * @param {() => object} prepareAtWrite
   * @param {(() => void)|null} onSent
   * @param {*|Array<*>|null} owner internal attempt or binding identity for pending revocation
   * @returns {{ answered: Promise<{ correlationId: number, size: number, entry: object,
   *   payload: Buffer }> }}
   */
  [PRIVATE.ENQUEUE_AT_WRITE](
    { request, expectResponse, correlationId },
    requestTimeout,
    attempt,
    guard,
    telemetrySink,
    telemetrySlot,
    onWrite,
    prepareAtWrite,
    onSent,
    owner = null
  ) {
    const { apiKey, apiName, apiVersion } = request
    const answered = new Promise((resolve, reject) => {
      try {
        this.failIfNotAdmitted(attempt)
        const entry = {
          apiKey,
          apiName,
          apiVersion,
          correlationId,
          resolve,
          reject,
        }

        let built = null
        this.requestQueue.push({
          entry,
          expectResponse,
          requestTimeout,
          guard,
          owner,
          frameLength: undefined,
          telemetrySink,
          telemetrySlot,
          onWrite: () => {
            const frame = frameAtWrite(prepareAtWrite, request, correlationId, this.clientId)
            const afterWrite = onWrite?.()
            built = frame
            return afterWrite
          },
          sendRequest: () => {
            const buffer = built.buffer
            built = null
            const taken = this.socket.write(buffer, 'binary')
            onSent?.()
            try {
              this.logDebug(`Request ${requestInfo(request)}`, {
                correlationId,
                expectResponse,
                size: Buffer.byteLength(buffer),
              })
            } catch {}
            return taken
          },
        })
      } catch (e) {
        reject(e)
      }
    })

    return { answered }
  }

  /**
   * Gates a *new* send, not an already in-flight one: deliberately stricter than `isConnected()`,
   * which also counts `DISCONNECTING` so `ConnectionPool` doesn't race a reconnect against an
   * orderly teardown. `disconnect()` sets `DISCONNECTING` synchronously, before its first
   * `await`, so this check rejects a `send()` call arriving during the drain immediately, at the
   * earliest possible point — before `socket.write()` or `requestQueue.push()` ever run. Letting
   * such a send() through used to be able to enqueue a request in the gap between the queue
   * reporting empty and `disconnect()`'s continuation destroying it and detaching the socket's
   * listeners, leaving that request with no response path, no close path and no timeout timer:
   * it would never settle. A request already in flight when `disconnect()` starts is unaffected —
   * it settles via `processData`, `settleAll` on a close, or the timeout interval, none of which
   * route through this check.
   *
   * @private
   * @param {number} [attempt] the `connectAttempt` a request was sent under; it is refused once
   *   the connection has moved on to another attempt, even if it is connected again
   * @throws {KafkaJSConnectionError} when the connection is not connected, or `attempt` is over
   */
  failIfNotConnected(attempt = this.connectAttempt) {
    if (this.connectionStatus !== CONNECTION_STATUS.CONNECTED || attempt !== this.connectAttempt) {
      throw new KafkaJSConnectionError('Not connected', {
        broker: `${this.host}:${this.port}`,
      })
    }
  }

  /**
   * @private
   */
  nextCorrelationId() {
    if (this.correlationId >= INT_32_MAX_VALUE) {
      this.correlationId = 0
    }

    return this.correlationId++
  }

  /**
   * Feeds what the socket delivered to the frame buffer, which hands every complete frame to
   * `fulfillFrame` as it is found.
   * @private
   * @param {Buffer} rawData
   * @throws {KafkaJSInvalidFrameError} for a frame that is negative, too short or above the limit
   */
  processData(rawData) {
    this.frames.push(rawData)
  }

  /**
   * Hands a response frame to the request queue: the correlation id first, then the rest.
   * @private
   * @param {Buffer} body
   */
  fulfillFrame(body) {
    this.onAnswered?.()
    this.requestQueue.fulfillRequest({
      size: body.length,
      correlationId: body.readInt32BE(0),
      payload: body.subarray(Decoder.int32Size()),
    })
  }

  /**
   * @private
   * @param {number} correlationId
   * @returns {number} the smallest body the response to that request can have: 5 when its header is
   *   flexible (a correlation id and a tag buffer), else 4, which is also what an unknown id gets
   */
  minBodyOf(correlationId) {
    const request = this.requestQueue.inflight.get(correlationId)
    if (!request) {
      return Decoder.int32Size()
    }

    const { apiKey, apiVersion } = request.entry
    return responseHeaderVersion(apiKey, apiVersion) === RESPONSE_HEADER_V1
      ? Decoder.int32Size() + 1
      : Decoder.int32Size()
  }
}
