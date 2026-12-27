const { KafkaJSConnectionError, KafkaJSNonRetriableError } = require('../errors')
const { evaluateGuard, throwIfRefused } = require('../network/evaluateGuard')
const ConnectionPool = require('../network/connectionPool')

/** `[host]:port` or `host:port`, the host holding no colon and no bracket in the second form. */
const BROKER_ADDRESS = /^(?:\[([^\]]+)\]|([^:[\]]+)):(\d+)$/

/** Characters of a host: letters, digits, `.`, `_`, `-` and `%`; inside brackets also `:`. */
const HOST_CHARACTERS = /^[A-Za-z0-9._%-]+$/
const BRACKETED_HOST_CHARACTERS = /^[A-Za-z0-9._%:-]+$/

/**
 * Splits a bootstrap address into its host and port. An IPv6 literal must be bracketed
 * (`[::1]:9092`); the brackets are not part of the host handed to the socket factory. The host
 * may use letters, digits, `.`, `_`, `-` and `%` (and `:` inside brackets), so user info or a URL
 * is refused. Errors name the position in the list, never the address text.
 * @param {string} text the address as configured
 * @param {number} index position of the address in the configured list
 * @returns {{ host: string, port: number }}
 * @throws {KafkaJSNonRetriableError} for an unbracketed IPv6 literal, a port that is missing,
 *   not an integer, or outside 1 to 65535, or a host with a character outside the accepted set
 */
const parseBroker = (text, index) => {
  const match = BROKER_ADDRESS.exec(text)
  const port = match ? Number(match[3]) : NaN
  const host = match?.[1] ?? match?.[2]
  let reason = null

  if (!match || port < 1 || port > 65535) {
    reason =
      !text.startsWith('[') && text.split(':').length > 2
        ? 'an IPv6 host must be written [::1]:9092'
        : 'expected host:port with a port from 1 to 65535'
  } else if (!(match[1] === undefined ? HOST_CHARACTERS : BRACKETED_HOST_CHARACTERS).test(host)) {
    reason = "the host may use letters, digits, '.', '_', '-' and '%' (and ':' inside brackets)"
  }

  if (reason) {
    throw new KafkaJSNonRetriableError(
      `Failed to connect: invalid broker at index ${index}, ${reason}`
    )
  }

  return { host, port }
}

/** What a wait for the user's `brokers` function ends with when it was stopped. */
const STOPPED = Symbol('stopped')

/**
 * @typedef {Object} ConnectionPoolBuilder
 * @property {(destination?: { host?: string, port?: number, rack?: string, role?: string }, options?: { guard?: () => Error|null }) => Promise<ConnectionPool>} build
 *   without a host, awaits the configured seed list and builds on the next seed in rotation; with
 *   one, builds that fixed address
 * @property {(destination: object) => ConnectionPool} buildAddressed synchronous fixed-address
 *   build that never reads the seed list
 * @property {() => void} stopWaiting ends every wait for the user's `brokers` function with a
 *   retriable `KafkaJSConnectionError`; a later build calls the function again
 */

/**
 * @param {Object} options
 * @param {object|null} [options.telemetryMetrics=null] private numeric collector of this client,
 *   installed on the normal sockets before their first dial; never on a dedicated telemetry socket
 * @param {import("../../types").ISocketFactory} [options.socketFactory]
 * @param {string[]|(() => string[])} options.brokers
 * @param {Object} [options.ssl]
 * @param {Object} [options.sasl]
 * @param {string} options.clientId
 * @param {number} [options.drainTimeout] obsolete-resource drain bound
 * @param {number} options.requestTimeout
 * @param {boolean} [options.enforceRequestTimeout]
 * @param {number} [options.connectionTimeout]
 * @param {number} [options.connectionsMaxIdle] Idle milliseconds carried unchanged to each socket
 * @param {number|null} [options.maxInFlightRequests]
 * @param {number} [options.maxResponseSize] the response-size limit handed to every connection
 * @param {import("../../types").RetryOptions} [options.retry]
 * @param {import("../../types").Logger} options.logger
 * @param {import("../instrumentation/emitter")} [options.instrumentationEmitter]
 * @param {number} [options.reauthenticationThreshold]
 * @returns {ConnectionPoolBuilder}
 */
module.exports = ({
  telemetryMetrics = null,
  socketFactory,
  brokers,
  ssl,
  sasl,
  clientId,
  requestTimeout,
  drainTimeout,
  enforceRequestTimeout,
  connectionTimeout,
  connectionTimeoutMax,
  reconnectBackoff,
  reconnectBackoffMax,
  setupPolicy,
  authenticationTimeout,
  connectionsMaxIdle,
  maxInFlightRequests,
  maxResponseSize,
  logger,
  instrumentationEmitter = null,
  reauthenticationThreshold,
}) => {
  let index = 0
  let bootstrapEndpoints = new Set()
  /** The list `bootstrapHosts()` read, held for the first bootstrap `build()`; cleared when used. */
  let gatedList = null
  let gatedReads = 0
  const waits = new Set()

  const isValidBroker = (broker) => {
    return broker && typeof broker === 'string' && broker.length > 0
  }

  const validateBrokers = (brokers) => {
    if (!brokers) {
      throw new KafkaJSNonRetriableError(`Failed to connect: brokers should not be null`)
    }

    if (Array.isArray(brokers)) {
      if (!brokers.length) {
        throw new KafkaJSNonRetriableError(`Failed to connect: brokers array is empty`)
      }

      brokers.forEach((broker, index) => {
        if (!isValidBroker(broker)) {
          throw new KafkaJSNonRetriableError(
            `Failed to connect: broker at index ${index} is invalid "${typeof broker}"`
          )
        }
        parseBroker(broker, index)
      })
    }
  }

  const getBrokers = async (guard) => {
    let list

    if (typeof brokers === 'function') {
      const wait = Promise.withResolvers()
      waits.add(wait)
      try {
        list = await Promise.race([brokers(), wait.promise])
      } catch (e) {
        const refusal = evaluateGuard(guard)
        if (refusal) throw refusal
        const wrappedError = new KafkaJSConnectionError(
          `Failed to connect: "config.brokers" threw: ${e.message}`
        )
        wrappedError.stack = `${wrappedError.name}\n  Caused by: ${e.stack}`
        throw wrappedError
      } finally {
        waits.delete(wait)
      }
      if (list === STOPPED) {
        throwIfRefused(guard)
        throw new KafkaJSConnectionError('Disconnected while waiting for the "brokers" function')
      }
    } else {
      list = brokers
    }

    throwIfRefused(guard)
    validateBrokers(list)
    throwIfRefused(guard)

    bootstrapEndpoints = new Set(
      list.map((text, at) => {
        const { host, port } = parseBroker(text, at)
        return `${host}:${port}`
      })
    )
    return list
  }

  const quietLogger = {
    /** @returns {object} same private sink; namespaces cannot carry application data */
    namespace() {
      return this
    },
    /** @returns {void} private request data is never published */
    debug() {},
    /** @returns {void} private setup data is never published */
    info() {},
    /** @returns {void} machine owns fixed bounded diagnostics */
    warn() {},
    /** @returns {void} machine owns fixed bounded diagnostics */
    error() {},
  }

  /**
   * Synchronously constructs a fixed-endpoint `ConnectionPool` without connecting or reading
   * configured bootstrap seeds. Ordinary pools use width 2; coordinator, bootstrap and private
   * telemetry pools use width 1 unless overridden.
   * @param {object} destination
   * @param {string} destination.host
   * @param {number} destination.port
   * @param {string} [destination.rack]
   * @param {string} [destination.role='ordinary']
   * @param {number} [destination.poolSize]
   * @param {import('../network/connectionSetup').NodeSetupStates} [destination.setupStates] shared
   *   setup backoff and authentication blackout; a private one when omitted
   * @param {number} [destination.authenticationTimeout]
   * @param {() => Error|null} [destination.setupGuard]
   * @returns {ConnectionPool}
   */
  const buildAddressed = ({
    host,
    port,
    rack,
    role = 'ordinary',
    poolSize,
    setupStates,
    authenticationTimeout: overrideAuthTimeout,
    setupGuard,
  }) => {
    const resolvedPoolSize =
      poolSize ?? (role === 'coordinator' || role === 'bootstrap' || role === 'telemetry' ? 1 : 2)
    const pool = new ConnectionPool({
      host,
      port,
      rack,
      role,
      poolSize: resolvedPoolSize,
      sasl,
      ssl,
      clientId,
      socketFactory,
      connectionTimeout,
      connectionTimeoutMax,
      reconnectBackoff,
      reconnectBackoffMax,
      setupPolicy,
      setupStates,
      authenticationTimeout: overrideAuthTimeout ?? authenticationTimeout,
      setupGuard,
      connectionsMaxIdle,
      requestTimeout,
      drainTimeout,
      enforceRequestTimeout,
      maxInFlightRequests,
      maxResponseSize,
      instrumentationEmitter,
      logger,
      reauthenticationThreshold,
    })
    if (telemetryMetrics) {
      for (const connection of pool.pool) {
        connection.setTelemetryObserver(telemetryMetrics, null, pool)
      }
    }
    return pool
  }

  return {
    /** @returns {object|undefined} the user's own SASL config; a copy would lose its getters */
    telemetrySasl: () => sasl || undefined,
    /**
     * Builds an unused private pool for an explicit known endpoint, without brokers().
     * @param {object} candidate immutable host/port hint
     * @param {{guard:Function,remaining:Function,sasl?:object,authenticationOwner?:object}} options local authority and SASL config
     * @returns {ConnectionPool} two objects, only index zero is ever connected
     * @throws {Error} invalid endpoint or expired local authority
     */
    buildTelemetry: (candidate, { guard, remaining, sasl: privateSasl, authenticationOwner }) => {
      const refusal = guard()
      if (refusal) throw refusal
      const budget = Math.max(1, Math.min(30000, Math.floor(remaining())))
      const pool = new ConnectionPool({
        host: candidate.host,
        port: candidate.port,
        ssl,
        sasl: privateSasl,
        authenticationOwner,
        clientId,
        socketFactory,
        setupPolicy,
        authenticationTimeout,
        connectionTimeout: Math.min(connectionTimeout ?? budget, budget),
        connectionTimeoutMax: Math.min(connectionTimeoutMax ?? budget, budget),
        reconnectBackoff,
        reconnectBackoffMax,
        requestTimeout: 5000,
        enforceRequestTimeout: true,
        maxInFlightRequests: 1,
        maxResponseSize: Math.min(maxResponseSize ?? 65536, 65536),
        drainTimeout: 0,
        setupGuard: guard,
        instrumentationEmitter: null,
        telemetrySink: null,
        logger: quietLogger,
        reauthenticationThreshold,
        connectionsMaxIdle,
      })
      return pool
    },
    buildAddressed,
    stopWaiting: () => {
      for (const wait of waits) wait.resolve(STOPPED)
    },
    /** @returns {Set<string>} copy of the complete latest validated bootstrap endpoints */
    get bootstrapEndpoints() {
      return new Set(bootstrapEndpoints)
    },
    /**
     * Reads and validates the bootstrap list once for the DNS readiness gate, and keeps it for the
     * first bootstrap `build()`, so a dynamic `brokers` function is not called twice for one dial.
     * Never called when the gate is disabled.
     * @returns {Promise<string[]>} the distinct original hostnames, brackets removed from IPv6 literals
     * @throws {KafkaJSNonRetriableError|KafkaJSConnectionError} as `brokers` validation or the function does
     */
    bootstrapHosts: async () => {
      const read = ++gatedReads
      const list = await getBrokers()
      if (read === gatedReads) gatedList = list
      return [...new Set(list.map((text, at) => parseBroker(text, at).host))]
    },
    build: async ({ host, port, rack, role, poolSize } = {}, { guard } = {}) => {
      throwIfRefused(guard)
      if (!host) {
        const list = gatedList ?? (await getBrokers(guard))
        throwIfRefused(guard)
        gatedList = null

        const at = index++ % list.length
        const seed = parseBroker(list[at], at)
        host = seed.host
        port = seed.port
      }

      return buildAddressed({ host, port, rack, role, poolSize })
    },
  }
}
