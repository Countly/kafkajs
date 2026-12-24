const { withAdminGuard } = require('../admin/deadline')
const apiKeys = require('../protocol/requests/apiKeys')
const Connection = require('./connection')
const { ConnectionSetupPolicy, NodeSetupStates, SetupAttempt } = require('./connectionSetup')
const { evaluateGuard, throwIfRefused } = require('./evaluateGuard')

/**
 * Fetch and share data use the second slot, every other request the first, so a long-poll fetch
 * never holds up the requests queued behind it. Each slot is dialled only when a request needs it.
 * @type {number}
 */
const POOL_SIZE = 2
const { KafkaJSConnectionError, KafkaJSSASLAuthenticationError } = require('../errors')

// Floor for the post-authentication-failure blackout, applied even when authenticationTimeout
// is unset or shorter, so a misconfigured broker can't be hammered in a tight reconnect loop.
const MIN_AUTHENTICATION_BLACKOUT_MS = 1000

/**
 * @param {((frameLength?: number) => Error|null)|null|undefined} outer
 * @param {((frameLength?: number) => Error|null)|null|undefined} inner
 * @returns {((frameLength?: number) => Error|null)|null}
 */
const composeGuards = (outer, inner) => {
  if (!outer) return inner || null
  if (!inner) return outer
  return (frameLength) => outer(frameLength) || inner(frameLength)
}

/**
 * @param {(() => (() => void)|void)|null|undefined} first
 * @param {(() => (() => void)|void)|null|undefined} second
 * @returns {(() => (() => void)|void)|null}
 */
const composeOnWrite = (first, second) => {
  if (!first) return second || null
  if (!second) return first
  return () => {
    const afterFirst = first()
    const afterSecond = second()
    if (typeof afterFirst !== 'function' && typeof afterSecond !== 'function') return
    return () => {
      if (typeof afterFirst === 'function') afterFirst()
      if (typeof afterSecond === 'function') afterSecond()
    }
  }
}

/**
 * @param {*} first
 * @param {*} second
 * @returns {*}
 */
const mergeOwners = (first, second) => {
  if (first == null) return second ?? null
  if (second == null) return first
  return [
    ...(Array.isArray(first) ? first : [first]),
    ...(Array.isArray(second) ? second : [second]),
  ]
}

module.exports = class ConnectionPool {
  /**
   * @param {ConstructorParameters<typeof Connection>[0] & {
   *   authenticationTimeout?: number,
   *   setupGuard?: () => Error|null,
   *   setupStates?: NodeSetupStates,
   *   drainTimeout?: number,
   *   generation?: number,
   *   poolSize?: number,
   *   role?: string
   * }} options `drainTimeout` is how long `destroy()` waits for the requests of each connection
   *   (ms); unbounded when omitted. `generation` is the number the connections of the pool are
   *   counted on from (0 when omitted), see `continueGenerationFrom`. `poolSize` is the fixed
   *   connection slot width of this pool instance (2 for ordinary pools, 1 for coordinator,
   *   bootstrap and private telemetry pools).
   */
  constructor(options) {
    this.logger = options.logger.namespace('ConnectionPool')
    this.connectionTimeout = options.connectionTimeout
    this.host = options.host
    this.port = options.port
    this.rack = options.rack
    this.ssl = options.ssl
    this.sasl = options.sasl
    this.clientId = options.clientId
    this.socketFactory = options.socketFactory
    this.authenticationTimeout = options.authenticationTimeout
    this.drainTimeout = options.drainTimeout
    this.role = options.role || 'ordinary'
    this.poolSize = options.poolSize ?? POOL_SIZE
    this.retired = false
    this.setupGuard = options.setupGuard || null
    this.generationBase = options.generation ?? 0
    this.brokerAddress = `${this.host}:${this.port}`
    this.setupPolicy = options.setupPolicy || ConnectionSetupPolicy.resolve(options)
    if (options.setupStates) this.setupStates = options.setupStates

    this.pool = new Array(this.poolSize).fill().map(
      () =>
        new Connection({
          ...options,
          setupPolicy: this.setupPolicy,
          beginSetup: () => this.beginSetup(),
          onAuthenticationFailure: (errorMessage) => this.recordAuthenticationFailure(errorMessage),
          onUnanswered: () => this.setupStates.silent(this.brokerAddress),
          onAnswered: () => this.#setupStates?.answered(this.brokerAddress),
        })
    )
  }

  #setupStates = null
  #releaseSetupStates = null
  #ownsSetupStates = false

  /**
   * Setup backoff and authentication blackout for this pool's address. An owner assigns its
   * shared state, so both carry across rebuilt pools and roles; assigning moves this pool's
   * reference, and the address stays protected in the assigned state until this pool's final
   * close (`destroy()` of a retired pool). A pool nobody assigned one to creates a private state
   * on first use, so a pool that is given its shared state first allocates none. A private state
   * is cleared when it is replaced or the pool closes finally: nothing else can read it.
   * @public
   * @type {NodeSetupStates}
   */
  get setupStates() {
    if (!this.#setupStates) {
      this.setupStates = new NodeSetupStates(this.setupPolicy)
      this.#ownsSetupStates = true
    }
    return this.#setupStates
  }

  set setupStates(states) {
    const previous = this.#setupStates
    if (states === previous) return
    const release = this.#releaseSetupStates
    const owned = this.#ownsSetupStates
    this.#setupStates = states
    this.#ownsSetupStates = false
    this.#releaseSetupStates = states.reference(this.brokerAddress)
    release?.()
    if (owned) previous.clear()
  }

  /**
   * Called when a Connection reports SASL_AUTHENTICATION_FAILED (code 58). Blacks this
   * address out for `max(authenticationTimeout, 1000ms)` in the shared setup state, so no pool
   * at it (re)authenticates immediately and turns a bad credential into a reconnect storm.
   * @public
   * @param {string} errorMessage A sanitized description of the failure (mechanism, broker,
   *                              stage), surfaced again if a later attempt is refused during
   *                              the blackout; never the broker's own text.
   */
  recordAuthenticationFailure(errorMessage) {
    const blackoutMs = Math.max(this.authenticationTimeout || 0, MIN_AUTHENTICATION_BLACKOUT_MS)
    this.setupStates.recordAuthenticationFailure(this.brokerAddress, errorMessage, blackoutMs)
  }

  /**
   * @private
   * @returns {{ remainingMs: number, errorMessage: string }|null} the active blackout entry
   *          for this address, or null if it isn't blacked out (an ended entry is dropped)
   */
  authenticationBlackoutEntry() {
    return this.setupStates.blackout(this.brokerAddress)
  }

  /** Creates one attempt against the current shared owner. @returns {SetupAttempt} */
  beginSetup() {
    this.throwIfRetired()
    const attempt = new SetupAttempt({
      states: this.setupStates,
      address: this.brokerAddress,
      policy: this.setupPolicy,
    })
    attempt.externalGuard = this.setupGuard
    return attempt
  }

  isConnected() {
    return this.pool.some((c) => c.isConnected())
  }

  /**
   * Marks this pool as replaced. From now on it opens no connection and writes nothing new: a
   * request still queued unwritten on one of its connections, or reaching one later, is rejected
   * with the retriable connection error a caller holding a reference gets, so it looks the broker
   * up again. Requests already written keep their reply and deadline. It stays retired; the
   * connections it holds are closed by `destroy()`.
   * @public
   * @returns {void}
   */
  retire() {
    this.retired = true
    const refusal = () => this.replacedError()
    for (const connection of this.pool) {
      connection.cancelSetup()
      connection.revokeAdmission(refusal)
    }
  }

  /**
   * @private
   * @throws {KafkaJSConnectionError} when the pool was retired
   */
  throwIfRetired() {
    if (this.retired) {
      throw this.replacedError()
    }
  }

  /**
   * @private
   * @returns {KafkaJSConnectionError} the retriable refusal of a request on this retired pool
   */
  replacedError() {
    return new KafkaJSConnectionError('This broker connection was replaced', {
      broker: this.brokerAddress,
    })
  }

  /**
   * Changes whenever any socket in this pool is (re)established. It identifies the pool's state as
   * a whole: a failure is attributed to it and a sibling is retired only while it is unchanged.
   * Version tables are kept per slot instead, on `generationAt`. It counts on from
   * `generationBase`, which a replacement pool inherits. Before its first connection it can equal
   * the old baseline; an established sending generation advances beyond that baseline.
   * @returns {number}
   */
  get generation() {
    let generation = this.generationBase
    for (let index = 0; index < this.pool.length; index += 1) {
      generation += this.pool[index].generation
    }
    return generation
  }

  /**
   * Reads the generation of the socket an API uses, without opening it. The pool baseline is
   * included, so an established generation is never reused after the pool is rebuilt. Read it after
   * the connection is established: reconnecting the other slot does not change it.
   * @param {number} apiKey Request API key; an unknown key is routed to the first slot.
   * @returns {number} The pool baseline plus the selected connection's generation.
   */
  generationFor(apiKey) {
    return this.generationAt(this.connectionIndexFor(apiKey))
  }

  /**
   * Reads the generation of one slot's socket, without opening it. It changes only when that
   * socket is (re)established, so Broker keys the version table a slot negotiated on its own
   * socket on it (KIP-35: versions are valid only for the connection they were learned on).
   * @param {number} index slot index, below `poolSize`
   * @returns {number} The pool baseline plus that connection's generation.
   */
  generationAt(index) {
    return this.generationBase + this.pool[index].generation
  }

  /**
   * Selects the slot for routing and generation reads, using this pool instance's slot width.
   * @param {number} apiKey Request API key.
   * @returns {0|1} 1 for Fetch, ShareFetch and ShareAcknowledge when the pool has more than one
   *   slot; 0 for every other key and for every key on a single-slot pool.
   */
  connectionIndexFor(apiKey) {
    return this.pool.length > 1 &&
      (apiKey === apiKeys.Fetch ||
        apiKey === apiKeys.ShareFetch ||
        apiKey === apiKeys.ShareAcknowledge)
      ? 1
      : 0
  }

  /**
   * Counts the generation on from at least `generation`; never lowers it. A pool that replaces
   * another calls this when it is installed, so the numbers of the two pools never overlap
   * however far the replaced one advanced while the replacement was being built.
   * @public
   * @param {number} generation the generation of the pool being replaced
   * @returns {void}
   */
  continueGenerationFrom(generation) {
    this.generationBase = Math.max(this.generationBase, generation)
  }

  isAuthenticated() {
    return this.pool.some((c) => c.isAuthenticated())
  }

  map(callback) {
    return this.pool.map((c) => callback(c))
  }

  /**
   * Sends one request on this pool.
   *
   * A caller-supplied connection is reconnected here if it died meanwhile - it may have been
   * resolved several awaits ago - so that this path behaves like `getConnection()`, which the
   * caller would otherwise have gone through.
   *
   * @param {object} protocolRequest a built request, as produced by a request builder
   * @param {Connection} [connection] the connection to send on, if the caller already resolved
   *                                  it (e.g. via `getConnectionByRequest`) for its own purposes;
   *                                  resolving it again here would be redundant, since it is
   *                                  always the same connection this request would resolve to
   * @param {object} [options]
   * @param {(frameLength?: number) => Error|null} [options.guard] a pre-write check, see `Connection#send`
   * @param {(() => (() => void)|void)|null} [options.onWrite] private pre-write hook, see `Connection#send`
   * @param {*|Array<*>|null} [options.owner] internal attempt or binding identity for pending revocation
   * @param {boolean} [established=false] private: the Broker already acquired the final connection
   *   and captured its generation. With a supplied connection, this path has no await before send
   *   and refuses a disconnected socket instead of reconnecting after that snapshot.
   * @returns {Promise} the broker's parsed response for `protocolRequest`
   * @throws {KafkaJSConnectionError} when the pool was retired
   */
  async send(protocolRequest, connection = null, options = null, established = false) {
    this.throwIfRetired()
    const resolvedConnection = connection || (await this.getConnectionByRequest(protocolRequest))
    this.throwIfRetired()

    if (!established && !resolvedConnection.isConnected()) {
      this.throwIfRetired()
      await resolvedConnection.connect()
      this.throwIfRetired()
    }

    this.throwIfRetired()
    if (established) {
      resolvedConnection.failIfNotConnected()
    }
    const composedGuard = composeGuards(options?.guard, protocolRequest.guard)
    const guard =
      options?.revalidate && protocolRequest.guard
        ? (frameLength) =>
            evaluateGuard(composedGuard, frameLength) || evaluateGuard(options.revalidate)
        : composedGuard
    const composedOnWrite = composeOnWrite(options?.onWrite, protocolRequest.onWrite)
    const onWrite = options?.revalidate
      ? composedOnWrite
        ? () => {
            const afterWrite = composedOnWrite()
            throwIfRefused(options.revalidate)
            return afterWrite
          }
        : () => {
            throwIfRefused(options.revalidate)
          }
      : composedOnWrite
    const owner = mergeOwners(options?.owner, protocolRequest.owner)
    const hasOverrides =
      guard !== (protocolRequest.guard || null) ||
      onWrite !== (protocolRequest.onWrite || null) ||
      owner !== (protocolRequest.owner ?? null) ||
      Boolean(options?.guard) ||
      Boolean(options?.revalidate)
    return resolvedConnection.send(
      hasOverrides
        ? {
            ...protocolRequest,
            ...(guard ? { guard } : {}),
            ...(onWrite ? { onWrite } : {}),
            ...(owner != null ? { owner } : {}),
            ...(options?.guard
              ? { responseGuard: withAdminGuard(protocolRequest.responseGuard) }
              : {}),
          }
        : protocolRequest
    )
  }

  /**
   * Detaches and rejects every unwritten queued request owned by `owner` across this pool's
   * connections.
   * @public
   * @param {*} owner internal attempt or binding identity
   * @param {Error} error authoritative unwritten rejection reason
   * @returns {number} total number of pending requests detached and rejected
   */
  revokePending(owner, error) {
    let revoked = 0
    for (const connection of this.pool) {
      revoked += connection.revokePending(owner, error)
    }
    return revoked
  }

  /**
   * @public
   * @param {{ request: { apiKey: number } }} protocolRequest
   * @param {{ guard?: () => Error|null, dial?: boolean }} [options] see `getConnection`
   * @returns {Promise<Connection>}
   * @throws {KafkaJSConnectionError} when the pool was retired
   */
  getConnectionByRequest({ request: { apiKey } }, options) {
    const index = this.connectionIndexFor(apiKey)
    return options ? this.getConnection(index, options) : this.getConnection(index)
  }

  /**
   * Throws `KafkaJSSASLAuthenticationError` when this address is in SASL authentication blackout
   * and `connection` would need to connect or (re)authenticate before serving a request.
   * Already-connected, already-authenticated connections are untouched.
   * @public
   * @param {Connection} connection
   * @returns {void}
   * @throws {KafkaJSSASLAuthenticationError}
   */
  throwIfAuthenticationBlackedOut(connection) {
    // The blackout only ever needs to gate a (re)authentication attempt: a connection that
    // is already connected and authenticated keeps working untouched, on this index and on
    // its sibling, even while another index is blacked out for this same broker.
    const needsAuthenticationAttempt =
      !connection.isConnected() || (this.sasl && !connection.isAuthenticated())
    if (needsAuthenticationAttempt) {
      const blackout = this.authenticationBlackoutEntry()
      if (blackout != null) {
        throw new KafkaJSSASLAuthenticationError(
          `SASL authentication recently failed for ${this.brokerAddress} (${blackout.errorMessage}); refusing to reconnect for another ${blackout.remainingMs}ms`
        )
      }
    }
  }

  /**
   * @public
   * @param {number} [index=0]
   * @param {object} [options]
   * @param {() => Error|null} [options.guard] a producer's private check of its lifecycle: asked
   *   immediately before the connection is opened and again once it is, an error it returns is
   *   thrown, so a closed producer opens no socket and goes on to no later stage
   * @param {boolean} [options.dial=true] false returns the connection as it is, never opening it:
   *   the Broker sets a socket up itself (dial, ApiVersions, SASL) before it writes on it
   * @returns {Promise<Connection>}
   * @throws {KafkaJSConnectionError} when the pool was retired
   * @throws {Error} the error the guard returned
   */
  async getConnection(index = 0, { guard, dial = true } = {}) {
    this.throwIfRetired()
    const connection = this.pool[index]

    this.throwIfAuthenticationBlackedOut(connection)

    if (dial && !connection.isConnected()) {
      throwIfRefused(guard)
      await connection.connect()
      throwIfRefused(guard)
    }

    this.throwIfRetired()
    return connection
  }

  /**
   * Closes every connection, each after its requests finished or `drainTimeout` passed. The pool
   * stays reusable unless it was retired. Settles once every connection has; a failure rejects
   * only then, with the first one.
   * @public
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms to wait for requests; the pool's own when omitted
   * @returns {Promise<void>}
   */
  async destroy({ drainTimeout = this.drainTimeout } = {}) {
    const results = await Promise.allSettled(this.map((c) => c.disconnect({ drainTimeout })))
    // A retired pool's close is final: its address stops being protected in the shared state.
    if (this.retired) {
      this.#releaseSetupStates?.()
      if (this.#ownsSetupStates) this.#setupStates.clear()
    }
    const failure = results.find(({ status }) => status === 'rejected')
    if (failure) throw failure.reason
  }
}
