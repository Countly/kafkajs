const { requests, lookup } = require('../../protocol/requests')
const apiKeys = require('../../protocol/requests/apiKeys')
const plainAuthenticatorProvider = require('./plain')
const scram256AuthenticatorProvider = require('./scram256')
const scram512AuthenticatorProvider = require('./scram512')
const awsIAMAuthenticatorProvider = require('./awsIam')
const oauthBearerAuthenticatorProvider = require('./oauthBearer')
const gssapiAuthenticatorProvider = require('./gssapi')
const { KafkaJSSASLAuthenticationError } = require('../../errors')

const BUILT_IN_AUTHENTICATION_PROVIDERS = {
  AWS: awsIAMAuthenticatorProvider,
  GSSAPI: gssapiAuthenticatorProvider,
  PLAIN: plainAuthenticatorProvider,
  OAUTHBEARER: oauthBearerAuthenticatorProvider,
  'SCRAM-SHA-256': scram256AuthenticatorProvider,
  'SCRAM-SHA-512': scram512AuthenticatorProvider,
}

/** Every credential property of the `sasl` object that a built-in provider reads. */
const BUILT_IN_FIELDS = [
  'authorizationIdentity',
  'username',
  'password',
  'accessKeyId',
  'secretAccessKey',
  'sessionToken',
  'oauthBearerProvider',
  'serviceName',
  'principal',
]

const UNLIMITED_SESSION_LIFETIME = '0'

// src/protocol/error.js: SASL_AUTHENTICATION_FAILED
const SASL_AUTHENTICATION_FAILED_CODE = 58

/** Drives one SASL invocation; the captured guard prevents old continuations from writing. */
module.exports = class SASLAuthenticator {
  /**
   * @param {import('../../network/connection')} connection original physical connection
   * @param {import('../../../types').Logger} logger diagnostics sink
   * @param {object} versions negotiated API ranges
   * @param {() => Error|null} [guard] original invocation refusal, including its deadline
   */
  constructor(connection, logger, versions, guard = () => null) {
    this.guard = guard
    this.connection = connection
    this.logger = logger
    this.sessionLifetime = UNLIMITED_SESSION_LIFETIME
    /** @type {[number, number]|null} when the request whose answer set the lifetime was written */
    this.sessionStartedAt = null

    const lookupRequest = lookup(versions)
    this.saslHandshake = lookupRequest(apiKeys.SaslHandshake, requests.SaslHandshake)
    // Kafka 4.x always supports SaslAuthenticate (key 36, versions 0-2); the pre-KIP-152
    // raw-token path was removed with the rest of the pre-4.0 code.
    this.protocolAuthentication = lookupRequest(apiKeys.SaslAuthenticate, requests.SaslAuthenticate)
  }

  /** Throws before any stale continuation can write or publish. @returns {void} @throws {Error} refusal */
  check() {
    const error = this.guard()
    if (error) throw error
  }

  /**
   * Negotiates and runs one mechanism under its original connection guard. A refusal of that guard
   * during the exchange (the connection ended, timed out or was cancelled) is the one failure a
   * built-in mechanism rethrows unchanged; it asks through `passesThrough`, which answers only for
   * this invocation's own refusal. Any other send failure, whatever its class, is the mechanism's
   * to report as an authentication failure.
   *
   * A mechanism the broker does not enable is a credentials failure, as in the Java client: the
   * handshake's `UNSUPPORTED_SASL_MECHANISM` (33) answer is thrown as a
   * `KafkaJSSASLAuthenticationError` that keeps its `type` and `code` and has the answer as `cause`.
   * @returns {Promise<void>} mechanism completed before publication by Connection
   * @throws {KafkaJSSASLAuthenticationError} the mechanism is not enabled, or a built-in mechanism
   *   failed
   * @throws {Error} original protocol/provider error or invocation refusal
   */
  async authenticate() {
    const { sasl } = this.connection
    const mechanism = sasl.mechanism.toUpperCase()
    const builtIn =
      !sasl.authenticationProvider &&
      Object.keys(BUILT_IN_AUTHENTICATION_PROVIDERS).includes(mechanism)
    // Read once per login and through the user's own object, which may use getters: a change made
    // while this login waits is used by the next one, and never mixes with the values read here.
    const credentials =
      builtIn && Object.fromEntries(BUILT_IN_FIELDS.map((field) => [field, sasl[field]]))
    let refusal = null
    const check = () => {
      const error = this.guard()
      if (error) throw (refusal = error)
    }
    const passesThrough = (error) => refusal !== null && error === refusal
    const unsupported = `SASL ${mechanism} mechanism is not supported by the server`
    this.check()
    let handshake
    try {
      handshake = await this.connection.send({
        ...this.saslHandshake({ mechanism }),
        guard: this.guard,
        responseGuard: this.guard,
      })
    } catch (e) {
      if (e?.type !== 'UNSUPPORTED_SASL_MECHANISM') throw e
      this.check()
      throw new KafkaJSSASLAuthenticationError(
        { message: unsupported, type: e.type, code: e.code },
        { cause: e }
      )
    }
    this.check()
    if (!handshake.enabledMechanisms.includes(mechanism)) {
      throw new KafkaJSSASLAuthenticationError(unsupported)
    }

    /**
     * Exchanges one mechanism payload and pairs the returned lifetime with its request write.
     * @param {{ request: { encode: Function }, response?: { decode: Function, parse: Function } }} exchange
     * @returns {Promise<unknown>} the parsed mechanism response, if requested
     * @throws {Error} the invocation refusal or exchange failure
     */
    const saslAuthenticate = async ({ request, response }) => {
      check()
      const requestAuthBytes = await request.encode()
      check()

      let authResponse
      let writtenAt = null
      try {
        authResponse = await this.connection.send({
          ...this.protocolAuthentication({
            authBytes: requestAuthBytes,
            mechanism,
          }),
          guard: this.guard,
          responseGuard: this.guard,
          /** Captures the write time on the connection's session clock. @returns {void} */
          onWrite: () => {
            writtenAt = process.hrtime()
          },
        })
      } catch (e) {
        // Only the raw protocol error still carries the code; mechanisms re-wrap it. The
        // published text is built from stable fields alone, never from the error's message.
        check()
        if (e.code === SASL_AUTHENTICATION_FAILED_CODE) {
          this.connection.reportAuthenticationFailure(
            mechanism,
            `SASL ${mechanism} authentication failed: broker=${this.connection.host}:${this.connection.port} stage=exchange`
          )
        }
        throw e
      }

      // `0` is a string because `sessionLifetimeMs` is an int64 encoded as string.
      // This is not present in SaslAuthenticateV0, so we default to `"0"`
      check()
      this.sessionLifetime = authResponse.sessionLifetimeMs || UNLIMITED_SESSION_LIFETIME
      this.sessionStartedAt = writtenAt

      if (!response) {
        return
      }

      const { authBytes: responseAuthBytes } = authResponse
      const payloadDecoded = await response.decode(responseAuthBytes)
      check()
      const parsed = await response.parse(payloadDecoded)
      check()
      return parsed
    }

    // A built-in provider is not stored on `sasl`: the object is the user's, and a copy of it with
    // other credentials would carry the provider along and log in with these.
    const createProvider = builtIn
      ? BUILT_IN_AUTHENTICATION_PROVIDERS[mechanism](credentials)
      : (args) => sasl.authenticationProvider(args)
    this.check()
    const provider = createProvider({
      host: this.connection.host,
      port: this.connection.port,
      logger: this.logger.namespace(`SaslAuthenticator-${mechanism}`),
      saslAuthenticate,
      passesThrough,
    })
    this.check()
    await provider.authenticate()
    this.check()
  }
}
