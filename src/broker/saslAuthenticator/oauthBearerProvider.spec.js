const oauthBearerAuthenticatorProvider = require('./oauthBearer')
const Cluster = require('../../cluster')
const { createLogger, LEVELS } = require('../../loggers')
const { failure, optionsOf, providerOf } = require('../../oauth/tokenCache')
const { ShareRunner } = require('../../consumer/share/shareRunner')
const { membershipAction, lookupFailure } = require('../../consumer/share/shareErrorContract')
const { newLogger, connectionOpts } = require('testHelpers')
const {
  KafkaJSConnectionError,
  KafkaJSNonRetriableError,
  KafkaJSOAuthBearerProviderError,
  KafkaJSSASLAuthenticationError,
} = require('../../errors')

/** An inert marker placed in every provider failure and token; never a real secret. */
const SECRET = 'provider-secret-marker-8c1d'

const TERMINAL_TEXT = 'SASL OAUTHBEARER: the OAuth bearer token provider failed'
const TRANSIENT_TEXT = 'SASL OAUTHBEARER: the OAuth bearer token provider failed and may be retried'
const INVALID_TOKEN_TEXT = 'SASL OAUTHBEARER: Invalid OAuth bearer token'
const NOT_B64TOKEN_TEXT =
  'SASL OAUTHBEARER: the token value is not an RFC 6750 b64token (letters, digits and -._~+/, then optional =)'

/**
 * Every string a value exposes: own properties, the stack and the cause chain.
 * @param {*} value
 * @param {Set<object>} [seen]
 * @returns {string}
 */
const textOf = (value, seen = new Set()) => {
  if (value === null || value === undefined) return ''
  if (typeof value !== 'object' && typeof value !== 'function') return String(value)
  if (seen.has(value)) return ''
  seen.add(value)
  const parts = Object.getOwnPropertyNames(value).map((name) => textOf(value[name], seen))
  if (value instanceof Error) parts.push(String(value.stack), textOf(value.cause, seen))
  return parts.join('\n')
}

/**
 * Runs one OAUTHBEARER authentication whose exchange the broker accepts.
 * @param {Function} oauthBearerProvider the provider under test
 * @returns {Promise<{ error: *, entries: object[], messages: string[], saslAuthenticate: jest.Mock }>}
 *   `messages` holds the mechanism payload of every request written
 */
const authenticate = async (oauthBearerProvider) => {
  const entries = []
  const messages = []
  const logger = createLogger({
    level: LEVELS.DEBUG,
    logCreator: () => (entry) => entries.push(entry),
  })
  const saslAuthenticate = jest.fn(async ({ request }) => {
    messages.push((await request.encode()).toString('latin1', 4))
    return false
  })
  const error = await oauthBearerAuthenticatorProvider({ oauthBearerProvider })({
    host: 'broker',
    port: 9092,
    logger,
    saslAuthenticate,
  })
    .authenticate()
    .then(
      () => null,
      (e) => e
    )
  return { error, entries, messages, saslAuthenticate }
}

/** @returns {Function} a provider that rejects with the value */
const rejecting = (thrown) => async () => {
  throw thrown
}

/** Asserts the failure is the library's own error: fixed text, no cause, nothing of the original. */
const expectClean = ({ error, entries, saslAuthenticate }, thrown) => {
  expect(error).not.toBe(thrown)
  expect(error.cause).toBeUndefined()
  expect(saslAuthenticate).not.toHaveBeenCalled()
  expect(textOf([error, entries])).not.toContain(SECRET)
}

describe('Broker > SASL Authenticator > OAUTHBEARER > provider failures', () => {
  describe('a failure retrying cannot cure', () => {
    test.each([
      [
        'an error whose own retriable is false',
        () => Object.assign(new Error(SECRET), { retriable: false }),
      ],
      ['a non-retriable library error', () => new KafkaJSNonRetriableError(SECRET)],
      [
        'a subclass of the non-retriable library error',
        () => new KafkaJSSASLAuthenticationError(SECRET),
      ],
      ['a TypeError', () => new TypeError(SECRET)],
      ['a RangeError', () => new RangeError(SECRET)],
      ['a ReferenceError', () => new ReferenceError(SECRET)],
      ['a SyntaxError', () => new SyntaxError(SECRET)],
      [
        'a subclass of a built-in programming error',
        () => new (class Extra extends RangeError {})(SECRET),
      ],
    ])(
      '%s ends the login with a non-retriable authentication error of fixed text',
      async (_, make) => {
        const thrown = make()
        const result = await authenticate(rejecting(thrown))

        expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
        expect(result.error.retriable).toBe(false)
        expect(result.error.message).toBe(TERMINAL_TEXT)
        expectClean(result, thrown)
      }
    )

    test('a provider that throws synchronously is judged the same way', async () => {
      const thrown = new TypeError(SECRET)
      const result = await authenticate(() => {
        throw thrown
      })

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.message).toBe(TERMINAL_TEXT)
      expectClean(result, thrown)
    })

    test('a token property that throws a programming error is terminal too', async () => {
      const thrown = new RangeError(SECRET)
      const result = await authenticate(async () => ({
        value: 'token',
        get extensions() {
          throw thrown
        },
      }))

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.message).toBe(TERMINAL_TEXT)
      expectClean(result, thrown)
    })
  })

  describe('any other failure', () => {
    test.each([
      ['a plain error', () => new Error(SECRET)],
      [
        'a retriable library error with a cause',
        () => new KafkaJSConnectionError(SECRET, { cause: new Error(SECRET) }),
      ],
      [
        'an error whose own retriable is true',
        () => Object.assign(new Error(SECRET), { retriable: true }),
      ],
      [
        'a new error holding the message of a helper error',
        () => new Error(failure('status', { status: 401, error: 'invalid_client' }, true).message),
      ],
      [
        'a native error that only claims a terminal name',
        () => Object.assign(new Error(SECRET), { name: 'TypeError' }),
      ],
      ['a plain object claiming retriable false', () => ({ message: SECRET, retriable: false })],
      ['a thrown string', () => SECRET],
      ['a thrown undefined', () => undefined],
    ])('%s becomes a retriable provider error of fixed text', async (_, make) => {
      const thrown = make()
      const result = await authenticate(rejecting(thrown))

      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expect(result.error.name).toBe('KafkaJSOAuthBearerProviderError')
      expect(result.error.retriable).toBe(true)
      expect(result.error.category).toBe('retriable')
      expect(result.error.message).toBe(TRANSIENT_TEXT)
      expectClean(result, thrown)
    })

    test('a token property that throws is a provider failure too', async () => {
      const thrown = new Error(SECRET)
      const result = await authenticate(async () => ({
        get value() {
          throw thrown
        },
      }))

      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expect(result.error.message).toBe(TRANSIENT_TEXT)
      expectClean(result, thrown)
    })
  })

  describe('a failure a shipped helper built', () => {
    const REFUSED = 'status: the token endpoint refused the request'

    test('a final one ends the login and carries the diagnostic the helper recorded', async () => {
      const thrown = failure(
        'status',
        { endpoint: 'https://issuer.example', status: 401, error: 'invalid_client' },
        true
      )
      const result = await authenticate(rejecting(thrown))

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.retriable).toBe(false)
      expect(result.error.message).toBe(
        `${TERMINAL_TEXT}: ${REFUSED} (endpoint=https://issuer.example status=401 error=invalid_client)`
      )
      expectClean(result, thrown)
    })

    test('one that is not final is retriable and carries the same kind of diagnostic', async () => {
      const thrown = failure('deadline')
      const result = await authenticate(rejecting(thrown))

      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expect(result.error.retriable).toBe(true)
      expect(result.error.message).toBe(`${TRANSIENT_TEXT}: deadline: the retrieval budget ran out`)
      expectClean(result, thrown)
    })

    test('a wrapper that rewrites the message of a helper error changes nothing', async () => {
      const thrown = failure('status', { status: 401, error: 'invalid_client' }, true)
      thrown.message = `${thrown.message} ${SECRET}`
      const result = await authenticate(rejecting(thrown))

      expect(result.error.message).toBe(
        `${TERMINAL_TEXT}: ${REFUSED} (status=401 error=invalid_client)`
      )
      expectClean(result, thrown)
    })

    test('a closed helper used as the provider ends the login with a non-retriable error', async () => {
      const provider = providerOf(async () => ({ value: 'token' }), optionsOf({}))
      provider.close()
      const result = await authenticate(provider)

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.retriable).toBe(false)
      expect(result.error.message).toBe(`${TERMINAL_TEXT}: closed: the provider is closed`)
      expect(result.saslAuthenticate).not.toHaveBeenCalled()
    })
  })

  describe('inspection of what the provider threw', () => {
    test('a Proxy is never inspected and is not terminal', async () => {
      const calls = []
      const trap = (name, result) => () => {
        calls.push(name)
        return result
      }
      const thrown = new Proxy(
        {},
        {
          getPrototypeOf: trap('getPrototypeOf', TypeError.prototype),
          get: trap('get', true),
          has: trap('has', true),
          ownKeys: trap('ownKeys', []),
          getOwnPropertyDescriptor: trap('getOwnPropertyDescriptor', undefined),
        }
      )
      const result = await authenticate(rejecting(thrown))

      expect(calls).toEqual([])
      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expectClean(result, thrown)
    })

    test('a getter named retriable is never run', async () => {
      const calls = []
      const thrown = new Error(SECRET)
      Object.defineProperty(thrown, 'retriable', {
        get() {
          calls.push('retriable')
          return false
        },
      })
      const result = await authenticate(rejecting(thrown))

      expect(calls).toEqual([])
      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expectClean(result, thrown)
    })

    test('a native error whose prototype chain holds a Proxy is not terminal and runs no trap', async () => {
      const calls = []
      const thrown = new Error(SECRET)
      Object.setPrototypeOf(
        thrown,
        new Proxy(KafkaJSNonRetriableError.prototype, {
          getPrototypeOf() {
            calls.push('getPrototypeOf')
            return KafkaJSNonRetriableError.prototype
          },
        })
      )
      const result = await authenticate(rejecting(thrown))

      expect(calls).toEqual([])
      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expectClean(result, thrown)
    })

    test('a Proxy returned as the token is judged by what it throws', async () => {
      const thrown = new Error(SECRET)
      const result = await authenticate(
        async () =>
          new Proxy(
            {},
            {
              get() {
                throw thrown
              },
            }
          )
      )

      expect(result.error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expectClean(result, thrown)
    })
  })

  describe('a token that cannot be used', () => {
    test.each([
      ['null', null],
      ['undefined', undefined],
      ['an empty object', {}],
      ['a null value', { value: null }],
      ['a number as the value', { value: 5 }],
      ['a string instead of an object', 'token'],
    ])('%s ends the login before anything is sent', async (_, token) => {
      const result = await authenticate(async () => token)

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.retriable).toBe(false)
      expect(result.error.message).toBe(INVALID_TOKEN_TEXT)
      expect(result.saslAuthenticate).not.toHaveBeenCalled()
    })
  })

  describe('the token value against the RFC 6750 b64token grammar', () => {
    test.each([
      ['letters and digits', 'abc123'],
      ['every punctuation mark the grammar allows', '-_~+/.aZ09'],
      ['one padding character', 'abc='],
      ['two padding characters', 'abc=='],
      ['an unsecured JWT, which ends in a dot', 'eyJhbGciOiJub25lIn0.e30.'],
    ])('%s is sent as it is', async (_, value) => {
      const result = await authenticate(async () => ({ value }))

      expect(result.error).toBeNull()
      expect(result.messages).toEqual([`n,,\u0001auth=Bearer ${value}\u0001\u0001`])
    })

    test.each([
      ['a space', `${SECRET} tail`],
      ['the scheme in front of the token', `Bearer ${SECRET}`],
      ['a comma', `${SECRET},tail`],
      ['a double quote', `"${SECRET}"`],
      ['a letter outside ASCII', `${SECRET}é`],
      ['a trailing line break', `${SECRET}\n`],
      ['the token separator', `${SECRET}\u0001auth=x`],
      ['an equals sign in the middle', `${SECRET}=tail`],
      ['padding followed by more token', `${SECRET}==tail`],
      ['no characters at all', ''],
      ['padding only', '=='],
    ])(
      'a value with %s ends the login before anything is sent and names no part of it',
      async (_, value) => {
        const result = await authenticate(async () => ({ value }))

        expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
        expect(result.error.retriable).toBe(false)
        expect(result.error.message).toBe(NOT_B64TOKEN_TEXT)
        expect(result.saslAuthenticate).not.toHaveBeenCalled()
        expect(result.messages).toEqual([])
        expect(result.entries).toEqual([])
        expect(textOf([result.error, result.entries])).not.toContain(SECRET)
      }
    )
  })

  describe('extensions', () => {
    test('a valid token is sent with its own enumerable extensions only', async () => {
      const extensions = Object.create({ inherited: 'x', auth: 'y' })
      extensions.trace = 'one'
      Object.defineProperty(extensions, 'hidden', { value: 'z', enumerable: false })
      const result = await authenticate(async () => ({ value: 'tok', extensions }))

      expect(result.error).toBeNull()
      expect(result.messages).toEqual(['n,,\u0001auth=Bearer tok\u0001trace=one\u0001\u0001'])
    })

    test('the reserved key auth is refused before anything is sent', async () => {
      const result = await authenticate(async () => ({
        value: 'tok',
        extensions: { auth: 'Bearer other' },
      }))

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.retriable).toBe(false)
      expect(result.error.message).toBe('SASL OAUTHBEARER: extension "auth" is reserved')
      expect(result.saslAuthenticate).not.toHaveBeenCalled()
    })

    test.each([
      ['a key outside the Java grammar', { 'bad-key': 'x' }, 'extension key #1 is invalid'],
      ['an empty value', { trace: '' }, 'the value of extension "trace" is invalid'],
      [
        'a value holding the token separator',
        { trace: `${SECRET}\u0001auth=Bearer x` },
        'the value of extension "trace" is invalid',
      ],
      ['a value that is not a string', { trace: 5 }, 'the value of extension "trace" is invalid'],
    ])(
      '%s is refused before anything is sent and the value is never named',
      async (_, extensions, reason) => {
        const result = await authenticate(async () => ({ value: 'tok', extensions }))

        expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
        expect(result.error.retriable).toBe(false)
        expect(result.error.message).toBe(`SASL OAUTHBEARER: ${reason}`)
        expect(result.saslAuthenticate).not.toHaveBeenCalled()
        expect(textOf([result.error, result.entries])).not.toContain(SECRET)
      }
    )

    test('an invalid key is named by its position and never by its text', async () => {
      const result = await authenticate(async () => ({
        value: 'tok',
        extensions: { one: 'a', two: 'b', [`Bearer ${SECRET}`]: 'x' },
      }))

      expect(result.error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(result.error.message).toBe('SASL OAUTHBEARER: extension key #3 is invalid')
      expect(result.saslAuthenticate).not.toHaveBeenCalled()
      expect(textOf([result.error, result.entries])).not.toContain(SECRET)
    })
  })

  describe('what the recovery policies make of it', () => {
    /** @returns {Cluster} a cluster that would rebootstrap after one second of failures */
    const rebootstrapping = () =>
      new Cluster({
        ...connectionOpts(),
        logger: newLogger(),
        metadataRecoveryStrategy: 'rebootstrap',
        metadataRecoveryRebootstrapTriggerMs: 1000,
      })

    test('a retriable provider error never starts the rebootstrap clock', async () => {
      const { error } = await authenticate(rejecting(new Error(SECRET)))
      const cluster = rebootstrapping()

      await cluster.brokerPool.onMetadataFailure(error)

      expect(error).toBeInstanceOf(KafkaJSOAuthBearerProviderError)
      expect(cluster.brokerPool.metadataUnavailableSince).toBeNull()
    })

    test('a connection error starts the rebootstrap clock, so the check above can fail', async () => {
      const cluster = rebootstrapping()

      await cluster.brokerPool.onMetadataFailure(new KafkaJSConnectionError('refused'))

      expect(cluster.brokerPool.metadataUnavailableSince).not.toBeNull()
    })

    /**
     * @param {Cluster} cluster
     * @param {Error} error what every cached broker fails with
     * @returns {object} the broker pool, armed to rebootstrap, with a rebootstrap that is only counted
     */
    const everyBrokerFailing = (cluster, error) => {
      const pool = cluster.brokerPool
      const down = { isConnected: () => false }
      pool.rebootstrapArmed = true
      pool.brokers = { 1: down, 2: down }
      pool.findBroker = async () => {
        throw error
      }
      pool.rebootstrap = jest.fn(async () => {})
      return pool
    }

    /**
     * Runs one discovery pass, the only place the all-brokers-unavailable rebootstrap starts.
     * @param {object} pool
     * @returns {Promise<void>} settles however the pass ends
     */
    const discoverOnce = (pool) =>
      pool.discoverOnce(jest.fn(), { disconnects: pool.disconnects }).catch(() => {})

    test.each([
      ['a retriable provider error', new Error(SECRET)],
      ['a terminal provider error', new TypeError(SECRET)],
    ])('every broker failing with %s starts no rebootstrap', async (_, thrown) => {
      const { error } = await authenticate(rejecting(thrown))
      const pool = everyBrokerFailing(rebootstrapping(), error)

      await discoverOnce(pool)

      expect(pool.rebootstrap).not.toHaveBeenCalled()
    })

    test('every broker failing with a connection error does rebootstrap, so the checks above can fail', async () => {
      const pool = everyBrokerFailing(rebootstrapping(), new KafkaJSConnectionError('refused'))

      await discoverOnce(pool)

      expect(pool.rebootstrap).toHaveBeenCalledTimes(1)
      expect(pool.rebootstrap).toHaveBeenCalledWith('all-brokers-unavailable', { fence: undefined })
    })

    test('a retriable provider error is not fatal to a share consumer, a terminal one is', async () => {
      const transient = (await authenticate(rejecting(new Error(SECRET)))).error
      const terminal = (await authenticate(rejecting(new TypeError(SECRET)))).error

      expect(ShareRunner.prototype.mustNotRestart.call(null, transient)).toBe(false)
      expect(ShareRunner.prototype.mustNotRestart.call(null, terminal)).toBe(true)
      expect(membershipAction(transient)).toBe('coordinator')
      expect(membershipAction(terminal)).toBe('fatal')
      expect(lookupFailure(transient).action).toBe('coordinator')
      expect(lookupFailure(terminal).action).toBe('fatal')
    })
  })
})
