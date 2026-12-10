const mockTryOrder = jest.fn((nodeIds) => nodeIds)
jest.mock('../../utils/shuffle', () => (nodeIds) => mockTryOrder(nodeIds))

const BrokerPool = require('../brokerPool')
const SASLAuthenticator = require('../../broker/saslAuthenticator')
const apiKeys = require('../../protocol/requests/apiKeys')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSOAuthBearerProviderError,
  KafkaJSRequestTimeoutError,
  KafkaJSSASLAuthenticationError,
} = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')
const { newLogger } = require('testHelpers')

const refusal = new Error('the caller stopped waiting')

/**
 * @param {Error} cause what the setup retries ended on
 * @returns {Error} the non-retriable error a broker's setup reports once its retries are spent
 */
const retriesSpent = (cause) =>
  new KafkaJSNumberOfRetriesExceeded(cause, { retryCount: 5, retryTime: 100 })

/** Both orders in which a pass over brokers 1 and 2 can try them. */
const TRY_ORDERS = [
  ['1', '2'],
  ['2', '1'],
]

/**
 * @param {object} [options] more `BrokerPool` options
 * @returns {BrokerPool} a pool that dials nothing: every broker below is a double
 */
const newPool = (options = {}) =>
  new BrokerPool({
    connectionPoolBuilder: { build: jest.fn(), buildAddressed: jest.fn() },
    logger: newLogger(),
    ...options,
  })

/**
 * Runs the real SASL authenticator against a broker whose handshake answers
 * UNSUPPORTED_SASL_MECHANISM (33).
 * @returns {Promise<never>} rejects with what the authenticator throws
 */
const unsupportedMechanism = () =>
  new SASLAuthenticator(
    {
      sasl: { mechanism: 'scram-sha-512' },
      send: async ({ response }) => response.parse({ errorCode: 33, enabledMechanisms: ['PLAIN'] }),
    },
    newLogger(),
    {
      [apiKeys.SaslHandshake]: { minVersion: 0, maxVersion: 1 },
      [apiKeys.SaslAuthenticate]: { minVersion: 0, maxVersion: 2 },
    }
  ).authenticate()

/**
 * @param {Error} error what discovery ended with
 * @returns {void}
 */
const expectUnsupportedMechanism = (error) => {
  expect(error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
  expect(error.cause).toMatchObject({ type: 'UNSUPPORTED_SASL_MECHANISM', code: 33 })
}

/**
 * @param {() => Promise<void>} [connect] what the double's `connect` does
 * @returns {{ connect: jest.Mock, versions: object }} a bootstrap broker double
 */
const bootstrapBroker = (connect = async () => {}) => ({
  connect: jest.fn(connect),
  versions: { double: 'bootstrap' },
})

/**
 * One pass for an operation that begins now.
 * @param {BrokerPool} pool
 * @param {Function} bail
 * @param {object} [options] more `discoverOnce` options
 * @returns {Promise<*>} what the pass returns
 */
const discover = (pool, bail, options) =>
  pool.discoverOnce(bail, { disconnects: pool.disconnects, ...options })

/** @returns {jest.Mock} a `bail` that returns what it was given, where the retrier's would throw */
const newBail = () => jest.fn((error) => ({ bailed: error }))

/**
 * A caller guard that allows everything until `refuse` is called.
 * @returns {{ guard: () => Error|null, refuse: () => void }}
 */
const switchableGuard = () => {
  let refused = false
  return {
    guard: () => (refused ? refusal : null),
    refuse: () => {
      refused = true
    },
  }
}

/** @returns {{ isConnected: () => boolean }} a table entry no other caller connected */
const idleBroker = () => ({ isConnected: () => false })

/** @returns {jest.Mock} a broker lookup that connects at once */
const connects = () => jest.fn().mockResolvedValue({ versions: { double: 'ordinary' } })

/**
 * A pool whose table holds one ordinary broker, looked up by `findBroker`.
 * @param {jest.Mock} [findBroker] the lookup double; connects at once when omitted
 * @returns {BrokerPool}
 */
const tablePool = (findBroker = connects()) => {
  const pool = newPool()
  pool.brokers = { 1: idleBroker() }
  pool.findBroker = findBroker
  return pool
}

/** A bootstrap broker whose connection is refused, installed in the pool's slot. */
const refusedBootstrap = (pool) => {
  const seed = bootstrapBroker(async () => {
    throw new KafkaJSConnectionError('connection refused')
  })
  pool.seedBroker = seed
  return seed
}

describe('BrokerPool > discoverOnce', () => {
  describe('with no options', () => {
    it('connects the bootstrap broker and takes its versions', async () => {
      const pool = newPool()
      const seed = bootstrapBroker()
      pool.seedBroker = seed

      await expect(discover(pool, newBail())).resolves.toBe(seed)

      expect(seed.connect).toHaveBeenCalledWith()
      expect(pool.versions).toBe(seed.versions)
    })

    it('has no bootstrap resolution to wait for', async () => {
      await expect(newPool().awaitBootstrapReady()).resolves.toBeUndefined()
    })
  })

  describe('before it dials', () => {
    it('stops with the caller refusal, building and dialling nothing', async () => {
      const pool = newPool()
      pool.bootstrap.replace = jest.fn()
      const bail = newBail()

      const result = await discover(pool, bail, { guard: () => refusal })

      expect(result.bailed).toBe(refusal)
      expect(pool.bootstrap.replace).not.toHaveBeenCalled()
    })
  })

  describe('when building the bootstrap broker fails', () => {
    it('bails with a failure that is not retriable', async () => {
      const pool = newPool()
      const failure = new KafkaJSNonRetriableError('no seed can be built')
      pool.bootstrap.replace = jest.fn().mockRejectedValue(failure)
      const bail = newBail()

      const result = await discover(pool, bail)

      expect(result.bailed).toBe(failure)
      expect(bail).toHaveBeenCalledTimes(1)
    })

    it('throws a retriable failure, for the caller retrier to try again', async () => {
      const pool = newPool()
      const failure = new KafkaJSConnectionError('the seed list is not resolved yet')
      pool.bootstrap.replace = jest.fn().mockRejectedValue(failure)
      const bail = newBail()

      await expect(discover(pool, bail)).rejects.toBe(failure)

      expect(bail).not.toHaveBeenCalled()
    })

    it('bails with the caller refusal that arrived during the build, not with the failure', async () => {
      const pool = newPool()
      const { guard, refuse } = switchableGuard()
      pool.bootstrap.replace = jest.fn(async () => {
        refuse()
        throw new KafkaJSNonRetriableError('no seed can be built')
      })

      const result = await discover(pool, newBail(), { guard })

      expect(result.bailed).toBe(refusal)
    })
  })

  describe('when the bootstrap broker refuses the connection', () => {
    it('throws a failed rotation to the next seed, for the caller retrier', async () => {
      const pool = newPool()
      refusedBootstrap(pool)
      const rotation = new KafkaJSNonRetriableError('the next seed cannot be built')
      pool.bootstrap.replace = jest.fn().mockRejectedValue(rotation)
      const bail = newBail()

      await expect(discover(pool, bail)).rejects.toBe(rotation)

      expect(bail).not.toHaveBeenCalled()
    })

    it('bails with the caller refusal that arrived during a failed rotation', async () => {
      const pool = newPool()
      const seed = refusedBootstrap(pool)
      const { guard, refuse } = switchableGuard()
      pool.bootstrap.replace = jest.fn(async () => {
        refuse()
        throw new KafkaJSNonRetriableError('the next seed cannot be built')
      })

      const result = await discover(pool, newBail(), { guard })

      expect(result.bailed).toBe(refusal)
      expect(pool.bootstrap.replace).toHaveBeenCalledWith(seed, expect.anything())
    })

    it('bails with the caller refusal that arrived during a rotation that succeeded', async () => {
      const pool = newPool()
      refusedBootstrap(pool)
      const { guard, refuse } = switchableGuard()
      pool.bootstrap.replace = jest.fn(async () => refuse())

      const result = await discover(pool, newBail(), { guard })

      expect(result.bailed).toBe(refusal)
    })
  })

  describe('when the bootstrap broker does not enable the SASL mechanism', () => {
    it('bails with an authentication error caused by the UNSUPPORTED_SASL_MECHANISM answer', async () => {
      const pool = newPool()
      pool.seedBroker = bootstrapBroker(unsupportedMechanism)
      pool.bootstrap.replace = jest.fn()

      const { bailed } = await discover(pool, newBail())

      expectUnsupportedMechanism(bailed)
      expect(pool.bootstrap.replace).not.toHaveBeenCalled()
    })
  })

  describe('over the ordinary table', () => {
    it('asks the caller guard first and the pre-dial guard second for each dial', async () => {
      const pool = tablePool()
      const guard = jest.fn(() => null)
      const preDialGuard = jest.fn(() => refusal)

      await discover(pool, newBail(), { guard, preDialGuard })
      const dialGuard = pool.findBroker.mock.calls[0][0].preDialGuard

      expect(dialGuard(64)).toBe(refusal)
      expect(guard).toHaveBeenLastCalledWith(64)
      expect(preDialGuard).toHaveBeenLastCalledWith(64)

      const callerRefusal = new Error('the caller refuses first')
      guard.mockReturnValueOnce(callerRefusal)
      preDialGuard.mockClear()
      expect(dialGuard(65)).toBe(callerRefusal)
      expect(preDialGuard).not.toHaveBeenCalled()
    })

    it('passes the dial cancellation on to the broker lookup', async () => {
      const pool = tablePool()
      const preDialCancel = jest.fn()

      await discover(pool, newBail(), { preDialCancel })

      expect(pool.findBroker).toHaveBeenCalledWith(
        expect.objectContaining({ nodeId: '1', preDialCancel })
      )
    })

    it('bails with the caller refusal that arrived while the broker failed to connect', async () => {
      const { guard, refuse } = switchableGuard()
      const pool = tablePool(
        jest.fn(async () => {
          refuse()
          throw new KafkaJSConnectionError('connection refused')
        })
      )

      const result = await discover(pool, newBail(), { guard })

      expect(result.bailed).toBe(refusal)
    })

    it('wraps a thrown value that is not an error and bails with it, trying no other broker', async () => {
      const pool = tablePool(jest.fn().mockRejectedValue('boom'))
      const bail = newBail()

      const { bailed } = await discover(pool, bail)

      expect(bailed).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(bailed.cause).toBe('boom')
      expect(pool.findBroker).toHaveBeenCalledTimes(1)
    })
  })

  describe('over two ordinary brokers, one of which fails', () => {
    const ordinary = { versions: { double: 'ordinary' } }

    /**
     * A pool of brokers 1 and 2 tried in the given order.
     * @param {string[]} order the order the pass tries them in
     * @param {(nodeId: string) => object} lookup what the lookup of a broker returns or throws
     * @param {object} [options] more `BrokerPool` options
     * @returns {BrokerPool}
     */
    const pairPool = (order, lookup, options) => {
      mockTryOrder.mockImplementation(() => order)
      const pool = newPool(options)
      pool.brokers = { 1: idleBroker(), 2: idleBroker() }
      pool.findBroker = jest.fn(async ({ nodeId }) => lookup(nodeId))
      return pool
    }

    /** @returns {KafkaJSConnectionError} a retriable failure the pass skips */
    const refusedConnection = () => new KafkaJSConnectionError('Connection refused')

    /**
     * @param {BrokerPool} pool
     * @returns {string[]} the node ids the pass looked up, in order
     */
    const tried = (pool) => pool.findBroker.mock.calls.map(([{ nodeId }]) => nodeId)

    /**
     * Broker `nodeId` answers REBOOTSTRAP_REQUIRED the way `Broker#connect` reports it: the pool's
     * recovery runs before the answer is thrown.
     * @param {BrokerPool} pool
     * @param {string} nodeId
     * @param {Error} answer the 129 answer
     * @returns {Promise<never>}
     */
    const answersRequired = async (pool, nodeId, answer) => {
      await pool.onApiVersionsFailure(answer, { broker: pool.brokers[nodeId], pool: undefined })
      throw answer
    }

    /**
     * Replaces the pool's rebootstrap with one that installs `seed` and leaves `table` as the
     * broker table, as a real one does with an empty table.
     * @param {BrokerPool} pool
     * @param {object} seed the new bootstrap broker
     * @param {object} [table={}] the table once the rebootstrap is over
     * @returns {jest.Mock} the rebootstrap double
     */
    const rebuildsTo = (pool, seed, table = {}) => {
      pool.rebootstrap = jest.fn(async () => {
        pool.brokers = table
        pool.seedBroker = seed
      })
      return pool.rebootstrap
    }

    afterEach(() => mockTryOrder.mockImplementation((nodeIds) => nodeIds))

    test.each(TRY_ORDERS)(
      'skips a broker whose setup ended on a request timeout and connects the other, trying %s then %s',
      async (...order) => {
        const slow = retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
        const pool = pairPool(order, (nodeId) => {
          if (nodeId === '1') throw slow
          return ordinary
        })
        const bail = newBail()

        await expect(discover(pool, bail)).resolves.toBe(ordinary)

        expect(bail).not.toHaveBeenCalled()
        expect(pool.versions).toBe(ordinary.versions)
      }
    )

    test('logs a skipped broker as a warning and an unreachable cluster as an error', async () => {
      const slow = retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
      const skipping = pairPool(['1', '2'], (nodeId) => {
        if (nodeId === '1') throw slow
        return ordinary
      })
      const skipWarn = jest.spyOn(skipping.logger, 'warn')
      const skipError = jest.spyOn(skipping.logger, 'error')

      await discover(skipping, newBail())

      expect(skipWarn).toHaveBeenCalledTimes(1)
      expect(skipWarn.mock.calls[0][1]).toMatchObject({ nodeId: '1' })
      expect(skipError).not.toHaveBeenCalled()

      const failing = pairPool(['1', '2'], () => {
        throw slow
      })
      const failError = jest.spyOn(failing.logger, 'error')

      await discover(failing, newBail())

      expect(failError).toHaveBeenCalledTimes(1)
      expect(failError.mock.calls[0][0]).toContain('every known broker')
    })

    test.each(TRY_ORDERS)(
      'skips a broker that left the table during the pass and connects the other, trying %s then %s',
      async (...order) => {
        const pool = pairPool(order, (nodeId) => {
          if (nodeId === '1') throw new KafkaJSBrokerNotFound('Broker 1 not found')
          return ordinary
        })

        await expect(discover(pool, newBail())).resolves.toBe(ordinary)
      }
    )

    test('goes on to the bootstrap broker when the table emptied and the last broker left it during the pass', async () => {
      const pool = pairPool(['1', '2'], (nodeId) => {
        if (nodeId === '2') throw new KafkaJSBrokerNotFound('Broker 2 not found')
        pool.brokers = {}
        throw retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
      })
      const seed = { ...bootstrapBroker(), isConnected: () => false }
      pool.seedBroker = seed

      await expect(discover(pool, newBail())).resolves.toBe(seed)

      expect(pool.findBroker).toHaveBeenCalledTimes(2)
      expect(seed.connect).toHaveBeenCalledTimes(1)
    })

    const stoppingFailures = [
      [
        'rejected credentials',
        () => new KafkaJSSASLAuthenticationError('SASL authentication failed'),
      ],
      [
        'a failed OAUTHBEARER token provider, as the retries ended on it',
        () => retriesSpent(new KafkaJSOAuthBearerProviderError('the token provider failed')),
      ],
      ['a REBOOTSTRAP_REQUIRED answer it did not recover from', () => createErrorFromCode(129)],
      [
        'a REBOOTSTRAP_REQUIRED answer it did not recover from, as the retries ended on it',
        () => retriesSpent(createErrorFromCode(129)),
      ],
    ]

    test.each(
      stoppingFailures.flatMap(([kind, make]) => TRY_ORDERS.map((order) => [kind, ...order, make]))
    )(
      'stops the pass with %s and tries no broker after it, trying %s then %s',
      async (_, first, second, make) => {
        const order = [first, second]
        const failure = make()
        const pool = pairPool(order, (nodeId) => {
          if (nodeId === '1') throw failure
          throw refusedConnection()
        })
        const bail = newBail()

        const result = await discover(pool, bail).catch((error) => ({ thrown: error }))

        expect(result.bailed ?? result.thrown).toBe(failure)
        expect(tried(pool)).toEqual(order.slice(0, order.indexOf('1') + 1))
      }
    )

    test.each(TRY_ORDERS)(
      'stops the pass with an UNSUPPORTED_SASL_MECHANISM answer as an authentication error and tries no broker after it, trying %s then %s',
      async (...order) => {
        const pool = pairPool(order, (nodeId) => {
          if (nodeId === '1') return unsupportedMechanism()
          throw refusedConnection()
        })

        const result = await discover(pool, newBail()).catch((error) => ({ thrown: error }))

        expectUnsupportedMechanism(result.bailed)
        expect(tried(pool)).toEqual(order.slice(0, order.indexOf('1') + 1))
      }
    )

    test.each(TRY_ORDERS)(
      'goes on to the new bootstrap broker after a REBOOTSTRAP_REQUIRED answer whose rebootstrap emptied the table, trying %s then %s',
      async (...order) => {
        const seed = bootstrapBroker()
        const pool = pairPool(order, (nodeId) => {
          if (nodeId === '1') return answersRequired(pool, '1', createErrorFromCode(129))
          throw refusedConnection()
        })
        const rebootstrap = rebuildsTo(pool, seed)
        const bail = newBail()

        await expect(discover(pool, bail)).resolves.toBe(seed)

        expect(rebootstrap).toHaveBeenCalledTimes(1)
        expect(rebootstrap).toHaveBeenCalledWith('required', { fence: undefined })
        expect(seed.connect).toHaveBeenCalledTimes(1)
        expect(pool.versions).toBe(seed.versions)
        expect(bail).not.toHaveBeenCalled()
        expect(tried(pool)).toEqual(order.slice(0, order.indexOf('1') + 1))
      }
    )

    test('goes on at most once: a REBOOTSTRAP_REQUIRED answer from the new bootstrap broker ends the attempt with it', async () => {
      const seedAnswer = createErrorFromCode(129)
      const seed = bootstrapBroker(async () => {
        throw seedAnswer
      })
      const pool = pairPool(['1', '2'], () => answersRequired(pool, '1', createErrorFromCode(129)))
      const rebootstrap = rebuildsTo(pool, seed)

      const { bailed } = await discover(pool, newBail())

      expect(bailed).toBe(seedAnswer)
      expect(seed.connect).toHaveBeenCalledTimes(1)
      expect(rebootstrap).toHaveBeenCalledTimes(1)
      expect(tried(pool)).toEqual(['1'])
    })

    test('ends the attempt with a REBOOTSTRAP_REQUIRED answer whose rebootstrap failed', async () => {
      const answer = createErrorFromCode(129)
      const pool = pairPool(['1', '2'], () => answersRequired(pool, '1', answer))
      pool.rebootstrap = jest.fn().mockRejectedValue(new KafkaJSConnectionError('no seed resolves'))

      const { bailed } = await discover(pool, newBail())

      expect(bailed).toBe(answer)
      expect(pool.rebootstrap).toHaveBeenCalledTimes(1)
      expect(tried(pool)).toEqual(['1'])
    })

    test('throws a retriable failure when a Metadata image refilled the table during the rebootstrap', async () => {
      const seed = bootstrapBroker()
      const pool = pairPool(['1', '2'], () => answersRequired(pool, '1', createErrorFromCode(129)))
      rebuildsTo(pool, seed, { 3: idleBroker() })
      const bail = newBail()

      const failure = await discover(pool, bail).catch((error) => error)

      expect(failure).toBeInstanceOf(KafkaJSConnectionError)
      expect(failure.retriable).toBe(true)
      expect(failure.message).toBe('Broker discovery was overtaken by a rebootstrap')
      expect(seed.connect).not.toHaveBeenCalled()
      expect(bail).not.toHaveBeenCalled()
    })

    /**
     * Broker 1 answers a 129 that no recovery recorded, while a rebootstrap another caller started
     * succeeds: it moves `recoveries` and leaves `table` as the broker table.
     * @param {BrokerPool} pool
     * @param {object} seed the new bootstrap broker
     * @param {object} table the table once that rebootstrap is over
     * @returns {Promise<never>}
     */
    const answersAfterOtherRecovery = async (pool, seed, table) => {
      pool.recoveries++
      pool.brokers = table
      pool.seedBroker = seed
      throw createErrorFromCode(129)
    }

    test('goes on to the new bootstrap broker after a REBOOTSTRAP_REQUIRED answer whose recovery another rebootstrap ran during the pass', async () => {
      const seed = bootstrapBroker()
      const pool = pairPool(['1', '2'], () => answersAfterOtherRecovery(pool, seed, {}))
      pool.rebootstrap = jest.fn()
      const bail = newBail()

      await expect(discover(pool, bail)).resolves.toBe(seed)

      expect(pool.rebootstrap).not.toHaveBeenCalled()
      expect(seed.connect).toHaveBeenCalledTimes(1)
      expect(bail).not.toHaveBeenCalled()
      expect(tried(pool)).toEqual(['1'])
    })

    test('throws a retriable failure when another rebootstrap during the pass refilled the table after a REBOOTSTRAP_REQUIRED answer', async () => {
      const seed = bootstrapBroker()
      const pool = pairPool(['1', '2'], () =>
        answersAfterOtherRecovery(pool, seed, { 3: idleBroker() })
      )
      const bail = newBail()

      const failure = await discover(pool, bail).catch((error) => error)

      expect(failure).toBeInstanceOf(KafkaJSConnectionError)
      expect(failure.retriable).toBe(true)
      expect(seed.connect).not.toHaveBeenCalled()
      expect(bail).not.toHaveBeenCalled()
    })

    test("skips a REBOOTSTRAP_REQUIRED answer under metadataRecoveryStrategy 'none' and connects the other", async () => {
      const pool = pairPool(
        ['1', '2'],
        (nodeId) => {
          if (nodeId === '1') throw createErrorFromCode(129)
          return ordinary
        },
        { metadataRecoveryStrategy: 'none' }
      )
      pool.rebootstrap = jest.fn()

      await expect(discover(pool, newBail())).resolves.toBe(ordinary)

      expect(tried(pool)).toEqual(['1', '2'])
      expect(pool.rebootstrap).not.toHaveBeenCalled()
    })

    test.each(TRY_ORDERS)(
      'reports the same retriable connection failure when the other failure is not retriable, trying %s then %s',
      async (...order) => {
        const refused = new KafkaJSConnectionError('connection refused')
        const slow = retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
        const pool = pairPool(order, (nodeId) => {
          throw nodeId === '1' ? refused : slow
        })
        const bail = newBail()

        await expect(discover(pool, bail)).rejects.toBe(refused)

        expect(bail).not.toHaveBeenCalled()
        expect(pool.findBroker).toHaveBeenCalledTimes(2)
      }
    )

    test.each(TRY_ORDERS)(
      'reports a retriable failure over a non-retriable one, trying %s then %s',
      async (...order) => {
        const answered = Object.assign(new Error('broker answered with an error'), {
          retriable: true,
        })
        const fatal = new KafkaJSNonRetriableError('broker setup cannot succeed')
        const pool = pairPool(order, (nodeId) => {
          throw nodeId === '1' ? answered : fatal
        })

        await expect(discover(pool, newBail())).rejects.toBe(answered)
      }
    )

    test.each(TRY_ORDERS)(
      'reports the lowest node id of two different non-retriable failures, trying %s then %s',
      async (...order) => {
        const slow = retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
        const fatal = new KafkaJSNonRetriableError('broker answered with a protocol error')
        const pool = pairPool(order, (nodeId) => {
          throw nodeId === '1' ? slow : fatal
        })

        const result = await discover(pool, newBail())

        expect(result.bailed).toBe(slow)
      }
    )

    test.each(TRY_ORDERS)(
      'reports the lowest node id of two different retriable failures, trying %s then %s',
      async (...order) => {
        const answer = (message) => Object.assign(new Error(message), { retriable: true })
        const first = answer('broker 1 answered with an error')
        const second = answer('broker 2 answered with an error')
        const pool = pairPool(order, (nodeId) => {
          throw nodeId === '1' ? first : second
        })

        await expect(discover(pool, newBail())).rejects.toBe(first)
      }
    )
  })

  describe('when the pool is disconnected during an operation', () => {
    const DISCONNECTED = 'The cluster was disconnected during discovery'

    /**
     * Lets the pool's real bootstrap transport build: the builder returns connection-pool doubles
     * and each bootstrap broker built on one is a double whose connection is refused.
     * @param {BrokerPool} pool
     * @param {() => Promise<void>} [duringFirstBuild] runs inside the first build
     * @returns {object[]} every bootstrap broker built, in order
     */
    const realTransport = (pool, duringFirstBuild = async () => {}) => {
      const built = []
      let first = true
      pool.connectionPoolBuilder.build.mockImplementation(async () => {
        if (first) {
          first = false
          await duringFirstBuild()
        }
        return { retire: jest.fn(), destroy: jest.fn(async () => {}) }
      })
      pool.createBroker = jest.fn(({ connectionPool }) => {
        const broker = {
          connectionPool,
          connect: jest.fn(async () => {
            throw new KafkaJSConnectionError('connection refused')
          }),
          retire: jest.fn(async () => {}),
          isConnected: () => false,
        }
        built.push(broker)
        return broker
      })
      return built
    }

    /**
     * One pass of an operation that began at `disconnects`, as its retrier runs it.
     * @param {BrokerPool} pool
     * @param {number} disconnects
     * @returns {Promise<{ bailed?: Error, thrown?: Error }>}
     */
    const attempt = (pool, disconnects) =>
      pool.discoverOnce(newBail(), { disconnects }).catch((thrown) => ({ thrown }))

    it('needs the disconnect count of its operation', async () => {
      await expect(newPool().discoverOnce(newBail())).rejects.toThrow(
        new TypeError('discoverOnce needs the disconnect count its operation began with')
      )
    })

    it('ends before it builds or dials a bootstrap broker when the disconnect lands in a broker lookup', async () => {
      const pool = newPool()
      pool.brokers = { 1: { isConnected: () => false, retire: jest.fn(async () => {}) } }
      pool.findBroker = jest.fn(async () => {
        await pool.disconnect()
        throw new KafkaJSBrokerNotFound('Broker 1 not found')
      })
      const built = realTransport(pool)

      const result = await attempt(pool, pool.disconnects)

      expect(pool.findBroker).toHaveBeenCalledTimes(1)
      expect(result.bailed).toBeInstanceOf(KafkaJSConnectionError)
      expect(result.bailed.message).toBe(DISCONNECTED)
      expect(built).toEqual([])
      expect(pool.connectionPoolBuilder.build).not.toHaveBeenCalled()
    })

    it('ends the operation, not just the pass, when the disconnect lands in the bootstrap build', async () => {
      const pool = newPool()
      const built = realTransport(pool, () => pool.disconnect())
      const disconnects = pool.disconnects

      const first = await attempt(pool, disconnects)
      const retry = await attempt(pool, disconnects)

      expect(first.bailed?.message).toBe(DISCONNECTED)
      expect(retry.bailed?.message).toBe(DISCONNECTED)
      expect(pool.connectionPoolBuilder.build).toHaveBeenCalledTimes(1)
      expect(built).toEqual([])
      expect(pool.seedBroker).toBeUndefined()
    })

    it('builds and dials nothing on a retry that starts after a disconnect between two attempts', async () => {
      const pool = newPool()
      const built = realTransport(pool)
      const disconnects = pool.disconnects

      const first = await attempt(pool, disconnects)
      await pool.disconnect()
      const retry = await attempt(pool, disconnects)

      expect(first.thrown).toBeInstanceOf(KafkaJSConnectionError)
      expect(built).toHaveLength(2)
      expect(built[0].connect).toHaveBeenCalledTimes(1)
      expect(built[1].connect).not.toHaveBeenCalled()
      expect(retry.bailed?.message).toBe(DISCONNECTED)
      expect(pool.connectionPoolBuilder.build).toHaveBeenCalledTimes(2)
      expect(pool.seedBroker).toBeUndefined()
    })

    it('still dials the bootstrap broker for a pass that began after the disconnect (control)', async () => {
      const pool = newPool()
      await pool.disconnect()
      const seed = bootstrapBroker()
      pool.seedBroker = seed

      await expect(discover(pool, newBail())).resolves.toBe(seed)

      expect(seed.connect).toHaveBeenCalledTimes(1)
    })
  })
})
