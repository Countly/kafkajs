const mockTryOrder = jest.fn((nodeIds) => nodeIds)
jest.mock('../../utils/shuffle', () => (nodeIds) => mockTryOrder(nodeIds))

const BrokerPool = require('../brokerPool')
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

/** @returns {BrokerPool} a pool that dials nothing: every broker below is a double */
const newPool = () =>
  new BrokerPool({
    connectionPoolBuilder: { build: jest.fn(), buildAddressed: jest.fn() },
    logger: newLogger(),
  })

/**
 * @param {() => Promise<void>} [connect] what the double's `connect` does
 * @returns {{ connect: jest.Mock, versions: object }} a bootstrap broker double
 */
const bootstrapBroker = (connect = async () => {}) => ({
  connect: jest.fn(connect),
  versions: { double: 'bootstrap' },
})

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

      await expect(pool.discoverOnce(newBail())).resolves.toBe(seed)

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

      const result = await pool.discoverOnce(bail, { guard: () => refusal })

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

      const result = await pool.discoverOnce(bail)

      expect(result.bailed).toBe(failure)
      expect(bail).toHaveBeenCalledTimes(1)
    })

    it('throws a retriable failure, for the caller retrier to try again', async () => {
      const pool = newPool()
      const failure = new KafkaJSConnectionError('the seed list is not resolved yet')
      pool.bootstrap.replace = jest.fn().mockRejectedValue(failure)
      const bail = newBail()

      await expect(pool.discoverOnce(bail)).rejects.toBe(failure)

      expect(bail).not.toHaveBeenCalled()
    })

    it('bails with the caller refusal that arrived during the build, not with the failure', async () => {
      const pool = newPool()
      const { guard, refuse } = switchableGuard()
      pool.bootstrap.replace = jest.fn(async () => {
        refuse()
        throw new KafkaJSNonRetriableError('no seed can be built')
      })

      const result = await pool.discoverOnce(newBail(), { guard })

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

      await expect(pool.discoverOnce(bail)).rejects.toBe(rotation)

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

      const result = await pool.discoverOnce(newBail(), { guard })

      expect(result.bailed).toBe(refusal)
      expect(pool.bootstrap.replace).toHaveBeenCalledWith(seed, expect.anything())
    })

    it('bails with the caller refusal that arrived during a rotation that succeeded', async () => {
      const pool = newPool()
      refusedBootstrap(pool)
      const { guard, refuse } = switchableGuard()
      pool.bootstrap.replace = jest.fn(async () => refuse())

      const result = await pool.discoverOnce(newBail(), { guard })

      expect(result.bailed).toBe(refusal)
    })
  })

  describe('over the ordinary table', () => {
    it('asks the caller guard first and the pre-dial guard second for each dial', async () => {
      const pool = tablePool()
      const guard = jest.fn(() => null)
      const preDialGuard = jest.fn(() => refusal)

      await pool.discoverOnce(newBail(), { guard, preDialGuard })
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

      await pool.discoverOnce(newBail(), { preDialCancel })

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

      const result = await pool.discoverOnce(newBail(), { guard })

      expect(result.bailed).toBe(refusal)
    })

    it('wraps a thrown value that is not an error and bails with it, trying no other broker', async () => {
      const pool = tablePool(jest.fn().mockRejectedValue('boom'))
      const bail = newBail()

      const { bailed } = await pool.discoverOnce(bail)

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
     * @returns {BrokerPool}
     */
    const pairPool = (order, lookup) => {
      mockTryOrder.mockImplementation(() => order)
      const pool = newPool()
      pool.brokers = { 1: idleBroker(), 2: idleBroker() }
      pool.findBroker = jest.fn(async ({ nodeId }) => lookup(nodeId))
      return pool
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

        await expect(pool.discoverOnce(bail)).resolves.toBe(ordinary)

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

      await skipping.discoverOnce(newBail())

      expect(skipWarn).toHaveBeenCalledTimes(1)
      expect(skipWarn.mock.calls[0][1]).toMatchObject({ nodeId: '1' })
      expect(skipError).not.toHaveBeenCalled()

      const failing = pairPool(['1', '2'], () => {
        throw slow
      })
      const failError = jest.spyOn(failing.logger, 'error')

      await failing.discoverOnce(newBail())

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

        await expect(pool.discoverOnce(newBail())).resolves.toBe(ordinary)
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

      await expect(pool.discoverOnce(newBail())).resolves.toBe(seed)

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
      ['a REBOOTSTRAP_REQUIRED answer', () => createErrorFromCode(129)],
      [
        'a REBOOTSTRAP_REQUIRED answer, as the retries ended on it',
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
          throw retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
        })
        const bail = newBail()

        const result = await pool.discoverOnce(bail).catch((error) => ({ thrown: error }))

        expect(result.bailed ?? result.thrown).toBe(failure)
        expect(pool.findBroker.mock.calls.map(([{ nodeId }]) => nodeId)).toEqual(
          order.slice(0, order.indexOf('1') + 1)
        )
      }
    )

    test.each(TRY_ORDERS)(
      'reports the same retriable connection failure when the other failure is not retriable, trying %s then %s',
      async (...order) => {
        const refused = new KafkaJSConnectionError('connection refused')
        const slow = retriesSpent(new KafkaJSRequestTimeoutError('ApiVersions timed out'))
        const pool = pairPool(order, (nodeId) => {
          throw nodeId === '1' ? refused : slow
        })
        const bail = newBail()

        await expect(pool.discoverOnce(bail)).rejects.toBe(refused)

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

        await expect(pool.discoverOnce(newBail())).rejects.toBe(answered)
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

        const result = await pool.discoverOnce(newBail())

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

        await expect(pool.discoverOnce(newBail())).rejects.toBe(first)
      }
    )
  })
})
