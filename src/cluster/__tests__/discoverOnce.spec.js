const BrokerPool = require('../brokerPool')
const { KafkaJSConnectionError, KafkaJSNonRetriableError } = require('../../errors')
const { newLogger } = require('testHelpers')

const refusal = new Error('the caller stopped waiting')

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

/** @returns {jest.Mock} a broker lookup that connects at once */
const connects = () => jest.fn().mockResolvedValue({ versions: { double: 'ordinary' } })

/**
 * A pool whose table holds one ordinary broker, looked up by `findBroker`.
 * @param {jest.Mock} [findBroker] the lookup double; connects at once when omitted
 * @returns {BrokerPool}
 */
const tablePool = (findBroker = connects()) => {
  const pool = newPool()
  pool.brokers = { 1: {} }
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
})
