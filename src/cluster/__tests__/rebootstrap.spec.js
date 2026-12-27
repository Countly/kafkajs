const Cluster = require('../index')
const { Kafka } = require('../../../index')
const Encoder = require('../../protocol/encoder')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const Generation = require('../../producer/generation')
const RequestQueue = require('../../network/requestQueue')
const { ConnectionSetupPolicy } = require('../../network/connectionSetup')
const { currentDeadline } = require('../../admin/deadline')
const apiKeys = require('../../protocol/requests/apiKeys')
const { ON_WRITE } = require('../../broker/privateOptions')
const { CLUSTER_REBOOTSTRAP } = require('../instrumentationEvents')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSSASLAuthenticationError,
  KafkaJSNonRetriableError,
} = require('../../errors')
const {
  newLogger,
  connectionOpts,
  plainTextBrokers,
  createFakeSocketFactory,
  respondWithFrame,
  readRequestHeader,
} = require('testHelpers')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')

/** A v3/v4-shaped ApiVersions body advertising Metadata up to v13. */
const apiVersionsBody = () =>
  new Encoder()
    .writeInt16(0)
    .writeUVarIntArray([
      new Encoder().writeInt16(apiKeys.Metadata).writeInt16(0).writeInt16(13).writeTaggedFields(),
      new Encoder().writeInt16(apiKeys.ApiVersions).writeInt16(0).writeInt16(4).writeTaggedFields(),
    ])
    .writeInt32(0)
    .writeTaggedFields().buffer

/** A Metadata v13 response body carrying the given top-level error code. */
const metadataBody = (errorCode = 0) =>
  new Encoder()
    .writeInt32(0)
    .writeUVarIntArray([
      new Encoder()
        .writeInt32(0)
        .writeUVarIntString('127.0.0.1')
        .writeInt32(9092)
        .writeUVarIntString(null)
        .writeTaggedFields(),
    ])
    .writeUVarIntString('test-cluster-id')
    .writeInt32(0)
    .writeUVarIntArray([])
    .writeInt16(errorCode)
    .writeTaggedFields().buffer

const createCluster = (options = {}) => {
  const instrumentationEmitter = new InstrumentationEventEmitter()
  const events = []
  instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, (event) => events.push(event.payload))
  const cluster = new Cluster({
    ...connectionOpts(),
    logger: newLogger(),
    instrumentationEmitter,
    metadataRecoveryStrategy: 'rebootstrap',
    metadataRecoveryRebootstrapTriggerMs: 1000,
    ...options,
  })
  return { cluster, events }
}

/**
 * Replaces broker discovery with stubs whose metadata() behaviour the test controls: a connected
 * bootstrap broker, its rotation, and the ordinary brokers a Metadata image publishes.
 *
 * `pool.brokers` is emptied deliberately. The arming refresh publishes the response's broker into
 * it and detaches the bootstrap broker, so a later stubSeed() would otherwise be shadowed:
 * `findConnectedBroker()` finds the cached, still "connected" ordinary broker of the earlier stub.
 * Tests that need a cached broker set `pool.brokers` explicitly after calling this.
 */
const stubSeed = (pool, metadata) => {
  const fake = (connectionPool, nodeId) => ({
    nodeId,
    allowAutoTopicCreation: true,
    isConnected: () => true,
    connect: async () => {},
    disconnect: async () => {},
    /**
     * Forwards retirement to this fake's existing disconnect observer.
     * @param {{drainTimeout?: number}} options close bound supplied by the pool
     * @returns {Promise<*>} the unchanged disconnect result or rejection
     */
    retire(options) {
      return this.disconnect(options)
    },
    metadata,
    connectionPool,
  })
  pool.brokers = {}
  pool.seedBroker = fake({ host: '127.0.0.1', port: 9092, rack: null })
  pool.bootstrap.replace = async () => {
    const previous = pool.bootstrap.broker
    const seed = fake({ host: '127.0.0.1', port: 9092, rack: null })
    pool.bootstrap.broker = seed
    pool.closeObsolete(previous)
    return seed
  }
  pool.createOrdinaryBroker = ({ nodeId, host, port }) => fake({ host, port, rack: null }, nodeId)
  return () => pool.seedBroker
}

const ok = {
  throttleTime: 0,
  clientSideThrottleTime: 0,
  errorCode: 0,
  brokers: [{ nodeId: 0, host: '127.0.0.1', port: 9092, rack: null }],
  clusterId: 'c',
  controllerId: 0,
  topicMetadata: [],
}

/** @returns {object} an ordinary broker double that is not connected; its lookup is stubbed */
const unreachableBroker = () => ({
  isConnected: () => false,
  disconnect: async () => {},
  retire: async () => {},
})

describe('BrokerPool > rebootstrap', () => {
  describe('trigger (a) - continuous failure', () => {
    test('idle for 10 minutes, one metadata failure, then success -> no REBOOTSTRAP emitted', async () => {
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 300000 })
      const pool = cluster.brokerPool
      let calls = 0
      stubSeed(pool, async () => {
        calls += 1
        if (calls === 2) throw Object.assign(new Error('boom'), { retriable: false })
        return ok
      })

      await pool.refreshMetadata([]) // success, clock null
      jest.spyOn(performance, 'now').mockReturnValue(performance.now() + 600000) // idle 10 minutes
      await pool.refreshMetadata([]).catch(() => {}) // one failure: starts the clock, does not fire
      performance.now.mockRestore()
      await pool.refreshMetadata([]) // success: clears the clock

      expect(events).toEqual([])
      expect(pool.metadataUnavailableSince).toBeNull()
    })

    test('failing continuously for triggerMs -> exactly one REBOOTSTRAP', async () => {
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([]) // arm

      const start = performance.now()
      stubSeed(pool, async () => {
        throw Object.assign(new Error('down'), { retriable: false })
      })
      await pool.refreshMetadata([]).catch(() => {})
      jest.spyOn(performance, 'now').mockReturnValue(start + 2000)
      await pool.refreshMetadata([]).catch(() => {})
      performance.now.mockRestore()

      expect(events).toEqual([{ reason: 'timeout' }])
    })

    test('still failing one window later -> a second one, not a storm', async () => {
      // The case that proves the two flags have different lifetimes. Trace, triggerMs 1000:
      //   start        since=null -> since=start, no event
      //   start+2000   2000 >= 1000 -> REBOOTSTRAP, and rebootstrap() clears since
      //   start+2500   since=null -> since=start+2500, no event
      //   start+5000   2500 >= 1000 -> a second REBOOTSTRAP
      // Gating trigger (a) on rebootstrapArmed as well would stop after the first event, because
      // only a metadata *success* re-arms that flag and there is none here.
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([])
      const start = performance.now()
      stubSeed(pool, async () => {
        throw Object.assign(new Error('down'), { retriable: false })
      })

      const nowSpy = jest.spyOn(performance, 'now')
      for (const at of [start, start + 2000, start + 2500, start + 5000]) {
        nowSpy.mockReturnValue(at)
        await pool.refreshMetadata([]).catch(() => {})
      }
      nowSpy.mockRestore()

      expect(events).toEqual([{ reason: 'timeout' }, { reason: 'timeout' }])
    })

    test('a client that never succeeded still rebootstraps once the window elapses', async () => {
      // Trigger (a) has no arming requirement, so a client whose very first metadata attempts
      // all fail is not stuck: the clock starts at its first failure like any other.
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      const start = performance.now()
      stubSeed(pool, async () => {
        throw Object.assign(new Error('down'), { retriable: false })
      })

      const nowSpy = jest.spyOn(performance, 'now')
      for (const at of [start, start + 2000]) {
        nowSpy.mockReturnValue(at)
        await pool.refreshMetadata([]).catch(() => {})
      }
      nowSpy.mockRestore()

      expect(events).toEqual([{ reason: 'timeout' }])
      expect(pool.rebootstrapArmed).toBe(false)
    })

    test('a findConnectedBroker() throw inside the retry callback starts the clock', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([])

      pool.findConnectedBroker = async () => {
        throw Object.assign(new Error('nothing reachable'), { retriable: false })
      }
      await pool.refreshMetadata([]).catch(() => {})

      expect(pool.metadataUnavailableSince).not.toBeNull()
    })

    test('N retrier iterations inside one refreshMetadata() advance the clock once, not N times', async () => {
      const { cluster } = createCluster({
        retry: { retries: 3, initialRetryTime: 1, maxRetryTime: 2 },
      })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([])

      stubSeed(pool, async () => {
        throw Object.assign(new Error('LEADER_NOT_AVAILABLE'), {
          type: 'LEADER_NOT_AVAILABLE',
          retriable: true,
        })
      })
      const before = performance.now()
      await pool.refreshMetadata([]).catch(() => {})

      expect(pool.metadataUnavailableSince).toBeGreaterThanOrEqual(before)
      const stamped = pool.metadataUnavailableSince
      await pool.refreshMetadata([]).catch(() => {})
      expect(pool.metadataUnavailableSince).toEqual(stamped)
    })

    test('metadataMaxAge = 0 (the admin shape) behaves identically', async () => {
      const { cluster, events } = createCluster({
        metadataMaxAge: undefined,
        metadataRecoveryRebootstrapTriggerMs: 1000,
      })
      const pool = cluster.brokerPool
      expect(pool.metadataMaxAge).toEqual(0)
      stubSeed(pool, async () => ok)
      await pool.refreshMetadataIfNecessary([])
      await pool.refreshMetadataIfNecessary([])
      expect(events).toEqual([])
      expect(pool.metadataUnavailableSince).toBeNull()
    })

    test('a persistent SASL authentication failure for more than the trigger window never rebootstraps', async () => {
      // A rejected credential means the broker is fine and reachable - only this client is at
      // fault, which no rebootstrap can fix - so it must neither start nor advance trigger (a)'s
      // clock, however long it persists.
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([]) // arm

      const start = performance.now()
      stubSeed(pool, async () => {
        throw Object.assign(new Error('bad credentials'), {
          name: 'KafkaJSSASLAuthenticationError',
          retriable: false,
        })
      })

      const nowSpy = jest.spyOn(performance, 'now')
      for (const at of [start, start + 2000, start + 5000]) {
        nowSpy.mockReturnValue(at)
        await pool.refreshMetadata([]).catch(() => {})
      }
      nowSpy.mockRestore()

      expect(events).toEqual([])
      expect(pool.metadataUnavailableSince).toBeNull()
    })

    test('a SASL authentication failure wrapped once (the shape connectionPool.js actually blackout-rejects) still never rebootstraps', async () => {
      // Uses the real error class, wrapped once via `.cause` the way a re-thrown error commonly
      // arrives, so this exercises the `.cause` branch of `isAuthenticationFailure` too - the
      // other case only ever checks the top-level `name`.
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([]) // arm

      const start = performance.now()
      stubSeed(pool, async () => {
        const saslError = new KafkaJSSASLAuthenticationError('bad credentials')
        throw new KafkaJSNonRetriableError(saslError, { cause: saslError })
      })

      const nowSpy = jest.spyOn(performance, 'now')
      for (const at of [start, start + 2000]) {
        nowSpy.mockReturnValue(at)
        await pool.refreshMetadata([]).catch(() => {})
      }
      nowSpy.mockRestore()

      expect(events).toEqual([])
      expect(pool.metadataUnavailableSince).toBeNull()
    })
  })

  describe('trigger (b) - REBOOTSTRAP_REQUIRED', () => {
    test('a Metadata response carrying top-level error 129 produces exactly one REBOOTSTRAP { reason: "required" }, and the next attempt succeeds', async () => {
      // Driven over the fake socket so the 129 travels through the real v13 codec and the real
      // retrier, rather than being injected as a JavaScript error. `brokers` is mandatory here:
      // this is the one case that does NOT stub the bootstrap broker, so its build goes through
      // the real connectionPoolBuilder, whose validateBrokers() rejects an undefined broker list
      // before a single frame is written. connectionOpts() supplies no `brokers`.
      const { factory, state } = createFakeSocketFactory()
      const { cluster, events } = createCluster({
        brokers: [plainTextBrokers()[0]],
        socketFactory: factory,
        retry: { retries: 0 },
        // This is the only case in the file that connects a real Connection (over the fake
        // socket): without this, Connection's requestTimeout-enforcement interval
        // (network/requestQueue/index.js) is left running after the test, so the process never
        // exits. Every other case in this file stubs the seed and never opens a real connection.
        enforceRequestTimeout: false,
      })

      // `state.writes` is shared across every socket the factory builds, so the cursor is
      // monotonic; `respondWithFrame` answers through `state.socket`, which is always the newest
      // one - the rebootstrap builds a fresh seed, and the old socket's pending requests are
      // rejected by the teardown rather than answered here. `metadataResponses === 2` at the end
      // is what proves both requests were actually answered on the socket that sent them.
      let pumped = 0
      let metadataResponses = 0
      const pump = () => {
        while (state.writes.length > pumped) {
          const header = readRequestHeader(state.writes[pumped])
          pumped += 1
          if (header.apiKey === apiKeys.ApiVersions) {
            respondWithFrame(state, header.correlationId, 0, apiVersionsBody())
          } else {
            metadataResponses += 1
            respondWithFrame(
              state,
              header.correlationId,
              1,
              metadataBody(metadataResponses === 1 ? 129 : 0)
            )
          }
        }
      }
      const interval = setInterval(pump, 1)

      try {
        await cluster.connect()
        // The call ends retriably once the rebootstrap its own 129 started has succeeded.
        await expect(cluster.refreshMetadata()).rejects.toMatchObject({
          name: 'KafkaJSConnectionError',
          retriable: true,
          message: 'Metadata refresh was overtaken by a rebootstrap',
        })
        // The assertion the spec names by outcome: the caller's next attempt succeeds.
        await expect(cluster.refreshMetadata()).resolves.toBeUndefined()
      } finally {
        clearInterval(interval)
      }

      expect(events).toEqual([{ reason: 'required' }])
      expect(metadataResponses).toEqual(2)
    })

    test('a broker that keeps answering 129 costs one rebootstrap per call, by design', async () => {
      // Trigger (b) is deliberately not rate-limited, so the amplification is measured rather
      // than assumed: N metadata calls answered with REBOOTSTRAP_REQUIRED produce exactly N
      // teardowns and N events - throttled only by the caller's own retry/backoff.
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => {
        throw Object.assign(new Error('rebootstrap'), {
          type: 'REBOOTSTRAP_REQUIRED',
          code: 129,
          name: 'KafkaJSProtocolError',
          retriable: false,
        })
      })

      const calls = 3
      for (let i = 0; i < calls; i++) {
        await pool.refreshMetadata([]).catch(() => {})
      }

      expect(events).toEqual(new Array(calls).fill({ reason: 'required' }))
    })

    test('metadataRecoveryStrategy: "none" leaves 129 as the protocol error it already is', async () => {
      const { cluster, events } = createCluster({ metadataRecoveryStrategy: 'none' })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => {
        throw Object.assign(new Error('rebootstrap'), {
          type: 'REBOOTSTRAP_REQUIRED',
          code: 129,
          name: 'KafkaJSProtocolError',
          retriable: false,
        })
      })

      await expect(pool.refreshMetadata([])).rejects.toMatchObject({ type: 'REBOOTSTRAP_REQUIRED' })
      expect(events).toEqual([])
    })

    test('metadataRecoveryStrategy: "none" disables trigger (a) - the window elapses with no event and no clock', async () => {
      const { cluster, events } = createCluster({
        metadataRecoveryStrategy: 'none',
        metadataRecoveryRebootstrapTriggerMs: 1000,
      })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([])

      const start = performance.now()
      stubSeed(pool, async () => {
        throw Object.assign(new Error('down'), { retriable: false })
      })
      const nowSpy = jest.spyOn(performance, 'now')
      for (const at of [start, start + 2000, start + 5000]) {
        nowSpy.mockReturnValue(at)
        await pool.refreshMetadata([]).catch(() => {})
      }
      nowSpy.mockRestore()

      expect(events).toEqual([])
      expect(pool.metadataUnavailableSince).toBeNull()
    })

    test('metadataRecoveryStrategy: "none" disables trigger (c) - the known brokers stay the only route', async () => {
      const { cluster, events } = createCluster({
        metadataRecoveryStrategy: 'none',
        retry: { retries: 0 },
      })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      const replace = jest.spyOn(pool.bootstrap, 'replace')
      pool.bootstrap.take()
      pool.rebootstrapArmed = true
      pool.brokers = { 1: unreachableBroker() }
      pool.findBroker = async () => {
        throw new KafkaJSConnectionError('Connection refused')
      }

      await expect(pool.findConnectedBroker()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ message: 'Connection refused' }),
      })

      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
      expect(pool.seedBroker).toBeUndefined()
    })
  })

  describe('trigger (c) - all brokers unavailable', () => {
    test('fires and emits when every cached broker fails to connect, and returns the post-rebootstrap seed', async () => {
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      const seedOf = stubSeed(pool, async () => ok)
      pool.bootstrap.take()
      pool.rebootstrapArmed = true
      pool.brokers = { 1: unreachableBroker() }
      pool.findBroker = async () => {
        throw new KafkaJSConnectionError('Connection refused')
      }

      const broker = await pool.findConnectedBroker()

      expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
      expect(broker).toBe(seedOf())
      expect(pool.brokers).toEqual({})
    })

    test("does not fire when every cached broker's failure is a SASL authentication failure", async () => {
      // Every cached broker is blacked out (or otherwise rejecting credentials) - the cluster is
      // reachable, only this client's credentials are bad, which no rebootstrap can fix.
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      pool.bootstrap.take()
      pool.rebootstrapArmed = true
      pool.brokers = {
        1: {
          isConnected: () => false,
          connect: async () => {
            throw Object.assign(new Error('blacked out'), {
              name: 'KafkaJSSASLAuthenticationError',
              retriable: false,
            })
          },
          disconnect: async () => {},
          /**
           * Forwards retirement to this fake's existing disconnect observer.
           * @param {{drainTimeout?: number}} options close bound supplied by the pool
           * @returns {Promise<*>} the unchanged disconnect result or rejection
           */
          retire(options) {
            return this.disconnect(options)
          },
        },
      }
      pool.findBroker = async () => {
        throw Object.assign(new Error('blacked out'), {
          name: 'KafkaJSSASLAuthenticationError',
          retriable: false,
        })
      }

      await expect(pool.findConnectedBroker()).rejects.toMatchObject({
        name: 'KafkaJSSASLAuthenticationError',
      })

      expect(events).toEqual([])
      expect(pool.brokers[1]).toBeDefined()
    })

    test('an empty this.brokers (straight after a rebootstrap) does not re-fire trigger (c)', async () => {
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      pool.rebootstrapArmed = true
      pool.brokers = {}

      await pool.findConnectedBroker()
      expect(events).toEqual([])
    })

    test('a refreshMetadata that retries N times while the cluster is down emits exactly one REBOOTSTRAP', async () => {
      const { cluster, events } = createCluster({
        retry: { retries: 4, initialRetryTime: 1, maxRetryTime: 2 },
      })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([]) // arm

      // stubSeed() empties pool.brokers (see its JSDoc), so the cached broker this case needs is
      // set AFTER it - inverting the order would leave nodeIds empty and the trigger would
      // short-circuit on its non-empty precondition.
      stubSeed(pool, async () => {
        throw Object.assign(new Error('LEADER_NOT_AVAILABLE'), {
          type: 'LEADER_NOT_AVAILABLE',
          retriable: true,
        })
      })
      // A table and an attached bootstrap broker never coexist: the image detached it.
      pool.bootstrap.take()
      pool.brokers = { 1: unreachableBroker() }
      pool.findBroker = async () => {
        throw new KafkaJSConnectionError('Connection refused')
      }

      await pool.refreshMetadata([]).catch(() => {})
      // Iteration 1 fires it; rebootstrap() then empties this.brokers, so iterations 2-5 use the
      // new bootstrap broker and never run a pass over the table.
      expect(events.filter((e) => e.reason === 'all-brokers-unavailable')).toHaveLength(1)
    })

    const refused = () => new KafkaJSConnectionError('Connection refused')

    /**
     * A pool whose table holds two brokers that fail every connection, with its bootstrap slot
     * empty, as Metadata leaves it.
     * @param {(nodeId: string) => Error} [failure] what the lookup of each broker throws
     * @param {object} [options] `createCluster` options
     * @returns {{ pool: object, events: object[], replace: jest.SpyInstance }}
     */
    const everyCachedBrokerFailing = (failure = refused, options) => {
      const { cluster, events } = createCluster({ retry: { retries: 0 }, ...options })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      pool.bootstrap.take()
      const replace = jest.spyOn(pool.bootstrap, 'replace')
      pool.brokers = { 1: unreachableBroker(), 2: unreachableBroker() }
      pool.findBroker = jest.fn(async ({ nodeId }) => {
        throw failure(nodeId)
      })
      return { pool, events, replace }
    }

    /**
     * An armed pool whose single table broker is still being dialled by a discovery pass; the
     * test decides when that dial fails.
     * @param {object} [options] `discoverOnce` options
     * @returns {{ pool: object, events: object[], bail: jest.Mock, finding: Promise<*>, fail: Function }}
     */
    const passInFlight = (options) => {
      const { cluster, events } = createCluster({ retry: { retries: 0 } })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      pool.bootstrap.take()
      pool.rebootstrapArmed = true
      pool.brokers = { 1: unreachableBroker() }
      let fail
      pool.findBroker = jest.fn(() => new Promise((resolve, reject) => (fail = reject)))
      const bail = jest.fn((error) => ({ bailed: error }))
      const finding = pool.discoverOnce(bail, { disconnects: pool.disconnects, ...options })
      return { pool, events, bail, finding, fail: () => fail(refused()) }
    }

    /**
     * Makes every bootstrap broker the rebootstrap builds record its dials, and runs `during`
     * while the rebootstrap builds it.
     * @param {object} pool
     * @param {() => void} [during]
     * @returns {jest.Mock[]} the `connect` of each bootstrap broker built
     */
    const recordSeedDials = (pool, during = () => {}) => {
      const dials = []
      const replace = pool.bootstrap.replace
      pool.bootstrap.replace = async (...args) => {
        const seed = await replace(...args)
        seed.connect = jest.fn(async () => {})
        dials.push(seed.connect)
        during()
        return seed
      }
      return dials
    }

    test('connect() over a table whose every broker refuses rebootstraps and connects the new bootstrap broker in one attempt', async () => {
      const { pool, events, replace } = everyCachedBrokerFailing()
      pool.rebootstrapArmed = true

      await expect(pool.connect()).resolves.toBeUndefined()

      expect(pool.findBroker).toHaveBeenCalledTimes(2)
      expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
      expect(pool.brokers).toEqual({})
      expect(replace).toHaveBeenCalledTimes(1)
      const installed = await replace.mock.results[0].value
      expect(pool.seedBroker).toBe(installed)
      expect(pool.connectedBroker()).toBe(installed)
    })

    test('connect() over a table whose every broker refuses keeps the table when no success armed the trigger', async () => {
      const { pool, events } = everyCachedBrokerFailing()

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ message: 'Connection refused' }),
      })

      expect(events).toEqual([])
      expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
      expect(pool.seedBroker).toBeUndefined()
    })

    test('connect() over a table whose every broker refuses never rebootstraps under metadataRecoveryStrategy "none"', async () => {
      const { pool, events } = everyCachedBrokerFailing(refused, {
        metadataRecoveryStrategy: 'none',
      })
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ message: 'Connection refused' }),
      })

      expect(events).toEqual([])
      expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
    })

    test('connect() whose every broker rejects the credentials fails with that error and never rebootstraps', async () => {
      const rejected = new KafkaJSSASLAuthenticationError('SASL authentication failed')
      const { pool, events, replace } = everyCachedBrokerFailing(() => rejected)
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toBe(rejected)

      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
      expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
    })

    test('connect() over one refusing broker and one rejecting the credentials never rebootstraps', async () => {
      const rejected = new KafkaJSSASLAuthenticationError('SASL authentication failed')
      const { pool, events, replace } = everyCachedBrokerFailing((nodeId) =>
        nodeId === '1' ? refused() : rejected
      )
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toBe(rejected)

      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
    })

    test('connect() whose every broker fails otherwise than by connecting never rebootstraps', async () => {
      const failure = Object.assign(new Error('broker answered with an error'), { retriable: true })
      const { pool, events, replace } = everyCachedBrokerFailing(() => failure)
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: failure,
      })

      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
      expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
    })

    test('connect() over one refusing broker and one failing otherwise never rebootstraps and reports the refusal', async () => {
      const answered = Object.assign(new Error('broker answered with an error'), {
        retriable: true,
      })
      const { pool, events, replace } = everyCachedBrokerFailing((nodeId) =>
        nodeId === '1' ? refused() : answered
      )
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ message: 'Connection refused' }),
      })

      expect(pool.findBroker).toHaveBeenCalledTimes(2)
      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
      expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
    })

    test('connect() whose every broker fails the TLS handshake never rebootstraps', async () => {
      const { pool, events, replace } = everyCachedBrokerFailing(
        () =>
          new KafkaJSConnectionError('Connection error: certificate has expired', {
            code: 'CERT_HAS_EXPIRED',
          })
      )
      pool.rebootstrapArmed = true

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ code: 'CERT_HAS_EXPIRED' }),
      })

      expect(pool.findBroker).toHaveBeenCalledTimes(2)
      expect(events).toEqual([])
      expect(replace).not.toHaveBeenCalled()
    })

    test('a pass that outlived another rebootstrap does not rebootstrap again and goes on to the new bootstrap broker', async () => {
      const { pool, events, bail, finding, fail } = passInFlight()
      await pool.rebootstrap('required')
      // An answer of the rebuilt cluster arms the trigger again; its bootstrap broker is idle.
      pool.rebootstrapArmed = true
      const installed = pool.seedBroker
      installed.isConnected = () => false

      fail()

      await expect(finding).resolves.toBe(installed)
      expect(events).toEqual([{ reason: 'required' }])
      expect(bail).not.toHaveBeenCalled()
    })

    test('a pass during which a Metadata image was published does not rebootstrap', async () => {
      const { pool, events, finding, fail } = passInFlight()
      pool.metadataPublications++

      fail()

      await expect(finding).rejects.toMatchObject({ message: 'Connection refused' })
      expect(events).toEqual([])
      expect(Object.keys(pool.brokers)).toEqual(['1'])
    })

    test('a pass during which another caller connected a broker does not rebootstrap and returns that broker', async () => {
      const { pool, events, finding, fail } = passInFlight()
      pool.brokers = { ...pool.brokers, 2: { ...unreachableBroker(), isConnected: () => true } }
      const connected = pool.brokers[2]

      fail()

      await expect(finding).resolves.toBe(connected)
      expect(events).toEqual([])
      expect(pool.brokers[2]).toBe(connected)
    })

    test('a pass whose table emptied while another caller connected the bootstrap broker returns that broker', async () => {
      const { pool, events, finding, fail } = passInFlight()
      const seed = { connect: jest.fn(), versions: {}, isConnected: () => true }
      pool.brokers = {}
      pool.seedBroker = seed

      fail()

      await expect(finding).resolves.toBe(seed)
      expect(events).toEqual([])
      expect(seed.connect).not.toHaveBeenCalled()
    })

    test('a failed rebootstrap that is retriable ends the pass with its own error', async () => {
      const superseded = new KafkaJSConnectionError('Recovery routing was superseded')
      const { pool, events, bail, finding, fail } = passInFlight()
      pool.bootstrap.replace = async () => {
        throw superseded
      }

      fail()

      await expect(finding).rejects.toBe(superseded)
      expect(bail).not.toHaveBeenCalled()
      expect(events).toEqual([])
      expect(Object.keys(pool.brokers)).toEqual(['1'])
    })

    test('a rebootstrap that was superseded after it emptied the table goes on to a new bootstrap broker in the same attempt', async () => {
      const { pool, events, bail, finding, fail } = passInFlight()
      const seed = { connect: jest.fn(async () => {}), versions: { double: 'seed' } }
      let builds = 0
      pool.bootstrap.replace = jest.fn(async () => {
        builds += 1
        if (builds === 1) {
          pool.brokers = {}
          throw new KafkaJSConnectionError('Recovery routing was superseded')
        }
        pool.bootstrap.broker = seed
        return seed
      })

      fail()

      await expect(finding).resolves.toBe(seed)
      expect(bail).not.toHaveBeenCalled()
      expect(seed.connect).toHaveBeenCalledTimes(1)
      expect(pool.versions).toBe(seed.versions)
      expect(events).toEqual([])
    })

    test('a caller that refuses during the rebootstrap gets its refusal and dials nothing more', async () => {
      const refusal = new Error('the caller stopped waiting')
      let refusing = false
      const guard = () => (refusing ? refusal : null)
      const { pool, events, bail, finding, fail } = passInFlight({ guard })
      const dials = recordSeedDials(pool, () => (refusing = true))

      fail()

      await expect(finding).resolves.toEqual({ bailed: refusal })
      expect(bail).toHaveBeenCalledTimes(1)
      expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
      expect(dials).toHaveLength(1)
      expect(dials[0]).not.toHaveBeenCalled()
    })

    test('a lifecycle that closes as the rebootstrap commits ends the pass with its close error and dials nothing more', async () => {
      const fence = new Generation()
      const closed = new Error('producer disconnected')
      const { pool, events, finding, fail } = passInFlight({ fence })
      const dials = recordSeedDials(pool)
      pool.instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, () => fence.close(closed))

      fail()

      await expect(finding).rejects.toBe(closed)
      expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
      expect(dials).toHaveLength(1)
      expect(dials[0]).not.toHaveBeenCalled()
    })

    test('a rebootstrap that cannot read the seed list ends the pass with that error as it is', async () => {
      const unreadable = new KafkaJSNonRetriableError('the brokers function failed')
      const { pool, events, bail, finding, fail } = passInFlight()
      pool.bootstrap.replace = async () => {
        throw unreadable
      }

      fail()

      await expect(finding).resolves.toEqual({ bailed: unreadable })
      expect(bail).toHaveBeenCalledWith(unreadable)
      expect(events).toEqual([])
      expect(Object.keys(pool.brokers)).toEqual(['1'])
    })

    test('a Metadata image published as the rebootstrap commits leaves the failure for the next attempt', async () => {
      const { pool, events, finding, fail } = passInFlight()
      const dials = recordSeedDials(pool)
      pool.instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, () =>
        pool.publishOrdinary([{ nodeId: 5, host: 'moved', port: 9092, rack: null }])
      )

      fail()

      await expect(finding).rejects.toMatchObject({ message: 'Connection refused' })
      expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
      expect(Object.keys(pool.brokers)).toEqual(['5'])
      expect(dials.flatMap((dial) => dial.mock.calls)).toEqual([])
    })
  })

  describe('teardown and state', () => {
    test('concurrent refreshMetadata + metadata() produce exactly one rebootstrap', async () => {
      // The reachable concurrency, and the reason rebootstrap needs its own shared promise:
      // Cluster has two separate shared-promise guards (cluster/index.js:114-120) and
      // Cluster#metadata() bypasses both by calling brokerPool.refreshMetadataIfNecessary(topics)
      // directly at :194 - so two flows really can be inside BrokerPool#refreshMetadata at once.
      const { cluster, events } = createCluster({ metadataRecoveryRebootstrapTriggerMs: 1000 })
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await pool.refreshMetadata([]) // arm

      const start = performance.now()
      stubSeed(pool, async () => {
        await new Promise((resolve) => setTimeout(resolve, 5))
        throw Object.assign(new Error('down'), { retriable: false })
      })
      pool.metadataUnavailableSince = start - 5000

      const seeds = jest.spyOn(pool.bootstrap, 'replace')

      await Promise.all([
        cluster.refreshMetadata().catch(() => {}),
        cluster.metadata({ topics: ['t'] }).catch(() => {}),
      ])

      expect(events).toEqual([{ reason: 'timeout' }])
      expect(seeds).toHaveBeenCalledTimes(1)
    })

    test('a concurrent rebootstrap mid-refresh publishes none of the answer it overtook', async () => {
      // A concurrent caller (trigger (c) inside a different findConnectedBroker() call, say)
      // rebootstraps while this refresh awaits its answer. The answer arrives afterwards and must
      // install no broker, no cache entry and no metadata.
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      const twoBrokerResponse = {
        ...ok,
        brokers: [
          { nodeId: 0, host: '127.0.0.1', port: 9092, rack: null },
          { nodeId: 1, host: '127.0.0.1', port: 9099, rack: null },
        ],
      }
      stubSeed(pool, async () => {
        await pool.rebootstrap('required')
        return twoBrokerResponse
      })

      await expect(pool.refreshMetadata([])).rejects.toMatchObject({
        name: 'KafkaJSConnectionError',
        message: 'Metadata refresh was overtaken by a rebootstrap',
        retriable: true,
      })
      expect(pool.brokers).toEqual({})
      expect(pool.metadata).toBeNull()
      expect(pool.seedBroker).toBeDefined()
    })

    test('the seed broker is never unset while a rebootstrap is in flight', async () => {
      // Every await inside rebootstrap() samples what a concurrent reader would find. The
      // replacement must be installed before anything is torn down: connect()'s retry callback
      // and hasConnectedBrokers() read this.seedBroker with no lock.
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      const samples = []
      const previousSeed = {
        nodeId: 0,
        isConnected: () => true,
        connect: async () => {},
        disconnect: async () => samples.push(pool.seedBroker),
        /**
         * Forwards retirement to this fake's existing disconnect observer.
         * @param {{drainTimeout?: number}} options close bound supplied by the pool
         * @returns {Promise<*>} the unchanged disconnect result or rejection
         */
        retire(options) {
          return this.disconnect(options)
        },
        metadata: async () => ok,
        connectionPool: { host: '127.0.0.1', port: 9092, rack: null },
      }

      pool.seedBroker = previousSeed
      pool.brokers = {
        1: {
          isConnected: () => true,
          connect: async () => {},
          disconnect: async () => samples.push(pool.seedBroker),
          /**
           * Forwards retirement to this fake's existing disconnect observer.
           * @param {{drainTimeout?: number}} options close bound supplied by the pool
           * @returns {Promise<*>} the unchanged disconnect result or rejection
           */
          retire(options) {
            return this.disconnect(options)
          },
        },
      }
      pool.buildConnectionPool = async (destination) => {
        samples.push(pool.seedBroker)
        await new Promise(setImmediate)
        return { ...destination }
      }
      pool.createBroker = ({ connectionPool }) => ({ ...previousSeed, connectionPool })

      await pool.rebootstrap('timeout')

      const replacement = pool.seedBroker
      expect(replacement).not.toBe(previousSeed)
      // Built while the old seed was still installed, then both disconnects saw the replacement.
      expect(samples).toEqual([previousSeed, replacement, replacement])
    })

    test('connect() treats a missing seed as retriable rather than dereferencing it', async () => {
      // The bootstrap slot can empty while a bootstrap broker dials, and the retry callback
      // re-reads it on every scheduled attempt. A TypeError there is classified as unrecoverable
      // and would crash a consumer instead of retrying.
      const { cluster } = createCluster({
        retry: { retries: 1, initialRetryTime: 1, maxRetryTime: 2 },
      })
      const pool = cluster.brokerPool
      pool.seedBroker = {
        isConnected: () => false,
        connect: async () => {
          pool.bootstrap.take()
          throw new KafkaJSConnectionError('refused')
        },
      }
      const replace = jest.fn(async () => {
        throw new KafkaJSConnectionError('Bootstrap broker build was superseded')
      })
      pool.bootstrap.replace = replace

      await expect(pool.connect()).rejects.toMatchObject({
        name: 'KafkaJSNumberOfRetriesExceeded',
        cause: expect.objectContaining({ name: 'KafkaJSConnectionError' }),
      })
      expect(replace).toHaveBeenCalledWith(null, {})
    })

    test('connect() picks up the seed a rebootstrap installs between two attempts', async () => {
      const { cluster } = createCluster({
        retry: { retries: 10, initialRetryTime: 5, maxRetryTime: 20 },
      })
      const pool = cluster.brokerPool
      const replacement = {
        connect: jest.fn(async () => {}),
        versions: { 3: { minVersion: 0, maxVersion: 13 } },
        isConnected: () => false,
      }
      pool.seedBroker = {
        isConnected: () => false,
        connect: async () => {
          pool.seedBroker = replacement
          throw new KafkaJSConnectionError('refused')
        },
      }
      const replace = jest.spyOn(pool.bootstrap, 'replace')

      await expect(pool.connect()).resolves.toBeUndefined()
      expect(replacement.connect).toHaveBeenCalled()
      expect(pool.versions).toEqual(replacement.versions)
      expect(replace).not.toHaveBeenCalled()
    })

    test('a REBOOTSTRAP listener that throws cannot fail the rebootstrap', async () => {
      // Listeners run synchronously and the clients' public on() wrapper only guards a rejected
      // promise, so an unguarded emit would reject the shared rebootstrap promise - and with it
      // the metadata refresh that triggered it, replacing the caller's original error.
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      const seedOf = stubSeed(pool, async () => ok)
      const previousSeed = seedOf()

      cluster.instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, () => {
        throw new Error('boom from a listener')
      })

      await expect(pool.rebootstrap('timeout')).resolves.toBeUndefined()
      expect(seedOf()).not.toBe(previousSeed)
      expect(events).toEqual([{ reason: 'timeout' }])
    })

    test('a REBOOTSTRAP listener that throws null does not fail the rebootstrap', async () => {
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      const required = Object.assign(new Error('rebootstrap'), {
        type: 'REBOOTSTRAP_REQUIRED',
        code: 129,
        name: 'KafkaJSProtocolError',
        retriable: false,
      })
      const seedOf = stubSeed(pool, async () => {
        throw required
      })
      const previousSeed = seedOf()
      cluster.instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, () => {
        throw null // eslint-disable-line no-throw-literal
      })
      const errors = jest.spyOn(pool.logger, 'error')

      await expect(pool.refreshMetadata([])).rejects.toMatchObject({
        name: 'KafkaJSConnectionError',
        retriable: true,
        message: 'Metadata refresh was overtaken by a rebootstrap',
      })

      expect(seedOf()).not.toBe(previousSeed)
      expect(events).toEqual([{ reason: 'required' }])
      expect(errors).toHaveBeenCalledTimes(1)
      expect(errors).toHaveBeenCalledWith('Instrumentation event listener threw, ignoring it', {
        eventName: CLUSTER_REBOOTSTRAP,
        error: 'undefined',
      })
    })

    test('a REBOOTSTRAP listener can start independent work after rebootstrap settles', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      const queue = new RequestQueue({
        maxInFlightRequests: 1,
        requestTimeout: 1000,
        enforceRequestTimeout: false,
        clientId: 'rebootstrap-listener',
        broker: 'localhost:9092',
        logger: newLogger(),
      })
      let resume
      const gate = new Promise((resolve) => {
        resume = resolve
      })
      let discovery, listenerScope, request
      const sent = []
      const buildSeed = pool.bootstrap.replace
      pool.bootstrap.replace = async (...args) => {
        discovery = currentDeadline()
        return buildSeed(...args)
      }
      const emit = pool.emit
      pool.emit = (...args) => {
        emit.call(pool, ...args)
        expect(currentDeadline()).toBe(discovery)
        discovery.check()
      }
      const unsubscribe = cluster.instrumentationEmitter.addListener(CLUSTER_REBOOTSTRAP, () => {
        listenerScope = currentDeadline()
        request = gate.then(
          () =>
            new Promise((resolve, reject) => {
              queue.push({
                entry: { correlationId: 1, resolve, reject },
                expectResponse: false,
                sendRequest: () => sent.push(1),
              })
            })
        )
      })

      try {
        await pool.rebootstrap('timeout')
        expect(discovery.guard()).toMatchObject({ message: 'Metadata discovery completed' })
        expect(request).toBeDefined()
        resume()
        await expect(request).resolves.toMatchObject({ size: 0, payload: null })
        expect(listenerScope).toBeUndefined()
        expect(sent).toEqual([1])
        expect(queue.isIdle()).toBe(true)
      } finally {
        resume()
        await request?.catch(() => {})
        unsubscribe()
        queue.destroy()
        await cluster.disconnect()
      }
    })

    test('retains old brokers when the replacement seed cannot be built', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      const disconnect = jest.fn(async () => {})
      pool.brokers = { 1: { nodeId: 1, isConnected: () => true, disconnect, retire: disconnect } }
      pool.bootstrap.replace = async () => {
        throw new Error('bad broker list')
      }

      await expect(pool.rebootstrap('timeout')).rejects.toThrow('bad broker list')

      expect(disconnect).not.toHaveBeenCalled()
      expect(pool.brokers[1].disconnect).toBe(disconnect)
    })

    test('two direct rebootstrap() calls join one in-flight teardown', async () => {
      const { cluster, events } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      await Promise.all([pool.rebootstrap('timeout'), pool.rebootstrap('timeout')])
      expect(events).toHaveLength(1)
    })

    test('the SASL blackout survives a rebootstrap', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      const states = pool.ensureSetupStates(ConnectionSetupPolicy.resolve({}))
      states.recordAuthenticationFailure('127.0.0.1:9092', 'auth', 60000)

      await pool.rebootstrap('timeout')

      expect(pool.setupStates).toBe(states)
      expect(states.blackout('127.0.0.1:9092')).toMatchObject({ errorMessage: 'auth' })
      states.clear()
    })

    test('the versions table survives a rebootstrap, the metadata cache does not', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)
      pool.versions = { 3: { minVersion: 0, maxVersion: 13 } }
      cluster.metadataCache.update({
        ...ok,
        topicMetadata: [
          {
            topicErrorCode: 0,
            topic: 't',
            topicId: '01020304-0506-0708-090a-0b0c0d0e0f10',
            isInternal: false,
            topicAuthorizedOperations: 0,
            partitionMetadata: [
              {
                partitionErrorCode: 0,
                partitionId: 0,
                leader: 0,
                leaderEpoch: 7,
                replicas: [],
                isr: [],
                offlineReplicas: [],
              },
            ],
          },
        ],
      })

      await pool.rebootstrap('timeout')

      expect(pool.versions).toEqual({ 3: { minVersion: 0, maxVersion: 13 } })
      expect(pool.brokers).toEqual({})
      expect(pool.metadata).toBeNull()
      expect(cluster.metadataCache.topicId('t')).toBeUndefined()
      expect(cluster.metadataCache.leaderEpoch('t', 0)).toEqual(-1)
    })

    test('a findBroker concurrent with a rebootstrap never receives a broker that is mid-disconnect', async () => {
      const { cluster } = createCluster()
      const pool = cluster.brokerPool
      stubSeed(pool, async () => ok)

      let disconnectStarted = false
      pool.brokers = {
        1: {
          isConnected: () => true,
          connect: async () => {},
          disconnect: async () => {
            disconnectStarted = true
            await new Promise((resolve) => setTimeout(resolve, 5))
          },
          /**
           * Forwards retirement to this fake's existing disconnect observer.
           * @param {{drainTimeout?: number}} options close bound supplied by the pool
           * @returns {Promise<*>} the unchanged disconnect result or rejection
           */
          retire(options) {
            return this.disconnect(options)
          },
        },
      }

      const rebootstrap = pool.rebootstrap('timeout')
      await new Promise(setImmediate)
      expect(disconnectStarted).toBe(true)
      await expect(pool.findBroker({ nodeId: 1 })).rejects.toMatchObject({
        name: 'KafkaJSBrokerNotFound',
      })
      await rebootstrap
    })

    test('a rebootstrap mid-refreshMetadata does not leave the loop calling the disconnected broker, and does not create a duplicate seed Broker', async () => {
      const { cluster } = createCluster({
        retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 2 },
      })
      const pool = cluster.brokerPool
      const seedOf = stubSeed(pool, async () => ok)
      const seedBuilds = jest.spyOn(pool.bootstrap, 'replace')
      const brokersCreated = jest.spyOn(pool, 'createBroker')

      const brokersUsed = []
      let attempt = 0
      const originalFind = pool.findConnectedBroker.bind(pool)
      pool.findConnectedBroker = async () => {
        const broker = await originalFind()
        brokersUsed.push(broker)
        return broker
      }
      pool.seedBroker.metadata = async (topics, options) => {
        options?.[ON_WRITE]?.()
        attempt += 1
        if (attempt === 1) {
          await pool.rebootstrap('timeout')
          throw Object.assign(new Error('LEADER_NOT_AVAILABLE'), {
            type: 'LEADER_NOT_AVAILABLE',
            retriable: true,
          })
        }
        return ok
      }

      // The failure arrived after the rebootstrap, so the call rejects without another attempt.
      await expect(pool.refreshMetadata([])).rejects.toMatchObject({
        name: 'KafkaJSConnectionError',
        message: 'Metadata refresh was overtaken by a rebootstrap',
      })

      expect(attempt).toBe(1)
      expect(brokersUsed).toHaveLength(1)
      expect(brokersUsed[0]).not.toBe(seedOf())
      expect(pool.brokers).toEqual({})
      // The rebootstrap built the only new seed, and nothing built another broker.
      expect(seedBuilds).toHaveBeenCalledTimes(1)
      expect(brokersCreated).not.toHaveBeenCalled()
    })
  })
})

describe('Admin > metadata for every topic without a connected broker', () => {
  const seed = { id: 9, host: '127.0.0.1', port: 9099 }
  const known = [1, 2, 3].map((id) => ({ id, host: '127.0.0.1', port: 9090 + id }))
  let scripted, admin, events, before

  // The client has learned three brokers and lost every connection; `requests` counts from here.
  beforeEach(async () => {
    scripted = new ScriptedCluster({ nodes: [seed, ...known] })
    scripted.answer('Metadata', () => ({
      brokers: known.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
      topics: [],
    }))
    const retry = { retries: 0 }
    const brokers = [`${seed.host}:${seed.port}`]
    admin = new Kafka(scripted.kafkaOptions({ brokers, retry })).admin()
    events = []
    admin.on(admin.events.REBOOTSTRAP, ({ payload }) => events.push(payload))
    await admin.connect()
    await admin.fetchTopicMetadata({ topics: ['learns-the-brokers'] }).catch(() => {})
    for (const socket of scripted.sockets()) socket.destroy()
    before = scripted.requests().length
  })

  afterEach(async () => {
    await admin.disconnect()
    scripted.assertClean()
  })

  const metadataNodes = () =>
    scripted
      .requests()
      .slice(before)
      .filter(({ api }) => api === 'Metadata')
      .map(({ node }) => node)

  test('many calls at once share one rebootstrap when every known broker is gone', async () => {
    for (const { id } of known) scripted.down(id)
    const dials = scripted.socketsOpenedTo(seed)

    await Promise.all(Array.from({ length: 50 }, () => admin.listTopics()))

    expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
    expect(scripted.socketsOpenedTo(seed) - dials).toBe(1)
  })

  test('a client that asks only for a group finds the new brokers when every known broker is gone', async () => {
    for (const { id } of known) scripted.down(id)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: seed.id,
        host: seed.host,
        port: seed.port,
        errorCode: 0,
        errorMessage: null,
      })),
    }))
    scripted.answer('OffsetFetch', ({ groupId }) => ({ groupId, topics: [] }))

    await expect(admin.fetchOffsets({ groupId: 'group' })).resolves.toEqual([])

    expect(events).toEqual([{ reason: 'all-brokers-unavailable' }])
  })

  test('a known broker that can still be reached answers the one request, with no rebootstrap', async () => {
    scripted.down(1).down(2)

    await expect(admin.listTopics()).resolves.toEqual([])

    expect(events).toEqual([])
    expect(metadataNodes()).toEqual([3])
  })
})

describe('Cluster > a failing best-effort metadata refresh never replaces the original error', () => {
  // Four call sites refresh metadata as a side channel inside a `catch` block, purely to fix
  // staleness before the caller's *own* error is rethrown (or before a surrounding retrier tries
  // again): Cluster#findBroker, Cluster#findGroupCoordinator, and two in the producer's send
  // retry (sendMessages.spec.js covers those two, broker-free, with a stubbed cluster). These two
  // cases cover the cluster-level pair without a broker: a failing refresh must never replace the
  // original error the caller was already handling.
  test('Cluster#findBroker: a failing refresh does not replace the original KafkaJSBrokerNotFound', async () => {
    const { cluster } = createCluster()
    const pool = cluster.brokerPool
    pool.findBroker = jest.fn(() => {
      throw new KafkaJSBrokerNotFound('not found')
    })
    cluster.refreshMetadata = jest.fn(() => Promise.reject(new Error('refresh boom')))

    await expect(cluster.findBroker({ nodeId: '1' })).rejects.toMatchObject({
      name: 'KafkaJSBrokerNotFound',
    })
    expect(cluster.refreshMetadata).toHaveBeenCalled()
  })

  test('Cluster#findGroupCoordinator: a failing best-effort refresh does not replace the original error', async () => {
    // retries: 0 so the retrier's own wrap (KafkaJSNumberOfRetriesExceeded) happens on the first
    // failure, whose `cause` is what the retry callback actually threw - the assertion below is
    // on that `cause`, which is exactly what the (buggy) unguarded `await this.refreshMetadata()`
    // would have replaced with "refresh boom" instead of the original KafkaJSBrokerNotFound.
    const { cluster } = createCluster({ retry: { retries: 0 } })
    jest
      .spyOn(cluster.coordinatorRegistry, 'discoverMetadata')
      .mockRejectedValue(new KafkaJSBrokerNotFound('not found'))
    cluster.refreshMetadata = jest.fn(() => Promise.reject(new Error('refresh boom')))

    await expect(cluster.findGroupCoordinator({ groupId: 'g' })).rejects.toMatchObject({
      cause: expect.objectContaining({ name: 'KafkaJSBrokerNotFound' }),
    })
    expect(cluster.refreshMetadata).toHaveBeenCalled()
  })
})
