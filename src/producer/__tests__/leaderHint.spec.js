const ConnectionPool = require('../../network/connectionPool')
const { ConnectionSetupPolicy } = require('../../network/connectionSetup')
const Cluster = require('../../cluster')
const createSendMessages = require('../sendMessages')
const createRetry = require('../../retry')
const Generation = require('../generation')
const createDefaultPartitioner = require('../partitioners/default')
const { ON_WRITE } = require('../../broker/privateOptions')
const { partitionResults } = require('../../protocol/requests/produce/partitionResults')
const { newLogger, connectionOpts } = require('../../../testHelpers')

const BROKERS_METADATA = [
  { nodeId: 1, host: '127.0.0.1', port: 9091, rack: null },
  { nodeId: 2, host: '127.0.0.1', port: 9092, rack: null },
]

/**
 * Builds a decoded Metadata response for one or more topics, using the two-broker list every
 * stub broker in this file advertises (127.0.0.1:9091 / :9092) - the addresses must line up
 * exactly, or `refreshMetadata`'s broker-map rebuild replaces the stub brokers through
 * `createBroker` and the object-identity assertions below stop meaning anything.
 */
const buildMetadataResponse = (topics) => {
  const response = {
    throttleTime: 0,
    brokers: BROKERS_METADATA,
    clusterId: 'test-cluster',
    controllerId: 1,
    topicMetadata: topics.map(({ topic, partitions }) => ({
      topicErrorCode: 0,
      topic,
      topicId: null,
      isInternal: false,
      partitionMetadata: partitions.map(({ partitionId, leader, leaderEpoch }) => ({
        partitionErrorCode: 0,
        partitionId,
        leader,
        leaderEpoch,
        replicas: [1, 2],
        isr: [1, 2],
        offlineReplicas: [],
      })),
    })),
  }
  metadataResponse.last = response
  return response
}

/** One topic ('test-topic'), one partition. Remembers the last response built on `.last`. */
const metadataResponse = ({ leader, leaderEpoch }) =>
  buildMetadataResponse([
    { topic: 'test-topic', partitions: [{ partitionId: 0, leader, leaderEpoch }] },
  ])
metadataResponse.last = null

/**
 * Two topics, each with one partition on a different leader: 'test-topic-2' on node 2 and
 * 'test-topic' on node 1 - the second name matches the committed fixture, so a failure on it
 * carries the fixture's real topic/partition.
 */
const twoLeadersMetadataResponse = () =>
  buildMetadataResponse([
    { topic: 'test-topic-2', partitions: [{ partitionId: 0, leader: 2, leaderEpoch: 5 }] },
    { topic: 'test-topic', partitions: [{ partitionId: 0, leader: 1, leaderEpoch: 5 }] },
  ])

const topicMessages = [{ topic: 'test-topic', messages: [{ key: 'k', value: 'v', partition: 0 }] }]

/**
 * A stub broker's answer that accepts every partition of the request it is given, as
 * `Broker#produce({ perPartitionResults: true })` resolves it.
 * @param {{ request: { topicData: { topic: string, partitions: { partition: number }[] }[] } }} call
 */
const acceptAll = ({ request }) =>
  partitionResults({
    topics: request.topicData.map(({ topic, partitions }) => ({
      topicName: topic,
      partitions: partitions.map(({ partition }) => ({
        partition,
        errorCode: 0,
        baseOffset: '0',
        logAppendTime: '-1',
        logStartOffset: '0',
      })),
    })),
  })

const topicMessagesTwoLeaders = [
  { topic: 'test-topic-2', messages: [{ key: 'a', value: 'va', partition: 0 }] },
  { topic: 'test-topic', messages: [{ key: 'b', value: 'vb', partition: 0 }] },
]

/**
 * Builds an unused real pool with recorded cleanup and the production generation shape.
 * @param {object} options endpoint options
 * @returns {ConnectionPool} the replacement fixture
 */
const createPool = (options) => {
  const pool = new ConnectionPool({ ...connectionOpts(), ...options })
  pool.destroy = jest.fn(async () => {})
  return pool
}

/**
 * A real `Cluster` with a real `MetadataCache`, primed with the given metadata, with only broker
 * discovery stubbed. `answer` decides what each produce request gets back, as
 * `Broker#produce({ perPartitionResults: true })` resolves it; it is called with the responding
 * node id, the raw request and a running count of every produce call made so far. A request's
 * write hook runs first, as a real write does.
 */
const createHintCluster = ({
  answer,
  metadataRecoveryStrategy,
  initialMetadata = metadataResponse({ leader: 1, leaderEpoch: 5 }),
} = {}) => {
  const cluster = new Cluster({
    ...connectionOpts(),
    logger: newLogger(),
    metadataRecoveryStrategy,
  })
  const brokers = {}
  const produced = []

  // `metadata` is on every stub broker because sendMessages opens with
  // cluster.refreshMetadataIfNecessary() and its staleMetadata branch calls
  // cluster.refreshMetadata() - both land on BrokerPool#refreshMetadata, which calls
  // broker.metadata(topics). Without it the first attempt throws a TypeError, which the retrier
  // classifies as unrecoverable and rejects outright.
  for (const nodeId of [1, 2]) {
    brokers[nodeId] = {
      nodeId,
      allowAutoTopicCreation: true,
      isConnected: () => true,
      connect: async () => {},
      disconnect: jest.fn(async () => {}),
      /**
       * Forwards retirement to this fake's existing disconnect observer.
       * @param {{drainTimeout?: number}} options close bound supplied by the pool
       * @returns {Promise<*>} the unchanged disconnect result or rejection
       */
      retire(options) {
        return this.disconnect(options)
      },
      connectionPool: {
        host: '127.0.0.1',
        port: 9090 + nodeId,
        rack: null,
        generation: 0,
        destroy: jest.fn(async () => {}),
        retire() {
          this.retired = true
        },
      },
      /**
       * Installs an unused pool on this active fixture, continuing its generation baseline.
       * @param {ConnectionPool} connectionPool replacement pool
       * @returns {boolean} true for the installed pool; this fixture is never retired
       */
      replaceConnectionPool(connectionPool) {
        connectionPool.continueGenerationFrom(this.connectionPool.generation)
        this.connectionPool = connectionPool
        return true
      },
      metadata: async () => metadataResponse.last,
      produce: async (request) => {
        request[ON_WRITE]()
        produced.push({ nodeId, request })
        return answer({ nodeId, request, attempt: produced.length })
      },
    }
  }

  cluster.brokerPool.brokers = brokers
  cluster.brokerPool.versions = { 0: { minVersion: 0, maxVersion: 11 } }
  // Non-null so refreshMetadataIfNecessary only refreshes when the target topic is missing;
  // refreshMetadata() from the staleMetadata branch still runs, which is the point - the refresh
  // feeds the same response back through MetadataCache#update, exercising the stale-refresh
  // guard end to end rather than working around it.
  cluster.brokerPool.metadataExpireAt = Date.now() + 60000
  cluster.brokerPool.connectionPoolBuilder.buildAddressed = jest.fn(createPool)
  cluster.brokerPool.createBroker = jest.fn(({ nodeId, connectionPool, versions }) => ({
    nodeId,
    versions,
    connectionPool,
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
    metadata: async () => metadataResponse.last,
    produce: async (request) => {
      request[ON_WRITE]()
      produced.push({ nodeId, request })
      return answer({ nodeId, request, attempt: produced.length })
    },
  }))

  cluster.metadataCache.update(initialMetadata)
  cluster.brokerPool.metadata = metadataResponse.last

  return { cluster, brokers, produced }
}

/**
 * The answer to a request for 'test-topic' partition 0 that failed with NOT_LEADER_FOR_PARTITION
 * and carries a leader hint, as `Broker#produce({ perPartitionResults: true })` resolves it.
 * @param {{ leaderId?: number, leaderEpoch?: number, nodeEndpoints?: object[] }} [hint]
 * @returns {import('../../protocol/requests/produce/partitionResults').PartitionResult[]}
 */
const notLeaderWithHint = ({ leaderId = 2, leaderEpoch = 6, nodeEndpoints } = {}) =>
  partitionResults({
    nodeEndpoints,
    topics: [
      {
        topicName: 'test-topic',
        partitions: [
          {
            partition: 0,
            errorCode: 6,
            baseOffset: '-1',
            logAppendTime: '-1',
            logStartOffset: '-1',
            currentLeader: { leaderId, leaderEpoch },
          },
        ],
      },
    ],
  })

/** The minimal EosManager surface `sendMessages` calls, for a non-transactional producer. */
const eosManagerStub = ({ updateSequence = jest.fn() } = {}) => ({
  isTransactional: () => false,
  getSequence: () => 0,
  updateSequence,
  getProducerId: () => -1,
  getProducerEpoch: () => -1,
})

/**
 * A non-idempotent send over `cluster`, as the producer makes it: the records assigned to
 * partitions once, then those batches sent.
 */
const createSend = ({ cluster, eosManager = eosManagerStub(), retrier, generation }) => {
  const sender = createSendMessages({
    logger: newLogger(),
    cluster,
    partitioner: createDefaultPartitioner(),
    eosManager,
    retrier: retrier ?? createRetry({ retries: 2, initialRetryTime: 1, maxRetryTime: 2 }),
    ...(generation ? { getGeneration: () => generation } : {}),
  })
  return async ({ acks, timeout, topicMessages }) =>
    sender.sendPartitioned({ acks, timeout, batches: await sender.partition(topicMessages) })
}

describe('Producer > KIP-951 leader hint', () => {
  test('an accepted hint changes the leader the next retrier attempt routes to', async () => {
    const { cluster, produced } = createHintCluster({
      answer: async ({ request, attempt }) => {
        if (attempt === 1) return notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 })
        return acceptAll({ request })
      },
    })

    const send = createSend({ cluster })
    await send({ acks: -1, timeout: 30000, topicMessages })

    expect(produced.map(({ nodeId }) => nodeId)).toEqual([1, 2])
    expect(cluster.findLeaderForPartitions('test-topic', [0])).toEqual({ 2: [0] })
  })

  test('a hint carries the producer lifecycle that began the send', async () => {
    const generation = new Generation()
    const { cluster } = createHintCluster({
      answer: async ({ request, attempt }) => {
        if (attempt === 1) return notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 })
        return acceptAll({ request })
      },
    })
    const published = jest.spyOn(cluster, 'publishLeaderHints')

    const send = createSend({ cluster, generation })
    await send({ acks: -1, timeout: 30000, topicMessages })

    expect(published).toHaveBeenCalledWith(
      { hints: [{ topic: 'test-topic', partition: 0, leaderId: 2, leaderEpoch: 6 }] },
      expect.objectContaining({ fence: generation })
    )
    expect(published.mock.results[0].value).toBe(1)
  })

  test('a lower-epoch hint is ignored and the attempt routes unchanged', async () => {
    const { cluster, produced } = createHintCluster({
      answer: async ({ request, attempt }) => {
        if (attempt <= 2) return notLeaderWithHint({ leaderId: 2, leaderEpoch: 4 })
        return acceptAll({ request })
      },
    })

    const send = createSend({ cluster })
    await send({ acks: -1, timeout: 30000, topicMessages })

    expect(produced.map(({ nodeId }) => nodeId)).toEqual([1, 1, 1])
    expect(cluster.findLeaderForPartitions('test-topic', [0])).toEqual({ 1: [0] })
  })

  test('applyNodeEndpoints replaces a broker whose host/port/rack moved, and preserves the blackout', async () => {
    const { cluster, brokers } = createHintCluster({ answer: acceptAll })
    const pool = cluster.brokerPool
    const before = brokers[2]
    const states = pool.ensureSetupStates(ConnectionSetupPolicy.resolve({}))
    states.recordAuthenticationFailure('127.0.0.1:9092', 'auth', 60000)

    await pool.applyNodeEndpoints([{ nodeId: 2, host: '127.0.0.2', port: 9095, rack: 'rack-b' }])

    expect(pool.brokers[2]).not.toBe(before)
    expect(before.disconnect).toHaveBeenCalled()
    expect(pool.createBroker).toHaveBeenCalledWith(
      expect.objectContaining({ nodeId: 2, versions: pool.versions })
    )
    expect(pool.connectionPoolBuilder.buildAddressed).toHaveBeenCalledWith(
      expect.objectContaining({ host: '127.0.0.2', port: 9095, role: 'ordinary' })
    )
    expect(pool.rackOf(2)).toBe('rack-b')
    expect(pool.setupStates).toBe(states)
    expect(states.blackout('127.0.0.1:9092')).toMatchObject({ errorMessage: 'auth' })
    states.clear()
  })

  test('an endpoint identical to the cached one replaces nothing', async () => {
    const { cluster, brokers } = createHintCluster({ answer: acceptAll })
    const pool = cluster.brokerPool

    await pool.applyNodeEndpoints([{ nodeId: 2, host: '127.0.0.1', port: 9092, rack: null }])

    expect(pool.brokers[2]).toBe(brokers[2])
    expect(pool.connectionPoolBuilder.buildAddressed).not.toHaveBeenCalled()
  })

  describe('a broker that moves while requests are outstanding on it', () => {
    const MOVED = [{ nodeId: 2, host: '127.0.0.2', port: 9095, rack: null }]
    const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
    /** Whether `promise` settles within a short wait. */
    const settlesSoon = (promise) =>
      Promise.race([
        promise.then(
          () => true,
          () => true
        ),
        wait(30).then(() => false),
      ])
    /** A promise that stays pending until `release()`, standing for a request still on the wire. */
    const outstandingRequest = () => {
      let release
      const settled = new Promise((resolve) => (release = resolve))
      return { settled, release }
    }

    test('the hint is applied without waiting for them, and the old broker closes once they settle', async () => {
      const { cluster, brokers } = createHintCluster({ answer: acceptAll })
      const pool = cluster.brokerPool
      const old = brokers[2]
      const { settled, release } = outstandingRequest()
      let closed = false
      old.disconnect.mockImplementation(async () => {
        await settled
        closed = true
      })

      const applying = pool.applyNodeEndpoints(MOVED)

      await expect(settlesSoon(applying)).resolves.toBe(true)
      expect(pool.brokers[2]).not.toBe(old)
      expect(old.disconnect).toHaveBeenCalledTimes(1)
      expect(closed).toBe(false)

      release()
      await wait(10)
      expect(closed).toBe(true)
    })

    test('a broker whose close rejects is logged and does not fail the hint', async () => {
      const { cluster, brokers } = createHintCluster({ answer: acceptAll })
      const pool = cluster.brokerPool
      const warn = jest.spyOn(pool.logger, 'warn')
      brokers[2].disconnect.mockRejectedValue(new Error('close failed'))

      await expect(pool.applyNodeEndpoints(MOVED)).resolves.toBeUndefined()
      await wait(10)

      expect(warn).toHaveBeenCalledTimes(1)
      expect(warn).toHaveBeenCalledWith(expect.any(String), { error: 'close failed' })
    })

    /**
     * Lets a few macrotasks pass so a stray rejection surfaces while the test is still running.
     * Jest's runner fails the running test on an unhandled rejection; a `process.on` listener in
     * the sandbox never sees one, so no listener is used.
     */
    const flushTicks = async () => {
      for (let tick = 0; tick < 5; tick++) {
        await new Promise(setImmediate)
      }
    }

    describe('a broker close that cannot be reported cleanly', () => {
      const applyWithFailingClose = async (rejectWith, warnImpl) => {
        const { cluster, brokers } = createHintCluster({ answer: acceptAll })
        const pool = cluster.brokerPool
        const warn = jest.spyOn(pool.logger, 'warn').mockImplementation(warnImpl)
        brokers[2].disconnect.mockRejectedValue(rejectWith)

        await expect(pool.applyNodeEndpoints(MOVED)).resolves.toBeUndefined()
        await flushTicks()
        return warn
      }

      test('a close that rejects with null is logged and nothing is left unhandled', async () => {
        const warn = await applyWithFailingClose(null)

        expect(warn).toHaveBeenCalledWith(expect.any(String), { error: 'null' })
      })

      test('a logger that throws leaves nothing unhandled', async () => {
        const warn = await applyWithFailingClose(new Error('close failed'), () => {
          throw new Error('logger down')
        })

        expect(warn).toHaveBeenCalledTimes(1)
      })
    })
  })

  test('applyNodeEndpoints runs before the cache write - no window where routing names a node with no Broker', async () => {
    const { cluster } = createHintCluster({ answer: acceptAll })
    const order = []
    const builder = cluster.brokerPool.connectionPoolBuilder
    builder.buildAddressed.mockImplementation((d) => {
      order.push('buildAddressed')
      return createPool(d)
    })
    const apply = cluster.metadataCache.applyLeaderHint.bind(cluster.metadataCache)
    cluster.metadataCache.applyLeaderHint = (...args) => {
      order.push('applyLeaderHint')
      return apply(...args)
    }

    await cluster.applyLeaderHint({
      topic: 'test-topic',
      partition: 0,
      leaderId: 2,
      leaderEpoch: 6,
      nodeEndpoints: [{ nodeId: 3, host: '127.0.0.3', port: 9098, rack: null }],
    })

    expect(order).toEqual(['buildAddressed', 'applyLeaderHint'])
    // Adding an unknown node id is allowed: node 3 was never in the table before this hint.
    expect(cluster.brokerPool.brokers[3]).toBeTruthy()
  })

  test('a hint for a partition the cache does not know is rejected, but only after the endpoint work already ran', async () => {
    // Cluster#applyLeaderHint's pre-check only sees the epoch, not whether the topic/partition is
    // known at all - that check lives inside MetadataCache#applyLeaderHint, which runs *after* the
    // endpoint work. A hint for an unknown partition therefore still pays for `applyNodeEndpoints`
    // even though it is ultimately rejected - the opposite of "a rejected hint costs nothing",
    // true only for the epoch-rejection case.
    const { cluster } = createHintCluster({ answer: acceptAll })

    await expect(
      cluster.applyLeaderHint({
        topic: 'unknown-topic',
        partition: 0,
        leaderId: 2,
        leaderEpoch: 6,
        nodeEndpoints: [{ nodeId: 2, host: '127.0.0.9', port: 9099, rack: null }],
      })
    ).resolves.toBe(false)

    expect(cluster.brokerPool.connectionPoolBuilder.buildAddressed).toHaveBeenCalled()
  })

  test.each([[undefined], [[]]])(
    'nodeEndpoints %p is a no-op and the hint still applies',
    async (nodeEndpoints) => {
      const { cluster } = createHintCluster({ answer: acceptAll })

      await expect(
        cluster.applyLeaderHint({
          topic: 'test-topic',
          partition: 0,
          leaderId: 2,
          leaderEpoch: 6,
          nodeEndpoints,
        })
      ).resolves.toBe(true)

      expect(cluster.brokerPool.connectionPoolBuilder.buildAddressed).not.toHaveBeenCalled()
      expect(cluster.findLeaderForPartitions('test-topic', [0])).toEqual({ 2: [0] })
    }
  )

  test('a hint with an unknown epoch is not short-circuited by the pre-check', async () => {
    // The two guards must agree at -1: the cache accepts against an unknown cached epoch, so the
    // pre-check must not reject before the endpoint work runs.
    const { cluster } = createHintCluster({ answer: acceptAll })
    cluster.metadataCache.update(metadataResponse({ leader: 1, leaderEpoch: -1 }))

    await expect(
      cluster.applyLeaderHint({
        topic: 'test-topic',
        partition: 0,
        leaderId: 2,
        leaderEpoch: -1,
        nodeEndpoints: [{ nodeId: 2, host: '127.0.0.9', port: 9099, rack: null }],
      })
    ).resolves.toBe(true)

    expect(cluster.brokerPool.connectionPoolBuilder.buildAddressed).toHaveBeenCalled()
  })

  test.each([['rebootstrap'], ['none']])(
    'the hint path behaves identically under metadataRecoveryStrategy: %p',
    async (metadataRecoveryStrategy) => {
      const { cluster, produced } = createHintCluster({
        metadataRecoveryStrategy,
        answer: async ({ request, attempt }) => {
          if (attempt === 1) return notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 })
          return acceptAll({ request })
        },
      })

      const send = createSend({ cluster })
      await send({ acks: -1, timeout: 30000, topicMessages })

      expect(produced.map(({ nodeId }) => nodeId)).toEqual([1, 2])
    }
  )

  test('no change to retry timing or to the per-broker sequence rollback', async () => {
    const run = async ({ withHint }) => {
      const { cluster, produced } = createHintCluster({
        answer: async ({ request, attempt }) => {
          if (attempt === 1) {
            const results = notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 })
            if (!withHint) {
              delete results[0].error.currentLeader
              delete results[0].error.nodeEndpoints
            }
            return results
          }
          return acceptAll({ request })
        },
      })

      const updateSequence = jest.fn()
      const send = createSend({ cluster, eosManager: eosManagerStub({ updateSequence }) })
      await send({ acks: -1, timeout: 30000, topicMessages })
      return { updateSequence: updateSequence.mock.calls, produced }
    }

    const withHint = await run({ withHint: true })
    const without = await run({ withHint: false })

    expect(withHint.updateSequence).toEqual(without.updateSequence)
    expect(withHint.produced).toHaveLength(without.produced.length)
  })

  test('a Broker that applyNodeEndpoints replaced takes the retry, without the partition it already answered, and no sequence is touched', async () => {
    // 'test-topic-2' (leader 2) succeeds before 'test-topic' (leader 1) fails with a hint that
    // moves its leadership to node 2 and hands node 2 a new address. The retry goes to node 2's
    // replacement Broker and carries 'test-topic' alone: a partition already answered is never
    // sent again, even though the Broker that answered it was replaced.
    const { cluster, produced } = createHintCluster({
      initialMetadata: twoLeadersMetadataResponse(),
      answer: async ({ nodeId, request, attempt }) => {
        if (nodeId === 1 && attempt === 2) {
          return notLeaderWithHint({
            leaderId: 2,
            leaderEpoch: 6,
            nodeEndpoints: [{ nodeId: 2, host: '127.0.0.9', port: 9099, rack: null }],
          })
        }
        return acceptAll({ request })
      },
    })

    const updateSequence = jest.fn()
    const send = createSend({ cluster, eosManager: eosManagerStub({ updateSequence }) })
    await send({ acks: -1, timeout: 30000, topicMessages: topicMessagesTwoLeaders })

    expect(produced.map(({ nodeId }) => nodeId)).toEqual([2, 1, 2])
    expect(produced.map(({ request }) => request.topicData.map(({ topic }) => topic))).toEqual([
      ['test-topic-2'],
      ['test-topic'],
      ['test-topic'],
    ])
    expect(cluster.brokerPool.createBroker).toHaveBeenCalledWith(
      expect.objectContaining({ nodeId: 2 })
    )
    // A non-idempotent request carries no sequence, so a retry has none to give back.
    expect(updateSequence).not.toHaveBeenCalled()
  })

  test('a throwing hint publication does not replace the produce error or skip the staleMetadata fall-through', async () => {
    const { cluster, produced } = createHintCluster({
      answer: async ({ request, attempt }) => {
        if (attempt === 1) return notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 })
        return acceptAll({ request })
      },
    })

    // Simulates any throw inside the hint path (a bad address, a throwing listener, ...):
    // sendMessages' best-effort catch must swallow it locally, never touching the partition's
    // produce error that settles or retries the batch.
    cluster.publishLeaderHints = jest.fn(() => {
      throw new Error('hint publication failed')
    })
    const refreshMetadataSpy = jest.spyOn(cluster, 'refreshMetadata')

    const send = createSend({ cluster })
    await expect(send({ acks: -1, timeout: 30000, topicMessages })).resolves.toEqual([
      expect.objectContaining({ topicName: 'test-topic', partition: 0, errorCode: 0 }),
    ])

    expect(cluster.publishLeaderHints).toHaveBeenCalledTimes(1)
    // The staleMetadata fall-through still ran - the rejection did not skip it.
    expect(refreshMetadataSpy).toHaveBeenCalled()
    // The hint was never actually applied, so routing stays on node 1; the retrier's own backoff
    // is what recovers, exactly as it would with no hint at all.
    expect(produced.map(({ nodeId }) => nodeId)).toEqual([1, 1])
  })

  test('a throwing hint publication leaves the produce error as what the retries ran out on', async () => {
    const { cluster } = createHintCluster({
      answer: async () => notLeaderWithHint({ leaderId: 2, leaderEpoch: 6 }),
    })
    cluster.publishLeaderHints = jest.fn(() => {
      throw new Error('hint publication failed')
    })
    // One attempt and no retry: whatever the first attempt throws is what the call ends with. A
    // hint failure that replaced the produce error would end it with that failure instead.
    const send = createSend({ cluster, retrier: createRetry({ retries: 0 }) })

    const error = await send({ acks: -1, timeout: 30000, topicMessages }).catch((e) => e)

    expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(error.cause).toMatchObject({
      name: 'KafkaJSProtocolError',
      type: 'NOT_LEADER_FOR_PARTITION',
    })
    expect(cluster.publishLeaderHints).toHaveBeenCalledTimes(1)
  })
})
