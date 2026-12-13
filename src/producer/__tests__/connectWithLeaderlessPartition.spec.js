const createProducer = require('../index')
const Cluster = require('../../cluster')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { ON_WRITE } = require('../../broker/privateOptions')
const {
  requests: { Metadata },
} = require('../../protocol/requests')
const { KafkaJSConnectionError, KafkaJSRequestTimeoutError } = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')
const { newLogger, connectionOpts } = require('testHelpers')
const { Kafka } = require('../../../index')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { publishHint } = require('../../../testHelpers/leaderHint')

const LEADER_NOT_AVAILABLE = 5
const TRANSACTIONAL_ID_AUTHORIZATION_FAILED = 53
const RETRY = { retries: 1, initialRetryTime: 1, maxRetryTime: 5 }

/** Three nodes; node 3 coordinates every transactional id and every group. */
const NODES = [1, 2, 3].map((nodeId) => ({
  nodeId,
  host: `kafka${nodeId}`,
  port: 9092,
  rack: `rack-${nodeId}`,
}))
const [SEED, , COORDINATOR] = NODES
const addressOf = ({ host, port }) => `${host}:${port}`

/**
 * The coordinator transport dials the answered address itself, which this harness's hand-built
 * brokers cannot serve; these tests cover discovery and the broker table, so its setup succeeds.
 * @param {import('../../cluster')} cluster
 * @returns {void}
 */
const skipCoordinatorSetup = (cluster) =>
  jest.spyOn(cluster.coordinatorRegistry, 'ensureTransportConnected').mockResolvedValue(undefined)

/**
 * A hint moving partition 0 of `healthy` past the epoch every image here carries.
 * @param {number} leaderId
 */
const hintTo = (leaderId) => ({ topic: 'healthy', partition: 0, leaderId, leaderEpoch: 1 })

const topicMetadata = (topic, partitionErrorCode = 0) => ({
  topicErrorCode: 0,
  topic,
  isInternal: false,
  partitionMetadata: [
    {
      partitionErrorCode,
      partitionId: 0,
      leader: partitionErrorCode === 0 ? 1 : -1,
      leaderEpoch: 0,
      replicas: [2, 3],
      isr: [],
      offlineReplicas: [],
    },
  ],
})

/**
 * A Metadata answer through the parse the request selects (`Metadata` at v13): the topics
 * asked for are healthy, and a request for every topic also carries `unrelated`, whose only
 * partition has no leader.
 * @param {string[]} topics
 */
const answerMetadata = (topics) =>
  Metadata.protocol({ version: 13 })({ topics }).response.parse({
    throttleTime: 0,
    errorCode: 0,
    clusterId: 'fake',
    controllerId: SEED.nodeId,
    brokers: NODES,
    topicMetadata:
      topics.length > 0
        ? topics.map((topic) => topicMetadata(topic))
        : [topicMetadata('healthy'), topicMetadata('unrelated', LEADER_NOT_AVAILABLE)],
  })

/**
 * A real `Cluster` whose brokers are fakes: each answers at its address, records every request,
 * and refuses one while it is not connected. FindCoordinator names `control.coordinator`, and
 * throws `control.findCoordinatorFailure.error` while its `times` last.
 * @returns {{ cluster: Cluster, requests: object[], created: object[], control: object }}
 */
const createCluster = () => {
  const requests = []
  const created = []
  const control = { coordinator: COORDINATOR, findCoordinatorFailure: null }
  const cluster = new Cluster({ ...connectionOpts(), logger: newLogger(), retry: RETRY })
  const pool = cluster.brokerPool

  pool.buildConnectionPool = async ({ host = SEED.host, port = SEED.port, rack = null } = {}) => ({
    host,
    port,
    rack,
    destroy: async () => {},
  })

  pool.createBroker = ({ connectionPool, nodeId }) => {
    let connected = false
    const failure = () => control.findCoordinatorFailure
    const answer = async (api, request, response) => {
      if (!connected) {
        throw new KafkaJSConnectionError(`${api} sent to a broker that is not connected`)
      }

      requests.push({ api, address: addressOf(connectionPool), ...request })
      return response()
    }

    const broker = {
      nodeId,
      connectionPool,
      isConnected: () => connected,
      connect: async () => {
        connected = true
      },
      disconnect: jest.fn(async () => {
        connected = false
      }),
      /**
       * Retires this fake broker and records the same close as disconnect.
       * @returns {Promise<void>} when the fake connection is closed
       */
      retire() {
        return this.disconnect()
      },
      metadata: (topics = []) => answer('Metadata', { topics }, () => answerMetadata(topics)),
      findGroupCoordinator: ({ groupId, coordinatorType, [ON_WRITE]: onWrite }) =>
        answer('FindCoordinator', { groupId, coordinatorType }, () => {
          if (failure() && failure().times > 0) {
            failure().times -= 1
            throw failure().error
          }

          // Like Broker: the write hook runs before the frame is written, its commit after.
          onWrite?.()?.()
          const { nodeId, host, port } = control.coordinator
          return { coordinator: { nodeId, host, port } }
        }),
      initProducerId: ({ transactionalId }) =>
        answer('InitProducerId', { transactionalId }, () => ({
          producerId: '1000',
          producerEpoch: 0,
        })),
    }
    created.push(broker)
    return broker
  }

  return { cluster, requests, created, control }
}

describe('Producer > connect while an unrelated partition has no leader', () => {
  let cluster, requests, control, producer

  beforeEach(() => {
    ;({ cluster, requests, control } = createCluster())
  })

  afterEach(async () => {
    producer && (await producer.disconnect())
    producer = null
    await cluster.disconnect()
  })

  test('the all-topics Metadata of this cluster carries the partition with no leader, as a real one does', async () => {
    await cluster.connect()
    await cluster.refreshMetadata()

    expect(cluster.findTopicPartitionMetadata('unrelated')).toEqual([
      expect.objectContaining({ partitionErrorCode: LEADER_NOT_AVAILABLE, leader: -1 }),
    ])
  })

  test.each([
    ['the default producer', {}],
    ['an explicitly idempotent producer', { idempotent: true }],
  ])(
    '%s connects: InitProducerId goes to the connected seed, with no Metadata',
    async (_, options) => {
      producer = createProducer({ cluster, logger: newLogger(), retry: RETRY, ...options })

      await expect(producer.connect()).resolves.toBeUndefined()

      expect(producer.isIdempotent()).toBe(true)
      expect(requests).toEqual([
        { api: 'InitProducerId', address: addressOf(SEED), transactionalId: null },
      ])
    }
  )

  test('a transactional producer connects, and its transaction initializes at the coordinator', async () => {
    const wire = producerScript(
      createScriptedCluster({
        nodes: NODES.map(({ nodeId: id, host, port }) => ({ id, host, port })),
        profile: 'tv1',
      })
    )
      .answer('InitProducerId', () => ({ producerId: '1000', producerEpoch: 0 }))
      .answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: COORDINATOR.nodeId,
          host: COORDINATOR.host,
          port: COORDINATOR.port,
          errorCode: 0,
          errorMessage: null,
        })),
      }))
    const transactional = new Kafka(
      wire.kafkaOptions({ brokers: [addressOf(SEED)], retry: RETRY })
    ).producer({ transactionalId: 'txn-a' })
    try {
      await expect(transactional.connect()).resolves.toBeUndefined()
      const transaction = await transactional.transaction()
      await transaction.abort()

      expect(
        wire
          .requests()
          .filter(({ api }) => api !== 'ApiVersions')
          .map(({ api, node, fields }) => [
            api,
            node,
            api === 'FindCoordinator' ? fields.keyType : fields.transactionalId,
          ])
      ).toEqual([
        ['InitProducerId', SEED.nodeId, null],
        ['FindCoordinator', SEED.nodeId, COORDINATOR_TYPES.TRANSACTION],
        ['InitProducerId', COORDINATOR.nodeId, 'txn-a'],
      ])
    } finally {
      await transactional.disconnect()
    }
    wire.assertClean()
  })

  test('InitProducerId goes to a connected broker, not to the controller the metadata names', async () => {
    await cluster.connect()
    await cluster.addTargetTopic('healthy')
    const { brokers } = cluster.brokerPool
    await brokers[2].connect()
    await brokers[SEED.nodeId].disconnect()
    requests.length = 0

    producer = createProducer({ cluster, logger: newLogger(), retry: RETRY })
    await producer.connect()

    expect(requests).toEqual([
      { api: 'InitProducerId', address: addressOf(NODES[1]), transactionalId: null },
    ])
  })

  test('a coordinator already in the broker table is reached at its answered address and the table keeps its broker', async () => {
    await cluster.connect()
    await cluster.addTargetTopic('healthy')
    const cached = cluster.brokerPool.brokers[COORDINATOR.nodeId]
    skipCoordinatorSetup(cluster)

    const coordinator = await cluster.findGroupCoordinator({ groupId: 'group-a' })

    expect(coordinator).toMatchObject({ nodeId: COORDINATOR.nodeId })
    expect(addressOf(coordinator)).toEqual(addressOf(COORDINATOR))
    expect(coordinator).not.toBe(cached)
    expect(cluster.brokerPool.brokers[COORDINATOR.nodeId]).toBe(cached)
    expect(cluster.rackOf(COORDINATOR.nodeId)).toEqual(COORDINATOR.rack)
  })

  test.each([
    ['before the first Metadata response, from the seed', async () => {}],
    ['from a cached broker', () => cluster.addTargetTopic('healthy')],
  ])(
    'a FindCoordinator failure %s surfaces as KafkaJSGroupCoordinatorNotFound',
    async (_, loadMetadata) => {
      await cluster.connect()
      await loadMetadata()
      control.findCoordinatorFailure = {
        error: createErrorFromCode(TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
        times: Infinity,
      }

      await expect(
        cluster.findGroupCoordinator({
          groupId: 'txn-a',
          coordinatorType: COORDINATOR_TYPES.TRANSACTION,
        })
      ).rejects.toMatchObject({ name: 'KafkaJSGroupCoordinatorNotFound' })
    }
  )
})

describe('Cluster > findGroupCoordinator while the broker table is incomplete', () => {
  let cluster, requests, created, control

  beforeEach(() => {
    ;({ cluster, requests, created, control } = createCluster())
  })

  afterEach(async () => {
    await cluster.disconnect()
  })

  const findTransactionCoordinator = () =>
    cluster.findGroupCoordinator({
      groupId: 'txn-a',
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
    })

  /** @returns {string[]} the address of every connected broker object, one entry per object */
  const connectedAddresses = () =>
    created
      .filter((broker) => broker.isConnected())
      .map((broker) => addressOf(broker.connectionPool))

  test('a coordinator lookup before the first Metadata response adds nothing to the broker table', async () => {
    await cluster.connect()
    skipCoordinatorSetup(cluster)

    const coordinator = await findTransactionCoordinator()

    expect(addressOf(coordinator)).toEqual(addressOf(COORDINATOR))
    expect(cluster.brokerPool.hasNode(COORDINATOR.nodeId)).toBe(false)

    await cluster.addTargetTopic('healthy')
    const listed = cluster.brokerPool.brokers[COORDINATOR.nodeId]
    expect(listed).not.toBe(coordinator)
    expect(cluster.rackOf(COORDINATOR.nodeId)).toEqual(COORDINATOR.rack)
  })

  test("a coordinator at the seed broker's address does not adopt the seed broker", async () => {
    control.coordinator = SEED
    await cluster.connect()
    skipCoordinatorSetup(cluster)

    const coordinator = await findTransactionCoordinator()

    expect(coordinator.nodeId).toEqual(SEED.nodeId)
    expect(coordinator).not.toBe(cluster.brokerPool.seedBroker)
    expect(cluster.brokerPool.hasNode(SEED.nodeId)).toBe(false)
    expect(connectedAddresses()).toEqual([addressOf(SEED)])
  })

  test('a hint before the first image makes no broker and keeps the bootstrap broker', async () => {
    await cluster.connect()
    const { seedBroker } = cluster.brokerPool
    const brokersCreated = created.length

    expect(publishHint(cluster, hintTo(SEED.nodeId), [SEED])).toBe(0)

    expect(cluster.brokerPool.brokers).toEqual({})
    expect(cluster.brokerPool.hasNode(SEED.nodeId)).toBe(false)
    expect(cluster.brokerPool.seedBroker).toBe(seedBroker)
    expect(seedBroker.nodeId).toBeUndefined()
    expect(cluster.rackOf(SEED.nodeId)).toBeUndefined()
    expect(created).toHaveLength(brokersCreated)
    expect(connectedAddresses()).toEqual([addressOf(SEED)])
  })

  test('the first Metadata response retires the seed broker, and a later one drops a hinted node it does not name', async () => {
    await cluster.connect()
    const { seedBroker } = cluster.brokerPool
    await cluster.addTargetTopic('healthy')
    expect(cluster.brokerPool.seedBroker).toBeUndefined()
    expect(cluster.brokerPool.brokers[SEED.nodeId]).not.toBe(seedBroker)
    expect(seedBroker.disconnect).toHaveBeenCalledTimes(1)

    expect(publishHint(cluster, hintTo(4), [{ ...SEED, nodeId: 4 }])).toBe(1)
    const stray = cluster.brokerPool.brokers[4]
    expect(stray).not.toBe(cluster.brokerPool.brokers[SEED.nodeId])

    await cluster.refreshMetadata()

    expect(cluster.brokerPool.brokers[4]).toBeUndefined()
    expect(stray.disconnect).toHaveBeenCalledTimes(1)
    expect(cluster.brokerPool.brokers[SEED.nodeId].disconnect).not.toHaveBeenCalled()
  })

  test.each([
    ['a connection error', () => new KafkaJSConnectionError('Connection closed')],
    ['a request timeout', () => new KafkaJSRequestTimeoutError('Request timed out')],
  ])('%s on the seed broker before the first Metadata response is retried', async (_, error) => {
    await cluster.connect()
    control.findCoordinatorFailure = { error: error(), times: 1 }
    skipCoordinatorSetup(cluster)

    const coordinator = await findTransactionCoordinator()

    expect(addressOf(coordinator)).toEqual(addressOf(COORDINATOR))
    expect(control.findCoordinatorFailure.times).toEqual(0)
  })

  test.each([
    ['with no cluster.connect()', async () => {}],
    [
      'after a rebootstrap',
      async () => {
        await cluster.connect()
        await cluster.brokerPool.rebootstrap('required')
      },
    ],
  ])('the seed broker is connected before FindCoordinator, %s', async (_, prepare) => {
    await prepare()
    requests.length = 0
    skipCoordinatorSetup(cluster)

    const coordinator = await findTransactionCoordinator()

    expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
    expect(addressOf(coordinator)).toEqual(addressOf(COORDINATOR))
    expect(requests).toEqual([
      {
        api: 'FindCoordinator',
        address: addressOf(SEED),
        groupId: 'txn-a',
        coordinatorType: COORDINATOR_TYPES.TRANSACTION,
      },
    ])
  })
})
