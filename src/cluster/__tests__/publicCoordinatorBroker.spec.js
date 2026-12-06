const Cluster = require('../index')
const Broker = require('../../broker')
const CoordinatorBroker = require('../coordinatorBrokerFacade')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { KafkaJSConnectionError, KafkaJSGroupCoordinatorNotFound } = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')
const { newLogger } = require('testHelpers')

const GROUP_G = 'group-G'
const GROUP_H = 'group-H'
const GROUP_AUTHORIZATION_FAILED = 30
const HOST = '127.0.0.1'

/** The public request methods of Broker, as the facade must expose them. */
const BROKER_REQUESTS = [
  'metadata',
  'describeTopicPartitions',
  'produce',
  'fetch',
  'apiVersions',
  'heartbeat',
  'shareGroupHeartbeat',
  'shareGroupDescribe',
  'shareFetch',
  'shareAcknowledge',
  'describeShareGroupOffsets',
  'alterShareGroupOffsets',
  'deleteShareGroupOffsets',
  'consumerGroupHeartbeat',
  'findGroupCoordinator',
  'joinGroup',
  'leaveGroup',
  'syncGroup',
  'listOffsets',
  'offsetForLeaderEpoch',
  'offsetCommit',
  'offsetFetch',
  'offsetDelete',
  'describeGroups',
  'consumerGroupDescribe',
  'createTopics',
  'createPartitions',
  'deleteTopics',
  'describeConfigs',
  'alterConfigs',
  'incrementalAlterConfigs',
  'describeProducers',
  'describeTransactions',
  'writeTxnMarkers',
  'listTransactions',
  'electLeaders',
  'updateFeatures',
  'unregisterController',
  'describeCluster',
  'listConfigResources',
  'initProducerId',
  'addPartitionsToTxn',
  'addOffsetsToTxn',
  'txnOffsetCommit',
  'endTxn',
  'listGroups',
  'deleteGroups',
  'deleteRecords',
  'createAcls',
  'describeAcls',
  'deleteAcls',
  'alterPartitionReassignments',
  'listPartitionReassignments',
  'describeLogDirs',
  'alterReplicaLogDirs',
  'describeClientQuotas',
  'alterClientQuotas',
  'describeUserScramCredentials',
  'alterUserScramCredentials',
  'createDelegationToken',
  'renewDelegationToken',
  'expireDelegationToken',
  'describeDelegationToken',
]

/** Group, share-group and transaction requests, sent on the coordinator transport. */
const COORDINATOR_ROUTED = [
  'apiVersions',
  'heartbeat',
  'joinGroup',
  'syncGroup',
  'leaveGroup',
  'offsetCommit',
  'offsetFetch',
  'offsetDelete',
  'describeGroups',
  'deleteGroups',
  'consumerGroupHeartbeat',
  'consumerGroupDescribe',
  'shareGroupHeartbeat',
  'shareGroupDescribe',
  'describeShareGroupOffsets',
  'alterShareGroupOffsets',
  'deleteShareGroupOffsets',
  'initProducerId',
  'addPartitionsToTxn',
  'addOffsetsToTxn',
  'txnOffsetCommit',
  'endTxn',
  'describeTransactions',
]

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

const flushMicrotasks = async (turns = 6) => {
  for (let i = 0; i < turns; i += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
}

const coordinatorEntry = ({ key, nodeId, port, errorCode = 0 }) => ({
  throttleTime: 0,
  coordinators: [
    {
      key,
      nodeId: errorCode ? -1 : nodeId,
      host: errorCode ? '' : HOST,
      port: errorCode ? -1 : port,
      errorCode,
      errorMessage: errorCode ? 'denied' : '',
    },
  ],
})

/**
 * Two advertised brokers (1 at 9092, 2 at 9093) and one broker no Metadata lists (101 at 19092).
 * `route(key)` names where FindCoordinator sends a key.
 */
const createScripted = (route) => {
  const scripted = new ScriptedCluster({
    schedule: new Schedule(),
    nodes: [
      { id: 1, host: HOST, port: 9092 },
      { id: 2, host: HOST, port: 9093 },
      { id: 101, host: HOST, port: 19092 },
    ],
  })
  scripted.answer('Metadata', () => ({
    brokers: [
      { nodeId: 1, host: HOST, port: 9092, rack: null },
      { nodeId: 2, host: HOST, port: 9093, rack: null },
    ],
    controllerId: 1,
    topics: [],
    errorCode: 0,
  }))
  scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
    coordinatorEntry({ key: coordinatorKeys[0], ...route(coordinatorKeys[0]) })
  )
  scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
  return scripted
}

const createTestCluster = (scripted, options = {}) =>
  new Cluster({
    brokers: [`${HOST}:9092`],
    clientId: 'public-coordinator-broker-test',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout: 5000,
    authenticationTimeout: 5000,
    requestTimeout: 5000,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    isolationLevel: 0,
    retry: { retries: 0, initialRetryTime: 1 },
    sasl: null,
    ssl: null,
    instrumentationEmitter: null,
    ...options,
  })

const heartbeatOf = (scripted, groupId) =>
  scripted
    .requests()
    .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === groupId)
    .pop()

const requestsOf = (scripted, name) => scripted.requests().filter(({ api }) => api === name)

describe('Cluster > public coordinator Broker', () => {
  const clusters = []

  const start = async (route, options) => {
    const scripted = createScripted(route)
    const cluster = createTestCluster(scripted, options)
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()
    // Discovery asks a shuffled broker: with every listed broker connected, a FindCoordinator
    // opens no socket, so new sockets are only the coordinator and short-lived connections.
    await Promise.all(
      cluster.brokerPool.getNodeIds().map((nodeId) => cluster.findBroker({ nodeId }))
    )
    return { scripted, cluster, registry: cluster.coordinatorRegistry }
  }

  afterEach(async () => {
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  test('An assigner saves a Broker across an await, connects/disconnects independently of H, and thousands of unconnected lookup results pin zero keys', async () => {
    const { scripted, cluster, registry } = await start((key) =>
      key.startsWith('far-') ? { nodeId: 2, port: 9093 } : { nodeId: 1, port: 9092 }
    )

    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const bindingH = await cluster.resolveCoordinator(leaseH)
    const heartbeatH = () =>
      cluster.sendToCoordinator(leaseH, (broker) =>
        broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h' })
      )
    await heartbeatH()
    const hSocket = heartbeatOf(scripted, GROUP_H).generation

    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    expect(saved).toBeInstanceOf(CoordinatorBroker)
    expect(saved).toMatchObject({ nodeId: 1, host: HOST, port: 9092 })
    expect(registry.currentBinding({ key: GROUP_G })).toBeNull()
    expect(saved.isConnected()).toBe(false)

    await flushMicrotasks()

    const socketsBefore = scripted.sockets().length
    await saved.connect()
    expect(saved.isConnected()).toBe(true)
    expect(scripted.sockets()).toHaveLength(socketsBefore)
    const bindingG = registry.currentBinding({ key: GROUP_G })
    expect(bindingG.transport).toBe(bindingH.transport)
    expect(saved.finalizedFeatures).toEqual(bindingG.transport.broker.finalizedFeatures)
    expect(saved.finalizedFeatures).not.toBe(bindingG.transport.broker.finalizedFeatures)
    expect(saved.finalizedFeaturesEpoch).toBe(bindingG.transport.broker.finalizedFeaturesEpoch)

    await saved.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g' })
    expect(heartbeatOf(scripted, GROUP_G)).toMatchObject({ node: 1, generation: hSocket })

    await saved.disconnect()
    await saved.disconnect()
    expect(saved.isConnected()).toBe(false)
    expect(registry.currentBinding({ key: GROUP_G })).toBeNull()
    expect(bindingH.active).toBe(true)
    expect(bindingH.transport.broker.isConnected()).toBe(true)
    await heartbeatH()
    expect(heartbeatOf(scripted, GROUP_H)).toMatchObject({ node: 1, generation: hSocket })

    const lookups = []
    for (let i = 0; i < 2000; i += 1) {
      lookups.push(await cluster.findGroupCoordinator({ groupId: `assigner-${i}` }))
    }
    const farDials = () => scripted.socketsOpenedTo({ host: HOST, port: 9093 })
    const farDialsBefore = farDials()
    for (let i = 0; i < 5; i += 1) {
      lookups.push(await cluster.findGroupCoordinator({ groupId: `far-${i}` }))
    }
    await flushMicrotasks()

    expect(farDials()).toBe(farDialsBefore + 5)
    expect(lookups.every((broker) => !broker.isConnected())).toBe(true)
    expect([...registry.slots.keys()]).toEqual([`${COORDINATOR_TYPES.GROUP}:${GROUP_H}`])
    expect([...registry.transports.values()]).toEqual([bindingH.transport])
    expect(registry.draining.size).toBe(0)
    expect(cluster.brokerPool.getNodeIds().sort()).toEqual(['1', '2'])

    // A request on an unconnected result discovers again and sets up its own short-lived socket.
    const lookupsBefore = requestsOf(scripted, 'FindCoordinator').length
    await lookups.at(-1).heartbeat({ groupId: 'far-4', groupGenerationId: 1, memberId: 'f' })
    await flushMicrotasks()
    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(lookupsBefore + 1)
    expect(farDials()).toBe(farDialsBefore + 6)
    expect([...registry.transports.values()]).toEqual([bindingH.transport])
  }, 120000)

  test.each([
    ['NOT_COORDINATOR', 16],
    ['COORDINATOR_NOT_AVAILABLE', 15],
  ])(
    'a lookup, request, lookup loop recovers after %s while an idle owner still holds the old coordinator',
    async (_name, errorCode) => {
      let destination = { nodeId: 1, port: 9092 }
      const { scripted, cluster } = await start(() => destination)
      scripted.answer('OffsetFetch', ({ groupId }, record) => ({
        groupId,
        errorCode: record.node === 1 ? errorCode : 0,
        topics:
          record.node === 1
            ? []
            : [
                {
                  topic: TOPIC,
                  partitions: [
                    { partition: 0, offset: '5', leaderEpoch: -1, metadata: null, errorCode: 0 },
                  ],
                },
              ],
      }))
      const fetchOffsets = (broker) =>
        broker.offsetFetch({
          groupId: GROUP_G,
          topics: [{ topic: TOPIC, partitions: [{ partition: 0 }] }],
        })

      const idle = cluster.acquireCoordinatorLease({ key: GROUP_G })
      const held = await cluster.resolveCoordinator(idle)
      const first = await cluster.findGroupCoordinator({ groupId: GROUP_G })
      expect(first).toMatchObject({ nodeId: 1, port: 9092 })

      destination = { nodeId: 2, port: 9093 }
      await expect(fetchOffsets(first)).rejects.toMatchObject({ code: errorCode })
      expect(held.active).toBe(false)

      const lookupsBefore = requestsOf(scripted, 'FindCoordinator').length
      const second = await cluster.findGroupCoordinator({ groupId: GROUP_G })
      expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(lookupsBefore + 1)
      expect(second).toMatchObject({ nodeId: 2, port: 9093 })

      const offsets = await fetchOffsets(second)
      expect(requestsOf(scripted, 'OffsetFetch').pop()).toMatchObject({ node: 2 })
      expect(offsets.responses[0].partitions[0]).toMatchObject({ partition: 0, offset: '5' })
      idle.release()
    }
  )

  test('a connection error on a coordinator request drops the binding and the next request discovers again', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    await saved.connect()
    const bound = registry.currentBinding({ key: GROUP_G })
    const heartbeat = () =>
      saved.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g' })

    const gate = scripted.schedule.hold({ api: 'Heartbeat' })
    const failing = heartbeat()
    await gate.arrived()
    gate.fail(Object.assign(new Error('Connection reset'), { code: 'ECONNRESET' }))
    const error = await failing.catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(bound.active).toBe(false)
    expect(registry.currentBinding({ key: GROUP_G })).toBeNull()

    const lookupsBefore = requestsOf(scripted, 'FindCoordinator').length
    await heartbeat()
    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(lookupsBefore + 1)
    expect(registry.currentBinding({ key: GROUP_G })).not.toBe(bound)
    expect(saved.isConnected()).toBe(true)
    await saved.disconnect()
    expect(registry.slots.size).toBe(0)
  })

  test('a failed connect() releases the lease it took, and a later connect() succeeds', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 2, port: 9093 }))
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    await flushMicrotasks()
    scripted.down(2)

    const error = await saved.connect().catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(saved.isConnected()).toBe(false)
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)

    scripted.up(2)
    await saved.connect()
    expect(saved.isConnected()).toBe(true)
    await saved.disconnect()
    expect(registry.slots.size).toBe(0)
  })

  test('a second connect() while connected reuses the lease it holds: one disconnect() frees the key', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })

    await saved.connect()
    const lookupsBefore = requestsOf(scripted, 'FindCoordinator').length
    await saved.connect()

    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(lookupsBefore)
    expect(saved.isConnected()).toBe(true)
    await saved.disconnect()
    expect(saved.isConnected()).toBe(false)
    expect(registry.slots.size).toBe(0)
  })

  test('a connect() that fails after disconnect() already released its lease leaves no lease behind', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    await flushMicrotasks()

    const gate = scripted.schedule.hold({ api: 'FindCoordinator' })
    const connecting = saved.connect()
    const outcome = connecting.then(
      () => null,
      (error) => error
    )
    await gate.arrived()
    await saved.disconnect()
    gate.fail(Object.assign(new Error('Connection reset'), { code: 'ECONNRESET' }))

    expect(await outcome).toBeInstanceOf(Error)
    expect(saved.isConnected()).toBe(false)
    expect(registry.slots.size).toBe(0)
    await expect(saved.disconnect()).resolves.toBeUndefined()
  })

  test('an ordinary broker that moved while the request waited for it is not used: the request takes a short-lived connection to the answered address', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const listed = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    const moved = { connectionPool: { host: HOST, port: 29092 }, metadata: jest.fn() }
    jest.spyOn(cluster, 'findBroker').mockResolvedValueOnce(moved)
    const socketsBefore = scripted.sockets().length

    await listed.metadata([])

    expect(moved.metadata).not.toHaveBeenCalled()
    expect(requestsOf(scripted, 'Metadata').pop()).toMatchObject({ node: 1 })
    expect(scripted.sockets().length).toBeGreaterThan(socketsBefore)
    await flushMicrotasks()
    expect(registry.transports.size).toBe(0)
  })

  test('direct ordinary requests go to the listed ordinary broker or a short-lived connection to an unlisted one, and return raw Metadata', async () => {
    let destination = { nodeId: 1, port: 9092 }
    const { scripted, cluster, registry } = await start(() => destination)
    const metadataRequests = () => scripted.requests().filter(({ api }) => api === 'Metadata')

    const listed = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    const ordinaryBroker = cluster.brokerPool.brokers[1]
    const ordinarySend = jest.spyOn(ordinaryBroker, 'metadata')
    const listedMetadata = await listed.metadata([])
    expect(ordinarySend).toHaveBeenCalledTimes(1)
    expect(metadataRequests().pop()).toMatchObject({ node: 1 })
    expect(listedMetadata.brokers).toEqual(
      expect.arrayContaining([expect.objectContaining({ nodeId: 2, port: 9093 })])
    )

    destination = { nodeId: 101, port: 19092 }
    const unlisted = await cluster.findGroupCoordinator({ groupId: 'unlisted' })
    expect(unlisted).toMatchObject({ nodeId: 101, port: 19092 })
    const socketsBefore = scripted.sockets().length
    const unlistedMetadata = await unlisted.metadata([])
    expect(metadataRequests().pop()).toMatchObject({ node: 101 })
    expect(unlistedMetadata.controllerId).toBe(1)
    expect(scripted.sockets().length).toBeGreaterThan(socketsBefore)
    expect(ordinarySend).toHaveBeenCalledTimes(1)

    await flushMicrotasks()
    expect(cluster.brokerPool.hasNode(101)).toBe(false)
    expect(registry.transports.size).toBe(0)
    expect(registry.draining.size).toBe(0)
  })

  test('overlapping direct leases to one destination share a transport that only the last release retires, and a repeated release counts once', async () => {
    const { registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const destination = { nodeId: 101, host: HOST, port: 19092 }

    const first = registry.acquireDirect(destination)
    const second = registry.acquireDirect(destination)

    expect(second.broker).toBe(first.broker)
    expect(registry.transports.size).toBe(1)
    first.release()
    first.release()
    expect(registry.transports.size).toBe(1)
    second.release()
    expect(registry.transports.size).toBe(0)
  })

  test('a lookup refused by every broker rejects before any Broker is returned and keeps no key', async () => {
    const { cluster, registry } = await start(() => ({
      errorCode: GROUP_AUTHORIZATION_FAILED,
    }))

    const error = await cluster.findGroupCoordinator({ groupId: GROUP_G }).catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toMatchObject({ type: 'GROUP_AUTHORIZATION_FAILED' })
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
  })

  test('a Broker from before a cluster disconnect rejects every request unwritten', async () => {
    const { scripted, cluster } = await start(() => ({ nodeId: 1, port: 9092 }))
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    await cluster.disconnect()
    await cluster.connect()
    const written = scripted.requests().length

    for (const request of [
      () => saved.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g' }),
      () => saved.metadata([]),
      () => saved.connect(),
    ]) {
      const error = await request().catch((e) => e)
      expect(error).toBeInstanceOf(KafkaJSConnectionError)
      expect(error.message).toMatch(/looked up before the cluster disconnected/)
    }
    expect(saved.isConnected()).toBe(false)
    await expect(saved.disconnect()).resolves.toBeUndefined()
    expect(scripted.requests()).toHaveLength(written)
  })

  test('a coordinator setup the broker closes under ApiVersions is retried: the lookup resolves on the second discovery', async () => {
    // An unlisted coordinator: only the coordinator connection dials it, so the hold is its setup.
    const { scripted, cluster } = await start(() => ({ nodeId: 101, port: 19092 }), {
      retry: { retries: 1, initialRetryTime: 1 },
    })
    const setup = scripted.schedule.hold({ api: 'ApiVersions', node: 101 })

    const lookup = cluster.findGroupCoordinator({ groupId: GROUP_G })
    const held = await setup.arrived()
    scripted.brokerDisconnect(101, held.generation)

    expect(await lookup).toMatchObject({ nodeId: 101, port: 19092 })
    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(2)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 19092 })).toBe(2)
  })

  test('a coordinator setup whose ApiVersions request times out is retried: the lookup resolves on the second discovery', async () => {
    const { scripted, cluster } = await start(() => ({ nodeId: 101, port: 19092 }), {
      retry: { retries: 1, initialRetryTime: 1 },
      requestTimeout: 1000,
      enforceRequestTimeout: true,
    })
    const setup = scripted.schedule.hold({ api: 'ApiVersions', node: 101 })

    const lookup = cluster.findGroupCoordinator({ groupId: GROUP_G })
    await setup.arrived()

    expect(await lookup).toMatchObject({ nodeId: 101, port: 19092 })
    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(2)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 19092 })).toBe(2)
  })

  test('a lookup a cluster disconnect cancels rejects once and opens no socket and sends no request afterwards', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }), {
      retry: { retries: 1, initialRetryTime: 1 },
    })
    const gate = scripted.schedule.hold({ api: 'FindCoordinator' })
    const outcome = cluster.findGroupCoordinator({ groupId: GROUP_G }).then(
      () => null,
      (error) => error
    )
    await gate.arrived()

    await cluster.disconnect({ drainTimeout: 0 })
    const sockets = scripted.sockets().length
    const written = scripted.requests().length
    gate.release()

    expect(await outcome).toBeInstanceOf(KafkaJSConnectionError)
    await sleep(50)
    await flushMicrotasks()
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(scripted.requests()).toHaveLength(written)
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
  })

  test('a lookup whose retry backoff a cluster disconnect overtakes rejects without another discovery', async () => {
    const BACKOFF = 4321
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 101, port: 19092 }), {
      retry: { retries: 1, initialRetryTime: BACKOFF, factor: 0 },
    })
    // The lookup's backoff timer is captured, so the disconnect lands inside it on any runner.
    const realSetTimeout = global.setTimeout
    let endBackoff = null
    jest.spyOn(global, 'setTimeout').mockImplementation((fn, ms, ...args) => {
      if (ms !== BACKOFF || endBackoff) return realSetTimeout(fn, ms, ...args)
      endBackoff = fn
      return realSetTimeout(() => {}, 0)
    })
    const setup = scripted.schedule.hold({ api: 'ApiVersions', node: 101 })
    const outcome = cluster.findGroupCoordinator({ groupId: GROUP_G }).then(
      () => null,
      (error) => error
    )
    const held = await setup.arrived()
    scripted.brokerDisconnect(101, held.generation)
    const backoffStarted = () => endBackoff !== null
    for (let turn = 0; turn < 500 && !backoffStarted(); turn += 1) await flushMicrotasks(1)
    expect(endBackoff).toEqual(expect.any(Function))
    expect(requestsOf(scripted, 'FindCoordinator')).toHaveLength(1)

    await cluster.disconnect({ drainTimeout: 0 })
    const sockets = scripted.sockets().length
    const written = scripted.requests().length
    endBackoff()

    const error = await outcome
    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(error.message).toMatch(/disconnected while looking up the coordinator of "group-G"/)
    await flushMicrotasks()
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(scripted.requests()).toHaveLength(written)
    expect(registry.slots.size).toBe(0)
  })

  test('a looked-up Broker reports the versions its coordinator connection negotiated, after a request and after connect()', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 9092 }))
    const answered = Object.fromEntries(
      scripted
        .apiVersionsTable()
        .map(({ apiKey, minVersion, maxVersion }) => [apiKey, { minVersion, maxVersion }])
    )
    const ordinaryVersions = () =>
      Object.values(cluster.brokerPool.brokers).map(({ versions }) => versions)
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    expect(saved.versions).toEqual(answered)
    expect(ordinaryVersions()).not.toContain(saved.versions)

    await saved.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g' })
    expect(registry.currentBinding({ key: GROUP_G })).toBeNull()
    expect(saved.versions).toEqual(answered)
    expect(ordinaryVersions()).not.toContain(saved.versions)

    await saved.connect()
    const binding = registry.currentBinding({ key: GROUP_G })
    expect(saved.versions).toBe(binding.transport.broker.versions)
    expect(saved.versions).toEqual(answered)
    await saved.disconnect()
  })

  test("a looked-up Broker keeps its own node's versions when another owner's binding moved the key to another node", async () => {
    let destination = { nodeId: 1, port: 9092 }
    const { cluster, registry } = await start(() => destination)
    const saved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    const own = saved.versions

    destination = { nodeId: 2, port: 9093 }
    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const moved = await cluster.resolveCoordinator(lease)
    expect(moved.nodeId).toBe(2)
    expect(registry.currentBinding({ key: GROUP_G })).toBe(moved)

    expect(saved.nodeId).toBe(1)
    expect(saved.versions).toBe(own)
    expect(saved.versions).not.toBe(moved.transport.broker.versions)
    lease.release()
  })

  test("a looked-up Broker with no binding and no remembered versions reports its node's ordinary broker versions", () => {
    const lifecycle = {}
    const binding = { lifecycle, nodeId: 1, host: HOST, port: 9092, transport: { broker: {} } }
    const ordinaryVersions = { 18: { minVersion: 0, maxVersion: 4 } }
    const registry = { lifecycle, currentBinding: () => null }
    const cluster = { brokerPool: { brokers: { 1: { versions: ordinaryVersions } } } }
    const facade = new CoordinatorBroker({
      cluster,
      registry,
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
      binding,
    })

    expect(facade.versions).toBe(ordinaryVersions)

    cluster.brokerPool.brokers = {}
    expect(facade.versions).toBeUndefined()
  })

  test('a listed node id whose answered port changed is reached on a short-lived connection, not the ordinary broker', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 1, port: 19092 }))
    const moved = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    expect(moved).toMatchObject({ nodeId: 1, port: 19092 })
    const ordinarySend = jest.spyOn(cluster.brokerPool.brokers[1], 'metadata')

    await moved.metadata([])

    expect(ordinarySend).not.toHaveBeenCalled()
    expect(requestsOf(scripted, 'Metadata').pop()).toMatchObject({ node: 101 })
    await flushMicrotasks()
    expect(registry.transports.size).toBe(0)
    expect(cluster.brokerPool.brokers[1].connectionPool.port).toBe(9092)
  })

  test('produce and fetch on an unlisted coordinator each use their own short-lived connection', async () => {
    const { scripted, cluster, registry } = await start(() => ({ nodeId: 101, port: 19092 }))
    scripted.answer('Produce', ({ topics }) => ({
      responses: topics.map(({ partitions, ...key }) => ({
        ...key,
        partitions: partitions.map(({ partition }) => ({
          partition,
          errorCode: 0,
          baseOffset: '7',
          logAppendTime: '-1',
          logStartOffset: '0',
          leader: null,
        })),
      })),
      nodeEndpoints: [],
    }))
    scripted.answer('Fetch', ({ topics }) => ({
      partitions: topics[0].partitions.map(({ partition }) => ({
        partition,
        errorCode: 0,
        records: false,
      })),
    }))
    const topicIds = new Map([[TOPIC, TOPIC_ID]])
    const unlisted = await cluster.findGroupCoordinator({ groupId: GROUP_G })
    await flushMicrotasks()
    const dials = () => scripted.socketsOpenedTo({ host: HOST, port: 19092 })
    const dialsBefore = dials()

    const produced = await unlisted.produce({
      topicData: [{ topic: TOPIC, partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
      topicIds,
    })
    await flushMicrotasks()
    expect(dials()).toBe(dialsBefore + 1)
    expect(registry.transports.size).toBe(0)
    const fetched = await unlisted.fetch({
      maxWaitTime: 100,
      minBytes: 1,
      maxBytes: 1024,
      topicIds,
      topics: [{ topic: TOPIC, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1024 }] }],
    })
    await flushMicrotasks()

    expect(requestsOf(scripted, 'Produce').pop()).toMatchObject({ node: 101 })
    expect(requestsOf(scripted, 'Fetch').pop()).toMatchObject({ node: 101 })
    expect(produced).toBeDefined()
    expect(fetched.responses[0].topicName).toBe(TOPIC)
    // Like an ordinary broker, the short-lived connection keeps Fetch on its own second socket.
    expect(dials()).toBe(dialsBefore + 3)
    expect(registry.transports.size).toBe(0)
    expect(registry.draining.size).toBe(0)
    expect(cluster.brokerPool.hasNode(101)).toBe(false)
  })

  test('exposes exactly the public request methods of Broker, each on its pinned route', async () => {
    const brokerMethods = Object.getOwnPropertyNames(Broker.prototype)
    for (const name of BROKER_REQUESTS) {
      expect(brokerMethods).toContain(name)
      expect(Object.prototype.hasOwnProperty.call(CoordinatorBroker.prototype, name)).toBe(true)
    }
    expect([...CoordinatorBroker.requestMethods()].sort()).toEqual([...BROKER_REQUESTS].sort())

    const coordinator = jest
      .spyOn(CoordinatorBroker.prototype, 'coordinatorRequest')
      .mockResolvedValue('coordinator')
    const ordinary = jest
      .spyOn(CoordinatorBroker.prototype, 'ordinaryRequest')
      .mockResolvedValue('ordinary')
    const facade = Object.create(CoordinatorBroker.prototype)
    for (const name of BROKER_REQUESTS) {
      const expected = COORDINATOR_ROUTED.includes(name) ? 'coordinator' : 'ordinary'
      await expect(facade[name]({ marker: name })).resolves.toBe(expected)
    }
    expect(coordinator).toHaveBeenCalledWith('describeTransactions', [
      { marker: 'describeTransactions' },
    ])
    expect(coordinator).toHaveBeenCalledWith('offsetDelete', [{ marker: 'offsetDelete' }])
    for (const name of ['shareFetch', 'shareAcknowledge', 'findGroupCoordinator']) {
      expect(ordinary).toHaveBeenCalledWith(name, [{ marker: name }])
    }
    expect(coordinator).toHaveBeenCalledTimes(COORDINATOR_ROUTED.length)
    expect(ordinary).toHaveBeenCalledTimes(BROKER_REQUESTS.length - COORDINATOR_ROUTED.length)
  })
})
