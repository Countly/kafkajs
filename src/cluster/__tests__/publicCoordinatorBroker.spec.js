const Cluster = require('../index')
const Broker = require('../../broker')
const CoordinatorBroker = require('../coordinatorBrokerFacade')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { KafkaJSConnectionError, KafkaJSGroupCoordinatorNotFound } = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const GROUP_G = 'group-G'
const GROUP_H = 'group-H'
const GROUP_AUTHORIZATION_FAILED = 30
const HOST = '127.0.0.1'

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

const createTestCluster = (scripted) =>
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
  })

const heartbeatOf = (scripted, groupId) =>
  scripted
    .requests()
    .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === groupId)
    .pop()

describe('Cluster > public coordinator Broker', () => {
  const clusters = []

  const start = async (route) => {
    const scripted = createScripted(route)
    const cluster = createTestCluster(scripted)
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()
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
    for (let i = 0; i < 5; i += 1) {
      lookups.push(await cluster.findGroupCoordinator({ groupId: `far-${i}` }))
    }
    await flushMicrotasks()

    expect(lookups.every((broker) => !broker.isConnected())).toBe(true)
    expect([...registry.slots.keys()]).toEqual([`${COORDINATOR_TYPES.GROUP}:${GROUP_H}`])
    expect([...registry.transports.values()]).toEqual([bindingH.transport])
    expect(registry.draining.size).toBe(0)
    expect(cluster.brokerPool.getNodeIds().sort()).toEqual(['1', '2'])
  }, 120000)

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

  test('exposes every request method of Broker, group and transaction requests on the coordinator route', () => {
    const brokerMethods = Object.getOwnPropertyNames(Broker.prototype).filter(
      (name) => typeof Object.getOwnPropertyDescriptor(Broker.prototype, name).value === 'function'
    )
    for (const name of CoordinatorBroker.requestMethods()) {
      expect(brokerMethods).toContain(name)
      expect(typeof CoordinatorBroker.prototype[name]).toBe('function')
    }
    for (const name of CoordinatorBroker.COORDINATOR_REQUESTS) {
      expect(CoordinatorBroker.requestMethods()).toContain(name)
    }
    expect(CoordinatorBroker.requestMethods()).toEqual(
      expect.arrayContaining(['metadata', 'fetch', 'produce', 'listOffsets', 'describeConfigs'])
    )
    for (const name of ['connect', 'disconnect', 'isConnected']) {
      expect(typeof CoordinatorBroker.prototype[name]).toBe('function')
    }
  })
})
