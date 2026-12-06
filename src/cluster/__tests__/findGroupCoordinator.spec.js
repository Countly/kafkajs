const Cluster = require('../index')
const Broker = require('../../broker')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSConnectionError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSProtocolError,
} = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const GROUP = 'group-G'

const illegalSaslState = () =>
  new KafkaJSProtocolError({
    type: 'ILLEGAL_SASL_STATE',
    code: 34,
    message: 'Request is not valid given the current SASL state',
    retriable: false,
  })

describe('Cluster > findGroupCoordinator', () => {
  const clusters = []
  let scripted
  let destination

  const start = async ({ retries = 0 } = {}) => {
    const cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'find-group-coordinator-test',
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
      retry: { retries, initialRetryTime: 1 },
      sasl: null,
      ssl: null,
      instrumentationEmitter: null,
    })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()
    return cluster
  }

  const findCoordinatorRequests = () =>
    scripted.requests().filter(({ api }) => api === 'FindCoordinator')

  beforeEach(() => {
    destination = { nodeId: 2, port: 9093 }
    scripted = new ScriptedCluster({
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
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      throttleTime: 0,
      coordinators: [
        { key: coordinatorKeys[0], host: HOST, errorCode: 0, errorMessage: '', ...destination },
      ],
    }))
  })

  afterEach(async () => {
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  test('finds the group coordinator at the address FindCoordinator answered', async () => {
    const cluster = await start()

    const broker = await cluster.findGroupCoordinator({ groupId: GROUP })

    expect(findCoordinatorRequests().pop().fields).toMatchObject({
      keyType: COORDINATOR_TYPES.GROUP,
      coordinatorKeys: [GROUP],
    })
    expect(broker).toMatchObject({ nodeId: 2, host: HOST, port: 9093 })
    expect(broker).not.toBe(cluster.brokerPool.brokers[2])
  })

  test('finds the transaction coordinator with the transaction key type', async () => {
    const cluster = await start()

    const broker = await cluster.findGroupCoordinator({
      groupId: 'txn-T',
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
    })

    expect(findCoordinatorRequests().pop().fields).toMatchObject({
      keyType: COORDINATOR_TYPES.TRANSACTION,
      coordinatorKeys: ['txn-T'],
    })
    expect(broker).toMatchObject({ nodeId: 2, port: 9093 })
  })

  test('reaches a coordinator Metadata does not list without adding it to the broker table', async () => {
    destination = { nodeId: 101, port: 19092 }
    const cluster = await start()

    const broker = await cluster.findGroupCoordinator({ groupId: GROUP })

    expect(broker).toMatchObject({ nodeId: 101, port: 19092 })
    expect(scripted.sockets().length).toBeGreaterThan(0)
    expect(cluster.brokerPool.hasNode(101)).toBe(false)
    expect(cluster.brokerPool.getNodeIds().sort()).toEqual(['1', '2'])
  })

  // The coordinator is a node Metadata does not list, so its port counts only coordinator setup
  // dials, never an ordinary FindCoordinator peer.
  test('retries a refused coordinator setup under the client retry policy, one setup try per attempt', async () => {
    destination = { nodeId: 101, port: 19092 }
    const cluster = await start({ retries: 1 })
    const dialsBefore = scripted.socketsOpenedTo({ host: HOST, port: 19092 })
    scripted.down(101)
    let answers = 0
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      answers += 1
      if (answers === 2) scripted.up(101)
      return {
        throttleTime: 0,
        coordinators: [
          { key: coordinatorKeys[0], host: HOST, errorCode: 0, errorMessage: '', ...destination },
        ],
      }
    })

    const broker = await cluster.findGroupCoordinator({ groupId: GROUP })

    expect(broker).toMatchObject({ nodeId: 101, port: 19092 })
    expect(findCoordinatorRequests()).toHaveLength(2)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 19092 })).toBe(dialsBefore + 2)
  })

  test('a coordinator that stays refused spends the retries with one FindCoordinator and one setup try each', async () => {
    destination = { nodeId: 101, port: 19092 }
    const cluster = await start({ retries: 2 })
    const dialsBefore = scripted.socketsOpenedTo({ host: HOST, port: 19092 })
    scripted.down(101)

    const error = await cluster.findGroupCoordinator({ groupId: GROUP }).catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(error.retryCount).toBe(2)
    expect(findCoordinatorRequests()).toHaveLength(3)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 19092 })).toBe(dialsBefore + 3)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('a failing close after ILLEGAL_SASL_STATE on coordinator setup leaves the SASL failure as the outcome', async () => {
    const cluster = await start()
    const closeFailure = new KafkaJSConnectionError('close failed')
    const connect = Broker.prototype.connect
    jest.spyOn(Broker.prototype, 'connect').mockImplementation(function (...args) {
      if (this.connectionPool.role === 'coordinator') return Promise.reject(illegalSaslState())
      return connect.apply(this, args)
    })
    const disconnect = Broker.prototype.disconnect
    const closes = jest.spyOn(Broker.prototype, 'disconnect').mockImplementation(function (...a) {
      if (this.connectionPool.role === 'coordinator') return Promise.reject(closeFailure)
      return disconnect.apply(this, a)
    })

    const error = await cluster.findGroupCoordinator({ groupId: GROUP }).catch((e) => e)

    expect(closes).toHaveBeenCalled()
    expect(error).not.toBe(closeFailure)
    expect(error.cause).toMatchObject({ type: 'ILLEGAL_SASL_STATE', code: 34, retriable: true })
  })

  test('a failing close after ILLEGAL_SASL_STATE on an ordinary broker setup leaves the SASL failure as the outcome', async () => {
    const cluster = await start()
    const ordinary = cluster.brokerPool.brokers[2]
    await ordinary.disconnect()
    const closeFailure = new KafkaJSConnectionError('close failed')
    jest.spyOn(ordinary, 'connect').mockRejectedValue(illegalSaslState())
    const closes = jest.spyOn(ordinary, 'disconnect').mockRejectedValue(closeFailure)

    const error = await cluster.findBroker({ nodeId: 2 }).catch((e) => e)

    expect(closes).toHaveBeenCalled()
    expect(error).not.toBe(closeFailure)
    expect(error.cause ?? error).toMatchObject({ type: 'ILLEGAL_SASL_STATE', code: 34 })
  })
})
