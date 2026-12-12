const Cluster = require('../index')
const createEosManager = require('../../producer/eosManager')
const { lookupFailure } = require('../../consumer/share/shareErrorContract')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const Generation = require('../../producer/generation')
const {
  KafkaJSConnectionClosedError,
  KafkaJSConnectionError,
  KafkaJSDeliveryTimeout,
  KafkaJSNumberOfRetriesExceeded,
  LOOKUP_OUTCOMES,
  lookupOutcomeOf,
} = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const NODE = { id: 1, host: '127.0.0.1', port: 9092 }

/**
 * A real cluster, broker pool and connection retriers over one scripted broker.
 * @param {object} retry the cluster's retry options
 * @param {'connectBroker'|'findConnectedBroker'} dial the pool method whose rejections to collect
 * @returns {{ cluster: Cluster, scripted: ScriptedCluster, schedule: Schedule, poolErrors: Error[] }}
 *   `poolErrors` collects what that pool method rejected with
 */
const createCluster = (retry, dial) => {
  const schedule = new Schedule()
  const scripted = new ScriptedCluster({ schedule, nodes: [NODE] })
  scripted.answer('Metadata', () => ({
    brokers: [{ nodeId: NODE.id, host: NODE.host, port: NODE.port, rack: null }],
    controllerId: NODE.id,
    topics: [],
    errorCode: 0,
  }))
  const cluster = new Cluster({
    brokers: [`${NODE.host}:${NODE.port}`],
    clientId: 'coordinator-dial-budget-test',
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
    retry,
    ssl: null,
    sasl: null,
  })
  const poolErrors = []
  const pool = cluster.brokerPool
  const original = pool[dial].bind(pool)
  jest.spyOn(pool, dial).mockImplementation((...args) =>
    original(...args).catch((error) => {
      poolErrors.push(error)
      throw error
    })
  )
  return { cluster, scripted, schedule, poolErrors }
}

/** @param {ScriptedCluster} scripted @returns {number} FindCoordinator requests written */
const findCoordinatorWrites = (scripted) =>
  scripted.requests().filter(({ api }) => api === 'FindCoordinator').length

/**
 * A cached broker whose new connection closes while its ApiVersions request is pending: a
 * retriable `KafkaJSConnectionClosedError`, which the pool's connection retrier spends its
 * retries on.
 * @param {(cluster: Cluster) => Promise<unknown>} lookUp
 * @returns {Promise<{ error: Error, scripted: ScriptedCluster, poolErrors: Error[], cluster: Cluster }>}
 */
const closeDuringSetup = async (lookUp) => {
  const harness = createCluster({ retries: 0, initialRetryTime: 1 }, 'connectBroker')
  const { cluster, scripted, schedule } = harness
  await cluster.connect()
  await cluster.refreshMetadata()
  for (const socket of scripted.sockets()) {
    socket.emit('end')
    socket.destroy()
  }
  await new Promise(setImmediate)

  const setup = schedule.hold({ api: 'ApiVersions' })
  const pending = lookUp(cluster).catch((error) => error)
  await setup.arrived()
  const [socket] = scripted.sockets().filter((candidate) => !candidate.destroyed)
  socket.emit('end')
  socket.destroy()
  return { ...harness, error: await pending }
}

/**
 * A seed-only cluster whose dial is refused and whose seed selection reaches
 * `retry.maxTotalTime` before its next try.
 * @param {(cluster: Cluster) => Promise<unknown>} lookUp
 * @returns {Promise<{ error: Error, scripted: ScriptedCluster, poolErrors: Error[], cluster: Cluster }>}
 */
const refuseSeed = async (lookUp) => {
  const harness = createCluster(
    { retries: 1, initialRetryTime: 100, factor: 0, maxTotalTime: 50 },
    'findConnectedBroker'
  )
  harness.scripted.down(NODE.id)
  return { ...harness, error: await lookUp(harness.cluster).catch((error) => error) }
}

const viaRegistry = (cluster) =>
  cluster.findGroupCoordinator({ groupId: 'group-a', coordinatorType: COORDINATOR_TYPES.GROUP })

const viaMetadataHelper = (cluster) =>
  cluster.findGroupCoordinatorMetadata({
    groupId: 'txn-a',
    coordinatorType: COORDINATOR_TYPES.TRANSACTION,
  })

describe('Cluster > a coordinator lookup whose connection setup spent its budget', () => {
  const clusters = []

  afterEach(async () => {
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  test('through the coordinator registry, a cached broker whose setup retries were spent on a closed connection ends the lookup as unavailable with its own error, writing no FindCoordinator', async () => {
    const { cluster, scripted, poolErrors, error } = await closeDuringSetup(viaRegistry)
    clusters.push(cluster)

    const [spent] = poolErrors
    expect(spent).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(spent.cause).toBeInstanceOf(KafkaJSConnectionClosedError)
    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(error).not.toBe(spent)
    expect(error.cause).toBe(spent.cause)
    expect(error.retryCount).toBe(spent.retryCount)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.UNAVAILABLE)
    expect(lookupOutcomeOf(spent)).toBeNull()
    expect(findCoordinatorWrites(scripted)).toBe(0)
    expect(lookupFailure(error).action).toBe('coordinator')
    expect(createEosManager.isDiscoveryExhausted(error)).toBe(true)
  })

  test('the metadata helper rejects with the setup retrier error itself, unmarked, writing no FindCoordinator', async () => {
    const { cluster, scripted, poolErrors, error } = await closeDuringSetup(viaMetadataHelper)
    clusters.push(cluster)

    expect(error).toBe(poolErrors[0])
    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(lookupOutcomeOf(error)).toBeNull()
    expect(findCoordinatorWrites(scripted)).toBe(0)
  })

  test('through the coordinator registry, a seed whose dial reached retry.maxTotalTime ends the lookup at its deadline with its own error, writing no FindCoordinator', async () => {
    const { cluster, scripted, poolErrors, error } = await refuseSeed(viaRegistry)
    clusters.push(cluster)

    const [timedOut] = poolErrors
    expect(timedOut).toBeInstanceOf(KafkaJSDeliveryTimeout)
    expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
    expect(error).not.toBe(timedOut)
    expect(error.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.DEADLINE)
    expect(lookupOutcomeOf(timedOut)).toBeNull()
    expect(findCoordinatorWrites(scripted)).toBe(0)
    expect(lookupFailure(error).action).toBe('coordinator')
    expect(createEosManager.isDiscoveryExhausted(error)).toBe(true)
  })

  test('the metadata helper rejects with the seed deadline error itself, unmarked, writing no FindCoordinator', async () => {
    const { cluster, scripted, poolErrors, error } = await refuseSeed(viaMetadataHelper)
    clusters.push(cluster)

    expect(error).toBe(poolErrors[0])
    expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
    expect(lookupOutcomeOf(error)).toBeNull()
    expect(findCoordinatorWrites(scripted)).toBe(0)
  })
})

describe('Cluster > a coordinator lookup whose lifecycle closed before it started', () => {
  afterEach(() => jest.restoreAllMocks())

  test.each([
    ['a deadline', () => new KafkaJSDeliveryTimeout('closed', { cause: new Error('closing') })],
    [
      'a spent retry budget',
      () =>
        new KafkaJSNumberOfRetriesExceeded(new Error('closing'), { retryCount: 1, retryTime: 1 }),
    ],
  ])(
    'rejects with the close error, %s, itself and leaves it unmarked for every other holder',
    async (_kind, closeError) => {
      const { cluster, scripted } = createCluster(
        { retries: 1, initialRetryTime: 1 },
        'connectBroker'
      )
      const fence = new Generation()
      const closed = closeError()
      fence.close(closed)

      const error = await cluster
        .findGroupCoordinator({ groupId: 'group-a', fence })
        .catch((thrown) => thrown)

      expect(error).toBe(closed)
      expect(lookupOutcomeOf(closed)).toBeNull()
      expect(findCoordinatorWrites(scripted)).toBe(0)
    }
  )
})
