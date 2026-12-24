const Cluster = require('../index')
const BrokerPool = require('../brokerPool')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { ConnectionSetupPolicy } = require('../../network/connectionSetup')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { hintEndpoints } = require('../../../testHelpers/leaderHint')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const GROUP = 'group-G'
const NODES = [
  { id: 1, host: HOST, port: 9092 },
  { id: 2, host: HOST, port: 9093 },
]

/** @returns {object} the Metadata row of `nodeId` at `port` */
const row = (nodeId, port) => ({ nodeId, host: HOST, port, rack: null })

/** @returns {Promise<void>} resolves once `predicate` holds; fails after about one second */
const until = async (predicate) => {
  for (let n = 0; n < 100 && !predicate(); n++) {
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  expect(predicate()).toBe(true)
}

describe('Cluster > setup state ownership', () => {
  const clusters = []

  afterEach(async () => {
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted peers whose first failure waits 60 s and whose failure state is
   * kept 120 s after the last failure. Metadata names `state.image`; FindCoordinator answers
   * `state.coordinator`.
   */
  const open = () => {
    const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes: NODES })
    const state = { image: [], coordinator: null }
    scripted.answer('Metadata', () => ({
      brokers: state.image,
      controllerId: state.image.length > 0 ? state.image[0].nodeId : -1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const [key] = coordinatorKeys
      const { nodeId, port } = state.coordinator
      return {
        throttleTime: 0,
        coordinators: [{ key, nodeId, host: HOST, port, errorCode: 0, errorMessage: '' }],
      }
    })
    const cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'setup-state-ownership-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 1,
      setupPolicy: ConnectionSetupPolicy.resolve(
        { reconnectBackoff: 60000, reconnectBackoffMax: 120000 },
        () => 0.5
      ),
      retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
    })
    clusters.push(cluster)
    return { scripted, cluster, state }
  }

  test('a departed ordinary address keeps its backoff, and a coordinator at that address waits for it', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.connect()
    await cluster.refreshMetadata()
    const address = `${HOST}:9093`
    const states = cluster.brokerPool.setupStates

    scripted.down(2)
    const departed = cluster.brokerPool.brokers[2]
    // The shuffle puts node 2 first; the refresh after the failure must still try node 1 first.
    const random = jest.spyOn(Math, 'random').mockReturnValue(0)
    await expect(cluster.findBroker({ nodeId: 2 })).rejects.toThrow()
    random.mockRestore()
    expect(states.state(address, states.now()).failures).toBe(1)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)

    // Node 2 leaves the image: its handle closes, and its address is no longer referenced.
    state.image = [row(1, 9092)]
    await cluster.refreshMetadata()
    expect(departed.retired).toBe(true)
    await until(() => !states.refs.has(address))
    // On the states' own clock; waitMs is measured against `retryAt`, which that clock produced.
    const kept = states.state(address, states.now())
    expect(kept.failures).toBe(1)
    expect(kept.waitMs).toBeGreaterThan(50000)
    expect(kept.waitMs).toBeLessThanOrEqual(60000)

    // A coordinator answer names the same address: its transport shares the backoff and waits.
    scripted.up(2)
    state.coordinator = { nodeId: 2, port: 9093 }
    const lease = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP,
    })
    const resolving = cluster.resolveCoordinator(lease).catch((error) => error)
    const { transports } = cluster.coordinatorRegistry
    await until(
      () => transports.size === 1 && [...transports.values()][0].pool.pool[0].setupAttempt != null
    )
    const [transport] = transports.values()
    expect(transport.pool.setupStates).toBe(states)
    expect(transport.pool.pool[0].setupAttempt.waitMs()).toBeGreaterThan(50000)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)

    lease.release()
    await cluster.disconnect({ drainTimeout: 0 })
    await resolving
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)
  })

  test('telemetry candidates are the connected ordinary brokers, else the connected bootstrap address, and an ordinary publication tells the telemetry owner', async () => {
    const { cluster, state } = open()
    const pool = cluster.brokerPool
    const listener = jest.fn()
    pool.telemetryAdvertisementListener = listener
    await cluster.connect()
    expect(pool.seedBroker.isConnected()).toBe(true)
    expect(pool.telemetryCandidates().map(({ nodeId, port }) => [nodeId, port])).toEqual([
      [null, 9092],
    ])
    listener.mockClear()

    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.refreshMetadata()
    expect(listener).toHaveBeenCalledTimes(1)
    expect(pool.telemetryCandidates()).toEqual([])

    await cluster.findBroker({ nodeId: 2 })
    expect(pool.telemetryCandidates().map(({ nodeId, port }) => [nodeId, port])).toEqual([
      [2, 9093],
    ])

    // An image that changes no handle publishes nothing new for telemetry to reconsider.
    listener.mockClear()
    expect(hintEndpoints(pool, [row(2, 9093)])).toBe(1)
    expect(listener).not.toHaveBeenCalled()
    expect(hintEndpoints(pool, [row(1, 9094)])).toBe(1)
    expect(listener).toHaveBeenCalledTimes(1)
  })

  test('after an image whose brokers are all unconnected, connect warms an ordinary broker and opens no bootstrap socket', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.connect()
    await cluster.refreshMetadata()
    const pool = cluster.brokerPool
    expect(pool.seedBroker).toBeUndefined()
    expect(Object.values(pool.brokers).some((broker) => broker.isConnected())).toBe(false)
    expect(cluster.isConnected()).toBe(false)

    await cluster.connect()

    expect(pool.seedBroker).toBeUndefined()
    expect(Object.values(pool.brokers).filter((broker) => broker.isConnected())).toHaveLength(1)
    expect(cluster.isConnected()).toBe(true)
    expect(scripted.sockets()).toHaveLength(2)
  })

  test('withBroker tries a broker it can dial now before one in setup backoff', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.connect()
    await cluster.refreshMetadata()

    scripted.down(2)
    // The shuffle puts node 2 first for every pass below.
    jest.spyOn(Math, 'random').mockReturnValue(0)
    await expect(cluster.findBroker({ nodeId: 2 })).rejects.toThrow()
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)

    const callback = jest.fn(async ({ nodeId }) => nodeId)
    await expect(cluster.brokerPool.withBroker(callback)).resolves.toBe('1')
    expect(callback).toHaveBeenCalledTimes(1)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)
  })
})

describe('BrokerPool > discoveryOrder', () => {
  afterEach(() => jest.restoreAllMocks())

  /**
   * Runs `discoveryOrder` over nodes 1, 2 and 3 at `host:<nodeId>`; node `bare` has no connection
   * pool. `random` fixes the shuffle: 0 gives ['2', '3', '1'] and 0.99 keeps ['1', '2', '3'].
   * @returns {string[]}
   */
  const order = ({ waits = null, random, bare = null }) => {
    jest.spyOn(Math, 'random').mockReturnValue(random)
    const brokers = {}
    for (const nodeId of ['1', '2', '3']) {
      brokers[nodeId] =
        nodeId === bare ? {} : { connectionPool: { brokerAddress: `host:${nodeId}` } }
    }
    const setupStates = waits && {
      now: () => 1000,
      state: (address, now) => {
        expect(now).toBe(1000)
        return { waitMs: waits[address] ?? 0 }
      },
    }
    return BrokerPool.prototype.discoveryOrder.call({
      brokers,
      setupStates,
      isSilent: () => false,
    })
  }

  test('without setup states the order is the shuffle', () => {
    expect(order({ random: 0 })).toEqual(['2', '3', '1'])
    expect(order({ random: 0.99 })).toEqual(['1', '2', '3'])
  })

  test('when every broker is in backoff the shortest wait comes first', () => {
    const waits = { 'host:1': 300, 'host:2': 100, 'host:3': 200 }
    expect(order({ waits, random: 0 })).toEqual(['2', '3', '1'])
    expect(order({ waits, random: 0.99 })).toEqual(['2', '3', '1'])
  })

  test('brokers with equal waits keep the shuffle order, and one without a connection pool waits 0', () => {
    const waits = { 'host:3': 500 }
    expect(order({ waits, random: 0 })).toEqual(['2', '1', '3'])
    expect(order({ waits, random: 0.99 })).toEqual(['1', '2', '3'])
    expect(order({ waits: { 'host:1': 500 }, random: 0.99, bare: '1' })).toEqual(['1', '2', '3'])
  })
})
