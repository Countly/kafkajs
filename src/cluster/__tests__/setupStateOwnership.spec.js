const Cluster = require('../index')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { ConnectionSetupPolicy } = require('../../network/connectionSetup')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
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
    await pool.applyNodeEndpoints([row(2, 9093)])
    expect(listener).not.toHaveBeenCalled()
    await pool.applyNodeEndpoints([row(1, 9094)])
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
})
