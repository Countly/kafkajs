const Cluster = require('../index')
const OrdinaryTopology = require('../ordinaryTopology')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const GROUP_G = 'group-G'
const GROUP_H = 'group-H'
const NODES = [
  { id: 1, host: HOST, port: 9092 },
  { id: 2, host: HOST, port: 9093 },
  { id: 3, host: HOST, port: 9094 },
]

/** @returns {object} the Metadata row of `nodeId` at `port`, in `rack` */
const row = (nodeId, port, rack = null) => ({ nodeId, host: HOST, port, rack })

describe('Cluster > ordinary topology', () => {
  const clusters = []

  afterEach(async () => {
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted peers. Metadata names the rows in `state.image` and
   * FindCoordinator answers `state.coordinators[key]`; a test may change both at any time.
   */
  const open = ({ nodes = NODES, brokers = [`${HOST}:9092`], retries = 0 } = {}) => {
    const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes })
    const state = { image: [], coordinators: {} }
    scripted.answer('Metadata', () => ({
      brokers: state.image,
      controllerId: state.image.length > 0 ? state.image[0].nodeId : -1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const [key] = coordinatorKeys
      const { nodeId, port } = state.coordinators[key]
      return {
        throttleTime: 0,
        coordinators: [{ key, nodeId, host: HOST, port, errorCode: 0, errorMessage: '' }],
      }
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
    const cluster = new Cluster({
      brokers,
      clientId: 'ordinary-topology-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 1,
      retry: { retries, initialRetryTime: 1, maxRetryTime: 1 },
    })
    clusters.push(cluster)
    return { scripted, cluster, state }
  }

  /** @returns {Promise<object>} a group coordinator lease on `key`, resolved */
  const leaseOn = async (cluster, key) => {
    const lease = cluster.acquireCoordinatorLease({ coordinatorType: COORDINATOR_TYPES.GROUP, key })
    await cluster.resolveCoordinator(lease)
    return lease
  }

  test.each(['old node present', 'old node absent'])(
    '%s: R1→R2 updates placement on same ordinary handle across equal-address answer; G migrates, last owner retires old coordinator',
    async (mode) => {
      const { scripted, cluster, state } = open()
      state.image = [row(1, 9092, 'R1'), row(2, 9093, 'R1'), row(3, 9094, 'R1')]
      state.coordinators = {
        [GROUP_G]: { nodeId: 2, port: 9093 },
        [GROUP_H]: { nodeId: 2, port: 9093 },
      }
      await cluster.connect()
      await cluster.refreshMetadata()
      const handle = await cluster.findBroker({ nodeId: 1 })
      const dials = scripted.socketsOpenedTo({ host: HOST, port: 9092 })
      const leaseG = await leaseOn(cluster, GROUP_G)
      const leaseH = await leaseOn(cluster, GROUP_H)
      const { transports } = cluster.coordinatorRegistry
      const [old] = transports.values()
      expect(transports.size).toBe(1)
      expect(old).toMatchObject({ nodeId: 2, port: 9093 })

      // R2: node 1 answers at the same address in another rack.
      state.image = [
        row(1, 9092, 'R2'),
        ...(mode === 'old node present' ? [row(2, 9093, 'R1')] : []),
        row(3, 9094, 'R1'),
      ]
      await cluster.refreshMetadata()
      expect(cluster.brokerPool.brokers[1]).toBe(handle)
      expect(handle.isConnected()).toBe(true)
      expect(cluster.rackOf(1)).toBe('R2')
      expect(cluster.hasNode(2)).toBe(mode === 'old node present')

      // G migrates to node 3; H still owns the old coordinator and keeps using it.
      state.coordinators[GROUP_G] = { nodeId: 3, port: 9094 }
      await expect(cluster.resolveCoordinator(leaseG, { force: true })).resolves.toMatchObject({
        nodeId: 3,
        port: 9094,
      })
      expect(old.retired).toBe(false)
      await cluster.sendToCoordinator(leaseH, (broker) =>
        broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'member-h' })
      )

      // The last owner's release retires the old coordinator.
      leaseH.release()
      expect(old.retired).toBe(true)
      expect([...transports.values()].map(({ nodeId }) => nodeId)).toEqual([3])
      expect(
        scripted
          .requests()
          .filter(({ api }) => api === 'Heartbeat')
          .map(({ node, fields }) => [fields.groupId, node])
      ).toEqual([[GROUP_H, 2]])
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 })).toBe(dials)
      leaseG.release()
    }
  )

  test('the first image detaches the bootstrap broker at its own address and retires it once', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.connect()
    const bootstrap = cluster.brokerPool.seedBroker
    const retire = jest.spyOn(bootstrap, 'retire')

    await cluster.refreshMetadata()
    await cluster.refreshMetadata()

    expect(cluster.brokerPool.seedBroker).toBeUndefined()
    expect(Object.values(cluster.brokerPool.brokers)).not.toContain(bootstrap)
    expect(bootstrap.retired).toBe(true)
    expect(retire).toHaveBeenCalledTimes(1)
    // Node 1 dials its own connection to the address the bootstrap broker used.
    const node1 = await cluster.findBroker({ nodeId: 1 })
    expect(node1).toBe(cluster.brokerPool.brokers[1])
    expect(node1.isConnected()).toBe(true)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 })).toBe(2)
  })

  test('an image that names no broker keeps the bootstrap broker, the table and the revision', async () => {
    const { cluster, state } = open()
    await cluster.connect()
    const bootstrap = cluster.brokerPool.seedBroker
    const { topology } = cluster.brokerPool

    await cluster.refreshMetadata()
    expect(cluster.brokerPool.seedBroker).toBe(bootstrap)
    expect(bootstrap.isConnected()).toBe(true)
    expect(cluster.brokerPool.brokers).toEqual({})
    expect(topology.revision).toBe(0)

    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.refreshMetadata()
    const table = { ...cluster.brokerPool.brokers }
    const { revision } = topology

    state.image = []
    await cluster.refreshMetadata()
    expect(cluster.brokerPool.brokers).toEqual(table)
    expect(cluster.brokerPool.brokers[1]).toBe(table[1])
    expect(topology.revision).toBe(revision)
    expect(cluster.brokerPool.seedBroker).toBeUndefined()
  })

  test('a dynamic seed list is read for each bootstrap broker, and a refused seed rotates to the next', async () => {
    let seeds = [`${HOST}:9092`, `${HOST}:9093`]
    const brokers = jest.fn(async () => seeds)
    const { scripted, cluster, state } = open({ brokers, retries: 1 })
    state.image = [row(2, 9093)]
    scripted.down(1)

    await cluster.connect()
    expect(cluster.brokerPool.seedBroker.connectionPool.port).toBe(9093)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 })).toBe(1)
    expect(brokers).toHaveBeenCalledTimes(2)

    await cluster.refreshMetadata()
    expect(cluster.brokerPool.seedBroker).toBeUndefined()

    seeds = [`${HOST}:9094`]
    await cluster.brokerPool.rebootstrap('required')
    expect(brokers).toHaveBeenCalledTimes(3)
    expect(cluster.brokerPool.seedBroker.connectionPool.port).toBe(9094)
    expect(cluster.brokerPool.brokers).toEqual({})
  })

  test('a sole broker at the bootstrap address serves every later refresh on its own connection', async () => {
    const { scripted, cluster, state } = open({ nodes: NODES.slice(0, 1) })
    state.image = [row(1, 9092)]
    await cluster.connect()
    await cluster.refreshMetadata()
    expect(cluster.brokerPool.seedBroker).toBeUndefined()
    expect(Object.keys(cluster.brokerPool.brokers)).toEqual(['1'])

    await cluster.refreshMetadata()
    await cluster.refreshMetadata()

    const node1 = cluster.brokerPool.brokers[1]
    expect(node1.isConnected()).toBe(true)
    expect(cluster.isConnected()).toBe(true)
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 })).toBe(2)
    expect(
      scripted
        .requests()
        .filter(({ api }) => api === 'Metadata')
        .map(({ generation }) => generation)
    ).toEqual([1, 2, 2])
  })

  test('a failure from the old handle of a moved broker removes nothing', async () => {
    const { cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    await cluster.connect()
    await cluster.refreshMetadata()
    await cluster.findBroker({ nodeId: 1 })
    const old = await cluster.findBroker({ nodeId: 2 })
    const source = { broker: old, generation: old.connectionPool.generation }

    state.image = [row(1, 9092), row(2, 9096)]
    await cluster.refreshMetadata()
    const moved = cluster.brokerPool.brokers[2]
    const { revision } = cluster.brokerPool.topology
    expect(moved).not.toBe(old)
    expect(old.retired).toBe(true)

    cluster.removeBroker({ host: HOST, port: 9093, source })
    cluster.removeBroker({ host: HOST, port: 9093 })

    expect(cluster.brokerPool.brokers[2]).toBe(moved)
    expect(moved.connectionPool.port).toBe(9096)
    expect(cluster.brokerPool.topology.revision).toBe(revision)
  })

  test('a hint from before a rebootstrap neither fills the table nor diverts discovery from the bootstrap broker', async () => {
    const { scripted, cluster, state } = open({
      nodes: [...NODES, { id: 4, host: HOST, port: 9095 }],
    })
    state.image = [row(1, 9092), row(2, 9093)]
    scripted.down(4)
    await cluster.connect()
    await cluster.refreshMetadata()
    await cluster.brokerPool.rebootstrap('required')
    const { topology } = cluster.brokerPool
    const { revision } = topology

    // A Produce answer written before the rebootstrap names node 2 at an address that is down.
    await cluster.brokerPool.applyNodeEndpoints([row(2, 9095)])
    expect(cluster.brokerPool.brokers).toEqual({})
    expect(topology.revision).toBe(revision)
    expect(cluster.brokerPool.seedBroker).toBeDefined()

    await cluster.refreshMetadata()
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9095 })).toBe(0)
    expect(cluster.brokerPool.seedBroker).toBeUndefined()
    expect(cluster.brokerPool.brokers[2].connectionPool.port).toBe(9093)
  })

  test('an image that names one id twice keeps the first row for the handle and the setup state', () => {
    const { cluster } = open()
    const pool = cluster.brokerPool

    pool.publishOrdinary([row(1, 9092), row(1, 9099), row(2, 9093)])

    expect(pool.brokers[1].connectionPool.port).toBe(9092)
    expect([...pool.setupMetadataEndpoints]).toEqual([
      ['1', `${HOST}:9092`],
      ['2', `${HOST}:9093`],
    ])
  })

  test('a table or bootstrap broker installed through the pool goes through its owners', () => {
    const { cluster } = open()
    const pool = cluster.brokerPool
    const table = {}
    const { revision } = pool.topology
    const { epoch } = pool.bootstrap
    const stand = { retire: async () => {} }

    pool.brokers = table
    pool.seedBroker = stand
    pool.seedBroker = stand

    expect(pool.topology.brokers).toBe(table)
    expect(pool.topology.revision).toBe(revision + 1)
    expect(pool.bootstrap.epoch).toBe(epoch + 1)
    expect(pool.seedBroker).toBe(stand)

    pool.seedBroker = undefined
    expect(pool.bootstrap.epoch).toBe(epoch + 2)
    expect(pool.seedBroker).toBeUndefined()
  })

  test('a rack-only change keeps every handle and the revision, and a move advances the revision once', async () => {
    const { cluster, state } = open()
    state.image = [row(1, 9092, 'a'), row(2, 9093, 'a')]
    await cluster.connect()
    await cluster.refreshMetadata()
    const { topology } = cluster.brokerPool
    const table = { ...cluster.brokerPool.brokers }
    const { revision } = topology

    state.image = [row(1, 9092, 'b'), row(2, 9093, null)]
    await cluster.refreshMetadata()
    expect(cluster.brokerPool.brokers).toEqual(table)
    expect(cluster.brokerPool.brokers[1]).toBe(table[1])
    expect(cluster.brokerPool.brokers[2]).toBe(table[2])
    expect([cluster.rackOf(1), cluster.rackOf(2)]).toEqual(['b', undefined])
    expect(topology.revision).toBe(revision)

    state.image = [row(1, 9092, 'b'), row(2, 9096, null)]
    await cluster.refreshMetadata()
    expect(cluster.brokerPool.brokers[1]).toBe(table[1])
    expect(cluster.brokerPool.brokers[2]).not.toBe(table[2])
    expect(topology.revision).toBe(revision + 1)
  })
})

describe('OrdinaryTopology', () => {
  /** @returns {object} an unconnected handle double carrying the address it was built for */
  const create = jest.fn(({ nodeId, host, port }) => ({ nodeId, connectionPool: { host, port } }))

  beforeEach(() => create.mockClear())

  test('rows repeated under one id keep the first, and an omitted id is detached', () => {
    const topology = new OrdinaryTopology()
    topology.publish([row(1, 9092, 'a'), row(2, 9093)], create)
    const [first, second] = [topology.brokers[1], topology.brokers[2]]

    const detached = topology.publish([row(1, 9092, 'b'), row(1, 9099, 'c')], create)

    expect(detached).toEqual([second])
    expect(topology.brokers).toEqual({ 1: first })
    expect(topology.rackOf(1)).toBe('b')
    expect(topology.rackOf(2)).toBeUndefined()
    expect(create).toHaveBeenCalledTimes(2)
  })

  test('an image that names no broker detaches nothing and keeps the revision', () => {
    const topology = new OrdinaryTopology()
    topology.publish([row(1, 9092, 'a'), row(2, 9093)], create)
    const table = { ...topology.brokers }
    const { revision } = topology

    expect(topology.publish([], create)).toEqual([])

    expect(topology.brokers).toEqual(table)
    expect(topology.rackOf(1)).toBe('a')
    expect(topology.revision).toBe(revision)
    expect(create).toHaveBeenCalledTimes(2)
  })

  test('distinct keeps the first row of every id in image order', () => {
    expect(OrdinaryTopology.distinct([row(2, 9093), row(1, 9092), row(2, 9099)])).toEqual([
      row(2, 9093),
      row(1, 9092),
    ])
  })

  test('adopt installs a table as new membership, dropping racks and advancing the revision', () => {
    const topology = new OrdinaryTopology()
    topology.publish([row(1, 9092, 'a')], create)
    const { revision } = topology
    const table = { 5: { nodeId: 5, connectionPool: { host: HOST, port: 9095 } } }

    topology.adopt(table)

    expect(topology.brokers).toBe(table)
    expect(topology.rackOf(5)).toBeUndefined()
    expect(topology.racks.size).toBe(0)
    expect(topology.revision).toBe(revision + 1)
  })

  test('remove drops a handle under every id that holds it, and clear hands back the rest', () => {
    const topology = new OrdinaryTopology()
    topology.publish([row(1, 9092), row(2, 9093)], create)
    const [first, second] = [topology.brokers[1], topology.brokers[2]]
    topology.brokers[7] = first
    const { revision } = topology

    topology.remove(first)

    expect(topology.brokers).toEqual({ 2: second })
    expect(topology.revision).toBe(revision + 2)
    expect(topology.clear()).toEqual([second])
    expect(topology.brokers).toEqual({})
    expect(topology.clear()).toEqual([])
    expect(topology.revision).toBe(revision + 3)
  })
})
