const Cluster = require('../index')
const OrdinaryTopology = require('../ordinaryTopology')
const MetadataRequests = require('../metadataRequests')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSMetadataNotLoaded,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSRequestTimeoutError,
  KafkaJSTimeout,
} = require('../../errors')
const Generation = require('../../producer/generation')
const { runWithDeadline } = require('../../admin/deadline')
const { ON_WRITE } = require('../../broker/privateOptions')
const DEFAULT_RETRY = require('../../retry/defaults')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const apiKeys = require('../../protocol/requests/apiKeys')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')
const { publishHint } = require('../../../testHelpers/leaderHint')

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

const NO_TOPIC_ID = '00000000-0000-0000-0000-000000000000'

/**
 * @param {string} name
 * @param {{ topicId: string, leaderId: number, leaderEpoch: number, partitionErrorCode?: number }|{ errorCode: number }} [topic]
 *   absent: unknown; with only an `errorCode`: refused with it; `partitionErrorCode` is the error
 *   of its one partition
 * @returns {object} the Metadata answer row of one topic with one partition
 */
const topicRow = (name, topic) =>
  topic && !topic.errorCode
    ? {
        errorCode: 0,
        name,
        topicId: topic.topicId,
        isInternal: false,
        topicAuthorizedOperations: -2147483648,
        partitions: [
          {
            errorCode: topic.partitionErrorCode ?? 0,
            partitionIndex: 0,
            leaderId: topic.leaderId,
            leaderEpoch: topic.leaderEpoch,
            replicas: [topic.leaderId],
            isr: [topic.leaderId],
            offlineReplicas: [],
          },
        ],
      }
    : {
        errorCode: topic?.errorCode ?? 3,
        name,
        topicId: NO_TOPIC_ID,
        isInternal: false,
        topicAuthorizedOperations: -2147483648,
        partitions: [],
      }

/** Lets the scripted sockets, which answer on `setImmediate`, run a few turns. */
const turns = async (count = 5) => {
  for (let i = 0; i < count; i += 1) await new Promise((resolve) => setImmediate(resolve))
}

describe('Cluster > ordinary topology', () => {
  const clusters = []

  afterEach(async () => {
    jest.useRealTimers()
    jest.restoreAllMocks()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted peers. Metadata names the rows in `state.image` and the asked
   * topics of `state.topics` (every one for an all-topics request), and FindCoordinator answers
   * `state.coordinators[key]`; a test may change them at any time. A Metadata answer is built
   * when its request arrives, so a held reply keeps the image of that moment.
   */
  const open = ({ nodes = NODES, brokers = [`${HOST}:9092`], retries = 0, options = {} } = {}) => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({ schedule, nodes })
    const state = { image: [], coordinators: {}, topics: {} }
    scripted.answer('Metadata', ({ topics }) => ({
      brokers: state.image,
      controllerId: state.image.length > 0 ? state.image[0].nodeId : -1,
      topics: (topics ?? Object.keys(state.topics).map((name) => ({ name }))).map(({ name }) =>
        topicRow(name, state.topics[name])
      ),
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
      ...options,
    })
    clusters.push(cluster)
    return { scripted, schedule, cluster, state }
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

  describe('a silent broker that keeps only its fetch connection open', () => {
    const TOPIC = 'topic-s'

    /**
     * Node 1 is the only connected broker, on its fetch connection alone, and every later setup of
     * a connection to it ends without an answer. Discovery tries it first.
     * @param {object[]} image
     * @param {object} [options] the cluster's
     */
    const silence = async (image, options) => {
      const opened = open({ options })
      const { schedule, cluster, state } = opened
      state.image = image
      state.topics = { [TOPIC]: { topicId: NO_TOPIC_ID, leaderId: 1, leaderEpoch: 1 } }
      await cluster.connect()
      await cluster.refreshMetadata()
      const silent = await cluster.findBroker({ nodeId: 1, apiKey: apiKeys.Fetch })
      expect(silent.isConnected()).toBe(true)
      expect(silent.isConnected({ apiKey: apiKeys.Metadata })).toBe(false)
      jest
        .spyOn(cluster.brokerPool, 'discoveryOrder')
        .mockImplementation(() => Object.keys(cluster.brokerPool.brokers))
      for (let i = 0; i < 20; i += 1) {
        schedule.once({ api: 'ApiVersions', node: 1 }, async () => {
          await new Promise((resolve) => setTimeout(resolve, 20))
          throw new Error('no answer')
        })
      }
      return opened
    }

    test.each([
      ['refreshMetadata', (cluster) => cluster.refreshMetadata()],
      ['stageMetadata', (cluster) => cluster.stageMetadata({ topics: [TOPIC] })],
      [
        'groupMetadata',
        (cluster) =>
          cluster.groupMetadata({
            topics: [TOPIC],
            allowAutoTopicCreation: false,
            deadlineAt: performance.now() + 5000,
            guard: () => null,
          }),
      ],
    ])('%s asks a broker that answers', async (_, ask) => {
      const { scripted, cluster } = await silence([row(1, 9092), row(2, 9093)])
      const dials = scripted.socketsOpenedTo({ host: HOST, port: 9092 })
      const asked = scripted.requests().length

      await ask(cluster)
      await ask(cluster)

      const nodes = scripted
        .requests()
        .slice(asked)
        .filter(({ api }) => api === 'Metadata')
        .map(({ node }) => node)
      expect(nodes.length).toBeGreaterThan(0)
      expect(new Set(nodes)).toEqual(new Set([2]))
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 }) - dials).toBeLessThanOrEqual(1)
    })

    test('is tried once under the default retries when requestTimeout is shorter than connectionTimeout', async () => {
      const { scripted, schedule, cluster } = await silence([row(1, 9092), row(2, 9093)], {
        retry: DEFAULT_RETRY,
        requestTimeout: 300,
        enforceRequestTimeout: true,
      })
      schedule.rules = []
      for (let i = 0; i < 20; i += 1) schedule.hold({ api: 'ApiVersions', node: 1 })
      const dials = scripted.socketsOpenedTo({ host: HOST, port: 9092 })

      await cluster.refreshMetadata()

      expect(scripted.requests().at(-1)).toMatchObject({ api: 'Metadata', node: 2 })
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 }) - dials).toBe(1)
    }, 20000)

    test.each([
      ['connectionTimeout', { connectionTimeout: 500 }],
      ['requestTimeout', { requestTimeout: 500, enforceRequestTimeout: true }],
    ])(
      'its open Fetch survives a request connection that ends on %s, and it is not dialled again',
      async (_, options) => {
        const { scripted, schedule, cluster } = await silence([row(1, 9092), row(2, 9093)], options)
        schedule.rules = []
        schedule.hold({ api: 'ApiVersions', node: 1 })
        const longPoll = schedule.hold({ api: 'Fetch', node: 1 })
        const broker = cluster.brokerPool.brokers[1]
        const fetching = broker.fetch({ maxWaitTime: 5000, topics: [], topicIds: new Map() })
        await longPoll.arrived()
        const dials = scripted.socketsOpenedTo({ host: HOST, port: 9092 })

        await cluster.refreshMetadata()
        expect(broker.isConnected()).toBe(true)
        await cluster.refreshMetadata()

        expect(scripted.requests().at(-1)).toMatchObject({ api: 'Metadata', node: 2 })
        expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 }) - dials).toBe(1)
        longPoll.release()
        await expect(fetching).resolves.toBeDefined()
      }
    )

    test('a Metadata request that picks its own broker skips it', async () => {
      const { cluster } = await silence([row(1, 9092), row(2, 9093)])
      const answering = await cluster.findBroker({ nodeId: 2 })
      expect(cluster.brokerPool.metadataSender([], new Set())).toBe(answering)
    })

    test('it is still asked when it is the only broker, and serves once it answers again', async () => {
      const { scripted, schedule, cluster } = await silence([row(1, 9092)])
      const dials = scripted.socketsOpenedTo({ host: HOST, port: 9092 })

      await expect(cluster.refreshMetadata()).rejects.toThrow()
      const failed = scripted.socketsOpenedTo({ host: HOST, port: 9092 }) - dials
      expect(failed).toBeGreaterThan(0)
      expect(failed).toBeLessThanOrEqual(2)
      expect(cluster.brokerPool.brokers[1]?.isConnected()).toBe(true)

      schedule.rules = []
      await cluster.refreshMetadata()
      expect(scripted.requests().at(-1)).toMatchObject({ api: 'Metadata', node: 1 })
    })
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
    const written = cluster.hintWrite()
    await cluster.brokerPool.rebootstrap('required')
    const { topology } = cluster.brokerPool
    const { revision } = topology

    // A Produce answer written before the rebootstrap names node 2 at an address that is down.
    const answer = {
      hints: [{ topic: 'a', partition: 0, leaderId: 2, leaderEpoch: 9 }],
      nodeEndpoints: [row(2, 9095)],
    }
    expect(
      cluster.publishLeaderHints(answer, { write: written, topicIds: new Map([['a', null]]) })
    ).toBe(0)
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
    expect([...pool.setupStates.refs]).toEqual([
      [`${HOST}:9092`, 1],
      [`${HOST}:9093`, 1],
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

  /** @returns {object[]} the Metadata requests the cluster received, in order */
  const metadataRequests = (scripted) => scripted.requests().filter(({ api }) => api === 'Metadata')

  /** @returns {string[]|null} the topic names a Metadata request asked for; null for all topics */
  const askedFor = ({ fields }) => fields.topics && fields.topics.map(({ name }) => name).sort()

  const TOPIC_A = '11111111-1111-4111-8111-111111111111'
  const TOPIC_A2 = '22222222-2222-4222-8222-222222222222'
  const TOPIC_B = '33333333-3333-4333-8333-333333333333'
  const TOPIC_C = '44444444-4444-4444-8444-444444444444'

  test('Outstanding Metadata plus new topic demand and accepted destination-changing hint: stale response cannot roll back, one follow-up covers demand, later fresh move publishes at unchanged epoch', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 5 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.addTargetTopic('a')
    await cluster.findBroker({ nodeId: 1 })
    const { topology } = cluster.brokerPool

    // The outstanding request is executed against the old image; its reply is kept.
    const hold = scripted.holdReply({ api: 'Metadata' })
    const outstanding = cluster.refreshMetadata()
    const held = await hold.executed()
    state.image = [row(1, 9092), row(2, 9096)]
    state.topics.a.leaderEpoch = 6

    const demand = cluster.addTargetTopic('b')
    await turns()
    expect(metadataRequests(scripted)).toHaveLength(2)

    expect(
      publishHint(cluster, { topic: 'a', partition: 0, leaderId: 2, leaderEpoch: 6 }, [
        row(2, 9096),
      ])
    ).toBe(1)
    expect(topology.brokers[2].connectionPool.port).toBe(9096)
    const publish = jest.spyOn(topology, 'publish')

    hold.deliver()
    await Promise.all([outstanding, demand])

    const published = publish.mock.calls.flatMap(([rows]) =>
      rows.filter(({ nodeId }) => nodeId === 2)
    )
    expect([...new Set(published.map(({ port }) => port))]).toEqual([9096])
    expect(topology.brokers[2].connectionPool.port).toBe(9096)
    expect(cluster.metadataCache.leaderEpoch('a', 0)).toBe(6)
    const requests = metadataRequests(scripted)
    expect(requests).toHaveLength(3)
    expect(askedFor(requests[2])).toEqual(['a', 'b'])
    expect(requests[2].order).toBeGreaterThan(held.answeredOrder)
    expect(cluster.metadataCache.topicId('b')).toBe(TOPIC_B)

    // A later image moves node 2 again; the partition's epoch does not change.
    state.image = [row(1, 9092), row(2, 9097)]
    await cluster.refreshMetadata()
    expect(topology.brokers[2].connectionPool.port).toBe(9097)
    expect(cluster.metadataCache.leaderEpoch('a', 0)).toBe(6)
  })

  test('queued refreshes wait for the outstanding request: named demands share one follow-up, an all-topics demand gets its own, and a cancelled waiter fails alone', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.refreshMetadata()
    await cluster.findBroker({ nodeId: 1 })
    const pool = cluster.brokerPool
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a'])
    const held = await hold.executed()
    let left = null
    const named = pool.refreshMetadata(['b'])
    const cancelled = pool.refreshMetadata(['c'], { guard: () => left })
    const all = pool.refreshMetadata([])
    await turns()
    expect(metadataRequests(scripted)).toHaveLength(before + 1)

    left = new Error('the waiter for c left')
    hold.deliver()
    await expect(cancelled).rejects.toThrow('the waiter for c left')
    await Promise.all([first, named, all])

    const followUps = metadataRequests(scripted).slice(before + 1)
    expect(followUps.map(askedFor)).toEqual([['b'], null])
    expect(followUps[0].order).toBeGreaterThan(held.answeredOrder)
    expect(followUps[1].order).toBeGreaterThan(followUps[0].answeredOrder)
  })

  test('serialized refreshes keep the higher epoch of one incarnation, reset it on recreation and accept an unknown epoch', async () => {
    const { scripted, cluster, state } = open({ nodes: NODES.slice(0, 1) })
    state.image = [row(1, 9092)]
    state.topics = { a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 7 } }
    await cluster.connect()
    await cluster.addTargetTopic('a')
    const cache = cluster.metadataCache
    expect(cache.leaderEpoch('a', 0)).toBe(7)

    const before = metadataRequests(scripted).length
    const hold = scripted.holdReply({ api: 'Metadata' })
    state.topics.a.leaderEpoch = 9
    const fresh = cluster.refreshMetadata()
    const held = await hold.executed()
    // A broker that lags answers the queued refresh with an older epoch of the same topic.
    state.topics.a.leaderEpoch = 5
    const lagging = cluster.brokerPool.refreshMetadata(['a'], { guard: () => null })
    await turns()
    expect(metadataRequests(scripted)).toHaveLength(before + 1)

    hold.deliver()
    await Promise.all([fresh, lagging])
    const queued = metadataRequests(scripted).slice(before + 1)
    expect(queued).toHaveLength(1)
    expect(queued[0].order).toBeGreaterThan(held.answeredOrder)
    expect(cache.leaderEpoch('a', 0)).toBe(9)

    state.topics.a = { topicId: TOPIC_A2, leaderId: 1, leaderEpoch: 0 }
    await cluster.refreshMetadata()
    expect(cache.topicId('a')).toBe(TOPIC_A2)
    expect(cache.leaderEpoch('a', 0)).toBe(0)

    state.topics.a.leaderEpoch = -1
    await cluster.refreshMetadata()
    expect(cache.leaderEpoch('a', 0)).toBe(-1)
  })

  test.each(['at cold start', 'after a rebootstrap'])(
    'refreshes queued %s behind a request on the bootstrap broker go out on a current broker without spending a retry',
    async (when) => {
      const { scripted, cluster, state } = open()
      state.image = [row(1, 9092), row(2, 9093)]
      state.topics = {
        a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
        b: { topicId: TOPIC_B, leaderId: 2, leaderEpoch: 0 },
      }
      await cluster.connect()
      const pool = cluster.brokerPool
      if (when === 'after a rebootstrap') {
        await cluster.refreshMetadata()
        await pool.rebootstrap('timeout')
        expect(Object.keys(pool.brokers)).toEqual([])
        await cluster.connect()
      }
      const seed = pool.seedBroker
      expect(seed.isConnected()).toBe(true)
      const before = metadataRequests(scripted).length

      const hold = scripted.holdReply({ api: 'Metadata' })
      const first = pool.refreshMetadata(['a'])
      const held = await hold.executed()
      const named = pool.refreshMetadata(['b'])
      const all = pool.refreshMetadata([])
      await turns()
      expect(metadataRequests(scripted)).toHaveLength(before + 1)

      hold.deliver()
      await expect(Promise.all([first, named, all])).resolves.toEqual([
        undefined,
        undefined,
        undefined,
      ])
      expect(pool.seedBroker).not.toBe(seed)
      const later = metadataRequests(scripted).slice(before + 1)
      expect(later.map(askedFor)).toEqual(expect.arrayContaining([['b'], null]))
      expect(later).toHaveLength(2)
      for (const request of later) {
        expect([request.node, request.generation]).not.toEqual([held.node, held.generation])
      }
    }
  )

  test('a failed send fails only the refreshes that selected that broker; the others go out on their own broker without spending a retry', async () => {
    const { scripted, schedule, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.refreshMetadata()
    const pool = cluster.brokerPool
    const one = await cluster.findBroker({ nodeId: 1 })
    const two = await cluster.findBroker({ nodeId: 2 })
    jest
      .spyOn(pool, 'findConnectedBroker')
      .mockResolvedValueOnce(one)
      .mockResolvedValueOnce(one)
      .mockResolvedValueOnce(two)
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a'])
    await hold.executed()
    const failing = schedule.hold({ api: 'Metadata' })
    const onFailed = pool.refreshMetadata(['b'])
    const onHealthy = pool.refreshMetadata(['c'])
    await turns()
    hold.deliver()
    await first

    expect((await failing.arrived()).node).toBe(1)
    failing.fail(Object.assign(new Error('Connection lost'), { code: 'ECONNRESET' }))
    await expect(onFailed).rejects.toBeInstanceOf(KafkaJSConnectionError)
    await expect(onHealthy).resolves.toBeUndefined()
    const sent = metadataRequests(scripted).slice(before)
    expect(sent.map(askedFor)).toEqual([['a'], ['b', 'c'], ['c']])
    expect(sent.map(({ node }) => node)).toEqual([1, 1, 2])
  })

  /**
   * Wraps the pool's broker selection so a loop that never yields ends the test with an error
   * instead of hanging it.
   * @returns {{ calls: () => number }} the number of selections made
   */
  const capSelections = (pool, pick, limit = 20) => {
    const original = pool.findConnectedBroker.bind(pool)
    let calls = 0
    jest.spyOn(pool, 'findConnectedBroker').mockImplementation(async (...args) => {
      calls += 1
      if (calls > limit) throw new Error('metadata selection did not end')
      return pick ? pick() : original(...args)
    })
    return { calls: () => calls }
  }

  test('a connected bootstrap broker beside a table is accepted as the sender the pool handed back, and the refresh goes out on it', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = { a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 } }
    await cluster.connect()
    const pool = cluster.brokerPool
    const seed = pool.seedBroker
    pool.topology.publish([row(1, 9092), row(2, 9093)], (endpoint) =>
      pool.createOrdinaryBroker(endpoint)
    )
    expect(Object.keys(pool.brokers)).toEqual(['1', '2'])
    expect(seed.isConnected()).toBe(true)
    expect(pool.metadataSender([seed], new Set())).toBe(seed)
    const selections = capSelections(pool)
    const before = metadataRequests(scripted).length

    await pool.refreshMetadata(['a'])

    expect(selections.calls()).toBe(1)
    expect(metadataRequests(scripted)).toHaveLength(before + 1)
  })

  test.each([0, 1])(
    'a refresh that no broker can send for selects once more uncharged, then spends a retry and ends (retries: %i)',
    async (retries) => {
      const { scripted, cluster, state } = open({ retries })
      state.image = [row(1, 9092), row(2, 9093)]
      state.topics = { a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 } }
      await cluster.connect()
      await cluster.refreshMetadata()
      const pool = cluster.brokerPool
      expect(Object.values(pool.brokers).some((broker) => broker.isConnected())).toBe(false)
      const retired = { retired: true, isConnected: () => false, allowAutoTopicCreation: false }
      const selections = capSelections(pool, () => retired)
      const before = metadataRequests(scripted).length

      const error = await pool.refreshMetadata(['a']).then(
        () => null,
        (rejected) => rejected
      )

      expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
      expect(error.retryCount).toBe(retries)
      expect(error.cause).toBeInstanceOf(KafkaJSMetadataNotLoaded)
      expect(error.cause.message).toBe('No current broker can send metadata')
      expect(selections.calls()).toBe(2 * (retries + 1))
      expect(metadataRequests(scripted)).toHaveLength(before)
    }
  )

  test.each([0, 1])(
    'an image that leader hints overtake twice spends one retry of its refresh (retries: %i)',
    async (retries) => {
      const { scripted, cluster, state } = open({ retries })
      state.image = [row(1, 9092), row(2, 9093)]
      state.topics = { a: { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 5 } }
      await cluster.connect()
      await cluster.addTargetTopic('a')
      await cluster.findBroker({ nodeId: 1 })
      const pool = cluster.brokerPool
      const { topology } = pool
      const hint = (port, leaderEpoch) =>
        publishHint(cluster, { topic: 'a', partition: 0, leaderId: 2, leaderEpoch }, [row(2, port)])
      const before = metadataRequests(scripted).length

      const firstReply = scripted.holdReply({ api: 'Metadata' })
      const refresh = pool.refreshMetadata(['a']).then(
        () => null,
        (error) => error
      )
      await firstReply.executed()
      expect(hint(9096, 6)).toBe(1)
      const secondReply = scripted.holdReply({ api: 'Metadata' })
      firstReply.deliver()
      await secondReply.executed()
      expect(hint(9097, 7)).toBe(1)
      state.image = [row(1, 9092), row(2, 9097)]
      secondReply.deliver()
      const error = await refresh

      expect(topology.brokers[2].connectionPool.port).toBe(9097)
      expect(cluster.metadataCache.leaderEpoch('a', 0)).toBe(7)
      if (retries === 0) {
        expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
        expect(error.retryCount).toBe(0)
        expect(error.cause).toBeInstanceOf(KafkaJSMetadataNotLoaded)
        expect(error.cause.message).toBe('A leader hint overtook the metadata image')
        expect(metadataRequests(scripted)).toHaveLength(before + 2)
      } else {
        expect(error).toBeNull()
        expect(metadataRequests(scripted)).toHaveLength(before + 3)
      }
    }
  )

  test('a waiter that leaves after its shared request was written fails with its own error, the answer still installs for the others, and the line keeps nothing', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.addTargetTopic('c')
    await cluster.findBroker({ nodeId: 1 })
    const pool = cluster.brokerPool
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a'])
    await hold.executed()
    let left = null
    const leaving = pool.refreshMetadata(['b'], { guard: () => left })
    const staying = pool.refreshMetadata(['c'], { guard: () => null })
    state.topics.c.leaderEpoch = 3
    const followUp = scripted.holdReply({ api: 'Metadata' })
    await turns()
    hold.deliver()
    await first
    const written = await followUp.executed()
    expect(askedFor(written)).toEqual(['b', 'c'])

    left = new Error('the waiter for b left')
    followUp.deliver()
    await expect(leaving).rejects.toBe(left)
    await expect(staying).resolves.toBeUndefined()
    expect(cluster.metadataCache.leaderEpoch('c', 0)).toBe(3)
    expect(metadataRequests(scripted)).toHaveLength(before + 2)
    const line = pool.metadataLine.requests
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
  })

  test("an older refresh that shares a request with a target added later neither throws nor installs that target's refusal", async () => {
    const statuses = []
    const { scripted, cluster, state } = open({
      options: { onTopicMetadataStatus: (status) => statuses.push(status) },
    })
    state.image = [row(1, 9092)]
    state.topics = {
      x: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      y: { errorCode: 29 },
    }
    await cluster.connect()
    await cluster.addTargetTopic('x')
    const pool = cluster.brokerPool
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const outstanding = pool.refreshMetadata(['x'], { guard: () => null })
    await hold.executed()
    const older = pool.refreshMetadata(['x'], { guard: () => null })
    const adding = cluster.addTargetTopic('y')
    await turns(20)
    hold.deliver()

    await expect(older).resolves.toBeUndefined()
    await expect(adding).rejects.toMatchObject({ type: 'TOPIC_AUTHORIZATION_FAILED' })
    await outstanding
    const requests = metadataRequests(scripted).slice(before)
    expect(requests.map(askedFor)).toEqual([['x'], ['x', 'y']])
    expect(pool.metadata.topicMetadata.map(({ topic }) => topic)).not.toContain('y')
    expect(statuses).toEqual([])
  })

  test("a plain refresh installs only its own topics' rows, so another refresh's leaderless row is never installed", async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092)]
    state.topics = {
      x: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      y: { topicId: TOPIC_B, leaderId: -1, leaderEpoch: -1, partitionErrorCode: 5 },
    }
    await cluster.connect()
    await cluster.addTargetTopic('x')
    const pool = cluster.brokerPool
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const outstanding = pool.refreshMetadata(['x'], { guard: () => null })
    await hold.executed()
    const older = pool.refreshMetadata(['x'], { guard: () => null })
    const leaderless = pool.refreshMetadata(['y'], { guard: () => null }).then(
      () => null,
      (error) => error
    )
    await turns(20)
    hold.deliver()

    await expect(older).resolves.toBeUndefined()
    const error = await leaderless
    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(error.cause).toMatchObject({ type: 'LEADER_NOT_AVAILABLE' })
    await outstanding
    const requests = metadataRequests(scripted).slice(before)
    expect(requests.map(askedFor)).toEqual([['x'], ['x', 'y']])
    expect(pool.metadata.topicMetadata.map(({ topic }) => topic)).toEqual(['x'])
    expect(cluster.topicId('y')).toBeUndefined()
  })

  test("refreshes that share one Metadata answer publish it once: one broker table, one cache write, one routing note, and the image holds every refresh's rows", async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.refreshMetadata()
    await cluster.findBroker({ nodeId: 1 })
    const pool = cluster.brokerPool

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a'])
    await hold.executed()
    const b = pool.refreshMetadata(['b'])
    const c = pool.refreshMetadata(['c'])
    const followUp = scripted.holdReply({ api: 'Metadata' })
    await turns()
    hold.deliver()
    await first
    expect(askedFor(await followUp.executed())).toEqual(['b', 'c'])

    const publish = jest.spyOn(pool.topology, 'publish')
    const update = jest.spyOn(cluster.metadataCache, 'update')
    const telemetry = jest.spyOn(pool, 'notifyTelemetryAdvertisements')
    const notes = []
    // The image keeps the answer's row order, which neither the client nor the broker defines.
    const imageTopics = () => pool.metadata.topicMetadata.map(({ topic }) => topic).sort()
    cluster.onRoutingChange(() => notes.push(imageTopics()))
    followUp.deliver()
    await Promise.all([b, c])

    expect(publish).toHaveBeenCalledTimes(1)
    expect(update).toHaveBeenCalledTimes(1)
    expect(telemetry).toHaveBeenCalledTimes(1)
    expect(notes).toEqual([['b', 'c']])
    expect(imageTopics()).toEqual(['b', 'c'])
    expect([cluster.metadataCache.leader('b', 0), cluster.metadataCache.leader('c', 0)]).toEqual([
      1, 2,
    ])
  })

  test("a refresh whose snapshot observer throws fails with that error alone; the image and the other refreshes' outcomes stand", async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.refreshMetadata()
    await cluster.findBroker({ nodeId: 1 })
    const pool = cluster.brokerPool
    const observerFailure = new Error('observer failed')

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a'])
    await hold.executed()
    const failing = pool.refreshMetadata(['b'], {
      onMetadata: () => {
        throw observerFailure
      },
    })
    const healthy = pool.refreshMetadata(['c'])
    const followUp = scripted.holdReply({ api: 'Metadata' })
    await turns()
    hold.deliver()
    await first
    await followUp.executed()
    followUp.deliver()
    const [failed, served] = await Promise.allSettled([failing, healthy])

    expect(failed.status).toBe('rejected')
    expect(failed.reason).toBe(observerFailure)
    expect(served.status).toBe('fulfilled')
    const topics = pool.metadata.topicMetadata.map(({ topic }) => topic).sort()
    expect(topics).toEqual(['b', 'c'])
    expect([cluster.metadataCache.leader('b', 0), cluster.metadataCache.leader('c', 0)]).toEqual([
      1, 2,
    ])
  })

  /** @returns {object[]} `rows` as given, or reversed */
  const ordered = (rows, order) => (order === 'reverse' ? [...rows].reverse() : rows)

  const ALIAS_CASES = ['forward', 'reverse'].flatMap((metadataOrder) =>
    ['forward', 'reverse'].flatMap((hintOrder) =>
      ['with', 'without'].flatMap((endpoint) =>
        ['left out', 'removed', 'moved'].map((action) => [
          metadataOrder,
          hintOrder,
          endpoint,
          action,
        ])
      )
    )
  )

  // Listener 1 is A (9092, the seed address) and listener 2 is B (9093); the image names 1/B, 2/A.
  test.each(ALIAS_CASES)(
    '%s Metadata rows, %s hint rows, hint %s an endpoint for 2, node 2 %s during its held setup: the bootstrap alias keeps 1/B and 2/A exclusive at their listeners and next sends, and the obsolete handle is disposed once',
    async (metadataOrder, hintOrder, endpoint, action) => {
      const { scripted, cluster, state } = open()
      state.image = ordered([row(1, 9093), row(2, 9092)], metadataOrder)
      state.topics = {
        a: { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 0 },
        b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      }
      await cluster.connect()
      const pool = cluster.brokerPool
      const bootstrap = pool.seedBroker
      const retireBootstrap = jest.spyOn(bootstrap, 'retire')
      const sends = () =>
        metadataRequests(scripted).map(({ node, generation }) => `${node}/${generation}`)

      await cluster.refreshMetadata()
      const one = await pool.findBroker({ nodeId: 1 })
      const two = await pool.findBroker({ nodeId: 2 })
      expect(pool.seedBroker).toBeUndefined()
      expect(two).not.toBe(bootstrap)
      expect([one.connectionPool.port, two.connectionPool.port]).toEqual([9093, 9092])
      await one.metadata(['b'])
      await two.metadata(['a'])
      expect(sends()).toEqual(['1/1', '2/1', '1/2'])

      // Node 2's next setup at A is held.
      const retireTwo = jest.spyOn(two, 'retire')
      scripted.brokerDisconnect(1, 2)
      await turns()
      expect(two.isConnected()).toBe(false)
      scripted.blackhole(1)
      const setup = pool.findBroker({ nodeId: 2 }).then(
        () => null,
        (error) => error
      )
      await turns()
      expect(scripted.heldDialsTo(1)).toBe(1)

      const { revision } = pool.topology
      const hints = ordered(
        [
          { topic: 'a', partition: 0, leaderId: 2, leaderEpoch: 1 },
          { topic: 'b', partition: 0, leaderId: 1, leaderEpoch: 1 },
        ],
        hintOrder
      )
      const endpoints = ordered(
        [row(1, 9093), ...(endpoint === 'with' ? [row(2, 9092)] : [])],
        hintOrder
      )
      const topicIds = new Map([
        ['a', TOPIC_A],
        ['b', TOPIC_B],
      ])
      expect(pool.publishLeaderHints(hints, endpoints, { write: pool.hintWrite(), topicIds })).toBe(
        2
      )
      expect(pool.brokers[1]).toBe(one)
      expect(pool.brokers[2]).toBe(two)
      expect(pool.topology.revision).toBe(revision)
      expect(scripted.heldDialsTo(1)).toBe(1)

      if (action === 'left out') {
        state.image = [row(1, 9093)]
        state.topics.a = { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 2 }
        await cluster.refreshMetadata()
      } else if (action === 'removed') {
        cluster.removeBroker({ host: HOST, port: 9092 })
      } else {
        state.image = ordered([row(1, 9093), row(2, 9094)], metadataOrder)
        await cluster.refreshMetadata()
      }
      await turns()

      expect(await setup).toBeInstanceOf(KafkaJSConnectionError)
      expect(two.retired).toBe(true)
      expect(retireTwo).toHaveBeenCalledTimes(1)
      expect(scripted.heldDialsTo(1)).toBe(0)
      scripted.release(1)
      await turns(20)
      expect(
        scripted.requests().filter(({ node, generation }) => node === 1 && generation > 2)
      ).toEqual([])

      await one.metadata(['b'])
      expect(sends().at(-1)).toBe('2/1')
      if (action === 'moved') {
        const moved = await pool.findBroker({ nodeId: 2 })
        expect(moved).not.toBe(two)
        expect(moved.connectionPool.port).toBe(9094)
        await moved.metadata(['a'])
        expect(sends().at(-1)).toBe('3/1')
      } else {
        await expect(pool.findBroker({ nodeId: 2 })).rejects.toBeInstanceOf(KafkaJSBrokerNotFound)
      }

      await cluster.refreshMetadata()
      expect(retireTwo).toHaveBeenCalledTimes(1)
      expect(retireBootstrap).toHaveBeenCalledTimes(1)
      expect(Object.values(pool.brokers)).not.toContain(bootstrap)
      expect(Object.values(pool.brokers)).not.toContain(two)
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9092 })).toBe(3)
    }
  )

  // Node 2 is at A (9093, listener 2) and a hint moves it to B (9094, listener 3).
  test.each([
    'B dial released first',
    'A reply delivered first',
    'fresh sends time out before B connects',
  ])(
    '%s: a cancelled waiter during the N/A→B setup leaves B authoritative; a repeated B keeps its handle, fresh controller and partition sends use B or time out unwritten, and the request written on A receives its own reply',
    async (sequence) => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const { scripted, cluster, state } = open({ options: { requestTimeout: 30000 } })
      state.image = [row(2, 9093), row(1, 9092)]
      state.topics = { a: { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 0 } }
      await cluster.connect()
      await cluster.refreshMetadata()
      const pool = cluster.brokerPool
      await pool.findBroker({ nodeId: 1 })
      const old = await pool.findBroker({ nodeId: 2 })
      expect(pool.metadata.controllerId).toBe(2)
      const topicIds = new Map([['a', TOPIC_A]])
      const hint = (leaderEpoch) =>
        pool.publishLeaderHints(
          [{ topic: 'a', partition: 0, leaderId: 2, leaderEpoch }],
          [row(2, 9094)],
          { write: pool.hintWrite(), topicIds }
        )

      // A refresh written on A; its reply, an image that names 2 at A, is kept.
      jest.spyOn(pool, 'findConnectedBroker').mockResolvedValueOnce(old)
      const reply = scripted.holdReply({ api: 'Metadata', node: 2 })
      const refresh = pool.refreshMetadata(['a'])
      const written = await reply.executed()
      state.image = [row(2, 9094), row(1, 9092)]

      scripted.blackhole(3)
      expect(hint(1)).toBe(1)
      const moved = pool.brokers[2]
      expect(moved).not.toBe(old)
      expect(moved.connectionPool.port).toBe(9094)
      expect(old.retired).toBe(true)
      expect(cluster.metadataCache.leader('a', 0)).toBe(2)

      const timesOut = sequence === 'fresh sends time out before B connects'
      const send = (name, find) =>
        runWithDeadline(name, timesOut ? 1000 : 60000, async () =>
          (await find()).metadata(['a'])
        ).then(
          () => null,
          (error) => error
        )
      const partition = send('partition', () =>
        pool.findBroker({ nodeId: cluster.metadataCache.leader('a', 0) })
      )
      const controller = send('controller', () => cluster.findControllerBroker())
      const fence = new Generation()
      const left = new Error('the waiter left')
      const cancelled = runWithDeadline(
        'cancelled',
        60000,
        () => pool.findBroker({ nodeId: 2 }),
        fence
      ).then(
        () => null,
        (error) => error
      )
      await turns()
      expect(scripted.heldDialsTo(3)).toBe(1)
      fence.close(left)
      expect(await cancelled).toBe(left)

      expect(hint(2)).toBe(1)
      expect(pool.brokers[2]).toBe(moved)
      expect(scripted.heldDialsTo(3)).toBe(1)

      const atB = () => metadataRequests(scripted).filter(({ node }) => node === 3).length
      const deliverA = async () => {
        reply.deliver()
        await expect(refresh).resolves.toBeUndefined()
        expect(typeof written.answeredOrder).toBe('number')
        expect(pool.brokers[2]).toBe(moved)
      }
      if (sequence === 'B dial released first') {
        scripted.release(3)
        expect(await partition).toBeNull()
        expect(await controller).toBeNull()
        expect(atB()).toBe(2)
        await deliverA()
      } else if (sequence === 'A reply delivered first') {
        await deliverA()
        expect(atB()).toBe(0)
        scripted.release(3)
        expect(await partition).toBeNull()
        expect(await controller).toBeNull()
        expect(atB()).toBe(2)
      } else {
        await jest.advanceTimersByTimeAsync(1000)
        expect(await partition).toBeInstanceOf(KafkaJSTimeout)
        expect(await controller).toBeInstanceOf(KafkaJSTimeout)
        await deliverA()
        scripted.release(3)
        await turns(20)
        expect(atB()).toBe(0)
        const again = await pool.findBroker({ nodeId: 2 })
        expect(again).toBe(moved)
        await again.metadata(['a'])
        expect(atB()).toBe(1)
      }

      expect(pool.brokers[2]).toBe(moved)
      expect(
        scripted.requests().filter(({ node, order }) => node === 2 && order > written.order)
      ).toEqual([])
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9093 })).toBe(1)
    }
  )

  test('a refresh that waited behind another request, and so sent nothing, asks again on the new lifecycle when a rebootstrap closes the line', async () => {
    const { scripted, cluster, state } = open()
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    await cluster.refreshMetadata()
    const pool = cluster.brokerPool
    const before = metadataRequests(scripted).length

    const hold = scripted.holdReply({ api: 'Metadata' })
    const first = pool.refreshMetadata(['a']).then(
      () => null,
      (error) => error
    )
    const held = await hold.executed()
    const queued = pool.refreshMetadata(['b'])
    await turns(20)
    expect(pool.metadataLine.requests.pending).toHaveLength(1)

    await pool.rebootstrap('timeout')

    await expect(queued).resolves.toBeUndefined()
    const overtaken = await first
    expect(overtaken).toBeInstanceOf(KafkaJSConnectionError)
    expect(overtaken.message).toBe('Metadata refresh was overtaken by a rebootstrap')
    const sent = metadataRequests(scripted).slice(before)
    expect(sent.map(askedFor)).toEqual([['a'], ['b']])
    expect([sent[1].node, sent[1].generation]).not.toEqual([held.node, held.generation])
    expect(pool.metadata.topicMetadata.map(({ topic }) => topic)).toEqual(['b'])
  })

  test('with the request timeout not enforced, a silent broker holds the line only until its bound; the refresh that selected another broker goes out there and the late answer installs nothing', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    // No in-flight cap: the silent request stays in flight on its connection after the line's
    // bound, and the next request to the same broker must still be written beside it.
    const { scripted, schedule, cluster, state } = open({
      options: { maxInFlightRequests: null },
    })
    state.image = [row(1, 9092), row(2, 9093)]
    state.topics = {
      a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 },
      b: { topicId: TOPIC_B, leaderId: 1, leaderEpoch: 0 },
      c: { topicId: TOPIC_C, leaderId: 2, leaderEpoch: 0 },
    }
    await cluster.connect()
    // Targets, so the scoped answer for c keeps a's cached row and only a late answer could move it.
    await cluster.addMultipleTargetTopics(['a', 'b', 'c'])
    const pool = cluster.brokerPool
    const one = await cluster.findBroker({ nodeId: 1 })
    const two = await cluster.findBroker({ nodeId: 2 })
    expect(cluster.metadataCache.leaderEpoch('a', 0)).toBe(0)
    jest
      .spyOn(pool, 'findConnectedBroker')
      .mockResolvedValueOnce(one)
      .mockResolvedValueOnce(one)
      .mockResolvedValueOnce(two)
    const before = metadataRequests(scripted).length
    const baseline = jest.getTimerCount()
    const silent = [
      schedule.hold({ api: 'Metadata', node: 1 }),
      schedule.hold({ api: 'Metadata', node: 1 }),
    ]
    const outcomes = {}
    const track = (name, refresh) =>
      refresh
        .then(
          () => null,
          (error) => error
        )
        .then((outcome) => {
          outcomes[name] = outcome
          return outcome
        })

    const a = track('a', pool.refreshMetadata(['a']))
    await silent[0].arrived()
    const b = track('b', pool.refreshMetadata(['b']))
    const c = track('c', pool.refreshMetadata(['c']))
    await turns(20)
    expect(pool.metadataLine.requests.pending).toHaveLength(1)
    expect(pool.metadataLine.requests.pending[0].entries.size).toBe(2)

    await jest.advanceTimersByTimeAsync(5199)
    expect(outcomes).toEqual({})
    expect(metadataRequests(scripted)).toHaveLength(before + 1)
    await jest.advanceTimersByTimeAsync(1)
    const timedOut = await a
    expect(timedOut).toBeInstanceOf(KafkaJSRequestTimeoutError)
    expect(timedOut.message).toBe('Metadata request to broker 1 timed out after 5000 ms')

    await silent[1].arrived()
    await jest.advanceTimersByTimeAsync(5199)
    expect(Object.keys(outcomes)).toEqual(['a'])
    await jest.advanceTimersByTimeAsync(1)
    expect(await b).toBeInstanceOf(KafkaJSRequestTimeoutError)
    expect(await c).toBeNull()
    const sent = metadataRequests(scripted).slice(before)
    expect(sent.map(askedFor)).toEqual([['a'], ['b', 'c'], ['c']])
    expect(sent.map(({ node }) => node)).toEqual([1, 1, 2])

    state.topics.a.leaderEpoch = 7
    silent[0].release()
    silent[1].release()
    await turns(20)
    expect(cluster.metadataCache.leaderEpoch('a', 0)).toBe(0)
    expect(pool.metadata.topicMetadata.map(({ topic }) => topic)).toEqual(['c'])
    expect(pool.metadataLine.requests.current).toBeNull()
    expect(jest.getTimerCount()).toBe(baseline)
  })

  test('with the request timeout enforced, the connection times a silent Metadata request out before the line bound does, so the caller sees the connection error', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const { schedule, cluster, state } = open({ options: { enforceRequestTimeout: true } })
    state.image = [row(1, 9092)]
    state.topics = { a: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 0 } }
    await cluster.connect()
    await cluster.refreshMetadata()
    const pool = cluster.brokerPool
    await cluster.findBroker({ nodeId: 1 })

    const silent = schedule.hold({ api: 'Metadata' })
    const refresh = pool.refreshMetadata(['a']).then(
      () => null,
      (error) => error
    )
    await silent.arrived()
    for (let elapsed = 0; elapsed < 5300; elapsed += 100) {
      await jest.advanceTimersByTimeAsync(100)
    }

    const error = await refresh
    expect(error).toBeInstanceOf(KafkaJSRequestTimeoutError)
    expect(error.message).not.toContain('Metadata request to broker')
    expect(typeof error.correlationId).toBe('number')
  })
})

describe('MetadataRequests', () => {
  afterEach(() => jest.useRealTimers())

  const demandOf = (topics, broker, refusal = () => null) => ({
    topics,
    allowAutoTopicCreation: false,
    broker,
    refusal,
  })

  test('a request whose demands were all refused leaves no timer behind', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const broker = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })
    let refusal = null
    const first = line.enroll(demandOf(['a'], broker))
    const refused = line.enroll(demandOf(['b'], broker, () => refusal))
    refusal = new Error('refused before its request started')

    replies[0]({ brokers: [], topicMetadata: [] })
    await first.answer
    first.release()
    await expect(refused.answer).rejects.toBe(refusal)
    refused.release()

    expect(broker.metadata).toHaveBeenCalledTimes(1)
    expect(jest.getTimerCount()).toBe(0)
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
  })

  test('a demand moved off a failed send takes its follow-up ahead of the other shapes and gets its earlier `sent` back', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const failures = []
    const opening = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const failing = {
      metadata: jest.fn(
        () =>
          new Promise((resolve, reject) => {
            failures.push(reject)
          })
      ),
    }
    const healthy = { metadata: jest.fn(() => new Promise(() => {})) }
    const select = (preferred, avoided) => preferred.find((broker) => !avoided.has(broker)) ?? null
    const line = new MetadataRequests({ revision: () => 0, select, bound: 5000 })
    const [onFailing, moved, everything, later] = [
      demandOf(['a'], failing),
      demandOf(['b'], healthy),
      demandOf(null, healthy),
      demandOf(['c'], healthy),
    ]

    const opener = line.enroll(demandOf(['z'], opening))
    const failed = line.enroll(onFailing)
    line.enroll(moved)
    line.enroll(everything)
    replies[0]({ brokers: [], topicMetadata: [] })
    await opener.answer
    opener.release()
    expect(failing.metadata).toHaveBeenCalledTimes(1)
    line.enroll(later)
    expect(line.pending.map(({ shape }) => shape)).toEqual(['all:false', 'named:false'])

    failures[0](new Error('Connection lost'))
    await expect(failed.answer).rejects.toThrow('Connection lost')
    expect(moved.sent).toBeUndefined()
    expect(line.pending.map(({ shape }) => shape)).toEqual(['named:false', 'all:false'])
    failed.release()

    expect(healthy.metadata).toHaveBeenCalledTimes(1)
    expect([...healthy.metadata.mock.calls[0][0]].sort()).toEqual(['b', 'c'])
  })

  test('a written request nobody waits for holds the line no longer than its bound from the send', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const broker = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })
    const demand = (topics) => ({
      topics,
      allowAutoTopicCreation: false,
      broker,
      refusal: () => null,
    })

    const abandoned = line.enroll(demand(['a']))
    expect(broker.metadata).toHaveBeenCalledTimes(1)
    jest.advanceTimersByTime(1000)
    abandoned.release()
    const next = line.enroll(demand(['b']))
    jest.advanceTimersByTime(3999)
    expect(broker.metadata).toHaveBeenCalledTimes(1)
    jest.advanceTimersByTime(1)
    expect(broker.metadata).toHaveBeenCalledTimes(2)
    expect(broker.metadata.mock.calls[1][0]).toEqual(['b'])

    replies[0]({ brokers: [], topicMetadata: [] })
    replies[1]({ brokers: [], topicMetadata: [] })
    await expect(next.answer).resolves.toMatchObject({ response: { topicMetadata: [] } })
    next.release()
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
    expect(jest.getTimerCount()).toBe(0)
  })

  /** @returns {object} a broker double that writes each Metadata request and never answers */
  const silentBroker = () => ({
    metadata: jest.fn(async (topics, options) => {
      options[ON_WRITE]()
      return new Promise(() => {})
    }),
  })

  test('a written request every demand has left stays outstanding on the line and holds no timer', () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const broker = silentBroker()
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })

    const abandoned = line.enroll(demandOf(['a'], broker))
    const outstanding = line.current
    expect(jest.getTimerCount()).toBe(1)
    jest.advanceTimersByTime(1000)
    abandoned.release()

    expect(jest.getTimerCount()).toBe(0)
    expect(line.current).toBe(outstanding)
    expect(outstanding.settled).toBe(false)
    line.close()
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a demand that enrols after the bound of an abandoned request has passed goes out on the next timer turn', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const broker = silentBroker()
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })

    const abandoned = line.enroll(demandOf(['a'], broker))
    const outstanding = line.current
    abandoned.release()
    jest.advanceTimersByTime(6000)
    expect(line.current).toBe(outstanding)
    expect(outstanding.settled).toBe(false)

    const next = line.enroll(demandOf(['b'], broker))
    expect(broker.metadata).toHaveBeenCalledTimes(1)
    expect(jest.getTimerCount()).toBe(1)
    jest.advanceTimersByTime(0)
    expect(outstanding.settled).toBe(true)
    expect(broker.metadata).toHaveBeenCalledTimes(2)
    expect(broker.metadata.mock.calls[1][0]).toEqual(['b'])

    line.close()
    await expect(next.answer).rejects.toBeInstanceOf(KafkaJSConnectionError)
    next.release()
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a silent broker holds the line no longer than its bound from the write, even while a demand waits; the next demand goes out on another broker and the late answer is discarded', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const late = []
    const silent = {
      metadata: jest.fn((topics, options) => {
        options[ON_WRITE]()
        return new Promise((resolve) => {
          late.push(resolve)
        })
      }),
    }
    const healthy = {
      metadata: jest.fn(async (topics, options) => {
        options[ON_WRITE]()
        return { brokers: [], topicMetadata: [] }
      }),
    }
    const select = (preferred, avoided) => preferred.find((broker) => !avoided.has(broker)) ?? null
    const line = new MetadataRequests({ revision: () => 0, select, bound: 5000 })

    const waiting = line.enroll(demandOf(['a'], silent))
    const next = line.enroll(demandOf(['b'], healthy))
    jest.advanceTimersByTime(4999)
    expect(healthy.metadata).not.toHaveBeenCalled()
    jest.advanceTimersByTime(1)
    expect(line.current.settled).toBe(true)

    await expect(waiting.answer).rejects.toMatchObject({ name: 'KafkaJSRequestTimeoutError' })
    waiting.release()
    await expect(next.answer).resolves.toMatchObject({ response: { topicMetadata: [] } })
    expect(healthy.metadata).toHaveBeenCalledTimes(1)
    next.release()

    late[0]({ brokers: [], topicMetadata: [{ topic: 'a' }] })
    await Promise.resolve()
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a request whose waiters all refuse between its start and its write is refused by the guard, and each waiter fails with its own refusal', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const writes = []
    const broker = {
      metadata: jest.fn(
        (topics, options) =>
          new Promise((resolve, reject) => {
            writes.push(() => {
              const refused = options.guard()
              if (refused) {
                reject(refused)
                return
              }
              options[ON_WRITE]()
              resolve({ brokers: [], topicMetadata: [] })
            })
          })
      ),
    }
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })
    const refusals = { a: null, b: null }

    const opener = line.enroll(demandOf(['z'], broker))
    const a = line.enroll(demandOf(['a'], broker, () => refusals.a))
    const b = line.enroll(demandOf(['b'], broker, () => refusals.b))
    writes[0]()
    await opener.answer
    opener.release()
    expect(broker.metadata).toHaveBeenCalledTimes(2)
    expect([...broker.metadata.mock.calls[1][0]].sort()).toEqual(['a', 'b'])

    refusals.a = new Error('a left')
    refusals.b = new Error('b left')
    writes[1]()
    await expect(a.answer).rejects.toBe(refusals.a)
    await expect(b.answer).rejects.toBe(refusals.b)
    a.release()
    b.release()
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
    expect(jest.getTimerCount()).toBe(0)
  })

  test('closing the line fails the request on the wire, refuses every follow-up and leaves no timer', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const broker = {
      metadata: jest.fn((topics, options) => {
        options[ON_WRITE]()
        return new Promise(() => {})
      }),
    }
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })

    const onWire = line.enroll(demandOf(['a'], broker))
    const queued = line.enroll(demandOf(['b'], broker))
    expect(jest.getTimerCount()).toBe(1)
    line.close()

    await expect(onWire.answer).rejects.toBeInstanceOf(KafkaJSConnectionError)
    onWire.release()
    await expect(queued.answer).rejects.toBeInstanceOf(KafkaJSConnectionError)
    queued.release()
    expect(broker.metadata).toHaveBeenCalledTimes(1)
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
    expect(jest.getTimerCount()).toBe(0)
  })

  test('closing the line gives a demand whose request was never written its earlier `sent` back, and keeps it for a request that was written', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const unwrittenBroker = { metadata: jest.fn(() => new Promise(() => {})) }
    const writtenBroker = {
      metadata: jest.fn((topics, options) => {
        options[ON_WRITE]()
        return new Promise(() => {})
      }),
    }

    const closeWith = async (broker) => {
      const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })
      const demand = demandOf(['a'], broker)
      const enrolled = line.enroll(demand)
      expect(demand.sent).toBe(true)
      line.close()
      await expect(enrolled.answer).rejects.toBeInstanceOf(KafkaJSConnectionError)
      enrolled.release()
      return demand.sent
    }

    await expect(closeWith(unwrittenBroker)).resolves.toBeUndefined()
    await expect(closeWith(writtenBroker)).resolves.toBe(true)
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a demand whose refusal check throws is refused with what it threw', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const broker = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const line = new MetadataRequests({ revision: () => 0, select: () => broker, bound: 5000 })
    const failure = new Error('refusal check failed')
    let throwing = false
    const first = line.enroll(demandOf(['a'], broker))
    const checked = line.enroll(
      demandOf(['b'], broker, () => {
        if (throwing) throw failure
        return null
      })
    )
    throwing = true

    replies[0]({ brokers: [], topicMetadata: [] })
    await first.answer
    first.release()

    await expect(checked.answer).rejects.toBe(failure)
    checked.release()
    expect(broker.metadata).toHaveBeenCalledTimes(1)
    expect(line.current).toBeNull()
    expect(line.pending).toEqual([])
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a publish hook that throws fails every demand waiting on the answer with its error', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const broker = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const failure = new Error('publish failed')
    const publish = jest.fn(() => {
      throw failure
    })
    const line = new MetadataRequests({
      revision: () => 0,
      select: () => broker,
      bound: 5000,
      publish,
    })
    const demand = demandOf(['a'], broker)
    const enrolled = line.enroll(demand)
    const response = { brokers: [], topicMetadata: [] }

    replies[0](response)

    await expect(enrolled.answer).rejects.toBe(failure)
    enrolled.release()
    expect(publish).toHaveBeenCalledTimes(1)
    expect(publish.mock.calls[0][0]).toMatchObject({ response })
    expect(publish.mock.calls[0][1]).toEqual([demand])
    expect(line.current).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a publish hook that closes the line and then throws still rejects with the close’s connection error and leaves no timer', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const replies = []
    const broker = {
      metadata: jest.fn(
        () =>
          new Promise((resolve) => {
            replies.push(resolve)
          })
      ),
    }
    const line = new MetadataRequests({
      revision: () => 0,
      select: () => broker,
      bound: 5000,
      publish: () => {
        line.close()
        throw new Error('publish failed after the close')
      },
    })
    const enrolled = line.enroll(demandOf(['a'], broker))

    replies[0]({ brokers: [], topicMetadata: [] })

    await expect(enrolled.answer).rejects.toBeInstanceOf(KafkaJSConnectionError)
    enrolled.release()
    expect(line.current).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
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

  test('a hint stamps the broker it adds or moves, and an image written before the stamp conflicts where it disagrees', () => {
    const topology = new OrdinaryTopology()
    topology.publish([row(1, 9092), row(2, 9093)], create)
    const writtenAt = topology.revision
    const second = topology.brokers[2]

    expect(topology.hint(row(2, 9093, 'r'), create)).toEqual({ changed: false, replaced: null })
    expect(topology.conflicts([row(1, 9092)], writtenAt)).toBe(false)

    expect(topology.hint(row(2, 9096), create)).toEqual({ changed: true, replaced: second })
    expect(topology.hint(row(3, 9094), create)).toEqual({ changed: true, replaced: null })
    expect(topology.conflicts([row(1, 9092), row(2, 9093), row(3, 9094)], writtenAt)).toBe(true)
    expect(topology.conflicts([row(1, 9092), row(2, 9096)], writtenAt)).toBe(true)
    expect(topology.conflicts([row(1, 9092), row(2, 9096), row(3, 9094)], writtenAt)).toBe(false)
    expect(topology.conflicts([], writtenAt)).toBe(false)
    expect(topology.conflicts([row(1, 9092)], topology.revision)).toBe(false)

    topology.publish([row(1, 9092), row(2, 9096)], create)
    expect(topology.conflicts([row(1, 9092), row(2, 9093)], writtenAt)).toBe(false)
  })
})
