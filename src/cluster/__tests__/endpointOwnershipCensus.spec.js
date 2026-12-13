const Cluster = require('../index')
const createAdmin = require('../../admin')
const createConsumer = require('../../consumer')
const createProducer = require('../../producer')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const apiKeys = require('../../protocol/requests/apiKeys')
const { KafkaJSConnectionClosedError } = require('../../errors')
const ClientTelemetry = require('../../telemetry/client')
const TelemetryMetrics = require('../../telemetry/metrics')
const {
  ScriptedCluster,
  groupScript,
  producerScript,
} = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')
const { instrument, privateOf } = require('../../../scripts/soak/soak')
const { newLogger, waitForConsumerToJoinGroup } = require('testHelpers')

const HOST = '127.0.0.1'
const GROUP = 'census-group'
const TOPIC_A = '11111111-1111-4111-8111-111111111111'
const RETRY = { retries: 0, initialRetryTime: 1 }
/** An idempotent producer must allow retries. */
const PRODUCER_RETRY = { retries: 2, initialRetryTime: 1, maxRetryTime: 5 }
const REQUEST_TIMEOUT = 1000
const SASL = { mechanism: 'plain', username: 'u', password: 'p' }

/** Three brokers, the seed being the first one's address. */
const THREE = [
  { id: 1, host: HOST, port: 9092 },
  { id: 2, host: HOST, port: 9093 },
  { id: 3, host: HOST, port: 9094 },
]
/** One broker at the seed's own address. */
const SOLE = [{ id: 1, host: HOST, port: 9092 }]

/** @returns {object} a Metadata broker row, or a node endpoint, of `nodeId` at `port` */
const row = (nodeId, port) => ({ nodeId, host: HOST, port, rack: null })

/**
 * Lets the event loop turn until `condition` holds, then asserts it does.
 * @param {() => boolean} condition
 * @returns {Promise<void>}
 */
const until = async (condition) => {
  for (let turn = 0; turn < 400 && !condition(); turn += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
  expect(condition()).toBe(true)
}

/**
 * Waits on real timers, for up to five seconds, until `condition` holds.
 * @param {() => boolean} condition
 * @param {() => object} trace what the failure reports when it never holds
 * @returns {Promise<void>}
 * @throws {Error} naming the trace when the condition never held
 */
const eventually = async (condition, trace) => {
  const deadline = Date.now() + 5000
  while (!condition() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
  if (!condition()) throw new Error(`Condition never held: ${JSON.stringify(trace())}`)
}

/**
 * @param {ScriptedCluster} scripted
 * @returns {object} the requests written, by API, node and socket, and the sockets still open
 */
const traceOf = (scripted) => ({
  requests: scripted.requests().map(({ api, node, generation }) => `${api}@${node}/${generation}`),
  open: openSockets(scripted),
  failures: scripted.failures().map(({ message }) => message),
})

/** Lets every ready microtask and I/O callback run. */
const flush = async (turns = 6) => {
  for (let i = 0; i < turns; i += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
}

/**
 * @param {Promise<unknown>} promise
 * @returns {Promise<unknown>} the value, or the error it rejected with
 */
const outcome = (promise) => promise.catch((error) => error)

/**
 * A telemetry collector whose current node slots are tracked, and a manual clock that only
 * records the telemetry machine's timers, so none of them runs.
 * @returns {{ metrics: TelemetryMetrics, live: Set<object>, clock: object, armed: () => number }}
 */
const trackedTelemetry = () => {
  const metrics = new TelemetryMetrics({ kind: 'consumer' })
  const live = new Set()
  const { bindNode, retireNode } = metrics
  metrics.bindNode = (binding) => {
    const ref = bindNode.call(metrics, binding)
    if (ref) live.add(ref)
    return ref
  }
  metrics.retireNode = (ref) => {
    live.delete(ref)
    retireNode.call(metrics, ref)
  }
  const timers = []
  const clock = {
    now: () => 0,
    random: () => 0.5,
    setTimeout: (fn, delay) => {
      const timer = { fn, delay, cleared: false }
      timers.push(timer)
      return timer
    },
    clearTimeout: (timer) => {
      if (timer) timer.cleared = true
    },
  }
  return { metrics, live, clock, armed: () => timers.filter(({ cleared }) => !cleared).length }
}

/**
 * Records how a promise settles without awaiting it.
 * @param {Promise<unknown>} promise
 * @returns {{ done: boolean }}
 */
const settled = (promise) => {
  const state = { done: false }
  const done = () => Object.assign(state, { done: true })
  promise.then(done, done)
  return state
}

/** @param {ScriptedCluster} scripted @returns {number} sockets the client has not destroyed */
const openSockets = (scripted) => scripted.sockets().filter((socket) => !socket.destroyed).length

/**
 * What the listeners saw: sockets opened and still open, and ApiVersions negotiations written.
 * @param {ScriptedCluster} scripted
 * @returns {{ open: number, opened: number, negotiations: number }}
 */
const wire = (scripted) => ({
  open: openSockets(scripted),
  opened: scripted.sockets().length,
  negotiations: scripted.requests().filter(({ api }) => api === 'ApiVersions').length,
})

/**
 * Asserts each socket's handshakes from the frames written on it: at most one negotiation, and one
 * SASL handshake and authentication on every socket that negotiated or carried other work when
 * SASL is on, none when it is off.
 * @param {ScriptedCluster} scripted
 * @param {boolean} sasl
 * @returns {void}
 */
const expectHandshakesPerSocket = (scripted, sasl) => {
  const sockets = new Map()
  for (const { node, generation, api } of scripted.requests()) {
    const key = `${node}/${generation}`
    const counts = sockets.get(key) ?? {
      ApiVersions: 0,
      SaslHandshake: 0,
      SaslAuthenticate: 0,
      work: 0,
    }
    if (api in counts) counts[api] += 1
    else counts.work += 1
    sockets.set(key, counts)
  }
  for (const [socket, { ApiVersions, SaslHandshake, SaslAuthenticate, work }] of sockets) {
    const auth = sasl && (ApiVersions > 0 || work > 0) ? 1 : 0
    expect({ socket, negotiated: ApiVersions <= 1, SaslHandshake, SaslAuthenticate }).toEqual({
      socket,
      negotiated: true,
      SaslHandshake: auth,
      SaslAuthenticate: auth,
    })
  }
}

/**
 * @param {ScriptedCluster} scripted
 * @param {object} [options] laid over the cluster options
 * @returns {Cluster} a cluster seeded with the first listener's address, idle expiry off
 */
const clusterOn = (scripted, options = {}) =>
  new Cluster({
    ...scripted.kafkaOptions({
      clientId: 'endpoint-ownership-census',
      brokers: [`${HOST}:9092`],
      requestTimeout: REQUEST_TIMEOUT,
      connectionTimeout: 5000,
    }),
    logger: newLogger(),
    authenticationTimeout: 5000,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    retry: RETRY,
    ...options,
  })

/**
 * Every client a role started, so a test that fails before its `close` does not leave the
 * client running into the next test.
 * @type {Array<{ disconnect: () => Promise<void> }>}
 */
const clients = []

/**
 * @template T
 * @param {T} client
 * @returns {T} the client, disconnected after the test whatever its outcome
 */
const owned = (client) => {
  clients.push(client)
  return client
}

/**
 * The client work of each role and the sockets and negotiations it adds to `n` warm brokers.
 * `settle` runs the work up to its steady state, `repeat` repeats it and `close` disconnects.
 */
const ROLES = {
  consumer: {
    profile: 'default',
    fetchSlots: true,
    script: (scripted) => groupScript(scripted, { batches: 0 }),
    /** One group coordinator beside both slots of every broker. */
    settled: (n) => 2 * n + 1,
    start: async (cluster, scripted) => {
      const consumer = owned(
        createConsumer({
          cluster,
          groupId: GROUP,
          maxWaitTimeInMs: 10,
          logger: newLogger(),
          retry: RETRY,
        })
      )
      await consumer.connect()
      await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
      consumer.run({ eachMessage: async () => {} })
      await waitForConsumerToJoinGroup(consumer)
      const fetches = () => scripted.requests().filter(({ api }) => api === 'Fetch').length
      await eventually(
        () => fetches() >= 1,
        () => traceOf(scripted)
      )
      return {
        during: null,
        repeat: async () => {
          const before = fetches()
          await eventually(
            () => fetches() >= before + 3,
            () => traceOf(scripted)
          )
        },
        close: () => consumer.disconnect(),
      }
    },
  },
  'transactional producer': {
    profile: 'tv2',
    fetchSlots: false,
    script: (scripted) =>
      producerScript(scripted).answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: 1,
          host: HOST,
          port: 9092,
          errorCode: 0,
          errorMessage: null,
        })),
      })),
    /** The transaction and the group coordinator beside the control slot of every broker. */
    settled: (n) => n + 2,
    start: async (cluster) => {
      const producer = owned(
        createProducer({
          cluster,
          logger: newLogger(),
          retry: PRODUCER_RETRY,
          transactionalId: 'census-tx',
        })
      )
      await producer.connect()
      const commit = async (offset) => {
        const transaction = await producer.transaction()
        await transaction.send({ topic: TOPIC, messages: [{ value: `value-${offset}` }] })
        await transaction.sendOffsets({
          consumerGroupId: GROUP,
          topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: String(offset) }] }],
        })
        await transaction.commit()
      }
      await commit(1)
      return {
        during: null,
        repeat: async () => {
          await commit(2)
          await commit(3)
        },
        close: () => producer.disconnect(),
      }
    },
  },
  admin: {
    profile: 'default',
    fetchSlots: false,
    script: (scripted) => groupScript(scripted, { batches: 0 }),
    /** A one-shot call keeps no coordinator once it settled. */
    settled: (n) => n,
    start: async (cluster, scripted) => {
      const admin = owned(createAdmin({ cluster, logger: newLogger(), retry: RETRY }))
      await admin.connect()
      const fetchOffsets = () => admin.fetchOffsets({ groupId: GROUP, topics: [TOPIC] })
      const hold = scripted.holdReply({ api: 'OffsetFetch' })
      const call = fetchOffsets()
      await hold.executed()
      const during = wire(scripted)
      const brokers = Object.keys(cluster.brokerPool.brokers).length
      hold.deliver()
      await call
      const settledOpen = () => openSockets(scripted) === brokers
      await eventually(settledOpen, () => traceOf(scripted))
      return {
        during,
        repeat: async () => {
          await fetchOffsets()
          await eventually(settledOpen, () => traceOf(scripted))
        },
        close: () => admin.disconnect(),
      }
    },
  },
}

const CENSUS = Object.keys(ROLES).flatMap((role) =>
  [
    ['three brokers', THREE],
    ['their sole broker', SOLE],
  ].flatMap(([topology, nodes]) =>
    [
      ['plaintext', false],
      ['SASL', true],
    ].map(([security, sasl]) => [role, topology, security, nodes, sasl])
  )
)

describe('Endpoint ownership census', () => {
  const clusters = []
  const scripts = []

  afterEach(async () => {
    for (const scripted of scripts.splice(0)) scripted.cancelReplyHolds()
    await Promise.all(clients.splice(0).map((client) => client.disconnect().catch(() => {})))
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
    jest.useRealTimers()
  })

  test.each(CENSUS)(
    '%s on %s over %s opens one bootstrap socket cold, the exact sockets and handshakes by role when settled and repeated, and none after disconnect',
    async (role, _topology, _security, nodes, sasl) => {
      const { profile, fetchSlots, script, settled: settledFor, start } = ROLES[role]
      const n = nodes.length
      const scripted = new ScriptedCluster({
        nodes,
        profile,
        advertise: sasl ? { SaslHandshake: [1, 1], SaslAuthenticate: [2, 2] } : {},
      })
      scripts.push(scripted)
      script(scripted)
      const cluster = clusterOn(scripted, sasl ? { sasl: SASL } : {})
      clusters.push(cluster)

      await cluster.connect()
      expect(wire(scripted)).toEqual({ open: 1, opened: 1, negotiations: 1 })
      await cluster.refreshMetadata()
      const allClosed = () => openSockets(scripted) === 0
      await eventually(allClosed, () => traceOf(scripted))
      expect(cluster.brokerPool.seedBroker).toBeUndefined()

      // Each slot is set up on its own socket and negotiates ApiVersions on it, so a warm
      // broker has negotiated once per slot and the role's Fetch adds no negotiation.
      const slots = fetchSlots ? 2 : 1
      for (const { id } of nodes) {
        const broker = cluster.brokerPool.brokers[id]
        await broker.connect()
        if (fetchSlots) await broker.connect({ apiKey: apiKeys.Fetch })
      }
      const warm = { open: slots * n, opened: 1 + slots * n, negotiations: 1 + slots * n }
      expect(wire(scripted)).toEqual(warm)

      const work = await start(cluster, scripted)
      const coordinators = settledFor(n) - slots * n
      if (work.during) {
        expect(work.during).toEqual({
          open: n + 1,
          opened: warm.opened + 1,
          negotiations: warm.negotiations + 1,
        })
      }
      const firstCoordinators = work.during ? 1 : coordinators
      const steady = {
        open: settledFor(n),
        opened: warm.opened + firstCoordinators,
        negotiations: warm.negotiations + firstCoordinators,
      }
      expect(wire(scripted)).toEqual(steady)

      await work.repeat()
      // A one-shot admin call opens its own coordinator each time; a lease kept by the
      // consumer and the producer is reused with no handshake.
      const repeated = work.during
        ? { ...steady, opened: steady.opened + 1, negotiations: steady.negotiations + 1 }
        : steady
      expect(wire(scripted)).toEqual(repeated)

      await work.close()
      await eventually(allClosed, () => traceOf(scripted))
      expect(wire(scripted)).toEqual({ ...repeated, open: 0 })
      expect(cluster.coordinatorRegistry.transports.size).toBe(0)
      expect(cluster.brokerPool.draining.size).toBe(0)
      expectHandshakesPerSocket(scripted, sasl)
      scripted.assertClean()
    },
    30000
  )

  test.each(['reply', 'drain deadline'])(
    'a partition listener that disconnects during a leader-hint move waits for the replaced connection by its %s, its drain reserved before the listener runs, no dial to the hinted address and nothing left behind',
    async (end) => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      // A client left running by an earlier test would arm its timers on this clock.
      expect(jest.getTimerCount()).toBe(0)
      const scripted = new ScriptedCluster({
        nodes: [...THREE, { id: 12, host: HOST, port: 9096 }],
      })
      scripts.push(scripted)
      const closes = []
      scripted.hook({
        onSocketClosed: ({ node, generation }) => closes.push(`${node}/${generation}`),
      })
      scripted.answer('Metadata', () => ({
        brokers: THREE.map(({ id, port }) => row(id, port)),
        controllerId: 1,
        topics: [
          {
            errorCode: 0,
            name: 'a',
            topicId: TOPIC_A,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [0, 1].map((partitionIndex) => ({
              errorCode: 0,
              partitionIndex,
              leaderId: 1,
              leaderEpoch: 5,
              replicas: [1],
              isr: [1],
              offlineReplicas: [],
            })),
          },
        ],
        errorCode: 0,
      }))
      scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: 1,
          host: HOST,
          port: 9092,
          errorCode: 0,
          errorMessage: null,
        })),
      }))
      scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
      const telemetry = trackedTelemetry()
      const cluster = clusterOn(scripted, { telemetryMetrics: telemetry.metrics })
      clusters.push(cluster)
      const { brokerPool, coordinatorRegistry: registry } = cluster
      const machine = new ClientTelemetry({
        kind: 'consumer',
        metrics: telemetry.metrics,
        transport: cluster.createTelemetryTransport(telemetry.clock),
        clock: telemetry.clock,
        config: { enableMetricsPush: true },
      })
      const slots = () =>
        new Set(
          Object.values(brokerPool.brokers).map(
            ({ connectionPool }) => connectionPool.telemetrySlot
          )
        )

      await cluster.connect()
      await cluster.addTargetTopic('a')
      for (const { id } of THREE) {
        const broker = brokerPool.brokers[id]
        await broker.connectionPool.getConnection(0)
        await broker.connectionPool.getConnection(1)
        await broker.connect()
      }
      const lease = cluster.acquireCoordinatorLease({ key: GROUP })
      await cluster.resolveCoordinator(lease)
      await cluster.sendToCoordinator(lease, (broker) =>
        broker.heartbeat({ groupId: GROUP, groupGenerationId: 1, memberId: 'member-1' })
      )
      await until(() => openSockets(scripted) === 7)
      expect(scripted.sockets()[0].destroyed).toBe(true)
      expect(brokerPool.seedBroker).toBeUndefined()
      const opened = scripted.sockets().length
      machine.resume()
      expect(telemetry.live).toEqual(slots())
      expect([telemetry.live.size, telemetry.armed()]).toEqual([3, 1])

      const replaced = brokerPool.brokers[2]
      const replacedSlot = replaced.connectionPool.telemetrySlot
      const hold = scripted.holdReply({ api: 'Metadata', node: 2 })
      const held = outcome(replaced.metadata([]))
      const written = await hold.executed()

      let atListener = null
      let closing = null
      let current = null
      cluster.onPartitionRouted(() => {
        if (closing) return
        const hinted = brokerPool.brokers[2].connectionPool
        atListener = {
          draining: [...brokerPool.draining.keys()],
          drainingPools: brokerPool.drainingPools.size,
          retired: replaced.retired,
          hinted: hinted.port,
          replacedSlot: telemetry.live.has(replacedSlot),
          hintedSlot: telemetry.live.has(hinted.telemetrySlot),
        }
        current = slots()
        closing = cluster.disconnect()
      })
      const write = cluster.hintWrite()
      const publish = () =>
        cluster.publishLeaderHints(
          {
            hints: [{ topic: 'a', partition: 0, leaderId: 2, leaderEpoch: 6 }],
            nodeEndpoints: [row(2, 9096)],
          },
          { write, topicIds: new Map([['a', TOPIC_A]]) }
        )
      expect(publish()).toBe(1)

      // Only the replaced route drains, and it already did when the listener ran.
      expect(atListener).toEqual({
        draining: [replaced],
        drainingPools: 0,
        retired: true,
        hinted: 9096,
        replacedSlot: false,
        hintedSlot: true,
      })
      const disconnected = settled(closing)
      await until(() => openSockets(scripted) === 1)
      expect(disconnected.done).toBe(false)
      expect(scripted.socketOf(2, written.generation).destroyed).toBe(false)

      if (end === 'reply') {
        hold.deliver()
        expect(await held).not.toBeInstanceOf(Error)
      } else {
        await jest.advanceTimersByTimeAsync(REQUEST_TIMEOUT - 1)
        expect(disconnected.done).toBe(false)
        await jest.advanceTimersByTimeAsync(1)
        expect((await held).constructor).toBe(KafkaJSConnectionClosedError)
      }
      await closing

      expect(openSockets(scripted)).toBe(0)
      expect(scripted.socketsOpenedTo({ host: HOST, port: 9096 })).toBe(0)
      expect(scripted.sockets()).toHaveLength(opened)
      expect([...closes].sort()).toEqual([...new Set(closes)].sort())
      expect(closes).toHaveLength(opened)
      expect(brokerPool.draining.size).toBe(0)
      expect(brokerPool.drainingPools.size).toBe(0)
      expect([registry.slots.size, registry.transports.size, registry.draining.size]).toEqual([
        0, 0, 0,
      ])
      expect([brokerPool.setupStates.refs.size, brokerPool.setupStates.live.size]).toEqual([0, 0])
      expect(jest.getTimerCount()).toBe(0)

      // Telemetry keeps one slot per node of the last table, never the replaced pool's, and one
      // armed timer for its owner, which suspending clears; it never dialed.
      expect(telemetry.live).toEqual(current)
      expect([telemetry.live.size, telemetry.armed()]).toEqual([3, 1])
      machine.suspend()
      expect(telemetry.armed()).toBe(0)
      expect([machine.handle, machine.running, machine.candidate]).toEqual([null, null, null])

      // The hint's write belongs to the closed lifecycle: publishing it again moves nothing.
      expect(publish()).toBe(0)
      await until(() => scripted.isQuiet())
      expect(scripted.sockets()).toHaveLength(opened)
      scripted.assertClean()
    },
    30000
  )

  test.each([
    ['group', COORDINATOR_TYPES.GROUP],
    ['transaction', COORDINATOR_TYPES.TRANSACTION],
  ])(
    'one-shot %s coordinator keys under constant-size node-id churn with a held coordinator setup leave transports, drains, setup references and sockets bounded after every release, and the baseline after rebind, rebootstrap and disconnect',
    async (_kind, coordinatorType) => {
      const schedule = new Schedule()
      const scripted = new ScriptedCluster({ schedule, nodes: THREE })
      scripts.push(scripted)
      let base = 0
      const ids = () => THREE.map((_, index) => base + index + 1)
      scripted.answer('Metadata', () => ({
        brokers: THREE.map(({ port }, index) => row(base + index + 1, port)),
        controllerId: base + 1,
        topics: [],
        errorCode: 0,
      }))
      scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: base + 1,
          host: HOST,
          port: 9092,
          errorCode: 0,
          errorMessage: null,
        })),
      }))
      const cluster = clusterOn(scripted, { requestTimeout: 5000 })
      clusters.push(cluster)
      const { brokerPool, coordinatorRegistry: registry } = cluster

      const expectBounded = async () => {
        await eventually(
          () =>
            registry.draining.size === 0 &&
            brokerPool.draining.size === 0 &&
            brokerPool.drainingPools.size === 0,
          () => traceOf(scripted)
        )
        const { setupStates } = brokerPool
        expect({
          slots: registry.slots.size,
          transports: registry.transports.size,
          table: Object.keys(brokerPool.brokers).sort(),
          live: setupStates.live.size,
          failed: [...setupStates.entries]
            .filter(([, { failures }]) => failures > 0)
            .map(([address]) => address),
          blackouts: setupStates.blackouts.size,
        }).toEqual({
          slots: 0,
          transports: 0,
          table: ids().map(String).sort(),
          live: 0,
          failed: [],
          blackouts: 0,
        })
        // An entry a cancelled setup left is kept only while a pool at its address lives.
        expect(setupStates.entries.size).toBeLessThanOrEqual(THREE.length)
        expect([...setupStates.refs.values()].every((count) => count === 1)).toBe(true)
        expect(setupStates.refs.size).toBeLessThanOrEqual(THREE.length)
        expect(openSockets(scripted)).toBeLessThanOrEqual(THREE.length)
      }
      const oneShot = async (key) => {
        const lease = cluster.acquireCoordinatorLease({ coordinatorType, key })
        try {
          await cluster.resolveCoordinator(lease)
          await cluster.sendToCoordinator(lease, (broker) => broker.metadata([]))
        } finally {
          lease.release()
        }
      }

      await cluster.connect()
      await cluster.refreshMetadata()
      for (let round = 1; round <= 3; round += 1) {
        for (const id of ids()) await brokerPool.brokers[id].connect()
        const lease = cluster.acquireCoordinatorLease({ coordinatorType, key: `held-${round}` })
        const gate = schedule.hold({ api: 'ApiVersions' })
        const resolving = outcome(cluster.resolveCoordinator(lease))
        await gate.arrived()
        base += 10
        await cluster.refreshMetadata()
        lease.release()
        gate.release()
        await resolving
        await expectBounded()

        await oneShot(`one-shot-${round}`)
        await expectBounded()
      }

      const lease = cluster.acquireCoordinatorLease({ coordinatorType, key: 'rebind' })
      await cluster.resolveCoordinator(lease)
      base += 10
      await cluster.refreshMetadata()
      const rebound = await cluster.resolveCoordinator(lease, { force: true })
      expect(rebound.nodeId).toBe(base + 1)
      await eventually(
        () => registry.draining.size === 0,
        () => traceOf(scripted)
      )
      expect(registry.transports.size).toBe(1)
      lease.release()
      await expectBounded()

      await brokerPool.rebootstrap('required')
      await cluster.refreshMetadata()
      await expectBounded()
      expect(brokerPool.seedBroker).toBeUndefined()

      await cluster.disconnect()
      expect(openSockets(scripted)).toBe(0)
      expect([registry.slots.size, registry.transports.size, registry.draining.size]).toEqual([
        0, 0, 0,
      ])
      expect([brokerPool.draining.size, brokerPool.drainingPools.size]).toEqual([0, 0])
      expect([
        brokerPool.setupStates.refs.size,
        brokerPool.setupStates.live.size,
        brokerPool.setupStates.entries.size,
      ]).toEqual([0, 0, 0])
      scripted.assertClean()
    },
    30000
  )

  test('the soak probe reads coordinator pools and their in-flight work by identity, and reports pools by role with retired sockets apart', async () => {
    const scripted = groupScript(new ScriptedCluster({ nodes: SOLE }), { batches: 0 })
    scripts.push(scripted)
    const { kafka, probe } = instrument(scripted.kafkaOptions({ retry: RETRY }), {
      activeResources: false,
      socketIdentities: true,
    })
    const admin = kafka.admin()
    await admin.connect()
    // The first Metadata answer retires the bootstrap socket; node 1's control socket stays.
    await admin.fetchTopicMetadata({ topics: [TOPIC] })
    await eventually(
      () => scripted.sockets()[0].destroyed && openSockets(scripted) === 1,
      () => traceOf(scripted)
    )
    const hold = scripted.holdReply({ api: 'OffsetFetch' })
    const call = outcome(admin.fetchOffsets({ groupId: GROUP, topics: [TOPIC] }))
    await hold.executed()
    await eventually(
      () => openSockets(scripted) === 2,
      () => traceOf(scripted)
    )
    await flush()

    const during = await probe.snapshot()
    expect(during.pools).toEqual({
      ordinary: 1,
      bootstrap: 0,
      coordinator: 1,
      draining: 0,
      retiredSockets: 0,
    })
    expect(during.queueDepth).toBe(1)
    expect(during.sockets.open).toBe(2)
    expect(during.socketNodes).toEqual([`${HOST}:9092`])

    hold.deliver()
    expect(await call).not.toBeInstanceOf(Error)
    await admin.disconnect()
    const after = await probe.snapshot()
    expect(after.pools).toEqual({
      ordinary: 0,
      bootstrap: 0,
      coordinator: 0,
      draining: 0,
      retiredSockets: 0,
    })
    expect(after.queueDepth).toBe(0)
    expect(after.sockets.open).toBe(0)
    scripted.assertClean()
  }, 30000)

  test('the soak probe counts a broker moved while its written request is held as one draining pool with one retired socket, apart from the live pool, and both return to zero once the reply drains it', async () => {
    const scripted = groupScript(new ScriptedCluster({ nodes: SOLE }), { batches: 0 })
    scripts.push(scripted)
    const { kafka, probe } = instrument(scripted.kafkaOptions({ retry: RETRY }), {
      activeResources: false,
      socketIdentities: true,
    })
    const { symbol, value: createCluster } = privateOf(kafka, 'createCluster')
    let cluster = null
    kafka[symbol] = (...args) => (cluster = createCluster(...args))
    const admin = kafka.admin()
    await admin.connect()
    await cluster.addTargetTopic(TOPIC)
    const { brokerPool } = cluster
    const replaced = brokerPool.brokers[1]
    await replaced.connect()
    const hold = scripted.holdReply({ api: 'Metadata', node: 1 })
    const held = outcome(replaced.metadata([]))
    await hold.executed()
    await eventually(
      () => scripted.sockets()[0].destroyed && openSockets(scripted) === 1,
      () => traceOf(scripted)
    )

    // A hint moves node 1 to a port nothing listens on; its old pool keeps the written request.
    const write = cluster.hintWrite()
    const moved = cluster.publishLeaderHints(
      {
        hints: [{ topic: TOPIC, partition: 0, leaderId: 1, leaderEpoch: 6 }],
        nodeEndpoints: [row(1, 9096)],
      },
      { write, topicIds: new Map([[TOPIC, TOPIC_ID]]) }
    )
    expect([moved, replaced.retired, brokerPool.draining.has(replaced)]).toEqual([1, true, true])
    await flush()

    const draining = await probe.snapshot()
    expect(draining.pools).toEqual({
      ordinary: 1,
      bootstrap: 0,
      coordinator: 0,
      draining: 1,
      retiredSockets: 1,
    })
    expect(draining.queueDepth).toBe(1)
    expect(draining.sockets.open).toBe(1)

    hold.deliver()
    expect(await held).not.toBeInstanceOf(Error)
    await eventually(
      () => brokerPool.draining.size === 0 && openSockets(scripted) === 0,
      () => traceOf(scripted)
    )
    const drained = await probe.snapshot()
    expect(drained.pools).toEqual({
      ordinary: 1,
      bootstrap: 0,
      coordinator: 0,
      draining: 0,
      retiredSockets: 0,
    })
    expect(drained.queueDepth).toBe(0)
    expect(drained.sockets.open).toBe(0)

    await admin.disconnect()
    const after = await probe.snapshot()
    expect(after.pools).toEqual({
      ordinary: 0,
      bootstrap: 0,
      coordinator: 0,
      draining: 0,
      retiredSockets: 0,
    })
    expect(scripted.socketsOpenedTo({ host: HOST, port: 9096 })).toBe(0)
    scripted.assertClean()
  }, 30000)
})
