let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const Cluster = require('../index')
const ClientTelemetry = require('../../telemetry/client')
const TelemetryMetrics = require('../../telemetry/metrics')
const { KafkaJSConnectionError } = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const GROUP_G = 'group-G'

/** Lets every ready microtask and I/O callback run. */
const flush = async (turns = 6) => {
  for (let i = 0; i < turns; i += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
}

/**
 * Records how a promise settles without awaiting it, so a test can assert that it already
 * settled instead of waiting on it.
 * @param {Promise<unknown>} promise
 * @returns {{ done: boolean, value: unknown }} `value` is the result or the rejection
 */
const settled = (promise) => {
  const state = { done: false, value: undefined }
  const record = (value) => Object.assign(state, { done: true, value })
  promise.then(record, record)
  return state
}

/**
 * Asserts the refusal of a request on a replaced connection: exactly `KafkaJSConnectionError`,
 * not a subclass such as `KafkaJSConnectionClosedError`.
 * @param {unknown} error
 * @returns {void}
 */
const expectReplaced = (error) => {
  expect(error).toBeInstanceOf(KafkaJSConnectionError)
  expect(error.constructor).toBe(KafkaJSConnectionError)
  expect(error.message).toBe('This broker connection was replaced')
}

/**
 * Puts node 2 first wherever the client shuffles, so discovery and refreshes use node 2 and never
 * queue behind work held on node 1.
 * @param {unknown[]} items
 * @returns {unknown[]}
 */
const nodeTwoFirst = (items) => [
  ...items.filter((item) => item === '2'),
  ...items.filter((item) => item !== '2'),
]

/**
 * @param {Promise<unknown>} promise
 * @returns {Promise<unknown>} the value, or the error it rejected with
 */
const outcome = (promise) => promise.catch((error) => error)

/**
 * @param {import('../../broker')} broker
 * @returns {number} requests queued on `broker`'s connections and not yet written
 */
const queuedRequests = (broker) =>
  broker.connectionPool.pool.reduce(
    (total, connection) => total + connection.requestQueue.pending.length,
    0
  )

const SENDS = {
  /** @param {import('../../broker')} broker @returns {Promise<object>} a control-slot request */
  Metadata: (broker) => broker.metadata([]),
  /** @param {import('../../broker')} broker @returns {Promise<object>} a Fetch-slot request */
  Fetch: (broker) =>
    broker.fetch({
      maxWaitTime: 100,
      minBytes: 1,
      maxBytes: 1024,
      topicIds: new Map([[TOPIC, TOPIC_ID]]),
      topics: [{ topic: TOPIC, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1024 }] }],
    }),
  /** @param {import('../../broker')} broker @returns {Promise<object>} a control-slot request */
  ListOffsets: (broker) =>
    broker.listOffsets({ topics: [{ topic: TOPIC, partitions: [{ partition: 0 }] }] }),
}

/** @returns {object[]} one record for partition 0 of the topic, at sequence 7 */
const topicData = () => [
  {
    topic: TOPIC,
    partitions: [{ partition: 0, firstSequence: 7, messages: [{ key: 'k', value: 'v' }] }],
  },
]

/** Control-slot requests a port move must refuse while they are queued unwritten. */
const QUEUED = {
  'idempotent Produce': {
    api: 'Produce',
    /** @param {import('../../broker')} broker @returns {Promise<object>} */
    send: (broker) =>
      broker.produce({ topicData: topicData(), producerId: 1000, producerEpoch: 0 }),
  },
  'transactional Produce': {
    api: 'Produce',
    /** @param {import('../../broker')} broker @returns {Promise<object>} */
    send: (broker) =>
      broker.produce({
        topicData: topicData(),
        transactionalId: 'tx-1',
        producerId: 1000,
        producerEpoch: 0,
      }),
  },
  'acks=0 Produce': {
    api: 'Produce',
    /** @param {import('../../broker')} broker @returns {Promise<object>} */
    send: (broker) => broker.produce({ topicData: topicData(), acks: 0 }),
  },
  'controller ElectLeaders': {
    api: 'ElectLeaders',
    /** @param {import('../../broker')} broker @returns {Promise<object>} */
    send: (broker) => broker.electLeaders({ topicPartitions: [{ topic: TOPIC, partitions: [0] }] }),
  },
  'admin DescribeCluster': {
    api: 'DescribeCluster',
    /** @param {import('../../broker')} broker @returns {Promise<object>} */
    send: (broker) => broker.describeCluster({}),
  },
}

/** A telemetry push body for a test that writes on telemetry's own socket directly. */
const pushOf = (clientInstanceId) => ({
  clientInstanceId,
  subscriptionId: 1,
  terminating: false,
  compressionType: 0,
  metrics: Buffer.alloc(0),
})

/** @returns {{ clock: object, timers: object[] }} a manual telemetry clock that records its timers */
const manualClock = () => {
  const timers = []
  const clock = {
    time: 0,
    now: () => clock.time,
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
  return { clock, timers }
}

/**
 * Runs the telemetry client's armed schedule timer (not its 30 second watchdog) at its due time.
 * @param {{ clock: object, timers: object[] }} manual
 * @returns {void}
 */
const fireSchedule = ({ clock, timers }) => {
  const timer = timers.find(({ cleared, fired, delay }) => !cleared && !fired && delay !== 30000)
  timer.fired = true
  clock.time += timer.delay
  timer.fn()
}

/**
 * A connected cluster with both ordinary slots of node 1 open and group G bound to its own
 * coordinator transport at node 1's address. Node 1 is reachable at 9092 and, once Metadata moves
 * it, at 19092 (physical node 11); node 2 serves discovery.
 * @param {object} [options]
 * @param {number} [options.requestTimeout=5000]
 * @param {boolean} [options.enforceRequestTimeout=false]
 * @returns {Promise<object>} the scripted cluster, the cluster, ordinary broker 1, G's lease and
 *   binding, the coordinator socket generation and `moveNode1`, `moveG`
 */
const start = async ({ requestTimeout = 5000, enforceRequestTimeout = false } = {}) => {
  const scripted = new ScriptedCluster({
    nodes: [
      { id: 1, host: HOST, port: 9092 },
      { id: 2, host: HOST, port: 9093 },
      { id: 11, host: HOST, port: 19092 },
    ],
    profile: 'telemetry',
    advertise: { Produce: [11, 13], ElectLeaders: [2, 2], DescribeCluster: [2, 2] },
  })
  let node1Port = 9092
  let gPort = 9092
  scripted.answer('Metadata', () => ({
    brokers: [
      { nodeId: 1, host: HOST, port: node1Port, rack: null },
      { nodeId: 2, host: HOST, port: 9093, rack: null },
    ],
    controllerId: 1,
    topics: [],
    errorCode: 0,
  }))
  scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
    throttleTime: 0,
    coordinators: coordinatorKeys.map((key) => ({
      key,
      nodeId: 1,
      host: HOST,
      port: gPort,
      errorCode: 0,
      errorMessage: '',
    })),
  }))
  scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
  scripted.answer('JoinGroup', ({ protocolType, groupProtocols: [protocol] }) => ({
    protocolType,
    memberId: 'member-1',
    generationId: 1,
    leaderId: 'member-1',
    groupProtocol: protocol.name,
    members: [{ memberId: 'member-1', groupInstanceId: null, memberMetadata: protocol.metadata }],
  }))
  scripted.answer('ListOffsets', ({ topics }) => ({
    topics: topics.map(({ name, partitions }) => ({
      name,
      partitions: partitions.map(({ partitionIndex }) => ({
        partitionIndex,
        errorCode: 0,
        timestamp: '-1',
        offset: '0',
        leaderEpoch: -1,
      })),
    })),
  }))
  scripted.answer('Fetch', ({ topics }) => ({
    partitions: topics[0].partitions.map(({ partition }) => ({
      partition,
      errorCode: 0,
      records: false,
    })),
  }))

  const cluster = new Cluster({
    brokers: [`${HOST}:9092`],
    clientId: 'endpoint-ownership-wire',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout: 5000,
    authenticationTimeout: 5000,
    requestTimeout,
    enforceRequestTimeout,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    isolationLevel: 0,
    retry: { retries: 0, initialRetryTime: 1 },
  })
  await cluster.connect()
  await cluster.brokerPool.refreshMetadata([])

  const broker1 = await cluster.findBroker({ nodeId: '1' })
  await broker1.connectionPool.getConnection(0)
  await broker1.connectionPool.getConnection(1)
  await broker1.connect()
  await (await cluster.findBroker({ nodeId: '2' })).connect()

  const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
  const bindingG = await cluster.resolveCoordinator(leaseG)
  const coordinatorGeneration = scripted.socketsOpenedTo({ host: HOST, port: 9092 })

  return {
    scripted,
    cluster,
    broker1,
    leaseG,
    bindingG,
    coordinatorGeneration,
    rebootstrap: jest.spyOn(cluster.brokerPool, 'rebootstrap'),
    removeBroker: jest.spyOn(cluster.brokerPool, 'removeBroker'),
    /** Has Metadata advertise node 1 at 19092 from now on, and refreshes through node 2. */
    moveNode1: async () => {
      node1Port = 19092
      await cluster.brokerPool.refreshMetadata([])
    },
    /** Has FindCoordinator answer G at 19092 from now on, and rebinds G. */
    moveG: async () => {
      gPort = 19092
      return cluster.resolveCoordinator(leaseG, { force: true })
    },
  }
}

/**
 * @param {object} env what `start` returned
 * @returns {Promise<object>} a heartbeat of G on its current binding
 */
const heartbeatG = ({ cluster, leaseG }) =>
  cluster.sendToCoordinator(leaseG, (broker) =>
    broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'member-1' })
  )

/**
 * @param {ScriptedCluster} scripted
 * @param {string} api
 * @param {number} node physical node
 * @returns {object[]} the requests of `api` written to `node`
 */
const written = (scripted, api, node) =>
  scripted.requests().filter((record) => record.api === api && record.node === node)

/**
 * @param {ScriptedCluster} scripted
 * @param {object} record a logged request
 * @returns {object[]} the requests of its API written to its node from `record` on
 */
const writtenFrom = (scripted, record) =>
  written(scripted, record.api, record.node).filter(({ order }) => order >= record.order)

describe('Endpoint ownership on the wire', () => {
  let env = null

  beforeEach(() => {
    mockPeerOrder = nodeTwoFirst
  })

  afterEach(async () => {
    mockPeerOrder = (items) => items
    if (env) {
      env.telemetry?.suspend()
      env.scripted.cancelReplyHolds()
      await env.cluster.disconnect({ drainTimeout: 0 }).catch(() => {})
      env = null
    }
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  test.each(['Metadata', 'Fetch'])(
    'an ordinary port move refuses the %s request queued behind a written one, answers the written one once on its old socket and leaves the coordinator transport alone',
    async (api) => {
      env = await start()
      const { scripted, cluster, broker1, leaseG, bindingG, coordinatorGeneration } = env
      const send = SENDS[api]

      const hold = scripted.holdReply({ api, node: 1 })
      const held = outcome(send(broker1))
      const heldRecord = await hold.executed()
      const queued = settled(send(broker1))
      await flush()
      expect(queuedRequests(broker1)).toBe(1)

      await env.moveNode1()
      await flush()

      expect(broker1.retired).toBe(true)
      expect(cluster.brokerPool.brokers[1]).not.toBe(broker1)
      expect(cluster.brokerPool.brokers[1].connectionPool.port).toBe(19092)
      expect(queued.done).toBe(true)
      expectReplaced(queued.value)
      expect(queuedRequests(broker1)).toBe(0)

      hold.deliver()
      expect(await held).not.toBeInstanceOf(Error)
      await flush()
      expect(writtenFrom(scripted, heldRecord)).toEqual([heldRecord])
      expect(heldRecord.answeredOrder).toBeDefined()

      const moved = await cluster.findBroker({ nodeId: '1' })
      await send(moved)
      expect(written(scripted, api, 11)).toHaveLength(1)

      expect(bindingG.transport.pool.retired).toBe(false)
      expect(leaseG.binding).toBe(bindingG)
      expect(scripted.socketOf(1, coordinatorGeneration).destroyed).toBe(false)
      await heartbeatG(env)
      expect(written(scripted, 'Heartbeat', 1).map(({ generation }) => generation)).toEqual([
        coordinatorGeneration,
      ])
      expect(env.rebootstrap).not.toHaveBeenCalled()
    }
  )

  test.each(Object.keys(QUEUED))(
    'an ordinary port move refuses the %s queued behind a written Metadata request before any reply, never writes it on the old socket, refuses later arrivals each with its own error and answers the written one once',
    async (row) => {
      env = await start()
      const { scripted, cluster, broker1 } = env
      const { api, send } = QUEUED[row]
      expect(await cluster.findControllerBroker()).toBe(broker1)

      const hold = scripted.holdReply({ api: 'Metadata', node: 1 })
      const held = outcome(broker1.metadata([]))
      const heldRecord = await hold.executed()
      const queued = settled(send(broker1))
      await flush()
      expect(queuedRequests(broker1)).toBe(1)

      await env.moveNode1()
      await flush()

      expect(broker1.retired).toBe(true)
      expect(queued.done).toBe(true)
      expectReplaced(queued.value)
      expect(queuedRequests(broker1)).toBe(0)

      const fence = jest.spyOn(broker1.connectionPool, 'retire')
      const late = [await outcome(send(broker1)), await outcome(broker1.connect())]
      late.forEach(expectReplaced)
      expect(new Set([queued.value, ...late]).size).toBe(3)
      expect(fence).not.toHaveBeenCalled()

      hold.deliver()
      expect(await held).not.toBeInstanceOf(Error)
      await flush()
      expect(writtenFrom(scripted, heldRecord)).toEqual([heldRecord])
      expect(heldRecord.answeredOrder).toBeDefined()
      expect(written(scripted, api, 1)).toEqual([])

      await outcome(send(await cluster.findBroker({ nodeId: '1' })))
      expect(written(scripted, api, 11)).toHaveLength(1)
      expect(env.rebootstrap).not.toHaveBeenCalled()
    }
  )

  test("an ordinary port move refuses the telemetry push queued behind a written one on telemetry's own socket before any reply and never writes it there", async () => {
    env = await start()
    const { scripted, cluster } = env
    const manual = manualClock()
    const client = new ClientTelemetry({
      kind: 'producer',
      metrics: new TelemetryMetrics({ kind: 'producer' }),
      transport: cluster.createTelemetryTransport(manual.clock),
      clock: manual.clock,
      config: { enableMetricsPush: true },
    })
    env.telemetry = client

    client.resume()
    fireSchedule(manual)
    for (let turn = 0; turn < 100 && client.state !== 'READY'; turn += 1) await flush(1)
    expect(client.state).toBe('READY')
    expect(client.candidate).toMatchObject({ nodeId: 1, host: HOST, port: 9092 })
    const { handle } = client

    const hold = scripted.holdReply({ api: 'PushTelemetry', node: 1 })
    const held = outcome(handle.push(pushOf(client.uuid), { guard: () => null }))
    const heldRecord = await hold.executed()
    const queued = settled(handle.push(pushOf(client.uuid), { guard: () => null }))
    await flush()
    expect(queued.done).toBe(false)

    await env.moveNode1()
    await flush()

    // Node 2 is connected, so telemetry reopens its own socket there at once.
    expect(client.candidate).toMatchObject({ nodeId: 2 })
    for (let turn = 0; turn < 100 && client.handle?.isConnected() !== true; turn += 1)
      await flush(1)
    expect(client.handle?.isConnected()).toBe(true)
    expect(client.handle).not.toBe(handle)
    expect(queued.done).toBe(true)
    expectReplaced(queued.value)
    expect(await held).toBeInstanceOf(Error)
    expect(scripted.socketOf(1, heldRecord.generation).destroyed).toBe(true)
    expect(written(scripted, 'PushTelemetry', 1)).toEqual([heldRecord])
    expect(heldRecord.answeredOrder).toBeUndefined()
  })

  test('a coordinator port move writes the ordinary request queued behind a written one on the same ordinary socket', async () => {
    env = await start()
    const { scripted, broker1, leaseG } = env
    const generations = broker1.connectionPool.pool.map(({ generation }) => generation)

    const hold = scripted.holdReply({ api: 'Metadata', node: 1 })
    const held = outcome(broker1.metadata([]))
    const heldRecord = await hold.executed()
    const queued = outcome(broker1.metadata([]))
    await flush()
    expect(queuedRequests(broker1)).toBe(1)

    const movedBinding = await env.moveG()
    expect(movedBinding.port).toBe(19092)
    expect(leaseG.binding).toBe(movedBinding)
    expect(queuedRequests(broker1)).toBe(1)

    hold.deliver()
    expect(await held).not.toBeInstanceOf(Error)
    expect(await queued).not.toBeInstanceOf(Error)
    const onNode1 = writtenFrom(scripted, heldRecord)
    expect(onNode1.map(({ generation }) => generation)).toEqual([
      heldRecord.generation,
      heldRecord.generation,
    ])
    expect(broker1.retired).toBe(false)
    expect(env.cluster.brokerPool.brokers[1]).toBe(broker1)
    expect(broker1.connectionPool.pool.map(({ generation }) => generation)).toEqual(generations)
    expect(env.removeBroker).not.toHaveBeenCalled()
    expect(env.rebootstrap).not.toHaveBeenCalled()
  })

  test('a JoinGroup held past the 30 second request timeout on the coordinator transport leaves Metadata, ListOffsets and Fetch on the ordinary broker answered and every socket open', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    env = await start({ requestTimeout: 30000, enforceRequestTimeout: true })
    const { scripted, cluster, broker1, leaseG, coordinatorGeneration } = env

    const hold = scripted.holdReply({ api: 'JoinGroup' })
    let joined = false
    const join = cluster
      .sendToCoordinator(leaseG, (broker) =>
        broker.joinGroup({
          groupId: GROUP_G,
          sessionTimeout: 30000,
          rebalanceTimeout: 60000,
          memberId: '',
          groupProtocols: [{ name: 'a', metadata: Buffer.alloc(0) }],
        })
      )
      .finally(() => {
        joined = true
      })
    const joinRecord = await hold.executed()
    expect(joinRecord).toMatchObject({ node: 1, generation: coordinatorGeneration })

    jest.advanceTimersByTime(31000)
    await flush()
    const answers = await Promise.all(Object.keys(SENDS).map((api) => SENDS[api](broker1)))
    jest.advanceTimersByTime(31000)
    await flush()

    expect(answers).toHaveLength(3)
    const ordinary = Object.keys(SENDS).map((api) => written(scripted, api, 1).at(-1))
    expect(ordinary.every(({ answeredOrder }) => answeredOrder !== undefined)).toBe(true)
    expect(joined).toBe(false)
    for (const generation of [coordinatorGeneration, ...ordinary.map((r) => r.generation)]) {
      expect(scripted.socketOf(1, generation).destroyed).toBe(false)
    }
    expect(ordinary.map(({ generation }) => generation)).not.toContain(coordinatorGeneration)

    hold.deliver()
    await expect(join).resolves.toMatchObject({ memberId: 'member-1' })
    expect(written(scripted, 'JoinGroup', 1)).toHaveLength(1)
    expect(env.removeBroker).not.toHaveBeenCalled()
    expect(env.rebootstrap).not.toHaveBeenCalled()
  })

  test.each(['coordinator', 'ordinary'])(
    'losing the %s socket fails only its own request: the other role answers its written request once and keeps its sockets, broker and binding',
    async (lost) => {
      env = await start()
      const { scripted, cluster, broker1, leaseG, bindingG } = env

      const heartbeatHold = scripted.holdReply({ api: 'Heartbeat' })
      const metadataHold = scripted.holdReply({ api: 'Metadata', node: 1 })
      const heartbeat = outcome(heartbeatG(env))
      const metadata = outcome(broker1.metadata([]))
      const heartbeatRecord = await heartbeatHold.executed()
      const metadataRecord = await metadataHold.executed()
      expect(heartbeatRecord.generation).not.toBe(metadataRecord.generation)

      const [lostRecord, keptHold, kept, failed, keptRecord] =
        lost === 'coordinator'
          ? [heartbeatRecord, metadataHold, metadata, heartbeat, metadataRecord]
          : [metadataRecord, heartbeatHold, heartbeat, metadata, heartbeatRecord]
      scripted.clientLoss(1, lostRecord.generation)
      expect(await failed).toBeInstanceOf(KafkaJSConnectionError)
      await flush()

      expect(scripted.socketOf(1, keptRecord.generation).destroyed).toBe(false)
      keptHold.deliver()
      expect(await kept).not.toBeInstanceOf(Error)
      await flush()
      expect(writtenFrom(scripted, keptRecord)).toEqual([keptRecord])
      expect(keptRecord.answeredOrder).toBeDefined()

      if (lost === 'coordinator') {
        expect(broker1.retired).toBe(false)
        expect(cluster.brokerPool.brokers[1]).toBe(broker1)
        expect(env.removeBroker).not.toHaveBeenCalled()
      } else {
        expect(bindingG.transport.pool.retired).toBe(false)
        expect(leaseG.binding).toBe(bindingG)
      }
      expect(env.rebootstrap).not.toHaveBeenCalled()
    }
  )
})
