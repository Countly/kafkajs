const Cluster = require('../../cluster')
const ClientTelemetry = require('../client')
const TelemetryMetrics = require('../metrics')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { newLogger } = require('testHelpers')

/** @returns {Promise<void>} one event-loop turn */
const turn = () => new Promise((resolve) => setImmediate(resolve))

/**
 * @param {() => boolean} condition what the scripted cluster is expected to reach
 * @returns {Promise<void>} resolves once it holds, and fails the test when it never does
 */
const until = async (condition) => {
  for (let attempt = 0; attempt < 100 && !condition(); attempt++) await turn()
  expect(condition()).toBe(true)
}

/** @returns {Promise<void>} ten event-loop turns */
const settle = async () => {
  for (let attempt = 0; attempt < 10; attempt++) await turn()
}

/** @returns {{ clock: object, timers: object[] }} a manual clock that records every timer */
const fakeClock = () => {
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
 * Runs the client's armed schedule timer (not its 30 second watchdog) at its due time.
 * @param {{ clock: object, timers: object[] }} manual
 * @returns {void}
 */
const fire = ({ clock, timers }) => {
  const timer = timers.find(({ cleared, fired, delay }) => !cleared && !fired && delay !== 30000)
  timer.fired = true
  clock.time += timer.delay
  timer.fn()
}

/** @returns {object[]} armed schedule timers, the 30 second watchdog left out */
const armedTimers = ({ timers }) =>
  timers.filter(({ cleared, fired, delay }) => !cleared && !fired && delay !== 30000)

/** @returns {number} how many schedule timers are armed */
const armed = (manual) => armedTimers(manual).length

/** @returns {object|undefined} the armed schedule timer `fire` would run */
const next = (manual) => armedTimers(manual)[0]

const TELEMETRY_APIS = ['GetTelemetrySubscriptions', 'PushTelemetry']

/**
 * A cluster whose Metadata lists node 0 and node 1 (node 1 at node1:9092 until `node1.port` or
 * `node1.listed` changes it; node 11 serves its moved endpoint node1:9192), and a telemetry client
 * on a manual clock. Every check of whether Metadata still advertises a telemetry candidate is
 * recorded with the broker table size it saw.
 * @returns {Promise<object>} the scripted cluster, cluster, client, clock, node 1 switches, the
 *   recorded checks, the telemetry pool builder spy and `telemetry()`
 */
const start = async () => {
  const scripted = createScriptedCluster({
    profile: 'telemetry',
    nodes: [
      { id: 0, host: 'node0', port: 9092 },
      { id: 1, host: 'node1', port: 9092 },
      { id: 11, host: 'node1', port: 9192 },
    ],
  })
  const node1 = { port: 9092, listed: true }
  scripted.answer('Metadata', () => ({
    brokers: [
      { nodeId: 0, host: 'node0', port: 9092, rack: null },
      ...(node1.listed ? [{ nodeId: 1, host: 'node1', port: node1.port, rack: null }] : []),
    ],
    controllerId: 0,
    topics: [],
    errorCode: 0,
  }))
  // The wire vectors answer with a 25 ms throttle, which the dedicated socket would wait out in
  // real time before its next request.
  scripted.answer('GetTelemetrySubscriptions', () => ({ throttleTime: 0 }))
  scripted.answer('PushTelemetry', () => ({ throttleTime: 0 }))
  const cluster = new Cluster({
    logger: newLogger(),
    brokers: ['node0:9092'],
    socketFactory: scripted.socketFactory,
    clientId: 'telemetry-move',
    connectionTimeout: 1000,
    requestTimeout: 1000,
    enforceRequestTimeout: false,
    retry: { retries: 0 },
    allowAutoTopicCreation: false,
    maxInFlightRequests: 5,
  })
  const pool = cluster.brokerPool
  const advertised = pool.telemetryAdvertised
  const checks = []
  jest.spyOn(pool, 'telemetryAdvertised').mockImplementation((candidate) => {
    const result = advertised.call(pool, candidate)
    checks.push({ nodeId: candidate.nodeId, table: Object.keys(pool.brokers).length, result })
    return result
  })
  const manual = fakeClock()
  const metrics = new TelemetryMetrics({ kind: 'producer' })
  const client = new ClientTelemetry({
    kind: 'producer',
    metrics,
    transport: cluster.createTelemetryTransport(manual.clock),
    clock: manual.clock,
    config: { enableMetricsPush: true },
  })
  return {
    scripted,
    cluster,
    client,
    metrics,
    manual,
    node1,
    checks,
    built: jest.spyOn(cluster.connectionPoolBuilder, 'buildTelemetry'),
    /** @returns {Array<[string, number]>} each telemetry request as `[api, node]`, in order */
    telemetry: () =>
      scripted
        .requests()
        .filter(({ api }) => TELEMETRY_APIS.includes(api))
        .map(({ api, node }) => [api, node]),
  }
}

/**
 * Connects the client and an ordinary node 1 at its listed endpoint, so telemetry picks node 1.
 * @param {object} env what `start` returned
 * @returns {Promise<import('../../broker')>} the ordinary broker of node 1
 */
const onNode1 = async ({ cluster }) => {
  await cluster.connect()
  await cluster.brokerPool.refreshMetadata([])
  const broker = cluster.brokerPool.brokers[1]
  await broker.connect()
  return broker
}

describe('Telemetry leaves an endpoint Metadata withdrew', () => {
  let env = null

  afterEach(async () => {
    if (env) {
      env.scripted.cancelReplyHolds()
      env.client.suspend()
      await env.cluster.disconnect()
      env = null
    }
    jest.restoreAllMocks()
  })

  test("a Get held on the old endpoint of a moved broker is abandoned, its socket closes, its late failure is ignored, and the next Get goes to the broker's new endpoint", async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1, built } = env
    const oldBroker = await onNode1(env)

    const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    client.resume()
    fire(manual)
    const getRecord = await hold.executed()
    expect(getRecord.node).toBe(1)
    expect(client.candidate).toMatchObject({ nodeId: 1, host: 'node1', port: 9092 })

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(oldBroker.retired).toBe(true)
    expect(client.candidate).toBeNull()
    expect(client.handle).toBeNull()
    expect(client.running).toBeNull()
    expect(scripted.socketOf(1, getRecord.generation).destroyed).toBe(true)
    expect(getRecord.answeredOrder).toBeUndefined()
    expect(client.failures).toBe(0)
    expect(client.state).not.toBe('BACKOFF')

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions') === 2)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 1],
      ['GetTelemetrySubscriptions', 11],
    ])
    expect(built).toHaveBeenCalledTimes(2)
    expect(built.mock.calls[1][0]).toMatchObject({ nodeId: 1, host: 'node1', port: 9192 })
  })

  test('a Get held on a broker Metadata dropped is abandoned, its socket closes, and the next Get goes to a listed broker', async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1, built } = env
    await onNode1(env)

    const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    client.resume()
    fire(manual)
    const getRecord = await hold.executed()
    expect(getRecord.node).toBe(1)

    node1.listed = false
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(cluster.brokerPool.brokers[1]).toBeUndefined()
    expect(client.candidate).toBeNull()
    expect(client.running).toBeNull()
    expect(scripted.socketOf(1, getRecord.generation).destroyed).toBe(true)
    expect(getRecord.answeredOrder).toBeUndefined()
    expect(client.failures).toBe(0)

    await cluster.brokerPool.brokers[0].connect()
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions') === 2)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 1],
      ['GetTelemetrySubscriptions', 0],
    ])
    expect(built.mock.calls.map(([candidate]) => candidate.nodeId)).toEqual([1, 0])
  })

  test("a push written on the old endpoint of a moved broker stays counted, its socket closes, and the next push goes to the broker's new endpoint", async () => {
    env = await start()
    const { scripted, cluster, client, metrics, manual, node1 } = env
    await onNode1(env)

    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    const hold = scripted.holdReply({ api: 'PushTelemetry' })
    const written = jest.spyOn(metrics, 'written')
    const abandoned = jest.spyOn(metrics, 'abandon')
    fire(manual)
    const pushRecord = await hold.executed()
    expect(pushRecord.node).toBe(1)
    expect(client.running.written).toBe(true)

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.candidate).toBeNull()
    expect(client.running).toBeNull()
    expect(scripted.socketOf(1, pushRecord.generation).destroyed).toBe(true)
    expect(pushRecord.answeredOrder).toBeUndefined()
    expect(written).toHaveBeenCalledTimes(1)
    expect(abandoned).not.toHaveBeenCalled()
    expect(client.failures).toBe(0)
    expect(client.state).not.toBe('BACKOFF')

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => scripted.tally('PushTelemetry') === 2)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 1],
      ['PushTelemetry', 1],
      ['PushTelemetry', 11],
    ])
  })

  test("an idle client leaves a moved broker at once: its socket closes, its armed push stays scheduled, and that push goes to the broker's new endpoint", async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1 } = env
    await onNode1(env)

    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    const [getRecord] = scripted.requests().filter(({ api }) => api === 'GetTelemetrySubscriptions')
    expect(client.running).toBeNull()
    expect(armed(manual)).toBe(1)

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.candidate).toBeNull()
    expect(client.handle).toBeNull()
    expect(scripted.socketOf(1, getRecord.generation).destroyed).toBe(true)
    expect(client.state).toBe('READY')
    expect(armed(manual)).toBe(1)

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => scripted.tally('PushTelemetry') === 1)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 1],
      ['PushTelemetry', 11],
    ])
  })

  test("a move while telemetry's own socket is still opening cancels the dial, and the next Get opens on the broker's new endpoint", async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1, built } = env
    await onNode1(env)

    scripted.blackhole(1)
    client.resume()
    fire(manual)
    await until(() => scripted.heldDialsTo(1) === 1)
    expect(client.running).not.toBeNull()

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(scripted.heldDialsTo(1)).toBe(0)
    expect(client.candidate).toBeNull()
    expect(client.handle).toBeNull()
    expect(client.running).toBeNull()
    expect(client.failures).toBe(0)

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions') === 1)

    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 11]])
    expect(built.mock.calls.map(([candidate]) => candidate.port)).toEqual([9092, 9192])
  })

  test('after a move, an abandoned Get runs again at once and a written push runs again only after the push interval', async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1 } = env
    await onNode1(env)

    const heldGet = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    client.resume()
    fire(manual)
    await heldGet.executed()
    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.running).toBeNull()
    expect(armed(manual)).toBe(1)
    expect(next(manual).delay).toBe(0)

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => client.state === 'READY')
    const heldPush = scripted.holdReply({ api: 'PushTelemetry' })
    fire(manual)
    await heldPush.executed()
    expect(client.running.written).toBe(true)
    node1.port = 9092
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.running).toBeNull()
    expect(client.interval()).toBeGreaterThan(0)
    expect(armed(manual)).toBe(1)
    expect(next(manual).delay).toBe(client.interval())
  })

  test('telemetry leaves the bootstrap address on the first Metadata answer that lists brokers, keeps its client instance id and subscription, and stays idle until the application connects a listed broker', async () => {
    env = await start()
    const { scripted, cluster, client, manual, checks, built } = env
    await cluster.connect()

    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    expect(client.candidate).toMatchObject({ nodeId: null, host: 'node0', port: 9092 })
    const [getRecord] = scripted.requests().filter(({ api }) => api === 'GetTelemetrySubscriptions')
    const { uuid, subscription } = client
    expect(subscription).not.toBeNull()

    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(checks).toContainEqual({ nodeId: null, table: 2, result: false })
    expect(client.candidate).toBeNull()
    expect(client.handle).toBeNull()
    expect(scripted.socketOf(0, getRecord.generation).destroyed).toBe(true)
    expect(client.uuid).toBe(uuid)
    expect(client.subscription).toBe(subscription)

    fire(manual)
    await settle()
    expect(client.state).toBe('DORMANT')
    expect(armed(manual)).toBe(0)
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])

    await cluster.brokerPool.brokers[1].connect()
    await until(() => armed(manual) === 1)
    fire(manual)
    await until(() => scripted.tally('PushTelemetry') === 1)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 0],
      ['PushTelemetry', 1],
    ])
    expect(client.uuid).toBe(uuid)
    expect(client.subscription).toBe(subscription)
    expect(built.mock.calls.map(([candidate]) => candidate.nodeId)).toEqual([null, 1])
  })

  test('after the bootstrap move, a resumed push that a listed broker answers with an unknown subscription asks for a new subscription at once and pushes it at the push interval', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    let gets = 0
    scripted.answer('GetTelemetrySubscriptions', () => ({
      throttleTime: 0,
      subscriptionId: 100 + ++gets,
    }))
    let pushes = 0
    scripted.answer('PushTelemetry', () => ({
      throttleTime: 0,
      errorCode: ++pushes === 1 ? 117 : 0,
    }))
    await cluster.connect()

    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    const { uuid } = client
    await cluster.brokerPool.refreshMetadata([])
    await settle()
    fire(manual)
    await settle()
    expect(client.state).toBe('DORMANT')
    expect(manual.clock.time).toBe(client.interval())

    await cluster.brokerPool.brokers[1].connect()
    await until(() => armed(manual) === 1)
    fire(manual)
    await until(() => client.state === 'BACKOFF')
    expect(next(manual).delay).toBe(0)
    fire(manual)
    await until(() => client.state === 'READY')
    expect(scripted.tally('PushTelemetry')).toBe(1)
    expect(next(manual).delay).toBe(client.interval())
    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 2)

    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 0],
      ['PushTelemetry', 1],
      ['GetTelemetrySubscriptions', 1],
      ['PushTelemetry', 1],
    ])
    const sent = scripted.requests().filter(({ api }) => TELEMETRY_APIS.includes(api))
    expect(sent.map(({ fields }) => fields.clientInstanceId)).toEqual([null, uuid, uuid, uuid])
    expect(
      sent.filter(({ api }) => api === 'PushTelemetry').map(({ fields }) => fields.subscriptionId)
    ).toEqual([101, 102])
    expect(client.subscription.subscriptionId).toBe(102)
  })

  test('an unknown subscription on the new endpoint of a moved broker asks for a new subscription at once even when one was already asked for on the old endpoint', async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1 } = env
    scripted.answer('PushTelemetry', () => ({ throttleTime: 0, errorCode: 117 }))
    await onNode1(env)

    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    fire(manual)
    await until(() => client.state === 'BACKOFF')
    expect(next(manual).delay).toBe(0)
    fire(manual)
    await until(() => client.state === 'READY')
    expect(client.recoveryUsed).toBe(true)

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()
    expect(client.candidate).toBeNull()

    await cluster.brokerPool.brokers[1].connect()
    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 2)
    await until(() => client.state === 'BACKOFF')

    expect(next(manual).delay).toBe(0)
    expect(client.failures).toBe(0)
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions') === 3)
    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 1],
      ['PushTelemetry', 1],
      ['GetTelemetrySubscriptions', 1],
      ['PushTelemetry', 11],
      ['GetTelemetrySubscriptions', 11],
    ])
  })

  test('telemetry stays on a listed broker while the broker table is empty', async () => {
    env = await start()
    const { scripted, cluster, client, manual, checks, built } = env
    await onNode1(env)

    const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    client.resume()
    fire(manual)
    const getRecord = await hold.executed()
    expect(getRecord.node).toBe(1)

    cluster.brokerPool.removeBroker({ host: 'node0', port: 9092 })
    cluster.brokerPool.removeBroker({ host: 'node1', port: 9092 })
    expect(Object.keys(cluster.brokerPool.brokers)).toHaveLength(0)
    await cluster.connect()
    await settle()

    expect(checks).toContainEqual({ nodeId: 1, table: 0, result: true })
    expect(client.candidate).toMatchObject({ nodeId: 1, host: 'node1', port: 9092 })
    expect(scripted.socketOf(1, getRecord.generation).destroyed).toBe(false)

    hold.deliver()
    await until(() => client.state === 'READY')
    expect(getRecord.answeredOrder).toBeDefined()
    expect(built).toHaveBeenCalledTimes(1)
  })
})
