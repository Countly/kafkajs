const Cluster = require('../../cluster')
const Broker = require('../../broker')
const ConnectionPool = require('../../network/connectionPool')
const ClientTelemetry = require('../client')
const TelemetryMetrics = require('../metrics')
const Generation = require('../../producer/generation')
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
 * @param {object} [overrides] cluster options laid over the defaults
 * @returns {Promise<object>} the scripted cluster, cluster, client, clock, node 1 switches, the
 *   recorded checks, the telemetry pool builder spy and `telemetry()`
 */
const start = async (overrides = {}) => {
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
    ...overrides,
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

/**
 * Takes telemetry through its Get on the bootstrap address and then off it, as a producer's first
 * Metadata answer does: subscription kept, no socket, push timer armed.
 * @param {object} env what `start` returned
 * @returns {Promise<object>} the armed push timer
 */
const offBootstrap = async ({ cluster, client, manual }) => {
  await cluster.connect()
  client.resume()
  fire(manual)
  await until(() => client.state === 'READY')
  await cluster.brokerPool.refreshMetadata([])
  await settle()
  expect(client.handle).toBeNull()
  expect(client.subscription).not.toBeNull()
  expect(armed(manual)).toBe(1)
  return next(manual)
}

/**
 * Holds the ApiVersions answer on node 1's second connection, telemetry's own socket there.
 * @param {object} env what `start` returned
 * @returns {{ hold: object, record: object|null }} the hold, and its request once it executed
 */
const holdAttach = ({ scripted }) => {
  const hold = scripted.holdReply({ api: 'ApiVersions', node: 1, generation: 2 })
  const result = { hold, record: null }
  hold.executed().then((record) => {
    result.record = record
  })
  return result
}

/**
 * Re-attaches on node 1 after the bootstrap move, then lets a push on that socket run past its 30
 * second watchdog: telemetry is then in BACKOFF with no socket and a Get armed for the backoff.
 * @param {object} env what `start` returned
 * @returns {Promise<void>}
 */
const timeOutPush = async (env) => {
  const { scripted, cluster, client, manual } = env
  await offBootstrap(env)
  await cluster.brokerPool.brokers[1].connect()
  await until(() => client.handle?.isConnected() === true)
  const hold = scripted.holdReply({ api: 'PushTelemetry', node: 1, generation: 2 })
  fire(manual)
  await hold.executed()
  const watchdog = manual.timers.find(
    ({ cleared, fired, delay }) => !cleared && !fired && delay === 30000
  )
  watchdog.fired = true
  manual.clock.time += 30000
  watchdog.fn()
  await until(() => client.state === 'BACKOFF' && client.running === null)
  await until(() => scripted.socketOf(1, 2).destroyed)
  expect(client.handle).toBeNull()
  expect(armed(manual)).toBe(1)
}

/** @returns {Array<[number, number, boolean]>} each push as `[node, connection, terminating]` */
const pushes = ({ scripted }) =>
  scripted
    .requests()
    .filter(({ api }) => api === 'PushTelemetry')
    .map(({ node, generation, fields }) => [node, generation, fields.terminating])

/** @returns {Array<[number|null, number]>} each dedicated open's candidate as `[node, port]` */
const opens = ({ built }) => built.mock.calls.map(([c]) => [c.nodeId, c.port])

describe('Telemetry re-attaches to a listed broker after leaving the bootstrap address', () => {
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

  test('the socket opens as soon as the application connects a listed broker, sends nothing early, keeps the push timer, and the push uses it', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    const timer = await offBootstrap(env)

    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.handle?.isConnected() === true)
    await settle()

    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
    expect(client.state).toBe('READY')
    expect(client.failures).toBe(0)
    expect(timer.cleared).toBe(false)
    expect(armedTimers(manual)).toEqual([timer])

    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 1)
    expect(pushes(env)).toEqual([[1, 2, false]])
    expect(opens(env)).toHaveLength(2)
  })

  test('after Metadata moves it off the bootstrap address and the application connects a listed broker, close before the push interval sends exactly one final on the re-attached socket and dials nothing', async () => {
    env = await start()
    const { scripted, cluster, client } = env
    await offBootstrap(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.handle?.isConnected() === true)
    const sockets = scripted.sockets().length

    await client.close()

    expect(pushes(env)).toEqual([[1, 2, true]])
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(opens(env)).toHaveLength(2)
    expect(client.state).toBe('CLOSED')
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
  })

  test('close with no listed broker connected sends no final, dials nothing and leaves no socket', async () => {
    env = await start()
    const { scripted, client } = env
    await offBootstrap(env)
    const sockets = scripted.sockets().length

    await client.close()

    expect(pushes(env)).toEqual([])
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(opens(env)).toHaveLength(1)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('CLOSED')
  })

  test('more broker events while the attach runs, and after it, open one socket only', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    const timer = await offBootstrap(env)
    const attach = holdAttach(env)

    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)
    await cluster.brokerPool.brokers[0].connect()
    cluster.brokerPool.notifyTelemetryAdvertisements()
    await settle()
    expect(opens(env)).toHaveLength(2)

    attach.hold.deliver()
    await until(() => client.handle?.isConnected() === true)
    await until(() => client.running === null)
    cluster.brokerPool.notifyTelemetryAdvertisements()
    await settle()

    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])
    expect(scripted.socketOf(1, 2).destroyed).toBe(false)
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
    expect(armedTimers(manual)).toEqual([timer])
  })

  test('an attach whose broker moves again is dropped with its socket, and the next listed broker gets the socket', async () => {
    env = await start()
    const { scripted, cluster, client, manual, node1 } = env
    const timer = await offBootstrap(env)
    const attach = holdAttach(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)

    node1.port = 9192
    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.running).toBeNull()
    expect(client.handle).toBeNull()

    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.handle?.isConnected() === true)

    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
      [1, 9192],
    ])
    expect(client.candidate).toMatchObject({ nodeId: 1, port: 9192 })
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
    expect(client.failures).toBe(0)
    expect(armedTimers(manual)).toEqual([timer])
  })

  test('a failed attach keeps telemetry running with its schedule, and the next scheduled push opens a socket and is sent', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    const timer = await offBootstrap(env)
    const attach = holdAttach(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)

    scripted.clientLoss(1, 2)
    await until(() => client.running === null)

    expect(client.handle).toBeNull()
    expect(client.state).toBe('READY')
    expect(client.failures).toBe(0)
    expect(armedTimers(manual)).toEqual([timer])
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])

    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 1)
    expect(pushes(env)).toEqual([[1, 3, false]])
    expect(opens(env)).toHaveLength(3)
  })

  test('a push that falls due while the attach runs is sent on the attached socket once it opens', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await offBootstrap(env)
    const attach = holdAttach(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)

    fire(manual)
    await settle()
    expect(pushes(env)).toEqual([])
    expect(client.running.action).toBe('attach')

    attach.hold.deliver()
    await until(() => scripted.tally('PushTelemetry', 'answered') === 1)
    expect(pushes(env)).toEqual([[1, 2, false]])
    expect(opens(env)).toHaveLength(2)
    expect(client.state).toBe('READY')
  })

  test('close during an attach adopts it: the open finishes within the close budget and carries the one final', async () => {
    env = await start()
    const { scripted, cluster, client } = env
    await offBootstrap(env)
    const attach = holdAttach(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)
    const sockets = scripted.sockets().length

    const closing = client.close()
    expect(client.state).toBe('CLOSING')
    await settle()
    expect(scripted.socketOf(1, 2).destroyed).toBe(false)
    expect(pushes(env)).toEqual([])
    attach.hold.deliver()
    await closing

    expect(pushes(env)).toEqual([[1, 2, true]])
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(opens(env)).toHaveLength(2)
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.state).toBe('CLOSED')
  })

  test('close during an attach that does not finish within the close budget sends no final and leaves no socket', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await offBootstrap(env)
    const attach = holdAttach(env)
    await cluster.brokerPool.brokers[1].connect()
    await until(() => attach.record !== null)
    const sockets = scripted.sockets().length

    const closing = client.close()
    expect(armedTimers(manual).map(({ delay }) => delay)).toEqual([1000])
    fire(manual)
    await closing
    await settle()

    expect(pushes(env)).toEqual([])
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(opens(env)).toHaveLength(2)
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('CLOSED')
  })

  test('close after the attach negotiated but before its open returned adopts it and sends exactly one final on that socket', async () => {
    env = await start()
    const { scripted, cluster, client } = env
    await offBootstrap(env)
    const connect = Broker.prototype.connect
    let closing = null
    let connectedAtClose = null
    jest.spyOn(Broker.prototype, 'connect').mockImplementation(async function (...args) {
      const result = await connect.apply(this, args)
      if (!closing && this.connectionPool === env.built.mock.results[1]?.value) {
        connectedAtClose = client.handle?.isConnected() ?? null
        closing = client.close()
      }
      return result
    })

    await cluster.brokerPool.brokers[1].connect()
    await until(() => closing !== null)
    await closing

    expect(connectedAtClose).toBe(true)
    expect(pushes(env)).toEqual([[1, 2, true]])
    expect(opens(env)).toHaveLength(2)
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('CLOSED')
  })

  test('close while the attach still waits for the old socket to close adopts it before its socket exists, and the socket it then opens carries the one final', async () => {
    env = await start()
    const { scripted, cluster, client } = env
    const destroy = ConnectionPool.prototype.destroy
    let release
    const gate = new Promise((resolve) => {
      release = resolve
    })
    jest.spyOn(ConnectionPool.prototype, 'destroy').mockImplementation(function (options) {
      const done = destroy.call(this, options)
      return this === env.built.mock.results[0]?.value ? gate.then(() => done) : done
    })
    await offBootstrap(env)

    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.running?.action === 'attach')
    await settle()
    expect(opens(env)).toHaveLength(1)
    expect(client.handle).toBeNull()

    const closing = client.close()
    expect(client.state).toBe('CLOSING')
    release()
    await closing

    expect(pushes(env)).toEqual([[1, 2, true]])
    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('CLOSED')
  })

  test("close during a Get's own open step adopts it: the open carries the one final and the Get is never sent", async () => {
    env = await start()
    const { scripted, client, manual } = env
    await timeOutPush(env)
    const open = scripted.holdReply({ api: 'ApiVersions', node: 1, generation: 3 })
    fire(manual)
    await open.executed()
    expect(client.running.action).toBe('get')
    expect(client.state).toBe('BACKOFF')

    const closing = client.close()
    await settle()
    expect(scripted.socketOf(1, 3).destroyed).toBe(false)
    open.deliver()
    await closing

    expect(pushes(env)).toEqual([
      [1, 2, false],
      [1, 3, true],
    ])
    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 0],
      ['PushTelemetry', 1],
      ['PushTelemetry', 1],
    ])
    expect(scripted.socketOf(1, 3).destroyed).toBe(true)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('CLOSED')
  })

  test('close while a push resumed from DORMANT is still opening its socket adopts that open and sends exactly one final on it', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await offBootstrap(env)
    fire(manual)
    await settle()
    expect(client.state).toBe('DORMANT')
    expect(armed(manual)).toBe(0)

    const open = scripted.holdReply({ api: 'ApiVersions', node: 1, generation: 2 })
    await cluster.brokerPool.brokers[1].connect()
    await until(() => armed(manual) === 1)
    fire(manual)
    await open.executed()
    expect(client.running.action).toBe('push')
    expect(client.state).toBe('DORMANT')

    const closing = client.close()
    open.deliver()
    await closing

    expect(pushes(env)).toEqual([[1, 2, true]])
    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 0],
      ['PushTelemetry', 1],
    ])
    expect(scripted.socketOf(1, 2).destroyed).toBe(true)
    expect(client.state).toBe('CLOSED')
  })

  test('a broker event during the backoff after a failure dials nothing, and the Get opens the socket when the backoff ends', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await timeOutPush(env)
    const get = next(manual)

    cluster.brokerPool.notifyTelemetryAdvertisements()
    await settle()

    expect(opens(env)).toHaveLength(2)
    expect(client.running).toBeNull()
    expect(client.handle).toBeNull()
    expect(armedTimers(manual)).toEqual([get])

    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 2)
    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
      [1, 9092],
    ])
  })

  test('an attach to a broker that lacks the telemetry APIs refuses that broker, so later broker events do not dial it again', async () => {
    env = await start()
    const { scripted, cluster, client } = env
    await offBootstrap(env)
    scripted.answer('ApiVersions', (_fields, { node, generation }) => ({
      apiKeys: scripted
        .apiVersionsTable()
        .filter(({ apiKey }) => !(node === 1 && generation === 2 && [71, 72].includes(apiKey))),
    }))

    await cluster.brokerPool.brokers[1].connect()
    await until(() => opens(env).length === 2 && client.running === null)
    await until(() => scripted.socketOf(1, 2).destroyed)
    expect([...client.refused]).toEqual([client.candidate.endpointRevision])

    cluster.brokerPool.notifyTelemetryAdvertisements()
    await settle()

    expect(opens(env)).toHaveLength(2)
    expect(client.handle).toBeNull()
    expect(client.state).toBe('READY')
    expect(client.failures).toBe(0)
  })
})

/**
 * Holds the reply of the client's next Metadata request and starts the refresh that sends it.
 * @param {object} env what `start` returned
 * @param {object} [options] the refresh's options
 * @returns {Promise<{ hold: object, record: object, refresh: Promise<Error|null> }>} the hold, the
 *   request once the broker executed it, and the refresh's failure, null when it succeeded
 */
const metadataInFlight = async ({ scripted, cluster }, options) => {
  const hold = scripted.holdReply({ api: 'Metadata' })
  const refresh = cluster.brokerPool.refreshMetadata([], options).then(
    () => null,
    (error) => error
  )
  const record = await hold.executed()
  return { hold, record, refresh }
}

/**
 * Resumes telemetry and runs its first Get while a Metadata request is in flight and the broker
 * table is empty: it opens nothing and waits in DORMANT with nothing armed.
 * @param {object} env what `start` returned
 * @returns {Promise<void>}
 */
const resumeWhileInFlight = async ({ client, manual, built }) => {
  client.resume()
  fire(manual)
  await settle()
  expect(built).not.toHaveBeenCalled()
  expect(client.state).toBe('DORMANT')
  expect(armed(manual)).toBe(0)
}

describe('Telemetry opens nothing on the bootstrap address while discovery Metadata is in flight', () => {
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

  test('while the first Metadata is in flight telemetry opens nothing, and once the answer lists brokers its one open is on the listed broker the application connects', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await cluster.connect()
    const { hold, refresh } = await metadataInFlight(env)
    await resumeWhileInFlight(env)

    hold.deliver()
    expect(await refresh).toBeNull()
    await until(() => armed(manual) === 1)
    fire(manual)
    await settle()
    expect(cluster.brokerPool.seedBroker).toBeFalsy()
    expect(opens(env)).toEqual([])
    expect(client.state).toBe('DORMANT')

    await cluster.brokerPool.brokers[1].connect()
    await until(() => armed(manual) === 1)
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 1)

    expect(opens(env)).toEqual([[1, 9092]])
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 1]])
    expect(client.failures).toBe(0)
  })

  test.each([
    [
      'is answered with no broker',
      {
        before: ({ scripted }) =>
          scripted.answer('Metadata', () => ({
            brokers: [],
            controllerId: -1,
            topics: [],
            errorCode: 0,
          })),
        end: ({ hold }) => hold.deliver(),
      },
    ],
    [
      'loses its connection',
      {
        end: ({ record }, { scripted }) =>
          scripted.brokerDisconnect(record.node, record.generation),
      },
    ],
    [
      'times out',
      {
        overrides: { requestTimeout: 50, enforceRequestTimeout: true },
        end: () => {},
      },
    ],
    [
      "is fenced by its producer lifecycle's close",
      {
        fence: true,
        end: ({ hold, fence }) => {
          fence.close(new Error('Producer closed'))
          hold.deliver()
        },
      },
    ],
  ])(
    'when the Metadata in flight %s, telemetry is woken and opens on the bootstrap address',
    async (_name, mode) => {
      env = await start(mode.overrides)
      const { scripted, cluster, manual } = env
      mode.before?.(env)
      await cluster.connect()
      const fence = mode.fence ? new Generation() : undefined
      const inFlight = await metadataInFlight(env, fence && { fence })
      await resumeWhileInFlight(env)

      mode.end({ ...inFlight, fence }, env)
      await inFlight.refresh
      // Woken by the count reaching zero, before `connect()` makes the seed ready again.
      await until(() => armed(manual) === 1)
      await cluster.connect()
      await until(() => armed(manual) === 1)
      fire(manual)
      await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 1)

      expect(cluster.brokerPool.metadataHold.count).toBe(0)
      expect(opens(env)).toEqual([[null, 9092]])
      expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
    }
  )

  test('after a rebootstrap empties the broker table, the Metadata in flight again keeps telemetry off the new bootstrap address', async () => {
    env = await start()
    const { scripted, cluster, manual } = env
    await cluster.connect()
    await cluster.brokerPool.refreshMetadata([])
    expect(cluster.brokerPool.seedBroker).toBeFalsy()
    await cluster.brokerPool.rebootstrap('required')
    expect(Object.keys(cluster.brokerPool.brokers)).toEqual([])
    await cluster.connect()
    expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
    const { hold, refresh } = await metadataInFlight(env)
    await resumeWhileInFlight(env)

    hold.deliver()
    expect(await refresh).toBeNull()
    await cluster.brokerPool.brokers[0].connect()
    await until(() => armed(manual) === 1)
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 1)

    expect(opens(env)).toEqual([[0, 9092]])
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
  })

  test('after a rebootstrap, a subscribed telemetry with no socket opens nothing on the new bootstrap address while the refresh dials it, and opens on a listed broker once the answer arrives', async () => {
    env = await start()
    const { cluster, client, manual } = env
    await cluster.connect()
    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    await cluster.brokerPool.refreshMetadata([])
    await settle()
    expect(client.handle).toBeNull()
    expect(client.subscription).not.toBeNull()

    await cluster.brokerPool.rebootstrap('required')
    expect(cluster.brokerPool.seedBroker.isConnected()).toBe(false)
    const { hold, refresh } = await metadataInFlight(env)
    await settle()

    expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
    expect(opens(env)).toEqual([[null, 9092]])
    expect(client.handle).toBeNull()

    hold.deliver()
    expect(await refresh).toBeNull()
    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.handle?.isConnected() === true)

    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])
    expect(cluster.brokerPool.metadataHold.count).toBe(0)
    expect(client.failures).toBe(0)
  })

  test('with no Metadata in flight, as for an idle producer, telemetry opens on the bootstrap address at once (pin of unchanged behaviour)', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await cluster.connect()
    client.resume()
    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 1)

    expect(scripted.requests().filter(({ api }) => api === 'Metadata')).toEqual([])
    expect(cluster.brokerPool.metadataHold.count).toBe(0)
    expect(opens(env)).toEqual([[null, 9092]])
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 0]])
    expect(client.state).toBe('READY')
  })
})

describe('Telemetry lets a request under way on the bootstrap address settle before it leaves', () => {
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

  test('a Get written on the bootstrap address when the first Metadata answer lists brokers takes its answer there, then that socket closes and telemetry opens on a listed broker', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await cluster.connect()
    const held = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    client.resume()
    fire(manual)
    const getRecord = await held.executed()
    expect(getRecord.node).toBe(0)

    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.candidate).toBeNull()
    expect(client.running?.action).toBe('get')
    expect(client.handle?.isConnected()).toBe(true)
    expect(scripted.socketOf(0, getRecord.generation).destroyed).toBe(false)

    await cluster.brokerPool.brokers[1].connect()
    held.deliver()
    await until(() => client.candidate?.nodeId === 1 && client.running === null)
    await until(() => scripted.socketOf(0, getRecord.generation).destroyed)

    expect(getRecord.answeredOrder).toBeDefined()
    expect(client.subscription).not.toBeNull()
    expect(client.state).toBe('READY')
    expect(client.failures).toBe(0)
    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])

    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 1)
    expect(env.telemetry()).toEqual([
      ['GetTelemetrySubscriptions', 0],
      ['PushTelemetry', 1],
    ])
  })

  test('a push written on the bootstrap address when the first Metadata answer lists brokers takes its answer there and stays counted, then that socket closes and the next push goes to a listed broker', async () => {
    env = await start()
    const { scripted, cluster, client, metrics, manual } = env
    await cluster.connect()
    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    const held = scripted.holdReply({ api: 'PushTelemetry' })
    const written = jest.spyOn(metrics, 'written')
    const abandoned = jest.spyOn(metrics, 'abandon')
    fire(manual)
    const pushRecord = await held.executed()
    expect(pushRecord.node).toBe(0)

    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.running?.written).toBe(true)
    expect(scripted.socketOf(0, pushRecord.generation).destroyed).toBe(false)

    held.deliver()
    await until(() => pushRecord.answeredOrder !== undefined && client.running === null)
    await until(() => scripted.socketOf(0, pushRecord.generation).destroyed)

    expect(client.handle).toBeNull()
    expect(written).toHaveBeenCalledTimes(1)
    expect(abandoned).not.toHaveBeenCalled()
    expect(client.failures).toBe(0)
    expect(client.state).toBe('READY')
    expect(armed(manual)).toBe(1)
    expect(next(manual).delay).toBe(client.interval())

    await cluster.brokerPool.brokers[1].connect()
    await until(() => client.handle?.isConnected() === true)
    fire(manual)
    await until(() => scripted.tally('PushTelemetry', 'answered') === 2)
    expect(pushes(env)).toEqual([
      [0, pushRecord.generation, false],
      [1, 2, false],
    ])
  })

  test("telemetry's own open on the bootstrap address that is under way when the first Metadata answer lists brokers finishes its setup and sends nothing there, and the Get then goes to a listed broker", async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await cluster.connect()
    const open = scripted.holdReply({ api: 'ApiVersions', node: 0, generation: 2 })
    client.resume()
    fire(manual)
    const openRecord = await open.executed()

    await cluster.brokerPool.refreshMetadata([])
    await settle()

    expect(client.candidate).toBeNull()
    expect(client.running?.action).toBe('get')
    expect(scripted.socketOf(0, 2).destroyed).toBe(false)

    await cluster.brokerPool.brokers[1].connect()
    open.deliver()
    await until(() => client.running === null)
    await until(() => scripted.socketOf(0, 2).destroyed)

    expect(openRecord.answeredOrder).toBeDefined()
    expect(env.telemetry()).toEqual([])
    expect(client.failures).toBe(0)
    expect(armed(manual)).toBe(1)
    expect(next(manual).delay).toBe(0)

    fire(manual)
    await until(() => scripted.tally('GetTelemetrySubscriptions', 'answered') === 1)
    expect(env.telemetry()).toEqual([['GetTelemetrySubscriptions', 1]])
    expect(opens(env)).toEqual([
      [null, 9092],
      [1, 9092],
    ])
  })

  test('close while a push settles on the left bootstrap address sends its one final on that socket and dials nothing', async () => {
    env = await start()
    const { scripted, cluster, client, manual } = env
    await cluster.connect()
    client.resume()
    fire(manual)
    await until(() => client.state === 'READY')
    const held = scripted.holdReply({ api: 'PushTelemetry' })
    fire(manual)
    const pushRecord = await held.executed()
    await cluster.brokerPool.refreshMetadata([])
    await settle()
    expect(client.running?.written).toBe(true)
    const sockets = scripted.sockets().length

    const closing = client.close()
    held.deliver()
    await closing

    expect(pushes(env)).toEqual([
      [0, pushRecord.generation, false],
      [0, pushRecord.generation, true],
    ])
    expect(scripted.sockets()).toHaveLength(sockets)
    expect(opens(env)).toEqual([[null, 9092]])
    expect(scripted.socketOf(0, pushRecord.generation).destroyed).toBe(true)
    expect(client.state).toBe('CLOSED')
  })
})
