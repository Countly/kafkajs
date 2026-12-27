const Cluster = require('../index')
const { runWithDeadline, currentDeadline } = require('../../admin/deadline')
const BrokerPool = require('../brokerPool')
const MetadataHold = require('../metadataHold')
const ClientTelemetry = require('../../telemetry/client')
const TelemetryMetrics = require('../../telemetry/metrics')
const builderFactory = require('../connectionPoolBuilder')
const {
  newLogger,
  createFakeSocketFactory,
  readRequestHeader,
  respondWithFrame,
} = require('testHelpers')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const apiPair = require('../../../testHelpers/wire/apiVersionsV4')
const getPair = require('../../../testHelpers/wire/getTelemetrySubscriptionsV0')
/** @returns {Promise<void>} finite event-loop turn */
const turn = () => new Promise((resolve) => setImmediate(resolve))
/**
 * @param {() => boolean} condition what the scripted cluster is expected to reach
 * @returns {Promise<void>} resolves once it holds, and fails the test when it never does
 */
const until = async (condition) => {
  for (let attempt = 0; attempt < 100 && !condition(); attempt++) await turn()
  expect(condition()).toBe(true)
}
/** @returns {{ clock: object, timers: object[] }} a manual clock that records every timer it is given */
const fakeClock = () => {
  const timers = []
  const clock = {
    now: () => clock.time,
    time: 0,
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
/** @returns {object} explicit known-endpoint builder with a fake physical socket */
const setup = (sasl) => {
  const fake = createFakeSocketFactory()
  const brokers = jest.fn(() => {
    throw Error('discovery forbidden')
  })
  const builder = builderFactory({
    brokers,
    sasl,
    socketFactory: fake.factory,
    logger: newLogger(),
    clientId: 'client',
    connectionTimeout: 1000,
    requestTimeout: 90000,
    enforceRequestTimeout: false,
    maxResponseSize: 1000000,
  })
  const pools = []
  const buildTelemetry = builder.buildTelemetry
  builder.buildTelemetry = (...args) => {
    const pool = buildTelemetry(...args)
    pools.push(pool)
    return pool
  }
  const candidate = {
    nodeId: 1,
    host: 'a',
    port: 9092,
    endpointRevision: 1n,
    versions: { 71: { minVersion: 0, maxVersion: 0 }, 72: { minVersion: 0, maxVersion: 0 } },
  }
  const source = { telemetryCandidates: () => [candidate] }
  const clock = { now: () => 0 }
  const transport = Cluster.prototype.createTelemetryTransport.call(
    { connectionPoolBuilder: builder, brokerPool: source, rootLogger: newLogger() },
    clock
  )
  return { fake, builder, brokers, candidate, source, transport, pools, clock }
}
describe('dedicated telemetry transport', () => {
  it('uses explicit candidates and private timeout queue frame and observer policies', async () => {
    const h = setup()
    const normal = await h.builder.build({ host: 'a', port: 9092 })
    const pool = h.builder.buildTelemetry(h.candidate, {
      guard: () => null,
      remaining: () => 30000,
    })
    expect(h.brokers).not.toHaveBeenCalled()
    expect(pool).not.toBe(normal)
    expect(pool.setupStates).not.toBe(normal.setupStates)
    expect(pool.pool[0].requestTimeout).toBe(5000)
    expect(pool.pool[0].requestQueue.enforceRequestTimeout).toBe(true)
    expect(pool.pool[0].frames.maxBodySize).toBe(65536)
    expect(pool.pool[0].telemetrySink).toBeNull()
    expect(pool.pool[1].isConnected()).toBe(false)
    await pool.destroy({ drainTimeout: 0 })
    await normal.destroy({ drainTimeout: 0 })
  })
  it.each([true, false])('renegotiates the actual dedicated socket, paired=%s', async (paired) => {
    const h = setup()
    let allocated
    const pending = h.transport.open(h.candidate, {
      guard: () => null,
      deadline: 30000,
      onAllocated: (handle) => {
        allocated = handle
      },
    })
    const observed = pending.catch((e) => e)
    try {
      await turn()
      await turn()
      const frame = h.fake.state.writes[0]
      const header = readRequestHeader(frame)
      expect(header.apiKey).toBe(18)
      respondWithFrame(
        h.fake.state,
        header.correlationId,
        0,
        apiPair.buildResponse({
          apiKeys: [
            { apiKey: 18, minVersion: 0, maxVersion: 4 },
            { apiKey: 71, minVersion: 0, maxVersion: 0 },
            ...(paired ? [{ apiKey: 72, minVersion: 0, maxVersion: 0 }] : []),
          ],
        })
      )
      const result = await observed
      if (paired) {
        expect(result).toBe(allocated)
        const response = result.get({ clientInstanceId: null }, { guard: () => null })
        await turn()
        const header = readRequestHeader(h.fake.state.writes.at(-1))
        expect(header.apiKey).toBe(71)
        respondWithFrame(h.fake.state, header.correlationId, 1, getPair.buildResponse())
        await expect(response).resolves.toMatchObject({ errorCode: 0 })
      } else {
        expect(result).toMatchObject({ code: 35 })
        expect(h.fake.state.writes.map((f) => readRequestHeader(f).apiKey)).toEqual([18])
      }
      expect(h.fake.state.sockets).toHaveLength(1)
      expect(h.brokers).not.toHaveBeenCalled()
    } finally {
      if (allocated) await allocated.retire({ drainTimeout: 0 })
    }
  })
  it('copies only ready current foreground advertisements and issues endpoint revisions', () => {
    const pool = Object.create(BrokerPool.prototype)
    pool.telemetryEndpointRevision = 0n
    pool.telemetryAdvertisements = new WeakMap()
    pool.metadataHold = new MetadataHold(() => {})
    let ready = true
    const broker = {
      nodeId: 1,
      retired: false,
      isConnected: () => ready,
      connectionPool: { host: 'a', port: 9092, generation: 1 },
      versions: { 71: { minVersion: 0, maxVersion: 0 }, 72: { minVersion: 0, maxVersion: 0 } },
    }
    pool.bootstrap = { broker: null }
    pool.topology = { brokers: { 1: broker } }
    const a = pool.telemetryCandidates()
    expect(a).toHaveLength(1)
    expect(Object.isFrozen(a[0].versions[71])).toBe(true)
    expect(pool.telemetryCandidates()[0].endpointRevision).toBe(a[0].endpointRevision)
    broker.connectionPool = { host: 'a', port: 9092, generation: 1 }
    const b = pool.telemetryCandidates()
    expect(b[0].endpointRevision > a[0].endpointRevision).toBe(true)
    ready = false
    expect(pool.telemetryCandidates()).toEqual([])
  })
})

describe('telemetry targets', () => {
  /** @returns {{ cluster: Cluster, transport: object }} a connected cluster whose first image detached the bootstrap broker */
  const connected = async () => {
    const scripted = createScriptedCluster({ nodes: [{ id: 0, host: 'node0', port: 9092 }] })
    const cluster = new Cluster({
      logger: newLogger(),
      brokers: ['node0:9092'],
      socketFactory: scripted.socketFactory,
      clientId: 'telemetry-peer',
      connectionTimeout: 1000,
      requestTimeout: 1000,
      enforceRequestTimeout: false,
      retry: { retries: 0 },
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
    })
    await cluster.connect()
    await cluster.refreshMetadata()
    return { cluster, scripted, transport: cluster.createTelemetryTransport({ now: () => 0 }) }
  }

  it('offers the connected ordinary brokers alone, with no request, once one is connected', async () => {
    const { cluster, scripted, transport } = await connected()
    try {
      await cluster.brokerPool.brokers[0].connect()
      const requests = scripted.requests().length

      const found = transport.candidates()

      expect(found).toEqual([expect.objectContaining({ nodeId: 0, host: 'node0', port: 9092 })])
      expect(scripted.requests()).toHaveLength(requests)
    } finally {
      await cluster.disconnect()
    }
  })

  it('offers nothing and dials nothing when no broker is connected', async () => {
    const { cluster, scripted, transport } = await connected()
    try {
      expect(cluster.brokerPool.seedBroker).toBeFalsy()
      const sockets = scripted.sockets().length

      expect(transport.candidates()).toEqual([])

      expect(scripted.sockets()).toHaveLength(sockets)
      expect(cluster.brokerPool.brokers[0].isConnected()).toBe(false)
    } finally {
      await cluster.disconnect()
    }
  })

  /**
   * @param {object} [options]
   * @param {string} [options.profile] what the scripted cluster advertises
   * @param {number} [options.nodes=1] how many nodes the cluster has, `node0` first
   * @param {(record: object) => boolean} [options.offersTelemetry] when given, ApiVersions offers
   *   the telemetry APIs exactly on the connections (node, generation) it picks
   * @returns {Promise<{ cluster: Cluster, scripted: object, transport: object }>} a producer-shaped
   *   cluster after a plain connect: no Metadata sent, so the table is empty and the bootstrap
   *   broker is connected
   */
  const plainlyConnected = async ({ profile, nodes = 1, offersTelemetry } = {}) => {
    const scripted = createScriptedCluster({
      nodes: Array.from({ length: nodes }, (_, id) => ({ id, host: `node${id}`, port: 9092 })),
      profile,
    })
    if (offersTelemetry) {
      scripted.answer('ApiVersions', (_fields, record) => ({
        apiKeys: [
          ...scripted.apiVersionsTable(),
          ...(offersTelemetry(record)
            ? [
                { apiKey: 71, minVersion: 0, maxVersion: 0 },
                { apiKey: 72, minVersion: 0, maxVersion: 0 },
              ]
            : []),
        ],
      }))
    }
    const cluster = new Cluster({
      logger: newLogger(),
      brokers: ['node0:9092'],
      socketFactory: scripted.socketFactory,
      clientId: 'telemetry-peer',
      connectionTimeout: 1000,
      requestTimeout: 1000,
      enforceRequestTimeout: false,
      retry: { retries: 0 },
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
      metadataMaxIdle: 300000,
    })
    await cluster.connect()
    await cluster.refreshMetadata()
    return { cluster, scripted, transport: cluster.createTelemetryTransport({ now: () => 0 }) }
  }
  const metadataReads = (scripted) => scripted.requests().filter(({ api }) => api === 'Metadata')
  const telemetryGets = (scripted) =>
    scripted.requests().filter(({ api }) => api === 'GetTelemetrySubscriptions')
  /** @param {object} record a logged request @returns {string} its connection, `node/generation` */
  const connectionOf = ({ node, generation }) => `${node}/${generation}`

  it.each([
    ['without', undefined],
    ['with', 'telemetry'],
  ])(
    "offers the connected bootstrap broker's address and negotiated versions alone, with no request and no dial, %s the telemetry APIs",
    async (_name, profile) => {
      const { cluster, scripted, transport } = await plainlyConnected({ profile })
      try {
        const requests = scripted.requests().length
        const sockets = scripted.sockets().length

        const found = transport.candidates()

        expect(found).toEqual([
          expect.objectContaining({ nodeId: null, host: 'node0', port: 9092 }),
        ])
        expect(found[0].versions[71] !== undefined).toBe(profile === 'telemetry')
        expect(scripted.requests()).toHaveLength(requests)
        expect(scripted.sockets()).toHaveLength(sockets)
        expect(Object.keys(cluster.brokerPool.brokers)).toEqual([])
        expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
      } finally {
        await cluster.disconnect()
      }
    }
  )

  it('gives a rebuilt bootstrap broker a new endpoint revision', async () => {
    const { cluster, transport } = await plainlyConnected({ profile: 'telemetry' })
    try {
      const [first] = transport.candidates()
      expect(transport.candidates()[0].endpointRevision).toBe(first.endpointRevision)

      await cluster.brokerPool.rebootstrap('required')
      await cluster.brokerPool.seedBroker.connect()
      const [rebuilt] = transport.candidates()

      expect(rebuilt).toMatchObject({ nodeId: null, host: 'node0', port: 9092 })
      expect(rebuilt.endpointRevision > first.endpointRevision).toBe(true)
    } finally {
      await cluster.disconnect()
    }
  })

  /**
   * @param {Cluster} cluster the connected cluster
   * @returns {{ client: ClientTelemetry, clock: object, timers: object[] }} a producer telemetry
   *   client on the cluster's transport and a manual clock, its first Get armed but not yet run
   */
  const telemetryOn = (cluster) => {
    const { clock, timers } = fakeClock()
    const client = new ClientTelemetry({
      kind: 'producer',
      metrics: new TelemetryMetrics({ kind: 'producer' }),
      transport: cluster.createTelemetryTransport(clock),
      clock,
      config: { enableMetricsPush: true },
    })
    client.resume()
    return { client, clock, timers }
  }

  /**
   * Runs the client's armed schedule timer (not its 30 second watchdog) at its due time.
   * @param {{ clock: object, timers: object[] }} manual the client's manual clock and its timers
   * @returns {void}
   */
  const fire = ({ clock, timers }) => {
    const timer = timers.find(({ cleared, fired, delay }) => !cleared && !fired && delay !== 30000)
    timer.fired = true
    clock.time += timer.delay
    timer.fn()
  }

  /**
   * Has the application read Metadata, which detaches the bootstrap broker, and connect one
   * listed broker.
   * @param {Cluster} cluster
   * @param {number} nodeId the listed broker to connect
   * @returns {Promise<void>}
   */
  const applicationConnects = async (cluster, nodeId) => {
    await cluster.brokerPool.refreshMetadata([])
    expect(cluster.brokerPool.seedBroker).toBeFalsy()
    await cluster.brokerPool.brokers[nodeId].connect()
  }

  it('a client with telemetry on against a bootstrap broker without the telemetry APIs is unsupported with no request and no dial', async () => {
    const { cluster, scripted } = await plainlyConnected()
    const requests = scripted.requests().length
    const sockets = scripted.sockets().length
    const manual = telemetryOn(cluster)
    try {
      fire(manual)
      await until(() => manual.client.unsupported)

      expect(scripted.requests()).toHaveLength(requests)
      expect(scripted.sockets()).toHaveLength(sockets)
      expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
    } finally {
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  it('a client with telemetry on and only the bootstrap broker connected sends nothing on it and dials exactly its own connection to that address', async () => {
    const { cluster, scripted } = await plainlyConnected({ profile: 'telemetry' })
    const before = scripted.requests().length
    const sockets = scripted.sockets().length
    const manual = telemetryOn(cluster)
    try {
      fire(manual)
      await until(() => telemetryGets(scripted).length === 1)
      for (let attempt = 0; attempt < 10; attempt++) await turn()

      expect(metadataReads(scripted)).toHaveLength(0)
      expect(new Set(scripted.requests().slice(before).map(connectionOf))).toEqual(new Set(['0/2']))
      expect(scripted.sockets()).toHaveLength(sockets + 1)
      expect(Object.keys(cluster.brokerPool.brokers)).toEqual([])
      expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)
    } finally {
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  it('a broker with the telemetry APIs that connects after a bootstrap broker without them starts telemetry', async () => {
    const { cluster, scripted } = await plainlyConnected({
      nodes: 2,
      offersTelemetry: ({ node }) => node === 1,
    })
    const manual = telemetryOn(cluster)
    try {
      fire(manual)
      await until(() => manual.client.unsupported)
      expect(telemetryGets(scripted)).toHaveLength(0)

      await applicationConnects(cluster, 1)
      expect(manual.client.unsupported).toBe(false)
      fire(manual)
      await until(() => telemetryGets(scripted).length === 1)

      expect(telemetryGets(scripted).map(connectionOf)).toEqual(['1/2'])
    } finally {
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  it("an unsupported-version answer on telemetry's own connection to the bootstrap address lasts only until the next ready broker", async () => {
    const { cluster, scripted } = await plainlyConnected({
      nodes: 2,
      offersTelemetry: ({ node, generation }) => node === 1 || generation === 1,
    })
    const sockets = scripted.sockets().length
    const manual = telemetryOn(cluster)
    try {
      fire(manual)
      await until(() => manual.client.state === 'BACKOFF')
      fire(manual)
      await until(() => manual.client.unsupported)
      expect(scripted.sockets()).toHaveLength(sockets + 1)
      expect(telemetryGets(scripted)).toHaveLength(0)

      await applicationConnects(cluster, 1)
      expect(manual.client.unsupported).toBe(false)
      fire(manual)
      await until(() => telemetryGets(scripted).length === 1)

      expect(telemetryGets(scripted).map(connectionOf)).toEqual(['1/2'])
    } finally {
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  /**
   * Opens telemetry's own connection to the bootstrap address and holds its first Get, then has
   * the application read Metadata and connect both listed brokers.
   * @returns {Promise<object>} the cluster, the scripted cluster, the manual clock, the spied
   *   builder and the held Get
   */
  const telemetryOnBootstrapThenOrdinary = async () => {
    const { cluster, scripted } = await plainlyConnected({ profile: 'telemetry', nodes: 2 })
    const built = jest.spyOn(cluster.connectionPoolBuilder, 'buildTelemetry')
    const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    const manual = telemetryOn(cluster)
    fire(manual)
    expect(await hold.executed()).not.toBeNull()
    await applicationConnects(cluster, 0)
    await cluster.brokerPool.brokers[1].connect()
    for (let attempt = 0; attempt < 10; attempt++) await turn()
    return { cluster, scripted, manual, built, hold }
  }

  // The bootstrap broker stays in service after the move, so the Get written there takes its answer.
  it('telemetry lets its Get on its own connection to the bootstrap address take its answer when the first Metadata answer lists brokers, then leaves that connection and sends its next request on its own connection to a connected listed broker', async () => {
    const { cluster, scripted, manual, built, hold } = await telemetryOnBootstrapThenOrdinary()
    try {
      expect(manual.client.candidate).toBeNull()
      expect(manual.client.running?.action).toBe('get')
      expect(scripted.socketOf(0, 2).destroyed).toBe(false)
      expect(built).toHaveBeenCalledTimes(1)
      expect(built.mock.calls[0][0]).toMatchObject({ nodeId: null, host: 'node0' })

      hold.deliver()
      await until(() => built.mock.calls.length === 2 && manual.client.running === null)
      await until(() => scripted.socketOf(0, 2).destroyed)

      expect(telemetryGets(scripted)[0].answeredOrder).toBeDefined()
      expect(manual.client.failures).toBe(0)
      expect(built.mock.calls[1][0].nodeId).not.toBeNull()

      fire(manual)
      const telemetryRequests = () =>
        scripted
          .requests()
          .filter(({ api }) => api === 'GetTelemetrySubscriptions' || api === 'PushTelemetry')
      await until(() => telemetryRequests().length === 2)
      expect(connectionOf(telemetryRequests()[1])).not.toBe('0/2')
    } finally {
      scripted.cancelReplyHolds()
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  it('after its own connection to a listed broker is lost, telemetry backs off and sends its next Get on a new connection to a listed broker', async () => {
    const { cluster, scripted } = await plainlyConnected({ profile: 'telemetry', nodes: 2 })
    await applicationConnects(cluster, 0)
    await cluster.brokerPool.brokers[1].connect()
    const built = jest.spyOn(cluster.connectionPoolBuilder, 'buildTelemetry')
    const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
    const manual = telemetryOn(cluster)
    try {
      fire(manual)
      const lost = await hold.executed()
      expect(built).toHaveBeenCalledTimes(1)
      expect(built.mock.calls[0][0].nodeId).toBe(lost.node)

      scripted.clientLoss(lost.node, lost.generation)
      await until(() => manual.client.state === 'BACKOFF')
      expect(manual.client.handle).toBeNull()
      expect(manual.client.failures).toBe(1)
      expect(built).toHaveBeenCalledTimes(1)
      fire(manual)
      await until(() => telemetryGets(scripted).length === 2)

      expect(built).toHaveBeenCalledTimes(2)
      expect([0, 1]).toContain(built.mock.calls[1][0].nodeId)
      const [, next] = telemetryGets(scripted)
      expect(connectionOf(next)).not.toBe(connectionOf(lost))
      expect([0, 1]).toContain(next.node)
    } finally {
      scripted.cancelReplyHolds()
      manual.client.suspend()
      await cluster.disconnect()
    }
  })

  it('telemetry dials nothing and sends nothing once the client disconnects, while the close still waits on an answer', async () => {
    const { cluster, scripted } = await plainlyConnected({ profile: 'telemetry' })
    const hold = scripted.holdReply({ api: 'Metadata' })
    const manual = telemetryOn(cluster)
    try {
      const read = cluster.brokerPool.seedBroker.metadata([]).catch((error) => error)
      expect(await hold.executed()).not.toBeNull()
      let closed = false
      const closing = cluster.disconnect().finally(() => {
        closed = true
      })
      await turn()
      const requests = scripted.requests().length
      const sockets = scripted.sockets().length

      fire(manual)
      for (let attempt = 0; attempt < 20; attempt++) await turn()

      expect(closed).toBe(false)
      expect(manual.client.state).toBe('DORMANT')
      expect(manual.client.unsupported).toBe(false)
      expect(scripted.requests()).toHaveLength(requests)
      expect(scripted.sockets()).toHaveLength(sockets)
      hold.deliver()
      await closing
      await read
    } finally {
      scripted.cancelReplyHolds()
      manual.client.suspend()
      await cluster.disconnect()
    }
  })
})

describe('captured transport retirement', () => {
  it('waits for old retirement and checks old authority before another dial', async () => {
    const h = setup()
    let allocated
    const first = h.transport.open(h.candidate, {
      guard: () => null,
      deadline: 30000,
      onAllocated: (handle) => {
        allocated = handle
      },
    })
    await turn()
    await turn()
    respondWithFrame(
      h.fake.state,
      0,
      0,
      apiPair.buildResponse({
        apiKeys: [
          { apiKey: 18, minVersion: 0, maxVersion: 4 },
          { apiKey: 71, minVersion: 0, maxVersion: 0 },
          { apiKey: 72, minVersion: 0, maxVersion: 0 },
        ],
      })
    )
    await first
    let release
    let revoked = false
    const gate = new Promise((resolve) => {
      release = resolve
    })
    const retire = allocated.retire
    allocated.retire = async (options) => {
      await gate
      return retire(options)
    }
    const sentinel = new Error('closed lifecycle')
    const second = h.transport
      .open(h.candidate, {
        guard: () => (revoked ? sentinel : null),
        deadline: 30000,
        onAllocated: () => {
          throw Error('must not allocate')
        },
      })
      .catch((e) => e)
    await turn()
    expect(h.fake.state.sockets).toHaveLength(1)
    revoked = true
    release()
    expect(await second).toBe(sentinel)
    expect(h.fake.state.sockets).toHaveLength(1)
    expect(h.fake.state.sockets[0].destroyed).toBe(true)
  })
})

/** @param {object} h real transport harness @returns {Promise<void>} reply only to live setup writes */
const replySetup = async (h) => {
  await turn()
  await turn()
  const socket = h.fake.state.socket
  if (!socket || socket.destroyed) return
  const frame = socket.writes.at(-1)
  if (!frame) return
  const header = readRequestHeader(frame)
  if (header.apiKey === 18) {
    respondWithFrame(
      h.fake.state,
      header.correlationId,
      0,
      apiPair.buildResponse({
        apiKeys: [
          { apiKey: 18, minVersion: 0, maxVersion: 4 },
          { apiKey: 17, minVersion: 0, maxVersion: 1 },
          { apiKey: 36, minVersion: 0, maxVersion: 0 },
          { apiKey: 71, minVersion: 0, maxVersion: 0 },
          { apiKey: 72, minVersion: 0, maxVersion: 0 },
        ],
      })
    )
    await turn()
  }
  const handshake = socket.writes.at(-1)
  if (readRequestHeader(handshake).apiKey === 17) {
    const mechanism = h.pools.at(-1).pool[0].sasl.mechanism.toUpperCase()
    const name = Buffer.from(mechanism)
    const body = Buffer.alloc(8 + name.length)
    body.writeInt32BE(1, 2)
    body.writeInt16BE(name.length, 6)
    name.copy(body, 8)
    respondWithFrame(h.fake.state, readRequestHeader(handshake).correlationId, 0, body)
    await turn()
  }
}
/** @param {object} h harness @param {Function} guard original authority @returns {object} observed open and captured handles */
const startOpen = (h, guard = () => null) => {
  const handles = []
  const observed = h.transport
    .open(h.candidate, {
      guard,
      deadline: h.clock.now() + 30000,
      onAllocated: (handle) => handles.push(handle),
    })
    .catch((error) => error)
  return { observed, handles }
}
/** @param {object} h harness @param {number} key response API @returns {void} independently framed success */
const replySuccess = (h, key) => {
  const header = readRequestHeader(h.fake.state.writes.at(-1))
  expect(header.apiKey).toBe(key)
  const body =
    key === 36 ? Buffer.from([0, 0, 255, 255, 0, 0, 0, 0]) : Buffer.from([0, 0, 0, 0, 0, 0, 0])
  respondWithFrame(h.fake.state, header.correlationId, key === 72 ? 1 : 0, body)
}

describe('authentication ownership and authority', () => {
  it.each([
    [
      'a getter of a class',
      () =>
        new (class {
          mechanism = 'plain'
          username = 'alice'
          #secret = 'one'
          get password() {
            return this.#secret
          }

          rotate() {
            this.#secret = 'two'
          }
        })(),
    ],
    [
      'a property that is not enumerable',
      () =>
        Object.defineProperty(
          {
            mechanism: 'plain',
            username: 'alice',
            rotate() {
              Object.defineProperty(this, 'password', { value: 'two' })
            },
          },
          'password',
          { value: 'one', configurable: true }
        ),
    ],
  ])('logs in with the current password from %s', async (_, make) => {
    const sasl = make()
    const h = setup(sasl)
    for (const password of ['one', 'two']) {
      const opening = startOpen(h)
      try {
        await replySetup(h)
        const login = h.fake.state.writes.at(-1)
        expect(readRequestHeader(login).apiKey).toBe(36)
        expect(login.toString()).toContain(`\0alice\0${password}`)
        replySuccess(h, 36)
        expect(await opening.observed).toBe(opening.handles[0])
      } finally {
        for (const handle of opening.handles) await handle.retire({ drainTimeout: 0 })
        await opening.observed
      }
      sasl.rotate()
    }
  })

  it('keeps a held built-in OAuth supplier in the one client shell', async () => {
    const releases = []
    const oauthBearerProvider = jest.fn(() => new Promise((resolve) => releases.push(resolve)))
    const h = setup({ mechanism: 'OAUTHBEARER', oauthBearerProvider })
    const first = startOpen(h)
    let second
    try {
      await replySetup(h)
      expect(oauthBearerProvider).toHaveBeenCalledTimes(1)
      await first.handles[0].retire({ drainTimeout: 0 })
      await first.observed
      second = startOpen(h)
      await replySetup(h)
      expect(oauthBearerProvider).toHaveBeenCalledTimes(1)
      expect(await second.observed).toBeInstanceOf(Error)
      expect(h.fake.state.sockets).toHaveLength(1)
      for (let index = 0; index < 4; index++) {
        const refused = startOpen(h)
        expect(await refused.observed).toBeInstanceOf(Error)
        expect(refused.handles).toEqual([])
        expect(h.fake.state.sockets).toHaveLength(1)
        expect(oauthBearerProvider).toHaveBeenCalledTimes(1)
      }
    } finally {
      for (const handle of [...first.handles, ...(second?.handles || [])])
        await handle.retire({ drainTimeout: 0 })
      for (const release of releases) release({ value: 'token' })
      await Promise.all([first.observed, second?.observed])
      await turn()
    }
    const next = startOpen(h)
    try {
      await replySetup(h)
      expect(oauthBearerProvider).toHaveBeenCalledTimes(2)
      releases.at(-1)({ value: 'current-token' })
      await turn()
      replySuccess(h, 36)
      expect(await next.observed).toBe(next.handles[0])
      expect(
        h.fake.state.sockets[0].writes.map((frame) => readRequestHeader(frame).apiKey)
      ).toEqual([18, 17])
    } finally {
      for (const handle of next.handles) await handle.retire({ drainTimeout: 0 })
      releases.at(-1)({ value: 'cleanup' })
      await next.observed
    }
  })

  it('a held supplier prevents another telemetry supplier after retirement', async () => {
    const releases = []
    const authenticate = jest.fn(() =>
      authenticate.mock.calls.length === 1
        ? new Promise((resolve) => releases.push(resolve))
        : Promise.resolve()
    )
    const h = setup({ mechanism: 'PLAIN', authenticationProvider: () => ({ authenticate }) })
    const first = startOpen(h)
    let next
    try {
      await replySetup(h)
      expect(authenticate).toHaveBeenCalledTimes(1)
      await first.handles[0].retire({ drainTimeout: 0 })
      await first.observed
      for (let attempt = 0; attempt < 100; attempt++) {
        const refused = startOpen(h)
        expect(await refused.observed).toBeInstanceOf(Error)
        expect(refused.handles).toEqual([])
      }
      expect(authenticate).toHaveBeenCalledTimes(1)
      expect(h.fake.state.sockets).toHaveLength(1)
      expect(h.pools).toHaveLength(1)
      releases[0]()
      await turn()
      expect(h.pools[0].pool[0].authenticatedAt).toBeNull()
      expect(h.pools).toHaveLength(1)
      next = startOpen(h)
      await replySetup(h)
      expect(authenticate).toHaveBeenCalledTimes(2)
      expect(await next.observed).toBe(next.handles[0])
      expect(h.pools).toHaveLength(2)
      expect(h.fake.state.sockets).toHaveLength(2)
    } finally {
      for (const handle of [...first.handles, ...(next?.handles || [])])
        await handle.retire({ drainTimeout: 0 })
      for (const release of releases) release()
      await Promise.all([first.observed, next?.observed])
    }
  })

  it('uses live request authority for custom-provider reauthentication', async () => {
    const authenticate = jest.fn(async () => {})
    const h = setup({ mechanism: 'PLAIN', authenticationProvider: () => ({ authenticate }) })
    let opening = true
    const expired = new Error('opening request ended')
    const first = startOpen(h, () => (opening ? null : expired))
    let push
    try {
      await replySetup(h)
      expect(await first.observed).toBe(first.handles[0])
      expect(authenticate).toHaveBeenCalledTimes(1)
      opening = false
      h.clock.now = () => 31000
      h.pools[0].pool[0].authenticatedAt = null
      push = first.handles[0]
        .push(
          {
            clientInstanceId: '01020304-0506-0708-090a-0b0c0d0e0f10',
            subscriptionId: 1,
            terminating: false,
            compressionType: 0,
            metrics: Buffer.alloc(0),
          },
          { guard: () => null }
        )
        .catch((error) => error)
      await replySetup(h)
      expect(authenticate).toHaveBeenCalledTimes(2)
      replySuccess(h, 72)
      expect(await push).toMatchObject({ errorCode: 0 })
      expect(h.fake.state.sockets).toHaveLength(1)
    } finally {
      for (const handle of first.handles) await handle.retire({ drainTimeout: 0 })
      await Promise.all([first.observed, push])
    }
  })
})

it.each(['handshake', 'supplier', 'encode', 'decode', 'parse', 'publication'])(
  'retains renewal authority through %s',
  async (stage) => {
    let release
    const gate = new Promise((resolve) => {
      release = resolve
    })
    let calls = 0
    let reached = null
    const h = setup({
      mechanism: 'PLAIN',
      authenticationProvider: ({ saslAuthenticate }) => ({
        authenticate: async () => {
          calls++
          if (calls === 1) return
          if (stage === 'supplier') {
            reached = stage
            await gate
          }
          await saslAuthenticate({
            request: {
              encode: async () => {
                if (stage === 'encode') {
                  reached = stage
                  await gate
                }
                return Buffer.from([1])
              },
            },
            response: {
              decode: async (raw) => {
                if (stage === 'decode') {
                  reached = stage
                  await gate
                }
                return raw
              },
              parse: async (raw) => {
                if (stage === 'parse') {
                  reached = stage
                  await gate
                }
                return raw
              },
            },
          })
          if (stage === 'publication') {
            reached = stage
            await gate
          }
        },
      }),
    })
    const first = startOpen(h)
    let push
    let revoked = false
    const sentinel = new Error('renewal ended')
    try {
      await replySetup(h)
      expect(await first.observed).toBe(first.handles[0])
      const connection = h.pools[0].pool[0]
      connection.authenticatedAt = null
      const writesBefore = h.fake.state.writes.length
      push = first.handles[0]
        .push(
          {
            clientInstanceId: '01020304-0506-0708-090a-0b0c0d0e0f10',
            subscriptionId: 1,
            terminating: false,
            compressionType: 0,
            metrics: Buffer.alloc(0),
          },
          { guard: () => (revoked ? sentinel : null) }
        )
        .catch((error) => error)
      await turn()
      expect(readRequestHeader(h.fake.state.writes.at(-1)).apiKey).toBe(17)
      if (stage === 'handshake') {
        revoked = true
        await replySetup(h)
      } else {
        await replySetup(h)
        if (['decode', 'parse', 'publication'].includes(stage)) {
          replySuccess(h, 36)
          await turn()
        }
        expect(reached).toBe(stage)
        revoked = true
        release()
      }
      expect(await push).toBe(sentinel)
      expect(connection.authenticatedAt).toBeNull()
      const keys = h.fake.state.writes
        .slice(writesBefore)
        .map((frame) => readRequestHeader(frame).apiKey)
      expect(keys).toEqual(['decode', 'parse', 'publication'].includes(stage) ? [17, 36] : [17])
    } finally {
      release()
      for (const handle of first.handles) await handle.retire({ drainTimeout: 0 })
      await Promise.all([first.observed, push])
    }
  }
)

it.each([false, true])('preserves scoped renewal authority with revocation=%s', async (revoke) => {
  let release
  const gate = new Promise((resolve) => {
    release = resolve
  })
  const authenticate = jest.fn(async () => {
    if (authenticate.mock.calls.length === 2) await gate
  })
  const h = setup({ mechanism: 'PLAIN', authenticationProvider: () => ({ authenticate }) })
  const first = startOpen(h)
  const sentinel = new Error('renewal request ended')
  let revoked = false
  let pending
  try {
    await replySetup(h)
    expect(await first.observed).toBe(first.handles[0])
    const connection = h.pools[0].pool[0]
    connection.authenticatedAt = null
    const { lookup, requests } = require('../../protocol/requests')
    const protocol = lookup({ 72: { minVersion: 0, maxVersion: 0 } })(72, requests.PushTelemetry)({
      clientInstanceId: '01020304-0506-0708-090a-0b0c0d0e0f10',
      subscriptionId: 1,
      terminating: false,
      compressionType: 0,
      metrics: Buffer.alloc(0),
    })
    pending = runWithDeadline('renewal', 5000, () =>
      connection.send({ ...protocol, guard: () => (revoked ? sentinel : null) })
    ).catch((error) => error)
    await replySetup(h)
    expect(authenticate).toHaveBeenCalledTimes(2)
    revoked = revoke
    release()
    await turn()
    if (revoke) {
      expect(await pending).toBe(sentinel)
      expect(connection.authenticatedAt).toBeNull()
      expect(h.fake.state.writes.map((frame) => readRequestHeader(frame).apiKey)).toEqual([
        18, 17, 17,
      ])
    } else {
      replySuccess(h, 72)
      expect(await pending).toMatchObject({ errorCode: 0 })
      expect(connection.authenticatedAt).not.toBeNull()
      expect(h.fake.state.writes.map((frame) => readRequestHeader(frame).apiKey)).toEqual([
        18, 17, 17, 72,
      ])
    }
    expect(h.fake.state.sockets).toHaveLength(1)
    expect(connection.preparing).toBe(0)
  } finally {
    release()
    for (const handle of first.handles) await handle.retire({ drainTimeout: 0 })
    await Promise.all([first.observed, pending])
  }
})

it('keeps private notifications open and requests outside the calling operation', async () => {
  const contexts = []
  const authenticate = jest.fn(async () => contexts.push(currentDeadline()))
  const h = setup({ mechanism: 'PLAIN', authenticationProvider: () => ({ authenticate }) })
  const handles = []
  let opening
  let get
  let push
  let notified
  try {
    h.transport.onCandidatesChanged(() => {
      contexts.push(currentDeadline())
      notified = turn().then(() => contexts.push(currentDeadline()))
    })
    await runWithDeadline('origin', 5000, () => {
      h.source.telemetryAdvertisementListener()
      opening = h.transport
        .open(h.candidate, {
          guard: () => null,
          deadline: 30000,
          onAllocated: (handle) => {
            contexts.push(currentDeadline())
            handles.push(handle)
          },
        })
        .catch((error) => error)
    })
    await replySetup(h)
    expect(await opening).toBe(handles[0])
    await notified
    expect(contexts).toEqual([undefined, undefined, undefined, undefined])
    await runWithDeadline('origin', 5000, () => {
      get = handles[0].get({ clientInstanceId: null }, { guard: () => null }).catch((e) => e)
    })
    await turn()
    const header = readRequestHeader(h.fake.state.writes.at(-1))
    expect(header.apiKey).toBe(71)
    respondWithFrame(
      h.fake.state,
      header.correlationId,
      1,
      getPair.buildResponse({ throttleTime: 0 })
    )
    expect(await get).toMatchObject({ errorCode: 0 })
    h.pools[0].pool[0].authenticatedAt = null
    await runWithDeadline('origin', 5000, () => {
      push = handles[0]
        .push(
          {
            clientInstanceId: '01020304-0506-0708-090a-0b0c0d0e0f10',
            subscriptionId: 1,
            terminating: false,
            compressionType: 0,
            metrics: Buffer.alloc(0),
          },
          { guard: () => null }
        )
        .catch((e) => e)
    })
    await replySetup(h)
    replySuccess(h, 72)
    expect(await push).toMatchObject({ errorCode: 0 })
    expect(authenticate).toHaveBeenCalledTimes(2)
    expect(contexts.every((context) => context === undefined)).toBe(true)
    expect(h.brokers).not.toHaveBeenCalled()
    expect(h.fake.state.sockets).toHaveLength(1)
  } finally {
    for (const handle of handles) await handle.retire({ drainTimeout: 0 })
    await Promise.all([opening, get, push, notified])
  }
})
