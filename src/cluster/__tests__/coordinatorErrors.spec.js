let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const Cluster = require('../index')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const networkEvents = require('../../network/instrumentationEvents')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionClosedError,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNumberOfRetriesExceeded,
  lookupOutcomeOf,
} = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const COORDINATOR_NOT_AVAILABLE = 15
const REQUEST_TIMEOUT = 1000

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
 * @param {{ key: string, nodeId: number, port: number, errorCode?: number }} entry
 * @returns {object} a FindCoordinator answer naming one coordinator
 */
const coordinatorAnswer = ({ key, nodeId, port, errorCode = 0 }) => ({
  throttleTime: 0,
  coordinators: [{ key, nodeId, host: errorCode ? '' : HOST, port, errorCode, errorMessage: '' }],
})

/**
 * @param {object} options
 * @param {ScriptedCluster} options.scripted
 * @param {object} [options.retry]
 * @param {InstrumentationEventEmitter} [options.instrumentationEmitter]
 * @returns {Cluster} a cluster that dials the scripted listeners, seeded with node 1's address
 */
const clusterOn = ({ scripted, retry = { retries: 0, initialRetryTime: 1 }, ...options }) =>
  new Cluster({
    brokers: [`${HOST}:9092`],
    clientId: 'coordinator-errors',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout: 5000,
    authenticationTimeout: 5000,
    requestTimeout: REQUEST_TIMEOUT,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    isolationLevel: 0,
    retry,
    ...options,
  })

/**
 * @param {ScriptedCluster} scripted
 * @param {string} key
 * @returns {number[]} the listener of every FindCoordinator request written for `key`, in order
 */
const lookupsOf = (scripted, key) =>
  scripted
    .requests()
    .filter(({ api, fields }) => api === 'FindCoordinator' && fields.coordinatorKeys[0] === key)
    .map(({ node }) => node)

describe('Cluster > coordinator lookup errors through the public lookup', () => {
  const clusters = []

  afterEach(async () => {
    mockPeerOrder = (items) => items
    jest.useRealTimers()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * @param {object} [options] laid over the cluster options
   * @returns {Promise<{ scripted: ScriptedCluster, schedule: Schedule, cluster: Cluster }>} a
   *   connected cluster whose table names nodes 1 and 2, when `refresh` is not false
   */
  const ready = async ({ refresh = true, ...options } = {}) => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: HOST, port: 9092 },
        { id: 2, host: HOST, port: 9093 },
      ],
    })
    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: HOST, port: 9092, rack: null },
        { nodeId: 2, host: HOST, port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    const cluster = clusterOn({ scripted, ...options })
    clusters.push(cluster)
    await cluster.connect()
    if (refresh) await cluster.refreshMetadata()
    return { scripted, schedule, cluster }
  }

  test.each([
    ['group', COORDINATOR_TYPES.GROUP, 30, 'GROUP_AUTHORIZATION_FAILED'],
    ['transaction', COORDINATOR_TYPES.TRANSACTION, 53, 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED'],
  ])(
    'a %s refusal from the first peer and a retriable answer from the second reject with KafkaJSGroupCoordinatorNotFound carrying the refusal as cause and the answer as lastError, one request per peer and no slot left',
    async (_role, coordinatorType, refusal, type) => {
      const { scripted, cluster } = await ready()
      const key = `refused-${coordinatorType}`
      scripted.answer('FindCoordinator', ({ coordinatorKeys }, { node }) =>
        coordinatorAnswer({
          key: coordinatorKeys[0],
          nodeId: -1,
          port: -1,
          errorCode: node === 1 ? refusal : COORDINATOR_NOT_AVAILABLE,
        })
      )

      const error = await outcome(cluster.findGroupCoordinator({ groupId: key, coordinatorType }))

      expect(error.constructor).toBe(KafkaJSGroupCoordinatorNotFound)
      expect(error.cause).toMatchObject({ type, code: refusal })
      expect(error.lastError).toMatchObject({ code: COORDINATOR_NOT_AVAILABLE })
      expect(lookupsOf(scripted, key)).toEqual([1, 2])
      expect(cluster.coordinatorRegistry.slots.size).toBe(0)
      expect(cluster.coordinatorRegistry.transports.size).toBe(0)
      scripted.assertClean()
    }
  )

  test('a seed-only lookup whose connection resets rejects with KafkaJSNumberOfRetriesExceeded wrapping KafkaJSBrokerNotFound once, after one lookup and one recovery Metadata request', async () => {
    const { scripted, schedule, cluster } = await ready({
      refresh: false,
      retry: { retries: 0, initialRetryTime: 100, factor: 0, multiplier: 2 },
    })
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    const before = scripted.requests().length
    const hold = schedule.hold({ api: 'FindCoordinator' })

    const lookup = outcome(cluster.findGroupCoordinator({ groupId: 'seed-only' }))
    await hold.arrived()
    hold.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const error = await lookup

    expect(error.constructor).toBe(KafkaJSNumberOfRetriesExceeded)
    expect(error.retryCount).toBe(0)
    expect(error.retryTime).toBe(100)
    expect(error.cause.constructor).toBe(KafkaJSBrokerNotFound)
    expect(error.cause.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(
      scripted
        .requests()
        .slice(before)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('a seed-only lookup whose connection resets recovers with retries: 1, writing one lookup per attempt and one recovery Metadata request between them', async () => {
    const { scripted, schedule, cluster } = await ready({
      refresh: false,
      retry: { retries: 1, initialRetryTime: 1, factor: 0, multiplier: 2 },
    })
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    const before = scripted.requests().length
    const hold = schedule.hold({ api: 'FindCoordinator' })

    const lookup = outcome(cluster.findGroupCoordinator({ groupId: 'seed-recovers' }))
    await hold.arrived()
    hold.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const coordinator = await lookup

    expect(coordinator).not.toBeInstanceOf(Error)
    expect(
      scripted
        .requests()
        .slice(before)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata', 'FindCoordinator'])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  /**
   * Resets the connection under the next FindCoordinator written to each cached peer.
   * @param {Schedule} schedule
   * @returns {void}
   */
  const resetEveryPeerOnce = (schedule) => {
    for (const node of [1, 2]) {
      schedule.once(
        { api: 'FindCoordinator', node },
        Object.assign(new Error('socket reset'), { code: 'ECONNRESET' })
      )
    }
  }

  test('a lookup whose request connection resets on every cached peer spends its retries on that lost connection, not on KafkaJSGroupCoordinatorNotFound', async () => {
    const { scripted, schedule, cluster } = await ready({
      retry: { retries: 0, initialRetryTime: 1, factor: 0, multiplier: 2 },
    })
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    resetEveryPeerOnce(schedule)

    const error = await outcome(cluster.findGroupCoordinator({ groupId: 'peers-reset' }))

    expect(error.constructor).toBe(KafkaJSNumberOfRetriesExceeded)
    expect(error.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(error.cause.retriable).toBe(true)
    expect(lookupsOf(scripted, 'peers-reset')).toEqual([1, 2])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('a lookup whose connection is refused on every cached peer spends one retry budget, though the spent lookup copies ECONNREFUSED', async () => {
    const { scripted, schedule, cluster } = await ready({
      retry: { retries: 1, initialRetryTime: 1, factor: 0, multiplier: 2 },
    })
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    for (let attempt = 0; attempt < 4; attempt += 1) {
      for (const node of [1, 2]) {
        schedule.once(
          { api: 'FindCoordinator', node },
          Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
        )
      }
    }

    const error = await outcome(cluster.findGroupCoordinator({ groupId: 'peers-refused' }))

    expect(error.constructor).toBe(KafkaJSNumberOfRetriesExceeded)
    expect(error.code).toBe('ECONNREFUSED')
    expect(error.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(lookupOutcomeOf(error)).toBe('unavailable')
    expect(lookupsOf(scripted, 'peers-refused')).toEqual([1, 2, 1, 2])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('a lookup whose request connection resets on every cached peer recovers with retries: 1 once a peer answers', async () => {
    const { scripted, schedule, cluster } = await ready({
      retry: { retries: 1, initialRetryTime: 1, factor: 0, multiplier: 2 },
    })
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    resetEveryPeerOnce(schedule)

    const coordinator = await outcome(cluster.findGroupCoordinator({ groupId: 'peers-recover' }))

    expect(coordinator).not.toBeInstanceOf(Error)
    expect(coordinator.nodeId).toBe(1)
    const lookups = lookupsOf(scripted, 'peers-recover')
    expect(lookups.slice(0, 2)).toEqual([1, 2])
    expect(lookups).toHaveLength(3)
  })
})

describe('Cluster > instrumentation of a request a port move refuses while queued', () => {
  let env = null

  afterEach(async () => {
    mockPeerOrder = (items) => items
    if (env) {
      env.scripted.cancelReplyHolds()
      await env.cluster.disconnect({ drainTimeout: 0 }).catch(() => {})
      env = null
    }
    jest.useRealTimers()
  })

  /**
   * A connected cluster with nodes 1 and 2 warm, whose Metadata moves node 1 from 9092 to 19092
   * (listener 11) once `moveNode1` runs, and the network events the public emitter reported for
   * node 1's old address from then on.
   * @returns {Promise<object>}
   */
  const start = async () => {
    const scripted = new ScriptedCluster({
      nodes: [
        { id: 1, host: HOST, port: 9092 },
        { id: 2, host: HOST, port: 9093 },
        { id: 11, host: HOST, port: 19092 },
      ],
    })
    let node1Port = 9092
    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: HOST, port: node1Port, rack: null },
        { nodeId: 2, host: HOST, port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    const emitter = new InstrumentationEventEmitter()
    const cluster = clusterOn({ scripted, instrumentationEmitter: emitter })
    await cluster.connect()
    await cluster.refreshMetadata()
    const broker1 = cluster.brokerPool.brokers[1]
    await broker1.connect()
    await cluster.brokerPool.brokers[2].connect()

    const events = []
    for (const [name, type] of [
      ['request', networkEvents.NETWORK_REQUEST],
      ['timeout', networkEvents.NETWORK_REQUEST_TIMEOUT],
      ['queue', networkEvents.NETWORK_REQUEST_QUEUE_SIZE],
    ]) {
      emitter.addListener(type, ({ payload }) => {
        if (payload.broker === `${HOST}:9092`) events.push({ name, payload })
      })
    }
    // Node 2 serves the refresh, so it never queues behind work held on node 1.
    mockPeerOrder = (items) => [
      ...items.filter((item) => item === '2'),
      ...items.filter((item) => item !== '2'),
    ]

    return {
      scripted,
      cluster,
      broker1,
      events,
      /** @returns {object[]} the payloads of `name` events reported for node 1's old address */
      of: (name) => events.filter((event) => event.name === name).map(({ payload }) => payload),
      moveNode1: async () => {
        node1Port = 19092
        await cluster.brokerPool.refreshMetadata([])
      },
    }
  }

  test.each(['reply', 'drain bound'])(
    'the written request reports by its %s, and the refused queued one reports no request and no timeout event',
    async (end) => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      env = await start()
      const { scripted, broker1, of } = env
      const node1Metadata = () =>
        scripted.requests().filter(({ api, node }) => api === 'Metadata' && node === 1)
      const warm = node1Metadata()

      const hold = scripted.holdReply({ api: 'Metadata', node: 1 })
      const held = outcome(broker1.metadata([]))
      const written = await hold.executed()
      const queued = outcome(broker1.metadata([]))
      await flush()
      expect(of('queue').at(-1).queueSize).toBe(1)

      await env.moveNode1()
      const refused = await queued
      expect(refused.constructor).toBe(KafkaJSConnectionError)
      expect(refused.message).toBe('This broker connection was replaced')

      if (end === 'reply') {
        hold.deliver()
        expect(await held).not.toBeInstanceOf(Error)
        const [reported] = of('request')
        expect(of('request')).toHaveLength(1)
        expect(reported).toEqual({
          broker: `${HOST}:9092`,
          clientId: 'coordinator-errors',
          correlationId: written.correlationId,
          size: expect.any(Number),
          createdAt: expect.any(Number),
          sentAt: expect.any(Number),
          pendingDuration: expect.any(Number),
          duration: expect.any(Number),
          apiName: 'Metadata',
          apiKey: 3,
          apiVersion: written.version,
        })
        expect(reported.sentAt).toBeGreaterThanOrEqual(reported.createdAt)
      } else {
        await jest.advanceTimersByTimeAsync(REQUEST_TIMEOUT)
        await flush()
        expect((await held).constructor).toBe(KafkaJSConnectionClosedError)
        expect(of('request')).toEqual([])
      }

      expect(of('timeout')).toEqual([])
      expect(of('queue').at(-1).queueSize).toBe(0)
      expect(node1Metadata()).toEqual([...warm, written])
      scripted.assertClean()
    }
  )
})
