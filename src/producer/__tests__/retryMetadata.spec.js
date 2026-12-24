const createProducer = require('../index')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const { KafkaJSConnectionError, KafkaJSRequestTimeoutError } = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')
const { Kafka } = require('../../..')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'
const PARTITIONS = 20
const BACKOFF = 1000
const LEADER_NOT_AVAILABLE = 5

describe('Producer > metadata of a retry', () => {
  let leaders
  let known
  let producer
  let cluster
  /** @type {string[]} the node and the partitions of every request */
  let requests

  /** Broker 1 leads every partition but the last, and is down. */
  const start = async (idempotent) => {
    leaders = Array.from({ length: PARTITIONS }, (_, id) => (id === PARTITIONS - 1 ? 2 : 1))
    known = [...leaders]
    requests = []
    cluster = createFakeCluster({ partitions: PARTITIONS })
    const { broker } = cluster
    cluster.findLeaderForPartitions = (_topic, ids) =>
      Object.groupBy(ids.map(Number), (id) => known[id])
    cluster.cachedLeader = (_topic, id) => known[id]
    cluster.refreshMetadata.mockImplementation(async () => {
      known = [...leaders]
    })
    cluster.findBroker = async ({ nodeId }) => ({
      nodeId: Number(nodeId),
      produce: async (request) => {
        const partitions = request.topicData.flatMap((topic) => topic.partitions)
        requests.push(`${nodeId}: ${partitions.map(({ partition }) => partition).join()}`)
        if (Number(nodeId) === 1) throw new KafkaJSConnectionError('connect ECONNREFUSED')
        return broker.produce(request)
      },
    })
    const retry = { retries: 1, initialRetryTime: BACKOFF, maxRetryTime: BACKOFF, factor: 0 }
    producer = createProducer({ cluster, logger: newLogger(), idempotent, retry })
    await producer.connect()
    // The producer hands batches over in microtasks, which must keep running
    jest.useFakeTimers({ doNotFake: ['nextTick', 'queueMicrotask', 'setImmediate'] })
  }
  const send = (partition) =>
    producer.send({ topic: TOPIC, messages: [{ partition, value: 'a' }] }).then(
      () => 'sent',
      (error) => error.message
    )

  afterEach(() => jest.useRealTimers())

  test.each([
    ['idempotent', true],
    ['not idempotent', false],
  ])(
    'is requested after its backoff, once for all partitions that retry, %s',
    async (_name, idempotent) => {
      await start(idempotent)
      const sends = Array.from({ length: PARTITIONS - 1 }, (_, partition) => send(partition))
      await jest.advanceTimersByTimeAsync(BACKOFF / 2)
      const before = cluster.refreshMetadata.mock.calls.length
      leaders.fill(2)
      await jest.advanceTimersByTimeAsync(BACKOFF / 2)

      expect(new Set(await Promise.all(sends))).toEqual(new Set(['sent']))
      expect(cluster.refreshMetadata).toHaveBeenCalledTimes(before + 1)
    }
  )

  test('is shared by sends that fail shortly after each other, not idempotent', async () => {
    await start(false)
    const before = cluster.refreshMetadata.mock.calls.length
    const sends = []
    for (let partition = 0; partition < PARTITIONS - 1; partition++) {
      sends.push(send(partition))
      await jest.advanceTimersByTimeAsync(5)
    }
    leaders.fill(2)
    await jest.advanceTimersByTimeAsync(BACKOFF)

    expect(new Set(await Promise.all(sends))).toEqual(new Set(['sent']))
    expect(cluster.refreshMetadata.mock.calls.length - before).toBeLessThanOrEqual(4)
  })

  test('does not hold back the other partitions while it is on its way', async () => {
    await start(true)
    const retried = send(0)
    await jest.advanceTimersByTimeAsync(BACKOFF / 2)
    leaders.fill(2)
    let answer
    cluster.refreshMetadata.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          answer = () => {
            known = [...leaders]
            resolve()
          }
        })
    )
    await jest.advanceTimersByTimeAsync(BACKOFF / 2)

    await expect(send(PARTITIONS - 1)).resolves.toBe('sent')
    expect(requests).toEqual(['1: 0', `2: ${PARTITIONS - 1}`])
    answer()
    await expect(retried).resolves.toBe('sent')
    expect(requests.at(-1)).toBe('2: 0')
  })
})

describe.each([
  ['idempotent', true],
  ['not idempotent', false],
])('Producer > metadata of partitions without a leader, %s', (_name, idempotent) => {
  const COUNT = 60
  let leaders
  let known
  let producer
  let cluster
  let results
  /** what a request to broker 1 fails with */
  let failure

  /** No partition has a leader, and the producer knows it. */
  const start = async (options) => {
    leaders = Array(COUNT).fill(-1)
    known = [...leaders]
    results = []
    failure = new KafkaJSConnectionError('connect ECONNREFUSED')
    cluster = createFakeCluster({ partitions: COUNT })
    const { broker } = cluster
    cluster.findLeaderForPartitions = (_topic, ids) => {
      if (ids.some((id) => known[id] === -1)) throw createErrorFromCode(LEADER_NOT_AVAILABLE)
      return Object.groupBy(ids.map(Number), (id) => known[id])
    }
    cluster.cachedLeader = (_topic, id) => known[id]
    cluster.refreshMetadata.mockImplementation(async () => {
      known = [...leaders]
    })
    cluster.findBroker = async ({ nodeId }) => ({
      nodeId: Number(nodeId),
      produce: async (request) => {
        if (Number(nodeId) === 1) throw failure
        return broker.produce(request)
      },
    })
    producer = createProducer({ cluster, logger: newLogger(), idempotent, ...options })
    await producer.connect()
    jest.useFakeTimers({ doNotFake: ['nextTick', 'queueMicrotask', 'setImmediate'] })
  }
  const send = (partition, value = 'a') => {
    const sent = { partition, at: Date.now() }
    results.push(sent)
    const end = (result) => Object.assign(sent, { result, took: Date.now() - sent.at })
    producer.send({ topic: TOPIC, messages: [{ partition, value }] }).then(
      () => end('sent'),
      (error) => end(error.name)
    )
    return sent
  }
  /** One send every `every` ms, to `partitions` in turn. */
  const sendFor = async (ms, partitions, { every = 20, value } = {}) => {
    for (let t = 0; t < ms; t += every) {
      send(partitions[(t / every) % partitions.length], value)
      await jest.advanceTimersByTimeAsync(every)
    }
  }
  const range = (from, to) => Array.from({ length: to - from }, (_, index) => from + index)
  const asked = () => cluster.refreshMetadata.mock.calls.length
  const BACKOFFS = { initialRetryTime: 100, maxRetryTime: 1000, factor: 0, multiplier: 2 }

  afterEach(async () => {
    leaders.fill(0)
    await jest.advanceTimersByTimeAsync(120000)
    jest.useRealTimers()
    await producer.disconnect()
  })

  test.each([
    ['1 partition', 1, { deliveryTimeout: 5000 }],
    ['50 partitions', 50, { deliveryTimeout: 5000 }],
    ['a short delivery timeout', 1, { deliveryTimeout: 200 }],
    ['records larger than batchSize', 1, { deliveryTimeout: 200, batchSize: 100 }],
  ])(
    'is asked for about once a second at 50 sends a second, and a leader that is back is used: %s',
    async (_case, partitions, options) => {
      await start({ retry: BACKOFFS, ...options })
      const targets = range(0, partitions)
      const value = 'v'.repeat(300)
      await sendFor(6000, targets, { value })
      const before = asked()
      await sendFor(5000, targets, { value })

      expect(asked() - before).toBeGreaterThanOrEqual(4)
      expect(asked() - before).toBeLessThanOrEqual(6)
      expect(results.map(({ result }) => result)).not.toContain('sent')

      leaders.fill(0)
      await sendFor(2500, targets, { value })
      expect(results.at(-20).result).toBe('sent')
    }
  )

  test.each([1, 2, 3])(
    'a send with %d retries is delivered when its leader is back, whatever the others ask',
    async (retries) => {
      await start({ retry: { ...BACKOFFS, retries } })
      await sendFor(5000, range(1, COUNT), { every: 100 })
      leaders[0] = 0
      const sent = send(0)
      await sendFor(1200, range(1, COUNT), { every: 100 })

      expect(sent).toMatchObject({ result: 'sent' })
    }
  )

  test('a long backoff is not started again when the leader is back', async () => {
    const retry = { retries: 8, initialRetryTime: 5000, maxRetryTime: 30000, factor: 0 }
    await start({ retry, deliveryTimeout: 7000 })
    const first = send(0)
    await sendFor(4900, range(1, COUNT), { every: 100 })
    leaders[0] = 0
    await sendFor(1300, range(1, COUNT), { every: 100 })

    expect(first).toMatchObject({ result: 'sent' })
    expect(first.took).toBeLessThanOrEqual(6100)
  })

  test('a retry after a lost connection does not wait for that pace', async () => {
    await start({ retry: BACKOFFS })
    await sendFor(5000, range(1, COUNT), { every: 100 })
    known[0] = leaders[0] = 1
    const moved = send(0)
    await jest.advanceTimersByTimeAsync(50)
    leaders[0] = 0
    await jest.advanceTimersByTimeAsync(300)

    expect(moved).toMatchObject({ result: 'sent' })
  })

  test('a leader that is back is used by a batch whose send also retries another failure', async () => {
    const retry = { retries: 1, initialRetryTime: 5000, maxRetryTime: 5000, factor: 0 }
    await start({ retry })
    known[1] = leaders[1] = 1
    failure = new KafkaJSRequestTimeoutError('Request Produce timed out')
    const outcome = producer
      .sendBatch({
        topicMessages: [
          {
            topic: TOPIC,
            messages: [
              { partition: 0, value: 'a' },
              { partition: 1, value: 'a' },
            ],
          },
        ],
      })
      .then(
        () => 'sent',
        (error) => error.name
      )
    await jest.advanceTimersByTimeAsync(100)
    send(2)
    await jest.advanceTimersByTimeAsync(4000)
    leaders[0] = 0
    known[1] = leaders[1] = 0
    await jest.advanceTimersByTimeAsync(3000)

    await expect(outcome).resolves.toBe('sent')
  })

  test('nothing is connected again once the producer disconnects', async () => {
    await start({ retry: BACKOFFS, deliveryTimeout: 200 })
    await sendFor(5000, [0])
    await jest.advanceTimersByTimeAsync(250)
    let closed
    cluster.isConnected = () => false
    cluster.disconnect.mockImplementationOnce(() => new Promise((resolve) => (closed = resolve)))
    cluster.connect.mockClear()
    const before = asked()
    const disconnected = producer.disconnect()
    await jest.advanceTimersByTimeAsync(2000)
    closed()
    await disconnected

    expect(cluster.connect).not.toHaveBeenCalled()
    expect(asked()).toBe(before)
  })
})

test.each([
  ['idempotent', true],
  ['not idempotent', false],
])(
  'Producer > a request that fails after its send expired opens no connection during disconnect, %s',
  async (_name, idempotent) => {
    const nodes = [{ id: 1, host: 'node1', port: 9092 }]
    const wire = producerScript(createScriptedCluster({ nodes }), { topic: TOPIC })
    const retry = { initialRetryTime: 20, maxRetryTime: 20 }
    const kafka = new Kafka(wire.kafkaOptions({ requestTimeout: 300, retry }))
    const producer = kafka.producer({ idempotent, deliveryTimeout: 500 })
    await producer.connect()
    for (let i = 0; i < 5; i++) wire.holdReply({ api: 'Produce' })
    const sent = producer.send({ topic: TOPIC, messages: [{ value: 'a' }] })
    await expect(sent).rejects.toMatchObject({ name: 'KafkaJSDeliveryTimeout' })
    const opened = wire.sockets().length

    const disconnected = producer.disconnect()
    await new Promise(setImmediate)
    wire.sockets().forEach((socket) => socket.destroy())
    await disconnected

    expect(wire.sockets()).toHaveLength(opened)
    wire.cancelReplyHolds()
    wire.assertClean()
  }
)
