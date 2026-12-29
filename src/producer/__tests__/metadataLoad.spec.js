const createProducer = require('../index')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const {
  KafkaJSConnectionClosedError,
  KafkaJSConnectionError,
  KafkaJSLockTimeout,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
} = require('../../errors')
const Lock = require('../../utils/lock')
const { createErrorFromCode } = require('../../protocol/error')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'
const UNKNOWN_TOPIC_OR_PARTITION = 3
const unreachable = new KafkaJSConnectionError('connect ECONNREFUSED')
/** what a load ends with once the retries of the shared client are used up */
const spent = (error) => new KafkaJSNumberOfRetriesExceeded(error, { retryCount: 5, retryTime: 9 })

describe.each([
  ['idempotent', true],
  ['not idempotent', false],
])('Producer > a send whose topic data has to be loaded, %s', (_name, idempotent) => {
  let cluster
  let producer
  /** what every load fails with; null lets it succeed */
  let failure

  const start = async (options) => {
    failure = null
    cluster = createFakeCluster()
    cluster.addMultipleTargetTopics.mockImplementation(async () => {
      if (failure) throw failure
    })
    producer = createProducer({ cluster, logger: newLogger(), idempotent, ...options })
    await producer.connect()
    jest.useFakeTimers({ doNotFake: ['nextTick', 'queueMicrotask', 'setImmediate'] })
  }
  const send = (topic = TOPIC) => {
    const sent = { result: null }
    producer.send({ topic, messages: [{ value: 'a' }] }).then(
      () => (sent.result = 'sent'),
      (error) => (sent.result = error)
    )
    return sent
  }

  afterEach(() => jest.useRealTimers())

  test('is delivered when the brokers are back within its delivery deadline', async () => {
    await start({ deliveryTimeout: 60000 })
    failure = spent(unreachable)
    const sent = send()
    await jest.advanceTimersByTimeAsync(50000)
    expect(sent.result).toBe(null)
    failure = null
    await jest.advanceTimersByTimeAsync(2000)

    expect(sent.result).toBe('sent')
    expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
  })

  test('ends at its delivery deadline with the reason, unsent', async () => {
    await start({ deliveryTimeout: 20000 })
    failure = spent(unreachable)
    const sent = send()
    await jest.advanceTimersByTimeAsync(20000)

    expect(sent.result).toMatchObject({
      name: 'KafkaJSDeliveryTimeout',
      outcome: 'unsent',
      cause: unreachable,
    })
  })

  test('does not end with an older send that waited for the same load', async () => {
    await start({ deliveryTimeout: 60000 })
    failure = spent(unreachable)
    const older = send()
    await jest.advanceTimersByTimeAsync(5001)
    const younger = send()
    cluster.broker.produce.mockImplementation(() => new Promise(() => {}))
    failure = null
    await jest.advanceTimersByTimeAsync(54999)

    expect(older.result).toMatchObject({ name: 'KafkaJSDeliveryTimeout' })
    expect(younger.result).toBe(null)
  })

  test.each([
    [{ deliveryTimeout: 60000 }, 5000, 1],
    [{ deliveryTimeout: 60000 }, 5001, 2],
    [{ deliveryTimeout: 4000, linger: 500 }, 900, 1],
    [{ deliveryTimeout: 4000, linger: 500 }, 901, 2],
    [{ retry: { maxTotalTime: 4000 } }, 401, 2],
  ])('with %j and a gap of %i ms, the batch count is %i', async (options, gap, batches) => {
    await start(options)
    const older = send()
    jest.advanceTimersByTime(gap)
    const younger = send()
    await jest.advanceTimersByTimeAsync(500)

    expect([older.result, younger.result]).toEqual(['sent', 'sent'])
    expect(cluster.broker.produce).toHaveBeenCalledTimes(batches)
  })

  test('checks the full span when nested sends enter newest first', async () => {
    await start({ deliveryTimeout: 60000 })
    const sends = []
    const nested = (depth) => {
      const message = {
        get value() {
          if (depth > 0) {
            jest.advanceTimersByTime(3000)
            nested(depth - 1)
          }
          return 'a'
        },
      }
      sends.push(producer.send({ topic: TOPIC, messages: [message] }))
    }
    nested(2)
    await jest.advanceTimersByTimeAsync(0)
    await Promise.all(sends)

    expect(cluster.broker.produce).toHaveBeenCalledTimes(2)
  })

  test('does not end while sends to other topics hold the lock of the cluster', async () => {
    await start({ deliveryTimeout: 120000 })
    const lock = new Lock({ timeout: 30000 })
    let away = true
    let calls = 0
    let most = 0
    cluster.brokerPool = { metadata: null }
    cluster.addMultipleTargetTopics.mockImplementation(async () => {
      most = Math.max(most, ++calls)
      try {
        await lock.acquire()
        try {
          if (!away) return
          await new Promise((resolve) => setTimeout(resolve, 20000))
          if (away) throw spent(unreachable)
        } finally {
          await lock.release()
        }
      } finally {
        calls--
      }
    })
    const sent = []
    for (let second = 0; second < 100; second++) {
      sent.push(send(`topic-${second % 4}`))
      await jest.advanceTimersByTimeAsync(1000)
    }
    expect(sent.filter(({ result }) => result !== null)).toEqual([])
    expect(most).toBe(1)

    away = false
    cluster.brokerPool.metadata = {}
    await jest.advanceTimersByTimeAsync(20000)
    expect(new Set(sent.map(({ result }) => result))).toEqual(new Set(['sent']))
  })

  const lockTimeout = new KafkaJSLockTimeout('Timeout while acquiring lock')
  test.each([
    ['bare', lockTimeout],
    ['wrapped', new KafkaJSNonRetriableError(lockTimeout, { cause: lockTimeout })],
  ])('is delivered after a lock timeout, %s', async (_name, error) => {
    await start({ deliveryTimeout: 60000 })
    failure = error
    cluster.findBroker.mockRejectedValueOnce(error)
    const sent = send()
    await jest.advanceTimersByTimeAsync(5000)
    expect(sent.result).toBe(null)
    failure = null
    await jest.advanceTimersByTimeAsync(5000)

    expect(sent.result).toBe('sent')
    expect(cluster.findBroker.mock.calls.length).toBeGreaterThan(1)
  })

  test('asks for the leader again when the connection to its broker kept closing', async () => {
    await start({ deliveryTimeout: 60000 })
    const closed = new KafkaJSConnectionClosedError('Closed connection', { host: 'a', port: 1 })
    cluster.findBroker.mockRejectedValueOnce(spent(closed))
    const asked = cluster.refreshMetadata.mock.calls.length
    const sent = send()
    await jest.advanceTimersByTimeAsync(5000)

    expect(sent.result).toBe('sent')
    expect(cluster.refreshMetadata.mock.calls.length).toBeGreaterThan(asked)
  })

  test("ends after the producer's own retries when they are set", async () => {
    await start({ retry: { retries: 2, initialRetryTime: 1000, maxRetryTime: 1000 } })
    failure = spent(unreachable)
    const sent = send()
    await jest.advanceTimersByTimeAsync(10000)

    expect(sent.result).toMatchObject({
      name: 'KafkaJSNumberOfRetriesExceeded',
      retryCount: 2,
      cause: unreachable,
    })
    expect(cluster.addMultipleTargetTopics).toHaveBeenCalledTimes(3)
  })

  test('fails at once for a topic that was still unknown after the retries of the client', async () => {
    await start()
    failure = spent(createErrorFromCode(UNKNOWN_TOPIC_OR_PARTITION))
    const sent = send()
    await jest.advanceTimersByTimeAsync(10)

    expect(sent.result).toMatchObject({ type: 'UNKNOWN_TOPIC_OR_PARTITION' })
  })

  test('shares one load a second with all sends to a topic that does not exist', async () => {
    await start({ deliveryTimeout: 60000 })
    failure = createErrorFromCode(UNKNOWN_TOPIC_OR_PARTITION)
    const sent = []
    const sendFor = async (ms) => {
      for (let elapsed = 0; elapsed < ms; elapsed += 100) {
        sent.push(send())
        await jest.advanceTimersByTimeAsync(100)
      }
    }
    await sendFor(5000)
    cluster.addMultipleTargetTopics.mockClear()
    await sendFor(10000)

    expect(cluster.addMultipleTargetTopics.mock.calls.length).toBeGreaterThanOrEqual(8)
    expect(cluster.addMultipleTargetTopics.mock.calls.length).toBeLessThanOrEqual(11)
    expect(cluster.refreshMetadata).not.toHaveBeenCalled()

    failure = null
    await jest.advanceTimersByTimeAsync(2100)
    expect(new Set(sent.map(({ result }) => result))).toEqual(new Set(['sent']))
  })

  test('is delivered when the topic data was dropped after its first attempt', async () => {
    await start({ deliveryTimeout: 60000 })
    cluster.broker.produce.mockImplementationOnce(async () => {
      failure = spent(unreachable)
      throw new KafkaJSConnectionClosedError('Closed connection', { host: 'h', port: 1 })
    })
    const sent = send()
    await jest.advanceTimersByTimeAsync(30000)
    failure = null
    await jest.advanceTimersByTimeAsync(2000)

    expect(sent.result).toBe('sent')
    expect(cluster.broker.produce).toHaveBeenCalledTimes(2)
  })

  test('a failed load of a new topic does not fail a waiting send to a loaded topic', async () => {
    await start({ retry: { retries: 1, initialRetryTime: 1000, maxRetryTime: 1000 } })
    cluster.brokerPool = { metadata: {} }
    cluster.targetTopics.add('loaded-topic')

    const loadCalls = []
    cluster.addMultipleTargetTopics.mockImplementation(async (topics) => {
      loadCalls.push([...topics])
      if (topics.every((topic) => cluster.targetTopics.has(topic))) return
      await new Promise((resolve) => setTimeout(resolve, 500))
      throw spent(unreachable)
    })

    cluster.broker.produce.mockImplementationOnce(async () => {
      throw new KafkaJSConnectionClosedError('Closed connection', { host: 'h', port: 1 })
    })

    const failingNew = send('new-topic')
    const waitingUnloaded = send('other-new-topic')
    const waitingLoaded = send('loaded-topic')

    await jest.advanceTimersByTimeAsync(500)
    expect(loadCalls).toContainEqual(['loaded-topic'])
    expect(loadCalls).not.toContainEqual(['other-new-topic'])

    await jest.advanceTimersByTimeAsync(2000)
    expect(waitingLoaded.result).toBe('sent')
    expect(failingNew.result).toMatchObject({
      name: 'KafkaJSNumberOfRetriesExceeded',
      retryCount: 1,
      cause: unreachable,
    })
    expect(waitingUnloaded.result).toMatchObject({
      name: 'KafkaJSNumberOfRetriesExceeded',
      retryCount: 1,
      cause: unreachable,
    })
    expect(cluster.broker.produce).toHaveBeenCalledTimes(2)
  })
})
