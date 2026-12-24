const createSendMessages = require('../sendMessages')
const createEosManager = require('../eosManager')
const Idempotence = require('../idempotence')
const DeliveryCallbacks = require('../deliveryCallbacks')
const Generation = require('../generation')
const createRetry = require('../../retry')
const { RequestBudget } = require('../state/recordSize')
const { CONNECTION_STATUS } = require('../../network/connectionStatus')
const { Types: Compression } = require('../../protocol/message/compression')
const {
  KafkaJSConnectionClosedError,
  KafkaJSDeliveryTimeout,
  KafkaJSProducerClosedError,
} = require('../../errors')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const { newLogger } = require('testHelpers')
const { skipMonotonicTo } = require('../../../testHelpers/monotonicSkip')

const TOPIC = 'topic-a'
const OTHER_TOPIC = 'topic-b'
const RETRY = { retries: 3, initialRetryTime: 10, maxRetryTime: 10, factor: 0 }
const DELIVERY_TIMEOUT = 1000
const NOT_LEADER_OR_FOLLOWER = 6
const FAKE_TIME = { doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] }

/** @returns {{ promise: Promise, resolve: Function, reject: Function }} */
const deferred = () => {
  let resolve, reject
  const promise = new Promise((done, fail) => {
    resolve = done
    reject = fail
  })
  return { promise, resolve, reject }
}

/**
 * Waits, an event-loop turn at a time, until `condition` holds.
 * @param {() => boolean} condition
 * @returns {Promise<void>}
 */
const until = async (condition) => {
  for (let turn = 0; turn < 200 && !condition(); turn += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
  expect(condition()).toBe(true)
}

/**
 * The raw Produce answer the fake broker turns into per-partition results.
 * @param {{ topicData: { topic: string, partitions: { partition: number }[] }[] }} request
 * @param {number} [errorCode=0] every partition's error code
 * @param {object} [extra] more fields of every partition's answer
 * @returns {object}
 */
const answer = ({ topicData }, errorCode = 0, extra = {}) => ({
  topics: topicData.map(({ topic, partitions }) => ({
    topicName: topic,
    partitions: partitions.map(({ partition }) => ({
      partition,
      errorCode,
      baseOffset: errorCode === 0 ? '0' : '-1',
      logAppendTime: '-1',
      logStartOffset: '0',
      ...extra,
    })),
  })),
})

/**
 * Writes a request as a broker does: the write guard first, then a successful answer.
 * @param {object} request
 * @returns {object}
 */
const written = (request) => {
  const refused = request.guard(100)
  if (refused) throw refused
  return answer(request)
}

/**
 * A send path over a fake cluster whose one broker leads every partition and answers with
 * `produce`. Idempotent sends go through the drain loop, plain ones through the per-broker path.
 * @param {object} [options]
 * @param {boolean} [options.idempotent=false]
 * @param {(request: object) => object|Promise<object>} [options.produce]
 * @param {Generation} [options.generation] the producer lifecycle every send runs under
 * @param {DeliveryCallbacks} [options.callbacks]
 * @param {RequestBudget} [options.budget]
 */
const createSender = ({ idempotent = false, produce = written, generation, callbacks, budget }) => {
  const logger = newLogger()
  const cluster = createFakeCluster({ partitions: 2, produce })
  const connection = { status: CONNECTION_STATUS.CONNECTED }
  const eosManager = createEosManager({ logger, cluster, transactional: false, retry: RETRY })
  const sender = createSendMessages({
    logger,
    cluster,
    partitioner: () => 0,
    eosManager,
    retrier: createRetry(RETRY),
    retry: RETRY,
    idempotence: idempotent
      ? new Idempotence({ enabled: true, explicit: false, logger })
      : undefined,
    deliveryTimeout: DELIVERY_TIMEOUT,
    getConnectionStatus: () => connection.status,
    getGeneration: () => generation,
    callbacks,
    ...(budget ? { budget } : {}),
  })
  return { cluster, eosManager, sender, connection }
}

/**
 * One batch of one record.
 * @param {number} partition
 * @param {object} [overrides]
 * @returns {object}
 */
const batch = (partition, overrides = {}) => ({
  topic: TOPIC,
  partition,
  messages: [{ value: `value-${partition}` }],
  ...overrides,
})

/**
 * Sends already partitioned batches.
 * @param {object} sender
 * @param {object[]} batches
 * @param {object} [options] request options over acks -1, no compression
 * @returns {Promise<object[]>}
 */
const send = (sender, batches, options = {}) =>
  sender.sendPartitioned({ acks: -1, timeout: 1000, compression: 0, batches, ...options })

/**
 * The record values of every Produce request `cluster` received, per request.
 * @param {object} cluster
 * @returns {string[][]}
 */
const producedValues = (cluster) =>
  cluster.broker.produce.mock.calls.map(([{ topicData }]) =>
    topicData.flatMap(({ topic, partitions }) =>
      partitions.flatMap(({ messages }) => messages.map(({ value }) => `${topic}:${value}`))
    )
  )

describe('Producer > send path edges', () => {
  afterEach(() => {
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  describe('custom codecs on the idempotent path', () => {
    /**
     * An idempotent sender whose broker encodes the request with `encode` before answering.
     * @param {(request: object, connection: object) => Promise<void>|void} encode
     */
    const encodingSender = async (encode) => {
      const connection = {}
      const harness = createSender({
        idempotent: true,
        callbacks: new DeliveryCallbacks(),
        produce: async (request) => {
          await encode(request.topicData[0].partitions[0].compressionCodec, connection.state)
          return written(request)
        },
      })
      connection.state = harness.connection
      await harness.eosManager.initProducerId()
      return harness
    }

    test('a factory that throws fails its batch with the caller’s own error', async () => {
      const failure = new Error('factory failed')
      const codec = jest.fn(() => {
        throw failure
      })
      const { sender, cluster } = await encodingSender((factory) => {
        factory()
      })

      await expect(send(sender, [batch(0)], { compression: Compression.GZIP, codec })).rejects.toBe(
        failure
      )
      expect(codec).toHaveBeenCalledTimes(1)
      expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
    })

    test('a compressor result that is not a Buffer reaches the encoder as the compressor returned it', async () => {
      const compressed = new Uint8Array([1, 2, 3])
      const codec = () => ({ compress: async () => compressed })
      let seen
      const { sender } = await encodingSender(async (factory) => {
        seen = await factory().compress(Buffer.from('records'))
      })

      await expect(
        send(sender, [batch(0)], { compression: Compression.GZIP, codec })
      ).resolves.toEqual([expect.objectContaining({ topicName: TOPIC, partition: 0 })])
      expect(seen).toBe(compressed)
    })

    test('a factory reached after the producer began disconnecting is refused before the caller’s factory runs', async () => {
      const codec = jest.fn(() => ({ compress: async (buffer) => buffer }))
      const { sender } = await encodingSender((factory, connection) => {
        connection.status = CONNECTION_STATUS.DISCONNECTING
        factory()
      })

      await expect(
        send(sender, [batch(0)], { compression: Compression.GZIP, codec })
      ).rejects.toThrow('The producer is disconnecting')
      expect(codec).not.toHaveBeenCalled()
    })

    test('a compressor reached after the producer began disconnecting is refused before the caller’s compressor runs', async () => {
      const compress = jest.fn(async (buffer) => buffer)
      const codec = () => ({ compress })
      const { sender } = await encodingSender(async (factory, connection) => {
        const encoder = factory()
        connection.status = CONNECTION_STATUS.DISCONNECTING
        await encoder.compress(Buffer.from('records'))
      })

      await expect(
        send(sender, [batch(0)], { compression: Compression.GZIP, codec })
      ).rejects.toThrow('The producer is disconnecting')
      expect(compress).not.toHaveBeenCalled()
    })
  })

  describe('the idempotent drain loop', () => {
    test('a send with acks other than -1 whose transfer is refused resolves empty and retires nothing', async () => {
      const retire = jest.fn()
      const { sender, cluster } = createSender({ idempotent: true })

      await expect(
        send(sender, [batch(0, { retire })], {
          acks: 1,
          transfer: { register: () => false },
        })
      ).resolves.toEqual([])
      expect(retire).not.toHaveBeenCalled()
      expect(cluster.broker.produce).not.toHaveBeenCalled()
    })

    test('a forced close skips a batch its deadline already settled while its request is on the wire', async () => {
      jest.useFakeTimers({ now: 0, ...FAKE_TIME })
      const held = deferred()
      const { sender, cluster, eosManager } = createSender({
        idempotent: true,
        produce: async (request) => {
          const refused = request.guard(100)
          if (refused) throw refused
          await held.promise
          return answer(request)
        },
      })
      await eosManager.initProducerId()

      const first = send(sender, [batch(0)]).catch((error) => error)
      await jest.advanceTimersByTimeAsync(500)
      expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
      const second = send(sender, [batch(0)]).catch((error) => error)
      await jest.advanceTimersByTimeAsync(0)
      jest.advanceTimersByTime(500)
      sender.forceClose()

      expect(await first).toBeInstanceOf(KafkaJSDeliveryTimeout)
      const closed = await second
      expect(closed).toBeInstanceOf(KafkaJSProducerClosedError)
      expect(closed.outcome).toBe('unsent')
      held.resolve()
      await jest.advanceTimersByTimeAsync(0)
      expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
    })

    test('a pass whose metadata refresh outlives the producer lifecycle sends nothing more', async () => {
      jest.useFakeTimers({ now: 0, ...FAKE_TIME })
      const generation = new Generation()
      const refreshed = deferred()
      const { sender, cluster, eosManager } = createSender({
        idempotent: true,
        generation,
        produce: (request) => {
          const refused = request.guard(100)
          if (refused) throw refused
          return answer(request, NOT_LEADER_OR_FOLLOWER)
        },
      })
      cluster.refreshMetadata.mockImplementationOnce(() => refreshed.promise)
      await eosManager.initProducerId()

      const outcome = send(sender, [batch(0)]).catch((error) => error)
      await until(() => cluster.refreshMetadata.mock.calls.length === 1)
      generation.close(new Error('The producer was closed'))
      refreshed.resolve()
      await jest.advanceTimersByTimeAsync(50)

      expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
      sender.forceClose()
      const closed = await outcome
      expect(closed).toBeInstanceOf(KafkaJSProducerClosedError)
      expect(closed.outcome).toBe('unknown')
    })

    test.each([
      [CONNECTION_STATUS.CONNECTED, 1],
      [CONNECTION_STATUS.DISCONNECTING, 0],
      [CONNECTION_STATUS.DISCONNECTED, 0],
    ])(
      'a late answer that asks for fresh metadata while the producer is %s refreshes it %i times',
      async (status, refreshes) => {
        jest.useFakeTimers({ now: 0, ...FAKE_TIME })
        const held = deferred()
        let lateAnswers = 0
        const { sender, cluster, connection, eosManager } = createSender({
          idempotent: true,
          produce: async (request) => {
            const refused = request.guard(100)
            if (refused) throw refused
            await held.promise
            lateAnswers++
            return answer(request, NOT_LEADER_OR_FOLLOWER)
          },
        })
        await eosManager.initProducerId()

        const outcome = send(sender, [batch(0)]).catch((error) => error)
        await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
        expect(await outcome).toBeInstanceOf(KafkaJSDeliveryTimeout)
        connection.status = status
        held.resolve()
        await jest.advanceTimersByTimeAsync(0)

        expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
        expect(lateAnswers).toBe(1)
        expect(cluster.refreshMetadata).toHaveBeenCalledTimes(refreshes)
      }
    )
  })

  describe('the plain path', () => {
    beforeEach(() => jest.useFakeTimers({ now: 0, ...FAKE_TIME }))

    test('a clock tick between a batch’s deadline and the start of its work expires it unsent', async () => {
      skipMonotonicTo(1000)
      const { sender, cluster } = createSender({})
      const late = batch(0)
      Object.defineProperty(late, 'createdAt', {
        get: () => {
          skipMonotonicTo(1001)
          return 1001 - DELIVERY_TIMEOUT
        },
      })

      const error = await send(sender, [late], { acks: 1 }).catch((failure) => failure)

      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.outcome).toBe('unsent')
      expect(cluster.addMultipleTargetTopics).not.toHaveBeenCalled()
    })

    test('batches that settle while their topics are added are neither looked up nor sent', async () => {
      const added = deferred()
      const { sender, cluster } = createSender({})
      cluster.addMultipleTargetTopics.mockImplementationOnce(() => added.promise)

      const outcome = send(sender, [batch(0)], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
      expect(await outcome).toBeInstanceOf(KafkaJSDeliveryTimeout)
      added.resolve()
      await jest.advanceTimersByTimeAsync(0)

      expect(cluster.refreshMetadataIfNecessary).not.toHaveBeenCalled()
      expect(cluster.broker.produce).not.toHaveBeenCalled()
    })

    test('a broker lookup that fails after its batches expired recovers nothing', async () => {
      const lookup = deferred()
      const { sender, cluster } = createSender({})
      cluster.findBroker.mockImplementationOnce(() => lookup.promise)

      const outcome = send(sender, [batch(0)], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
      expect(await outcome).toBeInstanceOf(KafkaJSDeliveryTimeout)
      lookup.reject(new KafkaJSConnectionClosedError('Connection closed', { host: 'h', port: 1 }))
      await jest.advanceTimersByTimeAsync(0)

      expect(cluster.findBroker).toHaveBeenCalledTimes(1)
      expect(cluster.removeBroker).not.toHaveBeenCalled()
      expect(cluster.refreshMetadata).not.toHaveBeenCalled()
    })

    test('a failed broker lookup whose recovery outlives its batches ends without another attempt', async () => {
      const refreshed = deferred()
      const { sender, cluster } = createSender({})
      cluster.findBroker.mockImplementationOnce(async () => {
        throw new KafkaJSConnectionClosedError('Connection closed', { host: 'h', port: 1 })
      })
      cluster.refreshMetadata.mockImplementationOnce(() => refreshed.promise)

      const outcome = send(sender, [batch(0)], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(0)
      expect(cluster.refreshMetadata).toHaveBeenCalledTimes(1)
      await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
      const error = await outcome
      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.outcome).toBe('unsent')
      refreshed.resolve()
      await jest.advanceTimersByTimeAsync(100)

      expect(cluster.removeBroker).toHaveBeenCalledTimes(1)
      expect(cluster.findBroker).toHaveBeenCalledTimes(1)
      expect(cluster.broker.produce).not.toHaveBeenCalled()
    })

    test('a later batch of a partition that becomes its head during a lookup goes out in the next round', async () => {
      skipMonotonicTo(500)
      const lookup = deferred()
      const { sender, cluster } = createSender({})
      cluster.findBroker.mockImplementationOnce(() => lookup.promise)
      const first = batch(0, { createdAt: 0, messages: [{ value: 'first' }] })
      const second = batch(0, { createdAt: 500, messages: [{ value: 'second' }] })

      const outcome = send(sender, [first, second], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(500)
      lookup.resolve(cluster.broker)
      const error = await outcome

      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(cluster.findBroker).toHaveBeenCalledTimes(2)
      expect(producedValues(cluster)).toEqual([[`${TOPIC}:second`]])
    })

    test('a topic whose batches all settle during the metadata refresh is skipped while the others go out', async () => {
      skipMonotonicTo(500)
      const refreshed = deferred()
      const { sender, cluster } = createSender({})
      cluster.refreshMetadataIfNecessary.mockImplementationOnce(() => refreshed.promise)
      const live = batch(0, { createdAt: 500, messages: [{ value: 'live' }] })
      const due = batch(0, { topic: OTHER_TOPIC, createdAt: 0, messages: [{ value: 'due' }] })

      const outcome = send(sender, [live, due], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(500)
      refreshed.resolve()
      const error = await outcome

      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(producedValues(cluster)).toEqual([[`${TOPIC}:live`]])
    })

    test('a request refused as too large after its batches expired divides nothing', async () => {
      const held = deferred()
      const { sender, cluster } = createSender({
        budget: new RequestBudget({ maxRequestSize: 1000 }),
        produce: async (request) => {
          const refused = request.guard(5000)
          await held.promise
          throw refused
        },
      })

      const refused = batch(0, { messages: [{ value: 'first' }, { value: 'second' }] })

      const outcome = send(sender, [refused], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
      const error = await outcome
      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.outcome).toBe('unsent')
      held.resolve()
      await jest.advanceTimersByTimeAsync(100)

      expect(cluster.broker.produce).toHaveBeenCalledTimes(1)
      expect(refused.messages).toHaveLength(2)
    })

    test('late answers to settled batches apply best-effort routing and stop once the producer closes', async () => {
      const generation = new Generation()
      const held = deferred()
      const { sender, cluster } = createSender({
        generation,
        produce: async (request) => {
          const refused = request.guard(100)
          if (refused) throw refused
          await held.promise
          return answer(request, NOT_LEADER_OR_FOLLOWER, {
            currentLeader: { leaderId: 0, leaderEpoch: 1 },
          })
        },
      })
      cluster.publishLeaderHints.mockImplementation(() => {
        throw new Error('The hint names an unknown node')
      })
      cluster.refreshMetadata.mockImplementationOnce(async () => {
        generation.close(new Error('The producer was closed'))
        throw new Error('The refresh failed')
      })

      const outcome = send(sender, [batch(0), batch(1)], { acks: 1 }).catch((error) => error)
      await jest.advanceTimersByTimeAsync(DELIVERY_TIMEOUT)
      const error = await outcome
      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.outcome).toBe('unknown')
      held.resolve()
      await jest.advanceTimersByTimeAsync(0)

      // Both hints of the late answer go out together, judged against the write that carried them.
      expect(cluster.publishLeaderHints).toHaveBeenCalledTimes(1)
      expect(cluster.publishLeaderHints).toHaveBeenCalledWith(
        {
          hints: [
            { topic: TOPIC, partition: 0, leaderId: 0, leaderEpoch: 1 },
            { topic: TOPIC, partition: 1, leaderId: 0, leaderEpoch: 1 },
          ],
          nodeEndpoints: undefined,
        },
        {
          write: { disconnects: 0, recoveries: 0, revision: 0 },
          topicIds: new Map([[TOPIC, null]]),
          fence: generation,
        }
      )
      expect(cluster.refreshMetadata).toHaveBeenCalledTimes(1)
    })
  })
})
