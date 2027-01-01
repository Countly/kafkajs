const createProducer = require('../index')
const createSendMessages = require('../sendMessages')
const createEosManager = require('../eosManager')
const Idempotence = require('../idempotence')
const PartitionOrder = require('../partitionOrder')
const createRetry = require('../../retry')
const { CONNECTION_STATUS } = require('../../network/connectionStatus')
const { KafkaJSConnectionError } = require('../../errors')
const { Types, Codecs } = require('../../protocol/message/compression')
const { exposedGc, reachable } = require('../../../testHelpers/exposedGc')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'

/**
 * Sends one record and returns a weak reference to its value. The value lives only in this call's
 * frame, so the test holds nothing that keeps it alive.
 * @param {ReturnType<typeof createProducer>} producer
 * @param {number} index
 * @returns {Promise<WeakRef<Buffer>>}
 */
const sendRecord = async (producer, index) => {
  const value = Buffer.from(`record-${index}`)
  await producer.send({ topic: TOPIC, messages: [{ value }] })
  return new WeakRef(value)
}

const settle = () => new Promise((resolve) => setImmediate(resolve))

describe('Producer > the idempotent send path does not keep settled batches', () => {
  it('lets the records of acknowledged sends be collected while the producer lives on', async () => {
    const gc = exposedGc()
    const cluster = createFakeCluster()
    const producer = createProducer({ cluster, logger: newLogger() })
    await producer.connect()

    const refs = []
    for (let index = 0; index < 30; index += 1) {
      refs.push(await sendRecord(producer, index))
      // a jest.fn keeps every request it was called with, which would hold the records itself
      cluster.broker.produce.mockClear()
    }
    // the next send is what makes the send path forget the batches settled before it
    await producer.send({ topic: TOPIC, messages: [{ value: 'last' }] })

    expect(await reachable(gc, refs)).toBe(0)
    await producer.disconnect()
  })
})

describe('Producer > finished sends while other sends are always in flight', () => {
  const SENDS = 20
  const { enqueue } = PartitionOrder.prototype
  let gc
  let deliveries

  beforeEach(() => {
    gc = exposedGc()
    deliveries = []
    // Not a jest.fn, which would hold every delivery it was called with
    PartitionOrder.prototype.enqueue = function (delivery) {
      deliveries.push(new WeakRef(delivery))
      return enqueue.call(this, delivery)
    }
  })

  afterEach(() => {
    PartitionOrder.prototype.enqueue = enqueue
  })

  test.each([
    ['written and answered', false, 1],
    ['failed before the write', true, 1],
    ['written and answered, 5 batches of a partition in flight', false, 5],
  ])('are let go: %s', async (_name, fails, depth) => {
    const waiting = []
    const cluster = createFakeCluster({
      partitions: 2,
      produce: async ({ guard, topicData: [{ topic, partitions }] }) => {
        const refusal = fails ? new KafkaJSConnectionError('refused') : guard(100)
        await new Promise((resolve) => waiting.push(resolve))
        if (refusal) throw refusal
        return {
          topics: [
            {
              topicName: topic,
              partitions: partitions.map(({ partition }) => ({
                partition,
                errorCode: 0,
                baseOffset: '0',
              })),
            },
          ],
        }
      },
    })
    const logger = newLogger()
    const retry = { retries: 0 }
    const eosManager = createEosManager({
      logger,
      cluster,
      transactional: false,
      retry,
      maxInFlightPerPartition: depth,
    })
    const { sendPartitioned } = createSendMessages({
      logger,
      cluster,
      eosManager,
      retry,
      retrier: createRetry(retry),
      idempotence: new Idempotence({ enabled: true, explicit: false, logger }),
      getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
    })
    await eosManager.initProducerId()
    const send = (...partitions) => {
      const messages = [{ value: 'a' }]
      const batches = partitions.map((partition) => ({ topic: TOPIC, partition, messages }))
      sendPartitioned({ acks: -1, timeout: 30000, compression: 0, batches }).catch(() => {})
      return settle()
    }

    // Partition 0 gets one batch more, so each request after the first carries batches of two sends
    await send(0, 1)
    await send(0)
    for (let index = 0; index < SENDS; index += 1) await send(0, 1)
    for (let answers = 0; answers < SENDS + 2 - depth; answers += 1) {
      // A partition sends one batch alone until its first acknowledgement
      expect(waiting).toHaveLength(answers === 0 ? 1 : depth)
      waiting.shift()()
      await settle()
    }
    cluster.broker.produce.mockClear()

    // Only the last `depth` requests are still in flight
    expect(waiting).toHaveLength(depth)
    expect(deliveries).toHaveLength(3 + 2 * SENDS)
    const held = 2 * depth + 2
    expect(await reachable(gc, deliveries, held)).toBeLessThanOrEqual(held)
  })

  test('are all let go by each disconnect, sent with 5 batches of a partition in flight', async () => {
    const waiting = []
    const cluster = createFakeCluster({
      produce: async ({ guard, topicData: [{ topic }] }) => {
        const refusal = guard(100)
        if (refusal) throw refusal
        await new Promise((resolve) => waiting.push(resolve))
        return {
          topics: [
            { topicName: topic, partitions: [{ partition: 0, errorCode: 0, baseOffset: '0' }] },
          ],
        }
      },
    })
    const producer = createProducer({
      cluster,
      logger: newLogger(),
      maxInFlightPerPartition: 5,
      batchSize: 1,
    })

    for (let cycle = 1; cycle <= 2; cycle += 1) {
      await producer.connect()
      const sends = Array.from({ length: SENDS }, () =>
        producer.send({ topic: TOPIC, messages: [{ value: 'a' }] })
      )
      let deepest = 0
      for (let turn = 0; turn < 3 * SENDS; turn += 1) {
        await settle()
        deepest = Math.max(deepest, waiting.length)
        waiting.shift()?.()
      }
      await Promise.all(sends)
      await producer.disconnect()
      cluster.broker.produce.mockClear()

      expect(deepest).toBe(5)
      expect(deliveries).toHaveLength(cycle * SENDS)
      expect(await reachable(gc, deliveries)).toBe(0)
    }
  })

  test('are let go when another batch of their request failed while their compressor never settles', async () => {
    const never = new Promise(() => {})
    const codec = Codecs[Types.Snappy]
    let calls = 0
    Codecs[Types.Snappy] = () => ({
      compress: () => {
        calls += 1
        if (calls === 1) throw new Error('codec failed')
        return calls === 2 ? never : Buffer.from('compressed')
      },
    })
    const cluster = createFakeCluster({
      partitions: 2,
      produce: async ({ topicData: [{ topic, partitions }] }) => {
        await Promise.all(
          partitions.map(({ compressionCodec }) => compressionCodec?.().compress(Buffer.from('a')))
        )
        return {
          topics: [
            {
              topicName: topic,
              partitions: partitions.map(({ partition }) => ({
                partition,
                errorCode: 0,
                baseOffset: '0',
              })),
            },
          ],
        }
      },
    })
    try {
      const producer = createProducer({ cluster, logger: newLogger() })
      await producer.connect()
      const messages = [0, 1].map((partition) => ({ partition, value: 'a' }))
      await expect(
        producer.send({ topic: TOPIC, compression: Types.Snappy, messages })
      ).rejects.toThrow('codec failed')
      await producer.send({ topic: TOPIC, messages })
      cluster.broker.produce.mockClear()

      expect(calls).toBe(3)
      expect(await reachable(gc, deliveries)).toBe(0)
      expect(never).toBeInstanceOf(Promise)
    } finally {
      Codecs[Types.Snappy] = codec
    }
  })
})
