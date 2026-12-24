const createProducer = require('../index')
const { Kafka } = require('../../..')
const Cluster = require('../../cluster')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const { KafkaJSConnectionError } = require('../../errors')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'
const NODES = [1, 2, 3].map((id) => ({ id, host: `node${id}`, port: 9092 }))

describe('Producer > disconnect() opens no connection', () => {
  afterEach(() => jest.restoreAllMocks())

  /**
   * Brokers 2 and 3 lead partitions 0 and 1 and cannot be reached. The connections take a while to
   * close, as with another request on its way: a new one is ready before the last has closed.
   */
  test.each([
    ['a broker that is still connecting, idempotent', undefined, [0]],
    ['a broker that is still connecting, not idempotent', false, [0]],
    ['the next broker of the same send, not idempotent', false, [0, 1]],
  ])('for an expired send to %s', async (_name, idempotent, partitions) => {
    const wire = producerScript(createScriptedCluster({ nodes: NODES }), {
      topic: TOPIC,
      partitions: 2,
    })
    const metadata = wire.answerers.get('Metadata')
    wire.answer('Metadata', (...args) => {
      const answer = metadata(...args)
      answer.topics[0].partitions.forEach((partition, index) => {
        partition.leaderId = index + 2
        partition.replicas = partition.isr = [partition.leaderId]
      })
      return answer
    })
    const kafka = new Kafka(wire.kafkaOptions({ brokers: ['node1:9092'], requestTimeout: 200 }))
    const producer = kafka.producer({ idempotent, deliveryTimeout: 200 })
    await producer.connect()
    wire.blackhole(2)
    wire.blackhole(3)
    const messages = partitions.map((partition) => ({ partition, value: 'a' }))
    await expect(producer.send({ topic: TOPIC, messages })).rejects.toMatchObject({
      name: 'KafkaJSDeliveryTimeout',
    })
    const opened = wire.sockets().length

    const { disconnect } = Cluster.prototype
    jest.spyOn(Cluster.prototype, 'disconnect').mockImplementationOnce(async function (...args) {
      await disconnect.apply(this, args)
      await new Promise((resolve) => setTimeout(resolve, 100))
    })
    await producer.disconnect()

    expect(wire.sockets().length - opened).toBe(0)
    wire.assertClean()
  })

  test('for a producer id whose request fails', async () => {
    const cluster = createFakeCluster()
    let fail
    cluster.broker.initProducerId.mockImplementation(
      () => new Promise((_resolve, reject) => (fail = reject))
    )
    let closed
    cluster.disconnect.mockImplementation(() => new Promise((resolve) => (closed = resolve)))
    const retry = { initialRetryTime: 1, maxRetryTime: 1 }
    const producer = createProducer({ cluster, logger: newLogger(), idempotent: true, retry })
    const connected = producer.connect().catch((error) => error.name)
    await new Promise(setImmediate)
    const disconnected = producer.disconnect()
    await new Promise(setImmediate)
    cluster.findConnectedBroker.mockClear()
    fail(new KafkaJSConnectionError('Closed connection'))
    await new Promise((resolve) => setTimeout(resolve, 50))
    closed()
    await disconnected

    expect(cluster.findConnectedBroker).not.toHaveBeenCalled()
    await expect(connected).resolves.toBe('KafkaJSProducerClosedError')
  })
})
