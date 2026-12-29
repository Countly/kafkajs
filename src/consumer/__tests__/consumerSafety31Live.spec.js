const { Kafka, logLevel } = require('../../../index')
const Broker = require('../../broker')
const Cluster = require('../../cluster')
const { secureRandom, plainTextBrokers, waitForConsumerToJoinGroup } = require('testHelpers')
const { deferred } = require('./fixtures/scriptedConsumer')

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const eventually = async (condition) => {
  const deadline = Date.now() + 10000
  while (!(await condition())) {
    if (Date.now() >= deadline) throw new Error(`Timed out waiting for ${condition}`)
    await sleep(50)
  }
}

describe('consumer safety with live brokers', () => {
  let kafka, admin, producer, consumer, topic, groupId

  beforeEach(async () => {
    topic = `consumer-safety-${secureRandom()}`
    groupId = `group-${secureRandom()}`
    kafka = new Kafka({ clientId: topic, brokers: plainTextBrokers(), logLevel: logLevel.NOTHING })
    admin = kafka.admin()
    producer = kafka.producer()
    await admin.connect()
    await producer.connect()
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic, numPartitions: 1, replicationFactor: 2 }],
    })
  })

  afterEach(async () => {
    jest.restoreAllMocks()
    await consumer?.disconnect({ timeout: 2000 })
    consumer = null
    await producer.disconnect()
    await admin.deleteTopics({ topics: [topic] })
    await admin.disconnect()
  })

  const start = async (handlers, options = {}) => {
    consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 250, ...options })
    await consumer.connect()
    await consumer.subscribe({ topic, fromBeginning: true })
    const joined = waitForConsumerToJoinGroup(consumer)
    await Promise.all([consumer.run(handlers), joined])
  }
  const send = (value) => producer.send({ topic, messages: [{ value }] })

  test.each([
    ['eachMessage', 'stop'],
    ['eachBatch', 'disconnect'],
  ])(
    '%s can await %s and return',
    async (handler, method) => {
      let accepted
      await send('one')
      await start({
        [handler]: async () => {
          accepted = await Promise.race([
            consumer[method]().then(() => true),
            sleep(1500).then(() => false),
          ])
        },
      })
      await eventually(() => accepted !== undefined)
      expect(accepted).toBe(true)
    },
    30000
  )

  test('explicit commits preserve the supplied epoch on the broker', async () => {
    await send('one')
    await start({ autoCommit: false, eachMessage: async () => {} })
    await consumer.commitOffsets([{ topic, partition: '0', offset: '1', leaderEpoch: 5 }])
    const [result] = await admin.fetchOffsetsForGroups({
      groups: [{ groupId, topics: [{ topic, partitions: [0] }] }],
    })
    expect(result.topics[0].partitions[0]).toMatchObject({
      partition: 0,
      offset: '1',
      leaderEpoch: 5,
    })
  }, 30000)

  test('decimal partition strings pause and resume delivery', async () => {
    const seen = []
    await start({
      eachMessage: async ({ message }) => {
        seen.push(message.value.toString())
      },
    })
    consumer.pause([{ topic, partitions: ['0'] }])
    expect(consumer.paused()).toEqual([{ topic, partitions: [0] }])
    await send('paused')
    await sleep(550)
    expect(seen).toEqual([])
    consumer.resume([{ topic, partitions: ['0'] }])
    await eventually(() => seen.length > 0)
    expect(seen).toEqual(['paused'])
  }, 30000)

  test('a leader move does not repeatedly fetch a record while its handler is busy', async () => {
    const gate = deferred()
    const seen = []
    const fetch = jest.spyOn(Cluster.prototype, 'fetchTopicsOffset')
    await send('before')
    try {
      await start({
        eachMessage: async ({ message }) => {
          seen.push(message.value.toString())
          await gate.promise
        },
      })
      await eventually(() => seen.length === 1)
      const cluster = fetch.mock.contexts[0]
      const [initial] = cluster.findTopicPartitionMetadata(topic)
      const next = initial.replicas.find((id) => id !== initial.leader)
      expect(next).toBeDefined()
      await admin.alterPartitionReassignments({
        topics: [{ topic, partitionAssignment: [{ partition: 0, replicas: [next] }] }],
      })
      await eventually(async () => {
        await cluster.refreshMetadata()
        return cluster.findTopicPartitionMetadata(topic)[0].leader === next
      })
      let requests = 0
      consumer.on(consumer.events.REQUEST, ({ payload }) => {
        if (payload.apiName === 'Fetch') requests++
      })
      await send('after')
      await sleep(1000)
      expect(requests).toBeLessThan(15)
    } finally {
      gate.resolve()
    }
    await eventually(() => seen.includes('after'))
  }, 45000)

  test.each(['classic', 'consumer'])(
    '%s spaces out rejoins after repeated ListOffsets refusals',
    async (groupProtocol) => {
      const lookup = Cluster.prototype.fetchTopicsOffset
      const attempts = []
      jest.spyOn(Cluster.prototype, 'fetchTopicsOffset').mockImplementation(async function (
        ...args
      ) {
        const offsets = await lookup.apply(this, args)
        attempts.push(Date.now())
        if (Date.now() - attempts[0] < 900)
          throw Object.assign(new Error('Partition pending'), {
            type: 'UNKNOWN_TOPIC_OR_PARTITION',
          })
        return offsets
      })
      let read = false
      await send('one')
      await start(
        {
          eachMessage: async () => {
            read = true
          },
        },
        { groupProtocol }
      )
      await eventually(() => read)
      expect(attempts.length).toBeGreaterThan(1)
      expect(attempts.length).toBeLessThan(36)
    },
    30000
  )

  test('a real JoinGroup answer delivered just after the rebalance timeout still joins', async () => {
    const join = Broker.prototype.joinGroup
    const answers = jest.spyOn(Broker.prototype, 'joinGroup').mockImplementation(async function (
      ...args
    ) {
      await sleep(1150)
      return join.apply(this, args)
    })
    let read = false
    await send('one')
    await start(
      {
        eachMessage: async () => {
          read = true
        },
      },
      { rebalanceTimeout: 1000, retry: { retries: 0 } }
    )
    await eventually(() => read)
    expect(answers).toHaveBeenCalledTimes(1)
  }, 30000)
})
