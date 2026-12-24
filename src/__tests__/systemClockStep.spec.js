const { Kafka } = require('../../index')
const {
  createScriptedCluster,
  groupScript,
  producerScript,
} = require('../../testHelpers/scriptedCluster')
const { prepareRecordBatches, TOPIC } = require('../consumer/__tests__/fixtures/fetchHarness')
const { waitForCondition } = require('../consumer/__tests__/fixtures/liveScenario')
const { createErrorFromCode } = require('../protocol/error')
const { KafkaJSProtocolError } = require('../errors')

const HOUR = 3600000
const REQUEST_TIMED_OUT = 7
const nodes = [{ id: 0, host: 'node0', port: 9092 }]
const retry = { retries: 2, initialRetryTime: 1, maxRetryTime: 1, factor: 0 }

/**
 * Moves the system clock, as a time service or an operator does. Timers and the monotonic clock
 * go on as before.
 * @param {number} ms how far, negative for back
 * @returns {void}
 */
const moveSystemClock = (ms) => {
  const now = Date.now
  jest.spyOn(Date, 'now').mockImplementation(() => now() + ms)
}

describe('A change of the system clock while a client runs', () => {
  test('a clock set forward during a send does not end the send', async () => {
    const cluster = producerScript(createScriptedCluster({ nodes }))
    const refused = cluster.schedule.hold({ api: 'Produce' })
    const producer = new Kafka(cluster.kafkaOptions({ retry })).producer({ linger: 0 })
    await producer.connect()
    try {
      const sending = producer.send({ topic: TOPIC, messages: [{ value: 'value' }] })
      await refused.arrived()

      moveSystemClock(HOUR)
      refused.fail(new KafkaJSProtocolError(createErrorFromCode(REQUEST_TIMED_OUT)))

      await expect(sending).resolves.toHaveLength(1)
    } finally {
      jest.restoreAllMocks()
      await producer.disconnect()
    }
  })

  test('a clock set back does not stop the heartbeats of a consumer', async () => {
    await prepareRecordBatches()
    const cluster = groupScript(createScriptedCluster({ nodes }))
    const consumer = new Kafka(cluster.kafkaOptions({ retry })).consumer({
      groupId: 'group',
      heartbeatInterval: 20,
      maxWaitTimeInMs: 5,
    })
    const heartbeats = () => cluster.requests().filter(({ api }) => api === 'Heartbeat').length
    const more = (count) =>
      waitForCondition(() => heartbeats() >= count, { attempts: 1000, delay: 5 })
    await consumer.connect()
    try {
      await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
      await consumer.run({ eachMessage: async () => {} })
      expect(await more(1)).toBe(true)

      moveSystemClock(-HOUR)

      expect(await more(heartbeats() + 3)).toBe(true)
    } finally {
      jest.restoreAllMocks()
      await consumer.disconnect({ timeout: 1000 })
    }
  })
})
