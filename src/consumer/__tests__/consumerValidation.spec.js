const createConsumer = require('../index')
const { disposeConsumer } = require('../disposal')
const Runner = require('../runner')
const OffsetOperations = require('../offsetManager/offsetOperations')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { CLUSTER_TOPIC_RECREATED } = require('../../cluster/instrumentationEvents')
const Long = require('../../utils/long')
const { KafkaJSNonRetriableError } = require('../../errors')
const { createLogger, LEVELS } = require('../../loggers')

const TOPIC = 'test-topic'

/** A stub cluster with a real instrumentation emitter, so nothing here needs a broker. */
const createCluster = () => {
  const instrumentationEmitter = new InstrumentationEventEmitter()
  const operations = new OffsetOperations()
  return {
    instrumentationEmitter,
    connect: jest.fn(async () => {}),
    disconnect: jest.fn(async () => {}),
    metadata: async () => ({ topicMetadata: [] }),
    addMultipleTargetTopics: async () => {},
    refreshMetadata: async () => {},
    refreshMetadataIfNecessary: async () => {},
    committedOffsets: () => ({}),
    offsetOperations: () => operations,
    defaultOffset: ({ fromBeginning }) => (fromBeginning ? -2 : -1),
    topicId: () => undefined,
    onTopicRecreated: (handler) =>
      instrumentationEmitter.addListener(CLUSTER_TOPIC_RECREATED, handler),
    onPartitionRouted: () => () => {},
  }
}

/**
 * A consumer over the stub cluster whose logger keeps every entry from errors up.
 * @returns {{ consumer: object, entries: object[] }}
 */
const build = () => {
  const cluster = createCluster()
  const entries = []
  const consumer = createConsumer({
    cluster,
    groupId: 'test-group',
    logger: createLogger({
      level: LEVELS.ERROR,
      logCreator: () => (entry) => entries.push(entry),
    }),
    instrumentationEmitter: cluster.instrumentationEmitter,
    metadataMaxAge: 300000,
    retry: { retries: 0 },
  })
  return { consumer, entries }
}

/** A consumer that has subscribed and run, with the runner stubbed out. */
const buildRunning = async () => {
  jest.spyOn(Runner.prototype, 'start').mockResolvedValue()
  jest.spyOn(Runner.prototype, 'stop').mockResolvedValue()
  const built = build()
  await built.consumer.subscribe({ topic: TOPIC, fromBeginning: true })
  await built.consumer.run({ eachMessage: async () => {} })
  return built
}

describe('Consumer > what a call is refused for before it reaches a broker', () => {
  afterEach(() => {
    jest.restoreAllMocks()
  })

  test('subscribe is refused while the consumer is running', async () => {
    const { consumer } = await buildRunning()

    const error = await consumer.subscribe({ topic: 'other-topic' }).catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Cannot subscribe to topic while consumer is running')
    await disposeConsumer(consumer)
  })

  test('subscribe is refused for topics that is not an array', async () => {
    const { consumer } = build()

    const error = await consumer.subscribe({ topics: TOPIC }).catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Argument "topics" must be an array')
    await disposeConsumer(consumer)
  })

  test.each([
    ['a number', 5],
    ['an object', {}],
  ])('commitOffsets is refused for metadata that is %s', async (_, metadata) => {
    const { consumer } = build()

    const error = await consumer
      .commitOffsets([{ topic: TOPIC, partition: 0, offset: '1', metadata }])
      .catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe(
      `Invalid offset metadata, expected string or null, received ${metadata}`
    )
    await disposeConsumer(consumer)
  })

  describe('seek', () => {
    const NOT_RUNNING = 'Consumer group was not initialized, consumer#run must be called first'

    /**
     * @param {object} consumer
     * @param {unknown} offset
     * @returns {Error|null} what a seek of partition 0 threw, or null when it threw nothing
     */
    const seekError = (consumer, offset) => {
      try {
        consumer.seek({ topic: TOPIC, partition: 0, offset })
      } catch (thrown) {
        return thrown
      }
      return null
    }

    test.each([
      ['zero', 0],
      ['a safe integer number', 12],
      ['the largest safe integer number', Number.MAX_SAFE_INTEGER],
      ['the latest sentinel as a number', -1],
      ['the earliest sentinel as a number', -2],
      ['a bigint', 12n],
      ['the largest int64 as a bigint', 2n ** 63n - 1n],
      ['the earliest sentinel as a bigint', -2n],
      ['a Long', Long.fromValue(12)],
      ['the latest sentinel as a Long', Long.fromValue(-1)],
      ['a decimal string', '12'],
      ['a decimal string with leading zeros', '012'],
      ['the largest int64 as a string', '9223372036854775807'],
      ['the latest sentinel as a string', '-1'],
      ['the earliest sentinel as a string', '-2'],
      ['negative zero as a number', -0],
      ['negative zero as a string', '-0'],
    ])('passes the offset check for %s and stops only at the missing run', async (_, offset) => {
      const { consumer } = build()

      const error = seekError(consumer, offset)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(NOT_RUNNING)
      await disposeConsumer(consumer)
    })

    test.each([
      ['a number above the safe integers', 2 ** 53, '9007199254740992'],
      ['a fraction', 1.5, '1.5'],
      ['NaN', NaN, 'NaN'],
      ['Infinity', Infinity, 'Infinity'],
      ['negative Infinity', -Infinity, '-Infinity'],
      ['the string Infinity', 'Infinity', 'Infinity'],
      ['the string plus Infinity', '+Infinity', '+Infinity'],
      ['the string negative Infinity', '-Infinity', '-Infinity'],
      ['a string in exponent form', '1e3', '1e3'],
      ['a string with a leading space', ' 12', ' 12'],
      ['a string with a trailing newline', '12\n', '12\n'],
      ['a hexadecimal string', '0x10', '0x10'],
      ['a string with a plus sign', '+5', '+5'],
      ['a string with a fraction', '1.0', '1.0'],
      ['a string that is not a number', 'ABC', 'ABC'],
      ['an empty string', '', ''],
      ['the string NaN', 'NaN', 'NaN'],
      ['a bigint above int64', 2n ** 63n, '9223372036854775808'],
      ['a decimal string above int64', '9223372036854775808', '9223372036854775808'],
      ['a plain object', {}, '[object Object]'],
      ['an object whose value is a number', { value: 5 }, '[object Object]'],
      ['an array', [5], '5'],
      ['a boolean', true, 'true'],
      ['null', null, 'null'],
      ['undefined', undefined, 'undefined'],
    ])('is refused for an offset that is %s', async (_, offset, received) => {
      const { consumer } = build()

      const error = seekError(consumer, offset)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(`Invalid offset, expected a long received ${received}`)
      await disposeConsumer(consumer)
    })

    test.each([
      ['a decimal string', '-32'],
      ['a number', -32],
      ['a bigint', -32n],
      ['a Long', Long.fromValue(-32)],
      ['a string that is not a sentinel', '-3'],
      ['a decimal string below int64', '-9223372036854775809'],
    ])('is refused for a negative non-sentinel offset given as %s', async (_, offset) => {
      const { consumer } = build()

      const error = seekError(consumer, offset)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe('Offset must not be a negative number')
      await disposeConsumer(consumer)
    })

    test('checks the topic and the partition before the offset', async () => {
      const { consumer } = build()

      expect(() => consumer.seek({ topic: null, partition: 0, offset: NaN })).toThrow(
        new KafkaJSNonRetriableError('Invalid topic null')
      )
      expect(() => consumer.seek({ topic: TOPIC, partition: '0', offset: NaN })).toThrow(
        new KafkaJSNonRetriableError('Invalid partition, expected a number received 0')
      )
      await disposeConsumer(consumer)
    })
  })

  describe.each(['pause', 'resume'])('%s', (verb) => {
    test.each([
      ['an entry with no topic', [{ partitions: [0] }], 'Invalid topic [object Object]'],
      ['an entry that is not an object', [null], 'Invalid topic null'],
      [
        'partitions that are not an array',
        [{ topic: TOPIC, partitions: 'zero' }],
        `Array of valid partitions required to ${verb} specific partitions instead of zero`,
      ],
      [
        'a partition that is not a number',
        [{ topic: TOPIC, partitions: [0, 'one'] }],
        `Array of valid partitions required to ${verb} specific partitions instead of 0,one`,
      ],
    ])('is refused for %s', async (_, topicPartitions, message) => {
      const { consumer } = build()

      expect(() => consumer[verb](topicPartitions)).toThrow(new KafkaJSNonRetriableError(message))
      await disposeConsumer(consumer)
    })

    test('is refused before the consumer has run', async () => {
      const { consumer } = build()

      expect(() => consumer[verb]([{ topic: TOPIC }])).toThrow(
        new KafkaJSNonRetriableError(
          'Consumer group was not initialized, consumer#run must be called first'
        )
      )
      await disposeConsumer(consumer)
    })
  })

  test('a listener that rejects is logged as an error with its event name and stack, and the others still run', async () => {
    const { consumer, entries } = build()
    const failure = new Error('listener failed')
    const other = jest.fn()
    consumer.on(consumer.events.CONNECT, async () => {
      throw failure
    })
    consumer.on(consumer.events.CONNECT, other)

    await consumer.connect()
    await new Promise((resolve) => setImmediate(resolve))

    expect(other).toHaveBeenCalledTimes(1)
    expect(entries.map(({ level, log }) => ({ level, ...log }))).toEqual([
      expect.objectContaining({
        level: LEVELS.ERROR,
        message: 'Failed to execute listener: listener failed',
        eventName: consumer.events.CONNECT,
        stack: failure.stack,
      }),
    ])
    await disposeConsumer(consumer)
  })

  test('a listener that throws synchronously is logged, runs before the emit returns, and the next listener still runs', async () => {
    const { consumer, entries } = build()
    const failure = new Error('listener threw')
    const order = []
    consumer.on(consumer.events.CONNECT, () => {
      order.push('first')
      throw failure
    })
    consumer.on(consumer.events.CONNECT, () => order.push('second'))

    await consumer.connect()

    expect(order).toEqual(['first', 'second'])
    expect(entries.map(({ level, log }) => ({ level, ...log }))).toEqual([
      expect.objectContaining({
        level: LEVELS.ERROR,
        message: 'Failed to execute listener: listener threw',
        eventName: consumer.events.CONNECT,
        stack: failure.stack,
      }),
    ])
    await disposeConsumer(consumer)
  })

  test.each([
    ['null', null],
    ['undefined', undefined],
  ])(
    'a listener that rejects with %s is logged as an error and leaves no unhandled rejection',
    async (_, thrown) => {
      const { consumer, entries } = build()
      const unhandled = []
      const record = (reason) => unhandled.push(reason)
      process.on('unhandledRejection', record)
      try {
        consumer.on(consumer.events.CONNECT, () => Promise.reject(thrown))

        await consumer.connect()
        await new Promise((resolve) => setImmediate(resolve))
        await new Promise((resolve) => setImmediate(resolve))
      } finally {
        process.off('unhandledRejection', record)
      }

      expect(unhandled).toEqual([])
      expect(entries.map(({ level, log }) => ({ level, ...log }))).toEqual([
        expect.objectContaining({
          level: LEVELS.ERROR,
          message: 'Failed to execute listener: undefined',
          eventName: consumer.events.CONNECT,
        }),
      ])
      await disposeConsumer(consumer)
    }
  )
})
