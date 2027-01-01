const { describe, it, before, beforeEach, after, afterEach } = require('node:test')
const assert = require('node:assert')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { createRequire } = require('node:module')

// Required before any instrumentation exists in this process, as an application that sets up
// OpenTelemetry too late does.
const early = require('@countly/kafkajs')

const {
  ROOT_CONTEXT,
  SpanStatusCode,
  context,
  createContextKey,
  diag,
  DiagLogLevel,
  propagation,
} = require('@opentelemetry/api')
const { isWrapped } = require('@opentelemetry/instrumentation')
const {
  ATTR_ERROR_TYPE,
  ATTR_SERVER_ADDRESS,
  ATTR_SERVER_PORT,
} = require('@opentelemetry/semantic-conventions')
const {
  getTestSpans,
  initMeterProvider,
  mochaHooks,
  registerInstrumentationTesting,
} = require('@opentelemetry/contrib-test-utils')
const { KafkaJsInstrumentation } = require('../src')
const {
  ATTR_MESSAGING_SYSTEM,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_OPERATION_NAME,
  METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES,
  METRIC_MESSAGING_CLIENT_OPERATION_DURATION,
  METRIC_MESSAGING_CLIENT_SENT_MESSAGES,
  METRIC_MESSAGING_PROCESS_DURATION,
  MESSAGING_SYSTEM_VALUE_KAFKA,
} = require('../src/semconv')
const { DummyPropagation } = require('./DummyPropagation')
const { assertMetricCollection } = require('./utils')

const instrumentation = registerInstrumentationTesting(new KafkaJsInstrumentation())
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'kafkajs-otel-'))

/**
 * Installs a stand-in client under `node_modules/<name>` of its own directory and requires it,
 * so the hook sees the same path and version a real install gives it.
 * @param {string} name the directory the package is installed under
 * @param {string} version
 * @returns {{ Kafka: Function, send: Function, sendOffsets: Function, listened: string[],
 *   listeners: Function[], calls: { commit: Function, disconnect: Function, send: Function,
 *   sendBatch: Function } }} the stand-in's exports: `send` and `sendOffsets` are the methods of the
 *   transaction its producers resolve, `listened` the events and `listeners` the listeners its
 *   clients' `on` was called with, and `calls` what the transaction's `commit` and the producer's
 *   `disconnect`, `send` and `sendBatch` do, which a test replaces. The producer's `send` and
 *   `sendBatch` resolve with the number of messages or topic entries they were given, and reject
 *   when given none
 */
const install = (name, version) => {
  const project = fs.mkdtempSync(path.join(root, 'project-'))
  const dir = path.join(project, 'node_modules', name)
  fs.mkdirSync(dir, { recursive: true })
  fs.writeFileSync(
    path.join(dir, 'package.json'),
    JSON.stringify({ name: '@countly/kafkajs', version, main: 'index.js' })
  )
  fs.writeFileSync(
    path.join(dir, 'index.js'),
    `const send = async () => []
const sendOffsets = async () => {}
const calls = { commit: async () => {}, disconnect: async () => {}, send: async ({ messages }) => messages.length, sendBatch: async ({ topicMessages }) => topicMessages.length }
const transaction = { send, sendBatch: async () => [], commit: () => calls.commit(), abort: async () => {}, sendOffsets }
const listened = []
const listeners = []
const events = { REQUEST: 'request' }
const on = (event, listener) => { listened.push(event); listeners.push(listener) }
class Kafka {
  producer() { return { send: (record) => calls.send(record), sendBatch: (batch) => calls.sendBatch(batch), transaction: async () => transaction, disconnect: () => calls.disconnect(), events, on } }
  consumer() { return { run: async () => {}, events, on } }
}
module.exports = { Kafka, send, sendOffsets, listened, listeners, calls }`
  )
  return createRequire(path.join(project, 'index.js'))(name)
}

// The root hooks upstream's mocha loads: a test tracer provider with an in-memory exporter, reset
// before each test.
before(() => mochaHooks.beforeAll(() => {}))
beforeEach(() => mochaHooks.beforeEach(() => {}))

after(() => {
  instrumentation.disable()
  fs.rmSync(root, { recursive: true, force: true })
})

/**
 * @returns {import('@opentelemetry/sdk-trace').ReadableSpan[]} the `transaction` spans ended so far
 */
const transactionSpans = () => getTestSpans().filter(({ name }) => name === 'transaction')

/**
 * @returns {{ topic: string, partition: number, message: { headers: object } }} an `eachMessage`
 *   payload
 */
const eachMessagePayload = () => ({ topic: 'topic-name-1', partition: 1, message: { headers: {} } })

/**
 * @returns {{ batch: { topic: string, partition: number, messages: Array<{ headers: object }> } }}
 *   an `eachBatch` payload of two messages
 */
const eachBatchPayload = () => ({
  batch: {
    topic: 'topic-name-1',
    partition: 1234,
    messages: [{ headers: {} }, { headers: {} }],
  },
})

describe('fork-only', () => {
  it('leaves a client required before the instrumentation was enabled unwrapped and working', () => {
    assert.strictEqual(isWrapped(early.Kafka.prototype.producer), false)
    assert.strictEqual(isWrapped(early.Kafka.prototype.consumer), false)

    const producer = new early.Kafka({ clientId: 'early', brokers: ['localhost:1'] }).producer()
    assert.strictEqual(typeof producer.send, 'function')
  })

  it('hooks the client under both of its names, without file hooks', () => {
    assert.deepStrictEqual(
      instrumentation
        .getModuleDefinitions()
        .map(({ name, supportedVersions, files }) => ({ name, supportedVersions, files })),
      [
        { name: '@countly/kafkajs', supportedVersions: ['>=3.0.0-0 <4'], files: [] },
        { name: 'kafkajs', supportedVersions: ['>=3.0.0-0 <4'], files: [] },
      ]
    )
  })

  for (const [name, version, wrapped] of [
    ['@countly/kafkajs', '3.0.0-alpha.7', true],
    ['@countly/kafkajs', '3.0.0', true],
    ['@countly/kafkajs', '3.4.1', true],
    ['@countly/kafkajs', '2.2.4', false],
    ['@countly/kafkajs', '4.0.0-alpha.1', false],
    ['@countly/kafkajs', '4.0.0', false],
    ['kafkajs', '3.0.0-alpha.7', true],
    ['kafkajs', '2.2.4', false],
    ['kafkajs', '1.16.0', false],
  ]) {
    it(`${wrapped ? 'wraps' : 'leaves alone'} ${name} ${version}`, () => {
      const { Kafka } = install(name, version)

      assert.strictEqual(isWrapped(Kafka.prototype.producer), wrapped)
      assert.strictEqual(isWrapped(Kafka.prototype.consumer), wrapped)
    })
  }

  it('listens to the REQUEST event of every client it creates, once each', () => {
    const { Kafka, listened } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const kafka = new Kafka()

    kafka.producer()
    kafka.consumer()

    assert.deepStrictEqual(listened, ['request', 'request'])
  })

  it('unwraps the factories on disable() and wraps them again on enable()', () => {
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')

    instrumentation.disable()
    assert.strictEqual(isWrapped(Kafka.prototype.producer), false)
    assert.strictEqual(isWrapped(Kafka.prototype.consumer), false)

    instrumentation.enable()
    assert.ok(isWrapped(Kafka.prototype.producer))
    assert.ok(isWrapped(Kafka.prototype.consumer))
  })

  /**
   * Builds a producer and a running consumer under the enabled instrumentation, with hooks and a
   * propagator that record what they are given.
   * @returns {Promise<object>} the clients, the consumer config and what was hooked, metered and
   *   listened to
   */
  const instrumentedClients = async () => {
    const hooked = []
    instrumentation.setConfig({
      producerHook: (_span, { topic }) => hooked.push(`send ${topic}`),
      consumerHook: (_span, { topic }) => hooked.push(`process ${topic}`),
    })
    propagation.setGlobalPropagator(new DummyPropagation())
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka, listened, listeners } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const kafka = new Kafka()
    const producer = kafka.producer()
    const config = { eachMessage: async () => {}, eachBatch: async () => {} }
    await kafka.consumer().run(config)
    const exercise = async (topic) => {
      const message = { value: 'a' }
      await producer.send({ topic, messages: [message] })
      await producer.sendBatch({ topicMessages: [{ topic, messages: [{ value: 'b' }] }] })
      await config.eachMessage({ topic, partition: 0, message: { headers: {} } })
      await config.eachBatch({ batch: { topic, partition: 0, messages: [{ headers: {} }] } })
      listeners[0]({ payload: { broker: 'localhost:9092', duration: 250, apiName: 'Produce' } })
      return message
    }
    const points = async () =>
      (await metricReader.collect()).resourceMetrics.scopeMetrics.flatMap(({ metrics }) =>
        metrics.flatMap(({ dataPoints }) => dataPoints)
      ).length
    return { kafka, producer, hooked, listened, exercise, points }
  }
  const spanNames = () => getTestSpans().map(({ name }) => name)

  it('stops instrumenting the clients it built once disabled, and leaves clients built afterwards alone', async () => {
    const { kafka, hooked, listened, exercise, points } = await instrumentedClients()

    instrumentation.disable()
    try {
      const message = await exercise('t')
      const later = kafka.producer()
      await later.send({ topic: 't', messages: [{ value: 'c' }] })

      assert.deepStrictEqual(spanNames(), [])
      assert.deepStrictEqual(hooked, [])
      assert.strictEqual(message.headers, undefined)
      assert.strictEqual(await points(), 0)
      assert.strictEqual(isWrapped(later.send), false)
      assert.deepStrictEqual(listened, ['request', 'request'])
    } finally {
      instrumentation.enable()
      propagation.disable()
    }
  })

  it('resumes the clients it built when enabled again, without a second wrapper or listener', async () => {
    const { producer, hooked, listened, exercise, points } = await instrumentedClients()

    instrumentation.disable()
    instrumentation.enable()
    try {
      const message = await exercise('t')

      assert.deepStrictEqual(spanNames().sort(), [
        'poll t',
        'process t',
        'process t',
        'send t',
        'send t',
      ])
      assert.deepStrictEqual(hooked, ['send t', 'send t', 'process t', 'process t'])
      assert.ok(message.headers[DummyPropagation.TRACE_CONTEXT_KEY])
      assert.ok((await points()) > 0)
      assert.ok(isWrapped(producer.send))
      assert.strictEqual(isWrapped(producer.send.__original), false)
      assert.deepStrictEqual(listened, ['request', 'request'])
    } finally {
      propagation.disable()
    }
  })

  for (const end of ['commit', 'abort']) {
    it(`ends a transaction span opened before disable() once at ${end}(), and adds no span to its sends`, async () => {
      const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
      const { tracer } = instrumentation
      const startSpan = tracer.startSpan
      let ends = 0
      tracer.startSpan = (...args) => {
        const span = startSpan.apply(tracer, args)
        const spanEnd = span.end
        span.end = (...endArgs) => {
          ends++
          return spanEnd.apply(span, endArgs)
        }
        return span
      }
      const transaction = await new Kafka()
        .producer()
        .transaction()
        .finally(() => {
          tracer.startSpan = startSpan
        })

      instrumentation.disable()
      try {
        await transaction.send({ topic: 't', messages: [{ value: 'a' }] })
        await transaction.sendBatch({ topicMessages: [{ topic: 't', messages: [{ value: 'b' }] }] })
        assert.deepStrictEqual(spanNames(), [])

        await transaction[end]()
        await transaction[end]()
        await transaction.abort()

        assert.deepStrictEqual(spanNames(), ['transaction'])
        assert.strictEqual(ends, 1)
      } finally {
        instrumentation.enable()
      }
    })
  }

  it('instruments the handlers of a consumer run while disabled once enabled', async () => {
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const consumer = new Kafka().consumer()
    const config = { eachMessage: async () => {}, eachBatch: async () => {} }
    const batch = { topic: 't', partition: 0, messages: [{ headers: {} }] }

    instrumentation.disable()
    try {
      await consumer.run(config)
      await config.eachMessage({ topic: 't', partition: 0, message: { headers: {} } })
      await config.eachBatch({ batch })
      assert.deepStrictEqual(spanNames(), [])
    } finally {
      instrumentation.enable()
    }
    await config.eachMessage({ topic: 't', partition: 0, message: { headers: {} } })
    await config.eachBatch({ batch })

    assert.deepStrictEqual(spanNames().sort(), ['poll t', 'process t', 'process t'])
  })

  it('starts no transaction span while disabled', async () => {
    const { Kafka, send } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const producer = new Kafka().producer()

    instrumentation.disable()
    try {
      const transaction = await producer.transaction()
      await transaction.commit()

      assert.strictEqual(transaction.send, send)
      assert.deepStrictEqual(spanNames(), [])
    } finally {
      instrumentation.enable()
    }
  })

  it('adds no headers to a sent message when the propagator injects nothing', async () => {
    propagation.disable()
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const message = { value: 'a' }

    await new Kafka().producer().send({ topic: 't', messages: [message] })

    assert.strictEqual(message.headers, undefined)
    assert.deepStrictEqual(
      getTestSpans().map(({ name }) => name),
      ['send t']
    )
  })

  it('passes transaction.sendOffsets through unwrapped', async () => {
    const { Kafka, send, sendOffsets } = install('@countly/kafkajs', '3.0.0-alpha.7')

    const transaction = await new Kafka().producer().transaction()

    assert.notStrictEqual(transaction.send, send)
    assert.strictEqual(transaction.sendOffsets, sendOffsets)
    await transaction.commit()
  })
})

describe('fork-only: the transaction span of a commit that can be pending or joined', () => {
  const unknownOutcome = () =>
    Object.assign(new Error('the commit did not complete'), { retriable: true })

  it('returns a distinct promise to each of two joined commit() calls and ends one span with the outcome', async () => {
    const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
    let complete
    const joined = new Promise((resolve) => {
      complete = resolve
    })
    calls.commit = () => joined
    const transaction = await new Kafka().producer().transaction()

    const first = transaction.commit()
    const second = transaction.commit()
    complete()
    await Promise.all([first, second])

    assert.notStrictEqual(first, second)
    assert.deepStrictEqual(
      transactionSpans().map(({ status }) => status.code),
      [SpanStatusCode.OK]
    )
  })

  it('ends the span with the error of a commit whose outcome is unknown, and a later commit() that succeeds is not recorded on it', async () => {
    const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
    let attempts = 0
    calls.commit = async () => {
      if (++attempts === 1) {
        throw unknownOutcome()
      }
    }
    const transaction = await new Kafka().producer().transaction()

    await assert.rejects(transaction.commit(), { retriable: true })
    assert.deepStrictEqual(
      transactionSpans().map(({ status, attributes }) => [status.code, status.message, attributes]),
      [[SpanStatusCode.ERROR, 'the commit did not complete', { 'error.type': 'Error' }]]
    )

    await transaction.commit()

    assert.strictEqual(attempts, 2)
    assert.deepStrictEqual(
      transactionSpans().map(({ status }) => status.code),
      [SpanStatusCode.ERROR]
    )
  })

  it('adds no second transaction span when producer.disconnect() follows a commit whose outcome is unknown', async () => {
    const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
    let disconnected = false
    calls.commit = async () => {
      throw unknownOutcome()
    }
    calls.disconnect = async () => {
      disconnected = true
    }
    const producer = new Kafka().producer()
    const transaction = await producer.transaction()

    await assert.rejects(transaction.commit(), { retriable: true })
    assert.strictEqual(transactionSpans().length, 1)
    await producer.disconnect()

    assert.ok(disconnected)
    assert.deepStrictEqual(
      transactionSpans().map(({ status }) => status.code),
      [SpanStatusCode.ERROR]
    )
  })
})

describe('fork-only: the duration histograms', () => {
  // The boundaries of `@opentelemetry/instrumentation-kafkajs` 0.32.0, in seconds.
  const upstreamBoundaries = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10,
  ]

  it('export every bucket boundary of the upstream package, on both duration metrics', async () => {
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka, listeners } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const kafka = new Kafka()
    const config = { eachMessage: async () => {} }
    kafka.producer()
    await kafka.consumer().run(config)

    listeners[0]({ payload: { broker: 'localhost:9092', duration: 250, apiName: 'Produce' } })
    await config.eachMessage(eachMessagePayload())

    const { resourceMetrics } = await metricReader.collect()
    const boundaries = Object.fromEntries(
      resourceMetrics.scopeMetrics[0].metrics
        .filter(({ descriptor }) => descriptor.name.endsWith('.duration'))
        .map(({ descriptor, dataPoints }) => [
          descriptor.name,
          dataPoints[0].value.buckets.boundaries,
        ])
    )
    assert.deepStrictEqual(boundaries, {
      [METRIC_MESSAGING_CLIENT_OPERATION_DURATION]: upstreamBoundaries,
      [METRIC_MESSAGING_PROCESS_DURATION]: upstreamBoundaries,
    })
  })
})

describe('fork-only: a handler that returns a plain value, not a promise', () => {
  const processAttributes = (partition) => ({
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_DESTINATION_NAME]: 'topic-name-1',
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: partition,
    [ATTR_MESSAGING_OPERATION_NAME]: 'process',
  })

  it('resolves eachMessage with the value, ends the process span and records the metrics', async () => {
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const config = { eachMessage: () => 7 }
    await new Kafka().consumer().run(config)

    const returned = await config.eachMessage(eachMessagePayload())

    assert.strictEqual(returned, 7)
    assert.deepStrictEqual(
      getTestSpans().map(({ name }) => name),
      ['process topic-name-1']
    )
    assertMetricCollection(await metricReader.collect(), {
      [METRIC_MESSAGING_PROCESS_DURATION]: [{ count: 1, attributes: processAttributes('1') }],
      [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
        { value: 1, attributes: processAttributes('1') },
      ],
    })
  })

  it('resolves eachBatch with the value, ends the poll and process spans and records the metrics', async () => {
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const config = { eachBatch: () => 8 }
    await new Kafka().consumer().run(config)

    const returned = await config.eachBatch(eachBatchPayload())

    assert.strictEqual(returned, 8)
    assert.deepStrictEqual(
      getTestSpans().map(({ name }) => name),
      ['poll topic-name-1', 'process topic-name-1', 'process topic-name-1']
    )
    assertMetricCollection(await metricReader.collect(), {
      [METRIC_MESSAGING_PROCESS_DURATION]: [{ count: 1, attributes: processAttributes('1234') }],
      [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
        { value: 2, attributes: processAttributes('1234') },
      ],
    })
  })
})

describe('fork-only: a handler that fails', () => {
  const failureAttributes = (partition, errorType) => ({
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_DESTINATION_NAME]: 'topic-name-1',
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: partition,
    [ATTR_MESSAGING_OPERATION_NAME]: 'process',
    [ATTR_ERROR_TYPE]: errorType,
  })

  /**
   * @param {Promise<unknown>} pending
   * @returns {Promise<unknown>} the reason `pending` rejects with; fails the test when it resolves
   */
  const rejection = (pending) =>
    pending.then(
      () => assert.fail('the call resolved'),
      (reason) => reason
    )

  /**
   * Asserts that exactly the named spans ended, each in ERROR status with the same message and
   * error type.
   * @param {string[]} names
   * @param {string | undefined} message
   * @param {string} errorType
   */
  const assertSpansFailed = (names, message, errorType) => {
    const spans = getTestSpans()
    assert.deepStrictEqual(
      spans.map(({ name }) => name),
      names
    )
    for (const span of spans) {
      assert.strictEqual(span.status.code, SpanStatusCode.ERROR)
      assert.strictEqual(span.status.message, message)
      assert.strictEqual(span.attributes[ATTR_ERROR_TYPE], errorType)
    }
  }

  it('ends the process span and records the failure when eachMessage throws synchronously', async () => {
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const error = new Error('thrown synchronously')
    let called = false
    const config = {
      eachMessage: () => {
        called = true
        throw error
      },
    }
    await new Kafka().consumer().run(config)

    const pending = config.eachMessage(eachMessagePayload())

    assert.ok(called, 'the handler was not called synchronously')
    assert.strictEqual(await rejection(pending), error)
    assertSpansFailed(['process topic-name-1'], 'thrown synchronously', 'Error')
    assertMetricCollection(await metricReader.collect(), {
      [METRIC_MESSAGING_PROCESS_DURATION]: [
        { count: 1, attributes: failureAttributes('1', 'Error') },
      ],
      [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
        { value: 1, attributes: failureAttributes('1', 'Error') },
      ],
    })
  })

  it('ends the poll and process spans and records the failure when eachBatch throws synchronously', async () => {
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const error = new Error('thrown synchronously')
    let called = false
    const config = {
      eachBatch: () => {
        called = true
        throw error
      },
    }
    await new Kafka().consumer().run(config)

    const pending = config.eachBatch(eachBatchPayload())

    assert.ok(called, 'the handler was not called synchronously')
    assert.strictEqual(await rejection(pending), error)
    assertSpansFailed(
      ['poll topic-name-1', 'process topic-name-1', 'process topic-name-1'],
      'thrown synchronously',
      'Error'
    )
    assertMetricCollection(await metricReader.collect(), {
      [METRIC_MESSAGING_PROCESS_DURATION]: [
        { count: 1, attributes: failureAttributes('1234', 'Error') },
      ],
      [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
        { value: 2, attributes: failureAttributes('1234', 'Error') },
      ],
    })
  })

  for (const [title, reason, message, errorType] of [
    ['null', null, undefined, '_OTHER'],
    [
      'an object with a message and no prototype',
      Object.assign(Object.create(null), { message: 'no prototype' }),
      'no prototype',
      '_OTHER',
    ],
  ]) {
    it(`passes on ${title} that eachMessage rejects with, and records the failure`, async () => {
      const metricReader = initMeterProvider(instrumentation)
      const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
      const config = { eachMessage: () => Promise.reject(reason) }
      await new Kafka().consumer().run(config)

      assert.strictEqual(await rejection(config.eachMessage(eachMessagePayload())), reason)
      assertSpansFailed(['process topic-name-1'], message, errorType)
      assertMetricCollection(await metricReader.collect(), {
        [METRIC_MESSAGING_PROCESS_DURATION]: [
          { count: 1, attributes: failureAttributes('1', errorType) },
        ],
        [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
          { value: 1, attributes: failureAttributes('1', errorType) },
        ],
      })
    })
  }
})

describe('fork-only: tracesEnabled', () => {
  const sentAttributes = {
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_DESTINATION_NAME]: 'topic-name-1',
    [ATTR_MESSAGING_OPERATION_NAME]: 'send',
  }
  const processAttributes = (partition) => ({
    ...sentAttributes,
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: partition,
    [ATTR_MESSAGING_OPERATION_NAME]: 'process',
  })
  const expectedMetrics = {
    [METRIC_MESSAGING_CLIENT_OPERATION_DURATION]: [
      {
        count: 1,
        attributes: {
          [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
          [ATTR_MESSAGING_OPERATION_NAME]: 'Produce',
          [ATTR_SERVER_ADDRESS]: 'localhost',
          [ATTR_SERVER_PORT]: 9092,
        },
      },
    ],
    [METRIC_MESSAGING_CLIENT_SENT_MESSAGES]: [{ value: 5, attributes: sentAttributes }],
    [METRIC_MESSAGING_PROCESS_DURATION]: [
      { count: 1, attributes: processAttributes('1') },
      { count: 1, attributes: processAttributes('1234') },
    ],
    [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
      { value: 1, attributes: processAttributes('1') },
      { value: 2, attributes: processAttributes('1234') },
    ],
  }
  const allSpans = [
    ...Array(5).fill('send topic-name-1'),
    'transaction',
    'poll topic-name-1',
    ...Array(3).fill('process topic-name-1'),
  ].sort()
  const spanNames = () => getTestSpans().map(({ name }) => name)

  /** Counts the calls that read or write message headers. */
  class CountingPropagation extends DummyPropagation {
    calls = 0

    extract(...args) {
      this.calls += 1
      return super.extract(...args)
    }

    inject(...args) {
      this.calls += 1
      return super.inject(...args)
    }
  }

  let propagator
  beforeEach(() => {
    propagator = new CountingPropagation()
    propagation.disable()
    propagation.setGlobalPropagator(propagator)
  })
  afterEach(() => {
    instrumentation.setConfig({})
    propagation.disable()
  })

  /**
   * Sends five messages, two of them in a transaction, consumes one message and a batch of two, and
   * completes one client request.
   * @param {object} config the instrumentation's, to which hooks that count their calls are added
   * @returns {Promise<{ metricReader: object, sent: object[], hooked: () => number }>} `sent` holds
   *   the five message objects
   */
  const exercise = async (config) => {
    let hooks = 0
    const hook = () => {
      hooks += 1
    }
    instrumentation.setConfig({ ...config, producerHook: hook, consumerHook: hook })
    const metricReader = initMeterProvider(instrumentation)
    const { Kafka, listeners } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const kafka = new Kafka()
    const producer = kafka.producer()
    const handlers = { eachMessage: async () => 'message', eachBatch: async () => 'batch' }
    await kafka.consumer().run(handlers)

    const topic = 'topic-name-1'
    const sent = Array.from({ length: 5 }, () => ({ value: 'v' }))
    assert.strictEqual(await producer.send({ topic, messages: sent.slice(0, 2) }), 2)
    await producer.sendBatch({ topicMessages: [{ topic, messages: [sent[2]] }] })
    const transaction = await producer.transaction()
    await transaction.send({ topic, messages: [sent[3]] })
    await transaction.sendBatch({ topicMessages: [{ topic, messages: [sent[4]] }] })
    await transaction.commit()
    assert.strictEqual(await handlers.eachMessage(eachMessagePayload()), 'message')
    assert.strictEqual(await handlers.eachBatch(eachBatchPayload()), 'batch')
    listeners[0]({ payload: { broker: 'localhost:9092', duration: 250, apiName: 'Produce' } })
    return { metricReader, sent, hooked: () => hooks }
  }

  it('false records every metric without a span, a hook or a header', async () => {
    const { metricReader, sent, hooked } = await exercise({ tracesEnabled: false })

    assert.deepStrictEqual(spanNames(), [])
    assert.strictEqual(hooked(), 0)
    assert.strictEqual(propagator.calls, 0)
    assert.deepStrictEqual(sent, Array(5).fill({ value: 'v' }))
    assertMetricCollection(await metricReader.collect(), expectedMetrics)
  })

  for (const [title, config] of [
    ['unset', {}],
    ['undefined', { tracesEnabled: undefined }],
    ['true', { tracesEnabled: true }],
  ]) {
    it(`${title} keeps every span, hook and header, and records the same metrics`, async () => {
      const { metricReader, sent, hooked } = await exercise(config)

      assert.deepStrictEqual(spanNames().sort(), allSpans)
      assert.strictEqual(hooked(), 8)
      assert.strictEqual(propagator.calls, 8)
      for (const { headers } of sent) assert.ok(headers[DummyPropagation.TRACE_CONTEXT_KEY])
      assertMetricCollection(await metricReader.collect(), expectedMetrics)
    })
  }

  it("false runs the handlers in their caller's context", async () => {
    instrumentation.setConfig({ tracesEnabled: false })
    const key = createContextKey('caller')
    const seen = []
    const handler = async () => seen.push(context.active().getValue(key))
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const handlers = { eachMessage: handler, eachBatch: handler }
    await new Kafka().consumer().run(handlers)

    await context.with(ROOT_CONTEXT.setValue(key, 'here'), async () => {
      await handlers.eachMessage(eachMessagePayload())
      await handlers.eachBatch(eachBatchPayload())
    })

    assert.deepStrictEqual(seen, ['here', 'here'])
  })

  for (const tracesEnabled of [true, false]) {
    it(`${tracesEnabled} measures a batch's handler, not the work done before it`, async (t) => {
      let now = 1000
      t.mock.method(Date, 'now', () => now)
      const consumerHook = () => {
        now += 1000
      }
      instrumentation.setConfig({ tracesEnabled, consumerHook })
      const metricReader = initMeterProvider(instrumentation)
      const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
      const handlers = {
        eachBatch: async () => {
          now += 250
        },
      }
      await new Kafka().consumer().run(handlers)

      await handlers.eachBatch(eachBatchPayload())

      const { resourceMetrics } = await metricReader.collect()
      const { dataPoints } = resourceMetrics.scopeMetrics[0].metrics.find(
        ({ descriptor }) => descriptor.name === METRIC_MESSAGING_PROCESS_DURATION
      )
      assert.deepStrictEqual(
        dataPoints.map(({ value }) => value.sum),
        [0.25]
      )
    })
  }

  it('false passes on the reason an operation fails with, and records it once', async () => {
    instrumentation.setConfig({ tracesEnabled: false })
    const metricReader = initMeterProvider(instrumentation)
    const error = new TypeError('failed')
    const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
    calls.send = calls.sendBatch = () => Promise.reject(error)
    const handlers = {
      eachMessage: () => Promise.reject(error),
      eachBatch: () => {
        throw error
      },
    }
    const kafka = new Kafka()
    const producer = kafka.producer()
    await kafka.consumer().run(handlers)

    const topic = 'topic-name-1'
    const messages = [{ value: 'v' }]
    for (const call of [
      () => producer.send({ topic, messages }),
      () => producer.sendBatch({ topicMessages: [{ topic, messages }] }),
      () => handlers.eachMessage(eachMessagePayload()),
      () => handlers.eachBatch(eachBatchPayload()),
    ]) {
      await assert.rejects(call(), (reason) => reason === error)
    }

    const failed = (attributes) => ({ ...attributes, [ATTR_ERROR_TYPE]: 'TypeError' })
    assert.deepStrictEqual(spanNames(), [])
    assertMetricCollection(await metricReader.collect(), {
      [METRIC_MESSAGING_CLIENT_SENT_MESSAGES]: [{ value: 2, attributes: failed(sentAttributes) }],
      [METRIC_MESSAGING_PROCESS_DURATION]: [
        { count: 1, attributes: failed(processAttributes('1')) },
        { count: 1, attributes: failed(processAttributes('1234')) },
      ],
      [METRIC_MESSAGING_CLIENT_CONSUMED_MESSAGES]: [
        { value: 1, attributes: failed(processAttributes('1')) },
        { value: 2, attributes: failed(processAttributes('1234')) },
      ],
    })
  })

  it('takes effect on a running consumer when setConfig() changes it', async () => {
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const handlers = { eachMessage: async () => {} }
    await new Kafka().consumer().run(handlers)

    instrumentation.setConfig({ tracesEnabled: false })
    await handlers.eachMessage(eachMessagePayload())
    assert.deepStrictEqual(spanNames(), [])

    instrumentation.setConfig({ tracesEnabled: true })
    await handlers.eachMessage(eachMessagePayload())
    assert.deepStrictEqual(spanNames(), ['process topic-name-1'])
  })
})

/**
 * @param {() => Promise<unknown>} call
 * @returns {Promise<{ value?: unknown, error?: string }>} how the call settled; fails the test when
 *   the call throws synchronously
 */
const settled = (call) => {
  let pending
  assert.doesNotThrow(() => {
    pending = call()
  }, 'the call threw synchronously')
  return Promise.resolve(pending).then(
    (value) => ({ value }),
    (error) => ({ error: `${error.name}: ${error.message}` })
  )
}

/**
 * @returns {{ control: object, instrumented: object }} two producers of the same stand-in client,
 *   one a version the instrumentation leaves alone
 */
const producerPair = () => {
  const control = install('@countly/kafkajs', '2.2.4')
  const instrumented = install('@countly/kafkajs', '3.0.0-alpha.7')
  assert.strictEqual(isWrapped(control.Kafka.prototype.producer), false)
  return {
    control: new control.Kafka().producer(),
    instrumented: new instrumented.Kafka().producer(),
  }
}

describe('fork-only: a produce the instrumentation cannot decorate', () => {
  before(() => {
    propagation.disable()
    propagation.setGlobalPropagator(new DummyPropagation())
  })
  after(() => propagation.disable())

  const traceKey = DummyPropagation.TRACE_CONTEXT_KEY
  const sentSpans = (count) => Array(count).fill('send t')

  /**
   * Sends the same records through the producer the instrumentation leaves alone and through the
   * instrumented one, and asserts that the two settle alike and that every span ended.
   * @param {'send' | 'sendBatch'} method
   * @param {() => Array<unknown>} makeArgs the arguments of one call
   * @param {number} spans how many spans must have ended
   * @returns {Promise<Array<unknown>>} the arguments the instrumented call received
   */
  const assertSameOutcome = async (method, makeArgs, spans) => {
    const { control, instrumented } = producerPair()
    const expected = await settled(() => control[method](...makeArgs()))
    const args = makeArgs()

    assert.deepStrictEqual(await settled(() => instrumented[method](...args)), expected)
    assert.deepStrictEqual(
      getTestSpans().map(({ name }) => name),
      sentSpans(spans)
    )
    return args
  }

  const send = (messages) => () => [{ topic: 't', messages }]
  const sendBatch = (messages) => () => [{ topicMessages: [{ topic: 't', messages }] }]

  for (const [title, bad] of [
    ['a frozen message', () => Object.freeze({ value: 'a' })],
    ['a sealed message', () => Object.seal({ value: 'a' })],
    ['frozen headers', () => ({ value: 'a', headers: Object.freeze({ k: 'v' }) })],
    ['sealed headers', () => ({ value: 'a', headers: Object.seal({ k: 'v' }) })],
  ]) {
    for (const [method, wrap] of [
      ['send', send],
      ['sendBatch', sendBatch],
    ]) {
      it(`${method} produces ${title} as it is, and still decorates and spans the other messages`, async () => {
        const snapshot = JSON.stringify(bad())

        const [record] = await assertSameOutcome(method, wrap([bad(), { value: 'b' }]), 2)

        const [kept, decorated] = record.messages ?? record.topicMessages[0].messages
        assert.strictEqual(JSON.stringify(kept), snapshot)
        assert.ok(decorated.headers[traceKey])
      })
    }
  }

  for (const [title, messages, spans] of [
    [
      'a message whose headers cannot be assigned',
      () => [{ value: 'a' }, Object.defineProperty({ value: 'b' }, 'headers', { value: null })],
      2,
    ],
    ['a message that is null', () => [{ value: 'a' }, null], 1],
  ]) {
    for (const [method, wrap] of [
      ['send', send],
      ['sendBatch', sendBatch],
    ]) {
      it(`${method} still produces, and ends the spans it started, with ${title}`, async () => {
        await assertSameOutcome(method, wrap(messages()), spans)
      })
    }
  }

  for (const [title, makeArgs] of [
    ['no argument', () => []],
    ['no messages array', () => [{ topic: 't' }]],
    ['messages that are not an array', () => [{ topic: 't', messages: 'abc' }]],
  ]) {
    it(`send passes ${title} to the client, which settles as it would uninstrumented`, async () => {
      await assertSameOutcome('send', makeArgs, 0)
    })
  }

  for (const [title, makeArgs] of [
    ['no argument', () => []],
    ['no topic messages', () => [{}]],
    ['topic messages that are not an array', () => [{ topicMessages: 'abc' }]],
  ]) {
    it(`sendBatch passes ${title} to the client, which settles as it would uninstrumented`, async () => {
      await assertSameOutcome('sendBatch', makeArgs, 0)
    })
  }

  for (const method of ['send', 'sendBatch']) {
    it(`returns the very promise the client returned from a ${method} it has nothing to trace in`, () => {
      const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
      const pending = Promise.resolve('sent')
      calls[method] = () => pending

      assert.strictEqual(new Kafka().producer()[method]({}), pending)
    })
  }

  it('rejects a send called with no argument, as the uninstrumented client does', async () => {
    const { instrumented } = producerPair()

    const { error } = await settled(() => instrumented.send())

    assert.match(error, /^TypeError: /)
  })
})

describe('fork-only: telemetry that fails while an operation settles', () => {
  const failure = new Error('telemetry failed')
  const brokerError = new RangeError('the broker refused')
  const record = { topic: 't', messages: [{ value: 'a' }, { value: 'b' }] }

  const meterProvider = {
    getMeter: () => ({
      createCounter: () => ({
        add() {
          throw failure
        },
      }),
      createHistogram: () => ({
        record() {
          throw failure
        },
      }),
    }),
  }

  /** Makes every span a producer hook sees throw from `end`, after it has really ended. */
  const throwOnEnd = () =>
    instrumentation.setConfig({
      producerHook: (span) => {
        const end = span.end.bind(span)
        span.end = () => {
          end()
          throw failure
        }
      },
    })

  const logged = []

  beforeEach(() => {
    logged.length = 0
    diag.setLogger({ error: (...args) => logged.push(args) }, DiagLogLevel.ERROR)
  })

  afterEach(() => {
    diag.disable()
    instrumentation.setConfig({})
    initMeterProvider(instrumentation)
  })

  for (const [title, arrange] of [
    ['a counter that throws', () => instrumentation.setMeterProvider(meterProvider)],
    ['a span that throws from end()', throwOnEnd],
  ]) {
    it(`settles a send with the client's value despite ${title}`, async () => {
      arrange()
      const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')

      const result = await new Kafka().producer().send(record)

      assert.strictEqual(result, 2)
      assert.deepStrictEqual(
        getTestSpans().map(({ name }) => name),
        ['send t', 'send t']
      )
      assert.ok(logged.some((args) => args.includes(failure)))
    })

    it(`settles a failed send with the client's reason despite ${title}`, async () => {
      arrange()
      const { Kafka, calls } = install('@countly/kafkajs', '3.0.0-alpha.7')
      calls.send = async () => {
        throw brokerError
      }

      await assert.rejects(new Kafka().producer().send(record), (reason) => reason === brokerError)

      assert.deepStrictEqual(
        getTestSpans().map(({ name }) => name),
        ['send t', 'send t']
      )
      assert.ok(logged.some((args) => args.includes(failure)))
    })
  }

  it('settles an eachMessage with the handler value despite a histogram that throws', async () => {
    instrumentation.setMeterProvider(meterProvider)
    const { Kafka } = install('@countly/kafkajs', '3.0.0-alpha.7')
    const config = { eachMessage: async () => 7 }
    await new Kafka().consumer().run(config)

    assert.strictEqual(await config.eachMessage(eachMessagePayload()), 7)
    assert.deepStrictEqual(
      getTestSpans().map(({ name }) => name),
      ['process topic-name-1']
    )
    assert.ok(logged.some((args) => args.includes(failure)))
  })
})

describe('fork-only: the server labels of a client request', () => {
  for (const [broker, address, port] of [
    ['127.0.0.1:9092', '127.0.0.1', 9092],
    ['::1:9092', '::1', 9092],
    ['2001:db8::1:9092', '2001:db8::1', 9092],
  ]) {
    it(`gives ${broker} the address ${address} and the port ${port}`, async () => {
      const metricReader = initMeterProvider(instrumentation)
      const { Kafka, listeners } = install('@countly/kafkajs', '3.0.0-alpha.7')
      new Kafka().producer()

      listeners[0]({ payload: { broker, duration: 250, apiName: 'Produce' } })

      const { resourceMetrics } = await metricReader.collect()
      const { dataPoints } = resourceMetrics.scopeMetrics[0].metrics.find(
        ({ descriptor }) => descriptor.name === METRIC_MESSAGING_CLIENT_OPERATION_DURATION
      )
      assert.strictEqual(dataPoints.length, 1)
      assert.strictEqual(dataPoints[0].attributes[ATTR_SERVER_ADDRESS], address)
      assert.strictEqual(dataPoints[0].attributes[ATTR_SERVER_PORT], port)
    })
  }
})
