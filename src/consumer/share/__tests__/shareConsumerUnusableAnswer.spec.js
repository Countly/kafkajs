const {
  shareClient,
  until,
  flush,
  deferred,
  acquire,
  fetchAnswer,
} = require('../../../../testHelpers/shareHarness')
const { Codecs, Types } = require('../../../protocol/message/compression')
const { KafkaJSNotImplemented } = require('../../../errors')
const {
  batch,
  record,
} = require('../../../protocol/requests/fetch/__tests__/fixtures/recordBatchBytes')

describe('a share fetch answer this client cannot use', () => {
  const { GZIP } = Types
  const original = Codecs[GZIP]
  let h
  afterEach(async () => {
    Codecs[GZIP] = original
    await h?.close()
    h = undefined
  })

  /**
   * Runs against a broker that gives the same records out again on every new session.
   * @param {object} options
   * @param {object} [options.kafka] Overrides of the Kafka options.
   * @param {object} options.fields Partition fields of every answer.
   * @returns {Promise<{crash: object, handled: number}>} What the client reported.
   */
  const receive = async ({ kafka, fields }) => {
    h = shareClient({ kafka })
    const crashes = []
    let handled = 0
    h.consumer.on(h.consumer.events.CRASH, ({ payload }) => crashes.push(payload))
    h.script(
      'ShareFetch',
      Array.from({ length: 8 }, () => () => fetchAnswer([acquire(0, 0, ['a'], fields)]))
    )
    await h.consumer.subscribe({ topics: ['topic-a'] })
    await h.consumer.run({
      eachMessage: async () => {
        handled++
      },
    })
    await until(() => crashes.length === 1, 'the crash')
    return { crash: crashes[0], handled }
  }
  const compressed = () =>
    batch({ attributes: GZIP, records: [record({ offsetDelta: 0, value: 'a' })] }).toString('hex')

  test.each([
    ['a codec this platform lacks', new KafkaJSNotImplemented('LZ4 needs lz4-napi')],
    ['a registered codec whose factory throws', new Error('Cannot find module')],
  ])('ends the client on %s after one delivery', async (_, failure) => {
    Codecs[GZIP] = () => {
      throw failure
    }
    const { crash, handled } = await receive({ fields: { records: compressed() } })
    expect(crash).toMatchObject({ error: failure, restart: false })
    expect(handled).toBe(0)
    expect(h.frames(78)).toHaveLength(1)
  })

  test('ends the client on an answer above maxResponseSize after one delivery', async () => {
    const records = batch({
      records: [record({ offsetDelta: 0, value: 'a'.repeat(20000) })],
    }).toString('hex')
    const { crash, handled } = await receive({
      kafka: { maxResponseSize: 10000 },
      fields: { records },
    })
    expect(crash.restart).toBe(false)
    expect(crash.error).toMatchObject({ name: 'KafkaJSInvalidFrameError', reason: 'too-large' })
    expect(crash.error.message).toMatch('above maxResponseSize (10000)')
    expect(handled).toBe(0)
    expect(h.frames(78)).toHaveLength(1)
  })
})

describe('a share acknowledgement answer this client cannot use', () => {
  const clock = performance.now.bind(performance)
  const truncated = () => Buffer.alloc(3)
  const oversized = () => Buffer.alloc(20000)
  const healthy = () => undefined
  let h
  let skew
  beforeEach(() => {
    skew = 0
    jest.spyOn(performance, 'now').mockImplementation(() => clock() + skew)
  })
  afterEach(async () => {
    await h?.close()
    h = undefined
    jest.restoreAllMocks()
  })

  /** Uses up more than half of the lock, so the record's decision is flushed at once. */
  const handleSlowly = async () => {
    skew += 8000
  }
  /**
   * Runs a client over scripted answers and records its events.
   * @param {object} options
   * @param {string[][]} options.fetches Record values of each fetch, from offset 0.
   * @param {Array<() => Buffer|undefined>} options.answers The acknowledgement answers.
   * @param {Function} [options.eachMessage] The handler.
   * @param {object} [options.share] Overrides of the share consumer options.
   * @returns {Promise<{acks: object[], crashes: object[], resets: object[]}>} The event payloads.
   */
  const start = async ({ fetches, answers, eachMessage = handleSlowly, share }) => {
    h = shareClient({ kafka: { maxResponseSize: 10000, enforceRequestTimeout: false }, share })
    const { consumer } = h
    const seen = { acks: [], crashes: [], resets: [] }
    consumer.on(consumer.events.ACKNOWLEDGE, ({ payload }) => seen.acks.push(payload))
    consumer.on(consumer.events.CRASH, ({ payload }) => seen.crashes.push(payload))
    consumer.on(consumer.events.SESSION_RESET, ({ payload }) => seen.resets.push(payload))
    const deliveries = fetches.map((values) => fetchAnswer([acquire(0, 0, values)]))
    h.script('ShareFetch', deliveries)
    h.script('ShareAcknowledge', answers)
    await consumer.subscribe({ topics: ['topic-a'] })
    await consumer.run({ eachMessage })
    return seen
  }
  /**
   * Runs a client that gets one record from each fetch, so every record is acknowledged by its own
   * ShareAcknowledge.
   * @param {Array<() => Buffer|undefined>} answers One acknowledgement answer per fetched record.
   * @returns {Promise<{acks: object[], crashes: object[], resets: object[]}>} The event payloads.
   */
  const acknowledge = async (answers) => {
    const fetches = answers.map(() => ['a'])
    const seen = await start({ fetches, answers })
    await until(() => seen.acks.length === answers.length, 'every outcome')
    return seen
  }
  const reasons = (acks) => acks.map(({ type, error }) => [type, error && error.reason])
  const LOST = ['accept', 'session-lost']
  const ACCEPTED = ['accept', null]

  test('closes the socket and recovers on a new one after a single undecodable answer', async () => {
    const { acks, crashes, resets } = await acknowledge([truncated, healthy])
    expect(reasons(acks)).toEqual([LOST, ACCEPTED])
    expect(acks[0].error.cause.name).toBe('KafkaJSPartialMessageError')
    expect(resets).toEqual([{ nodeId: 0, reason: 'connection', recordsDropped: 1 }])
    const [first, reopened] = h.frames(78)
    expect(reopened.fields.shareSessionEpoch).toBe(0)
    expect(reopened.generation).toBeGreaterThan(first.generation)
    expect(crashes).toEqual([])
  })

  test('ends the client on the third unusable answer in a row although every fetch succeeds', async () => {
    const seen = await acknowledge([truncated, truncated, oversized])
    await until(() => seen.crashes.length === 1, 'the crash')
    await flush()
    expect(seen.crashes[0]).toMatchObject({
      error: { name: 'KafkaJSInvalidFrameError', retriable: true },
      restart: false,
    })
    expect(reasons(seen.acks)).toEqual([LOST, LOST, LOST])
    expect(h.frames(78)).toHaveLength(3)
    expect(h.frames(79)).toHaveLength(3)
  })

  test('counts from zero again after a successful acknowledgement', async () => {
    const { acks, crashes } = await acknowledge([
      truncated,
      truncated,
      healthy,
      truncated,
      truncated,
      healthy,
    ])
    expect(reasons(acks)).toEqual([LOST, LOST, ACCEPTED, LOST, LOST, ACCEPTED])
    expect(crashes).toEqual([])
  })

  test.each(['stop', 'disconnect'])(
    'does not wait for a running handler when the third unusable answer arrives during %s',
    async (method) => {
      const running = deferred()
      let calls = 0
      let third
      const seen = await start({
        share: { acquireMode: 'batch_optimized' },
        fetches: [['a'], ['a'], ['a', 'b']],
        answers: [truncated, truncated],
        eachMessage: async () => {
          calls++
          if (calls === 4) await running.promise
          if (calls === 3) third = h.hold({ api: 'ShareAcknowledge' })
          await handleSlowly()
        },
      })
      await until(() => calls === 4, 'the handler that keeps running')
      await third.arrived()
      let ended = false
      const closing = h.consumer[method]().then(() => {
        ended = true
      })
      third.release(truncated())
      await until(() => ended, `the end of ${method}`)
      await closing
      expect(reasons(seen.acks)).toEqual([LOST, LOST, LOST, ['release', 'session-lost']])
      expect(seen.acks[3].error.cause.name).toBe('KafkaJSPartialMessageError')
      expect(seen.resets).toHaveLength(3)
      expect(seen.resets[2]).toEqual({ nodeId: 0, reason: 'connection', recordsDropped: 2 })
      expect(seen.crashes).toEqual([])
      expect(h.frames(78)).toHaveLength(3)
      running.resolve()
    }
  )
})
