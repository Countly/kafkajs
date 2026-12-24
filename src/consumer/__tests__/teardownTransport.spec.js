const Cluster = require('../../cluster')
const Runner = require('../runner')
const createConsumer = require('../index')
const CoordinatorLookup = require('../coordinatorLookup')
const CommittedOffsetReader = require('../committedOffsets')
const OffsetManager = require('../offsetManager')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { consumerStoppingError } = require('../rebalanceErrorContract')
const { newLogger } = require('testHelpers')
const { LEVELS } = require('../../loggers')
const { KafkaJSConnectionError } = require('../../errors')
const { Schedule } = require('../../../testHelpers/schedule')
const {
  createScriptedCluster,
  groupScript,
  consumerProtocolScript,
} = require('../../../testHelpers/scriptedCluster')
const { TOPIC, prepareRecordBatches } = require('./fixtures/fetchHarness')

const NODES = [{ id: 0, host: 'node0', port: 9092 }]
const GROUP = 'teardown-group'
const RETRY = { retries: 0, initialRetryTime: 100, maxRetryTime: 200 }
/** The join deadline of a round: the consumer's `maxPollInterval`, also its rebalance timeout. */
const ROUND_MS = 60000
/** How long after the round's budget a JoinGroup answer may still arrive. */
const JOIN_ANSWER_MS = 5000
/** Longer than any case runs, so a close that waited for an unanswered request would show. */
const REQUEST_TIMEOUT = 30000
/** A close bound well under `REQUEST_TIMEOUT`, and well past the time a leave takes. */
const CLOSE_BOUND_MS = 5000
/** Room past a deadline for the restart backoff and the 100 ms steps of the fake clock. */
const RESTART_SLACK_MS = 2000

/**
 * Consumers over a real cluster, registry and connections, on scripted sockets. Requests a case
 * holds are never answered unless it says so, and the request timeout is not enforced: a close
 * that waited for such a request would wait for its whole drain bound. All waiting is fake time.
 */
describe('Consumer > teardown over real coordinator connections', () => {
  let schedule
  let scripted
  let cluster
  let consumer
  let runners
  let crashes

  beforeAll(prepareRecordBatches)

  beforeEach(() => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    schedule = new Schedule()
    runners = []
    crashes = []
    consumer = null
    const start = Runner.prototype.start
    jest.spyOn(Runner.prototype, 'start').mockImplementation(function (...args) {
      runners.push(this)
      return start.apply(this, args)
    })
  })

  afterEach(async () => {
    try {
      if (consumer) await advanceUntil(settled(consumer.disconnect({ timeout: 0 })), 5000)
      else await cluster?.disconnect({ drainTimeout: 0 })
    } finally {
      for (const runner of runners) runner.retire(consumerStoppingError())
      jest.restoreAllMocks()
      jest.useRealTimers()
    }
  })

  /**
   * @param {Promise<unknown>} promise
   * @returns {() => boolean} whether `promise` has settled; its rejection is handled
   */
  const settled = (promise) => {
    let done = false
    promise.then(
      () => (done = true),
      () => (done = true)
    )
    return () => done
  }

  /**
   * Advances fake time in 100 ms steps, letting socket deliveries run between them.
   * @param {() => boolean} predicate
   * @param {number} limitMs
   * @returns {Promise<number>} the fake ms it took
   * @throws {Error} when `predicate` is still false after `limitMs`
   */
  const advanceUntil = async (predicate, limitMs) => {
    const from = Date.now()
    while (!predicate()) {
      if (Date.now() - from > limitMs) throw new Error(`Not settled within ${limitMs} ms`)
      await new Promise(setImmediate)
      await jest.advanceTimersByTimeAsync(100)
    }
    return Date.now() - from
  }

  /**
   * Builds the cluster and, unless `withConsumer` is false, a consumer that owns it.
   * @param {object} [options]
   * @param {'classic'|'consumer'} [options.protocol='classic']
   * @param {object} [options.consumer] consumer options over the defaults
   * @param {boolean} [options.withConsumer=true]
   * @param {object} [options.script] script options over the defaults
   * @param {object} [options.cluster] cluster options over the defaults
   */
  const build = ({
    protocol = 'classic',
    consumer: options = {},
    withConsumer = true,
    script: scriptOptions = {},
    cluster: clusterOptions = {},
  } = {}) => {
    const script = protocol === 'consumer' ? consumerProtocolScript : groupScript
    scripted = script(
      createScriptedCluster({
        nodes: NODES,
        schedule,
        profile: protocol === 'consumer' ? 'consumer' : 'default',
      }),
      { batches: 0, committed: { 0: '5' }, ...scriptOptions }
    )
    const instrumentationEmitter = new InstrumentationEventEmitter()
    cluster = new Cluster({
      ...scripted.kafkaOptions({ requestTimeout: REQUEST_TIMEOUT }),
      ...clusterOptions,
      enforceRequestTimeout: false,
      logger: newLogger(),
      retry: RETRY,
      instrumentationEmitter,
    })
    if (!withConsumer) return
    consumer = createConsumer({
      cluster,
      groupId: GROUP,
      maxWaitTimeInMs: 20,
      logger: newLogger(),
      retry: RETRY,
      instrumentationEmitter,
      ...(protocol === 'consumer' && { groupProtocol: 'consumer' }),
      ...options,
    })
    consumer.on(consumer.events.CRASH, ({ payload }) => crashes.push(payload))
  }

  const requests = (api) => scripted.requests().filter((record) => record.api === api)

  const heartbeatOn = (broker) =>
    broker.heartbeat({ groupId: GROUP, groupGenerationId: 1, memberId: 'member-1' })

  const commitOn = (broker) =>
    broker.offsetCommit({
      groupId: GROUP,
      groupGenerationId: 1,
      memberId: 'member-1',
      topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '7' }] }],
    })

  /** Connects, subscribes and runs, then waits until the run is fetching. */
  const runUntilFetching = async () => {
    await advanceUntil(settled(consumer.connect()), 5000)
    await advanceUntil(settled(consumer.subscribe({ topic: TOPIC, fromBeginning: true })), 5000)
    await advanceUntil(settled(consumer.run({ eachMessage: async () => {} })), 5000)
    await advanceUntil(() => requests('Fetch').length > 0, 5000)
  }

  test('a crash at the join deadline restarts, and an untimed disconnect resolves, without waiting for the JoinGroup the broker never answered', async () => {
    build({
      consumer: {
        maxPollInterval: ROUND_MS,
        retry: { ...RETRY, restartOnFailure: async () => true },
      },
    })
    schedule.hold({ api: 'JoinGroup' })
    await advanceUntil(settled(consumer.connect()), 5000)
    await advanceUntil(settled(consumer.subscribe({ topic: TOPIC, fromBeginning: true })), 5000)
    // The run settles with its first round, which the held JoinGroup ends 5 s after the
    // rebalance timeout: the time its answer may still take.
    const running = consumer.run({ eachMessage: async () => {} })
    running.catch(() => {})
    await advanceUntil(() => requests('JoinGroup').length === 1, 5000)

    const restartedAfter = await advanceUntil(
      () => requests('JoinGroup').length === 2,
      ROUND_MS + JOIN_ANSWER_MS + 5000
    )
    expect(crashes).toHaveLength(1)
    expect(crashes[0].restart).toBe(true)
    expect(restartedAfter).toBeLessThanOrEqual(ROUND_MS + JOIN_ANSWER_MS + RESTART_SLACK_MS)

    const closing = consumer.disconnect()
    expect(await advanceUntil(settled(closing), 5000)).toBeLessThan(5000)
    await closing
    consumer = null
  })

  test('an untimed disconnect gives up on a commit nobody answers after one requestTimeout, warns once, and the cluster close does not wait for it again', async () => {
    const lines = []
    build({
      consumer: {
        logger: newLogger({ level: LEVELS.WARN, logCreator: () => (entry) => lines.push(entry) }),
      },
    })
    await runUntilFetching()
    const held = schedule.hold({ api: 'OffsetCommit' })
    const commit = consumer
      .commitOffsets([{ topic: TOPIC, partition: 0, offset: '7' }])
      .catch((error) => error)
    await advanceUntil(() => held.call !== null, 5000)

    const closing = consumer.disconnect()
    const closedAfter = await advanceUntil(settled(closing), REQUEST_TIMEOUT + 5000)
    await closing
    consumer = null

    expect(closedAfter).toBeGreaterThanOrEqual(REQUEST_TIMEOUT - 100)
    expect(closedAfter).toBeLessThanOrEqual(REQUEST_TIMEOUT + RESTART_SLACK_MS)
    expect(await commit).toMatchObject({ type: 'CONSUMER_STOPPING', retriable: false })
    const warnings = lines.filter(({ log }) => log.message.startsWith('Disconnecting with'))
    expect(warnings).toHaveLength(1)
    expect(warnings[0].log).toMatchObject({
      groupId: GROUP,
      abandoned: 1,
      timeout: REQUEST_TIMEOUT,
    })
  })

  test('a disconnect bounded below requestTimeout stops waiting for a commit nobody answers at its own deadline and still resolves', async () => {
    build()
    await runUntilFetching()
    const held = schedule.hold({ api: 'OffsetCommit' })
    const commit = consumer
      .commitOffsets([{ topic: TOPIC, partition: 0, offset: '7' }])
      .catch((error) => error)
    await advanceUntil(() => held.call !== null, 5000)

    const closing = consumer.disconnect({ timeout: CLOSE_BOUND_MS })
    const closedAfter = await advanceUntil(settled(closing), REQUEST_TIMEOUT)
    await closing
    consumer = null

    expect(closedAfter).toBeGreaterThanOrEqual(CLOSE_BOUND_MS - 100)
    expect(closedAfter).toBeLessThanOrEqual(CLOSE_BOUND_MS + RESTART_SLACK_MS)
    expect(await commit).toMatchObject({ type: 'CONSUMER_STOPPING', retriable: false })
  })

  test('a crash while a heartbeat is unanswered waits requestTimeout for it, then closes the cluster at once and warns once', async () => {
    const lines = []
    build({
      // No committed offset: the run starts from the beginning, at the one record the Fetch carries.
      script: { batches: 1, committed: {} },
      consumer: {
        retry: { ...RETRY, restartOnFailure: async () => false },
        logger: newLogger({ level: LEVELS.WARN, logCreator: () => (entry) => lines.push(entry) }),
      },
    })
    const held = schedule.hold({ api: 'Heartbeat' })
    await advanceUntil(settled(consumer.connect()), 5000)
    await advanceUntil(settled(consumer.subscribe({ topic: TOPIC, fromBeginning: true })), 5000)
    // The handler fails once the heartbeat is on the wire, so the crash stops a run whose caller
    // still waits for that heartbeat.
    let failures = 0
    const eachMessage = async () => {
      await held.arrived()
      failures++
      throw new Error('the handler failed')
    }
    await advanceUntil(settled(consumer.run({ eachMessage })), 5000)
    await advanceUntil(() => held.call !== null, 10000)

    const crashedAfter = await advanceUntil(() => crashes.length === 1, REQUEST_TIMEOUT + 5000)

    expect(failures).toBe(1)
    expect(crashes[0].restart).toBe(false)
    expect(crashedAfter).toBeGreaterThanOrEqual(REQUEST_TIMEOUT - 100)
    expect(crashedAfter).toBeLessThanOrEqual(REQUEST_TIMEOUT + RESTART_SLACK_MS)
    const warnings = lines.filter(({ log }) => log.message.startsWith('Disconnecting with'))
    expect(warnings).toHaveLength(1)
    expect(warnings[0].log).toMatchObject({ groupId: GROUP, abandoned: 1 })
  })

  test('a heartbeat already written when the stop comes is given up on exactly requestTimeout later when its answer never comes, and counts as left behind', async () => {
    build({ withConsumer: false })
    await advanceUntil(settled(cluster.connect()), 5000)
    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const held = schedule.hold({ api: 'Heartbeat' })
    const heartbeat = lookup.send(heartbeatOn, { untilStop: true }).catch((error) => error)
    const ended = settled(heartbeat)
    await advanceUntil(() => held.call !== null, 5000)

    const stopping = consumerStoppingError()
    lookup.releaseUnfenced(stopping)
    await jest.advanceTimersByTimeAsync(REQUEST_TIMEOUT - 1)
    expect(ended()).toBe(false)
    expect(lookup.hasInFlight).toBe(true)

    await jest.advanceTimersByTimeAsync(1)
    await new Promise(setImmediate)
    expect(ended()).toBe(true)
    expect(await heartbeat).toBe(stopping)
    expect(lookup.hasInFlight).toBe(false)
    expect(await lookup.drain()).toBe(1)
    expect(requests('Heartbeat')).toHaveLength(1)
  })

  test('a heartbeat queued behind a commit nobody answers is refused at once by the stop and never written, and the commit is given up on exactly requestTimeout later', async () => {
    build({ withConsumer: false, cluster: { maxInFlightRequests: 1 } })
    await advanceUntil(settled(cluster.connect()), 5000)
    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const held = schedule.hold({ api: 'OffsetCommit' })
    const commit = lookup.send(commitOn).catch((error) => error)
    const committed = settled(commit)
    await advanceUntil(() => held.call !== null, 5000)
    const heartbeat = lookup.send(heartbeatOn, { untilStop: true }).catch((error) => error)
    const refused = settled(heartbeat)
    await jest.advanceTimersByTimeAsync(1000)
    expect(refused()).toBe(false)

    const stopping = consumerStoppingError()
    lookup.releaseUnfenced(stopping)
    await new Promise(setImmediate)
    expect(refused()).toBe(true)
    expect(await heartbeat).toBe(stopping)

    await jest.advanceTimersByTimeAsync(REQUEST_TIMEOUT - 1)
    expect(committed()).toBe(false)
    await jest.advanceTimersByTimeAsync(1)
    await new Promise(setImmediate)
    expect(committed()).toBe(true)
    expect(await commit).toBeInstanceOf(KafkaJSConnectionError)
    expect(lookup.hasInFlight).toBe(false)
    expect(await lookup.drain()).toBe(1)
    expect(requests('Heartbeat')).toHaveLength(0)
  })

  test('a KIP-848 heartbeat the stop refuses before its write leaves the coordinator binding to the commit in flight and to the stop leave', async () => {
    build({ protocol: 'consumer', cluster: { maxInFlightRequests: 1 } })
    await runUntilFetching()
    const lookup = runners[0].consumerGroup.coordinatorLookup
    const send = lookup.send.bind(lookup)
    /** @type {Array<{ outcome: unknown }>} the heartbeats sent through the lookup, in order */
    const heartbeats = []
    jest.spyOn(lookup, 'send').mockImplementation((work, options) => {
      const call = send(work, options)
      if (options?.untilStop) {
        const record = { outcome: undefined }
        call.then(
          () => (record.outcome = 'answered'),
          (error) => (record.outcome = error)
        )
        heartbeats.push(record)
      }
      return call
    })
    const held = schedule.hold({ api: 'OffsetCommit' })
    const commit = consumer
      .commitOffsets([{ topic: TOPIC, partition: 0, offset: '7' }])
      .catch((error) => error)
    await advanceUntil(() => held.call !== null, 5000)
    const written = requests('ConsumerGroupHeartbeat').length
    const lookups = requests('FindCoordinator').length

    // The coordinator connection takes one request at a time, so the next heartbeat waits unwritten.
    await advanceUntil(() => heartbeats.some(({ outcome }) => outcome === undefined), 5000)
    const queued = heartbeats.find(({ outcome }) => outcome === undefined)
    expect(requests('ConsumerGroupHeartbeat')).toHaveLength(written)

    const closing = consumer.disconnect()
    const closed = settled(closing)
    await advanceUntil(() => queued.outcome !== undefined, 5000)
    expect(queued.outcome).toMatchObject({ type: 'CONSUMER_STOPPING' })
    expect(closed()).toBe(false)

    held.release()
    await advanceUntil(closed, 5000)
    await closing
    consumer = null

    expect(await commit).not.toBeInstanceOf(Error)
    const after = requests('ConsumerGroupHeartbeat').slice(written)
    expect(after).toHaveLength(1)
    expect(after[0].fields.memberEpoch).toBeLessThan(0)
    expect(requests('FindCoordinator')).toHaveLength(lookups)
  })

  test('an untimed disconnect waits requestTimeout, no less and not forever, for a heartbeat already written that the broker never answers', async () => {
    const lines = []
    build({
      // No committed offset: the run starts from the beginning, at the one record the Fetch carries.
      script: { batches: 1, committed: {} },
      consumer: {
        logger: newLogger({ level: LEVELS.WARN, logCreator: () => (entry) => lines.push(entry) }),
      },
    })
    const held = schedule.hold({ api: 'Heartbeat' })
    await advanceUntil(settled(consumer.connect()), 5000)
    await advanceUntil(settled(consumer.subscribe({ topic: TOPIC, fromBeginning: true })), 5000)
    // The handler holds the message until a heartbeat is on the wire, then returns.
    let handled = 0
    const eachMessage = async () => {
      await held.arrived()
      handled++
    }
    await advanceUntil(settled(consumer.run({ eachMessage })), 5000)
    await advanceUntil(() => held.call !== null, 10000)
    await jest.advanceTimersByTimeAsync(1000)
    expect(handled).toBe(1)
    expect(requests('Heartbeat')).toHaveLength(1)

    const closing = consumer.disconnect()
    const closedAfter = await advanceUntil(settled(closing), REQUEST_TIMEOUT + 5000)
    await closing
    consumer = null

    expect(closedAfter).toBeGreaterThanOrEqual(REQUEST_TIMEOUT - 100)
    expect(closedAfter).toBeLessThanOrEqual(REQUEST_TIMEOUT + RESTART_SLACK_MS)
    expect(requests('LeaveGroup')).toHaveLength(1)
    const warnings = lines.filter(({ log }) => log.message.startsWith('Disconnecting with'))
    expect(warnings).toHaveLength(1)
    expect(warnings[0].log).toMatchObject({ groupId: GROUP, abandoned: 1 })
  })

  test('a committedOffsets() read without an operation in flight during the stop gets its answer, and the close waits for it', async () => {
    build()
    await runUntilFetching()
    const lookup = runners[0].consumerGroup.coordinatorLookup
    const held = schedule.hold({ api: 'OffsetFetch' })
    const reading = new CommittedOffsetReader({
      cluster,
      groupId: GROUP,
      retry: RETRY,
      coordinatorLookup: lookup,
    }).read([{ topic: TOPIC, partition: 0 }])
    const read = settled(reading)
    await advanceUntil(() => held.call !== null, 5000)

    const closing = consumer.disconnect()
    const closed = settled(closing)
    await advanceUntil(() => requests('LeaveGroup').length === 1, 5000)
    await jest.advanceTimersByTimeAsync(1000)
    expect(read()).toBe(false)
    expect(closed()).toBe(false)

    held.release()
    await expect(reading).resolves.toEqual([
      { topic: TOPIC, partition: 0, offset: '5', metadata: null },
    ])
    await advanceUntil(closed, 5000)
    await closing
    consumer = null
  })

  test('a second stop request during the KIP-848 leave heartbeat still waits for its answer', async () => {
    build({ protocol: 'consumer' })
    await runUntilFetching()
    const leave = schedule.hold({
      api: 'ConsumerGroupHeartbeat',
      match: ({ fields }) => fields.memberEpoch < 0,
    })

    const closing = consumer.disconnect()
    const closed = settled(closing)
    await advanceUntil(() => leave.call !== null, 5000)
    runners[0].consumerGroup.onStopRequested()
    await jest.advanceTimersByTimeAsync(1000)
    expect(closed()).toBe(false)

    leave.release()
    await advanceUntil(closed, 5000)
    await closing
    consumer = null
  })

  test('a commit whose fence closed while it was on the wire still records the offsets the broker accepted', async () => {
    build({ withConsumer: false })
    await advanceUntil(settled(cluster.connect()), 5000)
    const manager = new OffsetManager({
      cluster,
      coordinatorLookup: new CoordinatorLookup({ cluster, groupId: GROUP }),
      memberAssignment: { [TOPIC]: [0] },
      groupId: GROUP,
      generationId: 1,
      memberId: 'member-1',
      instrumentationEmitter: new InstrumentationEventEmitter(),
    })
    const held = schedule.hold({ api: 'OffsetCommit' })
    const fence = new Generation()
    const commit = manager.commitOffsets(
      { topics: [{ topic: TOPIC, partitions: [{ partition: '0', offset: '7' }] }] },
      { guard: () => null, fence }
    )
    const committed = settled(commit)
    await advanceUntil(() => held.call !== null, 5000)

    fence.close(new Error('the close was forced'))
    await jest.advanceTimersByTimeAsync(1000)
    expect(committed()).toBe(false)

    held.release()
    await advanceUntil(committed, 5000)
    await commit
    expect(manager.committedOffsets()[TOPIC][0]).toBe('7')
  })

  test('a standalone commit without a coordinator lookup whose fence closed while it was on the wire still answers its caller and records the accepted offsets', async () => {
    build({ withConsumer: false })
    await advanceUntil(settled(cluster.connect()), 5000)
    const manager = new OffsetManager({
      cluster,
      memberAssignment: { [TOPIC]: [0] },
      groupId: GROUP,
      generationId: 1,
      memberId: 'member-1',
      instrumentationEmitter: new InstrumentationEventEmitter(),
    })
    const held = schedule.hold({ api: 'OffsetCommit' })
    const fence = new Generation()
    const commit = manager.commitOffsets(
      { topics: [{ topic: TOPIC, partitions: [{ partition: '0', offset: '7' }] }] },
      { guard: () => null, fence }
    )
    const committed = settled(commit)
    await advanceUntil(() => held.call !== null, 5000)

    fence.close(new Error('the close was forced'))
    await jest.advanceTimersByTimeAsync(1000)
    expect(committed()).toBe(false)

    held.release()
    await advanceUntil(committed, 5000)
    await commit
    expect(manager.committedOffsets()[TOPIC][0]).toBe('7')
  })
})
