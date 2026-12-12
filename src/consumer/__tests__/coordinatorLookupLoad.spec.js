const { logLevel } = require('../../../index')
const { ClassicFaultEpisode } = require('./fixtures/classicFaultEpisode')
const { CloseRig, TOPIC, gate, until } = require('./fixtures/closeRig')
const { pump } = require('./fixtures/lifecycleCase')
const CoordinatorLookup = require('../coordinatorLookup')
const ClassicGroupProtocol = require('../groupProtocol/classic')
const ConsumerGroupProtocol = require('../groupProtocol/consumer')
const GroupOwnership = require('../groupOwnership')
const OffsetManager = require('../offsetManager')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const {
  KafkaJSCommitFailedError,
  KafkaJSDeliveryTimeout,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
} = require('../../errors')
const { TOPIC_ID } = require('./fixtures/fetchHarness')
const { newLogger } = require('testHelpers')
const { withCoordinatorLeases } = require('../../../testHelpers/coordinatorLeases')

const HELD_MS = 1500
const GROUP_AUTHORIZATION_FAILED = 30
const HEARTBEAT_INTERVAL_MS = 50
const EPISODE_TIMEOUT_MS = 25000

/** @param {number} ms @returns {Promise<void>} resolves after the real delay */
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

/**
 * A healthy classic episode with a heartbeat every 50 ms and a request timeout longer than any
 * hold, so a request still pending is never mistaken for a serial retry of an expired one.
 */
const row = {
  api: 'Heartbeat',
  fault: 'none',
  step: 'healthy',
  expectedState: 'healthy',
  expectedWire: { afterLossOffsetCommits: 0, duplicateAssignments: 0 },
  maxRounds: 0,
  config: {
    groupProtocol: 'classic',
    requestTimeout: 10000,
    retry: { retries: 6, initialRetryTime: 100, factor: 0 },
  },
}

describe('Consumer > coordinator lookups under a lost coordinator', () => {
  it(
    'adds no lookup and no heartbeat for the ticks that pass while one lookup is pending',
    async () => {
      const episode = new ClassicFaultEpisode(row)
      try {
        await episode.open()
        await episode.execute()
        const { schedule } = episode.cluster
        schedule.once({ api: 'Heartbeat' }, () => new Error('The scripted connection was cut'))
        const lookup = schedule.hold({ api: 'FindCoordinator' })
        const held = await episode.drive(lookup.arrived(), 'the held lookup')
        const from = episode.trace.findIndex(
          ({ api, node, correlationId }) =>
            api === 'FindCoordinator' && node === held.node && correlationId === held.correlationId
        )

        await episode.pass(HELD_MS)
        const during = episode.trace.slice(from).map(({ api }) => api)
        lookup.release()
        const sinceHeld = () => episode.trace.slice(from).map(({ api }) => api)
        await episode.until(() => sinceHeld().includes('Heartbeat'), 'a heartbeat after the answer')
        const after = sinceHeld()

        expect(HELD_MS / HEARTBEAT_INTERVAL_MS).toBeGreaterThan(20)
        expect(during.filter((api) => api === 'FindCoordinator')).toEqual(['FindCoordinator'])
        expect(during.filter((api) => api === 'Heartbeat')).toEqual([])
        expect(after.filter((api) => api === 'FindCoordinator')).toHaveLength(1)
        expect(after).toContain('Heartbeat')
      } finally {
        await episode.close()
      }
    },
    EPISODE_TIMEOUT_MS
  )
})

/**
 * A leased cluster whose discoveries wait for the test, and reject when the fence they were given
 * closes, as the real retrier does.
 * @returns {{ cluster: object, calls: {fence: Generation, resolve: Function, reject: Function}[] }}
 */
const waitingCluster = () => {
  const calls = []
  const cluster = withCoordinatorLeases({
    findGroupCoordinator: jest.fn(
      ({ fence }) =>
        new Promise((resolve, reject) => {
          calls.push({ fence, resolve, reject })
          fence?.register(reject)
        })
    ),
  })
  return { cluster, calls }
}

const BROKER = { nodeId: 1, isConnected: () => true }

describe('Consumer > one coordinator lookup per membership, by protocol', () => {
  const OPTIONS = {
    groupId: 'g',
    rebalanceTimeout: 30000,
    instrumentationEmitter: new InstrumentationEventEmitter(),
    logger: newLogger(),
  }

  describe('classic', () => {
    /** @returns {{ protocol: ClassicGroupProtocol, wire: ReturnType<typeof waitingCluster> }} */
    const classic = () => {
      const wire = waitingCluster()
      const protocol = new ClassicGroupProtocol({
        ...OPTIONS,
        cluster: wire.cluster,
        sessionTimeout: 30000,
        assigners: [],
      })
      return { protocol, wire }
    }

    test('the heartbeat and every join wait for one lookup, and it installs once', async () => {
      const { protocol, wire } = classic()
      protocol.coordinatorUnknown = true
      const answers = [
        protocol.coordinatorLookup.resolve(),
        protocol.connect({ fence: new Generation() }),
        protocol.connect({ fence: new Generation() }),
        protocol.connect(),
      ]

      expect(wire.calls).toHaveLength(1)
      wire.calls[0].resolve(BROKER)
      await Promise.all(answers)
      expect(protocol.coordinator).toBe(BROKER)
      expect(protocol.coordinatorUnknown).toBe(false)
    })

    test('a lookup shared across a retired membership is refused by the retired join and installed by its replacement', async () => {
      const { protocol, wire } = classic()
      const retired = protocol.connect().catch((error) => error)
      protocol.forgetMemberId()
      const replacement = protocol.connect()

      expect(wire.calls).toHaveLength(1)
      wire.calls[0].resolve(BROKER)
      expect((await retired).type).toBe('JOIN_DEADLINE_EXCEEDED')
      await expect(replacement).resolves.toBe(BROKER)
      expect(protocol.coordinator).toBe(BROKER)
    })
  })

  describe('consumer', () => {
    test('the heartbeat and every commit wait for one lookup, and a replaced membership installs nothing', async () => {
      const wire = waitingCluster()
      const ownership = new GroupOwnership()
      const protocol = new ConsumerGroupProtocol({ ...OPTIONS, cluster: wire.cluster, ownership })
      const brokerOf = (resolving) => resolving.then(({ transport }) => transport.broker)
      const answers = [
        protocol.connect(),
        brokerOf(protocol.coordinatorLookup.resolve({ fence: new Generation() })),
        brokerOf(protocol.coordinatorLookup.resolve({ fence: new Generation() })),
      ]
      ownership.renew()

      expect(wire.calls).toHaveLength(1)
      wire.calls[0].resolve(BROKER)
      await expect(Promise.all(answers)).resolves.toEqual([BROKER, BROKER, BROKER])
      expect(protocol.coordinator).toBeNull()
    })
  })

  describe('the offset manager', () => {
    test('concurrent commits wait for the membership lookup instead of asking the cluster', async () => {
      const wire = waitingCluster()
      wire.cluster.committedOffsets = () => ({})
      const leases = jest.spyOn(wire.cluster, 'acquireCoordinatorLease')
      const shared = new CoordinatorLookup({ cluster: wire.cluster, groupId: 'g' })
      const manager = new OffsetManager({
        cluster: wire.cluster,
        coordinatorLookup: shared,
        memberAssignment: { topic1: [0] },
        groupId: 'g',
        generationId: 1,
        memberId: 'member-1',
        instrumentationEmitter: new InstrumentationEventEmitter(),
      })
      const fences = [new Generation(), new Generation(), new Generation()]
      const answers = fences.map((fence) =>
        manager.sendWithCoordinatorLease(async (broker) => broker, { guard: () => null, fence })
      )
      const heartbeat = shared.resolve().then(({ transport }) => transport.broker)

      expect(leases).toHaveBeenCalledTimes(1)
      expect(wire.calls).toHaveLength(1)
      wire.calls[0].resolve(BROKER)
      await expect(Promise.all([...answers, heartbeat])).resolves.toEqual([
        BROKER,
        BROKER,
        BROKER,
        BROKER,
      ])
    })
  })
})

describe('Consumer > coordinator lookup scopes', () => {
  const OTHER = { nodeId: 2, isConnected: () => true }
  const acquire = (cluster) => cluster.acquireCoordinatorLease({ coordinatorType: 0, key: 'g' })
  const lookupOver = (cluster) => new CoordinatorLookup({ cluster, groupId: 'g' })

  test('a forced lookup that names the same coordinator keeps the binding in-flight sends hold', async () => {
    const cluster = withCoordinatorLeases({ findGroupCoordinator: jest.fn(async () => BROKER) })
    const lease = acquire(cluster)
    const first = await cluster.resolveCoordinator(lease)
    const again = await cluster.resolveCoordinator(lease, { force: true })

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(again).toBe(first)
    await expect(
      cluster.sendToCoordinator(lease, async (broker) => broker, { binding: first })
    ).resolves.toBe(BROKER)
  })

  test('a forced lookup that names another coordinator replaces the binding', async () => {
    const findGroupCoordinator = jest.fn().mockResolvedValueOnce(BROKER).mockResolvedValue(OTHER)
    const cluster = withCoordinatorLeases({ findGroupCoordinator })
    const lease = acquire(cluster)
    const first = await cluster.resolveCoordinator(lease)
    const again = await cluster.resolveCoordinator(lease, { force: true })

    expect(again).not.toBe(first)
    expect(again.transport.broker).toBe(OTHER)
    await expect(
      cluster.sendToCoordinator(lease, async (broker) => broker, { binding: first })
    ).rejects.toThrow('no longer current')
  })

  test('one caller leaving a shared lookup fails only that caller', async () => {
    const { cluster, calls } = waitingCluster()
    const lease = acquire(cluster)
    const leaving = new Generation()
    const leavingError = new Error('the first caller was fenced out')
    const first = cluster.resolveCoordinator(lease, { fence: leaving }).catch((error) => error)
    const second = cluster.resolveCoordinator(lease, { fence: new Generation() })
    expect(calls).toHaveLength(1)

    leaving.close(leavingError)
    expect(calls[0].fence.closed).toBe(false)
    calls[0].resolve(BROKER)

    expect(await first).toBe(leavingError)
    await expect(second).resolves.toMatchObject({ transport: { broker: BROKER } })
  })

  test('the lookup ends when its last caller has left', async () => {
    const { cluster, calls } = waitingCluster()
    const lease = acquire(cluster)
    const fences = [new Generation(), new Generation()]
    const errors = [new Error('first fenced out'), new Error('second fenced out')]
    const callers = fences.map((fence) =>
      cluster.resolveCoordinator(lease, { fence }).catch((error) => error)
    )

    fences[0].close(errors[0])
    expect(calls[0].fence.closed).toBe(false)
    fences[1].close(errors[1])
    expect(await Promise.all(callers)).toEqual(errors)
    expect(calls[0].fence.closed).toBe(true)
  })

  test('releaseUnfenced fails the waiters that wait until the stop and leaves the others and the lease', async () => {
    const { cluster, calls } = waitingCluster()
    const lookup = lookupOver(cluster)
    const stopping = new Error('the membership is stopping')
    const untilStop = lookup.resolve({ untilStop: true }).catch((error) => error)
    const fenced = lookup.resolve({ fence: new Generation() })
    const unfenced = lookup.resolve()
    expect(calls).toHaveLength(1)

    lookup.releaseUnfenced(stopping)
    expect(calls[0].fence.closed).toBe(false)
    expect(lookup.lease).not.toBeNull()
    calls[0].resolve(BROKER)

    expect(await untilStop).toBe(stopping)
    await expect(fenced).resolves.toMatchObject({ transport: { broker: BROKER } })
    await expect(unfenced).resolves.toMatchObject({ transport: { broker: BROKER } })
    expect(lookup.lease).not.toBeNull()
  })

  test('a call that waits until the stop and is already written is still answered, and counts until then', async () => {
    const cluster = withCoordinatorLeases({ findGroupCoordinator: jest.fn(async () => BROKER) })
    const lookup = lookupOver(cluster)
    let answer = null
    const heartbeat = lookup.send(async () => new Promise((resolve) => (answer = resolve)), {
      untilStop: true,
    })
    await new Promise(setImmediate)
    expect(answer).not.toBeNull()

    lookup.releaseUnfenced(new Error('the membership is stopping'))
    await new Promise(setImmediate)
    expect(lookup.hasInFlight).toBe(true)

    answer('answered')
    await expect(heartbeat).resolves.toBe('answered')
    expect(lookup.hasInFlight).toBe(false)
  })

  test('retire fails the waiters, releases the lease at once and starts no work', async () => {
    const { cluster, calls } = waitingCluster()
    const lookup = lookupOver(cluster)
    const closing = new Error('the membership was closed')
    const work = jest.fn(async (broker) => broker)
    const unfenced = lookup.resolve({ untilStop: true }).catch((error) => error)
    const fenced = lookup.send(work, { fence: new Generation() }).catch((error) => error)
    const { lease } = lookup
    expect(lookup.hasInFlight).toBe(true)

    lookup.retire(closing)
    expect(lease.active).toBe(false)
    expect(lookup.released).toBe(true)
    calls[0].resolve(BROKER)

    expect(await unfenced).toBe(closing)
    expect((await fenced).message).toMatch('no longer active')
    expect(work).not.toHaveBeenCalled()
    expect(lookup.hasInFlight).toBe(false)
  })

  test('a retired membership refuses the next caller without acquiring a lease', async () => {
    const { cluster } = waitingCluster()
    const acquired = jest.spyOn(cluster, 'acquireCoordinatorLease')
    const lookup = lookupOver(cluster)
    const closing = new Error('the membership was closed')

    lookup.retire(closing)

    await expect(lookup.resolve()).rejects.toBe(closing)
    expect(acquired).not.toHaveBeenCalled()
  })

  describe('drain', () => {
    const flush = () => new Promise(setImmediate)

    beforeEach(() =>
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
    )
    afterEach(() => jest.useRealTimers())

    /**
     * A released lookup with three calls written: a JoinGroup under `round`, never answered, a
     * heartbeat that waits until the stop, which `answerHeartbeat` answers, and a fenced commit,
     * which `answer` answers.
     * @returns {Promise<{ lookup: CoordinatorLookup, round: Generation, answer: Function,
     *   answerHeartbeat: Function, commit: Promise<unknown>, join: Promise<unknown>,
     *   heartbeat: Promise<unknown> }>}
     */
    const inFlight = async () => {
      const cluster = withCoordinatorLeases({ findGroupCoordinator: jest.fn(async () => BROKER) })
      const lookup = lookupOver(cluster)
      const round = new Generation()
      const written = []
      let answer
      let answerHeartbeat
      const join = lookup
        .send(
          async () => {
            written.push('join')
            return new Promise(() => {})
          },
          { fence: round }
        )
        .catch((error) => error)
      const heartbeat = lookup.send(
        async () => {
          written.push('heartbeat')
          return new Promise((resolve) => (answerHeartbeat = resolve))
        },
        { untilStop: true }
      )
      const commit = lookup.send(
        async () => {
          written.push('commit')
          return new Promise((resolve) => (answer = resolve))
        },
        { fence: new Generation() }
      )
      await flush()
      expect(written.sort()).toEqual(['commit', 'heartbeat', 'join'])
      lookup.release()
      return { lookup, round, answer, answerHeartbeat, commit, join, heartbeat }
    }

    test('waits for the calls a caller still waits for, a written heartbeat among them, not for calls whose caller has left', async () => {
      const { lookup, round, answer, answerHeartbeat, commit, join, heartbeat } = await inFlight()
      const retired = new Error('the round was retired')
      round.close(retired)
      lookup.releaseUnfenced(new Error('the membership is stopping'))
      expect(await join).toBe(retired)
      let drained = null
      lookup.drain(60000).then((pending) => (drained = pending))
      await flush()
      expect(drained).toBeNull()

      answer('committed')
      await expect(commit).resolves.toBe('committed')
      await flush()
      expect(drained).toBeNull()

      answerHeartbeat('answered')
      await expect(heartbeat).resolves.toBe('answered')
      await flush()

      expect(drained).toBe(0)
      expect(lookup.hasInFlight).toBe(false)
      expect(jest.getTimerCount()).toBe(0)
    })

    test('resolves at once when only calls whose caller has left were in flight', async () => {
      const { lookup, round, answer, answerHeartbeat } = await inFlight()
      round.close(new Error('the round was retired'))
      lookup.releaseUnfenced(new Error('the membership is stopping'))
      answer('committed')
      answerHeartbeat('answered')
      await flush()
      let drained = null
      lookup.drain().then((pending) => (drained = pending))
      await flush()

      expect(drained).toBe(0)
      expect(lookup.hasInFlight).toBe(false)
    })

    test('gives up at its timeout and reports the waited-for calls still in flight', async () => {
      const { lookup } = await inFlight()
      let drained = null
      lookup.drain(1000).then((pending) => (drained = pending))

      jest.advanceTimersByTime(999)
      await flush()
      expect(drained).toBeNull()
      jest.advanceTimersByTime(1)
      await flush()

      expect(drained).toBe(3)
      expect(jest.getTimerCount()).toBe(0)
    })
  })
})

jest.setTimeout(30000)

const BOUND_MS = 600

/**
 * Pumps fake time and real socket turns until `promise` settles.
 * @template T
 * @param {Promise<T>} promise work driven by fake timers and real socket turns
 * @param {string} label the completion being awaited
 * @returns {Promise<T>} the work's result
 * @throws {Error} the work's failure
 */
const drive = async (promise, label) => {
  let outcome
  promise.then(
    (value) => (outcome = { value }),
    (error) => (outcome = { error })
  )
  await pump(() => outcome !== undefined, label)
  if ('error' in outcome) throw outcome.error
  return outcome.value
}

/** @param {Promise<unknown>} work @returns {Promise<string>} 'committed', or the error's type or name */
const settle = (work) =>
  work.then(
    () => 'committed',
    (error) => error.type || error.name
  )

const COMMIT = [{ topic: TOPIC, partition: 0, offset: '2' }]
const UNKNOWN_MEMBER_ID = 25

/**
 * @param {'classic'|'consumer'} protocol the consumer protocol keys the answer by topic id, as a
 *   broker answers the request it was sent
 * @returns {object} an OffsetCommit answer refusing the committed partition as a departed member
 */
const unknownMemberAnswer = (protocol) => ({
  throttleTime: 0,
  topics: [
    {
      ...(protocol === 'consumer' ? { topicId: TOPIC_ID } : { topic: TOPIC }),
      partitions: [{ partition: 0, errorCode: UNKNOWN_MEMBER_ID }],
    },
  ],
})
const HEARTBEAT = { classic: 'Heartbeat', consumer: 'ConsumerGroupHeartbeat' }

/**
 * A started consumer whose coordinator reads as disconnected, so every caller that needs it really
 * looks it up, while the first lookup (the heartbeat's) is held on the actual wire.
 */
class HeldLookup {
  /**
   * @param {'classic'|'consumer'} protocol
   * @param {object} [retry] consumer retry options
   * @param {object} [started] `CloseRig#started` options laid over the defaults
   * @param {Promise<unknown>} [ready] settles before the lookup is held
   * @returns {Promise<HeldLookup>} a started consumer with its heartbeat lookup held
   */
  static async open(protocol, retry = {}, started = {}, ready = Promise.resolve()) {
    const rig = await CloseRig.open({ protocol, retry: { retries: 5, ...retry } })
    const lookups = rig.lookup()
    const { consumer } = await rig.started({
      consumer: protocol === 'classic' ? { heartbeatInterval: 50 } : {},
      ...started,
      run: { autoCommit: false, ...started.run },
    })
    await ready
    const { schedule } = rig.cluster
    const lookup = schedule.hold({ api: 'FindCoordinator' })
    lookups.makeStale()
    await lookup.arrived()
    const joins = jest.spyOn(CoordinatorLookup.prototype, 'send')
    return new HeldLookup(rig, consumer, lookup, lookups, joins)
  }

  /**
   * @param {CloseRig} rig
   * @param {object} consumer
   * @param {object} lookup the held FindCoordinator
   * @param {import('./fixtures/closeRig').LookupSwitch} lookups counts the cluster's lookups
   * @param {jest.SpyInstance} joins the membership lookups asked for once the held one was written
   */
  constructor(rig, consumer, lookup, lookups, joins) {
    this.rig = rig
    this.consumer = consumer
    this.lookup = lookup
    this.lookups = lookups
    this.joins = joins
    this.released = false
    this.mark = lookups.calls.length - 1
    this.markFrames = rig.frames('FindCoordinator').length - 1
  }

  /** @returns {number} the lookups the cluster started since the held one, itself included */
  started() {
    return this.lookups.calls.length - this.mark
  }

  /** @returns {number} the fenced callers, commits and leaves, that asked for the coordinator since the hold */
  joined() {
    return this.joins.mock.calls.filter(([, options]) => options?.fence).length
  }

  /** @returns {number} the FindCoordinator frames written since the held one, itself included */
  frames() {
    return this.rig.frames('FindCoordinator').length - this.markFrames
  }

  /**
   * @returns {number} the FindCoordinator frames from the held one, itself included, to the last
   *   OffsetCommit; a classic leave looks the coordinator up again afterwards
   */
  lookupsBeforeLastCommit() {
    const apis = this.rig.cluster.requests().map(({ api }) => api)
    const commit = apis.lastIndexOf('OffsetCommit')
    let lookups = 0
    for (let i = 0; i < commit; i++) if (apis[i] === 'FindCoordinator') lookups++
    return lookups - this.markFrames
  }

  /** @returns {Promise<void>} settles once the held lookup's answer has reached the client */
  answered() {
    return this.lookups.spy.mock.results[this.mark].value.then(
      () => {},
      () => {}
    )
  }

  /** @returns {void} answers the held lookup, once */
  release() {
    if (this.released) return
    this.released = true
    this.lookup.release()
  }

  /**
   * Fails the held lookup, once, with `error` on the wire.
   * @param {Error} error
   * @returns {void}
   */
  fail(error) {
    if (this.released) return
    this.released = true
    this.lookup.fail(error)
  }

  /** @returns {Promise<void>} releases the lookup and disposes the rig */
  async dispose() {
    this.joins.mockRestore()
    this.release()
    await this.rig.dispose()
  }
}

describe.each(['classic', 'consumer'])(
  'Consumer > one coordinator lookup per membership, %s',
  (protocol) => {
    /** @type {HeldLookup} */
    let held
    afterEach(async () => {
      await held?.dispose()
      held = null
    })

    /**
     * Stops the consumer and waits for the stop. A consumer-protocol stop's leave shares the held
     * lookup, its one coordinator lookup, so the lookup is answered first; a classic stop sends no
     * LeaveGroup without a coordinator and finishes while the lookup is still held.
     * @returns {Promise<void>}
     */
    const stopPastHeldLookup = async () => {
      const stopping = held.consumer.stop()
      if (protocol === 'consumer') held.release()
      await stopping
    }

    test('commits made while a heartbeat lookup is held share it instead of starting their own', async () => {
      held = await HeldLookup.open(protocol)
      const commits = [1, 2, 3].map(() => held.consumer.commitOffsets(COMMIT))
      await until(() => held.joined() >= 3, 'the commits joining the held lookup')

      expect([held.started(), held.frames()]).toEqual([1, 1])

      held.release()
      await Promise.all(commits)
      expect(held.rig.frames('OffsetCommit').length).toBeGreaterThanOrEqual(1)
    })

    test('a commit whose deadline expires leaves the others to finish through the one lookup', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate'] })
      try {
        held = await drive(HeldLookup.open(protocol, { maxTotalTime: BOUND_MS }), 'the hold')
        const early = held.consumer.commitOffsets(COMMIT).catch((error) => error)
        await pump(() => held.joined() >= 1, 'the early commit joining the held lookup')
        await jest.advanceTimersByTimeAsync(BOUND_MS - 250)
        const late = held.consumer.commitOffsets(COMMIT)
        await pump(() => held.joined() >= 2, 'the late commit joining the held lookup')

        expect(await drive(early, 'the early commit to expire')).toBeInstanceOf(
          KafkaJSDeliveryTimeout
        )
        expect([held.started(), held.frames()]).toEqual([1, 1])

        held.release()
        await drive(late, 'the late commit')
        expect(held.rig.frames('OffsetCommit').length).toBeGreaterThanOrEqual(1)
      } finally {
        await drive(held?.dispose() ?? Promise.resolve(), 'the rig to dispose')
        held = null
        jest.useRealTimers()
      }
    })

    test('a graceful stop leaves the commits waiting on the held lookup to finish, each under its own fence', async () => {
      const entered = gate()
      const proceed = gate()
      const owner = {}
      const handlerOutcome = []
      let first = true
      held = await HeldLookup.open(
        protocol,
        {},
        {
          delivered: 0,
          run: {
            eachMessage: async () => {
              if (!first) return
              first = false
              entered.resolve()
              await proceed.promise
              handlerOutcome.push(await settle(owner.consumer.commitOffsets(COMMIT)))
            },
          },
        },
        entered.promise
      )
      owner.consumer = held.consumer
      proceed.resolve()
      const outside = held.consumer.commitOffsets(COMMIT)
      await until(() => held.joined() >= 2, 'both commits joining the held lookup')
      // stop() reaches its wait for the busy fetcher, and releases the heartbeat, synchronously.
      const stopping = held.consumer.stop()
      expect(handlerOutcome).toEqual([])

      held.release()
      await Promise.all([stopping, outside])

      expect(handlerOutcome).toEqual(['CONSUMER_STOPPING'])
      expect(held.lookupsBeforeLastCommit()).toBe(1)
      expect(held.rig.frames('OffsetCommit')).toHaveLength(1)
    })

    test('a graceful stop lets a close-callback commit share the held lookup', async () => {
      const owner = {}
      const outcome = []
      held = await HeldLookup.open(
        protocol,
        {},
        {
          run: {
            rebalanceListener: {
              onPartitionsRevoked: async () => {
                if (owner.consumer) outcome.push(await settle(owner.consumer.commitOffsets(COMMIT)))
              },
            },
          },
        }
      )
      owner.consumer = held.consumer
      const outside = held.consumer.commitOffsets(COMMIT)
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      const stopping = held.consumer.stop()
      await until(() => held.joined() >= 2, 'the close-callback commit joining the held lookup')

      held.release()
      await Promise.all([stopping, outside])

      expect(outcome).toEqual(['committed'])
      expect(held.lookupsBeforeLastCommit()).toBe(1)
      expect(held.rig.frames('OffsetCommit')).toHaveLength(2)
    })

    test('a forced close fails a commit waiting on the held lookup and nothing is written after', async () => {
      held = await HeldLookup.open(protocol)
      const commit = held.consumer.commitOffsets(COMMIT).catch((error) => error)
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      await held.consumer.disconnect({ timeout: 0 })
      const framesAtClose = held.rig.cluster.requests().length

      const error = await commit
      expect(error.type).toBe('CONSUMER_STOPPING')
      expect(error.cause).toBeUndefined()
      held.release()
      await held.answered()
      await pause(250)

      const after = held.rig.cluster
        .requests()
        .slice(framesAtClose)
        .map(({ api }) => api)
      expect(
        after.filter((api) => ['OffsetCommit', 'Fetch', HEARTBEAT[protocol]].includes(api))
      ).toEqual([])
      expect(held.rig.frames('OffsetCommit')).toHaveLength(0)
    })

    test('a membership that stopped sends no frame when its held lookup is answered', async () => {
      held = await HeldLookup.open(protocol)
      await stopPastHeldLookup()
      const framesAtStop = held.rig.cluster.requests().length

      held.release()
      await held.answered()
      await pause(250)

      const after = held.rig.cluster
        .requests()
        .slice(framesAtStop)
        .map(({ api }) => api)
      expect(
        after.filter((api) => ['OffsetCommit', 'Fetch', HEARTBEAT[protocol]].includes(api))
      ).toEqual([])
    })

    test('an outside commit admitted before a graceful stop rejects with CONSUMER_STOPPING when its lookup then fails', async () => {
      held = await HeldLookup.open(protocol)
      const outside = held.consumer.commitOffsets(COMMIT).then(
        () => 'committed',
        (error) => error
      )
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      let stopped = false
      const stopping = held.consumer.stop().then(() => (stopped = true))

      // A lookup that lost its connection is retried; the retry is refused, so the lookup fails.
      held.rig.cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: GROUP_AUTHORIZATION_FAILED,
          errorMessage: null,
        })),
      }))
      held.fail(new Error('The scripted lookup failed'))
      const error = await outside
      await stopping

      expect(error.type).toBe('CONSUMER_STOPPING')
      expect(error.cause).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
      expect(stopped).toBe(true)
      expect(held.rig.frames('OffsetCommit')).toHaveLength(0)
    })

    test('an outside commit admitted before a graceful stop resolves when its lookup is answered while the member is still in the group', async () => {
      const entered = gate()
      const proceed = gate()
      held = await HeldLookup.open(
        protocol,
        {},
        {
          delivered: 0,
          run: {
            eachMessage: async () => {
              entered.resolve()
              await proceed.promise
            },
          },
        },
        entered.promise
      )
      const outside = settle(held.consumer.commitOffsets(COMMIT))
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      const stopping = held.consumer.stop()

      held.release()
      const outcome = await outside
      proceed.resolve()
      await stopping

      expect(outcome).toBe('committed')
      const [commit, ...others] = held.rig.frames('OffsetCommit')
      expect(others).toEqual([])
      expect(commit.answeredOrder).toBeGreaterThan(commit.order)
    })

    test('an outside commit admitted before a graceful stop is looked up again and resolves when its lookup loses its connection once', async () => {
      const entered = gate()
      const proceed = gate()
      held = await HeldLookup.open(
        protocol,
        {},
        {
          delivered: 0,
          run: {
            eachMessage: async () => {
              entered.resolve()
              await proceed.promise
            },
          },
        },
        entered.promise
      )
      const outside = settle(held.consumer.commitOffsets(COMMIT))
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      let stopped = false
      const stopping = held.consumer.stop().then(() => (stopped = true))

      held.fail(new Error('The scripted lookup lost its connection'))
      const outcome = await outside
      proceed.resolve()
      await stopping

      expect(outcome).toBe('committed')
      expect(held.lookupsBeforeLastCommit()).toBeGreaterThan(1)
      const [commit, ...others] = held.rig.frames('OffsetCommit')
      expect(others).toEqual([])
      expect(commit.answeredOrder).toBeGreaterThan(commit.order)
      expect(stopped).toBe(true)
    })

    test('an outside commit whose answer ends the membership during a graceful stop keeps that error, not the stopping one', async () => {
      held = await HeldLookup.open(protocol)
      const outside = held.consumer.commitOffsets(COMMIT).catch((error) => error)
      await until(() => held.joined() >= 1, 'the commit joining the held lookup')
      const stopping = held.consumer.stop()
      held.rig.cluster.schedule.once({ api: 'OffsetCommit' }, unknownMemberAnswer(protocol))

      held.release()
      const error = await outside
      await stopping

      expect(error).toBeInstanceOf(KafkaJSCommitFailedError)
      expect(error.type).toBe('UNKNOWN_MEMBER_ID')
      expect(error.cause.type).toBe('UNKNOWN_MEMBER_ID')
      expect(held.rig.frames('OffsetCommit')).toHaveLength(1)
    })

    test('a commit that enters after a graceful stop began rejects with CONSUMER_STOPPING and writes nothing', async () => {
      held = await HeldLookup.open(protocol)
      const stopping = held.consumer.stop()
      const late = held.consumer.commitOffsets(COMMIT).catch((error) => error)

      expect((await late).type).toBe('CONSUMER_STOPPING')
      held.release()
      await stopping
      await held.answered()
      await pause(250)
      expect(held.rig.frames('OffsetCommit')).toHaveLength(0)
    })

    test('a commit after an awaited stop rejects because the run is gone and writes nothing', async () => {
      held = await HeldLookup.open(protocol)
      await stopPastHeldLookup()

      const error = await held.consumer.commitOffsets(COMMIT).catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(
        'Consumer group was not initialized, consumer#run must be called first'
      )
      held.release()
      await held.answered()
      await pause(250)
      expect(held.rig.frames('OffsetCommit')).toHaveLength(0)
    })
  }
)

describe('Consumer > an outside commit admitted before a graceful stop that waits on its lookup, consumer protocol', () => {
  /** @type {HeldLookup} */
  let held
  afterEach(async () => {
    await held?.dispose()
    held = null
  })

  /**
   * Starts the schedule: a commit joins the held lookup, then the stop's leave joins it too, as its
   * one coordinator lookup, and waits there with the commit.
   * @returns {Promise<{ outside: Promise<unknown>, stopping: Promise<void> }>} the commit's outcome,
   *   'committed' or the error, and the stop
   */
  const stopWaitingWithCommit = async () => {
    held = await HeldLookup.open('consumer')
    const leaveLookups = jest.spyOn(ConsumerGroupProtocol.prototype, 'findLeaveCoordinator')
    const outside = held.consumer.commitOffsets(COMMIT).then(
      () => 'committed',
      (error) => error
    )
    await until(() => held.joined() >= 1, 'the commit joining the held lookup')
    const stopping = held.consumer.stop()
    await until(() => leaveLookups.mock.calls.length === 1, 'the leave joining the held lookup')
    leaveLookups.mockRestore()
    return { outside, stopping }
  }

  /** @returns {object[]} the leave heartbeats written, memberEpoch -1 */
  const leaves = () =>
    held.rig.frames('ConsumerGroupHeartbeat').filter(({ fields }) => fields?.memberEpoch === -1)

  test('is acknowledged and resolves once the held lookup answers, and the stop then leaves', async () => {
    const { outside, stopping } = await stopWaitingWithCommit()

    held.release()

    expect(await outside).toBe('committed')
    await stopping
    const [leave, ...otherLeaves] = leaves()
    expect(otherLeaves).toEqual([])
    const [commit, ...others] = held.rig.frames('OffsetCommit')
    expect(others).toEqual([])
    expect(commit.answeredOrder).toBeGreaterThan(commit.order)
    expect(leave.order).toBeGreaterThan(commit.answeredOrder)
  })

  test('rejects with the membership loss once the coordinator has expired the member and refuses it with UNKNOWN_MEMBER_ID', async () => {
    const { outside, stopping } = await stopWaitingWithCommit()
    held.rig.cluster.schedule.once({ api: 'OffsetCommit' }, unknownMemberAnswer('consumer'))

    held.release()
    const error = await outside
    await stopping

    expect(error).toBeInstanceOf(KafkaJSCommitFailedError)
    expect(error.cause.type).toBe('UNKNOWN_MEMBER_ID')
    const [leave, ...otherLeaves] = leaves()
    expect(otherLeaves).toEqual([])
    const [commit, ...others] = held.rig.frames('OffsetCommit')
    expect(others).toEqual([])
    expect(leave.order).toBeGreaterThan(commit.order)
  })
})

describe('Consumer > a consumer-protocol stop whose coordinator lookup fails and is retried', () => {
  const UNSENT = 'Leaving without a heartbeat: no coordinator was found before the close'
  /** @type {CloseRig} */
  let rig
  afterEach(async () => {
    await rig?.dispose()
    rig = null
  })

  /**
   * Starts a consumer-protocol member whose coordinator is then lost and whose next `failures`
   * lookups fail with a retriable error, on the real coordinator registry.
   * @param {number} failures
   * @returns {Promise<{ consumer: object, lookups: object, started: () => number, warnings: () => object[], leaves: () => object[] }>}
   *   the consumer, the lookup switch, the lookups started since the loss, the stop's warnings and
   *   the leave heartbeats written
   */
  const lostCoordinator = async (failures) => {
    const lines = []
    rig = await CloseRig.open({
      protocol: 'consumer',
      retry: { retries: 5 },
      kafka: {
        logLevel: logLevel.WARN,
        logCreator:
          () =>
          ({ label, log }) =>
            lines.push({ label, message: log.message }),
      },
    })
    const lookups = rig.lookup()
    const { consumer } = await rig.started({ run: { autoCommit: false } })
    lookups.makeStale()
    for (let i = 0; i < failures; i++) lookups.failAfter(5)
    const mark = lookups.calls.length
    return {
      consumer,
      lookups,
      started: () => lookups.calls.length - mark,
      warnings: () => lines.filter(({ label, message }) => label === 'WARN' && message === UNSENT),
      leaves: () =>
        rig.frames('ConsumerGroupHeartbeat').filter(({ fields }) => fields?.memberEpoch === -1),
    }
  }

  test('writes the leave once a retry finds the coordinator inside the bound, with no warning', async () => {
    const { consumer, started, warnings, leaves } = await lostCoordinator(2)

    await consumer.stop()

    expect(started()).toBeGreaterThanOrEqual(2)
    expect(leaves()).toHaveLength(1)
    expect(warnings()).toEqual([])
  })

  test('logs exactly one warning and writes no leave when every retry fails', async () => {
    const { consumer, started, warnings, leaves } = await lostCoordinator(12)

    await consumer.stop()

    expect(started()).toBeGreaterThanOrEqual(2)
    expect(leaves()).toEqual([])
    expect(warnings()).toEqual([{ label: 'WARN', message: UNSENT }])
  })
})
