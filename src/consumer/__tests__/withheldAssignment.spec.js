const ConsumerGroup = require('../consumerGroup')
const GroupOwnership = require('../groupOwnership')
const RebalanceCoordinator = require('../rebalanceCoordinator')
const RebalanceHooks = require('../rebalanceHooks')
const OffsetManager = require('../offsetManager')
const Runner = require('../runner')
const Generation = require('../../producer/generation')
const TransactionOffsets = require('../../producer/state/transactionOffsets')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const apiKeys = require('../../protocol/requests/apiKeys')
const {
  KafkaJSProtocolError,
  KafkaJSCommitFailedError,
  KafkaJSRebalanceNotConvergedError,
} = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')
const { isSuperseded } = require('../handlerContext')
const {
  REBALANCE_PATHS,
  isStaleMembershipVerdict,
  learnOwnershipLoss,
  obsoleteOwnership,
  stampGeneration,
  stampOwnership,
} = require('../rebalanceErrorContract')
const {
  events: { COMMIT_OFFSETS },
} = require('../instrumentationEvents')
const { newLogger } = require('testHelpers')
const {
  NODE_ID,
  TOPIC,
  createFetchGroup,
  fetchResponse,
  prepareRecordBatches,
  trackFixtures,
} = require('./fixtures/fetchHarness')
const { createPatternGroup } = require('./fixtures/patternGroup')
const { CloseRig, batchAt, until: waitFor } = require('./fixtures/closeRig')
const { cooperativeSticky, roundRobin } = require('../assigners')
const { MemberAssignment } = require('../assignerProtocol')

const ID_A = '01020304-0506-0708-090a-0b0c0d0e0f10'
const ID_B = '11121314-1516-1718-191a-1b1c1d1e1f20'

const FAKE_TIME = { now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] }

/** @returns {Error} the refusal a withhold is given */
const refusal = () => new Error('assignment refused')

/** @param {number} code @returns {Error} a decoded broker error */
const brokerError = (code) => new KafkaJSProtocolError(createErrorFromCode(code))

/** @returns {Promise<void>} one event-loop turn, without a timer */
const turn = () => new Promise(setImmediate)

/**
 * @param {() => boolean} condition what the schedule waits for
 * @returns {Promise<void>} once it holds, after at most a few hundred turns
 * @throws {Error} when it never holds
 */
const until = async (condition) => {
  for (let turns = 0; turns < 500 && !condition(); turns++) await turn()
  if (!condition()) throw new Error('the schedule never reached its hold point')
}

/** @returns {{promise: Promise<*>, release: Function}} a step held open from outside */
const gate = () => {
  const held = {}
  held.promise = new Promise((resolve) => {
    held.release = resolve
  })
  return held
}

/** @returns {Promise<void>} lets fake time, microtasks and real immediates run */
const drain = async () => {
  for (let n = 0; n < 6; n++) {
    await turn()
    await jest.advanceTimersByTimeAsync(0)
  }
}

/**
 * Holds every Fetch answer, success or failure, until released: a reply that arrives late.
 * @param {object} broker the harness broker
 * @returns {{release: () => void, failNext: (error: Error) => void, pending: () => number}}
 */
const holdFetches = (broker) => {
  const real = broker.fetch.bind(broker)
  const waiting = []
  let failure = null
  jest.spyOn(broker, 'fetch').mockImplementation(async (fields) => {
    const failing = failure
    failure = null
    const response = failing ? null : await real(fields)
    await new Promise((resolve) => waiting.push(resolve))
    if (failing) throw failing
    return response
  })
  return {
    release: () => waiting.splice(0).forEach((resolve) => resolve()),
    failNext: (error) => {
      failure = error
    },
    pending: () => waiting.length,
  }
}

/**
 * @param {number} sessionId the session id the broker answers with
 * @param {(number|object)[]} [partitions] the rows of the reply
 * @returns {Buffer} one scripted Fetch reply
 */
const reply = (sessionId, partitions = []) =>
  fetchResponse(
    partitions.map((entry) =>
      typeof entry === 'number'
        ? { partition: entry, errorCode: 0, records: true }
        : { errorCode: 0, records: true, ...entry }
    ),
    { sessionId, includeTopic: partitions.length > 0 }
  )

/** @param {object} frame a decoded Fetch frame @returns {object} its session fields and rows */
const shape = (frame) => ({
  sessionId: frame.sessionId,
  sessionEpoch: frame.sessionEpoch,
  topics: frame.topics.flatMap(({ partitions }) => partitions.map(({ partition }) => partition)),
  forgotten: frame.forgottenTopics.flatMap(({ partitions }) => partitions),
})

/**
 * A Fetch group with sessions on, every partition committed at offset 5. An offset manager the
 * group builds at an eager install or a withhold evicts its cells from the shared cache and reads
 * them from the coordinator, so the coordinator answers OffsetFetch as a broker holding offset 5
 * for every partition would.
 * @param {object} [options] `createFetchGroup` options
 * @returns {Promise<object>} the harness
 */
const opened = async (options = {}) =>
  answeringOffsetFetch(await createFetchGroup({ fetchSessions: true, position: '5', ...options }))

/**
 * @param {object} h a harness whose coordinator is given the OffsetFetch answer
 * @returns {Promise<object>} the harness
 */
const answeringOffsetFetch = async (h) => {
  const coordinator = await h.cluster.findGroupCoordinator()
  coordinator.offsetFetch = jest.fn(async ({ topics }) => ({
    responses: topics.map(({ topic, partitions }) => ({
      topic,
      partitions: partitions.map(({ partition }) => ({
        partition,
        offset: '5',
        metadata: null,
        errorCode: 0,
      })),
    })),
  }))
  return h
}

/**
 * Applies an assignment through the group's own install path.
 * @param {object} h the harness
 * @param {number[]} partitions the assigned partitions of the topic
 * @param {boolean} [rebuildOffsets=false] eager rebuild instead of a cooperative update
 * @returns {Promise<object>} the apply result
 */
const install = (h, partitions, rebuildOffsets = false) => {
  h.group.partitionsPerSubscribedTopic = h.group.generatePartitionsPerSubscribedTopic()
  return h.group.applyRebalanceResult({ assignment: { [TOPIC]: partitions } }, { rebuildOffsets })
}

/** An eager install: the usable install these tests heal a withhold with. */
const heal = (h, partitions) => install(h, partitions, true)

/** Counts the live registrations made on a fence from now on. */
const trackRegistrations = (fence) => {
  const register = fence.register.bind(fence)
  const tracker = { active: 0 }
  fence.register = (cancel) => {
    tracker.active += 1
    const unregister = register(cancel)
    let done = false
    return () => {
      if (!done) tracker.active -= 1
      done = true
      unregister()
    }
  }
  return tracker
}

let h
beforeAll(() => prepareRecordBatches())
afterEach(() => {
  jest.clearAllTimers()
  jest.useRealTimers()
  h = null
})
// After the hook that restores real timers, so a teardown never runs under fake ones.
trackFixtures()

describe('assignment ownership states', () => {
  test('a withhold keeps the current token and refuses it as assignment-refused with the refusal as cause', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    const cause = refusal()
    ownership.withhold(cause)
    expect(ownership.token()).toBe(token)
    expect(ownership.withheld(token)).toBe(true)
    expect(ownership.lost(token)).toBeNull()
    const refused = ownership.refusal(token)
    expect(refused).toBeInstanceOf(KafkaJSCommitFailedError)
    expect(refused.reason).toBe('assignment-refused')
    expect(refused.cause).toBe(cause)
  })

  test('a loss of a withheld token wins: lost returns the loss and the refusal says membership-lost', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    ownership.withhold(refusal())
    const loss = brokerError(25)
    ownership.lose(loss, token)
    expect(ownership.lost(token)).toBe(loss)
    expect(ownership.withheld(token)).toBe(false)
    expect(ownership.refusal(token)).toMatchObject({ reason: 'membership-lost', cause: loss })
  })

  test('a poll expiry of a withheld token still reports poll-interval-exceeded', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    ownership.withhold(refusal())
    const expiry = Object.assign(new Error('poll expired'), { type: 'POLL_INTERVAL_EXCEEDED' })
    ownership.lose(expiry, token)
    expect(ownership.refusal(token).reason).toBe('poll-interval-exceeded')
  })

  test('an abandoned run is lost for every token, withheld or not', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    ownership.withhold(refusal())
    const fatal = brokerError(82)
    ownership.abandon(fatal, token)
    expect(ownership.lost(token)).toBe(fatal)
    expect(ownership.lost(token + 1)).toBe(fatal)
    expect(ownership.refusal(token).reason).toBe('membership-lost')
  })

  test('a renew after a withhold starts a fresh token; a retained withheld token stays assignment-refused', () => {
    const ownership = new GroupOwnership()
    const retained = ownership.token()
    const release = ownership.retain(retained)
    ownership.withhold(refusal())
    const fresh = ownership.renew()
    expect(fresh).not.toBe(retained)
    expect(ownership.withheld(fresh)).toBe(false)
    expect(ownership.refusal(fresh)).toBeNull()
    expect(ownership.refusal(retained).reason).toBe('assignment-refused')
    release()
    expect(ownership.withheld(retained)).toBe(false)
    expect(ownership.refusal(retained).reason).toBe('stale-assignment')
  })

  test('a retained withheld token is lost once the run is abandoned under a later token', () => {
    const ownership = new GroupOwnership()
    const withheld = ownership.token()
    const release = ownership.retain(withheld)
    ownership.withhold(refusal())
    const fatal = brokerError(82)
    ownership.abandon(fatal, ownership.renew())
    expect(ownership.withheld(withheld)).toBe(false)
    expect(ownership.lost(withheld)).toBe(fatal)
    expect(ownership.refusal(withheld).reason).toBe('membership-lost')
    release()
  })

  test('a withhold of a lost token keeps it lost', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    const loss = brokerError(22)
    ownership.lose(loss, token)
    ownership.withhold(refusal())
    expect(ownership.withheld(token)).toBe(false)
    expect(ownership.refusal(token)).toMatchObject({ reason: 'membership-lost', cause: loss })
  })

  test.each([
    [27, false],
    [82, true],
  ])(
    'a heartbeat answer %i stamped before a withhold is current and classified as before',
    (code, loses) => {
      const ownership = new GroupOwnership({
        isStale: (cause) => isStaleMembershipVerdict({ kind: 'lost', error: cause }, 'classic', 7),
      })
      const token = ownership.token()
      const answer = stampOwnership(stampGeneration(brokerError(code), 6), token)
      ownership.withhold(refusal())
      expect(obsoleteOwnership(ownership, answer)).toBe(false)
      expect(learnOwnershipLoss(ownership, answer, REBALANCE_PATHS.HEARTBEAT, 'classic')).toBe(
        loses
      )
      expect(ownership.refusal(token).reason).toBe(loses ? 'membership-lost' : 'assignment-refused')
    }
  )
})

/**
 * A runner over a group stand-in that carries only methods the real group has: rounds and commits
 * are observed rather than run.
 * @returns {object} runner, group, round spy and cleanup
 */
const buildRunner = () => {
  const ownership = new GroupOwnership()
  const group = {
    groupId: 'group',
    memberId: 'member',
    kind: 'classic',
    groupInstanceId: null,
    ownership,
    groupMembership: {},
    rebalanceTimeout: 60000,
    rebalanceHooks: { retire: jest.fn() },
    forgetMemberId() {
      this.memberId = null
    },
    attach() {},
    getNodeIds: () => [],
    rebalanceProtocol: () => 'eager',
    commitOffsets: jest.fn(async () => {}),
    onMembershipError: jest.fn(),
    discardUncommittedOffsets: jest.fn(),
    heartbeatInterval: () => 1000,
    invokeHook: jest.fn(async () => {}),
    hookIdentity: () => ({}),
    takeListenerFailure: () => null,
  }
  const runner = new Runner({
    consumerGroup: group,
    instrumentationEmitter: new InstrumentationEventEmitter(),
    logger: newLogger(),
    concurrency: 1,
    heartbeatInterval: 1000,
    maxPollInterval: 300000,
    onCrash: jest.fn(),
    retry: { retries: 3, initialRetryTime: 1000 },
  })
  runner.running = true
  const round = jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()
  return {
    runner,
    group,
    round,
    close: () => {
      runner.heartbeatManager.shutdown()
      runner.pollTimer.stop()
      expect(jest.getTimerCount()).toBe(0)
    },
  }
}

describe('loss readers tell a withheld assignment from a lost one', () => {
  let fixture
  beforeEach(() => jest.useFakeTimers(FAKE_TIME))
  afterEach(() => {
    fixture?.close()
    fixture = undefined
  })

  test('a revoked verdict with a withheld token stays a revoked round (withhold driven directly)', async () => {
    fixture = buildRunner()
    fixture.group.ownership.withhold(refusal())
    await fixture.runner.resolveRebalanceVerdict({
      kind: 'revoked',
      reason: 'rebalance-in-progress',
      error: new Error('round'),
    })
    expect(fixture.round).toHaveBeenCalledWith('rebalance-in-progress', 'revoked')
    expect(fixture.group.discardUncommittedOffsets).not.toHaveBeenCalled()
  })

  test('no loss is owed for a withheld token, and one is once it is lost (withhold driven directly)', () => {
    fixture = buildRunner()
    const { ownership } = fixture.group
    ownership.withhold(refusal())
    expect(fixture.runner.rebalanceCoordinator.lossOwed()).toBe(false)
    ownership.lose(brokerError(25), ownership.token())
    expect(fixture.runner.rebalanceCoordinator.lossOwed()).toBe(true)
  })

  test.each([
    [
      'onPartitionsRevoked',
      'withheld through the primitive',
      (ownership) => ownership.withhold(refusal()),
    ],
    ['onPartitionsLost', 'lost', (ownership) => ownership.lose(brokerError(25), 0)],
  ])('the close callback is %s for a token that is %s', async (hook, _, mark) => {
    fixture = buildRunner()
    mark(fixture.group.ownership)
    await fixture.runner.invokeCloseHook({ previous: [{ topic: TOPIC, partitions: [0] }] })
    expect(fixture.group.invokeHook).toHaveBeenCalledTimes(1)
    expect(fixture.group.invokeHook.mock.calls[0][1]).toBe(hook)
  })

  test('an eager preparation reports no loss for a withheld token (withhold driven directly)', async () => {
    fixture = buildRunner()
    jest.spyOn(fixture.runner, 'quiesceRun').mockResolvedValue()
    fixture.group.ownership.withhold(refusal())
    const round = { roundDeadlineAt: Infinity, wait: (work) => work(), guard: () => null }
    await expect(fixture.runner.prepareEagerRound(round)).resolves.toBe(false)
  })

  test('an automatic commit is not attempted while withheld, and the refusal says why (withhold driven directly)', () => {
    fixture = buildRunner()
    fixture.group.ownership.withhold(refusal())
    expect(fixture.runner.autoCommitOffsets(null)).toBeUndefined()
    expect(fixture.group.commitOffsets).not.toHaveBeenCalled()
    expect(fixture.runner.commitRefusal().reason).toBe('assignment-refused')
  })

  test('a heartbeat answer 27 stamped before a withhold is classified and delivered as a revoked round (withhold driven directly)', async () => {
    fixture = buildRunner()
    const { ownership } = fixture.group
    const answer = stampOwnership(brokerError(27), ownership.token())
    ownership.withhold(refusal())
    const verdict = fixture.runner.rebalanceCoordinator.classify(answer, REBALANCE_PATHS.HEARTBEAT)
    expect(verdict).toMatchObject({ kind: 'revoked', reason: 'rebalance-in-progress' })
    await fixture.runner.resolveRebalanceVerdict(verdict)
    expect(fixture.round).toHaveBeenCalledWith('rebalance-in-progress', 'revoked')
    expect(fixture.group.discardUncommittedOffsets).not.toHaveBeenCalled()
    expect(ownership.refusal(ownership.token()).reason).toBe('assignment-refused')
  })

  test('a heartbeat answer 82 stamped before a withhold is classified and delivered as a lost membership (withhold driven directly)', async () => {
    fixture = buildRunner()
    const { ownership } = fixture.group
    const answer = stampOwnership(brokerError(82), ownership.token())
    ownership.withhold(refusal())
    const verdict = fixture.runner.rebalanceCoordinator.classify(answer, REBALANCE_PATHS.HEARTBEAT)
    expect(verdict).toMatchObject({ kind: 'lost', reason: 'lost' })
    await expect(fixture.runner.resolveRebalanceVerdict(verdict)).rejects.toBe(answer)
    expect(fixture.group.discardUncommittedOffsets).toHaveBeenCalledTimes(1)
    expect(fixture.round).not.toHaveBeenCalled()
    expect(ownership.lost(ownership.token())).toBe(answer)
    expect(ownership.refusal(ownership.token()).reason).toBe('membership-lost')
  })

  test('a commit retry after a withhold is refused before the group is asked again (withhold driven directly)', async () => {
    fixture = buildRunner()
    const { group, runner } = fixture
    group.commitOffsets.mockImplementationOnce(async () => {
      group.ownership.withhold(refusal())
      throw brokerError(15)
    })
    const committing = runner
      .commitOffsets({ topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '1' }] }] })
      .catch((error) => error)
    await jest.advanceTimersByTimeAsync(10000)
    const error = await committing
    expect(error).toBeInstanceOf(KafkaJSCommitFailedError)
    expect(error.reason).toBe('assignment-refused')
    expect(group.commitOffsets).toHaveBeenCalledTimes(1)
  })
})

describe('an install after a withhold', () => {
  test('a consumer-protocol install is not refused by a withheld token (withhold driven directly)', async () => {
    h = await opened({ partitions: [0], groupProtocol: 'consumer' })
    const token = h.group.ownership.token()
    h.group.withholdAssignment(refusal())
    await install(h, [0], true)
    expect(h.group.ownership.token()).toBe(token + 1)
    expect(h.group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
  })

  test.each(['classic', 'consumer'])(
    'a %s withhold withdraws through the membership, which is neither told of an assignment nor acknowledges one (withhold driven directly)',
    async (groupProtocol) => {
      h = await opened({ partitions: [0], groupProtocol })
      const membership = h.group.groupMembership
      membership.setOwned([{ topic: TOPIC, partitions: [0] }])
      const withdraw = jest.spyOn(membership, 'withdrawOwned')
      const setOwned = jest.spyOn(membership, 'setOwned')
      const notify = jest.spyOn(membership, 'notifyAssignment')
      h.group.withholdAssignment(refusal())
      expect(withdraw).toHaveBeenCalledTimes(1)
      expect(setOwned).not.toHaveBeenCalled()
      expect(notify).not.toHaveBeenCalled()
      expect(membership.owned()).toEqual([])
      await heal(h, [0])
      expect(setOwned).toHaveBeenCalledWith([{ topic: TOPIC, partitions: [0] }])
    }
  )
})

describe('the fetch authority', () => {
  test('an ordinary install, cooperative or eager, keeps the one open authority', async () => {
    h = await opened({ partitions: [0, 1] })
    const authority = h.group.authority
    expect(authority).toBeInstanceOf(Generation)
    await install(h, [0, 1])
    await install(h, [0])
    await install(h, [0, 1], true)
    expect(h.group.authority).toBe(authority)
    expect(authority.closed).toBe(false)
  })

  test('a withhold closes the authority with its refusal; only the next usable install opens another, kept after that (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    const first = h.group.authority
    const cause = refusal()
    h.group.withholdAssignment(cause)
    expect(first.closed).toBe(true)
    expect(first.error).toBe(cause)
    expect(h.group.authority).toBe(first)
    await heal(h, [0])
    const second = h.group.authority
    expect(second).not.toBe(first)
    expect(second.closed).toBe(false)
    expect(first.closed).toBe(true)
    await install(h, [0])
    expect(h.group.authority).toBe(second)
  })

  test('the authority closes with its run and a new run opens a new one', async () => {
    h = await opened({ partitions: [0] })
    const authority = h.group.authority
    h.group.onStopRequested()
    expect(authority.closed).toBe(true)
    h.group.startIdleWait()
    expect(h.group.authority).not.toBe(authority)
    expect(h.group.authority.closed).toBe(false)
  })

  test('repeated withhold and heal cycles leave one authority registration on the run (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    const tracker = trackRegistrations(h.group.idleWait.fence)
    for (let cycle = 0; cycle < 3; cycle++) {
      h.group.withholdAssignment(refusal())
      await heal(h, [0])
    }
    expect(tracker.active).toBe(1)
  })
})

const STRANDED = 'a Fetch sent under one install, then a cooperative install and a withhold, %s'

describe.each([
  ['without a heal before the reply', false],
  ['with a heal before the reply', true],
])(STRANDED, (_, healFirst) => {
  test('publishes nothing from its reply and resets only its own pending session (withhold driven directly)', async () => {
    h = await opened({ partitions: [0, 1], knownNodes: [0, 1] })
    await install(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)

    const held = holdFetches(h.broker)
    h.setResponse(
      reply(42, [
        { partition: 0, records: false, preferredReadReplica: 1 },
        { partition: 1, errorCode: 1, records: false },
      ])
    )
    const pending = h.group.fetch(NODE_ID)
    await until(() => held.pending() === 1)
    const captured = h.group.authority
    await install(h, [0, 1])
    expect(h.group.authority).toBe(captured)
    h.group.withholdAssignment(refusal())
    expect(captured.closed).toBe(true)
    if (healFirst) await heal(h, [0, 1])
    held.release()
    expect(await pending).toEqual([])

    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]?.[0]).toBeUndefined()
    expect(h.requests().map(({ apiKey }) => apiKey)).not.toContain(apiKeys.ListOffsets)
    expect(h.offsetCommit).not.toHaveBeenCalled()

    h.broker.fetch.mockRestore()
    if (!healFirst) await heal(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const fullRequestsShuffledByTheBroker = (frame) => ({
      ...frame,
      topics: [...frame.topics].sort((a, b) => a - b),
    })
    expect(h.fetchFrames().map(shape).slice(-3).map(fullRequestsShuffledByTheBroker)).toEqual([
      { sessionId: 0, sessionEpoch: 0, topics: [0, 1], forgotten: [] },
      { sessionId: 42, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 42, sessionEpoch: 0, topics: [0, 1], forgotten: [] },
    ])
    expect(h.fetchRequestOffsets()).toEqual(['5', '5'])
    expect(h.findBrokerCalls.at(-1).nodeId).toBe(NODE_ID)
  })
})

describe('a Fetch that crosses a withhold', () => {
  test('a withhold while the reply rows are processed drops the rest and owes the session no reset (withhold driven directly)', async () => {
    h = await opened({ partitions: [0, 1], knownNodes: [0, 1] })
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const hint = gate()
    h.cluster.applyLeaderHint = jest.fn(() => hint.promise)
    h.setResponse(
      reply(42, [
        {
          partition: 0,
          errorCode: 6,
          records: false,
          currentLeader: { leaderId: 1, leaderEpoch: 9 },
        },
        1,
      ])
    )
    const pending = h.group.fetch(NODE_ID)
    await until(() => h.cluster.applyLeaderHint.mock.calls.length === 1)
    h.group.withholdAssignment(refusal())
    hint.release(true)
    expect(await pending).toEqual([])

    await heal(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    expect(h.fetchFrames().map(shape).slice(-2)).toEqual([
      { sessionId: 42, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 42, sessionEpoch: 2, topics: [], forgotten: [] },
    ])
  })

  test("a withhold leaves another node's session untouched (withhold driven directly)", async () => {
    h = await opened({ partitions: [0, 1], partitionLeaders: { 0: 0, 1: 1 }, knownNodes: [0, 1] })
    h.setResponse(reply(11, [0]))
    await h.group.fetch(0)
    h.setResponse(reply(12, [1]))
    await h.group.fetch(1)

    const held = holdFetches(h.broker)
    h.setResponse(reply(11, [0]))
    const pending = h.group.fetch(0)
    await until(() => held.pending() === 1)
    h.group.withholdAssignment(refusal())
    held.release()
    expect(await pending).toEqual([])
    h.broker.fetch.mockRestore()

    await heal(h, [0, 1])
    h.setResponse(reply(12, [1]))
    await h.group.fetch(1)
    h.setResponse(reply(11, [0]))
    await h.group.fetch(0)
    expect(h.fetchFrames().map(shape).slice(-2)).toEqual([
      { sessionId: 12, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 11, sessionEpoch: 0, topics: [0], forgotten: [] },
    ])
  })

  test('a failed answer of a crossing Fetch resets its session and recovers nothing (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    const held = holdFetches(h.broker)
    held.failNext(Object.assign(new Error('not leader'), { type: 'NOT_LEADER_FOR_PARTITION' }))
    const pending = h.group.fetch(NODE_ID)
    await until(() => held.pending() === 1)
    h.group.withholdAssignment(refusal())
    await heal(h, [0])
    held.release()
    expect(await pending).toEqual([])
    expect(h.cluster.refreshMetadata).not.toHaveBeenCalled()
    expect(h.requestRejoin).not.toHaveBeenCalled()

    h.broker.fetch.mockRestore()
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    expect(shape(h.fetchFrames().at(-1))).toEqual({
      sessionId: 42,
      sessionEpoch: 0,
      topics: [0],
      forgotten: [],
    })
  })

  test('a refresh the reply started is bound to the authority, and a withhold during it returns no batch (withhold driven directly)', async () => {
    h = await opened({ partitions: [0, 1] })
    const refresh = gate()
    h.cluster.refreshMetadata = jest.fn(() => refresh.promise)
    const authority = h.group.authority
    h.setResponse(reply(42, [{ partition: 0, errorCode: 6, records: false }, 1]))
    const pending = h.group.fetch(NODE_ID)
    await until(() => h.cluster.refreshMetadata.mock.calls.length === 1)
    expect(h.cluster.refreshMetadata).toHaveBeenCalledWith(
      expect.objectContaining({ fence: authority })
    )
    h.group.withholdAssignment(refusal())
    refresh.release()
    expect(await pending).toEqual([])
  })

  const crossings = [
    [
      'the metadata wait before preparation',
      (group, held, reached) => {
        group.cluster.refreshMetadataIfNecessary = () => {
          reached()
          return held.promise
        }
      },
    ],
    [
      'the seek wait',
      (group, held, reached) => {
        const seek = group.seekOffsets.bind(group)
        group.seekOffsets = async (...args) => {
          reached()
          await held.promise
          return seek(...args)
        }
      },
    ],
    [
      'the validation wait',
      (group, held, reached) => {
        const validate = group.validatePositions.bind(group)
        group.validatePositions = async (...args) => {
          reached()
          await held.promise
          return validate(...args)
        }
      },
    ],
    [
      'the broker lookup',
      (group, held, reached) => {
        const find = group.cluster.findBroker
        group.cluster.findBroker = async (args) => {
          reached()
          await held.promise
          return find(args)
        }
      },
    ],
  ]

  test.each(crossings)(
    'a Fetch crossing %s returns nothing and writes no frame, also after a heal (withhold driven directly)',
    async (_, hold) => {
      h = await opened({ partitions: [0, 1] })
      const held = gate()
      let entered = false
      hold(h.group, held, () => {
        entered = true
      })
      const frames = h.fetchFrames().length
      const pending = h.group.fetch(NODE_ID)
      await until(() => entered)
      h.group.withholdAssignment(refusal())
      await heal(h, [0, 1])
      held.release()
      expect(await pending).toEqual([])
      expect(h.fetchFrames()).toHaveLength(frames)
    }
  )

  test('a request refused by its guard before the write is not written and resets its session (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    const frames = h.fetchFrames().length
    const held = gate()
    let entered = false
    const real = h.broker.fetch.bind(h.broker)
    jest.spyOn(h.broker, 'fetch').mockImplementation(async (fields) => {
      entered = true
      await held.promise
      return real(fields)
    })
    const pending = h.group.fetch(NODE_ID)
    await until(() => entered)
    h.group.withholdAssignment(refusal())
    await heal(h, [0])
    held.release()
    expect(await pending).toEqual([])
    expect(h.fetchFrames()).toHaveLength(frames)

    h.broker.fetch.mockRestore()
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    expect(shape(h.fetchFrames().at(-1))).toEqual({
      sessionId: 42,
      sessionEpoch: 0,
      topics: [0],
      forgotten: [],
    })
  })
})

describe('a pattern discovery that crosses a withhold', () => {
  test.each([
    ['without a heal', false],
    ['with a heal', true],
  ])(
    'a closed Fetch leaves the snapshot it observed to the next live refresh, %s before its refresh settles (withhold driven directly)',
    async (_, healFirst) => {
      const harness = createPatternGroup({
        catalog: { 'orders-1': ID_A },
        group: { groupProtocol: 'consumer' },
      })
      const { group, cluster } = harness
      await harness.refresh()
      const membership = group.groupMembership
      const published = jest.spyOn(membership, 'updateSubscription')

      harness.set('orders-2', ID_B)
      const held = gate()
      let observed = false
      cluster.refreshMetadataIfNecessary.mockImplementationOnce(async (options) => {
        options.onMetadata(harness.metadata())
        observed = true
        await held.promise
      })
      const round = group.fetch(0)
      await until(() => observed)
      group.withholdAssignment(refusal())
      expect(await round).toEqual([])
      if (healFirst) {
        group.partitionsPerSubscribedTopic = group.generatePartitionsPerSubscribedTopic()
        await group.applyRebalanceResult({ assignment: { 'orders-1': [0, 1] } })
        expect(group.authority.closed).toBe(false)
      }
      held.release()
      for (let n = 0; n < 10; n++) await turn()
      expect(published).not.toHaveBeenCalled()
      expect(membership.subscribedTopicNames).not.toContain('orders-2')

      cluster.refreshMetadataIfNecessary.mockImplementationOnce(async () => {})
      if (!healFirst) {
        group.partitionsPerSubscribedTopic = group.generatePartitionsPerSubscribedTopic()
        await group.applyRebalanceResult({ assignment: { 'orders-1': [0, 1] } })
      }
      await group.refreshCluster({ fence: group.authority, ifNecessary: true })
      expect(published).toHaveBeenCalledTimes(1)
      expect(membership.subscribedTopicNames).toEqual(['orders-1', 'orders-2'])
    }
  )
})

describe('fetching while withheld', () => {
  test('a withheld assignment parks every Fetch for its wait time with no preparation and no spin, through routing changes and resumes (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    jest.useFakeTimers(FAKE_TIME)
    h.group.maxWaitTime = 1000
    const prepare = jest.spyOn(h.group, 'prepareFetch')
    const frames = h.fetchFrames().length
    h.group.withholdAssignment(refusal())
    let rounds = 0
    const loop = { running: true }
    const worker = (async () => {
      while (loop.running) {
        rounds += 1
        await h.group.fetch(NODE_ID)
        await turn()
      }
    })()
    for (let step = 0; step < 30; step++) {
      for (let wake = 0; wake < 3; wake++) {
        await jest.advanceTimersByTimeAsync(250)
        h.installRouting()
        h.group.resume([{ topic: TOPIC }])
        for (let n = 0; n < 5; n++) await turn()
      }
      await jest.advanceTimersByTimeAsync(250)
      for (let n = 0; n < 20; n++) await turn()
    }
    expect(rounds).toBeGreaterThanOrEqual(30)
    expect(rounds).toBeLessThanOrEqual(31)
    expect(prepare).not.toHaveBeenCalled()
    expect(h.fetchFrames()).toHaveLength(frames)
    loop.running = false
    h.group.onStopRequested()
    await drain()
    await worker
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a withhold ends an idle Fetch at once and the next Fetch parks without preparing (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    jest.useFakeTimers(FAKE_TIME)
    h.group.maxWaitTime = 5000
    h.group.pause([{ topic: TOPIC }])
    const settledAt = []
    const idle = h.group.fetch(NODE_ID).then(() => settledAt.push(Date.now()))
    await drain()
    expect(jest.getTimerCount()).toBe(1)
    await jest.advanceTimersByTimeAsync(100)
    h.group.withholdAssignment(refusal())
    await drain()
    await idle
    expect(settledAt).toEqual([100])

    const prepare = jest.spyOn(h.group, 'prepareFetch')
    let parked = false
    const next = h.group.fetch(NODE_ID).then(() => {
      parked = true
    })
    await drain()
    expect(parked).toBe(false)
    expect(jest.getTimerCount()).toBe(1)
    expect(prepare).not.toHaveBeenCalled()
    h.group.onStopRequested()
    await drain()
    await next
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a heal wakes a parked Fetch and resumes with fresh acquisitions and the seek made while withheld (withhold driven directly)', async () => {
    h = await opened({ partitions: [0, 1] })
    h.group.maxWaitTime = 60000
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const before = h.group.acquired.get(`${TOPIC}|0`)
    h.group.seek({ topic: TOPIC, partition: 0, offset: '7' })
    h.group.withholdAssignment(refusal())
    expect(before.retired).toBe(true)
    expect(h.group.acquired.size).toBe(0)
    h.group.seek({ topic: TOPIC, partition: 0, offset: '9' })

    jest.useFakeTimers(FAKE_TIME)
    let woke = false
    const parked = h.group.fetch(NODE_ID).then((batches) => {
      woke = true
      return batches
    })
    for (let step = 0; step < 59; step++) {
      await jest.advanceTimersByTimeAsync(1000)
      h.installRouting()
      for (let n = 0; n < 3; n++) await turn()
    }
    expect(woke).toBe(false)
    await heal(h, [0, 1])
    await drain()
    expect(woke).toBe(true)
    expect(await parked).toEqual([])
    jest.useRealTimers()
    expect(h.group.acquired.get(`${TOPIC}|0`)).not.toBe(before)

    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const last = h.fetchFrames().at(-1)
    expect(shape(last)).toEqual({ sessionId: 42, sessionEpoch: 1, topics: [0], forgotten: [] })
    expect(last.topics[0].partitions[0].fetchOffset).toBe('9')
  })

  test('a healed Fetch never joins the leaderless refresh its closed authority started (withhold driven directly)', async () => {
    h = await answeringOffsetFetch(
      await createFetchGroup({
        partitions: [0],
        partitionLeaders: { 0: -1 },
        retry: { initialRetryTime: 0, retries: 0 },
      })
    )
    const options = []
    const releases = []
    h.cluster.refreshMetadata.mockImplementation((given) => {
      options.push(given)
      return new Promise((resolve) => releases.push(resolve))
    })
    const first = h.group.authority
    const round = h.group.fetch(NODE_ID)
    await until(() => options.length === 1)
    expect(options[0]).toMatchObject({ fence: first })
    h.group.withholdAssignment(refusal())
    expect(await round).toEqual([])

    await heal(h, [0])
    const second = h.group.authority
    expect(second).not.toBe(first)
    const next = h.group.fetch(NODE_ID)
    await until(() => options.length === 2)
    expect(options[1]).toMatchObject({ fence: second })
    releases.splice(0).forEach((resolve) => resolve())
    h.group.onStopRequested()
    expect(await next).toEqual([])
  })
})

describe('seeks across a withhold', () => {
  test('a queued seek is dropped by the withhold and the next acquisition starts from the committed offset (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    h.group.seek({ topic: TOPIC, partition: 0, offset: '7' })
    h.group.withholdAssignment(refusal())
    expect(h.group.hasSeekOffset({ topic: TOPIC, partition: 0 })).toBe(false)
    await heal(h, [0])
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    expect(shape(h.fetchFrames().at(-1))).toEqual({
      sessionId: 42,
      sessionEpoch: 1,
      topics: [],
      forgotten: [],
    })
  })

  test('a seek whose commit waits for its coordinator when withheld is never written (withhold driven directly)', async () => {
    h = await opened({ partitions: [0], autoCommit: true })
    const discovery = gate()
    h.offsetManager.coordinator = { isConnected: () => false }
    h.cluster.findGroupCoordinator = jest.fn(() => discovery.promise)
    h.group.seek({ topic: TOPIC, partition: 0, offset: '9' })
    const pending = h.group.fetch(NODE_ID)
    await until(() => h.cluster.findGroupCoordinator.mock.calls.length === 1)
    h.group.withholdAssignment(refusal())
    expect(await pending).toEqual([])
    discovery.release(h.broker)
    for (let n = 0; n < 10; n++) await turn()
    expect(h.offsetCommit).not.toHaveBeenCalled()
  })

  test('a seek whose commit was written before the withhold takes no local effect after a heal (withhold driven directly)', async () => {
    h = await opened({ partitions: [0], autoCommit: true })
    const write = gate()
    h.offsetCommit.mockImplementation(() => write.promise)
    h.group.seek({ topic: TOPIC, partition: 0, offset: '9' })
    const pending = h.group.fetch(NODE_ID)
    await until(() => h.offsetCommit.mock.calls.length === 1)
    h.group.withholdAssignment(refusal())
    expect(await pending).toEqual([])
    await heal(h, [0])
    write.release({ topics: [] })
    for (let n = 0; n < 10; n++) await turn()

    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    expect(h.fetchRequestOffsets()).toEqual(['5'])
    expect(h.group.offsetManager.committedOffsets()[TOPIC][0]).toBe('5')
  })
})

/**
 * A real offset manager and ownership over one held OffsetCommit per call. A new manager evicts
 * its assigned cells from the shared committed cache, so the cell of `t[0]` starts empty and only
 * a recorded commit fills it.
 * @returns {object} manager, ownership, held answers, committed cache, events and losses
 */
const commitSetup = () => {
  const ownership = new GroupOwnership()
  const held = []
  const coordinator = {
    isConnected: () => true,
    offsetCommit: jest.fn(() => new Promise((resolve, reject) => held.push({ resolve, reject }))),
  }
  const committed = {}
  const emitter = new InstrumentationEventEmitter()
  const events = []
  emitter.addListener(COMMIT_OFFSETS, (event) => events.push(event))
  const lost = []
  const manager = new OffsetManager({
    cluster: { committedOffsets: () => committed, topicId: () => undefined },
    coordinator,
    memberAssignment: { t: [0] },
    autoCommit: true,
    topicConfigurations: { t: {} },
    instrumentationEmitter: emitter,
    groupId: 'g',
    generationId: 7,
    memberId: 'm',
    ownership,
    onCommitError: (error) => lost.push(error),
    logger: newLogger(),
  })
  return { manager, ownership, held, coordinator, events, lost }
}

const OFFSETS = { topics: [{ topic: 't', partitions: [{ partition: 0, offset: '1' }] }] }

/**
 * Lets a step run in the gap between the answer and the commit event.
 * @param {object} c the commit setup
 * @param {() => void} step what lands in the gap
 * @returns {void}
 */
const inPublicationGap = (c, step) => {
  const send = c.manager.sendOffsetCommit.bind(c.manager)
  jest.spyOn(c.manager, 'sendOffsetCommit').mockImplementation(async (...args) => {
    const result = await send(...args)
    step()
    return result
  })
}

describe('commits across a withhold', () => {
  test('an explicit commit while withheld is refused before any write (withhold driven directly)', async () => {
    const c = commitSetup()
    c.ownership.withhold(refusal())
    await expect(c.manager.commitOffsets(OFFSETS)).rejects.toMatchObject({
      reason: 'assignment-refused',
    })
    expect(c.coordinator.offsetCommit).not.toHaveBeenCalled()
  })

  test('an automatic commit while withheld resolves and writes nothing (withhold driven directly)', async () => {
    const c = commitSetup()
    c.ownership.withhold(refusal())
    await expect(c.manager.commitOffsets(OFFSETS, { auto: true })).resolves.toBeUndefined()
    expect(c.coordinator.offsetCommit).not.toHaveBeenCalled()
  })

  test('a commit whose coordinator lookup is pending at the withhold is never written (withhold driven directly)', async () => {
    const c = commitSetup()
    const discovery = gate()
    c.manager.coordinator = { isConnected: () => false }
    c.manager.findCoordinator = jest.fn(() => discovery.promise)
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.manager.findCoordinator.mock.calls.length === 1)
    c.ownership.withhold(refusal())
    discovery.release(c.coordinator)
    expect(await sending).toMatchObject({ reason: 'assignment-refused' })
    expect(c.coordinator.offsetCommit).not.toHaveBeenCalled()
  })

  test('a commit written before the withhold and accepted after it is refused, reported to no listener and not cached (withhold driven directly)', async () => {
    const c = commitSetup()
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.held.length === 1)
    c.ownership.withhold(refusal())
    c.held[0].resolve({ topics: [] })
    expect(await sending).toMatchObject({ reason: 'assignment-refused' })
    expect(c.events).toEqual([])
    expect(c.manager.committedOffsets().t[0]).toBeUndefined()
  })

  test('a commit refused by its guard at the final write after a withhold is never written (withhold driven directly)', async () => {
    const c = commitSetup()
    const queued = gate()
    const written = []
    // As the transport does: the request waits in its queue, then the guard is read just before
    // the bytes would be written, and its refusal rejects the request unwritten.
    c.coordinator.offsetCommit.mockImplementation(async (request, options) => {
      await queued.promise
      const refused = options?.guard?.()
      if (refused) throw refused
      written.push(request)
      return { topics: [] }
    })
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.coordinator.offsetCommit.mock.calls.length === 1)
    c.ownership.withhold(refusal())
    queued.release()
    expect(await sending).toMatchObject({ reason: 'assignment-refused' })
    expect(written).toEqual([])
    expect(c.events).toEqual([])
    expect(c.manager.committedOffsets().t[0]).toBeUndefined()
  })

  test.each([22, 25])(
    'a loss %i answered to a commit written before the withhold is learned and the caller still gets assignment-refused (withhold driven directly)',
    async (code) => {
      const c = commitSetup()
      const cause = refusal()
      const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
      await until(() => c.held.length === 1)
      c.ownership.withhold(cause)
      const loss = brokerError(code)
      c.held[0].reject(loss)
      const error = await sending
      expect(error).toBeInstanceOf(KafkaJSCommitFailedError)
      expect(error.reason).toBe('assignment-refused')
      expect(error.cause).toBe(cause)
      expect(c.ownership.lost(c.ownership.token())).toBe(loss)
      expect(c.lost).toEqual([loss])
    }
  )

  test('a withhold after the answer and before the commit event suppresses the event and the cache write (withhold driven directly)', async () => {
    const c = commitSetup()
    inPublicationGap(c, () => c.ownership.withhold(refusal()))
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.held.length === 1)
    c.held[0].resolve({ topics: [] })
    expect(await sending).toMatchObject({ reason: 'assignment-refused' })
    expect(c.events).toEqual([])
    expect(c.manager.committedOffsets().t[0]).toBeUndefined()
  })

  test.each([
    ['a loss', false],
    ['a loss and a usable install', true],
  ])(
    'a withhold, then %s, after the answer and before the commit event report no commit and cache nothing; the caller gets the loss (withhold driven directly)',
    async (_, installs) => {
      const c = commitSetup()
      const loss = brokerError(25)
      inPublicationGap(c, () => {
        const token = c.ownership.token()
        c.ownership.withhold(refusal())
        c.ownership.lose(loss, token)
        if (installs) c.ownership.renew()
      })
      const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
      await until(() => c.held.length === 1)
      c.held[0].resolve({ topics: [] })
      const error = await sending
      expect(error).toMatchObject({ reason: 'membership-lost' })
      expect(error.cause).toBe(loss)
      expect(c.events).toEqual([])
      expect(c.manager.committedOffsets().t[0]).toBeUndefined()
    }
  )
})

/** @returns {object[]} every consumer group whose run connects from now on */
const captureGroups = () => {
  const groups = []
  const connect = ConsumerGroup.prototype.connect
  jest.spyOn(ConsumerGroup.prototype, 'connect').mockImplementation(function (...args) {
    groups.push(this)
    return connect.apply(this, args)
  })
  return groups
}

/**
 * @param {object} group a running consumer group
 * @param {string} apiName the API of the requests counted
 * @returns {number} requests of that API queued unwritten on the coordinator's control connection
 */
const queuedRequests = (group, apiName) => {
  const control = group.coordinator?.connectionPool?.pool?.[0]
  if (control) {
    return control.requestQueue.pending.filter(({ entry }) => entry.apiName === apiName).length
  }
  return Object.values(group.cluster.brokerPool.brokers).reduce(
    (count, broker) =>
      count +
      broker.connectionPool.pool.reduce(
        (sum, connection) =>
          sum +
          connection.requestQueue.pending.filter(({ entry }) => entry.apiName === apiName).length,
        0
      ),
    0
  )
}

describe('requests queued before their write across a withhold', () => {
  let rig = null
  const blockers = []
  afterEach(async () => {
    for (const blocker of blockers.splice(0)) if (blocker.settle) blocker.release()
    jest.restoreAllMocks()
    await rig?.dispose()
    rig = null
  })

  /**
   * Starts a consumer with one request in flight per connection and waits for its first delivery.
   * @param {object} [options] `CloseRig.open` options and `consumer` options
   * @returns {Promise<{consumer: object, group: object, events: object[]}>}
   */
  const running = async ({ consumer: consumerOptions = {}, ...rigOptions } = {}) => {
    const groups = captureGroups()
    rig = await CloseRig.open(rigOptions)
    const consumer = rig.consumer({ maxInFlightRequests: 1, ...consumerOptions })
    const events = []
    consumer.on(consumer.events.COMMIT_OFFSETS, (event) => events.push(event))
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    let delivered = false
    await consumer.run({
      autoCommit: false,
      eachMessage: async () => {
        delivered = true
      },
    })
    await waitFor(() => delivered, 'the first delivery')
    return { consumer, group: groups[0], events }
  }

  /**
   * Holds the answer of the next request of `api`, so the one connection it goes to has no free
   * slot, and starts that request with `start`.
   * @param {string} api the blocking request's API
   * @param {() => Promise<unknown>} start sends it
   * @returns {Promise<{release: () => void, settled: Promise<unknown>}>} once it is on the wire
   */
  const occupy = async (api, start) => {
    const blocker = rig.cluster.schedule.hold({ api })
    blockers.push(blocker)
    const settled = start().catch((error) => error)
    await waitFor(() => blocker.call != null, `the blocking ${api} on the wire`)
    return { release: () => blocker.release(), settled }
  }

  test.each([
    ['is refused unwritten when a withhold comes first', true],
    ['is written when no withhold comes first', false],
  ])('an OffsetCommit queued behind a held heartbeat %s', async (_, withholds) => {
    const { consumer, group, events } = await running()
    const blocker = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const manager = group.offsetManager
    const cached = manager.committedOffsets()[TOPIC]?.[0]
    const lastCommit = manager.lastCommit
    const commit = consumer.commitOffsets([{ topic: TOPIC, partition: 0, offset: '1' }]).then(
      () => 'committed',
      (error) => error
    )
    await waitFor(
      () => queuedRequests(group, 'OffsetCommit') === 1,
      'the commit queued before its write'
    )
    if (withholds) group.withholdAssignment(refusal())
    blocker.release()
    const outcome = await commit
    await blocker.settled

    if (withholds) {
      expect(outcome).toBeInstanceOf(KafkaJSCommitFailedError)
      expect(outcome.reason).toBe('assignment-refused')
      expect(rig.frames('OffsetCommit')).toEqual([])
      expect(events).toEqual([])
      expect(manager.committedOffsets()[TOPIC]?.[0]).toBe(cached)
      expect(manager.lastCommit).toBe(lastCommit)
    } else {
      expect(outcome).toBe('committed')
      expect(rig.frames('OffsetCommit')).toHaveLength(1)
      expect(events).toHaveLength(1)
    }
  })

  test.each([
    ['is written in its place stating none when a withhold comes first', true],
    ['is written in its place omitting the unchanged set when no withhold comes first', false],
  ])(
    'a consumer-protocol heartbeat queued before its write while the member owns partitions %s',
    async (_, withholds) => {
      const { consumer, group } = await running({ protocol: 'consumer' })
      const membership = group.groupMembership
      await waitFor(() => membership.state === 'STABLE', 'a stable member')
      const blocker = await occupy('OffsetCommit', () =>
        consumer.commitOffsets([{ topic: TOPIC, partition: 0, offset: '1' }])
      )
      const before = rig.frames('ConsumerGroupHeartbeat').length
      // The owned set is unchanged since the last heartbeat, so the field was omitted at admission.
      const heartbeat = membership.sendHeartbeat({ guard: () => null }).catch((error) => error)
      await waitFor(
        () => queuedRequests(group, 'ConsumerGroupHeartbeat') > 0,
        'the heartbeat queued before its write'
      )
      if (withholds) group.withholdAssignment(refusal())
      blocker.release()
      expect(await heartbeat).toBe(true)
      await blocker.settled

      const written = rig
        .frames('ConsumerGroupHeartbeat')
        .slice(before)
        .map(({ fields }) => fields.topicPartitions)
      expect(written.length).toBeGreaterThan(0)
      for (const owned of written) {
        if (withholds) expect(owned).toEqual([])
        else expect(owned).toBeNull()
      }
    }
  )

  test.each([
    ['is written in its place claiming none when a withhold comes first', true],
    ['is written with them when no withhold comes first', false],
  ])('a cooperative JoinGroup queued with the owned partitions %s', async (_, withholds) => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    // The join looks its coordinator up first; answered locally, so the JoinGroup itself queues.
    jest.spyOn(membership.coordinatorLookup, 'find').mockResolvedValue(membership.coordinator)
    const blocker = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const before = rig.frames('JoinGroup').length
    const joining = membership.join({ topicsSubscribed: [TOPIC] }).then(
      () => 'joined',
      (error) => error
    )
    await waitFor(
      () => queuedRequests(group, 'JoinGroup') === 1,
      'the JoinGroup queued before its write'
    )
    if (withholds) group.withholdAssignment(refusal())
    blocker.release()
    expect(await joining).toBe('joined')
    await blocker.settled

    // The first JoinGroup written after the blocker is the one queued behind it.
    const written = rig.frames('JoinGroup').slice(before)
    expect(written.length).toBeGreaterThan(0)
    const { metadata } = written[0].fields.groupProtocols[0]
    const subscription = membership.decodeSubscription(Buffer.from(metadata, 'hex'))
    const claimed = (subscription.ownedPartitions ?? []).flatMap(({ partitions }) => partitions)
    expect(claimed).toEqual(withholds ? [] : [0])
  })

  test('a classic assigner that withholds during initial JoinGroup preparation publishes no stale bytes and retries cleanly', async () => {
    let groupRef = null
    let calls = 0
    const reentrantAssigner = (config) => {
      const base = cooperativeSticky(config)
      return {
        ...base,
        protocol(args) {
          calls += 1
          const result = base.protocol(args)
          if (calls === 2 && groupRef) {
            groupRef.withholdAssignment(refusal())
          }
          return result
        },
      }
    }
    const { group } = await running({ consumer: { partitionAssigners: [reentrantAssigner] } })
    groupRef = group
    const membership = group.groupMembership
    jest.spyOn(membership.coordinatorLookup, 'find').mockResolvedValue(membership.coordinator)
    const before = rig.frames('JoinGroup').length

    // First join() sees ownership change during protocol() and throws retriable without writing.
    await expect(membership.join({ topicsSubscribed: [TOPIC] })).rejects.toThrow(
      'owned partitions changed while preparing JoinGroup metadata'
    )
    expect(rig.frames('JoinGroup').slice(before)).toHaveLength(0)

    // Retry prepares fresh empty-ownership metadata and writes it cleanly.
    await membership.join({ topicsSubscribed: [TOPIC] })
    const written = rig.frames('JoinGroup').slice(before)
    expect(written).toHaveLength(1)
    const subscription = membership.decodeSubscription(
      Buffer.from(written[0].fields.groupProtocols[0].metadata, 'hex')
    )
    expect(subscription.ownedPartitions ?? []).toEqual([])
  })

  test('a classic assigner that throws null, re-enters, or mutates its metadata buffer cannot corrupt or wedge a queued JoinGroup', async () => {
    const opaque = Buffer.from([0xca, 0xfe, 0xba, 0xbe])
    let mode = 'normal'
    let protocolCalls = 0
    let getterHits = 0
    let returnedBuf = null
    const customAssigner = (config) => {
      const base = cooperativeSticky(config)
      return {
        ...base,
        name: 'custom-opaque',
        protocol(args) {
          protocolCalls += 1
          if (mode === 'throw-null' && args.ownedPartitions.length === 0) {
            // eslint-disable-next-line no-throw-literal
            throw null
          }
          returnedBuf = Buffer.from(opaque)
          return {
            get name() {
              getterHits += 1
              return 'custom-opaque'
            },
            metadata: returnedBuf,
          }
        },
        async assign({ members, topics }) {
          return members.map(({ memberId }, index) => ({
            memberId,
            memberAssignment: MemberAssignment.encode({
              version: 0,
              assignment: index === 0 ? Object.fromEntries(topics.map((t) => [t, [0]])) : {},
            }),
          }))
        },
      }
    }
    const { group } = await running({ consumer: { partitionAssigners: [customAssigner] } })
    const membership = group.groupMembership
    expect(protocolCalls).toBe(1)
    expect(getterHits).toBe(1)

    // Mutating the buffer returned by protocol() after preparation does not affect wire bytes.
    jest.spyOn(membership.coordinatorLookup, 'find').mockResolvedValue(membership.coordinator)
    const blocker1 = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const before1 = rig.frames('JoinGroup').length
    const join1 = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'first JoinGroup queued')
    returnedBuf.fill(0x00)
    const gettersBeforeWrite = getterHits
    blocker1.release()
    await join1
    await blocker1.settled
    expect(getterHits).toBe(gettersBeforeWrite)
    expect(
      Buffer.from(rig.frames('JoinGroup')[before1].fields.groupProtocols[0].metadata, 'hex')
    ).toEqual(opaque)

    // Withdrawal after the write (no pendingJoin) does not call protocol() again.
    const callsAfterWrite = protocolCalls
    group.withholdAssignment(refusal())
    expect(protocolCalls).toBe(callsAfterWrite)

    // Re-install ownership, then throw null on late empty variant with a throwing warn sink:
    // contained, and selectSubscriptions refuses unwritten with a retriable error.
    await group.applyRebalanceResult({ assignment: { [TOPIC]: [0] } }, { rebuildOffsets: true })
    mode = 'throw-null'
    jest.spyOn(membership.logger, 'warn').mockImplementation(() => {
      throw new Error('warn sink failed')
    })
    const blocker2 = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const before2 = rig.frames('JoinGroup').length
    const join2 = membership.join({ topicsSubscribed: [TOPIC] }).catch((error) => error)
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'second JoinGroup queued')
    expect(() => group.withholdAssignment(refusal())).not.toThrow()
    blocker2.release()
    const err = await join2
    await blocker2.settled
    expect(err.retriable).toBe(true)
    expect(rig.frames('JoinGroup').slice(before2)).toHaveLength(0)
  })

  test('a queued MEMBER_ID_REQUIRED JoinGroup resend keeps FIFO order behind a blocker and states empty ownership after withdrawal', async () => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    jest.spyOn(membership.coordinatorLookup, 'find').mockResolvedValue(membership.coordinator)

    // First JoinGroup answers MEMBER_ID_REQUIRED (code 79) with a new member id.
    let joinHits = 0
    const originalJoin = rig.cluster.answerers.get('JoinGroup')
    let holdSecond = null
    rig.cluster.answer('JoinGroup', async (fields, record) => {
      joinHits += 1
      if (joinHits === 1) {
        return {
          errorCode: 79,
          generationId: -1,
          protocolType: 'consumer',
          protocolName: '',
          leader: '',
          memberId: 'assigned-by-handshake',
          members: [],
        }
      }
      return originalJoin(fields, record)
    })

    // Occupy the control connection right before the resend so JoinGroup #2 queues behind a
    // blocker with an identifiable Metadata survivor behind it.
    let blocker = null
    let survivor = null
    const originalKeep = membership.keepPendingMemberId.bind(membership)
    jest.spyOn(membership, 'keepPendingMemberId').mockImplementationOnce((assigned, rev) => {
      originalKeep(assigned, rev)
      holdSecond = rig.hold('Metadata')
      blocker = membership.coordinator.metadata([TOPIC]).catch(() => {})
    })

    const before = rig.frames('JoinGroup').length
    const joining = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => holdSecond && holdSecond.hits === 1, 'Metadata blocker in flight')
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'JoinGroup resend queued')
    survivor = membership.coordinator.metadata([TOPIC]).catch(() => {})
    await waitFor(() => queuedRequests(group, 'Metadata') === 1, 'Metadata survivor queued')

    // Withdraw while the MEMBER_ID_REQUIRED resend waits in the queue.
    group.withholdAssignment(refusal())
    holdSecond.release()
    await joining
    await Promise.all([blocker, survivor])

    const joins = rig.frames('JoinGroup').slice(before)
    expect(joins).toHaveLength(2)
    expect(joins[1].fields.memberId).toBe('assigned-by-handshake')
    const sub2 = membership.decodeSubscription(
      Buffer.from(joins[1].fields.groupProtocols[0].metadata, 'hex')
    )
    expect(sub2.ownedPartitions ?? []).toEqual([])
  })
})

describe('a withdrawal during a rebalance round', () => {
  let rig = null
  afterEach(async () => {
    jest.restoreAllMocks()
    await rig?.dispose()
    rig = null
  })

  /**
   * A classic consumer whose first round runs through `withholdAt`, and what that round published.
   * @param {(context: object) => void} arrange registers the withholding point; `context` holds
   *   `withhold()`, the consumer, the captured groups, and the listener the run gets
   * @param {object} [consumerOptions] consumer options
   * @returns {Promise<object>} the context, with `started` (the run's promise) and the counters
   */
  const firstRound = async (arrange, consumerOptions = {}) => {
    const groups = captureGroups()
    rig = await CloseRig.open()
    const consumer = rig.consumer(consumerOptions)
    const seen = { assigned: [], revoked: [], joins: 0, hooks: 0, delivered: 0 }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.PARTITIONS_REVOKED, ({ payload }) => seen.revoked.push(payload))
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    const context = {
      consumer,
      groups,
      seen,
      withhold: () => groups[0].withholdAssignment(refusal()),
      listener: {
        onPartitionsAssigned: async () => {
          seen.hooks += 1
        },
      },
    }
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    arrange(context)
    context.started = consumer.run({
      autoCommit: false,
      rebalanceListener: context.listener,
      eachMessage: async () => {
        seen.delivered += 1
      },
    })
    return context
  }

  test('an assigned callback scheduled before a withdrawal does not start after it', async () => {
    const hook = jest.fn(async () => {})
    const hooks = new RebalanceHooks(
      { onPartitionsAssigned: hook },
      { isCurrent: () => true, onExpire: jest.fn() }
    )
    let withdrawn = false
    const invocation = hooks.invoke(
      'onPartitionsAssigned',
      { partitions: [] },
      {
        deadlineAt: performance.now() + 60000,
        identity: { run: {}, round: {}, membership: 0, acquisitions: [] },
        skip: () => withdrawn,
      }
    )
    withdrawn = true
    await invocation
    expect(hook).not.toHaveBeenCalled()
  })

  test('a withdrawal before the install leaves the round no gain, no assigned callback and no join event, then heals automatically', async () => {
    let held
    const context = await firstRound(() => {
      held = rig.hold('SyncGroup')
    })
    await waitFor(() => held.hits === 1, 'the SyncGroup on the wire')
    context.withhold()
    held.release()
    await context.started

    const group = context.groups[0]
    // Automatic classic recovery runs a follow-up round without any injected verdict and heals.
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(rig.frames('SyncGroup').length).toBeGreaterThanOrEqual(2)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.groupMembership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.hooks).toBe(1)
    expect(group.authority.closed).toBe(false)
  })

  test('a withdrawal in the PARTITIONS_ASSIGNED listener stops the assigned callback and the join event, and heals automatically', async () => {
    const context = await firstRound(({ consumer, withhold }) => {
      const once = consumer.on(consumer.events.PARTITIONS_ASSIGNED, () => {
        once()
        withhold()
      })
    })
    await context.started
    const group = context.groups[0]
    // Round 1 emitted PARTITIONS_ASSIGNED, withdrew (skipping hook & GROUP_JOIN), then healed automatically.
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(context.seen.assigned).toHaveLength(2)
    expect(context.seen.hooks).toBe(1)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
  })

  test('a withdrawal inside the assigned callback stops the join event and heals automatically', async () => {
    let first = true
    const context = await firstRound((ctx) => {
      ctx.listener.onPartitionsAssigned = async () => {
        ctx.seen.hooks += 1
        if (first) {
          first = false
          ctx.withhold()
        }
      }
    })
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(context.seen.hooks).toBe(2)
    expect(context.seen.assigned).toHaveLength(2)
    expect(context.groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
  })

  test('a withdrawal in the GROUP_JOIN listener suppresses the joined log', async () => {
    let info = null
    let first = true
    const context = await firstRound(({ consumer, groups, withhold }) => {
      consumer.on(consumer.events.GROUP_JOIN, () => {
        if (!first) return
        first = false
        info = jest.spyOn(groups[0].rebalanceCoordinator.logger, 'info')
        withhold()
      })
    })
    await context.started
    await waitFor(() => context.seen.joins >= 1, 'the join event')
    expect(info).not.toBeNull()
    expect(
      info.mock.calls.filter(([msg]) => msg === 'Consumer has joined the group').length
    ).toBeLessThan(context.seen.joins)
  })

  test('a withdrawal in the PARTITIONS_REVOKED listener of a round that revokes and gains publishes no gain before healing', async () => {
    const context = await firstRound(() => {})
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the first round')
    const { consumer, groups, withhold, seen } = context
    let observedRevoked = false
    const once = consumer.on(consumer.events.PARTITIONS_REVOKED, () => {
      once()
      observedRevoked = true
      withhold()
    })
    groups[0].rebalanceCoordinator.requestRejoin({
      kind: 'revoked',
      reason: 'rebalance-in-progress',
      error: new Error('rejoin'),
    })
    await waitFor(() => observedRevoked && seen.joins === 2, 'the revoked round and healing round')
    expect(seen.revoked.length).toBeGreaterThanOrEqual(1)
    expect(seen.hooks).toBe(2)
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
  })

  test('an assigner whose onAssignment withholds stops the install before the next assigner and the owned set, then heals', async () => {
    const notified = []
    let withheldOnce = false
    const named = (name, onAssignment) => (config) => ({
      ...roundRobin(config),
      name,
      onAssignment,
    })
    let withhold = null
    const context = await firstRound(
      (ctx) => {
        withhold = ctx.withhold
      },
      {
        // A null assignment is the state clear of a stop, not an install.
        partitionAssigners: [
          named('WithholdingAssigner', (assignment) => {
            if (!assignment) return
            notified.push('withholding')
            if (!withheldOnce) {
              withheldOnce = true
              withhold()
            }
          }),
          named('RecordingAssigner', (assignment) => {
            if (assignment) notified.push('recording')
          }),
        ],
      }
    )
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')

    const group = context.groups[0]
    // Round 1 stopped after 'withholding' (skipping 'recording'); round 2 notified both.
    expect(notified).toEqual(['withholding', 'withholding', 'recording'])
    expect(group.groupMembership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
  })

  test('a one-shot withdrawal in eager onPartitionsRevoked aborts the round and heals automatically with successful heartbeats', async () => {
    let first = true
    const context = await firstRound((ctx) => {
      ctx.listener.onPartitionsRevoked = async () => {
        if (first) {
          first = false
          ctx.withhold()
        }
      }
    })
    await context.started
    const group = context.groups[0]
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(rig.frames('SyncGroup').length).toBeGreaterThanOrEqual(2)
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.hooks).toBe(1)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
  })

  test('a one-shot withdrawal in cooperative release aborts the round and heals automatically with successful heartbeats', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ partitions: 2 })
    const consumer = rig.consumer({ partitionAssigners: [cooperativeSticky] })
    const seen = { assigned: [], revoked: [], joins: 0, hooks: 0 }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.PARTITIONS_REVOKED, ({ payload }) => seen.revoked.push(payload))
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    let withdrewInRelease = false
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      autoCommit: false,
      rebalanceListener: {
        onPartitionsRevoked: async () => {
          if (!withdrewInRelease) {
            withdrewInRelease = true
            groups[0].withholdAssignment(refusal())
          }
        },
        onPartitionsAssigned: async () => {
          seen.hooks += 1
        },
      },
      eachMessage: async () => {},
    })
    await waitFor(() => seen.joins === 1, 'initial cooperative join')

    // Trigger a cooperative revoke of partition 1 by shrinking the leader's assignment once.
    const origAssign = groups[0].groupMembership.assigners[0].assign.bind(
      groups[0].groupMembership.assigners[0]
    )
    let shrunk = false
    jest
      .spyOn(groups[0].groupMembership.assigners[0], 'assign')
      .mockImplementation(async (args) => {
        const result = await origAssign(args)
        if (!shrunk) {
          shrunk = true
          return result.map((entry) => ({
            ...entry,
            memberAssignment: MemberAssignment.encode({
              version: 0,
              assignment: { [TOPIC]: [0] },
            }),
          }))
        }
        return result
      })
    groups[0].rebalanceCoordinator.requestRejoin({
      kind: 'revoked',
      reason: 'rebalance-in-progress',
      error: new Error('rejoin'),
    })
    await waitFor(() => withdrewInRelease && seen.joins >= 2, 'cooperative revoke and heal')
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])
    expect(groups[0].authority.closed).toBe(false)
  })

  test('repeated classic withdrawals pace follow-ups and stop at the convergence bound without a hot loop', async () => {
    jest.useFakeTimers(FAKE_TIME)
    try {
      const ownership = new GroupOwnership()
      let joins = 0
      const group = {
        groupId: 'bounded-group',
        memberId: 'm1',
        generationId: 1,
        leaderId: 'm1',
        groupProtocol: 'RoundRobinAssigner',
        kind: 'classic',
        ownership,
        isLeader: () => true,
        rebalanceProtocol: () => 'eager',
        assigned: () => [],
        forgetOwnedPartitions: jest.fn(),
        clearStaleAssignmentPending: jest.fn(),
        heartbeatInterval: () => 500,
        joinAndSync: jest.fn(async () => {
          joins += 1
          return { assignment: { [TOPIC]: [0] } }
        }),
        applyRebalanceResult: jest.fn(async () => {
          ownership.withhold(refusal())
          return { aborted: true, assignment: [], added: [], revoked: [] }
        }),
        beginRebalanceRound: () => ({
          withholdSeq: ownership.withholdSeq,
          guard: () => null,
          wait: (work) => work(),
          retire: jest.fn(),
        }),
      }
      const coordinator = new RebalanceCoordinator({
        runner: { stopRequested: false, onCrash: jest.fn() },
        consumerGroup: group,
        fetchManager: { start: jest.fn(), stop: jest.fn(async () => {}) },
        heartbeatManager: { ensureStarted: jest.fn(), stop: jest.fn() },
        pollTimer: { reset: jest.fn() },
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: newLogger(),
        groupId: 'bounded-group',
      })

      const chain = coordinator.runRound(null, 'initial').catch((error) => error)
      await jest.advanceTimersByTimeAsync(0)
      // Paced: only round 1 has run before the 500 ms yield elapses (no hot loop).
      expect(joins).toBe(1)

      await jest.advanceTimersByTimeAsync(500 * 25)
      const outcome = await chain
      expect(outcome).toBeInstanceOf(KafkaJSRebalanceNotConvergedError)
      expect(joins).toBe(20)
    } finally {
      jest.useRealTimers()
    }
  })
})

describe('what a withhold leaves to a running handler', () => {
  let rig = null
  afterEach(async () => {
    jest.restoreAllMocks()
    await rig?.dispose()
    rig = null
  })

  test('a running handler reads an empty uncommittedOffsets() after a withhold and its commit is refused unwritten (withhold driven directly)', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open()
    const consumer = rig.consumer()
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    const entered = gate()
    const proceed = gate()
    const seen = {}
    await consumer.run({
      autoCommit: false,
      eachBatch: async ({ batch, resolveOffset, uncommittedOffsets }) => {
        if (seen.before) return
        resolveOffset(batch.messages[0].offset)
        seen.before = uncommittedOffsets()
        entered.release()
        await proceed.promise
        seen.after = uncommittedOffsets()
        seen.commit = await consumer
          .commitOffsets([{ topic: TOPIC, partition: 0, offset: '1' }])
          .then(
            () => 'committed',
            (error) => error
          )
      },
    })
    await entered.promise
    groups[0].withholdAssignment(refusal())
    proceed.release()
    await until(() => seen.commit !== undefined)

    expect(seen.before.topics).toHaveLength(1)
    expect(seen.after).toEqual({ topics: [] })
    expect(seen.commit).toBeInstanceOf(KafkaJSCommitFailedError)
    expect(seen.commit.reason).toBe('assignment-refused')
    expect(rig.frames('OffsetCommit')).toEqual([])
  })

  test('the runner delivers no batch of a Fetch answered before a withhold once the withhold lands (withhold driven directly)', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ partitions: 2, log: { '1|0': await batchAt(0) } })
    const consumer = rig.consumer()
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    const entered = gate()
    const proceed = gate()
    const delivered = []
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition }) => {
        delivered.push(partition)
        if (delivered.length > 1) return
        entered.release()
        await proceed.promise
      },
    })
    await entered.promise
    groups[0].withholdAssignment(refusal())
    proceed.release()
    for (let n = 0; n < 50; n++) await turn()

    // Both partitions had a record at offset 0 in the first Fetch, so the other batch was queued.
    const [first] = rig.frames('Fetch')
    expect(first.fields.topics[0].partitions.map(({ fetchOffset }) => String(fetchOffset))).toEqual(
      ['0', '0']
    )
    expect(delivered).toHaveLength(1)
  })

  test('uncommittedOffsets() read after a withhold is an empty set (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    h.setResponse(reply(42, [0]))
    await h.group.fetch(NODE_ID)
    const old = h.group.offsetManager
    h.group.resolveOffset({ topic: TOPIC, partition: 0, offset: '5' })
    expect(h.group.uncommittedOffsets().topics).toHaveLength(1)
    h.group.withholdAssignment(refusal())
    expect(h.group.offsetManager).not.toBe(old)
    expect(h.group.uncommittedOffsets()).toEqual({ topics: [] })
  })

  test('a batch fetched before a withhold is superseded for delivery and as a transaction input (withhold driven directly)', async () => {
    h = await opened({ partitions: [0] })
    h.setResponse(reply(42, [0]))
    const [batch] = await h.group.fetch(NODE_ID)
    const offsets = new TransactionOffsets({ error: jest.fn() })
    offsets.enlist(batch.acquisition, batch.acquireClock)
    expect(offsets.supersededInput()).toBeNull()
    h.group.withholdAssignment(refusal())
    expect(isSuperseded(batch)).toBe(true)
    expect(h.group.isAssigned(TOPIC, 0)).toBe(false)
    expect(offsets.supersededInput()).toEqual({
      acquisition: batch.acquisition,
      acquireClock: batch.acquireClock,
    })
    offsets.release()
  })
})

describe('ordinary installs, losses and commits stay as they were', () => {
  test('a cooperative install while a Fetch is on the wire keeps its reply and continues its session', async () => {
    h = await opened({ partitions: [0, 1] })
    await install(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const held = holdFetches(h.broker)
    h.setResponse(reply(42, [0, 1]))
    const pending = h.group.fetch(NODE_ID)
    await until(() => held.pending() === 1)
    await install(h, [0, 1])
    held.release()
    expect((await pending).map(({ partition }) => partition)).toEqual([0, 1])
    h.broker.fetch.mockRestore()
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    expect(h.fetchFrames().map(shape).slice(-2)).toEqual([
      { sessionId: 42, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 42, sessionEpoch: 2, topics: [], forgotten: [] },
    ])
  })

  test('an eager install while a Fetch is on the wire continues its session', async () => {
    h = await opened({ partitions: [0, 1] })
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const held = holdFetches(h.broker)
    h.setResponse(reply(42, [0, 1]))
    const pending = h.group.fetch(NODE_ID)
    await until(() => held.pending() === 1)
    await install(h, [0, 1], true)
    held.release()
    await pending
    h.broker.fetch.mockRestore()
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    expect(h.fetchFrames().map(shape).slice(-2)).toEqual([
      { sessionId: 42, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 42, sessionEpoch: 2, topics: [], forgotten: [] },
    ])
  })

  test('a cooperative install that keeps a partition keeps its transaction input standing', async () => {
    h = await opened({ partitions: [0, 1] })
    await install(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    const [batch] = await h.group.fetch(NODE_ID)
    const offsets = new TransactionOffsets({ error: jest.fn() })
    offsets.enlist(batch.acquisition, batch.acquireClock)
    await install(h, [0, 1])
    expect(offsets.supersededInput()).toBeNull()
    expect(isSuperseded(batch)).toBe(false)
    offsets.release()
  })

  test('a loss refuses its token as membership-lost and a renew makes it stale', () => {
    const ownership = new GroupOwnership()
    const token = ownership.token()
    const loss = brokerError(22)
    ownership.lose(loss, token)
    expect(ownership.refusal(token)).toMatchObject({ reason: 'membership-lost', cause: loss })
    const fresh = ownership.renew()
    expect(ownership.refusal(fresh)).toBeNull()
    expect(ownership.refusal(token).reason).toBe('stale-assignment')
  })

  test('an accepted commit is reported once and cached', async () => {
    const c = commitSetup()
    const sending = c.manager.commitOffsets(OFFSETS)
    await until(() => c.held.length === 1)
    c.held[0].resolve({ topics: [] })
    await expect(sending).resolves.toBeUndefined()
    expect(c.events).toHaveLength(1)
    expect(c.manager.committedOffsets().t[0]).toBe('1')
  })

  test('a loss learned after the answer and before the commit event still reports the commit and caches nothing', async () => {
    const c = commitSetup()
    inPublicationGap(c, () => c.ownership.lose(brokerError(25), c.ownership.token()))
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.held.length === 1)
    c.held[0].resolve({ topics: [] })
    expect(await sending).toMatchObject({ reason: 'membership-lost' })
    expect(c.events).toHaveLength(1)
    expect(c.manager.committedOffsets().t[0]).toBeUndefined()
  })
})
