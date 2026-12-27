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
  sentGeneration,
  stampGeneration,
  stampOwnership,
} = require('../rebalanceErrorContract')
const {
  events: { COMMIT_OFFSETS },
} = require('../instrumentationEvents')
const { newLogger } = require('testHelpers')
const { withGroupCoordinator } = require('../../../testHelpers/coordinatorLeases')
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
const { MemberAssignment, MemberMetadata } = require('../assignerProtocol')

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
    // The withhold lands inside the answer's hint publication, before any row is handled.
    h.cluster.publishLeaderHints.mockImplementationOnce(() => {
      h.group.withholdAssignment(refusal())
      return 1
    })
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
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.cluster.publishLeaderHints).toHaveBeenCalledTimes(1)

    await heal(h, [0, 1])
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    expect(h.fetchFrames().map(shape).slice(-2)).toEqual([
      { sessionId: 42, sessionEpoch: 1, topics: [], forgotten: [] },
      { sessionId: 42, sessionEpoch: 2, topics: [], forgotten: [] },
    ])
  })

  test('a leader-hint publication that throws is logged at debug and the rest of the answer is still served', async () => {
    h = await opened({ partitions: [0, 1], knownNodes: [0, 1] })
    h.setResponse(reply(42, [0, 1]))
    await h.group.fetch(NODE_ID)
    const debug = jest.spyOn(h.group.logger, 'debug')
    h.cluster.publishLeaderHints.mockImplementationOnce(() => {
      throw new Error('publication failed')
    })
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

    const batches = await h.group.fetch(NODE_ID)

    expect(h.cluster.publishLeaderHints).toHaveBeenCalledTimes(1)
    expect(debug).toHaveBeenCalledWith('Best-effort leader hint publication failed', {
      groupId: h.group.groupId,
      error: 'publication failed',
    })
    expect(batches).toHaveLength(1)
    expect(batches[0]).toMatchObject({ partition: 1 })
  })

  test('a withhold from the UNKNOWN_LEADER_EPOCH warning sink leaves cluster leader epoch untouched, skips sibling rows, and recovers after a usable install', async () => {
    h = await opened({ partitions: [0, 1], knownNodes: [0, 1], liveRouting: true, leaderEpoch: 7 })
    expect(h.cluster.leaderEpoch(TOPIC, 0)).toBe(7)
    const warn = jest.spyOn(h.group.logger, 'warn').mockImplementation((message) => {
      if (message.includes('forgetting it')) h.group.withholdAssignment(refusal())
    })
    h.setResponse(
      reply(42, [
        { partition: 0, errorCode: 75, records: false },
        { partition: 1, records: false, preferredReadReplica: 1 },
      ])
    )
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.cluster.forgetLeaderEpoch).not.toHaveBeenCalled()
    expect(h.cluster.leaderEpoch(TOPIC, 0)).toBe(7)
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]?.[1]).toBeUndefined()

    warn.mockRestore()
    await heal(h, [0, 1])
    h.setResponse(reply(42, [{ partition: 0, errorCode: 75, records: false }]))
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.cluster.forgetLeaderEpoch).toHaveBeenCalledTimes(1)
    expect(h.cluster.leaderEpoch(TOPIC, 0)).toBe(-1)
  })

  test('a withhold from the stale-assignment or unknown-topic warning sink suppresses resync and preferred-replica state until a usable install', async () => {
    h = await opened({ partitions: [0], knownNodes: [0, 1] })
    const requestResync = jest.spyOn(h.group, 'requestResync')
    const warn = jest.spyOn(h.group.logger, 'warn').mockImplementation((message) => {
      if (message.includes('resync group') || message.includes('unknown topic id')) {
        h.group.withholdAssignment(refusal())
      }
    })

    const stale = Object.assign(new Error('stale assignment'), {
      name: 'KafkaJSStaleTopicMetadataAssignment',
      topic: TOPIC,
      unknownPartitions: [0],
    })
    await expect(h.group.recoverFromFetch(stale, h.group.authority)).rejects.toThrow(
      'assignment refused'
    )
    expect(requestResync).not.toHaveBeenCalled()

    await heal(h, [0])
    jest.spyOn(h.broker, 'fetch').mockResolvedValueOnce({
      errorCode: 0,
      sessionId: 0,
      responses: [
        { topicName: null, topicId: ID_B, partitions: [] },
        {
          topicName: TOPIC,
          topicId: ID_A,
          partitions: [{ partition: 0, errorCode: 0, messages: [], preferredReadReplica: 1 }],
        },
      ],
    })
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]).toBeUndefined()
    expect(h.cluster.refreshMetadata).not.toHaveBeenCalled()

    warn.mockRestore()
    await heal(h, [0])
    await h.group.recoverFromFetch(stale, h.group.authority)
    expect(requestResync).toHaveBeenCalledTimes(1)

    jest.spyOn(h.broker, 'fetch').mockResolvedValueOnce({
      errorCode: 0,
      sessionId: 0,
      responses: [{ topicName: null, topicId: ID_B, partitions: [] }],
    })
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
  })

  test('a withhold from the untracked unknown-topic warning sink skips sibling preferred-replica state and refresh until a usable install', async () => {
    h = await opened({ partitions: [0], knownNodes: [0, 1], fetchSessions: false })
    const unknownWithSibling = () => ({
      errorCode: 0,
      sessionId: 0,
      responses: [
        { topicName: null, topicId: ID_B, partitions: [] },
        {
          topicName: TOPIC,
          topicId: ID_A,
          partitions: [
            {
              partition: 0,
              errorCode: 0,
              highWatermark: '5',
              messages: [],
              preferredReadReplica: 1,
            },
          ],
        },
      ],
    })
    const warn = jest.spyOn(h.group.logger, 'warn').mockImplementation((message) => {
      if (message.includes('unknown topic id')) h.group.withholdAssignment(refusal())
    })
    jest.spyOn(h.broker, 'fetch').mockResolvedValueOnce(unknownWithSibling())
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]).toBeUndefined()
    expect(h.cluster.refreshMetadata).not.toHaveBeenCalled()
    warn.mockRestore()

    await heal(h, [0])
    const routingChanged = jest.spyOn(h.group, 'routingChanged')
    let versionAfterWithhold
    let callsAfterWithhold
    const info = jest.spyOn(h.group.logger, 'info').mockImplementation((message) => {
      if (message.includes('Preferred read replica')) {
        h.group.withholdAssignment(refusal())
        versionAfterWithhold = h.group.routingVersion
        callsAfterWithhold = routingChanged.mock.calls.length
      }
    })
    jest.spyOn(h.broker, 'fetch').mockResolvedValueOnce({
      errorCode: 0,
      sessionId: 0,
      responses: [
        {
          topicName: TOPIC,
          topicId: ID_A,
          partitions: [
            {
              partition: 0,
              errorCode: 0,
              highWatermark: '5',
              messages: [],
              preferredReadReplica: 1,
            },
          ],
        },
      ],
    })
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.routingVersion).toBe(versionAfterWithhold)
    expect(routingChanged).toHaveBeenCalledTimes(callsAfterWithhold)
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]?.[0]).toBeUndefined()
    info.mockRestore()
    routingChanged.mockRestore()

    await heal(h, [0])
    jest.spyOn(h.broker, 'fetch').mockResolvedValueOnce(unknownWithSibling())
    expect(await h.group.fetch(NODE_ID)).toHaveLength(1)
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC][0].nodeId).toBe(1)
    expect(h.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
  })

  test('a withhold from the follower-fallback log sink stops routing publication until a usable install', async () => {
    h = await opened({ partitions: [0], knownNodes: [0, 1] })
    h.group.preferredReadReplicasPerTopicPartition[TOPIC] = {
      0: { nodeId: 1, expireAt: performance.now() + 60000 },
    }
    const routingChanged = jest.spyOn(h.group, 'routingChanged')
    let versionAfterWithhold
    let callsAfterWithhold
    const info = jest.spyOn(h.group.logger, 'info').mockImplementation((message) => {
      if (message.includes('fetching from follower')) {
        h.group.withholdAssignment(refusal())
        versionAfterWithhold = h.group.routingVersion
        callsAfterWithhold = routingChanged.mock.calls.length
      }
    })

    await expect(
      h.group.recoverFromOffsetOutOfRange(
        { topic: TOPIC, partition: 0, offset: '5' },
        h.group.authority
      )
    ).rejects.toThrow('assignment refused')
    expect(h.group.routingVersion).toBe(versionAfterWithhold)
    expect(routingChanged).toHaveBeenCalledTimes(callsAfterWithhold)
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]).toBeUndefined()

    info.mockRestore()
    await heal(h, [0])
    h.group.preferredReadReplicasPerTopicPartition[TOPIC] = {
      0: { nodeId: 1, expireAt: performance.now() + 60000 },
    }
    const beforeFallback = h.group.routingVersion
    await h.group.recoverFromOffsetOutOfRange(
      { topic: TOPIC, partition: 0, offset: '5' },
      h.group.authority
    )
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC][0]).toBeUndefined()
    expect(h.group.routingVersion).toBe(beforeFallback + 1)
  })

  test('a withhold from the preferred-replica expiry debug sink stops routing publication and wire Fetch until a usable install', async () => {
    h = await opened({ partitions: [0], knownNodes: [0, 1] })
    const expired = { 0: { nodeId: 1, expireAt: performance.now() - 1 } }
    h.group.preferredReadReplicasPerTopicPartition[TOPIC] = expired
    const routingChanged = jest.spyOn(h.group, 'routingChanged')
    let versionAfterWithhold
    let callsAfterWithhold
    const debug = jest.spyOn(h.group.logger, 'debug').mockImplementation((message) => {
      if (message.includes('Preferred read replica information has expired')) {
        h.group.withholdAssignment(refusal())
        versionAfterWithhold = h.group.routingVersion
        callsAfterWithhold = routingChanged.mock.calls.length
      }
    })

    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.routingVersion).toBe(versionAfterWithhold)
    expect(routingChanged).toHaveBeenCalledTimes(callsAfterWithhold)
    expect(expired[0]).toEqual(expect.objectContaining({ nodeId: 1 }))
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC]).toBeUndefined()
    expect(h.fetchFrames()).toEqual([])

    debug.mockRestore()
    routingChanged.mockRestore()
    await heal(h, [0])
    h.group.preferredReadReplicasPerTopicPartition[TOPIC] = {
      0: { nodeId: 1, expireAt: performance.now() - 1 },
    }
    const beforeExpiry = h.group.routingVersion
    h.setResponse(reply(42, [0]))
    expect(await h.group.fetch(NODE_ID)).toHaveLength(1)
    expect(h.group.preferredReadReplicasPerTopicPartition[TOPIC][0]).toBeUndefined()
    expect(h.group.routingVersion).toBe(beforeExpiry + 1)
    expect(h.fetchFrames()).toHaveLength(1)
  })

  test('a withhold from the missing-topic-ID warning sink stops subsequent partition error counters until a usable install', async () => {
    h = await opened({ partitions: [0, 1], knownNodes: [0], fetchSessions: false })
    jest.spyOn(h.cluster, 'topicId').mockReturnValue(undefined)
    h.group.consecutiveFetchErrors.set(`${TOPIC}|0`, 4)
    const warn = jest.spyOn(h.group.logger, 'warn').mockImplementation((message) => {
      if (message.includes('consecutive fetch errors')) h.group.withholdAssignment(refusal())
    })

    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.consecutiveFetchErrors.size).toBe(0)
    expect(h.cluster.refreshMetadata).not.toHaveBeenCalled()

    warn.mockRestore()
    await heal(h, [0, 1])
    expect(await h.group.fetch(NODE_ID)).toEqual([])
    expect(h.group.consecutiveFetchErrors.get(`${TOPIC}|0`)).toBe(1)
    expect(h.group.consecutiveFetchErrors.get(`${TOPIC}|1`)).toBe(1)
    expect(h.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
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
    const idle = h.group.fetch(NODE_ID).then(() => settledAt.push(performance.now()))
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
    h.cluster.findGroupCoordinator = jest.fn(() => discovery.promise)
    h.cluster.dropCoordinatorBindings()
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
    cluster: withGroupCoordinator(
      { committedOffsets: () => committed, topicId: () => undefined },
      coordinator
    ),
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
    c.manager.cluster.findGroupCoordinator = jest.fn(() => discovery.promise)
    const sending = c.manager.commitOffsets(OFFSETS).catch((error) => error)
    await until(() => c.manager.cluster.findGroupCoordinator.mock.calls.length === 1)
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

  test('a loss 69 answered to a KIP-848 commit written before a withhold and runner retirement learns nothing and publishes nothing', async () => {
    const start = jest.spyOn(Runner.prototype, 'start')
    const closeRig = await CloseRig.open({ protocol: 'consumer' })
    try {
      const { consumer } = await closeRig.started({
        run: { autoCommit: false },
      })
      const runner = start.mock.instances[0]
      const group = runner.consumerGroup
      const manager = group.offsetManager
      const ownership = group.ownership
      const events = []
      consumer.on(consumer.events.COMMIT_OFFSETS, (event) => events.push(event))
      const cachedBefore = manager.committedOffsets()[TOPIC]?.[0]
      const lose = jest.spyOn(ownership, 'lose')
      const rejoin = jest.spyOn(runner.rebalanceCoordinator, 'requestRejoin')

      const held = closeRig.cluster.schedule.hold({ api: 'OffsetCommit' })
      const committing = consumer
        .commitOffsets([{ topic: TOPIC, partition: 0, offset: '7' }])
        .catch((error) => error)
      await held.arrived()

      const token = ownership.token()
      group.withholdAssignment(refusal())
      runner.retire(new Error('run retired'))
      expect(ownership.token()).toBe(token)

      held.release({
        topics: [
          { topicId: group.cluster.topicId(TOPIC), partitions: [{ partition: 0, errorCode: 69 }] },
        ],
      })
      const error = await committing
      expect(error.type).toBe('CONSUMER_STOPPING')
      expect(lose).not.toHaveBeenCalled()
      expect(rejoin).not.toHaveBeenCalled()
      expect(ownership.lost(token)).toBeNull()
      expect(events).toEqual([])
      expect(manager.committedOffsets()[TOPIC]?.[0]).toBe(cachedBefore)
    } finally {
      await closeRig.dispose()
    }
  })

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

  /**
   * Makes the membership's coordinator lookup answer from the binding it holds, as a connected
   * lease does, so a join waits on no request before its JoinGroup is queued.
   * @param {{ coordinatorLookup: object }} membership the running member's group protocol
   * @returns {void}
   */
  const answerLookupLocally = ({ coordinatorLookup }) => {
    const resolve = coordinatorLookup.resolve.bind(coordinatorLookup)
    jest
      .spyOn(coordinatorLookup, 'resolve')
      .mockImplementation(async (options) => coordinatorLookup.currentBinding ?? resolve(options))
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

  test('a consumer-protocol heartbeat through Broker and Connection reports the write boundary on framing failure, sync socket failure, recovery, and broker error', async () => {
    const { group } = await running({ protocol: 'consumer' })
    const membership = group.groupMembership
    const manager = group.rebalanceCoordinator.heartbeatManager
    // The member may still need a real heartbeat to acknowledge its assignment, so it becomes stable
    // before background heartbeats are refused.
    await waitFor(() => membership.state === 'STABLE', 'a stable member')
    // The runner heartbeats on every empty fetch round, and after a failed heartbeat its backoff
    // makes that heartbeat due within milliseconds. Both it and the manager go through
    // `heartbeat()`, so refusing that leaves the explicit `sendHeartbeat` calls below as the only
    // heartbeats; otherwise a background one can take a step's one-shot fault or answer.
    jest.spyOn(membership, 'heartbeat').mockResolvedValue(false)
    await waitFor(
      () => membership.state === 'STABLE' && !membership.sharedHeartbeat.isRunning(),
      'a stable member with no heartbeat in flight'
    )
    // Shut down, not stopped: `acknowledge()` below asks the manager for an immediate tick, and only
    // a shut down manager refuses it.
    manager.shutdown()

    membership.transitionTo('RECONCILING')
    membership.acknowledge()
    expect(membership.state).toBe('ACKNOWLEDGING')
    const coordinator = membership.coordinator
    const framesBefore = rig.frames('ConsumerGroupHeartbeat').length

    // 1. Framing fails after the real prepareAtWrite builder runs: no epoch, stays ACKNOWLEDGING, 0 frames written.
    const origLookup = coordinator.lookupRequest.bind(coordinator)
    jest.spyOn(coordinator, 'lookupRequest').mockImplementationOnce((...args) => {
      const builder = origLookup(...args)
      return (fields) => {
        const built = builder(fields)
        return {
          ...built,
          request: {
            ...built.request,
            encodeSync: () => {
              throw new Error('sync framing failure')
            },
          },
        }
      }
    })
    const frameErr = await membership.sendHeartbeat({ guard: () => null }).catch((error) => error)
    expect(frameErr).toBeInstanceOf(Error)
    expect(frameErr.message).toBe('sync framing failure')
    expect(sentGeneration(frameErr)).toBeUndefined()
    expect(membership.state).toBe('ACKNOWLEDGING')
    expect(membership.sentFields.localAssignment).toBeNull()
    expect(rig.frames('ConsumerGroupHeartbeat')).toHaveLength(framesBefore)

    // 2. Synchronous socket.write throws on the real Connection: no epoch, stays ACKNOWLEDGING, 0 frames written.
    // The framing failure above invalidated the coordinator binding, so this heartbeat looks the
    // coordinator up again and writes on a new transport that does not exist yet. The fault is
    // therefore armed on the connection the request path selects, once it is connected, and only
    // the ConsumerGroupHeartbeat frame on it can trip it.
    const lookup = membership.coordinatorLookup
    const send = lookup.send.bind(lookup)
    const armed = new WeakSet()
    const sendSpy = jest.spyOn(lookup, 'send').mockImplementation((work, options) =>
      send((broker, binding) => {
        const { connectionPool } = broker
        const { socket } =
          connectionPool.pool[connectionPool.connectionIndexFor(apiKeys.ConsumerGroupHeartbeat)]
        if (!armed.has(socket)) {
          armed.add(socket)
          const write = socket.write
          let fired = false
          jest.spyOn(socket, 'write').mockImplementation((buffer, ...rest) => {
            if (
              !fired &&
              Buffer.isBuffer(buffer) &&
              buffer.readInt16BE(4) === apiKeys.ConsumerGroupHeartbeat
            ) {
              fired = true
              throw new Error('sync socket write failure')
            }
            return write.call(socket, buffer, ...rest)
          })
        }
        return work(broker, binding)
      }, options)
    )
    const writeErr = await membership.sendHeartbeat({ guard: () => null }).catch((error) => error)
    sendSpy.mockRestore()
    expect(writeErr).toBeInstanceOf(Error)
    expect(writeErr.message).toBe('sync socket write failure')
    expect(sentGeneration(writeErr)).toBeUndefined()
    expect(membership.state).toBe('ACKNOWLEDGING')
    expect(membership.sentFields.localAssignment).toBeNull()
    expect(rig.frames('ConsumerGroupHeartbeat')).toHaveLength(framesBefore)

    // 3. The next real write succeeds: transitions to STABLE, remembers ownership, writes 1 frame.
    expect(await membership.sendHeartbeat({ guard: () => null })).toBe(true)
    expect(membership.state).toBe('STABLE')
    const afterSuccess = rig.frames('ConsumerGroupHeartbeat')
    expect(afterSuccess).toHaveLength(framesBefore + 1)
    const recoveryFrame = afterSuccess[afterSuccess.length - 1]
    expect(recoveryFrame.fields.memberEpoch).toBe(membership.memberEpoch)
    expect(recoveryFrame.fields.topicPartitions).toEqual([
      { topicId: group.cluster.topicId(TOPIC), partitions: [0] },
    ])
    expect(membership.sentFields.localAssignment).toStrictEqual(membership.localAssignment)

    // 4. Answered broker error as written-epoch control: stamps the written epoch and writes 1 frame.
    const writtenEpoch = membership.memberEpoch
    const origHb = rig.cluster.answerers.get('ConsumerGroupHeartbeat')
    rig.cluster.answer('ConsumerGroupHeartbeat', (fields, record) => {
      rig.cluster.answer('ConsumerGroupHeartbeat', origHb)
      return {
        errorCode: 110,
        errorMessage: 'fenced',
        memberId: fields.memberId,
        memberEpoch: writtenEpoch,
        heartbeatIntervalMs: 100,
        assignment: null,
      }
    })
    const fencedErr = await membership.sendHeartbeat({ guard: () => null }).catch((error) => error)
    expect(fencedErr.code).toBe(110)
    expect(sentGeneration(fencedErr)).toBe(writtenEpoch)
    expect(membership.state).toBe('FENCED')
    expect(membership.sentFields.localAssignment).toBeNull()
    expect(rig.frames('ConsumerGroupHeartbeat')).toHaveLength(framesBefore + 2)
  })

  test.each([
    ['is written in its place claiming none when a withhold comes first', true],
    ['is written with them when no withhold comes first', false],
  ])('a cooperative JoinGroup queued with the owned partitions %s', async (_, withholds) => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    // The join looks its coordinator up first; answered locally, so the JoinGroup itself queues.
    answerLookupLocally(membership)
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
    const subscription = MemberMetadata.decode(Buffer.from(metadata, 'hex'))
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
    answerLookupLocally(membership)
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
    const subscription = MemberMetadata.decode(
      Buffer.from(written[0].fields.groupProtocols[0].metadata, 'hex')
    )
    expect(subscription.ownedPartitions ?? []).toEqual([])
  })

  test('a classic assigner that throws null, re-enters, coerces metadata, or mutates its buffer cannot corrupt or wedge a queued JoinGroup', async () => {
    const opaque = Buffer.from([0x00, 0x00, 0xca, 0xfe, 0xba, 0xbe])
    let mode = 'normal'
    let protocolCalls = 0
    let getterHits = 0
    let toStringHits = 0
    let returnedBuf = null
    let activeGroup = null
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
          if (mode === 'reenter-empty' && args.ownedPartitions.length === 0) {
            // Re-enter and restore ownership while empty variant is being prepared.
            activeGroup.groupMembership.setOwned([{ topic: TOPIC, partitions: [0] }])
            return { name: 'custom-opaque', metadata: Buffer.from([0x00]) }
          }
          if (mode === 'non-buffer') {
            return {
              name: 'custom-opaque',
              metadata: {
                toString() {
                  toStringHits += 1
                  return 'coerced-meta'
                },
              },
            }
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
    activeGroup = group
    const membership = group.groupMembership
    expect(protocolCalls).toBe(1)
    expect(getterHits).toBe(1)

    // Mutating the buffer returned by protocol() after preparation does not affect wire bytes,
    // and withdrawing after the write while awaiting the JoinGroup response does not call protocol().
    answerLookupLocally(membership)
    const holdJoin1 = rig.hold('JoinGroup')
    const blocker1 = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const before1 = rig.frames('JoinGroup').length
    const join1 = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'first JoinGroup queued')
    returnedBuf.fill(0x00)
    const gettersBeforeWrite = getterHits
    blocker1.release()
    await waitFor(() => holdJoin1.hits === 1, 'first JoinGroup written and awaiting response')
    expect(getterHits).toBe(gettersBeforeWrite)
    const callsWhileAwaitingResponse = protocolCalls
    group.withholdAssignment(refusal())
    expect(protocolCalls).toBe(callsWhileAwaitingResponse)
    holdJoin1.release()
    await join1
    await blocker1.settled
    expect(
      Buffer.from(rig.frames('JoinGroup')[before1].fields.groupProtocols[0].metadata, 'hex')
    ).toEqual(opaque)

    // Non-Buffer metadata is coerced during snapshot capture, never during queue dispatch.
    await group.applyRebalanceResult({ assignment: { [TOPIC]: [0] } }, { rebuildOffsets: true })
    mode = 'non-buffer'
    const blockerCoerce = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const beforeCoerce = rig.frames('JoinGroup').length
    const joinCoerce = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'coerced JoinGroup queued')
    expect(toStringHits).toBe(1)
    blockerCoerce.release()
    await joinCoerce
    await blockerCoerce.settled
    expect(toStringHits).toBe(1)
    expect(
      Buffer.from(rig.frames('JoinGroup')[beforeCoerce].fields.groupProtocols[0].metadata, 'hex')
    ).toEqual(Buffer.from('coerced-meta', 'utf8'))

    // Re-entering ownership during empty-variant preparation discards the stale snapshot and refuses unwritten.
    mode = 'reenter-empty'
    const blockerReenter = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const beforeReenter = rig.frames('JoinGroup').length
    const joinReenter = membership.join({ topicsSubscribed: [TOPIC] }).catch((error) => error)
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'reentrant JoinGroup queued')
    group.withholdAssignment(refusal())
    blockerReenter.release()
    const reenterErr = await joinReenter
    await blockerReenter.settled
    expect(reenterErr.retriable).toBe(true)
    expect(rig.frames('JoinGroup').slice(beforeReenter)).toHaveLength(0)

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

  test('a queued classic JoinGroup whose written empty variant changes the offered name selects that assigner for leader SyncGroup', async () => {
    let assignCalls = 0
    const shiftingAssigner = (config) => {
      const base = cooperativeSticky(config)
      return {
        ...base,
        name: 'shifting-declared',
        protocol(args) {
          const offer = base.protocol(args)
          return {
            name: args.ownedPartitions.length > 0 ? 'shifting-owned' : 'shifting-empty',
            metadata: offer.metadata,
          }
        },
        async assign(args) {
          assignCalls += 1
          return base.assign(args)
        },
      }
    }
    const { group } = await running({ consumer: { partitionAssigners: [shiftingAssigner] } })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    answerLookupLocally(membership)

    const blocker = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const beforeJoin = rig.frames('JoinGroup').length
    const join = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'shifting JoinGroup queued')

    // Withdraw while queued so the written JoinGroup carries the empty-variant offered name.
    group.withholdAssignment(refusal())
    blocker.release()
    await join
    await blocker.settled

    const written = rig.frames('JoinGroup').slice(beforeJoin)
    expect(written).toHaveLength(1)
    expect(written[0].fields.groupProtocols[0].name).toBe('shifting-empty')
    expect(membership.groupProtocol).toBe('shifting-empty')
    expect(membership.selectedAssigner).toBe(membership.assigners[0])

    const callsBeforeSync = assignCalls
    const beforeSync = rig.frames('SyncGroup').length
    const synced = await membership.sync({
      topics: [TOPIC],
      topicsSubscribed: [TOPIC],
      beforeSync: () => {},
      round: { guard: () => null, wait: (work) => work() },
    })
    expect(assignCalls).toBe(callsBeforeSync + 1)
    expect(rig.frames('SyncGroup').slice(beforeSync)).toHaveLength(1)
    expect(synced.assignment).toEqual({ [TOPIC]: [0] })
  })

  test('a queued classic JoinGroup whose empty-variant offered names collide refuses the write cleanly', async () => {
    let collideOnEmpty = false
    const firstAssigner = (config) => {
      const base = cooperativeSticky(config)
      return {
        ...base,
        name: 'empty-collision-first',
        protocol(args) {
          const offer = base.protocol(args)
          return {
            name:
              collideOnEmpty && args.ownedPartitions.length === 0
                ? 'collide-\uD800'
                : 'distinct-first',
            metadata: offer.metadata,
          }
        },
      }
    }
    const secondAssigner = (config) => {
      const base = cooperativeSticky(config)
      return {
        ...base,
        name: 'empty-collision-second',
        protocol(args) {
          const offer = base.protocol(args)
          return {
            name:
              collideOnEmpty && args.ownedPartitions.length === 0
                ? 'collide-\uD801'
                : 'distinct-second',
            metadata: offer.metadata,
          }
        },
      }
    }
    const { group } = await running({
      consumer: { partitionAssigners: [firstAssigner, secondAssigner] },
    })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    answerLookupLocally(membership)

    collideOnEmpty = true
    const blocker = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    const beforeJoin = rig.frames('JoinGroup').length
    const join = membership.join({ topicsSubscribed: [TOPIC] }).catch((error) => error)
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'colliding JoinGroup queued')

    group.withholdAssignment(refusal())
    blocker.release()
    const err = await join
    await blocker.settled
    expect(err.retriable).toBe(true)
    expect(rig.frames('JoinGroup').slice(beforeJoin)).toHaveLength(0)
  })

  test('a queued MEMBER_ID_REQUIRED JoinGroup resend keeps FIFO order behind a blocker and states empty ownership after withdrawal', async () => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    answerLookupLocally(membership)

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
    const originalKeep = membership.keepPendingMemberId.bind(membership)
    jest.spyOn(membership, 'keepPendingMemberId').mockImplementationOnce((assigned, rev) => {
      const kept = originalKeep(assigned, rev)
      holdSecond = rig.hold('Metadata')
      blocker = membership.coordinator.metadata([TOPIC])
      return kept
    })

    const beforeAll = rig.cluster.requests().length
    const beforeJoins = rig.frames('JoinGroup').length
    const joining = membership.join({ topicsSubscribed: [TOPIC] })
    await waitFor(() => holdSecond && holdSecond.hits === 1, 'Metadata blocker in flight')
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'JoinGroup resend queued')
    const survivor = membership.coordinator.metadata([TOPIC])
    await waitFor(() => queuedRequests(group, 'Metadata') === 1, 'Metadata survivor queued')

    // Withdraw while the MEMBER_ID_REQUIRED resend waits in the queue.
    group.withholdAssignment(refusal())
    holdSecond.release()
    await joining
    await expect(blocker).resolves.toBeDefined()
    await expect(survivor).resolves.toBeDefined()

    const joins = rig.frames('JoinGroup').slice(beforeJoins)
    expect(joins).toHaveLength(2)
    expect(joins[1].fields.memberId).toBe('assigned-by-handshake')
    const sub2 = MemberMetadata.decode(
      Buffer.from(joins[1].fields.groupProtocols[0].metadata, 'hex')
    )
    expect(sub2.ownedPartitions ?? []).toEqual([])

    // Assert exact wire FIFO order and strictly increasing correlations: blocker -> resend -> survivor.
    const seq = rig.cluster
      .requests()
      .slice(beforeAll)
      .filter(({ api }) => api === 'Metadata' || api === 'JoinGroup')
    // seq[0] is JoinGroup #1 (code 79), followed by blocker Metadata, JoinGroup #2 resend, survivor Metadata.
    const tail = seq.slice(-3)
    expect(tail.map(({ api }) => api)).toEqual(['Metadata', 'JoinGroup', 'Metadata'])
    expect(tail[1].fields.memberId).toBe('assigned-by-handshake')
    expect(tail[0].order).toBeLessThan(tail[1].order)
    expect(tail[1].order).toBeLessThan(tail[2].order)
    expect(tail[0].correlationId).toBeLessThan(tail[1].correlationId)
    expect(tail[1].correlationId).toBeLessThan(tail[2].correlationId)
  })

  test('a late MEMBER_ID_REQUIRED answer from a retired join cannot overwrite a younger pending join or run assigners', async () => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    const heartbeatManager = group.rebalanceCoordinator.heartbeatManager
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    answerLookupLocally(membership)

    // Hold JoinGroup #1 and #2 so we can verify suspension ownership and slot protection across
    // both the retired code 79 settlement and the younger join completion.
    let joinHits = 0
    const originalJoin = rig.cluster.answerers.get('JoinGroup')
    const holdJoin1 = gate()
    const join1Arrived = gate()
    const holdJoin2 = gate()
    const join2Arrived = gate()
    rig.cluster.answer('JoinGroup', async (fields, record) => {
      joinHits += 1
      if (joinHits === 1) {
        join1Arrived.release()
        await holdJoin1.promise
        return {
          errorCode: 79,
          generationId: -1,
          protocolType: 'consumer',
          protocolName: '',
          leader: '',
          memberId: 'stale-handshake-id',
          members: [],
        }
      }
      if (joinHits === 2) {
        join2Arrived.release()
        await holdJoin2.promise
      }
      return originalJoin(fields, record)
    })

    let round1Retired = false
    const round1Error = new Error('round 1 retired')
    const round1 = { guard: () => (round1Retired ? round1Error : null) }
    const join1 = membership.join({ topicsSubscribed: [TOPIC], round: round1 }).catch((e) => e)
    try {
      await join1Arrived.promise
      expect(heartbeatManager.disabled).toBe(true)

      // Retire round 1 while JoinGroup #1 occupies the single in-flight slot, and queue a held
      // Heartbeat ahead of join #2 so releasing JoinGroup #1 dispatches the Heartbeat and keeps
      // JoinGroup #2 queued for withdrawal.
      round1Retired = true
      expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
      const blocker = rig.cluster.schedule.hold({ api: 'Heartbeat' })
      blockers.push(blocker)
      const hbSettled = group.heartbeat({ interval: 0 }).catch((error) => error)
      await waitFor(() => queuedRequests(group, 'Heartbeat') === 1, 'blocking Heartbeat queued')

      const beforeJoin2 = rig.frames('JoinGroup').length
      const round2 = { guard: () => null }
      const join2 = membership.join({ topicsSubscribed: [TOPIC], round: round2 })
      await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'younger JoinGroup #2 queued')
      expect(heartbeatManager.disabled).toBe(true)

      // Release the late code 79 from join #1: it must not run assigners, store stale pendingMemberId,
      // overwrite join #2's pendingJoin slot, or drop join #2's heartbeat suspension.
      const protocolSpy = jest.spyOn(membership.assigners[0], 'protocol')
      holdJoin1.release()
      expect(await join1).toBe(round1Error)
      expect(heartbeatManager.disabled).toBe(true)
      expect(membership.pendingMemberId).not.toBe('stale-handshake-id')
      expect(protocolSpy).not.toHaveBeenCalled()

      await waitFor(() => blocker.call != null, 'blocking Heartbeat on the wire')
      expect(queuedRequests(group, 'JoinGroup')).toBe(1)

      // Withdraw while younger join #2 is still queued: its intact slot prepares the empty variant
      // and writes ownedPartitions: [] instead of rejecting unwritten.
      group.withholdAssignment(refusal())
      expect(protocolSpy).toHaveBeenCalledTimes(1)
      blocker.release()
      await expect(hbSettled).resolves.toBeUndefined()

      await join2Arrived.promise
      expect(heartbeatManager.disabled).toBe(true)
      holdJoin2.release()
      await join2
      expect(heartbeatManager.disabled).toBe(false)

      const written = rig.frames('JoinGroup').slice(beforeJoin2)
      expect(written).toHaveLength(1)
      const sub = MemberMetadata.decode(
        Buffer.from(written[0].fields.groupProtocols[0].metadata, 'hex')
      )
      expect(sub.ownedPartitions ?? []).toEqual([])

      const tokenBeforeHeal = group.ownership.token()
      const authorityBeforeHeal = group.authority
      expect(authorityBeforeHeal.closed).toBe(true)
      expect(group.ownership.isWithheld).toBe(true)

      const beforeSync = rig.frames('SyncGroup').length
      const synced = await membership.sync({
        topics: [TOPIC],
        topicsSubscribed: [TOPIC],
        beforeSync: () => {},
        round: { guard: () => null, wait: (work) => work() },
      })
      expect(rig.frames('SyncGroup').slice(beforeSync)).toHaveLength(1)
      expect(synced.assignment).toEqual({ [TOPIC]: [0] })

      await group.applyRebalanceResult(synced, { rebuildOffsets: true })
      expect(group.ownership.isWithheld).toBe(false)
      expect(group.ownership.token()).toBe(tokenBeforeHeal + 1)
      expect(group.authority).not.toBe(authorityBeforeHeal)
      expect(group.authority.closed).toBe(false)
      expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
      expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    } finally {
      holdJoin1.release()
      holdJoin2.release()
    }
  })

  test('a stale successful JoinGroup response cannot overwrite a younger join or drop its heartbeat suspension, and a retired queued slot skips empty-variant assigners', async () => {
    const { group } = await running({ consumer: { partitionAssigners: [cooperativeSticky] } })
    const membership = group.groupMembership
    const heartbeatManager = group.rebalanceCoordinator.heartbeatManager
    expect(membership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    answerLookupLocally(membership)

    // Part 1: a retired queued slot must not invoke assigners on withdrawal before a newer join
    // replaces the active invocation token.
    const blocker = await occupy('Heartbeat', () => group.heartbeat({ interval: 0 }))
    let retired = false
    const retiredErr = new Error('queued round retired')
    const retiredJoin = membership
      .join({ topicsSubscribed: [TOPIC], round: { guard: () => (retired ? retiredErr : null) } })
      .catch((error) => error)
    await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'retired JoinGroup queued')
    retired = true
    const protocolSpy = jest.spyOn(membership.assigners[0], 'protocol')
    group.withholdAssignment(refusal())
    expect(protocolSpy).not.toHaveBeenCalled()
    blocker.release()
    expect(await retiredJoin).toBe(retiredErr)
    await expect(blocker.settled).resolves.toBeUndefined()
    protocolSpy.mockRestore()

    // Part 2: two overlapping joins with no round guard; a stale successful response from join #1
    // must not overwrite join #2's pendingMemberId or identity, nor re-enable heartbeatManager.
    let joinHits = 0
    const holdJoin1 = gate()
    const join1Arrived = gate()
    const holdJoin2 = gate()
    const join2Arrived = gate()
    const originalJoin = rig.cluster.answerers.get('JoinGroup')
    rig.cluster.answer('JoinGroup', async (fields, record) => {
      joinHits += 1
      if (joinHits === 1) {
        join1Arrived.release()
        await holdJoin1.promise
        const base = originalJoin(fields, record)
        return {
          ...base,
          generationId: 99,
          memberId: 'stale-member-id',
          leaderId: 'stale-leader-id',
        }
      }
      if (joinHits === 2) {
        join2Arrived.release()
        await holdJoin2.promise
        const base = originalJoin(fields, record)
        return {
          ...base,
          generationId: 2,
          memberId: 'younger-member-id',
          leaderId: 'younger-leader-id',
        }
      }
      return originalJoin(fields, record)
    })

    const join1 = membership.join({ topicsSubscribed: [TOPIC] }).catch((error) => error)
    try {
      await join1Arrived.promise
      expect(heartbeatManager.disabled).toBe(true)

      const join2 = membership.join({ topicsSubscribed: [TOPIC] })
      await waitFor(() => queuedRequests(group, 'JoinGroup') === 1, 'younger JoinGroup queued')
      membership.pendingMemberId = 'younger-pending-id'
      expect(heartbeatManager.disabled).toBe(true)

      holdJoin1.release()
      const staleOutcome = await join1
      expect(staleOutcome).toBeInstanceOf(Error)
      expect(heartbeatManager.disabled).toBe(true)
      expect(membership.memberId).not.toBe('stale-member-id')
      expect(membership.generationId).not.toBe(99)
      expect(membership.leaderId).not.toBe('stale-leader-id')
      expect(membership.pendingMemberId).toBe('younger-pending-id')

      await join2Arrived.promise
      expect(heartbeatManager.disabled).toBe(true)
      holdJoin2.release()
      await join2
      expect(heartbeatManager.disabled).toBe(false)
      expect(membership.memberId).toBe('younger-member-id')
      expect(membership.generationId).toBe(2)
      expect(membership.leaderId).toBe('younger-leader-id')
      expect(membership.pendingMemberId).toBeNull()
    } finally {
      holdJoin1.release()
      holdJoin2.release()
    }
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

    // Also exercise deferred assigned-hook entry through RebalanceCoordinator -> ConsumerGroup#invokeHook.
    let syncs
    const context = await firstRound((ctx) => {
      const origSync = rig.cluster.answerers.get('SyncGroup')
      let count = 0
      const healGate = gate()
      syncs = {
        hits: 0,
        releaseHeal: () => healGate.release(),
      }
      rig.cluster.answer('SyncGroup', async (fields, record) => {
        count += 1
        syncs.hits = count
        if (count === 2) await healGate.promise
        return origSync(fields, record)
      })
      const origInvoke = RebalanceHooks.prototype.invoke
      let withdrewDeferred = false
      jest.spyOn(RebalanceHooks.prototype, 'invoke').mockImplementation(function (name, ...rest) {
        const result = origInvoke.call(this, name, ...rest)
        if (name === 'onPartitionsAssigned' && !withdrewDeferred) {
          withdrewDeferred = true
          ctx.withhold()
        }
        return result
      })
    })
    await waitFor(() => syncs.hits === 2, 'deferred hook heal SyncGroup gated')
    expect(context.seen.hooks).toBe(0)
    expect(context.seen.joins).toBe(0)
    expect(context.groups[0].authority.closed).toBe(true)

    syncs.releaseHeal()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'deferred hook heal completed')
    expect(context.seen.hooks).toBe(1)
    expect(context.groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
  })

  /**
   * Gates SyncGroup responses one by one so a test can inspect withheld intermediate state before
   * letting the healing round complete.
   * @returns {{ hits: number, waitForHit: (n: number) => Promise<void>, releaseNext: () => void }}
   */
  const gateSyncGroups = () => {
    const origSync = rig.cluster.answerers.get('SyncGroup')
    const gates = []
    let hits = 0
    const controller = {
      get hits() {
        return hits
      },
      waitForHit: (n) => waitFor(() => hits >= n, `SyncGroup #${n} on the wire`),
      releaseNext: () => {
        const next = gates.shift()
        if (next) next.release()
      },
      releaseAll: () => {
        while (gates.length) gates.shift().release()
      },
    }
    rig.cluster.answer('SyncGroup', async (fields, record) => {
      hits += 1
      const g = gate()
      gates.push(g)
      await g.promise
      return origSync(fields, record)
    })
    return controller
  }

  test('a withdrawal before the install leaves the round no gain, no assigned callback and no join event, then heals automatically', async () => {
    let syncs
    const context = await firstRound(() => {
      syncs = gateSyncGroups()
    })
    await syncs.waitForHit(1)
    context.withhold()
    syncs.releaseNext()

    // Gate the healing SyncGroup (#2) and verify intermediate withheld state before heal.
    await syncs.waitForHit(2)
    const group = context.groups[0]
    expect(group.authority.closed).toBe(true)
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.owned()).toEqual([])
    expect(context.seen.assigned).toEqual([])
    expect(context.seen.hooks).toBe(0)
    expect(context.seen.joins).toBe(0)
    expect(context.seen.delivered).toBe(0)

    syncs.releaseNext()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(rig.frames('SyncGroup').length).toBeGreaterThanOrEqual(2)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.groupMembership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.hooks).toBe(1)
    expect(group.authority.closed).toBe(false)
  })

  test('a withdrawal in the PARTITIONS_ASSIGNED listener stops the assigned callback and the join event, and heals automatically', async () => {
    let syncs
    const context = await firstRound(({ consumer, withhold }) => {
      const origSync = rig.cluster.answerers.get('SyncGroup')
      let count = 0
      const healGate = gate()
      syncs = {
        hits: 0,
        releaseHeal: () => healGate.release(),
      }
      rig.cluster.answer('SyncGroup', async (fields, record) => {
        count += 1
        syncs.hits = count
        if (count === 2) await healGate.promise
        return origSync(fields, record)
      })
      const once = consumer.on(consumer.events.PARTITIONS_ASSIGNED, () => {
        once()
        withhold()
      })
    })
    await waitFor(() => syncs.hits === 2, 'the healing SyncGroup gated')
    const group = context.groups[0]
    expect(group.authority.closed).toBe(true)
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.owned()).toEqual([])
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.hooks).toBe(0)
    expect(context.seen.joins).toBe(0)
    expect(context.seen.delivered).toBe(0)

    syncs.releaseHeal()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(context.seen.assigned).toHaveLength(2)
    expect(context.seen.hooks).toBe(1)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
  })

  test('a withdrawal inside the assigned callback stops the join event and heals automatically', async () => {
    let first = true
    let syncs
    const context = await firstRound((ctx) => {
      const origSync = rig.cluster.answerers.get('SyncGroup')
      let count = 0
      const healGate = gate()
      syncs = {
        hits: 0,
        releaseHeal: () => healGate.release(),
      }
      rig.cluster.answer('SyncGroup', async (fields, record) => {
        count += 1
        syncs.hits = count
        if (count === 2) await healGate.promise
        return origSync(fields, record)
      })
      ctx.listener.onPartitionsAssigned = async () => {
        ctx.seen.hooks += 1
        if (first) {
          first = false
          ctx.withhold()
        }
      }
    })
    await waitFor(() => syncs.hits === 2, 'the healing SyncGroup gated')
    const group = context.groups[0]
    expect(group.authority.closed).toBe(true)
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.owned()).toEqual([])
    expect(context.seen.hooks).toBe(1)
    expect(context.seen.joins).toBe(0)
    expect(context.seen.delivered).toBe(0)

    syncs.releaseHeal()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(context.seen.hooks).toBe(2)
    expect(context.seen.assigned).toHaveLength(2)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
  })

  test('a withdrawal in the GROUP_JOIN listener suppresses the joined log', async () => {
    const loggedGenerations = []
    const joinGenerations = []
    let first = true
    const context = await firstRound(({ consumer, groups, withhold }) => {
      const origJoin = rig.cluster.answerers.get('JoinGroup')
      let gen = 0
      rig.cluster.answer('JoinGroup', (fields, record) => {
        gen += 1
        const answer = origJoin(fields, record)
        return { ...answer, generationId: gen }
      })
      consumer.on(consumer.events.GROUP_JOIN, () => {
        const currentGen = groups[0].generationId
        joinGenerations.push(currentGen)
        if (!first) return
        first = false
        const origInfo = groups[0].rebalanceCoordinator.logger.info.bind(
          groups[0].rebalanceCoordinator.logger
        )
        jest
          .spyOn(groups[0].rebalanceCoordinator.logger, 'info')
          .mockImplementation((msg, payload) => {
            if (msg === 'Consumer has joined the group') {
              loggedGenerations.push(groups[0].generationId)
            }
            return origInfo(msg, payload)
          })
        withhold()
      })
    })
    await context.started
    await waitFor(() => context.seen.joins === 2, 'both the suppressed and healing join events')
    expect(joinGenerations).toEqual([1, 2])
    expect(loggedGenerations).toEqual([2])
  })

  test('a withdrawal in the PARTITIONS_REVOKED listener of a round that revokes and gains publishes no gain before healing', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ partitions: 3 })
    const consumer = rig.consumer({ partitionAssigners: [cooperativeSticky] })
    const seen = { assigned: [], revoked: [], joins: 0, hooks: 0 }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.PARTITIONS_REVOKED, ({ payload }) => seen.revoked.push(payload))
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    const origSync = rig.cluster.answerers.get('SyncGroup')
    let syncStep = 0
    const healGate = gate()
    rig.cluster.answer('SyncGroup', async (fields, record) => {
      syncStep += 1
      if (syncStep === 1) {
        return {
          memberAssignment: MemberAssignment.encode({
            version: 1,
            assignment: { [TOPIC]: [0, 1] },
          }).toString('hex'),
        }
      }
      if (syncStep === 2) {
        return {
          memberAssignment: MemberAssignment.encode({
            version: 1,
            assignment: { [TOPIC]: [0, 2] },
          }).toString('hex'),
        }
      }
      if (syncStep === 3) {
        await healGate.promise
      }
      return origSync(fields, record)
    })
    await consumer.run({
      autoCommit: false,
      rebalanceListener: {
        onPartitionsAssigned: async () => {
          seen.hooks += 1
        },
      },
      eachMessage: async () => {},
    })
    await waitFor(() => seen.joins === 1, 'initial cooperative join')
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])

    let observedRevoked = false
    const once = consumer.on(consumer.events.PARTITIONS_REVOKED, () => {
      once()
      observedRevoked = true
      groups[0].withholdAssignment(refusal())
    })
    groups[0].rebalanceCoordinator.requestRejoin({
      kind: 'revoked',
      reason: 'rebalance-in-progress',
      error: new Error('rejoin'),
    })
    await waitFor(
      () => observedRevoked && syncStep === 3,
      'cooperative revoke-and-gain round aborted and heal gated'
    )
    expect(groups[0].authority.closed).toBe(true)
    expect(groups[0].assigned()).toEqual([])
    expect(seen.assigned).toHaveLength(1)
    expect(seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0, 1] }])
    expect(seen.revoked).toHaveLength(1)
    expect(seen.revoked[0].partitions).toEqual([{ topic: TOPIC, partitions: [1] }])
    expect(seen.hooks).toBe(1)
    expect(seen.joins).toBe(1)

    healGate.release()
    await waitFor(() => seen.joins === 2, 'the healing round')
    expect(seen.assigned).toHaveLength(2)
    expect(seen.assigned[1].partitions).toEqual([{ topic: TOPIC, partitions: [0, 1, 2] }])
    expect(seen.hooks).toBe(2)
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1, 2] }])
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

  test('an assigner whose onAssignment withholds and throws aborts and heals without crashing, while a live throw still propagates', async () => {
    const notified = []
    const crashes = []
    let withheldOnce = false
    let liveThrow = null
    const named = (name, onAssignment) => (config) => ({
      ...roundRobin(config),
      name,
      onAssignment,
    })
    let withhold = null
    let syncs = null
    const context = await firstRound(
      (ctx) => {
        withhold = ctx.withhold
        ctx.consumer.on(ctx.consumer.events.CRASH, ({ payload }) => crashes.push(payload.error))
        const origSync = rig.cluster.answerers.get('SyncGroup')
        let count = 0
        const healGate = gate()
        syncs = {
          hits: 0,
          releaseHeal: () => healGate.release(),
        }
        rig.cluster.answer('SyncGroup', async (fields, record) => {
          count += 1
          syncs.hits = count
          if (count === 2) await healGate.promise
          return origSync(fields, record)
        })
      },
      {
        // A null assignment is the state clear of a stop, not an install.
        partitionAssigners: [
          named('WithholdingThrowingAssigner', (assignment) => {
            if (!assignment) return
            if (liveThrow) throw liveThrow
            notified.push('withholding')
            if (!withheldOnce) {
              withheldOnce = true
              withhold()
              throw new Error('assigner failed after withdrawing')
            }
          }),
          named('RecordingAssigner', (assignment) => {
            if (assignment) notified.push('recording')
          }),
        ],
      }
    )

    await waitFor(() => syncs.hits === 2, 'the healing SyncGroup gated')
    const group = context.groups[0]
    expect(crashes).toEqual([])
    expect(notified).toEqual(['withholding'])
    expect(context.seen.assigned).toEqual([])
    expect(context.seen.hooks).toBe(0)
    expect(context.seen.joins).toBe(0)
    expect(group.authority.closed).toBe(true)
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.owned()).toEqual([])

    syncs.releaseHeal()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')

    expect(crashes).toEqual([])
    expect(notified).toEqual(['withholding', 'withholding', 'recording'])
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(context.seen.hooks).toBe(1)
    expect(context.seen.joins).toBe(1)
    expect(group.groupMembership.owned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
    expect(group.ownership.isWithheld).toBe(false)

    // Without a withdrawal or supersession, an assigner callback exception still propagates.
    liveThrow = new Error('live assigner failure')
    try {
      await expect(
        group.applyRebalanceResult({ assignment: { [TOPIC]: [0] } }, { rebuildOffsets: true })
      ).rejects.toBe(liveThrow)
    } finally {
      liveThrow = null
    }
  })

  test('a one-shot withdrawal in eager onPartitionsRevoked aborts the round and heals automatically with successful heartbeats', async () => {
    let first = true
    let syncs
    let heartbeats = 0
    const context = await firstRound(
      (ctx) => {
        ctx.consumer.on(ctx.consumer.events.HEARTBEAT, () => {
          heartbeats += 1
        })
        const origSync = rig.cluster.answerers.get('SyncGroup')
        let count = 0
        const healGate = gate()
        syncs = {
          hits: 0,
          releaseHeal: () => healGate.release(),
        }
        rig.cluster.answer('SyncGroup', async (fields, record) => {
          count += 1
          syncs.hits = count
          if (count === 2) await healGate.promise
          return origSync(fields, record)
        })
        ctx.listener.onPartitionsRevoked = async () => {
          if (first) {
            first = false
            ctx.withhold()
          }
        }
      },
      { heartbeatInterval: 30 }
    )
    await waitFor(() => syncs.hits === 2, 'eager heal SyncGroup gated')
    const group = context.groups[0]
    expect(group.authority.closed).toBe(true)
    expect(group.assigned()).toEqual([])
    expect(context.seen.assigned).toEqual([])
    expect(context.seen.hooks).toBe(0)
    expect(context.seen.joins).toBe(0)
    const heartbeatsAtGate = heartbeats
    await waitFor(
      () => heartbeats > heartbeatsAtGate,
      'decoded successful HEARTBEAT event while withheld'
    )

    syncs.releaseHeal()
    await context.started
    await waitFor(() => context.seen.joins === 1, 'the automatic healing round')
    expect(rig.frames('SyncGroup').length).toBeGreaterThanOrEqual(2)
    expect(context.seen.assigned).toHaveLength(1)
    expect(context.seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(context.seen.hooks).toBe(1)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(group.authority.closed).toBe(false)
  })

  test('a one-shot withdrawal in cooperative release aborts the round and heals automatically with successful heartbeats', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ partitions: 3 })
    const consumer = rig.consumer({
      partitionAssigners: [cooperativeSticky],
      heartbeatInterval: 30,
    })
    const seen = { assigned: [], revoked: [], joins: 0, hooks: 0, heartbeats: [] }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.PARTITIONS_REVOKED, ({ payload }) => seen.revoked.push(payload))
    consumer.on(consumer.events.HEARTBEAT, ({ payload }) => {
      seen.heartbeats.push(payload)
    })
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    let withdrewInRelease = false
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    // Initial round assigns [0, 1] so the next round can perform a real revoke-and-gain delta ([1] -> [2]).
    const origSync = rig.cluster.answerers.get('SyncGroup')
    let syncStep = 0
    const healGate = gate()
    rig.cluster.answer('SyncGroup', async (fields, record) => {
      syncStep += 1
      if (syncStep === 1) {
        return {
          memberAssignment: MemberAssignment.encode({
            version: 1,
            assignment: { [TOPIC]: [0, 1] },
          }).toString('hex'),
        }
      }
      if (syncStep === 2) {
        return {
          memberAssignment: MemberAssignment.encode({
            version: 1,
            assignment: { [TOPIC]: [0, 2] },
          }).toString('hex'),
        }
      }
      if (syncStep === 3) {
        await healGate.promise
      }
      return origSync(fields, record)
    })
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
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])

    groups[0].rebalanceCoordinator.requestRejoin({
      kind: 'revoked',
      reason: 'rebalance-in-progress',
      error: new Error('rejoin'),
    })
    await waitFor(
      () => withdrewInRelease && syncStep === 3,
      'cooperative revoke aborted and heal gated'
    )

    // Assert zero claims from the aborted revoke-and-gain round and live Heartbeat progress before heal.
    expect(groups[0].authority.closed).toBe(true)
    expect(groups[0].assigned()).toEqual([])
    expect(groups[0].groupMembership.owned()).toEqual([])
    expect(seen.joins).toBe(1)
    expect(seen.assigned).toHaveLength(1)
    expect(seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0, 1] }])
    expect(seen.hooks).toBe(1)
    expect(seen.revoked).toHaveLength(1)
    expect(seen.revoked[0].partitions).toEqual([{ topic: TOPIC, partitions: [1] }])
    const heartbeatsAtGate = seen.heartbeats.length
    const expectedGeneration = groups[0].generationId
    await waitFor(
      () =>
        seen.heartbeats
          .slice(heartbeatsAtGate)
          .some((hb) => hb.groupGenerationId === expectedGeneration),
      'decoded successful HEARTBEAT event for healing generation while withheld'
    )

    healGate.release()
    await waitFor(() => seen.joins === 2, 'cooperative heal completed')
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1, 2] }])
    expect(groups[0].authority.closed).toBe(false)
    expect(seen.assigned).toHaveLength(2)
    expect(seen.assigned[1].partitions).toEqual([{ topic: TOPIC, partitions: [0, 1, 2] }])
    expect(seen.hooks).toBe(2)
  })

  test('repeated classic withdrawals pace follow-ups and stop at the convergence bound without a hot loop', async () => {
    jest.useFakeTimers(FAKE_TIME)
    try {
      const makeCoordinator = ({
        mode = 'eager',
        revoked = [],
        subscriptionPending = false,
      } = {}) => {
        const ownership = new GroupOwnership()
        let joins = 0
        const runner = { stopRequested: false, onCrash: jest.fn() }
        const group = {
          groupId: 'bounded-group',
          memberId: 'm1',
          generationId: 1,
          leaderId: 'm1',
          groupProtocol: 'RoundRobinAssigner',
          kind: 'classic',
          ownership,
          isLeader: () => true,
          rebalanceProtocol: () => mode,
          assigned: () => [],
          forgetOwnedPartitions: jest.fn(),
          clearStaleAssignmentPending: jest.fn(),
          subscriptionPending: () => subscriptionPending,
          heartbeatInterval: () => 500,
          joinAndSync: jest.fn(async () => {
            joins += 1
            return { assignment: { [TOPIC]: [0] } }
          }),
          applyRebalanceResult: jest.fn(async () => {
            ownership.withhold(refusal())
            return { aborted: true, assignment: [], added: [], revoked }
          }),
          beginRebalanceRound: () => ({
            withholdSeq: ownership.withholdSeq,
            guard: () => null,
            wait: (work) => work(),
            retire: jest.fn(),
          }),
        }
        const coordinator = new RebalanceCoordinator({
          runner,
          consumerGroup: group,
          fetchManager: { start: jest.fn(), stop: jest.fn(async () => {}) },
          heartbeatManager: { ensureStarted: jest.fn(), stop: jest.fn() },
          pollTimer: { reset: jest.fn() },
          instrumentationEmitter: new InstrumentationEventEmitter(),
          logger: newLogger(),
          groupId: 'bounded-group',
        })
        return { coordinator, runner, getJoins: () => joins }
      }

      // 1. Eager withheld recovery paces at 500 ms and stops at MAX_CLASSIC_ROUNDS (20).
      const eager = makeCoordinator()
      const chain = eager.coordinator.runRound(null, 'initial').catch((error) => error)
      await jest.advanceTimersByTimeAsync(0)
      expect(eager.getJoins()).toBe(1)
      await jest.advanceTimersByTimeAsync(500 * 25)
      expect(await chain).toBeInstanceOf(KafkaJSRebalanceNotConvergedError)
      expect(eager.getJoins()).toBe(20)

      // 2. Stop during the inter-round wait ends the chain cleanly without running another round.
      const stopping = makeCoordinator()
      const stopChain = stopping.coordinator.runRound(null, 'initial')
      await jest.advanceTimersByTimeAsync(0)
      expect(stopping.getJoins()).toBe(1)
      stopping.runner.stopRequested = true
      stopping.coordinator.notifyStopRequested()
      await expect(stopChain).resolves.toBeUndefined()
      expect(stopping.getJoins()).toBe(1)

      // 3. Competing cooperative revoke runs immediately via cooperative convergence bound (no 500 ms yield).
      const coop = makeCoordinator({
        mode: 'cooperative',
        revoked: [{ topic: TOPIC, partitions: [0] }],
      })
      const coopOutcome = await coop.coordinator.runRound(null, 'initial').catch((error) => error)
      expect(coopOutcome).toBeInstanceOf(KafkaJSRebalanceNotConvergedError)
      expect(coop.getJoins()).toBe(20)

      // 4. Competing subscription-changed selects subscription-changed on a cooperative member without recovery yield.
      const sub = makeCoordinator({ mode: 'cooperative', subscriptionPending: true })
      const subOutcome = await sub.coordinator.runRound(null, 'initial').catch((error) => error)
      expect(subOutcome).toBeInstanceOf(KafkaJSRebalanceNotConvergedError)
      expect(sub.getJoins()).toBe(20)
    } finally {
      jest.useRealTimers()
    }
  })

  test('a one-shot withdrawal from the unknown-partition warning sink skips metadata refresh and heals automatically', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open()
    const consumer = rig.consumer({ heartbeatInterval: 30 })
    const seen = { joins: 0, assigned: [] }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })

    const origSync = rig.cluster.answerers.get('SyncGroup')
    let syncCount = 0
    let refreshSpy = null
    let refreshesAfterFirstApply = null
    let withdrew = false
    rig.cluster.answer('SyncGroup', async (fields, record) => {
      syncCount += 1
      if (syncCount === 1) {
        const group = groups[0]
        const origApply = group.applyRebalanceResult.bind(group)
        jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
          const applied = await origApply(...args)
          if (refreshesAfterFirstApply === null) {
            refreshesAfterFirstApply = refreshSpy.mock.calls.length
          }
          return applied
        })
        refreshSpy = jest.spyOn(group.cluster, 'refreshMetadata')
        jest.spyOn(group.logger, 'warn').mockImplementation((message) => {
          if (
            !withdrew &&
            message.includes(
              'Consumer is not aware of all assigned partitions, refreshing metadata'
            )
          ) {
            withdrew = true
            group.withholdAssignment(refusal())
          }
        })
        group.partitionsPerSubscribedTopic = new Map([[TOPIC, []]])
      }
      return origSync(fields, record)
    })

    await consumer.run({
      autoCommit: false,
      eachMessage: async () => {},
    })
    await waitFor(() => seen.joins === 1, 'the automatic healing round')

    expect(withdrew).toBe(true)
    expect(refreshesAfterFirstApply).toBe(0)
    expect(refreshSpy).toHaveBeenCalledTimes(1)
    expect(syncCount).toBeGreaterThanOrEqual(2)
    expect(seen.assigned).toHaveLength(1)
    expect(seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(groups[0].authority.closed).toBe(false)
    expect(groups[0].ownership.isWithheld).toBe(false)
  })

  test('a withdrawal during a held assignment metadata refresh that rejects aborts the round and heals automatically', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open()
    const consumer = rig.consumer({ heartbeatInterval: 30 })
    const seen = { joins: 0, assigned: [] }
    consumer.on(consumer.events.PARTITIONS_ASSIGNED, ({ payload }) => seen.assigned.push(payload))
    consumer.on(consumer.events.GROUP_JOIN, () => {
      seen.joins += 1
    })
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })

    const origSync = rig.cluster.answerers.get('SyncGroup')
    let syncCount = 0
    const refreshEntered = gate()
    const refreshRelease = gate()
    let capturedGuard = null
    let refreshSpy = null
    let refreshesAfterFirstApply = null
    const applyResults = []
    rig.cluster.answer('SyncGroup', async (fields, record) => {
      syncCount += 1
      if (syncCount === 1) {
        const group = groups[0]
        const origApply = group.applyRebalanceResult.bind(group)
        jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
          const applied = await origApply(...args)
          if (refreshesAfterFirstApply === null) {
            refreshesAfterFirstApply = refreshSpy.mock.calls.length
          }
          applyResults.push(applied)
          return applied
        })
        refreshSpy = jest
          .spyOn(group.cluster, 'refreshMetadata')
          .mockImplementationOnce(async (opts) => {
            capturedGuard = opts?.guard ?? null
            refreshEntered.release()
            await refreshRelease.promise
            throw new Error('simulated refresh failure after withdrawal')
          })
        group.partitionsPerSubscribedTopic = new Map([[TOPIC, []]])
      }
      return origSync(fields, record)
    })

    const started = consumer.run({
      autoCommit: false,
      eachMessage: async () => {},
    })

    try {
      await refreshEntered.promise
      expect(capturedGuard).toEqual(expect.any(Function))
      expect(capturedGuard()).toBeNull()
      groups[0].withholdAssignment(refusal())
      const guardRefusal = capturedGuard()
      expect(guardRefusal).toBeInstanceOf(KafkaJSCommitFailedError)
      expect(guardRefusal.reason).toBe('assignment-refused')
    } finally {
      refreshRelease.release()
    }

    await started
    await waitFor(() => seen.joins === 1, 'the automatic healing round after rejected refresh')

    expect(refreshesAfterFirstApply).toBe(1)
    expect(refreshSpy).toHaveBeenCalledTimes(2)
    expect(applyResults[0]).toEqual({ aborted: true, assignment: [], added: [], revoked: [] })
    expect(applyResults.some((result) => !result.aborted)).toBe(true)
    expect(syncCount).toBeGreaterThanOrEqual(2)
    expect(seen.assigned).toHaveLength(1)
    expect(seen.assigned[0].partitions).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(groups[0].assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(groups[0].authority.closed).toBe(false)
    expect(groups[0].ownership.isWithheld).toBe(false)
  })
})

describe('KIP-848 lost recovery through target supersession', () => {
  let rig = null
  afterEach(async () => {
    jest.restoreAllMocks()
    await rig?.dispose()
    rig = null
  })

  test.each([
    ['narrower non-empty target', 'narrower', [{ topic: TOPIC, partitions: [0] }]],
    ['empty target', 'empty', []],
    ['unresolved target', 'unresolved', []],
  ])(
    'an aborted KIP-848 LOST apply retries under the same accepted membership when superseded by a %s',
    async (_, mode, expectedAssigned) => {
      const groups = captureGroups()
      rig = await CloseRig.open({ protocol: 'consumer', partitions: 2 })
      const consumer = rig.consumer()
      const lostEvents = []
      let lostHooks = 0
      consumer.on(consumer.events.PARTITIONS_LOST, ({ payload }) => lostEvents.push(payload))
      await consumer.connect()
      await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
      await consumer.run({
        autoCommit: false,
        rebalanceListener: {
          onPartitionsLost: async () => {
            lostHooks += 1
          },
        },
        eachMessage: async () => {},
      })
      const group = groups[0]
      await waitFor(() => group.groupMembership.state === 'STABLE', 'initial KIP-848 STABLE')
      const topicId = group.cluster.topicId(TOPIC)
      expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])

      // Withhold ownership, then fence the next positive-epoch heartbeat to trigger a real LOST round.
      const forgetSpy = jest.spyOn(group, 'forgetOwnedPartitions')
      group.withholdAssignment(refusal())
      expect(group.authority.closed).toBe(true)
      expect(group.ownership.isWithheld).toBe(true)

      const refreshEntered = gate()
      const refreshRelease = gate()
      const origRefresh = group.cluster.refreshMetadata.bind(group.cluster)
      let gatedRefresh = false
      jest.spyOn(group.cluster, 'refreshMetadata').mockImplementation(async (...args) => {
        if (!gatedRefresh) {
          gatedRefresh = true
          refreshEntered.release()
          await refreshRelease.promise
        }
        return origRefresh(...args)
      })

      let phase = 'fence'
      let epochZeroFrames = 0
      const epochZeroOwned = []
      const delayedWithheldOwned = []
      const shrunkAssignment =
        mode === 'narrower'
          ? { topicPartitions: [{ topicId, partitions: [0] }] }
          : mode === 'empty'
            ? { topicPartitions: [] }
            : { topicPartitions: [{ topicId: ID_B, partitions: [0] }] }

      rig.cluster.answer('ConsumerGroupHeartbeat', (fields) => {
        if (phase === 'fence' && fields.memberEpoch > 0) {
          phase = 'rejoin'
          return {
            errorCode: 110,
            errorMessage: 'fenced',
            memberId: fields.memberId,
            memberEpoch: fields.memberEpoch,
            heartbeatIntervalMs: 50,
            assignment: null,
          }
        }
        if (fields.memberEpoch === 0) {
          epochZeroFrames += 1
          epochZeroOwned.push(fields.topicPartitions)
          phase = 'shrink'
          // Force applyRebalanceResult into refreshMetadata after beforeSync builds partitionsPerSubscribedTopic.
          jest
            .spyOn(group, 'generatePartitionsPerSubscribedTopic')
            .mockReturnValueOnce(new Map([[TOPIC, [0]]]))
          return {
            memberId: fields.memberId,
            memberEpoch: 2,
            heartbeatIntervalMs: 50,
            assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
          }
        }
        if (phase === 'shrink' && gatedRefresh) {
          phase = 'steady'
          delayedWithheldOwned.push(fields.topicPartitions)
          return {
            memberId: fields.memberId,
            memberEpoch: 3,
            heartbeatIntervalMs: 50,
            assignment: shrunkAssignment,
          }
        }
        return {
          memberId: fields.memberId,
          memberEpoch: phase === 'steady' ? 3 : 2,
          heartbeatIntervalMs: 50,
          assignment: null,
        }
      })

      const usableInstalls = []
      const origApply = group.applyRebalanceResult.bind(group)
      jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
        const applied = await origApply(...args)
        if (!applied.aborted) usableInstalls.push(applied.assignment)
        return applied
      })

      try {
        await refreshEntered.promise
        const targetRevAtHold = group.groupMembership.targetRevision
        await waitFor(
          () =>
            group.groupMembership.memberEpoch === 3 &&
            group.groupMembership.targetRevision !== targetRevAtHold,
          'client accepted replacement epoch and target'
        )
      } finally {
        refreshRelease.release()
      }

      // The active LOST recovery retries under the same accepted membership and heals without stranding Fetch.
      await waitFor(
        () =>
          !group.authority.closed &&
          !group.ownership.isWithheld &&
          group.groupMembership.state === 'STABLE',
        'LOST recovery retired, acknowledged, and Fetch authority reopened'
      )
      expect(usableInstalls.length).toBeGreaterThanOrEqual(1)
      expect(usableInstalls[0]).toEqual(expectedAssigned)
      expect(group.groupMembership.sentFields.localAssignment.localEpoch).toBe(
        group.groupMembership.target.localEpoch
      )
      expect(epochZeroOwned).toEqual([[]])
      expect(delayedWithheldOwned).toEqual([[]])
      expect(group.assigned()).toEqual(expectedAssigned)
      expect(group.ownership.lost(group.ownership.token())).toBeNull()
      expect(epochZeroFrames).toBe(1)
      expect(forgetSpy).toHaveBeenCalledTimes(1)
      expect(lostEvents).toHaveLength(0)
      expect(lostHooks).toBe(0)

      // Once settled after the usable install, an unchanged heartbeat omits topicPartitions (null).
      const beforeSteady = rig.frames('ConsumerGroupHeartbeat').length
      await waitFor(
        () =>
          rig
            .frames('ConsumerGroupHeartbeat')
            .slice(beforeSteady)
            .some(({ fields }) => fields.topicPartitions === null),
        'ordinary diff omission restored after usable install'
      )
    }
  )

  test('an aborted non-LOST KIP-848 withheld apply completes a usable install and reopens Fetch when superseded by an empty target', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ protocol: 'consumer', partitions: 2 })
    const consumer = rig.consumer()
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      autoCommit: false,
      eachMessage: async () => {},
    })
    const group = groups[0]
    await waitFor(() => group.groupMembership.state === 'STABLE', 'initial KIP-848 STABLE')
    const topicId = group.cluster.topicId(TOPIC)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])

    // Withhold ownership without fencing: the next positive-epoch heartbeat shrinks target to [0]
    // and starts a cooperative REVOKED round.
    group.withholdAssignment(refusal())
    expect(group.authority.closed).toBe(true)
    expect(group.ownership.isWithheld).toBe(true)

    const refreshEntered = gate()
    const refreshRelease = gate()
    const origRefresh = group.cluster.refreshMetadata.bind(group.cluster)
    let gatedRefresh = false
    jest.spyOn(group.cluster, 'refreshMetadata').mockImplementation(async (...args) => {
      if (!gatedRefresh) {
        gatedRefresh = true
        refreshEntered.release()
        await refreshRelease.promise
      }
      return origRefresh(...args)
    })

    const usableInstalls = []
    const origApply = group.applyRebalanceResult.bind(group)
    jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
      const applied = await origApply(...args)
      if (!applied.aborted) usableInstalls.push(applied.assignment)
      return applied
    })

    let phase = 'narrow'
    let epochZeroAfterWithhold = 0
    rig.cluster.answer('ConsumerGroupHeartbeat', (fields) => {
      if (fields.memberEpoch === 0) {
        epochZeroAfterWithhold += 1
      }
      if (phase === 'narrow' && fields.memberEpoch > 0) {
        phase = 'empty'
        // Force applyRebalanceResult into refreshMetadata for target [0].
        jest
          .spyOn(group, 'generatePartitionsPerSubscribedTopic')
          .mockReturnValueOnce(new Map([[TOPIC, []]]))
        return {
          memberId: fields.memberId,
          memberEpoch: 2,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [{ topicId, partitions: [0] }] },
        }
      }
      if (phase === 'empty' && gatedRefresh) {
        phase = 'steady'
        return {
          memberId: fields.memberId,
          memberEpoch: 3,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [] },
        }
      }
      return {
        memberId: fields.memberId,
        memberEpoch: phase === 'steady' ? 3 : 2,
        heartbeatIntervalMs: 50,
        assignment: null,
      }
    })

    try {
      await refreshEntered.promise
      const targetRevAtHold = group.groupMembership.targetRevision
      expect(group.groupMembership.state).toBe('RECONCILING')
      await waitFor(
        () =>
          group.groupMembership.memberEpoch === 3 &&
          group.groupMembership.targetRevision !== targetRevAtHold &&
          group.groupMembership.target.byTopicId.size === 0,
        'client accepted empty replacement target'
      )
    } finally {
      refreshRelease.release()
    }

    // Without any further target change, the round completes an empty usable install, acknowledges,
    // and reopens Fetch authority.
    await waitFor(
      () =>
        !group.authority.closed &&
        !group.ownership.isWithheld &&
        group.groupMembership.state === 'STABLE',
      'non-LOST withheld apply completed empty install, acknowledged, and reopened Fetch'
    )
    expect(usableInstalls).toEqual([[]])
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.pendingResolved).toBeNull()
    expect(group.groupMembership.sentFields.localAssignment.localEpoch).toBe(
      group.groupMembership.target.localEpoch
    )
    expect(group.ownership.lost(group.ownership.token())).toBeNull()
    expect(epochZeroAfterWithhold).toBe(0)
  })

  test('a KIP-848 withdrawal with an empty target during yieldBetweenRounds completes a usable empty install and reopens Fetch', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ protocol: 'consumer', partitions: 2 })
    const consumer = rig.consumer()
    const revokedEntered = gate()
    const revokedRelease = gate()
    let holdNextRevoked = false
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      autoCommit: false,
      rebalanceListener: {
        onPartitionsRevoked: async ({ partitions }) => {
          if (!holdNextRevoked || partitions.length === 0) return
          holdNextRevoked = false
          revokedEntered.release()
          await revokedRelease.promise
        },
      },
      eachMessage: async () => {},
    })
    const group = groups[0]
    await waitFor(() => group.groupMembership.state === 'STABLE', 'initial KIP-848 STABLE')
    const topicId = group.cluster.topicId(TOPIC)
    expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0, 1] }])

    const yieldEntered = gate()
    const yieldRelease = gate()
    const origYield = group.rebalanceCoordinator.yieldBetweenRounds.bind(group.rebalanceCoordinator)
    let gatedYield = false
    jest.spyOn(group.rebalanceCoordinator, 'yieldBetweenRounds').mockImplementation(async () => {
      if (!gatedYield) {
        gatedYield = true
        yieldEntered.release()
        await yieldRelease.promise
        return
      }
      return origYield()
    })

    const usableInstalls = []
    const origApply = group.applyRebalanceResult.bind(group)
    jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
      const applied = await origApply(...args)
      if (!applied.aborted) usableInstalls.push(applied.assignment)
      return applied
    })

    let phase = 'shrink'
    let epochZeroAfterSetup = 0
    let armWithholdOnHeartbeat = false
    let withdrewOnHeartbeat = false
    consumer.on(consumer.events.HEARTBEAT, () => {
      if (armWithholdOnHeartbeat && !withdrewOnHeartbeat) {
        withdrewOnHeartbeat = true
        group.withholdAssignment(refusal())
      }
    })

    rig.cluster.answer('ConsumerGroupHeartbeat', (fields) => {
      if (fields.memberEpoch === 0) {
        epochZeroAfterSetup += 1
      }
      if (phase === 'shrink' && fields.memberEpoch > 0) {
        phase = 'reexpand'
        holdNextRevoked = true
        return {
          memberId: fields.memberId,
          memberEpoch: 2,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [{ topicId, partitions: [0] }] },
        }
      }
      if (phase === 'reexpand' && fields.memberEpoch >= 2) {
        phase = 'wait-for-yield'
        return {
          memberId: fields.memberId,
          memberEpoch: 3,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
        }
      }
      if (phase === 'empty' && gatedYield) {
        phase = 'steady'
        armWithholdOnHeartbeat = true
        return {
          memberId: fields.memberId,
          memberEpoch: 4,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [] },
        }
      }
      return {
        memberId: fields.memberId,
        memberEpoch:
          phase === 'steady' ? 4 : phase === 'wait-for-yield' || phase === 'empty' ? 3 : 2,
        heartbeatIntervalMs: 50,
        assignment: null,
      }
    })

    try {
      try {
        // Hold round 1's revoke hook so the client accepts a newer non-empty target [0, 1] while
        // ownership is still open, then release so the chain enters yieldBetweenRounds with an
        // ordinary non-withheld assignment-changed level.
        await revokedEntered.promise
        await waitFor(
          () =>
            group.groupMembership.memberEpoch === 3 &&
            group.groupMembership.target?.byTopicId.get(topicId)?.join(',') === '0,1',
          'client accepted newer non-empty target while revoke hook held'
        )
      } finally {
        revokedRelease.release()
      }

      await yieldEntered.promise
      expect(group.ownership.isWithheld).toBe(false)
      expect(group.authority.closed).toBe(false)
      expect(group.assigned()).toEqual([{ topic: TOPIC, partitions: [0] }])
      usableInstalls.length = 0

      // During the inter-round wait, withhold from the HEARTBEAT listener and deliver an empty
      // replacement target on that same heartbeat response.
      const targetRevAtYield = group.groupMembership.targetRevision
      phase = 'empty'
      await waitFor(
        () =>
          withdrewOnHeartbeat &&
          group.groupMembership.memberEpoch === 4 &&
          group.groupMembership.targetRevision !== targetRevAtYield &&
          group.groupMembership.target.byTopicId.size === 0,
        'client withheld and accepted empty replacement target during yieldBetweenRounds'
      )
      expect(group.ownership.isWithheld).toBe(true)
      expect(group.authority.closed).toBe(true)
      expect(group.needsReconciliation()).toBe(false)
    } finally {
      revokedRelease.release()
      yieldRelease.release()
    }

    await waitFor(
      () =>
        !group.authority.closed &&
        !group.ownership.isWithheld &&
        group.groupMembership.state === 'STABLE' &&
        group.groupMembership.sentFields.localAssignment.localEpoch ===
          group.groupMembership.target.localEpoch,
      'post-wait withheld round completed empty install, settled acknowledgement, and reopened Fetch'
    )
    expect(usableInstalls).toEqual([[]])
    expect(group.assigned()).toEqual([])
    expect(group.groupMembership.pendingResolved).toBeNull()
    expect(group.ownership.lost(group.ownership.token())).toBeNull()
    expect(epochZeroAfterSetup).toBe(0)
  })

  test('an ordinary non-withheld KIP-848 LOST recovery installs normally without supersession abort', async () => {
    const groups = captureGroups()
    rig = await CloseRig.open({ protocol: 'consumer', partitions: 2 })
    const consumer = rig.consumer()
    const lostEvents = []
    consumer.on(consumer.events.PARTITIONS_LOST, ({ payload }) => lostEvents.push(payload))
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      autoCommit: false,
      eachMessage: async () => {},
    })
    const group = groups[0]
    await waitFor(() => group.groupMembership.state === 'STABLE', 'initial KIP-848 STABLE')
    const topicId = group.cluster.topicId(TOPIC)

    const refreshEntered = gate()
    const refreshRelease = gate()
    const origRefresh = group.cluster.refreshMetadata.bind(group.cluster)
    let gatedRefresh = false
    jest.spyOn(group.cluster, 'refreshMetadata').mockImplementation(async (...args) => {
      if (!gatedRefresh) {
        gatedRefresh = true
        refreshEntered.release()
        await refreshRelease.promise
      }
      return origRefresh(...args)
    })

    const usableInstalls = []
    const origApply = group.applyRebalanceResult.bind(group)
    jest.spyOn(group, 'applyRebalanceResult').mockImplementation(async (...args) => {
      const applied = await origApply(...args)
      if (!applied.aborted) usableInstalls.push(applied.assignment)
      return applied
    })

    let phase = 'fence'
    let epochZeroFrames = 0
    rig.cluster.answer('ConsumerGroupHeartbeat', (fields) => {
      if (phase === 'fence' && fields.memberEpoch > 0) {
        phase = 'rejoin'
        return {
          errorCode: 110,
          errorMessage: 'fenced',
          memberId: fields.memberId,
          memberEpoch: fields.memberEpoch,
          heartbeatIntervalMs: 50,
          assignment: null,
        }
      }
      if (fields.memberEpoch === 0) {
        epochZeroFrames += 1
        phase = 'shrink'
        jest
          .spyOn(group, 'generatePartitionsPerSubscribedTopic')
          .mockReturnValueOnce(new Map([[TOPIC, [0]]]))
        return {
          memberId: fields.memberId,
          memberEpoch: 2,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
        }
      }
      if (phase === 'shrink' && gatedRefresh) {
        phase = 'steady'
        return {
          memberId: fields.memberId,
          memberEpoch: 3,
          heartbeatIntervalMs: 50,
          assignment: { topicPartitions: [{ topicId, partitions: [0] }] },
        }
      }
      return {
        memberId: fields.memberId,
        memberEpoch: phase === 'steady' ? 3 : 2,
        heartbeatIntervalMs: 50,
        assignment: null,
      }
    })

    try {
      await refreshEntered.promise
      const targetRevAtHold = group.groupMembership.targetRevision
      await waitFor(
        () =>
          group.groupMembership.memberEpoch === 3 &&
          group.groupMembership.targetRevision !== targetRevAtHold,
        'client accepted replacement epoch and target'
      )
    } finally {
      refreshRelease.release()
    }

    await waitFor(
      () =>
        group.groupMembership.state === 'STABLE' &&
        group.assigned().length === 1 &&
        group.assigned()[0].partitions.length === 1,
      'ordinary LOST recovery installed first target and converged to replacement target'
    )
    expect(usableInstalls[0]).toEqual([{ topic: TOPIC, partitions: [0, 1] }])
    expect(usableInstalls[usableInstalls.length - 1]).toEqual([{ topic: TOPIC, partitions: [0] }])
    expect(epochZeroFrames).toBe(1)
    expect(group.authority.closed).toBe(false)
    expect(group.ownership.isWithheld).toBe(false)
    expect(lostEvents).toHaveLength(1)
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
