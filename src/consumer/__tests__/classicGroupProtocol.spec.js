const fs = require('fs')
const path = require('path')
const vm = require('vm')
const apiKeys = require('../../protocol/requests/apiKeys')
const Encoder = require('../../protocol/encoder')
const Decoder = require('../../protocol/decoder')
const { Kafka } = require('../../../index')
const { LEVELS } = require('../../loggers')
const { createScriptedCluster, groupScript } = require('../../../testHelpers/scriptedCluster')
const { pump } = require('./fixtures/lifecycleCase')
const { ClassicGroupCoordinator, STATES } = require('../../../testHelpers/classicGroupCoordinator')
const { MemberMetadata, MemberAssignment } = require('../assignerProtocol')
const { readOwnedPartitions } = require('../groupProtocol/subscriptionReaders')
const { readSyncAssignment } = require('../assignmentRows')
const privateBytes = require('../groupProtocol/privateBytes')
const OwnedPartitionClaims = require('../groupProtocol/ownedPartitionClaims')
const { createFakeCoordinator, trackFixtures } = require('./fixtures/fetchHarness')
const encodeRows = require('./fixtures/encodeRows')
const ClassicGroupProtocol = require('../groupProtocol/classic')
const AssignerOffers = require('../groupProtocol/assignerOffers')
const { COOPERATIVE, EAGER } = require('../groupProtocol/interface')
const cooperativeSticky = require('../assigners/cooperativeStickyAssigner')
const ConsumerGroup = require('../consumerGroup')
const RebalanceCoordinator = require('../rebalanceCoordinator')
const PollTimer = require('../pollTimer')
const IdleWait = require('../idleWait')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const {
  events: { GROUP_JOIN, PARTITIONS_REVOKED },
} = require('../instrumentationEvents')
const { newLogger } = require('testHelpers')
const {
  withCoordinatorLeases,
  withGroupCoordinator,
} = require('../../../testHelpers/coordinatorLeases')
const Generation = require('../../producer/generation')
const GroupOwnership = require('../groupOwnership')
const {
  KafkaJSError,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSPartialMessageError,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
} = require('../../errors')
const { exchangeAuthority } = require('../lookupRefusals')
const syncGroupV5 = require('../../protocol/requests/syncGroup/v5/request')
const syncGroupV5Wire = require('../../../testHelpers/wire/syncGroupV5')
const { createErrorFromCode } = require('../../protocol/error')
const sleep = require('../../utils/sleep')

const FIXTURES = path.join(__dirname, 'fixtures', 'classicGroupProtocol')

trackFixtures()

/** Rounds the cases below begin, retired after each case. */
const rounds = []

const { createRoundOwner } = require('./fixtures/roundOwner')

/** @returns {object} a real round over a private idle wait, for a protocol call made directly */
const realRound = () => {
  const group = createRoundOwner({
    idleWait: new IdleWait(),
    rebalanceTimeout: 60000,
    cluster: { allowAutoTopicCreation: true },
    isStopping: () => false,
  })
  const round = group.beginRebalanceRound()
  rounds.push(round)
  return round
}

afterEach(() => rounds.splice(0).forEach((round) => round.retire()))

// Every value here is pinned: a golden frame that contains a timestamp or a generated id records
// nothing. The metadata bytes come from the shipped v0 subscription encoder.
const GROUP_ID = 'golden-group'
const MEMBER_ID = 'golden-member-1'
const GROUP_INSTANCE_ID = 'golden-instance-1'
const GENERATION_ID = 7
const SESSION_TIMEOUT = 30000
const REBALANCE_TIMEOUT = 60000
const TOPICS = ['golden-topic-a', 'golden-topic-b']
const PROTOCOL_METADATA = MemberMetadata.encode({ version: 0, topics: TOPICS })
const MEMBER_ASSIGNMENT = MemberAssignment.encode({
  version: 0,
  assignment: { 'golden-topic-a': [0, 1], 'golden-topic-b': [0] },
})

/**
 * A JoinGroup v5 answer.
 * @param {object} [fields]
 * @param {number} [fields.errorCode]
 * @param {string} [fields.protocolName] the protocol the coordinator selected
 * @param {string} [fields.leaderId]
 * @param {string} [fields.memberId] the id the answer gives this member
 * @param {{ memberId: string, metadata: Buffer, groupInstanceId?: string|null }[]} [fields.members]
 *   the leader's member list; a member's instance id is the golden one unless it names its own
 * @returns {Buffer}
 */
const joinResponse = ({
  errorCode = 0,
  protocolName = 'RoundRobinAssigner',
  leaderId = MEMBER_ID,
  memberId = MEMBER_ID,
  members = [{ memberId: MEMBER_ID, metadata: PROTOCOL_METADATA }],
} = {}) =>
  new Encoder()
    .writeInt32(0)
    .writeInt16(errorCode)
    .writeInt32(GENERATION_ID)
    .writeString(protocolName)
    .writeString(leaderId)
    .writeString(memberId)
    .writeArray(
      members.map((member) =>
        new Encoder()
          .writeString(member.memberId)
          .writeString(
            member.groupInstanceId === undefined ? GROUP_INSTANCE_ID : member.groupInstanceId
          )
          .writeBytes(member.metadata)
      )
    ).buffer

const joinGroupResponse = (protocolName = 'RoundRobinAssigner') => joinResponse({ protocolName })

const syncGroupResponse = () =>
  new Encoder().writeInt32(0).writeInt16(0).writeBytes(MEMBER_ASSIGNMENT).buffer

const emptyResponse = () => new Encoder().writeInt32(0).writeInt16(0).buffer

const leaveGroupResponse = () => new Encoder().writeInt32(0).writeInt16(0).writeArray([]).buffer

const answer = ({ apiKey }) => {
  switch (apiKey) {
    case apiKeys.JoinGroup:
      return joinGroupResponse()
    case apiKeys.SyncGroup:
      return syncGroupResponse()
    case apiKeys.Heartbeat:
      return emptyResponse()
    case apiKeys.LeaveGroup:
      return leaveGroupResponse()
    default:
      throw new Error(`unexpected apiKey ${apiKey}`)
  }
}

/**
 * Reads a committed frame fixture.
 * @param {string} name
 * @returns {{ apiKey: number, apiVersion: number, body: string }}
 */
const readFixture = (name) =>
  JSON.parse(fs.readFileSync(path.join(FIXTURES, `${name}.json`), 'utf8'))

/**
 * Drives the four classic group requests once each, in the order a real member makes them.
 * @returns {Promise<(apiKey: number) => { apiKey: number, apiVersion: number, body: Buffer }>}
 */
const recordFrames = async () => {
  const { broker, bodyOf } = await createFakeCoordinator(answer)

  const assigner = {
    name: 'RoundRobinAssigner',
    protocol: () => ({ name: 'RoundRobinAssigner', metadata: PROTOCOL_METADATA }),
    assign: async () => [{ memberId: MEMBER_ID, memberAssignment: MEMBER_ASSIGNMENT }],
  }

  const protocol = new ClassicGroupProtocol({
    cluster: withGroupCoordinator(
      { refreshMetadata: async () => {}, findTopicPartitionMetadata: () => [] },
      broker
    ),
    groupId: GROUP_ID,
    groupInstanceId: GROUP_INSTANCE_ID,
    sessionTimeout: SESSION_TIMEOUT,
    rebalanceTimeout: REBALANCE_TIMEOUT,
    assigners: [assigner],
    instrumentationEmitter: new InstrumentationEventEmitter(),
    logger: newLogger(),
  })

  // The recorded frames belong to a member that already has an id; a very first join would send
  // an empty one and produce different bytes.
  protocol.memberId = MEMBER_ID

  await protocol.rebalance({
    topics: TOPICS,
    topicsSubscribed: TOPICS,
    beforeSync: () => {},
    round: realRound(),
  })
  await protocol.heartbeat({ interval: 0 })
  await protocol.leave()

  return bodyOf
}

/**
 * A bare classic protocol, with only the constructor fields it actually reads.
 * @param {Object} [overrides] merged last, so a case can set `heartbeatInterval`
 * @returns {ClassicGroupProtocol}
 */
const buildProtocol = (overrides = {}) =>
  new ClassicGroupProtocol({
    cluster: withCoordinatorLeases({}),
    groupId: 'seam-group',
    groupInstanceId: null,
    sessionTimeout: SESSION_TIMEOUT,
    rebalanceTimeout: REBALANCE_TIMEOUT,
    assigners: [],
    instrumentationEmitter: new InstrumentationEventEmitter(),
    logger: newLogger(),
    ...overrides,
  })

/**
 * A `ConsumerGroup` with a stub cluster, used to exercise the membership accessors and the
 * join/sync retry contract without a broker.
 * @param {number} retries
 * @returns {ConsumerGroup}
 */
const buildAccessorGroup = (retries) =>
  new ConsumerGroup({
    retry: { retries },
    cluster: {
      connect: async () => {},
      refreshMetadata: async () => {},
      refreshMetadataIfNecessary: async () => {},
      committedOffsets: () => ({}),
      findTopicPartitionMetadata: () => [],
      onPartitionRouted: () => () => {},
    },
    groupId: 'accessor-group',
    topics: ['accessor-topic'],
    topicConfigurations: { 'accessor-topic': {} },
    logger: newLogger(),
    instrumentationEmitter: new InstrumentationEventEmitter(),
    assigners: [],
    sessionTimeout: 30000,
    rebalanceTimeout: 60000,
    maxBytesPerPartition: 1048576,
    minBytes: 1,
    maxBytes: 1048576,
    maxWaitTimeInMs: 100,
    autoCommit: false,
    autoCommitInterval: null,
    autoCommitThreshold: null,
    isolationLevel: 0,
    rackId: '',
    checkCrcs: true,
    groupInstanceId: 'accessor-instance',
    metadataMaxAge: 300000,
  })

describe('Consumer > classic group protocol > golden frames', () => {
  const CASES = [
    ['joinGroup_v5_request', apiKeys.JoinGroup, 5],
    ['syncGroup_v3_request', apiKeys.SyncGroup, 3],
    ['heartbeat_v3_request', apiKeys.Heartbeat, 3],
    ['leaveGroup_v3_request', apiKeys.LeaveGroup, 3],
  ]

  let bodyOf

  beforeEach(async () => {
    bodyOf = await recordFrames()
  })

  test.each(CASES)('%s is byte-identical to the recorded frame', (name, apiKey, apiVersion) => {
    const fixture = readFixture(name)
    const written = bodyOf(apiKey)

    expect(written.apiKey).toEqual(fixture.apiKey)
    expect(written.apiVersion).toEqual(fixture.apiVersion)
    expect(written.apiVersion).toEqual(apiVersion)
    expect(written.body.toString('hex')).toEqual(fixture.body)
  })

  it('negotiates the pinned versions rather than whatever the client implements', () => {
    // The negative control for the pinned ApiVersions table: if the table were ignored, a future
    // JoinGroup v6 in this repo would silently re-record every frame.
    expect(CASES.map(([, apiKey]) => bodyOf(apiKey).apiVersion)).toEqual([5, 3, 3, 3])
  })
})

describe('Consumer > classic group protocol > membership accessors', () => {
  const FIELDS = [
    ['memberId', 'member-9'],
    ['generationId', 42],
    ['leaderId', 'leader-9'],
    ['members', [{ memberId: 'member-9' }]],
    ['groupProtocol', 'RoundRobinAssigner'],
    ['groupInstanceId', null],
    ['coordinator', { heartbeat: () => {} }],
    ['lastRequest', 0],
  ]

  test.each(FIELDS)('%s reads and writes through to the protocol', (field, value) => {
    const group = buildAccessorGroup(0)

    group[field] = value

    expect(group.groupMembership[field]).toEqual(value)
    expect(group[field]).toEqual(value)
  })

  it('keeps warnIfStaticMembershipInactive callable on the group', () => {
    const group = buildAccessorGroup(0)
    group.coordinator = { negotiatedVersion: () => 4 }
    // The group's logger object is the protocol's logger object: it is not re-namespaced, so a
    // spy installed here observes what the protocol writes.
    const warn = jest.spyOn(group.logger, 'warn')

    group.warnIfStaticMembershipInactive()

    expect(warn).toHaveBeenCalledWith(
      'groupInstanceId is set but the broker negotiated JoinGroup v4 - static membership is inactive',
      expect.objectContaining({ negotiatedVersion: 4 })
    )
  })
})

describe('Consumer > classic group protocol > joinAndSync contract', () => {
  const rebalancing = () => {
    const error = new Error('rebalance in progress')
    error.type = 'REBALANCE_IN_PROGRESS'
    error.code = 27
    return error
  }

  const buildGroup = (retries) => {
    const group = buildAccessorGroup(retries)
    group.applyRebalanceResult = jest.fn(async () => ({
      assignment: [],
      added: [],
      revoked: [],
    }))
    group.assigned = () => []
    return group
  }

  it('retries the whole join+sync sequence on a rebalance error and returns the sync result', async () => {
    const group = buildGroup(2)
    const rebalance = jest
      .spyOn(group.groupMembership, 'rebalance')
      .mockRejectedValueOnce(rebalancing())
      .mockResolvedValueOnce({ assignment: { 'accessor-topic': [0] } })

    await expect(group.joinAndSync()).resolves.toEqual({
      assignment: { 'accessor-topic': [0] },
    })
    expect(rebalance).toHaveBeenCalledTimes(2)
  })

  it('clears the member id and retries on UNKNOWN_MEMBER_ID', async () => {
    const group = buildGroup(2)
    group.memberId = 'stale-member'
    const unknown = new Error('unknown member')
    unknown.type = 'UNKNOWN_MEMBER_ID'

    jest
      .spyOn(group.groupMembership, 'rebalance')
      .mockRejectedValueOnce(unknown)
      .mockResolvedValueOnce({ assignment: {} })

    await group.joinAndSync()

    // The remap ran before the retry: the stale id was dropped, so the second attempt joined
    // with an empty member id and took whatever the coordinator handed back.
    expect(group.memberId).toBeNull()
    expect(group.groupMembership.rebalance).toHaveBeenCalledTimes(2)
  })

  it('retries a lost connection without spending a retry while the outage is shorter than the session timeout', async () => {
    const group = buildGroup(0)
    const lost = new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
      code: 'ECONNREFUSED',
    })
    const rebalance = jest
      .spyOn(group.groupMembership, 'rebalance')
      .mockRejectedValueOnce(lost)
      .mockResolvedValueOnce({ assignment: {} })

    await expect(group.joinAndSync()).resolves.toEqual({ assignment: {} })
    expect(rebalance).toHaveBeenCalledTimes(2)
  })

  it.each([
    [
      'a lost connection',
      () =>
        new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
          code: 'ECONNREFUSED',
        }),
    ],
    ['COORDINATOR_NOT_AVAILABLE (15)', () => createErrorFromCode(15)],
    ['COORDINATOR_LOAD_IN_PROGRESS (14)', () => createErrorFromCode(14)],
  ])(
    'ends the join as a stop when a stop arrives during an attempt that fails with %s after the outage bound',
    async (_name, failed) => {
      const group = buildGroup(0)
      group.sessionTimeout = 10
      group.backoff = { initial: () => 0 }
      const rebalance = jest
        .spyOn(group.groupMembership, 'rebalance')
        .mockRejectedValueOnce(failed())
        .mockImplementationOnce(async () => {
          group.rebalanceCoordinator = { runner: { stopRequested: true } }
          await sleep(30)
          throw failed()
        })

      await expect(group.joinAndSync()).rejects.toMatchObject({ type: 'CONSUMER_STOPPING' })
      expect(rebalance).toHaveBeenCalledTimes(2)
    }
  )

  it("leaves a consumer-protocol member's lost connection to the counted retries", async () => {
    const group = buildGroup(0)
    Object.defineProperty(group, 'kind', { value: 'consumer' })
    const lost = new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
      code: 'ECONNREFUSED',
    })
    jest.spyOn(group.groupMembership, 'rebalance').mockRejectedValue(lost)

    await expect(group.joinAndSync()).rejects.toBe(lost)
    expect(group.groupMembership.rebalance).toHaveBeenCalledTimes(1)
  })

  it('bails without retrying on any other error', async () => {
    const group = buildGroup(5)
    jest
      .spyOn(group.groupMembership, 'rebalance')
      .mockRejectedValue(new Error('assigner not found'))

    await expect(group.joinAndSync()).rejects.toThrow('assigner not found')
    expect(group.groupMembership.rebalance).toHaveBeenCalledTimes(1)
  })

  it('is one exchange: it neither applies the result nor reports the round', async () => {
    const group = buildGroup(0)
    const result = { assignment: { 'accessor-topic': [0] }, userData: null }
    jest.spyOn(group.groupMembership, 'rebalance').mockResolvedValue(result)
    // `InstrumentationEventEmitter` exposes only `emit` and `addListener` - there is no `on`,
    // and calling one is a TypeError, not a failing assertion.
    const groupJoin = jest.fn()
    group.instrumentationEmitter.addListener(GROUP_JOIN, groupJoin)

    await expect(group.joinAndSync()).resolves.toEqual(result)

    expect(group.applyRebalanceResult).not.toHaveBeenCalled()
    expect(groupJoin).not.toHaveBeenCalled()
  })
})

describe('Consumer > groupProtocol > ClassicGroupProtocol > the seam members the two protocols share', () => {
  it('identifies itself as the classic protocol', () => {
    expect(buildProtocol().kind).toEqual('classic')
  })

  it('reports the configured heartbeat interval, and nothing at all when it has none', () => {
    expect(buildProtocol({ heartbeatInterval: 5000 }).heartbeatInterval()).toEqual(5000)
    // Not a default of its own: an unconfigured protocol leaves the cadence to whoever schedules
    // the heartbeats, which is the interval that consumer was already built with.
    expect(buildProtocol().heartbeatInterval()).toBeNull()
  })

  it('answers the new seam members without doing anything', async () => {
    const protocol = buildProtocol()

    expect(protocol.needsReconciliation()).toBe(false)
    expect(protocol.onMembershipError(new Error('boom'))).toBeUndefined()
    expect(protocol.onStopRequested()).toBeUndefined()
    await expect(protocol.leaveForPollExpiry()).resolves.toBeUndefined()
  })
})

describe('Consumer > classic group protocol > the leader round guards', () => {
  const refusal = new Error('round retired')

  /** @param {number} [refuseFrom] 1-based guard call from which the round refuses */
  const fakeRound = (refuseFrom = Infinity, overrides = {}) => {
    let calls = 0
    return {
      guard: jest.fn(() => (++calls >= refuseFrom ? refusal : null)),
      wait: (operation) => operation(),
      roundDeadlineAt: performance.now() + 60000,
      allowAutoTopicCreation: true,
      ...overrides,
    }
  }

  const leader = (overrides = {}) => {
    const protocol = buildProtocol({
      cluster: withCoordinatorLeases({
        findTopicPartitionMetadata: () => [],
        refreshMetadata: async () => {},
        groupMetadata: async () => ({ topicMetadata: [], brokers: [] }),
      }),
      logger: newLogger(),
      ...overrides,
    })
    Object.assign(protocol, {
      leaderId: 'm1',
      memberId: 'm1',
      groupProtocol: 'custom',
      selectedAssigner: protocol.assigners[0] ?? null,
      members: [],
    })
    return protocol
  }

  it('refuses before reading any metadata when the round already retired', async () => {
    const protocol = leader()
    const findTopicPartitionMetadata = jest.spyOn(protocol.cluster, 'findTopicPartitionMetadata')
    await expect(protocol.leaderMetadata([], ['a'], fakeRound(1))).rejects.toBe(refusal)
    expect(findTopicPartitionMetadata).not.toHaveBeenCalled()
  })

  it('throws the guard error when the round deadline passed before the group topics load', async () => {
    const protocol = leader()
    const groupMetadata = jest.spyOn(protocol.cluster, 'groupMetadata')
    const members = [
      { memberId: 'm2', memberMetadata: MemberMetadata.encode({ version: 0, topics: ['b'] }) },
    ]
    const round = fakeRound(2, { roundDeadlineAt: performance.now() - 1 })
    await expect(protocol.leaderMetadata(members, ['a'], round)).rejects.toBe(refusal)
    expect(groupMetadata).not.toHaveBeenCalled()
  })

  it('keeps only requested, healthy group topics from the snapshot', async () => {
    const protocol = leader()
    const rows = [{ partitionId: 0, leader: 1, replicas: [1] }]
    const groupMetadata = jest.spyOn(protocol.cluster, 'groupMetadata').mockResolvedValue({
      brokers: [],
      topicMetadata: [
        { topic: 'b', topicErrorCode: 0, partitionMetadata: rows },
        { topic: 'broken', topicErrorCode: 3, partitionMetadata: [] },
        { topic: 'unrequested', topicErrorCode: 0, partitionMetadata: rows },
      ],
    })
    const warn = jest.spyOn(protocol.logger, 'warn')
    const members = [
      {
        memberId: 'm2',
        memberMetadata: MemberMetadata.encode({ version: 0, topics: ['b', 'broken'] }),
      },
    ]
    const { groupTopics, groupTopicMetadata } = await protocol.leaderMetadata(
      members,
      ['a'],
      fakeRound()
    )
    expect(groupTopics).toEqual(['a', 'b', 'broken'])
    expect([...groupTopicMetadata.keys()].sort()).toEqual(['a', 'b'])
    expect(groupMetadata).toHaveBeenCalledWith(expect.objectContaining({ topics: ['b', 'broken'] }))
    expect(warn).toHaveBeenCalledWith('Skipping unavailable group topic', {
      topic: 'broken',
      topicErrorCode: 3,
    })
  })

  it('refuses at the end of the snapshot when the round retired meanwhile', async () => {
    await expect(leader().leaderMetadata([], ['a'], fakeRound(2))).rejects.toBe(refusal)
  })

  it('fails the leader sync when the coordinator picked an assignor this member lacks', async () => {
    const protocol = leader()
    await expect(
      protocol.sync({
        topics: ['a'],
        topicsSubscribed: ['a'],
        beforeSync: jest.fn(),
        round: fakeRound(),
      })
    ).rejects.toThrow('Unsupported partition assigner "custom"')
  })

  it('drops the selected assigner of the joined membership with its leader and selected protocol when the generation is reset', () => {
    const protocol = leader({ assigners: [{ name: 'custom', assign: async () => [] }] })
    expect(protocol.selectedAssigner).toBe(protocol.assigners[0])

    protocol.resetGeneration()

    expect(protocol.leaderId).toBeNull()
    expect(protocol.groupProtocol).toBeNull()
    expect(protocol.selectedAssigner).toBeNull()
  })

  it('empties owned partitions and advances the owned revision before assigner reset callbacks run, even when an assigner throws', () => {
    const failure = new Error('assigner reset failed')
    const observations = []
    const first = {
      name: 'first',
      assign: async () => [],
      onAssignment: jest.fn((assignment, meta) => {
        observations.push({
          assigner: 'first',
          assignment,
          meta,
          owned: protocol.owned(),
          ownedRevision: protocol.ownedRevision,
        })
        throw failure
      }),
    }
    const second = {
      name: 'second',
      assign: async () => [],
      onAssignment: jest.fn((assignment, meta) => {
        observations.push({
          assigner: 'second',
          assignment,
          meta,
          owned: protocol.owned(),
          ownedRevision: protocol.ownedRevision,
        })
      }),
    }
    const protocol = leader({ assigners: [first, second] })
    protocol.generationId = 7
    protocol.setOwned([{ topic: 'topic-a', partitions: [0, 1] }])
    const revisionBefore = protocol.ownedRevision
    expect(protocol.owned()).toEqual([{ topic: 'topic-a', partitions: [0, 1] }])

    let thrown
    try {
      protocol.resetGeneration({ clearMemberId: true })
    } catch (error) {
      thrown = error
    }

    expect(thrown).toBe(failure)
    expect(first.onAssignment).toHaveBeenCalledTimes(1)
    expect(second.onAssignment).toHaveBeenCalledTimes(1)
    expect(observations).toEqual([
      {
        assigner: 'first',
        assignment: null,
        meta: { generationId: -1, groupProtocol: null },
        owned: [],
        ownedRevision: revisionBefore + 1,
      },
      {
        assigner: 'second',
        assignment: null,
        meta: { generationId: -1, groupProtocol: null },
        owned: [],
        ownedRevision: revisionBefore + 1,
      },
    ])
    expect(protocol.owned()).toEqual([])
    expect(protocol.ownedRevision).toBe(revisionBefore + 1)
    expect(protocol.generationId).toBeNull()
    expect(protocol.memberId).toBeNull()
    expect(protocol.leaderId).toBeNull()
    expect(protocol.groupProtocol).toBeNull()
    expect(protocol.selectedAssigner).toBeNull()
  })

  it('does not upload an assignment once the round retired during the assign window', async () => {
    const syncGroup = jest.fn()
    const beforeSync = jest.fn()
    const protocol = leader({ assigners: [{ name: 'custom', assign: async () => [] }] })
    protocol.cluster.findGroupCoordinator = async () => ({ syncGroup })
    await expect(
      protocol.sync({ topics: ['a'], topicsSubscribed: ['a'], beforeSync, round: fakeRound(3) })
    ).rejects.toBe(refusal)
    expect(beforeSync).not.toHaveBeenCalled()
    expect(syncGroup).not.toHaveBeenCalled()
  })

  it('passes a member assigned nothing and still names the owners of a real conflict', () => {
    const protocol = leader()
    const owned = MemberMetadata.encode({
      version: 1,
      topics: ['a'],
      userData: Buffer.alloc(0),
      ownedPartitions: [{ topic: 'a', partitions: [0] }],
    })
    const members = [{ memberId: 'm1', memberMetadata: owned }]
    const assignment = [
      { memberId: 'm3', memberAssignment: Buffer.alloc(0) },
      {
        memberId: 'm2',
        memberAssignment: MemberAssignment.encode({ version: 1, assignment: { a: [0] } }),
      },
    ]
    expect(() => protocol.ownershipOf(members).assertPlan(assignment)).toThrow(
      'a-0 to m2 while m1 still owns it'
    )
  })

  it('an eager leader whose own assigner writes one byte for a member stops before SyncGroup, naming the assigner and the member', async () => {
    const syncGroup = jest.fn()
    const protocol = leader({
      assigners: [
        {
          name: 'custom',
          assign: async () => [
            { memberId: 'm1', memberAssignment: Buffer.alloc(0) },
            { memberId: 'm2', memberAssignment: Buffer.from([0]) },
          ],
        },
      ],
    })
    protocol.cluster.findGroupCoordinator = async () => ({ syncGroup })

    const failure = await protocol
      .sync({ topics: ['a'], topicsSubscribed: ['a'], beforeSync: jest.fn(), round: fakeRound() })
      .catch((error) => error)

    expect(failure).toBeInstanceOf(KafkaJSNonRetriableError)
    expect({ type: failure.type, message: failure.message }).toEqual({
      type: 'INVALID_ASSIGNER_OUTPUT',
      message:
        'Partition assigner "custom" produced an unusable assignment: its output for member m2 carries an assignment shorter than its version',
    })
    expect(syncGroup).not.toHaveBeenCalled()
  })

  /** The rows `a:[0]` then `a:[1]`. */
  const repeatedRows = new Encoder()
    .writeInt16(1)
    .writeArray([
      new Encoder().writeString('a').writeArray([0]),
      new Encoder().writeString('a').writeArray([1]),
    ])
    .writeBytes(Buffer.alloc(0)).buffer

  /**
   * The row `a:[0]` then a row `b` whose partition list is the null array: this client refuses the
   * whole assignment, while an older reader applies `a-0` and reads the null list as empty.
   */
  const nullListRows = new Encoder()
    .writeInt16(1)
    .writeArray([
      new Encoder().writeString('a').writeArray([0]),
      new Encoder().writeString('b').writeInt32(-1),
    ])
    .writeBytes(Buffer.alloc(0)).buffer

  /**
   * A cooperative leader `m1` whose custom assigner hands `m3` the bytes `rows`, as a coordinator
   * relays them unread, while `m2` advertises `owned` of topic `a`.
   * @param {number[]} owned
   * @param {Buffer} [rows]
   * @returns {{ protocol: ClassicGroupProtocol, syncGroup: jest.Mock }}
   */
  const cooperativeLeader = (owned, rows = repeatedRows) => {
    const protocol = leader({
      mode: COOPERATIVE,
      assigners: [
        {
          name: 'custom',
          assign: async () => [
            { memberId: 'm1', memberAssignment: Buffer.alloc(0) },
            { memberId: 'm2', memberAssignment: Buffer.alloc(0) },
            { memberId: 'm3', memberAssignment: rows },
          ],
        },
      ],
    })
    const subscription = (ownedPartitions) =>
      MemberMetadata.encode({
        version: 1,
        topics: ['a'],
        userData: Buffer.alloc(0),
        ownedPartitions,
      })
    protocol.members = [
      { memberId: 'm1', memberMetadata: subscription([]) },
      {
        memberId: 'm2',
        memberMetadata: subscription(owned.length ? [{ topic: 'a', partitions: owned }] : []),
      },
      { memberId: 'm3', memberMetadata: subscription([]) },
    ]
    const syncGroup = jest.fn(async () => ({ memberAssignment: Buffer.alloc(0) }))
    protocol.cluster.findGroupCoordinator = async () => ({ syncGroup })
    return { protocol, syncGroup }
  }

  it('checks a cooperative assignment against every row of a repeated topic, and sends no SyncGroup while another member owns a partition of an earlier row', async () => {
    const { protocol, syncGroup } = cooperativeLeader([0])

    await expect(
      protocol.sync({
        topics: ['a'],
        topicsSubscribed: ['a'],
        beforeSync: jest.fn(),
        round: fakeRound(),
      })
    ).rejects.toThrow('a-0 to m3 while m2 still owns it')
    expect(syncGroup).not.toHaveBeenCalled()
  })

  it('sends the same repeated rows once no other member owns their partitions', async () => {
    const { protocol, syncGroup } = cooperativeLeader([])

    await expect(
      protocol.sync({
        topics: ['a'],
        topicsSubscribed: ['a'],
        beforeSync: jest.fn(),
        round: fakeRound(),
      })
    ).resolves.toMatchObject({ assignment: {} })
    expect(syncGroup).toHaveBeenCalledTimes(1)
    expect(syncGroup.mock.calls[0][0].groupAssignment).toContainEqual({
      memberId: 'm3',
      memberAssignment: expect.any(Buffer),
    })
  })

  it.each([
    ['owns one of its partitions', [0]],
    ['owns none of its partitions', []],
  ])(
    'a cooperative leader refuses bytes its own assigner wrote that a member cannot use while another member %s, and sends no SyncGroup',
    async (_, owned) => {
      const { protocol, syncGroup } = cooperativeLeader(owned, nullListRows)

      await expect(
        protocol.sync({
          topics: ['a'],
          topicsSubscribed: ['a'],
          beforeSync: jest.fn(),
          round: fakeRound(),
        })
      ).rejects.toMatchObject({
        type: 'INVALID_ASSIGNER_OUTPUT',
        message:
          'Partition assigner "custom" produced an unusable assignment: its output for member m3 carries a null partition list for topic b',
      })
      expect(syncGroup).not.toHaveBeenCalled()
    }
  )
})

describe('Consumer > classic group protocol > coordinator publication', () => {
  /** @returns {object} a real membership and lookup held at the cluster boundary */
  const heldLookup = () => {
    let resolve
    const answer = new Promise((done) => (resolve = done))
    const ownership = new GroupOwnership()
    const protocol = buildProtocol({
      ownership,
      cluster: withCoordinatorLeases({ findGroupCoordinator: ({ fence }) => fence.wait(answer) }),
    })
    protocol.coordinatorUnknown = true
    return { protocol, ownership, resolve }
  }

  it('publishes no coordinator after caller fence refuses a pending lookup', async () => {
    const { protocol, resolve } = heldLookup()
    const fence = new Generation()
    const refusal = new Error('lookup refused')
    const pending = protocol.connect({ fence }).catch((error) => error)
    fence.close(refusal)
    resolve({ nodeId: 'obsolete' })

    expect(await pending).toBe(refusal)
    expect(protocol.coordinator).toBeNull()
    expect(protocol.coordinatorUnknown).toBe(true)
  })

  it('publishes no coordinator after lookup retirement refuses a pending lookup', async () => {
    const { protocol, resolve } = heldLookup()
    const pending = protocol.connect({ fence: new Generation() }).catch((error) => error)
    protocol.coordinatorLookup.retire(new Error('lookup refused'))
    resolve({ nodeId: 'obsolete' })

    // The retired lease refuses the answer as the registry's guard does.
    expect(await pending).toMatchObject({ name: 'KafkaJSConnectionError' })
    expect(protocol.coordinator).toBeNull()
    expect(protocol.coordinatorUnknown).toBe(true)
  })

  it('checks the caller fence again after the lookup resolves before publishing', async () => {
    const { protocol, resolve } = heldLookup()
    const fence = new Generation()
    const refusal = new Error('caller retired before publication')
    const resolveCoordinator = protocol.cluster.resolveCoordinator
    jest.spyOn(protocol.cluster, 'resolveCoordinator').mockImplementation(async (...args) => {
      const binding = await resolveCoordinator(...args)
      fence.close(refusal)
      return binding
    })
    const pending = protocol.connect({ fence }).catch((error) => error)
    resolve({ nodeId: 'obsolete' })

    expect(await pending).toBe(refusal)
    expect(protocol.coordinator).toBeNull()
    expect(protocol.coordinatorUnknown).toBe(true)
  })

  it('checks the round guard again after the lookup resolves before publishing', async () => {
    const { protocol, resolve } = heldLookup()
    const refusal = new Error('operation retired before publication')
    let refused = false
    const resolveCoordinator = protocol.cluster.resolveCoordinator
    jest.spyOn(protocol.cluster, 'resolveCoordinator').mockImplementation(async (...args) => {
      const binding = await resolveCoordinator(...args)
      refused = true
      return binding
    })
    const guard = () => (refused ? refusal : null)
    const pending = protocol.connect({ fence: new Generation(), guard }).catch((error) => error)
    resolve({ nodeId: 'obsolete' })

    expect(await pending).toBe(refusal)
    expect(protocol.coordinator).toBeNull()
    expect(protocol.coordinatorUnknown).toBe(true)
  })

  it.each(['membership retirement', 'ownership replacement'])(
    'keeps the replacement coordinator when %s overtakes a lookup',
    async (reason) => {
      const { protocol, ownership, resolve } = heldLookup()
      const pending = protocol.connect().catch((error) => error)
      if (reason === 'membership retirement') protocol.forgetMemberId()
      else ownership.renew()
      const current = { nodeId: 'current' }
      protocol.coordinator = current
      resolve({ nodeId: 'obsolete' })

      expect(await pending).toMatchObject({ type: 'JOIN_DEADLINE_EXCEEDED' })
      expect(protocol.coordinator).toBe(current)
      expect(protocol.coordinatorUnknown).toBe(true)
    }
  )
})

describe('Consumer > classic group protocol > a heartbeat that loses its coordinator', () => {
  const {
    KafkaJSConnectionError,
    KafkaJSConnectionClosedError,
    KafkaJSRequestTimeoutError,
  } = require('../../errors')
  const { createErrorFromCode } = require('../../protocol/error')

  /**
   * A protocol whose first coordinator fails every heartbeat with `failure` and whose next lookup
   * finds a healthy one.
   * @param {() => Error} failure
   */
  const movedCoordinator = async (failure) => {
    const old = {
      heartbeat: jest.fn(async () => Promise.reject(failure())),
      isConnected: () => true,
    }
    const current = { heartbeat: jest.fn(async () => {}), isConnected: () => true }
    const found = [old, current]
    const cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => found.shift() ?? current),
    })
    const protocol = buildProtocol({ cluster })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })
    return { protocol, cluster, old, current }
  }

  it.each([
    [
      'its connection closed',
      () => new KafkaJSConnectionClosedError('Closed connection', { host: 'old', port: 9092 }),
    ],
    [
      'it could not be reached',
      () =>
        new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
          broker: 'old:9092',
          code: 'ECONNREFUSED',
        }),
    ],
    [
      'it timed out',
      () =>
        new KafkaJSRequestTimeoutError('Request Heartbeat(key: 12, version: 4) timed out', {
          broker: 'old:9092',
        }),
    ],
    ['it answered COORDINATOR_NOT_AVAILABLE', () => createErrorFromCode(15)],
    ['it answered NOT_COORDINATOR', () => createErrorFromCode(16)],
  ])('looks the coordinator up again before the next heartbeat when %s', async (_name, failure) => {
    const { protocol, cluster, old, current } = await movedCoordinator(failure)

    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow()
    await protocol.heartbeat({ interval: 0 })
    await protocol.heartbeat({ interval: 0 })

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(old.heartbeat).toHaveBeenCalledTimes(1)
    expect(current.heartbeat).toHaveBeenCalledTimes(2)
  })

  it('looks the coordinator up again before a heartbeat when its connection is no longer open', async () => {
    let connected = true
    const old = { heartbeat: jest.fn(async () => {}), isConnected: () => connected }
    const current = { heartbeat: jest.fn(async () => {}), isConnected: () => true }
    const found = [old, current]
    const cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => found.shift() ?? current),
    })
    const protocol = buildProtocol({ cluster })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })

    await protocol.heartbeat({ interval: 0 })
    connected = false
    await protocol.heartbeat({ interval: 0 })

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(old.heartbeat).toHaveBeenCalledTimes(1)
    expect(current.heartbeat).toHaveBeenCalledTimes(1)
  })

  it('sends no leave, and looks for no coordinator, while its last heartbeat left the coordinator unknown', async () => {
    const { protocol, cluster, old } = await movedCoordinator(() => createErrorFromCode(15))
    old.leaveGroup = jest.fn(async () => {})
    const debug = jest.spyOn(protocol.logger, 'debug')
    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow()

    await protocol.leave()

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(old.leaveGroup).not.toHaveBeenCalled()
    expect(debug).toHaveBeenCalledWith(
      'Leaving without a LeaveGroup: no coordinator is known',
      expect.any(Object)
    )
    expect(protocol.memberId).toBeNull()
  })

  /**
   * A joined member whose heartbeat lost its coordinator, after which a later lookup published a
   * binding on `next`, as a heartbeat lookup the stop cut short does before its connection opens.
   * @param {{ isConnected: () => boolean }} next the broker the later lookup found
   */
  const republishedAfterLoss = async (next) => {
    const lost = {
      heartbeat: jest.fn(async () =>
        Promise.reject(new KafkaJSConnectionError('Connection error: read ECONNRESET'))
      ),
      isConnected: () => true,
    }
    const found = [lost, next]
    const cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => found.shift() ?? next),
    })
    const protocol = buildProtocol({ cluster })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })
    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow(KafkaJSConnectionError)
    expect(protocol.coordinatorUnknown).toBe(true)
    await protocol.coordinatorLookup.resolve()
    expect(protocol.coordinatorLookup.currentBinding.transport.broker).toBe(next)
    return { protocol, cluster }
  }

  it('sends no leave, and looks for no coordinator, while the binding published after its heartbeat lost the coordinator has no open connection', async () => {
    const unopened = { leaveGroup: jest.fn(async () => {}), isConnected: () => false }
    const { protocol, cluster } = await republishedAfterLoss(unopened)
    const debug = jest.spyOn(protocol.logger, 'debug')

    await protocol.leave()

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(unopened.leaveGroup).not.toHaveBeenCalled()
    expect(debug).toHaveBeenCalledWith(
      'Leaving without a LeaveGroup: no coordinator is known',
      expect.any(Object)
    )
    expect(protocol.memberId).toBeNull()
  })

  it('leaves on the binding found again after its heartbeat lost the coordinator once its connection is open, without another lookup', async () => {
    const opened = { leaveGroup: jest.fn(async () => {}), isConnected: jest.fn(() => true) }
    const { protocol, cluster } = await republishedAfterLoss(opened)
    const found = protocol.coordinatorLookup.currentBinding
    // Open when the leave checks it, closed after: a send without that binding would look again.
    opened.isConnected.mockReturnValueOnce(true).mockReturnValue(false)
    const sends = jest.spyOn(cluster, 'sendToCoordinator')

    await protocol.leave()

    expect(sends).toHaveBeenCalledTimes(1)
    expect(sends.mock.calls[0][2].binding).toBe(found)
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(opened.leaveGroup).toHaveBeenCalledTimes(1)
    expect(opened.leaveGroup).toHaveBeenCalledWith(
      expect.objectContaining({ groupId: 'seam-group', memberId: 'seam-member' })
    )
    expect(protocol.memberId).toBeNull()
  })

  it('sends its leave to a coordinator it looks up again when the cached one was retired', async () => {
    const old = { retired: true, leaveGroup: jest.fn(async () => {}), isConnected: () => true }
    const current = { leaveGroup: jest.fn(async () => {}), isConnected: () => true }
    const found = [old, current]
    const cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => found.shift()),
    })
    const protocol = buildProtocol({ cluster })
    await protocol.connect()
    protocol.memberId = 'seam-member'

    await protocol.leave()

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(old.leaveGroup).not.toHaveBeenCalled()
    expect(current.leaveGroup).toHaveBeenCalledTimes(1)
  })

  it('keeps its coordinator after a heartbeat the coordinator answered as a member error', async () => {
    const { protocol, cluster, old } = await movedCoordinator(() => createErrorFromCode(27))

    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow()
    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow()

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(old.heartbeat).toHaveBeenCalledTimes(2)
  })
})

describe('Consumer > classic group protocol > a heartbeat answered after its caller refuses', () => {
  const {
    events: { HEARTBEAT },
  } = require('../instrumentationEvents')

  /**
   * A joined member whose heartbeat is written and held until the test answers it; `refuse` makes
   * the caller's guard refuse from then on.
   */
  const heldHeartbeat = async () => {
    const held = {}
    const coordinator = {
      heartbeat: jest.fn(
        () =>
          new Promise((resolve, reject) => {
            Object.assign(held, { resolve, reject })
          })
      ),
      isConnected: () => true,
    }
    const instrumentationEmitter = new InstrumentationEventEmitter()
    const events = jest.fn()
    instrumentationEmitter.addListener(HEARTBEAT, events)
    const protocol = buildProtocol({
      cluster: withGroupCoordinator({}, coordinator),
      instrumentationEmitter,
    })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1, lastRequest: 0 })
    let refusal = null
    const call = protocol.heartbeat({ interval: 0, guard: () => refusal })
    call.catch(() => {})
    for (let i = 0; i < 20 && coordinator.heartbeat.mock.calls.length === 0; i++) {
      await Promise.resolve()
    }
    expect(coordinator.heartbeat).toHaveBeenCalledTimes(1)
    return {
      protocol,
      call,
      events,
      held,
      refuse: (error) => {
        refusal = error
      },
    }
  }

  it('a success answered after the refusal emits no HEARTBEAT and keeps the last request time', async () => {
    const { protocol, call, events, held, refuse } = await heldHeartbeat()
    const stopped = new Error('stopped')

    refuse(stopped)
    held.resolve()

    await expect(call).rejects.toBe(stopped)
    expect(events).not.toHaveBeenCalled()
    expect(protocol.lastRequest).toBe(0)
  })

  it('a coordinator error answered after the refusal leaves the coordinator known', async () => {
    const { protocol, call, events, held, refuse } = await heldHeartbeat()
    const stopped = new Error('stopped')

    refuse(stopped)
    held.reject(createErrorFromCode(15))

    await expect(call).rejects.toBe(stopped)
    expect(protocol.coordinatorUnknown).toBe(false)
    expect(events).not.toHaveBeenCalled()
  })
})

describe('Consumer > classic group protocol > the idle heartbeat probe', () => {
  const ConsumerProtocol = require('../groupProtocol/consumer')
  const INTERVAL = 3000
  let now

  /** A connected protocol whose coordinator answers every heartbeat with `answer()`. */
  const joinedProtocol = (answer = async () => {}) => {
    const coordinator = { heartbeat: jest.fn(answer), isConnected: () => true }
    const protocol = buildProtocol({ cluster: withGroupCoordinator({}, coordinator) })
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })
    protocol.lastRequest = Date.now()
    return { protocol, coordinator }
  }

  beforeEach(() => {
    now = 1_000_000
    jest.spyOn(Date, 'now').mockImplementation(() => now)
  })

  afterEach(() => jest.restoreAllMocks())

  it('turns false exactly when heartbeat() sends, and true again once the heartbeat is answered', async () => {
    const { protocol, coordinator } = joinedProtocol()

    now += INTERVAL - 1
    expect(protocol.heartbeatIdle(INTERVAL)).toBe(true)
    await protocol.heartbeat({ interval: INTERVAL })
    expect(coordinator.heartbeat).not.toHaveBeenCalled()

    now += 1
    expect(protocol.heartbeatIdle(INTERVAL)).toBe(false)
    await protocol.heartbeat({ interval: INTERVAL })
    expect(coordinator.heartbeat).toHaveBeenCalledTimes(1)
    expect(protocol.lastRequest).toBe(now)
    expect(protocol.heartbeatIdle(INTERVAL)).toBe(true)
  })

  it('is idle without a joined member, however long since the last request, as heartbeat() then sends nothing', async () => {
    const { protocol, coordinator } = joinedProtocol()
    protocol.memberId = null

    now += 10 * INTERVAL
    expect(protocol.heartbeatIdle(INTERVAL)).toBe(true)
    await protocol.heartbeat({ interval: INTERVAL })
    expect(coordinator.heartbeat).not.toHaveBeenCalled()
  })

  it('is not idle while a heartbeat is in flight, and a not-due call joins it and rejects with its error', async () => {
    let fail, onWire
    const written = new Promise((resolve) => (onWire = resolve))
    const { protocol, coordinator } = joinedProtocol(
      () =>
        new Promise((_resolve, reject) => {
          fail = reject
          onWire()
        })
    )
    const failure = createErrorFromCode(27)

    now += INTERVAL
    const sent = protocol.heartbeat({ interval: INTERVAL })
    expect(protocol.heartbeatIdle(Infinity)).toBe(false)
    const joined = protocol.heartbeat({ interval: Infinity })
    await written
    expect(coordinator.heartbeat).toHaveBeenCalledTimes(1)
    const sentOutcome = sent.then(
      () => 'resolved',
      (e) => e
    )
    const joinedOutcome = joined.then(
      () => 'resolved',
      (e) => e
    )
    fail(failure)

    expect(await sentOutcome).toBe(failure)
    expect(await joinedOutcome).toBe(failure)
    expect(coordinator.heartbeat).toHaveBeenCalledTimes(1)
    expect(protocol.heartbeatIdle(Infinity)).toBe(true)
  })

  it('reports an accepted heartbeat once, applied, under the membership it was sent under, and nothing for a call that sends nothing or is refused', async () => {
    const onAccepted = jest.fn()
    const { protocol } = joinedProtocol()
    protocol.ownership = new GroupOwnership()

    await protocol.heartbeat({ interval: INTERVAL, onAccepted })
    expect(onAccepted).not.toHaveBeenCalled()
    now += INTERVAL
    await protocol.heartbeat({ interval: INTERVAL, onAccepted })
    expect(onAccepted.mock.calls).toEqual([[exchangeAuthority(protocol), true]])

    const refused = joinedProtocol(async () => {
      throw createErrorFromCode(27)
    })
    now += INTERVAL
    await expect(refused.protocol.heartbeat({ interval: INTERVAL, onAccepted })).rejects.toThrow()
    expect(onAccepted).toHaveBeenCalledTimes(1)
  })

  it.each([
    ['its membership was replaced', (protocol) => (protocol.membershipRevision += 1)],
    ['a JoinGroup changed its generation alone', (protocol) => (protocol.generationId = 2)],
    ['an install renewed its ownership alone', (protocol) => protocol.ownership.renew()],
  ])(
    'reports a success answered after %s as not applied, under the membership it was sent under',
    async (_, replace) => {
      let answer
      const onAccepted = jest.fn()
      const { protocol, coordinator } = joinedProtocol(
        () => new Promise((resolve) => (answer = resolve))
      )
      protocol.ownership = new GroupOwnership()
      const sentUnder = exchangeAuthority(protocol)

      now += INTERVAL
      const call = protocol.heartbeat({ interval: INTERVAL, onAccepted })
      for (let i = 0; i < 20 && coordinator.heartbeat.mock.calls.length === 0; i++) {
        await Promise.resolve()
      }
      replace(protocol)
      answer()
      await call

      expect(coordinator.heartbeat).toHaveBeenCalledTimes(1)
      expect(onAccepted.mock.calls).toEqual([[sentUnder, false]])
    }
  )

  describe('whose coordinator lookup ended', () => {
    const ended = (outcome) =>
      markLookupOutcome(
        new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
          cause: createErrorFromCode(30),
        }),
        outcome
      )

    it('tells onRefused once, under the membership it was sent under, when a broker refused the lookup', async () => {
      const onRefused = jest.fn()
      const refused = ended(LOOKUP_OUTCOMES.REFUSED)
      const { protocol } = joinedProtocol(async () => {
        throw refused
      })
      protocol.ownership = new GroupOwnership()
      const sentUnder = exchangeAuthority(protocol)

      now += INTERVAL
      await expect(protocol.heartbeat({ interval: INTERVAL, onRefused })).rejects.toBe(refused)

      expect(onRefused.mock.calls).toEqual([[refused, sentUnder, false]])
    })

    it.each([
      ['a lookup that spent its retries', LOOKUP_OUTCOMES.UNAVAILABLE, () => {}],
      [
        'a refusal that ended inside a JoinGroup window',
        LOOKUP_OUTCOMES.REFUSED,
        (protocol) => (protocol.heartbeatSuspension = {}),
      ],
    ])('tells onRefused nothing for %s', async (_, outcome, prepare) => {
      const onRefused = jest.fn()
      const failure = ended(outcome)
      const { protocol } = joinedProtocol(async () => {
        prepare(protocol)
        throw failure
      })

      now += INTERVAL
      await expect(protocol.heartbeat({ interval: INTERVAL, onRefused })).rejects.toBe(failure)

      expect(onRefused).not.toHaveBeenCalled()
    })
  })

  it('leaves the consumer-protocol member out: its group is never idle, so every call reaches it', () => {
    expect('heartbeatIdle' in ConsumerProtocol.prototype).toBe(false)
    const forward = (groupMembership) =>
      ConsumerGroup.prototype.heartbeatIdle.call({ groupMembership }, INTERVAL)

    expect(forward(Object.create(ConsumerProtocol.prototype))).toBe(false)
    expect(forward({ heartbeatIdle: (interval) => interval === INTERVAL })).toBe(true)
  })
})

describe('Consumer > classic group protocol > the protocols a join offers', () => {
  /** @returns {jest.Mock} an `assign` that gives the one member its golden assignment */
  const assigns = () =>
    jest.fn(async () => [{ memberId: MEMBER_ID, memberAssignment: MEMBER_ASSIGNMENT }])

  /**
   * @param {string} declared the assigner's own `name`
   * @param {string} offered the name its `protocol()` returns
   * @param {jest.Mock} [assign]
   * @returns {object} an assigner whose declared and offered names can differ
   */
  const assigner = (declared, offered, assign = assigns()) => ({
    name: declared,
    protocol: () => ({ name: offered, metadata: PROTOCOL_METADATA }),
    assign,
  })

  /**
   * One classic round, over a real broker and socket, against a coordinator that selects `selected`.
   * @param {object[]} assigners
   * @param {string} selected the protocol name the JoinGroup answer carries
   * @param {object} [options]
   * @param {string} [options.mode] the rebalance protocol of the member
   * @param {(joinNumber: number) => Buffer} [options.joinAnswers] the answer to the nth JoinGroup,
   *   counted from 1; the plain selection of `selected` when absent
   * @param {(broker: object) => void} [options.prepare] called with the real broker before the round
   * @param {number} [options.partitions=0] how many partitions the cluster knows for each topic
   * @param {object} [options.logger] logger passed to the protocol
   * @returns {Promise<{ outcome: Promise<object>, bodyOf: Function, protocol: ClassicGroupProtocol,
   *   beforeSync: jest.Mock }>} the round's result, the reader of the frames written, the member
   *   and the `beforeSync` callback the round was given
   */
  const roundSelecting = async (
    assigners,
    selected,
    {
      mode,
      joinAnswers = () => joinGroupResponse(selected),
      prepare = () => {},
      partitions = 0,
      logger = newLogger(),
    } = {}
  ) => {
    let joins = 0
    const { broker, bodyOf } = await createFakeCoordinator((header) =>
      header.apiKey === apiKeys.JoinGroup ? joinAnswers((joins += 1)) : answer(header)
    )
    prepare(broker)
    const protocol = new ClassicGroupProtocol({
      cluster: withCoordinatorLeases({
        findGroupCoordinator: async () => broker,
        refreshMetadata: async () => {},
        groupMetadata: async ({ topics }) => ({
          brokers: [],
          topicMetadata: topics.map((topic) => ({
            topic,
            topicErrorCode: 0,
            partitionMetadata: Array.from({ length: partitions }, (_, partitionId) => ({
              partitionId,
              leader: 0,
              replicas: [0],
            })),
          })),
        }),
        findTopicPartitionMetadata: () =>
          Array.from({ length: partitions }, (_, partitionId) => ({
            partitionId,
            leader: 0,
            replicas: [0],
          })),
      }),
      groupId: GROUP_ID,
      groupInstanceId: null,
      sessionTimeout: SESSION_TIMEOUT,
      rebalanceTimeout: REBALANCE_TIMEOUT,
      assigners,
      mode,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger,
    })
    const beforeSync = jest.fn()
    const outcome = protocol.rebalance({
      topics: TOPICS,
      topicsSubscribed: TOPICS,
      beforeSync,
      round: realRound(),
    })
    outcome.catch(() => {})
    return { outcome, bodyOf, protocol, beforeSync }
  }

  it('keeps only the selected assigner once the join is installed, not the offers and the metadata they copied', async () => {
    const chosen = assigner('declared-name', 'offered-name')

    const { outcome, protocol } = await roundSelecting([chosen], 'offered-name')

    await outcome
    expect(protocol.selectedAssigner).toBe(chosen)
    expect(Object.values(protocol).filter((value) => value instanceof AssignerOffers)).toEqual([])
  })

  it('refuses two assigners whose offered names, not their declared ones, are written as the same bytes, and writes no JoinGroup', async () => {
    const first = assigner('first', 'planner-\uD800')
    const second = assigner('second', 'planner-\uDBFF')

    const { outcome, bodyOf } = await roundSelecting([first, second], 'planner-�')

    await expect(outcome).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
    await expect(outcome).rejects.toThrow(
      'The partition assigners "planner-\uD800" and "planner-\uDBFF" are both sent as "planner-�", so the group cannot tell them apart'
    )
    expect(() => bodyOf(apiKeys.JoinGroup)).toThrow('no request written')
    expect(first.assign).not.toHaveBeenCalled()
    expect(second.assign).not.toHaveBeenCalled()
  })

  it('hands the round to the assigner that offered the name the coordinator selected, whatever it declares', async () => {
    const chosen = assigner('declared-name', 'offered-name')
    const other = assigner('other-declared', 'other-offered')

    const { outcome } = await roundSelecting([other, chosen], 'offered-name')

    await expect(outcome).resolves.toMatchObject({ assignment: expect.any(Object) })
    expect(chosen.assign).toHaveBeenCalledTimes(1)
    expect(other.assign).not.toHaveBeenCalled()
  })

  it('finds the one assigner whose offered name holds a lone surrogate when the coordinator selects the name as it was written', async () => {
    const lone = assigner('planner-\uD800', 'planner-\uD800')

    const { outcome } = await roundSelecting([lone], 'planner-�')

    await expect(outcome).resolves.toMatchObject({ assignment: expect.any(Object) })
    expect(lone.assign).toHaveBeenCalledTimes(1)
  })

  it('keeps the first of two assigners that offer the same name', async () => {
    const first = assigner('twin', 'twin')
    const second = assigner('twin', 'twin')

    const { outcome } = await roundSelecting([first, second], 'twin')

    await outcome
    expect(first.assign).toHaveBeenCalledTimes(1)
    expect(second.assign).not.toHaveBeenCalled()
  })

  it('refuses a selected name no assigner offered, as the assigner list did before', async () => {
    const { outcome } = await roundSelecting([assigner('known', 'known')], 'unknown')

    await expect(outcome).rejects.toMatchObject({
      type: 'MALFORMED_GROUP_ANSWER',
      retriable: true,
      message: 'JoinGroup response names protocol unknown, which this member did not offer',
    })
  })

  it('sends and resolves the offers as the assigners made them when one changes its reused offer during the member-id handshake', async () => {
    const metadata = MemberMetadata.encode({ version: 0, topics: [TOPICS[0]] })
    const offered = Buffer.from(metadata)
    const reused = { name: 'offered-name', metadata }
    const chosen = { name: 'declared-name', protocol: () => reused, assign: assigns() }
    const other = assigner('other-declared', 'other-offered')

    const { outcome, bodyOf } = await roundSelecting([other, chosen], 'offered-name', {
      joinAnswers: (joinNumber) => {
        if (joinNumber > 1) return joinGroupResponse('offered-name')
        reused.name = 'changed-name'
        metadata.fill(0)
        return joinResponse({ errorCode: 79, leaderId: '', memberId: 'assigned-id', members: [] })
      },
    })

    await expect(outcome).resolves.toMatchObject({ assignment: expect.any(Object) })
    const { body } = bodyOf(apiKeys.JoinGroup)
    expect(body.includes('assigned-id')).toBe(true)
    expect(body.includes('offered-name')).toBe(true)
    expect(body.includes(offered)).toBe(true)
    expect(body.includes('changed-name')).toBe(false)
    expect(chosen.assign).toHaveBeenCalledTimes(1)
    expect(other.assign).not.toHaveBeenCalled()
  })

  it('copies offer metadata into private unpooled storage independent of valueOf and SharedArrayBuffer', async () => {
    const encoded = MemberMetadata.encode({ version: 0, topics: [TOPICS[0]] })
    const exactBacking = new ArrayBuffer(encoded.length)
    new Uint8Array(exactBacking).set(encoded)
    const aliasedOffer = Buffer.from(exactBacking)
    Object.defineProperty(aliasedOffer, 'valueOf', { value: () => exactBacking })

    const sharedBacking = new SharedArrayBuffer(encoded.length)
    new Uint8Array(sharedBacking).set(encoded)
    const sharedOffer = Buffer.from(sharedBacking)

    const first = {
      name: 'first',
      protocol: () => ({ name: 'first-offer', metadata: aliasedOffer }),
      assign: assigns(),
    }
    const second = {
      name: 'second',
      protocol: () => ({ name: 'second-offer', metadata: sharedOffer }),
      assign: assigns(),
    }

    const { outcome, bodyOf } = await roundSelecting([first, second], 'first-offer', {
      joinAnswers: (joinNumber) => {
        if (joinNumber > 1) return joinGroupResponse('first-offer')
        new Uint8Array(exactBacking).fill(0)
        new Uint8Array(sharedBacking).fill(0)
        return joinResponse({ errorCode: 79, leaderId: '', memberId: 'assigned-id', members: [] })
      },
    })

    await expect(outcome).resolves.toMatchObject({ assignment: expect.any(Object) })
    const { body } = bodyOf(apiKeys.JoinGroup)
    const decoder = new Decoder(body)
    decoder.readString()
    decoder.readInt32()
    decoder.readInt32()
    decoder.readString()
    decoder.readString()
    decoder.readString()
    const sentProtocols = decoder.readArray((d) => ({
      name: d.readString(),
      metadata: d.readBytes(),
    }))
    expect(sentProtocols).toEqual([
      { name: 'first-offer', metadata: encoded },
      { name: 'second-offer', metadata: encoded },
    ])
  })

  describe('the leader checks every cooperative plan against the partitions members report owning', () => {
    const A = MEMBER_ID
    const B = 'golden-member-2'
    const C = 'golden-member-3'
    const TOPIC = TOPICS[0]
    const ORDERS = ['as listed', 'reversed']
    const STICKY = 'cooperative-sticky'

    /**
     * One member's subscription to `TOPIC`.
     * @param {{ owned?: number[], ownedRows?: number[][], version?: number, generation?: number,
     *   userData?: Buffer }} [claim] `ownedRows` writes one owned row of `TOPIC` per entry, `owned`
     *   is one row; `generation` is written from version 2 on
     * @returns {Buffer}
     */
    const subscription = ({
      owned = [],
      ownedRows = [owned],
      version = 3,
      generation = -1,
      userData = Buffer.alloc(0),
    } = {}) =>
      MemberMetadata.encode({
        version,
        topics: [TOPIC],
        userData,
        ownedPartitions: ownedRows.map((partitions) => ({ topic: TOPIC, partitions })),
        generationId: generation,
      })

    /** @param {number} generation @returns {Buffer} the built-in assigner's four-byte userData */
    const generationData = (generation) => new Encoder().writeInt32(generation).buffer

    /**
     * @param {{[memberId: string]: number[]|null}} byMember null for no topic row at all
     * @param {number} [version=1]
     * @returns {{ memberId: string, memberAssignment: Buffer }[]} plan rows, in this order
     */
    const planOf = (byMember, version = 1) =>
      Object.entries(byMember).map(([memberId, partitions]) => ({
        memberId,
        memberAssignment: MemberAssignment.encode({
          version,
          assignment: partitions === null ? {} : { [TOPIC]: partitions },
        }),
      }))

    /**
     * Reads the plan rows out of a SyncGroup v3 request body (the version this harness's
     * coordinator negotiates): group id, generation, member id and instance id, then the rows.
     * @param {Buffer} body the request body without its header
     * @returns {{ memberId: string, memberAssignment: Buffer }[]} every row, in written order
     */
    const sentRows = (body) => {
      const decoder = new Decoder(body)
      decoder.readString()
      decoder.readInt32()
      decoder.readString()
      decoder.readString()
      return decoder.readArray((row) => ({
        memberId: row.readString(),
        memberAssignment: row.readBytes(),
      }))
    }

    /** @returns {object} a cooperative assigner offering `name` whose plan is `rows` */
    const returning = (name, rows) => ({
      name,
      protocol: () => ({ name, metadata: PROTOCOL_METADATA }),
      supportedProtocols: () => ['cooperative'],
      assign: jest.fn(async () => rows),
    })

    /**
     * One leader round whose JoinGroup answer lists the dynamic members of `claims` in that order,
     * or reversed.
     * @returns {Promise<{ outcome: Promise<object>, bodyOf: Function }>}
     */
    const leaderRound = ({
      assigner,
      name,
      claims,
      order,
      mode = COOPERATIVE,
      partitions = 2,
      prepare,
      logger,
    }) => {
      const members = Object.entries(claims).map(([memberId, claim]) => ({
        memberId,
        groupInstanceId: null,
        metadata: subscription(claim),
      }))
      if (order === 'reversed') members.reverse()
      return roundSelecting([assigner], name, {
        mode,
        partitions,
        prepare,
        logger,
        joinAnswers: () => joinResponse({ protocolName: name, members }),
      })
    }

    /**
     * Asserts that the round succeeded, ran `beforeSync` once, and wrote exactly `rows`, in order,
     * as its SyncGroup plan: the same row count, member ids and assignment bytes.
     * @param {Promise<{ outcome: Promise<object>, bodyOf: Function, beforeSync: jest.Mock }>} round
     * @param {{ memberId: string, memberAssignment: Buffer }[]} rows
     * @returns {Promise<void>}
     */
    const expectWritten = async (round, rows) => {
      const { outcome, bodyOf, beforeSync } = await round
      await outcome
      expect(beforeSync).toHaveBeenCalledTimes(1)
      expect(sentRows(bodyOf(apiKeys.SyncGroup).body)).toEqual(
        rows.map(({ memberId, memberAssignment }) => ({ memberId, memberAssignment }))
      )
    }

    /**
     * Asserts that the round failed with a `KafkaJSNonRetriableError` carrying `message`, before
     * `beforeSync` ran and before any SyncGroup was written.
     * @param {Promise<{ outcome: Promise<object>, bodyOf: Function, beforeSync: jest.Mock }>} round
     * @param {string|RegExp} message
     * @returns {Promise<void>}
     */
    const expectRefused = async (round, message) => {
      const { outcome, bodyOf, beforeSync } = await round
      await expect(outcome).rejects.toThrow(message)
      await expect(outcome).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
      expect(beforeSync).not.toHaveBeenCalled()
      expect(() => bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
    }

    /**
     * Expands a table of `[title, ...rest]` cases into `[title, order, ...rest]` for both broker
     * member orders (`'as listed'` and `'reversed'`).
     * @param {Array<[string, ...*]>} cases each row starts with its case label
     * @returns {Array<[string, string, ...*]>} each case once per broker member order, the order second
     */
    const inBothOrders = (cases) =>
      cases.flatMap(([title, ...rest]) => ORDERS.map((order) => [title, order, ...rest]))

    describe('any one claimant may keep a partition several members claim', () => {
      const claims = {
        [A]: { owned: [0], generation: -1, userData: generationData(9) },
        [B]: { owned: [0], generation: -1, userData: Buffer.from([1, 2, 3]) },
      }

      test.each(
        inBothOrders([
          ['the leader', A],
          ['the other member', B],
        ])
      )(
        'writes the plan that keeps it with %s, members %s, reading neither GenerationId -1 nor userData',
        async (_label, order, keeper) => {
          const rows = planOf({ [keeper]: [0] })
          await expectWritten(
            leaderRound({ assigner: returning(STICKY, rows), name: STICKY, claims, order }),
            rows
          )
        }
      )
    })

    describe('a custom assigner may keep a partition with a member whose generation only its userData holds', () => {
      // The leader's member is on version 1 with generation 9 in its userData; whichever member the
      // plan keeps the partition with, generation ranking plays no part.
      const versionTwo = { owned: [0], version: 2, generation: 5 }
      const versionOne = { owned: [0], version: 1, userData: generationData(5) }

      test.each(
        inBothOrders([
          ['the version-1 member, beside a version-2 member at GenerationId 5', versionTwo, A],
          ['the version-2 member at GenerationId 5, the older claim by userData', versionTwo, B],
          ['the version-1 member, beside another version-1 member', versionOne, A],
          ['the version-1 member with the older userData generation', versionOne, B],
        ])
      )(
        'writes the plan that keeps the partition with %s, members %s',
        async (_label, order, other, keeper) => {
          const rows = planOf({ [keeper]: [0], [keeper === A ? B : A]: [] })
          const claims = {
            [A]: { owned: [0], version: 1, userData: generationData(9) },
            [B]: other,
          }
          await expectWritten(
            leaderRound({ assigner: returning('custom', rows), name: 'custom', claims, order }),
            rows
          )
        }
      )
    })

    describe('a partition its owner claims never goes to a member that does not claim it', () => {
      test.each(
        inBothOrders([
          ['with an empty row for the owner', { [A]: [], [C]: [0] }],
          ['with no row for the owner', { [C]: [0] }],
        ])
      )('refuses the plan %s, members %s, and writes no SyncGroup', async (_label, order, plan) => {
        const claims = { [A]: { owned: [0] }, [C]: {} }
        await expectRefused(
          leaderRound({
            assigner: returning('custom', planOf(plan)),
            name: 'custom',
            claims,
            order,
          }),
          `${TOPIC}-0 to ${C} while ${A} still owns it`
        )
      })
    })

    describe('a partition is in at most one assignment', () => {
      const twice = planOf({ [A]: [0], [B]: [0] })
      /**
       * @param {number[][]} rows each a topic row of `TOPIC`, in order
       * @returns {Buffer} a version-1 assignment that names `TOPIC` once per row
       */
      const topicRows = (rows) =>
        new Encoder()
          .writeInt16(1)
          .writeArray(
            rows.map((partitions) => new Encoder().writeString(TOPIC).writeArray(partitions))
          )
          .writeBytes(Buffer.alloc(0)).buffer
      const second = `${TOPIC}-0 to ${B} while ${A} is assigned it too`

      test.each(
        inBothOrders([
          ['nobody claims it', {}, twice, second],
          ['one member claims it', { [A]: [0] }, twice, second],
          ['both members claim it', { [A]: [0], [B]: [0] }, twice, second],
          [
            'the second copy is in the first of two topic rows, before a later row of the topic',
            {},
            [...planOf({ [B]: [0] }), { memberId: A, memberAssignment: topicRows([[0], [1]]) }],
            `${TOPIC}-0 to ${A} while ${B} is assigned it too`,
          ],
          [
            'the second copy is in the first of two topic rows, before an empty one',
            {},
            [...planOf({ [B]: [0] }), { memberId: A, memberAssignment: topicRows([[0], []]) }],
            `${TOPIC}-0 to ${A} while ${B} is assigned it too`,
          ],
        ])
      )(
        'refuses the plan when %s, members %s, and writes no SyncGroup',
        async (_label, order, owned, rows, message) => {
          const claims = { [A]: { owned: owned[A] ?? [] }, [B]: { owned: owned[B] ?? [] } }
          await expectRefused(
            leaderRound({ assigner: returning('custom', rows), name: 'custom', claims, order }),
            message
          )
        }
      )

      test.each(ORDERS)(
        'writes a plan that repeats a partition in two topic rows of one member, members %s',
        async (order) => {
          const rows = [
            { memberId: A, memberAssignment: topicRows([[0], [0, 1]]) },
            ...planOf({ [B]: [] }),
          ]
          const claims = { [A]: { owned: [0] }, [B]: {} }
          await expectWritten(
            leaderRound({ assigner: returning('custom', rows), name: 'custom', claims, order }),
            rows
          )
        }
      )

      test.each(ORDERS)(
        'names every member that reports owning a partition two members would receive, members %s, and writes no SyncGroup',
        async (order) => {
          const claims = { [C]: { owned: [0] }, [B]: { owned: [0] }, [A]: { owned: [0] } }
          await expectRefused(
            leaderRound({ assigner: returning('custom', twice), name: 'custom', claims, order }),
            `${TOPIC}-0 to ${B} while ${A} is assigned it too, and ${A}, ${B}, ${C} report owning it`
          )
        }
      )

      test.each(
        inBothOrders([
          ['eager', EAGER],
          ['cooperative', COOPERATIVE],
        ])
      )(
        'refuses a plan row naming a null topic with partitions with TypeError in %s mode and accepts a literal "null" topic control, members %s',
        async (_label, order, mode) => {
          const nullTopicRow = new Encoder()
            .writeInt16(1)
            .writeArray([new Encoder().writeString(null).writeArray([0])])
            .writeBytes(Buffer.alloc(0)).buffer

          // Public MemberAssignment.decode turns a null topic key into the legal topic string
          // "null", while the active classic receiver (`decodeApplied` / `readSyncAssignment`)
          // refuses it.
          expect(MemberAssignment.decode(nullTopicRow).assignment).toEqual({ null: [0] })
          expect(() => readSyncAssignment(nullTopicRow)).toThrow(
            'SyncGroup response carries an assignment row with no topic'
          )

          const literalNullClaim = MemberMetadata.encode({
            version: 1,
            topics: ['null'],
            ownedPartitions: [{ topic: 'null', partitions: [0] }],
          })
          const members = [
            { memberId: A, groupInstanceId: null, metadata: literalNullClaim },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          const refusingAssigner = {
            ...returning('custom', [{ memberId: B, memberAssignment: nullTopicRow }]),
            supportedProtocols: () => [mode],
          }
          const refused = await roundSelecting([refusingAssigner], 'custom', {
            mode,
            partitions: 2,
            joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
          })
          await expect(refused.outcome).rejects.toThrow(TypeError)
          await expect(refused.outcome).rejects.toThrow(/null topic/)
          expect(refused.beforeSync).not.toHaveBeenCalled()
          expect(() => refused.bodyOf(apiKeys.SyncGroup)).toThrow('no request written')

          const legalNullTopic = MemberAssignment.encode({
            version: 1,
            assignment: { null: [0] },
          })
          expect(MemberAssignment.decode(legalNullTopic).assignment).toEqual({ null: [0] })
          expect(readSyncAssignment(legalNullTopic).assignment).toEqual({ null: [0] })
          const acceptingAssigner = {
            ...returning('custom', [{ memberId: A, memberAssignment: legalNullTopic }]),
            supportedProtocols: () => [mode],
          }
          await expectWritten(
            roundSelecting([acceptingAssigner], 'custom', {
              mode,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            }),
            [{ memberId: A, memberAssignment: legalNullTopic }]
          )

          if (mode === EAGER) {
            const opaque = Buffer.from('opaque-eager-assignment')
            const opaqueAssigner = {
              ...returning('custom', [{ memberId: A, memberAssignment: opaque }]),
              supportedProtocols: () => [EAGER],
            }
            const opaqueRound = await roundSelecting([opaqueAssigner], 'custom', {
              mode: EAGER,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            })
            await expect(opaqueRound.outcome).rejects.toMatchObject({
              type: 'INVALID_ASSIGNER_OUTPUT',
            })
            expect(opaqueRound.beforeSync).not.toHaveBeenCalled()
            expect(() => opaqueRound.bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
          }
        }
      )
    })

    describe('the leader reads nothing but topics and owned partitions from a subscription', () => {
      /** @returns {Buffer} a version-3 subscription claiming `TOPIC` 0 whose rack is cut short */
      const brokenRack = () => {
        const prefix = subscription({ owned: [0], version: 2, generation: 4 })
        const bytes = Buffer.concat([prefix, Buffer.from([0x00, 0x02, 0x61])])
        bytes.writeInt16BE(3, 0)
        return bytes
      }

      const unreadableShapes = [
        ['absent metadata', null],
        ['an empty buffer', Buffer.alloc(0)],
        ['a one-byte header', Buffer.from([0x00])],
        [
          'a negative version',
          new Encoder().writeInt16(-1).writeArray([TOPIC]).writeBytes(Buffer.alloc(0)).buffer,
        ],
        [
          'a v2 subscription ending after userData',
          new Encoder().writeInt16(2).writeArray([TOPIC]).writeBytes(Buffer.alloc(0)).buffer,
        ],
        [
          'a v1 subscription with a cut owned-partitions count',
          Buffer.concat([
            new Encoder().writeInt16(1).writeArray([TOPIC]).writeBytes(Buffer.alloc(0)).buffer,
            Buffer.from([0x00, 0x00]),
          ]),
        ],
        [
          'a cut owned-partitions row',
          Buffer.concat([
            new Encoder()
              .writeInt16(1)
              .writeArray([TOPIC])
              .writeInt32(-1)
              .writeInt32(1)
              .writeString(TOPIC)
              .writeInt32(1).buffer,
            Buffer.from([0x00, 0x00]),
          ]),
        ],
        [
          'a null owned-partitions count',
          new Encoder().writeInt16(1).writeArray([TOPIC]).writeInt32(-1).writeInt32(-1).buffer,
        ],
        [
          'a null owned-partitions topic name',
          new Encoder()
            .writeInt16(1)
            .writeArray([TOPIC])
            .writeInt32(-1)
            .writeInt32(1)
            .writeInt16(-1)
            .writeInt32(0).buffer,
        ],
        ['a null topic list', new Encoder().writeInt16(1).writeInt32(-1).writeInt32(-1).buffer],
        [
          'a cut topic list naming a peer-only topic',
          Buffer.concat([
            new Encoder().writeInt16(1).writeInt32(2).writeString('peer-only-topic').buffer,
            Buffer.from([0x00, 0x04, 0x61]),
          ]),
        ],
      ]

      test.each(ORDERS)(
        'writes a plan that keeps a partition with a member whose subscription ends in an unreadable rack, members %s',
        async (order) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const broken = brokenRack()
          expect(() => MemberMetadata.decode(broken)).toThrow(KafkaJSPartialMessageError)
          const members = [
            { memberId: A, groupInstanceId: null, metadata: broken },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          await expectWritten(
            roundSelecting([returning('custom', rows)], 'custom', {
              mode: COOPERATIVE,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            }),
            rows
          )
        }
      )

      test.each(ORDERS)(
        'retains a partition through the built-in cooperative-sticky assigner when a member subscription ends in an unreadable rack, members %s',
        async (order) => {
          const broken = brokenRack()
          expect(() => MemberMetadata.decode(broken)).toThrow(KafkaJSPartialMessageError)
          const members = [
            { memberId: A, groupInstanceId: null, metadata: broken },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          await expectWritten(
            roundSelecting([cooperativeSticky({ cluster: {} })], STICKY, {
              mode: COOPERATIVE,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: STICKY, members }),
            }),
            planOf({ [A]: [0], [B]: [1] }, 3)
          )
        }
      )

      test('accepts a v0 subscription with malformed topics at the cooperative ownership gate while the built-in cooperative-sticky assigner rejects a null topic list that MemberMetadata.decode treats as empty', async () => {
        const v0NullTopics = new Encoder()
          .writeInt16(0)
          .writeInt32(-1)
          .writeBytes(Buffer.alloc(0)).buffer
        const v0NullTopicName = new Encoder()
          .writeInt16(0)
          .writeInt32(1)
          .writeInt16(-1)
          .writeBytes(Buffer.alloc(0)).buffer

        // Public MemberMetadata.decode reads a null topic array count (-1) as [] and a
        // one-element list with a null topic name as [null].
        expect(MemberMetadata.decode(v0NullTopics)).toEqual({
          version: 0,
          topics: [],
          userData: Buffer.alloc(0),
        })
        expect(MemberMetadata.decode(v0NullTopicName)).toEqual({
          version: 0,
          topics: [null],
          userData: Buffer.alloc(0),
        })
        // The leadership ownership gate accepts any v0 header as zero ownership.
        expect(readOwnedPartitions(v0NullTopics)).toEqual([])
        expect(readOwnedPartitions(v0NullTopicName)).toEqual([])

        const membersWithNullList = [
          { memberId: A, groupInstanceId: null, metadata: v0NullTopics },
          { memberId: B, groupInstanceId: null, metadata: subscription() },
        ]
        const customRows = planOf({ [A]: [], [B]: [0, 1] })
        const customAssigner = returning('custom', customRows)
        await expectWritten(
          roundSelecting([customAssigner], 'custom', {
            mode: COOPERATIVE,
            partitions: 2,
            joinAnswers: () =>
              joinResponse({ protocolName: 'custom', members: membersWithNullList }),
          }),
          customRows
        )
        expect(customAssigner.assign).toHaveBeenCalledTimes(1)

        // The built-in cooperative-sticky assigner still decodes topics and rejects null topic
        // lists or null topic names with KafkaJSPartialMessageError (not UNREADABLE_MEMBER_SUBSCRIPTION).
        for (const malformedV0 of [v0NullTopics, v0NullTopicName]) {
          const members = [
            { memberId: A, groupInstanceId: null, metadata: malformedV0 },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          const { outcome, bodyOf, beforeSync } = await roundSelecting(
            [cooperativeSticky({ cluster: {} })],
            STICKY,
            {
              mode: COOPERATIVE,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: STICKY, members }),
            }
          )
          const err = await outcome.catch((e) => e)
          expect(err).toBeInstanceOf(KafkaJSPartialMessageError)
          expect(err.type).not.toBe('UNREADABLE_MEMBER_SUBSCRIPTION')
          expect(beforeSync).not.toHaveBeenCalled()
          expect(() => bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
        }
      })

      test.each(ORDERS)(
        'refuses a plan that hands a partition away from a member whose subscription ends in an unreadable rack, members %s, and writes no SyncGroup',
        async (order) => {
          const rows = planOf({ [A]: [], [B]: [0, 1] })
          const members = [
            { memberId: A, groupInstanceId: null, metadata: brokenRack() },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          await expectRefused(
            roundSelecting([returning('custom', rows)], 'custom', {
              mode: COOPERATIVE,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            }),
            `${TOPIC}-0 to ${B} while ${A} still owns it`
          )
        }
      )

      test.each(inBothOrders(unreadableShapes))(
        'fails a cooperative round before assign with a retriable UNREADABLE_MEMBER_SUBSCRIPTION for %s, members %s',
        async (_label, order, badMetadata) => {
          const assigner = returning('custom', [])
          const logger = newLogger()
          const errorSpy = jest.spyOn(logger, 'error')
          const members = [
            { memberId: A, groupInstanceId: null, metadata: badMetadata },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          const { outcome, bodyOf, beforeSync } = await roundSelecting([assigner], 'custom', {
            mode: COOPERATIVE,
            partitions: 2,
            logger,
            joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
          })

          const err = await outcome.catch((e) => e)
          expect(err).toBeInstanceOf(KafkaJSError)
          expect(err.retriable).toBe(true)
          expect(err.type).toBe('UNREADABLE_MEMBER_SUBSCRIPTION')
          expect(err.memberId).toBe(A)
          expect(typeof err.reason).toBe('string')
          expect(err.reason.length).toBeGreaterThan(0)
          expect(err.cause).toBeUndefined()
          expect(err.message).toBe(
            `Cannot read owned partitions from subscription of member "${A}": ${err.reason}`
          )
          expect(assigner.assign).not.toHaveBeenCalled()
          expect(beforeSync).not.toHaveBeenCalled()
          expect(() => bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
          expect(errorSpy).toHaveBeenCalledTimes(1)
          expect(errorSpy).toHaveBeenCalledWith(
            expect.any(String),
            expect.objectContaining({ memberId: A })
          )
        }
      )

      test.each(ORDERS)(
        'names the same unreadable member in sorted written-id order when two members are unreadable, members %s',
        async (order) => {
          const bad = new Encoder()
            .writeInt16(2)
            .writeArray([TOPIC])
            .writeBytes(Buffer.alloc(0)).buffer
          const assigner = returning('custom', [])
          const members = [
            { memberId: B, groupInstanceId: null, metadata: bad },
            { memberId: A, groupInstanceId: null, metadata: bad },
          ]
          if (order === 'reversed') members.reverse()

          const { outcome, bodyOf, beforeSync } = await roundSelecting([assigner], 'custom', {
            mode: COOPERATIVE,
            partitions: 2,
            joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
          })

          const err = await outcome.catch((e) => e)
          expect(err).toBeInstanceOf(KafkaJSError)
          expect(err.retriable).toBe(true)
          expect(err.type).toBe('UNREADABLE_MEMBER_SUBSCRIPTION')
          expect(err.memberId).toBe(A)
          expect(err.cause).toBeUndefined()
          expect(assigner.assign).not.toHaveBeenCalled()
          expect(beforeSync).not.toHaveBeenCalled()
          expect(() => bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
        }
      )

      test.each(
        inBothOrders([
          [
            'a version-0 subscription with unreadable userData',
            new Encoder().writeInt16(0).writeArray([TOPIC]).writeInt32(0x7fffffff).buffer,
          ],
          [
            'a clean version-1 omission ending after userData',
            new Encoder().writeInt16(1).writeArray([TOPIC]).writeBytes(Buffer.alloc(0)).buffer,
          ],
        ])
      )(
        'accepts %s in cooperative mode and writes SyncGroup, members %s',
        async (_label, order, peerMetadata) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const members = [
            { memberId: A, groupInstanceId: null, metadata: peerMetadata },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          await expectWritten(
            roundSelecting([returning('custom', rows)], 'custom', {
              mode: COOPERATIVE,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            }),
            rows
          )
        }
      )

      test.each(inBothOrders(unreadableShapes))(
        'passes raw members to assign and writes SyncGroup in eager mode for %s, members %s',
        async (label, order, badMetadata) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const assigner = {
            ...returning('custom', rows),
            supportedProtocols: () => ['eager'],
          }
          const members = [
            { memberId: A, groupInstanceId: null, metadata: badMetadata },
            { memberId: B, groupInstanceId: null, metadata: subscription() },
          ]
          if (order === 'reversed') members.reverse()

          await expectWritten(
            roundSelecting([assigner], 'custom', {
              mode: EAGER,
              partitions: 2,
              joinAnswers: () => joinResponse({ protocolName: 'custom', members }),
            }),
            rows
          )
          expect(assigner.assign).toHaveBeenCalledTimes(1)
          const callArg = assigner.assign.mock.calls[0][0]
          const badPeer = callArg.members.find(({ memberId }) => memberId === A)
          expect(badPeer.memberMetadata).toEqual(badMetadata ?? null)
          if (
            label === 'a null topic list' ||
            label === 'a cut topic list naming a peer-only topic'
          ) {
            expect(callArg.groupTopics).toEqual(TOPICS)
          }
        }
      )
    })

    describe('member ids are compared and written in their wire form', () => {
      // A lone surrogate is written as U+FFFD, so both spellings name one member on the wire.
      const WRITTEN = 'golden-member-�'
      const UNPAIRED = 'golden-member-\uD800'

      test.each(ORDERS)(
        'writes a plan that keeps a partition with its owner under the spelling the request writes as its id, members %s',
        async (order) => {
          const rows = planOf({ [UNPAIRED]: [0], [B]: [1] })
          await expectWritten(
            leaderRound({
              assigner: returning('custom', rows),
              name: 'custom',
              claims: { [A]: {}, [WRITTEN]: { owned: [0] }, [B]: {} },
              order,
            }),
            planOf({ [WRITTEN]: [0], [B]: [1] })
          )
        }
      )

      test.each(ORDERS)(
        'writes a plan that gives a free partition to both spellings of one member, members %s',
        async (order) => {
          const rows = planOf({ [UNPAIRED]: [0] }).concat(planOf({ [WRITTEN]: [0, 1] }))
          await expectWritten(
            leaderRound({
              assigner: returning('custom', rows),
              name: 'custom',
              claims: { [A]: {}, [WRITTEN]: {}, [B]: {} },
              order,
            }),
            planOf({ [WRITTEN]: [0] }).concat(planOf({ [WRITTEN]: [0, 1] }))
          )
        }
      )

      test.each(ORDERS)(
        'keeps two distinct supplementary-character member ids distinct through SyncGroup v3 and v5, members %s',
        async (order) => {
          const FIRST = 'golden-member-\u{1F600}'
          const SECOND = 'golden-member-\u{1F601}'
          expect(Encoder.sentForm(FIRST)).toBe(FIRST)
          expect(Encoder.sentForm(SECOND)).toBe(SECOND)

          const validRows = planOf({ [FIRST]: [0], [SECOND]: [1] })
          await expectWritten(
            leaderRound({
              assigner: returning('custom', validRows),
              name: 'custom',
              claims: { [A]: {}, [FIRST]: { owned: [0] }, [SECOND]: {} },
              order,
            }),
            validRows
          )

          const duplicateRows = planOf({ [FIRST]: [0], [SECOND]: [0] })
          await expectRefused(
            leaderRound({
              assigner: returning('custom', duplicateRows),
              name: 'custom',
              claims: { [A]: {}, [FIRST]: { owned: [0] }, [SECOND]: {} },
              order,
            }),
            `${TOPIC}-0 to ${SECOND} while ${FIRST} is assigned it too`
          )

          const v5 = await syncGroupV5({
            groupId: GROUP_ID,
            generationId: GENERATION_ID,
            memberId: FIRST,
            groupInstanceId: null,
            protocolType: 'consumer',
            protocolName: 'custom',
            groupAssignment: validRows,
          }).encode()
          const decoder = new Decoder(v5.buffer)
          decoder.readUVarIntString()
          decoder.readInt32()
          decoder.readUVarIntString()
          decoder.readUVarIntString()
          decoder.readUVarIntString()
          decoder.readUVarIntString()
          const v5Rows = decoder.readUVarIntArray((row) => {
            const memberId = row.readUVarIntString()
            const memberAssignment = row.readUVarIntBytes()
            row.readTaggedFields()
            return { memberId, memberAssignment }
          })
          expect(v5Rows).toEqual(validRows)
        }
      )
    })

    describe('withholding, an unclaimed partition and a sole claimant keeping its partition all pass', () => {
      test.each(
        inBothOrders([
          ['an unclaimed partition goes to one member', {}, { [A]: [0], [B]: [1] }],
          ['the sole claimant keeps its partition', { [A]: [0] }, { [A]: [0], [B]: [1] }],
          [
            'a claimed partition is withheld from everyone',
            { [A]: [0], [B]: [0] },
            { [A]: [1], [B]: [] },
          ],
        ])
      )('writes the plan when %s, members %s', async (_label, order, owned, plan) => {
        const rows = planOf(plan)
        const claims = { [A]: { owned: owned[A] ?? [] }, [B]: { owned: owned[B] ?? [] } }
        await expectWritten(
          leaderRound({ assigner: returning('custom', rows), name: 'custom', claims, order }),
          rows
        )
      })
    })

    describe('the built-in cooperative-sticky assigner passes the same check by construction', () => {
      /**
       * @param {{[memberId: string]: number[]|null}} byMember
       * @returns {object[]} the rows the built-in assigner returns, which encode version 3
       */
      const sent = (byMember) => planOf(byMember, 3)
      /**
       * A leader round run by a fresh built-in assigner over `partitions` partitions of `TOPIC`.
       * @param {object} claims as for `leaderRound`
       * @param {string} order one of `ORDERS`
       * @param {number} partitions
       * @returns {Promise<object>} the round, for `expectWritten` or `expectRefused`
       */
      const builtInRound = (claims, order, partitions) =>
        leaderRound({
          assigner: cooperativeSticky({ cluster: {} }),
          name: STICKY,
          claims,
          order,
          partitions,
        })

      test.each(
        inBothOrders([
          [
            'a stale claimant is not handed a partition the newer owner still claims',
            { [A]: { owned: [0, 1], generation: 9 }, [B]: { owned: [1], generation: 2 } },
            2,
            sent({ [A]: [0], [B]: null }),
          ],
          [
            'a stale claimant does not keep a partition the newer owner claims',
            { [A]: { owned: [0], generation: 9 }, [B]: { owned: [0], generation: 2 } },
            1,
            sent({ [A]: [0], [B]: null }),
          ],
          [
            'a tie at the highest generation is withheld from both claimants',
            { [A]: { owned: [0], generation: 5 }, [B]: { owned: [0], generation: 5 } },
            1,
            sent({ [A]: null, [B]: null }),
          ],
          [
            'the newest claimant keeps the partition past an older tie',
            {
              [A]: { owned: [0], generation: 2 },
              [B]: { owned: [0], generation: 2 },
              [C]: { owned: [0], generation: 9 },
            },
            1,
            sent({ [A]: null, [B]: null, [C]: [0] }),
          ],
          [
            'the newest claimant keeps the partition past an older tie though it lists it twice',
            {
              [A]: { owned: [0], generation: 2 },
              [B]: { owned: [0], generation: 2 },
              [C]: { owned: [0, 0], generation: 9 },
            },
            1,
            sent({ [A]: null, [B]: null, [C]: [0] }),
          ],
          [
            'the newest claimant keeps the partition past an older tie though it claims it in two topic rows',
            {
              [A]: { owned: [0], generation: 2 },
              [B]: { owned: [0], generation: 2 },
              [C]: { ownedRows: [[0], [0]], generation: 9 },
            },
            1,
            sent({ [A]: null, [B]: null, [C]: [0] }),
          ],
        ])
      )('writes its plan when %s, members %s', async (_label, order, claims, partitions, rows) => {
        await expectWritten(builtInRound(claims, order, partitions), rows)
      })

      test.each(ORDERS)(
        'withholds a tied partition from both members, then writes it to exactly one after both revoke it and rejoin, joining %s',
        async (order) => {
          jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
          const coordinator = new ClassicGroupCoordinator({
            groupId: GROUP_ID,
            initialRebalanceDelay: 1000,
          })
          try {
            /**
             * Builds a real cooperative `ConsumerGroup` and `RebalanceCoordinator` wired to the
             * coordinator double, seeded as owning `TOPIC` 0 so both members claim it in round 1.
             * @param {string} groupInstanceId static member id for this member
             * @returns {{ group: ConsumerGroup, rebalanceCoordinator: RebalanceCoordinator,
             *   revokedEvents: object[] }}
             */
            const createMember = (groupInstanceId) => {
              const { broker } = coordinator.connect()
              const committedOffsets = {}
              const emitter = new InstrumentationEventEmitter()
              const revokedEvents = []
              emitter.addListener(PARTITIONS_REVOKED, (event) => revokedEvents.push(event))
              const logger = newLogger()
              const cluster = withCoordinatorLeases({
                findGroupCoordinator: async () => broker,
                refreshMetadata: async () => {},
                refreshMetadataIfNecessary: async () => {},
                committedOffsets: () => committedOffsets,
                topicId: () => undefined,
                findTopicPartitionMetadata: () => [{ partitionId: 0, leader: 0, replicas: [0] }],
                allowAutoTopicCreation: false,
              })
              const group = new ConsumerGroup({
                cluster,
                groupId: GROUP_ID,
                groupInstanceId,
                topics: [TOPIC],
                topicConfigurations: { [TOPIC]: {} },
                logger,
                instrumentationEmitter: emitter,
                assigners: [cooperativeSticky({ cluster })],
                sessionTimeout: SESSION_TIMEOUT,
                rebalanceTimeout: REBALANCE_TIMEOUT,
                maxBytesPerPartition: 1048576,
                minBytes: 1,
                maxBytes: 1048576,
                maxWaitTimeInMs: 100,
                autoCommit: false,
                autoCommitInterval: null,
                autoCommitThreshold: null,
                isolationLevel: 0,
                rackId: '',
                checkCrcs: true,
                rebalanceProtocol: COOPERATIVE,
                metadataMaxAge: 300000,
                retry: { retries: 0 },
              })
              const heartbeatManager = {
                ensureStarted: jest.fn(),
                stop: jest.fn(),
                disable: jest.fn(),
                enable: jest.fn(),
              }
              const rebalanceCoordinator = new RebalanceCoordinator({
                runner: { stopRequested: false, onCrash: jest.fn() },
                consumerGroup: group,
                fetchManager: {
                  start: jest.fn(async () => {}),
                  stop: jest.fn(async () => {}),
                  getFetchers: jest.fn(() => []),
                },
                heartbeatManager,
                pollTimer: new PollTimer({ pollDeadline: REBALANCE_TIMEOUT }),
                instrumentationEmitter: emitter,
                logger,
                groupId: GROUP_ID,
              })
              group.attach({ rebalanceCoordinator, heartbeatManager })
              group.groupMembership.setOwned([{ topic: TOPIC, partitions: [0] }])
              return { group, rebalanceCoordinator, revokedEvents }
            }

            /**
             * Reads the member ids assigned `TOPIC` 0 in each leader SyncGroup request so far.
             * @returns {string[][]} one list of recipient member ids per leader SyncGroup round
             */
            const planHoldersByRound = () =>
              coordinator.accepted
                .filter(
                  ({ api, request }) =>
                    api === 'SyncGroup' && (request.groupAssignment ?? []).length > 0
                )
                .map(({ request }) =>
                  request.groupAssignment
                    .filter(({ memberAssignment }) =>
                      (MemberAssignment.decode(memberAssignment).assignment[TOPIC] ?? []).includes(
                        0
                      )
                    )
                    .map(({ memberId }) => memberId)
                )

            const members = { a: createMember('a'), b: createMember('b') }
            const joining = order === 'as listed' ? ['a', 'b'] : ['b', 'a']

            // Both claim TOPIC-0 at the same generation. Round 1 withholds it from both; each
            // member's real apply revokes it and its RebalanceCoordinator schedules round 2.
            const chains = {}
            for (const instance of joining) {
              chains[instance] = members[instance].rebalanceCoordinator.runRound(null, 'initial')
              chains[instance].catch(() => {})
              await coordinator.whenAccepted(
                'JoinGroup',
                ({ groupInstanceId }) => groupInstanceId === instance
              )
            }
            jest.advanceTimersByTime(3000)
            await Promise.all(joining.map((instance) => chains[instance]))

            const joins = coordinator.accepted.filter(({ api }) => api === 'JoinGroup')
            expect(joins).toHaveLength(4)
            for (const { request } of joins.slice(0, 2)) {
              expect(readOwnedPartitions(request.groupProtocols[0].metadata)).toEqual([
                { topic: TOPIC, partitions: [0] },
              ])
            }
            for (const { request } of joins.slice(2)) {
              expect(readOwnedPartitions(request.groupProtocols[0].metadata)).toEqual([])
            }

            const rounds = planHoldersByRound()
            expect(rounds).toHaveLength(2)
            expect(rounds[0]).toEqual([])
            expect(rounds[1]).toHaveLength(1)

            expect(members.a.revokedEvents).toHaveLength(1)
            expect(members.b.revokedEvents).toHaveLength(1)
            const finalHolders = ['a', 'b'].filter((instance) =>
              members[instance].group
                .assigned()
                .some(({ topic, partitions }) => topic === TOPIC && partitions.includes(0))
            )
            expect(finalHolders).toHaveLength(1)
          } finally {
            await coordinator.close()
            jest.useRealTimers()
          }
        }
      )
    })

    describe('every assigner goes through the same check, whatever its name or object', () => {
      const claims = { [A]: { owned: [0, 1], generation: 4 }, [B]: { generation: 4 } }
      const MOVES = {
        rows: planOf({ [A]: [0], [B]: [1] }),
        message: `${TOPIC}-1 to ${B} while ${A} still owns it`,
      }
      const DUPLICATES = {
        rows: planOf({ [A]: [0, 1], [B]: [1] }),
        message: `${TOPIC}-1 to ${B} while ${A} is assigned it too`,
      }

      /** @returns {object} an assigner under its own name that changes the built-in's plan */
      const wrapping = (rows) => {
        const inner = cooperativeSticky({ cluster: {} })
        return {
          name: 'wrapped-sticky',
          supportedProtocols: () => inner.supportedProtocols(),
          protocol: (offer) => ({ ...inner.protocol(offer), name: 'wrapped-sticky' }),
          assign: jest.fn(async (group) => {
            await inner.assign(group)
            return rows
          }),
          onAssignment: (assignment, metadata) => inner.onAssignment(assignment, metadata),
        }
      }

      /**
       * @param {object[]} rows
       * @returns {object} the built-in assigner object with its `assign` replaced by one that
       *   returns `rows`
       */
      const replacedAssign = (rows) =>
        Object.assign(cooperativeSticky({ cluster: {} }), { assign: jest.fn(async () => rows) })

      test.each(
        inBothOrders([
          [
            'the built-in with a replaced assign moves an owned partition',
            () => replacedAssign(MOVES.rows),
            STICKY,
            MOVES.message,
          ],
          [
            'the built-in with a replaced assign duplicates a partition',
            () => replacedAssign(DUPLICATES.rows),
            STICKY,
            DUPLICATES.message,
          ],
          [
            'the built-in with its withhold step replaced moves an owned partition',
            () =>
              Object.assign(cooperativeSticky({ cluster: {} }), {
                withholdTransferringPartitions: () => {},
              }),
            STICKY,
            MOVES.message,
          ],
          [
            'a wrapper of the built-in under another name moves an owned partition',
            () => wrapping(MOVES.rows),
            'wrapped-sticky',
            MOVES.message,
          ],
          [
            'a wrapper of the built-in under another name duplicates a partition',
            () => wrapping(DUPLICATES.rows),
            'wrapped-sticky',
            DUPLICATES.message,
          ],
          [
            'a custom assigner offering the name cooperative-sticky moves an owned partition',
            () => returning(STICKY, MOVES.rows),
            STICKY,
            MOVES.message,
          ],
          [
            'a custom assigner offering the name cooperative-sticky duplicates a partition',
            () => returning(STICKY, DUPLICATES.rows),
            STICKY,
            DUPLICATES.message,
          ],
        ])
      )(
        'refuses the plan when %s, members %s, and writes no SyncGroup',
        async (_label, order, make, name, message) => {
          await expectRefused(leaderRound({ assigner: make(), name, claims, order }), message)
        }
      )
    })

    describe('what is checked and written cannot change after the claims are read', () => {
      test.each(ORDERS)(
        'writes a plan that moves an owned partition unchecked under eager, members %s',
        async (order) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const assigner = { ...returning('custom', rows), supportedProtocols: () => ['eager'] }
          const claims = { [A]: { owned: [0, 1] }, [B]: {} }
          await expectWritten(
            leaderRound({ assigner, name: 'custom', claims, order, mode: EAGER }),
            rows
          )
        }
      )

      test.each(ORDERS)(
        'checks the claims the members sent when the assigner edits a subscription in its input, members %s, and writes no SyncGroup',
        async (order) => {
          const assigner = returning('custom', planOf({ [A]: [0, 1], [B]: [] }))
          const plan = assigner.assign.getMockImplementation()
          assigner.assign.mockImplementation(async (group) => {
            const owner = group.members.find(({ memberId }) => memberId === B)
            owner.memberMetadata.fill(0)
            owner.memberMetadata = subscription()
            return plan(group)
          })
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          await expectRefused(
            leaderRound({ assigner, name: 'custom', claims, order }),
            `${TOPIC}-1 to ${A} while ${B} still owns it`
          )
          expect(assigner.assign).toHaveBeenCalledTimes(1)
        }
      )

      /**
       * Holds the SyncGroup send at its connection lookup, after the plan is checked and before it
       * is encoded.
       * @returns {{ prepare: (broker: object) => void, reached: Promise<void>,
       *   release: () => void }} `prepare` for `leaderRound`; `reached` settles once the send is
       *   held; `release` lets it go and may be called more than once
       */
      const holdingSyncGroup = () => {
        let release
        const held = new Promise((resolve) => (release = resolve))
        let arrived
        const reached = new Promise((resolve) => (arrived = resolve))
        const prepare = (broker) => {
          const pool = broker.connectionPool
          const getConnectionByRequest = pool.getConnectionByRequest
          pool.getConnectionByRequest = async (protocolRequest, ...rest) => {
            if (protocolRequest.request.apiKey === apiKeys.SyncGroup) {
              arrived()
              await held
            }
            return getConnectionByRequest.call(pool, protocolRequest, ...rest)
          }
        }
        return { prepare, reached, release }
      }

      test.each(ORDERS)(
        'writes the plan it checked when the assigner changes the rows it returned while the send is held, members %s',
        async (order) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const checked = rows.map((row) => ({
            ...row,
            memberAssignment: Buffer.from(row.memberAssignment),
          }))
          const takeover = planOf({ [B]: [0, 1] })[0].memberAssignment
          const hold = holdingSyncGroup()
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          const round = await leaderRound({
            assigner: returning('custom', rows),
            name: 'custom',
            claims,
            order,
            prepare: hold.prepare,
          })

          try {
            await hold.reached
            expect(() => round.bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
            rows[0].memberAssignment.fill(0)
            rows[1].memberAssignment = takeover
            rows.push({ memberId: C, memberAssignment: takeover })
          } finally {
            hold.release()
          }

          await expectWritten(round, checked)
        }
      )

      test.each(ORDERS)(
        'writes the plan it checked when the returned array maps itself and the assigner changes what its map returned while the send is held, members %s',
        async (order) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const checked = rows.map((row) => ({
            ...row,
            memberAssignment: Buffer.from(row.memberAssignment),
          }))
          const mapped = []
          rows.map = function (callback) {
            const result = Array.prototype.map.call(this, callback)
            mapped.push(result)
            return result
          }
          const hold = holdingSyncGroup()
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          const round = await leaderRound({
            assigner: returning('custom', rows),
            name: 'custom',
            claims,
            order,
            prepare: hold.prepare,
          })

          try {
            await hold.reached
            for (const copy of mapped) {
              for (const row of copy) {
                if (Buffer.isBuffer(row.memberAssignment)) row.memberAssignment.fill(0)
              }
            }
          } finally {
            hold.release()
          }

          await expectWritten(round, checked)
        }
      )

      test.each(ORDERS)(
        'writes the plan it checked when a returned Buffer exposes its ArrayBuffer through valueOf or uses a SharedArrayBuffer while the send is held, members %s',
        async (order) => {
          const checked = planOf({ [A]: [0], [B]: [1] })
          const takeover = planOf({ [B]: [0, 1] })[0].memberAssignment

          const exactBacking = new ArrayBuffer(checked[0].memberAssignment.length)
          new Uint8Array(exactBacking).set(checked[0].memberAssignment)
          const aliasedBuffer = Buffer.from(exactBacking)
          Object.defineProperty(aliasedBuffer, 'valueOf', { value: () => exactBacking })

          const sharedBacking = new SharedArrayBuffer(checked[1].memberAssignment.length)
          new Uint8Array(sharedBacking).set(checked[1].memberAssignment)
          const sharedBuffer = Buffer.from(sharedBacking)

          const rows = [
            { memberId: A, memberAssignment: aliasedBuffer },
            { memberId: B, memberAssignment: sharedBuffer },
          ]
          const hold = holdingSyncGroup()
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          const round = await leaderRound({
            assigner: returning('custom', rows),
            name: 'custom',
            claims,
            order,
            prepare: hold.prepare,
          })

          try {
            await hold.reached
            new Uint8Array(exactBacking).fill(0)
            new Uint8Array(sharedBacking).set(takeover.subarray(0, sharedBacking.byteLength))
          } finally {
            hold.release()
          }

          await expectWritten(round, checked)
        }
      )

      test.each(ORDERS)(
        'does not touch returned rows or expose private plan buffers to a DEBUG logger after validation, members %s',
        async (order) => {
          const base = planOf({ [A]: [0], [B]: [1] })
          const toJSONSpy = jest.fn(() => 'should-not-run')
          const rawRows = base.map((row) => ({ ...row, toJSON: toJSONSpy }))
          let postCaptureReads = 0
          let captured = false
          const proxied = new Proxy(rawRows, {
            get(target, prop, receiver) {
              if (captured) postCaptureReads += 1
              return Reflect.get(target, prop, receiver)
            },
          })

          const loggedPayloads = []
          const logger = newLogger()
          logger.setLogLevel(LEVELS.DEBUG)
          logger.debug = jest.fn((message, payload) => {
            if (message === 'Group assignment') {
              captured = true
              JSON.stringify(payload)
              loggedPayloads.push(payload)
            }
          })

          const assigner = {
            ...returning('custom', proxied),
            assign: jest.fn(async () => proxied),
          }
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          await expectWritten(
            leaderRound({ assigner, name: 'custom', claims, order, logger }),
            base
          )
          expect(toJSONSpy).not.toHaveBeenCalled()
          expect(postCaptureReads).toBe(0)
          expect(loggedPayloads).toHaveLength(1)
          for (const entry of loggedPayloads[0].assignment) {
            expect(Buffer.isBuffer(entry.memberAssignment)).toBe(false)
            expect(typeof entry.memberId).toBe('string')
            expect(typeof entry.memberAssignmentBytes).toBe('number')
          }
        }
      )

      test.each(ORDERS)(
        'skips building the Group assignment DEBUG summary when DEBUG logging is off, members %s',
        async (order) => {
          const rows = planOf({ [A]: [0], [B]: [1] })
          const logger = newLogger()
          logger.setLogLevel(LEVELS.INFO)
          const debugSpy = jest.spyOn(logger, 'debug')
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }

          await expectWritten(
            leaderRound({
              assigner: returning('custom', rows),
              name: 'custom',
              claims,
              order,
              logger,
            }),
            rows
          )
          const assignmentLogs = debugSpy.mock.calls.filter(([msg]) => msg === 'Group assignment')
          expect(assignmentLogs).toHaveLength(0)
        }
      )

      test.each(
        inBothOrders([
          ['eager', EAGER],
          ['cooperative', COOPERATIVE],
        ])
      )(
        'refuses non-array plans without reading map, and refuses holes, inherited slots, invalid lengths, null rows, non-string memberIds and unsupported memberAssignments in %s mode, members %s',
        async (_label, order, mode) => {
          const validRows = planOf({ [A]: [0], [B]: [1] })
          const mapGetter = jest.fn(() => () => validRows)
          const withMapGetter = {}
          Object.defineProperty(withMapGetter, 'map', { get: mapGetter })
          const filteringCollection = {
            map: jest.fn((fn) => [fn(validRows[0])]),
          }
          const hookSpy = jest.fn(() => 'converted')
          const holeArray = new Array(2)
          holeArray[1] = validRows[1]

          const inheritedHole = new Array(2)
          inheritedHole[1] = validRows[1]
          const holeProto = Object.create(Array.prototype)
          holeProto[0] = validRows[0]
          Object.setPrototypeOf(inheritedHole, holeProto)

          const proxyWithLength = (badLength) =>
            new Proxy([], {
              get(target, prop, receiver) {
                if (prop === 'length') return badLength
                return Reflect.get(target, prop, receiver)
              },
            })

          const forgedInt32 = new Int32Array([1, 2])
          Object.setPrototypeOf(forgedInt32, Buffer.prototype)

          let protoFlips = 0
          const flippingProxy = new Proxy(
            { toString: hookSpy, valueOf: hookSpy, [Symbol.toPrimitive]: hookSpy },
            {
              getPrototypeOf() {
                protoFlips += 1
                return protoFlips === 1 ? Buffer.prototype : Object.prototype
              },
            }
          )

          const throwingProtoTrap = jest.fn(() => {
            throw new Error('prototype trap must not execute')
          })
          const trappingProtoProxy = new Proxy(
            {},
            {
              getPrototypeOf: throwingProtoTrap,
            }
          )
          const uint8WithDirectProxyProto = new Uint8Array([1, 2, 3])
          Object.setPrototypeOf(uint8WithDirectProxyProto, trappingProtoProxy)
          const uint8WithIndirectProxyProto = new Uint8Array([4, 5, 6])
          Object.setPrototypeOf(uint8WithIndirectProxyProto, Object.create(trappingProtoProxy))

          const invalidPlans = [
            withMapGetter,
            filteringCollection,
            new Set(validRows),
            null,
            holeArray,
            inheritedHole,
            proxyWithLength('0'),
            proxyWithLength({ valueOf: hookSpy }),
            proxyWithLength(-1),
            proxyWithLength(1.5),
            proxyWithLength(0x100000000),
            [null],
            [{ memberId: null, memberAssignment: validRows[0].memberAssignment }],
            [{ memberId: undefined, memberAssignment: validRows[0].memberAssignment }],
            [{ memberId: 123, memberAssignment: validRows[0].memberAssignment }],
            [{ memberId: A, memberAssignment: new Uint8Array([1, 2, 3]) }],
            [{ memberId: A, memberAssignment: forgedInt32 }],
            [{ memberId: A, memberAssignment: flippingProxy }],
            [{ memberId: A, memberAssignment: uint8WithDirectProxyProto }],
            [{ memberId: A, memberAssignment: uint8WithIndirectProxyProto }],
            [{ memberId: A, memberAssignment: 42 }],
            [{ memberId: A, memberAssignment: { toString: hookSpy, valueOf: hookSpy } }],
          ]

          for (const badPlan of invalidPlans) {
            const assigner = {
              ...returning('custom', badPlan),
              supportedProtocols: () => [mode],
            }
            const { outcome, bodyOf, beforeSync } = await leaderRound({
              assigner,
              name: 'custom',
              claims: { [A]: {}, [B]: {} },
              order,
              mode,
            })

            await expect(outcome).rejects.toBeInstanceOf(TypeError)
            expect(beforeSync).not.toHaveBeenCalled()
            expect(() => bodyOf(apiKeys.SyncGroup)).toThrow('no request written')
          }

          expect(mapGetter).not.toHaveBeenCalled()
          expect(filteringCollection.map).not.toHaveBeenCalled()
          expect(hookSpy).not.toHaveBeenCalled()
          expect(throwingProtoTrap).not.toHaveBeenCalled()
        }
      )

      test.each([
        ['eager', EAGER],
        ['cooperative', COOPERATIVE],
      ])(
        'normalizes null and undefined memberAssignment to zero-length non-null SyncGroup bytes across non-flexible v3 and flexible v5 codecs in %s mode',
        async (_label, mode) => {
          const nullishPlan = [
            { memberId: A, memberAssignment: null },
            { memberId: B, memberAssignment: undefined },
          ]
          const assigner = {
            ...returning('custom', nullishPlan),
            supportedProtocols: () => [mode],
          }

          // Non-flexible SyncGroup v3 through production Broker + Connection.
          const round = await leaderRound({
            assigner,
            name: 'custom',
            claims: { [A]: {}, [B]: {} },
            order: 'as listed',
            mode,
          })
          await round.outcome
          expect(round.beforeSync).toHaveBeenCalledTimes(1)

          const v3Body = round.bodyOf(apiKeys.SyncGroup).body
          const decoder = new Decoder(v3Body)
          decoder.readString()
          decoder.readInt32()
          decoder.readString()
          decoder.readString()
          const rowCount = decoder.readInt32()
          expect(rowCount).toBe(2)
          const decodedV3Rows = []
          for (let i = 0; i < rowCount; i++) {
            const memberId = decoder.readString()
            const byteLength = decoder.readInt32()
            // Kafka SyncGroup v0-v3 schema defines Assignment as non-nullable BYTES (length 0, never -1).
            expect(byteLength).toBe(0)
            const memberAssignment = decoder.readBytes(byteLength)
            expect(readSyncAssignment(memberAssignment)).toEqual({
              assignment: {},
              userData: null,
              repeatedTopics: [],
              repeated: [],
            })
            decodedV3Rows.push({ memberId, memberAssignment })
          }
          expect(decodedV3Rows).toEqual([
            { memberId: A, memberAssignment: Buffer.alloc(0) },
            { memberId: B, memberAssignment: Buffer.alloc(0) },
          ])

          // Flexible SyncGroup v5 through production Broker + Connection + ClassicGroupCoordinator
          // (whose wire reader enforces non-nullable COMPACT_BYTES).
          const coordinator = new ClassicGroupCoordinator({ groupId: GROUP_ID })
          try {
            const handle = coordinator.connect()
            const v5Assigner = {
              name: 'custom',
              protocol: () => ({ name: 'custom', metadata: PROTOCOL_METADATA }),
              supportedProtocols: () => [mode],
              assign: jest.fn(async ({ members }) => [
                { memberId: members[0].memberId, memberAssignment: null },
                { memberId: 'unassigned-peer', memberAssignment: undefined },
              ]),
            }
            const protocol = new ClassicGroupProtocol({
              cluster: withCoordinatorLeases({
                findGroupCoordinator: async () => handle.broker,
                refreshMetadata: async () => {},
                groupMetadata: async ({ topics }) => ({
                  brokers: [],
                  topicMetadata: topics.map((topic) => ({
                    topic,
                    topicErrorCode: 0,
                    partitionMetadata: [{ partitionId: 0, leader: 0, replicas: [0] }],
                  })),
                }),
                findTopicPartitionMetadata: () => [{ partitionId: 0, leader: 0, replicas: [0] }],
              }),
              groupId: GROUP_ID,
              groupInstanceId: null,
              sessionTimeout: SESSION_TIMEOUT,
              rebalanceTimeout: REBALANCE_TIMEOUT,
              assigners: [v5Assigner],
              mode,
              instrumentationEmitter: new InstrumentationEventEmitter(),
              logger: newLogger(),
            })
            const beforeSync = jest.fn()
            const result = await protocol.rebalance({
              topics: TOPICS,
              topicsSubscribed: TOPICS,
              beforeSync,
              round: realRound(),
            })
            expect(beforeSync).toHaveBeenCalledTimes(1)
            expect(result.assignment).toEqual({})
            const syncAccepted = coordinator.accepted.find(({ api }) => api === 'SyncGroup')
            expect(syncAccepted.request.groupAssignment).toEqual([
              { memberId: protocol.memberId, memberAssignment: Buffer.alloc(0) },
              { memberId: 'unassigned-peer', memberAssignment: Buffer.alloc(0) },
            ])

            // Also verify direct SyncGroup v5 encoding round-trips through syncGroupV5Wire.readRequest.
            const v5Encoded = await syncGroupV5({
              groupId: GROUP_ID,
              generationId: 1,
              memberId: protocol.memberId,
              protocolType: 'consumer',
              protocolName: 'custom',
              groupAssignment: [
                { memberId: A, memberAssignment: privateBytes.strict(null) },
                { memberId: B, memberAssignment: privateBytes.strict(undefined) },
              ],
            }).encode()
            expect(syncGroupV5Wire.readRequest(v5Encoded.buffer).groupAssignment).toEqual([
              { memberId: A, memberAssignment: '' },
              { memberId: B, memberAssignment: '' },
            ])
          } finally {
            await coordinator.close()
          }
        }
      )

      test.each(
        inBothOrders([
          ['eager', EAGER],
          ['cooperative', COOPERATIVE],
        ])
      )(
        'reads each array index and row field once in ascending order without calling overridden array methods, freezes the validated plan, and writes it across a held send in %s mode, members %s',
        async (_label, order, mode) => {
          const base = planOf({ [A]: [0], [B]: [1] })
          const checked = base.map((row) => ({
            ...row,
            memberAssignment: Buffer.from(row.memberAssignment),
          }))
          const reads = []
          const backingRows = base.map((row, index) => {
            const tracked = {}
            Object.defineProperty(tracked, 'memberId', {
              enumerable: true,
              get() {
                reads.push(`${index}.memberId`)
                return row.memberId
              },
            })
            Object.defineProperty(tracked, 'memberAssignment', {
              enumerable: true,
              get() {
                reads.push(`${index}.memberAssignment`)
                return row.memberAssignment
              },
            })
            return tracked
          })

          const rawArray = [...backingRows]
          rawArray.map = () => {
            throw new Error('map must not run')
          }
          rawArray.forEach = () => {
            throw new Error('forEach must not run')
          }
          rawArray[Symbol.iterator] = () => {
            throw new Error('iterator must not run')
          }

          const trackedArray = new Proxy(rawArray, {
            get(target, prop, receiver) {
              if (prop === 'length' || prop === '0' || prop === '1') {
                reads.push(String(prop))
              }
              return Reflect.get(target, prop, receiver)
            },
          })

          const assertPlanSpy = jest.spyOn(OwnedPartitionClaims.prototype, 'assertPlan')
          const hold = holdingSyncGroup()
          const claims = { [A]: { owned: [0] }, [B]: { owned: [1] } }
          const assigner = {
            ...returning('custom', trackedArray),
            supportedProtocols: () => [mode],
          }
          try {
            const round = await leaderRound({
              assigner,
              name: 'custom',
              claims,
              order,
              mode,
              prepare: hold.prepare,
            })

            let validatedPlan = null
            try {
              await hold.reached
              expect(reads).toEqual([
                'length',
                '0',
                '0.memberId',
                '0.memberAssignment',
                '1',
                '1.memberId',
                '1.memberAssignment',
              ])
              if (mode === COOPERATIVE) {
                expect(assertPlanSpy).toHaveBeenCalledTimes(1)
                validatedPlan = assertPlanSpy.mock.calls[0][0]
                expect(Object.isFrozen(validatedPlan)).toBe(true)
                expect(validatedPlan.every((row) => Object.isFrozen(row))).toBe(true)
                expect(validatedPlan).toEqual(checked)
              } else {
                expect(assertPlanSpy).not.toHaveBeenCalled()
              }

              // Mutate original row fields, source buffers, and the returned array during the hold.
              base[0].memberAssignment.fill(0)
              base[1].memberAssignment.fill(0xff)
              base[0].memberId = C
              base[0].memberAssignment = Buffer.from([0x99])
              base[1].memberId = A
              rawArray.splice(0, 1)
              rawArray.push({ memberId: C, memberAssignment: checked[0].memberAssignment })
            } finally {
              hold.release()
            }

            await expectWritten(round, validatedPlan ?? checked)
            expect(reads).toEqual([
              'length',
              '0',
              '0.memberId',
              '0.memberAssignment',
              '1',
              '1.memberId',
              '1.memberAssignment',
            ])
          } finally {
            assertPlanSpy.mockRestore()
          }
        }
      )

      test.each(ORDERS)(
        'retries unreadable cooperative member subscriptions with pinned backoff spacing and one diagnostic per attempt, then crashes with restart true, members %s',
        async (order) => {
          jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
          const brokerAnswerTimers = new Set()
          const scripted = groupScript(
            createScriptedCluster({ nodes: [{ id: 0, host: 'node0', port: 9092 }] }),
            { batches: 0, brokerAnswerTimers }
          )
          let badMemberPresent = true
          const joinTimes = []
          const errorTimes = []
          let syncCount = 0
          const badMetadata = new Encoder()
            .writeInt16(2)
            .writeArray([TOPIC])
            .writeBytes(Buffer.alloc(0)).buffer

          scripted.answer('JoinGroup', ({ protocolType, groupProtocols: [protocol] }) => {
            joinTimes.push(Date.now())
            const members = [
              { memberId: 'member-1', groupInstanceId: null, memberMetadata: protocol.metadata },
            ]
            if (badMemberPresent) {
              members.push({
                memberId: 'bad-member',
                groupInstanceId: null,
                memberMetadata: badMetadata,
              })
            }
            if (order === 'reversed') members.reverse()
            return {
              protocolType,
              memberId: 'member-1',
              generationId: joinTimes.length,
              leaderId: 'member-1',
              groupProtocol: protocol.name,
              members,
            }
          })
          scripted.answer('SyncGroup', () => {
            syncCount += 1
            return {
              memberAssignment: MemberAssignment.encode({
                version: 1,
                assignment: { [TOPIC]: [0] },
              }).toString('hex'),
            }
          })

          const kafka = new Kafka({
            ...scripted.kafkaOptions(),
            logLevel: LEVELS.ERROR,
            logCreator: () => (entry) => {
              if (entry.level === LEVELS.ERROR && entry.log.memberId === 'bad-member') {
                errorTimes.push(Date.now())
              }
            },
          })
          const consumer = kafka.consumer({
            groupId: GROUP_ID,
            partitionAssigners: [cooperativeSticky],
            maxWaitTimeInMs: 20,
            heartbeatInterval: 10000,
            retry: {
              retries: 2,
              initialRetryTime: 10,
              maxRetryTime: 100,
              factor: 0,
              multiplier: 2,
            },
          })

          const crashes = []
          const joins = []
          consumer.on(consumer.events.CRASH, ({ payload }) => crashes.push(payload))
          consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => joins.push(payload))

          const flushTurns = async () => {
            for (let i = 0; i < 6; i++) await new Promise(setImmediate)
          }

          const finish = async (promise, label) => {
            let done = false
            promise.then(
              () => {
                done = true
              },
              () => {
                done = true
              }
            )
            await pump(() => done, label)
            return promise
          }

          try {
            await finish(consumer.connect(), 'consumer connect')
            await finish(consumer.subscribe({ topic: TOPIC }), 'consumer subscribe')
            const runPromise = consumer.run({ eachMessage: async () => {} })
            runPromise.catch(() => {})

            await pump(
              () => joinTimes.length === 1 && errorTimes.length === 1,
              'first attempt and diagnostic'
            )

            // No second attempt or diagnostic before the 10ms initial backoff elapses.
            await jest.advanceTimersByTimeAsync(9)
            await flushTurns()
            expect(joinTimes).toHaveLength(1)
            expect(errorTimes).toHaveLength(1)

            await jest.advanceTimersByTimeAsync(1)
            await pump(
              () => joinTimes.length === 2 && errorTimes.length === 2,
              'second attempt and diagnostic'
            )
            expect(joinTimes[1] - joinTimes[0]).toBeGreaterThanOrEqual(10)

            // No third attempt or diagnostic before the 20ms multiplied backoff elapses.
            await jest.advanceTimersByTimeAsync(19)
            await flushTurns()
            expect(joinTimes).toHaveLength(2)
            expect(errorTimes).toHaveLength(2)

            await jest.advanceTimersByTimeAsync(1)
            await pump(() => crashes.length === 1, 'crash after retries exhausted')

            expect(joinTimes).toHaveLength(3)
            expect(errorTimes).toHaveLength(3)
            expect(joinTimes[2] - joinTimes[1]).toBeGreaterThanOrEqual(20)
            expect(syncCount).toBe(0)
            expect(crashes[0].restart).toBe(true)
            expect(crashes[0].error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
            expect(crashes[0].error.cause).toBeInstanceOf(KafkaJSError)
            expect(crashes[0].error.cause.retriable).toBe(true)
            expect(crashes[0].error.cause.type).toBe('UNREADABLE_MEMBER_SUBSCRIPTION')
            expect(crashes[0].error.cause.memberId).toBe('bad-member')
            expect(crashes[0].error.cause.cause).toBeUndefined()

            badMemberPresent = false
            await pump(
              () => joins.length === 1,
              'automatic restart completes after bad member leaves'
            )
            expect(syncCount).toBe(1)
          } finally {
            for (const timer of brokerAnswerTimers) clearTimeout(timer)
            await finish(consumer.disconnect(), 'consumer disconnect')
            jest.useRealTimers()
          }
        }
      )

      test('honors restartOnFailure returning false when unreadable cooperative member retries are exhausted', async () => {
        jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
        const brokerAnswerTimers = new Set()
        const scripted = groupScript(
          createScriptedCluster({ nodes: [{ id: 0, host: 'node0', port: 9092 }] }),
          { batches: 0, brokerAnswerTimers }
        )
        let syncCount = 0
        const badMetadata = new Encoder()
          .writeInt16(2)
          .writeArray([TOPIC])
          .writeBytes(Buffer.alloc(0)).buffer

        scripted.answer('JoinGroup', ({ protocolType, groupProtocols: [protocol] }) => ({
          protocolType,
          memberId: 'member-1',
          generationId: 1,
          leaderId: 'member-1',
          groupProtocol: protocol.name,
          members: [
            { memberId: 'member-1', groupInstanceId: null, memberMetadata: protocol.metadata },
            { memberId: 'bad-member', groupInstanceId: null, memberMetadata: badMetadata },
          ],
        }))
        scripted.answer('SyncGroup', () => {
          syncCount += 1
          return { memberAssignment: '' }
        })

        const restartOnFailure = jest.fn(async () => false)
        const kafka = new Kafka({
          ...scripted.kafkaOptions(),
          logLevel: LEVELS.NOTHING,
        })
        const consumer = kafka.consumer({
          groupId: GROUP_ID,
          partitionAssigners: [cooperativeSticky],
          maxWaitTimeInMs: 20,
          heartbeatInterval: 10000,
          retry: {
            retries: 1,
            initialRetryTime: 10,
            maxRetryTime: 20,
            factor: 0,
            restartOnFailure,
          },
        })

        const crashes = []
        consumer.on(consumer.events.CRASH, ({ payload }) => crashes.push(payload))

        const finish = async (promise, label) => {
          let done = false
          promise.then(
            () => {
              done = true
            },
            () => {
              done = true
            }
          )
          await pump(() => done, label)
          return promise
        }

        try {
          await finish(consumer.connect(), 'consumer connect')
          await finish(consumer.subscribe({ topic: TOPIC }), 'consumer subscribe')
          const runPromise = consumer.run({ eachMessage: async () => {} })
          runPromise.catch(() => {})

          await pump(() => crashes.length === 1, 'crash with restartOnFailure false')

          expect(restartOnFailure).toHaveBeenCalledTimes(1)
          expect(syncCount).toBe(0)
          expect(crashes[0].restart).toBe(false)
          expect(crashes[0].error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
          expect(crashes[0].error.cause).toMatchObject({
            retriable: true,
            type: 'UNREADABLE_MEMBER_SUBSCRIPTION',
            memberId: 'bad-member',
          })
        } finally {
          for (const timer of brokerAnswerTimers) clearTimeout(timer)
          await finish(consumer.disconnect(), 'consumer disconnect')
          jest.useRealTimers()
        }
      })

      test('recovers through ClassicGroupCoordinator when a leader withholds SyncGroup for an unreadable member while a real follower is parked in SyncGroup', async () => {
        jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
        const coordinator = new ClassicGroupCoordinator({
          groupId: GROUP_ID,
          initialRebalanceDelay: 100,
        })
        try {
          const leaderConn = coordinator.connect()
          const followerConn = coordinator.connect()
          const badMetadata = new Encoder()
            .writeInt16(2)
            .writeArray([TOPIC])
            .writeBytes(Buffer.alloc(0)).buffer

          const cluster = withCoordinatorLeases({
            findGroupCoordinator: async () => leaderConn.broker,
            refreshMetadata: async () => {},
            findTopicPartitionMetadata: () => [{ partitionId: 0, leader: 0, replicas: [0] }],
            allowAutoTopicCreation: false,
          })
          const protocol = new ClassicGroupProtocol({
            cluster,
            groupId: GROUP_ID,
            groupInstanceId: 'leader-inst',
            sessionTimeout: SESSION_TIMEOUT,
            rebalanceTimeout: 2000,
            assigners: [cooperativeSticky({ cluster })],
            mode: COOPERATIVE,
            instrumentationEmitter: new InstrumentationEventEmitter(),
            logger: newLogger(),
          })

          const beforeSync = jest.fn()
          const leaderRound1 = protocol.rebalance({
            topics: [TOPIC],
            topicsSubscribed: [TOPIC],
            beforeSync,
            round: realRound(),
          })
          leaderRound1.catch(() => {})

          await pump(
            () => coordinator.describe().members.some((m) => m.groupInstanceId === 'leader-inst'),
            'leader joins first'
          )

          const followerJoin = followerConn.broker.joinGroup({
            groupId: GROUP_ID,
            sessionTimeout: SESSION_TIMEOUT,
            rebalanceTimeout: 2000,
            memberId: '',
            groupInstanceId: 'bad-follower-inst',
            protocolType: 'consumer',
            groupProtocols: [{ name: STICKY, metadata: badMetadata }],
          })

          await pump(
            () => coordinator.describe().state === STATES.COMPLETING,
            'join completes with leader and bad follower'
          )
          const followerJoined = await followerJoin

          // The bad follower parks in SyncGroup while the leader refuses ownership and withholds SyncGroup.
          const followerSync = followerConn.broker.syncGroup({
            groupId: GROUP_ID,
            generationId: followerJoined.generationId,
            memberId: followerJoined.memberId,
            groupInstanceId: 'bad-follower-inst',
            protocolType: 'consumer',
            protocolName: STICKY,
            groupAssignment: [],
          })
          followerSync.catch(() => {})

          await expect(leaderRound1).rejects.toMatchObject({
            retriable: true,
            type: 'UNREADABLE_MEMBER_SUBSCRIPTION',
            memberId: followerJoined.memberId,
          })
          expect(beforeSync).not.toHaveBeenCalled()
          await pump(
            () => coordinator.describe().awaitingSync.includes(followerJoined.memberId),
            'follower parked in SyncGroup'
          )
          expect(coordinator.describe().state).toBe(STATES.COMPLETING)

          // Pending-SyncGroup deadline expires the withholding leader and answers the parked follower with 27.
          await jest.advanceTimersByTimeAsync(2000)
          await expect(followerSync).rejects.toMatchObject({
            type: 'REBALANCE_IN_PROGRESS',
            code: 27,
          })

          // Once the unreadable member leaves, the expired leader gets UNKNOWN_MEMBER_ID on its
          // stale id, forgets it, and recovers to STABLE through the real coordinator.
          await followerConn.broker.leaveGroup({
            groupId: GROUP_ID,
            memberId: followerJoined.memberId,
            groupInstanceId: 'bad-follower-inst',
          })

          await expect(
            protocol.rebalance({
              topics: [TOPIC],
              topicsSubscribed: [TOPIC],
              beforeSync,
              round: realRound(),
            })
          ).rejects.toMatchObject({ type: 'UNKNOWN_MEMBER_ID' })
          protocol.forgetMemberId()

          const leaderRound2 = protocol.rebalance({
            topics: [TOPIC],
            topicsSubscribed: [TOPIC],
            beforeSync,
            round: realRound(),
          })
          let settled = false
          leaderRound2.then(
            () => {
              settled = true
            },
            () => {
              settled = true
            }
          )
          await pump(() => settled, 'leader recovers on coordinator')
          const recovered = await leaderRound2
          expect(recovered.assignment).toEqual({ [TOPIC]: [0] })
          expect(beforeSync).toHaveBeenCalledTimes(1)
          expect(coordinator.describe()).toMatchObject({
            state: STATES.STABLE,
            leaderId: protocol.memberId,
          })
        } finally {
          await coordinator.close()
          jest.useRealTimers()
        }
      })
    })
  })

  describe('privateBytes byte-copy contract', () => {
    test('copies a genuine Buffer subclass without calling shadowed getters or methods', () => {
      const getterSpy = jest.fn()
      class ShadowedBuffer extends Buffer {
        get buffer() {
          getterSpy('buffer')
          return new ArrayBuffer(0)
        }

        get byteOffset() {
          getterSpy('byteOffset')
          return 999
        }

        get byteLength() {
          getterSpy('byteLength')
          return 0
        }

        valueOf() {
          getterSpy('valueOf')
          return new ArrayBuffer(0)
        }

        subarray() {
          getterSpy('subarray')
          return Buffer.alloc(0)
        }
      }

      const backing = new ArrayBuffer(4)
      new Uint8Array(backing).set([10, 20, 30, 40])
      const sub = Buffer.from(backing)
      Object.setPrototypeOf(sub, ShadowedBuffer.prototype)

      const copy = privateBytes(sub)
      expect(getterSpy).not.toHaveBeenCalled()
      expect(Buffer.isBuffer(copy)).toBe(true)
      expect(copy.byteOffset).toBe(0)
      expect(copy.buffer.byteLength).toBe(4)
      expect(copy.buffer).not.toBe(backing)
      expect([...copy]).toEqual([10, 20, 30, 40])

      new Uint8Array(backing).fill(0)
      expect([...copy]).toEqual([10, 20, 30, 40])
    })

    test('copies an offset view into an exact unpooled backing detached from the source slab', () => {
      const slab = new ArrayBuffer(12)
      new Uint8Array(slab).set([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])
      const view = Buffer.from(slab, 4, 3)

      const copy = privateBytes(view)
      expect(copy.byteOffset).toBe(0)
      expect(copy.buffer.byteLength).toBe(3)
      expect(copy.buffer).not.toBe(slab)
      expect([...copy]).toEqual([4, 5, 6])

      new Uint8Array(slab).fill(0)
      expect([...copy]).toEqual([4, 5, 6])
    })

    test('copies zero-length and detached Buffers as empty private Buffers', () => {
      const empty = privateBytes(Buffer.alloc(0))
      expect(Buffer.isBuffer(empty)).toBe(true)
      expect(empty.length).toBe(0)
      expect(empty.buffer.byteLength).toBe(0)

      const backing = new ArrayBuffer(4)
      const view = Buffer.from(backing)
      backing.transfer()
      const fromDetached = privateBytes(view)
      expect(Buffer.isBuffer(fromDetached)).toBe(true)
      expect(fromDetached.length).toBe(0)
      expect(fromDetached.buffer.byteLength).toBe(0)
    })

    test('returns null for nullish values, encodes strings once, converts plain Uint8Array via String, and rejects forged Buffer proxies', () => {
      expect(privateBytes(null)).toBeNull()
      expect(privateBytes(undefined)).toBeNull()

      const fromStr = privateBytes('abc')
      expect(fromStr.toString('utf8')).toBe('abc')
      expect(fromStr.buffer.byteLength).toBe(3)

      const fromU8 = privateBytes(new Uint8Array([1, 2, 3]))
      expect(fromU8.toString('utf8')).toBe('1,2,3')

      const forged = new Proxy(Buffer.from([1, 2]), {})
      expect(() => privateBytes(forged)).toThrow(TypeError)

      const forgedInt32 = new Int32Array([1, 2])
      Object.setPrototypeOf(forgedInt32, Buffer.prototype)
      expect(() => privateBytes(forgedInt32)).toThrow(TypeError)

      const hookSpy = jest.fn(() => 'converted')
      let flips = 0
      const flippingProxy = new Proxy(
        { toString: hookSpy, valueOf: hookSpy, [Symbol.toPrimitive]: hookSpy },
        {
          getPrototypeOf() {
            flips += 1
            return flips === 1 ? Buffer.prototype : Object.prototype
          },
        }
      )
      const strictNull = privateBytes.strict(null)
      const strictUndefined = privateBytes.strict(undefined)
      expect(strictNull.buffer).not.toBe(strictUndefined.buffer)
      for (const empty of [strictNull, strictUndefined]) {
        expect(Buffer.isBuffer(empty)).toBe(true)
        expect(empty.length).toBe(0)
        expect(empty.byteOffset).toBe(0)
        expect(empty.buffer.byteLength).toBe(0)
      }
      expect(privateBytes.strict('abc').toString('utf8')).toBe('abc')
      expect([...privateBytes.strict(Buffer.from([7, 8]))]).toEqual([7, 8])

      class SubBuffer extends Buffer {}
      const subBuf = Buffer.from([11, 12])
      Object.setPrototypeOf(subBuf, SubBuffer.prototype)
      expect([...privateBytes.strict(subBuf)]).toEqual([11, 12])

      const crossRealmBuf = vm.runInNewContext(
        'const bytes = new Uint8Array([13, 14]); Object.setPrototypeOf(bytes, Object.create(BufferPrototype)); bytes',
        { BufferPrototype: Buffer.prototype }
      )
      expect(crossRealmBuf.buffer instanceof ArrayBuffer).toBe(false)
      expect(Object.getPrototypeOf(crossRealmBuf)).not.toBe(Buffer.prototype)
      const copiedCrossRealm = privateBytes.strict(crossRealmBuf)
      expect(copiedCrossRealm.buffer instanceof ArrayBuffer).toBe(true)
      expect([...copiedCrossRealm]).toEqual([13, 14])
      crossRealmBuf[0] = 99
      expect([...copiedCrossRealm]).toEqual([13, 14])

      const trapSpy = jest.fn(() => {
        throw new Error('prototype trap must not run')
      })
      const trappingProto = new Proxy({}, { getPrototypeOf: trapSpy })
      const u8DirectProxy = new Uint8Array([1, 2])
      Object.setPrototypeOf(u8DirectProxy, trappingProto)
      const u8IndirectProxy = new Uint8Array([3, 4])
      Object.setPrototypeOf(u8IndirectProxy, Object.create(trappingProto))

      expect(() => privateBytes.strict(new Uint8Array([1, 2, 3]))).toThrow(TypeError)
      expect(() => privateBytes.strict(forged)).toThrow(TypeError)
      expect(() => privateBytes.strict(forgedInt32)).toThrow(TypeError)
      expect(() => privateBytes.strict(flippingProxy)).toThrow(TypeError)
      expect(() => privateBytes.strict(u8DirectProxy)).toThrow(TypeError)
      expect(() => privateBytes.strict(u8IndirectProxy)).toThrow(TypeError)
      expect(() =>
        privateBytes.strict({ toString: hookSpy, valueOf: hookSpy, [Symbol.toPrimitive]: hookSpy })
      ).toThrow(TypeError)
      expect(hookSpy).not.toHaveBeenCalled()
      expect(trapSpy).not.toHaveBeenCalled()
    })
  })
})

/**
 * @param {() => boolean} done
 * @returns {Promise<boolean>} whether `done` held within 200 turns of the event loop
 */
const settles = async (done) => {
  for (let turn = 0; turn < 200 && !done(); turn += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
  return done()
}

/**
 * A JoinGroup answer naming another member as leader.
 * @param {string} memberId
 * @param {number} generationId
 * @returns {object}
 */
const followerJoined = (memberId, generationId) => ({
  generationId,
  leaderId: 'other-leader',
  memberId,
  members: [],
  groupProtocol: 'RoundRobinAssigner',
  protocolType: 'consumer',
})

describe('Consumer > classic group protocol > a JoinGroup written after a later join began', () => {
  it('refuses its write, retriably, and keeps the membership the later join installed', async () => {
    let releaseFirst
    const firstHeld = new Promise((resolve) => (releaseFirst = resolve))
    const coordinator = {
      isConnected: () => true,
      negotiatedVersion: () => 5,
      joinGroup: jest.fn(async (_request, options) => {
        const call = coordinator.joinGroup.mock.calls.length
        if (call === 1) await firstHeld
        options.selectGroupProtocols()
        return followerJoined(`member-${call}`, call)
      }),
    }
    const protocol = buildProtocol({
      cluster: withGroupCoordinator({}, coordinator),
      assigners: [
        {
          name: 'RoundRobinAssigner',
          protocol: () => ({ name: 'RoundRobinAssigner', metadata: PROTOCOL_METADATA }),
        },
      ],
    })

    const first = protocol.join({ topicsSubscribed: TOPICS })
    const firstOutcome = first.then(
      () => 'resolved',
      (error) => error
    )
    expect(await settles(() => coordinator.joinGroup.mock.calls.length === 1)).toBe(true)
    await protocol.join({ topicsSubscribed: TOPICS })
    releaseFirst()
    const refusal = await firstOutcome

    expect(refusal).toBeInstanceOf(KafkaJSError)
    expect(refusal.retriable).toBe(true)
    expect(refusal.message).toBe('The JoinGroup attempt was superseded before it was written')
    expect(protocol.memberId).toBe('member-2')
    expect(protocol.generationId).toBe(2)
    expect(protocol.pendingJoin).toBeNull()
  })
})

describe('Consumer > classic group protocol > a MEMBER_ID_REQUIRED resend after the owned set changed', () => {
  const OWNED = [{ topic: 'topic-a', partitions: [0] }]

  /**
   * A member owning `OWNED` whose coordinator writes the first JoinGroup, runs `afterFirstWrite`,
   * answers MEMBER_ID_REQUIRED with the id `assigned` and writes the resend. Each assigner offer
   * carries the owned partitions it was asked to state, as JSON.
   * @param {() => void} afterFirstWrite
   */
  const resendAfter = (afterFirstWrite) => {
    const written = []
    const coordinator = {
      isConnected: () => true,
      negotiatedVersion: () => 5,
      joinGroup: jest.fn(async (_request, options) => {
        written.push(options.selectGroupProtocols())
        afterFirstWrite()
        options.onMemberIdRequired('assigned')
        written.push(options.selectGroupProtocols())
        return followerJoined('assigned', 1)
      }),
    }
    const offer = jest.fn(({ ownedPartitions }) => ({
      name: 'RoundRobinAssigner',
      metadata: Buffer.from(JSON.stringify(ownedPartitions)),
    }))
    const protocol = buildProtocol({
      cluster: withGroupCoordinator({}, coordinator),
      assigners: [{ name: 'RoundRobinAssigner', protocol: offer }],
    })
    protocol.setOwned(OWNED)
    const claims = () => written.map(([row]) => JSON.parse(row.metadata.toString()))
    return { protocol, offer, claims }
  }

  it('claims no partitions when the owned set was emptied after the first write', async () => {
    const { protocol, offer, claims } = resendAfter(() => protocol.withdrawOwned())

    await protocol.join({ topicsSubscribed: ['topic-a'] })

    expect(claims()).toEqual([OWNED, []])
    expect(offer).toHaveBeenCalledTimes(2)
    expect(protocol.memberId).toBe('assigned')
  })

  it('is refused unwritten, retriably, when the owned set changed to other partitions after the first write', async () => {
    const { protocol, offer, claims } = resendAfter(() =>
      protocol.setOwned([{ topic: 'topic-a', partitions: [1] }])
    )

    const refusal = await protocol.join({ topicsSubscribed: ['topic-a'] }).catch((error) => error)

    expect(refusal).toBeInstanceOf(KafkaJSError)
    expect(refusal.retriable).toBe(true)
    expect(refusal.message).toBe('The owned partitions changed before the JoinGroup was written')
    expect(claims()).toEqual([OWNED])
    expect(offer).toHaveBeenCalledTimes(1)
    expect(protocol.memberId).toBeNull()
  })
})

describe('Consumer > classic group protocol > a failed heartbeat and the current coordinator binding', () => {
  /**
   * A joined member on a scripted coordinator lookup: `send` runs the work with `sendBroker` on
   * `sendBinding`, or fails unwritten when no broker is given; `resolve` finds `resolved`.
   */
  const scriptedLookup = ({ sendBroker = null, sendBinding = null, resolved, currentBinding }) => {
    const lookup = {
      currentBinding,
      invalidate: jest.fn(() => true),
      resolve: jest.fn(async () => ({ transport: { broker: resolved } })),
      send: jest.fn(async (work) => {
        if (!sendBroker) {
          throw new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
            code: 'ECONNREFUSED',
          })
        }
        return work(sendBroker, sendBinding)
      }),
    }
    const protocol = buildProtocol({ coordinatorLookup: lookup })
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1, lastRequest: 0 })
    return { protocol, lookup }
  }

  it('keeps the coordinator another call installed when a heartbeat on the old binding loses its coordinator', async () => {
    let fail
    const old = { heartbeat: jest.fn(() => new Promise((_resolve, reject) => (fail = reject))) }
    const current = { heartbeat: jest.fn(async () => {}) }
    const oldBinding = { transport: { broker: old } }
    const { protocol, lookup } = scriptedLookup({
      sendBroker: old,
      sendBinding: oldBinding,
      resolved: current,
      currentBinding: oldBinding,
    })

    const beat = protocol.heartbeat({ interval: 0 })
    const outcome = beat.then(
      () => 'resolved',
      (error) => error
    )
    expect(await settles(() => old.heartbeat.mock.calls.length === 1)).toBe(true)
    await protocol.connect()
    expect(protocol.coordinator).toBe(current)
    fail(createErrorFromCode(16))

    expect(await outcome).toMatchObject({ type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 })
    expect(lookup.invalidate).toHaveBeenCalledWith(oldBinding, expect.anything())
    expect(protocol.coordinatorUnknown).toBe(true)
    expect(protocol.coordinator).toBe(current)
  })

  it('keeps the coordinator known when a heartbeat fails unwritten while a binding is current', async () => {
    const current = { heartbeat: jest.fn(async () => {}) }
    const { protocol, lookup } = scriptedLookup({
      resolved: current,
      currentBinding: { transport: { broker: current } },
    })
    await protocol.connect()

    await expect(protocol.heartbeat({ interval: 0 })).rejects.toThrow(KafkaJSConnectionError)

    expect(lookup.invalidate).not.toHaveBeenCalled()
    expect(protocol.coordinatorUnknown).toBe(false)
    expect(protocol.coordinator).toBe(current)
    expect(current.heartbeat).not.toHaveBeenCalled()
  })
})

describe('Consumer > classic group protocol > a repeated SyncGroup', () => {
  it('looks the coordinator up again after the coordinator it was sent to is lost', async () => {
    const old = {
      syncGroup: jest.fn(async () => Promise.reject(createErrorFromCode(16))),
      isConnected: () => true,
    }
    const current = {
      syncGroup: jest.fn(async () => ({ memberAssignment: MEMBER_ASSIGNMENT })),
      isConnected: () => true,
    }
    const found = [old, current]
    const cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => found.shift() ?? current),
    })
    const protocol = buildProtocol({ cluster })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })

    await expect(protocol.syncAgain({ round: realRound() })).rejects.toMatchObject({
      type: 'NOT_COORDINATOR_FOR_GROUP',
      code: 16,
    })
    expect(protocol.coordinatorUnknown).toBe(true)
    const answer = await protocol.syncAgain({ round: realRound() })

    expect(answer.assignment).toEqual({ 'golden-topic-a': [0, 1], 'golden-topic-b': [0] })
    expect(answer.unionSnapshot).toBeNull()
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(current.syncGroup).toHaveBeenCalledWith(
      expect.objectContaining({ memberId: 'seam-member', generationId: 1, groupAssignment: [] }),
      expect.any(Object)
    )
    expect(protocol.coordinatorUnknown).toBe(false)
  })

  it('throws a failure of its logger instead of reporting the assignment as refused', async () => {
    const failure = new Error('logger failed')
    const logger = newLogger()
    logger.warn = () => {
      throw failure
    }
    const coordinator = {
      syncGroup: jest.fn(async () => ({
        memberAssignment: encodeRows([{ topic: 'topic-a', partitions: [0, 0] }]),
      })),
      isConnected: () => true,
    }
    const protocol = buildProtocol({ cluster: withGroupCoordinator({}, coordinator), logger })
    await protocol.connect()
    Object.assign(protocol, { memberId: 'seam-member', generationId: 1 })

    await expect(protocol.syncAgain({ round: realRound() })).rejects.toBe(failure)
  })
})
