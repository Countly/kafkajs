const { Kafka } = require('../../../index')
const Cluster = require('../../cluster')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const CoordinatorLookup = require('../coordinatorLookup')
const ClassicGroupProtocol = require('../groupProtocol/classic')
const ConsumerGroupProtocol = require('../groupProtocol/consumer')
const ManualGroupProtocol = require('../groupProtocol/manual')
const OffsetManager = require('../offsetManager')
const CommittedOffsetReader = require('../committedOffsets')
const GroupOwnership = require('../groupOwnership')
const { ConsumerOperation } = require('../groupProtocol/interface')
const { roundRobin } = require('../assigners')
const {
  createScriptedCluster,
  groupScript,
  consumerProtocolScript,
} = require('../../../testHelpers/scriptedCluster')
const { TOPIC, TOPIC_ID } = require('./fixtures/fetchHarness')
const { newLogger } = require('testHelpers')

const GROUP = 'lease-group'
const NOT_COORDINATOR = 16
const UNKNOWN_MEMBER_ID = 25
const GROUP_AUTHORIZATION_FAILED = 30
const MEMBER_ID_REQUIRED = 79

const NODES = [
  { id: 1, host: '127.0.0.1', port: 9092 },
  { id: 2, host: '127.0.0.1', port: 9093 },
  { id: 101, host: '127.0.0.1', port: 19092 },
]

const settle = async (predicate, label, limitMs = 30000) => {
  for (let spent = 0; spent <= limitMs; spent += 10) {
    if (predicate()) return
    await jest.advanceTimersByTimeAsync(10)
  }
  throw new Error(`Did not settle: ${label}`)
}

const drive = async (promise, label, limitMs = 30000) => {
  let outcome = null
  const watched = Promise.resolve(promise).then(
    (value) => {
      outcome = { ok: true, value }
    },
    (error) => {
      outcome = { ok: false, error }
    }
  )
  await settle(() => outcome !== null, label, limitMs)
  await watched
  if (!outcome.ok) throw outcome.error
  return outcome.value
}

const createTestCluster = ({
  scripted,
  retry = { retries: 2, initialRetryTime: 10, maxRetryTime: 20 },
  requestTimeout = 1000,
}) =>
  new Cluster({
    brokers: ['127.0.0.1:9092'],
    clientId: 'membership-lease-test',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout: 2000,
    authenticationTimeout: 2000,
    requestTimeout,
    enforceRequestTimeout: true,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 5,
    isolationLevel: 0,
    retry,
    ssl: null,
    sasl: null,
  })

const answerOrdinaryMetadata = (scripted) =>
  scripted.answer('Metadata', () => ({
    brokers: [
      { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
      { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
    ],
    controllerId: 1,
    topics: [
      {
        errorCode: 0,
        name: TOPIC,
        topicId: TOPIC_ID,
        isInternal: false,
        partitions: [
          {
            errorCode: 0,
            partitionIndex: 0,
            leaderId: 1,
            leaderEpoch: 1,
            replicaNodes: [1],
            isrNodes: [1],
            offlineReplicas: [],
          },
        ],
      },
    ],
  }))

const coordinatorAnswer = (key, destination) => ({
  coordinators: [
    {
      key,
      nodeId: destination.nodeId,
      host: destination.host,
      port: destination.port,
      errorCode: 0,
      errorMessage: null,
    },
  ],
})

const createRound = (fence = new Generation()) => ({
  fence,
  guard: fence.guard,
  roundDeadlineAt: performance.now() + 30000,
  allowAutoTopicCreation: false,
  wait: (action) => fence.wait(action()),
})

describe('Consumer > coordinator membership lease', () => {
  const clusters = []
  const consumers = []

  afterEach(async () => {
    for (const consumer of consumers.splice(0)) {
      await drive(
        consumer.disconnect({ timeout: 0 }).catch(() => {}),
        'consumer cleanup'
      ).catch(() => {})
    }
    for (const cluster of clusters.splice(0)) {
      await drive(
        cluster.disconnect({ drainTimeout: 0 }).catch(() => {}),
        'cluster cleanup'
      ).catch(() => {})
    }
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  test('Cancelling a lookup waiter preserves the membership lease and final Leave/commit', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    answerOrdinaryMetadata(scripted)
    const destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const emitter = new InstrumentationEventEmitter()
    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const protocol = new ClassicGroupProtocol({
      cluster,
      groupId: GROUP,
      sessionTimeout: 10000,
      rebalanceTimeout: 10000,
      heartbeatInterval: 100,
      assigners: [roundRobin({ cluster })],
      coordinatorLookup: lookup,
      instrumentationEmitter: emitter,
      logger: newLogger(),
    })

    // Hold the initial FindCoordinator so we can cancel one waiter while another stays active.
    const heldFind = scripted.schedule.hold({ api: 'FindCoordinator' })
    const cancelledController = new AbortController()
    const cancelledWaiter = lookup
      .resolve({ signal: cancelledController.signal })
      .catch((error) => error)
    const joinRound = createRound()
    const joining = protocol.rebalance({
      topics: [TOPIC],
      topicsSubscribed: [TOPIC],
      beforeSync: () => {},
      round: joinRound,
    })

    await settle(() => heldFind.call != null, 'held FindCoordinator')

    // Cancel the individual waiter: it must reject without releasing the membership's lease.
    cancelledController.abort(new Error('waiter cancelled'))
    const cancelledError = await drive(cancelledWaiter, 'cancelled waiter rejection')
    expect(cancelledError.message).toBe('waiter cancelled')
    expect(lookup.lease?.active).toBe(true)
    expect(cluster.coordinatorRegistry.slots.size).toBe(1)

    heldFind.release()
    await drive(joining, 'classic rebalance')
    expect(cluster.coordinatorRegistry.slots.size).toBe(1)
    expect(cluster.coordinatorRegistry.transports.size).toBe(1)

    // Cancelling another waiter while bound also preserves the lease and active transport.
    const waiterFence = new ConsumerOperation()
    const cancelledAfterBind = lookup.resolve({ force: true, fence: waiterFence }).catch((e) => e)
    waiterFence.retire(new Error('caller deadline expired'))
    expect((await drive(cancelledAfterBind, 'fenced waiter cancel')).message).toBe(
      'caller deadline expired'
    )
    expect(lookup.lease?.active).toBe(true)
    expect(cluster.coordinatorRegistry.slots.size).toBe(1)

    // Authorized final OffsetCommit + LeaveGroup succeed on the membership's coordinator lease.
    const offsetManager = new OffsetManager({
      cluster,
      coordinator: protocol.coordinator,
      coordinatorLookup: lookup,
      memberAssignment: { [TOPIC]: [0] },
      autoCommit: false,
      autoCommitInterval: null,
      autoCommitThreshold: null,
      topicConfigurations: { [TOPIC]: { fromBeginning: true } },
      instrumentationEmitter: emitter,
      groupId: GROUP,
      generationId: protocol.generationId,
      memberId: protocol.memberId,
      logger: newLogger(),
    })
    offsetManager.resolveOffset({ topic: TOPIC, partition: 0, offset: '5' })

    const stopOp = new ConsumerOperation()
    lookup.releaseUnfenced(new Error('stopping'))
    await drive(
      offsetManager.commitOffsets({}, { fence: stopOp, guard: stopOp.guard }),
      'final commit'
    )
    await drive(protocol.leave({ operation: stopOp }), 'final LeaveGroup')
    stopOp.finish()

    const commits = scripted.requests().filter(({ api }) => api === 'OffsetCommit')
    const leaves = scripted.requests().filter(({ api }) => api === 'LeaveGroup')
    expect(commits).toHaveLength(1)
    expect(commits[0].node).toBe(1)
    expect(leaves).toHaveLength(1)
    expect(leaves[0].node).toBe(1)

    // Final release drops the slot and retires the coordinator transport cleanly.
    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Stale failure after rebind cannot invalidate the next heartbeat', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    answerOrdinaryMetadata(scripted)
    let destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const protocol = new ClassicGroupProtocol({
      cluster,
      groupId: GROUP,
      sessionTimeout: 10000,
      rebalanceTimeout: 10000,
      heartbeatInterval: 50,
      assigners: [roundRobin({ cluster })],
      coordinatorLookup: lookup,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
    })

    await drive(
      protocol.rebalance({
        topics: [TOPIC],
        topicsSubscribed: [TOPIC],
        beforeSync: () => {},
        round: createRound(),
      }),
      'initial join'
    )
    expect(lookup.currentBinding?.port).toBe(9092)

    // Hold a heartbeat on old binding A (port 9092, scripted node 1).
    const heldOldHeartbeat = scripted.schedule.hold({ api: 'Heartbeat', node: 1 })
    await jest.advanceTimersByTimeAsync(100)
    const oldHeartbeat = protocol.heartbeat({ interval: 50 }).catch((error) => error)
    await settle(() => heldOldHeartbeat.call != null, 'held old heartbeat')

    // Coordinator moves to port 19092 (scripted node 101) and rebinds the membership lease.
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    const bindingB = await drive(lookup.resolve({ force: true }), 'rebind to port 19092')
    expect(bindingB.port).toBe(19092)
    expect(lookup.currentBinding).toBe(bindingB)

    const findsAfterRebind = scripted
      .requests()
      .filter(({ api }) => api === 'FindCoordinator').length

    // Release the held heartbeat on old port 9092 with NOT_COORDINATOR: it must NOT invalidate B.
    heldOldHeartbeat.release({ throttleTime: 0, errorCode: NOT_COORDINATOR })
    const staleFailure = await drive(oldHeartbeat, 'stale heartbeat failure')
    expect(staleFailure.code).toBe(NOT_COORDINATOR)
    expect(lookup.currentBinding).toBe(bindingB)
    expect(protocol.coordinatorUnknown).toBe(false)

    // The next heartbeat writes and succeeds directly on port 19092 with zero extra discovery.
    await jest.advanceTimersByTimeAsync(100)
    await drive(protocol.heartbeat({ interval: 50 }), 'next heartbeat on port 19092')

    const findsAfterNextHeartbeat = scripted
      .requests()
      .filter(({ api }) => api === 'FindCoordinator').length
    expect(findsAfterNextHeartbeat).toBe(findsAfterRebind)

    const heartbeatsOnNewPort = scripted
      .requests()
      .filter(({ api, node }) => api === 'Heartbeat' && node === 101)
    expect(heartbeatsOnNewPort).toHaveLength(1)

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Classic empty-ID rejoin and assigned-ID retry after SyncGroup timeout and UNKNOWN_MEMBER_ID across coordinator movement', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    answerOrdinaryMetadata(scripted)
    let destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )

    let movedJoinStage = 0
    scripted.answer(
      'JoinGroup',
      ({ memberId, protocolType, groupProtocols: [protocol] }, record) => {
        if (record.node === 1) {
          return {
            protocolType,
            memberId: 'member-old',
            generationId: 1,
            leaderId: 'member-old',
            groupProtocol: protocol.name,
            members: [
              { memberId: 'member-old', groupInstanceId: null, memberMetadata: protocol.metadata },
            ],
          }
        }
        // On moved coordinator (node 101, port 19092):
        // 1st attempt with old memberId -> UNKNOWN_MEMBER_ID
        // 2nd attempt with empty memberId -> MEMBER_ID_REQUIRED assigning 'member-new'
        // 3rd attempt with assigned 'member-new' -> succeeds
        movedJoinStage += 1
        if (movedJoinStage === 1) {
          return { errorCode: UNKNOWN_MEMBER_ID, memberId }
        }
        if (movedJoinStage === 2) {
          return { errorCode: MEMBER_ID_REQUIRED, memberId: 'member-new' }
        }
        return {
          protocolType,
          memberId: 'member-new',
          generationId: 2,
          leaderId: 'member-new',
          groupProtocol: protocol.name,
          members: [
            { memberId: 'member-new', groupInstanceId: null, memberMetadata: protocol.metadata },
          ],
        }
      }
    )

    const cluster = createTestCluster({ scripted, requestTimeout: 1000 })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const protocol = new ClassicGroupProtocol({
      cluster,
      groupId: GROUP,
      sessionTimeout: 500,
      rebalanceTimeout: 500,
      heartbeatInterval: 100,
      assigners: [roundRobin({ cluster })],
      coordinatorLookup: lookup,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
    })

    // Hold SyncGroup on port 9092 until its request timeout fires while coordinator moves to 19092.
    const heldSync = scripted.schedule.hold({ api: 'SyncGroup', node: 1 })
    const firstRebalance = protocol
      .rebalance({
        topics: [TOPIC],
        topicsSubscribed: [TOPIC],
        beforeSync: () => {},
        round: createRound(),
      })
      .catch((error) => error)

    await settle(() => heldSync.call != null, 'held SyncGroup on old port')
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }

    const syncError = await drive(firstRebalance, 'SyncGroup timeout', 15000)
    expect(syncError.name).toBe('KafkaJSRequestTimeoutError')
    expect(lookup.currentBinding).toBeNull()
    heldSync.release()

    // Retry rebalance: rediscovers port 19092, gets UNKNOWN_MEMBER_ID for old id.
    const unknownMemberError = await drive(
      protocol
        .rebalance({
          topics: [TOPIC],
          topicsSubscribed: [TOPIC],
          beforeSync: () => {},
          round: createRound(),
        })
        .catch((error) => error),
      'UNKNOWN_MEMBER_ID on moved coordinator'
    )
    expect(unknownMemberError.code).toBe(UNKNOWN_MEMBER_ID)
    expect(lookup.currentBinding?.port).toBe(19092)

    // Forget memberId -> empty-ID JoinGroup -> MEMBER_ID_REQUIRED -> assigned-ID retry -> SyncGroup!
    protocol.forgetMemberId()
    const applied = await drive(
      protocol.rebalance({
        topics: [TOPIC],
        topicsSubscribed: [TOPIC],
        beforeSync: () => {},
        round: createRound(),
      }),
      'empty-ID rejoin and assigned-ID retry on moved coordinator'
    )

    expect(applied.assignment).toEqual({ [TOPIC]: [0] })
    expect(protocol.memberId).toBe('member-new')
    expect(protocol.generationId).toBe(2)

    const movedJoins = scripted
      .requests()
      .filter(({ api, node }) => api === 'JoinGroup' && node === 101)
    expect(movedJoins.map(({ fields }) => fields.memberId)).toEqual([
      'member-old',
      '',
      'member-new',
    ])
    const movedSyncs = scripted
      .requests()
      .filter(({ api, node }) => api === 'SyncGroup' && node === 101)
    expect(movedSyncs).toHaveLength(1)
    expect(movedSyncs[0].fields.memberId).toBe('member-new')

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Two same-membership moved heartbeats succeed on classic protocol after coordinator port move', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    answerOrdinaryMetadata(scripted)
    let destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )
    scripted.answer('Heartbeat', (_fields, record) =>
      record.node === 1
        ? { throttleTime: 0, errorCode: NOT_COORDINATOR }
        : { throttleTime: 0, errorCode: 0 }
    )

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const protocol = new ClassicGroupProtocol({
      cluster,
      groupId: GROUP,
      sessionTimeout: 10000,
      rebalanceTimeout: 10000,
      heartbeatInterval: 50,
      assigners: [roundRobin({ cluster })],
      coordinatorLookup: lookup,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
    })

    await drive(
      protocol.rebalance({
        topics: [TOPIC],
        topicsSubscribed: [TOPIC],
        beforeSync: () => {},
        round: createRound(),
      }),
      'classic join on port 9092'
    )
    const joinCountBefore = protocol.joinCount
    const memberIdBefore = protocol.memberId
    const generationBefore = protocol.generationId

    // Coordinator moves port 9092 -> 19092; old port answers NOT_COORDINATOR.
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    await jest.advanceTimersByTimeAsync(100)
    await expect(
      drive(protocol.heartbeat({ interval: 50 }), 'moved heartbeat failure')
    ).rejects.toMatchObject({
      code: NOT_COORDINATOR,
    })

    // Two consecutive heartbeats succeed on port 19092 without dropping membership.
    await jest.advanceTimersByTimeAsync(100)
    await drive(protocol.heartbeat({ interval: 50 }), 'first moved classic heartbeat')
    await jest.advanceTimersByTimeAsync(100)
    await drive(protocol.heartbeat({ interval: 50 }), 'second moved classic heartbeat')

    expect(protocol.joinCount).toBe(joinCountBefore)
    expect(protocol.memberId).toBe(memberIdBefore)
    expect(protocol.generationId).toBe(generationBefore)
    expect(cluster.coordinatorRegistry.transports.size).toBe(1)
    expect(lookup.currentBinding?.port).toBe(19092)
    expect(
      scripted.requests().filter(({ api, node }) => api === 'Heartbeat' && node === 101)
    ).toHaveLength(2)

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Two same-membership moved heartbeats succeed on consumer protocol after coordinator port move', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = consumerProtocolScript(
      createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
      { coordinator: 1, batches: 0, heartbeatIntervalMs: 50 }
    )
    answerOrdinaryMetadata(scripted)
    let destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )

    let oldPortMoved = false
    scripted.answer('ConsumerGroupHeartbeat', ({ memberId, memberEpoch }, record) => {
      if (record.node === 1 && oldPortMoved) {
        return { errorCode: NOT_COORDINATOR, memberId, memberEpoch: 0, heartbeatIntervalMs: 50 }
      }
      return {
        memberId,
        memberEpoch: memberEpoch === 0 ? 1 : memberEpoch,
        heartbeatIntervalMs: 50,
        assignment:
          memberEpoch === 0 ? { topicPartitions: [{ topicId: TOPIC_ID, partitions: [0] }] } : null,
      }
    })

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const ownership = new GroupOwnership()
    const protocol = new ConsumerGroupProtocol({
      cluster,
      groupId: GROUP,
      rebalanceTimeout: 10000,
      topics: [TOPIC],
      ownership,
      coordinatorLookup: lookup,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
    })

    // Initial join heartbeat on port 9092.
    protocol.transitionTo('JOINING')
    await drive(protocol.sendHeartbeat({ sendAllFields: true }), 'consumer protocol join heartbeat')
    expect(protocol.memberEpoch).toBe(1)
    const joinCountBefore = protocol.joinCount
    const memberIdBefore = protocol.memberId

    // Coordinator moves port 9092 -> 19092; old port answers NOT_COORDINATOR.
    oldPortMoved = true
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    await expect(
      drive(protocol.sendHeartbeat({ sendAllFields: false }), 'NOT_COORDINATOR on old port')
    ).rejects.toMatchObject({ code: NOT_COORDINATOR })

    // Two consecutive ConsumerGroupHeartbeats succeed on port 19092 with same membership.
    await drive(protocol.sendHeartbeat({ sendAllFields: false }), 'first moved consumer heartbeat')
    await drive(protocol.sendHeartbeat({ sendAllFields: false }), 'second moved consumer heartbeat')

    expect(protocol.joinCount).toBe(joinCountBefore)
    expect(protocol.memberId).toBe(memberIdBefore)
    expect(protocol.memberEpoch).toBe(1)
    expect(cluster.coordinatorRegistry.transports.size).toBe(1)
    expect(lookup.currentBinding?.port).toBe(19092)
    expect(
      scripted
        .requests()
        .filter(({ api, node }) => api === 'ConsumerGroupHeartbeat' && node === 101)
    ).toHaveLength(2)

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Consumer stop and restart release the previous membership lease after authorized final work', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 1,
    })
    answerOrdinaryMetadata(scripted)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    const kafka = new Kafka(
      scripted.kafkaOptions({
        brokers: ['127.0.0.1:9092'],
        retry: { retries: 1, initialRetryTime: 10, maxRetryTime: 20 },
      })
    )
    const consumer = kafka.consumer({
      groupId: GROUP,
      heartbeatInterval: 200,
      maxWaitTimeInMs: 20,
    })
    consumers.push(consumer)

    await drive(consumer.connect(), 'consumer connect')
    await drive(consumer.subscribe({ topic: TOPIC, fromBeginning: true }), 'consumer subscribe')

    let handled = 0
    await drive(
      consumer.run({
        autoCommit: true,
        autoCommitInterval: 60000,
        eachMessage: async () => {
          handled += 1
        },
      }),
      'first consumer run'
    )
    await settle(() => handled > 0, 'first run message handled')

    // Stop commits final offsets, sends LeaveGroup, and releases the membership lease.
    await drive(consumer.stop(), 'first consumer stop')
    expect(
      scripted.requests().filter(({ api }) => api === 'OffsetCommit').length
    ).toBeGreaterThanOrEqual(1)
    expect(scripted.requests().filter(({ api }) => api === 'LeaveGroup')).toHaveLength(1)

    // Restarting acquires a fresh membership lease cleanly, and disconnecting releases everything.
    await drive(
      consumer.run({
        autoCommit: false,
        eachMessage: async () => {},
      }),
      'restarted consumer run'
    )
    await drive(consumer.disconnect(), 'consumer disconnect')
    expect(scripted.requests().filter(({ api }) => api === 'LeaveGroup')).toHaveLength(2)
    consumers.pop()
  })

  test('Manual assignment acquires its group lease lazily, reuses it across offset calls, and releases on stop; standalone committedOffsets releases in finally on success and error', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
      committed: { 0: '42' },
    })
    answerOrdinaryMetadata(scripted)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    // 1. Manual protocol: no lease or coordinator transport until offset work runs.
    const manualLookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const manual = new ManualGroupProtocol({
      cluster,
      groupId: GROUP,
      coordinatorLookup: manualLookup,
      topicPartitions: [{ topic: TOPIC, partitions: [0] }],
      runIdentity: { isCurrent: () => true },
    })
    await drive(manual.connect(), 'manual connect')
    await drive(manual.rebalance(), 'manual local rebalance')
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
    expect(scripted.requests().filter(({ api }) => api === 'FindCoordinator')).toHaveLength(0)

    const offsetManager = new OffsetManager({
      cluster,
      coordinator: null,
      coordinatorLookup: manualLookup,
      memberAssignment: { [TOPIC]: [0] },
      autoCommit: false,
      autoCommitInterval: null,
      autoCommitThreshold: null,
      topicConfigurations: { [TOPIC]: { fromBeginning: true } },
      instrumentationEmitter: new InstrumentationEventEmitter(),
      groupId: GROUP,
      generationId: -1,
      memberId: '',
      membershipProtocol: 'manual',
      logger: newLogger(),
    })

    // First offset fetch lazily acquires one lease and one coordinator transport.
    await drive(offsetManager.resolveOffsets(), 'manual offset fetch')
    expect(cluster.coordinatorRegistry.slots.size).toBe(1)
    expect(cluster.coordinatorRegistry.transports.size).toBe(1)
    expect(scripted.requests().filter(({ api }) => api === 'FindCoordinator')).toHaveLength(1)

    // Subsequent offset commit reuses the same lease with zero extra discovery.
    await drive(
      offsetManager.commitOffsets({
        topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '43' }] }],
      }),
      'manual offset commit'
    )
    expect(scripted.requests().filter(({ api }) => api === 'FindCoordinator')).toHaveLength(1)
    expect(cluster.coordinatorRegistry.slots.size).toBe(1)

    // Manual leave releases the lease and drops the slot and transport cleanly.
    await drive(manual.leave(), 'manual leave')
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)

    // 2. Standalone CommittedOffsetReader: releases one-shot lease in finally on success and error.
    const reader = new CommittedOffsetReader({
      cluster,
      groupId: 'standalone-group',
      retry: { retries: 0 },
    })
    const rows = await drive(
      reader.read([{ topic: TOPIC, partition: 0 }]),
      'standalone committed read'
    )
    expect(rows).toEqual([{ topic: TOPIC, partition: 0, offset: '42', metadata: null }])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)

    scripted.schedule.once(
      { api: 'OffsetFetch' },
      {
        groupId: 'standalone-group',
        errorCode: GROUP_AUTHORIZATION_FAILED,
        topics: [
          {
            topic: TOPIC,
            partitions: [
              { partition: 0, offset: '-1', leaderEpoch: -1, metadata: null, errorCode: 0 },
            ],
          },
        ],
      }
    )
    await expect(
      drive(reader.read([{ topic: TOPIC, partition: 0 }]), 'standalone committed read failure')
    ).rejects.toMatchObject({ code: GROUP_AUTHORIZATION_FAILED })
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })
})
