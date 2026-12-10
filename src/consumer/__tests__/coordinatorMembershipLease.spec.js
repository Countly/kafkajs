const { Kafka } = require('../../../index')
const Cluster = require('../../cluster')
const CoordinatorRegistry = require('../../cluster/coordinatorRegistry')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const RequestQueue = require('../../network/requestQueue')
const apiKeys = require('../../protocol/requests/apiKeys')
const { KafkaJSDeliveryTimeout } = require('../../errors')
const ConsumerGroup = require('../consumerGroup')
const CoordinatorLookup = require('../coordinatorLookup')
const ClassicGroupProtocol = require('../groupProtocol/classic')
const ConsumerGroupProtocol = require('../groupProtocol/consumer')
const ManualGroupProtocol = require('../groupProtocol/manual')
const OffsetManager = require('../offsetManager')
const CommittedOffsetReader = require('../committedOffsets')
const GroupOwnership = require('../groupOwnership')
const { roundRobin } = require('../assigners')
const {
  createScriptedCluster,
  groupScript,
  consumerProtocolScript,
} = require('../../../testHelpers/scriptedCluster')
const { TOPIC, TOPIC_ID, prepareRecordBatches } = require('./fixtures/fetchHarness')
const { newLogger } = require('testHelpers')

const GROUP = 'lease-group'
const COORDINATOR_LOAD_IN_PROGRESS = 14
const COORDINATOR_NOT_AVAILABLE = 15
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
        topicAuthorizedOperations: -2147483648,
        partitions: [
          {
            errorCode: 0,
            partitionIndex: 0,
            leaderId: 1,
            leaderEpoch: 1,
            replicas: [1],
            isr: [1],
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
  const scriptedClusters = []
  const brokerAnswerTimers = new Set()
  let fakeTimersActive = false

  const enableFakeTimers = () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate'] })
    fakeTimersActive = true
  }

  beforeAll(() => prepareRecordBatches())

  afterEach(async () => {
    const failures = []
    try {
      for (const consumer of consumers.splice(0)) {
        try {
          await drive(consumer.disconnect({ timeout: 0 }), 'consumer cleanup')
        } catch (error) {
          failures.push(error)
        }
      }
      for (const cluster of clusters.splice(0)) {
        try {
          await drive(cluster.disconnect({ drainTimeout: 0 }), 'cluster cleanup')
        } catch (error) {
          failures.push(error)
        }
      }
      for (const timer of brokerAnswerTimers) {
        clearTimeout(timer)
      }
      brokerAnswerTimers.clear()
      if (fakeTimersActive) {
        await jest.advanceTimersByTimeAsync(0)
      }
      for (const scripted of scriptedClusters.splice(0)) {
        try {
          scripted.assertClean()
          expect(scripted.sockets().every((socket) => socket.destroyed)).toBe(true)
        } catch (error) {
          failures.push(error)
        }
      }
      if (fakeTimersActive) {
        try {
          expect(jest.getTimerCount()).toBe(0)
        } catch (error) {
          failures.push(error)
        }
      }
    } finally {
      fakeTimersActive = false
      jest.restoreAllMocks()
      jest.useRealTimers()
    }
    if (failures.length > 0) {
      throw failures[0]
    }
  })

  test('Cancelling a lookup waiter preserves the membership lease and final Leave/commit', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 1,
      brokerAnswerTimers,
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    const destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )

    let registry = null
    let membershipLease = null
    const originalAcquire = CoordinatorRegistry.prototype.acquireLease
    jest.spyOn(CoordinatorRegistry.prototype, 'acquireLease').mockImplementation(function (args) {
      registry = this
      const lease = originalAcquire.call(this, args)
      membershipLease ??= lease
      return lease
    })

    const kafka = new Kafka(
      scripted.kafkaOptions({
        brokers: ['127.0.0.1:9092'],
        retry: { retries: 1, initialRetryTime: 10, maxRetryTime: 20, maxTotalTime: 150 },
      })
    )
    const consumer = kafka.consumer({
      groupId: GROUP,
      heartbeatInterval: 5000,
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
      'consumer run'
    )
    await settle(() => handled > 0, 'first message handled')
    expect(membershipLease?.active).toBe(true)
    expect(registry.slots.size).toBe(1)

    // Invalidate the current binding via a real NOT_COORDINATOR on OffsetFetch, then hold the
    // rediscovery FindCoordinator while a bounded public committed() read expires at maxTotalTime.
    scripted.schedule.once(
      { api: 'OffsetFetch' },
      {
        groupId: GROUP,
        errorCode: NOT_COORDINATOR,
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
    const heldFind = scripted.schedule.hold({ api: 'FindCoordinator' })
    const timedOutRead = consumer
      .committed([{ topic: TOPIC, partition: 0 }])
      .catch((error) => error)

    await settle(() => heldFind.call != null, 'held FindCoordinator after NOT_COORDINATOR')

    // Let the caller's real maxTotalTime deadline expire without touching the membership's lease.
    const expiredError = await drive(timedOutRead, 'bounded committed read deadline expiry')
    expect(expiredError).toBeInstanceOf(KafkaJSDeliveryTimeout)
    expect(membershipLease.active).toBe(true)
    expect(registry.slots.size).toBe(1)

    // Release the held discovery and stop the consumer: stop's own authorized final OffsetCommit
    // and LeaveGroup run in order on the surviving membership lease before release.
    heldFind.release()
    const requestsBeforeStop = scripted.requests().length
    let stopRequestsAtRelease = null
    const originalRelease = CoordinatorRegistry.prototype.releaseLease
    jest.spyOn(CoordinatorRegistry.prototype, 'releaseLease').mockImplementation(function (lease) {
      if (lease === membershipLease && lease.active) {
        stopRequestsAtRelease = scripted
          .requests()
          .slice(requestsBeforeStop)
          .map(({ api }) => api)
      }
      return originalRelease.call(this, lease)
    })
    await drive(consumer.stop(), 'consumer stop with authorized final work')

    expect(stopRequestsAtRelease).not.toBeNull()
    const stopCommitIdx = stopRequestsAtRelease.lastIndexOf('OffsetCommit')
    const stopLeaveIdx = stopRequestsAtRelease.lastIndexOf('LeaveGroup')
    expect(stopCommitIdx).toBeGreaterThan(-1)
    expect(stopLeaveIdx).toBeGreaterThan(stopCommitIdx)
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
    expect(membershipLease.active).toBe(false)

    await drive(consumer.disconnect(), 'consumer disconnect')
    consumers.pop()
  })

  test('Stale failure after rebind cannot invalidate the next heartbeat', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    scriptedClusters.push(scripted)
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
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    scriptedClusters.push(scripted)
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

    const cluster = createTestCluster({ scripted, requestTimeout: 500 })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const originalCreateSocketRequest = RequestQueue.prototype.createSocketRequest
    let shortenedSyncTimeout = false
    jest
      .spyOn(RequestQueue.prototype, 'createSocketRequest')
      .mockImplementation(function (pushedRequest) {
        if (!shortenedSyncTimeout && pushedRequest.entry?.apiKey === apiKeys.SyncGroup) {
          shortenedSyncTimeout = true
          return originalCreateSocketRequest.call(this, {
            ...pushedRequest,
            requestTimeout: 500,
          })
        }
        return originalCreateSocketRequest.call(this, pushedRequest)
      })

    const consumerGroup = new ConsumerGroup({
      cluster,
      groupId: GROUP,
      topics: [TOPIC],
      topicConfigurations: { [TOPIC]: { fromBeginning: true } },
      sessionTimeout: 5000,
      rebalanceTimeout: 5000,
      heartbeatInterval: 100,
      assigners: [roundRobin({ cluster })],
      retry: { retries: 5, initialRetryTime: 10, maxRetryTime: 20 },
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
      maxBytesPerPartition: 1048576,
      minBytes: 1,
      maxBytes: 10485760,
      maxWaitTimeInMs: 50,
      isolationLevel: 0,
    })

    // Hold SyncGroup on port 9092 until its shortened request timeout fires (with round budget
    // remaining) while coordinator moves to 19092. ConsumerGroup#joinAndSync automatically rides
    // out the timeout, rediscovers 19092, forgets the unknown memberId, retries empty-ID ->
    // MEMBER_ID_REQUIRED -> assigned-ID, and syncs.
    const heldSync = scripted.schedule.hold({ api: 'SyncGroup', node: 1 })
    const joined = consumerGroup.joinAndSync()

    await settle(() => heldSync.call != null, 'held SyncGroup on old port')
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }

    const applied = await drive(joined, 'automatic ConsumerGroup joinAndSync recovery', 15000)
    heldSync.release()

    expect(shortenedSyncTimeout).toBe(true)

    expect(applied.assignment).toEqual({ [TOPIC]: [0] })
    expect(consumerGroup.memberId).toBe('member-new')
    expect(consumerGroup.generationId).toBe(2)
    expect(consumerGroup.coordinatorLookup.currentBinding?.port).toBe(19092)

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

    consumerGroup.releaseCoordinatorLease()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Two same-membership moved heartbeats succeed on classic protocol after coordinator port move', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    scriptedClusters.push(scripted)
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
    enableFakeTimers()
    const scripted = consumerProtocolScript(
      createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
      { coordinator: 1, batches: 0, heartbeatIntervalMs: 50 }
    )
    scriptedClusters.push(scripted)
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

  test('A consumer-protocol heartbeat discovers its coordinator with FindCoordinator retries no more than the heartbeat backoff cap apart', async () => {
    enableFakeTimers()
    const scripted = consumerProtocolScript(
      createScriptedCluster({ nodes: [NODES[0]], profile: 'consumer' }),
      { coordinator: 1, batches: 0, heartbeatIntervalMs: 50 }
    )
    scriptedClusters.push(scripted)
    const askedAt = []
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      askedAt.push(Date.now())
      const available = askedAt.length > 4
      return {
        coordinators: [
          {
            key: coordinatorKeys[0],
            nodeId: available ? 1 : -1,
            host: available ? '127.0.0.1' : '',
            port: available ? 9092 : -1,
            errorCode: available ? 0 : COORDINATOR_NOT_AVAILABLE,
            errorMessage: null,
          },
        ],
      }
    })
    const retry = {
      retries: 6,
      initialRetryTime: 300,
      maxRetryTime: 30000,
      factor: 0,
      multiplier: 2,
    }
    const cluster = createTestCluster({ scripted, retry })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    const lookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const protocol = new ConsumerGroupProtocol({
      cluster,
      groupId: GROUP,
      rebalanceTimeout: 10000,
      topics: [TOPIC],
      ownership: new GroupOwnership(),
      coordinatorLookup: lookup,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
      retry,
    })
    expect(protocol.backoff.maxRetryTime).toBe(1000)

    protocol.transitionTo('JOINING')
    await drive(protocol.sendHeartbeat({ sendAllFields: true }), 'join heartbeat after discovery')

    expect(protocol.memberEpoch).toBe(1)
    expect(askedAt).toHaveLength(5)
    const gaps = askedAt.slice(1).map((at, i) => at - askedAt[i])
    expect(gaps[0]).toBeGreaterThanOrEqual(300)
    expect(Math.max(...gaps)).toBeGreaterThanOrEqual(1000)
    expect(Math.max(...gaps)).toBeLessThanOrEqual(1000 + 10)

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('Consumer stop and restart release the previous membership lease after authorized final work', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 1,
      brokerAnswerTimers,
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    const timeline = []
    const leases = []
    const registries = []
    let classicRegistry = null
    let stopBoundary = 0
    const originalAcquire = CoordinatorRegistry.prototype.acquireLease
    const originalRelease = CoordinatorRegistry.prototype.releaseLease
    jest.spyOn(CoordinatorRegistry.prototype, 'acquireLease').mockImplementation(function (args) {
      const lease = originalAcquire.call(this, args)
      classicRegistry ??= this
      leases.push(lease)
      registries.push(this)
      timeline.push(`acquire:${leases.length}`)
      return lease
    })
    jest.spyOn(CoordinatorRegistry.prototype, 'releaseLease').mockImplementation(function (lease) {
      const index = leases.indexOf(lease) + 1
      const wasActive = lease?.active === true
      const result = originalRelease.call(this, lease)
      if (wasActive) {
        const apisSinceBoundary = scripted
          .requests()
          .slice(stopBoundary)
          .map(({ api }) => api)
        timeline.push(
          `release:${index}:commits=${apisSinceBoundary.filter((a) => a === 'OffsetCommit').length}:leaves=${apisSinceBoundary.filter((a) => a === 'LeaveGroup').length}`
        )
      }
      return result
    })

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
    expect(leases).toHaveLength(1)
    expect(leases[0].active).toBe(true)

    // 1. Stop: final OffsetCommit before LeaveGroup, lease released AFTER both.
    stopBoundary = scripted.requests().length
    await drive(consumer.stop(), 'first consumer stop')
    const apisDuringStop = scripted
      .requests()
      .slice(stopBoundary)
      .map(({ api }) => api)
    expect(apisDuringStop.lastIndexOf('OffsetCommit')).toBeGreaterThan(-1)
    expect(apisDuringStop.lastIndexOf('LeaveGroup')).toBeGreaterThan(
      apisDuringStop.lastIndexOf('OffsetCommit')
    )
    expect(timeline).toContain('release:1:commits=1:leaves=1')
    expect(leases[0].active).toBe(false)
    expect(classicRegistry.slots.size).toBe(0)
    expect(classicRegistry.transports.size).toBe(0)

    // 2. Restart acquires a fresh distinct lease, and disconnect leaves and releases it.
    await drive(
      consumer.run({
        autoCommit: false,
        eachMessage: async () => {},
      }),
      'restarted consumer run'
    )
    expect(leases).toHaveLength(2)
    expect(leases[1]).not.toBe(leases[0])
    expect(leases[1].active).toBe(true)
    const leavesBeforeDisconnect = scripted
      .requests()
      .filter(({ api }) => api === 'LeaveGroup').length
    await drive(consumer.disconnect(), 'consumer disconnect')
    expect(leases[1].active).toBe(false)
    expect(classicRegistry.slots.size).toBe(0)
    expect(classicRegistry.transports.size).toBe(0)
    expect(
      scripted.requests().filter(({ api }) => api === 'LeaveGroup').length - leavesBeforeDisconnect
    ).toBe(1)
    consumers.pop()

    // 3. Forced teardown releases the lease immediately with zero retained slots/transports.
    const forcedConsumer = kafka.consumer({
      groupId: GROUP,
      heartbeatInterval: 200,
      maxWaitTimeInMs: 20,
    })
    consumers.push(forcedConsumer)
    await drive(forcedConsumer.connect(), 'forced consumer connect')
    await drive(
      forcedConsumer.subscribe({ topic: TOPIC, fromBeginning: true }),
      'forced consumer subscribe'
    )
    await drive(
      forcedConsumer.run({ autoCommit: false, eachMessage: async () => {} }),
      'forced consumer run'
    )
    expect(leases).toHaveLength(3)
    const forcedRegistry = registries[2]
    expect(forcedRegistry).toBeDefined()
    expect(forcedRegistry).not.toBe(classicRegistry)
    await drive(forcedConsumer.disconnect({ timeout: 0 }), 'forced teardown')
    expect(leases[2].active).toBe(false)
    expect(forcedRegistry.slots.size).toBe(0)
    expect(forcedRegistry.transports.size).toBe(0)
    consumers.pop()

    // 4. Consumer-protocol stop sends leave epoch -1 before releasing its lease.
    const consumerScripted = consumerProtocolScript(
      createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
      { coordinator: 1, batches: 0, heartbeatIntervalMs: 200, brokerAnswerTimers }
    )
    scriptedClusters.push(consumerScripted)
    answerOrdinaryMetadata(consumerScripted)
    consumerScripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    let k848Registry = null
    let leaveSeenBeforeRelease = false
    jest.spyOn(CoordinatorRegistry.prototype, 'releaseLease').mockImplementation(function (lease) {
      if (this !== classicRegistry && lease?.active) {
        k848Registry = this
        leaveSeenBeforeRelease = consumerScripted
          .requests()
          .some(({ api, fields }) => api === 'ConsumerGroupHeartbeat' && fields.memberEpoch === -1)
      }
      return originalRelease.call(this, lease)
    })

    const k848Kafka = new Kafka(
      consumerScripted.kafkaOptions({
        brokers: ['127.0.0.1:9092'],
        retry: { retries: 1, initialRetryTime: 10, maxRetryTime: 20 },
      })
    )
    const k848Consumer = k848Kafka.consumer({
      groupId: GROUP,
      groupProtocol: 'consumer',
      maxWaitTimeInMs: 20,
    })
    consumers.push(k848Consumer)
    await drive(k848Consumer.connect(), 'consumer-protocol connect')
    await drive(
      k848Consumer.subscribe({ topic: TOPIC, fromBeginning: true }),
      'consumer-protocol subscribe'
    )
    await drive(
      k848Consumer.run({ autoCommit: false, eachMessage: async () => {} }),
      'consumer-protocol run'
    )
    await drive(k848Consumer.stop(), 'consumer-protocol stop')
    expect(leaveSeenBeforeRelease).toBe(true)
    expect(k848Registry.slots.size).toBe(0)
    expect(k848Registry.transports.size).toBe(0)

    await drive(k848Consumer.disconnect(), 'consumer-protocol disconnect')
    consumers.pop()
  })

  test('Manual assignment acquires its group lease lazily, reuses it across offset calls, and releases on stop; standalone committedOffsets releases in finally on success and error', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
      committed: { 0: '42' },
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    const cluster = createTestCluster({ scripted })
    clusters.push(cluster)
    await drive(cluster.connect(), 'cluster connect')
    await drive(cluster.refreshMetadata(), 'initial metadata')

    // 0. Manual no-work path: connect, rebalance, and stop without offset work opens zero leases.
    const noWorkLookup = new CoordinatorLookup({ cluster, groupId: GROUP })
    const noWorkManual = new ManualGroupProtocol({
      cluster,
      groupId: GROUP,
      coordinatorLookup: noWorkLookup,
      topicPartitions: [{ topic: TOPIC, partitions: [0] }],
      runIdentity: { isCurrent: () => true },
    })
    await drive(noWorkManual.connect(), 'manual no-work connect')
    await drive(noWorkManual.rebalance(), 'manual no-work rebalance')
    await drive(noWorkManual.leave(), 'manual no-work leave')
    expect(noWorkLookup.released).toBe(true)
    expect(noWorkLookup.lease).toBeNull()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
    expect(scripted.requests().filter(({ api }) => api === 'FindCoordinator')).toHaveLength(0)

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
    expect(manualLookup.released).toBe(true)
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

  test('Rediscovers a moved coordinator after its connection dropped, without a reconnect to the old port or a NOT_COORDINATOR', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    let destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      retry: { retries: 2, initialRetryTime: 10, maxRetryTime: 20 },
    })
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
      'initial join on port 9092'
    )
    const oldBinding = lookup.currentBinding
    expect(oldBinding?.port).toBe(9092)

    // Drop the coordinator transport socket and shut down port 9092 with NO NOT_COORDINATOR frame
    // while node 2 (port 9093) advertises the moved coordinator on port 19092 (node 101).
    await drive(oldBinding.transport.pool.destroy({ drainTimeout: 0 }), 'drop old socket')
    scripted.down(1)
    destination = { nodeId: 1, host: '127.0.0.1', port: 19092 }

    // The dropped binding is not redialled: the next heartbeat looks the coordinator up again and
    // succeeds on port 19092 without ever seeing NOT_COORDINATOR.
    // The lookup asks node 2 first: it is the one ordinary peer that is not on the dead port, so a
    // dial to 9092 can only be the coordinator reconnecting.
    jest.spyOn(Math, 'random').mockReturnValue(0)
    const dialsToOldPort = scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })
    await jest.advanceTimersByTimeAsync(100)
    await drive(protocol.heartbeat({ interval: 50 }), 'heartbeat on rediscovered port 19092')
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(dialsToOldPort)
    expect(oldBinding.active).toBe(false)
    expect(lookup.currentBinding?.port).toBe(19092)
    expect(
      scripted.requests().filter(({ api, node }) => api === 'Heartbeat' && node === 101)
    ).toHaveLength(1)

    scripted.up(1)
    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Stopped consumer with an outstanding committed read opens no new membership lease on retry', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 1,
      committed: { 0: '0' },
      brokerAnswerTimers,
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], { nodeId: 1, host: '127.0.0.1', port: 9092 })
    )

    let registry = null
    let membershipLookup = null
    let oldMembershipLease = null
    let oldMembershipLeaseReleased = false
    let trackingRetry = false
    let membershipEnsureCallsDuringRetry = 0
    const standaloneLeasesDuringRetry = []
    const releasedStandaloneLeases = []
    const originalAcquire = CoordinatorRegistry.prototype.acquireLease
    jest.spyOn(CoordinatorRegistry.prototype, 'acquireLease').mockImplementation(function (args) {
      registry = this
      const lease = originalAcquire.call(this, args)
      if (trackingRetry) {
        standaloneLeasesDuringRetry.push(lease)
      }
      return lease
    })
    const originalRelease = CoordinatorRegistry.prototype.releaseLease
    jest.spyOn(CoordinatorRegistry.prototype, 'releaseLease').mockImplementation(function (lease) {
      if (oldMembershipLease && lease === oldMembershipLease && lease.active) {
        oldMembershipLeaseReleased = true
      }
      if (trackingRetry && standaloneLeasesDuringRetry.includes(lease) && lease?.active) {
        releasedStandaloneLeases.push(lease)
      }
      return originalRelease.call(this, lease)
    })
    const originalEnsure = CoordinatorLookup.prototype.ensureLease
    jest.spyOn(CoordinatorLookup.prototype, 'ensureLease').mockImplementation(function () {
      membershipLookup ??= this
      if (trackingRetry && this === membershipLookup) {
        membershipEnsureCallsDuringRetry += 1
      }
      return originalEnsure.call(this)
    })

    const kafka = new Kafka(
      scripted.kafkaOptions({
        brokers: ['127.0.0.1:9092'],
        retry: { retries: 2, initialRetryTime: 25, maxRetryTime: 25 },
      })
    )
    const consumer = kafka.consumer({
      groupId: GROUP,
      heartbeatInterval: 5000,
      maxWaitTimeInMs: 20,
    })
    consumers.push(consumer)

    await drive(consumer.connect(), 'consumer connect')
    await drive(consumer.subscribe({ topic: TOPIC, fromBeginning: true }), 'consumer subscribe')

    let handled = 0
    await drive(
      consumer.run({
        autoCommit: false,
        eachMessage: async () => {
          handled += 1
        },
      }),
      'consumer run'
    )
    await settle(() => handled > 0, 'message handled')
    oldMembershipLease = membershipLookup?.lease
    expect(oldMembershipLease?.active).toBe(true)

    // Hold a public committed() OffsetFetch response, then stop the consumer completely.
    const heldFetch = scripted.schedule.hold({ api: 'OffsetFetch' })
    const reading = consumer.committed([{ topic: TOPIC, partition: 0 }])
    await settle(() => heldFetch.call != null, 'held OffsetFetch')

    await drive(consumer.stop(), 'stop consumer while committed read is in flight')
    // Graceful stop logically releases the membership owner immediately while deferring physical
    // lease release until the already-admitted OffsetFetch settles.
    expect(membershipLookup.released).toBe(true)
    expect(membershipLookup.lease).toBeNull()
    expect(membershipLookup.currentBinding).toBeNull()
    expect(oldMembershipLease.active).toBe(true)
    expect(oldMembershipLeaseReleased).toBe(false)

    // Release the held response with a retriable error so the read retries after stop:
    // the old membership lease is physically released when the held attempt settles, the retired
    // membership owner opens ZERO new membership leases, and the standalone fallback lease is
    // acquired and released cleanly in finally when the read settles.
    trackingRetry = true
    heldFetch.release({
      groupId: GROUP,
      errorCode: COORDINATOR_LOAD_IN_PROGRESS,
      topics: [
        {
          topic: TOPIC,
          partitions: [
            { partition: 0, offset: '-1', leaderEpoch: -1, metadata: null, errorCode: 0 },
          ],
        },
      ],
    })
    const rows = await drive(reading, 'committed read retry after stop')
    expect(rows).toEqual([{ topic: TOPIC, partition: 0, offset: '0', metadata: null }])
    expect(oldMembershipLease.active).toBe(false)
    expect(oldMembershipLeaseReleased).toBe(true)
    expect(membershipEnsureCallsDuringRetry).toBe(0)
    expect(standaloneLeasesDuringRetry).toHaveLength(1)
    expect(standaloneLeasesDuringRetry[0]).not.toBe(oldMembershipLease)
    expect(standaloneLeasesDuringRetry[0].active).toBe(false)
    expect(releasedStandaloneLeases).toEqual(standaloneLeasesDuringRetry)
    expect(membershipLookup.lease).toBeNull()
    expect(membershipLookup.currentBinding).toBeNull()
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)

    await drive(consumer.disconnect(), 'consumer disconnect')
    consumers.pop()
  })

  test('Classic heartbeat coalesces with an in-flight offset FindCoordinator after a real heartbeat failure', async () => {
    enableFakeTimers()
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: 1,
      batches: 0,
    })
    scriptedClusters.push(scripted)
    answerOrdinaryMetadata(scripted)
    const destination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorAnswer(coordinatorKeys[0], destination)
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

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
      heartbeatInterval: 50,
      assigners: [roundRobin({ cluster })],
      coordinatorLookup: lookup,
      instrumentationEmitter: emitter,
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

    // Real heartbeat failure invalidates the binding and marks coordinatorUnknown.
    scripted.schedule.once({ api: 'Heartbeat' }, { throttleTime: 0, errorCode: NOT_COORDINATOR })
    await jest.advanceTimersByTimeAsync(100)
    await expect(
      drive(protocol.heartbeat({ interval: 50 }), 'heartbeat NOT_COORDINATOR')
    ).rejects.toMatchObject({ code: NOT_COORDINATOR })
    expect(lookup.currentBinding).toBeNull()
    expect(protocol.coordinatorUnknown).toBe(true)

    const offsetManager = new OffsetManager({
      cluster,
      coordinator: null,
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

    const findsBefore = scripted.requests().filter(({ api }) => api === 'FindCoordinator').length
    const heldFind = scripted.schedule.hold({ api: 'FindCoordinator' })

    const committing = offsetManager.commitOffsets({
      topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '5' }] }],
    })
    await settle(() => heldFind.call != null, 'held offset FindCoordinator')

    // Next classic heartbeat arrives while the offset call's FindCoordinator is in flight:
    // it must coalesce onto the same probe instead of writing a second FindCoordinator.
    await jest.advanceTimersByTimeAsync(100)
    const heartbeating = protocol.heartbeat({ interval: 50 })
    await jest.advanceTimersByTimeAsync(20)
    expect(
      scripted.requests().filter(({ api }) => api === 'FindCoordinator').length - findsBefore
    ).toBe(1)

    heldFind.release()
    await drive(Promise.all([committing, heartbeating]), 'coalesced commit and heartbeat')
    expect(
      scripted.requests().filter(({ api }) => api === 'FindCoordinator').length - findsBefore
    ).toBe(1)

    lookup.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })
})
