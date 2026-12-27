let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const Cluster = require('../index')
const Broker = require('../../broker')
const { ON_WRITE, OWNER } = require('../../broker/privateOptions')
const { runWithDeadline } = require('../../admin/deadline')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { CLUSTER_REBOOTSTRAP } = require('../instrumentationEvents')
const { ConnectionSetupPolicy } = require('../../network/connectionSetup')
const networkEvents = require('../../network/instrumentationEvents')
const apiKeys = require('../../protocol/requests/apiKeys')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSSASLAuthenticationError,
  KafkaJSTimeout,
  LOOKUP_OUTCOMES,
  lookupOutcomeOf,
} = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const GROUP_G = 'group-G'
const GROUP_H = 'group-H'
const TXN_T = 'txn-T'

const GROUP_COORDINATOR_NOT_AVAILABLE = 15
const NOT_COORDINATOR = 16
const GROUP_AUTHORIZATION_FAILED = 30

const flushMicrotasks = async (turns = 6) => {
  for (let i = 0; i < turns; i += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
}

/**
 * @param {import('../../broker')} broker
 * @returns {number} requests queued on `broker`'s connections that are not yet written
 */
const queuedRequests = (broker) =>
  broker.connectionPool.pool.reduce(
    (total, connection) => total + connection.requestQueue.pending.length,
    0
  )

const coordinatorEntry = ({
  key,
  nodeId,
  host = '127.0.0.1',
  port,
  errorCode = 0,
  errorMessage = '',
}) => ({
  throttleTime: 0,
  coordinators: [{ key, nodeId, host, port, errorCode, errorMessage }],
})

const createTestCluster = ({
  scripted,
  brokers,
  retry = { retries: 0, initialRetryTime: 1 },
  maxInFlightRequests = 1,
  sasl = null,
  instrumentationEmitter = null,
  logger = newLogger(),
  requestTimeout = 5000,
  connectionTimeout = 5000,
  connectionTimeoutMax,
  reconnectBackoff,
  reconnectBackoffMax,
  setupPolicy,
  connectionsMaxIdle,
}) =>
  new Cluster({
    brokers,
    clientId: 'coordinator-registry-test',
    socketFactory: scripted.socketFactory,
    logger,
    connectionTimeout,
    connectionTimeoutMax,
    reconnectBackoff,
    reconnectBackoffMax,
    setupPolicy,
    connectionsMaxIdle,
    authenticationTimeout: 5000,
    requestTimeout,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests,
    isolationLevel: 0,
    retry,
    sasl,
    ssl: null,
    instrumentationEmitter,
  })

describe('Cluster > CoordinatorRegistry', () => {
  const clusters = []

  afterEach(async () => {
    mockPeerOrder = (items) => items
    jest.restoreAllMocks()
    jest.useRealTimers()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  test('Physical discovery winner survives G port change, new ID and release/reacquire ABA: delayed success/refusal/failure, queued cancelled probe, independent H sends', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
        { id: 99, host: '127.0.0.1', port: 19099 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))

    let gDestination = { nodeId: 1, host: '127.0.0.1', port: 9092 }
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      if (key === GROUP_H) {
        return coordinatorEntry({ key, nodeId: 1, port: 9092 })
      }
      return coordinatorEntry({ key, ...gDestination })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // Independent H acquires and binds to node 1:9092.
    const leaseH = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_H,
    })
    const bindingH = await cluster.resolveCoordinator(leaseH)
    expect(bindingH.port).toBe(9092)

    // 1. G port change (same nodeId 1, port 9092 -> 19092):
    //    Hold attempt1 on broker 1; queue attemptQ behind it on broker 1; force attempt2 on broker 2
    //    which writes physically and wins with port 19092. Delayed success from attempt1 (old port
    //    9092) must NOT overwrite port 19092, and attemptQ must be revoked unwritten.
    const leaseG = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
    })

    const holdDelayedSuccess = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const attempt1 = cluster.resolveCoordinator(leaseG)
    await holdDelayedSuccess.arrived()

    const attemptQ = cluster.resolveCoordinator(leaseG, { force: true })
    await flushMicrotasks()

    gDestination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    mockPeerOrder = (items) => [...items].reverse()
    const attempt2 = cluster.resolveCoordinator(leaseG, { force: true })
    const bindingAfterPortMove = await attempt2
    mockPeerOrder = (items) => items

    expect(bindingAfterPortMove.nodeId).toBe(1)
    expect(bindingAfterPortMove.port).toBe(19092)

    holdDelayedSuccess.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    const [resolved1, resolvedQ] = await Promise.all([attempt1, attemptQ])
    expect(resolved1).toBe(bindingAfterPortMove)
    expect(resolvedQ).toBe(bindingAfterPortMove)
    expect(leaseG.binding).toBe(bindingAfterPortMove)
    expect(leaseG.binding.port).toBe(19092)

    // Only 1 FindCoordinator for G ever wrote on broker 1 (attemptQ was revoked unwritten).
    const gFindsOnNode1 = scripted
      .requests()
      .filter(
        ({ api, node, fields }) =>
          api === 'FindCoordinator' && node === 1 && fields.coordinatorKeys[0] === GROUP_G
      )
    expect(gFindsOnNode1).toHaveLength(1)

    // 2. Delayed refusal after G moves to an unlisted new nodeId 99:19099:
    const holdDelayedRefusal = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const loserRefusal = cluster.resolveCoordinator(leaseG, { force: true })
    await holdDelayedRefusal.arrived()

    gDestination = { nodeId: 99, host: '127.0.0.1', port: 19099 }
    mockPeerOrder = (items) => [...items].reverse()
    const bindingUnlisted = await cluster.resolveCoordinator(leaseG, { force: true })
    mockPeerOrder = (items) => items

    expect(bindingUnlisted.nodeId).toBe(99)
    expect(bindingUnlisted.port).toBe(19099)
    expect(cluster.brokerPool.hasNode(99)).toBe(false)

    holdDelayedRefusal.release(
      coordinatorEntry({
        key: GROUP_G,
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: GROUP_AUTHORIZATION_FAILED,
        errorMessage: 'denied',
      })
    )
    expect(await loserRefusal).toBe(bindingUnlisted)
    expect(leaseG.binding).toBe(bindingUnlisted)

    // Delayed actual socket/transport failure from an older written probe on peer 1 cannot
    // disturb a new winning binding published on node 1:19092.
    const holdDelayedFailure = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const loserFailure = cluster.resolveCoordinator(leaseG, { force: true })
    await holdDelayedFailure.arrived()

    gDestination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    mockPeerOrder = (items) => [...items].reverse()
    const bindingAfterSocketFailureMove = await cluster.resolveCoordinator(leaseG, { force: true })
    mockPeerOrder = (items) => items
    expect(bindingAfterSocketFailureMove.nodeId).toBe(1)
    expect(bindingAfterSocketFailureMove.port).toBe(19092)
    expect(bindingAfterSocketFailureMove).not.toBe(bindingUnlisted)

    holdDelayedFailure.fail(Object.assign(new Error('peer 1 socket reset'), { code: 'ECONNRESET' }))
    expect(await loserFailure).toBe(bindingAfterSocketFailureMove)
    expect(leaseG.binding).toBe(bindingAfterSocketFailureMove)

    // 3. Release/reacquire ABA:
    //    Hold a forced probe on leaseG, release leaseG (last lease -> slot deleted), immediately
    //    acquire leaseG2 (brand new slot) and bind to node 2:9093. Delayed success from leaseG's
    //    probe cannot publish into or invalidate leaseG2's slot.
    const holdAba = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const abaOldPromise = cluster.resolveCoordinator(leaseG, { force: true })
    const abaOldSettled = abaOldPromise.catch((e) => e)
    const abaCall = await holdAba.arrived()
    const abaOldSlot = cluster.coordinatorRegistry.slots.get(
      `${COORDINATOR_TYPES.GROUP}:${GROUP_G}`
    )
    const [abaOldAttempt] = [...abaOldSlot.activeAttempts]
    const abaOldAttemptSettled = abaOldAttempt.promise.catch((e) => e)

    leaseG.release()
    expect(leaseG.binding).toBeNull()
    expect(await abaOldSettled).toBeInstanceOf(KafkaJSConnectionError)

    gDestination = { nodeId: 2, host: '127.0.0.1', port: 9093 }
    const leaseG2 = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
    })
    mockPeerOrder = (items) => [...items].reverse()
    const bindingG2 = await cluster.resolveCoordinator(leaseG2)
    mockPeerOrder = (items) => items
    expect(bindingG2.nodeId).toBe(2)
    expect(bindingG2.port).toBe(9093)

    let unwatchAba
    const abaDelivered = new Promise((resolve) => {
      unwatchAba = scripted.watch((event, record) => {
        if (
          event === 'answered' &&
          record.correlationId === abaCall.correlationId &&
          record.node === 1
        ) {
          unwatchAba()
          resolve()
        }
      })
    })
    holdAba.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    await abaDelivered
    expect(await abaOldAttemptSettled).toBeInstanceOf(KafkaJSConnectionError)
    await flushMicrotasks()
    expect(abaOldAttempt.settled).toBe(true)
    expect(leaseG2.binding).toBe(bindingG2)
    expect(leaseG2.binding.port).toBe(9093)

    // 4. Independent H sends still succeed on H's original binding throughout.
    await cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'member-h' })
    )
    const hHeartbeats = scripted
      .requests()
      .filter(
        ({ api, node, fields }) => api === 'Heartbeat' && node === 1 && fields.groupId === GROUP_H
      )
    expect(hHeartbeats).toHaveLength(1)

    leaseG2.release()
    leaseH.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('Removed N and unseen M answer during unrelated X rotation and stable omissions: zero retries, lookup written before/after rotation, both destinations serve without ordinary insertion', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 3, host: '127.0.0.1', port: 9094 },
        { id: 4, host: '127.0.0.1', port: 9095 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })
    // N = 2 leaves the image, X = 3 rotates out for 4, and M = 101 is never listed.
    let image = [1, 2, 3]
    scripted.answer('Metadata', () => ({
      brokers: image.map((nodeId) => ({
        nodeId,
        host: '127.0.0.1',
        port: 9091 + nodeId,
        rack: null,
      })),
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return key === GROUP_G
        ? coordinatorEntry({ key, nodeId: 2, port: 9093 })
        : coordinatorEntry({ key, nodeId: 101, port: 19092 })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()
    // Node 1 stays connected, so the refreshes below never queue behind the held lookup on X.
    await cluster.findBroker({ nodeId: 1 })

    // G's lookup is written on X before the rotation and answered after it.
    mockPeerOrder = (items) => [...items].reverse()
    const leaseG = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
    })
    const holdG = schedule.hold({
      api: 'FindCoordinator',
      node: 3,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const resolvingG = cluster.resolveCoordinator(leaseG)
    await holdG.arrived()

    // The refresh must use node 1: the reversed order would pick connected node 3, whose only
    // in-flight slot the held lookup occupies.
    mockPeerOrder = (items) => items
    image = [1, 4]
    await cluster.refreshMetadata()
    expect(Object.keys(cluster.brokerPool.brokers)).toEqual(['1', '4'])
    holdG.release(coordinatorEntry({ key: GROUP_G, nodeId: 2, port: 9093 }))
    const bindingG = await resolvingG

    // H's lookup is written after the rotation, on the new node 4.
    mockPeerOrder = (items) => [...items].reverse()
    const leaseH = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_H,
    })
    const bindingH = await cluster.resolveCoordinator(leaseH)
    mockPeerOrder = (items) => items

    // A later image that omits N and M again changes nothing.
    await cluster.refreshMetadata()

    expect(bindingG).toMatchObject({ nodeId: 2, port: 9093 })
    expect(bindingH).toMatchObject({ nodeId: 101, port: 19092 })
    expect(Object.keys(cluster.brokerPool.brokers)).toEqual(['1', '4'])
    expect(cluster.hasNode(2)).toBe(false)
    expect(cluster.hasNode(101)).toBe(false)

    await cluster.sendToCoordinator(leaseG, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'member-g' })
    )
    await cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'member-h' })
    )

    const requests = scripted.requests()
    const lookups = (key) =>
      requests.filter(
        ({ api, fields }) => api === 'FindCoordinator' && fields.coordinatorKeys[0] === key
      )
    const written = requests.indexOf(lookups(GROUP_G)[0])
    const rotation = requests.findIndex(({ api }, index) => api === 'Metadata' && index > written)
    expect(lookups(GROUP_G).map(({ node }) => node)).toEqual([3])
    expect(lookups(GROUP_H).map(({ node }) => node)).toEqual([4])
    expect(written).toBeGreaterThan(-1)
    expect(rotation).toBeGreaterThan(written)
    expect(requests.indexOf(lookups(GROUP_H)[0])).toBeGreaterThan(rotation)
    expect(
      requests
        .filter(({ api }) => api === 'Heartbeat')
        .map(({ node, fields }) => [fields.groupId, node])
    ).toEqual([
      [GROUP_G, 2],
      [GROUP_H, 101],
    ])

    leaseG.release()
    leaseH.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('G moves while H writes on their original one-slot transport', async () => {
    const closedSockets = []
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })
    scripted.hook({ onSocketClosed: (event) => closedSockets.push(event) })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))

    let gPort = 9092
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return coordinatorEntry({
        key,
        nodeId: 1,
        port: key === GROUP_G ? gPort : 9092,
      })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // Warm BOTH ordinary slots (control slot 0 + Fetch slot 1) on ordinary broker 1, then
    // re-negotiate ApiVersions for the generation-2 pool so later discovery does not trigger
    // an ordinary ApiVersions round-trip on node 1.
    const ordinaryBroker1 = await cluster.findBroker({ nodeId: '1' })
    await ordinaryBroker1.connectionPool.getConnection(0)
    await ordinaryBroker1.connectionPool.getConnection(1)
    await ordinaryBroker1.connect()
    const ordinaryControlGenBefore = ordinaryBroker1.connectionPool.generationFor(apiKeys.Heartbeat)
    const ordinaryFetchGenBefore = ordinaryBroker1.connectionPool.generationFor(apiKeys.Fetch)
    expect(ordinaryControlGenBefore).toBeGreaterThan(0)
    expect(ordinaryFetchGenBefore).toBeGreaterThan(0)

    const apiVersionsBeforeCoord = scripted
      .requests()
      .filter(({ api, node }) => api === 'ApiVersions' && node === 1).length

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })

    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])

    // G and H share the exact same width-1 physical transport at 127.0.0.1:9092.
    expect(bindingG.transport).toBe(bindingH.transport)
    expect(bindingG.transport.pool.pool).toHaveLength(1)
    expect(bindingG.transport.refs.size).toBe(2)
    expect(bindingG.transport.pool.generation).toBe(1)
    expect(bindingG.transport.pool.generationFor(apiKeys.Heartbeat)).toBe(1)
    const apiVersionsOnNode1AfterCoord = scripted
      .requests()
      .filter(({ api, node }) => api === 'ApiVersions' && node === 1)
    expect(apiVersionsOnNode1AfterCoord.length - apiVersionsBeforeCoord).toBe(1)
    const coord1SocketGen = apiVersionsOnNode1AfterCoord.at(-1).generation
    const originalTransport = bindingG.transport

    // Occupy the single in-flight slot on the shared transport with H's first Heartbeat.
    const holdH1 = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.groupId === GROUP_H && fields.memberId === 'h-1',
    })
    const hSend1 = cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-1' })
    )
    await holdH1.arrived()

    // Enqueue a pending G Heartbeat and a pending H Heartbeat behind h-1.
    const gQueued = cluster.sendToCoordinator(
      leaseG,
      (broker) => broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g-old' }),
      { binding: bindingG }
    )
    const hQueued = cluster.sendToCoordinator(
      leaseH,
      (broker) => broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-2' }),
      { binding: bindingH }
    )
    await flushMicrotasks()

    // Move G to port 19092 while h-1 is still in flight on port 9092.
    gPort = 19092
    const movedBindingG = await cluster.resolveCoordinator(leaseG, { force: true })
    expect(movedBindingG.port).toBe(19092)
    expect(movedBindingG.transport).not.toBe(originalTransport)
    expect(movedBindingG.transport.pool.generation).toBe(1)
    const apiVersionsOnNode101 = scripted
      .requests()
      .filter(({ api, node }) => api === 'ApiVersions' && node === 101)
    expect(apiVersionsOnNode101).toHaveLength(1)
    const coord101SocketGen = apiVersionsOnNode101[0].generation

    // G's queued Heartbeat on the old transport was immediately revoked unwritten.
    await expect(gQueued).rejects.toBeInstanceOf(KafkaJSConnectionError)

    // Original transport stays LIVE because H still references it; ordinary slots untouched.
    expect(originalTransport.retired).toBe(false)
    expect(originalTransport.refs.size).toBe(1)
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Heartbeat)).toBe(
      ordinaryControlGenBefore
    )
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Fetch)).toBe(ordinaryFetchGenBefore)

    // Release h-1 -> h-2 writes and succeeds on the original one-slot transport.
    holdH1.release({ throttleTime: 0, errorCode: 0 })
    await Promise.all([hSend1, hQueued])

    // G sends on its new 19092 transport and succeeds.
    await cluster.sendToCoordinator(leaseG, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g-new' })
    )

    const heartbeatsOnOldPort = scripted
      .requests()
      .filter(({ api, node }) => api === 'Heartbeat' && node === 1)
    const heartbeatsOnNewPort = scripted
      .requests()
      .filter(({ api, node }) => api === 'Heartbeat' && node === 101)

    expect(heartbeatsOnOldPort.map(({ fields }) => fields.memberId)).toEqual(['h-1', 'h-2'])
    expect(heartbeatsOnNewPort.map(({ fields }) => fields.memberId)).toEqual(['g-new'])

    // Last release of H retires and closes only the original coordinator socket; ordinary
    // Fetch and control sockets remain open at their original generations.
    const closesBeforeRelease = closedSockets.length
    leaseH.release()
    expect(originalTransport.retired).toBe(true)
    expect(movedBindingG.transport.retired).toBe(false)
    await flushMicrotasks()
    const closesAfterH = closedSockets.slice(closesBeforeRelease)
    expect(
      closesAfterH.filter(({ node, generation }) => node === 1 && generation === coord1SocketGen)
    ).toHaveLength(1)
    expect(
      closesAfterH.every(({ node, generation }) => node === 1 && generation === coord1SocketGen)
    ).toBe(true)
    expect(ordinaryBroker1.connectionPool.pool[0].isConnected()).toBe(true)
    expect(ordinaryBroker1.connectionPool.pool[1].isConnected()).toBe(true)
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Heartbeat)).toBe(
      ordinaryControlGenBefore
    )
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Fetch)).toBe(ordinaryFetchGenBefore)

    const closesBeforeGRelease = closedSockets.length
    leaseG.release()
    expect(movedBindingG.transport.retired).toBe(true)
    await flushMicrotasks()
    const closesAfterG = closedSockets.slice(closesBeforeGRelease)
    expect(
      closesAfterG.filter(
        ({ node, generation }) => node === 101 && generation === coord101SocketGen
      )
    ).toHaveLength(1)
    expect(ordinaryBroker1.connectionPool.pool[0].isConnected()).toBe(true)
    expect(ordinaryBroker1.connectionPool.pool[1].isConnected()).toBe(true)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('final guard blocks writes across authentication and coordinator failure never retires ordinary siblings', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      profile: 'sasl',
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 2, port: 9093 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 5,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()
    const ordinaryBroker2 = await cluster.findBroker({ nodeId: '2' })
    expect(ordinaryBroker2.isConnected()).toBe(true)

    // Bind BOTH G and H to the same coordinator transport on node 2:9093 so H keeps the physical
    // socket alive when G is invalidated during in-flight SASL re-authentication.
    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])
    expect(bindingG.port).toBe(9093)
    expect(bindingG.transport).toBe(bindingH.transport)
    expect(bindingG.transport.refs.size).toBe(2)

    // Clear `authenticatedAt` INSIDE `work(broker)` so `ensureTransportConnected` sees an already
    // connected broker and SASL re-authentication runs during `Connection#[PRIVATE.PREPARE]`.
    const coordConnection = bindingG.transport.pool.pool[0]
    const gOnWrite = jest.fn()
    const holdAuth = schedule.hold({ api: 'SaslAuthenticate', node: 2 })
    const sendPromise = cluster.sendToCoordinator(
      leaseG,
      (broker) => {
        coordConnection.authenticatedAt = null
        return broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'm-1' })
      },
      { binding: bindingG, onWrite: gOnWrite }
    )
    await holdAuth.arrived()

    // Invalidate G's binding while SASL authentication is in flight; H retains the transport.
    cluster.invalidateCoordinatorBinding(leaseG, bindingG)
    expect(bindingH.transport.retired).toBe(false)
    expect(bindingH.transport.refs.size).toBe(1)

    holdAuth.release({
      errorCode: 0,
      errorMessage: null,
      authBytes: Buffer.alloc(0),
      sessionLifetimeMs: '0',
    })

    await expect(sendPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
    // G's onWrite and Heartbeat bytes stay completely absent because the request guard refused.
    expect(gOnWrite).not.toHaveBeenCalled()
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === GROUP_G)
    ).toHaveLength(0)

    // H continues working cleanly on the exact same physical transport.
    await cluster.sendToCoordinator(
      leaseH,
      (broker) => broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-alive' }),
      { binding: bindingH }
    )
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === GROUP_H)
    ).toHaveLength(1)

    // Now simulate coordinator setup failure (node 2 down) — ordinary broker 2 must NOT be removed
    // or retired, and rebootstrap must NOT fire. Discovery makes one setup try and rejects with it.
    leaseH.release()
    await flushMicrotasks()
    const recoveriesBefore = cluster.brokerPool.recoveries
    scripted.down(2)
    await expect(cluster.resolveCoordinator(leaseG, { force: true })).rejects.toBeInstanceOf(
      KafkaJSConnectionError
    )
    expect(cluster.brokerPool.hasNode(2)).toBe(true)
    expect(ordinaryBroker2.retired).toBe(false)
    expect(ordinaryBroker2.isConnected()).toBe(true)
    expect(cluster.brokerPool.recoveries).toBe(recoveriesBefore)

    leaseG.release()
  })

  test('discovery retries, peer fallback, recovery metadata, refusal attribution, malformed answers and Broker spy', async () => {
    // 1. Peer fallback at retries=0 (probe A fails, probe B succeeds, 1 frame each) for GROUP & TRANSACTION
    //    plus Broker.prototype.findGroupCoordinator spy verification.
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }, { node }) => {
      const key = coordinatorKeys[0]
      if (node === 1) {
        return coordinatorEntry({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: NOT_COORDINATOR,
          errorMessage: 'not coordinator',
        })
      }
      return coordinatorEntry({ key, nodeId: 2, port: 9093 })
    })

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const findSpy = jest.spyOn(Broker.prototype, 'findGroupCoordinator')

    const groupLease = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
    })
    const groupBinding = await cluster.resolveCoordinator(groupLease)
    expect(groupBinding.nodeId).toBe(2)

    const txnLease = cluster.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
      key: TXN_T,
    })
    const txnBinding = await cluster.resolveCoordinator(txnLease)
    expect(txnBinding.nodeId).toBe(2)
    expect(groupBinding.transport).not.toBe(txnBinding.transport)

    // Verify exact 1 frame on peer 1 and 1 frame on peer 2 for each key.
    const groupFinds = scripted
      .requests()
      .filter(
        ({ api, fields }) => api === 'FindCoordinator' && fields.coordinatorKeys[0] === GROUP_G
      )
    const txnFinds = scripted
      .requests()
      .filter(({ api, fields }) => api === 'FindCoordinator' && fields.coordinatorKeys[0] === TXN_T)
    expect(groupFinds.map(({ node }) => node)).toEqual([1, 2])
    expect(txnFinds.map(({ node }) => node)).toEqual([1, 2])

    // Verify Broker.prototype.findGroupCoordinator received ON_WRITE and OWNER for both types.
    expect(findSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        groupId: GROUP_G,
        coordinatorType: COORDINATOR_TYPES.GROUP,
        [ON_WRITE]: expect.any(Function),
        [OWNER]: expect.any(Object),
      })
    )
    expect(findSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        groupId: TXN_T,
        coordinatorType: COORDINATOR_TYPES.TRANSACTION,
        [ON_WRITE]: expect.any(Function),
        [OWNER]: expect.any(Object),
      })
    )

    // 2. Non-retriable refusal on peer 1 then retriable failure on peer 2 ->
    //    KafkaJSGroupCoordinatorNotFound with cause = first refusal, lastError = last failure.
    scripted.answer('FindCoordinator', ({ coordinatorKeys }, { node }) => {
      const key = coordinatorKeys[0]
      if (node === 1) {
        return coordinatorEntry({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: GROUP_AUTHORIZATION_FAILED,
          errorMessage: 'denied',
        })
      }
      return coordinatorEntry({
        key,
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: NOT_COORDINATOR,
        errorMessage: 'not coordinator',
      })
    })
    const refusalLease = cluster.acquireCoordinatorLease({ key: 'group-refused' })
    const refusalError = await cluster.resolveCoordinator(refusalLease).catch((e) => e)
    expect(refusalError).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(refusalError.cause).toMatchObject({ type: 'GROUP_AUTHORIZATION_FAILED', code: 30 })
    expect(refusalError.lastError).toMatchObject({ type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 })
    expect(refusalLease.binding).toBeNull()
    refusalLease.release()

    // 3. Malformed / unusable answer cannot publish a binding. It is retriable, so the lookup
    //    spends its retries on it and ends unavailable.
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: -1, host: '', port: 0, errorCode: 0 })
    )
    const malformedLease = cluster.acquireCoordinatorLease({ key: 'group-malformed' })
    const malformedError = await cluster.resolveCoordinator(malformedLease).catch((e) => e)
    expect(malformedError).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(lookupOutcomeOf(malformedError)).toBe(LOOKUP_OUTCOMES.UNAVAILABLE)
    expect(malformedLease.binding).toBeNull()
    malformedLease.release()

    // 4. Seed-only transport refusal -> KafkaJSBrokerNotFound -> recovery Metadata write ->
    //    deterministic outer retry timing, exact retryCount/retryTime, wire sequence, and
    //    original caller deadline (both recovery inside budget and expiry at boundary) with
    //    inner retry policy isolated.
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    const seedSchedule = new Schedule()
    const seedScripted = new ScriptedCluster({
      schedule: seedSchedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    seedScripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    seedScripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )

    // With retries=0 and factor=0: exact retryCount=0, exact retryTime=100, wire sequence
    // ['FindCoordinator', 'Metadata'].
    const seedCluster0 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 100, factor: 0, multiplier: 2 },
    })
    clusters.push(seedCluster0)
    await seedCluster0.connect()
    const seqBefore0 = seedScripted.requests().length
    const holdFail0 = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-seed-0',
    })
    const leaseSeed0 = seedCluster0.acquireCoordinatorLease({ key: 'group-seed-0' })
    const pSeed0 = seedCluster0.resolveCoordinator(leaseSeed0)
    await holdFail0.arrived()
    holdFail0.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const errSeed0 = await pSeed0.catch((e) => e)
    expect(errSeed0).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(errSeed0.retryCount).toBe(0)
    expect(errSeed0.retryTime).toBe(100)
    expect(errSeed0.cause).toBeInstanceOf(KafkaJSBrokerNotFound)
    expect(errSeed0.cause.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(
      seedScripted
        .requests()
        .slice(seqBefore0)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])
    leaseSeed0.release()

    // With retries=1 and factor=0: attempt 1 fails with seed-only KafkaJSBrokerNotFound, triggers
    // recovery Metadata, waits the exact 100 ms outer retry delay, and succeeds on attempt 2.
    const seedCluster1 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 100, factor: 0, multiplier: 2 },
    })
    clusters.push(seedCluster1)
    await seedCluster1.connect()
    const debugSpy1 = jest.spyOn(seedCluster1.coordinatorRegistry.logger, 'debug')
    const seqBefore1 = seedScripted.requests().length
    const holdFail1 = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-seed-1',
    })
    const leaseSeed1 = seedCluster1.acquireCoordinatorLease({ key: 'group-seed-1' })
    const pSeed1 = seedCluster1.resolveCoordinator(leaseSeed1)
    await holdFail1.arrived()
    holdFail1.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    await flushMicrotasks()

    // Before the 100 ms outer delay elapses, only the first FindCoordinator and recovery Metadata ran.
    await jest.advanceTimersByTimeAsync(99)
    expect(
      seedScripted
        .requests()
        .slice(seqBefore1)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])

    await jest.advanceTimersByTimeAsync(1)
    const recoveredBinding = await pSeed1
    expect(recoveredBinding.nodeId).toBe(1)
    expect(
      seedScripted
        .requests()
        .slice(seqBefore1)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata', 'FindCoordinator'])
    expect(debugSpy1).toHaveBeenCalledWith(
      expect.stringContaining('refreshing metadata and trying again'),
      expect.objectContaining({
        groupId: 'group-seed-1',
        retryCount: 0,
        retryTime: 100,
      })
    )
    leaseSeed1.release()

    // With retries=1 and both attempts failing on a seed-only cluster: exact retryCount=1 and
    // retryTime=200 (100 * multiplier 2).
    const seedCluster1Fail = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 100, factor: 0, multiplier: 2 },
    })
    clusters.push(seedCluster1Fail)
    await seedCluster1Fail.connect()
    jest.spyOn(seedCluster1Fail, 'refreshMetadataBestEffort').mockResolvedValue(undefined)
    const holdFail1a = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-seed-1-fail',
    })
    const leaseSeed1Fail = seedCluster1Fail.acquireCoordinatorLease({ key: 'group-seed-1-fail' })
    const pSeed1Fail = seedCluster1Fail.resolveCoordinator(leaseSeed1Fail)
    await holdFail1a.arrived()
    const holdFail1b = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-seed-1-fail',
    })
    holdFail1a.fail(Object.assign(new Error('socket reset 1'), { code: 'ECONNRESET' }))
    await flushMicrotasks()
    await jest.advanceTimersByTimeAsync(100)
    await holdFail1b.arrived()
    holdFail1b.fail(Object.assign(new Error('socket reset 2'), { code: 'ECONNRESET' }))
    const errSeed1Fail = await pSeed1Fail.catch((e) => e)
    expect(errSeed1Fail).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(errSeed1Fail.retryCount).toBe(1)
    expect(errSeed1Fail.retryTime).toBe(200)
    expect(errSeed1Fail.cause).toBeInstanceOf(KafkaJSBrokerNotFound)
    expect(errSeed1Fail.cause.cause).toBeInstanceOf(KafkaJSConnectionError)
    leaseSeed1Fail.release()

    // Controlled caller deadline with inner retry policy isolated (seed-only failure only drives
    // the outer retry schedule):
    // (a) Recovery succeeds inside the original 150 ms budget (outer retry delay = 100 ms).
    const seedClusterBudgetOk = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 100, factor: 0, multiplier: 2 },
    })
    clusters.push(seedClusterBudgetOk)
    await seedClusterBudgetOk.connect()
    const budgetOkLease = seedClusterBudgetOk.acquireCoordinatorLease({ key: 'group-budget-ok' })
    const holdBudgetOk = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-budget-ok',
    })
    const budgetOkPromise = runWithDeadline('resolve-budget-ok', 150, () =>
      seedClusterBudgetOk.resolveCoordinator(budgetOkLease)
    )
    await holdBudgetOk.arrived()
    holdBudgetOk.fail(Object.assign(new Error('transient seed reset'), { code: 'ECONNRESET' }))
    await flushMicrotasks()
    await jest.advanceTimersByTimeAsync(100)
    const budgetOkBinding = await budgetOkPromise
    expect(budgetOkBinding.nodeId).toBe(1)
    budgetOkLease.release()

    // (b) Expiration at the exact 100 ms boundary while outer retry waits 120 ms.
    const seedClusterBudgetExp = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 120, factor: 0, multiplier: 2 },
    })
    clusters.push(seedClusterBudgetExp)
    await seedClusterBudgetExp.connect()
    const seqBeforeDeadline = seedScripted.requests().length
    const deadlineLease = seedClusterBudgetExp.acquireCoordinatorLease({ key: 'group-deadline' })
    const holdDeadline = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-deadline',
    })
    let deadlineSettled = false
    let deadlineError = null
    const deadlineSettledPromise = runWithDeadline('resolve-deadline', 100, () =>
      seedClusterBudgetExp.resolveCoordinator(deadlineLease)
    ).then(
      () => {
        deadlineSettled = true
      },
      (error) => {
        deadlineSettled = true
        deadlineError = error
      }
    )
    await holdDeadline.arrived()
    holdDeadline.fail(Object.assign(new Error('seed reset before expiry'), { code: 'ECONNRESET' }))
    await flushMicrotasks()
    await jest.advanceTimersByTimeAsync(99)
    expect(deadlineSettled).toBe(false)
    expect(
      seedScripted
        .requests()
        .slice(seqBeforeDeadline)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])

    await jest.advanceTimersByTimeAsync(1)
    await deadlineSettledPromise
    expect(deadlineSettled).toBe(true)
    expect(deadlineError).toBeInstanceOf(KafkaJSTimeout)
    expect(
      seedScripted
        .requests()
        .slice(seqBeforeDeadline)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])

    deadlineLease.release()
    await jest.advanceTimersByTimeAsync(200)
    await flushMicrotasks()
    expect(
      seedScripted
        .requests()
        .slice(seqBeforeDeadline)
        .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
        .map(({ api }) => api)
    ).toEqual(['FindCoordinator', 'Metadata'])

    jest.useRealTimers()

    // Restore normal FindCoordinator answer for raw seed-only check.
    seedScripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    const seedClusterRaw = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(seedClusterRaw)
    await seedClusterRaw.connect()
    const rawLease = seedClusterRaw.acquireCoordinatorLease({ key: 'group-raw-seed' })
    const holdRaw = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-raw-seed',
    })
    const rawAttempt = {
      id: 999,
      lifecycle: seedClusterRaw.coordinatorRegistry.lifecycle,
      slot: rawLease.slot,
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: 'group-raw-seed',
      written: false,
      cancelled: false,
      settled: false,
      supersededBy: null,
      activeProbe: null,
      retrier: seedClusterRaw.retryFor(),
    }
    const rawPromise = seedClusterRaw.coordinatorRegistry.discoverMetadata(rawAttempt, {
      attemptGuard: () => null,
      createOnPhysicalWrite: () => () => {},
    })
    await holdRaw.arrived()
    holdRaw.fail(Object.assign(new Error('seed reset'), { code: 'ECONNRESET' }))
    const rawErr = await rawPromise.catch((e) => e)
    expect(rawErr).toBeInstanceOf(KafkaJSBrokerNotFound)
    expect(rawErr.cause).toBeInstanceOf(KafkaJSConnectionError)
    rawLease.release()

    groupLease.release()
    txnLease.release()
  })

  test('batched multi-key sends revoke unwritten batch on single-key move and lifecycle reset cleans up', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    let gPort = 9092
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return coordinatorEntry({
        key,
        nodeId: 1,
        port: key === GROUP_G ? gPort : 9092,
      })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
    scripted.answer('OffsetFetch', ({ groups }) => ({
      throttleTime: 0,
      groups: groups.map(({ groupId }) => ({ groupId, errorCode: 0, topics: [] })),
    }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])
    expect(bindingG.transport).toBe(bindingH.transport)

    // First verify a succeeding real multi-key OffsetFetch batch carries BOTH keys on the wire.
    await cluster.sendCoordinatorBatch(
      [
        { lease: leaseG, binding: bindingG },
        { lease: leaseH, binding: bindingH },
      ],
      (broker, entries) =>
        broker.offsetFetch({
          groups: entries.map(({ binding }) => ({ groupId: binding.key, topics: null })),
        })
    )
    const offsetFetchesBefore = scripted.requests().filter(({ api }) => api === 'OffsetFetch')
    expect(offsetFetchesBefore).toHaveLength(1)
    expect(offsetFetchesBefore[0].fields.groups.map(({ groupId }) => groupId)).toEqual([
      GROUP_G,
      GROUP_H,
    ])

    // Held-setup snapshot regression: mutating caller's entries array (replacing G with J) while
    // transport setup is held must not change validation, queue owners, or outgoing wire payload.
    const leaseJ = cluster.acquireCoordinatorLease({ key: 'group-J' })
    const bindingJ = await cluster.resolveCoordinator(leaseJ)
    expect(bindingJ.transport).toBe(bindingG.transport)
    await bindingG.transport.pool.destroy({ drainTimeout: 0 })

    const holdBatchSetup = schedule.hold({ api: 'ApiVersions', node: 1 })
    const mutableEntries = [
      { lease: leaseG, binding: bindingG },
      { lease: leaseH, binding: bindingH },
    ]
    const snapshotBatchPromise = cluster.sendCoordinatorBatch(mutableEntries, (broker, entries) =>
      broker.offsetFetch({
        groups: entries.map(({ binding }) => ({ groupId: binding.key, topics: null })),
      })
    )
    await holdBatchSetup.arrived()

    // Mutate caller's array in place while setup is held.
    mutableEntries[0] = { lease: leaseJ, binding: bindingJ }
    holdBatchSetup.release()
    await snapshotBatchPromise

    const offsetFetchesAfterSnapshot = scripted
      .requests()
      .filter(({ api }) => api === 'OffsetFetch')
    expect(offsetFetchesAfterSnapshot).toHaveLength(2)
    expect(offsetFetchesAfterSnapshot[1].fields.groups.map(({ groupId }) => groupId)).toEqual([
      GROUP_G,
      GROUP_H,
    ])
    leaseJ.release()

    // Hold one in-flight Heartbeat on the shared transport so a third multi-key OffsetFetch batch
    // queues behind it.
    const holdInflight = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'blocker',
    })
    const blocker = cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'blocker' })
    )
    await holdInflight.arrived()

    const batchPromise = cluster.sendCoordinatorBatch(
      [
        { lease: leaseG, binding: bindingG },
        { lease: leaseH, binding: bindingH },
      ],
      (broker, entries) =>
        broker.offsetFetch({
          groups: entries.map(({ binding }) => ({ groupId: binding.key, topics: null })),
        })
    )
    await flushMicrotasks()

    // Move G via real FindCoordinator publication to port 19092 -> the queued multi-key batch is
    // detached unwritten immediately while H's transport stays live.
    gPort = 19092
    const movedG = await cluster.resolveCoordinator(leaseG, { force: true })
    expect(movedG.port).toBe(19092)
    await expect(batchPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
    expect(bindingH.transport.retired).toBe(false)

    holdInflight.release({ throttleTime: 0, errorCode: 0 })
    await blocker

    // No third OffsetFetch frame was ever written to the wire.
    const offsetFetchesAfter = scripted.requests().filter(({ api }) => api === 'OffsetFetch')
    expect(offsetFetchesAfter).toHaveLength(2)

    // Lifecycle reset on rebootstrap clears slots & retires transports and invalidates old leases.
    const lifecycleBefore = cluster.coordinatorRegistry.lifecycle
    await cluster.brokerPool.rebootstrap('required')
    expect(cluster.coordinatorRegistry.lifecycle).toBe(lifecycleBefore + 1)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
    expect(leaseH.binding).toBeNull()
    await expect(
      cluster.sendToCoordinator(leaseH, (broker) =>
        broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'stale' })
      )
    ).rejects.toBeInstanceOf(KafkaJSConnectionError)
  })

  test('reentrant queue observer calling disconnect during winner revocation cannot interleave with socket.write and throwing write does not advance publication', async () => {
    const emitter = new InstrumentationEventEmitter()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 19092 })
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      instrumentationEmitter: emitter,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })

    // Hold attempt1 on peer 1, queue attemptQ behind it on peer 1.
    const hold1 = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const attempt1 = cluster.resolveCoordinator(leaseG)
    await hold1.arrived()

    const attemptQ = cluster.resolveCoordinator(leaseG, { force: true })
    await flushMicrotasks()

    // Part A: when peer 2's winner revokes attemptQ on peer 1, peer 1's queue-size observer
    // synchronously calls cluster.disconnect({ drainTimeout: 0 }). Because peer 2's frame already
    // wrote and registered in inflight BEFORE post-write revocation ran, the observer sees both
    // peer 2's written frame and its in-flight entry before invoking disconnect, disconnect drains
    // cleanly, and peer 1 never writes attemptQ.
    const broker2A = await cluster.findBroker({ nodeId: '2' })
    let disconnectPromise = null
    let peer2FramesAtObserver = -1
    let peer2InflightAtObserver = -1
    const unsubscribe = emitter.addListener(networkEvents.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      if (event.payload.broker === '127.0.0.1:9092' && event.payload.queueSize === 0) {
        if (!disconnectPromise) {
          peer2FramesAtObserver = scripted
            .requests()
            .filter(({ api, node }) => api === 'FindCoordinator' && node === 2).length
          peer2InflightAtObserver = broker2A.connectionPool.pool[0].requestQueue.inflight.size
          disconnectPromise = cluster.disconnect({ drainTimeout: 0 })
        }
      }
    })

    mockPeerOrder = (items) => [...items].reverse()
    const attempt2 = cluster.resolveCoordinator(leaseG, { force: true })
    mockPeerOrder = (items) => items

    await expect(attempt2).rejects.toBeInstanceOf(KafkaJSConnectionError)
    await expect(attemptQ).rejects.toBeInstanceOf(KafkaJSConnectionError)
    await expect(attempt1).rejects.toBeInstanceOf(KafkaJSConnectionError)
    expect(disconnectPromise).not.toBeNull()
    expect(peer2FramesAtObserver).toBe(1)
    expect(peer2InflightAtObserver).toBe(1)
    await disconnectPromise
    unsubscribe()

    // Peer 2 wrote exactly 1 FindCoordinator frame; peer 1 wrote only attempt1 (attemptQ stayed unwritten).
    expect(
      scripted.requests().filter(({ api, node }) => api === 'FindCoordinator' && node === 2)
    ).toHaveLength(1)
    expect(
      scripted.requests().filter(({ api, node }) => api === 'FindCoordinator' && node === 1)
    ).toHaveLength(1)

    // Part B: if socket.write throws synchronously on peer 2's probe, publication does NOT advance
    // and peer 1's queued probe is NOT superseded or revoked.
    const clusterB = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(clusterB)
    await clusterB.connect()
    await clusterB.refreshMetadata()

    const leaseB = clusterB.acquireCoordinatorLease({ key: 'group-write-throw' })
    const holdB1 = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-write-throw',
    })
    const pB1 = clusterB.resolveCoordinator(leaseB)
    await holdB1.arrived()
    const writtenAttemptB1 = leaseB.slot.writtenAttempt
    expect(writtenAttemptB1).not.toBeNull()

    const pBQ = clusterB.resolveCoordinator(leaseB, { force: true })
    await flushMicrotasks()

    const broker2 = await clusterB.findBroker({ nodeId: '2' })
    const writeSpy = jest
      .spyOn(broker2.connectionPool.pool[0].socket, 'write')
      .mockImplementationOnce(() => {
        throw new Error('sync write failure')
      })

    mockPeerOrder = (items) => [...items].reverse()
    const pB2 = clusterB.resolveCoordinator(leaseB, { force: true })
    mockPeerOrder = (items) => items

    await flushMicrotasks()
    expect(writeSpy).toHaveBeenCalledTimes(1)

    // pB1 is still the writtenAttempt; pB2's failed write did NOT supersede pB1 or revoke pBQ.
    expect(leaseB.slot.writtenAttempt).toBe(writtenAttemptB1)
    expect(writtenAttemptB1.supersededBy).toBeNull()
    expect(leaseB.slot.pendingAttempt).toBeNull()

    holdB1.release(coordinatorEntry({ key: 'group-write-throw', nodeId: 1, port: 19092 }))
    const [resB1, resBQ, resB2] = await Promise.all([pB1, pBQ, pB2])
    expect(resB1.port).toBe(19092)
    expect(resBQ.port).toBe(19092)
    expect(resB2.port).toBe(19092)
    leaseB.release()
  })

  test('per-probe revocation detaches queued retry probes after an earlier write and blocks publication without physical write', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))

    let failNode1 = true
    scripted.answer('FindCoordinator', ({ coordinatorKeys }, { node }) => {
      const key = coordinatorKeys[0]
      if (node === 1 && failNode1) {
        return coordinatorEntry({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: NOT_COORDINATOR,
          errorMessage: 'not coordinator',
        })
      }
      return coordinatorEntry({ key, nodeId: 1, port: 19092 })
    })

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // Occupy peer 2 with an unrelated in-flight FindCoordinator for H so attempt1's second probe
    // (after probe 1 writes on peer 1 and fails with NOT_COORDINATOR) queues behind it on peer 2.
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const holdBlocker = schedule.hold({
      api: 'FindCoordinator',
      node: 2,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_H,
    })
    mockPeerOrder = (items) => [...items].reverse()
    const blockerH = cluster.resolveCoordinator(leaseH)
    mockPeerOrder = (items) => items
    await holdBlocker.arrived()

    // Attempt 1 writes probe 1 on peer 1 (fails with NOT_COORDINATOR), then queues probe 2 on peer 2.
    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const attempt1 = cluster.resolveCoordinator(leaseG)
    await flushMicrotasks()
    expect(
      scripted
        .requests()
        .filter(
          ({ api, node, fields }) =>
            api === 'FindCoordinator' && node === 1 && fields.coordinatorKeys[0] === GROUP_G
        )
    ).toHaveLength(1)

    // Now allow peer 1 to succeed and force Attempt 2 on peer 1 -> Attempt 2 wins and immediately
    // revokes Attempt 1's queued retry probe 2 on peer 2 BEFORE holdBlocker replies!
    failNode1 = false
    const attempt2 = cluster.resolveCoordinator(leaseG, { force: true })
    const winnerBinding = await attempt2
    expect(winnerBinding.port).toBe(19092)
    expect(await attempt1).toBe(winnerBinding)

    // Release peer 2 blocker -> zero FindCoordinator frames for G ever wrote on peer 2!
    holdBlocker.release(coordinatorEntry({ key: GROUP_H, nodeId: 1, port: 9092 }))
    await blockerH
    expect(
      scripted
        .requests()
        .filter(
          ({ api, node, fields }) =>
            api === 'FindCoordinator' && node === 2 && fields.coordinatorKeys[0] === GROUP_G
        )
    ).toHaveLength(0)

    // Part B: last release also immediately revokes a queued retry probe after an earlier write.
    failNode1 = true
    const holdBlocker2 = schedule.hold({
      api: 'FindCoordinator',
      node: 2,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_H,
    })
    mockPeerOrder = (items) => [...items].reverse()
    const blockerH2 = cluster.resolveCoordinator(leaseH, { force: true })
    mockPeerOrder = (items) => items
    await holdBlocker2.arrived()

    const leaseRelease = cluster.acquireCoordinatorLease({ key: 'group-release-retry' })
    const pRelease = cluster.resolveCoordinator(leaseRelease)
    await flushMicrotasks()

    // Confirm the retry probe is queued on peer 2 while holdBlocker2 is held, then verify
    // last release detaches it immediately BEFORE holdBlocker2 is released.
    const broker2 = await cluster.findBroker({ nodeId: '2' })
    const peer2Queue = broker2.connectionPool.pool[0].requestQueue
    expect(peer2Queue.pending).toHaveLength(1)

    leaseRelease.release()
    expect(peer2Queue.pending).toHaveLength(0)
    await expect(pRelease).rejects.toBeInstanceOf(KafkaJSConnectionError)

    holdBlocker2.release(coordinatorEntry({ key: GROUP_H, nodeId: 1, port: 9092 }))
    await blockerH2
    expect(
      scripted
        .requests()
        .filter(
          ({ api, node, fields }) =>
            api === 'FindCoordinator' &&
            node === 2 &&
            fields.coordinatorKeys[0] === 'group-release-retry'
        )
    ).toHaveLength(0)

    // Part C: a discovery result whose supplying probe never committed its physical write cannot
    // publish — both on probe 1 AND on a 2nd probe after probe 1 wrote physically and failed.
    const leaseNoWrite = cluster.acquireCoordinatorLease({ key: 'group-no-write' })
    jest.spyOn(Broker.prototype, 'findGroupCoordinator').mockResolvedValueOnce({
      host: '127.0.0.1:9092',
      coordinator: { nodeId: 1, host: '127.0.0.1', port: 19092 },
    })
    await expect(cluster.resolveCoordinator(leaseNoWrite)).rejects.toBeInstanceOf(
      KafkaJSConnectionError
    )
    expect(leaseNoWrite.binding).toBeNull()
    leaseNoWrite.release()

    // 2nd probe bypasses ON_WRITE after 1st probe wrote physically on peer 1 and failed with
    // NOT_COORDINATOR (so attempt.written is already true, but probe2.written is false).
    failNode1 = true
    const leaseNoWriteProbe2 = cluster.acquireCoordinatorLease({ key: 'group-no-write-probe-2' })
    const origFind = Broker.prototype.findGroupCoordinator
    let callIdx = 0
    const probe2Spy = jest
      .spyOn(Broker.prototype, 'findGroupCoordinator')
      .mockImplementation(function (args) {
        callIdx += 1
        if (callIdx === 1) {
          return origFind.call(this, args)
        }
        return Promise.resolve({
          host: '127.0.0.1:9093',
          coordinator: { nodeId: 1, host: '127.0.0.1', port: 19092 },
        })
      })
    await expect(cluster.resolveCoordinator(leaseNoWriteProbe2)).rejects.toBeInstanceOf(
      KafkaJSConnectionError
    )
    probe2Spy.mockRestore()
    expect(callIdx).toBe(2)
    expect(leaseNoWriteProbe2.binding).toBeNull()
    leaseNoWriteProbe2.release()

    leaseG.release()
    leaseH.release()
  })

  test('shared discovery and transport setup survive individual lease release, caller deadline/fence cancellation, and G move while H retains transport', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    let gPort = 9093
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return coordinatorEntry({
        key,
        nodeId: key === GROUP_G && gPort === 19092 ? 1 : 2,
        port: key === GROUP_G ? gPort : 9093,
      })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 5,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // Part A: same-key coalescing + lease1 release before answer -> lease1 rejects, lease2 succeeds.
    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const holdFind = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const p1 = cluster.resolveCoordinator(lease1)
    await holdFind.arrived()
    const p2 = cluster.resolveCoordinator(lease2)
    await flushMicrotasks()

    lease1.release()
    await expect(p1).rejects.toBeInstanceOf(KafkaJSConnectionError)

    holdFind.release(coordinatorEntry({ key: GROUP_G, nodeId: 2, port: 9093 }))
    const binding2 = await p2
    expect(binding2.port).toBe(9093)
    expect(lease2.binding).toBe(binding2)
    lease2.release()
    await flushMicrotasks()

    // Part B: caller deadline and producer fence cancellation on leaseA do not poison coalesced leaseB.
    const leaseA = cluster.acquireCoordinatorLease({ key: 'group-fence-coalesce' })
    const leaseB = cluster.acquireCoordinatorLease({ key: 'group-fence-coalesce' })
    const leaseC = cluster.acquireCoordinatorLease({ key: 'group-fence-coalesce' })
    const fence = new Generation()

    const holdCoalesce = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-fence-coalesce',
    })
    const pDeadline = runWithDeadline('short-op', 25, () => cluster.resolveCoordinator(leaseA))
    await holdCoalesce.arrived()
    const pFence = cluster.resolveCoordinator(leaseB, { fence })
    const pPeer = cluster.resolveCoordinator(leaseC)
    await flushMicrotasks()

    fence.close(new Error('producer closed'))
    await expect(pFence).rejects.toThrow('producer closed')
    await expect(pDeadline).rejects.toBeInstanceOf(KafkaJSTimeout)
    // Local waiter registrations are removed immediately on caller fence/deadline exit.
    expect(leaseA.waiters.size).toBe(0)
    expect(leaseB.waiters.size).toBe(0)

    holdCoalesce.release(coordinatorEntry({ key: 'group-fence-coalesce', nodeId: 2, port: 9093 }))
    const bindingC = await pPeer
    expect(bindingC.port).toBe(9093)
    leaseA.release()
    leaseB.release()
    leaseC.release()
    await flushMicrotasks()

    // Part C: held physical setup (ApiVersions held on node 2:9093) on a shared transport where
    // both G and H bind -> verify H has referenced the held transport, complete G's move to port
    // 19092 while setup is held, release setup -> original G lookup follows the winning move,
    // physical setup is NOT aborted, shared setupStates records zero failures, and H stays on its
    // original transport.
    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const holdSetup = schedule.hold({ api: 'ApiVersions', node: 2 })

    const pG = cluster.resolveCoordinator(leaseG)
    const pH = cluster.resolveCoordinator(leaseH)
    await holdSetup.arrived()
    await flushMicrotasks()

    // Prove both G and H have published bindings referencing the exact same held transport.
    const heldTransport = leaseG.binding?.transport
    expect(heldTransport).toBeTruthy()
    expect(leaseH.binding?.transport).toBe(heldTransport)
    expect(heldTransport.refs.size).toBe(2)

    // G moves to port 19092 while node 2:9093 setup is still held; H retains node 2:9093.
    gPort = 19092
    const movedG = await cluster.resolveCoordinator(leaseG, { force: true })
    expect(movedG.port).toBe(19092)
    expect(heldTransport.retired).toBe(false)
    expect(heldTransport.refs.size).toBe(1)

    // Release held ApiVersions on node 2:9093 -> original G lookup follows the winning G move and
    // H finishes setup cleanly on its original transport with zero backoff recorded.
    holdSetup.release()
    expect(await pG).toBe(movedG)
    const bindingH = await pH
    expect(bindingH.port).toBe(9093)
    expect(bindingH.transport).toBe(heldTransport)
    expect(bindingH.transport.retired).toBe(false)
    const setupState = bindingH.transport.pool.setupStates.entries.get('127.0.0.1:9093')
    expect(setupState?.failures ?? 0).toBe(0)

    await cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-after-g-move' })
    )
    leaseG.release()
    leaseH.release()
  })

  test('producer generation fence blocks queued coordinator RPCs at the write boundary and cancels cached reconnect', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await cluster.resolveCoordinator(lease)

    // Hold an in-flight Heartbeat so a second fenced Heartbeat queues behind it.
    const holdInflight = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'inflight-1',
    })
    const inflight = cluster.sendToCoordinator(lease, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'inflight-1' })
    )
    await holdInflight.arrived()

    const fence = new Generation()
    const fencedSend = cluster.sendToCoordinator(
      lease,
      (broker) =>
        broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'stale-fenced' }),
      { binding, fence }
    )
    await flushMicrotasks()

    // Close the producer generation while lease and binding remain completely current.
    const fenceErr = new Error('producer generation closed')
    fence.close(fenceErr)

    holdInflight.release({ throttleTime: 0, errorCode: 0 })
    await inflight
    await expect(fencedSend).rejects.toBe(fenceErr)
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.memberId === 'stale-fenced')
    ).toHaveLength(0)

    // Cached binding reconnect also honors fence immediately when closed while reconnecting.
    await binding.transport.pool.destroy({ drainTimeout: 0 })
    expect(binding.transport.broker.isConnected()).toBe(false)

    const reconnectFence = new Generation()
    const holdReconnect = schedule.hold({ api: 'ApiVersions', node: 1 })
    const reconnectPromise = cluster.resolveCoordinator(lease, { fence: reconnectFence })
    await holdReconnect.arrived()

    const reconnectErr = new Error('reconnect generation closed')
    reconnectFence.close(reconnectErr)
    await expect(reconnectPromise).rejects.toBe(reconnectErr)

    holdReconnect.release()
    lease.release()
  })

  test('coordinator drains reserve before observers run, deduplicate retirement, and shorten on explicit disconnect without swallowing failures', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    // Part A: reentrant disconnect triggered synchronously from a log sink during retireTransport
    // sees and awaits the just-detached transport and shortens held written work cleanly.
    let reentrantDisconnect = null
    let triggerReentrantDisconnect = false
    let clusterRef = null
    const baseLogger = newLogger()
    const wrapLogger = (inner) => ({
      ...inner,
      debug: (msg, extra) => {
        if (
          triggerReentrantDisconnect &&
          msg === 'Waiting for coordinator requests a caller still waits for' &&
          clusterRef
        ) {
          triggerReentrantDisconnect = false
          reentrantDisconnect = clusterRef.disconnect({ drainTimeout: 0 })
        }
        return inner.debug(msg, extra)
      },
      namespace: (name) => wrapLogger(inner.namespace(name)),
    })

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      logger: wrapLogger(baseLogger),
      requestTimeout: 30000,
    })
    clusterRef = cluster
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await cluster.resolveCoordinator(lease)
    const transport = binding.transport

    const holdWritten = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'held-during-drain',
    })
    const writtenSend = cluster.sendToCoordinator(lease, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'held-during-drain' })
    )
    await holdWritten.arrived()

    // Spy on broker.retire to verify it is called ONCE (never twice) even with reentrant disconnect.
    const retireSpy = jest.spyOn(transport.broker, 'retire')
    triggerReentrantDisconnect = true
    lease.release()

    expect(reentrantDisconnect).not.toBeNull()
    await reentrantDisconnect
    expect(retireSpy).toHaveBeenCalledTimes(1)
    await expect(writtenSend).rejects.toThrow()
    expect(cluster.coordinatorRegistry.draining.size).toBe(0)

    // Part B: disconnect retires each live transport once (not twice via closeSlot + disconnect)
    // and propagates an earlier background drain failure instead of swallowing it.
    const cluster2 = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      requestTimeout: 30000,
    })
    clusters.push(cluster2)
    await cluster2.connect()
    await cluster2.refreshMetadata()

    const leaseLive = cluster2.acquireCoordinatorLease({ key: GROUP_G })
    const bindingLive = await cluster2.resolveCoordinator(leaseLive)
    const liveRetireSpy = jest.spyOn(bindingLive.transport.broker, 'retire')

    const leaseFail = cluster2.acquireCoordinatorLease({
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
      key: TXN_T,
    })
    const bindingFail = await cluster2.resolveCoordinator(leaseFail)
    const closeErr = new Error('background close failed')
    let releaseBackgroundFail
    const origFailRetire = bindingFail.transport.broker.retire.bind(bindingFail.transport.broker)
    jest.spyOn(bindingFail.transport.broker, 'retire').mockImplementationOnce(async (opts) => {
      await origFailRetire(opts)
      await new Promise((resolve) => {
        releaseBackgroundFail = resolve
      })
      throw closeErr
    })

    // Release txn lease -> enters background draining.
    leaseFail.release()
    expect(cluster2.coordinatorRegistry.draining.has(bindingFail.transport)).toBe(true)

    const disconnectP = cluster2.disconnect({ drainTimeout: 0 })
    await flushMicrotasks()
    releaseBackgroundFail()
    await expect(disconnectP).rejects.toBe(closeErr)
    expect(liveRetireSpy).toHaveBeenCalledTimes(1)
    expect(bindingFail.transport.pool.pool[0].isConnected()).toBe(false)
  })

  test('normalizes non-Error, null, and undefined guard throws consistently at early entry, post-encode, and final queue admission', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await cluster.resolveCoordinator(lease)

    for (const thrown of [null, undefined, 'boom']) {
      // 1. Early entry refusal on resolveCoordinator and sendToCoordinator.
      const earlyGuard = () => {
        throw thrown
      }
      const earlyResolveErr = await cluster
        .resolveCoordinator(lease, { guard: earlyGuard })
        .catch((e) => e)
      expect(earlyResolveErr).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(earlyResolveErr.cause).toBe(thrown)

      const earlySendErr = await cluster
        .sendToCoordinator(
          lease,
          (broker) =>
            broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'early' }),
          { binding, guard: earlyGuard }
        )
        .catch((e) => e)
      expect(earlySendErr).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(earlySendErr.cause).toBe(thrown)

      // 2. Post-encode refusal inside Connection#[PRIVATE.PREPARE] (armed right before encoding).
      let armPostEncode = false
      const coordConn = binding.transport.pool.pool[0]
      const origNextCorrelationId = coordConn.nextCorrelationId.bind(coordConn)
      const corrSpy = jest.spyOn(coordConn, 'nextCorrelationId').mockImplementation(() => {
        armPostEncode = true
        return origNextCorrelationId()
      })
      const postEncodeGuard = () => {
        if (armPostEncode) {
          throw thrown
        }
        return null
      }
      const postEncodeErr = await cluster
        .sendToCoordinator(
          lease,
          (broker) =>
            broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'post-encode' }),
          { binding, guard: postEncodeGuard }
        )
        .catch((e) => e)
      corrSpy.mockRestore()
      expect(armPostEncode).toBe(true)
      expect(postEncodeErr).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(postEncodeErr.cause).toBe(thrown)

      // 3. Final queue admission refusal inside SocketRequest#refusal while queued behind an
      //    in-flight request.
      const holdInflight = schedule.hold({
        api: 'Heartbeat',
        node: 1,
        match: ({ fields }) => fields.memberId === `blocker-${String(thrown)}`,
      })
      const blocker = cluster.sendToCoordinator(lease, (broker) =>
        broker.heartbeat({
          groupId: GROUP_G,
          groupGenerationId: 1,
          memberId: `blocker-${String(thrown)}`,
        })
      )
      await holdInflight.arrived()

      let armed = false
      const finalGuard = () => {
        if (armed) {
          throw thrown
        }
        return null
      }
      const queuedSend = cluster.sendToCoordinator(
        lease,
        (broker) =>
          broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'final-queue' }),
        { binding, guard: finalGuard }
      )
      await flushMicrotasks()

      armed = true
      holdInflight.release({ throttleTime: 0, errorCode: 0 })
      await blocker

      const finalErr = await queuedSend.catch((e) => e)
      expect(finalErr).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(finalErr.cause).toBe(thrown)
    }

    // Zero Heartbeat frames for any refused guard ever reached the socket.
    const refusedHeartbeats = scripted
      .requests()
      .filter(
        ({ api, fields }) =>
          api === 'Heartbeat' && ['early', 'post-encode', 'final-queue'].includes(fields.memberId)
      )
    expect(refusedHeartbeats).toHaveLength(0)

    lease.release()
  })

  test('normal resolve coalesces onto eligible physical winner instead of a queued or unwritten failed forced challenger', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 19092 })
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // (a) Hold a written discovery on peer 1, block peer 2 with an unrelated lookup, and queue a
    // forced challenger on peer 2. A normal resolve must join the eligible physical winner on peer
    // 1 rather than the blocked forced challenger on peer 2.
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const holdPeer2Blocker = schedule.hold({
      api: 'FindCoordinator',
      node: 2,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_H,
    })
    mockPeerOrder = (items) => [...items].reverse()
    const blockerH = cluster.resolveCoordinator(leaseH)
    mockPeerOrder = (items) => items
    await holdPeer2Blocker.arrived()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const holdWritten = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const winnerPromise = cluster.resolveCoordinator(leaseG)
    await holdWritten.arrived()
    const writtenAttempt = leaseG.slot.writtenAttempt
    expect(writtenAttempt).not.toBeNull()

    mockPeerOrder = (items) => [...items].reverse()
    const queuedChallenger = cluster.resolveCoordinator(leaseG, { force: true })
    mockPeerOrder = (items) => items
    await flushMicrotasks()

    // Normal resolve coalesces onto writtenAttempt while queuedChallenger is still blocked on peer 2.
    const normalJoin = cluster.resolveCoordinator(leaseG)
    holdWritten.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 19092 }))

    const [winnerBinding, joinedBinding] = await Promise.all([winnerPromise, normalJoin])
    expect(joinedBinding).toBe(winnerBinding)
    expect(joinedBinding.port).toBe(19092)

    // Unblock peer 2 so queuedChallenger finishes cleanly.
    holdPeer2Blocker.release(coordinatorEntry({ key: GROUP_H, nodeId: 1, port: 9092 }))
    await Promise.all([blockerH, queuedChallenger])
    leaseG.release()

    // (b) An unwritten failed forced challenger must NOT clear the eligible writtenAttempt.
    const leaseFailChal = cluster.acquireCoordinatorLease({ key: 'group-unwritten-fail' })
    const holdWritten2 = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-unwritten-fail',
    })
    const winner2 = cluster.resolveCoordinator(leaseFailChal)
    await holdWritten2.arrived()
    const writtenAttempt2 = leaseFailChal.slot.writtenAttempt
    expect(writtenAttempt2).not.toBeNull()

    const broker1 = await cluster.findBroker({ nodeId: '1' })
    const broker2 = await cluster.findBroker({ nodeId: '2' })
    jest.spyOn(broker2.connectionPool.pool[0].socket, 'write').mockImplementationOnce(() => {
      throw new Error('unwritten challenger write error')
    })
    jest
      .spyOn(broker1, 'findGroupCoordinator')
      .mockRejectedValueOnce(new KafkaJSConnectionError('peer 1 unavailable before write'))

    mockPeerOrder = (items) => [...items].reverse()
    const failedChallenger = cluster.resolveCoordinator(leaseFailChal, { force: true })
    mockPeerOrder = (items) => items

    // Challenger fails unwritten on both peers, one with a lost connection, so it spends its
    // retries on that connection; winner2 stays eligible as writtenAttempt.
    const challengerError = await failedChallenger.catch((e) => e)
    expect(challengerError).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(challengerError.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(leaseFailChal.slot.writtenAttempt).toBe(writtenAttempt2)

    const findsBeforeNormal2 = scripted
      .requests()
      .filter(
        ({ api, fields }) =>
          api === 'FindCoordinator' && fields.coordinatorKeys[0] === 'group-unwritten-fail'
      ).length
    const normalJoin2 = cluster.resolveCoordinator(leaseFailChal)
    await flushMicrotasks()
    expect(
      scripted
        .requests()
        .filter(
          ({ api, fields }) =>
            api === 'FindCoordinator' && fields.coordinatorKeys[0] === 'group-unwritten-fail'
        )
    ).toHaveLength(findsBeforeNormal2)

    holdWritten2.release(coordinatorEntry({ key: 'group-unwritten-fail', nodeId: 1, port: 19092 }))
    const [resWinner2, resNormal2] = await Promise.all([winner2, normalJoin2])
    expect(resNormal2).toBe(resWinner2)
    leaseFailChal.release()
    leaseH.release()
  })

  test('socket loss between registry readiness and Broker dispatch uses transport-owned renegotiation without G poisoning H', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    let gPort = 9093
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return coordinatorEntry({
        key,
        nodeId: key === GROUP_G && gPort === 19092 ? 1 : 2,
        port: key === GROUP_G ? gPort : 9093,
      })
    })
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 5,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])
    expect(bindingG.transport).toBe(bindingH.transport)
    const sharedTransport = bindingG.transport

    // Inside an async work(broker) callback (AFTER the registry readiness check has passed), drop
    // the transport socket and trigger Broker dispatch -> renegotiation runs under transport-owned
    // setup so moving G rejects only G without aborting H's negotiation or recording shared backoff.
    const holdRenegotiate = schedule.hold({ api: 'ApiVersions', node: 2 })
    const gSendPromise = cluster.sendToCoordinator(
      leaseG,
      async (broker) => {
        await sharedTransport.pool.destroy({ drainTimeout: 0 })
        expect(broker.isConnected()).toBe(false)
        return broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g-reneg' })
      },
      { binding: bindingG }
    )
    await holdRenegotiate.arrived()

    // Move G to port 19092 while node 2:9093 ApiVersions renegotiation is held; H retains transport.
    gPort = 19092
    const movedG = await cluster.resolveCoordinator(leaseG, { force: true })
    expect(movedG.port).toBe(19092)
    await expect(gSendPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
    expect(sharedTransport.retired).toBe(false)
    expect(sharedTransport.refs.size).toBe(1)

    // Release renegotiation -> H completes cleanly with zero shared address backoff recorded.
    holdRenegotiate.release()
    await cluster.sendToCoordinator(
      leaseH,
      (broker) => broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-ok' }),
      { binding: bindingH }
    )
    const setupState = sharedTransport.pool.setupStates.entries.get('127.0.0.1:9093')
    expect(setupState?.failures ?? 0).toBe(0)
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === GROUP_G)
    ).toHaveLength(0)
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === GROUP_H)
    ).toHaveLength(1)

    leaseG.release()
    leaseH.release()
  })

  test('rebootstrap revokes coordinator lifecycle before ordinary drain observers and nested default disconnect cannot override outer zero drain bound', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    // Part A: synchronous ordinary drain observer during rebootstrap observes coordinator lifecycle
    // already revoked before the replaced seed or ordinary brokers begin draining.
    let observeDrain = false
    let observedLifecycle = null
    let observedSlotsSize = null
    let observedLeaseBinding = 'unset'
    let clusterRef = null
    let leaseRef = null
    const baseLogger = newLogger()
    const wrapLogger = (inner) => ({
      ...inner,
      debug: (msg, extra) => {
        if (observeDrain && msg === 'Waiting for pending requests' && clusterRef && leaseRef) {
          observeDrain = false
          observedLifecycle = clusterRef.coordinatorRegistry.lifecycle
          observedSlotsSize = clusterRef.coordinatorRegistry.slots.size
          observedLeaseBinding = leaseRef.binding
        }
        return inner.debug(msg, extra)
      },
      namespace: (name) => wrapLogger(inner.namespace(name)),
    })

    const clusterA = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      logger: wrapLogger(baseLogger),
      requestTimeout: 30000,
    })
    clusterRef = clusterA
    clusters.push(clusterA)

    await clusterA.connect()
    await clusterA.refreshMetadata()

    const leaseA = clusterA.acquireCoordinatorLease({ key: GROUP_G })
    leaseRef = leaseA
    const bindingA = await clusterA.resolveCoordinator(leaseA)
    expect(bindingA.port).toBe(9092)

    // Hold an ordinary in-flight request on ordinary broker 1 so closeObsolete triggers the
    // synchronous drain log observer during rebootstrap.
    const ordinaryBroker1 = await clusterA.findBroker({ nodeId: '1' })
    const holdOrdinary = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'ordinary-rebootstrap-drain',
    })
    const ordinaryReq = ordinaryBroker1.heartbeat({
      groupId: 'ordinary-group',
      groupGenerationId: 1,
      memberId: 'ordinary-rebootstrap-drain',
    })
    await holdOrdinary.arrived()

    const lifecycleBefore = clusterA.coordinatorRegistry.lifecycle
    observeDrain = true
    await clusterA.brokerPool.rebootstrap('required')

    expect(observedLifecycle).toBe(lifecycleBefore + 1)
    expect(observedSlotsSize).toBe(0)
    expect(observedLeaseBinding).toBeNull()

    holdOrdinary.release({ throttleTime: 0, errorCode: 0 })
    await ordinaryReq.catch(() => {})

    // Part B: queued binding revocation inside outer disconnect({ drainTimeout: 0 }) triggers a
    // nested default-bound disconnect(). Outer zero drain bound is preserved and broker.retire runs
    // once while the held written RPC is shortened immediately.
    const emitter = new InstrumentationEventEmitter()
    const clusterB = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      instrumentationEmitter: emitter,
      requestTimeout: 30000,
    })
    clusters.push(clusterB)

    await clusterB.connect()
    await clusterB.refreshMetadata()

    const leaseB = clusterB.acquireCoordinatorLease({ key: GROUP_G })
    const bindingB = await clusterB.resolveCoordinator(leaseB)
    const transportB = bindingB.transport

    const holdWrittenB = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'written-held',
    })
    const writtenB = clusterB.sendToCoordinator(leaseB, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'written-held' })
    )
    await holdWrittenB.arrived()

    const queuedB = clusterB.sendToCoordinator(
      leaseB,
      (broker) =>
        broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'queued-trigger' }),
      { binding: bindingB }
    )
    await flushMicrotasks()

    const retireSpyB = jest.spyOn(transportB.broker, 'retire')
    let nestedDisconnect = null
    const unsub = emitter.addListener(networkEvents.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      if (event.payload.queueSize === 0 && !nestedDisconnect) {
        nestedDisconnect = clusterB.disconnect()
      }
    })

    const outerDisconnect = clusterB.disconnect({ drainTimeout: 0 })
    await Promise.all([outerDisconnect, nestedDisconnect])
    unsub()

    expect(nestedDisconnect).not.toBeNull()
    expect(retireSpyB).toHaveBeenCalledTimes(1)
    await expect(queuedB).rejects.toBeInstanceOf(KafkaJSConnectionError)
    await expect(writtenB).rejects.toThrow()
    expect(clusterB.coordinatorRegistry.draining.size).toBe(0)
  })

  test('shared SASL blackout gates stale scoped dispatch while authenticated ordinary sibling continues serving', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      profile: 'sasl',
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 2, port: 9093 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 5,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()
    const ordinaryBroker2 = await cluster.findBroker({ nodeId: '2' })
    expect(ordinaryBroker2.isConnected()).toBe(true)
    expect(ordinaryBroker2.connectionPool.pool[0].isAuthenticated()).toBe(true)

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG = await cluster.resolveCoordinator(leaseG)
    const coordConnection = bindingG.transport.pool.pool[0]
    expect(coordConnection.isConnected()).toBe(true)
    expect(coordConnection.isAuthenticated()).toBe(true)
    expect(bindingG.transport.pool.setupStates).toBe(ordinaryBroker2.connectionPool.setupStates)

    const saslBefore = scripted
      .requests()
      .filter(
        ({ api, node }) => node === 2 && (api === 'SaslHandshake' || api === 'SaslAuthenticate')
      ).length

    const gOnWrite = jest.fn()
    const sendPromise = cluster.sendToCoordinator(
      leaseG,
      (broker) => {
        // Between registry readiness and RPC dispatch, the coordinator session becomes stale and
        // another role populates the shared address-wide SASL blackout for 127.0.0.1:9093.
        coordConnection.authenticatedAt = null
        ordinaryBroker2.connectionPool.recordAuthenticationFailure('peer SASL failure')
        return broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'g-blackout' })
      },
      { binding: bindingG, onWrite: gOnWrite }
    )

    await expect(sendPromise).rejects.toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(gOnWrite).not.toHaveBeenCalled()
    expect(
      scripted
        .requests()
        .filter(
          ({ api, node }) => node === 2 && (api === 'SaslHandshake' || api === 'SaslAuthenticate')
        )
    ).toHaveLength(saslBefore)
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === GROUP_G)
    ).toHaveLength(0)

    // The already-authenticated ordinary sibling on the same listener continues serving untouched.
    await ordinaryBroker2.heartbeat({
      groupId: 'ordinary-group',
      groupGenerationId: 1,
      memberId: 'ordinary-alive',
    })
    expect(
      scripted
        .requests()
        .filter(({ api, fields }) => api === 'Heartbeat' && fields.groupId === 'ordinary-group')
    ).toHaveLength(1)

    leaseG.release()
  })

  test('scoped reconnect refuses pre-built request unwritten when renegotiated ApiVersions excludes its version', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 2, port: 9093 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 5,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])
    const sharedTransport = bindingG.transport
    expect(sharedTransport.broker.versions[apiKeys.Heartbeat]).toEqual({
      minVersion: 4,
      maxVersion: 4,
    })

    // On the replacement socket, node 2 advertises a narrowed Heartbeat range (v0-v3) that
    // excludes the v4 Heartbeat request pre-built from the old lookup table.
    const defaultAnswer = scripted.apiVersionsAnswer()
    const narrowedApiKeys = defaultAnswer.apiKeys.map((entry) =>
      entry.apiKey === apiKeys.Heartbeat ? { ...entry, minVersion: 0, maxVersion: 3 } : entry
    )
    scripted.answer('ApiVersions', (_fields, { node }) =>
      node === 2 ? { ...defaultAnswer, apiKeys: narrowedApiKeys } : defaultAnswer
    )

    const gOnWrite = jest.fn()
    const error = await cluster
      .sendToCoordinator(
        leaseG,
        async (broker) => {
          await sharedTransport.pool.destroy({ drainTimeout: 0 })
          expect(broker.isConnected()).toBe(false)
          return broker.heartbeat({
            groupId: GROUP_G,
            groupGenerationId: 1,
            memberId: 'g-stale-v4',
          })
        },
        { binding: bindingG, onWrite: gOnWrite }
      )
      .catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error.retriable).toBe(true)
    expect(error).not.toBeInstanceOf(KafkaJSConnectionError)
    expect(gOnWrite).not.toHaveBeenCalled()
    expect(scripted.requests().filter(({ api }) => api === 'Heartbeat')).toHaveLength(0)
    expect(sharedTransport.broker.versions[apiKeys.Heartbeat]).toEqual({
      minVersion: 0,
      maxVersion: 3,
    })
    expect(sharedTransport.broker.isConnected()).toBe(true)
    expect(sharedTransport.retired).toBe(false)

    // Supported RPCs continue cleanly on the renegotiated transport for coalesced peer H.
    const answerH = await cluster.sendToCoordinator(
      leaseH,
      (broker) =>
        broker.findGroupCoordinator({
          groupId: GROUP_H,
          coordinatorType: COORDINATOR_TYPES.GROUP,
        }),
      { binding: bindingH }
    )
    expect(answerH.coordinator.nodeId).toBe(2)

    leaseG.release()
    leaseH.release()
  })

  test('seed-only rebootstrap reserves outgoing seed drain before coordinator reset observers can reenter zero-bound disconnect', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const emitter = new InstrumentationEventEmitter()
    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      instrumentationEmitter: emitter,
      requestTimeout: 30000,
    })
    clusters.push(cluster)

    // Seed-only state: connect without refreshing Metadata so the old seed has no ordinary-table alias.
    await cluster.connect()
    expect(Object.keys(cluster.brokerPool.brokers)).toHaveLength(0)
    const oldSeed = cluster.brokerPool.seedBroker
    expect(oldSeed).toBeTruthy()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG = await cluster.resolveCoordinator(leaseG)
    expect(bindingG.port).toBe(9092)

    // Hold a written request on the old seed broker.
    const holdOldSeed = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'old-seed-held',
    })
    const oldSeedReq = oldSeed.heartbeat({
      groupId: 'seed-only-group',
      groupGenerationId: 1,
      memberId: 'old-seed-held',
    })
    await holdOldSeed.arrived()

    // Hold a written coordinator RPC and queue a second so coordinatorRegistry.reset() synchronously
    // revokes the queued entry and triggers the queue-size observer during onBeforeRetire.
    const holdCoordWritten = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'coord-seed-written',
    })
    const coordWritten = cluster.sendToCoordinator(leaseG, (broker) =>
      broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'coord-seed-written' })
    )
    await holdCoordWritten.arrived()

    const coordQueued = cluster.sendToCoordinator(
      leaseG,
      (broker) =>
        broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'coord-seed-queued' }),
      { binding: bindingG }
    )
    await flushMicrotasks()

    let observedOldSeedReserved = false
    let observedSeedSwapped = false
    let nestedDisconnect = null
    const unsub = emitter.addListener(networkEvents.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      if (event.payload.queueSize === 0 && !nestedDisconnect) {
        observedSeedSwapped = cluster.brokerPool.seedBroker !== oldSeed
        observedOldSeedReserved = cluster.brokerPool.draining.has(oldSeed)
        nestedDisconnect = cluster.disconnect({ drainTimeout: 0 })
      }
    })

    const rebootstrapResult = await cluster.brokerPool.rebootstrap('required').catch((e) => e)
    unsub()

    expect(nestedDisconnect).not.toBeNull()
    expect(observedSeedSwapped).toBe(true)
    expect(observedOldSeedReserved).toBe(true)
    await nestedDisconnect

    expect(rebootstrapResult).toBeInstanceOf(KafkaJSConnectionError)
    expect(oldSeed.retired).toBe(true)
    expect(oldSeed.isConnected()).toBe(false)
    await expect(oldSeedReq).rejects.toThrow()
    await expect(coordQueued).rejects.toBeInstanceOf(KafkaJSConnectionError)
    await expect(coordWritten).rejects.toThrow()
    expect(cluster.brokerPool.draining.size).toBe(0)
    expect(cluster.coordinatorRegistry.draining.size).toBe(0)
  })

  test('discovery stops acquiring subsequent cold peers once the last lease releases or a newer attempt supersedes during a held dial', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 3, host: '127.0.0.1', port: 9094 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
        { nodeId: 3, host: '127.0.0.1', port: 9094, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 5000,
        connectionTimeoutMax: 5000,
        reconnectBackoff: 0,
        reconnectBackoffMax: 0,
      },
      () => 1
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      setupPolicy,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()
    expect(cluster.brokerPool.brokers['2'].isConnected()).toBe(false)
    expect(cluster.brokerPool.brokers['3'].isConnected()).toBe(false)

    // Part 1: last lease releases while peer A (node 2) has a cold dial held, then peer A fails ->
    // discovery stops immediately without opening any socket or sending frames to cold peer B (node 3).
    scripted.blackhole(2)
    mockPeerOrder = () => ['2', '3']

    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve1 = cluster.resolveCoordinator(lease1).catch((e) => e)
    await flushMicrotasks()
    expect(scripted.heldDialsTo(2)).toBe(1)

    lease1.release()
    const heldA1 = scripted.heldDials.find(({ node, socket }) => node.id === 2 && !socket.destroyed)
    expect(heldA1).toBeTruthy()
    heldA1.socket.emit(
      'error',
      Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    )
    heldA1.socket.destroy()
    await flushMicrotasks(12)

    expect(await resolve1).toBeInstanceOf(KafkaJSConnectionError)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9094 })).toBe(0)
    expect(scripted.log.filter(({ node }) => node === 3)).toHaveLength(0)

    // Part 2: a forced challenger physically supersedes while peer A (node 2) has a cold dial held,
    // then peer A fails -> superseded attempt follows the winner and opens zero sockets/frames on peer B.
    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    mockPeerOrder = () => ['2', '3']
    const resolve2 = cluster.resolveCoordinator(lease2)
    await flushMicrotasks()
    expect(scripted.heldDialsTo(2)).toBe(1)

    mockPeerOrder = () => ['1']
    const winner = await cluster.resolveCoordinator(lease2, { force: true })
    expect(winner.nodeId).toBe(1)

    const heldA2 = scripted.heldDials.find(({ node, socket }) => node.id === 2 && !socket.destroyed)
    expect(heldA2).toBeTruthy()
    heldA2.socket.emit(
      'error',
      Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    )
    heldA2.socket.destroy()
    await flushMicrotasks(12)

    expect(await resolve2).toBe(winner)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9094 })).toBe(0)
    expect(scripted.log.filter(({ node }) => node === 3)).toHaveLength(0)

    lease2.release()
  })

  test('seed-only cold acquisition refusal maps to KafkaJSBrokerNotFound with original transport cause and runs Metadata recovery', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )

    // Part A: raw seed-only discovery against a cold refused seed maps to KafkaJSBrokerNotFound
    // carrying the original KafkaJSConnectionError cause.
    scripted.down(1)
    const rawCluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(rawCluster)

    const rawLease = rawCluster.acquireCoordinatorLease({ key: GROUP_G })
    const rawAttempt = {
      id: 1,
      lifecycle: rawCluster.coordinatorRegistry.lifecycle,
      slot: rawLease.slot,
      coordinatorType: COORDINATOR_TYPES.GROUP,
      key: GROUP_G,
      written: false,
      cancelled: false,
      settled: false,
      supersededBy: null,
      activeProbe: null,
      retrier: rawCluster.retryFor(),
    }
    const rawErr = await rawCluster.coordinatorRegistry
      .discoverMetadata(rawAttempt, {
        attemptGuard: () => null,
        createOnPhysicalWrite: () => () => {},
      })
      .catch((e) => e)
    expect(rawErr).toBeInstanceOf(KafkaJSBrokerNotFound)
    expect(rawErr.cause).toBeInstanceOf(KafkaJSConnectionError)
    rawLease.release()

    // Part B: full resolveCoordinator runs the outer Metadata recovery branch and succeeds on retry
    // once the seed becomes reachable.
    const recoveryCluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 1 },
    })
    clusters.push(recoveryCluster)

    let recoveryRefreshCount = 0
    const origRefresh = recoveryCluster.refreshMetadataBestEffort.bind(recoveryCluster)
    jest.spyOn(recoveryCluster, 'refreshMetadataBestEffort').mockImplementation(async (...args) => {
      recoveryRefreshCount += 1
      scripted.up(1)
      return origRefresh(...args)
    })

    const recoveryLease = recoveryCluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await recoveryCluster.resolveCoordinator(recoveryLease)
    expect(recoveryRefreshCount).toBe(1)
    expect(
      scripted.requests().filter(({ api }) => api === 'Metadata').length
    ).toBeGreaterThanOrEqual(1)
    expect(binding.nodeId).toBe(1)
    expect(binding.port).toBe(9092)
    recoveryLease.release()

    // Part C: a non-transport failure during seed acquisition (a rejected login) decides the lookup
    // as refused, with that failure as its cause, and runs no Metadata recovery.
    const authCluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(authCluster)

    const refreshSpy = jest.spyOn(authCluster, 'refreshMetadataBestEffort')
    jest
      .spyOn(authCluster.brokerPool, 'findConnectedBroker')
      .mockRejectedValueOnce(new KafkaJSSASLAuthenticationError('bad credentials'))

    const authLease = authCluster.acquireCoordinatorLease({ key: GROUP_G })
    const authErr = await authCluster.resolveCoordinator(authLease).catch((e) => e)
    expect(authErr).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(authErr.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(lookupOutcomeOf(authErr)).toBe(LOOKUP_OUTCOMES.REFUSED)
    expect(refreshSpy).not.toHaveBeenCalled()
    authLease.release()
  })

  test('active unlisted coordinator binding retains shared setup backoff across failed reconnects and keeps it only for the maximum backoff after retirement', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    // Only node 1 (9092) is configured and advertised in Metadata; node 101 (19092) is unlisted.
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 101, port: 19092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      setupPolicy: ConnectionSetupPolicy.resolve(
        {
          connectionTimeout: 1000,
          connectionTimeoutMax: 4000,
          reconnectBackoff: 100,
          reconnectBackoffMax: 400,
        },
        () => 0.5
      ),
    })
    clusters.push(cluster)

    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP = cluster.resolveCoordinator(lease)
    await jest.advanceTimersByTimeAsync(10)
    const binding = await resolveP
    expect(binding.nodeId).toBe(101)
    expect(binding.port).toBe(19092)

    const setupStates = cluster.brokerPool.setupStates
    expect(binding.transport.pool.setupStates).toBe(setupStates)
    expect(setupStates.refs.get('127.0.0.1:19092')).toBe(1)

    // Drop the unlisted coordinator socket and fail a reconnect while the binding remains live.
    scripted.brokerDisconnect(101, 1)
    scripted.down(101)
    await jest.advanceTimersByTimeAsync(1)
    expect(binding.transport.broker.isConnected()).toBe(false)

    const failedSend = cluster
      .sendToCoordinator(
        lease,
        (broker) => broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'm1' }),
        { binding }
      )
      .catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(await failedSend).toBeInstanceOf(KafkaJSConnectionError)

    // Backoff entry persists after setup token finishes because the active binding retains the endpoint.
    expect(setupStates.live.has('127.0.0.1:19092')).toBe(false)
    const afterFail = setupStates.state('127.0.0.1:19092', performance.now())
    expect(afterFail.failures).toBe(1)
    expect(afterFail.waitMs).toBeGreaterThan(0)

    // Metadata refresh (which does not list 127.0.0.1:19092) does not prune the live coordinator's state.
    const refreshDuringBackoff = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshDuringBackoff
    expect(setupStates.refs.get('127.0.0.1:19092')).toBe(1)
    expect(setupStates.state('127.0.0.1:19092', performance.now()).failures).toBe(1)

    // Next reconnect setup observes the backed-off timeout and remaining wait.
    const nextSetup = binding.transport.pool.beginSetup()
    expect(nextSetup.timeout).toBe(2000)
    expect(nextSetup.waitMs()).toBeGreaterThan(0)
    nextSetup.cancel()

    // Retiring the transport stops protecting the address: its failure stays until the maximum
    // backoff after the failure, then leaves with no further access.
    lease.release()
    await jest.advanceTimersByTimeAsync(10)
    expect(binding.transport.retired).toBe(true)
    expect(setupStates.refs.has('127.0.0.1:19092')).toBe(false)
    expect(setupStates.entries.has('127.0.0.1:19092')).toBe(true)
    await jest.advanceTimersByTimeAsync(400)
    expect(setupStates.entries.has('127.0.0.1:19092')).toBe(false)
    expect(setupStates.timer).toBeNull()
  })

  test('seed-only discovery stops rotating and retrying to second seed once the last lease releases during a held dial', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 2, port: 9093 })
    )
    scripted.blackhole(1)

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092', '127.0.0.1:9093'],
      retry: { retries: 2, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    // Empty broker table: discovery falls back to seed acquisition against seed A (9092).
    expect(cluster.brokerPool.getNodeIds()).toHaveLength(0)

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP = cluster.resolveCoordinator(lease).catch((e) => e)
    await flushMicrotasks()
    expect(scripted.heldDialsTo(1)).toBe(1)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(0)

    // Last lease releases while seed A is held in TCP setup; resolve settles immediately.
    lease.release()
    expect(await resolveP).toBeInstanceOf(KafkaJSConnectionError)

    // Failing seed A must not rotate to or dial seed B (9093) even with retries available.
    const heldA = scripted.heldDials.find(({ node, socket }) => node.id === 1 && !socket.destroyed)
    expect(heldA).toBeTruthy()
    heldA.socket.emit(
      'error',
      Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    )
    heldA.socket.destroy()
    await flushMicrotasks(12)
    await new Promise((resolve) => setTimeout(resolve, 20))

    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(0)
    expect(scripted.log.filter(({ node }) => node === 2)).toHaveLength(0)
  })

  test('revalidates coordinator ownership after reentrant caller guard, method guard, batch guard, and pre-write hook at final queue admission', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
    scripted.answer('OffsetCommit', ({ topics }) => ({
      throttleTime: 0,
      responses: topics.map(({ name, partitions }) => ({
        topic: name,
        partitions: partitions.map(({ partitionIndex }) => ({
          partition: partitionIndex,
          errorCode: 0,
        })),
      })),
    }))
    scripted.answer('OffsetFetch', ({ groups }) => ({
      throttleTime: 0,
      groups: groups.map(({ groupId }) => ({ groupId, errorCode: 0, topics: [] })),
    }))

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      maxInFlightRequests: 1,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const bindingH = await cluster.resolveCoordinator(leaseH)

    // 1) Single-send reentrant frame-length caller guard at pending dequeue invalidates G's binding
    //    and returns null while H retains the same transport.
    const leaseG1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG1 = await cluster.resolveCoordinator(leaseG1)
    expect(bindingG1.transport).toBe(bindingH.transport)

    const holdH1 = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'h-hold-1',
    })
    const hReq1 = cluster.sendToCoordinator(
      leaseH,
      (broker) =>
        broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-hold-1' }),
      { binding: bindingH }
    )
    await holdH1.arrived()

    let callerGuardFrameCalls = 0
    let onWriteAfterCallerGuard = false
    const gReq1 = cluster
      .sendToCoordinator(
        leaseG1,
        (broker) =>
          broker.heartbeat({
            groupId: GROUP_G,
            groupGenerationId: 1,
            memberId: 'g-reentrant-caller-guard',
          }),
        {
          binding: bindingG1,
          guard: (frameLength) => {
            if (frameLength != null) {
              callerGuardFrameCalls += 1
              cluster.coordinatorRegistry.invalidateBinding(leaseG1, bindingG1)
            }
            return null
          },
          onWrite: () => {
            onWriteAfterCallerGuard = true
          },
        }
      )
      .catch((e) => e)
    await flushMicrotasks()

    holdH1.release()
    await expect(hReq1).resolves.toMatchObject({ errorCode: 0 })
    expect(await gReq1).toBeInstanceOf(KafkaJSConnectionError)
    expect(callerGuardFrameCalls).toBe(1)
    expect(onWriteAfterCallerGuard).toBe(false)
    expect(
      scripted
        .requests()
        .filter(
          ({ api, fields }) =>
            api === 'Heartbeat' && fields?.memberId === 'g-reentrant-caller-guard'
        )
    ).toHaveLength(0)

    // 2) Reentrant Broker method-level guard on OffsetCommit releases G and returns null.
    const bindingG2 = await cluster.resolveCoordinator(leaseG1)
    expect(bindingG2.transport).toBe(bindingH.transport)

    let methodGuardFrameCalls = 0
    const gReq2 = cluster
      .sendToCoordinator(
        leaseG1,
        (broker) =>
          broker.offsetCommit(
            {
              groupId: GROUP_G,
              groupGenerationId: 1,
              memberId: 'g-reentrant-method-guard',
              topics: [{ topic: 'topic-a', partitions: [{ partition: 0, offset: '1' }] }],
            },
            {
              guard: (frameLength) => {
                if (frameLength != null) {
                  methodGuardFrameCalls += 1
                  leaseG1.release()
                }
                return null
              },
            }
          ),
        { binding: bindingG2 }
      )
      .catch((e) => e)
    expect(await gReq2).toBeInstanceOf(KafkaJSConnectionError)
    expect(methodGuardFrameCalls).toBe(1)
    expect(scripted.requests().filter(({ api }) => api === 'OffsetCommit')).toHaveLength(0)

    // 3) Batch-send reentrant frame-length guard releases one member (G) at pending dequeue.
    const leaseG3 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG3 = await cluster.resolveCoordinator(leaseG3)
    expect(bindingG3.transport).toBe(bindingH.transport)

    const holdH2 = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'h-hold-2',
    })
    const hReq2 = cluster.sendToCoordinator(
      leaseH,
      (broker) =>
        broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-hold-2' }),
      { binding: bindingH }
    )
    await holdH2.arrived()

    let batchGuardFrameCalls = 0
    const batchReq = cluster
      .sendCoordinatorBatch(
        [
          { lease: leaseG3, binding: bindingG3 },
          { lease: leaseH, binding: bindingH },
        ],
        (broker) =>
          broker.offsetFetch({
            groups: [
              { groupId: GROUP_G, topics: [] },
              { groupId: GROUP_H, topics: [] },
            ],
          }),
        {
          guard: (frameLength) => {
            if (frameLength != null) {
              batchGuardFrameCalls += 1
              leaseG3.release()
            }
            return null
          },
        }
      )
      .catch((e) => e)
    await flushMicrotasks()

    holdH2.release()
    await expect(hReq2).resolves.toMatchObject({ errorCode: 0 })
    expect(await batchReq).toBeInstanceOf(KafkaJSConnectionError)
    expect(batchGuardFrameCalls).toBe(1)
    expect(scripted.requests().filter(({ api }) => api === 'OffsetFetch')).toHaveLength(0)

    // 4) Reentrant pre-write onWrite hook releases G immediately before socket.write.
    const leaseG4 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG4 = await cluster.resolveCoordinator(leaseG4)
    expect(bindingG4.transport).toBe(bindingH.transport)

    let onWriteCalls = 0
    let afterWriteRan = false
    const gReq4 = cluster
      .sendToCoordinator(
        leaseG4,
        (broker) =>
          broker.heartbeat({
            groupId: GROUP_G,
            groupGenerationId: 1,
            memberId: 'g-reentrant-onwrite',
          }),
        {
          binding: bindingG4,
          onWrite: () => {
            onWriteCalls += 1
            leaseG4.release()
            return () => {
              afterWriteRan = true
            }
          },
        }
      )
      .catch((e) => e)
    expect(await gReq4).toBeInstanceOf(KafkaJSConnectionError)
    expect(onWriteCalls).toBe(1)
    expect(afterWriteRan).toBe(false)
    expect(
      scripted
        .requests()
        .filter(
          ({ api, fields }) => api === 'Heartbeat' && fields?.memberId === 'g-reentrant-onwrite'
        )
    ).toHaveLength(0)

    // H continues succeeding on the same physical transport.
    await expect(
      cluster.sendToCoordinator(
        leaseH,
        (broker) =>
          broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'h-final-ok' }),
        { binding: bindingH }
      )
    ).resolves.toMatchObject({ errorCode: 0 })
    expect(bindingH.transport.retired).toBe(false)

    leaseH.release()
  })

  test('cancels discovery retry backoff timers immediately on last lease release, disconnect, and supersession while preserving remaining owners', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 101, host: '127.0.0.1', port: 19092 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))

    let mode = 'not-available'
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      if (mode === 'not-available') {
        return coordinatorEntry({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: GROUP_COORDINATOR_NOT_AVAILABLE,
        })
      }
      if (mode === 'down-transport') {
        return coordinatorEntry({ key, nodeId: 101, port: 19092 })
      }
      return coordinatorEntry({ key, nodeId: 1, port: 9092 })
    })

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      connectionsMaxIdle: 0,
      retry: { retries: 5, initialRetryTime: 60000, maxRetryTime: 60000, factor: 0 },
    })
    clusters.push(cluster)

    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP
    expect(jest.getTimerCount()).toBe(0)

    // 1) GROUP_COORDINATOR_NOT_AVAILABLE backoff: releasing one of two leases preserves the
    //    scheduled retry; releasing the last lease cancels the timer immediately before 60s expires.
    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve1 = cluster.resolveCoordinator(lease1).catch((e) => e)
    const resolve2 = cluster.resolveCoordinator(lease2).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)

    const slot1 = lease1.slot
    expect(slot1.activeAttempts.size).toBe(1)
    expect(jest.getTimerCount()).toBe(1)

    lease1.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve1).toBeInstanceOf(KafkaJSConnectionError)
    expect(slot1.activeAttempts.size).toBe(1)
    expect(jest.getTimerCount()).toBe(1)

    lease2.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve2).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)
    expect(slot1.activeAttempts.size).toBe(0)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)

    // 2) Superseded attempt asleep in its backoff clears its timer immediately and follows winner.
    const leaseSup = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveOld = cluster.resolveCoordinator(leaseSup)
    await jest.advanceTimersByTimeAsync(10)

    const oldAttempt = [...leaseSup.slot.activeAttempts][0]
    expect(oldAttempt.delayCancelers.size).toBe(1)
    expect(jest.getTimerCount()).toBe(1)

    mode = 'ok'
    const winnerP = cluster.resolveCoordinator(leaseSup, { force: true })
    await jest.advanceTimersByTimeAsync(10)
    const winner = await winnerP

    expect(oldAttempt.delayCancelers.size).toBe(0)
    expect(jest.getTimerCount()).toBe(0)
    expect(await resolveOld).toBe(winner)
    leaseSup.release()
    await jest.advanceTimersByTimeAsync(10)

    // 3) A failed coordinator transport setup schedules no backoff: the attempt rejects at once and
    //    the caller's retry policy owns the next try. The retired transport's address keeps its
    //    failure only under the shared setup state's one retention timer.
    scripted.down(101)
    mode = 'down-transport'
    const leaseSetup = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveSetup = cluster.resolveCoordinator(leaseSetup).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(await resolveSetup).toBeInstanceOf(KafkaJSConnectionError)
    expect(leaseSetup.slot.activeAttempts.size).toBe(0)
    const { setupStates } = cluster.brokerPool
    expect(setupStates.refs.has('127.0.0.1:19092')).toBe(false)
    expect(setupStates.state('127.0.0.1:19092', performance.now()).failures).toBe(1)
    expect(setupStates.timer).not.toBeNull()
    expect(jest.getTimerCount()).toBe(1)
    leaseSetup.release()
    await jest.advanceTimersByTimeAsync(10)

    // 4) A discovery backoff timer is cancelled immediately on disconnect.
    mode = 'not-available'
    const leaseOuter = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveOuter = cluster.resolveCoordinator(leaseOuter).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)

    expect(leaseOuter.slot.activeAttempts.size).toBe(1)
    expect(setupStates.timer).not.toBeNull()
    expect(jest.getTimerCount()).toBe(2)

    const disconnectP = cluster.disconnect({ drainTimeout: 0 })
    await jest.advanceTimersByTimeAsync(0)
    await disconnectP
    expect(await resolveOuter).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)
    expect(leaseOuter.slot.activeAttempts.size).toBe(0)
  })

  test('cancels discovery before its retry backoff starts when the last lease is released after a failed try, arming no timer and sending no further FindCoordinator', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({
        key: coordinatorKeys[0],
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: GROUP_COORDINATOR_NOT_AVAILABLE,
      })
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      connectionsMaxIdle: 0,
      retry: { retries: 5, initialRetryTime: 60000, maxRetryTime: 60000, factor: 0 },
    })
    clusters.push(cluster)

    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP
    expect(jest.getTimerCount()).toBe(0)

    // The retry log line runs synchronously after the failed try and before the retrier asks
    // for its backoff, so releasing there lands exactly in that window.
    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const slot = lease.slot
    const releaseInWindow = jest.fn(() => lease.release())
    jest.spyOn(cluster.coordinatorRegistry.logger, 'debug').mockImplementation((message) => {
      if (message === 'Group coordinator not available, retrying...') releaseInWindow()
    })

    const resolveP = cluster.resolveCoordinator(lease).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    const findCoordinatorCalls = () =>
      scripted.requests().filter(({ api }) => api === 'FindCoordinator').length

    const error = await resolveP
    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(error.message).toBe(`Coordinator lease for group "${GROUP_G}" was released`)
    expect(releaseInWindow).toHaveBeenCalledTimes(1)
    expect(findCoordinatorCalls()).toBe(1)
    expect(slot.activeAttempts.size).toBe(0)
    expect(jest.getTimerCount()).toBe(0)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)

    await jest.advanceTimersByTimeAsync(120000)
    expect(findCoordinatorCalls()).toBe(1)
    expect(releaseInWindow).toHaveBeenCalledTimes(1)
  })

  describe("a plain failure of the only broker's FindCoordinator", () => {
    const failure = new Error('unexpected probe failure')

    /**
     * Resolves the coordinator of one group on a one-broker cluster whose probe `fail` scripts.
     * @param {(probe: jest.SpyInstance) => void} fail
     * @returns {Promise<{ outcome: *, probe: jest.SpyInstance }>}
     */
    const lookUpOnOneBroker = async (fail) => {
      const scripted = new ScriptedCluster({
        schedule: new Schedule(),
        nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
      })
      scripted.answer('Metadata', () => ({
        brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
        controllerId: 1,
        topics: [],
        errorCode: 0,
      }))
      scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
        coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
      )
      const cluster = createTestCluster({
        scripted,
        brokers: ['127.0.0.1:9092'],
        retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 2 },
      })
      clusters.push(cluster)
      await cluster.connect()
      await cluster.refreshMetadata()

      const probe = jest.spyOn(await cluster.findBroker({ nodeId: '1' }), 'findGroupCoordinator')
      fail(probe)
      const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
      const outcome = await cluster.resolveCoordinator(lease).catch((e) => e)
      lease.release()
      return { outcome, probe }
    }

    test('is transient: the lookup asks again and takes the next answer', async () => {
      const { outcome, probe } = await lookUpOnOneBroker((spy) =>
        spy.mockRejectedValueOnce(failure)
      )

      expect(outcome).not.toBeInstanceOf(Error)
      expect(outcome.port).toBe(9092)
      expect(probe).toHaveBeenCalledTimes(2)
    })

    test('is transient: a lookup that meets it on every try spends its retries and ends unavailable, never with it raw', async () => {
      const { outcome, probe } = await lookUpOnOneBroker((spy) => spy.mockRejectedValue(failure))

      expect(outcome).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
      expect(outcome.cause).toBe(failure)
      expect(lookupOutcomeOf(outcome)).toBe(LOOKUP_OUTCOMES.UNAVAILABLE)
      expect(probe).toHaveBeenCalledTimes(3)
    })
  })

  test('releasing the last discovery lease during a held seed dial preserves shared setup for a waiting ordinary caller without recording endpoint failure backoff', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 2, port: 9093 })
    )
    scripted.blackhole(1)

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092', '127.0.0.1:9093'],
      retry: { retries: 2, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP = cluster.resolveCoordinator(lease).catch((e) => e)
    await flushMicrotasks()
    expect(scripted.heldDialsTo(1)).toBe(1)
    expect(cluster.brokerPool.seedBroker).toBeTruthy()

    // An independent ordinary caller joins the same seed broker while TCP setup is held.
    const ordinaryConnectP = cluster.brokerPool.seedBroker.connect()
    await flushMicrotasks()

    // Releasing the last discovery lease settles discovery immediately without aborting shared setup.
    lease.release()
    expect(await resolveP).toBeInstanceOf(KafkaJSConnectionError)

    // Completing the held TCP dial finishes the same setup episode cleanly for the ordinary caller.
    scripted.up(1)
    scripted.release(1)
    await expect(ordinaryConnectP).resolves.toBeUndefined()
    expect(cluster.brokerPool.seedBroker.isConnected()).toBe(true)

    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(0)
    expect(
      scripted.requests().filter(({ node, api }) => node === 1 && api === 'ApiVersions')
    ).toHaveLength(1)
    expect(cluster.brokerPool.setupStates.state('127.0.0.1:9092', performance.now()).failures).toBe(
      0
    )
  })

  test('cancelling discovery during dynamic seed provider await or positive reconnect backoff mutates no seed state and opens zero TCP sockets', async () => {
    // 1) Dynamic seed provider await: cancelling discovery before provider resolves must not
    //    mutate bootstrapEndpoints, advance the seed cursor, or open any TCP socket.
    const schedule1 = new Schedule()
    const scripted1 = new ScriptedCluster({
      schedule: schedule1,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    let providerCalls = 0
    let resolveSeeds = null
    const cluster1 = createTestCluster({
      scripted: scripted1,
      brokers: async () => {
        providerCalls += 1
        if (providerCalls === 1) {
          return await new Promise((resolve) => {
            resolveSeeds = resolve
          })
        }
        return ['127.0.0.1:9092', '127.0.0.1:9093']
      },
      retry: { retries: 1, initialRetryTime: 1 },
    })
    clusters.push(cluster1)

    const lease1 = cluster1.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP1 = cluster1.resolveCoordinator(lease1).catch((e) => e)
    await flushMicrotasks()
    expect(providerCalls).toBe(1)
    expect(typeof resolveSeeds).toBe('function')

    lease1.release()
    expect(await resolveP1).toBeInstanceOf(KafkaJSConnectionError)

    resolveSeeds(['127.0.0.1:9092', '127.0.0.1:9093'])
    await flushMicrotasks(12)

    expect(cluster1.connectionPoolBuilder.bootstrapEndpoints.size).toBe(0)
    expect(cluster1.brokerPool.seedBroker).toBeUndefined()
    expect(scripted1.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(0)
    expect(scripted1.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(0)

    // Next ordinary connect still starts at cursor index 0 (9092), not index 1 (9093).
    await cluster1.connect()
    expect(cluster1.brokerPool.seedBroker.connectionPool.port).toBe(9092)
    expect(scripted1.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    expect(scripted1.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(0)

    // 2) Positive endpoint reconnect backoff: cancelling discovery during pre-dial wait cancels
    //    the wait without opening a TCP socket or recording an additional endpoint failure.
    jest.useFakeTimers()
    const schedule2 = new Schedule()
    const scripted2 = new ScriptedCluster({
      schedule: schedule2,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted2.down(1)

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 1000,
        connectionTimeoutMax: 4000,
        reconnectBackoff: 5000,
        reconnectBackoffMax: 5000,
      },
      () => 1
    )

    const cluster2 = createTestCluster({
      scripted: scripted2,
      brokers: ['127.0.0.1:9092'],
      setupPolicy,
      connectionsMaxIdle: 0,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster2)

    // Seed 9092 fails once so SetupStates records 1 failure and a 5000ms reconnect backoff.
    const initialFail = cluster2.connect().catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(await initialFail).toBeInstanceOf(Error)
    expect(scripted2.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    const recordedBackoff = cluster2.brokerPool.setupStates.state(
      '127.0.0.1:9092',
      performance.now()
    )
    expect(recordedBackoff.failures).toBe(1)
    expect(recordedBackoff.waitMs).toBeGreaterThan(0)
    expect(recordedBackoff.waitMs).toBeLessThanOrEqual(5000)

    scripted2.up(1)
    const lease2 = cluster2.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP2 = cluster2.resolveCoordinator(lease2).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(scripted2.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    expect(
      cluster2.brokerPool.setupStates.state('127.0.0.1:9092', performance.now()).waitMs
    ).toBeGreaterThan(0)
    expect(jest.getTimerCount()).toBe(1)

    lease2.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolveP2).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(6000)
    expect(scripted2.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    expect(
      cluster2.brokerPool.setupStates.state('127.0.0.1:9092', performance.now()).failures
    ).toBe(1)
  })

  test('cancels discovery-triggered Metadata recovery retry backoff timers immediately on last lease release while preserving an independent concurrent refreshMetadata caller', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.down(1)

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 1000,
        connectionTimeoutMax: 1000,
        reconnectBackoff: 0,
        reconnectBackoffMax: 0,
      },
      () => 1
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      setupPolicy,
      connectionsMaxIdle: 0,
      retry: { retries: 1, initialRetryTime: 60000, maxRetryTime: 60000, factor: 0 },
    })
    clusters.push(cluster)

    const refreshSpy = jest.spyOn(cluster, 'refreshMetadata')

    // 1) Cold seed exhaustion enters Metadata recovery backoff; releasing the last lease drops
    //    active timers to zero immediately before the 60s backoff expires.
    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve1 = cluster.resolveCoordinator(lease1).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(refreshSpy).toHaveBeenCalledTimes(0)
    expect(jest.getTimerCount()).toBe(1)

    // Exhaust direct seed retry so discovery enters refreshMetadataBestEffort() recovery backoff.
    await jest.advanceTimersByTimeAsync(60010)
    expect(refreshSpy).toHaveBeenCalledTimes(1)
    expect(jest.getTimerCount()).toBe(1)

    lease1.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve1).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)

    // 2) When an independent refreshMetadata() caller shares the recovery episode, releasing the
    //    last discovery lease settles discovery immediately while keeping the refresh alive.
    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve2 = cluster.resolveCoordinator(lease2).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    await jest.advanceTimersByTimeAsync(60010)
    expect(refreshSpy).toHaveBeenCalledTimes(2)
    expect(jest.getTimerCount()).toBe(1)

    const independentRefreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(0)
    expect(refreshSpy).toHaveBeenCalledTimes(3)

    lease2.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve2).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(1)

    scripted.up(1)
    await jest.advanceTimersByTimeAsync(60010)
    await expect(independentRefreshP).resolves.toBeUndefined()
    expect(cluster.brokerPool.getNodeIds()).toEqual(['1'])
    expect(jest.getTimerCount()).toBe(0)
  })

  test('cancels recovery seed endpoint reconnect backoff immediately on last lease release while preserving an independent concurrent refreshMetadata caller', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })

    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.down(1)

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 1000,
        connectionTimeoutMax: 4000,
        reconnectBackoff: 5000,
        reconnectBackoffMax: 5000,
      },
      () => 1
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      setupPolicy,
      connectionsMaxIdle: 0,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    const refreshSpy = jest.spyOn(cluster, 'refreshMetadata')

    // 1) Cold seed fails once (recording positive endpoint backoff) and enters Metadata recovery;
    //    releasing the last discovery lease during the recovery seed's endpoint reconnect wait
    //    clears the timer immediately, opens zero additional dials, and adds no failure backoff.
    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve1 = cluster.resolveCoordinator(lease1).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(refreshSpy).toHaveBeenCalledTimes(1)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    const backoffBeforeRelease = cluster.brokerPool.setupStates.state(
      '127.0.0.1:9092',
      performance.now()
    )
    expect(backoffBeforeRelease.failures).toBe(1)
    expect(backoffBeforeRelease.waitMs).toBeGreaterThan(0)
    expect(jest.getTimerCount()).toBe(1)

    scripted.up(1)
    lease1.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve1).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)

    await jest.advanceTimersByTimeAsync(6000)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(1)
    expect(cluster.brokerPool.setupStates.state('127.0.0.1:9092', performance.now()).failures).toBe(
      1
    )

    // 2) An independent concurrent refreshMetadata() joining the same recovery episode keeps the
    //    recovery seed's endpoint reconnect wait alive after the last discovery lease releases.
    scripted.down(1)
    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve2 = cluster.resolveCoordinator(lease2).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(refreshSpy).toHaveBeenCalledTimes(2)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(2)
    const secondBackoff = cluster.brokerPool.setupStates.state('127.0.0.1:9092', performance.now())
    expect(secondBackoff.failures).toBe(2)
    expect(secondBackoff.waitMs).toBeGreaterThan(0)
    expect(jest.getTimerCount()).toBe(1)

    const independentRefreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(0)
    expect(refreshSpy).toHaveBeenCalledTimes(3)

    lease2.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve2).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(1)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(2)

    scripted.up(1)
    await jest.advanceTimersByTimeAsync(5010)
    await expect(independentRefreshP).resolves.toBeUndefined()
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9092 })).toBe(3)
    expect(cluster.brokerPool.getNodeIds()).toEqual(['1'])
    expect(cluster.brokerPool.setupStates.state('127.0.0.1:9092', performance.now()).failures).toBe(
      0
    )
    expect(jest.getTimerCount()).toBe(0)
  })

  test('completes a discovery-owned Metadata REBOOTSTRAP_REQUIRED recovery even when its reset revokes the sole discovery owner', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    const emitter = new InstrumentationEventEmitter()
    const rebootstrapEvents = []
    emitter.addListener(CLUSTER_REBOOTSTRAP, (event) => rebootstrapEvents.push(event.payload))

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 5000,
        connectionTimeoutMax: 5000,
        reconnectBackoff: 0,
        reconnectBackoffMax: 0,
      },
      () => 1
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092', '127.0.0.1:9093'],
      setupPolicy,
      instrumentationEmitter: emitter,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    // Pre-populate stale metadata/cache entries while keeping the broker table empty so discovery
    // hits the cold-seed refusal path and owns the resulting Metadata recovery as sole caller.
    cluster.brokerPool.metadata = { brokers: [], topicMetadata: [] }
    cluster.brokerPool.metadataExpireAt = performance.now() + 60000
    cluster.metadataCache.update({
      brokers: [{ nodeId: 1 }],
      topicMetadata: [
        {
          topic: 'stale-topic',
          partitionMetadata: [{ partitionId: 0, leader: 1, leaderEpoch: 7 }],
        },
      ],
    })
    expect(cluster.metadataCache.leaderEpoch('stale-topic', 0)).toBe(7)

    let seedDuringMetadata = null
    scripted.down(1)
    scripted.answer('Metadata', () => {
      seedDuringMetadata = cluster.brokerPool.seedBroker
      return {
        brokers: [{ nodeId: 2, host: '127.0.0.1', port: 9093, rack: null }],
        controllerId: 2,
        topics: [],
        errorCode: 129,
      }
    })

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const result = await cluster.resolveCoordinator(lease).catch((e) => e)
    await flushMicrotasks()

    expect(result).toBeInstanceOf(KafkaJSConnectionError)
    expect(seedDuringMetadata).toBeTruthy()
    expect(cluster.brokerPool.seedBroker).toBeTruthy()
    expect(cluster.brokerPool.seedBroker).not.toBe(seedDuringMetadata)
    expect(seedDuringMetadata.retired).toBe(true)
    expect(cluster.brokerPool.recoveries).toBe(1)
    expect(cluster.brokerPool.metadata).toBeNull()
    expect(cluster.brokerPool.metadataExpireAt).toBeNull()
    expect(cluster.metadataCache.leaderEpoch('stale-topic', 0)).toBe(-1)
    expect(rebootstrapEvents).toEqual([{ reason: 'required' }])
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('cancels direct advertised-peer discovery endpoint backoff on last lease release while preserving already-armed ordinary setup', async () => {
    jest.useFakeTimers()
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )

    const setupPolicy = ConnectionSetupPolicy.resolve(
      {
        connectionTimeout: 1000,
        connectionTimeoutMax: 4000,
        reconnectBackoff: 5000,
        reconnectBackoffMax: 5000,
      },
      () => 1
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      setupPolicy,
      connectionsMaxIdle: 0,
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP

    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP

    expect(cluster.brokerPool.getNodeIds().sort()).toEqual(['1', '2'])
    expect(cluster.brokerPool.brokers['2'].isConnected()).toBe(false)
    expect(jest.getTimerCount()).toBe(0)

    // 1) A first refusal at retained advertised peer node 2 records positive setup backoff.
    scripted.down(2)
    mockPeerOrder = () => ['2']

    const failLease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const failResolve = cluster.resolveCoordinator(failLease).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    const failError = await failResolve
    expect(failError).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(failError.retryCount).toBe(0)
    expect(failError.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(failError.cause.code).toBe('ECONNREFUSED')
    failLease.release()

    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(1)
    const recordedBackoff = cluster.brokerPool.setupStates.state(
      '127.0.0.1:9093',
      performance.now()
    )
    expect(recordedBackoff.failures).toBe(1)
    expect(recordedBackoff.waitMs).toBeGreaterThan(0)
    expect(recordedBackoff.waitMs).toBeLessThanOrEqual(5000)
    expect(jest.getTimerCount()).toBe(0)

    // Start a sole discovery lease that waits in node 2's unarmed endpoint backoff timer, then
    // release it: the timer clears immediately and advancing past the backoff opens zero dials.
    scripted.up(2)
    const lease1 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve1 = cluster.resolveCoordinator(lease1).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(1)
    expect(
      cluster.brokerPool.setupStates.state('127.0.0.1:9093', performance.now()).waitMs
    ).toBeGreaterThan(0)
    expect(jest.getTimerCount()).toBe(1)

    lease1.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve1).toBeInstanceOf(KafkaJSConnectionError)
    expect(jest.getTimerCount()).toBe(0)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)

    await jest.advanceTimersByTimeAsync(6000)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(1)
    expect(scripted.log.filter(({ node }) => node === 2)).toHaveLength(0)
    expect(cluster.brokerPool.setupStates.state('127.0.0.1:9093', performance.now()).failures).toBe(
      1
    )

    // 2) Control: once TCP dial on advertised peer node 2 has armed, releasing the discovery lease
    //    preserves the already-armed ordinary setup for a waiting ordinary caller without sending
    //    FindCoordinator.
    scripted.blackhole(2)
    mockPeerOrder = () => ['2']

    const lease2 = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolve2 = cluster.resolveCoordinator(lease2).catch((e) => e)
    await jest.advanceTimersByTimeAsync(10)
    expect(scripted.heldDialsTo(2)).toBe(1)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(2)

    const ordinaryPeerP = cluster.brokerPool.brokers['2'].connect()
    await jest.advanceTimersByTimeAsync(0)

    lease2.release()
    await jest.advanceTimersByTimeAsync(0)
    expect(await resolve2).toBeInstanceOf(KafkaJSConnectionError)
    expect(scripted.heldDialsTo(2)).toBe(1)

    scripted.up(2)
    scripted.release(2)
    await jest.advanceTimersByTimeAsync(10)
    await expect(ordinaryPeerP).resolves.toBeUndefined()
    expect(cluster.brokerPool.brokers['2'].isConnected()).toBe(true)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9093 })).toBe(2)
    expect(
      scripted.requests().filter(({ node, api }) => node === 2 && api === 'ApiVersions')
    ).toHaveLength(1)
    expect(
      scripted.requests().filter(({ node, api }) => node === 2 && api === 'FindCoordinator')
    ).toHaveLength(0)
    expect(jest.getTimerCount()).toBe(0)
  })

  test('keeps a superseding discovery winner alive while older superseded callers remain and cancels once all callers across the chain leave', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 3, host: '127.0.0.1', port: 9094 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
        { nodeId: 3, host: '127.0.0.1', port: 9094, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 3, port: 9094 })
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // 1) Forced attempt B supersedes A while A's probe is still in flight. Aborting B's sole
    //    direct caller must keep B alive for A's surviving caller and deliver B's valid answer.
    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const { slot } = lease

    mockPeerOrder = () => ['1', '2', '3']
    const gateA = schedule.hold({ api: 'FindCoordinator', node: 1 })
    const resolveA = cluster.resolveCoordinator(lease)
    await gateA.arrived()
    const attemptA = slot.writtenAttempt
    expect(attemptA).toBeTruthy()
    expect(attemptA.waiters).toBe(1)

    mockPeerOrder = () => ['2', '1', '3']
    const gateB = schedule.hold({ api: 'FindCoordinator', node: 2 })
    const fenceB = new Generation()
    const resolveB = cluster
      .resolveCoordinator(lease, { force: true, fence: fenceB })
      .catch((e) => e)
    await gateB.arrived()
    const attemptB = slot.writtenAttempt
    expect(attemptB).toBeTruthy()
    expect(attemptB).not.toBe(attemptA)
    expect(attemptA.supersededBy).toBe(attemptB)
    expect(attemptB.waiters).toBe(2)

    // Cancel B's direct caller before A even exits its own held FindCoordinator probe.
    fenceB.close(new KafkaJSConnectionError('forced caller aborted'))
    await flushMicrotasks()
    expect(await resolveB).toBeInstanceOf(KafkaJSConnectionError)
    expect(attemptB.cancelled).toBe(false)
    expect(attemptB.waiters).toBe(1)
    expect(slot.writtenAttempt).toBe(attemptB)

    // Release both probes: A follows B and receives B's valid coordinator binding (node 3).
    gateA.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    gateB.release(coordinatorEntry({ key: GROUP_G, nodeId: 3, port: 9094 }))
    const winnerBinding = await resolveA
    expect(winnerBinding).toMatchObject({ nodeId: 3, host: '127.0.0.1', port: 9094, active: true })
    expect(lease.binding).toBe(winnerBinding)
    expect(attemptA.waiters).toBe(0)
    expect(attemptB.waiters).toBe(0)
    expect(slot.activeAttempts.size).toBe(0)

    // 2) When BOTH the forced caller and the older superseded caller abort, the winner's effective
    //    waiter count drops to zero and it is cancelled cleanly without publishing a late binding.
    cluster.invalidateCoordinatorBinding(lease, winnerBinding)
    expect(lease.binding).toBeNull()

    mockPeerOrder = () => ['1', '2', '3']
    const gateA2 = schedule.hold({ api: 'FindCoordinator', node: 1 })
    const fenceA2 = new Generation()
    const resolveA2 = cluster.resolveCoordinator(lease, { fence: fenceA2 }).catch((e) => e)
    await gateA2.arrived()
    const attemptA2 = slot.writtenAttempt

    mockPeerOrder = () => ['2', '1', '3']
    const gateB2 = schedule.hold({ api: 'FindCoordinator', node: 2 })
    const fenceB2 = new Generation()
    const resolveB2 = cluster
      .resolveCoordinator(lease, { force: true, fence: fenceB2 })
      .catch((e) => e)
    await gateB2.arrived()
    const attemptB2 = slot.writtenAttempt
    expect(attemptA2.supersededBy).toBe(attemptB2)
    expect(attemptB2.waiters).toBe(2)

    fenceB2.close(new KafkaJSConnectionError('forced caller aborted'))
    await flushMicrotasks()
    expect(await resolveB2).toBeInstanceOf(KafkaJSConnectionError)
    expect(attemptB2.cancelled).toBe(false)
    expect(attemptB2.waiters).toBe(1)

    fenceA2.close(new KafkaJSConnectionError('older caller aborted'))
    await flushMicrotasks()
    expect(await resolveA2).toBeInstanceOf(KafkaJSConnectionError)
    expect(attemptB2.cancelled).toBe(true)
    expect(attemptB2.waiters).toBe(0)
    expect(slot.writtenAttempt).toBeNull()

    gateA2.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    gateB2.release(coordinatorEntry({ key: GROUP_G, nodeId: 3, port: 9094 }))
    await flushMicrotasks(10)
    expect(lease.binding).toBeNull()
    expect(slot.activeAttempts.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)

    // 3) Three-attempt handoff across a settled intermediate winner: A's written reply is held,
    //    forced B supersedes A and settles with binding B (node 2), then forced C writes and C's
    //    direct caller aborts. C must inherit A's live waiter, stay alive, and deliver C's active
    //    binding (node 3) to A rather than B's invalidated binding.
    mockPeerOrder = () => ['1', '2', '3']
    const gateA3 = schedule.hold({ api: 'FindCoordinator', node: 1 })
    const resolveA3 = cluster.resolveCoordinator(lease)
    await gateA3.arrived()
    const attemptA3 = slot.writtenAttempt
    expect(attemptA3).toBeTruthy()
    expect(attemptA3.waiters).toBe(1)

    mockPeerOrder = () => ['2', '1', '3']
    const gateB3 = schedule.hold({ api: 'FindCoordinator', node: 2 })
    const resolveB3 = cluster.resolveCoordinator(lease, { force: true })
    await gateB3.arrived()
    const attemptB3 = slot.writtenAttempt
    expect(attemptB3).toBeTruthy()
    expect(attemptB3).not.toBe(attemptA3)
    expect(attemptA3.supersededBy).toBe(attemptB3)
    expect(attemptB3.waiters).toBe(2)

    gateB3.release(coordinatorEntry({ key: GROUP_G, nodeId: 2, port: 9093 }))
    const bindingB3 = await resolveB3
    expect(bindingB3).toMatchObject({ nodeId: 2, host: '127.0.0.1', port: 9093, active: true })
    expect(attemptB3.settled).toBe(true)
    expect(slot.activeAttempts.has(attemptB3)).toBe(false)
    expect(slot.activeAttempts.has(attemptA3)).toBe(true)
    expect(attemptB3.waiters).toBe(1)

    mockPeerOrder = () => ['3', '1', '2']
    const gateC3 = schedule.hold({ api: 'FindCoordinator', node: 3 })
    const fenceC3 = new Generation()
    const resolveC3 = cluster
      .resolveCoordinator(lease, { force: true, fence: fenceC3 })
      .catch((e) => e)
    await gateC3.arrived()
    const attemptC3 = slot.writtenAttempt
    expect(attemptC3).toBeTruthy()
    expect(attemptC3).not.toBe(attemptB3)
    expect(attemptA3.supersededBy).toBe(attemptC3)
    expect(attemptB3.waiters).toBe(0)
    expect(attemptC3.waiters).toBe(2)

    fenceC3.close(new KafkaJSConnectionError('forced caller C aborted'))
    await flushMicrotasks()
    expect(await resolveC3).toBeInstanceOf(KafkaJSConnectionError)
    expect(attemptC3.cancelled).toBe(false)
    expect(attemptC3.waiters).toBe(1)
    expect(slot.writtenAttempt).toBe(attemptC3)

    gateA3.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    await flushMicrotasks()
    gateC3.release(coordinatorEntry({ key: GROUP_G, nodeId: 3, port: 9094 }))
    const bindingC3 = await resolveA3
    expect(bindingC3).toMatchObject({ nodeId: 3, host: '127.0.0.1', port: 9094, active: true })
    expect(bindingC3).not.toBe(bindingB3)
    expect(bindingB3.active).toBe(false)
    expect(lease.binding).toBe(bindingC3)
    expect(attemptA3.waiters).toBe(0)
    expect(attemptB3.waiters).toBe(0)
    expect(attemptC3.waiters).toBe(0)
    expect(attemptA3.delayCancelers.size).toBe(0)
    expect(attemptB3.delayCancelers.size).toBe(0)
    expect(attemptC3.delayCancelers.size).toBe(0)
    expect(slot.activeAttempts.size).toBe(0)

    lease.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
  })

  test('follows the superseding winner when the coordinator dial of a superseded attempt fails', async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 3, host: '127.0.0.1', port: 9094 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
        { nodeId: 3, host: '127.0.0.1', port: 9094, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 3, port: 9094 })
    )

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // A learns node 3 and is held while it dials the coordinator.
    scripted.blackhole(3)
    mockPeerOrder = () => ['1', '2', '3']
    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const { slot } = lease
    let settledA = false
    const resolveA = cluster.resolveCoordinator(lease).catch((error) => error)
    resolveA.then(() => {
      settledA = true
    })
    for (let turn = 0; turn < 50 && scripted.heldDialsTo(3) === 0; turn += 1) {
      await flushMicrotasks(1)
    }
    expect(scripted.heldDialsTo(3)).toBe(1)
    const attemptA = slot.writtenAttempt
    expect(attemptA).toBeTruthy()

    // A forced B writes its probe, so A is superseded while A's dial is still held.
    mockPeerOrder = () => ['2', '1', '3']
    const gateB = schedule.hold({ api: 'FindCoordinator', node: 2 })
    const resolveB = cluster.resolveCoordinator(lease, { force: true }).catch((error) => error)
    await gateB.arrived()
    const attemptB = slot.writtenAttempt
    expect(attemptB).not.toBe(attemptA)
    expect(attemptA.supersededBy).toBe(attemptB)

    // A's dial now fails: A follows B instead of failing with its own setup error.
    const heldDial = scripted.heldDials.find(
      ({ node, socket }) => node.id === 3 && !socket.destroyed
    )
    expect(heldDial).toBeTruthy()
    heldDial.socket.emit(
      'error',
      Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    )
    heldDial.socket.destroy()
    await flushMicrotasks()
    expect(settledA).toBe(false)

    gateB.release(coordinatorEntry({ key: GROUP_G, nodeId: 2, port: 9093 }))
    const [bindingA, bindingB] = await Promise.all([resolveA, resolveB])

    expect(bindingA).toBe(bindingB)
    expect(bindingA).toMatchObject({ nodeId: 2, host: '127.0.0.1', port: 9093, active: true })
    expect(lease.binding).toBe(bindingA)
    expect(scripted.socketsOpenedTo({ host: '127.0.0.1', port: 9094 })).toBe(1)
    expect(slot.activeAttempts.size).toBe(0)

    lease.release()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('revokes only the unwritten probe of an abandoned discovery attempt and leaves a written or finished probe alone', async () => {
    const GROUP_WRITTEN = 'group-written-probe'
    const GROUP_PAST_PROBE = 'group-past-probe'
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [
        { id: 1, host: '127.0.0.1', port: 9092 },
        { id: 2, host: '127.0.0.1', port: 9093 },
        { id: 3, host: '127.0.0.1', port: 9094 },
      ],
    })

    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092, rack: null },
        { nodeId: 2, host: '127.0.0.1', port: 9093, rack: null },
      ],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      const key = coordinatorKeys[0]
      return key === GROUP_PAST_PROBE
        ? coordinatorEntry({ key, nodeId: 3, port: 9094 })
        : coordinatorEntry({ key, nodeId: 2, port: 9093 })
    })

    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
    })
    clusters.push(cluster)

    await cluster.connect()
    await cluster.refreshMetadata()

    // The real revokePending runs; the spy only records which owners were revoked, on which broker.
    const revokePending = jest.spyOn(Broker.prototype, 'revokePending')
    const revokesOf = (matches) => revokePending.mock.calls.filter(([owner]) => matches(owner))

    // 1. Unwritten probe: an in-flight FindCoordinator for H holds peer 1's single slot, so G's
    //    probe is created and queued behind it but cannot reach the socket until H is answered.
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const holdBlocker = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_H,
    })
    const blocker = cluster.resolveCoordinator(leaseH)
    await holdBlocker.arrived()

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const fenceG = new Generation()
    const resolveG = cluster.resolveCoordinator(leaseG, { fence: fenceG }).catch((error) => error)
    await flushMicrotasks()

    const { slot: slotG } = leaseG
    const [attemptG] = [...slotG.activeAttempts]
    const probeG = attemptG.activeProbe
    expect(probeG.attempt).toBe(attemptG)
    expect(probeG.written).toBe(false)
    expect(attemptG.written).toBe(false)
    expect(slotG.pendingAttempt).toBe(attemptG)
    expect(queuedRequests(probeG.broker)).toBe(1)
    expect(revokesOf((owner) => owner === probeG)).toHaveLength(0)

    // G's only caller leaves: the attempt loses its last waiter and is abandoned.
    const abort = new Error('caller aborted')
    fenceG.close(abort)
    expect(await resolveG).toBe(abort)

    const revokesG = revokesOf((owner) => owner === probeG)
    expect(revokesG).toHaveLength(1)
    expect(revokePending.mock.instances[revokePending.mock.calls.indexOf(revokesG[0])]).toBe(
      probeG.broker
    )
    const [, reasonG] = revokesG[0]
    expect(reasonG).toBeInstanceOf(KafkaJSConnectionError)
    expect(reasonG.message).toBe(
      `Coordinator discovery for ${slotG.roleSpace} "${GROUP_G}" was abandoned`
    )
    expect(queuedRequests(probeG.broker)).toBe(0)
    expect(attemptG.cancelled).toBe(true)
    expect(slotG.pendingAttempt).toBeNull()
    expect(slotG.writtenAttempt).toBeNull()
    await expect(attemptG.promise).rejects.toBeInstanceOf(KafkaJSConnectionError)

    // Once H is answered, G's revoked probe never reaches the wire.
    holdBlocker.release(coordinatorEntry({ key: GROUP_H, nodeId: 2, port: 9093 }))
    await blocker
    await flushMicrotasks()
    expect(
      scripted
        .requests()
        .filter(
          ({ api, fields }) => api === 'FindCoordinator' && fields.coordinatorKeys[0] === GROUP_G
        )
    ).toHaveLength(0)

    // 2. Written probe: the FindCoordinator is on the wire (held for its reply), so abandoning the
    //    attempt cancels it but has no unwritten probe to revoke.
    const leaseWritten = cluster.acquireCoordinatorLease({ key: GROUP_WRITTEN })
    const holdWritten = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_WRITTEN,
    })
    const fenceWritten = new Generation()
    const resolveWritten = cluster
      .resolveCoordinator(leaseWritten, { fence: fenceWritten })
      .catch((error) => error)
    await holdWritten.arrived()

    const { slot: slotWritten } = leaseWritten
    const [attemptWritten] = [...slotWritten.activeAttempts]
    const probeWritten = attemptWritten.activeProbe
    expect(probeWritten.written).toBe(true)
    expect(slotWritten.writtenAttempt).toBe(attemptWritten)

    const abortWritten = new Error('written caller aborted')
    fenceWritten.close(abortWritten)
    expect(await resolveWritten).toBe(abortWritten)

    expect(attemptWritten.cancelled).toBe(true)
    expect(slotWritten.writtenAttempt).toBeNull()
    expect(revokesOf((owner) => owner === probeWritten)).toHaveLength(0)

    holdWritten.release(coordinatorEntry({ key: GROUP_WRITTEN, nodeId: 2, port: 9093 }))
    await expect(attemptWritten.promise).rejects.toBeInstanceOf(KafkaJSConnectionError)

    // 3. Finished probe: the coordinator answered and transport setup (ApiVersions on node 3) is
    //    held, so the attempt has no probe left when it is abandoned and nothing is revoked.
    const leasePast = cluster.acquireCoordinatorLease({ key: GROUP_PAST_PROBE })
    const holdSetup = schedule.hold({ api: 'ApiVersions', node: 3 })
    const fencePast = new Generation()
    const resolvePast = cluster
      .resolveCoordinator(leasePast, { fence: fencePast })
      .catch((error) => error)
    await holdSetup.arrived()

    const { slot: slotPast } = leasePast
    const [attemptPast] = [...slotPast.activeAttempts]
    expect(attemptPast.written).toBe(true)
    expect(attemptPast.activeProbe).toBeNull()

    const abortPast = new Error('past-probe caller aborted')
    fencePast.close(abortPast)
    expect(await resolvePast).toBe(abortPast)

    expect(attemptPast.cancelled).toBe(true)
    expect(slotPast.writtenAttempt).toBeNull()
    expect(revokesOf((owner) => owner?.attempt === attemptPast)).toHaveLength(0)

    holdSetup.release()
    await expect(attemptPast.promise).rejects.toBeInstanceOf(KafkaJSConnectionError)

    leasePast.release()
    leaseWritten.release()
    leaseG.release()
    leaseH.release()
    await flushMicrotasks()
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
  })

  test('a discovery started with a capped backoff retries FindCoordinator no more than that cap apart', async () => {
    jest.useFakeTimers()
    const scripted = new ScriptedCluster({
      schedule: new Schedule(),
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    const askedAt = []
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      askedAt.push(Date.now())
      return coordinatorEntry({
        key: coordinatorKeys[0],
        nodeId: 1,
        port: 9092,
        errorCode: askedAt.length <= 4 ? GROUP_COORDINATOR_NOT_AVAILABLE : 0,
      })
    })
    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 6, initialRetryTime: 300, maxRetryTime: 30000, factor: 0, multiplier: 2 },
    })
    clusters.push(cluster)
    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP

    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const resolveP = cluster.resolveCoordinator(lease, { maxRetryTime: 1000 })
    for (let i = 0; i < 40 && askedAt.length < 5; i += 1) {
      await jest.advanceTimersByTimeAsync(100)
    }
    await jest.advanceTimersByTimeAsync(10)
    const binding = await resolveP

    expect(binding.nodeId).toBe(1)
    expect(askedAt).toHaveLength(5)
    const gaps = askedAt.slice(1).map((at, i) => at - askedAt[i])
    expect(gaps[0]).toBeGreaterThanOrEqual(300)
    expect(Math.max(...gaps)).toBeLessThanOrEqual(1000 + 100)
    expect(Math.max(...gaps)).toBeGreaterThanOrEqual(1000)
    lease.release()
  })

  test('a capped caller that joins an uncapped discovery shortens its running wait and caps the later ones', async () => {
    jest.useFakeTimers()
    const scripted = new ScriptedCluster({
      schedule: new Schedule(),
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    const askedAt = []
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      askedAt.push(Date.now())
      return coordinatorEntry({
        key: coordinatorKeys[0],
        nodeId: 1,
        port: 9092,
        errorCode: askedAt.length <= 4 ? GROUP_COORDINATOR_NOT_AVAILABLE : 0,
      })
    })
    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 6, initialRetryTime: 300, maxRetryTime: 30000, factor: 0, multiplier: 2 },
    })
    clusters.push(cluster)
    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP

    const uncapped = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const uncappedP = cluster.resolveCoordinator(uncapped)
    for (let i = 0; i < 100 && askedAt.length < 2; i += 1) {
      await jest.advanceTimersByTimeAsync(10)
    }
    expect(askedAt).toHaveLength(2)

    const capped = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const cappedP = cluster.resolveCoordinator(capped, { maxRetryTime: 250 })
    for (let i = 0; i < 200 && askedAt.length < 5; i += 1) {
      await jest.advanceTimersByTimeAsync(10)
    }
    await jest.advanceTimersByTimeAsync(10)
    const [first, second] = await Promise.all([uncappedP, cappedP])

    expect(first).toBe(second)
    expect(askedAt).toHaveLength(5)
    const gaps = askedAt.slice(1).map((at, i) => at - askedAt[i])
    expect(gaps[0]).toBeGreaterThanOrEqual(300)
    expect(Math.max(...gaps.slice(1))).toBeLessThanOrEqual(250 + 10)
    uncapped.release()
    capped.release()
  })

  test('a caller that joins during a running discovery wait ends it at its cap, and a looser cap leaves the wait alone', async () => {
    jest.useFakeTimers()
    const scripted = new ScriptedCluster({
      schedule: new Schedule(),
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    const askedAt = []
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => {
      askedAt.push(Date.now())
      return coordinatorEntry({
        key: coordinatorKeys[0],
        nodeId: 1,
        port: 9092,
        errorCode: askedAt.length <= 4 ? GROUP_COORDINATOR_NOT_AVAILABLE : 0,
      })
    })
    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 6, initialRetryTime: 300, maxRetryTime: 30000, factor: 0, multiplier: 2 },
    })
    clusters.push(cluster)
    const connectP = cluster.connect()
    await jest.advanceTimersByTimeAsync(10)
    await connectP
    const refreshP = cluster.refreshMetadata()
    await jest.advanceTimersByTimeAsync(10)
    await refreshP
    const advanceUntilAsked = async (count) => {
      for (let i = 0; i < 200 && askedAt.length < count; i += 1) {
        await jest.advanceTimersByTimeAsync(10)
      }
      expect(askedAt).toHaveLength(count)
      await jest.advanceTimersByTimeAsync(50)
    }

    const starter = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const starterP = cluster.resolveCoordinator(starter)
    await advanceUntilAsked(1)

    const loose = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const looseP = cluster.resolveCoordinator(loose, { maxRetryTime: 1000 })
    await advanceUntilAsked(2)

    const tight = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const tightP = cluster.resolveCoordinator(tight, { maxRetryTime: 250 })
    await advanceUntilAsked(5)
    const [first, second, third] = await Promise.all([starterP, looseP, tightP])

    expect(second).toBe(first)
    expect(third).toBe(first)
    const gaps = askedAt.slice(1).map((at, i) => at - askedAt[i])
    expect(gaps[0]).toBeGreaterThanOrEqual(300)
    expect(gaps[0]).toBeLessThan(400)
    for (const gap of gaps.slice(1)) {
      expect(gap).toBeGreaterThanOrEqual(250)
      expect(gap).toBeLessThanOrEqual(270)
    }
    starter.release()
    loose.release()
    tight.release()
  })

  test('invalidating through a released lease or without a lease or binding changes nothing, and the live lease still invalidates', async () => {
    const scripted = new ScriptedCluster({
      schedule: new Schedule(),
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    const cluster = createTestCluster({ scripted, brokers: ['127.0.0.1:9092'] })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()

    const live = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const released = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await cluster.resolveCoordinator(live)
    released.release()

    expect(cluster.invalidateCoordinatorBinding(released, binding)).toBe(false)
    expect(cluster.invalidateCoordinatorBinding(null, binding)).toBe(false)
    expect(cluster.invalidateCoordinatorBinding(live, null)).toBe(false)
    expect(cluster.invalidateCoordinatorBinding(live, undefined)).toBe(false)
    expect(binding.active).toBe(true)
    expect(cluster.coordinatorRegistry.currentBinding({ key: GROUP_G })).toBe(binding)

    expect(cluster.invalidateCoordinatorBinding(live, binding)).toBe(true)
    expect(cluster.coordinatorRegistry.currentBinding({ key: GROUP_G })).toBeNull()
    live.release()
  })
})

describe('Cluster > CoordinatorRegistry closing a transport', () => {
  const clusters = []

  afterEach(async () => {
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * @param {Promise<unknown>} promise
   * @returns {Promise<boolean>} whether `promise` settled within a few event-loop turns
   */
  const settlesSoon = async (promise) => {
    let settled = false
    promise.then(
      () => (settled = true),
      () => (settled = true)
    )
    await flushMicrotasks(10)
    return settled
  }

  /**
   * A connected cluster with a lease on group G, whose coordinator is node 1. The request timeout
   * is longer than any test, so a close that waited for a request nobody waits for would hang.
   * @returns {Promise<{ cluster: Cluster, schedule: Schedule, lease: object, binding: object }>}
   */
  const connected = async () => {
    const schedule = new Schedule()
    const scripted = new ScriptedCluster({
      schedule,
      nodes: [{ id: 1, host: '127.0.0.1', port: 9092 }],
    })
    scripted.answer('Metadata', () => ({
      brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }],
      controllerId: 1,
      topics: [],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: 1, port: 9092 })
    )
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
    scripted.answer('OffsetCommit', ({ topics }) => ({
      throttleTime: 0,
      topics: topics.map(({ topic, partitions }) => ({
        topic,
        partitions: partitions.map(({ partition }) => ({ partition, errorCode: 0 })),
      })),
    }))
    const cluster = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      maxInFlightRequests: 4,
      requestTimeout: 600000,
    })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.refreshMetadata()
    const lease = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const binding = await cluster.resolveCoordinator(lease)
    return { cluster, schedule, lease, binding }
  }

  const commitOn = (broker) =>
    broker.offsetCommit({
      groupId: GROUP_G,
      groupGenerationId: 1,
      memberId: 'member-1',
      topics: [{ topic: 'topic-a', partitions: [{ partition: 0, offset: '3' }] }],
    })

  const heartbeatOn = (broker) =>
    broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'member-1' })

  test('a disconnect waits for the commit a caller still waits for, then closes at once and the parked JoinGroup of a retired round rejects', async () => {
    const { cluster, schedule, lease, binding } = await connected()
    const joinHeld = schedule.hold({ api: 'JoinGroup' })
    const commitHeld = schedule.hold({ api: 'OffsetCommit' })
    const round = new Generation()
    const retired = new Error('the round was retired')
    let joinRequest = null
    const join = cluster
      .sendToCoordinator(
        lease,
        (broker) =>
          (joinRequest = broker.joinGroup({
            groupId: GROUP_G,
            sessionTimeout: 30000,
            rebalanceTimeout: 60000,
            memberId: '',
            groupProtocols: [{ name: 'a', metadata: Buffer.alloc(0) }],
          })),
        { fence: round }
      )
      .catch((error) => error)
    const commit = cluster.sendToCoordinator(lease, commitOn)
    await joinHeld.arrived()
    await commitHeld.arrived()
    const joinOutcome = joinRequest.catch((error) => error)

    round.close(retired)
    expect(await join).toBe(retired)
    const closing = cluster.disconnect()
    expect(await settlesSoon(closing)).toBe(false)
    expect(await settlesSoon(joinOutcome)).toBe(false)
    expect(binding.transport.broker.isConnected()).toBe(true)

    commitHeld.release()
    await expect(commit).resolves.toMatchObject({ responses: [{ topic: 'topic-a' }] })
    expect(await settlesSoon(closing)).toBe(true)
    await closing
    expect(await joinOutcome).toBeInstanceOf(KafkaJSConnectionError)
    expect(binding.transport.broker.isConnected()).toBe(false)
  })

  test('a call without a fence keeps its released transport open until it settles', async () => {
    const { cluster, schedule, lease, binding } = await connected()
    const held = schedule.hold({ api: 'Heartbeat' })
    const heartbeat = cluster.sendToCoordinator(lease, heartbeatOn)
    await held.arrived()

    lease.release()
    expect(binding.transport.retired).toBe(true)
    const draining = cluster.coordinatorRegistry.draining.get(binding.transport)
    expect(await settlesSoon(draining)).toBe(false)
    expect(binding.transport.broker.isConnected()).toBe(true)

    held.release()
    await expect(heartbeat).resolves.toBeDefined()
    await draining
    expect(binding.transport.broker.isConnected()).toBe(false)
  })

  test('a fence closing while its transport waits rejects the caller and closes the transport at once', async () => {
    const { cluster, schedule, lease, binding } = await connected()
    const held = schedule.hold({ api: 'Heartbeat' })
    const fence = new Generation()
    const left = new Error('the caller left')
    let request = null
    const call = cluster
      .sendToCoordinator(lease, (broker) => (request = heartbeatOn(broker)), { fence })
      .catch((error) => error)
    await held.arrived()
    const outcome = request.catch((error) => error)

    lease.release()
    const draining = cluster.coordinatorRegistry.draining.get(binding.transport)
    expect(await settlesSoon(draining)).toBe(false)

    fence.close(left)
    expect(await call).toBe(left)
    expect(await settlesSoon(draining)).toBe(true)
    expect(await outcome).toBeInstanceOf(KafkaJSConnectionError)
    expect(binding.transport.broker.isConnected()).toBe(false)
  })

  test('a call that observes its reply is still answered after its fence closed, and the close waits for it', async () => {
    const { cluster, schedule, lease } = await connected()
    const held = schedule.hold({ api: 'OffsetCommit' })
    const fence = new Generation()
    const commit = cluster.sendToCoordinator(lease, commitOn, { fence, replyFence: null })
    await held.arrived()

    fence.close(new Error('the close was forced'))
    const closing = cluster.disconnect()
    expect(await settlesSoon(commit)).toBe(false)
    expect(await settlesSoon(closing)).toBe(false)

    held.release()
    await expect(commit).resolves.toMatchObject({ responses: [{ topic: 'topic-a' }] })
    await closing
  })

  test('a shorter disconnect bound ends the wait for a call a caller still waits for', async () => {
    const { cluster, schedule, lease, binding } = await connected()
    const held = schedule.hold({ api: 'Heartbeat' })
    const heartbeat = cluster.sendToCoordinator(lease, heartbeatOn).catch((error) => error)
    await held.arrived()

    lease.release()
    expect(await settlesSoon(cluster.coordinatorRegistry.draining.get(binding.transport))).toBe(
      false
    )
    await cluster.disconnect({ drainTimeout: 0 })

    expect(await heartbeat).toBeInstanceOf(KafkaJSConnectionError)
    expect(binding.transport.broker.isConnected()).toBe(false)
  })

  test('a disconnect without a time bound waits for a call a caller still waits for until it settles', async () => {
    const { cluster, schedule, lease, binding } = await connected()
    const held = schedule.hold({ api: 'Heartbeat' })
    const heartbeat = cluster.sendToCoordinator(lease, heartbeatOn)
    await held.arrived()

    const closing = cluster.disconnect({ drainTimeout: Infinity })
    expect(await settlesSoon(closing)).toBe(false)
    expect(binding.transport.broker.isConnected()).toBe(true)

    held.release()
    await expect(heartbeat).resolves.toBeDefined()
    await closing
    expect(binding.transport.broker.isConnected()).toBe(false)
  })

  describe('a shorter disconnect bound given after the wait began', () => {
    const FIRST_BOUND = 30000
    const LATER_MS = 25000

    afterEach(() => jest.useRealTimers())

    /**
     * A heartbeat a caller waits for, parked on a transport whose first close, with a bound of
     * `FIRST_BOUND`, began `LATER_MS` ago.
     */
    const parkedFor25s = async () => {
      const { cluster, schedule, lease, binding } = await connected()
      const held = schedule.hold({ api: 'Heartbeat' })
      const heartbeat = cluster.sendToCoordinator(lease, heartbeatOn).catch((error) => error)
      await held.arrived()
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const first = cluster.disconnect({ drainTimeout: FIRST_BOUND })
      await jest.advanceTimersByTimeAsync(LATER_MS)
      expect(await settlesSoon(first)).toBe(false)
      return { cluster, held, heartbeat, binding, first }
    }

    test('counts from that disconnect and never ends the wait before the earlier deadline', async () => {
      const { cluster, held, heartbeat, binding, first } = await parkedFor25s()

      const later = cluster.disconnect({ drainTimeout: 10000 })
      await jest.advanceTimersByTimeAsync(3000)
      expect(await settlesSoon(later)).toBe(false)
      expect(binding.transport.broker.isConnected()).toBe(true)

      held.release()
      expect(await heartbeat).not.toBeInstanceOf(Error)
      await Promise.all([first, later])
      expect(binding.transport.broker.isConnected()).toBe(false)
    })

    test('closes the transport once it has passed, when that comes before the earlier deadline', async () => {
      const { cluster, heartbeat, binding, first } = await parkedFor25s()

      const later = cluster.disconnect({ drainTimeout: 3000 })
      await jest.advanceTimersByTimeAsync(2000)
      expect(await settlesSoon(later)).toBe(false)
      expect(binding.transport.broker.isConnected()).toBe(true)

      await jest.advanceTimersByTimeAsync(1100)
      await Promise.all([first, later])
      expect(await heartbeat).toBeInstanceOf(KafkaJSConnectionError)
      expect(binding.transport.broker.isConnected()).toBe(false)
    })
  })
})
