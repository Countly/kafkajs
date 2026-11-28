let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const Cluster = require('../index')
const Broker = require('../../broker')
const { ON_WRITE, OWNER } = require('../../broker/privateOptions')
const { runWithDeadline } = require('../../admin/deadline')
const Generation = require('../../producer/generation')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const networkEvents = require('../../network/instrumentationEvents')
const apiKeys = require('../../protocol/requests/apiKeys')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSTimeout,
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
  drainTimeout,
}) =>
  new Cluster({
    brokers,
    clientId: 'coordinator-registry-test',
    socketFactory: scripted.socketFactory,
    logger,
    connectionTimeout: 5000,
    authenticationTimeout: 5000,
    requestTimeout: 5000,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests,
    isolationLevel: 0,
    retry,
    sasl,
    ssl: null,
    instrumentationEmitter,
    drainTimeout,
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
    await holdAba.arrived()

    leaseG.release()
    expect(leaseG.binding).toBeNull()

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

    holdAba.release(coordinatorEntry({ key: GROUP_G, nodeId: 1, port: 9092 }))
    await expect(abaOldPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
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

  test('G moves while H writes on their original one-slot transport', async () => {
    const emitter = new InstrumentationEventEmitter()
    const disconnectEvents = []
    emitter.addListener(networkEvents.NETWORK_DISCONNECT, (event) => disconnectEvents.push(event))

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

    // Warm BOTH ordinary slots (control slot 0 + Fetch slot 1) on ordinary broker 1.
    const ordinaryBroker1 = await cluster.findBroker({ nodeId: '1' })
    await ordinaryBroker1.connectionPool.getConnection(0)
    await ordinaryBroker1.connectionPool.getConnection(1)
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
    const apiVersionsAfterCoord = scripted
      .requests()
      .filter(({ api, node }) => api === 'ApiVersions' && node === 1).length
    expect(apiVersionsAfterCoord - apiVersionsBeforeCoord).toBe(1)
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
    expect(
      scripted.requests().filter(({ api, node }) => api === 'ApiVersions' && node === 101)
    ).toHaveLength(1)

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

    // Last release of H retires and closes only the original coordinator transport; ordinary
    // Fetch and control sockets remain open at their original generations.
    const closesBeforeRelease = disconnectEvents.length
    leaseH.release()
    expect(originalTransport.retired).toBe(true)
    expect(movedBindingG.transport.retired).toBe(false)
    await flushMicrotasks()
    expect(disconnectEvents.length).toBe(closesBeforeRelease + 1)
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Heartbeat)).toBe(
      ordinaryControlGenBefore
    )
    expect(ordinaryBroker1.connectionPool.generationFor(apiKeys.Fetch)).toBe(ordinaryFetchGenBefore)

    leaseG.release()
    expect(movedBindingG.transport.retired).toBe(true)
    await flushMicrotasks()
    expect(disconnectEvents.length).toBe(closesBeforeRelease + 2)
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
    // or retired, and rebootstrap must NOT fire.
    leaseH.release()
    await flushMicrotasks()
    const recoveriesBefore = cluster.brokerPool.recoveries
    scripted.down(2)
    await expect(cluster.resolveCoordinator(leaseG, { force: true })).rejects.toBeInstanceOf(
      KafkaJSNumberOfRetriesExceeded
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

    // 3. Malformed / unusable answer cannot publish a binding.
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({ key: coordinatorKeys[0], nodeId: -1, host: '', port: 0, errorCode: 0 })
    )
    const malformedLease = cluster.acquireCoordinatorLease({ key: 'group-malformed' })
    await expect(cluster.resolveCoordinator(malformedLease)).rejects.toBeInstanceOf(
      KafkaJSGroupCoordinatorNotFound
    )
    expect(malformedLease.binding).toBeNull()
    malformedLease.release()

    // 4. Seed-only transport refusal -> KafkaJSBrokerNotFound -> recovery Metadata write ->
    //    exact physical attempts (1 at retries=0, 2 at retries=1), retryCount/retryTime,
    //    and controlled deadline with inner retries isolated.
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

    // With retries=0: exactly 1 physical FindCoordinator attempt, retryCount=0, retryTime>=0.
    const seedCluster0 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(seedCluster0)
    await seedCluster0.connect()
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
    expect(typeof errSeed0.retryTime).toBe('number')
    expect(errSeed0.cause).toBeInstanceOf(KafkaJSBrokerNotFound)
    expect(errSeed0.cause.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(
      seedScripted
        .requests()
        .filter(
          ({ api, fields }) =>
            api === 'FindCoordinator' && fields.coordinatorKeys[0] === 'group-seed-0'
        )
    ).toHaveLength(1)
    leaseSeed0.release()

    // With retries=1: attempt 1 fails with seed-only KafkaJSBrokerNotFound, triggers exactly 1
    // recovery Metadata write, and attempt 2 succeeds (2 physical FindCoordinator attempts total).
    const seedCluster1 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 1 },
    })
    clusters.push(seedCluster1)
    await seedCluster1.connect()
    const metadataBefore = seedScripted.requests().filter(({ api }) => api === 'Metadata').length
    const holdFail1 = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-seed-1',
    })
    const leaseSeed1 = seedCluster1.acquireCoordinatorLease({ key: 'group-seed-1' })
    const pSeed1 = seedCluster1.resolveCoordinator(leaseSeed1)
    await holdFail1.arrived()
    holdFail1.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const recoveredBinding = await pSeed1
    expect(recoveredBinding.nodeId).toBe(1)
    const metadataAfter = seedScripted.requests().filter(({ api }) => api === 'Metadata').length
    expect(metadataAfter - metadataBefore).toBe(1)
    expect(
      seedScripted
        .requests()
        .filter(
          ({ api, fields }) =>
            api === 'FindCoordinator' && fields.coordinatorKeys[0] === 'group-seed-1'
        )
    ).toHaveLength(2)
    leaseSeed1.release()

    // Controlled deadline isolates caller expiry while inner GROUP_COORDINATOR_NOT_AVAILABLE
    // retries are in flight on a single peer.
    seedScripted.answer('FindCoordinator', ({ coordinatorKeys }) =>
      coordinatorEntry({
        key: coordinatorKeys[0],
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: GROUP_COORDINATOR_NOT_AVAILABLE,
        errorMessage: 'not available',
      })
    )
    const deadlineLease = seedCluster1.acquireCoordinatorLease({ key: 'group-deadline' })
    const holdDeadline = seedSchedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === 'group-deadline',
    })
    const deadlinePromise = runWithDeadline('resolve-deadline', 25, () =>
      seedCluster1.resolveCoordinator(deadlineLease)
    )
    await holdDeadline.arrived()
    await expect(deadlinePromise).rejects.toBeInstanceOf(KafkaJSTimeout)
    deadlineLease.release()
    holdDeadline.release(
      coordinatorEntry({
        key: 'group-deadline',
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: GROUP_COORDINATOR_NOT_AVAILABLE,
        errorMessage: 'not available',
      })
    )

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

    // Hold one in-flight Heartbeat on the shared transport so a second multi-key OffsetFetch batch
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

    // No second OffsetFetch frame was ever written to the wire.
    const offsetFetchesAfter = scripted.requests().filter(({ api }) => api === 'OffsetFetch')
    expect(offsetFetchesAfter).toHaveLength(1)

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
    // wrote and registered in inflight BEFORE post-write revocation ran, disconnect drains cleanly
    // and peer 1 never writes attemptQ.
    let disconnectPromise = null
    const unsubscribe = emitter.addListener(networkEvents.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      if (event.payload.broker === '127.0.0.1:9092' && event.payload.queueSize === 0) {
        if (!disconnectPromise) {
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
    expect(leaseB.slot.writtenAttempt.id).toBeLessThan(leaseB.slot.currentAttempt.id)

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

    leaseRelease.release()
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

    // Part C: a discovery result that never passed the physical write hook cannot promote/publish.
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

    holdCoalesce.release(coordinatorEntry({ key: 'group-fence-coalesce', nodeId: 2, port: 9093 }))
    const bindingC = await pPeer
    expect(bindingC.port).toBe(9093)
    leaseA.release()
    leaseB.release()
    leaseC.release()
    await flushMicrotasks()

    // Part C: held physical setup (ApiVersions held on node 2:9093) on a shared transport where
    // both G and H bind -> G moves to port 19092 while H retains the transport -> G's waiter
    // rejects cleanly, physical setup is NOT aborted, shared setupStates records zero failures,
    // and H succeeds cleanly!
    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const holdSetup = schedule.hold({ api: 'ApiVersions', node: 2 })

    const pG = cluster.resolveCoordinator(leaseG)
    const pH = cluster.resolveCoordinator(leaseH)
    await holdSetup.arrived()

    // G moves to port 19092 while node 2:9093 setup is still held; H retains node 2:9093.
    gPort = 19092
    const movedG = await cluster.resolveCoordinator(leaseG, { force: true })
    expect(movedG.port).toBe(19092)
    await expect(pG).rejects.toBeInstanceOf(KafkaJSConnectionError)

    // Release held ApiVersions on node 2:9093 -> H finishes setup cleanly with zero backoff recorded!
    holdSetup.release()
    const bindingH = await pH
    expect(bindingH.port).toBe(9093)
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
        if (triggerReentrantDisconnect && msg === 'Waiting for pending requests' && clusterRef) {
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
      drainTimeout: 30000,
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

    expect(retireSpy).toHaveBeenCalledTimes(1)
    expect(reentrantDisconnect).not.toBeNull()
    await reentrantDisconnect
    await expect(writtenSend).rejects.toThrow()
    expect(cluster.coordinatorRegistry.draining.size).toBe(0)

    // Part B: disconnect retires each live transport once (not twice via closeSlot + disconnect)
    // and propagates an earlier background drain failure instead of swallowing it.
    const cluster2 = createTestCluster({
      scripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
      maxInFlightRequests: 1,
      drainTimeout: 30000,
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
    let rejectBackgroundRetire
    jest.spyOn(bindingFail.transport.broker, 'retire').mockImplementationOnce(
      () =>
        new Promise((_resolve, reject) => {
          rejectBackgroundRetire = reject
        })
    )
    jest.spyOn(bindingFail.transport.broker, 'disconnect').mockResolvedValueOnce(undefined)

    // Release txn lease -> enters background draining.
    leaseFail.release()
    expect(cluster2.coordinatorRegistry.draining.has(bindingFail.transport)).toBe(true)

    const disconnectP = cluster2.disconnect({ drainTimeout: 0 })
    rejectBackgroundRetire(closeErr)
    await expect(disconnectP).rejects.toBe(closeErr)
    expect(liveRetireSpy).toHaveBeenCalledTimes(1)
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
})
