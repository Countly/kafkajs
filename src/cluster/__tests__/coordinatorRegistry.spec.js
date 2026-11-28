let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const Cluster = require('../index')
const Broker = require('../../broker')
const { ON_WRITE, OWNER } = require('../../broker/privateOptions')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNumberOfRetriesExceeded,
} = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const GROUP_G = 'group-G'
const GROUP_H = 'group-H'
const TXN_T = 'txn-T'

const GROUP_AUTHORIZATION_FAILED = 30
const NOT_COORDINATOR = 16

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
}) =>
  new Cluster({
    brokers,
    clientId: 'coordinator-registry-test',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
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
    //    Hold attempt1 on broker 1; force attempt2 which writes after attempt1 and wins with port 19092.
    //    Delayed success from attempt1 (old port 9092) must NOT overwrite port 19092.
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

    // Forced rediscovery writes second on broker 1 (wait: broker 1 has maxInFlightRequests=1,
    // so let's route forced attempt2 via broker 2 by taking broker 1 out? No — broker 1 is holding
    // attempt1 in-flight; let's test queued cancelled probe right here AND delayed winner on broker 2!)
    // Queue attemptQ on broker 1 (it cannot write because holdDelayedSuccess occupies slot 1).
    const attemptQ = cluster.resolveCoordinator(leaseG, { force: true })
    await flushMicrotasks()

    // Route forced attempt2 to broker 2 first so attempt2 physically writes while attemptQ is
    // still queued unwritten on broker 1.
    gDestination = { nodeId: 1, host: '127.0.0.1', port: 19092 }
    mockPeerOrder = (items) => [...items].reverse()
    const attempt2 = cluster.resolveCoordinator(leaseG, { force: true })
    const bindingAfterPortMove = await attempt2
    mockPeerOrder = (items) => items

    // attempt2 wrote physically on broker 2, superseded attempt1 (already written) and revoked
    // attemptQ (queued unwritten on broker 1) BEFORE attemptQ wrote a single byte.
    expect(bindingAfterPortMove.nodeId).toBe(1)
    expect(bindingAfterPortMove.port).toBe(19092)

    // Release delayed old success from attempt1 (old port 9092): winner (19092) must survive!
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

    // 2. Delayed refusal and delayed failure after G moves to an unlisted new nodeId 99:19099:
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
    // Unlisted coordinator ID must NEVER be written into the ordinary broker table!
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

    // Delayed transport failure from an older written probe also cannot disturb bindingUnlisted.
    const holdDelayedFailure = schedule.hold({
      api: 'FindCoordinator',
      node: 1,
      match: ({ fields }) => fields.coordinatorKeys[0] === GROUP_G,
    })
    const loserFailure = cluster.resolveCoordinator(leaseG, { force: true })
    await holdDelayedFailure.arrived()

    mockPeerOrder = (items) => [...items].reverse()
    const bindingStillUnlisted = await cluster.resolveCoordinator(leaseG, { force: true })
    mockPeerOrder = (items) => items
    expect(bindingStillUnlisted).toBe(bindingUnlisted)

    holdDelayedFailure.release(
      coordinatorEntry({
        key: GROUP_G,
        nodeId: -1,
        host: '',
        port: -1,
        errorCode: NOT_COORDINATOR,
        errorMessage: 'not coordinator',
      })
    )
    expect(await loserFailure).toBe(bindingUnlisted)
    expect(leaseG.binding).toBe(bindingUnlisted)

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

    // G and H share the exact same width-1 physical transport at 127.0.0.1:9092.
    expect(bindingG.transport).toBe(bindingH.transport)
    expect(bindingG.transport.pool.pool).toHaveLength(1)
    expect(bindingG.transport.refs.size).toBe(2)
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

    // G's queued Heartbeat on the old transport was immediately revoked unwritten.
    await expect(gQueued).rejects.toBeInstanceOf(KafkaJSConnectionError)

    // Original transport stays LIVE because H still references it!
    expect(originalTransport.retired).toBe(false)
    expect(originalTransport.refs.size).toBe(1)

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

    // Last release of H retires the original transport; last release of G retires the new transport.
    leaseH.release()
    expect(originalTransport.retired).toBe(true)
    expect(movedBindingG.transport.retired).toBe(false)

    leaseG.release()
    expect(movedBindingG.transport.retired).toBe(true)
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

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const bindingG = await cluster.resolveCoordinator(leaseG)
    expect(bindingG.port).toBe(9093)

    // Force a re-authentication window on the coordinator connection and hold SaslAuthenticate.
    const coordConnection = bindingG.transport.pool.pool[0]
    coordConnection.authenticatedAt = null

    const holdAuth = schedule.hold({ api: 'SaslAuthenticate', node: 2 })
    const sendPromise = cluster.sendToCoordinator(
      leaseG,
      (broker) => broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'm-1' }),
      { binding: bindingG }
    )
    await holdAuth.arrived()

    // Invalidate G's binding while SASL authentication is in flight.
    cluster.invalidateCoordinatorBinding(leaseG, bindingG)
    holdAuth.release({
      errorCode: 0,
      errorMessage: null,
      authBytes: Buffer.alloc(0),
      sessionLifetimeMs: '0',
    })

    await expect(sendPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
    // Zero Heartbeat frames were written after authentication because the post-auth guard refused.
    expect(scripted.requests().filter(({ api }) => api === 'Heartbeat')).toHaveLength(0)

    // Now simulate coordinator setup failure (node 2 down) — ordinary broker 2 must NOT be removed
    // or retired, and rebootstrap must NOT fire.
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
    // Group and transaction role spaces use separate width-1 physical transports even at same endpoint.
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
    //    succeeds on outer retry (retries=1), and exhausts with KafkaJSNumberOfRetriesExceeded at retries=0.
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

    // With retries=0: single attempt fails with KafkaJSNumberOfRetriesExceeded caused by connection error.
    const seedCluster0 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(seedCluster0)
    await seedCluster0.connect()
    const holdFail0 = seedSchedule.hold({ api: 'FindCoordinator', node: 1 })
    const leaseSeed0 = seedCluster0.acquireCoordinatorLease({ key: 'group-seed-0' })
    const pSeed0 = seedCluster0.resolveCoordinator(leaseSeed0)
    await holdFail0.arrived()
    holdFail0.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const errSeed0 = await pSeed0.catch((e) => e)
    expect(errSeed0).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(errSeed0.retryCount).toBe(0)
    expect(errSeed0.cause).toBeInstanceOf(KafkaJSConnectionError)
    leaseSeed0.release()

    // With retries=1: attempt 1 fails with seed-only KafkaJSBrokerNotFound, triggers actual
    // Metadata write, and attempt 2 succeeds.
    const seedCluster1 = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 1, initialRetryTime: 1 },
    })
    clusters.push(seedCluster1)
    await seedCluster1.connect()
    const metadataBefore = seedScripted.requests().filter(({ api }) => api === 'Metadata').length
    const holdFail1 = seedSchedule.hold({ api: 'FindCoordinator', node: 1 })
    const leaseSeed1 = seedCluster1.acquireCoordinatorLease({ key: 'group-seed-1' })
    const pSeed1 = seedCluster1.resolveCoordinator(leaseSeed1)
    await holdFail1.arrived()
    holdFail1.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
    const recoveredBinding = await pSeed1
    expect(recoveredBinding.nodeId).toBe(1)
    const metadataAfter = seedScripted.requests().filter(({ api }) => api === 'Metadata').length
    expect(metadataAfter).toBeGreaterThan(metadataBefore)
    leaseSeed1.release()

    // Direct raw discoverMetadata on seed-only transport failure yields KafkaJSBrokerNotFound with cause.
    const seedClusterRaw = createTestCluster({
      scripted: seedScripted,
      brokers: ['127.0.0.1:9092'],
      retry: { retries: 0, initialRetryTime: 1 },
    })
    clusters.push(seedClusterRaw)
    await seedClusterRaw.connect()
    const rawLease = seedClusterRaw.acquireCoordinatorLease({ key: 'group-raw-seed' })
    const holdRaw = seedSchedule.hold({ api: 'FindCoordinator', node: 1 })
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
      activeBroker: null,
    }
    const rawPromise = seedClusterRaw.coordinatorRegistry.discoverMetadata(rawAttempt, {
      attemptGuard: () => null,
      onPhysicalWrite: () => {},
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

    const leaseG = cluster.acquireCoordinatorLease({ key: GROUP_G })
    const leaseH = cluster.acquireCoordinatorLease({ key: GROUP_H })
    const [bindingG, bindingH] = await Promise.all([
      cluster.resolveCoordinator(leaseG),
      cluster.resolveCoordinator(leaseH),
    ])
    expect(bindingG.transport).toBe(bindingH.transport)

    // Hold one in-flight Heartbeat on the shared transport so the batch queues behind it.
    const holdInflight = schedule.hold({
      api: 'Heartbeat',
      node: 1,
      match: ({ fields }) => fields.memberId === 'blocker',
    })
    const blocker = cluster.sendToCoordinator(leaseH, (broker) =>
      broker.heartbeat({ groupId: GROUP_H, groupGenerationId: 1, memberId: 'blocker' })
    )
    await holdInflight.arrived()

    // Enqueue a batched send owned by BOTH bindingG and bindingH.
    const batchPromise = cluster.sendCoordinatorBatch(
      [
        { lease: leaseG, binding: bindingG },
        { lease: leaseH, binding: bindingH },
      ],
      (broker) => broker.heartbeat({ groupId: GROUP_G, groupGenerationId: 1, memberId: 'batch-gh' })
    )
    await flushMicrotasks()

    // Invalidate ONLY G -> the queued batch is detached unwritten, while H's transport stays live.
    cluster.invalidateCoordinatorBinding(leaseG, bindingG)
    await expect(batchPromise).rejects.toBeInstanceOf(KafkaJSConnectionError)
    expect(bindingH.transport.retired).toBe(false)

    holdInflight.release({ throttleTime: 0, errorCode: 0 })
    await blocker

    const heartbeats = scripted.requests().filter(({ api }) => api === 'Heartbeat')
    expect(heartbeats.map(({ fields }) => fields.memberId)).toEqual(['blocker'])

    // Lifecycle reset on rebootstrap clears slots & retires transports and invalidates old leases.
    const lifecycleBefore = cluster.coordinatorRegistry.lifecycle
    await cluster.brokerPool.rebootstrap('required')
    expect(cluster.coordinatorRegistry.lifecycle).toBe(lifecycleBefore + 1)
    expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    expect(cluster.coordinatorRegistry.transports.size).toBe(0)
    expect(bindingH.transport.retired).toBe(true)
    await expect(cluster.resolveCoordinator(leaseH)).rejects.toBeInstanceOf(KafkaJSConnectionError)
  })
})
