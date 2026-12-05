const { connectionOpts, newLogger } = require('testHelpers')
const { createFakeSocketFactory, respondWithFrame } = require('../../../testHelpers/fakeSocket')
const { currentDeadline, runWithDeadline } = require('../../admin/deadline')
const {
  KafkaJSInvariantViolation,
  KafkaJSRequestTimeoutError,
  KafkaJSTimeout,
} = require('../../errors')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const Connection = require('../connection')
const events = require('../instrumentationEvents')
const RequestQueue = require('./index')

describe('Network > RequestQueue > pending revocation', () => {
  let queue
  const connections = []
  let correlationId = 1

  const createQueue = (args = {}) =>
    new RequestQueue({
      maxInFlightRequests: 1,
      requestTimeout: 100,
      enforceRequestTimeout: false,
      clientId: 'KafkaJS',
      broker: 'localhost:9092',
      logger: newLogger(),
      ...args,
    })

  const createEntry = (overrides = {}) => ({
    apiKey: 0,
    apiName: 'Produce',
    apiVersion: 9,
    correlationId: correlationId++,
    resolve: jest.fn(),
    reject: jest.fn(),
    ...overrides,
  })

  const pushRequest = (targetQueue, overrides = {}) => {
    const entry = createEntry(overrides.entry)
    const sendRequest = overrides.sendRequest || jest.fn()
    const request = {
      expectResponse: true,
      ...overrides,
      entry,
      sendRequest,
    }
    targetQueue.push(request)
    return request
  }

  beforeEach(() => {
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
  })

  afterEach(async () => {
    await Promise.all(connections.splice(0).map((c) => c.disconnect({ drainTimeout: 0 })))
    queue?.destroy()
    queue = null
    jest.clearAllTimers()
    jest.useRealTimers()
  })

  it('Revoking G detaches pending G once, preserves written G and queued H, and wakes drain observers', async () => {
    const emitter = new InstrumentationEventEmitter()
    const queueSizeEvents = []
    emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => queueSizeEvents.push(event))

    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('owner G revoked')

    const g0 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G0'),
    })
    const g1 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G1'),
    })
    const h1 = pushRequest(queue, {
      owner: ownerH,
      sendRequest: () => written.push('H1'),
    })
    const g2 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G2'),
    })
    const h2 = pushRequest(queue, {
      owner: ownerH,
      sendRequest: () => written.push('H2'),
    })

    expect(written).toEqual(['G0'])
    expect(queue.inflight.size).toBe(1)
    expect(queue.pending.map((r) => r.correlationId)).toEqual([
      g1.entry.correlationId,
      h1.entry.correlationId,
      g2.entry.correlationId,
      h2.entry.correlationId,
    ])

    const queueSizesBeforeRevoke = queueSizeEvents.length
    expect(queue.revokePending(ownerG, revokeError)).toBe(2)

    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(g2.entry.reject).toHaveBeenCalledTimes(1)
    expect(g2.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(g0.entry.reject).not.toHaveBeenCalled()
    expect(h1.entry.reject).not.toHaveBeenCalled()
    expect(h2.entry.reject).not.toHaveBeenCalled()
    expect(queue.inflight.size).toBe(1)
    expect(queue.pending.map((r) => r.correlationId)).toEqual([
      h1.entry.correlationId,
      h2.entry.correlationId,
    ])
    expect(queueSizeEvents).toHaveLength(queueSizesBeforeRevoke + 1)
    expect(queueSizeEvents[queueSizeEvents.length - 1].payload.queueSize).toBe(2)

    // Repeat revocation is a no-op: no second settlement, no extra event
    expect(queue.revokePending(ownerG, revokeError)).toBe(0)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g2.entry.reject).toHaveBeenCalledTimes(1)
    expect(queueSizeEvents).toHaveLength(queueSizesBeforeRevoke + 1)

    // Written G0 completes normally and dispatches H1, then H2 in FIFO order
    queue.fulfillRequest({
      correlationId: g0.entry.correlationId,
      payload: Buffer.from('g0'),
      size: 2,
    })
    expect(g0.entry.resolve).toHaveBeenCalledTimes(1)
    expect(written).toEqual(['G0', 'H1'])

    queue.fulfillRequest({
      correlationId: h1.entry.correlationId,
      payload: Buffer.from('h1'),
      size: 2,
    })
    expect(h1.entry.resolve).toHaveBeenCalledTimes(1)
    expect(written).toEqual(['G0', 'H1', 'H2'])

    queue.fulfillRequest({
      correlationId: h2.entry.correlationId,
      payload: Buffer.from('h2'),
      size: 2,
    })
    expect(h2.entry.resolve).toHaveBeenCalledTimes(1)
    expect(queue.isIdle()).toBe(true)

    // Revoking the last pending entries when nothing is in flight wakes drain observers immediately
    queue.maybeThrottle(500)
    pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G3') })
    let drained = false
    const drainPromise = queue.waitForPendingRequests().then(() => {
      drained = true
    })

    await Promise.resolve()
    expect(drained).toBe(false)

    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    await drainPromise
    expect(drained).toBe(true)
    expect(written).toEqual(['G0', 'H1', 'H2'])
    expect(queue.isIdle()).toBe(true)
  })

  it('detaches pending entries held by client-side throttling and dispatches remaining owners after throttle expires', async () => {
    queue = createQueue({ maxInFlightRequests: 5 })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('throttled owner revoked')

    queue.maybeThrottle(500)
    const g1 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G1') })
    const h1 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H1') })
    const g2 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G2') })
    const h2 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H2') })

    expect(written).toEqual([])
    expect(queue.pending).toHaveLength(4)

    jest.advanceTimersByTime(100)
    expect(queue.revokePending(ownerG, revokeError)).toBe(2)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(g2.entry.reject).toHaveBeenCalledTimes(1)
    expect(g2.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(written).toEqual([])
    expect(queue.throttleCheckTimeoutId).not.toBeNull()

    jest.advanceTimersByTime(400)
    expect(written).toEqual(['H1', 'H2'])
    expect(queue.inflight.size).toBe(2)
    expect(queue.pending).toHaveLength(0)

    queue.fulfillRequest({ correlationId: h1.entry.correlationId, payload: null, size: 0 })
    queue.fulfillRequest({ correlationId: h2.entry.correlationId, payload: null, size: 0 })

    // When revocation empties a throttled queue, the pending check timer is cleared
    queue.maybeThrottle(500)
    const g3 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G3') })
    const drain = queue.waitForPendingRequests()

    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(g3.entry.reject).toHaveBeenCalledTimes(1)
    expect(queue.throttleCheckTimeoutId).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
    await drain
    jest.advanceTimersByTime(1000)
    expect(written).toEqual(['H1', 'H2'])
  })

  it('settles a cancelled pending entry once whether caller cancellation or owner revocation runs first', async () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const revokeError = new Error('owner revoked')
    queue.maybeThrottle(1000)

    // Case 1: caller deadline cancels first, then owner is revoked
    const cancelledFirst = { entry: createEntry(), sendRequest: jest.fn(), expectResponse: true }
    let firstDeadline
    const firstRun = runWithDeadline('cancel-first', 100, () => {
      firstDeadline = currentDeadline()
      return new Promise((resolve, reject) => {
        cancelledFirst.entry.resolve = jest.fn(resolve)
        cancelledFirst.entry.reject = jest.fn(reject)
        queue.push({ ...cancelledFirst, owner: ownerG })
      })
    })
    firstRun.catch(() => {})

    expect(queue.pending).toHaveLength(1)
    expect(firstDeadline.cleanups.size).toBeGreaterThan(0)

    jest.advanceTimersByTime(100)
    await expect(firstRun).rejects.toThrow(KafkaJSTimeout)
    expect(cancelledFirst.entry.reject).toHaveBeenCalledTimes(1)
    expect(queue.revokePending(ownerG, revokeError)).toBe(0)
    expect(cancelledFirst.entry.reject).toHaveBeenCalledTimes(1)
    expect(cancelledFirst.sendRequest).not.toHaveBeenCalled()

    // Case 2: owner revocation runs first, then caller deadline expires
    const revokedFirst = { entry: createEntry(), sendRequest: jest.fn(), expectResponse: true }
    let secondDeadline
    let cleanupsBeforePush = 0
    const secondRun = runWithDeadline('revoke-first', 100, () => {
      secondDeadline = currentDeadline()
      cleanupsBeforePush = secondDeadline.cleanups.size
      return new Promise((resolve, reject) => {
        revokedFirst.entry.resolve = jest.fn(resolve)
        revokedFirst.entry.reject = jest.fn(reject)
        queue.push({ ...revokedFirst, owner: ownerG })
      })
    })
    secondRun.catch(() => {})

    expect(secondDeadline.cleanups.size).toBe(cleanupsBeforePush + 1)
    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(secondDeadline.cleanups.size).toBe(cleanupsBeforePush)
    await expect(secondRun).rejects.toBe(revokeError)
    expect(revokedFirst.entry.reject).toHaveBeenCalledTimes(1)

    jest.advanceTimersByTime(200)
    expect(revokedFirst.entry.reject).toHaveBeenCalledTimes(1)
    expect(revokedFirst.sendRequest).not.toHaveBeenCalled()
  })

  it('handles re-entrant enqueue and revocation inside rejection and queue-state callbacks', () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeG = new Error('revoke G')
    const revokeH = new Error('revoke H')

    const inflight = pushRequest(queue, { sendRequest: () => written.push('inflight') })

    let reentrantFromReject
    let reentrantRevokeGFromReject = -1
    const g1 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G1'),
      entry: {
        reject: jest.fn(() => {
          // Re-entrant revoke of G and enqueue of H during rejection
          reentrantRevokeGFromReject = queue.revokePending(ownerG, revokeG)
          reentrantFromReject = pushRequest(queue, {
            owner: ownerH,
            sendRequest: () => written.push('H_from_reject'),
          })
        }),
      },
    })
    const g2 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G2'),
    })

    let listenerTriggered = false
    let reentrantFromListener
    let reentrantRevokeGFromListener = -1
    let reentrantRevokeHFromListener = -1
    const removeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, () => {
      if (listenerTriggered) return
      listenerTriggered = true
      reentrantRevokeGFromListener = queue.revokePending(ownerG, revokeG)
      reentrantFromListener = pushRequest(queue, {
        owner: ownerH,
        sendRequest: () => written.push('H_from_listener'),
      })
      // Revoke H re-entrantly from inside the queue-size listener
      reentrantRevokeHFromListener = queue.revokePending(ownerH, revokeH)
    })

    try {
      expect(queue.revokePending(ownerG, revokeG)).toBe(2)
      expect(reentrantRevokeGFromReject).toBe(0)
      expect(listenerTriggered).toBe(true)
      expect(reentrantRevokeGFromListener).toBe(0)
      expect(reentrantRevokeHFromListener).toBe(2)
      expect(g1.entry.reject).toHaveBeenCalledTimes(1)
      expect(g2.entry.reject).toHaveBeenCalledTimes(1)
      expect(reentrantFromReject.entry.reject).toHaveBeenCalledTimes(1)
      expect(reentrantFromReject.entry.reject).toHaveBeenCalledWith(revokeH)
      expect(reentrantFromListener.entry.reject).toHaveBeenCalledTimes(1)
      expect(reentrantFromListener.entry.reject).toHaveBeenCalledWith(revokeH)
      expect(queue.pending).toHaveLength(0)

      queue.fulfillRequest({
        correlationId: inflight.entry.correlationId,
        payload: null,
        size: 0,
      })
      expect(written).toEqual(['inflight'])
      expect(queue.isIdle()).toBe(true)
    } finally {
      removeListener()
    }
  })

  it('revokes queued fire-and-forget entries without writing or resolving them, while preserving other owners', () => {
    const emitter = new InstrumentationEventEmitter()
    const requestEvents = []
    emitter.addListener(events.NETWORK_REQUEST, (event) => requestEvents.push(event))

    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('acks0 revoked')

    const inflight = pushRequest(queue, { sendRequest: () => written.push('inflight') })
    const gFireAndForget = pushRequest(queue, {
      owner: ownerG,
      expectResponse: false,
      sendRequest: () => written.push('G_acks0'),
    })
    const hFireAndForget = pushRequest(queue, {
      owner: ownerH,
      expectResponse: false,
      sendRequest: () => written.push('H_acks0'),
    })

    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(gFireAndForget.entry.reject).toHaveBeenCalledTimes(1)
    expect(gFireAndForget.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(gFireAndForget.entry.resolve).not.toHaveBeenCalled()
    expect(requestEvents).toHaveLength(0)

    queue.fulfillRequest({
      correlationId: inflight.entry.correlationId,
      payload: Buffer.from('ok'),
      size: 2,
    })

    expect(written).toEqual(['inflight', 'H_acks0'])
    expect(hFireAndForget.entry.resolve).toHaveBeenCalledTimes(1)
    expect(hFireAndForget.entry.resolve).toHaveBeenCalledWith(
      expect.objectContaining({ size: 0, payload: null })
    )
    expect(requestEvents.map((e) => e.payload.correlationId)).toEqual([
      hFireAndForget.entry.correlationId,
      inflight.entry.correlationId,
    ])
    expect(queue.isIdle()).toBe(true)
  })

  it('preserves onWrite throw isolation and never invokes onWrite for revoked pending entries', () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('owner revoked')
    const writeError = new Error('onWrite refused')
    const gOnWrite = jest.fn()

    const inflight = pushRequest(queue, { sendRequest: () => written.push('inflight') })
    const gPending = pushRequest(queue, {
      owner: ownerG,
      onWrite: gOnWrite,
      sendRequest: () => written.push('G1'),
    })
    const hThrowing = pushRequest(queue, {
      owner: ownerH,
      onWrite: () => {
        throw writeError
      },
      sendRequest: () => written.push('H1'),
    })
    const hNext = pushRequest(queue, {
      owner: ownerH,
      sendRequest: () => written.push('H2'),
    })

    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(gOnWrite).not.toHaveBeenCalled()
    expect(gPending.entry.reject).toHaveBeenCalledWith(revokeError)

    queue.fulfillRequest({
      correlationId: inflight.entry.correlationId,
      payload: null,
      size: 0,
    })

    expect(hThrowing.entry.reject).toHaveBeenCalledTimes(1)
    expect(hThrowing.entry.reject).toHaveBeenCalledWith(writeError)
    expect(written).toEqual(['inflight', 'H2'])
    expect(queue.inflight.size).toBe(1)
    expect(queue.pending).toHaveLength(0)

    // Subsequent revocation of H cannot settle hThrowing again or touch written H2
    expect(queue.revokePending(ownerH, revokeError)).toBe(0)
    expect(hThrowing.entry.reject).toHaveBeenCalledTimes(1)
    expect(hNext.entry.reject).not.toHaveBeenCalled()
  })

  it('preserves written G and queued H with maxInFlightRequests of 5 and keeps written deadlines intact', () => {
    const emitter = new InstrumentationEventEmitter()
    const timeoutEvents = []
    const requestEvents = []
    emitter.addListener(events.NETWORK_REQUEST_TIMEOUT, (event) => timeoutEvents.push(event))
    emitter.addListener(events.NETWORK_REQUEST, (event) => requestEvents.push(event))

    queue = createQueue({
      maxInFlightRequests: 5,
      requestTimeout: 150,
      enforceRequestTimeout: true,
      instrumentationEmitter: emitter,
    })
    queue.scheduleRequestTimeoutCheck()

    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('owner G revoked at width 5')
    const sentAt = Date.now()

    const g0 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G0') })
    const h0 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H0') })
    const g1 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G1') })
    const h1 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H1') })
    const g2 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G2') })

    const g3 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G3') })
    const h2 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H2') })
    const g4 = pushRequest(queue, { owner: ownerG, sendRequest: () => written.push('G4') })
    const h3 = pushRequest(queue, { owner: ownerH, sendRequest: () => written.push('H3') })

    expect(queue.inflight.size).toBe(5)
    expect(queue.pending).toHaveLength(4)

    // Advance clock between send and revoke so a reset deadline (sentAt + 80 + 150 = sentAt + 230)
    // is distinguishable from the original deadline (sentAt + 150)
    jest.advanceTimersByTime(80)
    expect(g1.entry.reject).not.toHaveBeenCalled()
    expect(timeoutEvents).toHaveLength(0)

    expect(queue.revokePending(ownerG, revokeError)).toBe(2)
    expect(g3.entry.reject).toHaveBeenCalledTimes(1)
    expect(g3.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(g4.entry.reject).toHaveBeenCalledTimes(1)
    expect(g4.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(queue.inflight.size).toBe(5)
    expect(queue.pending.map((r) => r.correlationId)).toEqual([
      h2.entry.correlationId,
      h3.entry.correlationId,
    ])

    // Fulfill G0, H0, H1, G2 -> H2 and H3 dispatch in order; leave written G1 to time out
    queue.fulfillRequest({ correlationId: g0.entry.correlationId, payload: null, size: 0 })
    queue.fulfillRequest({ correlationId: h0.entry.correlationId, payload: null, size: 0 })
    queue.fulfillRequest({ correlationId: h1.entry.correlationId, payload: null, size: 0 })
    queue.fulfillRequest({ correlationId: g2.entry.correlationId, payload: null, size: 0 })

    expect(written).toEqual(['G0', 'H0', 'G1', 'H1', 'G2', 'H2', 'H3'])
    expect(queue.pending).toHaveLength(0)

    queue.fulfillRequest({ correlationId: h2.entry.correlationId, payload: null, size: 0 })
    queue.fulfillRequest({ correlationId: h3.entry.correlationId, payload: null, size: 0 })

    // First sweep at sentAt + 100 must not prematurely time out G1
    jest.advanceTimersByTime(20)
    expect(g1.entry.reject).not.toHaveBeenCalled()
    expect(timeoutEvents).toHaveLength(0)

    // Second sweep at sentAt + 200 is strictly past original deadline (sentAt + 150) while a
    // deadline reset at revocation (sentAt + 230) would still be in the future
    jest.advanceTimersByTime(100)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(expect.any(KafkaJSRequestTimeoutError))
    expect(timeoutEvents).toHaveLength(1)
    expect(timeoutEvents[0].payload).toEqual(
      expect.objectContaining({
        correlationId: g1.entry.correlationId,
        createdAt: sentAt,
        sentAt,
        pendingDuration: 0,
      })
    )
    expect(requestEvents.map((e) => e.payload.correlationId)).toEqual([
      g0.entry.correlationId,
      h0.entry.correlationId,
      h1.entry.correlationId,
      g2.entry.correlationId,
      h2.entry.correlationId,
      h3.entry.correlationId,
    ])
    expect(queue.isIdle()).toBe(true)
  })

  it('emits exact NETWORK_REQUEST_QUEUE_SIZE payloads without request or timeout events on revocation, ignores unowned entries, and requires an explicit error', () => {
    const emitter = new InstrumentationEventEmitter()
    const queueSizeEvents = []
    const requestEvents = []
    const timeoutEvents = []
    emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => queueSizeEvents.push(event))
    emitter.addListener(events.NETWORK_REQUEST, (event) => requestEvents.push(event))
    emitter.addListener(events.NETWORK_REQUEST_TIMEOUT, (event) => timeoutEvents.push(event))

    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G revoked')

    pushRequest(queue) // unowned inflight
    const unownedPending = pushRequest(queue)
    const ownedG = pushRequest(queue, {
      owner: ownerG,
    })
    const batchedGH = pushRequest(queue, {
      owner: [ownerG, ownerH],
    })

    // Missing error is rejected immediately
    expect(() => queue.revokePending(ownerG)).toThrow(KafkaJSInvariantViolation)
    expect(ownedG.entry.reject).not.toHaveBeenCalled()
    expect(batchedGH.entry.reject).not.toHaveBeenCalled()

    // Unowned entries are never matched by null or an owner
    expect(queue.revokePending(null, revokeError)).toBe(0)

    // Revoking G evicts both single-owner G and batched [G, H] while sparing unowned pending
    expect(queue.revokePending(ownerG, revokeError)).toBe(2)
    expect(ownedG.entry.reject).toHaveBeenCalledTimes(1)
    expect(ownedG.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(batchedGH.entry.reject).toHaveBeenCalledTimes(1)
    expect(batchedGH.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(unownedPending.entry.reject).not.toHaveBeenCalled()

    // Event shapes and counts match existing contract; no written or timeout events for revoked entries
    expect(queueSizeEvents.map((e) => e.payload)).toEqual([
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 1 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 2 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 3 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 1 },
    ])
    expect(queueSizeEvents[queueSizeEvents.length - 1]).toEqual({
      id: expect.any(Number),
      type: 'network.request_queue_size',
      timestamp: expect.any(Number),
      payload: {
        broker: 'localhost:9092',
        clientId: 'KafkaJS',
        queueSize: 1,
      },
    })
    expect(requestEvents).toHaveLength(0)
    expect(timeoutEvents).toHaveLength(0)
  })

  it('revokes pending entries without invoking frame-aware guards, write accounting, onWrite, or socket writes', () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G route revoked')
    const childSentinel = { id: 'batch-child' }

    const gAccounting = { written: false, everWritten: false, batch: { child: childSentinel } }
    const gGuard = jest.fn((frameLength) => {
      if (frameLength !== undefined) {
        gAccounting.written = true
        gAccounting.everWritten = true
        gAccounting.batch.child = null
      }
      return null
    })
    const gOnWrite = jest.fn()
    const gSend = jest.fn()

    const hAccounting = { written: false, everWritten: false, batch: { child: childSentinel } }
    const hGuard = jest.fn((frameLength) => {
      if (frameLength !== undefined) {
        hAccounting.written = true
        hAccounting.everWritten = true
        hAccounting.batch.child = null
      }
      return null
    })
    const hOnWrite = jest.fn()
    const hSend = jest.fn()

    const inflight = pushRequest(queue)
    const gPending = pushRequest(queue, {
      owner: ownerG,
      frameLength: 128,
      guard: gGuard,
      onWrite: gOnWrite,
      sendRequest: gSend,
    })
    pushRequest(queue, {
      owner: ownerH,
      frameLength: 64,
      guard: hGuard,
      onWrite: hOnWrite,
      sendRequest: hSend,
    })

    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(gPending.entry.reject).toHaveBeenCalledTimes(1)
    expect(gPending.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(gGuard).not.toHaveBeenCalled()
    expect(gAccounting.written).toBe(false)
    expect(gAccounting.everWritten).toBe(false)
    expect(gAccounting.batch.child).toBe(childSentinel)
    expect(gOnWrite).not.toHaveBeenCalled()
    expect(gSend).not.toHaveBeenCalled()

    // Dispatching surviving H still runs its frame-aware guard, onWrite, and socket write together
    queue.fulfillRequest({
      correlationId: inflight.entry.correlationId,
      payload: null,
      size: 0,
    })
    expect(hGuard).toHaveBeenCalledTimes(1)
    expect(hGuard).toHaveBeenCalledWith(64)
    expect(hAccounting.written).toBe(true)
    expect(hAccounting.everWritten).toBe(true)
    expect(hAccounting.batch.child).toBeNull()
    expect(hOnWrite).toHaveBeenCalledTimes(1)
    expect(hSend).toHaveBeenCalledTimes(1)
  })

  it('holds drain publication until the outermost detached revocation batch finishes settling across nested revokes', async () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeG = new Error('revoke G')
    const revokeH = new Error('revoke H')
    const order = []

    queue.maybeThrottle(500)

    let idleDuringG1 = null
    let idleDuringG2 = null
    let nestedRevokeCount = -1
    let nestedDrainPromise = null

    const g1 = pushRequest(queue, {
      owner: ownerG,
      entry: {
        reject: jest.fn(() => {
          order.push('G1:start')
          idleDuringG1 = queue.isIdle()
          pushRequest(queue, {
            owner: ownerH,
            entry: {
              reject: jest.fn(() => {
                order.push('H1')
              }),
            },
          })
          nestedRevokeCount = queue.revokePending(ownerH, revokeH)
          nestedDrainPromise = queue.waitForPendingRequests().then(() => {
            order.push('nested-drain')
          })
          order.push('G1:end')
        }),
      },
    })
    const g2 = pushRequest(queue, {
      owner: ownerG,
      entry: {
        reject: jest.fn(() => {
          order.push('G2')
          idleDuringG2 = queue.isIdle()
        }),
      },
    })

    queue.once('requestQueueEmpty', () => {
      order.push('empty-event')
    })
    const drainPromise = queue.waitForPendingRequests().then(() => {
      order.push('drain')
    })

    expect(queue.revokePending(ownerG, revokeG)).toBe(2)
    expect(nestedRevokeCount).toBe(1)
    expect(idleDuringG1).toBe(false)
    expect(idleDuringG2).toBe(false)
    expect(queue.isIdle()).toBe(true)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g2.entry.reject).toHaveBeenCalledTimes(1)
    expect(g2.entry.reject).toHaveBeenCalledWith(revokeG)
    expect(order).toEqual(['G1:start', 'H1', 'G1:end', 'G2', 'empty-event'])

    await Promise.all([drainPromise, nestedDrainPromise])
    expect(order).toEqual([
      'G1:start',
      'H1',
      'G1:end',
      'G2',
      'empty-event',
      'drain',
      'nested-drain',
    ])
  })

  it('contains a throwing rejection callback so later detached entries settle once with full timer and deadline cleanup before drain', async () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const revokeError = new Error('owner G revoked')
    const order = []

    queue.maybeThrottle(500)

    let g1Deadline
    let g1CleanupsBefore = 0
    let g1Reject
    const g1Send = jest.fn()
    const g1Run = runWithDeadline('throw-g1', 100, () => {
      g1Deadline = currentDeadline()
      g1CleanupsBefore = g1Deadline.cleanups.size
      return new Promise((resolve, reject) => {
        g1Reject = jest.fn((err) => {
          order.push('G1')
          reject(err)
          throw new Error('G1 callback failed')
        })
        queue.push({
          owner: ownerG,
          expectResponse: true,
          sendRequest: g1Send,
          entry: createEntry({ resolve: jest.fn(resolve), reject: g1Reject }),
        })
      })
    })
    g1Run.catch(() => {})

    let g2Deadline
    let g2CleanupsBefore = 0
    let g2Reject
    const g2Send = jest.fn()
    const g2Run = runWithDeadline('settle-g2', 100, () => {
      g2Deadline = currentDeadline()
      g2CleanupsBefore = g2Deadline.cleanups.size
      return new Promise((resolve, reject) => {
        g2Reject = jest.fn((err) => {
          order.push('G2')
          reject(err)
        })
        queue.push({
          owner: ownerG,
          expectResponse: true,
          sendRequest: g2Send,
          entry: createEntry({ resolve: jest.fn(resolve), reject: g2Reject }),
        })
      })
    })
    g2Run.catch(() => {})

    expect(g1Deadline.cleanups.size).toBe(g1CleanupsBefore + 1)
    expect(g2Deadline.cleanups.size).toBe(g2CleanupsBefore + 1)
    expect(queue.throttleCheckTimeoutId).not.toBeNull()

    queue.once('requestQueueEmpty', () => {
      order.push('empty-event')
    })
    const drainPromise = queue.waitForPendingRequests().then(() => {
      order.push('drain')
    })

    expect(queue.revokePending(ownerG, revokeError)).toBe(2)
    expect(g1Reject).toHaveBeenCalledTimes(1)
    expect(g2Reject).toHaveBeenCalledTimes(1)
    expect(g2Reject).toHaveBeenCalledWith(revokeError)
    expect(g1Deadline.cleanups.size).toBe(g1CleanupsBefore)
    expect(g2Deadline.cleanups.size).toBe(g2CleanupsBefore)
    expect(queue.throttleCheckTimeoutId).toBeNull()
    expect(queue.isIdle()).toBe(true)
    expect(order).toEqual(['G1', 'G2', 'empty-event'])

    await expect(g1Run).rejects.toBe(revokeError)
    await expect(g2Run).rejects.toBe(revokeError)
    await drainPromise
    expect(order).toEqual(['G1', 'G2', 'empty-event', 'drain'])
    expect(jest.getTimerCount()).toBe(0)

    jest.advanceTimersByTime(1000)
    expect(g1Reject).toHaveBeenCalledTimes(1)
    expect(g2Reject).toHaveBeenCalledTimes(1)
    expect(g1Send).not.toHaveBeenCalled()
    expect(g2Send).not.toHaveBeenCalled()
  })

  it('snapshots batched owner membership at enqueue so mutating the caller array cannot affect revocation', () => {
    queue = createQueue({ maxInFlightRequests: 1 })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const ownerJ = Symbol('J')
    const revokeG = new Error('revoke G')
    const revokeH = new Error('revoke H')
    const revokeJ = new Error('revoke J')

    pushRequest(queue) // inflight

    const owners1 = [ownerG, ownerH]
    const batched1 = pushRequest(queue, { owner: owners1 })
    const owners2 = [ownerG, ownerH]
    const batched2 = pushRequest(queue, { owner: owners2 })

    // Mutate caller arrays after enqueue
    owners1[0] = ownerJ
    owners2.length = 0

    // Mutated-in owner J must not evict batched1
    expect(queue.revokePending(ownerJ, revokeJ)).toBe(0)
    expect(batched1.entry.reject).not.toHaveBeenCalled()
    expect(batched2.entry.reject).not.toHaveBeenCalled()

    // Original owner G still evicts both snapshotted entries
    expect(queue.revokePending(ownerG, revokeG)).toBe(2)
    expect(batched1.entry.reject).toHaveBeenCalledTimes(1)
    expect(batched1.entry.reject).toHaveBeenCalledWith(revokeG)
    expect(batched2.entry.reject).toHaveBeenCalledTimes(1)
    expect(batched2.entry.reject).toHaveBeenCalledWith(revokeG)
    expect(batched1.sendRequest).not.toHaveBeenCalled()
    expect(batched2.sendRequest).not.toHaveBeenCalled()

    // Also verify clearing the array cannot prevent eviction by the second original owner H
    const owners3 = [ownerG, ownerH]
    const batched3 = pushRequest(queue, { owner: owners3 })
    owners3.length = 0
    expect(queue.revokePending(ownerH, revokeH)).toBe(1)
    expect(batched3.entry.reject).toHaveBeenCalledTimes(1)
    expect(batched3.entry.reject).toHaveBeenCalledWith(revokeH)
  })

  it('holds drain publication until a detached reply finishes completing when an acks=0 completion listener revokes the last pending entry', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G revoked from acks=0 listener')
    const order = []
    const written = []

    let resolveG0
    const g0Promise = new Promise((resolve) => {
      resolveG0 = resolve
    })
    const g0Reaction = g0Promise.then(() => {
      order.push('G0:then')
    })

    const g0 = pushRequest(queue, {
      owner: ownerG,
      expectResponse: true,
      sendRequest: () => written.push('G0'),
      entry: {
        resolve: jest.fn((result) => {
          order.push('G0:resolve')
          resolveG0(result)
        }),
      },
    })
    const h0 = pushRequest(queue, {
      owner: ownerH,
      expectResponse: false,
      sendRequest: () => written.push('H0'),
      entry: {
        resolve: jest.fn(() => {
          order.push('H0:resolve')
        }),
      },
    })
    const g1 = pushRequest(queue, {
      owner: ownerG,
      expectResponse: true,
      sendRequest: () => written.push('G1'),
      entry: {
        reject: jest.fn(() => {
          order.push('G1:reject')
        }),
      },
    })

    let revokedFromListener = -1
    let idleAfterNestedRevoke = null
    const removeListener = emitter.addListener(events.NETWORK_REQUEST, (event) => {
      if (event.payload.correlationId !== h0.entry.correlationId) {
        return
      }
      order.push('H0:event:before-revoke')
      revokedFromListener = queue.revokePending(ownerG, revokeError)
      idleAfterNestedRevoke = queue.isIdle()
      order.push('H0:event:after-revoke')
    })

    queue.once('requestQueueEmpty', () => {
      order.push('empty-event')
    })
    const drainPromise = queue.waitForPendingRequests().then(() => {
      order.push('drain')
    })

    try {
      queue.fulfillRequest({
        correlationId: g0.entry.correlationId,
        payload: Buffer.from('g0'),
        size: 2,
      })

      expect(revokedFromListener).toBe(1)
      expect(idleAfterNestedRevoke).toBe(false)
      expect(written).toEqual(['G0', 'H0'])
      expect(g0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(h0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
      expect(queue.isIdle()).toBe(true)
      expect(order).toEqual([
        'H0:resolve',
        'H0:event:before-revoke',
        'G1:reject',
        'H0:event:after-revoke',
        'G0:resolve',
        'empty-event',
      ])

      await Promise.all([g0Reaction, drainPromise])
      expect(order).toEqual([
        'H0:resolve',
        'H0:event:before-revoke',
        'G1:reject',
        'H0:event:after-revoke',
        'G0:resolve',
        'empty-event',
        'G0:then',
        'drain',
      ])
    } finally {
      removeListener()
    }
  })

  it('resolves waitForPendingRequests when a synchronous debug logger revokes the last pending owner without stranding the waiter', async () => {
    const logger = newLogger()
    const originalDebug = logger.debug.bind(logger)
    const ownerG = Symbol('G')
    const revokeError = new Error('owner G revoked from drain diagnostic')
    let debugTriggered = false
    let revokedFromDebug = 0

    logger.debug = jest.fn((message, extra) => {
      if (!debugTriggered && message === 'Waiting for pending requests') {
        debugTriggered = true
        revokedFromDebug = queue.revokePending(ownerG, revokeError)
      }
      originalDebug(message, extra)
    })

    queue = createQueue({ maxInFlightRequests: 1, logger })
    const written = []

    queue.maybeThrottle(500)
    const g1 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G1'),
    })

    expect(queue.inflight.size).toBe(0)
    expect(queue.pending).toHaveLength(1)
    expect(queue.throttleCheckTimeoutId).not.toBeNull()
    expect(jest.getTimerCount()).toBe(1)

    let drained = false
    const drainPromise = queue.waitForPendingRequests().then(() => {
      drained = true
    })

    expect(debugTriggered).toBe(true)
    expect(revokedFromDebug).toBe(1)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(queue.throttleCheckTimeoutId).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    expect(queue.isIdle()).toBe(true)
    expect(written).toEqual([])

    await drainPromise
    expect(drained).toBe(true)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('removes the drain waiter and propagates the error when the debug logger throws before the queue empties', async () => {
    const logger = newLogger()
    const loggerFailure = new Error('drain debug failed')
    logger.debug = jest.fn((message) => {
      if (message === 'Waiting for pending requests') {
        throw loggerFailure
      }
    })

    queue = createQueue({ maxInFlightRequests: 1, logger })
    queue.maybeThrottle(500)
    pushRequest(queue, { owner: Symbol('G'), sendRequest: () => {} })

    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    await expect(queue.waitForPendingRequests()).rejects.toBe(loggerFailure)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('rejects waitForPendingRequests with the exact thrown value when the debug logger revokes the last pending owner and then throws', async () => {
    const logger = newLogger()
    const ownerG = Symbol('G')
    const revokeError = new Error('owner G revoked before diagnostic throw')
    const loggerFailure = { code: 'DRAIN_DIAGNOSTIC_FAILURE' }
    let revokedFromDebug = 0

    logger.debug = jest.fn((message) => {
      if (message === 'Waiting for pending requests') {
        revokedFromDebug = queue.revokePending(ownerG, revokeError)
        throw loggerFailure
      }
    })

    queue = createQueue({ maxInFlightRequests: 1, logger })
    const written = []

    queue.maybeThrottle(500)
    const g1 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G1'),
    })

    expect(queue.inflight.size).toBe(0)
    expect(queue.pending).toHaveLength(1)
    expect(queue.throttleCheckTimeoutId).not.toBeNull()
    expect(jest.getTimerCount()).toBe(1)

    await expect(queue.waitForPendingRequests()).rejects.toBe(loggerFailure)

    expect(revokedFromDebug).toBe(1)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    expect(queue.throttleCheckTimeoutId).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
    expect(queue.isIdle()).toBe(true)
    expect(written).toEqual([])
  })

  it('hands off suppressed drain notification when a throwing acks=0 completion listener revokes the last pending entry on a standalone queue', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter })
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G revoked before listener throw')
    const listenerError = { code: 'ACKS0_LISTENER_FAILURE' }
    const order = []

    let resolveG0
    const g0Promise = new Promise((resolve) => {
      resolveG0 = resolve
    })
    const g0Reaction = g0Promise.then(() => {
      order.push('G0:then')
    })

    const g0 = pushRequest(queue, {
      owner: ownerG,
      expectResponse: true,
      entry: {
        resolve: jest.fn((result) => {
          order.push('G0:resolve')
          resolveG0(result)
        }),
      },
    })
    const h0 = pushRequest(queue, {
      owner: ownerH,
      expectResponse: false,
      entry: {
        resolve: jest.fn(() => {
          order.push('H0:resolve')
        }),
      },
    })
    const g1 = pushRequest(queue, {
      owner: ownerG,
      expectResponse: true,
      entry: {
        reject: jest.fn(() => {
          order.push('G1:reject')
        }),
      },
    })

    const removeListener = emitter.addListener(events.NETWORK_REQUEST, (event) => {
      if (event.payload.correlationId !== h0.entry.correlationId) {
        return
      }
      queue.revokePending(ownerG, revokeError)
      throw listenerError
    })

    queue.once('requestQueueEmpty', () => {
      order.push('empty-event')
    })
    const drainPromise = queue.waitForPendingRequests().then(() => {
      order.push('drain')
    })

    try {
      let caught
      try {
        queue.fulfillRequest({
          correlationId: g0.entry.correlationId,
          payload: Buffer.from('g0'),
          size: 2,
        })
      } catch (error) {
        caught = error
      }
      expect(caught).toBe(listenerError)

      expect(g0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(h0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
      expect(queue.isIdle()).toBe(true)

      await Promise.all([g0Reaction, drainPromise])
      expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
      expect(order).toEqual([
        'H0:resolve',
        'G1:reject',
        'G0:resolve',
        'G0:then',
        'empty-event',
        'drain',
      ])
    } finally {
      removeListener()
    }
  })

  it('preserves close-before-empty ordering on a live connection when a throwing acks=0 listener revokes the last pending entry', async () => {
    const emitter = new InstrumentationEventEmitter()
    const fake = createFakeSocketFactory()
    const connection = new Connection(
      connectionOpts({
        socketFactory: fake.factory,
        maxInFlightRequests: 1,
        enforceRequestTimeout: false,
        connectionsMaxIdle: 0,
        instrumentationEmitter: emitter,
      })
    )
    connections.push(connection)
    await connection.connect()

    const socket = fake.state.socket
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G revoked on live connection')
    const listenerError = new Error('acks=0 listener threw without failGeneration')

    const g0 = pushRequest(connection.requestQueue, { owner: ownerG, expectResponse: true })
    const h0 = pushRequest(connection.requestQueue, { owner: ownerH, expectResponse: false })
    const g1 = pushRequest(connection.requestQueue, { owner: ownerG, expectResponse: true })

    const seen = []
    connection.requestQueue.once('requestQueueEmpty', () => {
      seen.push({ connected: connection.isConnected(), destroyed: socket.destroyed })
    })
    const drainPromise = connection.requestQueue.waitForPendingRequests()

    const removeListener = emitter.addListener(events.NETWORK_REQUEST, (event) => {
      if (event.payload.correlationId !== h0.entry.correlationId) {
        return
      }
      connection.requestQueue.revokePending(ownerG, revokeError)
      throw listenerError
    })

    try {
      respondWithFrame(fake.state, g0.entry.correlationId, 0, Buffer.alloc(4))

      expect(seen).toEqual([{ connected: false, destroyed: true }])
      expect(g0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(h0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
      expect(connection.isConnected()).toBe(false)
      expect(socket.destroyed).toBe(true)

      await drainPromise
      expect(connection.requestQueue.listenerCount('requestQueueEmpty')).toBe(0)
    } finally {
      removeListener()
    }
  })

  it('hands off suppressed drain notification on a live connection when a throwing acks=0 listener already called failGeneration during settlement', async () => {
    const emitter = new InstrumentationEventEmitter()
    const fake = createFakeSocketFactory()
    const connection = new Connection(
      connectionOpts({
        socketFactory: fake.factory,
        maxInFlightRequests: 1,
        enforceRequestTimeout: false,
        connectionsMaxIdle: 0,
        instrumentationEmitter: emitter,
      })
    )
    connections.push(connection)
    await connection.connect()

    const socket = fake.state.socket
    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const revokeError = new Error('owner G revoked before failGeneration')
    const closeError = new Error('generation closed inside listener')
    const listenerError = new Error('acks=0 listener threw after failGeneration')

    const g0 = pushRequest(connection.requestQueue, { owner: ownerG, expectResponse: true })
    const h0 = pushRequest(connection.requestQueue, { owner: ownerH, expectResponse: false })
    const g1 = pushRequest(connection.requestQueue, { owner: ownerG, expectResponse: true })

    const seen = []
    connection.requestQueue.once('requestQueueEmpty', () => {
      seen.push({ connected: connection.isConnected(), destroyed: socket.destroyed })
    })
    const drainPromise = connection.requestQueue.waitForPendingRequests()

    const removeListener = emitter.addListener(events.NETWORK_REQUEST, (event) => {
      if (event.payload.correlationId !== h0.entry.correlationId) {
        return
      }
      connection.requestQueue.revokePending(ownerG, revokeError)
      connection.failGeneration(closeError)
      throw listenerError
    })

    try {
      respondWithFrame(fake.state, g0.entry.correlationId, 0, Buffer.alloc(4))

      expect(g0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(h0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledTimes(1)
      expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
      expect(connection.isConnected()).toBe(false)
      expect(socket.destroyed).toBe(true)

      await drainPromise
      expect(seen).toEqual([{ connected: false, destroyed: true }])
      expect(connection.requestQueue.listenerCount('requestQueueEmpty')).toBe(0)
    } finally {
      removeListener()
    }
  })

  it('publishes NETWORK_REQUEST_QUEUE_SIZE before requestQueueEmpty on timer-driven last-item acks=0 and guard-refusal dispatch', async () => {
    const emitter = new InstrumentationEventEmitter()
    const logger = newLogger()
    const originalDebug = logger.debug.bind(logger)
    let onConsumedDebug = null
    logger.debug = jest.fn((message, extra) => {
      if (message === 'Consumed pending request' && onConsumedDebug) {
        onConsumedDebug()
      }
      return originalDebug(message, extra)
    })

    queue = createQueue({ maxInFlightRequests: 1, instrumentationEmitter: emitter, logger })
    const order = []
    let onQueueSize = null

    const removeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      order.push(`queue-size:${event.payload.queueSize}`)
      if (onQueueSize) {
        onQueueSize()
      }
    })

    try {
      // Subcase 1: timer-driven last-item acks=0 dispatch
      queue.maybeThrottle(50)
      const h0 = pushRequest(queue, { expectResponse: false })
      order.length = 0

      queue.once('requestQueueEmpty', () => {
        order.push('empty-event')
      })
      const firstDrain = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await firstDrain
      expect(h0.entry.resolve).toHaveBeenCalledTimes(1)
      expect(order).toEqual(['queue-size:0', 'empty-event'])

      // Subcase 2: timer-driven last-item guard-refusal dispatch
      const refusalError = new Error('guard refused on timer dispatch')
      queue.maybeThrottle(50)
      const g0 = pushRequest(queue, {
        expectResponse: true,
        guard: () => refusalError,
      })
      order.length = 0

      queue.once('requestQueueEmpty', () => {
        order.push('empty-event')
      })
      const secondDrain = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await secondDrain
      expect(g0.entry.reject).toHaveBeenCalledTimes(1)
      expect(g0.entry.reject).toHaveBeenCalledWith(refusalError)
      expect(g0.sendRequest).not.toHaveBeenCalled()
      expect(order).toEqual(['queue-size:0', 'empty-event'])

      // Subcase 3: non-throwing nested immediate acks=0 push inside Consumed pending request logger
      queue.maybeThrottle(50)
      const h1 = pushRequest(queue, { expectResponse: false })
      order.length = 0
      let nestedFromDebug = null
      onConsumedDebug = () => {
        onConsumedDebug = null
        order.push('consumed-debug:nested-push')
        nestedFromDebug = pushRequest(queue, { expectResponse: false })
      }

      const recordThirdEmpty = () => {
        order.push('empty-event')
      }
      queue.on('requestQueueEmpty', recordThirdEmpty)
      const thirdDrain = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await thirdDrain
      queue.removeListener('requestQueueEmpty', recordThirdEmpty)
      expect(h1.entry.resolve).toHaveBeenCalledTimes(1)
      expect(nestedFromDebug.entry.resolve).toHaveBeenCalledTimes(1)
      expect(order).toEqual(['consumed-debug:nested-push', 'queue-size:0', 'empty-event'])

      // Subcase 4: non-throwing nested immediate acks=0 push inside NETWORK_REQUEST_QUEUE_SIZE listener
      queue.maybeThrottle(50)
      const h2 = pushRequest(queue, { expectResponse: false })
      order.length = 0
      let nestedFromSize = null
      onQueueSize = () => {
        onQueueSize = null
        order.push('queue-size:nested-push')
        nestedFromSize = pushRequest(queue, { expectResponse: false })
      }

      const recordFourthEmpty = () => {
        order.push('empty-event')
      }
      queue.on('requestQueueEmpty', recordFourthEmpty)
      const fourthDrain = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await fourthDrain
      queue.removeListener('requestQueueEmpty', recordFourthEmpty)
      expect(h2.entry.resolve).toHaveBeenCalledTimes(1)
      expect(nestedFromSize.entry.resolve).toHaveBeenCalledTimes(1)
      expect(order).toEqual(['queue-size:0', 'queue-size:nested-push', 'empty-event'])
    } finally {
      onConsumedDebug = null
      onQueueSize = null
      removeListener()
    }
  })

  it('closes a live connection before requestQueueEmpty when the queue logger throws on Consumed pending request during timer-driven dispatch', async () => {
    const runTimerDiagnosticFailure = async (
      requestOverrides,
      { nestedImmediatePush = false } = {}
    ) => {
      const fake = createFakeSocketFactory()
      const connection = new Connection(
        connectionOpts({
          socketFactory: fake.factory,
          maxInFlightRequests: 1,
          enforceRequestTimeout: false,
          connectionsMaxIdle: 0,
        })
      )
      connections.push(connection)
      await connection.connect()

      const socket = fake.state.socket
      const queueLogger = connection.requestQueue.logger
      const loggerError = new Error('consumed pending request diagnostic failed')
      let nestedRequest = null
      connection.requestQueue.logger = {
        ...queueLogger,
        debug: (message, extra) => {
          if (message === 'Consumed pending request') {
            if (nestedImmediatePush) {
              nestedRequest = pushRequest(connection.requestQueue, { expectResponse: false })
            }
            throw loggerError
          }
          return queueLogger.debug(message, extra)
        },
      }

      connection.requestQueue.maybeThrottle(50)
      const req = pushRequest(connection.requestQueue, requestOverrides)
      expect(connection.requestQueue.inflight.size).toBe(0)
      expect(connection.requestQueue.pending).toHaveLength(1)

      const seen = []
      const onEmpty = () => {
        seen.push({ connected: connection.isConnected(), destroyed: socket.destroyed })
      }
      connection.requestQueue.on('requestQueueEmpty', onEmpty)
      const drainPromise = connection.requestQueue.waitForPendingRequests()

      try {
        jest.advanceTimersByTime(50)
        await drainPromise
      } finally {
        connection.requestQueue.removeListener('requestQueueEmpty', onEmpty)
      }

      expect(seen).toEqual([{ connected: false, destroyed: true }])
      expect(connection.isConnected()).toBe(false)
      expect(socket.destroyed).toBe(true)
      expect(connection.requestQueue.listenerCount('requestQueueEmpty')).toBe(0)
      return { req, nestedRequest }
    }

    const { req: acksZero } = await runTimerDiagnosticFailure({ expectResponse: false })
    expect(acksZero.entry.resolve).toHaveBeenCalledTimes(1)

    const { req: acksZeroWithNested, nestedRequest } = await runTimerDiagnosticFailure(
      { expectResponse: false },
      { nestedImmediatePush: true }
    )
    expect(acksZeroWithNested.entry.resolve).toHaveBeenCalledTimes(1)
    expect(nestedRequest.entry.resolve).toHaveBeenCalledTimes(1)

    const refusalError = new Error('guard refused before consumed diagnostic')
    const { req: refused } = await runTimerDiagnosticFailure({
      expectResponse: true,
      guard: () => refusalError,
    })
    expect(refused.entry.reject).toHaveBeenCalledTimes(1)
    expect(refused.entry.reject).toHaveBeenCalledWith(refusalError)
    expect(refused.sendRequest).not.toHaveBeenCalled()
  })

  it('does not let an obsolete empty handoff suppress a newer exceptional drain transition after an intervening synchronous empty publication', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
    })

    const firstError = { code: 'FIRST_ACKS0_LISTENER_FAILURE' }
    const thirdError = { code: 'THIRD_ACKS0_LISTENER_FAILURE' }
    let emptyEvents = 0
    const onEmpty = () => {
      emptyEvents += 1
    }
    queue.on('requestQueueEmpty', onEmpty)

    let stage = 0
    let idleDuringThird = null
    let thirdWaiterResolved = false
    let thirdWaiter = null

    const removeListener = emitter.addListener(events.NETWORK_REQUEST, () => {
      stage += 1
      if (stage === 1) {
        throw firstError
      }
      if (stage === 3) {
        idleDuringThird = queue.isIdle()
        thirdWaiter = queue.waitForPendingRequests().then(() => {
          thirdWaiterResolved = true
        })
        throw thirdError
      }
    })

    try {
      let caughtFirst
      try {
        pushRequest(queue, { expectResponse: false })
      } catch (error) {
        caughtFirst = error
      }
      expect(caughtFirst).toBe(firstError)
      expect(queue.isIdle()).toBe(true)
      expect(emptyEvents).toBe(0)

      // Intervening synchronous empty publication bumps epoch E -> E+1 while first microtask is still queued
      const second = pushRequest(queue, { expectResponse: false })
      expect(second.entry.resolve).toHaveBeenCalledTimes(1)
      expect(queue.isIdle()).toBe(true)
      expect(emptyEvents).toBe(1)

      // Third immediate acks=0 registers a drain waiter during active settlement and throws at epoch E+1
      let caughtThird
      try {
        pushRequest(queue, { expectResponse: false })
      } catch (error) {
        caughtThird = error
      }
      expect(caughtThird).toBe(thirdError)
      expect(idleDuringThird).toBe(false)
      expect(queue.isIdle()).toBe(true)
      expect(thirdWaiterResolved).toBe(false)

      await thirdWaiter
      expect(thirdWaiterResolved).toBe(true)
      expect(emptyEvents).toBe(2)
      expect(jest.getTimerCount()).toBe(0)
    } finally {
      queue.removeListener('requestQueueEmpty', onEmpty)
      removeListener()
    }
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('hands off drain notification when onRequestTimeout throws a non-Error sentinel after the last in-flight request detaches', async () => {
    const timeoutSentinel = { code: 'TIMEOUT_OWNER_FAILURE' }
    let idleDuringCallback = null
    let drainDuringTimeout = null
    let drainDuringResolved = false

    queue = createQueue({
      maxInFlightRequests: 1,
      requestTimeout: 100,
      enforceRequestTimeout: true,
      onRequestTimeout: () => {
        idleDuringCallback = queue.isIdle()
        drainDuringTimeout = queue.waitForPendingRequests().then(() => {
          drainDuringResolved = true
        })
        throw timeoutSentinel
      },
    })
    queue.scheduleRequestTimeoutCheck()

    const req = pushRequest(queue, { expectResponse: true })
    let drainBeforeResolved = false
    const drainBeforeTimeout = queue.waitForPendingRequests().then(() => {
      drainBeforeResolved = true
    })

    let caught
    try {
      jest.advanceTimersByTime(200)
    } catch (error) {
      caught = error
    }
    queue.destroy()

    expect(caught).toBe(timeoutSentinel)
    expect(idleDuringCallback).toBe(false)
    expect(req.entry.reject).toHaveBeenCalledTimes(1)
    expect(req.entry.reject).toHaveBeenCalledWith(expect.any(KafkaJSRequestTimeoutError))
    expect(queue.isIdle()).toBe(true)

    await Promise.all([drainBeforeTimeout, drainDuringTimeout])
    expect(drainBeforeResolved).toBe(true)
    expect(drainDuringResolved).toBe(true)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('resolves a drain waiter registered during standalone immediate acks=0 completion', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
    })

    const order = []
    let idleDuringCompletion = null
    let drainPromise = null

    const removeListener = emitter.addListener(events.NETWORK_REQUEST, () => {
      order.push('completion:start')
      idleDuringCompletion = queue.isIdle()
      queue.once('requestQueueEmpty', () => {
        order.push('empty-event')
      })
      drainPromise = queue.waitForPendingRequests().then(() => {
        order.push('drain')
      })
      order.push('completion:end')
    })

    try {
      const req = pushRequest(queue, { expectResponse: false })
      expect(req.entry.resolve).toHaveBeenCalledTimes(1)
      expect(idleDuringCompletion).toBe(false)
      expect(queue.isIdle()).toBe(true)
      expect(order).toEqual(['completion:start', 'completion:end', 'empty-event'])

      await drainPromise
      expect(order).toEqual(['completion:start', 'completion:end', 'empty-event', 'drain'])
      expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    } finally {
      removeListener()
    }
  })

  it('contains a throwing removeListener hook during waitForPendingRequests on both successful drain and failing diagnostic paths', async () => {
    const ownerG = Symbol('G')
    const revokeError = new Error('owner G revoked during diagnostic')
    const diagnosticFailure = { code: 'WAIT_DIAGNOSTIC_FAILURE' }
    const removeListenerFailure = { code: 'REMOVE_LISTENER_FAILURE' }

    const logger = newLogger()
    const originalDebug = logger.debug.bind(logger)
    let diagnosticAction = null
    logger.debug = jest.fn((message, extra) => {
      if (message === 'Waiting for pending requests' && diagnosticAction) {
        diagnosticAction()
      }
      return originalDebug(message, extra)
    })

    queue = createQueue({ maxInFlightRequests: 1, logger })
    queue.on('removeListener', (eventName) => {
      if (eventName === 'requestQueueEmpty') {
        throw removeListenerFailure
      }
    })

    // Path 1: successful diagnostic empties queue while removeListener throws
    queue.maybeThrottle(500)
    const g1 = pushRequest(queue, { owner: ownerG })
    diagnosticAction = () => {
      queue.revokePending(ownerG, revokeError)
    }
    const successDrain = queue.waitForPendingRequests()
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(revokeError)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    expect(queue.isIdle()).toBe(true)
    await successDrain

    // Path 2: diagnostic throws before queue empties while removeListener throws
    queue.maybeThrottle(500)
    const g2 = pushRequest(queue, { owner: ownerG })
    diagnosticAction = () => {
      throw diagnosticFailure
    }
    await expect(queue.waitForPendingRequests()).rejects.toBe(diagnosticFailure)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    expect(queue.revokePending(ownerG, revokeError)).toBe(1)
    expect(g2.entry.reject).toHaveBeenCalledTimes(1)

    // Path 3: diagnostic revokes last pending entry and then throws while removeListener throws
    queue.maybeThrottle(500)
    const g3 = pushRequest(queue, { owner: ownerG })
    diagnosticAction = () => {
      queue.revokePending(ownerG, revokeError)
      throw diagnosticFailure
    }
    await expect(queue.waitForPendingRequests()).rejects.toBe(diagnosticFailure)
    expect(g3.entry.reject).toHaveBeenCalledTimes(1)
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
    expect(queue.isIdle()).toBe(true)
  })

  it('discharges suppressed requestQueueEmpty on normal return when an immediate response-expected send synchronously rejects the queue', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
    })

    const closeError = new Error('synchronous transport close during immediate write')
    const order = []
    let idleDuringSend = null
    let drainPromise = null
    let drainResolved = false
    let emptyEvents = 0

    const removeSizeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      order.push(`queue-size:${event.payload.queueSize}`)
    })
    const onEmpty = () => {
      emptyEvents += 1
      order.push('empty-event')
    }
    queue.on('requestQueueEmpty', onEmpty)

    try {
      const req = pushRequest(queue, {
        expectResponse: true,
        entry: {
          reject: jest.fn(() => {
            order.push('request:reject')
          }),
        },
        sendRequest: () => {
          order.push('send:start')
          drainPromise = queue.waitForPendingRequests().then(() => {
            drainResolved = true
            order.push('drain')
          })
          queue.rejectAll(closeError)
          idleDuringSend = queue.isIdle()
          order.push('send:end')
        },
      })

      expect(req.entry.reject).toHaveBeenCalledTimes(1)
      expect(req.entry.reject).toHaveBeenCalledWith(closeError)
      expect(idleDuringSend).toBe(false)
      expect(queue.isIdle()).toBe(true)
      expect(emptyEvents).toBe(1)
      expect(order).toEqual([
        'send:start',
        'request:reject',
        'queue-size:0',
        'send:end',
        'empty-event',
      ])
      expect(jest.getTimerCount()).toBe(0)

      await drainPromise
      expect(drainResolved).toBe(true)
      expect(emptyEvents).toBe(1)
      expect(order).toEqual([
        'send:start',
        'request:reject',
        'queue-size:0',
        'send:end',
        'empty-event',
        'drain',
      ])
    } finally {
      queue.removeListener('requestQueueEmpty', onEmpty)
      removeSizeListener()
    }
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('publishes updated NETWORK_REQUEST_QUEUE_SIZE when a queued write throws without letting a failing size observer replace the write error', async () => {
    const emitter = new InstrumentationEventEmitter()
    const logger = newLogger()
    const loggerError = jest.spyOn(logger, 'error')
    const timerWriteError = new Error('queued timer write failed')
    const replyWriteError = new Error('queued reply write failed')
    const observerError = { code: 'QUEUE_SIZE_OBSERVER_FAILURE' }
    const order = []
    const sizeValues = []
    let throwOnZeroSize = false
    let emptyEvents = 0

    const onDispatchFailure = jest.fn(() => {
      order.push('onDispatchFailure')
    })

    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
      logger,
      onDispatchFailure,
    })

    const removeSizeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      sizeValues.push(event.payload.queueSize)
      order.push(`queue-size:${event.payload.queueSize}`)
      if (throwOnZeroSize && event.payload.queueSize === 0) {
        throwOnZeroSize = false
        throw observerError
      }
    })
    const onEmpty = () => {
      emptyEvents += 1
      order.push('empty-event')
    }
    queue.on('requestQueueEmpty', onEmpty)

    try {
      // Subcase 1: timer-driven queued write throw drops queue size from 1 to 0
      queue.maybeThrottle(50)
      const timerReq = pushRequest(queue, {
        expectResponse: true,
        sendRequest: () => {
          throw timerWriteError
        },
      })
      const timerDrain = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await timerDrain

      expect(timerReq.entry.reject).toHaveBeenCalledTimes(1)
      expect(timerReq.entry.reject).toHaveBeenCalledWith(timerWriteError)
      expect(onDispatchFailure).toHaveBeenCalledTimes(1)
      expect(onDispatchFailure).toHaveBeenCalledWith(timerWriteError)
      expect(sizeValues).toEqual([1, 0])
      expect(order).toEqual(['queue-size:1', 'queue-size:0', 'onDispatchFailure', 'empty-event'])
      expect(emptyEvents).toBe(1)
      expect(queue.isIdle()).toBe(true)

      // Subcase 2: reply-driven queued write throw with a throwing size observer preserves the original write error
      sizeValues.length = 0
      order.length = 0
      emptyEvents = 0

      const inflightReq = pushRequest(queue, { expectResponse: true })
      const replyReq = pushRequest(queue, {
        expectResponse: true,
        sendRequest: () => {
          throw replyWriteError
        },
      })
      throwOnZeroSize = true
      const replyDrain = queue.waitForPendingRequests()

      let caught
      try {
        queue.fulfillRequest({
          correlationId: inflightReq.entry.correlationId,
          payload: null,
          size: 0,
        })
      } catch (error) {
        caught = error
      }

      expect(caught).toBe(replyWriteError)
      expect(inflightReq.entry.resolve).toHaveBeenCalledTimes(1)
      expect(replyReq.entry.reject).toHaveBeenCalledTimes(1)
      expect(replyReq.entry.reject).toHaveBeenCalledWith(replyWriteError)
      expect(sizeValues).toEqual([1, 0])
      expect(loggerError).toHaveBeenCalledWith(
        'A queue observer failed',
        expect.objectContaining({ cause: observerError })
      )

      await replyDrain
      expect(emptyEvents).toBe(1)
      expect(queue.isIdle()).toBe(true)
    } finally {
      queue.removeListener('requestQueueEmpty', onEmpty)
      removeSizeListener()
    }
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('publishes NETWORK_REQUEST_QUEUE_SIZE before a single requestQueueEmpty when a rejectAll size listener pushes an immediate acks=0 request', async () => {
    const emitter = new InstrumentationEventEmitter()
    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
    })

    const rejectError = new Error('standalone rejectAll')
    const order = []
    let emptyEvents = 0
    let nestedAcksZero = null
    let idleDuringSize = null
    let reentered = false

    const removeSizeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      order.push(`queue-size:${event.payload.queueSize}:start`)
      if (!reentered) {
        reentered = true
        nestedAcksZero = pushRequest(queue, {
          expectResponse: false,
          entry: {
            resolve: jest.fn(() => {
              order.push('nested-acks0:resolve')
            }),
          },
        })
        idleDuringSize = queue.isIdle()
      }
      order.push(`queue-size:${event.payload.queueSize}:end`)
    })
    const onEmpty = () => {
      emptyEvents += 1
      order.push('empty-event')
    }
    queue.on('requestQueueEmpty', onEmpty)

    try {
      const inflight = pushRequest(queue, {
        expectResponse: true,
        entry: {
          reject: jest.fn(() => {
            order.push('inflight:reject')
          }),
        },
      })
      const drainPromise = queue.waitForPendingRequests().then(() => {
        order.push('drain')
      })

      queue.rejectAll(rejectError)

      expect(inflight.entry.reject).toHaveBeenCalledTimes(1)
      expect(inflight.entry.reject).toHaveBeenCalledWith(rejectError)
      expect(nestedAcksZero.entry.resolve).toHaveBeenCalledTimes(1)
      expect(idleDuringSize).toBe(false)
      expect(queue.isIdle()).toBe(true)
      expect(emptyEvents).toBe(1)
      expect(order).toEqual([
        'inflight:reject',
        'queue-size:0:start',
        'nested-acks0:resolve',
        'queue-size:0:end',
        'empty-event',
      ])

      await drainPromise
      expect(emptyEvents).toBe(1)
      expect(order).toEqual([
        'inflight:reject',
        'queue-size:0:start',
        'nested-acks0:resolve',
        'queue-size:0:end',
        'empty-event',
        'drain',
      ])
    } finally {
      queue.removeListener('requestQueueEmpty', onEmpty)
      removeSizeListener()
    }
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('contains a one-shot NETWORK_REQUEST_QUEUE_SIZE listener failure on a queued onWrite refusal without closing a live connection', async () => {
    const fake = createFakeSocketFactory()
    const emitter = new InstrumentationEventEmitter()
    const connection = new Connection(
      connectionOpts({
        socketFactory: fake.factory,
        instrumentationEmitter: emitter,
        maxInFlightRequests: 1,
        enforceRequestTimeout: false,
        connectionsMaxIdle: 0,
      })
    )
    connections.push(connection)
    await connection.connect()

    const socket = fake.state.socket
    const loggerError = jest.spyOn(connection.requestQueue.logger, 'error')
    const onWriteError = new Error('queued onWrite refused')
    const observerError = { code: 'ONE_SHOT_QUEUE_SIZE_FAILURE' }
    const sizeValues = []
    const order = []
    let emptyEvents = 0
    let throwOnFirstZero = true

    const removeSizeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      sizeValues.push(event.payload.queueSize)
      order.push(`queue-size:${event.payload.queueSize}`)
      if (event.payload.queueSize === 0 && throwOnFirstZero) {
        throwOnFirstZero = false
        throw observerError
      }
    })
    const onEmpty = () => {
      emptyEvents += 1
      order.push('empty-event')
    }
    connection.requestQueue.on('requestQueueEmpty', onEmpty)

    try {
      connection.requestQueue.maybeThrottle(50)
      const req = pushRequest(connection.requestQueue, {
        expectResponse: true,
        onWrite: () => {
          throw onWriteError
        },
      })
      expect(connection.requestQueue.inflight.size).toBe(0)
      expect(connection.requestQueue.pending).toHaveLength(1)

      const drainPromise = connection.requestQueue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await drainPromise

      expect(connection.isConnected()).toBe(true)
      expect(socket.destroyed).toBe(false)
      expect(req.entry.reject).toHaveBeenCalledTimes(1)
      expect(req.entry.reject).toHaveBeenCalledWith(onWriteError)
      expect(req.sendRequest).not.toHaveBeenCalled()
      expect(loggerError).toHaveBeenCalledWith(
        'A queue observer failed',
        expect.objectContaining({ cause: observerError })
      )
      expect(sizeValues).toEqual([1, 0, 0])
      expect(order).toEqual(['queue-size:1', 'queue-size:0', 'queue-size:0', 'empty-event'])
      expect(emptyEvents).toBe(1)
      expect(connection.requestQueue.isIdle()).toBe(true)
    } finally {
      connection.requestQueue.removeListener('requestQueueEmpty', onEmpty)
      removeSizeListener()
    }
    expect(connection.requestQueue.listenerCount('requestQueueEmpty')).toBe(0)
  })

  it('publishes NETWORK_REQUEST_QUEUE_SIZE zero and drains cleanly when a queued onWrite refusal is followed by a throwing Consumed pending request diagnostic', async () => {
    const emitter = new InstrumentationEventEmitter()
    const baseLogger = newLogger()
    const loggerError = new Error('consumed pending request diagnostic failed')
    const logger = {
      ...baseLogger,
      debug: (message, extra) => {
        if (message === 'Consumed pending request') {
          throw loggerError
        }
        return baseLogger.debug(message, extra)
      },
    }

    queue = createQueue({
      maxInFlightRequests: 1,
      enforceRequestTimeout: false,
      instrumentationEmitter: emitter,
      logger,
    })

    const onWriteError = new Error('standalone queued onWrite refused')
    const sizeValues = []
    const order = []
    let emptyEvents = 0

    const removeSizeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
      sizeValues.push(event.payload.queueSize)
      order.push(`queue-size:${event.payload.queueSize}`)
    })
    const onEmpty = () => {
      emptyEvents += 1
      order.push('empty-event')
    }
    queue.on('requestQueueEmpty', onEmpty)

    try {
      queue.maybeThrottle(50)
      const req = pushRequest(queue, {
        expectResponse: true,
        onWrite: () => {
          throw onWriteError
        },
      })
      expect(queue.inflight.size).toBe(0)
      expect(queue.pending).toHaveLength(1)

      const drainPromise = queue.waitForPendingRequests()

      jest.advanceTimersByTime(50)
      await drainPromise

      expect(req.entry.reject).toHaveBeenCalledTimes(1)
      expect(req.entry.reject).toHaveBeenCalledWith(onWriteError)
      expect(req.sendRequest).not.toHaveBeenCalled()
      expect(sizeValues).toEqual([1, 0])
      expect(order).toEqual(['queue-size:1', 'queue-size:0', 'empty-event'])
      expect(emptyEvents).toBe(1)
      expect(queue.isIdle()).toBe(true)
    } finally {
      queue.removeListener('requestQueueEmpty', onEmpty)
      removeSizeListener()
    }
    expect(queue.listenerCount('requestQueueEmpty')).toBe(0)
  })
})
