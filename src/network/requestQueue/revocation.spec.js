const { newLogger } = require('testHelpers')
const { currentDeadline, runWithDeadline } = require('../../admin/deadline')
const { KafkaJSRequestTimeoutError, KafkaJSTimeout } = require('../../errors')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const events = require('../instrumentationEvents')
const RequestQueue = require('./index')

describe('Network > RequestQueue > pending revocation', () => {
  let queue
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

  afterEach(() => {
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
    const g1 = pushRequest(queue, {
      owner: ownerG,
      sendRequest: () => written.push('G1'),
      entry: {
        reject: jest.fn(() => {
          // Re-entrant revoke of G and enqueue of H during rejection
          expect(queue.revokePending(ownerG, revokeG)).toBe(0)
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
    const removeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, () => {
      if (listenerTriggered) return
      listenerTriggered = true
      expect(queue.revokePending(ownerG, revokeG)).toBe(0)
      reentrantFromListener = pushRequest(queue, {
        owner: ownerH,
        sendRequest: () => written.push('H_from_listener'),
      })
      // Revoke H re-entrantly from inside the queue-size listener
      expect(queue.revokePending(ownerH, revokeH)).toBe(2)
    })

    try {
      expect(queue.revokePending(ownerG, revokeG)).toBe(2)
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
      requestTimeout: 100,
      enforceRequestTimeout: true,
      instrumentationEmitter: emitter,
    })
    queue.scheduleRequestTimeoutCheck()

    const ownerG = Symbol('G')
    const ownerH = Symbol('H')
    const written = []
    const revokeError = new Error('owner G revoked at width 5')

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

    // Advance past requestTimeout so written G1 times out on its own deadline
    jest.advanceTimersByTime(200)
    expect(g1.entry.reject).toHaveBeenCalledTimes(1)
    expect(g1.entry.reject).toHaveBeenCalledWith(expect.any(KafkaJSRequestTimeoutError))
    expect(timeoutEvents).toHaveLength(1)
    expect(timeoutEvents[0].payload.correlationId).toBe(g1.entry.correlationId)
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

  it('keeps instrumentation event shapes and counts exact and prefers an entry guard refusal over the fallback error', () => {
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
    const guardRefusal = new Error('guard refused binding')
    const fallbackError = new Error('fallback revoke')

    pushRequest(queue) // unowned inflight
    const unownedPending = pushRequest(queue)
    const guardedG = pushRequest(queue, {
      owner: ownerG,
      guard: () => guardRefusal,
    })
    const batchedGH = pushRequest(queue, {
      owner: [ownerG, ownerH],
      guard: () => null,
    })

    // Unowned entries are never matched by null or an owner
    expect(queue.revokePending(null, fallbackError)).toBe(0)

    // Without a fallback error, only entries whose guard refuses are evicted
    expect(queue.revokePending(ownerG)).toBe(1)
    expect(guardedG.entry.reject).toHaveBeenCalledTimes(1)
    expect(guardedG.entry.reject).toHaveBeenCalledWith(guardRefusal)
    expect(batchedGH.entry.reject).not.toHaveBeenCalled()
    expect(unownedPending.entry.reject).not.toHaveBeenCalled()

    // With a fallback error, remaining matching batched entry is evicted
    expect(queue.revokePending(ownerG, fallbackError)).toBe(1)
    expect(batchedGH.entry.reject).toHaveBeenCalledTimes(1)
    expect(batchedGH.entry.reject).toHaveBeenCalledWith(fallbackError)
    expect(unownedPending.entry.reject).not.toHaveBeenCalled()

    // Event shapes and counts match existing contract; no written or timeout events for revoked entries
    expect(queueSizeEvents.map((e) => e.payload)).toEqual([
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 1 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 2 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 3 },
      { broker: 'localhost:9092', clientId: 'KafkaJS', queueSize: 2 },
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
})
