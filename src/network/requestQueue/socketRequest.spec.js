const SocketRequest = require('./socketRequest')
const { KafkaJSRequestTimeoutError, KafkaJSNonRetriableError } = require('../../errors')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const events = require('../instrumentationEvents')

describe('Network > SocketRequest', () => {
  let request, sendRequest, timeoutHandler
  let correlationId = 0
  const requestTimeout = 50
  const size = 32
  const payload = { ok: true }

  const createSocketRequest = (args = {}) =>
    new SocketRequest({
      requestTimeout,
      broker: 'localhost:9092',
      clientId: 'KafkaJS',
      expectResponse: true,
      entry: {
        apiKey: 0,
        apiVersion: 4,
        apiName: 'Produce',
        correlationId: correlationId++,
        resolve: jest.fn(),
        reject: jest.fn(),
      },
      ...args,
    })

  beforeEach(() => {
    sendRequest = jest.fn()
    timeoutHandler = jest.fn()
    request = createSocketRequest({
      send: sendRequest,
      timeout: timeoutHandler,
    })
  })

  describe('#send', () => {
    it('sends the request using the provided function', () => {
      expect(request.sentAt).toEqual(null)
      expect(request.pendingDuration).toEqual(null)

      request.enforceRequestTimeout = true
      request.send()

      expect(sendRequest).toHaveBeenCalled()
      expect(request.sentAt).toEqual(expect.any(Number))
      expect(request.pendingDuration).toEqual(expect.any(Number))
    })

    it('lets go of the send closure, and the frame it holds, once sent', () => {
      request.send()
      expect(request.sendRequest).toBeNull()
    })

    it('lets go of the guard, whose scope may hold the frame, once sent', () => {
      const guarded = createSocketRequest({ send: sendRequest, guard: () => null })
      expect(guarded.refusal()).toBeNull()
      guarded.send()
      expect(guarded.guard).toBeNull()
    })

    it('lets go of the send closure when rejected unsent', () => {
      request.rejected(new Error('refused'))
      expect(request.sendRequest).toBeNull()
    })

    it('does not call sendRequest more than once', () => {
      request.send()
      expect(() => request.send()).toThrow(KafkaJSNonRetriableError)

      expect(sendRequest).toHaveBeenCalledTimes(1)
    })

    it('executes the timeoutHandler when it times out', async () => {
      jest.spyOn(request, 'rejected')
      request.enforceRequestTimeout = true
      request.send()
      request.timeoutRequest()

      expect(request.rejected).toHaveBeenCalled()
      expect(request.entry.reject).toHaveBeenCalledWith(expect.any(KafkaJSRequestTimeoutError))
      expect(timeoutHandler).toHaveBeenCalled()
    })
  })

  describe('#completed', () => {
    it('resolves the promise', () => {
      expect(request.duration).toEqual(null)

      request.send()
      request.completed({ size, payload })

      expect(request.entry.resolve).toHaveBeenCalledWith({
        correlationId: request.correlationId,
        entry: request.entry,
        size,
        payload,
      })

      expect(request.duration).toEqual(expect.any(Number))
    })

    it('does not call resolve more than once', () => {
      request.send()
      request.completed({ size, payload })
      expect(() => request.completed({ size, payload })).toThrow(KafkaJSNonRetriableError)

      expect(request.entry.resolve).toHaveBeenCalledTimes(1)
    })
  })

  describe('#rejected', () => {
    const error = new Error('Test error')

    it('rejects the promise', () => {
      expect(request.duration).toEqual(null)

      request.send()
      request.rejected(error)

      expect(request.entry.reject).toHaveBeenCalledWith(error)
      expect(request.duration).toEqual(expect.any(Number))
    })

    it('does not call reject more than once', () => {
      request.send()
      request.rejected(error)
      expect(() => request.rejected(error)).toThrow(KafkaJSNonRetriableError)

      expect(request.entry.reject).toHaveBeenCalledTimes(1)
    })
  })

  describe('#matchesOwner', () => {
    it('matches a single owner or batched owner array and ignores unowned requests', () => {
      const ownerG = Symbol('G')
      const ownerH = Symbol('H')
      const unowned = createSocketRequest({ send: sendRequest, timeout: timeoutHandler })
      const ownedByG = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        owner: ownerG,
      })
      const batched = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        owner: [ownerG, ownerH],
      })

      expect(unowned.owner).toBeNull()
      expect(unowned.matchesOwner(ownerG)).toBe(false)
      expect(unowned.matchesOwner(null)).toBe(false)
      expect(ownedByG.matchesOwner(ownerG)).toBe(true)
      expect(ownedByG.matchesOwner(ownerH)).toBe(false)
      expect(ownedByG.matchesOwner(null)).toBe(false)
      expect(batched.matchesOwner(ownerG)).toBe(true)
      expect(batched.matchesOwner(ownerH)).toBe(true)
      expect(batched.matchesOwner(Symbol('other'))).toBe(false)
    })

    it('clears owner identity when completed or rejected', () => {
      const ownerG = Symbol('G')
      const completedReq = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        owner: ownerG,
      })
      completedReq.send()
      completedReq.completed({ size, payload })
      expect(completedReq.owner).toBeNull()
      expect(completedReq.matchesOwner(ownerG)).toBe(false)

      const rejectedReq = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        owner: ownerG,
      })
      rejectedReq.rejected(new Error('revoked'))
      expect(rejectedReq.owner).toBeNull()
      expect(rejectedReq.matchesOwner(ownerG)).toBe(false)
    })

    it('snapshots a batched owner array at construction so caller mutations cannot alter ownership', () => {
      const ownerG = Symbol('G')
      const ownerH = Symbol('H')
      const ownerJ = Symbol('J')
      const ownerK = Symbol('K')
      const owners = [ownerG, ownerH]

      const batched = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        owner: owners,
      })

      owners[0] = ownerJ
      owners.push(ownerK)

      expect(Object.isFrozen(batched.owner)).toBe(true)
      expect(batched.matchesOwner(ownerG)).toBe(true)
      expect(batched.matchesOwner(ownerH)).toBe(true)
      expect(batched.matchesOwner(ownerJ)).toBe(false)
      expect(batched.matchesOwner(ownerK)).toBe(false)
    })
  })

  describe('instrumentation events', () => {
    let emitter, eventCalled

    beforeEach(() => {
      eventCalled = jest.fn()
      emitter = new InstrumentationEventEmitter()
      request = request = createSocketRequest({
        send: sendRequest,
        timeout: timeoutHandler,
        instrumentationEmitter: emitter,
      })
    })

    afterEach(() => {})

    it('emits NETWORK_REQUEST', () => {
      emitter.addListener(events.NETWORK_REQUEST, eventCalled)
      request.send()
      request.completed({ size, payload })
      expect(eventCalled).toHaveBeenCalledWith({
        id: expect.any(Number),
        type: 'network.request',
        timestamp: expect.any(Number),
        payload: {
          apiKey: 0,
          apiName: 'Produce',
          apiVersion: 4,
          broker: 'localhost:9092',
          clientId: 'KafkaJS',
          correlationId: expect.any(Number),
          createdAt: expect.any(Number),
          duration: expect.any(Number),
          pendingDuration: expect.any(Number),
          sentAt: expect.any(Number),
          size,
        },
      })
    })
  })
})
