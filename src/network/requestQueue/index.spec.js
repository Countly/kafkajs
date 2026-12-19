jest.setTimeout(3000)

const sleep = require('../../utils/sleep')
const { newLogger } = require('testHelpers')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const events = require('../instrumentationEvents')
const RequestQueue = require('./index')
const { KafkaJSInvariantViolation } = require('../../errors')

describe('Network > RequestQueue', () => {
  let requestQueue
  let correlationId = 0

  const createEntry = () => ({
    correlationId: correlationId++,
    resolve: jest.fn(),
    reject: jest.fn(),
  })

  const createRequestQueue = (args = {}) =>
    new RequestQueue({
      maxInFlightRequests: 2,
      requestTimeout: 50,
      clientId: 'KafkaJS',
      broker: 'localhost:9092',
      logger: newLogger(),
      ...args,
    })

  beforeEach(() => {
    requestQueue = createRequestQueue()
  })

  afterEach(() => {
    requestQueue.destroy()
  })

  it('limits pending requests even when frames are built at write time', () => {
    requestQueue.maybeThrottle(60000)
    const reject = jest.fn()
    for (let id = 0; id <= 10000; id++) {
      requestQueue.push({ entry: { correlationId: id, reject }, sendRequest: () => {} })
    }
    expect(requestQueue.pending).toHaveLength(10000)
    expect(reject).toHaveBeenCalledTimes(1)
  })

  it('bounds throttle and restores pending byte capacity on revocation', () => {
    const owner = {}
    const push = () => {
      const entry = createEntry()
      requestQueue.push({ entry, owner, frameLength: 128 * 1024 * 1024, sendRequest: jest.fn() })
      return entry
    }
    requestQueue.maybeThrottle(2147483647)
    expect(requestQueue.throttledUntil).toBeLessThanOrEqual(Date.now() + 60000)
    push()
    expect(push().reject).toHaveBeenCalledWith(expect.objectContaining({ retriable: false }))
    expect(requestQueue.revokePending(owner, new Error())).toBe(1)
    expect(push().reject).not.toHaveBeenCalled()
    expect(requestQueue.pending).toHaveLength(1)
  })

  describe('#waitForPendingRequests', () => {
    let request, send, size, payload

    beforeEach(() => {
      send = jest.fn()
      payload = { ok: true }
      size = 32
      request = {
        sendRequest: send,
        entry: createEntry(),
        expectResponse: true,
      }
    })

    it('blocks until all pending requests are fulfilled', async () => {
      const emitter = new InstrumentationEventEmitter()
      requestQueue = createRequestQueue({
        instrumentationEmitter: emitter,
      })

      const removeListener = emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, (event) => {
        if (event.payload.queueSize === 0) {
          requestQueue.fulfillRequest({
            correlationId: request.entry.correlationId,
            payload,
            size,
          })
        }
      })

      requestQueue.maybeThrottle(50)
      requestQueue.push(request)

      expect(requestQueue.pending.length).toEqual(1)
      expect(requestQueue.inflight.size).toEqual(0)

      await requestQueue.waitForPendingRequests()

      removeListener()
      expect(requestQueue.pending.length).toEqual(0)
      expect(requestQueue.inflight.size).toEqual(0)
    })

    it('blocks until the inflight request is timed out', async () => {
      const emitter = new InstrumentationEventEmitter()
      const requestTimeout = 1
      requestQueue = createRequestQueue({
        instrumentationEmitter: emitter,
        enforceRequestTimeout: true,
        requestTimeout,
      })
      requestQueue.scheduleRequestTimeoutCheck()
      requestQueue.push(request)

      expect(requestQueue.pending.length).toEqual(0)
      expect(requestQueue.inflight.size).toEqual(1)

      await sleep(requestTimeout + 10)

      await requestQueue.waitForPendingRequests()

      expect(requestQueue.pending.length).toEqual(0)
      expect(requestQueue.inflight.size).toEqual(0)
    })
  })

  describe('#push', () => {
    let request, send

    beforeEach(() => {
      send = jest.fn()
      request = {
        sendRequest: send,
        entry: createEntry(),
        expectResponse: true,
      }
    })

    describe('when there are no inflight requests', () => {
      it('calls send on the request', () => {
        requestQueue.push(request)
        expect(send).toHaveBeenCalledTimes(1)
      })

      describe('when the request does not require a response', () => {
        beforeEach(() => {
          request.expectResponse = false
        })

        it('deletes the inflight request and complete the request', () => {
          requestQueue.push(request)
          expect(request.entry.resolve).toHaveBeenCalledWith(
            expect.objectContaining({ size: 0, payload: null })
          )

          expect(requestQueue.inflight.size).toEqual(0)
        })
      })
    })

    describe('when there are many inflight requests', () => {
      beforeEach(() => {
        while (requestQueue.inflight.size < requestQueue.maxInFlightRequests) {
          const request = {
            sendRequest: jest.fn(),
            entry: createEntry(),
            expectResponse: true,
          }

          requestQueue.push(request)
        }
      })

      it('adds the new request to the pending queue', () => {
        expect(requestQueue.inflight.size).toEqual(requestQueue.maxInFlightRequests)
        requestQueue.push(request)
        expect(requestQueue.inflight.size).toEqual(requestQueue.maxInFlightRequests)
        expect(requestQueue.pending.length).toEqual(1)
      })

      describe('when the request does not require a response', () => {
        beforeEach(() => {
          request.expectResponse = false
        })

        it('deletes the inflight request and complete the request when it is processed', () => {
          requestQueue.push(request)

          // Process the queue except the entry for the request, which should get handled automatically
          for (const correlationId of requestQueue.inflight.keys()) {
            if (correlationId !== request.entry.correlationId) {
              requestQueue.fulfillRequest({ correlationId, size: 1, payload: Buffer.from('a') })
            }
          }
          expect(request.entry.resolve).toHaveBeenCalledWith(
            expect.objectContaining({ size: 0, payload: null })
          )

          expect(requestQueue.inflight.size).toEqual(0)
        })
      })

      describe('when maxInFlightRequests is null', () => {
        let maxInFlightRequests

        beforeEach(() => {
          maxInFlightRequests = requestQueue.maxInFlightRequests
          requestQueue.maxInFlightRequests = null
        })

        it('does not enforce the number of inflight requests', () => {
          expect(requestQueue.inflight.size).toEqual(maxInFlightRequests)
          requestQueue.push(request)
          expect(requestQueue.inflight.size).toEqual(maxInFlightRequests + 1)
        })
      })
    })

    it('respects the client-side throttling', async () => {
      const sendDone = new Promise((resolve) => {
        request.sendRequest = () => {
          resolve(Date.now())
        }
      })

      expect(requestQueue.canSendSocketRequestImmediately()).toBe(true)

      const before = Date.now()
      const throttledUntilBefore = requestQueue.throttledUntil
      expect(throttledUntilBefore).toBeLessThan(before)

      const clientSideThrottleTime = 500
      requestQueue.maybeThrottle(clientSideThrottleTime)
      expect(requestQueue.throttledUntil).toBeGreaterThanOrEqual(before + clientSideThrottleTime)
      requestQueue.push(request)

      const sentAt = await sendDone
      expect(sentAt).toBeGreaterThanOrEqual(before + clientSideThrottleTime)
    })

    it('ensure request is sent when client-side throttling delay is marginal', async () => {
      const sendDone = new Promise((resolve) => {
        request.sendRequest = () => {
          resolve(Date.now())
        }
      })

      expect(requestQueue.canSendSocketRequestImmediately()).toBe(true)
      const socketRequest = requestQueue.createSocketRequest(request)
      requestQueue.pending.push(socketRequest)

      const before = Date.now()
      const clientSideThrottleTime = 1
      requestQueue.maybeThrottle(clientSideThrottleTime)
      // Sleep until the marginal delay is passed before calling scheduleCheckPendingRequests()
      await sleep(clientSideThrottleTime)
      requestQueue.scheduleCheckPendingRequests()

      const sentAt = await sendDone
      expect(sentAt).toBeGreaterThanOrEqual(before + clientSideThrottleTime)
    })

    it('rejects a request whose write hook throws with what it threw, writing nothing and taking no slot', () => {
      const refusal = new Error('the commit lost its authority')
      request.onWrite = () => {
        throw refusal
      }

      requestQueue.push(request)

      expect(request.entry.reject).toHaveBeenCalledWith(refusal)
      expect(send).not.toHaveBeenCalled()
      expect(requestQueue.inflight.size).toEqual(0)
      expect(requestQueue.pending.length).toEqual(0)
    })

    it('does not allow for a inflight correlation ids collision', async () => {
      requestQueue.inflight.set(request.entry.correlationId, 'already existing inflight')
      expect(() => {
        requestQueue.push(request)
      }).toThrow(new KafkaJSInvariantViolation('Correlation id already exists'))
    })
  })

  describe('#fulfillRequest', () => {
    let request, send, size, payload

    beforeEach(() => {
      send = jest.fn()
      payload = { ok: true }
      size = 32
      request = {
        sendRequest: send,
        entry: createEntry(),
        expectResponse: true,
      }
    })

    it('deletes the inflight request and calls completed on the request', () => {
      requestQueue.push(request)
      expect(requestQueue.inflight.size).toEqual(1)

      requestQueue.fulfillRequest({
        correlationId: request.entry.correlationId,
        payload,
        size,
      })

      expect(requestQueue.inflight.size).toEqual(0)
      expect(request.entry.resolve).toHaveBeenCalledWith(expect.objectContaining({ size, payload }))
    })

    describe('when there are pending requests', () => {
      beforeEach(() => {
        while (requestQueue.inflight.size < requestQueue.maxInFlightRequests) {
          const request = {
            sendRequest: jest.fn(),
            entry: createEntry(),
            expectResponse: true,
          }

          requestQueue.push(request)
        }
      })

      it('calls send on the earliest pending request', () => {
        requestQueue.push(request)
        expect(requestQueue.pending.length).toEqual(1)

        const currentInflightSize = requestQueue.inflight.size

        // Pick one of the inflight requests to fulfill
        const correlationId = requestQueue.inflight.keys().next().value
        requestQueue.fulfillRequest({
          correlationId,
          payload,
          size,
        })

        expect(send).toHaveBeenCalled()
        expect(requestQueue.pending.length).toEqual(0)
        expect(requestQueue.inflight.size).toEqual(currentInflightSize)
      })
    })
  })

  describe('#rejectAll', () => {
    it('calls rejected on all requests (inflight + pending)', () => {
      const allRequests = []
      while (requestQueue.inflight.size < requestQueue.maxInFlightRequests) {
        const request = {
          sendRequest: jest.fn(),
          entry: createEntry(),
          expectResponse: true,
        }

        requestQueue.push(request)
        allRequests.push(request)
      }

      const pendingRequest = {
        sendRequest: jest.fn(),
        entry: createEntry(),
        expectResponse: true,
      }

      requestQueue.push(pendingRequest)
      allRequests.push(pendingRequest)

      expect(requestQueue.inflight.size).toEqual(requestQueue.maxInFlightRequests)
      expect(requestQueue.pending.length).toEqual(1)

      const error = new Error('Broker closed the connection')
      requestQueue.rejectAll(error)

      expect(requestQueue.inflight.size).toEqual(0)
      expect(requestQueue.pending.length).toEqual(0)

      for (const request of allRequests) {
        expect(request.entry.reject).toHaveBeenCalledWith(error)
      }
    })
  })

  describe('instrumentation events', () => {
    let emitter, removeListener, eventCalled, request, payload, size, requestTimeout

    beforeEach(() => {
      requestTimeout = 1
      eventCalled = jest.fn()
      emitter = new InstrumentationEventEmitter()
      requestQueue = createRequestQueue({
        instrumentationEmitter: emitter,
        enforceRequestTimeout: true,
        requestTimeout,
      })
      request = {
        sendRequest: jest.fn(),
        entry: createEntry(),
        expectResponse: true,
      }
      payload = { ok: true }
      size = 32
    })

    afterEach(() => {
      removeListener && removeListener()
    })

    it('does not emit the event if the queue size remains the same', () => {
      emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, eventCalled)
      expect(requestQueue.pending.length).toEqual(0)
      requestQueue.push(request)
      expect(requestQueue.pending.length).toEqual(0)
      expect(eventCalled).not.toHaveBeenCalled()
    })

    it('emits NETWORK_REQUEST_QUEUE_SIZE when a new request is added', () => {
      emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, eventCalled)

      while (requestQueue.inflight.size < requestQueue.maxInFlightRequests) {
        const request = {
          sendRequest: jest.fn(),
          entry: createEntry(),
          expectResponse: true,
        }

        requestQueue.push(request)
      }

      requestQueue.push(request)
      expect(eventCalled).toHaveBeenCalledWith({
        id: expect.any(Number),
        type: 'network.request_queue_size',
        timestamp: expect.any(Number),
        payload: {
          broker: 'localhost:9092',
          clientId: 'KafkaJS',
          queueSize: requestQueue.pending.length,
        },
      })
    })

    it('emits NETWORK_REQUEST_QUEUE_SIZE when a request is removed', () => {
      emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, eventCalled)

      while (requestQueue.inflight.size < requestQueue.maxInFlightRequests) {
        const request = {
          sendRequest: jest.fn(),
          entry: createEntry(),
          expectResponse: true,
        }

        requestQueue.push(request)
      }

      requestQueue.push(request)

      // Pick one of the inflight requests to fulfill
      const correlationId = requestQueue.inflight.keys().next().value
      requestQueue.fulfillRequest({
        correlationId,
        payload,
        size,
      })

      expect(eventCalled).toHaveBeenCalledTimes(2)
      expect(eventCalled).toHaveBeenCalledWith({
        id: expect.any(Number),
        type: 'network.request_queue_size',
        timestamp: expect.any(Number),
        payload: {
          broker: 'localhost:9092',
          clientId: 'KafkaJS',
          queueSize: 0,
        },
      })
    })

    it('emits NETWORK_REQUEST_QUEUE_SIZE when the requests are rejected', () => {
      emitter.addListener(events.NETWORK_REQUEST_QUEUE_SIZE, eventCalled)
      const error = new Error('Broker closed the connection')
      requestQueue.rejectAll(error)

      expect(eventCalled).toHaveBeenCalledWith({
        id: expect.any(Number),
        type: 'network.request_queue_size',
        timestamp: expect.any(Number),
        payload: {
          broker: 'localhost:9092',
          clientId: 'KafkaJS',
          queueSize: 0,
        },
      })
    })

    it('emits NETWORK_REQUEST_TIMEOUT', async () => {
      emitter.addListener(events.NETWORK_REQUEST_TIMEOUT, eventCalled)
      requestQueue.scheduleRequestTimeoutCheck()
      requestQueue.push(request)

      await sleep(requestTimeout + 10)

      expect(eventCalled).toHaveBeenCalledWith({
        id: expect.any(Number),
        type: 'network.request_timeout',
        timestamp: expect.any(Number),
        payload: {
          apiKey: request.entry.apiKey,
          apiName: request.entry.apiName,
          apiVersion: request.entry.apiVersion,
          broker: 'localhost:9092',
          clientId: 'KafkaJS',
          correlationId: expect.any(Number),
          createdAt: expect.any(Number),
          pendingDuration: expect.any(Number),
          sentAt: expect.any(Number),
        },
      })
    })
  })

  describe('socket back-pressure', () => {
    let drains, removed, writes

    /** A queue whose socket hands each drain callback to `drains` and its removal to `removed`. */
    const gatedQueue = (args = {}) => {
      drains = []
      removed = []
      writes = []
      return createRequestQueue({
        whenDrained: (callback) => {
          drains.push(callback)
          return () => removed.push(callback)
        },
        ...args,
      })
    }

    /**
     * A request whose write returns `written` and is recorded in `writes` under `name`.
     * @param {string} name
     * @param {boolean|undefined} written what the socket write returns
     * @param {boolean} [expectResponse=false]
     */
    const requestOf = (name, written, expectResponse = false) => ({
      sendRequest: () => {
        writes.push(name)
        return written
      },
      entry: createEntry(),
      expectResponse,
    })

    /** Lets every queued promise callback run. */
    const flush = async () => {
      for (let i = 0; i < 5; i += 1) await Promise.resolve()
    }

    beforeEach(() => {
      jest.useFakeTimers()
    })

    afterEach(() => {
      jest.useRealTimers()
    })

    it('a request without an answer that the socket did not take stays in flight until the socket drains', () => {
      requestQueue = gatedQueue()
      const request = requestOf('first', false)

      requestQueue.push(request)
      expect(request.entry.resolve).not.toHaveBeenCalled()
      expect(requestQueue.inflight.size).toEqual(1)
      expect(drains).toHaveLength(1)

      drains[0]()
      expect(request.entry.resolve).toHaveBeenCalledTimes(1)
      expect(request.entry.resolve).toHaveBeenCalledWith(
        expect.objectContaining({ size: 0, payload: null })
      )
      expect(requestQueue.inflight.size).toEqual(0)
    })

    it('nothing is written after a write the socket did not take, until it drains, whatever maxInFlightRequests is', () => {
      requestQueue = gatedQueue({ maxInFlightRequests: null })

      requestQueue.push(requestOf('first', false, true))
      requestQueue.push(requestOf('second', true, true))
      requestQueue.push(requestOf('third', true, true))
      expect(writes).toEqual(['first'])
      expect(requestQueue.pending).toHaveLength(2)

      drains[0]()
      expect(writes).toEqual(['first', 'second', 'third'])
      expect(requestQueue.pending).toHaveLength(0)
      expect(requestQueue.inflight.size).toEqual(3)
    })

    it('a request without an answer that the socket took completes at once', () => {
      requestQueue = gatedQueue()

      for (const written of [true, undefined]) {
        const request = requestOf('taken', written)
        requestQueue.push(request)
        expect(request.entry.resolve).toHaveBeenCalledTimes(1)
      }
      expect(drains).toHaveLength(0)
      expect(requestQueue.inflight.size).toEqual(0)
    })

    it('waitForPendingRequests resolves once the waiting request drains, not before', async () => {
      requestQueue = gatedQueue()
      requestQueue.push(requestOf('first', false))
      let resolved = false
      const waiting = requestQueue.waitForPendingRequests().then(() => {
        resolved = true
      })

      await flush()
      expect(resolved).toBe(false)
      drains[0]()
      await waiting
      expect(resolved).toBe(true)
    })

    it('a request waiting for drain times out once and a later drain changes nothing', () => {
      const onRequestTimeout = jest.fn()
      requestQueue = gatedQueue({
        enforceRequestTimeout: true,
        requestTimeout: 100,
        onRequestTimeout,
      })
      requestQueue.scheduleRequestTimeoutCheck()
      const request = requestOf('first', false)
      requestQueue.push(request)

      jest.advanceTimersByTime(250)
      expect(onRequestTimeout).toHaveBeenCalledTimes(1)
      expect(request.entry.reject).toHaveBeenCalledTimes(1)
      expect(request.entry.reject.mock.calls[0][0].name).toEqual('KafkaJSRequestTimeoutError')

      drains[0]()
      expect(request.entry.resolve).not.toHaveBeenCalled()
      expect(request.entry.reject).toHaveBeenCalledTimes(1)
    })

    it('a drain that never comes after the waiting request was answered closes the connection once requestTimeout has passed', () => {
      const onRequestTimeout = jest.fn(() => requestQueue.rejectAll(new Error('closed')))
      requestQueue = gatedQueue({
        enforceRequestTimeout: true,
        requestTimeout: 100,
        onRequestTimeout,
      })
      requestQueue.scheduleRequestTimeoutCheck()
      const answered = requestOf('answered', false, true)
      const queued = requestOf('queued', true, true)
      requestQueue.push(answered)
      requestQueue.push(queued)
      requestQueue.fulfillRequest({
        correlationId: answered.entry.correlationId,
        payload: null,
        size: 0,
      })
      expect(answered.entry.resolve).toHaveBeenCalledTimes(1)
      expect(requestQueue.inflight.size).toEqual(0)
      expect(requestQueue.pending).toHaveLength(1)

      jest.advanceTimersByTime(150)
      expect(onRequestTimeout).not.toHaveBeenCalled()

      jest.advanceTimersByTime(100)
      expect(onRequestTimeout).toHaveBeenCalledTimes(1)
      expect(removed).toEqual([drains[0]])
      expect(queued.entry.reject).toHaveBeenCalledTimes(1)
      expect(queued.entry.reject.mock.calls[0][0].message).toEqual('closed')
      expect(writes).toEqual(['answered'])

      jest.advanceTimersByTime(500)
      expect(onRequestTimeout).toHaveBeenCalledTimes(1)
      expect(requestQueue.isIdle()).toBe(true)
    })

    it.each([
      ['teardown', (queue) => queue.rejectAll(new Error('closed'))],
      ['a dispatch failure', (queue) => queue.dispatchFailed(new Error('dispatch failed'))],
      [
        'a timeout',
        (queue) => {
          queue.scheduleRequestTimeoutCheck()
          jest.advanceTimersByTime(250)
        },
      ],
    ])(
      '%s settles a waiting request once, removes its drain listener, and its stale drain changes nothing',
      (_, end) => {
        requestQueue = gatedQueue({ enforceRequestTimeout: true, requestTimeout: 100 })
        const request = requestOf('first', false)
        requestQueue.push(request)

        end(requestQueue)
        expect(request.entry.reject).toHaveBeenCalledTimes(1)
        expect(removed).toEqual([drains[0]])

        const next = requestOf('next', false)
        requestQueue.push(next)
        expect(drains).toHaveLength(2)
        drains[0]()
        expect(next.entry.resolve).not.toHaveBeenCalled()
        expect(requestQueue.inflight.size).toEqual(1)
        expect(request.entry.resolve).not.toHaveBeenCalled()
        expect(request.entry.reject).toHaveBeenCalledTimes(1)
      }
    )

    it('a throwing request listener at drain still sends what waited and empties the queue', () => {
      const emitter = new InstrumentationEventEmitter()
      const logger = { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
      requestQueue = gatedQueue({ instrumentationEmitter: emitter, logger })
      const first = requestOf('first', false)
      const second = requestOf('second', true)
      emitter.addListener(events.NETWORK_REQUEST, (event) => {
        if (event.payload.correlationId === first.entry.correlationId) {
          throw new Error('listener failed')
        }
      })
      const emptied = jest.fn()
      requestQueue.on('requestQueueEmpty', emptied)

      requestQueue.push(first)
      requestQueue.push(second)
      expect(writes).toEqual(['first'])
      drains[0]()

      expect(writes).toEqual(['first', 'second'])
      expect(first.entry.resolve).toHaveBeenCalledTimes(1)
      expect(second.entry.resolve).toHaveBeenCalledTimes(1)
      expect(requestQueue.isIdle()).toBe(true)
      expect(emptied).toHaveBeenCalled()
      expect(logger.error).toHaveBeenCalledWith('A queue observer failed', expect.any(Object))
    })

    it('a socket that cannot register a drain listener does not close the gate, and the failure is reported', () => {
      const logger = { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
      const registrationFailure = new Error('registration failed')
      requestQueue = gatedQueue({
        logger,
        whenDrained: () => {
          throw registrationFailure
        },
      })
      const first = requestOf('first', false)
      const second = requestOf('second', true)

      requestQueue.push(first)
      requestQueue.push(second)

      expect(writes).toEqual(['first', 'second'])
      expect(first.entry.resolve).toHaveBeenCalledTimes(1)
      expect(second.entry.resolve).toHaveBeenCalledTimes(1)
      expect(requestQueue.drainWait).toBeNull()
      expect(requestQueue.isIdle()).toBe(true)
      expect(logger.error).toHaveBeenCalledWith(
        'A queue observer failed',
        expect.objectContaining({ cause: registrationFailure })
      )
    })

    it('a send that fails after a drain ends the transport, and the request that waited still completes', () => {
      const onDispatchFailure = jest.fn()
      requestQueue = gatedQueue({ onDispatchFailure })
      const first = requestOf('first', false)
      const sendFailure = new Error('send failed')
      const second = {
        sendRequest: () => {
          throw sendFailure
        },
        entry: createEntry(),
        expectResponse: true,
      }

      requestQueue.push(first)
      requestQueue.push(second)
      expect(first.entry.resolve).not.toHaveBeenCalled()
      drains[0]()

      expect(first.entry.resolve).toHaveBeenCalledTimes(1)
      expect(second.entry.reject).toHaveBeenCalledWith(sendFailure)
      expect(onDispatchFailure).toHaveBeenCalledTimes(1)
      expect(onDispatchFailure).toHaveBeenCalledWith(sendFailure)
      expect(requestQueue.isIdle()).toBe(true)
    })

    it('a drain listener that fails to unregister is reported while teardown still settles the request', () => {
      const logger = { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
      const removalFailure = new Error('removal failed')
      requestQueue = gatedQueue({
        logger,
        whenDrained: () => () => {
          throw removalFailure
        },
      })
      const request = requestOf('first', false)
      requestQueue.push(request)

      requestQueue.rejectAll(new Error('closed'))

      expect(request.entry.reject).toHaveBeenCalledTimes(1)
      expect(requestQueue.drainWait).toBeNull()
      expect(logger.error).toHaveBeenCalledWith(
        'A queue observer failed',
        expect.objectContaining({ cause: removalFailure })
      )
    })

    it('repeated drain cycles keep write order', () => {
      requestQueue = gatedQueue()
      const requests = ['a', 'b', 'c'].map((name) => requestOf(name, false))
      for (const request of requests) requestQueue.push(request)
      expect(writes).toEqual(['a'])

      drains[0]()
      expect(writes).toEqual(['a', 'b'])
      drains[1]()
      expect(writes).toEqual(['a', 'b', 'c'])
      drains[2]()

      expect(drains).toHaveLength(3)
      for (const request of requests) expect(request.entry.resolve).toHaveBeenCalledTimes(1)
      expect(requestQueue.isIdle()).toBe(true)
    })

    it('no check timer runs while the queue waits for drain', () => {
      requestQueue = gatedQueue({ maxInFlightRequests: 1 })

      requestQueue.push(requestOf('first', false, true))
      requestQueue.push(requestOf('second', true, true))

      expect(requestQueue.pending).toHaveLength(1)
      expect(jest.getTimerCount()).toEqual(0)
    })
  })
})
