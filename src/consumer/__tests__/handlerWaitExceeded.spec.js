const Runner = require('../runner')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { ConsumerOperation } = require('../groupProtocol/interface')
const {
  events: { HANDLER_WAIT_EXCEEDED },
} = require('../instrumentationEvents')
const { newLogger } = require('testHelpers')

const MAX_POLL_INTERVAL = 60000
const HANDLERS_IDLE = 'handlers-idle'

/**
 * A real Runner whose group has handlers running, with the log and the event captured.
 * @returns {{ runner: Runner, warn: jest.SpyInstance, events: object[] }} the rig
 */
const setup = () => {
  const instrumentationEmitter = new InstrumentationEventEmitter()
  const events = []
  instrumentationEmitter.addListener(HANDLER_WAIT_EXCEEDED, (event) => events.push(event))
  const group = {
    groupId: 'g',
    memberId: 'm',
    kind: 'classic',
    attach: () => {},
    getNodeIds: () => [],
    heartbeatInterval: () => 3000,
  }
  const runner = new Runner({
    logger: newLogger(),
    consumerGroup: group,
    instrumentationEmitter,
    concurrency: 1,
    eachBatch: async () => {},
    heartbeatInterval: 3000,
    maxPollInterval: MAX_POLL_INTERVAL,
    onCrash: () => {},
  })
  runner.inFlightHandlers = 1
  const warn = jest.spyOn(runner.logger, 'warn')
  return { runner, warn, events }
}

/**
 * Ends the handlers the way the last one returning does.
 * @param {Runner} runner
 * @returns {void}
 */
const handlersReturn = (runner) => {
  runner.inFlightHandlers = 0
  runner.emit(HANDLERS_IDLE)
}

describe('Consumer > Runner > a handler that outlasts the wait for it', () => {
  beforeEach(() => jest.useFakeTimers())
  afterEach(() => jest.useRealTimers())

  it('warns and emits once when the wait passes maxPollInterval, and keeps waiting', async () => {
    const { runner, warn, events } = setup()
    let settled = false
    const waiting = runner.waitForHandlers().then(() => (settled = true))

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()

    await jest.advanceTimersByTimeAsync(1)
    expect(events).toHaveLength(1)
    expect(warn).toHaveBeenCalledTimes(1)
    expect(events[0].payload).toEqual({
      groupId: 'g',
      memberId: 'm',
      inFlightHandlers: 1,
      maxPollInterval: MAX_POLL_INTERVAL,
      waitedMs: expect.any(Number),
    })
    expect(settled).toBe(false)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 5)
    expect(events).toHaveLength(1)
    expect(warn).toHaveBeenCalledTimes(1)
    expect(settled).toBe(false)

    handlersReturn(runner)
    await waiting
    expect(settled).toBe(true)
    expect(jest.getTimerCount()).toBe(0)
  })

  it('says nothing about a handler that returns before maxPollInterval', async () => {
    const { runner, warn, events } = setup()
    const waiting = runner.waitForHandlers()

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1)
    handlersReturn(runner)
    await waiting
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 2)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()
  })

  it('reports each wait once, counting from its own start', async () => {
    const { runner, warn, events } = setup()

    const first = runner.waitForHandlers()
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL)
    handlersReturn(runner)
    await first

    runner.inFlightHandlers = 1
    const second = runner.waitForHandlers()
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1)
    expect(events).toHaveLength(1)

    await jest.advanceTimersByTimeAsync(1)
    expect(events).toHaveLength(2)
    expect(warn).toHaveBeenCalledTimes(2)
    handlersReturn(runner)
    await second
  })

  it('stops counting when the close that bounds the wait retires it', async () => {
    const { runner, warn, events } = setup()
    const operation = new ConsumerOperation()
    runner.waitForHandlers(operation)
    expect(jest.getTimerCount()).toBe(1)

    operation.retire(new Error('closed'))
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 2)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()
  })

  it('does not wait, and starts no timer, when no handler is running', async () => {
    const { runner, events } = setup()
    runner.inFlightHandlers = 0

    await runner.waitForHandlers()
    expect(jest.getTimerCount()).toBe(0)
    expect(events).toHaveLength(0)
  })
})
