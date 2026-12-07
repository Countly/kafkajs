const Runner = require('../runner')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { ConsumerOperation } = require('../groupProtocol/interface')
const {
  events: { HANDLER_WAIT_EXCEEDED },
} = require('../instrumentationEvents')
const { newLogger } = require('testHelpers')

const MAX_POLL_INTERVAL = 60000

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
 * A wait the test ends by hand.
 * @returns {{ wait: () => Promise<string>, end: () => void, fail: (error: Error) => void }}
 */
const manualWait = () => {
  let end
  let fail
  const promise = new Promise((resolve, reject) => {
    end = () => resolve('ended')
    fail = reject
  })
  return { wait: () => promise, end, fail }
}

describe('Consumer > Runner > a handler that outlasts the wait for it', () => {
  beforeEach(() => jest.useFakeTimers())
  afterEach(() => jest.useRealTimers())

  it('warns and emits once when the wait passes maxPollInterval, and keeps waiting', async () => {
    const { runner, warn, events } = setup()
    const { wait, end } = manualWait()
    let result = null
    const watching = runner.watchHandlerWait(wait).then((value) => (result = value))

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
      waitedMs: MAX_POLL_INTERVAL,
    })
    expect(result).toBeNull()

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 5)
    expect(events).toHaveLength(1)
    expect(warn).toHaveBeenCalledTimes(1)
    expect(result).toBeNull()

    end()
    await watching
    expect(result).toBe('ended')
    expect(jest.getTimerCount()).toBe(0)
  })

  it('says nothing about a handler that returns before maxPollInterval', async () => {
    const { runner, warn, events } = setup()
    const { wait, end } = manualWait()
    const watching = runner.watchHandlerWait(wait)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1)
    runner.inFlightHandlers = 0
    end()
    await watching
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 2)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()
  })

  it('says nothing when no handler is running as the timer fires', async () => {
    const { runner, warn, events } = setup()
    const { wait, end } = manualWait()
    const watching = runner.watchHandlerWait(wait)

    runner.inFlightHandlers = 0
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()

    end()
    await watching
    expect(jest.getTimerCount()).toBe(0)
  })

  it('reports each wait once, counting from its own start', async () => {
    const { runner, warn, events } = setup()

    const first = manualWait()
    const firstWatching = runner.watchHandlerWait(first.wait)
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL)
    first.end()
    await firstWatching

    const second = manualWait()
    const secondWatching = runner.watchHandlerWait(second.wait)
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1)
    expect(events).toHaveLength(1)

    await jest.advanceTimersByTimeAsync(1)
    expect(events).toHaveLength(2)
    expect(warn).toHaveBeenCalledTimes(2)
    second.end()
    await secondWatching
  })

  it('reports two overlapping waits once each, from their own starts', async () => {
    const { runner, warn, events } = setup()
    const first = manualWait()
    const second = manualWait()
    const firstWatching = runner.watchHandlerWait(first.wait)
    await jest.advanceTimersByTimeAsync(1000)
    const secondWatching = runner.watchHandlerWait(second.wait)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL - 1000)
    expect(events.map(({ payload }) => payload.waitedMs)).toEqual([MAX_POLL_INTERVAL])

    await jest.advanceTimersByTimeAsync(1000)
    expect(events.map(({ payload }) => payload.waitedMs)).toEqual([
      MAX_POLL_INTERVAL,
      MAX_POLL_INTERVAL,
    ])
    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 5)
    expect(events).toHaveLength(2)
    expect(warn).toHaveBeenCalledTimes(2)

    first.end()
    second.end()
    await Promise.all([firstWatching, secondWatching])
    expect(jest.getTimerCount()).toBe(0)
  })

  it('stops counting when the close that bounds the wait retires it', async () => {
    const { runner, warn, events } = setup()
    const operation = new ConsumerOperation()
    const { wait, end } = manualWait()
    const watching = runner.watchHandlerWait(wait, operation)
    expect(jest.getTimerCount()).toBe(1)

    operation.retire(new Error('closed'))
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 2)
    expect(events).toHaveLength(0)
    expect(warn).not.toHaveBeenCalled()
    end()
    await watching
  })

  it('stops counting when the wait throws, and passes the error on', async () => {
    const { runner, events } = setup()
    const { wait, fail } = manualWait()
    const watching = runner.watchHandlerWait(wait)
    expect(jest.getTimerCount()).toBe(1)

    fail(new Error('stop failed'))
    await expect(watching).rejects.toThrow('stop failed')
    expect(jest.getTimerCount()).toBe(0)

    await jest.advanceTimersByTimeAsync(MAX_POLL_INTERVAL * 2)
    expect(events).toHaveLength(0)
  })

  it('starts no timer, and runs the wait, when no handler is running', async () => {
    const { runner, events } = setup()
    runner.inFlightHandlers = 0

    await expect(runner.watchHandlerWait(async () => 'ran')).resolves.toBe('ran')
    expect(jest.getTimerCount()).toBe(0)
    expect(events).toHaveLength(0)
  })
})
