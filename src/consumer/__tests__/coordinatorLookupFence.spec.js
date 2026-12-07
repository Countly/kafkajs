const CoordinatorLookup = require('../coordinatorLookup')
const { KafkaJSConnectionError } = require('../../errors')

const { adaptWaiterFence } = CoordinatorLookup

describe('Consumer > coordinator lookup > the fence of one waiter', () => {
  test('a signal that is already aborted closes the fence with the abort reason', () => {
    const reason = new Error('the caller gave up')
    const controller = new AbortController()
    controller.abort(reason)

    const { fence, guard } = adaptWaiterFence(null, controller.signal)

    expect(fence.error).toBe(reason)
    expect(guard()).toBe(reason)
  })

  test('an abort whose reason is not an error closes the fence with a connection error', () => {
    const controller = new AbortController()
    controller.abort('stop')

    const { fence } = adaptWaiterFence(null, controller.signal)

    expect(fence.error).toBeInstanceOf(KafkaJSConnectionError)
    expect(fence.error.message).toBe('Coordinator lookup waiter was aborted')
  })

  test('a signal aborted later closes the fence, and cleanup detaches the listener before that', () => {
    const later = new AbortController()
    const detached = new AbortController()
    const removed = jest.spyOn(detached.signal, 'removeEventListener')

    const waiting = adaptWaiterFence(null, later.signal)
    const cleaned = adaptWaiterFence(null, detached.signal)
    expect(waiting.fence.closed).toBe(false)

    later.abort(new Error('aborted while waiting'))
    cleaned.cleanup()
    detached.abort(new Error('aborted after cleanup'))

    expect(waiting.fence.error.message).toBe('aborted while waiting')
    expect(cleaned.fence.closed).toBe(false)
    expect(removed).toHaveBeenCalledWith('abort', expect.any(Function))
  })

  test('a fence without a register method is only asked for its guard, and its refusal reaches the guard', () => {
    let refusal = null
    const fence = { guard: jest.fn(() => refusal) }
    const controller = new AbortController()

    const adapted = adaptWaiterFence(fence, controller.signal)

    expect(adapted.guard()).toBeNull()
    refusal = new Error('the membership was revoked')
    expect(adapted.guard()).toBe(refusal)
  })

  test('a fence alone closes the adapted fence through its registration and unregisters on cleanup', () => {
    const unregister = jest.fn(() => {
      throw new Error('a cleanup that fails')
    })
    const register = jest.fn(() => unregister)

    const adapted = adaptWaiterFence({ guard: () => null, register }, undefined)
    register.mock.calls[0][0](new Error('the membership ended'))

    expect(adapted.fence.error.message).toBe('the membership ended')
    expect(() => adapted.cleanup()).not.toThrow()
    expect(unregister).toHaveBeenCalledTimes(1)
  })
})
