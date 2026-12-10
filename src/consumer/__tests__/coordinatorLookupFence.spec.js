const CoordinatorLookup = require('../coordinatorLookup')
const { KafkaJSConnectionError } = require('../../errors')

const { withGroupCoordinator } = require('../../../testHelpers/coordinatorLeases')

const { adaptWaiterFence } = CoordinatorLookup

describe('Consumer > coordinator lookup > the connected binding', () => {
  const lookupOn = (binding) => {
    const lease = { active: true, binding }
    const cluster = { acquireCoordinatorLease: () => lease }
    const lookup = new CoordinatorLookup({ cluster, groupId: 'g' })
    lookup.ensureLease()
    return lookup
  }
  const bindingOn = ({ active = true, retired = false, connected = true } = {}) => ({
    active,
    transport: { retired, broker: { isConnected: () => connected } },
  })

  test('there is no connected binding before the lease holds one', () => {
    expect(lookupOn(null).connectedBinding).toBeNull()
    expect(new CoordinatorLookup({ cluster: {}, groupId: 'g' }).connectedBinding).toBeNull()
  })

  test('an inactive binding is not connected', () => {
    expect(lookupOn(bindingOn({ active: false })).connectedBinding).toBeNull()
  })

  test('a binding on a retired transport is not connected', () => {
    expect(lookupOn(bindingOn({ retired: true })).connectedBinding).toBeNull()
  })

  test('a binding whose connection is closed is not connected', () => {
    expect(lookupOn(bindingOn({ connected: false })).connectedBinding).toBeNull()
  })

  test('an active binding on a live transport with an open connection is returned', () => {
    const binding = bindingOn()
    expect(lookupOn(binding).connectedBinding).toBe(binding)
  })

  test('a binding on a retired fake broker is not connected', async () => {
    const broker = { retired: false, isConnected: () => true }
    const cluster = withGroupCoordinator({}, broker)
    const lookup = new CoordinatorLookup({ cluster, groupId: 'g' })
    const binding = await cluster.resolveCoordinator(lookup.ensureLease())

    expect(lookup.connectedBinding).toBe(binding)
    broker.retired = true
    expect(lookup.connectedBinding).toBeNull()
  })
})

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
