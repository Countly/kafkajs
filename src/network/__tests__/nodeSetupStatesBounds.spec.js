const { ConnectionSetupPolicy, NodeSetupStates } = require('../connectionSetup')
const ConnectionPool = require('../connectionPool')
const { newLogger } = require('testHelpers')

const CAP = 256
// First failure waits 100 ms; failure state is kept up to 1000 ms after the last failure.
const policy = ConnectionSetupPolicy.resolve(
  { reconnectBackoff: 100, reconnectBackoffMax: 1000 },
  () => 0.5
)

describe('NodeSetupStates bounds', () => {
  let states

  beforeEach(() => {
    jest.useFakeTimers()
    states = new NodeSetupStates(policy, { now: () => performance.now() })
  })

  afterEach(() => {
    states.clear()
    expect(jest.getTimerCount()).toBe(0)
    jest.useRealTimers()
  })

  /** Records one physical failure at `address` through a setup token. */
  const fail = (address) => {
    const token = states.begin(address)
    expect(states.failed(address, performance.now(), token)).toBe(true)
  }

  test('cap+1 unreferenced failures evict the oldest while a live token and a referenced address survive', () => {
    const release = states.reference('kept:1')
    fail('kept:1')
    const failing = states.begin('live:1')
    const live = states.begin('live:1')
    states.failed('live:1', performance.now(), failing)

    for (let n = 0; n <= CAP; n++) {
      jest.advanceTimersByTime(1)
      fail(`gone-${n}:1`)
    }

    expect(states.entries.size).toBe(CAP + 2)
    expect(states.entries.has('gone-0:1')).toBe(false)
    expect(states.entries.has('gone-1:1')).toBe(true)
    expect(states.state('kept:1', performance.now()).failures).toBe(1)
    expect(states.state('live:1', performance.now()).failures).toBe(1)
    expect(jest.getTimerCount()).toBe(1)

    // Once its token ends, the live address is the oldest unreferenced failure and goes first.
    states.finish('live:1', live)
    expect(states.entries.has('live:1')).toBe(false)
    expect(states.entries.size).toBe(CAP + 1)
    release()
  })

  test('an unreferenced failure expires at the maximum backoff with no further access and stops the timer', () => {
    fail('a:1')
    expect(states.state('a:1', performance.now()).waitMs).toBe(100)
    expect(jest.getTimerCount()).toBe(1)

    jest.advanceTimersByTime(999)
    expect(states.entries.has('a:1')).toBe(true)
    jest.advanceTimersByTime(1)
    expect(states.entries.has('a:1')).toBe(false)
    expect(states.timer).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a referenced failure never expires, and leaves at once when its last reference ends late', () => {
    const first = states.reference('b:1')
    const second = states.reference('b:1')
    fail('b:1')
    expect(jest.getTimerCount()).toBe(0)

    jest.advanceTimersByTime(5000)
    first()
    first()
    expect(states.state('b:1', performance.now()).failures).toBe(1)
    second()
    expect(states.entries.has('b:1')).toBe(false)
    expect(states.refs.size).toBe(0)
    expect(jest.getTimerCount()).toBe(0)
  })

  test('cap+1 unreferenced blackouts evict the oldest, an ended one leaves unattended and clear stops the timer', () => {
    const release = states.reference('protected:1')
    states.recordAuthenticationFailure('protected:1', 'first', 60000)
    for (let n = 0; n <= CAP; n++) states.recordAuthenticationFailure(`b-${n}:1`, 'auth', 60000)

    expect(states.blackouts.size).toBe(CAP + 1)
    expect(states.blackout('b-0:1')).toBeNull()
    expect(states.blackout('protected:1')).toEqual({ remainingMs: 60000, errorMessage: 'first' })

    states.clear()
    expect(states.blackouts.size).toBe(0)
    expect(jest.getTimerCount()).toBe(0)

    states.recordAuthenticationFailure('short:1', 'auth', 1000)
    jest.advanceTimersByTime(1000)
    expect(states.blackouts.has('short:1')).toBe(false)
    expect(jest.getTimerCount()).toBe(0)
    release()
  })

  test('a lookup after a blackout ended removes it and stops the timer before the timer ran', () => {
    let clock = 0
    const manual = new NodeSetupStates(policy, { now: () => clock })
    manual.recordAuthenticationFailure('late:1', 'auth', 1000)
    expect(manual.blackout('late:1')).toEqual({ remainingMs: 1000, errorMessage: 'auth' })
    expect(jest.getTimerCount()).toBe(1)

    clock = 1000

    expect(manual.blackout('late:1')).toBeNull()
    expect(manual.blackouts.has('late:1')).toBe(false)
    expect(jest.getTimerCount()).toBe(0)
  })

  test('a late token report after clear changes nothing', () => {
    const token = states.begin('c:1')
    states.clear()
    expect(states.failed('c:1', performance.now(), token)).toBe(false)
    expect(states.ready('c:1', token)).toBe(false)
    expect(states.entries.size).toBe(0)
    expect(states.live.size).toBe(0)
  })

  test('a pool protects its address until its final close, and moving it to shared state moves the reference', async () => {
    const pool = new ConnectionPool({ host: 'p', port: 1, clientId: 'c', logger: newLogger() })
    const own = pool.setupStates
    expect(own.refs.get('p:1')).toBe(1)

    pool.setupStates = states
    expect(own.refs.size).toBe(0)
    expect(states.refs.get('p:1')).toBe(1)
    pool.recordAuthenticationFailure('auth')
    expect(states.blackout('p:1')).toMatchObject({ errorMessage: 'auth' })
    expect(pool.authenticationBlackoutEntry()).toMatchObject({ errorMessage: 'auth' })

    await pool.destroy({ drainTimeout: 0 })
    expect(states.refs.get('p:1')).toBe(1)
    pool.retire()
    await pool.destroy({ drainTimeout: 0 })
    expect(states.refs.has('p:1')).toBe(false)
  })

  test('assigning a pool the state it already holds keeps that state, its blackout and its single reference', async () => {
    const pool = new ConnectionPool({ host: 'p', port: 1, clientId: 'c', logger: newLogger() })
    pool.recordAuthenticationFailure('auth')
    const own = pool.setupStates

    pool.setupStates = own
    expect(pool.setupStates).toBe(own)
    expect(own.blackout('p:1')).toMatchObject({ errorMessage: 'auth' })
    expect(own.refs.get('p:1')).toBe(1)

    pool.setupStates = states
    pool.setupStates = states
    expect(states.refs.get('p:1')).toBe(1)
    expect(own.refs.size).toBe(0)

    pool.retire()
    await pool.destroy({ drainTimeout: 0 })
    expect(states.refs.has('p:1')).toBe(false)
  })
})
