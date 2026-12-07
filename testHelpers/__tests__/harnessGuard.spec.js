const { CLOCK_PATCH, HarnessGuard, harnessGuard } = require('../harnessGuard')
const { PublicTelemetryRound } = require('../lifecycle')

const realClocks = () => [Date.now, process.hrtime.bigint, performance.now]

const replace = (owner, key, value, harness = false) => {
  if (harness) Object.defineProperty(value, CLOCK_PATCH, { value: { active: true } })
  Object.defineProperty(owner, key, { value, writable: true, configurable: true })
}

describe('harness guard', () => {
  const real = realClocks()

  afterEach(() => harnessGuard().restoreGlobals())

  test('disposes a round its test abandoned and restores the real clocks', async () => {
    const round = new PublicTelemetryRound({ kind: 'producer' })
    round.installClocks()
    round.clock.jump(5)
    expect(Date.now()).toBe(1005)
    const disposing = jest.spyOn(round, 'dispose')

    await harnessGuard().afterTest()

    expect(disposing).toHaveBeenCalledTimes(1)
    expect(harnessGuard().live.has(round)).toBe(false)
    expect(realClocks()).toEqual(real)
  })

  test('does not dispose a round that disposed itself', async () => {
    const round = new PublicTelemetryRound({ kind: 'producer' })
    await round.dispose()
    const disposing = jest.spyOn(round, 'dispose')

    await harnessGuard().afterTest()

    expect(disposing).not.toHaveBeenCalled()
  })

  test('restores harness clocks that no round owns any more', async () => {
    replace(Date, 'now', () => 1, true)
    replace(process.hrtime, 'bigint', () => 2n, true)
    replace(performance, 'now', () => 3, true)

    await harnessGuard().afterTest()

    expect(realClocks()).toEqual(real)
  })

  test('leaves a spy owned by the running spec in place after a test', async () => {
    const spy = jest.spyOn(performance, 'now').mockReturnValue(37)

    await harnessGuard().afterTest()

    expect(performance.now).toBe(spy)
    expect(performance.now()).toBe(37)
    spy.mockRestore()
  })

  test('restores every guarded global after a file, spies and timers included', async () => {
    const setTimeoutBefore = setTimeout
    replace(process.hrtime, 'bigint', () => 2n)
    replace(performance, 'now', () => 3)
    replace(globalThis, 'setTimeout', () => 4)

    await harnessGuard().afterFile()

    expect(realClocks()).toEqual(real)
    expect(setTimeout).toBe(setTimeoutBefore)
  })

  test('restoring twice leaves the real clocks in place', () => {
    replace(process.hrtime, 'bigint', () => 2n, true)
    const guard = harnessGuard()

    guard.restoreGlobals(true)
    guard.restoreGlobals(true)
    guard.restoreGlobals()

    expect(realClocks()).toEqual(real)
  })

  test('a guard created after a leak still restores the real clocks', () => {
    replace(Date, 'now', () => 1)
    replace(process.hrtime, 'bigint', () => 2n)
    replace(performance, 'now', () => 3)

    new HarnessGuard().restoreGlobals()

    expect(realClocks()).toEqual(real)
  })
})
