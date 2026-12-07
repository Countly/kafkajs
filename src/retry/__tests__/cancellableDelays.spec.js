const CancellableDelays = require('../cancellableDelays')

describe('CancellableDelays', () => {
  afterEach(() => {
    jest.useRealTimers()
  })

  it('resolves a delay once its time has passed', async () => {
    jest.useFakeTimers()
    const delays = new CancellableDelays()
    const done = jest.fn()
    const pending = delays.delay(100).then(done)

    jest.advanceTimersByTime(99)
    await Promise.resolve()
    expect(done).not.toHaveBeenCalled()

    jest.advanceTimersByTime(1)
    await pending
    expect(done).toHaveBeenCalledTimes(1)
    expect(delays.naps.size).toBe(0)
  })

  it('cancels every pending delay with the given error and leaves no timer armed', async () => {
    jest.useFakeTimers()
    const delays = new CancellableDelays()
    const error = new Error('stopped')
    const first = delays.delay(100).catch((caught) => caught)
    const second = delays.delay(200).catch((caught) => caught)

    delays.cancel(error)

    expect(await first).toBe(error)
    expect(await second).toBe(error)
    expect(jest.getTimerCount()).toBe(0)
    expect(delays.naps.size).toBe(0)
  })

  it.each([true, false])(
    'lets a sleeping timer keep the process open exactly when unref is not %s',
    async (unref) => {
      const delays = new CancellableDelays({ unref })
      const pending = delays.delay(60000).catch(() => {})
      const [nap] = delays.naps

      expect(nap.timer.hasRef()).toBe(!unref)

      delays.cancel(new Error('stopped'))
      await pending
    }
  )
})
