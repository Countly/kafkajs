const sleep = require('./sleep')
const waitFor = require('./waitFor')

describe('Utils > waitFor', () => {
  it('waits for the condition', async () => {
    let conditionValid = false

    setTimeout(() => {
      conditionValid = true
    }, 6)

    await expect(waitFor(() => conditionValid, { delay: 5 })).resolves.toBe(true)
  })

  it('makes the first try at once with `immediate`, and waits before the next one', async () => {
    const condition = jest.fn().mockReturnValueOnce(false).mockReturnValue(true)
    const pending = waitFor(condition, { delay: 1, immediate: true })
    expect(condition.mock.calls).toEqual([[0]])
    await expect(pending).resolves.toBe(true)
    expect(condition.mock.calls).toEqual([[0], [1]])
  })

  it('leaves no timeout when the immediate check throws synchronously', async () => {
    jest.useFakeTimers()
    try {
      const error = new Error('check failed')
      const check = () => {
        throw error
      }
      await expect(waitFor(check, { immediate: true })).rejects.toBe(error)
      expect(jest.getTimerCount()).toBe(0)
    } finally {
      jest.useRealTimers()
    }
  })

  it('rejects the promise if the callback fail', async () => {
    await expect(
      waitFor(
        () => {
          throw new Error('callback failed!')
        },
        { delay: 1 }
      )
    ).rejects.toHaveProperty('message', 'callback failed!')
  })

  it('rejects the promise if the callback never succeeds', async () => {
    const condition = jest.fn().mockReturnValue(false)
    await expect(waitFor(condition, { delay: 1, maxWait: 2 })).rejects.toHaveProperty(
      'message',
      'Timeout'
    )

    // The check is not rescheduled after a timeout. The one already under way when it fired may
    // still run, so the count is read once that has had time to land and must not grow after.
    await sleep(50)
    const calls = condition.mock.calls.length
    await sleep(50)
    expect(calls).toBeGreaterThan(0)
    expect(condition).toHaveBeenCalledTimes(calls)
  })

  it('rejects the promise with a custom timeout message', async () => {
    await expect(
      waitFor(() => false, { delay: 1, maxWait: 2, timeoutMessage: 'foo bar' })
    ).rejects.toHaveProperty('message', 'foo bar')
  })
})
