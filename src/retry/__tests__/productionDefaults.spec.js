describe('Retry > defaults outside test mode', () => {
  const loadRetry = (nodeEnv) => {
    const previous = process.env.NODE_ENV
    process.env.NODE_ENV = nodeEnv
    try {
      let createRetry
      jest.isolateModules(() => {
        createRetry = require('../index')
      })
      return createRetry
    } finally {
      process.env.NODE_ENV = previous
    }
  }

  test('a retrier loaded outside test mode takes the shipped defaults', () => {
    expect(loadRetry('production').defaults).toEqual({
      maxRetryTime: 30 * 1000,
      initialRetryTime: 300,
      factor: 0.2,
      multiplier: 2,
      retries: 5,
    })
  })

  test('a retrier loaded in test mode takes the faster test defaults', () => {
    const shipped = loadRetry('production').defaults
    const testing = loadRetry('test').defaults
    expect(testing.initialRetryTime).toBeLessThan(shipped.initialRetryTime)
  })
})
