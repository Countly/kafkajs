const { Kafka, logLevel } = require('../../../index')

describe('Cluster > a `brokers` function that never answers', () => {
  test.each([
    ['producer', (kafka) => kafka.producer()],
    ['consumer', (kafka) => kafka.consumer({ groupId: 'group' })],
    ['admin', (kafka) => kafka.admin()],
  ])('connect() of the %s ends with disconnect({ timeout: 0 })', async (_name, create) => {
    const brokers = jest.fn(() => new Promise(() => {}))
    const client = create(new Kafka({ brokers, logLevel: logLevel.NOTHING }))
    const connecting = client.connect().then(
      () => 'connected',
      (error) => error
    )
    await new Promise(setImmediate)
    expect(brokers).toHaveBeenCalledTimes(1)

    await client.disconnect({ timeout: 0 })

    expect(await connecting).toBeInstanceOf(Error)
    expect(brokers).toHaveBeenCalledTimes(1)
  })
})
