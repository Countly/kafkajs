const { Kafka, KafkaJSTelemetryError, KafkaJSInvalidConfigurationError } = require('../../..')

const CASES = [
  ['client', 'enabled', 'stopped'],
  ['client', 'disabled', 'disabled'],
  ['metrics', 'enabled', 'stopped'],
  ['metrics', 'disabled', 'disabled'],
]

describe('telemetry deferred loading', () => {
  test.each(CASES)(
    'contains a persistent %s load failure with telemetry %s',
    async (name, state, reason) => {
      const load = jest.fn(() => {
        throw Object.assign(new Error('Cannot find module'), { code: 'MODULE_NOT_FOUND' })
      })
      jest.doMock(`../${name}`, load)
      try {
        const client = new Kafka({
          brokers: ['localhost:9092'],
          enableMetricsPush: state === 'enabled',
        }).producer()

        const error = await client.clientInstanceId().catch((e) => e)
        expect(error).toBeInstanceOf(KafkaJSTelemetryError)
        expect(error.reason).toBe(reason)
        await expect(client.clientInstanceId({ timeout: -1 })).rejects.toBeInstanceOf(
          KafkaJSInvalidConfigurationError
        )
        expect(client.unregisterMetricFromSubscription({ name: 'app.absent' })).toBeUndefined()
        expect(() => client.unregisterMetricFromSubscription({ name: 'invalid' })).toThrow(
          KafkaJSInvalidConfigurationError
        )
        expect(load).toHaveBeenCalledTimes(state === 'enabled' ? 1 : 0)
      } finally {
        jest.dontMock(`../${name}`)
      }
    }
  )
})
