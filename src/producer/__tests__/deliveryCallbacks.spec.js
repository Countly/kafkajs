const { AsyncLocalStorage } = require('node:async_hooks')
const DeliveryCallbacks = require('../deliveryCallbacks')
const { KafkaJSNonRetriableError } = require('../../errors')

/** Returns the error `fn` throws, or undefined. */
const thrown = (fn) => {
  try {
    fn()
  } catch (error) {
    return error
  }
}

describe('Producer > DeliveryCallbacks', () => {
  afterEach(() => jest.restoreAllMocks())

  test('every producer shares one AsyncLocalStorage for its codec context', async () => {
    const run = jest.spyOn(AsyncLocalStorage.prototype, 'run')
    const producers = [new DeliveryCallbacks(), new DeliveryCallbacks(), new DeliveryCallbacks()]
    for (const callbacks of producers) {
      await callbacks.codec(() => ({ compress: async () => 'done' }), {}).compress()
    }

    expect(run).toHaveBeenCalledTimes(producers.length * 2)
    expect(new Set(run.mock.contexts).size).toBe(1)
  })

  test("a codec refuses only its own producer, also inside another producer's codec", async () => {
    const a = new DeliveryCallbacks()
    const b = new DeliveryCallbacks()
    const seen = {}
    const inner = b.codec(
      () => ({
        compress: async () => {
          await null
          seen.innerA = thrown(a.check)
          seen.innerB = thrown(b.check)
        },
      }),
      {}
    )
    const outer = a.codec(() => {
      seen.factoryA = thrown(a.check)
      seen.factoryB = thrown(b.check)
      return {
        compress: async () => {
          await null
          seen.outerA = thrown(a.check)
          seen.outerB = thrown(b.check)
          await inner.compress()
        },
      }
    }, {})

    await outer.compress()

    expect(seen.factoryA).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(seen.factoryB).toBeUndefined()
    expect(seen.outerA).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(seen.outerB).toBeUndefined()
    expect(seen.innerA).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(seen.innerB).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(thrown(a.check)).toBeUndefined()
    expect(thrown(b.check)).toBeUndefined()
  })

  test('two producers compressing at once keep their own context', async () => {
    const a = new DeliveryCallbacks()
    const b = new DeliveryCallbacks()
    let release
    const gate = new Promise((resolve) => (release = resolve))
    const checks = (self, other) => async () => {
      await gate
      return [thrown(self.check), thrown(other.check)]
    }
    const pending = [
      a.codec(() => ({ compress: checks(a, b) }), {}).compress(),
      b.codec(() => ({ compress: checks(b, a) }), {}).compress(),
    ]
    release()

    for (const [self, other] of await Promise.all(pending)) {
      expect(self).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(other).toBeUndefined()
    }
  })
})
