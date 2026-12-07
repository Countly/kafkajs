const DeliveryCallbacks = require('./deliveryCallbacks')

describe('Producer > DeliveryCallbacks', () => {
  let callbacks

  beforeEach(() => {
    callbacks = new DeliveryCallbacks()
  })

  describe('partitioner', () => {
    test('hands the partitioner a frozen copy and leaves string and missing fields as they are', () => {
      const message = { key: 'k', value: null, headers: { plain: 'text', many: ['a', 'b'] } }
      let seen
      const route = callbacks.partitioner((routing) => {
        seen = routing.message
        return 3
      })

      expect(route({ message })).toBe(3)

      expect(seen).not.toBe(message)
      expect(seen).toEqual(message)
      expect(Object.isFrozen(seen)).toBe(true)
      expect(Object.isFrozen(seen.headers)).toBe(true)
      expect(Object.isFrozen(seen.headers.many)).toBe(true)
    })

    test('copies the bytes views of a key, a value and header values', () => {
      const key = Buffer.from('key')
      const value = Buffer.from('value')
      const header = Buffer.from('h')
      let seen
      callbacks.partitioner((routing) => {
        seen = routing.message
        return 0
      })({ message: { key, value, headers: { one: header, many: [header] } } })

      expect(seen.key).not.toBe(key)
      expect(seen.key.equals(key)).toBe(true)
      expect(seen.value.equals(value)).toBe(true)
      expect(seen.headers.one.equals(header)).toBe(true)
      expect(seen.headers.many[0].equals(header)).toBe(true)
    })

    test('refuses reentry while it runs and lifts the refusal after a throw', () => {
      const route = callbacks.partitioner(() => {
        callbacks.check()
      })

      expect(() => route({ message: {} })).toThrow(/cannot call its own producer/)
      expect(callbacks.check()).toBeUndefined()
    })

    test('keeps a rejecting promise from becoming an unhandled rejection', async () => {
      const unhandled = []
      const onUnhandled = (reason) => unhandled.push(reason)
      process.on('unhandledRejection', onUnhandled)
      try {
        const result = callbacks.partitioner(() => Promise.reject(new Error('late')))({
          message: {},
        })
        expect(result).toBeInstanceOf(Promise)
        await new Promise((resolve) => setImmediate(resolve))
      } finally {
        process.off('unhandledRejection', onUnhandled)
      }

      expect(unhandled).toEqual([])
    })
  })

  describe('codec', () => {
    test('rethrows a native error from the factory as it is', () => {
      const failure = new TypeError('no codec')

      expect(() =>
        callbacks.codec(() => {
          throw failure
        }, {})
      ).toThrow(failure)
    })

    test('wraps a value that is not an error thrown by the factory', () => {
      const thrown = { code: 7 }
      let caught
      try {
        callbacks.codec(() => {
          throw thrown
        }, {})
      } catch (error) {
        caught = error
      }

      expect(caught).toBeInstanceOf(Error)
      expect(caught.message).toBe('A custom codec threw a non-Error value')
      expect(caught.cause).toBe(thrown)
    })

    test('wraps a non-error thrown by compress and refuses reentry only while it runs', async () => {
      const thrown = 'plain'
      const codec = callbacks.codec(
        () => ({
          compress: async () => {
            expect(() => callbacks.check()).toThrow(/cannot call its own producer/)
            throw thrown
          },
        }),
        {}
      )

      await expect(codec.compress(Buffer.alloc(0))).rejects.toMatchObject({
        message: 'A custom codec threw a non-Error value',
        cause: thrown,
      })
      expect(callbacks.check()).toBeUndefined()
    })
  })
})
