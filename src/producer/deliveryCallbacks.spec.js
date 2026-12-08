const DeliveryCallbacks = require('./deliveryCallbacks')
const { KafkaJSInvalidConfigurationError } = require('../errors')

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

    test.each(['key', 'value', 'header', 'header list'])(
      'refuses a record whose %s Buffer is out of bounds before the partitioner runs',
      (field) => {
        const store = new ArrayBuffer(16, { maxByteLength: 32 })
        const dead = new Uint8Array(store, 4, 4)
        Object.setPrototypeOf(dead, Buffer.prototype)
        store.resize(2)
        const message = {
          key: field === 'key' ? dead : 'k',
          value: field === 'value' ? dead : 'v',
          headers: {
            one: field === 'header' ? dead : 'h',
            many: [field === 'header list' ? dead : 'h'],
          },
        }
        const partitioner = jest.fn(() => 0)
        const route = callbacks.partitioner(partitioner)

        expect(() => route({ message })).toThrow(
          new KafkaJSInvalidConfigurationError(
            'A Buffer changed size while its send was being read'
          )
        )
        expect(() => route({ message })).toThrow(KafkaJSInvalidConfigurationError)
        expect(partitioner).not.toHaveBeenCalled()
        expect(callbacks.check()).toBeUndefined()
      }
    )

    test('marks the refusal of an unreadable Buffer, and no failure of the partitioner itself', () => {
      const store = new ArrayBuffer(16, { maxByteLength: 32 })
      const dead = new Uint8Array(store, 4, 4)
      Object.setPrototypeOf(dead, Buffer.prototype)
      store.resize(2)
      const own = new KafkaJSInvalidConfigurationError('Invalid partition 7')
      const caught = (route, message) => {
        try {
          route({ message })
        } catch (error) {
          return error
        }
      }

      const refusal = caught(
        callbacks.partitioner(() => 0),
        { value: dead }
      )
      const failure = caught(
        callbacks.partitioner(() => {
          throw own
        }),
        { value: 'v' }
      )

      expect(refusal).toBeInstanceOf(KafkaJSInvalidConfigurationError)
      expect(DeliveryCallbacks.unreadable(refusal)).toBe(true)
      expect(failure).toBe(own)
      expect(DeliveryCallbacks.unreadable(failure)).toBe(false)
      expect(DeliveryCallbacks.unreadable('not an error object')).toBe(false)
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
