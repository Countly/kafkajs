const { int32, int64, text } = require('../offsetFields')

describe('Producer > state > offsetFields', () => {
  describe('int32', () => {
    test('keeps a primitive as given', () => {
      expect(int32(7)).toBe(7)
      expect(int32('7')).toBe('7')
      expect(int32(null)).toBeNull()
    })

    test('converts an object once, truncating toward zero', () => {
      const valueOf = jest.fn(() => 7.9)
      expect(int32({ valueOf })).toBe(7)
      expect(valueOf).toHaveBeenCalledTimes(1)
      expect(int32({ valueOf: () => -7.9 })).toBe(-7)
      expect(int32({ valueOf: () => NaN })).toBe(0)
    })

    test.each([
      ['above the maximum', 2147483648],
      ['below the minimum', -2147483649],
    ])('refuses an object whose number is %s', (_, number) => {
      expect(() => int32({ valueOf: () => number })).toThrow(
        new RangeError('Offset request field is outside the int32 range')
      )
    })
  })

  describe('text', () => {
    test('keeps a primitive as given', () => {
      expect(text('topic')).toBe('topic')
      expect(text(null)).toBeNull()
    })

    test('refuses an object and a function', () => {
      const refusal = new TypeError('Offset request field must be a string')
      expect(() => text({})).toThrow(refusal)
      expect(() => text(() => 'topic')).toThrow(refusal)
    })
  })

  describe('int64', () => {
    test('keeps a primitive as given', () => {
      expect(int64('42')).toBe('42')
      expect(int64(42)).toBe(42)
    })

    test('keeps the bigint payload of an object as its signed decimal', () => {
      expect(int64({ value: 42n })).toBe('42')
      expect(int64({ value: 2n ** 63n })).toBe('-9223372036854775808')
    })

    test('converts an object without a bigint payload through its own conversion', () => {
      expect(int64({ valueOf: () => 7 })).toBe('7')
    })
  })
})
