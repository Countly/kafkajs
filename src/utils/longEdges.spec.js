const Long = require('./long')

describe('Utils > Long > edge inputs', () => {
  test('fromInt reads NaN as zero', () => {
    expect(Long.fromInt(NaN).value).toBe(0n)
  })

  test.each(['NaN', 'Infinity', '+Infinity', '-Infinity'])(
    'fromString reads %s as zero',
    (text) => {
      expect(Long.fromString(text).value).toBe(0n)
    }
  )

  test('fromString refuses an empty string', () => {
    expect(() => Long.fromString('')).toThrow('empty string')
  })

  test('notEquals converts a plain number before comparing', () => {
    expect(Long.fromInt(1).notEquals(2)).toBe(true)
    expect(Long.fromInt(2).notEquals(2)).toBe(false)
  })

  test('divide refuses a zero divisor, given as a number or as a Long', () => {
    expect(() => Long.fromInt(4).divide(0)).toThrow('division by zero')
    expect(() => Long.fromInt(4).divide(Long.ZERO)).toThrow('division by zero')
  })

  test('negating the minimum value returns the minimum value', () => {
    expect(Long.MIN_VALUE.negate().value).toBe(-9223372036854775808n)
  })
})
