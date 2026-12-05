const { toPrimitive, NO_PRIMITIVE } = require('./toPrimitive')

describe('Utils > toPrimitive', () => {
  test('hands the hint to Symbol.toPrimitive and returns its primitive', () => {
    const value = { [Symbol.toPrimitive]: (hint) => `hinted ${hint}` }
    expect(toPrimitive(value, 'string')).toBe('hinted string')
    expect(toPrimitive(value, 'number')).toBe('hinted number')
  })

  test('returns NO_PRIMITIVE when Symbol.toPrimitive is not a function', () => {
    expect(toPrimitive({ [Symbol.toPrimitive]: 5 }, 'number')).toBe(NO_PRIMITIVE)
  })

  test('returns NO_PRIMITIVE when Symbol.toPrimitive returns an object', () => {
    expect(toPrimitive({ [Symbol.toPrimitive]: () => ({}) }, 'number')).toBe(NO_PRIMITIVE)
  })

  test('tries valueOf first for a number hint and toString first for a string hint', () => {
    const value = { valueOf: () => 1, toString: () => 'text' }
    expect(toPrimitive(value, 'number')).toBe(1)
    expect(toPrimitive(value, 'string')).toBe('text')
  })

  test('skips a method that returns an object and uses the next one', () => {
    expect(toPrimitive({ valueOf: () => ({}), toString: () => 'text' }, 'number')).toBe('text')
  })

  test('returns NO_PRIMITIVE when no method gives a primitive', () => {
    const bare = Object.create(null)
    expect(toPrimitive(bare, 'number')).toBe(NO_PRIMITIVE)
  })
})
