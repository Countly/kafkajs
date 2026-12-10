const {
  attachFailureSource,
  failureSourceOf,
  attachResponseSource,
  responseSourceOf,
} = require('./failureSource')

const hostile = () =>
  new Proxy(
    {},
    {
      get() {
        throw new Error('a property read that throws')
      },
    }
  )

/** Expects exactly one own note that no enumeration, spread or JSON round trip can see. */
const expectNoteHidden = (error) => {
  const symbols = Object.getOwnPropertySymbols(error)
  expect(symbols).toHaveLength(1)
  expect(Object.getOwnPropertyDescriptor(error, symbols[0]).enumerable).toBe(false)
  expect(Object.keys(error)).toEqual([])
  expect(Object.getOwnPropertySymbols({ ...error })).toHaveLength(0)
  expect(JSON.parse(JSON.stringify(error))).toEqual({})
}

describe('failure and response source notes', () => {
  test('a failure source is read back, stays out of the error shape and keeps its first note', () => {
    const error = new Error('failed')
    const first = { broker: { nodeId: 1 }, generation: 3 }

    attachFailureSource(error, first)
    attachFailureSource(error, { broker: { nodeId: 2 }, generation: 4 })

    expect(failureSourceOf(error)).toBe(first)
    expect(Object.keys(error)).toEqual([])
    expectNoteHidden(error)
  })

  test('a response source is read back, stays out of the error shape and keeps its first note', () => {
    const error = new Error('undecodable')

    attachResponseSource(error, 18)
    attachResponseSource(error, 0)

    expect(responseSourceOf(error)).toBe(18)
    expectNoteHidden(error)
  })

  test('the two notes are independent of each other', () => {
    const error = new Error('failed')

    attachResponseSource(error, 1)

    expect(responseSourceOf(error)).toBe(1)
    expect(failureSourceOf(error)).toBeUndefined()
  })

  test.each([[null], [undefined], ['text'], [42], [true]])(
    'a thrown %s carries no note and reads as none',
    (thrown) => {
      expect(() => attachFailureSource(thrown, { broker: {}, generation: 1 })).not.toThrow()
      expect(() => attachResponseSource(thrown, 1)).not.toThrow()

      expect(failureSourceOf(thrown)).toBeUndefined()
      expect(responseSourceOf(thrown)).toBeUndefined()
    }
  )

  test('a frozen error cannot be noted, and noting it does not throw', () => {
    const error = Object.freeze(new Error('frozen'))

    expect(() => attachFailureSource(error, { broker: {}, generation: 1 })).not.toThrow()
    expect(() => attachResponseSource(error, 1)).not.toThrow()

    expect(failureSourceOf(error)).toBeUndefined()
    expect(responseSourceOf(error)).toBeUndefined()
  })

  test('an error whose property reads throw reads as having no note', () => {
    expect(failureSourceOf(hostile())).toBeUndefined()
    expect(responseSourceOf(hostile())).toBeUndefined()
  })
})
