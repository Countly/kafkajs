const { readExtensions, validateExtensions } = require('./extensions')
const { KafkaJSSASLAuthenticationError } = require('../../../errors')

/** An inert marker placed in every rejected value; never a real secret. */
const SECRET = 'extension-secret-marker-3b7a'

/** @returns {Error|undefined} what `validateExtensions` throws for the entries, if anything */
const refusal = (entries) => {
  try {
    validateExtensions(entries)
    return undefined
  } catch (error) {
    return error
  }
}

describe('Protocol > SASL OAUTHBEARER > extensions > readExtensions', () => {
  test('reads nothing from an absent extensions value', () => {
    expect(readExtensions(undefined)).toEqual([])
    expect(readExtensions(null)).toEqual([])
  })

  test('reads only own enumerable string keys', () => {
    const extensions = Object.create({ inherited: 'x' })
    extensions.trace = 'one'
    Object.defineProperty(extensions, 'hidden', { value: 'y', enumerable: false })
    extensions[Symbol('symbol')] = 'z'

    expect(readExtensions(extensions)).toEqual([['trace', 'one']])
  })

  test('keeps a value of any type for the validator to judge', () => {
    expect(readExtensions({ count: 5 })).toEqual([['count', 5]])
  })
})

describe('Protocol > SASL OAUTHBEARER > extensions > validateExtensions', () => {
  test('accepts the keys and values of the Java client grammar and returns a plain object', () => {
    const entries = [
      ['trace', 'one'],
      ['Region', 'eu west\t1\r\n'],
      ['b', ' '],
      ['edge', '!~'],
    ]

    expect(validateExtensions(entries)).toEqual({
      trace: 'one',
      Region: 'eu west\t1\r\n',
      b: ' ',
      edge: '!~',
    })
  })

  test('accepts no extensions', () => {
    expect(validateExtensions([])).toEqual({})
  })

  test('refuses the reserved key auth, naming the key', () => {
    const error = refusal([['auth', 'Bearer x']])

    expect(error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(error.retriable).toBe(false)
    expect(error.message).toBe('SASL OAUTHBEARER: extension "auth" is reserved')
  })

  test('refuses the reserved key even after valid ones', () => {
    expect(
      refusal([
        ['trace', 'one'],
        ['auth', 'x'],
      ]).message
    ).toBe('SASL OAUTHBEARER: extension "auth" is reserved')
  })

  test.each([
    ['an empty key', ''],
    ['a key with a hyphen', 'a-b'],
    ['a key with a space', 'a b'],
    ['a key with a digit', 'trace1'],
    ['a key with an underscore', 'trace_id'],
    ['a key with a non-ASCII letter', 'café'],
    ['a key with an equals sign', 'a=b'],
    ['a key with the token separator', 'a\u0001b'],
  ])('refuses %s, naming its position and never its text', (_, key) => {
    const error = refusal([[key, 'value']])

    expect(error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(error.retriable).toBe(false)
    expect(error.message).toBe('SASL OAUTHBEARER: extension key #1 is invalid')
  })

  test('refuses an own key named __proto__', () => {
    const entries = readExtensions(JSON.parse('{"__proto__": "x"}'))

    expect(refusal(entries).message).toBe('SASL OAUTHBEARER: extension key #1 is invalid')
  })

  test('names an invalid key by its position among the entries', () => {
    expect(
      refusal([
        ['one', 'ok'],
        ['two', 'ok'],
        ['bad-key', 'x'],
      ]).message
    ).toBe('SASL OAUTHBEARER: extension key #3 is invalid')
  })

  test('never echoes a key that looks like a token, nor a long or multi-line one', () => {
    for (const key of [`Bearer ${SECRET}`, `${SECRET}${'a'.repeat(100)}-tail`, `a"\n${SECRET}`]) {
      const error = refusal([[key, 'x']])

      expect(error.message).toBe('SASL OAUTHBEARER: extension key #1 is invalid')
      expect(error.stack).not.toContain(SECRET)
    }
  })

  test.each([
    ['an empty value', ''],
    ['a value with the token separator', `${SECRET}\u0001tail`],
    ['a value with a control character', `${SECRET}\u0002`],
    ['a value with DEL', `${SECRET}\u007f`],
    ['a value with a non-ASCII character', `${SECRET}é`],
    ['a number', 5],
    ['null', null],
    ['an object', { toString: () => SECRET }],
  ])('refuses %s, naming the key and never the value', (_, value) => {
    const error = refusal([['trace', value]])

    expect(error).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(error.retriable).toBe(false)
    expect(error.message).toBe('SASL OAUTHBEARER: the value of extension "trace" is invalid')
    expect(error.message).not.toContain(SECRET)
    expect(error.stack).not.toContain(SECRET)
  })

  test('judges the first entry that breaks a rule', () => {
    expect(
      refusal([
        ['one', 'ok'],
        ['two', ''],
        ['bad-key', 'x'],
      ]).message
    ).toBe('SASL OAUTHBEARER: the value of extension "two" is invalid')
  })
})
