const Encoder = require('./encoder')
const Decoder = require('./decoder')
const { KafkaJSPartialMessageError } = require('../errors')

const ZERO = Buffer.alloc(16)
// 4.3's MetadataResponse carries topic ids as raw 16-byte big-endian values.
const SAMPLE_HEX = '0102030405060708090a0b0c0d0e0f10'
const SAMPLE_STRING = '01020304-0506-0708-090a-0b0c0d0e0f10'

describe('Protocol > uuid', () => {
  test('writes 16 raw big-endian bytes from the canonical string', () => {
    const buffer = new Encoder().writeUuid(SAMPLE_STRING).buffer
    expect(buffer.length).toEqual(16)
    expect(buffer.toString('hex')).toEqual(SAMPLE_HEX)
  })

  test('writes a Buffer unchanged', () => {
    const raw = Buffer.from(SAMPLE_HEX, 'hex')
    expect(new Encoder().writeUuid(raw).buffer.toString('hex')).toEqual(SAMPLE_HEX)
  })

  test('writes null as the all-zero sentinel', () => {
    expect([...new Encoder().writeUuid(null).buffer]).toEqual([...ZERO])
  })

  test('reads the canonical lowercase string', () => {
    const decoder = new Decoder(Buffer.concat([Buffer.from(SAMPLE_HEX, 'hex'), Buffer.from([9])]))
    expect(decoder.readUuid()).toEqual(SAMPLE_STRING)
    expect(decoder.readInt8()).toEqual(9)
  })

  test('reads the all-zero sentinel as null', () => {
    expect(new Decoder(ZERO).readUuid()).toBeNull()
  })

  test('round-trips', () => {
    expect(new Decoder(new Encoder().writeUuid(SAMPLE_STRING).buffer).readUuid()).toEqual(
      SAMPLE_STRING
    )
    expect(new Decoder(new Encoder().writeUuid(null).buffer).readUuid()).toBeNull()
  })

  test('rejects a malformed uuid instead of writing truncated bytes', () => {
    expect(() => new Encoder().writeUuid('not-a-uuid')).toThrow(/uuid/)
    expect(() => new Encoder().writeUuid(Buffer.alloc(8))).toThrow(/uuid/)
  })

  describe('the parsed bytes of a uuid string', () => {
    // The encoder's bound on remembered uuid strings.
    const CACHE_LIMIT = 4096
    const uuidOf = (n) => `0000${n.toString(16).padStart(4, '0')}-aaaa-4bbb-8ccc-dddddddddddd`
    const hexParses = (write) => {
      const from = jest.spyOn(Buffer, 'from')
      try {
        write()
        return from.mock.calls.filter(([, encoding]) => encoding === 'hex').length
      } finally {
        from.mockRestore()
      }
    }

    test('are parsed once for a uuid written by many requests', () => {
      const id = uuidOf(0xfff0)
      expect(hexParses(() => [1, 2, 3].forEach(() => new Encoder().writeUuid(id)))).toBe(1)
      expect(new Encoder().writeUuid(id).buffer.toString('hex')).toBe(id.replace(/-/g, ''))
    })

    test('are not changed by a change to a buffer they were written into', () => {
      const first = new Encoder().writeUuid(SAMPLE_STRING).buffer
      first.fill(0xff)
      expect(new Encoder().writeUuid(SAMPLE_STRING).buffer.toString('hex')).toBe(SAMPLE_HEX)
      const zero = new Encoder().writeUuid(null).buffer
      zero.fill(0xff)
      expect([...new Encoder().writeUuid(null).buffer]).toEqual([...ZERO])
    })

    test('are forgotten once more distinct uuids than the bound were written', () => {
      expect(hexParses(() => new Encoder().writeUuid(uuidOf(0)))).toBeLessThanOrEqual(1)
      for (let n = 1; n <= CACHE_LIMIT; n++) new Encoder().writeUuid(uuidOf(n))
      expect(hexParses(() => new Encoder().writeUuid(uuidOf(0)))).toBe(1)
    })
  })

  test('throws when the frame is too short', () => {
    expect(() => new Decoder(Buffer.alloc(8)).readUuid()).toThrow(KafkaJSPartialMessageError)
  })
})
