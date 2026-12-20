jest.mock('../message/decoder', () => jest.fn(jest.requireActual('../message/decoder')))
jest.mock('../crc32', () => jest.fn(jest.requireActual('../crc32')))
// The setup file already loaded the real decoder chain; load it again so the mocks above apply
jest.resetModules()

const zlib = require('zlib')
const Encoder = require('../encoder')
const Decoder = require('../decoder')
const MessageSet = require('./index')
const MessageSetDecoder = require('./decoder')
const MessageDecoder = require('../message/decoder')
const MessageProtocol = require('../message')
const MessageV1 = require('../message/v1')
const crc32 = require('../crc32')
const gzip = require('../message/compression/gzip')
const { Types: Compression } = require('../message/compression')
const { recordsField } = require('../message/compression/fixtures/compressedBatch')
const {
  entryOf,
  plain,
  flipped,
  withMagic,
  innerEntries,
  wrapperEntry,
} = require('./fixtures/legacyBytes')
const { KafkaJSCorruptRecordError } = require('../../errors')

// eslint-disable-next-line n/no-unsupported-features/node-builtins -- feature detection, not a call
const hasZstd = typeof zlib.zstdCompressSync === 'function'
let hasLz4 = true
try {
  require('lz4-napi')
} catch (e) {
  hasLz4 = false
}

/**
 * Builds a size-prefixed message set holding one magic 1 gzip wrapper whose inner messages carry
 * the relative offsets 0..count-1.
 * @param {string} wrapperOffset the wrapper's absolute offset, written as an exact int64
 * @param {number} count inner messages
 * @returns {Promise<Decoder>}
 */
const magic1GzipWrapper = async (wrapperOffset, count) => {
  const entries = Array.from({ length: count }, (_, i) => ({
    timestamp: 1,
    key: `key-${i}`,
    value: `value-${i}`,
  }))
  const inner = MessageSet({ messageVersion: 1, compression: Compression.GZIP, entries })
  const wrapper = MessageV1({
    compression: Compression.GZIP,
    timestamp: 1,
    key: null,
    value: await gzip.compress(inner),
  })
  const set = new Encoder()
    .writeInt64(wrapperOffset)
    .writeInt32(wrapper.size())
    .writeEncoder(wrapper)
  return new Decoder(new Encoder().writeInt32(set.size()).writeEncoder(set).buffer)
}

/**
 * @param {...Buffer} entries
 * @returns {Decoder} over a size-prefixed message set holding `entries`
 */
const setOf = (...entries) => new Decoder(recordsField(...entries))

/** @returns {number} the uncompressed messages the message decoder has returned */
const decodedLeaves = () =>
  MessageDecoder.mock.results.filter(
    ({ type, value }) => type === 'return' && (value.attributes & 0x07) === 0
  ).length

const messages = [
  {
    offset: '0',
    size: 31,
    crc: 120234579,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-0'),
    value: Buffer.from('some-value-0'),
  },
  {
    offset: '1',
    size: 31,
    crc: -141862522,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-1'),
    value: Buffer.from('some-value-1'),
  },
  {
    offset: '2',
    size: 31,
    crc: 1025004472,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-2'),
    value: Buffer.from('some-value-2'),
  },
]

const Fixtures = {
  v0: {
    uncompressed: {
      data: require('./fixtures/messages_v0_uncompressed.json'),
      output: messages,
    },
    gzip: {
      data: require('./fixtures/messages_v0_GZIP.json'),
      output: messages,
    },
  },
}

describe('Protocol > MessageSet > decoder', () => {
  Object.keys(Fixtures).forEach((version) => {
    describe(`message ${version}`, () => {
      Object.keys(Fixtures[version]).forEach((option) => {
        test(`decode ${option} messages`, async () => {
          const { data, output } = Fixtures[version][option]
          const decoder = new Decoder(Buffer.from(data))
          await expect(MessageSetDecoder(decoder)).resolves.toEqual({ messages: output })
        })
      })
    })
  })

  describe('a compressed message under a decompression bound', () => {
    const gzipped = () => new Decoder(Buffer.from(Fixtures.v0.gzip.data))
    // the three inner messages: an offset (8), a size (4) and a message of 31 bytes each
    const decompressed = messages.length * (8 + 4 + 31)

    test('is decoded when its output is exactly the bound', async () => {
      // Values of 600 bytes keep the bound above 3 x 512, so the record ceiling admits all three
      const values = [0, 1, 2].map((i) => `${i}`.repeat(600))
      const inner = Buffer.concat(
        values.map((value, i) =>
          entryOf(i, MessageProtocol({ version: 0 })({ timestamp: 1, key: `k${i}`, value }))
        )
      )
      const set = setOf(await wrapperEntry({ magic: 0, inner }))

      const result = await MessageSetDecoder(set, null, { maxDecompressedBatchBytes: inner.length })

      expect(result).not.toHaveProperty('corruption')
      expect(result.messages.map(({ value }) => value.toString())).toEqual(values)
    })

    test('is refused as a corrupt record when its output is one byte over the bound', async () => {
      const result = await MessageSetDecoder(gzipped(), null, {
        maxDecompressedBatchBytes: decompressed - 1,
      })

      expect(result.messages).toEqual([])
      expect(result.corruption).toMatchObject({ reason: 'decompressed-size' })
      expect(result.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
      expect(result.corruption.error).toMatchObject({
        reason: 'decompressed-size',
        codec: 'gzip',
        limit: decompressed - 1,
      })
    })
  })

  test('rebases magic 1 compressed offsets above 2^53 exactly', async () => {
    const one = (await MessageSetDecoder(await magic1GzipWrapper('9007199254740993', 1))).messages
    expect(one.map((m) => m.offset)).toEqual(['9007199254740993'])

    const three = (await MessageSetDecoder(await magic1GzipWrapper('9007199254740993', 3))).messages
    expect(three.map((m) => m.offset)).toEqual([
      '9007199254740991',
      '9007199254740992',
      '9007199254740993',
    ])
  })

  test('rebases magic 1 compressed offsets below 2^53 as before', async () => {
    const decoded = (await MessageSetDecoder(await magic1GzipWrapper('12', 3))).messages
    const fields = decoded.map(({ offset, magicByte, key, value }) => ({
      offset,
      magicByte,
      key,
      value,
    }))
    expect(fields).toEqual([
      { offset: '10', magicByte: 1, key: Buffer.from('key-0'), value: Buffer.from('value-0') },
      { offset: '11', magicByte: 1, key: Buffer.from('key-1'), value: Buffer.from('value-1') },
      { offset: '12', magicByte: 1, key: Buffer.from('key-2'), value: Buffer.from('value-2') },
    ])
  })

  describe('legacy checksum and size', () => {
    // 65,536 / 512: a record ceiling of 128 inner messages per wrapper
    const options = { maxDecompressedBatchBytes: 65536 }
    const CODECS = ['snappy', ...(hasLz4 ? ['lz4'] : []), ...(hasZstd ? ['zstd'] : [])]
    const VARIANTS = [[1, 'gzip'], ...CODECS.flatMap((codec) => [0, 1].map((m) => [m, codec]))]

    /** A size-prefixed set holding one wrapper of `leaves` CRC-valid messages. */
    const legacyWrapper = async ({ magic, codec, leaves, offset }) =>
      setOf(await wrapperEntry({ magic, codec, offset, inner: innerEntries(magic, leaves) }))

    const offsetsOf = (result) => result.messages.map(({ offset }) => offset)

    beforeEach(() => {
      MessageDecoder.mockClear()
      crc32.mockClear()
    })

    test.each([0, 1])(
      'refuses a magic %i message whose checksum does not match, keeping the messages before it',
      async (magic) => {
        const set = setOf(
          entryOf(10, plain(magic, 0)),
          entryOf(11, flipped(plain(magic, 1))),
          entryOf(12, plain(magic, 2))
        )

        const result = await MessageSetDecoder(set)

        expect(offsetsOf(result)).toEqual(['10'])
        expect(result.corruption).toMatchObject({ reason: 'checksum', offset: '11' })
        expect(result.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
        expect(result.corruption.error).toMatchObject({ reason: 'checksum', offset: '11' })
        expect(result.corruption.error).not.toHaveProperty('nextOffset')
      }
    )

    test.each([0, 1])(
      'refuses a magic %i wrapper whose checksum does not match before it decompresses it',
      async (magic) => {
        const set = setOf(
          entryOf(9, plain(magic, 0)),
          await wrapperEntry({ magic, inner: innerEntries(magic, 3), damaged: true })
        )

        const result = await MessageSetDecoder(set)

        // the flipped byte also breaks the gzip trailer: only a CRC judged first says checksum
        expect(offsetsOf(result)).toEqual(['9'])
        expect(result.corruption).toMatchObject({ reason: 'checksum', offset: '1000' })
        expect(result.corruption.error).not.toHaveProperty('nextOffset')
      }
    )

    test.each([0, 1])(
      'withholds a whole magic %i wrapper when one inner message does not match its checksum',
      async (magic) => {
        const set = setOf(
          entryOf(9, plain(magic, 0)),
          await wrapperEntry({ magic, inner: innerEntries(magic, 3, 1) })
        )

        const result = await MessageSetDecoder(set)

        expect(offsetsOf(result)).toEqual(['9'])
        expect(result.corruption).toMatchObject({ reason: 'checksum', offset: '1000' })
        expect(result.corruption.error).toMatchObject({ reason: 'checksum', offset: '1000' })
      }
    )

    test.each([0, 1])(
      'checks the checksum of each message and wrapper once for a magic %i set',
      async (magic) => {
        const set = setOf(
          entryOf(9, plain(magic, 0)),
          await wrapperEntry({ magic, inner: innerEntries(magic, 3) })
        )
        crc32.mockClear()

        const result = await MessageSetDecoder(set)

        expect(result).not.toHaveProperty('corruption')
        expect(result.messages).toHaveLength(4)
        // the plain message, the wrapper and its three inner messages
        expect(crc32).toHaveBeenCalledTimes(5)
      }
    )

    test.each([0, 1])(
      'decodes magic %i messages with wrong checksums without computing one when checkCrcs is false',
      async (magic) => {
        const set = setOf(
          entryOf(9, flipped(plain(magic, 0))),
          await wrapperEntry({ magic, inner: innerEntries(magic, 3, 1) })
        )
        crc32.mockClear()

        const result = await MessageSetDecoder(set, null, { checkCrcs: false })

        expect(result).not.toHaveProperty('corruption')
        expect(result.messages).toHaveLength(4)
        expect(crc32).not.toHaveBeenCalled()
      }
    )

    test('still refuses a compressed message over the bound when checkCrcs is false', async () => {
      const decompressed = messages.length * (8 + 4 + 31)

      const result = await MessageSetDecoder(
        new Decoder(Buffer.from(Fixtures.v0.gzip.data)),
        null,
        { checkCrcs: false, maxDecompressedBatchBytes: decompressed - 1 }
      )

      expect(result.messages).toEqual([])
      expect(result.corruption).toMatchObject({ reason: 'decompressed-size' })
    })

    test('still refuses a compressed message over the record ceiling when checkCrcs is false', async () => {
      const set = await legacyWrapper({ magic: 0, codec: 'gzip', leaves: 129, offset: '1000' })

      const result = await MessageSetDecoder(set, null, { ...options, checkCrcs: false })

      expect(result.messages).toEqual([])
      expect(result.corruption).toMatchObject({ reason: 'count', offset: '1000' })
    })

    test('turns a compressed stream that does not decompress into a marker at its wrapper', async () => {
      const set = setOf(
        entryOf(9, plain(1, 0)),
        await wrapperEntry({ magic: 1, value: Buffer.from('this is not a gzip stream') })
      )

      const result = await MessageSetDecoder(set)

      expect(offsetsOf(result)).toEqual(['9'])
      expect(result.corruption).toMatchObject({ reason: 'decompression', offset: '1000' })
      expect(result.corruption.error).toMatchObject({ codec: 'gzip' })
    })

    test.each([0, 1])('refuses a magic %i wrapper that holds no inner message', async (magic) => {
      const set = setOf(await wrapperEntry({ magic, inner: Buffer.alloc(0) }))

      const result = await MessageSetDecoder(set)

      expect(result.messages).toEqual([])
      expect(result.corruption).toMatchObject({ reason: 'length', offset: '1000' })
    })

    test.each([13, 0, -1])(
      'refuses a message size of %i, below the smallest legacy message',
      async (size) => {
        const entry = new Encoder().writeInt64(7).writeInt32(size).writeBuffer(Buffer.alloc(20))

        const result = await MessageSetDecoder(setOf(entry.buffer))

        expect(result.messages).toEqual([])
        expect(result.corruption).toMatchObject({ reason: 'length', offset: '7' })
      }
    )

    test('rethrows an unexpected decode error unchanged instead of reporting corruption', async () => {
      const unexpected = new RangeError('not a Kafka error')
      MessageDecoder.mockImplementationOnce(() => {
        throw unexpected
      })

      await expect(MessageSetDecoder(setOf(entryOf(10, plain(1, 0))))).rejects.toBe(unexpected)
    })

    test('keeps ignoring a partial tail, whatever its bytes would checksum to', async () => {
      const cut = entryOf(11, plain(1, 1)).subarray(0, 30)

      const result = await MessageSetDecoder(setOf(entryOf(10, plain(1, 0)), cut))

      expect(offsetsOf(result)).toEqual(['10'])
      expect(result).not.toHaveProperty('corruption')
    })

    test('ends the set without a marker at a record batch, whatever its first bytes hold', async () => {
      // a baseOffset, a length of 49, then a partition leader epoch where a CRC would be, then magic 2
      const batch = Buffer.alloc(61)
      batch.writeBigInt64BE(20n, 0)
      batch.writeInt32BE(49, 8)
      batch.writeInt32BE(0x12345678, 12)
      batch.writeInt8(2, 16)

      const result = await MessageSetDecoder(setOf(entryOf(10, plain(1, 0)), batch))

      expect(offsetsOf(result)).toEqual(['10'])
      expect(result).not.toHaveProperty('corruption')
    })

    test.each([3, 127, -1])(
      'refuses a complete message of magic %i as corrupt, keeping the messages before it',
      async (magic) => {
        const set = setOf(
          entryOf(10, plain(1, 0)),
          entryOf(11, withMagic(plain(1, 1), magic)),
          entryOf(12, plain(1, 2))
        )

        const result = await MessageSetDecoder(set)

        expect(offsetsOf(result)).toEqual(['10'])
        expect(result.corruption).toMatchObject({ reason: 'magic', offset: '11' })
        expect(result.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
        expect(result.corruption.error).not.toHaveProperty('nextOffset')
      }
    )

    test('refuses a message of an unsupported magic when checkCrcs is false', async () => {
      const set = setOf(entryOf(10, plain(0, 0)), entryOf(11, withMagic(plain(0, 1), 3)))

      const result = await MessageSetDecoder(set, null, { checkCrcs: false })

      expect(offsetsOf(result)).toEqual(['10'])
      expect(result.corruption).toMatchObject({ reason: 'magic', offset: '11' })
    })

    test('ends the set without a marker at a complete message of magic 2', async () => {
      const set = setOf(entryOf(10, plain(1, 0)), entryOf(11, withMagic(plain(1, 1), 2)))

      const result = await MessageSetDecoder(set)

      expect(offsetsOf(result)).toEqual(['10'])
      expect(result).not.toHaveProperty('corruption')
    })

    test('keeps ignoring a partial tail whose magic would be unsupported', async () => {
      const cut = entryOf(11, withMagic(plain(1, 1), 3)).subarray(0, 30)

      const result = await MessageSetDecoder(setOf(entryOf(10, plain(1, 0)), cut))

      expect(offsetsOf(result)).toEqual(['10'])
      expect(result).not.toHaveProperty('corruption')
    })

    describe('a compressed message that is complete', () => {
      const withInner = async (magic, inner, options) =>
        MessageSetDecoder(
          setOf(entryOf(9, plain(magic, 0)), await wrapperEntry({ magic, inner })),
          null,
          options
        )

      test.each([
        [2, 1],
        [3, 1],
        [-1, 1],
        [2, 0],
      ])(
        'is withheld whole when an inner message has magic %i under a magic %i wrapper',
        async (innerMagic, magic) => {
          const inner = Buffer.concat([
            entryOf(0, plain(magic, 0)),
            entryOf(1, withMagic(plain(magic, 1), innerMagic)),
            entryOf(2, plain(magic, 2)),
          ])

          const result = await withInner(magic, inner)

          expect(offsetsOf(result)).toEqual(['9'])
          expect(result.corruption).toMatchObject({ reason: 'magic', offset: '1000' })
          expect(result.corruption.error).toMatchObject({ reason: 'magic', offset: '1000' })
        }
      )

      test.each([0, 1])(
        'is withheld whole when its last inner message of magic %i is cut short',
        async (magic) => {
          const inner = innerEntries(magic, 3).subarray(0, -5)

          const result = await withInner(magic, inner)

          expect(offsetsOf(result)).toEqual(['9'])
          expect(result.corruption).toMatchObject({ reason: 'length', offset: '1000' })
          expect(result.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
        }
      )

      test.each([0, 1])(
        'is withheld whole when a magic %i inner entry is cut inside its header',
        async (magic) => {
          const inner = Buffer.concat([
            innerEntries(magic, 2),
            entryOf(2, plain(magic, 2)).subarray(0, 5),
          ])

          const result = await withInner(magic, inner)

          expect(offsetsOf(result)).toEqual(['9'])
          expect(result.corruption).toMatchObject({ reason: 'length', offset: '1000' })
        }
      )

      test.each([0, 1])(
        'is withheld whole when it holds a compressed magic %i message',
        async (magic) => {
          const inner = Buffer.concat([
            entryOf(0, plain(magic, 0)),
            await wrapperEntry({ magic, inner: innerEntries(magic, 1), offset: 1 }),
          ])

          const result = await withInner(magic, inner)

          expect(offsetsOf(result)).toEqual(['9'])
          expect(result.corruption).toMatchObject({ reason: 'decompression', offset: '1000' })
        }
      )

      test('is withheld whole for a bad inner message when checkCrcs is false', async () => {
        const cut = await withInner(1, innerEntries(1, 3).subarray(0, -5), { checkCrcs: false })
        const magic = await withInner(
          1,
          Buffer.concat([entryOf(0, plain(1, 0)), entryOf(1, withMagic(plain(1, 1), 2))]),
          { checkCrcs: false }
        )

        expect(cut.corruption).toMatchObject({ reason: 'length', offset: '1000' })
        expect(magic.corruption).toMatchObject({ reason: 'magic', offset: '1000' })
        expect(offsetsOf(cut)).toEqual(['9'])
        expect(offsetsOf(magic)).toEqual(['9'])
      })
    })

    test('refuses a legacy wrapper over the record ceiling before decoding any inner entry', async () => {
      const set = await legacyWrapper({ magic: 0, codec: 'gzip', leaves: 129, offset: '1000' })

      const result = await MessageSetDecoder(set, null, options)

      expect(result.messages).toEqual([])
      expect(result.corruption).toMatchObject({ reason: 'count', offset: '1000' })
      expect(result.corruption.error).toMatchObject({ reason: 'count', limit: 128, offset: '1000' })
      expect(decodedLeaves()).toBe(0)
    })

    test.each(VARIANTS)(
      'refuses a magic %i %s wrapper over the record ceiling before decoding any inner entry',
      async (magic, codec) => {
        const set = await legacyWrapper({ magic, codec, leaves: 129, offset: '1000' })

        const result = await MessageSetDecoder(set, null, options)

        expect(result.messages).toEqual([])
        expect(result.corruption).toMatchObject({ reason: 'count', offset: '1000' })
        expect(result.corruption.error).toMatchObject({ limit: 128 })
        expect(decodedLeaves()).toBe(0)
      }
    )

    test('accepts a legacy wrapper whose inner entries exactly fill the ceiling', async () => {
      const set = await legacyWrapper({ magic: 0, codec: 'gzip', leaves: 128, offset: '1000' })

      const { messages: decoded, corruption } = await MessageSetDecoder(set, null, options)

      expect(corruption).toBeUndefined()
      expect(decoded).toHaveLength(128)
      expect(decoded[127]).toMatchObject({
        offset: '127',
        magicByte: 0,
        key: Buffer.from('k127'),
        value: Buffer.from('v127'),
      })
    })

    test('does not count uncompressed legacy messages across the set', async () => {
      const entries = Array.from({ length: 129 }, () => ({ key: null, value: null }))
      const plainSet = MessageSet({ messageVersion: 0, compression: Compression.None, entries })
      const set = new Decoder(
        new Encoder().writeInt32(plainSet.size()).writeEncoder(plainSet).buffer
      )

      const decoded = await MessageSetDecoder(set, null, options)

      expect(decoded.messages).toHaveLength(129)
      expect(decodedLeaves()).toBe(129)
    })
  })

  test('skip partial messages', async () => {
    const messageSet = MessageSet({
      messageVersion: 0,
      entries: [{ key: 'v0-key', value: 'v0-value', offset: 10 }],
    })

    // read some bytes to simulate a partial message
    const messageSetBuffer = messageSet.buffer.slice(Decoder.int32Size(), messageSet.buffer.length)

    const temp = new Encoder()
    temp.buffer = messageSetBuffer

    const { buffer } = new Encoder().writeInt32(messageSet.size()).writeEncoder(temp)
    const decoder = new Decoder(buffer)

    await expect(MessageSetDecoder(decoder)).resolves.toEqual({ messages: [] })
  })
})
