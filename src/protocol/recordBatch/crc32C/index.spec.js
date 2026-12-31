const os = require('os')
const crc32C = require('./index')
const { createCrc32C } = require('./crc32C')

describe('Protocol > RecordBatch > crc32C', () => {
  test('perform CRC32C computations', () => {
    const longString =
      'Lorem ipsum dolor sit amet, consectetur adipiscing elit. Morbi mollis cursus metus vel tristique. Proin congue massa massa, a malesuada dolor ullamcorper a. Nulla eget leo vel orci venenatis placerat. Donec semper condimentum justo, vel sollicitudin dolor consequat id. Nunc sed aliquet felis, eget congue nisi. Mauris eu justo suscipit, elementum turpis ut, molestie tellus. Mauris ornare rutrum fringilla. Nulla dignissim luctus pretium. Nullam nec eros hendrerit sapien pellentesque sollicitudin. Integer eget ligula dui. Mauris nec cursus nibh. Nunc interdum elementum leo, eu sagittis eros sodales nec. Duis dictum nulla sed tincidunt malesuada. Quisque in vulputate sapien. Sed sit amet tellus a est porta rhoncus sed eu metus. Mauris non pulvinar nisl, volutpat luctus enim. Suspendisse est nisi, sagittis at risus quis, ultricies rhoncus sem. Donec ullamcorper purus eget sapien facilisis, eu eleifend felis viverra. Suspendisse elit neque, semper aliquet neque sed, egestas tempus leo. Duis condimentum turpis duis.'
    const buffer = Buffer.from(longString)
    expect(crc32C(buffer)).toEqual(1796588439)
  })

  test('match the java CRC32C code', () => {
    const buffer = Buffer.from(require('./fixtures/crcPayload.json'))
    expect(crc32C(buffer)).toEqual(818496390)
  })

  test('samples', () => {
    const samples = require('./fixtures/samples')
    for (const sample of samples) {
      const buffer = Buffer.from(sample.input)
      expect(crc32C(buffer)).toEqual(sample.output)
    }
  })

  test('empty', () => {
    expect(crc32C(Buffer.alloc(0))).toEqual(0)
  })

  test('unicode null', () => {
    expect(crc32C(Buffer.from('\u0000'))).toEqual(1383945041)
  })

  /** Deterministic bytes, so every length crosses the eight-byte fold differently. */
  const bytes = (length) => Buffer.from(Array.from({ length }, (_, i) => (i * 31 + 7) & 0xff))

  test('the standard check value of "123456789" is 0xE3069283', () => {
    expect(crc32C(Buffer.from('123456789'))).toEqual(0xe3069283)
  })

  // RFC 3720 appendix B.4.
  test.each([
    ['32 bytes of zeroes', Buffer.alloc(32), 0x8a9136aa],
    ['32 bytes of ones', Buffer.alloc(32, 0xff), 0x62a8ab43],
    ['32 incrementing bytes', Buffer.from(Array.from({ length: 32 }, (_, i) => i)), 0x46dd794e],
    [
      '32 decrementing bytes',
      Buffer.from(Array.from({ length: 32 }, (_, i) => 31 - i)),
      0x113fdb5c,
    ],
    [
      'an iSCSI read command',
      Buffer.from(
        '01c0000000000000000000000000000014000000000004000000001400000018' +
          '28000000000000000200000000000000',
        'hex'
      ),
      0xd9963a56,
    ],
  ])('the RFC 3720 vector of %s', (_, buffer, expected) => {
    expect([crc32C(buffer), createCrc32C(true)(buffer), createCrc32C(false)(buffer)]).toEqual([
      expected,
      expected,
      expected,
    ])
  })

  test('the unsigned checksum reads back from the wire as the signed int32 the decoder compares', () => {
    for (const [input, signed] of [
      ['123456789', -486108541],
      ['', 0],
      [Buffer.alloc(32, 0xff), 1655221059],
    ]) {
      const checksum = crc32C(Buffer.from(input))
      const wire = Buffer.alloc(4)
      wire.writeUInt32BE(checksum)
      expect([checksum | 0, wire.readInt32BE()]).toEqual([signed, signed])
    }
  })

  // Computed with a bit-at-a-time reference over the reflected Castagnoli polynomial 0x82F63B78.
  const BY_LENGTH = [
    0x00000000, 0x86b737ba, 0x8d10d7a1, 0x765a7c83, 0x65f1c5dc, 0x5d2e4463, 0x63c6d8d2, 0x5110a112,
    0x40795c72, 0x6fe35da6, 0x6ade9a0a, 0xb63ea091, 0x2e6e07e6, 0x7fd38d92, 0xd8dbd813, 0x9b0c1517,
    0xcf7845a4, 0x10c70233,
  ]

  test.each(BY_LENGTH.map((expected, length) => [length, expected]))(
    'a buffer of %i bytes matches the bitwise reference',
    (length, expected) => {
      expect(crc32C(bytes(length))).toEqual(expected)
    }
  )

  test('a 100003-byte buffer matches the bitwise reference', () => {
    expect(crc32C(bytes(100003))).toEqual(0xd351be60)
  })

  describe('word and byte paths', () => {
    // Plain byte-at-a-time table lookup, independent of the slicing code under test.
    const TABLE = Array.from({ length: 256 }, (_, byte) => {
      let crc = byte
      for (let bit = 0; bit < 8; bit++) crc = crc & 1 ? (crc >>> 1) ^ 0x82f63b78 : crc >>> 1
      return crc >>> 0
    })
    const reference = (buffer) => {
      let crc = 0xffffffff
      for (const byte of buffer) crc = TABLE[(crc ^ byte) & 0xff] ^ (crc >>> 8)
      return (crc ^ 0xffffffff) >>> 0
    }

    /** Deterministic pseudo-random bytes (a 32-bit LCG), so failures reproduce. */
    const randomBytes = (length) => {
      const buffer = Buffer.alloc(length)
      let state = 0x1234567
      for (let i = 0; i < length; i++) {
        state = (Math.imul(state, 1664525) + 1013904223) >>> 0
        buffer[i] = state >>> 24
      }
      return buffer
    }

    const pool = randomBytes(8192)
    const nativeOrder = createCrc32C(os.endianness() === 'LE')
    const byteOrderIndependent = createCrc32C(false)

    test('every length from 0 to 200 at every alignment from 0 to 7 matches a byte-at-a-time reference', () => {
      for (let length = 0; length <= 200; length++) {
        for (let alignment = 0; alignment < 8; alignment++) {
          const buffer = pool.subarray(alignment, alignment + length)
          const expected = reference(buffer)
          expect([crc32C(buffer), nativeOrder(buffer), byteOrderIndependent(buffer)]).toEqual([
            expected,
            expected,
            expected,
          ])
        }
      }
    })

    test('a large random buffer at an odd offset matches a byte-at-a-time reference', () => {
      const buffer = randomBytes(300007).subarray(3)
      const expected = reference(buffer)
      expect([crc32C(buffer), nativeOrder(buffer), byteOrderIndependent(buffer)]).toEqual([
        expected,
        expected,
        expected,
      ])
    })

    test('a slice of a slice and a plain Uint8Array view give the same checksum as a copy', () => {
      const slice = pool.subarray(5).subarray(2, 2 + 1001)
      const view = new Uint8Array(slice.buffer, slice.byteOffset, slice.length)
      const expected = reference(Buffer.from(slice))
      expect([crc32C(slice), crc32C(view), byteOrderIndependent(view)]).toEqual([
        expected,
        expected,
        expected,
      ])
    })

    test('bytes outside an unaligned view never change its checksum', () => {
      for (const length of [0, 1, 63, 64, 65, 255, 256, 257, 271, 272, 273, 1024, 7000]) {
        for (let offset = 0; offset < 4; offset++) {
          const store = Buffer.from(pool.subarray(0, offset + length + 3))
          const view = store.subarray(offset, offset + length)
          const expected = reference(view)
          store.fill(0xa5, 0, offset)
          store.fill(0x5a, offset + length)
          expect([crc32C(view), nativeOrder(view), byteOrderIndependent(view)]).toEqual([
            expected,
            expected,
            expected,
          ])
        }
      }
    })

    test('a buffer ending at the end of its store, at a length that is not a multiple of 4, matches a byte-at-a-time reference', () => {
      for (let length = 64; length < 80; length++) {
        const store = new ArrayBuffer(length)
        const bytes = new Uint8Array(store)
        bytes.set(pool.subarray(0, length))
        for (let offset = 0; offset < 8; offset++) {
          const buffer = Buffer.from(store, offset, length - offset)
          expect(nativeOrder(buffer)).toEqual(reference(buffer))
        }
      }
    })

    test('a view over shared memory matches a byte-at-a-time reference', () => {
      const buffer = Buffer.from(new SharedArrayBuffer(1024), 1, 1001)
      buffer.set(pool.subarray(0, 1001))
      expect([crc32C(buffer), nativeOrder(buffer)]).toEqual([reference(buffer), reference(buffer)])
    })
  })

  describe('the built-in of node:zlib', () => {
    afterEach(() => {
      jest.dontMock('zlib')
      jest.resetModules()
    })

    /** Loads the module on a Node whose `zlib.crc32c` is the one given, or that has none. */
    const loadWith = (builtIn) => {
      let loaded
      jest.doMock('zlib', () => ({ ...jest.requireActual('zlib'), crc32c: builtIn }))
      jest.isolateModules(() => {
        loaded = require('./index')
      })
      return loaded
    }

    test('is given the buffer alone and its answer is returned unsigned', () => {
      const builtIn = jest.fn(() => 0xe3069283)
      const buffer = Buffer.from('abc')
      expect(loadWith(builtIn)(buffer)).toBe(0xe3069283)
      expect(builtIn.mock.calls).toEqual([[buffer]])
      expect(builtIn.mock.calls[0][0]).toBe(buffer)
    })

    test('is not given a view over shared memory', () => {
      const builtIn = jest.fn()
      const buffer = Buffer.from(new SharedArrayBuffer(9))
      buffer.write('123456789')
      expect(loadWith(builtIn)(buffer)).toBe(0xe3069283)
      expect(builtIn).not.toHaveBeenCalled()
    })

    test('is replaced by the JavaScript implementation on a Node without it', () => {
      const fallback = loadWith(undefined)
      expect(fallback(Buffer.from('123456789'))).toBe(0xe3069283)
      expect(fallback(Buffer.alloc(0))).toBe(0)
      expect(fallback(bytes(100003))).toBe(0xd351be60)
    })
  })
})
