const crc32 = require('./crc32')

describe('Protocol > crc32', () => {
  test('is the CRC-32 check value 0xcbf43926 for 123456789, as the signed integer the wire carries', () => {
    expect(crc32({ buffer: Buffer.from('123456789') })).toBe(-873187034)
  })

  test('is 0x414fa339 for the quick brown fox, a checksum with its top bit clear', () => {
    const buffer = Buffer.from('The quick brown fox jumps over the lazy dog')

    expect(crc32({ buffer })).toBe(0x414fa339)
  })

  test('is 0 for no bytes', () => {
    expect(crc32({ buffer: Buffer.alloc(0) })).toBe(0)
  })
})
