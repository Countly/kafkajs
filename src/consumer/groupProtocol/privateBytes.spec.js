const privateBytes = require('./privateBytes')

describe('Consumer > groupProtocol > privateBytes', () => {
  test('copies an empty string to a fresh zero-length buffer', () => {
    const copy = privateBytes('')
    expect(Buffer.isBuffer(copy)).toBe(true)
    expect(copy.length).toBe(0)
    expect(copy.buffer.byteLength).toBe(0)
    expect(privateBytes('').buffer).not.toBe(copy.buffer)
  })

  test('the strict form copies an empty string to a fresh zero-length buffer', () => {
    const copy = privateBytes.strict('')
    expect(Buffer.isBuffer(copy)).toBe(true)
    expect(copy.length).toBe(0)
    expect(copy.buffer.byteLength).toBe(0)
    expect(privateBytes.strict('').buffer).not.toBe(copy.buffer)
  })

  test('copies a multi-byte string by its UTF-8 bytes', () => {
    expect(privateBytes('é')).toEqual(Buffer.from([0xc3, 0xa9]))
  })
})
