const Encoder = require('./encoder')

describe('Protocol > Encoder > less common writers', () => {
  test('writes a null varint string as the zigzag form of -1', () => {
    expect(new Encoder().writeVarIntString(null).buffer).toEqual(Buffer.from([0x01]))
  })

  test('refuses a writeBuffer argument that is not a Buffer', () => {
    expect(() => new Encoder().writeBuffer('bytes')).toThrow(
      'value should be an instance of Buffer'
    )
  })

  test('writes a varint-counted array of encoders when the type is object', () => {
    const first = new Encoder().writeInt8(1)
    const second = new Encoder().writeInt8(2)

    expect(new Encoder().writeVarIntArray([first, second], 'object').buffer).toEqual(
      Buffer.from([0x04, 0x01, 0x02])
    )
  })

  test('without a type, the varint array keeps only the encoders and counts them', () => {
    const encoder = new Encoder().writeInt8(7)

    expect(new Encoder().writeVarIntArray([encoder, 5]).buffer).toEqual(Buffer.from([0x02, 0x07]))
  })
})
