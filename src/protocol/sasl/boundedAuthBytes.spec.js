const scram = require('./scram/firstMessage/response')
const Encoder = require('../encoder')

const oversized = Buffer.alloc(65537, ',')

test.each([0, 1, 2])('SASL v%i rejects oversized mechanism bytes', async (version) => {
  const response = require(`../requests/saslAuthenticate/v${version}/response`)
  const frame = new Encoder().writeInt16(0)
  if (version === 2) frame.writeUVarIntString(null).writeUVarIntBytes(oversized)
  else frame.writeString(null).writeBytes(oversized)
  await expect(response.decode(frame.buffer)).rejects.toThrow('65536')
})

test('SCRAM rejects oversized input before decoding text', async () => {
  const stringify = jest.spyOn(oversized, 'toString')
  await expect(scram.parse(oversized)).rejects.toThrow('65536')
  expect(stringify).not.toHaveBeenCalled()
})
