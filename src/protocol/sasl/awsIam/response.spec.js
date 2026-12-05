const { decode, parse } = require('./response')

describe('Protocol > SASL > AWS-IAM > response', () => {
  test('accepts any answer body: the broker reports failure by closing the connection', async () => {
    await expect(decode(Buffer.from([1, 2, 3]))).resolves.toBe(true)
    await expect(parse({})).resolves.toBe(true)
  })
})
