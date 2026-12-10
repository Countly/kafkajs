const { decode, parse } = require('./response')
const { unsupportedVersionResponseWithTimeout } = require('testHelpers')

describe('Protocol > Requests > InitProducerId > v0', () => {
  test('response', async () => {
    const data = await decode(Buffer.from(require('../fixtures/v0_response.json')))
    expect(data).toEqual({
      throttleTime: 0,
      errorCode: 0,
      producerId: '1006',
      producerEpoch: 0,
    })

    await expect(parse(data)).resolves.toBeTruthy()
  })

  test('throws KafkaJSProtocolError if the api is not supported', async () => {
    await expect(decode(unsupportedVersionResponseWithTimeout())).rejects.toThrow(
      /The version of API is not supported/
    )
  })

  test('parse rejects a failed answer with the error its code names', async () => {
    await expect(parse({ errorCode: 5 })).rejects.toMatchObject({
      name: 'KafkaJSProtocolError',
      type: 'LEADER_NOT_AVAILABLE',
      code: 5,
    })
  })
})
