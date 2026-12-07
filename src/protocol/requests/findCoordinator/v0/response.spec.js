const { unsupportedVersionResponse } = require('testHelpers')
const { decode, parse } = require('./response')

describe('Protocol > Requests > FindCoordinator > v0', () => {
  test('response', async () => {
    const data = await decode(Buffer.from(require('../fixtures/v0_response.json')))
    expect(data).toEqual({
      errorCode: 0,
      coordinator: { nodeId: 1, host: '192.168.1.155', port: 9095 },
    })

    await expect(parse(data)).resolves.toBeTruthy()
  })

  test('throws KafkaJSProtocolError if the api is not supported', async () => {
    await expect(decode(unsupportedVersionResponse())).rejects.toThrow(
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
