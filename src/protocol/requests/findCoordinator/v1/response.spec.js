const { decode, parse } = require('./response')

describe('Protocol > Requests > FindCoordinator > v1', () => {
  test('response', async () => {
    const data = await decode(Buffer.from(require('../fixtures/v1_response.json')))
    expect(data).toEqual({
      throttleTime: 0,
      errorCode: 0,
      errorMessage: null,
      coordinator: { nodeId: 2, host: '192.168.50.211', port: 9098 },
    })

    await expect(parse(data)).resolves.toBeTruthy()
  })

  test('throws KafkaJSProtocolError if the api is not supported', async () => {
    await expect(
      decode(Buffer.from(require('../fixtures/v1_response_version_error.json')))
    ).rejects.toThrow(/The version of API is not supported/)
  })

  test('parse rejects a failed answer with the error its code names', async () => {
    await expect(parse({ errorCode: 5 })).rejects.toMatchObject({
      name: 'KafkaJSProtocolError',
      type: 'LEADER_NOT_AVAILABLE',
      code: 5,
    })
  })
})
