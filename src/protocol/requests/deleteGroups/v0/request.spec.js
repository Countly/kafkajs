const RequestV0Protocol = require('./request')
const { protocol } = require('../index')

describe('Protocol > Requests > DeleteGroups > v0', () => {
  test('encodes the group ids as an int32-counted array of strings', async () => {
    const { buffer } = await RequestV0Protocol(['ab', 'c']).encode()

    expect(buffer.toString('hex')).toEqual('0000000200026162' + '000163')
  })

  test('is reachable through the version map as v0 of DeleteGroups', async () => {
    const { request } = protocol({ version: 0 })(['c'])

    expect(request).toMatchObject({ apiKey: 42, apiVersion: 0, apiName: 'DeleteGroups' })
    expect((await request.encode()).buffer.toString('hex')).toEqual('00000001' + '000163')
  })
})
