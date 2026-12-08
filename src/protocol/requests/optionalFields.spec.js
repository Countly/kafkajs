const hexOf = async (name, fields) =>
  (await require(`./${name}/request`)(fields).encode()).buffer.toString('hex')

describe('Protocol > Requests > an omitted optional field encodes as its default', () => {
  const joinGroup = (protocol) => ({
    groupId: 'g',
    sessionTimeout: 1,
    rebalanceTimeout: 2,
    memberId: 'm',
    protocolType: 'consumer',
    groupProtocols: [protocol],
  })
  const partitionOf = (extra) => ({ replicaId: -1, isolationLevel: 0, topics: [extra] })

  test.each([
    [
      'describeConfigs/v1',
      { resources: [{ type: 2, name: 't' }] },
      { resources: [{ type: 2, name: 't', configNames: [] }] },
    ],
    ['joinGroup/v1', joinGroup({ name: 'p' }), joinGroup({ name: 'p', metadata: Buffer.alloc(0) })],
    ['joinGroup/v5', joinGroup({ name: 'p' }), joinGroup({ name: 'p', metadata: Buffer.alloc(0) })],
    [
      'listOffsets/v1',
      { replicaId: -1, topics: [{ topic: 't', partitions: [{ partition: 0 }] }] },
      { replicaId: -1, topics: [{ topic: 't', partitions: [{ partition: 0, timestamp: -1 }] }] },
    ],
    [
      'listOffsets/v2',
      partitionOf({ topic: 't', partitions: [{ partition: 0 }] }),
      partitionOf({ topic: 't', partitions: [{ partition: 0, timestamp: -1 }] }),
    ],
    [
      'listOffsets/v4',
      partitionOf({ topic: 't', partitions: [{ partition: 0 }] }),
      partitionOf({
        topic: 't',
        partitions: [{ partition: 0, timestamp: -1, currentLeaderEpoch: -1 }],
      }),
    ],
  ])('%s', async (name, omitted, explicit) => {
    expect(await hexOf(name, omitted)).toBe(await hexOf(name, explicit))
  })
})

describe('Protocol > Requests > a null list the schema allows encodes as a null array', () => {
  test('ListConfigResources v1 resource types', async () => {
    expect(await hexOf('listConfigResources/v1', { resourceTypes: null })).toBe('0000')
  })

  test.each([
    ['updateFeatures/v0', '0000ea600000'],
    ['updateFeatures/v1', '0000ea60000000'],
    ['updateFeatures/v2', '0000ea60000000'],
  ])('%s feature updates', async (name, hex) => {
    expect(await hexOf(name, { featureUpdates: null })).toBe(hex)
  })
})

describe('Protocol > Requests > telemetry builders', () => {
  test.each(['pushTelemetry', 'getTelemetrySubscriptions'])('%s offers only version 0', (name) => {
    const { protocol } = require(`./${name}`)

    expect(protocol({ version: 0 })).toEqual(expect.any(Function))
    expect(protocol({ version: 1 })).toBeUndefined()
  })

  test('PushTelemetry built without fields refuses to encode for want of metrics', async () => {
    const request = require('./pushTelemetry/v0/request')()

    await expect(request.encode()).rejects.toThrow(
      'PushTelemetry Metrics must be a non-null Buffer'
    )
  })
})
