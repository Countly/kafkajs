const { Kafka } = require('../../../index')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')

const GROUP_AUTHORIZATION_FAILED = 30
const seed = { id: 9, host: '127.0.0.1', port: 9099 }
const known = [1, 2, 3].map((id) => ({ id, host: '127.0.0.1', port: 9090 + id }))
const groupId = 'group'

describe('Admin > group calls while no broker can be reached', () => {
  const retry = { retries: 2, initialRetryTime: 1, maxRetryTime: 2 }
  let scripted, kafka, admin, dials, endsAtDial

  beforeEach(async () => {
    scripted = new ScriptedCluster({
      nodes: [seed, ...known],
      profile: 'offsets',
      advertise: { DescribeGroups: [6, 6], ConsumerGroupDescribe: [1, 1] },
    })
    scripted.answer('Metadata', () => ({
      brokers: known.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
      topics: [],
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: seed.id,
        host: seed.host,
        port: seed.port,
        errorCode: key === 'refused' ? GROUP_AUTHORIZATION_FAILED : 0,
        errorMessage: null,
      })),
    }))
    scripted.answer('OffsetFetch', (request) => ({ groupId: request.groupId, topics: [] }))
    scripted.answer('LeaveGroup', () => ({
      errorCode: 0,
      members: [{ memberId: '', groupInstanceId: 'member', errorCode: 0 }],
    }))
    scripted.answer('OffsetDelete', () => ({
      errorCode: 0,
      topics: [{ topic: 't', partitions: [{ partition: 0, errorCode: 0 }] }],
    }))
    dials = 0
    endsAtDial = Infinity
    const socketFactory = (options) => {
      dials += 1
      if (dials === endsAtDial) scripted.up(seed.id)
      return scripted.socketFactory(options)
    }
    const brokers = [`${seed.host}:${seed.port}`]
    const backoff = { reconnectBackoff: 1, reconnectBackoffMax: 1 }
    kafka = new Kafka(scripted.kafkaOptions({ brokers, retry, socketFactory, ...backoff }))
    admin = kafka.admin()
    await admin.connect()
  })

  afterEach(async () => {
    await admin.disconnect()
    scripted.assertClean()
  })

  const loseConnections = async () => {
    for (const socket of scripted.sockets()) socket.destroy()
    await new Promise(setImmediate)
  }
  const sent = (name) => scripted.requests().filter(({ api }) => api === name).length

  // One connection attempt gives up after three dials here.
  const startOutage = async () => {
    await loseConnections()
    scripted.down(seed.id)
    endsAtDial = dials + 6
  }

  test('fetchOffsets waits a short outage out', async () => {
    await startOutage()

    await expect(admin.fetchOffsets({ groupId })).resolves.toEqual([])
  })

  // The refused lookup is the answer of the broker that came back.
  test('describeGroups waits a short outage out', async () => {
    await startOutage()

    await expect(admin.describeGroups(['refused'])).rejects.toMatchObject({
      cause: { code: GROUP_AUTHORIZATION_FAILED },
    })
  })

  test('consumer.describeGroup waits a short outage out', async () => {
    const consumer = kafka.consumer({ groupId: 'refused', retry })
    await consumer.connect()
    await startOutage()

    try {
      await expect(consumer.describeGroup()).rejects.toMatchObject({
        cause: { code: GROUP_AUTHORIZATION_FAILED },
      })
    } finally {
      await consumer.disconnect()
    }
  })

  test('removeMembersFromConsumerGroup waits a short outage out and sends its request once', async () => {
    await startOutage()

    await expect(
      admin.removeMembersFromConsumerGroup({ groupId, members: [{ groupInstanceId: 'member' }] })
    ).resolves.toEqual([expect.objectContaining({ groupInstanceId: 'member', errorCode: 0 })])
    expect(sent('LeaveGroup')).toBe(1)
  })

  test('deleteOffsets waits a short outage out and sends its request once', async () => {
    await startOutage()

    const { topics } = await admin.deleteOffsets({
      groupId,
      topics: [{ topic: 't', partitions: [0] }],
    })

    expect(topics).toEqual([
      { topic: 't', partitions: [expect.objectContaining({ partition: 0, errorCode: 0 })] },
    ])
    expect(sent('OffsetDelete')).toBe(1)
  })

  test('a lookup that the rebootstrap of another call ends is started again', async () => {
    await admin.fetchTopicMetadata({ topics: ['learns-the-brokers'] }).catch(() => {})
    const waiting = admin.fetchOffsets({ groupId: 'running' })
    for (const { id } of known) scripted.down(id)
    await loseConnections()

    await expect(
      Promise.all([waiting, admin.fetchOffsets({ groupId: 'starting' })])
    ).resolves.toEqual([[], []])
  })
})
