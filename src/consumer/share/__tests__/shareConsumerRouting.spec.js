const {
  A,
  B,
  flush,
  heartbeatAnswer,
  shareClient,
  until,
} = require('../../../../testHelpers/shareHarness')

const ROUTED = { leader: 0, epoch: 1 }
const LEADERLESS = { leader: -1, epoch: 1 }

describe('share routing metadata', () => {
  let h
  let crashes
  afterEach(async () => {
    await h?.close()
    h = undefined
  })

  /** @param {object} [options] Client options. @returns {Promise<void>} A running client. */
  const start = async (options) => {
    h = shareClient(options)
    crashes = []
    h.consumer.on(h.consumer.events.CRASH, ({ payload }) => crashes.push(payload.error))
    await h.consumer.subscribe({ topics: [...h.table.keys()] })
    await h.consumer.run({ eachMessage: async () => {} })
  }
  const metadata = () => h.cluster.requests().filter(({ api }) => api === 'Metadata').length
  const beats = () => h.frames(76).length
  const fetchesPartition = ({ fields }, id, partition) =>
    fields.topics.some(
      ({ topicId, partitions }) =>
        topicId === id && partitions.some(({ partitionIndex }) => partitionIndex === partition)
    )
  const fetched = (id, partition) =>
    h.frames(78).some((frame) => fetchesPartition(frame, id, partition))
  /** Adds partition 1 to topic-a: the next heartbeat answer assigns it. @returns {void} */
  const addPartition = () => {
    h.table.get('topic-a').partitions.push(ROUTED)
    h.script('ShareGroupHeartbeat', [
      (fields) => ({
        ...heartbeatAnswer(fields, { interval: 50, epochs: new Map(), topics: h.table }),
        assignment: { topicPartitions: [{ topicId: A, partitions: [0, 1] }] },
      }),
    ])
  }

  test('fetches an assigned partition that was added after the metadata was read', async () => {
    await start()
    await until(() => fetched(A, 0), 'the first fetch')
    addPartition()
    await until(() => fetched(A, 1), 'a fetch of the added partition')
  })

  test('fetches a partition once it has a leader and asks at most once per heartbeat', async () => {
    await start({ topics: { 'topic-a': { topicId: A, partitions: [ROUTED, LEADERLESS] } } })
    const [asked, beaten] = [metadata(), beats()]
    await until(() => beats() >= beaten + 5, 'more heartbeats')
    expect(metadata()).toBeGreaterThan(asked)
    expect(metadata() - asked).toBeLessThanOrEqual(beats() - beaten + 1)
    expect(fetched(A, 1)).toBe(false)
    h.table.get('topic-a').partitions[1] = { leader: 0, epoch: 2 }
    await until(() => fetched(A, 1), 'a fetch of the partition that got its leader')
    const settled = metadata()
    const later = beats()
    await until(() => beats() >= later + 5, 'more heartbeats')
    expect(metadata() - settled).toBeLessThanOrEqual(1)
  })

  test('a deleted subscribed topic does not keep an added partition from being fetched', async () => {
    await start({
      topics: {
        'topic-a': { topicId: A, partitions: [ROUTED] },
        'topic-b': { topicId: B, partitions: [ROUTED] },
      },
    })
    h.table.delete('topic-b')
    addPartition()
    await until(() => fetched(A, 1), 'a fetch of the added partition')
    expect(crashes).toEqual([])
  })

  test('leaves an unreachable broker for the new leader without waiting for metadataMaxAge', async () => {
    await start({
      nodes: 2,
      topics: { 'topic-a': { topicId: A, partitions: [ROUTED, { leader: 1, epoch: 1 }] } },
    })
    const servedBy = (node) =>
      h.frames(78).filter((frame) => frame.node === node && fetchesPartition(frame, A, 1)).length
    await until(() => servedBy(1) > 0, 'a fetch from the first leader')
    h.table.get('topic-a').partitions[1] = { leader: 0, epoch: 2 }
    h.cluster.down(1)
    for (const socket of h.cluster.sockets()) if (socket.endpoint.host === 'node1') socket.destroy()
    await until(() => servedBy(0) > 0, 'a fetch from the new leader')
    expect(crashes).toEqual([])
  })

  test('follows a broker that comes back at another address', async () => {
    await start({
      nodes: 3,
      topics: { 'topic-a': { topicId: A, partitions: [{ leader: 1, epoch: 1 }] } },
    })
    const at = (node) => h.frames(78).filter((frame) => frame.node === node).length
    await until(() => at(1) > 0, 'a fetch at the first address')
    h.cluster.answer('Metadata', () => ({
      brokers: [
        { nodeId: 0, host: 'node0', port: 9092, rack: null },
        { nodeId: 1, host: 'node2', port: 9092, rack: null },
      ],
      controllerId: 0,
      topics: [
        {
          errorCode: 0,
          name: 'topic-a',
          topicId: A,
          isInternal: false,
          topicAuthorizedOperations: -2147483648,
          partitions: [
            {
              errorCode: 0,
              partitionIndex: 0,
              leaderId: 1,
              leaderEpoch: 2,
              replicas: [1],
              isr: [1],
              offlineReplicas: [],
            },
          ],
        },
      ],
    }))
    h.cluster.down(1)
    for (const socket of h.cluster.sockets()) if (socket.endpoint.host === 'node1') socket.destroy()
    await until(() => at(2) > 0, 'a fetch at the new address')
    expect(crashes).toEqual([])
  })

  test('refreshes routable metadata past metadataMaxAge only', async () => {
    await start({ share: { metadataMaxAge: 100 } })
    const asked = metadata()
    await until(() => metadata() >= asked + 2, 'two refreshes by age')
    await h.close()
    await start()
    const fresh = metadata()
    const beaten = beats()
    await until(() => beats() >= beaten + 6, 'more heartbeats')
    expect(metadata()).toBe(fresh)
  })

  test('a held refresh delays no heartbeat or stop, and none starts after the stop', async () => {
    await start()
    const gate = h.hold({ api: 'Metadata' })
    addPartition()
    await gate.arrived()
    const beaten = beats()
    await until(() => beats() >= beaten + 3, 'heartbeats during the refresh')
    await h.consumer.stop()
    const asked = metadata()
    gate.release()
    await flush()
    await new Promise((resolve) => setTimeout(resolve, 200))
    expect(metadata()).toBe(asked)
    expect(fetched(A, 1)).toBe(false)
    expect(crashes).toEqual([])
  })
})
