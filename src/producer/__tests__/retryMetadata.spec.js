const createProducer = require('../index')
const { createFakeCluster } = require('./fixtures/fakeCluster')
const { KafkaJSConnectionError } = require('../../errors')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'
const PARTITIONS = 20
const BACKOFF = 1000

describe('Producer > metadata of a retry', () => {
  let leaders
  let known
  let producer
  let cluster
  /** @type {string[]} the node and the partitions of every request */
  let requests

  /** Broker 1 leads every partition but the last, and is down. */
  const start = async (idempotent) => {
    leaders = Array.from({ length: PARTITIONS }, (_, id) => (id === PARTITIONS - 1 ? 2 : 1))
    known = [...leaders]
    requests = []
    cluster = createFakeCluster({ partitions: PARTITIONS })
    const { broker } = cluster
    cluster.findLeaderForPartitions = (_topic, ids) =>
      Object.groupBy(ids.map(Number), (id) => known[id])
    cluster.cachedLeader = (_topic, id) => known[id]
    cluster.refreshMetadata.mockImplementation(async () => {
      known = [...leaders]
    })
    cluster.findBroker = async ({ nodeId }) => ({
      nodeId: Number(nodeId),
      produce: async (request) => {
        const partitions = request.topicData.flatMap((topic) => topic.partitions)
        requests.push(`${nodeId}: ${partitions.map(({ partition }) => partition).join()}`)
        if (Number(nodeId) === 1) throw new KafkaJSConnectionError('connect ECONNREFUSED')
        return broker.produce(request)
      },
    })
    const retry = { retries: 1, initialRetryTime: BACKOFF, maxRetryTime: BACKOFF, factor: 0 }
    producer = createProducer({ cluster, logger: newLogger(), idempotent, retry })
    await producer.connect()
    // The producer hands batches over in microtasks, which must keep running
    jest.useFakeTimers({ doNotFake: ['nextTick', 'queueMicrotask', 'setImmediate'] })
  }
  const send = (partition) =>
    producer.send({ topic: TOPIC, messages: [{ partition, value: 'a' }] }).then(
      () => 'sent',
      (error) => error.message
    )

  afterEach(() => jest.useRealTimers())

  test.each([
    ['idempotent', true],
    ['not idempotent', false],
  ])(
    'is requested after its backoff, once for all partitions that retry, %s',
    async (_name, idempotent) => {
      await start(idempotent)
      const sends = Array.from({ length: PARTITIONS - 1 }, (_, partition) => send(partition))
      await jest.advanceTimersByTimeAsync(BACKOFF / 2)
      const before = cluster.refreshMetadata.mock.calls.length
      leaders.fill(2)
      await jest.advanceTimersByTimeAsync(BACKOFF / 2)

      expect(new Set(await Promise.all(sends))).toEqual(new Set(['sent']))
      expect(cluster.refreshMetadata).toHaveBeenCalledTimes(before + 1)
    }
  )

  test('does not hold back the other partitions while it is on its way', async () => {
    await start(true)
    const retried = send(0)
    await jest.advanceTimersByTimeAsync(BACKOFF / 2)
    leaders.fill(2)
    let answer
    cluster.refreshMetadata.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          answer = () => {
            known = [...leaders]
            resolve()
          }
        })
    )
    await jest.advanceTimersByTimeAsync(BACKOFF / 2)

    await expect(send(PARTITIONS - 1)).resolves.toBe('sent')
    expect(requests).toEqual(['1: 0', `2: ${PARTITIONS - 1}`])
    answer()
    await expect(retried).resolves.toBe('sent')
    expect(requests.at(-1)).toBe('2: 0')
  })
})
