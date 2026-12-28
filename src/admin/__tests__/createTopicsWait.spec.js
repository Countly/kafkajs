const createAdmin = require('../index')
const createTopicsResponse = require('../../protocol/requests/createTopics/v7/response')
const { createErrorFromCode } = require('../../protocol/error')
const { KafkaJSTimeout } = require('../../errors')
const { newLogger } = require('testHelpers')

const UNKNOWN_TOPIC_OR_PARTITION = 3
const LEADER_NOT_AVAILABLE = 5
const TOPIC_AUTHORIZATION_FAILED = 29

/**
 * An admin over a stub cluster whose controller broker accepts every CreateTopics request and
 * answers the leader wait's Metadata request from `metadata`.
 * @param {jest.Mock} metadata the broker's `metadata`
 */
const adminWith = (metadata) => {
  const broker = { createTopics: jest.fn(async () => true), metadata }
  const cluster = {
    refreshMetadata: jest.fn(async () => {}),
    findControllerBroker: jest.fn(async () => broker),
  }
  // the outer retrier is not under test: a single attempt keeps every failure visible
  const admin = createAdmin({
    logger: newLogger(),
    retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
    cluster,
  })
  return { admin, broker }
}

/** A Metadata stub that fails with `codes` in turn, then resolves. */
const failing = (...codes) => {
  const queue = [...codes]
  return jest.fn(async () => {
    if (queue.length > 0) {
      throw createErrorFromCode(queue.shift())
    }
    return { topicMetadata: [] }
  })
}

describe('Admin > createTopics > waiting for the new topics to have leaders', () => {
  const topics = [{ topic: 'new-topic' }]

  it('keeps waiting while the broker does not know the topic yet', async () => {
    const metadata = failing(UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_OR_PARTITION)
    const { admin, broker } = adminWith(metadata)

    await expect(admin.createTopics({ topics, timeout: 5000 })).resolves.toBe(true)

    expect(metadata).toHaveBeenCalledTimes(3)
    expect(metadata).toHaveBeenCalledWith(['new-topic'])
    expect(broker.createTopics).toHaveBeenCalledTimes(1)
  })

  it('gives up with the timeout when the topic never becomes known', async () => {
    const metadata = jest.fn(async () => {
      throw createErrorFromCode(UNKNOWN_TOPIC_OR_PARTITION)
    })
    const { admin } = adminWith(metadata)

    await expect(admin.createTopics({ topics, timeout: 350 })).rejects.toThrow(KafkaJSTimeout)

    // one answer per 100 ms wait, so a bound of 350 ms allows a handful, never the default 10 s's worth
    expect(metadata.mock.calls.length).toBeGreaterThan(1)
    expect(metadata.mock.calls.length).toBeLessThan(10)
  })

  it('still waits through LEADER_NOT_AVAILABLE', async () => {
    const metadata = failing(LEADER_NOT_AVAILABLE)
    const { admin } = adminWith(metadata)

    await expect(admin.createTopics({ topics, timeout: 5000 })).resolves.toBe(true)

    expect(metadata).toHaveBeenCalledTimes(2)
  })

  it('fails at once on any other error', async () => {
    const metadata = failing(TOPIC_AUTHORIZATION_FAILED, UNKNOWN_TOPIC_OR_PARTITION)
    const { admin } = adminWith(metadata)

    await expect(admin.createTopics({ topics, timeout: 5000 })).rejects.toMatchObject({
      type: 'TOPIC_AUTHORIZATION_FAILED',
    })

    expect(metadata).toHaveBeenCalledTimes(1)
  })

  it('does not wait for leaders when the request only validates', async () => {
    const metadata = failing(UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_OR_PARTITION)
    const { admin } = adminWith(metadata)

    await expect(admin.createTopics({ topics, validateOnly: true, timeout: 5000 })).resolves.toBe(
      true
    )

    expect(metadata).not.toHaveBeenCalled()
  })

  it('does not ask for leaders when waitForLeaders is false', async () => {
    const metadata = failing(UNKNOWN_TOPIC_OR_PARTITION)
    const { admin } = adminWith(metadata)

    await expect(admin.createTopics({ topics, waitForLeaders: false })).resolves.toBe(true)

    expect(metadata).not.toHaveBeenCalled()
  })
})

describe('Admin > fetchTopicMetadata > UNKNOWN_TOPIC_OR_PARTITION', () => {
  const unknownTopic = () => {
    throw createErrorFromCode(UNKNOWN_TOPIC_OR_PARTITION)
  }
  const adminOver = (cluster) =>
    createAdmin({
      logger: newLogger(),
      retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
      cluster,
    })

  it('still fails at once when the cluster does not allow auto topic creation', async () => {
    const cluster = { allowAutoTopicCreation: false, metadata: jest.fn(async () => unknownTopic()) }

    await expect(adminOver(cluster).fetchTopicMetadata({ topics: ['t'] })).rejects.toMatchObject({
      type: 'UNKNOWN_TOPIC_OR_PARTITION',
    })

    expect(cluster.metadata).toHaveBeenCalledTimes(1)
  })

  it('still waits through it when the cluster allows auto topic creation', async () => {
    const metadata = jest
      .fn()
      .mockImplementationOnce(async () => unknownTopic())
      .mockResolvedValue({ topicMetadata: [{ topic: 't', partitionMetadata: [] }] })
    const cluster = { allowAutoTopicCreation: true, metadata }

    await expect(adminOver(cluster).fetchTopicMetadata({ topics: ['t'] })).resolves.toEqual({
      topics: [{ name: 't', partitions: [], authorizedOperations: null }],
    })

    expect(metadata).toHaveBeenCalledTimes(2)
  })

  it('sends metadata immediately except during propagation after a topic change', async () => {
    jest.useFakeTimers()
    try {
      const broker = { createTopics: jest.fn(), createPartitions: jest.fn() }
      const metadata = jest.fn().mockResolvedValue({ topicMetadata: [] })
      const admin = adminOver({
        metadata,
        refreshMetadata: jest.fn(),
        findControllerBroker: async () => broker,
      })
      const fetch = async (delay) => {
        metadata.mockClear()
        const pending = admin.fetchTopicMetadata()
        await jest.advanceTimersByTimeAsync(0)
        expect(metadata).toHaveBeenCalledTimes(delay ? 0 : 1)
        await jest.advanceTimersByTimeAsync(delay)
        await pending
        expect(metadata).toHaveBeenCalledTimes(1)
      }
      await fetch(0)
      await admin.createTopics({ topics: [{ topic: 't' }], waitForLeaders: false })
      await fetch(50)
      await fetch(0)
      await admin.createPartitions({ topicPartitions: [{ topic: 't', count: 2 }] })
      await fetch(50)
      broker.createTopics.mockImplementationOnce(() =>
        createTopicsResponse.parse({
          topicErrors: [
            { topic: 'created', errorCode: 0 },
            { topic: 'denied', errorCode: TOPIC_AUTHORIZATION_FAILED },
          ],
        })
      )
      await expect(
        admin.createTopics({ topics: [{ topic: 'created' }, { topic: 'denied' }] })
      ).rejects.toThrow('Topic creation errors')
      await fetch(50)
    } finally {
      jest.useRealTimers()
    }
  })
})
