const { WARM_UP_HEADER, isWarmUp, warmUpTopic } = require('../topicWarmUp')
const { warmUpNewTopic } = require('..')
const { Kafka } = require('../../index')

/** A producer whose send to each partition settles as `answers[partition]` says. */
const producerAnswering = (answers) => ({
  send: jest.fn(({ messages: [{ partition }] }) => answers[partition]()),
})

const ok = () => Promise.resolve([])
const never = () => new Promise(() => {})

describe('testHelpers > topicWarmUp', () => {
  test('writes one acks -1 record marked as a warm-up to every partition and waits for each', async () => {
    const producer = producerAnswering([ok, ok, ok])
    const { durationMs } = await warmUpTopic(producer, 'topic-a', 3)
    expect(durationMs).toBeGreaterThanOrEqual(0)
    expect(producer.send).toHaveBeenCalledTimes(3)
    const sent = producer.send.mock.calls.map(([request]) => request)
    expect(sent.map(({ topic, acks }) => ({ topic, acks }))).toEqual(
      Array(3).fill({ topic: 'topic-a', acks: -1 })
    )
    expect(sent.map(({ messages }) => messages.map(({ partition }) => partition))).toEqual([
      [0],
      [1],
      [2],
    ])
    for (const { messages } of sent) expect(isWarmUp(messages[0])).toBe(true)
  })

  test('names the topic and the partition whose write failed', async () => {
    const refused = new Error('NOT_ENOUGH_REPLICAS')
    const producer = producerAnswering([ok, () => Promise.reject(refused)])
    const failure = warmUpTopic(producer, 'topic-b', 2)
    await expect(failure).rejects.toThrow(
      'The warm-up write to "topic-b" partition 1 failed: NOT_ENOUGH_REPLICAS'
    )
    await expect(failure).rejects.toHaveProperty('cause', refused)
  })

  test('gives up after its bound and names the partitions still pending', async () => {
    const producer = producerAnswering([ok, never, never])
    await expect(warmUpTopic(producer, 'topic-c', 3, { maxWaitMs: 50 })).rejects.toThrow(
      'The warm-up of "topic-c" was not acknowledged within 50 ms; partitions pending: [1,2]'
    )
  })

  test('tells a warm-up record from a test record by its header alone', () => {
    expect(isWarmUp({ headers: { [WARM_UP_HEADER]: Buffer.from('1') } })).toBe(true)
    expect(isWarmUp({ headers: { other: Buffer.from('1') } })).toBe(false)
    expect(isWarmUp({ headers: {} })).toBe(false)
    expect(isWarmUp({ headers: null })).toBe(false)
    expect(isWarmUp({})).toBe(false)
  })

  test('warmUpNewTopic disconnects its producer when the connect fails', async () => {
    const failure = new Error('connect failed')
    const producer = {
      connect: jest.fn().mockRejectedValue(failure),
      send: jest.fn(),
      disconnect: jest.fn().mockResolvedValue(undefined),
    }
    const spy = jest.spyOn(Kafka.prototype, 'producer').mockReturnValue(producer)
    try {
      await expect(warmUpNewTopic('topic-d', 2)).rejects.toBe(failure)
    } finally {
      spy.mockRestore()
    }
    expect(producer.send).not.toHaveBeenCalled()
    expect(producer.disconnect).toHaveBeenCalledTimes(1)
    expect(producer.disconnect).toHaveBeenCalledWith({ timeout: 5000 })
  })
})
