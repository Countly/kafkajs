const { start, advanceUntil, teardown, settled } = require('./fixtures/scriptedConsumer')
const { createFetchGroup, trackFixtures, TOPIC } = require('./fixtures/fetchHarness')
const { checkedCommitTopics } = require('../../utils/offset')
const { shareClient, fetchAnswer, acquire, until } = require('../../../testHelpers/shareHarness')
const Generation = require('../../producer/generation')

trackFixtures()

describe('consumer lifecycle and explicit offsets', () => {
  beforeEach(() => jest.useFakeTimers())
  afterEach(async () => {
    await teardown()
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  test.each(['stop', 'disconnect', 'unsubscribe'])(
    '%s accepts a request inside the handler while external callers wait',
    async (method) => {
      let client
      let accepted = false
      const { consumer, held } = await start({
        prepare: ({ consumer }) => {
          client = consumer
        },
        eachMessage: async (_, gate) => {
          await client[method]()
          accepted = true
          await gate.promise
        },
      })
      await advanceUntil(() => accepted, 100)
      expect(accepted).toBe(true)
      const external = settled(consumer.stop())
      await jest.advanceTimersByTimeAsync(10)
      expect(external.done).toBe(false)
      held.resolve()
      await advanceUntil(() => external.done)
      expect(external).toMatchObject({ done: true, value: undefined })
    }
  )

  test('work detached from a finished handler waits for the next handler to drain', async () => {
    let stopped
    let second = false
    let client
    const { held } = await start({
      prepare: ({ consumer, state }) => {
        client = consumer
        state.batchSize = 2
      },
      records: { 'topic-a|0': [40, 41] },
      eachMessage: async ({ message }, gate) => {
        if (message.offset === '40') {
          setTimeout(() => {
            stopped = settled(client.stop())
          }, 20)
          return
        }
        second = true
        await gate.promise
      },
    })
    await advanceUntil(() => stopped !== undefined)
    expect(second).toBe(true)
    expect(stopped.done).toBe(false)
    held.resolve()
    await advanceUntil(() => stopped.done)
    expect(stopped).toMatchObject({ done: true, value: undefined })
  })

  test('forwards the epoch and matches decimal partition strings on commit and pause', async () => {
    const { consumer, coordinator } = await start({ eachMessage: async () => {}, records: {} })
    const topic = 'topic-a'
    consumer.pause([{ topic, partitions: ['0'] }])
    expect(consumer.paused()).toEqual([{ topic, partitions: [0] }])
    consumer.resume([{ topic, partitions: ['0'] }])
    expect(consumer.paused()).toEqual([])
    const entry = { topic, partition: '0', offset: '41', leaderEpoch: 7 }
    await consumer.commitOffsets([entry])
    expect(coordinator.offsetCommit.mock.calls[0][0].topics[0].partitions[0]).toMatchObject({
      partition: 0,
      leaderEpoch: 7,
    })
    for (const leaderEpoch of [-2, 1.2, '3', 2 ** 31, NaN]) {
      await expect(consumer.commitOffsets([{ ...entry, leaderEpoch }])).rejects.toThrow(
        /leaderEpoch/
      )
    }
    for (const partition of ['', ' 0', null, false, -1, 1.5, 2 ** 31]) {
      await expect(consumer.commitOffsets([{ ...entry, partition }])).rejects.toThrow(/partition/)
      expect(() => consumer.pause([{ topic, partitions: [partition] }])).toThrow(/partitions/)
      expect(() => consumer.resume([{ topic, partitions: [partition] }])).toThrow(/partitions/)
      expect(() => checkedCommitTopics([{ topic, partitions: [{ ...entry, partition }] }])).toThrow(
        /partition/
      )
    }
    expect(coordinator.offsetCommit).toHaveBeenCalledTimes(1)
  })

  test('keeps explicit batch commits numeric without mutating the caller', () => {
    const cell = { partition: '0', offset: '41', leaderEpoch: 0 }
    const [copy] = checkedCommitTopics([{ topic: 'topic-a', partitions: [cell] }])
    expect(copy.partitions).toEqual([{ ...cell, partition: 0 }])
    expect(cell.partition).toBe('0')
  })
})

test.each(['stop', 'disconnect'])('a share handler can await %s', async (method) => {
  const h = shareClient()
  try {
    await h.consumer.subscribe({ topics: ['topic-a'] })
    h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['one'])])])
    let accepted = false
    await h.consumer.run({
      eachMessage: async () => {
        await h.consumer[method]()
        accepted = true
      },
    })
    await until(() => accepted, 'shutdown accepted')
  } finally {
    await h.consumer.disconnect({ timeout: 0 })
    await h.close()
  }
})

test('a busy partition is omitted while its neighbour remains fetchable', async () => {
  const { group } = await createFetchGroup({ partitions: [0, 1] })
  const parts = [{ topic: TOPIC, partitions: [0, 1] }]
  group.admissionEntry = () => ({ validatedAgainst: 5 })
  group.isPartitionBusy = (_, partition) => partition === 0
  const wake = jest.spyOn(group.idleWait, 'wake')
  expect(group.buildFetchRequests(parts)[0].partitions.map((p) => p.partition)).toEqual([1])
  group.onPartitionReleased(TOPIC, 1)
  expect(wake).not.toHaveBeenCalled()
  group.onPartitionReleased(TOPIC, 0)
  expect(wake).toHaveBeenCalledTimes(1)
})

test('a partition released during leaderless metadata refresh prevents an idle wait', async () => {
  const { group } = await createFetchGroup()
  const round = group.captureFetchPreparation(0, group.authority, group.ownership.token())
  round.leaderless = true
  group.busySkippedPartitions.add(`${TOPIC}|0`)
  group.refreshLeaderlessMetadata = async () => group.onPartitionReleased(TOPIC, 0)
  const idle = group.idleFetchRound(round, group.idleWait)
  await Promise.resolve()
  expect(group.idleWait.waiters.size).toBe(0)
  await idle
})

test('repeated missing partitions delay rejoin and closing cancels that delay', async () => {
  const { group, requestRejoin } = await createFetchGroup()
  const fence = new Generation()
  const error = Object.assign(new Error(), { type: 'UNKNOWN_TOPIC_OR_PARTITION' })
  jest.useFakeTimers()
  try {
    const retry = group.recoverFromFetch(error, fence)
    await jest.advanceTimersByTimeAsync(149)
    expect(requestRejoin).not.toHaveBeenCalled()
    await jest.advanceTimersByTimeAsync(1)
    await retry
    expect(requestRejoin).toHaveBeenCalledTimes(1)
    const cancelled = group.recoverFromFetch(error, fence)
    const reason = new Error('stopped')
    fence.close(reason)
    await expect(cancelled).rejects.toBe(reason)
  } finally {
    jest.useRealTimers()
  }
})
