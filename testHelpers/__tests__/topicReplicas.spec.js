const { replicaGaps, waitForFullIsr } = require('../topicReplicas')

const partition = (partitionId, { leader = 1, replicas = [1, 2], isr = [1, 2] } = {}) => ({
  partitionId,
  leader,
  replicas,
  isr,
})

/** An admin that answers with each given partition list in turn, then the last one for good. */
const adminAnswering = (...answers) => {
  let call = 0
  const fetchTopicMetadata = jest.fn(async () => {
    const partitions = answers[Math.min(call++, answers.length - 1)]
    return { topics: [{ partitions }] }
  })
  return { fetchTopicMetadata }
}

describe('testHelpers > topicReplicas', () => {
  describe('replicaGaps', () => {
    test('reports nothing when every partition has a leader and its full replica set in sync', () => {
      expect(replicaGaps({ partitions: [partition(0), partition(1)] })).toEqual([])
    })

    test('reports a partition whose in-sync set is smaller than its replica set', () => {
      const lagging = partition(1, { isr: [1] })
      expect(replicaGaps({ partitions: [partition(0), lagging] })).toEqual([
        { partition: 1, leader: 1, replicas: [1, 2], isr: [1] },
      ])
    })

    test('reports a partition without a leader', () => {
      expect(replicaGaps({ partitions: [partition(0, { leader: -1, isr: [] })] })).toEqual([
        { partition: 0, leader: -1, replicas: [1, 2], isr: [] },
      ])
    })
  })

  describe('waitForFullIsr', () => {
    test('returns once the in-sync set has caught up, polling until then', async () => {
      const admin = adminAnswering([partition(0, { isr: [1] })], [partition(0)])
      await expect(waitForFullIsr(admin, 'topic-a')).resolves.toBeUndefined()
      expect(admin.fetchTopicMetadata).toHaveBeenCalledTimes(2)
      expect(admin.fetchTopicMetadata).toHaveBeenCalledWith({ topics: ['topic-a'] })
    })

    test('names the topic, partition, replicas and in-sync set when they never catch up', async () => {
      const admin = adminAnswering([partition(3, { isr: [2] })])
      await expect(waitForFullIsr(admin, 'topic-b', { maxWaitMs: 300 })).rejects.toThrow(
        /"topic-b".*partition 3 leader 1 replicas \[1,2\] in sync \[2\]/
      )
    })
  })
})
