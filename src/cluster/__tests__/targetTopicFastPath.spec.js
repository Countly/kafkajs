const Cluster = require('../index')
const { newLogger, connectionOpts } = require('testHelpers')

describe('Cluster > addMultipleTargetTopics on topics already targeted', () => {
  const known = () => {
    const cluster = new Cluster({
      ...connectionOpts(),
      logger: newLogger(),
      retry: { retries: 0 },
      metadataMaxIdle: 300000,
    })
    cluster.brokerPool.metadata = { topicMetadata: [] }
    cluster.targetTopics = new Set(['a', 'b'])
    cluster.refreshMetadata = jest.fn(async () => {})
    return cluster
  }

  test('concurrent calls neither take the target lock nor refresh, and stamp each topic', async () => {
    const cluster = known()
    const acquire = jest.spyOn(cluster.mutatingTargetTopics, 'acquire')

    await Promise.all([
      cluster.addMultipleTargetTopics(['a']),
      cluster.addMultipleTargetTopics(['b']),
      cluster.addMultipleTargetTopics(['a', 'b']),
    ])

    expect(acquire).not.toHaveBeenCalled()
    expect(cluster.refreshMetadata).not.toHaveBeenCalled()
    expect([...cluster.targetTopicState.keys()]).toEqual(['a', 'b'])
  })

  test('waits for a mutation in flight, and a new topic still refreshes under the lock', async () => {
    const cluster = known()
    await cluster.mutatingTargetTopics.acquire()
    let settled = false
    const call = cluster.addMultipleTargetTopics(['a']).then(() => (settled = true))
    await new Promise(setImmediate)
    expect(settled).toBe(false)
    await cluster.mutatingTargetTopics.release()
    await call

    const acquire = jest.spyOn(cluster.mutatingTargetTopics, 'acquire')
    await cluster.addMultipleTargetTopics(['a', 'c'])
    expect(acquire).toHaveBeenCalledTimes(1)
    expect(cluster.refreshMetadata).toHaveBeenCalledTimes(1)
    expect(cluster.targetTopics.has('c')).toBe(true)
  })
})
