const { KafkaJSTopicMetadataNotLoaded } = require('../../errors')
const {
  TOPIC,
  NODE_ID,
  createFetchGroup,
  prepareRecordBatches,
  fetchResponse,
  trackFixtures,
  withheldAnswer,
} = require('./fixtures/fetchHarness')

let harness
beforeAll(() => prepareRecordBatches())
afterEach(() => {
  harness = null
  jest.useRealTimers()
})
// After the hook that restores real timers, so a teardown never runs under fake ones.
trackFixtures()

/** @returns {Promise<void>} yields one event-loop turn without arming a timer */
const turn = () => new Promise(setImmediate)

/**
 * @param {Promise<*>} promise a round that may never settle
 * @returns {Promise<*>} its value, or 'pending' when it has not settled shortly
 */
const settled = (promise) =>
  Promise.race([promise, new Promise((resolve) => setTimeout(resolve, 250, 'pending'))])

/**
 * Holds every metadata refresh until released.
 * @param {object} cluster the harness cluster
 * @returns {{ release: (index?: number) => void, options: object[] }} the release of one held call,
 *   or of all of them, and the options each held call got
 */
const holdRefreshes = (cluster) => {
  const releases = []
  const options = []
  cluster.refreshMetadata.mockImplementation((given) => {
    options.push(given)
    return new Promise((resolve) => releases.push(resolve))
  })
  return {
    release: (index) =>
      (index === undefined ? releases.splice(0) : releases.splice(index, 1)).forEach((resolve) =>
        resolve()
      ),
    options,
  }
}

describe('routing with an unavailable leader', () => {
  it('fetches the healthy sibling and requests no rejoin', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    harness.setResponse(fetchResponse([{ partition: 1, errorCode: 0, records: true }]))

    const batches = await harness.group.fetch(NODE_ID)

    expect(batches.map(({ partition }) => partition)).toEqual([1])
    expect(harness.fetchRequestPartitions()).toEqual([1])
    expect(harness.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
    expect(harness.requestRejoin).not.toHaveBeenCalled()
  })

  it('asks every refresh of the round to let the leaderless partition through', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    harness.cluster.refreshMetadataIfNecessary = jest.fn(async () => {})
    harness.setResponse(fetchResponse([{ partition: 1, errorCode: 6 }]))

    await harness.group.fetch(NODE_ID)

    const lenient = expect.objectContaining({ allowLeaderless: true })
    expect(harness.cluster.refreshMetadataIfNecessary).toHaveBeenCalledWith(lenient)
    expect(harness.cluster.refreshMetadata).toHaveBeenCalledWith(lenient)
  })

  it('still delivers the healthy sibling when the routing refresh fails', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    harness.cluster.refreshMetadata.mockRejectedValueOnce(new Error('metadata disconnected'))
    harness.setResponse(fetchResponse([{ partition: 1, errorCode: 0, records: true }]))

    const batches = await harness.group.fetch(NODE_ID)

    expect(batches.map(({ partition }) => partition)).toEqual([1])
    expect(harness.requestRejoin).not.toHaveBeenCalled()
  })

  it('refreshes once for the response error and the missing leader together', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1, 2],
      partitionLeaders: { 0: -1, 1: NODE_ID, 2: NODE_ID },
    })
    const answer = withheldAnswer()
    harness.setResponse(() => answer.promise)
    setTimeout(
      answer.resolve,
      50,
      fetchResponse([
        { partition: 1, errorCode: 6 },
        { partition: 2, errorCode: 0, records: true },
      ])
    )

    const batches = await harness.group.fetch(NODE_ID)

    expect(batches.map(({ partition }) => partition)).toEqual([2])
    expect(harness.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
  })

  it('shares one refresh across the nodes and idles them without a request or timer leak', async () => {
    harness = await createFetchGroup({
      partitions: [0],
      partitionLeaders: { 0: -1 },
      retry: { initialRetryTime: 100, retries: 0 },
    })
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] })

    const rounds = [0, 1, 2].map((node) => harness.group.fetch(node))
    await jest.advanceTimersByTimeAsync(100)

    expect(await Promise.all(rounds)).toEqual([[], [], []])
    expect(harness.cluster.refreshMetadata).toHaveBeenCalledTimes(1)
    expect(harness.requests().filter(({ apiKey }) => apiKey === 1)).toEqual([])
    expect(harness.requestRejoin).not.toHaveBeenCalled()
    expect(jest.getTimerCount()).toBe(0)
  })

  it('spaces refreshes by the initial retry time and keeps no timer of its own', async () => {
    harness = await createFetchGroup({
      partitions: [0],
      partitionLeaders: { 0: -1 },
      retry: { initialRetryTime: 300, retries: 0 },
    })
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] })

    const counts = []
    for (let round = 0; round < 4; round++) {
      const pending = harness.group.fetch(NODE_ID)
      await jest.advanceTimersByTimeAsync(100)
      await pending
      counts.push(harness.cluster.refreshMetadata.mock.calls.length)
    }

    expect(counts).toEqual([1, 1, 1, 2])
    expect(jest.getTimerCount()).toBe(0)
  })

  it('doubles the pause between refreshes up to two seconds until every leader is back', async () => {
    harness = await createFetchGroup({
      partitions: [0],
      partitionLeaders: { 0: -1 },
      retry: { initialRetryTime: 300, retries: 0 },
    })
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] })
    const start = performance.now()
    const asked = []
    harness.cluster.refreshMetadata.mockImplementation(async () => {
      asked.push(Math.round(performance.now() - start))
    })
    const rounds = async (count) => {
      for (let round = 0; round < count; round++) {
        const pending = harness.group.fetch(NODE_ID)
        await jest.advanceTimersByTimeAsync(100)
        await pending
      }
    }

    await rounds(90)
    expect(asked).toEqual([0, 300, 900, 2100, 4100, 6100, 8100])

    harness.installRouting({ 0: NODE_ID })
    harness.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))
    await harness.group.fetch(NODE_ID)
    harness.installRouting({ 0: -1 })
    asked.length = 0
    await rounds(10)
    expect(asked).toEqual([9000, 9300, 9900].map((at) => expect.closeTo(at, -2)))
  })

  it('reads the healthy partitions while one without a leader has no offset, and resolves it later', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    const { offsetManager } = harness.group
    const read = jest.spyOn(offsetManager, 'fetchCommittedOffsets').mockResolvedValue({
      responses: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '3', leaderEpoch: -1 }] }],
    })
    delete offsetManager.committedOffsets()[TOPIC][0]
    harness.setResponse(fetchResponse([{ partition: 1, errorCode: 0, records: true }]))

    const batches = await harness.group.fetch(NODE_ID)
    expect(batches.map(({ partition }) => partition)).toEqual([1])
    expect(read).not.toHaveBeenCalled()
    expect(harness.requestRejoin).not.toHaveBeenCalled()

    harness.installRouting({ 0: NODE_ID })
    harness.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: false }]))
    await harness.group.fetch(NODE_ID)
    expect(offsetManager.positionOf(TOPIC, 0)).toBe('3')
  })

  it('warns after five seconds, then every minute, that a partition without a leader is not read', async () => {
    harness = await createFetchGroup({ partitions: [0], partitionLeaders: { 0: -1 } })
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] })
    const start = performance.now()
    const warned = []
    jest.spyOn(harness.group.logger, 'warn').mockImplementation((message, { partitions }) => {
      warned.push([Math.round((performance.now() - start) / 1000), message, partitions])
    })

    for (let round = 0; round < 700; round++) {
      const pending = harness.group.fetch(NODE_ID)
      await jest.advanceTimersByTimeAsync(100)
      await pending
    }

    const message = 'Partitions are not read while they have no leader'
    const partitions = [{ topic: TOPIC, partitions: [0] }]
    expect(warned).toEqual([
      [5, message, partitions],
      [65, message, partitions],
    ])
  })

  it('coalesces a held refresh across nodes even with no spacing', async () => {
    harness = await createFetchGroup({
      partitions: [0],
      partitionLeaders: { 0: -1 },
      retry: { initialRetryTime: 0, retries: 0 },
    })
    const held = holdRefreshes(harness.cluster)

    const first = harness.group.fetch(0)
    const second = harness.group.fetch(1)
    await turn()
    await turn()
    expect(harness.cluster.refreshMetadata).toHaveBeenCalledTimes(1)

    held.release()
    await Promise.all([first, second])
  })

  it('includes a partition in the round after its leader returns', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    harness.setResponse(fetchResponse([{ partition: 1, errorCode: 0, records: true }]))
    await harness.group.fetch(NODE_ID)

    harness.installRouting({ 0: NODE_ID })
    harness.setResponse(
      fetchResponse([0, 1].map((partition) => ({ partition, errorCode: 0, records: true })))
    )
    const batches = await harness.group.fetch(NODE_ID)

    expect(batches.map(({ partition }) => partition).sort()).toEqual([0, 1])
    expect(harness.fetchRequestPartitions().sort()).toEqual([0, 1])
    expect(harness.requestRejoin).not.toHaveBeenCalled()
  })

  it('keeps looking during a Fetch when rebootstrap clears the metadata', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
      retry: { initialRetryTime: 300, retries: 0 },
    })
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] })
    const { cluster, group, installRouting } = harness
    const answer = withheldAnswer()
    harness.setResponse(() => answer.promise)
    const lookup = cluster.findTopicPartitionMetadata
    cluster.refreshMetadata
      .mockImplementationOnce(async () => {
        cluster.findTopicPartitionMetadata = () => {
          throw new KafkaJSTopicMetadataNotLoaded('Rebootstrapping', { topic: TOPIC })
        }
      })
      .mockImplementationOnce(async () => {
        cluster.findTopicPartitionMetadata = lookup
        installRouting({ 0: NODE_ID })
      })

    const round = group.fetch(NODE_ID)
    await jest.advanceTimersByTimeAsync(3000)
    expect(cluster.refreshMetadata).toHaveBeenCalledTimes(2)
    expect(jest.getTimerCount()).toBe(0)
    answer.resolve(fetchResponse([{ partition: 1, errorCode: 0, records: true }]))
    expect(await round).toHaveLength(1)
    expect(jest.getTimerCount()).toBe(0)
  })

  it('still rejoins when a subscribed topic gained partitions beside the missing leader', async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      partitionLeaders: { 0: -1, 1: NODE_ID },
    })
    harness.group.partitionsPerSubscribedTopic = new Map([[TOPIC, [0]]])

    await harness.group.fetch(NODE_ID)

    expect(harness.requestRejoin).toHaveBeenCalledTimes(1)
    expect(harness.requestRejoin).toHaveBeenCalledWith(
      expect.objectContaining({
        reason: 'stale-assignment',
        error: expect.objectContaining({ name: 'KafkaJSStaleTopicMetadataAssignment' }),
      })
    )
  })

  it('keeps an invalid metadata row an error rather than a missing leader', async () => {
    harness = await createFetchGroup({ partitions: [0] })
    harness.cluster.findTopicPartitionMetadata = () => [{ partitionId: 0, leader: null }]

    expect(() => harness.group.findReadReplicaForPartitions(TOPIC, [0])).toThrow(
      /Invalid partition metadata/
    )
  })

  it.each([
    [[1], 0],
    [[], 1],
    [[0], 1],
    [[0, 1], 0],
  ])('selects the eligible node with offline replicas %j', async (offlineReplicas, expected) => {
    harness = await createFetchGroup({ preferredReadReplica: 1, knownNodes: [0, 1] })
    harness.cluster.findTopicPartitionMetadata = () => [
      { partitionId: 0, leader: 0, offlineReplicas },
    ]

    expect(harness.group.findReadReplicaForPartitions(TOPIC, [0])).toEqual({ [expected]: [0] })
  })

  it('expires a preference and omits a partition that has no metadata', async () => {
    harness = await createFetchGroup({ preferredReadReplica: 1, knownNodes: [0, 1] })
    harness.group.preferredReadReplicasPerTopicPartition[TOPIC][0].expireAt = performance.now() - 1

    expect(harness.group.findReadReplicaForPartitions(TOPIC, [0])).toEqual({ 0: [0] })
    expect(harness.group.preferredReadReplicasPerTopicPartition[TOPIC][0]).toBeUndefined()

    harness.cluster.findTopicPartitionMetadata = () => []
    expect(harness.group.findReadReplicaForPartitions(TOPIC, [0])).toEqual({})
  })
})

describe('a routing refresh and its run', () => {
  /**
   * Starts a fetch round of an all-leaderless group and waits until its refresh was dispatched.
   * @param {number} [node] the node that asks
   * @returns {Promise<{ round: Promise<object[]>, held: object, fence: object }>} the round, the
   *   held refresh and the fetch authority of the run that owns it
   */
  const heldRound = async (node = NODE_ID) => {
    const held = holdRefreshes(harness.cluster)
    const fence = harness.group.authority
    const round = harness.group.fetch(node)
    for (let attempt = 0; attempt < 10 && held.options.length === 0; attempt++) await turn()
    return { round, held, fence }
  }

  it('binds the refresh to the run and settles the round when the run stops', async () => {
    harness = await createFetchGroup({ partitions: [0], partitionLeaders: { 0: -1 } })
    const { round, held, fence } = await heldRound()

    expect(held.options[0]).toMatchObject({ fence })
    expect(fence.closed).toBe(false)

    harness.group.onStopRequested()

    expect(await settled(round)).toEqual([])
    expect(fence.closed).toBe(true)
    held.release()
    await turn()
    expect(harness.requestRejoin).not.toHaveBeenCalled()
  })

  it('starts no refresh for a run that already stopped', async () => {
    harness = await createFetchGroup({ partitions: [0], partitionLeaders: { 0: -1 } })
    const fence = harness.group.authority
    harness.group.onStopRequested()

    await harness.group.refreshLeaderlessMetadata(fence)

    expect(harness.cluster.refreshMetadata).not.toHaveBeenCalled()
  })

  it('lets a replacement run refresh at once and keeps it safe from the old refresh settling', async () => {
    harness = await createFetchGroup({
      partitions: [0],
      partitionLeaders: { 0: -1 },
      retry: { initialRetryTime: 60000, retries: 0 },
    })
    const old = await heldRound()
    harness.group.startIdleWait()
    const replacement = harness.group.authority

    const next = harness.group.fetch(NODE_ID)
    for (let attempt = 0; attempt < 10 && old.held.options.length < 2; attempt++) await turn()
    expect(old.held.options).toHaveLength(2)
    expect(old.held.options[1]).toMatchObject({ fence: replacement })
    const pending = harness.group.leaderlessRefresh

    expect(await settled(old.round)).toEqual([])
    expect(harness.group.leaderlessRefresh).toBe(pending)

    old.held.release(0)
    await turn()
    expect(harness.group.leaderlessRefresh).toBe(pending)

    old.held.release()
    expect(await settled(next)).toEqual([])
    expect(harness.group.leaderlessRefresh).toBeNull()
    expect(harness.requestRejoin).not.toHaveBeenCalled()
  })

  it('does not let a stale run share the replacement run refresh', async () => {
    harness = await createFetchGroup({ partitions: [0], partitionLeaders: { 0: -1 } })
    const oldFence = harness.group.authority
    harness.group.startIdleWait()
    const held = holdRefreshes(harness.cluster)

    const current = harness.group.refreshLeaderlessMetadata(harness.group.authority)
    await turn()
    await harness.group.refreshLeaderlessMetadata(oldFence)

    expect(held.options).toHaveLength(1)
    held.release()
    await current
  })
})
