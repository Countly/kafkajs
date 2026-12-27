const apiKeys = require('../../protocol/requests/apiKeys')
const { KafkaJSSASLAuthenticationError } = require('../../errors')
const {
  events: { LOG_TRUNCATION, POSITION_CHECK_DELAYED },
} = require('../instrumentationEvents')
const {
  NODE_ID,
  TOPIC,
  prepareRecordBatches,
  fetchResponse,
  offsetForLeaderEpochResponse,
  scriptedEpochLog,
  createFetchGroup,
  trackFixtures,
  withheldAnswer,
} = require('./fixtures/fetchHarness')

trackFixtures()
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
beforeAll(prepareRecordBatches)

/**
 * Named states of one partition's validation round, so a case can say which outcome it is about
 * rather than restating the option pairs that produce it.
 */
const SCENARIOS = {
  validated: { position: '10', endOffset: '20' },
  truncated: { position: '120', endOffset: '100' },
  reset: { position: '120', endOffset: '-1' },
  discarded: { position: '120', endOffset: '100', seekDuringValidation: true },
  'unsupported-api': { advertiseOffsetForLeaderEpoch: false },
}

/**
 * The shared fetch harness with the defaults every case here shares: a committed epoch and a
 * cached leader epoch that differ, which is exactly the state that makes the first round of an
 * assignment validate.
 *
 * @param {object} [options] the harness options, plus `validationScenario` (a key of `SCENARIOS`)
 *   and `seekDuringValidation` (queue a user seek while the reply is being written)
 * @returns {Promise<object>} the harness result
 */
const createGroup = async ({ validationScenario, ...overrides } = {}) => {
  const { seekDuringValidation = false, ...options } = {
    committedEpoch: 4,
    leaderEpoch: 5,
    position: '10',
    endOffset: '20',
    ...SCENARIOS[validationScenario],
    ...overrides,
  }

  const harness = await createFetchGroup(options)

  if (seekDuringValidation) {
    harness.setValidationResponse((partitions) => {
      harness.group.seek({ topic: TOPIC, partition: 0, offset: '500' })
      return offsetForLeaderEpochResponse(
        partitions.map((partition) => ({ partition, endOffset: options.endOffset }))
      )
    })
  }

  return harness
}

/** The api keys of every frame written, in order. */
const apiKeysOf = (requests) => requests().map(({ apiKey }) => apiKey)

/** How many OffsetForLeaderEpoch frames were written. */
const validationCount = (requests) =>
  apiKeysOf(requests).filter((apiKey) => apiKey === apiKeys.OffsetForLeaderEpoch).length

describe('Consumer > position validation', () => {
  test('validation runs before the first fetch of an assignment, and goes to the leader', async () => {
    // The partition is read from a preferred replica (node 2) while its leader is node 0.
    const { group, requests, findBrokerCalls } = await createGroup({ preferredReadReplica: 2 })

    // Validation drops the replica preference, so node 2 is owed nothing; the leader's round then
    // fetches, and only after the validation.
    await expect(group.fetch(2)).resolves.toEqual([])
    await group.fetch(NODE_ID)

    const order = apiKeysOf(requests)
    expect(order.indexOf(apiKeys.Fetch)).toBeGreaterThan(-1)
    expect(order.indexOf(apiKeys.OffsetForLeaderEpoch)).toBeLessThan(order.indexOf(apiKeys.Fetch))
    expect(findBrokerCalls).toContainEqual(expect.objectContaining({ nodeId: 0 })) // the leader, not the replica
  })

  test('validatePositions returns with nothing awaiting once every partition was answered', async () => {
    for (const scenario of Object.keys(SCENARIOS)) {
      const { group } = await createGroup({ validationScenario: scenario })

      await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

      expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    }
  })

  test('a leader that does not advertise OffsetForLeaderEpoch is never asked', async () => {
    const { group, cluster, requests, logger } = await createGroup({
      validationScenario: 'unsupported-api',
    })
    const info = jest.spyOn(logger, 'info')

    const batches = await group.fetch(NODE_ID)

    expect(validationCount(requests)).toEqual(0)
    expect(info).toHaveBeenCalledTimes(1)
    // "the partitions are fetched normally" has to be asserted as delivery, not as "an array came
    // back": ConsumerGroup#fetch always returns an array, so toBeDefined() cannot fail.
    expect(batches).toHaveLength(1)

    // The leader epoch moves, so the second round really re-enters validation and reaches the
    // broker check again - without this the memo would never be consulted twice.
    cluster.leaderEpoch = () => 6
    await group.fetch(NODE_ID)

    expect(info).toHaveBeenCalledTimes(1) // one notice per broker per assignment, not per round
    expect(validationCount(requests)).toEqual(0)
  })

  test('entering validation clears the partition preferred read replica', async () => {
    const { group } = await createGroup({ preferredReadReplica: 2 })

    // The round runs against node 2, which is where the replica preference routed the partition.
    await group.fetch(2)

    expect(group.preferredReadReplicasPerTopicPartition[TOPIC][0]).toBeUndefined()
  })

  test('a check that cannot start is warned, fetches nothing, and starts with the next round', async () => {
    const { group, cluster, logger, requests, requestRejoin } = await createGroup()
    const warn = jest.spyOn(logger, 'warn')
    jest.spyOn(cluster, 'findLeaderForPartitions').mockImplementationOnce(() => {
      throw new Error('metadata gone')
    })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])
    expect(warn).toHaveBeenCalledTimes(1)
    expect(group.buildFetchRequests([{ topic: TOPIC, partitions: [0] }])).toEqual([])
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)

    await expect(group.fetch(NODE_ID)).resolves.toHaveLength(1)
    expect(validationCount(requests)).toEqual(1)
    expect(requestRejoin).not.toHaveBeenCalled()
  })

  test('a rewind that fails leaves the partition unvalidated, and the next round applies it', async () => {
    const events = []
    const { group, offsetManager } = await createGroup({ validationScenario: 'truncated' })
    group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
    jest.spyOn(offsetManager, 'seekLocally').mockImplementationOnce(() => {
      throw new Error('the position could not be written')
    })

    await group.fetch(NODE_ID)

    // The outcome was decided but never applied, so nothing may claim it was.
    expect(events).toEqual([])
    expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('120')
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()

    await group.fetch(NODE_ID)

    expect(events).toEqual([
      { topic: TOPIC, partition: 0, offset: '120', divergingOffset: '100', leaderEpoch: 4 },
    ])
    expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('100')
  })

  test('a rebalance during a failing validation leaves the tracked epoch alone', async () => {
    const { group, offsetManager, setValidationResponse } = await createGroup()
    setValidationResponse(() => {
      group.positionValidator.clear() // the group re-synced while the request was in flight
      throw new Error('connection lost')
    })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    // The partition belongs to a new assignment now: giving up on the old request must not clear
    // an epoch, nor mark validated, on that assignment's behalf.
    expect(offsetManager.lastConsumedEpoch(TOPIC, 0)).toEqual(4)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
  })

  test('a discarded validation reply does not strand the partition', async () => {
    const { group, setResponse } = await createGroup({ validationScenario: 'discarded' })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()

    setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))
    expect(await group.fetch(NODE_ID)).toHaveLength(1)
  })

  describe('outcomes', () => {
    test('validated: the position stands', async () => {
      const { group, offsetManager } = await createGroup({ validationScenario: 'validated' })
      const before = offsetManager.nextOffset(TOPIC, 0).toString()

      await group.fetch(NODE_ID)

      expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual(before)
      expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toEqual(5)
    })

    test('truncated: seek to the diverging offset, warn, and emit the event', async () => {
      const events = []
      const { group, logger, offsetManager } = await createGroup({
        validationScenario: 'truncated',
      })
      const warn = jest.spyOn(logger, 'warn')
      group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))

      await group.fetch(NODE_ID)

      expect(events).toEqual([
        { topic: TOPIC, partition: 0, offset: '120', divergingOffset: '100', leaderEpoch: 4 },
      ])
      expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('100')
      expect(warn).toHaveBeenCalledTimes(1)
    })

    test('undefined: reset per fromBeginning and emit the event with a null diverging offset', async () => {
      const events = []
      const { group, offsetManager, offsetCommit } = await createGroup({
        validationScenario: 'reset',
      })
      const resetLocally = jest.spyOn(offsetManager, 'resetLocally')
      const setDefaultOffset = jest.spyOn(offsetManager, 'setDefaultOffset')
      group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))

      await group.fetch(NODE_ID)

      expect(resetLocally).toHaveBeenCalledWith(TOPIC, 0)
      expect(setDefaultOffset).not.toHaveBeenCalled()
      expect(offsetCommit).not.toHaveBeenCalled()
      expect(events).toEqual([
        { topic: TOPIC, partition: 0, offset: '120', divergingOffset: null, leaderEpoch: -1 },
      ])
    })

    test('truncated: a partition reset or sought while its answer was in flight is not rewound and emits nothing, while its sibling is rewound and emits exactly one', async () => {
      const events = []
      const { group, offsetManager, offsetCommit, setValidationResponse } = await createGroup({
        validationScenario: 'truncated',
        partitions: [0, 1],
      })
      group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
      const markSought = jest.spyOn(group, 'markSought')
      setValidationResponse((partitions) => {
        // What applying a reset or a seek of partition 0 stamps while the answer is on its way.
        group.markChanged(TOPIC, 0)
        return offsetForLeaderEpochResponse(
          partitions.map((partition) => ({ partition, endOffset: '100' }))
        )
      })

      await group.validatePositions([{ topic: TOPIC, partitions: [0, 1] }])

      expect(events).toEqual([
        { topic: TOPIC, partition: 1, offset: '120', divergingOffset: '100', leaderEpoch: 4 },
      ])
      expect(markSought.mock.calls).toEqual([[TOPIC, 1]])
      expect(offsetManager.positionOf(TOPIC, 0)).toEqual('120')
      expect(offsetManager.positionOf(TOPIC, 1)).toEqual('100')
      expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
      expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
      expect(offsetCommit).not.toHaveBeenCalled()
    })

    test.each(['120', '0120'])(
      'truncated: a newer group publication of the same position as %s while the answer is in flight does not stop the rewind, and validation writes no commit',
      async (spelling) => {
        const events = []
        const { group, offsetManager, offsetCommit, setValidationResponse } = await createGroup({
          validationScenario: 'truncated',
          autoCommit: true,
        })
        group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
        // Another participant of the group (a transactional producer) confirms an offset
        // publication for the same cell at the position the check was asked for.
        setValidationResponse((partitions) => {
          const ledger = offsetManager.operations
          const ticket = ledger.begin([{ topic: TOPIC, partition: 0 }], { mutation: true })
          ledger.publish(ticket, TOPIC, 0, spelling)
          ledger.apply(ticket, TOPIC, 0)
          ledger.end(ticket)
          return offsetForLeaderEpochResponse(
            partitions.map((partition) => ({ partition, endOffset: '100' }))
          )
        })

        await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

        expect(offsetManager.positionOf(TOPIC, 0)).toEqual('100')
        expect(events).toEqual([
          { topic: TOPIC, partition: 0, offset: '120', divergingOffset: '100', leaderEpoch: 4 },
        ])
        expect(offsetCommit).not.toHaveBeenCalled()
      }
    )
  })

  test('a truncation repositions the partition in the same round', async () => {
    const { group, fetchRequestOffsets } = await createGroup({
      validationScenario: 'truncated',
      autoCommit: false,
    })

    await group.fetch(NODE_ID)

    // autoCommit: false sets resolvedOffsets directly, so the request built immediately
    // afterwards already carries the corrected offset.
    expect(fetchRequestOffsets()).toEqual(['100'])
  })

  test('with autoCommit the truncated partition is fetched from the divergence point in the same round, and nothing is committed', async () => {
    const {
      group,
      offsetCommit,
      fetchRequestPartitions,
      fetchRequestOffsets,
      setResponse,
      setValidationResponse,
    } = await createGroup({ position: '120', autoCommit: true, partitions: [0, 1] })

    // Only partition 0 diverges; partition 1's epoch still ends past its position.
    setValidationResponse((partitions) =>
      offsetForLeaderEpochResponse(
        partitions.map((partition) => ({ partition, endOffset: partition === 0 ? '100' : '200' }))
      )
    )
    setResponse(
      fetchResponse([
        { partition: 0, errorCode: 0 },
        { partition: 1, errorCode: 0 },
      ])
    )

    await group.fetch(NODE_ID)

    // A full Fetch frame lists its partitions in shuffled order (KIP-74).
    const offsets = fetchRequestOffsets()
    const sent = fetchRequestPartitions().map((partition, index) => [partition, offsets[index]])
    expect(sent.sort(([a], [b]) => a - b)).toEqual([
      [0, '100'],
      [1, '120'],
    ])
    expect(offsetCommit).not.toHaveBeenCalled()
  })

  test('a queued seek wins over the validation outcome, and a partition carrying one is not validated', async () => {
    const { group, requests, offsetManager } = await createGroup({
      validationScenario: 'truncated',
    })
    group.seek({ topic: TOPIC, partition: 0, offset: '500' })

    await group.fetch(NODE_ID)

    expect(validationCount(requests)).toEqual(0)
    expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('500')
  })

  test('a seek queued while validation was awaiting keeps the partition out of the next scan', async () => {
    // The narrow window the exclusion exists for: `seekOffsets()` popped this round's seeks
    // already, so the only entry the scan can find is one queued after that.
    const { group, requests } = await createGroup({ validationScenario: 'truncated' })
    group.seek({ topic: TOPIC, partition: 0, offset: '500' })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    expect(validationCount(requests)).toEqual(0)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
  })

  test('a paused partition is validated, may be repositioned, and stays paused', async () => {
    const { group, offsetManager } = await createGroup({ validationScenario: 'truncated' })
    group.pause([{ topic: TOPIC, partitions: [0] }])

    await group.fetch(NODE_ID)

    expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('100')
    expect(group.isPaused(TOPIC, 0)).toBe(true)
  })

  test('a retry is narrowed to the partitions that asked for one', async () => {
    const { group, validationRequests, setValidationResponse } = await createGroup({
      partitions: [0, 1],
    })

    setValidationResponse((partitions) =>
      offsetForLeaderEpochResponse(
        partitions.map((partition) => ({
          partition,
          errorCode: partition === 0 && validationRequests().length < 3 ? 6 : 0,
        }))
      )
    )

    await group.fetch(NODE_ID)

    expect(
      validationRequests().map(({ topics }) =>
        topics[0].partitions.map(({ partition }) => partition)
      )
    ).toEqual([[0, 1], [0], [0]])
  })

  test('a partition another fetcher is validating is not in this round request', async () => {
    // Two fetchers can compute the leader map at different moments and both claim a partition, so
    // a partition can be awaiting a reply this fetch round never asked for. That is the state
    // recorded here, as the other fetcher's request records it: a single-fetcher round cannot
    // produce it, because the gate blocks first.
    const { group, setResponse, fetchRequestPartitions } = await createGroup({
      partitions: [0, 1],
    })
    group.positionValidator.request(TOPIC, 0, {
      offset: '10',
      trackedEpoch: 4,
      currentLeaderEpoch: 5,
    })
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(true)
    // A broker answers only the partitions a full request carried.
    setResponse(fetchResponse([{ partition: 1, errorCode: 0 }]))

    await group.fetch(NODE_ID)

    expect(fetchRequestPartitions()).toEqual([1])
  })

  test('a fetched partition that entered validation meanwhile is dropped, not delivered', async () => {
    const { group, setResponse } = await createGroup({ committedEpoch: -1 })
    let awaiting = false
    jest.spyOn(group.positionValidator, 'isAwaiting').mockImplementation(() => awaiting)

    // The body is written after the request went out, which is the only window in which a
    // partition can enter validation between its own request and its own response.
    setResponse(() => {
      awaiting = true
      return fetchResponse([{ partition: 0, errorCode: 0, records: true }])
    })

    expect(await group.fetch(NODE_ID)).toHaveLength(0)
  })

  test('a rebalance leaves every partition of the new assignment unvalidated', async () => {
    const { group, sync } = await createGroup()
    await group.fetch(NODE_ID)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toEqual(5)

    await sync()

    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
    expect(group.consecutiveFetchErrors.size).toEqual(0)
    expect(group.validationUnusableLogged.size).toEqual(0)
  })

  test('a rebalance while a reply is in flight makes that reply a no-op', async () => {
    const { group, offsetManager, setValidationResponse } = await createGroup({
      validationScenario: 'truncated',
    })

    setValidationResponse((partitions) => {
      group.positionValidator.clear() // what applyRebalanceResult does when the group re-syncs
      return offsetForLeaderEpochResponse(
        partitions.map((partition) => ({ partition, endOffset: '100' }))
      )
    })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    expect(offsetManager.nextOffset(TOPIC, 0).toString()).toEqual('120')
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
  })

  test('a validation entry does not survive a topic invalidation', async () => {
    const { group } = await createGroup()
    await group.fetch(NODE_ID)

    group.invalidateTopic(TOPIC)

    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
  })

  test('an unknown tracked epoch or an unknown leader epoch sends no request', async () => {
    for (const state of [
      { committedEpoch: -1, leaderEpoch: 5 },
      { committedEpoch: 4, leaderEpoch: -1 },
    ]) {
      const { group, requests } = await createGroup(state)

      await group.fetch(NODE_ID)

      expect(validationCount(requests)).toEqual(0)
      expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    }
  })

  describe('a partition with no committed offset', () => {
    /** The resolved offsets of the topic, including any key holding no value. */
    const resolvedKeys = (offsetManager) => Object.keys(offsetManager.resolvedOffsets[TOPIC])

    test('is not read by validation, so nothing it touches can hold an offset that is not one', async () => {
      const { group, offsetManager } = await createGroup()
      // What a concurrent OffsetOutOfRange recovery does to a partition mid-round.
      offsetManager.clearOffsets({ topic: TOPIC, partition: 0 })
      const nextOffset = jest.spyOn(offsetManager, 'nextOffset')

      await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

      expect(nextOffset).not.toHaveBeenCalled()
      expect(resolvedKeys(offsetManager)).toEqual([])
      expect(() => offsetManager.countResolvedOffsets()).not.toThrow()
      expect(() => offsetManager.uncommittedOffsets()).not.toThrow()
    })

    test('is not read when it loses its offset while its validation reply is in flight', async () => {
      const harness = await createGroup()
      const nextOffset = jest.spyOn(harness.offsetManager, 'nextOffset')
      let readsBeforeTheClear

      harness.setValidationResponse((partitions) => {
        harness.offsetManager.clearOffsets({ topic: TOPIC, partition: 0 })
        readsBeforeTheClear = nextOffset.mock.calls.length
        return offsetForLeaderEpochResponse(
          partitions.map((partition) => ({ partition, endOffset: '20' }))
        )
      })

      await harness.group.fetch(NODE_ID)

      // The reply lands after the clear, and applying it must not read the position back.
      expect(nextOffset.mock.calls.length).toEqual(readsBeforeTheClear)
      expect(resolvedKeys(harness.offsetManager)).toEqual([])
      // Both walk the resolved offsets, and both are on the auto-commit path.
      expect(() => harness.offsetManager.countResolvedOffsets()).not.toThrow()
      expect(() => harness.offsetManager.uncommittedOffsets()).not.toThrow()
    })
  })

  test('a round that finishes after a rebalance leaves the new assignment alone', async () => {
    const harness = await createGroup()
    const validator = harness.group.positionValidator

    harness.setValidationResponse((partitions) => {
      // The rebalance runs while this request is in flight, and the fetcher that owns the
      // partition in the new assignment puts it back into validation against the new epoch.
      validator.clear()
      validator.request(TOPIC, 0, { offset: '10', trackedEpoch: 4, currentLeaderEpoch: 9 })
      return offsetForLeaderEpochResponse(
        partitions.map((partition) => ({ partition, endOffset: '20' }))
      )
    })

    await harness.group.fetch(NODE_ID)

    // The old round's sweep must not answer for the new one: its epoch was never checked.
    expect(validator.isAwaiting(TOPIC, 0)).toBe(true)
    expect(validator.validatedAgainst(TOPIC, 0)).toBeUndefined()
  })

  test('a round whose partitions are already validated reads no offset and asks nothing', async () => {
    const { group, offsetManager } = await createGroup()
    await group.fetch(NODE_ID)

    const request = jest.spyOn(group.positionValidator, 'request')
    const nextOffset = jest.spyOn(offsetManager, 'nextOffset')

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    expect(request).not.toHaveBeenCalled()
    expect(nextOffset).not.toHaveBeenCalled()
  })
})

/**
 * Spies on every offset manager path that writes an OffsetCommit for a single cell.
 * @param {import('../offsetManager')} offsetManager
 * @returns {jest.SpyInstance[]}
 */
const commitPaths = (offsetManager) =>
  ['setDefaultOffset', 'commitAndClear', 'commitSeek', 'publishSeek'].map((name) =>
    jest.spyOn(offsetManager, name)
  )

/**
 * The harness with an undefined validation answer, a coordinator that still holds the committed
 * offset 120 with epoch 4, and a ListOffsets that answers 150 for every partition.
 * @param {object} [options] over `createGroup`
 * @returns {Promise<object>} the harness plus `events`, the LOG_TRUNCATION payloads
 */
const resetHarness = async (options = {}) => {
  const harness = await createGroup({ validationScenario: 'reset', ...options })
  const events = []
  harness.group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
  harness.cluster.fetchTopicsOffset = jest.fn(async (requests) =>
    requests.map(({ topic, partitions }) => ({
      topic,
      partitions: partitions.map(({ partition }) => ({ partition, offset: '150' })),
    }))
  )
  jest.spyOn(harness.broker, 'offsetFetch').mockResolvedValue({
    responses: [
      {
        topic: TOPIC,
        partitions: [{ partition: 0, offset: '120', committedLeaderEpoch: 4, metadata: '' }],
      },
    ],
  })
  return { ...harness, events }
}

describe('Consumer > validation outcome publication', () => {
  test('a rewind writes no OffsetCommit frame, and the next auto-commit writes the divergence point with the leader epoch', async () => {
    const { group, offsetManager, offsetCommit, setValidationResponse } = await createGroup({
      position: '120',
      autoCommit: true,
    })
    // The leader holds epoch 3 from offset 0 and epoch 5 from offset 100, so the consumed epoch 4
    // ends at 100, answered with the epoch 3 that precedes it.
    setValidationResponse(
      scriptedEpochLog({
        epochs: [
          [3, 0],
          [5, 100],
        ],
        logEnd: 150,
      }).answer
    )
    const paths = commitPaths(offsetManager)

    await group.fetch(NODE_ID)

    expect(offsetCommit).not.toHaveBeenCalled()
    for (const path of paths) expect(path).not.toHaveBeenCalled()
    expect(offsetManager.positionOf(TOPIC, 0)).toEqual('100')
    expect(offsetManager.lastConsumedEpoch(TOPIC, 0)).toEqual(3)

    await offsetManager.commitOffsets({}, { auto: true })

    expect(offsetCommit).toHaveBeenCalledTimes(1)
    expect(offsetCommit.mock.calls[0][0].topics).toEqual([
      { topic: TOPIC, partitions: [{ partition: '0', offset: '100', leaderEpoch: 3 }] },
    ])
  })

  test('a failed sibling row validates neither itself nor a partition whose rewind was refused', async () => {
    const events = []
    const { group, offsetManager, setValidationResponse } = await createGroup({
      validationScenario: 'truncated',
      partitions: [0, 1],
    })
    group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
    setValidationResponse((partitions) => {
      // Partition 0 is reset or sought while the answer is on its way, so its rewind is refused;
      // partition 1 is answered TOPIC_AUTHORIZATION_FAILED.
      group.markChanged(TOPIC, 0)
      return offsetForLeaderEpochResponse(
        partitions.map((partition) =>
          partition === 0 ? { partition, endOffset: '100' } : { partition, errorCode: 29 }
        )
      )
    })

    await group.validatePositions([{ topic: TOPIC, partitions: [0, 1] }])

    expect(events).toEqual([])
    expect(offsetManager.positionOf(TOPIC, 0)).toEqual('120')
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
    expect(group.positionValidator.isAwaiting(TOPIC, 1)).toBe(true)
  })

  test('a Fetch built by a second node in the same turn as the answer uses the rewound position', async () => {
    const { group } = await createGroup({ validationScenario: 'truncated', autoCommit: true })
    const validator = group.positionValidator
    const complete = validator.complete.bind(validator)
    let built
    jest.spyOn(validator, 'complete').mockImplementation((...args) => {
      const outcome = complete(...args)
      Promise.resolve().then(() => {
        built = group.buildFetchRequests([{ topic: TOPIC, partitions: [0] }])
      })
      return outcome
    })

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    expect(built).toEqual([
      { topic: TOPIC, partitions: [expect.objectContaining({ partition: 0, fetchOffset: '100' })] },
    ])
  })

  test('an undefined answer under latest installs a local reset: no OffsetCommit frame, a ListOffsets in the next preparation, the next Fetch frame at the reset offset, and one LOG_TRUNCATION with divergingOffset null', async () => {
    const { group, cluster, offsetManager, offsetCommit, fetchRequestOffsets, events } =
      await resetHarness()
    const paths = commitPaths(offsetManager)

    await group.fetch(NODE_ID)

    expect(cluster.fetchTopicsOffset).not.toHaveBeenCalled()
    expect(offsetCommit).not.toHaveBeenCalled()
    expect(events).toEqual([
      { topic: TOPIC, partition: 0, offset: '120', divergingOffset: null, leaderEpoch: -1 },
    ])

    await group.fetch(NODE_ID)

    expect(cluster.fetchTopicsOffset).toHaveBeenCalledTimes(1)
    expect(cluster.fetchTopicsOffset.mock.calls[0][0]).toEqual([
      { topic: TOPIC, partitions: [{ partition: 0 }], fromBeginning: false },
    ])
    expect(fetchRequestOffsets()).toEqual(['150'])
    expect(offsetCommit).not.toHaveBeenCalled()
    for (const path of paths) expect(path).not.toHaveBeenCalled()
    expect(events).toHaveLength(1)
  })

  test('an idle reset with no later record leaves nothing for the next commit to write', async () => {
    const { group, offsetManager, offsetCommit, fetchRequestOffsets } = await resetHarness({
      autoCommit: true,
    })

    await group.fetch(NODE_ID)
    await group.fetch(NODE_ID)
    expect(fetchRequestOffsets()).toEqual(['150'])

    expect(offsetManager.uncommittedOffsets().topics).toEqual([])
    await offsetManager.commitOffsets({}, { auto: true })
    expect(offsetCommit).not.toHaveBeenCalled()
  })

  test('an undefined answer under a by_duration policy resolves the policy timestamp in the next preparation and commits nothing', async () => {
    const { group, cluster, offsetManager, offsetCommit, fetchRequestOffsets } = await resetHarness(
      { autoCommit: true }
    )
    const policy = { resetPolicy: { kind: 'by_duration', durationMs: 60000 } }
    group.topicConfigurations[TOPIC] = policy
    offsetManager.topicConfigurations[TOPIC] = policy

    await group.fetch(NODE_ID)

    expect(cluster.fetchTopicsOffset).not.toHaveBeenCalled()
    expect(offsetCommit).not.toHaveBeenCalled()

    await group.fetch(NODE_ID)

    expect(cluster.fetchTopicsOffset.mock.calls[0][0]).toEqual([
      {
        topic: TOPIC,
        partitions: [{ partition: 0, timestamp: expect.any(Number) }],
        fromBeginning: false,
      },
    ])
    expect(fetchRequestOffsets()).toEqual(['150'])
    expect(offsetCommit).not.toHaveBeenCalled()
  })

  test('a LOG_TRUNCATION listener sees the rewound position and its fence, and a seek it makes replaces the rewound position', async () => {
    const { group, offsetManager, fetchRequestOffsets } = await createGroup({
      validationScenario: 'truncated',
    })
    const clock = group.acquireClock
    const seen = []
    group.instrumentationEmitter.addListener(LOG_TRUNCATION, () => {
      seen.push({
        position: offsetManager.positionOf(TOPIC, 0),
        epoch: offsetManager.lastConsumedEpoch(TOPIC, 0),
        sought: group.acquired.get(`${TOPIC}|0`).soughtAt > clock,
        validated: group.positionValidator.validatedAgainst(TOPIC, 0),
      })
      group.seek({ topic: TOPIC, partition: 0, offset: '500' })
    })

    await group.fetch(NODE_ID)

    expect(seen).toEqual([{ position: '100', epoch: 4, sought: true, validated: 5 }])

    await group.fetch(NODE_ID)

    expect(fetchRequestOffsets()).toEqual(['500'])
    expect(seen).toHaveLength(1)
  })
})

describe('Consumer > a partition whose position check fails', () => {
  /** Every fetched partition with its offset, over all Fetch frames written so far. */
  const fetched = ({ fetchFrames }) =>
    fetchFrames().flatMap(({ topics }) =>
      topics.flatMap(({ partitions }) =>
        partitions.map(({ partition, fetchOffset }) => [partition, fetchOffset])
      )
    )

  const emptyResponse = (partition) => fetchResponse([{ partition, errorCode: 0 }])

  test.each([
    ['error code 6', (partition) => ({ partition, errorCode: 6 })],
    ['error code 29', (partition) => ({ partition, errorCode: 29 })],
    ['error code -1', (partition) => ({ partition, errorCode: -1 })],
    ['an answer without it', () => null],
    ['an unexpected failure', () => new TypeError('answer is not a function')],
  ])(
    'after %s it is not fetched while the other partitions are, and is rewound once its leader answers',
    async (_name, answerFor) => {
      const events = []
      const harness = await createGroup({
        position: '120',
        partitions: [0, 1],
        partitionLeaders: { 0: 0, 1: 1 },
      })
      const { group, setResponse, setValidationResponse } = harness
      group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => events.push(e.payload))
      let answered = false
      setValidationResponse(([partition]) => {
        if (partition === 1) {
          return offsetForLeaderEpochResponse([{ partition, endOffset: '200' }])
        }
        if (answered) return offsetForLeaderEpochResponse([{ partition, endOffset: '100' }])
        const row = answerFor(partition)
        if (row instanceof Error) throw row
        return offsetForLeaderEpochResponse(row ? [row] : [])
      })

      await group.fetch(0)
      setResponse(emptyResponse(1))
      await group.fetch(1)
      expect(fetched(harness)).toEqual([[1, '120']])
      expect(events).toEqual([])

      answered = true
      while (group.positionValidator.isAwaiting(TOPIC, 0)) await sleep(20)
      setResponse(emptyResponse(0))
      await group.fetch(0)

      expect(fetched(harness)).toEqual([
        [1, '120'],
        [0, '100'],
      ])
      expect(events).toEqual([
        { topic: TOPIC, partition: 0, offset: '120', divergingOffset: '100', leaderEpoch: 4 },
      ])
    }
  )

  test('a check answered with an unexpected code does not end the checks of the other partitions', async () => {
    const harness = await createGroup({ position: '120', partitions: [0, 1] })
    const { group, cluster, offsetManager, setResponse, setValidationResponse } = harness
    let end = '200'
    setValidationResponse((partitions) =>
      offsetForLeaderEpochResponse(
        partitions.map((partition) =>
          partition === 0 ? { partition, errorCode: -1 } : { partition, endOffset: end }
        )
      )
    )
    setResponse(emptyResponse(1))
    await group.fetch(NODE_ID)

    end = '100'
    cluster.leaderEpoch = () => 6
    await group.fetch(NODE_ID)

    expect(offsetManager.positionOf(TOPIC, 1)).toEqual('100')
    expect(fetched(harness)).toEqual([
      [1, '120'],
      [1, '100'],
    ])
  })

  test('a login the leader refuses fails the round, as it fails a Fetch', async () => {
    const { group, cluster, requests } = await createGroup()
    const refused = new KafkaJSSASLAuthenticationError('refused')
    cluster.findBroker = async () => {
      throw refused
    }

    await expect(group.fetch(NODE_ID)).rejects.toBe(refused)
    expect(apiKeysOf(requests)).not.toContain(apiKeys.Fetch)
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
  })

  test('a login the leader refuses after the round went on fails the next round', async () => {
    const { group, cluster } = await createGroup()
    const refused = new KafkaJSSASLAuthenticationError('refused')
    const { findBroker } = cluster
    let failure = new Error('connection lost')
    cluster.findBroker = async () => {
      throw failure
    }
    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])
    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(true)

    failure = refused
    while (group.positionValidator.isAwaiting(TOPIC, 0)) await sleep(10)
    cluster.findBroker = findBroker

    await expect(group.fetch(NODE_ID)).rejects.toBe(refused)
    await expect(group.fetch(NODE_ID)).resolves.toHaveLength(1)
  })

  test('a partition answered after the round went on is read while its sibling still waits', async () => {
    const { group, setValidationResponse, setResponse, fetchRequestPartitions } = await createGroup(
      { partitions: [0, 1] }
    )
    let failing = [0, 1]
    setValidationResponse((partitions) =>
      offsetForLeaderEpochResponse(
        partitions.map((partition) => ({
          partition,
          errorCode: failing.includes(partition) ? 6 : 0,
        }))
      )
    )
    const routingChanged = jest.spyOn(group, 'routingChanged')
    await group.validatePositions([{ topic: TOPIC, partitions: [0, 1] }])

    failing = [1]
    while (group.positionValidator.isAwaiting(TOPIC, 0)) await sleep(10)
    expect(routingChanged).toHaveBeenCalled()
    setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))

    await expect(group.fetch(NODE_ID)).resolves.toHaveLength(1)
    expect(fetchRequestPartitions()).toEqual([0])
    expect(group.positionValidator.isAwaiting(TOPIC, 1)).toBe(true)
  })

  test('a position that moved while a leader without the check was looked up is examined again', async () => {
    const { group, cluster, offsetManager } = await createGroup({
      validationScenario: 'unsupported-api',
    })
    const { findBroker } = cluster
    cluster.findBroker = async (options) => {
      offsetManager.resolveOffset({ topic: TOPIC, partition: 0, offset: '10' })
      return findBroker(options)
    }

    await group.validatePositions([{ topic: TOPIC, partitions: [0] }])

    expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    expect(group.positionValidator.validatedAgainst(TOPIC, 0)).toBeUndefined()
  })

  describe('reports', () => {
    beforeEach(() => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
    })
    afterEach(() => jest.useRealTimers())

    /** A group whose leader does not answer, with its first round gone on, and what it reported. */
    const silent = async () => {
      const harness = await createGroup({ partitions: [0, 1] })
      const answer = withheldAnswer()
      harness.setValidationResponse(() => answer.promise)
      const events = []
      harness.group.instrumentationEmitter.addListener(POSITION_CHECK_DELAYED, ({ payload }) =>
        events.push(payload)
      )
      const warn = jest.spyOn(harness.logger, 'warn')
      const round = harness.group.validatePositions([{ topic: TOPIC, partitions: [0, 1] }])
      await jest.advanceTimersByTimeAsync(1000)
      await round
      return { ...harness, answer, events, warn }
    }
    const immediate = () => new Promise((resolve) => setImmediate(resolve))

    test('a leader that never answers after 5 seconds and then every minute, until it answers', async () => {
      const { group, answer, events, warn } = await silent()
      await jest.advanceTimersByTimeAsync(3999)
      expect(events).toEqual([])

      await jest.advanceTimersByTimeAsync(1)
      expect(events).toEqual([
        {
          groupId: 'test-group',
          memberId: null,
          nodeId: NODE_ID,
          partitions: [{ topic: TOPIC, partitions: [0, 1] }],
          waitedMs: 5000,
          error: null,
        },
      ])
      await jest.advanceTimersByTimeAsync(60000)
      expect(events.map(({ waitedMs }) => waitedMs)).toEqual([5000, 65000])
      expect(warn).toHaveBeenCalledTimes(2)

      const routing = group.routingVersion
      answer.resolve(
        offsetForLeaderEpochResponse([
          { partition: 0, endOffset: '20' },
          { partition: 1, endOffset: '20' },
        ])
      )
      while (group.positionValidator.isAwaiting(TOPIC, 0)) await immediate()
      await immediate()
      expect(group.routingVersion).toBeGreaterThan(routing)
      expect(jest.getTimerCount()).toBe(0)
      await jest.advanceTimersByTimeAsync(600000)
      expect(events).toHaveLength(2)
    })

    test('the original wait after a leader change and a rebalance at the same position', async () => {
      const { group, answer, events, installRouting, sync } = await silent()
      const check = async () => {
        const round = group.validatePositions([{ topic: TOPIC, partitions: [0] }])
        await jest.advanceTimersByTimeAsync(1000)
        await round
        expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(true)
      }
      installRouting({ 0: 1 })
      await check()
      await sync()
      group.offsetManager.committedOffsets()[TOPIC][0] = '10'
      group.offsetManager.resolvedEpochs[TOPIC][0] = 4
      await check()
      await jest.advanceTimersByTimeAsync(2000)
      expect(events.map(({ waitedMs }) => waitedMs)).toEqual([5000])
      installRouting({ 0: NODE_ID })
      await check()
      await jest.advanceTimersByTimeAsync(59000)
      expect(events.map(({ waitedMs }) => waitedMs)).toEqual([5000, 65000])
      answer.resolve(offsetForLeaderEpochResponse([{ partition: 0, endOffset: '20' }]))
      await immediate()
      expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
    })

    test('a new position on the same leader gets its own five seconds', async () => {
      const { group, answer, events, installRouting, offsetManager } = await silent()
      installRouting()
      offsetManager.resolveOffset({ topic: TOPIC, partition: 1, offset: '11', leaderEpoch: 4 })
      const round = group.validatePositions([{ topic: TOPIC, partitions: [0, 1] }])
      await jest.advanceTimersByTimeAsync(5000)
      await round
      expect(
        events.map(({ partitions, waitedMs }) => [partitions[0].partitions, waitedMs])
      ).toEqual([
        [[0], 5000],
        [[1], 5000],
      ])
      answer.resolve(
        offsetForLeaderEpochResponse([
          { partition: 0, endOffset: '20' },
          { partition: 1, endOffset: '20' },
        ])
      )
      await immediate()
      expect(group.positionValidator.waits.size).toBe(0)
    })

    test('a pause and a seek made during the wait survive a late rewind', async () => {
      const { group, answer, events, offsetManager } = await silent()
      group.pause([{ topic: TOPIC, partitions: [0] }])
      group.seek({ topic: TOPIC, partition: 1, offset: '50' })
      answer.resolve(
        offsetForLeaderEpochResponse([
          { partition: 0, endOffset: '3' },
          { partition: 1, endOffset: '3' },
        ])
      )
      await immediate()
      expect(group.isPaused(TOPIC, 0)).toBe(true)
      expect(offsetManager.positionOf(TOPIC, 0)).toBe('3')
      expect(offsetManager.positionOf(TOPIC, 1)).toBe('10')
      expect(group.seekOffset.has(TOPIC, 1)).toBe(true)
      await jest.advanceTimersByTimeAsync(5000)
      expect(events).toEqual([])
    })

    test('a fresh five seconds after an eager handoff and reacquisition', async () => {
      const { group, answer, events } = await silent()
      group.partitionsPerSubscribedTopic = group.generatePartitionsPerSubscribedTopic()
      const assign = async (partitions) => {
        group.forgetOwnedPartitions()
        await group.applyRebalanceResult({ assignment: { [TOPIC]: partitions } })
        for (const partition of partitions) {
          group.offsetManager.committedOffsets()[TOPIC][partition] = '10'
          group.offsetManager.resolvedEpochs[TOPIC][partition] = 4
        }
        const round = group.validatePositions([{ topic: TOPIC, partitions }])
        await jest.advanceTimersByTimeAsync(1000)
        await round
      }
      await assign([0])
      await jest.advanceTimersByTimeAsync(4000)
      await assign([0, 1])
      await jest.advanceTimersByTimeAsync(3999)
      expect(events.map(({ partitions }) => partitions[0].partitions)).toEqual([[0]])
      await jest.advanceTimersByTimeAsync(1)
      expect(events.map(({ partitions }) => partitions[0].partitions)).toEqual([[0], [1]])
      expect(events.map(({ waitedMs }) => waitedMs)).toEqual([5000, 5000])
      answer.resolve(
        offsetForLeaderEpochResponse([
          { partition: 0, endOffset: '20' },
          { partition: 1, endOffset: '20' },
        ])
      )
      await immediate()
      expect(group.positionValidator.waits.size).toBe(0)
    })

    test('nothing after a stop, which ends the check at once', async () => {
      const { group, teardown, events, validationRequests } = await silent()

      group.idleWait.dispose()
      await immediate()

      expect(group.positionValidator.isAwaiting(TOPIC, 0)).toBe(false)
      expect(jest.getTimerCount()).toBe(0)
      await jest.advanceTimersByTimeAsync(600000)
      expect(events).toEqual([])
      expect(validationRequests()).toHaveLength(1)
      await teardown()
    })
  })
})
