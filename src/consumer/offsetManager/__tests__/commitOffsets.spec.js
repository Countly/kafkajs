const OffsetManager = require('../index')
const InstrumentationEventEmitter = require('../../../instrumentation/emitter')
const { createErrorFromCode } = require('../../../protocol/error')
const {
  KafkaJSDeliveryTimeout,
  KafkaJSNumberOfRetriesExceeded,
  LOOKUP_OUTCOMES,
  lookupOutcomeOf,
  markLookupOutcome,
} = require('../../../errors')
const Long = require('../../../utils/long')
const {
  events: { COMMIT_OFFSETS },
} = require('../../instrumentationEvents')
const { ON_WRITE, ON_DECODED } = require('../../../broker/privateOptions')
const { withCoordinatorLeases } = require('../../../../testHelpers/coordinatorLeases')
const NOT_COORDINATOR_FOR_GROUP_CODE = 16

describe('Consumer > OffsetMananger > commitOffsets', () => {
  let offsetManager,
    topic1,
    topic2,
    memberAssignment,
    mockCluster,
    mockCoordinator,
    groupId,
    generationId,
    memberId

  beforeEach(() => {
    topic1 = 'topic-1'
    topic2 = 'topic-2'
    groupId = 'groupId'
    generationId = 'generationId'
    memberId = 'memberId'

    memberAssignment = {
      [topic1]: [0, 1],
      [topic2]: [0, 1, 2, 3],
    }

    mockCoordinator = {
      offsetCommit: jest.fn(),
    }

    mockCluster = withCoordinatorLeases({
      committedOffsets: jest.fn(() => ({})),
      refreshMetadata: jest.fn(() => ({})),
      topicId: jest.fn(),
      findGroupCoordinator: jest.fn(async () => mockCoordinator),
    })

    offsetManager = new OffsetManager({
      cluster: mockCluster,
      memberAssignment,
      groupId,
      generationId,
      memberId,
      instrumentationEmitter: new InstrumentationEventEmitter(),
    })
  })

  it('commits all the resolved offsets that have not already been committed', async () => {
    const defaultOffsetInt = 2

    Object.keys(memberAssignment).forEach((topic) => {
      memberAssignment[topic].forEach((partition) => {
        offsetManager.resolveOffset({ topic, partition, offset: defaultOffsetInt.toString() })
      })
    })

    const defaultResolvedOffsetInt = defaultOffsetInt + 1
    const defaultResolvedOffsetStr = defaultResolvedOffsetInt.toString()

    // If committed offset equal to resolved offset, then partition is marked as committed
    offsetManager.committedOffsets()[topic2][0] = defaultResolvedOffsetInt.toString() // "committed"

    await offsetManager.commitOffsets()

    expect(mockCoordinator.offsetCommit).toHaveBeenCalledWith({
      groupId,
      memberId,
      groupGenerationId: generationId,
      groupInstanceId: null,
      topics: [
        {
          topic: topic1,
          partitions: [
            { partition: '0', offset: defaultResolvedOffsetStr, leaderEpoch: -1 },
            { partition: '1', offset: defaultResolvedOffsetStr, leaderEpoch: -1 },
          ],
        },
        {
          topic: topic2,
          partitions: [
            { partition: '1', offset: defaultResolvedOffsetStr, leaderEpoch: -1 },
            { partition: '2', offset: defaultResolvedOffsetStr, leaderEpoch: -1 },
            { partition: '3', offset: defaultResolvedOffsetStr, leaderEpoch: -1 },
          ],
        },
      ],
    })

    expect(offsetManager.committedOffsets()).toEqual({
      'topic-1': {
        0: defaultResolvedOffsetStr,
        1: defaultResolvedOffsetStr,
      },
      'topic-2': {
        0: defaultResolvedOffsetStr,
        1: defaultResolvedOffsetStr,
        2: defaultResolvedOffsetStr,
        3: defaultResolvedOffsetStr,
      },
    })
  })

  it('records the offsets it sent when a COMMIT_OFFSETS listener edits the reported Longs', async () => {
    const edits = [9n, 'not an offset']
    offsetManager.instrumentationEmitter.addListener(COMMIT_OFFSETS, ({ payload }) =>
      payload.topics[0].partitions.forEach((cell, i) => (cell.offset.value = edits[i]))
    )
    const partitions = [0, 1].map((partition) => ({ partition, offset: Long.fromValue(7) }))

    await offsetManager.commitOffsets({ topics: [{ topic: topic1, partitions }] })

    expect(offsetManager.committedOffsets()[topic1]).toEqual({ 0: '7', 1: '7' })
    expect(offsetManager.operations.openTickets).toEqual(0)
  })

  it('commits only the selected partitions and sends nothing when none of them is uncommitted', async () => {
    offsetManager.resolveOffset({ topic: topic1, partition: 0, offset: '2' })
    offsetManager.resolveOffset({ topic: topic2, partition: 0, offset: '2' })
    const partitions = [{ topic: topic1, partitions: [0] }]

    await offsetManager.commitOffsets({}, { partitions })
    await offsetManager.commitOffsets({}, { partitions })

    expect(mockCoordinator.offsetCommit).toHaveBeenCalledTimes(1)
    expect(mockCoordinator.offsetCommit.mock.calls[0][0].topics).toEqual([
      { topic: topic1, partitions: [{ partition: '0', offset: '3', leaderEpoch: -1 }] },
    ])
  })

  it('commits any provided offsets', async () => {
    const offset = '42'
    const offsets = { topics: [{ topic: topic1, partitions: [{ partition: '0', offset }] }] }
    await offsetManager.commitOffsets(offsets)

    expect(mockCoordinator.offsetCommit).toHaveBeenCalledWith({
      groupId,
      memberId,
      groupGenerationId: generationId,
      groupInstanceId: null,
      topics: [
        {
          topic: topic1,
          partitions: [{ partition: '0', offset }],
        },
      ],
    })
  })

  it('refreshes metadata on NOT_COORDINATOR_FOR_GROUP protocol error', async () => {
    mockCoordinator.offsetCommit.mockImplementation(() => {
      throw createErrorFromCode(NOT_COORDINATOR_FOR_GROUP_CODE)
    })

    const offset = Math.random().toString()
    const offsets = { topics: [{ topic: topic1, partitions: [{ partition: '0', offset }] }] }

    await expect(offsetManager.commitOffsets(offsets)).rejects.toThrow()
    expect(mockCluster.refreshMetadata).toHaveBeenCalled()
  })

  it.each([
    ['GROUP_COORDINATOR_NOT_AVAILABLE', 15],
    ['NOT_COORDINATOR_FOR_GROUP', 16],
  ])(
    're-discovers the coordinator on %s so the next commit targets the right broker',
    async (type, code) => {
      mockCoordinator.offsetCommit.mockImplementation(() => {
        throw createErrorFromCode(code)
      })

      const offsets = { topics: [{ topic: topic1, partitions: [{ partition: '0', offset: '1' }] }] }

      await expect(offsetManager.commitOffsets(offsets)).rejects.toThrow()
      expect(mockCluster.refreshMetadata).toHaveBeenCalled()
      expect(mockCluster.findGroupCoordinator).toHaveBeenCalledTimes(1)

      mockCoordinator.offsetCommit.mockReset()
      await offsetManager.commitOffsets(offsets)

      expect(mockCluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
      expect(mockCluster.findGroupCoordinator).toHaveBeenLastCalledWith(
        expect.objectContaining({ groupId })
      )
      expect(mockCoordinator.offsetCommit).toHaveBeenCalledTimes(1)
    }
  )

  it('propagates the original retriable error when re-discovery itself fails', async () => {
    const originalError = createErrorFromCode(NOT_COORDINATOR_FOR_GROUP_CODE)
    mockCoordinator.offsetCommit.mockImplementation(() => {
      throw originalError
    })
    mockCluster.findGroupCoordinator
      .mockResolvedValueOnce(mockCoordinator)
      .mockImplementation(() => {
        throw new KafkaJSNumberOfRetriesExceeded(new Error('exhausted'), {
          retryCount: 5,
          retryTime: 100,
        })
      })

    const offsets = { topics: [{ topic: topic1, partitions: [{ partition: '0', offset: '1' }] }] }

    // The retrier-wrapped findGroupCoordinator rejecting with a non-retriable
    // KafkaJSNumberOfRetriesExceeded must not replace the retriable original error -- the caller's
    // own retrier needs to see `originalError` to know it can retry the commit.
    await expect(offsetManager.commitOffsets(offsets)).rejects.toBe(originalError)
    expect(mockCluster.refreshMetadata).toHaveBeenCalled()
  })

  it.each([
    [
      'spent its retries on COORDINATOR_NOT_AVAILABLE answers',
      () =>
        markLookupOutcome(
          new KafkaJSNumberOfRetriesExceeded(createErrorFromCode(15), {
            retryCount: 5,
            retryTime: 100,
          }),
          LOOKUP_OUTCOMES.UNAVAILABLE
        ),
    ],
    [
      'reached retry.maxTotalTime on NOT_COORDINATOR answers',
      () =>
        markLookupOutcome(
          new KafkaJSDeliveryTimeout('Gave up', { cause: createErrorFromCode(16) }),
          LOOKUP_OUTCOMES.DEADLINE
        ),
    ],
  ])('does not run a second discovery when the commit lookup itself %s', async (_how, make) => {
    const ended = make()
    mockCluster.findGroupCoordinator.mockRejectedValue(ended)
    const offsets = { topics: [{ topic: topic1, partitions: [{ partition: '0', offset: '1' }] }] }

    const error = await offsetManager.commitOffsets(offsets).catch((e) => e)

    expect(typeof ended.code).toBe('number')
    expect(lookupOutcomeOf(error)).toBe(lookupOutcomeOf(ended))
    expect(mockCluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(mockCluster.refreshMetadata).not.toHaveBeenCalled()
    expect(mockCoordinator.offsetCommit).not.toHaveBeenCalled()
  })

  describe('with a caller guard', () => {
    let offsets

    beforeEach(() => {
      offsets = {
        topics: [
          {
            topic: topic1,
            partitions: [
              { partition: '0', offset: '3' },
              { partition: '1', offset: '3' },
            ],
          },
        ],
      }
    })

    /**
     * Hands the coordinator's decode observer a reply with the given partition answers for the
     * request's topic, as the connection does before it parses the reply.
     * @param {object} request the OffsetCommit request
     * @param {object} options the private options handed to `offsetCommit`
     * @param {{partition: number, errorCode: number}[]} partitions
     * @returns {void}
     */
    const decode = (request, options, partitions) =>
      options[ON_DECODED]({ responses: [{ topic: request.topics[0].topic, partitions }] })

    it('hands the coordinator an options object laid out as guard, write observer and decode observer', async () => {
      mockCoordinator.offsetCommit.mockImplementation(async (request, options) => {
        decode(request, options, [
          { partition: 0, errorCode: 0 },
          { partition: 1, errorCode: 0 },
        ])
        return {}
      })

      await offsetManager.commitOffsets(offsets, { guard: () => null })

      const options = mockCoordinator.offsetCommit.mock.calls[0][1]
      expect(Reflect.ownKeys(options)).toEqual(['guard', ON_WRITE, ON_DECODED])
      expect(options[ON_WRITE]).toBeUndefined()
      expect(options[ON_DECODED]).toEqual(expect.any(Function))
    })

    it('records the cell the decoded reply accepted and rejects with the error of the other', async () => {
      const illegalGeneration = createErrorFromCode(22)
      mockCoordinator.offsetCommit.mockImplementation(async (request, options) => {
        decode(request, options, [
          { partition: 0, errorCode: 0 },
          { partition: 1, errorCode: 22 },
        ])
        throw illegalGeneration
      })

      await expect(offsetManager.commitOffsets(offsets, { guard: () => null })).rejects.toBe(
        illegalGeneration
      )
      expect(offsetManager.committedOffsets()[topic1]).toEqual({ 0: '3' })
    })

    it('rejects with the guard refusal learned after the reply was decoded and records neither cell', async () => {
      const refusal = new Error('the batch no longer owns the commit')
      let refused = null
      mockCoordinator.offsetCommit.mockImplementation(async (request, options) => {
        decode(request, options, [
          { partition: 0, errorCode: 0 },
          { partition: 1, errorCode: 0 },
        ])
        refused = refusal
        throw options.guard()
      })

      await expect(offsetManager.commitOffsets(offsets, { guard: () => refused })).rejects.toBe(
        refusal
      )
      expect(offsetManager.committedOffsets()[topic1]?.[0]).toBeUndefined()
      expect(offsetManager.committedOffsets()[topic1]?.[1]).toBeUndefined()
    })
  })

  /**
   * Starts a default reset of topic-1[0] over a cached committed offset of 7 whose commit fails.
   * @param {boolean} written whether the commit reached the socket before it failed
   * @returns {Promise<void>} once the reset rejected with the commit's error
   */
  const failDefaultReset = async (written) => {
    const failure = createErrorFromCode(NOT_COORDINATOR_FOR_GROUP_CODE)
    mockCluster.defaultOffset = jest.fn(() => '-1')
    offsetManager.topicConfigurations = { [topic1]: { fromBeginning: false } }
    offsetManager.committedOffsets()[topic1] = { 0: '7' }
    mockCoordinator.offsetCommit.mockImplementation(async (request, options) => {
      if (written) options[ON_WRITE]()
      throw failure
    })
    await expect(offsetManager.setDefaultOffset({ topic: topic1, partition: 0 })).rejects.toBe(
      failure
    )
    expect(mockCoordinator.offsetCommit).toHaveBeenCalledTimes(1)
  }

  it('forgets the cached committed offset when a default reset commit was written and failed', async () => {
    await failDefaultReset(true)
    expect(offsetManager.committedOffsets()[topic1]).toEqual({})
  })

  it('keeps the cached committed offset when a default reset commit failed before it was written', async () => {
    await failDefaultReset(false)
    expect(offsetManager.committedOffsets()[topic1]).toEqual({ 0: '7' })
  })

  describe('a default reset commit that succeeds', () => {
    beforeEach(() => {
      mockCluster.defaultOffset = jest.fn(() => '-1')
      offsetManager.topicConfigurations = { [topic1]: { fromBeginning: false } }
      offsetManager.committedOffsets()[topic1] = { 0: '7' }
    })

    it('clears the cached offset and fences the partition without settling its reset', async () => {
      const apply = jest.spyOn(offsetManager.operations, 'apply')
      const fence = jest.spyOn(offsetManager.operations, 'fence')

      await offsetManager.setDefaultOffset({ topic: topic1, partition: 0 })

      expect(mockCoordinator.offsetCommit).toHaveBeenCalledTimes(1)
      expect(offsetManager.committedOffsets()[topic1]).toEqual({})
      expect(apply).not.toHaveBeenCalled()
      expect(fence).toHaveBeenCalledTimes(1)
      expect(fence).toHaveBeenCalledWith(expect.any(Object), topic1, 0)
    })

    it('leaves the cell and the settlement alone when a newer operation reached the partition while the commit was in flight', async () => {
      const apply = jest.spyOn(offsetManager.operations, 'apply')
      mockCoordinator.offsetCommit.mockImplementation(async (request, options) => {
        options[ON_WRITE]()
        const newer = offsetManager.operations.begin([{ topic: topic1, partition: 0 }], {
          mutation: true,
        })
        offsetManager.operations.fence(newer, topic1, 0)
      })

      await offsetManager.setDefaultOffset({ topic: topic1, partition: 0 })

      expect(mockCoordinator.offsetCommit).toHaveBeenCalledTimes(1)
      expect(offsetManager.committedOffsets()[topic1]).toEqual({ 0: '7' })
      expect(apply).not.toHaveBeenCalled()
    })
  })
})
