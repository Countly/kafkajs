const { KafkaJSPartialMessageError } = require('../../errors')
const encodeRows = require('./fixtures/encodeRows')
const { applyRows, ASSIGNER_NAME, GROUP_ID, TOPIC } = require('./fixtures/repeatedAssignmentApply')

const SESSIONS = [
  ['off', false],
  ['on', true],
]

/** @returns {number} negative, zero or positive, to sort partitions by value */
const byValue = (a, b) => a - b

/** @returns {number[]} the partitions that occur again after their first place */
const repeats = (partitions) => partitions.filter((p, index) => partitions.indexOf(p) !== index)

/** @returns {number[][]} an empty list for every request, which is what a clean run carries */
const none = (requests) => requests.map(() => [])

/**
 * What the group sent and applied for one assignment, checked the same way for every case:
 * the member took each partition once (as sorted by `SubscriptionState#assigned`), and no
 * Fetch or OffsetFetch request carried a partition twice.
 * @param {object} seen what `applyRows` returned
 * @param {number[]} applied the unique partitions of the topic the member should take
 * @param {boolean} fetchSessions whether incremental Fetch sessions were enabled
 * @returns {void}
 */
const expectAppliedOnce = (seen, applied, fetchSessions) => {
  const expected = [...applied].sort(byValue)
  expect(seen.crashes).toEqual([])
  expect(seen.joins).toHaveLength(1)
  expect(seen.joins[0].memberAssignment).toEqual({ [TOPIC]: expected })
  expect(seen.assigned).toHaveLength(1)
  expect(seen.assigned[0].flatMap(({ partitions }) => partitions)).toEqual(expected)
  expect(seen.fetchSessionEpochs[0]).toBe(fetchSessions ? 0 : -1)
  expect([...seen.fetches[0]].sort(byValue)).toEqual(expected)
  expect(seen.fetches.map(repeats)).toEqual(none(seen.fetches))
  expect([...seen.offsetFetches[0]].sort(byValue)).toEqual(expected)
  expect(seen.offsetFetches.map(repeats)).toEqual(none(seen.offsetFetches))
}

describe('Consumer > repeated assignment', () => {
  test.each(SESSIONS)(
    'a partition the assigner names twice is applied, fetched and offset-fetched once, and warned about once, with fetch sessions %s',
    async (_name, fetchSessions) => {
      const seen = await applyRows({
        rows: [{ topic: TOPIC, partitions: [2, 0, 2, 1, 0] }],
        fetchSessions,
      })

      expectAppliedOnce(seen, [2, 0, 1], fetchSessions)
      expect(seen.warnings).toHaveLength(1)
      expect(seen.warnings[0]).toMatchObject({
        message: expect.stringContaining('more than once'),
        groupId: GROUP_ID,
        memberId: 'member-1',
        generationId: 1,
        groupProtocol: ASSIGNER_NAME,
        repeatedPartitions: [{ topic: TOPIC, partitions: [2, 0] }],
        repeatedTopics: [],
      })
    }
  )

  test.each(SESSIONS)(
    'two rows of one topic from the assigner give the member the partitions of both rows, once each, with fetch sessions %s',
    async (_name, fetchSessions) => {
      const seen = await applyRows({
        rows: [
          { topic: TOPIC, partitions: [0] },
          { topic: TOPIC, partitions: [2, 1] },
        ],
        fetchSessions,
      })

      expectAppliedOnce(seen, [0, 2, 1], fetchSessions)
      expect(seen.warnings).toHaveLength(1)
      expect(seen.warnings[0]).toMatchObject({
        groupId: GROUP_ID,
        memberId: 'member-1',
        generationId: 1,
        groupProtocol: ASSIGNER_NAME,
        repeatedPartitions: [],
        repeatedTopics: [TOPIC],
      })
    }
  )

  test.each(SESSIONS)(
    'a partition named in two rows of one topic is applied once and the warning names the topic and the partition with fetch sessions %s',
    async (_name, fetchSessions) => {
      const seen = await applyRows({
        rows: [
          { topic: TOPIC, partitions: [0, 1] },
          { topic: TOPIC, partitions: [1, 2] },
        ],
        fetchSessions,
      })

      expectAppliedOnce(seen, [0, 1, 2], fetchSessions)
      expect(seen.warnings).toHaveLength(1)
      expect(seen.warnings[0]).toMatchObject({
        repeatedPartitions: [{ topic: TOPIC, partitions: [1] }],
        repeatedTopics: [TOPIC],
      })
    }
  )

  test.each(SESSIONS)(
    'an assignment that names each partition once is applied once and logs no warning with fetch sessions %s',
    async (_name, fetchSessions) => {
      const seen = await applyRows({
        rows: [{ topic: TOPIC, partitions: [2, 0, 1] }],
        fetchSessions,
      })

      expectAppliedOnce(seen, [2, 0, 1], fetchSessions)
      expect(seen.warnings).toEqual([])
    }
  )

  test.each([
    ['a compact null assignment', null],
    ['a one-byte assignment', Buffer.from([0])],
    ['a truncated assignment', Buffer.from('000100000001', 'hex')],
    ['a null topic list', Buffer.from('0001ffffffff00000000', 'hex')],
    ['a negative partition', encodeRows([{ topic: TOPIC, partitions: [-1] }])],
  ])(
    'a malformed SyncGroup answer (%s) is refused before installing assignment state and stops the consumer after the wait',
    async (_label, syncAssignment) => {
      const seen = await applyRows({
        rows: [{ topic: TOPIC, partitions: [0] }],
        fetchSessions: false,
        syncAssignment,
        maxPollInterval: 500,
      })

      expect(seen.joins).toEqual([])
      expect(seen.assigned).toEqual([])
      expect(seen.fetches).toEqual([])
      expect(seen.offsetFetches).toEqual([])
      expect(seen.warnings).toEqual([])
      expect(seen.crashes.length).toBeGreaterThan(0)
      expect(seen.crashes[0].error).toBeInstanceOf(KafkaJSPartialMessageError)
      expect(seen.crashes[0].error.retriable).toBe(false)
    }
  )
})
