const { Kafka } = require('../../..')
const apiKeys = require('../../protocol/requests/apiKeys')
const { requests, lookup } = require('../../protocol/requests')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const {
  KafkaJSInvariantViolation,
  KafkaJSDeleteGroupsError,
  KafkaJSAlterPartitionReassignmentsError,
  KafkaJSAggregateError,
} = require('../../errors')

/** One topic row per id; `code` per row, 0 when absent. */
const topicRows = (rows, extra = {}) =>
  rows.map(([topic, errorCode = 0]) => ({ topic, errorCode, errorMessage: null, ...extra }))

/** Partition rows grouped by topic, in the order the ids first name each topic. */
const byTopic = (rows, row) => {
  const topics = new Map()
  for (const [[topic, partition], errorCode = 0] of rows) {
    if (!topics.has(topic)) topics.set(topic, [])
    topics.get(topic).push(row(partition, errorCode))
  }
  return [...topics].map(([topic, partitions]) => ({ topic, partitions }))
}

/**
 * Each per-item mutation: the request it builds, the items it sends, one item it does not send,
 * and a decoded answer with one row per `[item, code]`.
 */
const CASES = [
  {
    api: 'CreateTopics',
    version: 7,
    args: {
      topics: [
        { topic: 'a', numPartitions: 1, replicationFactor: 1 },
        { topic: 'b', numPartitions: 1, replicationFactor: 1 },
      ],
    },
    sent: ['a', 'b'],
    foreign: 'c',
    answer: (rows) => ({ throttleTime: 0, topicErrors: topicRows(rows) }),
  },
  {
    api: 'CreatePartitions',
    version: 3,
    args: {
      topicPartitions: [
        { topic: 'a', count: 2 },
        { topic: 'b', count: 2 },
      ],
    },
    sent: ['a', 'b'],
    foreign: 'c',
    answer: (rows) => ({ throttleTime: 0, topicErrors: topicRows(rows) }),
  },
  {
    api: 'DeleteTopics',
    version: 6,
    args: { topics: ['a', 'b'] },
    sent: ['a', 'b'],
    foreign: 'c',
    answer: (rows) => ({ throttleTime: 0, topicErrors: topicRows(rows, { topicId: null }) }),
  },
  {
    api: 'DeleteRecords',
    version: 2,
    args: {
      topics: [
        {
          topic: 't',
          partitions: [
            { partition: 0, offset: '5' },
            { partition: 1, offset: '5' },
          ],
        },
      ],
    },
    sent: [
      ['t', 0],
      ['t', 1],
    ],
    foreign: ['t', 2],
    answer: (rows) => ({
      throttleTime: 0,
      topics: byTopic(rows, (partition, errorCode) => ({
        partition,
        lowWatermark: '5',
        errorCode,
      })),
    }),
  },
  {
    api: 'AlterPartitionReassignments',
    version: 1,
    args: {
      topics: [
        {
          topic: 't',
          partitionAssignment: [
            { partition: 0, replicas: [1] },
            { partition: 1, replicas: [1] },
          ],
        },
      ],
      allowReplicationFactorChange: true,
    },
    sent: [
      ['t', 0],
      ['t', 1],
    ],
    foreign: ['u', 0],
    answer: (rows) => ({
      throttleTime: 0,
      allowReplicationFactorChange: true,
      errorCode: 0,
      responses: byTopic(rows, (partition, errorCode) => ({ partition, errorCode })),
    }),
  },
  {
    api: 'DeleteGroups',
    version: 3,
    args: ['g', 'h'],
    sent: ['g', 'h'],
    foreign: 'x',
    answer: (rows) => ({
      throttleTime: 0,
      results: rows.map(([groupId, errorCode = 0]) => ({ groupId, errorCode, errorMessage: null })),
    }),
  },
  {
    api: 'IncrementalAlterConfigs',
    version: 1,
    args: {
      resources: [
        { type: 2, name: 'a', configEntries: [] },
        { type: 2, name: 'b', configEntries: [] },
      ],
      validateOnly: false,
    },
    sent: ['a', 'b'],
    foreign: 'c',
    answer: (rows) => ({
      throttleTime: 0,
      resources: rows.map(([resourceName, errorCode = 0]) => ({
        errorCode,
        errorMessage: null,
        resourceType: 2,
        resourceName,
      })),
    }),
  },
]

/** The production builder of `api` at one version, with its coverage wrapper. */
const build = ({ api, version, args }) =>
  lookup({ [apiKeys[api]]: { minVersion: version, maxVersion: version } })(
    apiKeys[api],
    requests[api]
  )(args)

/** @returns {Promise<object>} what the built request's parse makes of `data` */
const parsed = (testCase, data) => build(testCase).response.parse(data)

/**
 * Expects a coverage violation of one kind.
 * @param {Promise<unknown>} promise
 * @param {RegExp} kind the message of the violation: missing, repeated or foreign row
 * @returns {Promise<void>}
 */
const rejectsAs = async (promise, kind) => {
  const error = await promise.then(
    () => null,
    (reason) => reason
  )
  expect(error).toBeInstanceOf(KafkaJSInvariantViolation)
  expect(error.message).toMatch(kind)
}

const MISSING = /leaves a sent item unanswered/
const REPEATED = /answers an item twice/
const FOREIGN = /answers an item not sent/

describe('per-item mutation answers are checked for exact coverage', () => {
  describe.each(CASES)('$api', (testCase) => {
    const { sent, foreign, answer } = testCase
    const ok = (items) => items.map((item) => [item])

    test('an answer with one row per sent item parses as before', async () => {
      const data = answer(ok(sent))
      await expect(parsed(testCase, data)).resolves.toBe(data)
    })

    test('an answer that leaves a sent item out is rejected', async () => {
      await rejectsAs(parsed(testCase, answer(ok(sent.slice(1)))), MISSING)
    })

    test('an answer that repeats a sent item is rejected', async () => {
      await rejectsAs(parsed(testCase, answer(ok([...sent, sent[0]]))), REPEATED)
    })

    test('an answer with a row for an item not sent is rejected', async () => {
      await rejectsAs(parsed(testCase, answer(ok([...sent, foreign]))), FOREIGN)
    })
  })

  test('a failure row followed by a success row for the same resource never reads as success', async () => {
    const testCase = CASES.find(({ api }) => api === 'IncrementalAlterConfigs')
    const data = testCase.answer([['a', 40], ['a'], ['b']])
    await rejectsAs(parsed(testCase, data), REPEATED)
  })

  test('an empty CreateTopics topic list is not a success for the topics sent', async () => {
    const testCase = CASES.find(({ api }) => api === 'CreateTopics')
    await rejectsAs(parsed(testCase, testCase.answer([])), MISSING)
  })

  test('a covering answer with a failed row still throws the error of its version', async () => {
    const testCase = CASES.find(({ api }) => api === 'CreateTopics')
    await expect(parsed(testCase, testCase.answer([['a', 36], ['b']]))).rejects.toBeInstanceOf(
      KafkaJSAggregateError
    )
  })

  test('a reassignment refused as a whole keeps its own error, with no rows to check', async () => {
    const testCase = CASES.find(({ api }) => api === 'AlterPartitionReassignments')
    const data = { ...testCase.answer([]), errorCode: 41 }
    await expect(parsed(testCase, data)).rejects.toBeInstanceOf(
      KafkaJSAlterPartitionReassignmentsError
    )
  })

  test('a name sent twice is answered once', async () => {
    const testCase = {
      ...CASES.find(({ api }) => api === 'DeleteTopics'),
      args: { topics: ['a', 'a'] },
    }
    const data = testCase.answer([['a']])
    await expect(parsed(testCase, data)).resolves.toBe(data)
  })

  test('a topic id deletion is checked by id', async () => {
    const id = '00112233-4455-6677-8899-aabbccddeeff'
    const testCase = { api: 'DeleteTopics', version: 6, args: { topicIds: [id] } }
    const row = { topic: null, errorCode: 0, errorMessage: null }
    await expect(
      parsed(testCase, { throttleTime: 0, topicErrors: [{ ...row, topicId: id }] })
    ).resolves.toMatchObject({ topicErrors: [{ topicId: id }] })
    await rejectsAs(
      parsed(testCase, {
        throttleTime: 0,
        topicErrors: [{ ...row, topicId: '10112233-4455-6677-8899-aabbccddeeff' }],
      }),
      FOREIGN
    )
  })
})

/**
 * Lets fake time pass 1 ms at a time, with one real event-loop turn per step for the scripted
 * sockets, until `promise` settles or `limitMs` of fake time is spent.
 * @param {Promise<unknown>} promise
 * @param {number} [limitMs=2000]
 * @returns {Promise<void>}
 */
const untilSettled = async (promise, limitMs = 2000) => {
  const state = { settled: false }
  promise.then(
    () => (state.settled = true),
    () => (state.settled = true)
  )
  for (let spent = 0; !state.settled && spent < limitMs; spent += 1) {
    await new Promise(setImmediate)
    await jest.advanceTimersByTimeAsync(1)
  }
}

/** A DeleteGroups v3 row. */
const groupRow = (groupId, errorCode = 0) => ({ groupId, errorCode, errorMessage: null })

describe('deleteGroups over real brokers', () => {
  // The scripted sockets deliver a close through queueMicrotask, which must stay real.
  beforeEach(() =>
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
  )
  afterEach(() => jest.useRealTimers())

  /** An admin over one scripted node; a DeleteGroups not scheduled otherwise accepts every group. */
  const fixture = (retries = 1) => {
    const schedule = new Schedule()
    const scripted = createScriptedCluster({
      profile: 'destructiveAdmin',
      schedule,
      nodes: [{ id: 0, host: 'node0', port: 9092 }],
    })
    scripted.answer('DeleteGroups', (groupIds) => ({ results: groupIds.map((id) => groupRow(id)) }))
    const retry = { retries, initialRetryTime: 1, maxRetryTime: 1, factor: 0 }
    const admin = new Kafka(scripted.kafkaOptions({ retry })).admin()
    return { admin, schedule, scripted }
  }

  /** @returns {Promise<{ value?: any, error?: Error }>} the call's outcome once it settles */
  const settle = async (promise) => {
    const outcome = promise.then(
      (value) => ({ value }),
      (error) => ({ error })
    )
    await untilSettled(outcome)
    return outcome
  }

  const sent = (scripted, api) =>
    scripted
      .requests()
      .filter((frame) => frame.api === api)
      .map(({ fields }) => (api === 'DeleteGroups' ? fields : fields.coordinatorKeys))

  test('a group whose coordinator is loading is sent again to the same coordinator, and only it', async () => {
    const { admin, schedule, scripted } = fixture()
    schedule.once({ api: 'DeleteGroups' }, { results: [groupRow('g'), groupRow('h', 14)] })
    try {
      await admin.connect()
      const outcome = await settle(admin.deleteGroups(['g', 'h']))
      expect(outcome).toEqual({ value: [groupRow('g'), groupRow('h')] })
      expect(sent(scripted, 'DeleteGroups')).toEqual([['g', 'h'], ['h']])
      expect(sent(scripted, 'FindCoordinator').flat().sort()).toEqual(['g', 'h'])
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })

  test.each([15, 16])(
    'a group answered with coordinator code %i is final and never sent again',
    async (code) => {
      const { admin, schedule, scripted } = fixture()
      schedule.once({ api: 'DeleteGroups' }, { results: [groupRow('g'), groupRow('h', code)] })
      try {
        await admin.connect()
        const { error } = await settle(admin.deleteGroups(['g', 'h']))
        expect(error).toBeInstanceOf(KafkaJSDeleteGroupsError)
        expect(error.groups).toEqual([
          {
            groupId: 'h',
            errorCode: code,
            errorMessage: null,
            error: expect.objectContaining({ code }),
          },
        ])
        expect(sent(scripted, 'DeleteGroups')).toEqual([['g', 'h']])
        expect(sent(scripted, 'FindCoordinator').flat().sort()).toEqual(['g', 'h'])
      } finally {
        await admin.disconnect()
        scripted.assertClean()
      }
    }
  )

  test('a group id with a lone surrogate is sent again after a loading answer', async () => {
    const { admin, schedule, scripted } = fixture()
    schedule.once({ api: 'DeleteGroups' }, { results: [groupRow('�', 14)] })
    try {
      await admin.connect()
      const outcome = await settle(admin.deleteGroups(['\ud800']))
      expect(outcome).toEqual({ value: [groupRow('�')] })
      expect(sent(scripted, 'DeleteGroups')).toEqual([['�'], ['�']])
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })

  test('a group its coordinator keeps loading fails the call with its last row when retries run out', async () => {
    const { admin, scripted } = fixture()
    scripted.answer('DeleteGroups', (groupIds) => ({
      results: groupIds.map((id) => groupRow(id, id === 'h' ? 14 : 0)),
    }))
    try {
      await admin.connect()
      const { error } = await settle(admin.deleteGroups(['g', 'h']))
      expect(error).toBeInstanceOf(KafkaJSDeleteGroupsError)
      expect(error.groups).toEqual([
        {
          groupId: 'h',
          errorCode: 14,
          errorMessage: null,
          error: expect.objectContaining({ code: 14 }),
        },
      ])
      expect(sent(scripted, 'DeleteGroups')).toEqual([['g', 'h'], ['h']])
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })

  test('an answer that leaves a sent group out rejects and is never sent again', async () => {
    const { admin, schedule, scripted } = fixture()
    schedule.once({ api: 'DeleteGroups' }, { results: [groupRow('g')] })
    try {
      await admin.connect()
      const { error } = await settle(admin.deleteGroups(['g', 'h']))
      expect(error).toBeInstanceOf(KafkaJSInvariantViolation)
      expect(error.message).toMatch(MISSING)
      expect(sent(scripted, 'DeleteGroups')).toEqual([['g', 'h']])
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })

  test('a group id listed twice is sent once and has one row', async () => {
    const { admin, scripted } = fixture()
    try {
      await admin.connect()
      const outcome = await settle(admin.deleteGroups(['g', 'g']))
      expect(outcome).toEqual({ value: [groupRow('g')] })
      expect(sent(scripted, 'DeleteGroups')).toEqual([['g']])
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })
})

describe('incrementalAlterConfigs over real brokers', () => {
  beforeEach(() =>
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
  )
  afterEach(() => jest.useRealTimers())

  test('a failure row and a success row for the same resource reject the call', async () => {
    const schedule = new Schedule()
    const scripted = createScriptedCluster({
      profile: 'destructiveAdmin',
      schedule,
      nodes: [{ id: 0, host: 'node0', port: 9092 }],
    })
    const row = { resourceType: 2, resourceName: 't', errorMessage: null }
    schedule.once(
      { api: 'IncrementalAlterConfigs' },
      {
        resources: [
          { ...row, errorCode: 40 },
          { ...row, errorCode: 0 },
        ],
      }
    )
    const admin = new Kafka(scripted.kafkaOptions({ retry: { retries: 1 } })).admin()
    const resources = [
      { type: 2, name: 't', configEntries: [{ name: 'retention.ms', value: '10', operation: 0 }] },
    ]
    try {
      await admin.connect()
      const result = admin.incrementalAlterConfigs({ resources }).catch((error) => error)
      await untilSettled(result)
      await expect(result).resolves.toBeInstanceOf(KafkaJSInvariantViolation)
      await expect(result).resolves.toHaveProperty('message', expect.stringMatching(REPEATED))
      expect(
        scripted.requests().filter(({ api }) => api === 'IncrementalAlterConfigs')
      ).toHaveLength(1)
    } finally {
      await admin.disconnect()
      scripted.assertClean()
    }
  })
})
