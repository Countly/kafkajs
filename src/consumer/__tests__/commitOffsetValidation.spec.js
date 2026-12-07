const Long = require('../../utils/long')
const { KafkaJSNonRetriableError } = require('../../errors')
const { CloseRig, TOPIC, gate, until } = require('./fixtures/closeRig')

jest.setTimeout(30000)

/** @param {unknown} offset @returns {{ topic: string, partition: number, offset: unknown }[]} */
const commitOf = (offset) => [{ topic: TOPIC, partition: 0, offset }]

/** @param {unknown} offset @returns {{ topics: object[] }} an `eachBatch` commit payload */
const payloadOf = (offset) => ({
  topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset }] }],
})

/** @param {() => void} fn @returns {unknown} what `fn` threw, or undefined */
const thrownBy = (fn) => {
  try {
    fn()
  } catch (thrown) {
    return thrown
  }
  return undefined
}

const REFUSED = [
  ['a fraction', 1.5, '1.5'],
  ['NaN', NaN, 'NaN'],
  ['Infinity', Infinity, 'Infinity'],
  ['a number above the safe integers', 2 ** 53, '9007199254740992'],
  ['a string with trailing letters', '12abc', '12abc'],
  ['a string with a leading space', ' 12', ' 12'],
  ['a hexadecimal string', '0x10', '0x10'],
  ['a string in exponent form', '1e3', '1e3'],
  ['a boolean', true, 'true'],
  ['a plain object', {}, '[object Object]'],
  ['a bigint above int64', 2n ** 63n, '9223372036854775808'],
]

const NEGATIVE = [
  ['a number', -5],
  ['a decimal string', '-5'],
  ['a bigint', -5n],
]

describe('Consumer > the offsets a commit is given, over a scripted broker', () => {
  /** @type {CloseRig} */
  let rig
  /** @type {object} */
  let consumer
  /** @type {object} the first batch's `eachBatch` payload, usable while its handler waits */
  let batchPayload
  /** @type {Function} the first batch's `commitOffsetsIfNecessary` */
  let batchCall
  /** @type {ReturnType<typeof gate>} holds the first batch's handler */
  let handler

  beforeEach(async () => {
    rig = await CloseRig.open()
    batchPayload = null
    batchCall = null
    handler = gate()
    ;({ consumer } = await rig.started({
      run: {
        autoCommit: false,
        eachMessage: undefined,
        eachBatch: async (payload) => {
          if (batchPayload) return
          batchPayload = payload
          batchCall = payload.commitOffsetsIfNecessary
          await handler.promise
        },
      },
      delivered: 0,
    }))
    await until(() => batchCall !== null, 'the first batch')
  })

  afterEach(async () => {
    handler.resolve()
    await rig.dispose()
  })

  /** @returns {string[]} the offset of every partition cell written in an OffsetCommit so far */
  const written = () =>
    rig
      .frames('OffsetCommit')
      .flatMap(({ fields }) => fields.topics.flatMap((topic) => topic.partitions))
      .map(({ offset }) => String(offset))

  /** @returns {string[]} the offset of every partition cell the batch has resolved so far */
  const resolved = () =>
    batchPayload
      .uncommittedOffsets()
      .topics.flatMap((topic) => topic.partitions)
      .map(({ offset }) => offset)

  test.each(REFUSED)(
    'commitOffsets refuses an offset that is %s and writes nothing',
    async (_, offset, received) => {
      const error = await consumer.commitOffsets(commitOf(offset)).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(`Invalid offset, expected a long received ${received}`)
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test.each(NEGATIVE)(
    'commitOffsets refuses a negative offset given as %s and writes nothing',
    async (_, offset) => {
      const error = await consumer.commitOffsets(commitOf(offset)).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe('Offset must not be a negative number')
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test('commitOffsets refuses the whole call when one of its offsets is invalid', async () => {
    const error = await consumer
      .commitOffsets([...commitOf('5'), ...commitOf(' 12')])
      .catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Invalid offset, expected a long received  12')
    expect(rig.frames('OffsetCommit')).toHaveLength(0)
  })

  test.each([
    ['a safe integer number', 5, '5'],
    ['a bigint', 6n, '6'],
    ['a Long', Long.fromValue(7), '7'],
    ['a decimal string', '8', '8'],
    ['a decimal string above the safe integers', '9007199254740993', '9007199254740993'],
  ])('commitOffsets commits an offset given as %s exactly', async (_, offset, expected) => {
    await consumer.commitOffsets(commitOf(offset))

    expect(written()).toEqual([expected])
  })

  test.each(REFUSED)(
    'commitOffsetsIfNecessary refuses a payload offset that is %s and writes nothing',
    async (_, offset, received) => {
      const error = await batchCall(payloadOf(offset)).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(`Invalid offset, expected a long received ${received}`)
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test.each(NEGATIVE)(
    'commitOffsetsIfNecessary refuses a negative payload offset given as %s and writes nothing',
    async (_, offset) => {
      const error = await batchCall(payloadOf(offset)).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe('Offset must not be a negative number')
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test('commitOffsetsIfNecessary refuses the whole payload when one of its offsets is invalid', async () => {
    const error = await batchCall({
      topics: [
        {
          topic: TOPIC,
          partitions: [
            { partition: 0, offset: '5' },
            { partition: 0, offset: ' 12' },
          ],
        },
      ],
    }).catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Invalid offset, expected a long received  12')
    expect(rig.frames('OffsetCommit')).toHaveLength(0)
  })

  test('commitOffsetsIfNecessary refuses an invalid offset of a partition this member does not hold', async () => {
    const error = await batchCall({
      topics: [{ topic: TOPIC, partitions: [{ partition: 7, offset: ' 12' }] }],
    }).catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Invalid offset, expected a long received  12')
    expect(rig.frames('OffsetCommit')).toHaveLength(0)
  })

  test.each([
    ['null', null],
    ['a string', 'topics'],
    ['a plain object', {}],
  ])(
    'commitOffsetsIfNecessary refuses a topics list that is %s and writes nothing',
    async (_, topics) => {
      const error = await batchCall({ topics }).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe('Invalid topics, expected an array')
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test('commitOffsetsIfNecessary commits a valid payload offset exactly', async () => {
    await batchCall(payloadOf('9'))

    expect(written()).toEqual(['9'])
  })

  test('commitOffsetsIfNecessary skips a topic entry without partitions and commits the rest', async () => {
    await batchCall({
      topics: [{ topic: 'other-topic' }, ...payloadOf('9').topics],
    })

    expect(written()).toEqual(['9'])
  })

  test('commitOffsetsIfNecessary commits the offset it checked when the caller changes the cell after the call', async () => {
    const cell = { partition: 0, offset: '9' }

    const pending = batchCall({ topics: [{ topic: TOPIC, partitions: [cell] }] })
    cell.offset = NaN
    await pending

    expect(written()).toEqual(['9'])
  })

  test('commitOffsetsIfNecessary reads an offset getter once and commits the value it checked', async () => {
    let reads = 0
    const cell = {
      partition: 0,
      get offset() {
        reads += 1
        return reads === 1 ? '9' : 'abc'
      },
    }

    await batchCall({ topics: [{ topic: TOPIC, partitions: [cell] }] })

    expect(reads).toBe(1)
    expect(written()).toEqual(['9'])
  })

  test('commitOffsetsIfNecessary commits the checked Long when the caller changes its value after the call', async () => {
    const offset = { value: 9n }

    const pending = batchCall(payloadOf(offset))
    offset.value = 2n
    await pending

    expect(written()).toEqual(['9'])
  })

  test('commitOffsetsIfNecessary shows a primitive payload offset to commit_offsets listeners as the caller gave it', async () => {
    const reported = []
    consumer.on(consumer.events.COMMIT_OFFSETS, (event) => reported.push(event.payload))

    await batchCall(payloadOf(9))

    expect(reported.map(({ topics }) => topics[0].partitions[0].offset)).toEqual([9])
  })

  test.each(REFUSED)(
    'resolveOffset refuses an offset that is %s and resolves nothing',
    (_, offset, received) => {
      const error = thrownBy(() => batchPayload.resolveOffset(offset))

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(`Invalid offset, expected a long received ${received}`)
      expect(resolved()).toEqual([])
    }
  )

  test.each([
    ['a safe integer number', 5, '6'],
    ['a bigint', 7n, '8'],
    ['a decimal string', '9', '10'],
    ['a decimal string above the safe integers', '9007199254740993', '9007199254740994'],
  ])('resolveOffset resolves an offset given as %s exactly', (_, offset, expected) => {
    batchPayload.resolveOffset(offset)

    expect(resolved()).toEqual([expected])
  })
})
