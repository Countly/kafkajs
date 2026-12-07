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

describe('Consumer > the offsets a commit is given, over a scripted broker', () => {
  /** @type {CloseRig} */
  let rig
  /** @type {object} */
  let consumer
  /** @type {Function} the first batch's `commitOffsetsIfNecessary`, usable while its handler waits */
  let batchCall
  /** @type {ReturnType<typeof gate>} holds the first batch's handler */
  let handler

  beforeEach(async () => {
    rig = await CloseRig.open()
    batchCall = null
    handler = gate()
    ;({ consumer } = await rig.started({
      run: {
        autoCommit: false,
        eachMessage: undefined,
        eachBatch: async ({ commitOffsetsIfNecessary }) => {
          if (batchCall) return
          batchCall = commitOffsetsIfNecessary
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

  test.each(REFUSED)(
    'commitOffsets refuses an offset that is %s and writes nothing',
    async (_, offset, received) => {
      const error = await consumer.commitOffsets(commitOf(offset)).catch((thrown) => thrown)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe(`Invalid offset, expected a long received ${received}`)
      expect(rig.frames('OffsetCommit')).toHaveLength(0)
    }
  )

  test('commitOffsets refuses the whole call when one of its offsets is invalid', async () => {
    const error = await consumer
      .commitOffsets([...commitOf('5'), ...commitOf('12abc')])
      .catch((thrown) => thrown)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.message).toBe('Invalid offset, expected a long received 12abc')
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

  test('commitOffsetsIfNecessary commits a valid payload offset exactly', async () => {
    await batchCall(payloadOf('9'))

    expect(written()).toEqual(['9'])
  })
})
