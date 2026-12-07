jest.mock('../../fetch/v4/decodeMessages', () =>
  jest.fn(jest.requireActual('../../fetch/v4/decodeMessages'))
)
const vector = require('../fixtures/java/shareFetchResponse-v2-recordsAndErrors.json')
let decodeMessages
let codec
let ExpansionBudget

jest.isolateModules(
  /** @returns {void} Reload the response after setup cached it with the real decoder. */
  () => {
    decodeMessages = require('../../fetch/v4/decodeMessages')
    codec = require('./response')
    ExpansionBudget = require('../../../message/compression/expansionBudget').ExpansionBudget
  }
)

/** @returns {object[]} The options each partition's records block was decoded with. */
const forwarded = () => decodeMessages.mock.calls.map(([, options]) => options)

describe('ShareFetch v2 Records options', () => {
  const bytes = Buffer.from(vector.hex, 'hex')
  const budget = expect.any(ExpansionBudget)

  beforeEach(() => decodeMessages.mockClear())

  test('hands the caller options to the inherited decoder of every partition, with compact forced', async () => {
    const options = { checkCrcs: false, maxDecompressedBatchBytes: 5120 }
    await codec.decode(bytes, options)
    expect(forwarded()).toEqual([
      { ...options, expansion: budget, compact: true },
      { ...options, expansion: budget, compact: true },
    ])
  })

  test('reads Records as compact when the caller asks for the classic form', async () => {
    await codec.decode(bytes, { compact: false })
    expect(forwarded()).toEqual([
      { expansion: budget, compact: true },
      { expansion: budget, compact: true },
    ])
  })

  test('forwards only compact and the budget when the caller passes no options', async () => {
    await codec.decode(bytes)
    expect(forwarded()).toEqual([
      { expansion: budget, compact: true },
      { expansion: budget, compact: true },
    ])
  })

  test('gives every partition of one answer the same budget and every answer a fresh one', async () => {
    await codec.decode(bytes, { maxDecompressedBatchBytes: 5120 })
    await codec.decode(bytes, { maxDecompressedBatchBytes: 5120 })
    const [a, b, c, d] = forwarded().map(({ expansion }) => expansion)
    expect(a).toBe(b)
    expect(c).toBe(d)
    expect(c).not.toBe(a)
    expect(a.limit).toBe(5120)
  })

  test('keeps the full-size turn out of the record decoder options', async () => {
    const turn = { topic: 'some-topic-id', partition: 0 }
    await codec.decode(bytes, { expansionTurn: turn })
    const [first] = forwarded()
    expect(first).not.toHaveProperty('expansionTurn')
    expect(first.expansion.turn).toBe(turn)
  })
})
