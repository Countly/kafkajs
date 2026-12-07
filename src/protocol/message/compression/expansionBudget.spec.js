const { gzipSync } = require('zlib')
const Decoder = require('../../decoder')
const MessageProtocol = require('../index')
const MessageSetDecoder = require('../../messageSet/decoder')
const { entryOf, wrapperEntry } = require('../../messageSet/fixtures/legacyBytes')
const { record } = require('../../requests/fetch/__tests__/fixtures/recordBatchBytes')
const { compressedBatch, recordsField, decodeField } = require('./fixtures/compressedBatch')
const { decodeRecordsBlock } = require('../../requests/fetch/v4/decodeMessages')
const { ExpansionBudget, ExpansionBudgetExhausted } = require('./expansionBudget')
const { Types } = require('./index')
const { KafkaJSCorruptRecordError } = require('../../../errors')
const { DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES } = require('../../../constants')

const VALUE = 'x'.repeat(600)
/** The decompressed size of one batch body built by {@link bigBatch}. */
const BODY = record({ key: 'k', value: VALUE }).length

/**
 * @param {bigint} baseOffset
 * @returns {Promise<Buffer>} a gzip batch of one record whose body decompresses to `BODY` bytes
 */
const bigBatch = (baseOffset) =>
  compressedBatch({
    codec: 'gzip',
    records: 1,
    baseOffset,
    body: gzipSync(record({ key: 'k', value: VALUE })),
  })

/**
 * @param {number} output the bytes the fake codec returns
 * @returns {{ decompress: jest.Mock }} a codec that records the bound it was asked for
 */
const fakeCodec = (output) => ({
  decompress: jest.fn(async (buffer, { maxOutputLength }) => {
    if (output > maxOutputLength) {
      throw Object.assign(new RangeError('too large'), { code: 'ERR_BUFFER_TOO_LARGE' })
    }
    return Buffer.alloc(output)
  }),
})

/**
 * @param {ExpansionBudget} budget
 * @param {object} codec
 * @returns {Promise<Buffer>} one decompression of a one-byte body under a per-batch bound of 100
 */
const inflate = (budget, codec) => budget.decompress(codec, Types.GZIP, Buffer.alloc(1), 100)

/**
 * @param {{ decompress: jest.Mock }} codec
 * @returns {number[]} the output bound of every call the codec received
 */
const boundsOf = (codec) =>
  codec.decompress.mock.calls.map(([, { maxOutputLength }]) => maxOutputLength)

describe('Protocol > ExpansionBudget', () => {
  test('starts with the default limit when none is given', () => {
    const budget = new ExpansionBudget()

    expect(budget.limit).toBe(DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES)
    expect(budget.remaining).toBe(DEFAULT_MAX_DECOMPRESSED_BATCH_BYTES)
  })

  test('refuses before the codec runs once nothing is left', async () => {
    const budget = new ExpansionBudget(100)
    budget.remaining = 0
    const codec = fakeCodec(1)

    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    expect(codec.decompress).not.toHaveBeenCalled()
  })

  test('lowers the bound to what is left and charges each output', async () => {
    const budget = new ExpansionBudget(100)
    const codec = fakeCodec(60)

    await inflate(budget, codec)
    expect(budget.remaining).toBe(40)
    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    expect(boundsOf(codec)).toEqual([100, 40])
  })

  test('judges a batch above the full bound as corrupt, never as deferred', async () => {
    const budget = new ExpansionBudget(100)

    const failure = inflate(budget, fakeCodec(101))

    await expect(failure).rejects.toBeInstanceOf(KafkaJSCorruptRecordError)
    await expect(failure).rejects.toMatchObject({ reason: 'decompressed-size', limit: 100 })
  })

  test('grants the turn partition one full-size batch whatever is left', async () => {
    const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
    budget.remaining = 10
    const codec = fakeCodec(80)

    budget.topic = 't'
    budget.partition = 0
    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    budget.partition = 1
    await inflate(budget, codec)
    expect(budget.remaining).toBe(0)
    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    expect(boundsOf(codec)).toEqual([10, 100])
  })

  test('grants the turn once per answer, even to a partition the answer repeats', async () => {
    const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
    budget.remaining = 10
    const codec = fakeCodec(80)

    budget.topic = 't'
    budget.partition = 1
    await inflate(budget, codec)
    budget.partition = 0
    budget.partition = 1
    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    expect(boundsOf(codec)).toEqual([100])
  })

  test('grants no turn to the same partition index of another topic', async () => {
    const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
    budget.remaining = 10
    const codec = fakeCodec(80)

    budget.topic = 'u'
    budget.partition = 1
    await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
    expect(boundsOf(codec)).toEqual([10])
  })

  describe('with a codec that throws its own error at the bound', () => {
    const strictCodec = (output) => ({
      decompress: jest.fn(async (buffer, { maxOutputLength }) => {
        if (output > maxOutputLength) throw new Error('output too large')
        return Buffer.alloc(output)
      }),
    })

    test('defers under a lowered bound, then decodes the batch on its turn', async () => {
      const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
      budget.remaining = 10
      const codec = strictCodec(80)

      budget.topic = 't'
      budget.partition = 0
      await expect(inflate(budget, codec)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
      budget.partition = 1
      const output = await inflate(budget, codec)

      expect(output.length).toBe(80)
      expect(boundsOf(codec)).toEqual([10, 100])
    })

    test('halts a corrupt batch on its full-bound turn, with reason decompression', async () => {
      const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
      budget.remaining = 10
      const corrupt = { decompress: jest.fn(async () => Promise.reject(new Error('bad data'))) }

      budget.topic = 't'
      budget.partition = 0
      await expect(inflate(budget, corrupt)).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
      budget.partition = 1
      const failure = inflate(budget, corrupt)

      await expect(failure).rejects.toBeInstanceOf(KafkaJSCorruptRecordError)
      await expect(failure).rejects.toMatchObject({ reason: 'decompression', limit: 100 })
    })

    test('halts a failure under the full bound without a turn', async () => {
      const failure = inflate(new ExpansionBudget(100), strictCodec(101))

      await expect(failure).rejects.toBeInstanceOf(KafkaJSCorruptRecordError)
      await expect(failure).rejects.toMatchObject({ reason: 'decompression' })
    })
  })

  describe('in a records block', () => {
    const limit = BODY + Math.floor(BODY / 2)

    test('ends the block at the batch that does not fit and marks it deferred', async () => {
      const batches = [await bigBatch(0n), await bigBatch(1n)]
      const field = recordsField(...batches)
      const expansion = new ExpansionBudget(limit)

      const result = await decodeField(field, {
        maxDecompressedBatchBytes: limit,
        expansion,
        keepRest: true,
      })

      expect(result.messages.map(({ offset }) => offset)).toEqual(['0'])
      expect(result).toMatchObject({ deferred: true, nextBatchOffset: '1' })
      expect(result.rest).toEqual(batches[1])
      expect(result).not.toHaveProperty('corruption')
    })

    test('keeps no view of the block in a deferred result unless asked to', async () => {
      const field = recordsField(await bigBatch(0n), await bigBatch(1n))
      const expansion = new ExpansionBudget(limit)

      const result = await decodeField(field, { maxDecompressedBatchBytes: limit, expansion })

      expect(result.messages.map(({ offset }) => offset)).toEqual(['0'])
      expect(result).toMatchObject({ deferred: true, nextBatchOffset: '1' })
      expect(result).not.toHaveProperty('rest')
    })

    test('resumes a cut block from its rest with a fresh budget', async () => {
      const batches = [await bigBatch(0n), await bigBatch(1n), await bigBatch(2n)]
      const options = { maxDecompressedBatchBytes: limit, keepRest: true }
      const cut = await decodeField(recordsField(...batches), {
        ...options,
        expansion: new ExpansionBudget(limit),
      })

      const second = await decodeRecordsBlock(cut.rest, {
        ...options,
        expansion: new ExpansionBudget(limit),
      })
      const third = await decodeRecordsBlock(second.rest, {
        ...options,
        expansion: new ExpansionBudget(limit),
      })

      expect(cut.messages.map(({ offset }) => offset)).toEqual(['0'])
      expect(second.messages.map(({ offset }) => offset)).toEqual(['1'])
      expect(second).toMatchObject({ deferred: true, nextBatchOffset: '2', rest: batches[2] })
      expect(third.messages.map(({ offset }) => offset)).toEqual(['2'])
      expect(third).toMatchObject({ nextBatchOffset: '3' })
      expect(third).not.toHaveProperty('deferred')
      expect(third).not.toHaveProperty('rest')
    })

    test('is shared by every partition decoded with it', async () => {
      const expansion = new ExpansionBudget(limit)
      const options = { maxDecompressedBatchBytes: limit, expansion, keepRest: true }
      const later = await bigBatch(7n)

      const first = await decodeField(recordsField(await bigBatch(0n)), options)
      const second = await decodeField(recordsField(later), options)

      expect(first.messages.map(({ offset }) => offset)).toEqual(['0'])
      expect(first).not.toHaveProperty('deferred')
      expect(second).toEqual({ messages: [], deferred: true, rest: later })
    })

    test('leaves a block without a budget as before', async () => {
      const field = recordsField(await bigBatch(0n), await bigBatch(1n))

      const result = await decodeField(field, { maxDecompressedBatchBytes: limit })

      expect(result.messages.map(({ offset }) => offset)).toEqual(['0', '1'])
      expect(result).not.toHaveProperty('deferred')
    })

    test('ends an old-format message set at the compressed message that does not fit', async () => {
      const message = MessageProtocol({ version: 0 })({ timestamp: 1, key: 'k', value: VALUE })
      const inner = entryOf(0, message)
      const second = await wrapperEntry({ magic: 0, inner: entryOf(1, message), offset: '1' })
      const set = new Decoder(
        recordsField(await wrapperEntry({ magic: 0, inner, offset: '0' }), second)
      )
      const bound = inner.length + Math.floor(inner.length / 2)
      const expansion = new ExpansionBudget(bound)

      const result = await MessageSetDecoder(set, null, {
        maxDecompressedBatchBytes: bound,
        expansion,
        keepRest: true,
      })

      expect(result.messages.map(({ offset }) => offset)).toEqual(['0'])
      expect(result).toMatchObject({ deferred: true, rest: second })
      expect(result).not.toHaveProperty('corruption')
      const resumed = await decodeRecordsBlock(result.rest, {
        maxDecompressedBatchBytes: bound,
        expansion: new ExpansionBudget(bound),
      })
      expect(resumed).toEqual({ messages: [expect.objectContaining({ offset: '1' })] })
    })

    test('keeps no view of an old-format message set in a deferred result unless asked to', async () => {
      const message = MessageProtocol({ version: 0 })({ timestamp: 1, key: 'k', value: VALUE })
      const inner = entryOf(0, message)
      const second = await wrapperEntry({ magic: 0, inner: entryOf(1, message), offset: '1' })
      const set = new Decoder(
        recordsField(await wrapperEntry({ magic: 0, inner, offset: '0' }), second)
      )
      const bound = inner.length + Math.floor(inner.length / 2)

      const result = await MessageSetDecoder(set, null, {
        maxDecompressedBatchBytes: bound,
        expansion: new ExpansionBudget(bound),
      })

      expect(result).toEqual({
        messages: [expect.objectContaining({ offset: '0' })],
        deferred: true,
      })
    })
  })
})
