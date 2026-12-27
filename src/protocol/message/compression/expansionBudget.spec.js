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
const { RECORD_CEILING_BYTES, HEADER_CEILING_BYTES } = require('../../recordBatch/v0/decoder')
const { batch } = require('../../requests/fetch/__tests__/fixtures/recordBatchBytes')
const gzipCodec = require('./gzip')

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

  describe('charging records', () => {
    const recordsOf = (bytes) => () => bytes
    const inflateWith = (budget, codec, records) =>
      budget.decompress(codec, Types.GZIP, Buffer.alloc(1), 100, recordsOf(records))

    test('charges the records to a budget of their own', async () => {
      const budget = new ExpansionBudget(100)

      await inflateWith(budget, fakeCodec(10), 70)
      expect(budget).toMatchObject({ remaining: 90, recordsRemaining: 30 })
    })

    test('defers a known count that does not fit before the codec runs, charging nothing', async () => {
      const budget = new ExpansionBudget(100)
      budget.recordsRemaining = 50
      const codec = fakeCodec(1)

      const failure = budget.decompress(codec, Types.GZIP, Buffer.alloc(1), 100, 60)

      await expect(failure).rejects.toBeInstanceOf(ExpansionBudgetExhausted)
      expect(codec.decompress).not.toHaveBeenCalled()
      expect(budget).toMatchObject({ remaining: 100, recordsRemaining: 50 })
    })

    test('keeps the output charged when a count known only from it does not fit', async () => {
      const budget = new ExpansionBudget(100)
      budget.recordsRemaining = 50

      await expect(inflateWith(budget, fakeCodec(30), 60)).rejects.toBeInstanceOf(
        ExpansionBudgetExhausted
      )
      expect(budget).toMatchObject({ remaining: 70, recordsRemaining: 50 })
    })

    test('never defers the turn for its records', async () => {
      const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
      budget.recordsRemaining = 10
      budget.topic = 't'
      budget.partition = 1

      await inflateWith(budget, fakeCodec(1), 512)
      expect(budget.recordsRemaining).toBe(0)
    })

    test('charges an uncompressed batch, capped at the limit, and refuses what does not fit', () => {
      const budget = new ExpansionBudget(100)

      budget.charge(512)
      expect(budget).toMatchObject({ remaining: 100, recordsRemaining: 0 })
      expect(() => budget.charge(1)).toThrow(ExpansionBudgetExhausted)
    })

    test('limits headers to what the records left, once the budget was charged before', () => {
      const budget = new ExpansionBudget(1000)

      budget.charge(100)
      expect(budget.headerAllowance(256)).toBe(Infinity)
      budget.chargeHeaders(512)
      budget.charge(100)
      expect(budget.headerAllowance(256)).toBe(1)
      budget.chargeHeaders(256)
      expect(budget.recordsRemaining).toBe(32)
    })

    test('leaves the turn partition its headers and takes the turn for them', () => {
      const budget = new ExpansionBudget(1000, { topic: 't', partition: 1 })
      budget.topic = 't'
      budget.partition = 1
      budget.recordsRemaining = 500

      budget.charge(100)
      expect(budget.headerAllowance(256)).toBe(Infinity)
      budget.chargeHeaders(1024)
      expect(budget.turn).toBeNull()
      expect(budget.recordsRemaining).toBe(0)
    })

    test('lets an uncompressed batch that does not fit take the turn, and only then', () => {
      const budget = new ExpansionBudget(100, { topic: 't', partition: 1 })
      budget.topic = 't'
      budget.partition = 1

      budget.charge(60)
      expect(budget.turn).not.toBeNull()
      budget.charge(60)
      expect(budget.turn).toBeNull()
      expect(budget.recordsRemaining).toBe(0)
      expect(() => budget.charge(60)).toThrow(ExpansionBudgetExhausted)
    })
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

    describe('of tiny records', () => {
      // A budget that pays for the objects of 100 records, the record ceiling of one batch.
      const TINY_LIMIT = 100 * RECORD_CEILING_BYTES
      const tinyBatches = (codec, batches, records) =>
        Promise.all(
          Array.from({ length: batches }, (_, n) =>
            compressedBatch({ codec, records, baseOffset: BigInt(n * records) })
          )
        )

      test.each(['gzip', 'none'])(
        'charges %s batches for their records, so many small batches cannot outgrow the budget',
        async (codec) => {
          const batches = await tinyBatches(codec, 4, 100)
          const options = { maxDecompressedBatchBytes: TINY_LIMIT, keepRest: true }
          const expansion = new ExpansionBudget(TINY_LIMIT)

          const result = await decodeRecordsBlock(Buffer.concat(batches), { ...options, expansion })

          // Without the record charge all 400 records decode for a few KiB of the budget.
          expect(result.messages).toHaveLength(100)
          expect(result).toMatchObject({ deferred: true, nextBatchOffset: '100' })
          expect(result.rest).toEqual(Buffer.concat(batches.slice(1)))
          expect(expansion.recordsRemaining).toBe(0)
          const resumed = await decodeRecordsBlock(result.rest, {
            ...options,
            expansion: new ExpansionBudget(TINY_LIMIT),
          })
          expect(resumed.messages[0].offset).toBe('100')
        }
      )

      test.each(['gzip', 'none'])(
        'decodes %s batches whose records fit the budget whole',
        async (codec) => {
          const batches = await tinyBatches(codec, 4, 25)
          const expansion = new ExpansionBudget(TINY_LIMIT)

          const result = await decodeRecordsBlock(Buffer.concat(batches), {
            maxDecompressedBatchBytes: TINY_LIMIT,
            expansion,
          })

          expect(result.messages.map(({ offset }) => offset)).toEqual(
            Array.from({ length: 100 }, (_, n) => String(n))
          )
          expect(result).toMatchObject({ nextBatchOffset: '100' })
          expect(result).not.toHaveProperty('deferred')
          expect(expansion.recordsRemaining).toBe(0)
        }
      )

      test('charges the inner messages of an old-format compressed message', async () => {
        const message = MessageProtocol({ version: 0 })({ timestamp: 1, key: null, value: null })
        const wrapper = (first) =>
          wrapperEntry({
            magic: 0,
            inner: Buffer.concat(
              Array.from({ length: 100 }, (_, n) => entryOf(first + n, message))
            ),
            offset: String(first + 99),
          })
        const second = await wrapper(100)
        const expansion = new ExpansionBudget(TINY_LIMIT)

        const result = await MessageSetDecoder(
          new Decoder(recordsField(await wrapper(0), second)),
          null,
          { maxDecompressedBatchBytes: TINY_LIMIT, expansion, keepRest: true }
        )

        expect(result.messages).toHaveLength(100)
        expect(result).toMatchObject({ deferred: true, rest: second })
      })

      test('reads a legacy entry within its size, so a size spanning more entries hides none', async () => {
        const message = MessageProtocol({ version: 0 })({ timestamp: 1, key: null, value: null })
        const nested = Buffer.concat(
          Array.from({ length: 300 }, (_, n) => entryOf(n + 1, message.buffer))
        )
        // One entry whose size covers its own message and 300 nested entries after it.
        const spanning = entryOf(0, Buffer.concat([message.buffer, nested]))
        const wrapper = await wrapperEntry({ magic: 0, inner: spanning, offset: '0' })
        const expansion = new ExpansionBudget(TINY_LIMIT)

        const result = await MessageSetDecoder(new Decoder(recordsField(wrapper)), null, {
          checkCrcs: false,
          maxDecompressedBatchBytes: TINY_LIMIT,
          expansion,
        })

        expect(result.messages.map(({ offset }) => offset)).toEqual(['0'])
        expect(result).not.toHaveProperty('corruption')
        expect(expansion.recordsRemaining).toBe(TINY_LIMIT - RECORD_CEILING_BYTES)
      })

      test('charges headers to the answer, so header-heavy batches cannot outgrow it', async () => {
        // A batch's header ceiling is 64 here; each one-record batch holds 32 headers.
        const headerLimit = 64 * HEADER_CEILING_BYTES
        const headers = Array.from({ length: 32 }, (_, n) => [`h${n}`, ''])
        const batches = Array.from({ length: 100 }, (_, n) =>
          batch({
            baseOffset: BigInt(n),
            attributes: 1,
            lastOffsetDelta: 0,
            records: [gzipSync(record({ headers }))],
            count: 1,
          })
        )
        const options = { maxDecompressedBatchBytes: headerLimit, keepRest: true }
        const expansion = new ExpansionBudget(headerLimit)

        const result = await decodeRecordsBlock(Buffer.concat(batches), { ...options, expansion })

        // Without the header charge all 100 batches decode, 3200 headers.
        expect(result.messages.map(({ offset }) => offset)).toEqual(['0'])
        expect(result).toMatchObject({ deferred: true, nextBatchOffset: '1' })
        const resumed = await decodeRecordsBlock(result.rest, {
          ...options,
          expansion: new ExpansionBudget(headerLimit),
        })
        expect(resumed.messages[0].offset).toBe('1')
        expect(Object.keys(resumed.messages[0].headers)).toHaveLength(32)
        expect(resumed).not.toHaveProperty('corruption')
      })

      test.each([
        [
          'defers',
          record({ offsetDelta: 1, headers: Array.from({ length: 50 }, (_, n) => [`h${n}`, '']) }),
        ],
        ['fails', Buffer.from([0x01])],
      ])(
        'keeps the headers a batch decoded charged when a later record %s, for the next partition',
        async (_, second) => {
          // A header ceiling of 64 per batch; the answer has the same budget for records and headers.
          const headerLimit = 64 * HEADER_CEILING_BYTES
          const headers = Array.from({ length: 20 }, (_, n) => [`h${n}`, ''])
          const expansion = new ExpansionBudget(headerLimit)
          const options = { maxDecompressedBatchBytes: headerLimit, expansion }
          const plain = (baseOffset, records) =>
            batch({
              baseOffset,
              lastOffsetDelta: records.length - 1,
              records,
              count: records.length,
            })

          expansion.partition = 0
          const first = await decodeRecordsBlock(
            Buffer.concat([plain(0n, [record()]), plain(1n, [record({ headers }), second])]),
            options
          )
          expect(expansion.recordsRemaining).toBe(
            headerLimit - 3 * RECORD_CEILING_BYTES - 20 * HEADER_CEILING_BYTES
          )
          expansion.partition = 1
          const next = await decodeRecordsBlock(
            plain(0n, [record({ headers: Array.from({ length: 40 }, (_, n) => [`h${n}`, '']) })]),
            options
          )

          expect(first.messages.map(({ offset }) => offset)).toEqual(['0'])
          // Without the charge 40 headers fit what the answer would still claim to have left.
          expect(next).toEqual({ messages: [], deferred: true })
        }
      )

      test('never runs the codec of compressed batches the records budget defers', async () => {
        const decompress = jest.spyOn(gzipCodec, 'decompress')
        const full = await compressedBatch({ codec: 'none', records: 100 })
        const expansion = new ExpansionBudget(TINY_LIMIT)
        const options = { maxDecompressedBatchBytes: TINY_LIMIT, expansion }

        await decodeRecordsBlock(full, options)
        const later = []
        for (let partition = 1; partition <= 3; partition++) {
          expansion.partition = partition
          later.push(
            await decodeRecordsBlock(await compressedBatch({ codec: 'gzip', records: 1 }), options)
          )
        }

        expect(later).toEqual(Array(3).fill({ messages: [], deferred: true }))
        expect(decompress).not.toHaveBeenCalled()
        expect(expansion.remaining).toBe(TINY_LIMIT)
        decompress.mockRestore()
      })

      test('charges every uncompressed old-format message', async () => {
        const message = MessageProtocol({ version: 0 })({ timestamp: 1, key: null, value: null })
        const entries = Array.from({ length: 3 }, (_, n) => entryOf(n, message))
        const expansion = new ExpansionBudget(2 * RECORD_CEILING_BYTES)

        const result = await MessageSetDecoder(new Decoder(recordsField(...entries)), null, {
          expansion,
          keepRest: true,
        })

        expect(result.messages.map(({ offset }) => offset)).toEqual(['0', '1'])
        expect(result).toMatchObject({ deferred: true, rest: entries[2] })
      })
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
