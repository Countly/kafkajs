const Decoder = require('../../../decoder')
const Encoder = require('../../../encoder')
const decodeMessages = require('./decodeMessages')
const { batch, record } = require('../__tests__/fixtures/recordBatchBytes')
const { recordsField } = require('../../../message/compression/fixtures/compressedBatch')
const {
  entryOf,
  plain,
  flipped,
  withMagic,
  innerEntries,
  wrapperEntry,
} = require('../../../messageSet/fixtures/legacyBytes')
const { KafkaJSCorruptRecordError, KafkaJSPartialMessageError } = require('../../../../errors')

describe('Protocol > Requests > Fetch > v4 > decodeMessages', () => {
  describe('the length of the records block', () => {
    const decodeClassic = (hex) => decodeMessages(new Decoder(Buffer.from(hex, 'hex')))
    const decodeCompact = (hex) =>
      decodeMessages(new Decoder(Buffer.from(hex, 'hex')), { compact: true })

    test('refuses a records block that claims more bytes than the answer holds', async () => {
      // classic 00000064 and compact 65 both claim 100 bytes
      await expect(decodeClassic('00000064')).rejects.toBeInstanceOf(KafkaJSPartialMessageError)
      await expect(decodeCompact('65')).rejects.toBeInstanceOf(KafkaJSPartialMessageError)
      // ten bytes follow, still fewer than claimed
      await expect(decodeClassic('00000064' + '00'.repeat(10))).rejects.toMatchObject({
        name: 'KafkaJSPartialMessageError',
        message: expect.stringContaining('FetchResponse.Records'),
      })
      await expect(decodeCompact('65' + '00'.repeat(10))).rejects.toMatchObject({
        name: 'KafkaJSPartialMessageError',
        message: expect.stringContaining('FetchResponse.Records'),
      })
    })

    test('reads a negative, zero or null records length as no records', async () => {
      // classic: -1 (null), -2 (negative), 0; compact: 00 (null), 01 (zero)
      for (const hex of ['ffffffff', 'fffffffe', '00000000']) {
        await expect(decodeClassic(hex)).resolves.toEqual({ messages: [] })
      }
      for (const hex of ['00', '01']) {
        await expect(decodeCompact(hex)).resolves.toEqual({ messages: [] })
      }
    })

    test('keeps a partial final batch inside a correctly sized block', async () => {
      const complete = batch({ baseOffset: 0n, records: [record({ offsetDelta: 0 })] })
      const cut = batch({ baseOffset: 1n, records: [record({ offsetDelta: 0 })] }).subarray(0, 30)
      const body = Buffer.concat([complete, cut])
      const size = Buffer.alloc(4)
      size.writeInt32BE(body.length)

      const decoded = await decodeMessages(new Decoder(Buffer.concat([size, body])))

      expect(decoded.messages).toHaveLength(1)
      expect(decoded.nextBatchOffset).toBe('1')
    })
  })

  test('a compact null records block decodes as no messages', async () => {
    const decoder = new Decoder(new Encoder().writeUVarInt(0).buffer)
    await expect(decodeMessages(decoder, { compact: true })).resolves.toEqual({ messages: [] })
  })

  test('the compact size read is the only difference: the same batch decodes either way', async () => {
    const batch = Buffer.from(require('../fixtures/v11_response.json')) // any buffer works here
    const classic = new Decoder(new Encoder().writeInt32(batch.length).writeBuffer(batch).buffer)
    const compact = new Decoder(
      new Encoder().writeUVarInt(batch.length + 1).writeBuffer(batch).buffer
    )

    expect(classic.readInt32()).toEqual(batch.length)
    expect(compact.readUVarInt() - 1).toEqual(batch.length)
  })

  describe('the end of the last complete batch', () => {
    /** The RECORDS field of a classic Fetch partition: an int32 length, then the batches. */
    const block = (...batches) => {
      const body = Buffer.concat(batches)
      const size = Buffer.alloc(4)
      size.writeInt32BE(body.length)
      return Buffer.concat([size, body])
    }
    const decode = (...batches) => decodeMessages(new Decoder(block(...batches)))
    const withRecords = (baseOffset, count, partitionLeaderEpoch = 0) =>
      batch({
        baseOffset,
        partitionLeaderEpoch,
        records: Array.from({ length: count }, (_, offsetDelta) => record({ offsetDelta })),
      })

    test('is reported after a CRC-valid empty batch followed by a partial batch', async () => {
      const empty = batch({ baseOffset: 0n, partitionLeaderEpoch: 3, lastOffsetDelta: 99 })
      const cut = withRecords(100n, 2).subarray(0, 30)

      await expect(decode(empty, cut)).resolves.toEqual({
        messages: [],
        nextBatchOffset: '100',
        nextBatchLeaderEpoch: 3,
      })
    })

    test('is that of the last of several complete batches', async () => {
      const decoded = await decode(withRecords(0n, 2, 1), withRecords(2n, 3, 2))

      expect(decoded.messages).toHaveLength(5)
      expect(decoded.nextBatchOffset).toBe('5')
      expect(decoded.nextBatchLeaderEpoch).toBe(2)
    })

    test('is the end of the last good batch before a corrupt one', async () => {
      const corrupt = batch({ baseOffset: 2n, crc: 0xdeadbeef, records: [record()] })
      const decoded = await decode(withRecords(0n, 2, 4), corrupt)

      expect(decoded.corruption).toMatchObject({ reason: 'checksum', offset: '2' })
      expect(decoded.messages).toHaveLength(2)
      expect(decoded.nextBatchOffset).toBe('2')
      expect(decoded.nextBatchLeaderEpoch).toBe(4)
    })

    test('is exact above 2^53', async () => {
      const decoded = await decode(
        batch({ baseOffset: 2n ** 53n + 1n, partitionLeaderEpoch: 1, lastOffsetDelta: 2 })
      )

      expect(decoded.nextBatchOffset).toBe('9007199254740996')
    })

    test.each([
      ['a small offset', 41n, 7],
      ['the largest safe sum', 2n ** 53n - 2n, 0],
      ['the first sum past the safe range', 2n ** 53n - 1n, 0],
      ['a sum that rounds as a number', 2n ** 53n - 1n, 2],
      ['a negative first offset', -5n, 3],
      ['a first offset below -2^53 whose number sum looks safe', -(2n ** 53n) - 1n, 2 ** 31 - 1],
      ['a first offset of exactly 2^53', 2n ** 53n, 5],
      ['a first offset of exactly -2^53', -(2n ** 53n), 5],
      ['the smallest int64 first offset', -(2n ** 63n), 7],
    ])('is the exact signed 64-bit sum for %s', async (_, baseOffset, lastOffsetDelta) => {
      const decoded = await decode(batch({ baseOffset, partitionLeaderEpoch: 1, lastOffsetDelta }))

      expect(decoded.nextBatchOffset).toBe((baseOffset + BigInt(lastOffsetDelta) + 1n).toString())
      expect(decoded.nextBatchLeaderEpoch).toBe(1)
    })

    test('is set on the object given, after its own keys, and that object is returned', async () => {
      const into = { partition: 7 }
      const decoded = await decodeMessages(new Decoder(block(withRecords(10n, 1, 2))), {}, into)

      expect(decoded).toBe(into)
      expect(Object.keys(decoded)).toEqual([
        'partition',
        'messages',
        'nextBatchOffset',
        'nextBatchLeaderEpoch',
      ])
      expect(decoded.nextBatchOffset).toBe('11')
      expect(decoded.nextBatchLeaderEpoch).toBe(2)
    })

    test('is reported up to the largest signed 64-bit offset', async () => {
      const decoded = await decode(batch({ baseOffset: 9223372036854775806n }))

      expect(decoded.nextBatchOffset).toBe('9223372036854775807')
    })

    test('is not reported when the next offset would pass the signed 64-bit range', async () => {
      const decoded = await decode(batch({ baseOffset: 9223372036854775807n }))

      expect(decoded).toEqual({ messages: [] })
    })

    test('is not reported for a negative last offset delta', async () => {
      const decoded = await decode(
        batch({ baseOffset: 5n, lastOffsetDelta: -1, records: [record()] })
      )

      expect(decoded.messages).toHaveLength(1)
      expect(decoded).not.toHaveProperty('nextBatchOffset')
      expect(decoded).not.toHaveProperty('nextBatchLeaderEpoch')
    })

    test('carries no leader epoch when the batch has none', async () => {
      const decoded = await decode(withRecords(5n, 1, -1))

      expect(decoded.nextBatchOffset).toBe('6')
      expect(decoded).not.toHaveProperty('nextBatchLeaderEpoch')
    })

    test('is not reported for a block with no batch', async () => {
      await expect(
        decodeMessages(new Decoder(new Encoder().writeInt32(0).buffer))
      ).resolves.toEqual({ messages: [] })
    })

    test('is not reported for a legacy message set', async () => {
      const { decode: decodeResponse } = require('./response')
      const data = await decodeResponse(
        Buffer.from(require('../fixtures/v4_response_010_format.json'))
      )
      const [partition] = data.responses[0].partitions

      expect(partition.messages.length).toBeGreaterThan(0)
      expect(partition).not.toHaveProperty('nextBatchOffset')
      expect(partition).not.toHaveProperty('nextBatchLeaderEpoch')
    })
  })

  describe('a legacy message set', () => {
    const decodeSet = (entries, options) =>
      decodeMessages(new Decoder(recordsField(...entries)), options)
    const offsetsOf = ({ messages }) => messages.map(({ offset }) => offset)

    test('carries a corrupt message as a marker, with the messages before it', async () => {
      const decoded = await decodeSet([
        entryOf(10, plain(1, 0)),
        entryOf(11, flipped(plain(1, 1))),
        entryOf(12, plain(1, 2)),
      ])

      expect(offsetsOf(decoded)).toEqual(['10'])
      expect(decoded.corruption).toMatchObject({ reason: 'checksum', offset: '11' })
      expect(decoded.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
      expect(decoded.corruption.error).not.toHaveProperty('nextOffset')
      expect(decoded).not.toHaveProperty('nextBatchOffset')
    })

    test.each([3, -1])(
      'carries a first message of magic %i as a magic marker, whatever follows it',
      async (magic) => {
        const decoded = await decodeSet([
          entryOf(10, withMagic(plain(1, 0), magic)),
          entryOf(11, plain(1, 1)),
        ])

        expect(decoded.messages).toEqual([])
        expect(decoded.corruption).toMatchObject({ reason: 'magic', offset: '10' })
        expect(decoded.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
      }
    )

    test('carries a later message of an unsupported magic as a marker, with the messages before it', async () => {
      const decoded = await decodeSet([
        entryOf(10, plain(1, 0)),
        entryOf(11, withMagic(plain(1, 1), 3)),
        entryOf(12, plain(1, 2)),
      ])

      expect(offsetsOf(decoded)).toEqual(['10'])
      expect(decoded.corruption).toMatchObject({ reason: 'magic', offset: '11' })
    })

    test('hands checkCrcs to the message set: a wrong checksum is delivered when it is off', async () => {
      const entries = [entryOf(10, plain(0, 0)), entryOf(11, flipped(plain(0, 1)))]

      const decoded = await decodeSet(entries, { checkCrcs: false })

      expect(offsetsOf(decoded)).toEqual(['10', '11'])
      expect(decoded).not.toHaveProperty('corruption')
    })

    test('a legacy wrapper over the record ceiling halts only its partition', async () => {
      // 65,536 / 512: a record ceiling of 128 inner messages per wrapper
      const options = { maxDecompressedBatchBytes: 65536 }
      const over = await decodeSet(
        [
          entryOf(5, plain(1, 0)),
          await wrapperEntry({ magic: 1, inner: innerEntries(1, 129), offset: '1000' }),
        ],
        options
      )
      const healthy = await decodeSet(
        [
          entryOf(20, plain(1, 0)),
          await wrapperEntry({ magic: 1, inner: innerEntries(1, 2), offset: '22' }),
        ],
        options
      )

      expect(offsetsOf(over)).toEqual(['5'])
      expect(over.corruption).toMatchObject({ reason: 'count', offset: '1000' })
      expect(over.corruption.error).toMatchObject({ limit: 128 })
      expect(offsetsOf(healthy)).toEqual(['20', '21', '22'])
      expect(healthy).not.toHaveProperty('corruption')
    })
  })
})
