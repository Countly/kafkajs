const zlib = require('zlib')
const Batch = require('../batch')
const { KafkaJSCorruptRecordError } = require('../../errors')
const gzipCodec = require('../../protocol/message/compression/gzip')
const RecordBatchDecoder = require('../../protocol/recordBatch/v0/decoder')
const {
  batch: recordBatch,
  record,
} = require('../../protocol/requests/fetch/__tests__/fixtures/recordBatchBytes')
const { compressedBatch } = require('../../protocol/message/compression/fixtures/compressedBatch')
const { bombOf, MIB } = require('../../protocol/message/compression/fixtures/hostileCases')
const {
  TOPIC,
  TOPIC_ID,
  NODE_ID,
  fetchResponse,
  createFetchGroup,
  trackFixtures,
} = require('./fixtures/fetchHarness')

trackFixtures()

const BOUND = 4 * MIB

/** Two plain records at offsets 0 and 1, then a gzip batch at offsets 2 to 6 that decompresses to 8 MiB. */
const partitionWithABomb = async () =>
  Buffer.concat([
    await compressedBatch({ codec: 'none', records: 2 }),
    await compressedBatch({
      codec: 'gzip',
      body: await bombOf('gzip', 8),
      records: 3,
      baseOffset: 2n,
      lastOffsetDelta: 4,
    }),
  ])

const offsetsOf = (partition) => partition.messages.map(({ offset }) => offset)

const request = (extra) => ({
  topics: [
    {
      topic: TOPIC,
      partitions: [0, 1].map((partition) => ({ partition, fetchOffset: '0', maxBytes: 1048576 })),
    },
  ],
  maxVersion: 12,
  ...extra,
})

describe('Consumer > a batch that breaks the decompression bound, at the Fetch response', () => {
  /** Answers every Fetch with `partitions`, as a v12 body. */
  const respondWith = async (partitions, options) => {
    const harness = await createFetchGroup({ partitions: [0, 1], fetchMaxVersion: 12, ...options })
    harness.setResponse(fetchResponse(partitions, { apiVersion: 12 }))
    return harness
  }

  test('keeps the records before the bomb, names the batch after it and leaves the other partition alone', async () => {
    const { broker } = await respondWith([
      { partition: 0, errorCode: 0, records: await partitionWithABomb() },
      {
        partition: 1,
        errorCode: 0,
        records: await compressedBatch({ codec: 'none', records: 2, baseOffset: 5n }),
      },
    ])

    const { responses } = await broker.fetch(request({ maxDecompressedBatchBytes: BOUND }))
    const [halted, healthy] = responses[0].partitions

    expect(offsetsOf(halted)).toEqual(['0', '1'])
    expect(halted.corruption).toMatchObject({ reason: 'decompressed-size', offset: '2' })
    expect(halted.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
    expect(halted.corruption.error).toMatchObject({ codec: 'gzip', limit: BOUND, nextOffset: '7' })
    expect(offsetsOf(healthy)).toEqual(['5', '6'])
    expect(healthy).not.toHaveProperty('corruption')
  })

  test('decompresses the same batch under a bound that holds it, and finds the records malformed', async () => {
    const { broker } = await respondWith([
      { partition: 0, errorCode: 0, records: await partitionWithABomb() },
    ])

    const { responses } = await broker.fetch(request({ maxDecompressedBatchBytes: 9 * MIB }))

    // 8 MiB of zeros is not three records: it passes the bound and fails as a malformed body
    expect(responses[0].partitions[0].corruption).toMatchObject({ reason: 'length', offset: '2' })
  })

  test('holds the batch to the default bound, 1 GiB, when the request names none', async () => {
    const { broker } = await respondWith([
      { partition: 0, errorCode: 0, records: await partitionWithABomb() },
    ])

    const { responses } = await broker.fetch(request())

    expect(responses[0].partitions[0].corruption).toMatchObject({ reason: 'length', offset: '2' })
  })

  test('carries no offset after a batch whose header could not be trusted', async () => {
    const forged = await compressedBatch({ codec: 'gzip', records: 3, lastOffsetDelta: -1 })
    const { broker } = await respondWith([{ partition: 0, errorCode: 0, records: forged }])

    const { responses } = await broker.fetch(request({ maxDecompressedBatchBytes: 511 }))
    const { corruption } = responses[0].partitions[0]

    expect(corruption).toMatchObject({ reason: 'count', offset: '0' })
    expect(corruption.error).not.toHaveProperty('nextOffset')
  })

  test('a corrupt checksum is a halt with no next offset', async () => {
    const wrongCrc = await compressedBatch({ codec: 'gzip', records: 3, crc: 0xdeadbeef })
    const { broker } = await respondWith([{ partition: 0, errorCode: 0, records: wrongCrc }])

    const { responses } = await broker.fetch(request())
    const { messages, corruption } = responses[0].partitions[0]

    expect(messages).toEqual([])
    expect(corruption).toMatchObject({ reason: 'checksum', offset: '0' })
    expect(corruption.error).not.toHaveProperty('nextOffset')
    expect(corruption.error).not.toHaveProperty('codec')
  })

  test.each([true, false])(
    'halts only the partition whose compressed batch does not decompress, with checkCrcs %s',
    async (checkCrcs) => {
      const junk = await compressedBatch({
        codec: 'gzip',
        records: 3,
        body: Buffer.from('this is not a gzip stream'),
      })
      const { broker } = await respondWith([
        { partition: 0, errorCode: 0, records: junk },
        {
          partition: 1,
          errorCode: 0,
          records: await compressedBatch({ codec: 'none', records: 2, baseOffset: 5n }),
        },
      ])

      const { responses } = await broker.fetch(request({ checkCrcs }))
      const [halted, healthy] = responses[0].partitions

      expect(halted.messages).toEqual([])
      expect(halted.corruption).toMatchObject({ reason: 'decompression', offset: '0' })
      expect(halted.corruption.error).toMatchObject({ codec: 'gzip', nextOffset: '3' })
      expect(offsetsOf(healthy)).toEqual(['5', '6'])
      expect(healthy).not.toHaveProperty('corruption')
    }
  )

  test('the consumer group hands its bound to every fetch it makes', async () => {
    const harness = await createFetchGroup({
      partitions: [0],
      fetchMaxVersion: 12,
      maxDecompressedBatchBytes: BOUND,
    })
    const fetch = jest.spyOn(harness.broker, 'fetch')

    await harness.group.fetch(NODE_ID)

    expect(fetch).toHaveBeenCalledWith(
      expect.objectContaining({ maxDecompressedBatchBytes: BOUND })
    )
  })

  test('the topic id version carries the bound the same way', async () => {
    const harness = await createFetchGroup({ partitions: [0], fetchMaxVersion: 18 })
    harness.setResponse(
      fetchResponse([{ partition: 0, errorCode: 0, records: await partitionWithABomb() }], {
        apiVersion: 18,
      })
    )

    const { responses } = await harness.broker.fetch({
      topics: [
        { topic: TOPIC, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1048576 }] },
      ],
      topicIds: new Map([[TOPIC, TOPIC_ID]]),
      maxDecompressedBatchBytes: BOUND,
    })

    expect(responses[0].partitions[0].corruption).toMatchObject({ reason: 'decompressed-size' })
  })
})

describe('Consumer > a batch that breaks the decompression bound, in the consumer group', () => {
  const KEY = `${TOPIC}|0`
  let harness
  let events
  let batches

  /**
   * Answers each Fetch as a broker would: only the partitions it asked for, from the offset it
   * asked for. Partition 1 is always healthy; partition 0 answers `zero` from offset 0 and healthy
   * batches from the offsets after it.
   * @param {Buffer} zero the records of partition 0 from offset 0
   */
  const brokerAnswer = (zero) => () => {
    const asked = harness.fetchRequestPartitions()
    const from = harness.fetchRequestOffsets()

    return fetchResponse(
      asked.map((partition, at) => ({
        partition,
        errorCode: 0,
        records:
          partition === 1 ? batches.healthy : from[at] !== '0' ? batches.after[from[at]] : zero,
      })),
      { apiVersion: 12 }
    )
  }

  beforeAll(async () => {
    batches = {
      bomb: await partitionWithABomb(),
      wrongCrc: await compressedBatch({ codec: 'gzip', records: 3, crc: 0xdeadbeef }),
      bombFirst: await compressedBatch({
        codec: 'gzip',
        body: await bombOf('gzip', 8),
        records: 3,
        lastOffsetDelta: 2,
      }),
      healthy: await compressedBatch({ codec: 'none', records: 2, baseOffset: 5n }),
      after: {
        1: await compressedBatch({ codec: 'none', records: 2, baseOffset: 1n }),
        7: await compressedBatch({ codec: 'none', records: 2, baseOffset: 7n }),
      },
    }
  })

  beforeEach(async () => {
    harness = await createFetchGroup({
      partitions: [0, 1],
      fetchMaxVersion: 12,
      maxDecompressedBatchBytes: BOUND,
    })
    harness.setResponse(brokerAnswer(batches.bomb))
    events = []
    harness.group.instrumentationEmitter.addListener('consumer.partition_halted', (event) =>
      events.push(event)
    )
  })

  const offsetsOfPartition = (fetched, partition) =>
    fetched.find((batch) => batch.partition === partition).messages.map(({ offset }) => offset)

  test('delivers the valid prefix and the other partition, and halts the bomb partition once', async () => {
    const fetched = await harness.group.fetch(NODE_ID)

    expect(offsetsOfPartition(fetched, 0)).toEqual(['0', '1'])
    expect(offsetsOfPartition(fetched, 1)).toEqual(['5', '6'])
    expect(harness.group.haltedPartitions.get(KEY)).toMatchObject({
      offset: '2',
      reason: 'decompressed-size',
    })
    expect(events).toHaveLength(1)
    expect(events[0].payload).toMatchObject({
      topic: TOPIC,
      partition: 0,
      offset: '2',
      reason: 'decompressed-size',
      codec: 'gzip',
      limit: BOUND,
      nextOffset: '7',
    })
    expect(events[0].payload.error).toBeInstanceOf(KafkaJSCorruptRecordError)
  })

  test('does not fetch the halted partition again, and does not advance past the batch on its own', async () => {
    await harness.group.fetch(NODE_ID)
    await harness.group.fetch(NODE_ID)

    expect(harness.fetchRequestPartitions()).toEqual([1])
    expect(harness.offsetCommit).not.toHaveBeenCalled()
    expect(events).toHaveLength(1)
  })

  test('resumes at the next offset once the application seeks there, and the halt is gone', async () => {
    await harness.group.fetch(NODE_ID)
    harness.group.seek({ topic: TOPIC, partition: 0, offset: events[0].payload.nextOffset })
    const fetched = await harness.group.fetch(NODE_ID)

    expect(harness.group.haltedPartitions.has(KEY)).toBe(false)
    expect(offsetsOfPartition(fetched, 0)).toEqual(['7', '8'])
    expect(events).toHaveLength(1)
  })

  test('halts again at the same batch after a seek back, as a new episode', async () => {
    await harness.group.fetch(NODE_ID)
    harness.group.seek({ topic: TOPIC, partition: 0, offset: '0' })
    await harness.group.fetch(NODE_ID)

    expect(events).toHaveLength(2)
  })

  test('halts a partition whose first batch is the bomb, with nothing delivered from it', async () => {
    harness.setResponse(brokerAnswer(batches.bombFirst))

    const fetched = await harness.group.fetch(NODE_ID)

    expect(offsetsOfPartition(fetched, 0)).toEqual([])
    expect(offsetsOfPartition(fetched, 1)).toEqual(['5', '6'])
    expect(harness.group.haltedPartitions.get(KEY)).toMatchObject({ offset: '0' })
    expect(events[0].payload).toMatchObject({ offset: '0', nextOffset: '3', codec: 'gzip' })
  })

  test('a seek to the next offset made inside the event resumes the partition', async () => {
    harness.group.instrumentationEmitter.addListener('consumer.partition_halted', ({ payload }) =>
      harness.group.seek({
        topic: payload.topic,
        partition: payload.partition,
        offset: payload.nextOffset,
      })
    )

    await harness.group.fetch(NODE_ID)
    const fetched = await harness.group.fetch(NODE_ID)

    expect(offsetsOfPartition(fetched, 0)).toEqual(['7', '8'])
    expect(harness.group.haltedPartitions.has(KEY)).toBe(false)
  })

  test('a checksum mismatch halts the partition with no next offset, and no second event follows recovery', async () => {
    harness.setResponse(brokerAnswer(batches.wrongCrc))

    await harness.group.fetch(NODE_ID)
    expect(harness.group.haltedPartitions.get(KEY)).toMatchObject({
      reason: 'checksum',
      offset: '0',
    })
    expect(events[0].payload.nextOffset).toBeUndefined()

    harness.group.seek({ topic: TOPIC, partition: 0, offset: '1' })
    await harness.group.fetch(NODE_ID)

    expect(events).toHaveLength(1)
    expect(harness.group.haltedPartitions.has(KEY)).toBe(false)
  })
})

describe('Consumer > a batch past the header ceiling', () => {
  const { HEADER_CEILING_BYTES, RECORD_CEILING_BYTES } = RecordBatchDecoder
  // At least 8 headers per batch, and a bound that lets a batch hold two records.
  const CEILING = Math.max(8, Math.ceil((RECORD_CEILING_BYTES * 2) / HEADER_CEILING_BYTES))
  const BOUND_FOR_CEILING = HEADER_CEILING_BYTES * CEILING

  const headers = (count) => Array.from({ length: count }, (_, n) => [`h${n}`, `v${n}`])
  /** One batch of one record at `offset` carrying `count` headers. */
  const oneRecord = (offset, count) =>
    recordBatch({ baseOffset: BigInt(offset), records: [record({ headers: headers(count) })] })

  /**
   * Partition 0: a batch one header over the ceiling (offset 0) and a valid batch after it
   * (offset 1). Partition 1: one batch that fills the ceiling at offset 5, whose headers cost the
   * answer's whole budget.
   */
  const partitions = () => [
    {
      partition: 0,
      errorCode: 0,
      records: Buffer.concat([oneRecord(0, CEILING + 1), oneRecord(1, 1)]),
    },
    { partition: 1, errorCode: 0, records: oneRecord(5, CEILING) },
  ]

  const headerCounts = (messages) => messages.map(({ headers }) => Object.keys(headers).length)

  test('the crossing batch marks its partition, and the answer defers headers it cannot pay for to their turn', async () => {
    const harness = await createFetchGroup({ partitions: [0, 1], fetchMaxVersion: 12 })
    harness.setResponse(fetchResponse(partitions(), { apiVersion: 12 }))

    const { responses } = await harness.broker.fetch(
      request({ maxDecompressedBatchBytes: BOUND_FOR_CEILING })
    )
    const [halted, deferred] = responses[0].partitions

    expect(offsetsOf(halted)).toEqual([])
    expect(halted.corruption).toMatchObject({ reason: 'count', offset: '0' })
    expect(halted.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
    expect(halted.corruption.error).toMatchObject({ limit: CEILING, offset: '0', nextOffset: '1' })
    expect(deferred).toMatchObject({ messages: [], deferred: true })

    const turn = await harness.broker.fetch(
      request({
        maxDecompressedBatchBytes: BOUND_FOR_CEILING,
        expansionTurn: { topic: TOPIC, partition: 1 },
      })
    )
    const healthy = turn.responses[0].partitions[1]
    expect(offsetsOf(healthy)).toEqual(['5'])
    expect(headerCounts(healthy.messages)).toEqual([CEILING])
    expect(healthy).not.toHaveProperty('corruption')
    expect(healthy).not.toHaveProperty('deferred')
  })

  test('the consumer group halts only the partition of the crossing batch and delivers the other on its turn', async () => {
    const harness = await createFetchGroup({
      partitions: [0, 1],
      fetchMaxVersion: 12,
      maxDecompressedBatchBytes: BOUND_FOR_CEILING,
    })
    harness.setResponse(() =>
      fetchResponse(
        partitions().filter(({ partition }) =>
          harness.fetchRequestPartitions().includes(partition)
        ),
        { apiVersion: 12 }
      )
    )
    const events = []
    harness.group.instrumentationEmitter.addListener('consumer.partition_halted', (event) =>
      events.push(event)
    )

    await harness.group.fetch(NODE_ID)

    expect(harness.group.haltedPartitions.get(`${TOPIC}|0`)).toMatchObject({
      offset: '0',
      reason: 'count',
    })
    expect(harness.group.haltedPartitions.has(`${TOPIC}|1`)).toBe(false)
    expect(events).toHaveLength(1)
    expect(events[0].payload).toMatchObject({
      topic: TOPIC,
      partition: 0,
      offset: '0',
      reason: 'count',
      limit: CEILING,
      nextOffset: '1',
    })

    const fetched = await harness.group.fetch(NODE_ID)

    expect(harness.fetchRequestPartitions()).toEqual([1])
    const healthy = fetched.find((fetchedBatch) => fetchedBatch.partition === 1)
    expect(offsetsOf(healthy)).toEqual(['5'])
    expect(events).toHaveLength(1)
  })
})

describe('Consumer > one decompression budget per Fetch answer', () => {
  const VALUE_BYTES = 4096
  /** The decompressed size of a batch of {@link valueBatch} with the default value size. */
  const RECORD_BYTES = record({ value: Buffer.alloc(VALUE_BYTES, 'a') }).length
  /** Room for two default batches and half of a third. */
  const TWO_AND_A_HALF = 2 * RECORD_BYTES + Math.floor(RECORD_BYTES / 2)

  /** One gzip batch at `offset` of one record whose value is `size` bytes of `a`. */
  const valueBatch = (offset, size = VALUE_BYTES) =>
    recordBatch({
      baseOffset: BigInt(offset),
      attributes: 1,
      records: [zlib.gzipSync(record({ value: Buffer.alloc(size, 'a') }))],
      count: 1,
    })

  /** An answer at `apiVersion` from `[partition, batches]` pairs, in that order. */
  const answer = (blocks, apiVersion = 12) =>
    fetchResponse(
      blocks.map(([partition, batches]) => ({
        partition,
        errorCode: 0,
        records: Buffer.concat(batches),
      })),
      { apiVersion }
    )

  const fetchOf = (partitions, extra) => ({
    topics: [
      {
        topic: TOPIC,
        partitions: partitions.map((partition) => ({
          partition,
          fetchOffset: '0',
          maxBytes: 1048576,
        })),
      },
    ],
    maxVersion: 12,
    ...extra,
  })

  /** The decoded partitions of one answer, after a Fetch of `partitions` with `extra` fields. */
  const decoded = async (blocks, partitions, extra, { apiVersion = 12 } = {}) => {
    const harness = await createFetchGroup({ partitions, fetchMaxVersion: apiVersion })
    harness.setResponse(answer(blocks, apiVersion))
    const { responses } = await harness.broker.fetch(fetchOf(partitions, extra))
    return responses[0].partitions
  }

  let decompress

  beforeEach(() => {
    decompress = jest.spyOn(gzipCodec, 'decompress')
  })

  afterEach(() => {
    decompress.mockRestore()
  })

  test('stops a partition at the batch that would exceed the budget, with no marker', async () => {
    const [partition] = await decoded(
      [[0, [0, 1, 2, 3].map((offset) => valueBatch(offset))]],
      [0],
      { maxDecompressedBatchBytes: TWO_AND_A_HALF }
    )

    expect(offsetsOf(partition)).toEqual(['0', '1'])
    expect(partition.deferred).toBe(true)
    expect(partition.nextBatchOffset).toBe('2')
    expect(partition).not.toHaveProperty('corruption')
  })

  test('hands a deferred partition no view of the response frame', async () => {
    const [partition] = await decoded(
      [[0, [0, 1, 2, 3].map((offset) => valueBatch(offset))]],
      [0],
      { maxDecompressedBatchBytes: TWO_AND_A_HALF }
    )

    expect(partition.deferred).toBe(true)
    expect(partition).not.toHaveProperty('rest')
  })

  test('shares the budget across partitions', async () => {
    const partitions = await decoded(
      [0, 1, 2, 3].map((partition) => [partition, [valueBatch(0)]]),
      [0, 1, 2, 3],
      { maxDecompressedBatchBytes: TWO_AND_A_HALF }
    )

    expect(partitions.map(offsetsOf)).toEqual([['0'], ['0'], [], []])
    expect(partitions.map(({ deferred }) => deferred === true)).toEqual([false, false, true, true])
    expect(partitions.every((partition) => !('corruption' in partition))).toBe(true)
  })

  test('defers at an exact zero remainder without calling the codec, in one partition', async () => {
    const [partition] = await decoded([[0, [0, 1, 2].map((offset) => valueBatch(offset))]], [0], {
      maxDecompressedBatchBytes: 2 * RECORD_BYTES,
    })

    expect(offsetsOf(partition)).toEqual(['0', '1'])
    expect(partition.deferred).toBe(true)
    expect(partition).not.toHaveProperty('corruption')
    expect(decompress).toHaveBeenCalledTimes(2)
  })

  test('defers at an exact zero remainder without calling the codec, across two partitions', async () => {
    const [first, second] = await decoded(
      [
        [0, [valueBatch(0), valueBatch(1)]],
        [1, [valueBatch(0)]],
      ],
      [0, 1],
      { maxDecompressedBatchBytes: 2 * RECORD_BYTES }
    )

    expect(offsetsOf(first)).toEqual(['0', '1'])
    expect(first).not.toHaveProperty('deferred')
    expect(offsetsOf(second)).toEqual([])
    expect(second.deferred).toBe(true)
    expect(second).not.toHaveProperty('corruption')
    expect(decompress).toHaveBeenCalledTimes(2)
  })

  test('builds the budget from the default limit when the request names none', async () => {
    const [partition] = await decoded([[0, [0, 1, 2, 3].map((offset) => valueBatch(offset))]], [0])

    expect(offsetsOf(partition)).toEqual(['0', '1', '2', '3'])
    expect(partition).not.toHaveProperty('deferred')
    expect(partition).not.toHaveProperty('corruption')
  })

  test('lets the first compressed batch use the whole limit', async () => {
    const [partition] = await decoded([[0, [valueBatch(0)]]], [0], {
      maxDecompressedBatchBytes: RECORD_BYTES,
    })

    expect(offsetsOf(partition)).toEqual(['0'])
    expect(partition).not.toHaveProperty('deferred')
  })

  test.each([12, 18])(
    'gives the turn partition its first batch at the full limit, at Fetch v%d',
    async (apiVersion) => {
      const blocks = [
        [0, [valueBatch(0), valueBatch(1)]],
        [1, [valueBatch(0), valueBatch(1)]],
      ]
      const byId = { maxVersion: apiVersion, topicIds: new Map([[TOPIC, TOPIC_ID]]) }
      const extra = {
        maxDecompressedBatchBytes: 2 * RECORD_BYTES,
        ...(apiVersion >= 13 ? byId : {}),
      }

      const plain = await decoded(blocks, [0, 1], extra, { apiVersion })
      const turned = await decoded(
        blocks,
        [0, 1],
        { ...extra, expansionTurn: { topic: TOPIC, partition: 1 } },
        { apiVersion }
      )

      expect(offsetsOf(plain[1])).toEqual([])
      expect(plain[1].deferred).toBe(true)
      expect(offsetsOf(turned[0])).toEqual(['0', '1'])
      expect(offsetsOf(turned[1])).toEqual(['0'])
      expect(turned[1].deferred).toBe(true)
    }
  )

  test('halts a turn batch above the limit with decompressed-size instead of deferring it', async () => {
    const [, partition] = await decoded(
      [
        [0, [valueBatch(0)]],
        [1, [valueBatch(0, 3 * VALUE_BYTES)]],
      ],
      [0, 1],
      {
        maxDecompressedBatchBytes: RECORD_BYTES + VALUE_BYTES,
        expansionTurn: { topic: TOPIC, partition: 1 },
      }
    )

    expect(offsetsOf(partition)).toEqual([])
    expect(partition).not.toHaveProperty('deferred')
    expect(partition.corruption).toMatchObject({ reason: 'decompressed-size', offset: '0' })
    expect(partition.corruption.error).toMatchObject({ limit: RECORD_BYTES + VALUE_BYTES })
  })

  test('defers right after an aborted batch under read_committed, delivering nothing aborted', async () => {
    const aborted = recordBatch({
      baseOffset: 0n,
      attributes: 0x11,
      producerId: 7n,
      producerEpoch: 0,
      records: [zlib.gzipSync(record({ value: Buffer.alloc(VALUE_BYTES, 'a') }))],
      count: 1,
    })
    const harness = await createFetchGroup({ partitions: [0], fetchMaxVersion: 12 })
    harness.setResponse(
      fetchResponse(
        [
          {
            partition: 0,
            errorCode: 0,
            records: Buffer.concat([aborted, valueBatch(1)]),
            abortedTransactions: [{ producerId: '7', firstOffset: '0' }],
          },
        ],
        { apiVersion: 12 }
      )
    )

    const { responses } = await harness.broker.fetch(
      fetchOf([0], {
        maxDecompressedBatchBytes: RECORD_BYTES + Math.floor(RECORD_BYTES / 2),
        isolationLevel: 1,
      })
    )
    const [partition] = responses[0].partitions
    const fetched = new Batch(TOPIC, '0', partition)

    expect(offsetsOf(partition)).toEqual(['0'])
    expect(partition).toMatchObject({ deferred: true, nextBatchOffset: '1' })
    expect(fetched.messages).toEqual([])
    expect(fetched.isEmpty()).toBe(true)
    expect(fetched.isEmptyDueToFiltering()).toBe(true)
    expect(fetched.lastOffset()).toBe('0')
  })

  describe('in the consumer group', () => {
    const BOUND = 16 * VALUE_BYTES
    /** Partition 0 sends nearly the whole bound in every answer. */
    const SUSTAINED_BYTES = BOUND - VALUE_BYTES / 2

    /** A v12 answer from `[partition, batches]` pairs; with sessions it keeps session 7. */
    const answerWith = (blocks, sessions) =>
      fetchResponse(
        blocks.map(([partition, batches]) => ({
          partition,
          errorCode: 0,
          records: Buffer.concat(batches),
        })),
        { apiVersion: 12, sessionId: sessions ? 7 : 0 }
      )

    /**
     * Answers each Fetch with both partitions from offset 0: partition 0 nearly fills the budget,
     * partition 1 holds one batch of `held` value bytes.
     * @param {number} held
     * @param {boolean} sessions whether the answer opens and keeps a Fetch session
     */
    const sustained = (held, sessions) =>
      answerWith(
        [
          [0, [valueBatch(0, SUSTAINED_BYTES)]],
          [1, [valueBatch(0, held)]],
        ],
        sessions
      )

    const groupWith = async (held, sessions) => {
      const harness = await createFetchGroup({
        partitions: [0, 1],
        fetchMaxVersion: 12,
        maxDecompressedBatchBytes: BOUND,
        fetchSessions: sessions,
      })
      harness.setResponse(sustained(held, sessions))
      const fetch = jest.spyOn(harness.broker, 'fetch')
      const events = []
      harness.group.instrumentationEmitter.addListener('consumer.partition_halted', (event) =>
        events.push(event)
      )
      return { harness, fetch, events }
    }

    const offsetsAt = (fetched, partition) =>
      fetched.find((batch) => batch.partition === partition).messages.map(({ offset }) => offset)

    test.each([false, true])(
      'names a deferred partition as the next Fetch turn and delivers it under sustained traffic, with fetch sessions %s',
      async (sessions) => {
        const { harness, fetch } = await groupWith(2 * VALUE_BYTES, sessions)

        const first = await harness.group.fetch(NODE_ID)
        const second = await harness.group.fetch(NODE_ID)

        expect(fetch).toHaveBeenCalledTimes(2)
        expect(fetch.mock.calls[0][0].expansionTurn).toBeNull()
        expect(fetch.mock.calls[1][0].expansionTurn).toEqual({ topic: TOPIC, partition: 1 })
        expect(offsetsAt(first, 0)).toEqual(['0'])
        expect(offsetsAt(first, 1)).toEqual([])
        expect(first.find((batch) => batch.partition === 1).isEmptyDueToFiltering()).toBe(false)
        expect(offsetsAt(second, 0)).toEqual(['0'])
        expect(offsetsAt(second, 1)).toEqual(['0'])
        expect(harness.group.deferredPartitions.size).toBe(0)
      }
    )

    test('halts a deferred batch above the limit on its turn, not deferring it again', async () => {
      const { harness, fetch, events } = await groupWith(BOUND + 1, false)

      await harness.group.fetch(NODE_ID)
      const deferredAfterFirst = [...harness.group.deferredPartitions.keys()]
      await harness.group.fetch(NODE_ID)

      expect(deferredAfterFirst).toEqual([`${TOPIC}|1`])
      expect(fetch.mock.calls[1][0].expansionTurn).toEqual({ topic: TOPIC, partition: 1 })
      expect(events).toHaveLength(1)
      expect(events[0].payload).toMatchObject({
        topic: TOPIC,
        partition: 1,
        offset: '0',
        reason: 'decompressed-size',
        limit: BOUND,
      })
      expect(harness.group.deferredPartitions.size).toBe(0)
    })

    test('resumes a cut-short partition at the deferred batch once the delivered records resolve', async () => {
      const harness = await createFetchGroup({
        partitions: [0],
        fetchMaxVersion: 12,
        maxDecompressedBatchBytes: 2 * RECORD_BYTES,
      })
      harness.setResponse(() => {
        const from = Number(harness.fetchRequestOffsets()[0])
        return answerWith(
          [[0, [0, 1, 2, 3].filter((offset) => offset >= from).map((o) => valueBatch(o))]],
          false
        )
      })

      const first = await harness.group.fetch(NODE_ID)
      const [cut] = first
      harness.group.resolveOffset({ topic: TOPIC, partition: 0, offset: cut.lastOffset() })
      const second = await harness.group.fetch(NODE_ID)

      expect(offsetsAt(first, 0)).toEqual(['0', '1'])
      expect(cut.lastOffset()).toBe('1')
      expect(harness.fetchRequestOffsets()).toEqual(['2'])
      expect(offsetsAt(second, 0)).toEqual(['2', '3'])
    })

    describe('the queue of deferred partitions', () => {
      const queued = (group) => [...group.deferredPartitions.keys()]

      /**
       * Partition 0 nearly fills the budget; partition 1 holds two batches and partition 2 one,
       * each too large for what is left.
       */
      const threePartitions = async () => {
        const harness = await createFetchGroup({
          partitions: [0, 1, 2],
          fetchMaxVersion: 12,
          maxDecompressedBatchBytes: BOUND,
        })
        harness.setResponse(
          answerWith(
            [
              [0, [valueBatch(0, SUSTAINED_BYTES)]],
              [1, [valueBatch(0, 2 * VALUE_BYTES), valueBatch(1, 2 * VALUE_BYTES)]],
              [2, [valueBatch(0, 2 * VALUE_BYTES)]],
            ],
            false
          )
        )
        return { harness, fetch: jest.spyOn(harness.broker, 'fetch') }
      }

      test('gives the turn to the oldest partition first, and a partition cut short again goes behind', async () => {
        const { harness, fetch } = await threePartitions()

        await harness.group.fetch(NODE_ID)
        const afterFirst = queued(harness.group)
        const second = await harness.group.fetch(NODE_ID)
        const afterSecond = queued(harness.group)
        await harness.group.fetch(NODE_ID)

        expect(afterFirst).toEqual([`${TOPIC}|1`, `${TOPIC}|2`])
        expect(fetch.mock.calls.map(([request]) => request.expansionTurn)).toEqual([
          null,
          { topic: TOPIC, partition: 1 },
          { topic: TOPIC, partition: 2 },
        ])
        expect(offsetsAt(second, 1)).toEqual(['0'])
        expect(afterSecond).toEqual([`${TOPIC}|2`, `${TOPIC}|1`])
      })

      test('keeps the turn until the partition is in an answer', async () => {
        const { harness, fetch } = await groupWith(2 * VALUE_BYTES, false)
        await harness.group.fetch(NODE_ID)

        harness.setResponse(answerWith([[0, [valueBatch(0, SUSTAINED_BYTES)]]], false))
        const without = await harness.group.fetch(NODE_ID)
        const queuedWithout = queued(harness.group)

        harness.setResponse(sustained(2 * VALUE_BYTES, false))
        const withIt = await harness.group.fetch(NODE_ID)

        expect(fetch.mock.calls[1][0].expansionTurn).toEqual({ topic: TOPIC, partition: 1 })
        expect(without.some((batch) => batch.partition === 1)).toBe(false)
        expect(queuedWithout).toEqual([`${TOPIC}|1`])
        expect(fetch.mock.calls[2][0].expansionTurn).toEqual({ topic: TOPIC, partition: 1 })
        expect(offsetsAt(withIt, 1)).toEqual(['0'])
        expect(harness.group.deferredPartitions.size).toBe(0)
      })

      test('drops a partition when a seek to it settles', async () => {
        const { harness } = await groupWith(2 * VALUE_BYTES, false)
        await harness.group.fetch(NODE_ID)
        expect(queued(harness.group)).toEqual([`${TOPIC}|1`])

        harness.group.seek({ topic: TOPIC, partition: 1, offset: '0' })
        await harness.group.seekOffsets([{ topic: TOPIC, partitions: [1] }])

        expect(harness.group.deferredPartitions.size).toBe(0)
      })

      test('drops the partitions of a topic that was recreated', async () => {
        const { harness } = await groupWith(2 * VALUE_BYTES, false)
        await harness.group.fetch(NODE_ID)
        expect(queued(harness.group)).toEqual([`${TOPIC}|1`])

        harness.group.invalidateTopic(TOPIC)

        expect(harness.group.deferredPartitions.size).toBe(0)
      })

      test('names no turn for queued partitions the request does not carry', async () => {
        const { group } = await createFetchGroup({ partitions: [0, 1] })
        group.deferPartition(TOPIC, 1)
        group.deferPartition('other-topic', 4)
        const entry = (topic, ...partitions) => ({
          topic,
          partitions: partitions.map((partition) => ({ partition })),
        })

        expect(group.expansionTurnFor([entry(TOPIC, 0)])).toBeNull()
        expect(group.expansionTurnFor([entry('other-topic', 4)])).toEqual({
          topic: 'other-topic',
          partition: 4,
        })
      })

      describe('on an applied assignment', () => {
        const assigned = async () => {
          const { group } = await createFetchGroup({ partitions: [0, 1] })
          group.partitionsPerSubscribedTopic = group.generatePartitionsPerSubscribedTopic()
          await group.applyRebalanceResult({ assignment: { [TOPIC]: [0, 1] } })
          group.deferPartition(TOPIC, 0)
          group.deferPartition(TOPIC, 1)
          return group
        }

        test('drops only the revoked partition on an incremental apply', async () => {
          const group = await assigned()

          await group.applyRebalanceResult(
            { assignment: { [TOPIC]: [0] } },
            { rebuildOffsets: false }
          )

          expect(queued(group)).toEqual([`${TOPIC}|0`])
        })

        test('drops every partition on a rebuild', async () => {
          const group = await assigned()

          await group.applyRebalanceResult({ assignment: { [TOPIC]: [0, 1] } })

          expect(group.deferredPartitions.size).toBe(0)
        })
      })
    })
  })
})
