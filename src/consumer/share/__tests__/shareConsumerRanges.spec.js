const {
  A,
  acquire,
  acquired,
  ackAnswer,
  deferred,
  fetchAnswer,
  flush,
  part,
  recordsHex,
  shareClient,
  until,
} = require('../../../../testHelpers/shareHarness')
const {
  batch,
  controlBatch,
  record,
} = require('../../../protocol/requests/fetch/__tests__/fixtures/recordBatchBytes')
const {
  compressedBatch,
} = require('../../../protocol/message/compression/fixtures/compressedBatch')
const { logLevel } = require('../../../../index')
const { gzipSync } = require('zlib')
const { ShareFetchLoop } = require('../shareFetchLoop')

/** Every timer the client owns is faked; socket answers still travel on real macrotasks. */
const FAKE = { doNotFake: ['setImmediate', 'queueMicrotask', 'nextTick', 'hrtime'] }
const FENCE = { errorCode: 110 }
const MAX_INT64 = 9223372036854775807n
const MISSING = 'Message does not belong to this handler call'
const TWO_PARTITIONS = {
  'topic-a': {
    topicId: A,
    partitions: [
      { leader: 0, epoch: 1 },
      { leader: 0, epoch: 1 },
    ],
  },
}

/**
 * @param {number} ms Fake milliseconds.
 * @returns {Promise<void>} Moves the fake clock and runs the client timers that fall due.
 */
const advance = (ms) => jest.advanceTimersByTimeAsync(ms)

/**
 * @param {object} frame A recorded ShareFetch or ShareAcknowledge frame.
 * @returns {object[]} The acknowledgement batches it carried, in wire order.
 */
const batchesOf = ({ fields }) =>
  fields.topics.flatMap((t) => t.partitions.flatMap((p) => p.acknowledgementBatches))

/**
 * @param {bigint} value An int64.
 * @returns {Buffer} Its eight big-endian bytes, as a frame carries an offset.
 */
const int64 = (value) => {
  const bytes = Buffer.alloc(8)
  bytes.writeBigInt64BE(value)
  return bytes
}

describe('public share range contract', () => {
  let h
  beforeEach(async () => {
    jest.useFakeTimers(FAKE)
    await advance(1000)
  })
  afterEach(async () => {
    try {
      await h?.close()
    } finally {
      h = undefined
      jest.useRealTimers()
      jest.restoreAllMocks()
    }
  })

  /**
   * @param {object} [options] `shareClient` options.
   * @returns {Promise<object>} A subscribed client whose public events are collected in `h.seen`.
   */
  const start = async (options) => {
    h = shareClient({ ...options })
    h.seen = { acks: [], stops: [], crashes: [] }
    const { events, on } = h.consumer
    on(events.ACKNOWLEDGE, ({ payload }) => h.seen.acks.push(payload))
    on(events.STOP, () => h.seen.stops.push(true))
    on(events.CRASH, ({ payload }) => h.seen.crashes.push(payload))
    await h.consumer.subscribe({ topics: ['topic-a'] })
    return h
  }
  /**
   * @param {object} config The `run` argument.
   * @returns {Promise<void>} Resolves once joined, with the heartbeat chain armed.
   */
  const run = async (config) => {
    await h.consumer.run(config)
    await flush()
  }
  /**
   * @param {number} count Heartbeat frames expected once the next tick's request was written.
   * @returns {Promise<void>}
   */
  const beat = async (count) => {
    await advance(50)
    await until(() => h.frames(76).length === count, `heartbeat frame ${count}`)
    await flush()
  }
  /** @returns {object[]} The final frames (ShareAcknowledge at epoch -1). */
  const finals = () => h.frames(79).filter(({ fields }) => fields.shareSessionEpoch === -1)
  /** @returns {Array<Array<string|null>>} Every public acknowledgement as [type, first, last, reason]. */
  const outcomes = () =>
    h.seen.acks.map(({ type, firstOffset, lastOffset, error }) => [
      type,
      firstOffset,
      lastOffset,
      error?.reason ?? null,
    ])

  describe('a halted record block', () => {
    const FIRST = batch({ baseOffset: 0n, records: [record({ key: 'k0', value: 'v' })] })
    const MARKER = controlBatch({ baseOffset: 2n })
    const failed = (forged) => batch({ records: [record({ key: 'k3', value: 'x' })], ...forged })
    const HALTS = [
      ['a checksum mismatch at the next offset', () => failed({ baseOffset: 3n, crc: 1 })],
      [
        'a checksum mismatch with unrelated base and delta',
        () => failed({ baseOffset: 5000n, lastOffsetDelta: 900000, crc: 1 }),
      ],
      ['a length below the magic 2 header', () => failed({ baseOffset: 3n, length: 20 })],
      ['an unknown magic byte', () => failed({ baseOffset: 3n, magic: 3 })],
      ['a record count the bytes cannot hold', () => failed({ baseOffset: 3n, count: 50 })],
      ...[
        ['a gzip body above the decompressed byte ceiling', { baseOffset: 3n }],
        [
          'a gzip body above the byte ceiling with unrelated base and delta',
          { baseOffset: 5000n, lastOffsetDelta: 900000 },
        ],
      ].map(([title, fields]) => [
        title,
        () =>
          compressedBatch({
            codec: 'gzip',
            records: 1,
            body: gzipSync(record({ key: 'k3', value: 'x'.repeat(2048) })),
            ...fields,
          }),
        // The record budget of the block's three records, so only the byte ceiling halts it.
        1536,
      ]),
      [
        'a gzip body that does not decompress',
        () =>
          compressedBatch({
            codec: 'gzip',
            records: 1,
            baseOffset: 3n,
            body: Buffer.from('not a gzip stream'),
          }),
      ],
    ]

    // Keep every row at callback arity so Jest cannot pass `done` as the optional byte limit.
    test.each(HALTS.map(([title, build, byteLimit]) => [title, build, byteLimit]))(
      'releases a halted undecoded remainder compactly after %s',
      async (_, build, byteLimit) => {
        const logs = []
        await start({
          share: { maxDecompressedBatchBytes: byteLimit },
          kafka: {
            logLevel: logLevel.ERROR,
            logCreator:
              () =>
              ({ log }) =>
                logs.push(log),
          },
        })
        const records = Buffer.concat([FIRST, MARKER, await build()]).toString('hex')
        h.script('ShareFetch', [
          fetchAnswer([part({ partition: 0, acquire: [acquired(0, 1000000)], records })]),
        ])
        const handled = []
        await run({ eachMessage: async ({ message }) => handled.push(message.offset) })
        await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 3, 'the settlement')
        expect(handled).toEqual(['0'])
        expect(batchesOf(h.frames(78)[1])).toEqual([
          { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
          { firstOffset: '1', lastOffset: '2', acknowledgeTypes: [0] },
          { firstOffset: '3', lastOffset: '1000000', acknowledgeTypes: [2] },
        ])
        expect(outcomes()).toEqual([
          ['accept', '0', '0', null],
          ['gap', '1', '2', null],
          ['release', '3', '1000000', null],
        ])
        const halts = logs.filter(({ message }) => message === 'Share fetch decoding halted')
        expect(halts).toHaveLength(1)
        if (byteLimit !== undefined) {
          expect(halts[0].error).toMatchObject({
            name: 'KafkaJSCorruptRecordError',
            reason: 'decompressed-size',
            codec: 'gzip',
            limit: 1536,
          })
        }
        expect(h.seen.crashes).toEqual([])
      }
    )
  })

  describe('one decompression budget per fetch answer', () => {
    // One record of 600 bytes per batch; the budget fits one such batch and half of another.
    const BODY = record({ key: 'k', value: 'x'.repeat(600) }).length
    const BUDGET = BODY + Math.floor(BODY / 2)
    const HALTED = 'Share fetch decoding halted'
    const DEFERRED = 'Share fetch answer reached its decompression budget'

    /**
     * @param {bigint} baseOffset
     * @param {number} [records=1] Records in the batch, each with a 600-byte value.
     * @param {number} [size=600] The value size of each record.
     * @returns {Promise<Buffer>} A gzip batch.
     */
    const gzipBatch = (baseOffset, records = 1, size = 600) =>
      compressedBatch({
        codec: 'gzip',
        records,
        baseOffset,
        body: gzipSync(
          Buffer.concat(
            Array.from({ length: records }, (_, n) =>
              record({ offsetDelta: n, key: 'k', value: 'x'.repeat(size) })
            )
          )
        ),
      })

    /**
     * @param {...Promise<Buffer>} batches
     * @returns {Promise<string>} The batches as one records block, in hex.
     */
    const block = async (...batches) => Buffer.concat(await Promise.all(batches)).toString('hex')

    /**
     * Starts a client whose share decode uses `limit` as `maxDecompressedBatchBytes`.
     * @param {number} limit The per-batch bound, also the answer's budget.
     * @param {object} [options] More `shareClient` options.
     * @returns {Promise<object[]>} The log entries the client writes, filled as it runs.
     */
    const startWithBudget = async (limit, options) => {
      const logs = []
      await start({
        ...options,
        share: { ...options?.share, maxDecompressedBatchBytes: limit },
        kafka: {
          logLevel: logLevel.DEBUG,
          logCreator:
            () =>
            ({ log }) =>
              logs.push(log),
        },
      })
      return logs
    }

    /**
     * @param {object[]} logs
     * @param {string} message
     * @returns {object[]} The entries with that message.
     */
    const logged = (logs, message) => logs.filter((log) => log.message === message)

    /**
     * @param {number} count Batches, at offsets 0 to count - 1.
     * @returns {Array<Promise<Buffer>>} One single-record gzip batch per offset.
     */
    const batches = (count) => Array.from({ length: count }, (_, n) => gzipBatch(BigInt(n)))

    /**
     * @param {number} first First offset.
     * @param {number} last Last offset.
     * @returns {object[]} One accept batch per offset, as each decoded part acknowledges its own.
     */
    const accepts = (first, last) =>
      Array.from({ length: last - first + 1 }, (_, n) => ({
        firstOffset: String(first + n),
        lastOffset: String(first + n),
        acknowledgeTypes: [1],
      }))

    test('hands every batch of an answer over in parts, one budget each, and fetches again only after the last part', async () => {
      const logs = await startWithBudget(BUDGET)
      h.script('ShareFetch', [
        fetchAnswer([
          part({ partition: 0, acquire: [acquired(0, 5)], records: await block(...batches(6)) }),
        ]),
      ])
      const journal = []
      const decodePart = ShareFetchLoop.prototype.decodePart
      jest.spyOn(ShareFetchLoop.prototype, 'decodePart').mockImplementation(function () {
        journal.push('decode')
        return decodePart.call(this)
      })
      await run({
        eachMessage: async ({ message }) => journal.push([message.offset, h.frames(78).length]),
      })
      await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 6, 'the settlement')
      expect(journal).toEqual([
        ['0', 1],
        'decode',
        ['1', 1],
        'decode',
        ['2', 1],
        'decode',
        ['3', 1],
        'decode',
        ['4', 1],
        'decode',
        ['5', 1],
      ])
      expect(batchesOf(h.frames(78)[1])).toEqual(accepts(0, 5))
      expect(outcomes()).toEqual(accepts(0, 5).map(({ firstOffset: o }) => ['accept', o, o, null]))
      expect(logged(logs, HALTED)).toEqual([])
      expect(logged(logs, DEFERRED)).toEqual([
        expect.objectContaining({ partition: 0, firstOffset: '1' }),
      ])
      expect(h.seen.crashes).toEqual([])
    })

    test.each([
      ['record_limit', 2],
      ['batch_optimized', 1],
    ])('delivers two records in %s mode with maxRecords %i', async (acquireMode, maxRecords) => {
      await startWithBudget(BUDGET, { share: { acquireMode, maxRecords } })
      h.script('ShareFetch', [
        fetchAnswer([
          part({ partition: 0, acquire: [acquired(0, 1)], records: await block(...batches(2)) }),
        ]),
      ])
      const handled = []
      await run({ eachMessage: async ({ message }) => handled.push(message.offset) })
      await until(() => h.seen.acks.length === 2, 'both records settled')
      expect(handled).toEqual(['0', '1'])
      expect(h.seen.crashes).toEqual([])
    })

    test.each([BUDGET, BUDGET * 4])(
      'rejects an over-limit answer across partitions before dispatch with byte budget %i',
      async (limit) => {
        await startWithBudget(limit, { topics: TWO_PARTITIONS, share: { maxRecords: 3 } })
        const records = await block(...batches(2))
        h.script('ShareFetch', [
          fetchAnswer(
            [0, 1].map((partition) => part({ partition, acquire: [acquired(0, 1)], records }))
          ),
        ])
        const eachMessage = jest.fn()
        await run({ eachMessage })
        await until(() => h.seen.crashes.length > 0, 'the record limit failure')
        expect(h.seen.crashes[0].error.message).toContain('maxRecords')
        expect(eachMessage).not.toHaveBeenCalled()
      }
    )

    test('shares each part budget across the partitions of the answer, in answer order', async () => {
      await startWithBudget(BUDGET, { topics: TWO_PARTITIONS })
      h.script('ShareFetch', [
        fetchAnswer([
          part({ partition: 0, acquire: [acquired(0, 1)], records: await block(...batches(2)) }),
          part({ partition: 1, acquire: [acquired(0, 1)], records: await block(...batches(2)) }),
        ]),
      ])
      const handled = []
      await run({
        eachMessage: async ({ partition, message }) =>
          handled.push([partition, message.offset, h.frames(78).length]),
      })
      await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 4, 'the settlement')
      expect(handled).toEqual([
        [0, '0', 1],
        [0, '1', 1],
        [1, '0', 1],
        [1, '1', 1],
      ])
      const second = h.frames(78)[1].fields.topics[0].partitions
      expect(
        second.map(({ partitionIndex, acknowledgementBatches }) => [
          partitionIndex,
          acknowledgementBatches,
        ])
      ).toEqual([
        [0, accepts(0, 1)],
        [1, accepts(0, 1)],
      ])
      expect(
        h.seen.acks.map(({ partition, type, firstOffset }) => [partition, type, firstOffset]).sort()
      ).toEqual([
        [0, 'accept', '0'],
        [0, 'accept', '1'],
        [1, 'accept', '0'],
        [1, 'accept', '1'],
      ])
      expect(h.seen.crashes).toEqual([])
    })

    test('halts a single batch above the budget when its part starts with it, instead of cutting again', async () => {
      const logs = await startWithBudget(BUDGET)
      h.script('ShareFetch', [
        fetchAnswer([
          part({
            partition: 0,
            acquire: [acquired(0, 1)],
            records: await block(gzipBatch(0n), gzipBatch(1n, 1, 4 * BODY)),
          }),
        ]),
      ])
      const handled = []
      await run({ eachMessage: async ({ message }) => handled.push(message.offset) })
      await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 2, 'the settlement')
      expect(handled).toEqual(['0'])
      expect(batchesOf(h.frames(78)[1])).toEqual([
        { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
        { firstOffset: '1', lastOffset: '1', acknowledgeTypes: [2] },
      ])
      expect(outcomes()).toEqual([
        ['accept', '0', '0', null],
        ['release', '1', '1', null],
      ])
      expect(logged(logs, DEFERRED)).toHaveLength(1)
      const halts = logged(logs, HALTED)
      expect(halts).toHaveLength(1)
      expect(halts[0].error).toMatchObject({
        name: 'KafkaJSCorruptRecordError',
        reason: 'decompressed-size',
        codec: 'gzip',
        limit: BUDGET,
      })
      expect(h.seen.crashes).toEqual([])
    })

    test('leaves an answer under the budget unchanged', async () => {
      const logs = await startWithBudget(3 * BODY)
      h.script('ShareFetch', [
        fetchAnswer([
          part({
            partition: 0,
            acquire: [acquired(0, 1)],
            records: await block(gzipBatch(0n), gzipBatch(1n)),
          }),
        ]),
      ])
      const handled = []
      await run({ eachMessage: async ({ message }) => handled.push(message.offset) })
      await until(() => h.frames(78).length >= 2, 'the acknowledging fetch')
      expect(handled).toEqual(['0', '1'])
      expect(batchesOf(h.frames(78)[1])).toEqual([
        { firstOffset: '0', lastOffset: '1', acknowledgeTypes: [1] },
      ])
      expect(logged(logs, DEFERRED)).toEqual([])
      expect(logged(logs, HALTED)).toEqual([])
    })

    test('starts no handler on the undecoded rest of an answer once stop was called, and releases it in the final', async () => {
      await startWithBudget(BUDGET)
      h.script('ShareFetch', [
        fetchAnswer([
          part({ partition: 0, acquire: [acquired(0, 3)], records: await block(...batches(4)) }),
        ]),
      ])
      const handled = []
      let stopping
      await run({
        eachMessage: async ({ message }) => {
          handled.push(message.offset)
          if (message.offset === '1') stopping = h.consumer.stop()
        },
      })
      await until(() => stopping !== undefined, 'the stop call')
      await stopping
      await until(() => h.seen.acks.length === 3, 'the final settlement')
      expect(handled).toEqual(['0', '1'])
      expect(h.frames(78)).toHaveLength(1)
      expect(finals()).toHaveLength(1)
      expect(batchesOf(finals()[0])).toEqual([
        { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
        { firstOffset: '1', lastOffset: '1', acknowledgeTypes: [1] },
        { firstOffset: '2', lastOffset: '3', acknowledgeTypes: [2] },
      ])
      expect(outcomes()).toEqual([
        ['accept', '0', '0', null],
        ['accept', '1', '1', null],
        ['release', '2', '3', null],
      ])
      expect(h.seen.crashes).toEqual([])
    })
  })

  describe('int64 endpoints', () => {
    test.each(['9007199254740993', '9223372036854775807'])(
      'preserves int64 endpoints through bytes and results (%s)',
      async (offset) => {
        await start()
        h.script('ShareFetch', [
          fetchAnswer([
            part({
              partition: 0,
              acquire: [acquired(offset, offset)],
              records: recordsHex(BigInt(offset), ['v']),
            }),
          ]),
        ])
        const seen = []
        await run({ eachMessage: async ({ message }) => seen.push(message.offset) })
        await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 1, 'the settlement')
        expect(seen).toEqual([offset])
        expect(batchesOf(h.frames(78)[1])).toEqual([
          { firstOffset: offset, lastOffset: offset, acknowledgeTypes: [1] },
        ])
        const written = h.cluster
          .sockets()
          .flatMap(({ writes }) => writes)
          .filter((frame) => frame.readInt16BE(4) === 78)
        expect(written.filter((frame) => frame.includes(int64(BigInt(offset))))).toHaveLength(1)
        const rounded = BigInt(Number(offset))
        expect(String(rounded)).not.toBe(offset)
        if (rounded <= MAX_INT64) {
          expect(written.some((frame) => frame.includes(int64(rounded)))).toBe(false)
        }
        expect(h.seen.acks[0]).toMatchObject({
          firstOffset: offset,
          lastOffset: offset,
          type: 'accept',
          error: null,
        })
      }
    )

    test('keeps negative and overflowing offsets inside the local validator', async () => {
      await start()
      h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['a'])])])
      const attempts = []
      const offsets = []
      await run({
        eachBatch: async ({ batch: delivered, acknowledge, renew }) => {
          offsets.push(...delivered.messages.map(({ offset }) => offset))
          const refused = [
            () => acknowledge({ offset: '-1' }, 'accept'),
            () => acknowledge({ offset: '9223372036854775808' }, 'accept'),
            () => acknowledge({ offset: -1 }, 'accept'),
            () => renew([{ offset: '-1' }]),
            () => renew([{ offset: '9223372036854775808' }]),
          ]
          for (const attempt of refused) {
            try {
              attempt()
              attempts.push('accepted')
            } catch (error) {
              attempts.push([error.name, error.message])
            }
          }
        },
      })
      await until(() => h.frames(78).length >= 2 && h.seen.acks.length === 1, 'the settlement')
      expect(offsets).toEqual(['0'])
      expect(attempts).toEqual(Array(5).fill(['KafkaJSNonRetriableError', MISSING]))
      expect(h.frames(79)).toHaveLength(0)
      expect(h.frames(78).flatMap(batchesOf)).toEqual([
        { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
      ])
    })
  })

  describe('acknowledgement answers', () => {
    const SECOND_PARTITION = { topics: TWO_PARTITIONS }

    test('fails omitted partitions and ignores consumed or stale replies', async () => {
      await start(SECOND_PARTITION)
      h.script('ShareFetch', [
        fetchAnswer([acquire(0, 0, ['a']), acquire(1, 0, ['b'])]),
        () => fetchAnswer([part({ partition: 0 })]),
      ])
      await run({ eachMessage: async () => {} })
      await until(() => h.seen.acks.length === 2, 'both settlements')
      expect(h.seen.acks.map(({ partition, type }) => [partition, type])).toEqual([
        [0, 'accept'],
        [1, 'accept'],
      ])
      expect(h.seen.acks[0].error).toBeNull()
      expect(h.seen.acks[1].error).toMatchObject({
        name: 'KafkaJSShareAcknowledgementError',
        reason: 'rejected-by-broker',
        partition: 1,
        ranges: [{ firstOffset: '0', lastOffset: '0' }],
      })
      expect(h.seen.acks[1].error.cause.message).toBe(
        'Acknowledgement response omitted a partition'
      )
      await advance(50)
      await until(() => h.frames(78).length >= 3, 'the next quiet fetch')
      await flush()
      expect(h.frames(78).slice(2).flatMap(batchesOf)).toEqual([])
      expect(h.seen.acks).toHaveLength(2)
    })

    test('fails a repeated partition and settles a later equal-offset acquisition on its own', async () => {
      await start(SECOND_PARTITION)
      h.script('ShareFetch', [
        fetchAnswer([acquire(0, 0, ['a']), acquire(1, 0, ['b'])]),
        fetchAnswer([part({ partition: 0 }), part({ partition: 0 }), part({ partition: 1 })]),
        fetchAnswer([acquire(0, 0, ['a'])]),
      ])
      const handled = []
      await run({ eachMessage: async ({ partition }) => handled.push(partition) })
      await until(() => h.seen.acks.length === 3 && handled.length === 3, 'all settlements')
      expect(handled).toEqual([0, 1, 0])
      expect(h.seen.acks.map(({ partition, type }) => [partition, type])).toEqual([
        [0, 'accept'],
        [1, 'accept'],
        [0, 'accept'],
      ])
      expect(h.seen.acks[0].error).toMatchObject({
        reason: 'rejected-by-broker',
        partition: 0,
        ranges: [{ firstOffset: '0', lastOffset: '0' }],
      })
      expect(h.seen.acks[0].error.cause.message).toBe(
        'Acknowledgement response repeated a partition'
      )
      expect(h.seen.acks[1].error).toBeNull()
      expect(h.seen.acks[2].error).toBeNull()
      await advance(50)
      await flush()
      expect(h.seen.acks).toHaveLength(3)
    })

    test('ignores a consumed reply that arrives again and settles a later equal-offset acquisition once', async () => {
      await start()
      const redelivery = (deliveryCount) =>
        fetchAnswer([
          part({
            partition: 0,
            acquire: [acquired(0, 0, deliveryCount)],
            records: recordsHex(0, ['v']),
          }),
        ])
      h.script('ShareFetch', [redelivery(1), redelivery(2)])
      const second = h.hold({
        api: 'ShareFetch',
        match: ({ fields }) => fields.shareSessionEpoch === 1,
      })
      const third = h.hold({
        api: 'ShareFetch',
        match: ({ fields }) => fields.shareSessionEpoch === 2,
      })
      const counts = []
      await run({ eachMessage: async ({ message }) => counts.push(message.deliveryCount) })
      await second.arrived()
      const socket = h.cluster.sockets()[second.call.generation - 1]
      const replies = []
      const deliver = socket.emit.bind(socket)
      socket.emit = (name, ...args) => {
        if (name === 'data') replies.push(Buffer.from(args[0]))
        return deliver(name, ...args)
      }
      second.release()
      await third.arrived()
      expect(counts).toEqual([1, 2])
      expect(batchesOf(third.call)).toEqual([
        { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
      ])
      expect(outcomes()).toEqual([['accept', '0', '0', null]])
      expect(replies).toHaveLength(1)
      socket.emit('data', replies[0])
      await flush()
      expect(outcomes()).toEqual([['accept', '0', '0', null]])
      expect(h.frames(78)).toHaveLength(3)
      third.release(fetchAnswer([part({ partition: 0, ack: 3 })]))
      await until(() => h.seen.acks.length === 2, 'the answer to the second acknowledgement')
      expect(outcomes()).toEqual([
        ['accept', '0', '0', null],
        ['accept', '0', '0', 'rejected-by-broker'],
      ])
      expect(counts).toEqual([1, 2])
      expect(h.seen.crashes).toEqual([])
    })
  })

  test('distinguishes repeated renewal outcomes from terminal outcomes', async () => {
    await start()
    const confirming = h.hold({
      api: 'ShareFetch',
      match: ({ fields }) => fields.shareSessionEpoch === 3,
    })
    h.script('ShareFetch', [
      fetchAnswer([
        part({
          partition: 0,
          acquire: [acquired(0, 1000000)],
          records: recordsHex(0, ['a']),
        }),
      ]),
    ])
    h.script('ShareAcknowledge', [
      ackAnswer([{ partition: 0 }], { acquisitionLockTimeoutMs: 2000 }),
      ackAnswer([{ partition: 0 }], { acquisitionLockTimeoutMs: 3000 }),
    ])
    const durations = []
    await run({
      eachMessage: async ({ renew }) => {
        durations.push(await renew())
        durations.push(await renew())
      },
    })
    await confirming.arrived()
    expect(h.consumer.acquisitionLockTimeoutMs()).toBe(3000)
    confirming.release()
    await until(() => h.seen.acks.length === 4, 'two renewals and two terminal outcomes')
    expect(durations).toEqual([2000, 3000])
    expect(outcomes()).toEqual([
      ['renew', '0', '0', null],
      ['renew', '0', '0', null],
      ['accept', '0', '0', null],
      ['gap', '1', '1000000', null],
    ])
    expect(Object.keys(h.seen.acks[3])).not.toContain('offsets')
    const renewals = h.frames(79)
    expect(renewals.map(({ fields }) => fields.isRenewAck)).toEqual([true, true])
    expect(renewals.map(batchesOf)).toEqual([
      [{ firstOffset: '0', lastOffset: '0', acknowledgeTypes: [4] }],
      [{ firstOffset: '0', lastOffset: '0', acknowledgeTypes: [4] }],
    ])
    expect(batchesOf(h.frames(78)[1])).toEqual([
      { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
      { firstOffset: '1', lastOffset: '1000000', acknowledgeTypes: [0] },
    ])
    expect(h.consumer.acquisitionLockTimeoutMs()).toBe(15000)
  })

  describe('a forced close', () => {
    test.each([
      ['confirmed', ackAnswer([{ partition: 0 }]), null],
      ['refused by the broker', ackAnswer([{ partition: 0, code: 121 }]), 'rejected-by-broker'],
    ])(
      'transfers one captured terminal subset without ordinary lost duplication when the final is %s',
      async (_, answer, reason) => {
        await start()
        h.script('ShareFetch', [
          fetchAnswer([
            part({
              partition: 0,
              acquire: [acquired(0, 7)],
              records: recordsHex(0, ['a', 'b', 'c', 'd', 'e']),
            }),
          ]),
        ])
        h.script('ShareGroupHeartbeat', [undefined, FENCE])
        h.script('ShareAcknowledge', [answer])
        const gate = deferred()
        const decided = deferred()
        let stopping
        await run({
          eachBatch: async ({ batch: delivered, acknowledge }) => {
            acknowledge(delivered.messages[0], 'accept')
            acknowledge(delivered.messages[1], 'reject')
            decided.resolve()
            await gate.promise
          },
        })
        h.consumer.on(h.consumer.events.ACKNOWLEDGE, () => {
          if (stopping) return
          stopping = h.consumer.stop()
          throw new Error('observer')
        })
        await decided.promise
        await beat(2)
        await until(() => h.seen.acks.length === 4 && h.seen.stops.length === 1, 'every outcome')
        await stopping
        expect(batchesOf(finals()[0])).toEqual([
          { firstOffset: '0', lastOffset: '1', acknowledgeTypes: [1, 3] },
          { firstOffset: '5', lastOffset: '7', acknowledgeTypes: [0] },
        ])
        expect(outcomes()).toEqual([
          ['release', '2', '4', 'membership-lost'],
          ['accept', '0', '0', reason],
          ['reject', '1', '1', reason],
          ['gap', '5', '7', reason],
        ])
        expect(finals()).toHaveLength(1)
        expect(h.frames(76).filter(({ fields }) => fields.memberEpoch === -1)).toHaveLength(0)
        gate.resolve()
      }
    )

    test('captures unstarted releases and the gap without an ordinary loss report', async () => {
      await start()
      h.script('ShareFetch', [
        fetchAnswer([
          part({
            partition: 0,
            acquire: [acquired(0, 6)],
            records: recordsHex(0, ['a', 'b', 'c', 'd']),
          }),
        ]),
      ])
      h.script('ShareGroupHeartbeat', [undefined, FENCE])
      const gate = deferred()
      const decided = deferred()
      const started = []
      await run({
        eachMessage: async ({ message, acknowledge }) => {
          started.push(message.offset)
          acknowledge('reject')
          decided.resolve()
          await gate.promise
        },
      })
      await decided.promise
      await beat(2)
      await until(() => finals().length === 1 && h.seen.acks.length === 3, 'the captured final')
      expect(started).toEqual(['0'])
      expect(batchesOf(finals()[0])).toEqual([
        { firstOffset: '0', lastOffset: '3', acknowledgeTypes: [3, 2, 2, 2] },
        { firstOffset: '4', lastOffset: '6', acknowledgeTypes: [0] },
      ])
      expect(outcomes()).toEqual([
        ['reject', '0', '0', null],
        ['release', '1', '3', null],
        ['gap', '4', '6', null],
      ])
      gate.resolve()
    })

    /**
     * Fences a run whose handler decided record 0 and never returns, so its captured final carries
     * one accept; the final is held at the wire when `hold` is set.
     * @param {boolean} hold Whether the test holds the final's answer.
     * @returns {Promise<{final: object|null, gate: object}>} The held final, if any.
     */
    const fenceWithFinal = async (hold) => {
      await start()
      h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['a'])])])
      h.script('ShareGroupHeartbeat', [undefined, FENCE])
      const final = hold ? h.hold({ api: 'ShareAcknowledge' }) : null
      const gate = deferred()
      const decided = deferred()
      await run({
        eachMessage: async ({ acknowledge }) => {
          acknowledge('accept')
          decided.resolve()
          await gate.promise
        },
      })
      await decided.promise
      await beat(2)
      return { final, gate }
    }

    test('never labels a lost final result accepted', async () => {
      const { final, gate } = await fenceWithFinal(true)
      await final.arrived()
      expect(final.call.fields.shareSessionEpoch).toBe(-1)
      expect(batchesOf(final.call)).toEqual([
        { firstOffset: '0', lastOffset: '0', acknowledgeTypes: [1] },
      ])
      await flush()
      expect(h.seen.acks).toEqual([])
      await advance(5000)
      await until(() => h.seen.acks.length === 1, 'the lost settlement')
      expect(outcomes()).toEqual([['accept', '0', '0', 'session-lost']])
      final.release()
      await flush()
      expect(h.seen.acks).toHaveLength(1)
      expect(finals()).toHaveLength(1)
      gate.resolve()
    })

    test('reports a confirmed final as accepted exactly once', async () => {
      const { gate } = await fenceWithFinal(false)
      await until(() => h.seen.acks.length === 1, 'the confirmed settlement')
      await flush()
      expect(outcomes()).toEqual([['accept', '0', '0', null]])
      expect(finals()).toHaveLength(1)
      gate.resolve()
    })
  })
})
