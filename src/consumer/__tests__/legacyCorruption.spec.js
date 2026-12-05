const { KafkaJSCorruptRecordError } = require('../../errors')
const {
  entryOf,
  plain,
  flipped,
  withMagic,
  innerEntries,
  wrapperEntry,
} = require('../../protocol/messageSet/fixtures/legacyBytes')
const {
  TOPIC,
  NODE_ID,
  fetchResponse,
  createFetchGroup,
  trackFixtures,
} = require('./fixtures/fetchHarness')

trackFixtures()

// 65,536 / 512: a record ceiling of 128 inner messages per wrapper
const BOUND = 65536

/** Magic 1 messages at offsets 0 to 3 whose third (offset 2) has a wrong checksum. */
const withBadThird = () =>
  Buffer.concat([
    entryOf(0, plain(1, 0)),
    entryOf(1, plain(1, 1)),
    entryOf(2, flipped(plain(1, 2))),
    entryOf(3, plain(1, 3)),
  ])

/** Magic 1 messages at offsets 5 and 6. */
const healthy = () => Buffer.concat([entryOf(5, plain(1, 5)), entryOf(6, plain(1, 6))])

const offsetsOf = (partition) => partition.messages.map(({ offset }) => offset)

describe('Consumer > a corrupt legacy message, at the Fetch response', () => {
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

  /** Answers every Fetch with `zero` for partition 0 and healthy messages for partition 1. */
  const fetchWith = async (zero, extra) => {
    const harness = await createFetchGroup({ partitions: [0, 1], fetchMaxVersion: 12 })
    harness.setResponse(
      fetchResponse(
        [
          { partition: 0, errorCode: 0, records: zero },
          { partition: 1, errorCode: 0, records: healthy() },
        ],
        { apiVersion: 12 }
      )
    )
    const { responses } = await harness.broker.fetch(request(extra))
    return responses[0].partitions
  }

  test('keeps the messages before it, names it and leaves the other partition alone', async () => {
    const [halted, other] = await fetchWith(withBadThird())

    expect(offsetsOf(halted)).toEqual(['0', '1'])
    expect(halted.corruption).toMatchObject({ reason: 'checksum', offset: '2' })
    expect(halted.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
    expect(halted.corruption.error).not.toHaveProperty('nextOffset')
    expect(offsetsOf(other)).toEqual(['5', '6'])
    expect(other).not.toHaveProperty('corruption')
  })

  test('delivers the message with the wrong checksum when checkCrcs is off', async () => {
    const [partition] = await fetchWith(withBadThird(), { checkCrcs: false })

    expect(offsetsOf(partition)).toEqual(['0', '1', '2', '3'])
    expect(partition).not.toHaveProperty('corruption')
  })

  test('a legacy wrapper over the record ceiling halts its partition and not the other one', async () => {
    const wrapper = await wrapperEntry({ magic: 1, inner: innerEntries(1, 129), offset: '1000' })
    const [halted, other] = await fetchWith(Buffer.concat([entryOf(0, plain(1, 0)), wrapper]), {
      maxDecompressedBatchBytes: BOUND,
    })

    expect(offsetsOf(halted)).toEqual(['0'])
    expect(halted.corruption).toMatchObject({ reason: 'count', offset: '1000' })
    expect(halted.corruption.error).toMatchObject({ limit: 128 })
    expect(offsetsOf(other)).toEqual(['5', '6'])
    expect(other).not.toHaveProperty('corruption')
  })

  test('a legacy message of an unsupported magic halts its partition and not the other one', async () => {
    const [halted, other] = await fetchWith(
      Buffer.concat([entryOf(0, plain(1, 0)), entryOf(1, withMagic(plain(1, 1), 3))])
    )

    expect(offsetsOf(halted)).toEqual(['0'])
    expect(halted.corruption).toMatchObject({ reason: 'magic', offset: '1' })
    expect(halted.corruption.error).toBeInstanceOf(KafkaJSCorruptRecordError)
    expect(offsetsOf(other)).toEqual(['5', '6'])
    expect(other).not.toHaveProperty('corruption')
  })

  test.each([
    ['is cut short', (magic) => innerEntries(magic, 3).subarray(0, -5), 'length'],
    [
      'has magic 2',
      (magic) =>
        Buffer.concat([entryOf(0, plain(magic, 0)), entryOf(1, withMagic(plain(magic, 1), 2))]),
      'magic',
    ],
  ])(
    'a legacy wrapper whose last inner message %s halts its partition and not the other one',
    async (_, innerOf, reason) => {
      const wrapper = await wrapperEntry({ magic: 1, inner: innerOf(1), offset: '1000' })
      const [halted, other] = await fetchWith(Buffer.concat([entryOf(0, plain(1, 0)), wrapper]))

      expect(offsetsOf(halted)).toEqual(['0'])
      expect(halted.corruption).toMatchObject({ reason, offset: '1000' })
      expect(offsetsOf(other)).toEqual(['5', '6'])
      expect(other).not.toHaveProperty('corruption')
    }
  )

  test('a legacy wrapper that does not decompress halts its partition and not the other one', async () => {
    const junk = await wrapperEntry({ magic: 1, value: Buffer.from('this is not a gzip stream') })
    const [halted, other] = await fetchWith(junk)

    expect(halted.messages).toEqual([])
    expect(halted.corruption).toMatchObject({ reason: 'decompression', offset: '1000' })
    expect(halted.corruption.error).toMatchObject({ codec: 'gzip' })
    expect(offsetsOf(other)).toEqual(['5', '6'])
  })
})

describe('Consumer > a corrupt legacy message, in the consumer group', () => {
  const KEY = `${TOPIC}|0`
  let harness
  let events

  /**
   * Answers each Fetch as a broker would: only the partitions it asked for, from the offset it
   * asked for. Partition 1 is always healthy; partition 0 answers the corrupt set from offset 0
   * and one good message at the offset it is asked for after it.
   */
  const recordsFor = (partition, from) => {
    if (partition === 1) return healthy()
    return from === '0' ? withBadThird() : entryOf(from, plain(1, Number(from)))
  }

  const brokerAnswer = () => {
    const asked = harness.fetchRequestPartitions()
    const from = harness.fetchRequestOffsets()

    return fetchResponse(
      asked.map((partition, at) => ({
        partition,
        errorCode: 0,
        records: recordsFor(partition, from[at]),
      })),
      { apiVersion: 12 }
    )
  }

  const offsetsOfPartition = (fetched, partition) =>
    offsetsOf(fetched.find((batch) => batch.partition === partition))

  beforeEach(async () => {
    harness = await createFetchGroup({ partitions: [0, 1], fetchMaxVersion: 12 })
    harness.setResponse(brokerAnswer)
    events = []
    harness.group.instrumentationEmitter.addListener('consumer.partition_halted', (event) =>
      events.push(event)
    )
  })

  test('delivers the valid prefix and the other partition, and halts the corrupt partition once', async () => {
    const fetched = await harness.group.fetch(NODE_ID)

    expect(offsetsOfPartition(fetched, 0)).toEqual(['0', '1'])
    expect(offsetsOfPartition(fetched, 1)).toEqual(['5', '6'])
    expect(harness.group.haltedPartitions.get(KEY)).toMatchObject({
      offset: '2',
      reason: 'checksum',
    })
    expect(events).toHaveLength(1)
    expect(events[0].payload).toMatchObject({
      topic: TOPIC,
      partition: 0,
      offset: '2',
      reason: 'checksum',
    })
    expect(events[0].payload.nextOffset).toBeUndefined()
    expect(events[0].payload.error).toBeInstanceOf(KafkaJSCorruptRecordError)
  })

  test('does not fetch the halted partition again, and does not advance past the message on its own', async () => {
    await harness.group.fetch(NODE_ID)
    await harness.group.fetch(NODE_ID)

    expect(harness.fetchRequestPartitions()).toEqual([1])
    expect(harness.offsetCommit).not.toHaveBeenCalled()
    expect(events).toHaveLength(1)
  })

  test('resumes once the application seeks past the corrupt message, and the halt is gone', async () => {
    await harness.group.fetch(NODE_ID)
    harness.group.seek({ topic: TOPIC, partition: 0, offset: '3' })
    const fetched = await harness.group.fetch(NODE_ID)

    expect(harness.group.haltedPartitions.has(KEY)).toBe(false)
    expect(offsetsOfPartition(fetched, 0)).toEqual(['3'])
    expect(events).toHaveLength(1)
  })
})
