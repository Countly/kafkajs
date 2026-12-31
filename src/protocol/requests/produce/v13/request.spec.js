const RequestV13Protocol = require('./request')
const Decoder = require('../../../decoder')
const { Types } = require('../../../message/compression')
const { KafkaJSInvariantViolation } = require('../../../../errors')
const Long = require('../../../../utils/long')
const createRequest = require('../../../request')
const golden = require('../fixtures/v13_request_golden.json')

const TOPIC_ID = '01020304-0506-0708-090a-0b0c0d0e0f10'

describe('Protocol > Requests > Produce > v13', () => {
  const build = (topicData) =>
    RequestV13Protocol({
      acks: -1,
      timeout: 30000,
      compression: Types.None,
      topicData,
      topicIds: new Map([['test-topic', TOPIC_ID]]),
    })

  test('encodes the topic id exactly once per topic, and no name', async () => {
    const { buffer } = await build([
      {
        topic: 'test-topic',
        partitions: [
          { partition: 0, firstSequence: 0, messages: [{ value: 'a', timestamp: 1700000000000 }] },
          { partition: 1, firstSequence: 0, messages: [{ value: 'b', timestamp: 1700000000000 }] },
        ],
      },
    ]).encode()

    const decoder = new Decoder(buffer)
    expect(decoder.readUVarIntString()).toBeNull() // transactionalId
    expect(decoder.readInt16()).toEqual(-1) // acks
    expect(decoder.readInt32()).toEqual(30000) // timeoutMs

    const topics = decoder.readUVarIntArray((d) => {
      const topicId = d.readUuid()
      const partitions = d.readUVarIntArray((p) => {
        const partition = p.readInt32()
        p.readUVarIntBytes()
        p.readTaggedFields()
        return partition
      })
      d.readTaggedFields()
      return { topicId, partitions }
    })

    // ProduceRequest.json marks both Name and TopicId as mapKey: exactly one entry per topic,
    // which is what the producer's grouping by topic already guarantees.
    expect(topics).toEqual([{ topicId: TOPIC_ID, partitions: [0, 1] }])
    expect(build([]).apiVersion).toEqual(13)
    expect(decoder.readTaggedFields().size).toEqual(0)
  })

  test('throws rather than encoding an all-zero uuid when a topic has no id', async () => {
    // Defensive only: `Broker#produce`'s v13 cap never reaches this codec without an id for every
    // topic, so this can only happen if a caller bypasses that cap.
    const { encode } = RequestV13Protocol({
      acks: -1,
      timeout: 30000,
      compression: Types.None,
      topicData: [
        {
          topic: 'unknown-topic',
          partitions: [{ partition: 0, firstSequence: 0, messages: [{ value: 'a' }] }],
        },
      ],
      topicIds: new Map(),
    })

    await expect(encode()).rejects.toThrow(KafkaJSInvariantViolation)
    await expect(encode()).rejects.toThrow(/unknown-topic/)
  })

  test('decodes the vector Apache own codec produced', async () => {
    // Decoded rather than byte-compared: the generator emits a null Records block, because a
    // record batch carries a wall-clock timestamp and a CRC over it no second encoder reproduces.
    const decoder = new Decoder(Buffer.from(require('../fixtures/v13_request_java.json')))

    expect(decoder.readUVarIntString()).toBeNull() // transactionalId
    expect(decoder.readInt16()).toEqual(-1) // acks
    expect(decoder.readInt32()).toEqual(30000) // timeoutMs

    const topics = decoder.readUVarIntArray((d) => {
      const topic = {
        topicId: d.readUuid(),
        partitions: d.readUVarIntArray((p) => {
          const partition = { index: p.readInt32(), records: p.readUVarIntBytes() }
          p.readTaggedFields()
          return partition
        }),
      }
      d.readTaggedFields()
      return topic
    })

    expect(topics).toEqual([{ topicId: TOPIC_ID, partitions: [{ index: 0, records: null }] }])
    expect(decoder.readTaggedFields().size).toEqual(0)
    expect(decoder.canReadBytes(1)).toBe(false)
  })
})

describe('Protocol > Requests > Produce > v13 > a hand-computed request', () => {
  test('encodes the hand-computed golden byte for byte', async () => {
    const { buffer } = await require('./request')({
      acks: -1,
      timeout: 30000,
      producerId: Long.fromInt(1000),
      producerEpoch: 3,
      topicIds: new Map([['test-topic', '01020304-0506-0708-090a-0b0c0d0e0f10']]),
      topicData: [
        {
          topic: 'test-topic',
          partitions: [
            {
              partition: 0,
              firstSequence: 7,
              messages: [{ key: 'k', value: 'v', timestamp: 1700000000000 }],
            },
          ],
        },
      ],
    }).encode()

    expect(buffer.toString('hex')).toEqual(golden.hex)
  })
})

describe('Protocol > Requests > Produce > v13 > the one-buffer frame', () => {
  const OTHER_ID = '11121314-1516-1718-191a-1b1c1d1e1f20'
  const timestamp = 1700000000000
  const range = (count, make) => Array.from({ length: count }, (_, i) => make(i))
  const partitionsOf = (...batches) =>
    batches.map((messages, partition) => ({ partition, firstSequence: 7, messages }))

  const requestOf = (options) =>
    RequestV13Protocol({
      acks: -1,
      timeout: 30000,
      producerId: Long.fromInt(1000),
      producerEpoch: 3,
      topicIds: new Map([
        ['test-topic', TOPIC_ID],
        ['other-topic', OTHER_ID],
      ]),
      topicData: [{ topic: 'test-topic', partitions: partitionsOf([{ value: 'v', timestamp }]) }],
      ...options,
    })
  const frameOf = (request, clientId = 'client') =>
    createRequest({ correlationId: 42, clientId, request })
  /** The frame of the same request with its body encoded apart from the header. */
  const copiedFrameOf = (request, clientId) =>
    frameOf({ ...request, encodeFramed: undefined }, clientId)
  const outcome = (promise) =>
    promise.then(
      ({ buffer }) => ({ hex: buffer.toString('hex') }),
      ({ name, message }) => ({ name, message })
    )

  test('is the hand-computed golden after its size and header', async () => {
    const request = requestOf({
      topicData: [
        {
          topic: 'test-topic',
          partitions: partitionsOf([{ key: 'k', value: 'v', timestamp }]),
        },
      ],
    })

    const { buffer } = await frameOf(request, 'c')

    const header = '0000000d0000002a00016300'
    expect(buffer.readInt32BE(0)).toBe((header.length + golden.hex.length) / 2)
    expect(buffer.toString('hex', 4)).toBe(header + golden.hex)
  })

  test.each([
    ['no topic', () => ({ topicData: [] })],
    ['a topic with no partition', () => ({ topicData: [{ topic: 'test-topic', partitions: [] }] })],
    [
      'null, absent and empty keys and values',
      () => [{ key: null, value: null }, {}, { key: '', value: Buffer.alloc(0) }],
    ],
    ['no record', () => []],
    [
      'headers of every form',
      () => [
        { value: 'é😀', headers: { a: 'x', b: ['y', '', Buffer.from('z')], c: Buffer.alloc(0) } },
        { value: 'v', headers: {} },
      ],
    ],
    [
      'timestamps beyond 2^53',
      () => [
        { value: 'v', timestamp: 2n ** 62n },
        { value: 'v', timestamp: 5 },
      ],
    ],
    ['100 records of 10 KiB', () => range(100, (i) => ({ value: Buffer.alloc(10240, i) }))],
    ['10 000 small records', () => range(10000, (i) => ({ key: `k${i}`, value: `v${i}` }))],
    [
      'several topics and 130 partitions, in a transaction',
      () => ({
        transactionalId: 'tx-é',
        topicData: [
          {
            topic: 'other-topic',
            partitions: partitionsOf(...range(130, (i) => [{ value: `v${i}`, timestamp }])),
          },
          { topic: 'test-topic', partitions: partitionsOf([{ value: 'v', timestamp }], []) },
        ],
      }),
    ],
    ['an empty transactional id', () => ({ transactionalId: '' })],
    ['a transactional id of 127 bytes', () => ({ transactionalId: 't'.repeat(127) })],
  ])('%s: the bytes of the copied frame, in a buffer of exactly their size', async (_, make) => {
    jest.spyOn(Date, 'now').mockReturnValue(timestamp)
    try {
      const made = make()
      const request = requestOf(
        Array.isArray(made)
          ? { topicData: [{ topic: 'test-topic', partitions: partitionsOf(made) }] }
          : made
      )

      for (const clientId of ['client', null, 'é'.repeat(100)]) {
        const framed = await frameOf(request, clientId)
        const copied = await copiedFrameOf(request, clientId)

        expect(framed.buf).toHaveLength(framed.size())
        expect(framed.buffer.equals(copied.buffer)).toBe(true)
      }
    } finally {
      jest.restoreAllMocks()
    }
  })

  test('is the bytes of the copied frame at every batch size around a varint boundary', async () => {
    const different = []
    for (const around of [127, 16383, 2097151]) {
      for (let length = around - 80; length <= around + 4; length++) {
        const messages = [{ value: Buffer.alloc(length, 1), timestamp }]
        const request = requestOf({
          topicData: [{ topic: 'test-topic', partitions: partitionsOf(messages) }],
        })
        const [framed, copied] = await Promise.all([frameOf(request), copiedFrameOf(request)])
        if (!framed.buffer.equals(copied.buffer)) different.push(length)
      }
    }

    expect(different).toEqual([])
  })

  test('is not used for a compressed request, which is framed from its encoded body', async () => {
    const request = requestOf({ compression: Types.GZIP })

    const { buffer } = await frameOf(request)
    const { buffer: body } = await request.encode()

    expect(request.encodeFramed).toBeUndefined()
    expect(buffer.readInt32BE(0)).toBe(buffer.length - 4)
    expect(buffer.subarray(-body.length).equals(body)).toBe(true)
  })

  test.each([
    ['a topic without an id', { topicIds: new Map() }, /missing a topic id/],
    ['a malformed topic id', { topicIds: new Map([['test-topic', 'zz']]) }, /not a uuid/],
    ['acks out of range', { acks: 40000 }, /out of range/],
    ['a producer epoch out of range', { producerEpoch: 40000 }, /out of range/],
    [
      'a record that cannot be written',
      { topicData: [{ topic: 'test-topic', partitions: partitionsOf([{ value: 1 }]) }] },
      /its value must be/,
    ],
  ])('%s fails as the copied frame does', async (_, options, message) => {
    const failure = await outcome(frameOf(requestOf(options)))

    expect(failure).toEqual(await outcome(copiedFrameOf(requestOf(options))))
    expect(failure.message).toMatch(message)
  })
})
