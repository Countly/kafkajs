const requests = { 11: require('./v11/request'), 12: require('./v12/request') }
const goldens = {
  11: require('./fixtures/v11_request_golden.json'),
  12: require('./fixtures/v12_request_golden.json'),
}
const { Types } = require('../../message/compression')
const Long = require('../../../utils/long')
const createRequest = require('../../request')

describe('Protocol > Requests > Produce > the one-buffer frame of a request keyed by name', () => {
  const timestamp = 1700000000000
  const range = (count, make) => Array.from({ length: count }, (_, i) => make(i))
  const largeRecords = range(100, (i) => ({ value: Buffer.alloc(10240, i), timestamp }))
  const partitionsOf = (...batches) =>
    batches.map((messages, partition) => ({ partition, firstSequence: 7, messages }))
  const topicOf = (topic, ...batches) => ({ topic, partitions: partitionsOf(...batches) })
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

  describe.each([11, 12])('v%i', (version) => {
    const requestOf = (options) =>
      requests[version]({
        acks: -1,
        timeout: 30000,
        producerId: Long.fromInt(1000),
        producerEpoch: 3,
        topicData: [topicOf('test-topic', [{ key: 'k', value: 'v', timestamp }])],
        ...options,
      })

    test('is the hand-computed golden after its size and header', async () => {
      const { buffer } = await frameOf(requestOf(), 'c')

      const header = `0000000${version.toString(16)}0000002a00016300`
      const { hex } = goldens[version]
      expect(buffer.readInt32BE(0)).toBe((header.length + hex.length) / 2)
      expect(buffer.toString('hex', 4)).toBe(header + hex)
    })

    test.each([
      ['no topic', { topicData: [] }],
      ['a topic with no partition', { topicData: [topicOf('test-topic')] }],
      ['no record', { topicData: [topicOf('test-topic', [])] }],
      ['a transaction', { transactionalId: 'tx-é' }],
      ['an empty transactional id', { transactionalId: '' }],
      ['a transactional id of 127 bytes', { transactionalId: 't'.repeat(127) }],
      [
        'topic names of 126, 127 and 249 bytes and one beyond ASCII',
        {
          topicData: ['t'.repeat(126), 't'.repeat(127), 't'.repeat(249), 'é😀'].map((topic) =>
            topicOf(topic, [{ value: 'v', timestamp }])
          ),
        },
      ],
      [
        'several topics and 130 partitions, in a transaction',
        {
          transactionalId: 'tx',
          topicData: [
            topicOf('other-topic', ...range(130, (i) => [{ value: `v${i}`, timestamp }])),
            topicOf('test-topic', [{ value: null, timestamp, headers: { a: ['x', 'y'] } }], []),
          ],
        },
      ],
      [
        '100 records of 10 KiB, in a transaction',
        { transactionalId: 'tx', topicData: [topicOf('test-topic', largeRecords)] },
      ],
    ])('%s: the bytes of the copied frame, in a buffer of exactly their size', async (_, given) => {
      jest.spyOn(Date, 'now').mockReturnValue(timestamp)
      try {
        const framed = await frameOf(requestOf(given))
        const copied = await copiedFrameOf(requestOf(given))

        expect(framed.buf).toHaveLength(framed.size())
        expect(framed.buffer.equals(copied.buffer)).toBe(true)
      } finally {
        jest.restoreAllMocks()
      }
    })

    test('is not used for a compressed request, which is framed from its encoded body', async () => {
      const request = requestOf({ compression: Types.GZIP, transactionalId: 'tx' })

      const { buffer } = await frameOf(request)
      const { buffer: body } = await request.encode()

      expect(request.encodeFramed).toBeUndefined()
      expect(buffer.readInt32BE(0)).toBe(buffer.length - 4)
      expect(buffer.subarray(-body.length).equals(body)).toBe(true)
    })

    test.each([
      ['acks out of range', { acks: 40000 }, /out of range/],
      ['a producer epoch out of range', { producerEpoch: 40000 }, /out of range/],
      [
        'a record that cannot be written',
        { topicData: [topicOf('test-topic', [{ value: 1 }])] },
        /its value must be/,
      ],
    ])('%s fails as the copied frame does', async (_, options, message) => {
      const failure = await outcome(frameOf(requestOf(options)))

      expect(failure).toEqual(await outcome(copiedFrameOf(requestOf(options))))
      expect(failure.message).toMatch(message)
    })
  })
})
