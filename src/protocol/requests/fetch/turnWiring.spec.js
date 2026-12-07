const zlib = require('zlib')
const Encoder = require('../../encoder')
const { batch: recordBatch, record } = require('./__tests__/fixtures/recordBatchBytes')

const TOPIC = 'test-topic'
const TOPIC_ID = '01020304-0506-0708-090a-0b0c0d0e0f10'
const VALUE_BYTES = 4096
/** The decompressed size of one batch of {@link valueBatch}. */
const RECORD_BYTES = record({ value: Buffer.alloc(VALUE_BYTES, 'a') }).length
/** Room for exactly two batches, so the first partition of an answer spends it all. */
const LIMIT = 2 * RECORD_BYTES

/** The Fetch versions that have their own response reader; the others reuse one of these. */
const READERS = [4, 5, 7, 8, 11, 12, 13, 16]

/** One gzip batch at `offset` holding one record of {@link VALUE_BYTES} bytes. */
const valueBatch = (offset) =>
  recordBatch({
    baseOffset: BigInt(offset),
    attributes: 1,
    records: [zlib.gzipSync(record({ value: Buffer.alloc(VALUE_BYTES, 'a') }))],
    count: 1,
  })

/**
 * One partition of a Fetch answer at `version`: the fields each version adds are written only from
 * the version that has them.
 * @param {number} version
 * @param {number} partition
 * @param {Buffer[]} batches the partition's record batches
 * @returns {Encoder}
 */
const partitionOf = (version, partition, batches) => {
  const records = Buffer.concat(batches)
  const encoder = new Encoder()
    .writeInt32(partition)
    .writeInt16(0) // ErrorCode
    .writeInt64(100) // HighWatermark
    .writeInt64(100) // LastStableOffset
  if (version >= 5) encoder.writeInt64(0) // LogStartOffset
  // AbortedTransactions, empty
  if (version >= 12) encoder.writeUVarIntArray([])
  else encoder.writeArray([])
  if (version >= 11) encoder.writeInt32(-1) // PreferredReadReplica
  if (version >= 12) encoder.writeUVarInt(records.length + 1)
  else encoder.writeInt32(records.length)
  encoder.writeBuffer(records)
  return version >= 12 ? encoder.writeTaggedFields() : encoder
}

/**
 * A Fetch response body at `version` with one topic.
 * @param {number} version
 * @param {[number, Buffer[]][]} blocks `[partition, batches]` pairs, in answer order
 * @returns {Buffer}
 */
const answerOf = (version, blocks) => {
  const partitions = blocks.map(([partition, batches]) => partitionOf(version, partition, batches))
  const head = new Encoder().writeInt32(0) // ThrottleTimeMs
  if (version >= 7) head.writeInt16(0).writeInt32(0) // ErrorCode, SessionId

  if (version < 12) {
    const topic = new Encoder().writeString(TOPIC).writeArray(partitions, 'object')
    return head.writeArray([topic], 'object').buffer
  }

  const key =
    version >= 13 ? new Encoder().writeUuid(TOPIC_ID) : new Encoder().writeUVarIntString(TOPIC)
  const topic = key.writeUVarIntArray(partitions, 'object').writeTaggedFields()
  return head.writeUVarIntArray([topic], 'object').writeTaggedFields().buffer
}

/**
 * Decodes an answer with its response reader, the way the broker does for a request with a turn.
 * @param {number} version
 * @param {[number, Buffer[]][]} blocks
 * @param {number|null} turnPartition the partition of the topic that holds the turn, if any
 * @returns {Promise<object[]>} the decoded partitions, in answer order
 */
const decoded = async (version, blocks, turnPartition) => {
  const { decode } = require(`./v${version}/response`)
  const topic = version >= 13 ? TOPIC_ID : TOPIC
  const turn = turnPartition === null ? null : { topic, partition: turnPartition }
  const answer = await decode(
    answerOf(version, blocks),
    { checkCrcs: true, maxDecompressedBatchBytes: LIMIT },
    turn
  )
  return answer.responses[0].partitions
}

const offsetsOf = (partition) => partition.messages.map(({ offset }) => offset)

describe('Protocol > Requests > Fetch > the full-limit turn, in every response reader', () => {
  test.each(READERS)(
    'gives the turn partition its first batch at the full limit, at Fetch v%d',
    async (version) => {
      const blocks = [
        [0, [valueBatch(0), valueBatch(1)]],
        [1, [valueBatch(0), valueBatch(1)]],
      ]

      const plain = await decoded(version, blocks, null)
      const turned = await decoded(version, blocks, 1)

      expect(offsetsOf(plain[1])).toEqual([])
      expect(plain[1].deferred).toBe(true)
      expect(offsetsOf(turned[0])).toEqual(['0', '1'])
      expect(offsetsOf(turned[1])).toEqual(['0'])
      expect(turned[1].deferred).toBe(true)
    }
  )

  test('grants the turn once per answer, though the answer lists the turn partition again', async () => {
    const [first, second, again] = await decoded(
      12,
      [
        [0, [valueBatch(0), valueBatch(1)]],
        [1, [valueBatch(0), valueBatch(1)]],
        [1, [valueBatch(0)]],
      ],
      1
    )

    expect(offsetsOf(first)).toEqual(['0', '1'])
    expect(offsetsOf(second)).toEqual(['0'])
    expect(offsetsOf(again)).toEqual([])
    expect(again.deferred).toBe(true)
  })
})
