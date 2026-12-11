const Encoder = require('../../../encoder')
const { batch } = require('./fixtures/recordBatchBytes')
const { fetchBodyWithRecords } = require('./fixtures/fetchBodyWithRecords')

const TOPIC_ID = '01020304-0506-0708-090a-0b0c0d0e0f10'

/** A batch compaction emptied: no records, but its header still ends at offset 99. */
const EMPTIED = batch({ baseOffset: 0n, partitionLeaderEpoch: 3, lastOffsetDelta: 99 })

/**
 * A classic (v4 to v11) Fetch response body with one topic and one partition.
 * @param {number} version
 * @param {Buffer} block the RECORDS field's batches, written after an INT32 length
 * @returns {Buffer}
 */
const classicBody = (version, block) => {
  const partition = new Encoder().writeInt32(0).writeInt16(0).writeInt64(100).writeInt64(100)
  if (version >= 5) partition.writeInt64(0) // LogStartOffset
  partition.writeArray([]) // AbortedTransactions
  if (version >= 11) partition.writeInt32(-1) // PreferredReadReplica
  partition.writeInt32(block.length).writeBuffer(block)

  const body = new Encoder().writeInt32(0) // ThrottleTimeMs
  if (version >= 7) body.writeInt16(0).writeInt32(0) // ErrorCode, SessionId
  return body.writeArray([new Encoder().writeString('t').writeArray([partition])]).buffer
}

/**
 * A flexible (v12 to v18) Fetch response body with one topic and one partition.
 * @param {number} version
 * @param {Buffer} block the COMPACT_RECORDS field's batches
 * @returns {Buffer}
 */
const flexibleBody = (version, block) =>
  fetchBodyWithRecords(
    (encoder) => (version >= 13 ? encoder.writeUuid(TOPIC_ID) : encoder.writeUVarIntString('t')),
    new Encoder().writeUVarInt(block.length + 1).writeBuffer(block).buffer
  )

/**
 * The partition each version decodes those bodies to, keys in their decoded order.
 * @param {number} version
 * @returns {object}
 */
const expectedPartition = (version) => ({
  partition: 0,
  errorCode: 0,
  highWatermark: '100',
  lastStableOffset: '100',
  ...(version >= 5 && { lastStartOffset: '0' }),
  abortedTransactions: [],
  ...(version >= 11 && { preferredReadReplica: -1 }),
  ...(version >= 12 && { divergingEpoch: null, currentLeader: null, snapshotId: null }),
  messages: [],
  nextBatchOffset: '100',
  nextBatchLeaderEpoch: 3,
})

describe('Protocol > Requests > Fetch > decoded partition', () => {
  test.each([4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18])(
    'v%i keeps its keys in order and moves past a batch compaction emptied',
    async (version) => {
      const { decode } = require(`../v${version}/response`)
      const body = version >= 12 ? flexibleBody(version, EMPTIED) : classicBody(version, EMPTIED)
      const [partition] = (await decode(body)).responses[0].partitions
      const expected = expectedPartition(version)

      expect(partition).toEqual(expected)
      expect(Object.keys(partition)).toEqual(Object.keys(expected))
    }
  )
})
