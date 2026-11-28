const Decoder = require('../protocol/decoder')
const { KafkaJSPartialMessageError } = require('../errors')
const { malformedGroupAnswer } = require('../protocol/requests/groupProtocolCheck')

const NULL_COUNT = -1

const REPEATED_MESSAGE =
  'Consumer group assignment named a topic or partition more than once, using each once'

/** @param {Decoder} decoder @returns {number} */
const readPartition = (decoder) => decoder.readInt32()

/**
 * An INT32-counted array that keeps the null array (count -1) as null, which `readArray` reads as
 * empty.
 * @param {Decoder} decoder
 * @param {(decoder: Decoder) => *} reader
 * @returns {Array|null}
 */
const readNullableArray = (decoder, reader) => {
  if (decoder.canReadInt32() && decoder.buffer.readInt32BE(decoder.offset) === NULL_COUNT) {
    decoder.readInt32()
    return null
  }
  return decoder.readArray(reader)
}

/** @param {Decoder} decoder @returns {{ topic: string|null, partitions: number[]|null }} */
const readRow = (decoder) => ({
  topic: decoder.readString(),
  partitions: readNullableArray(decoder, readPartition),
})

/**
 * Reads a consumer protocol assignment (`ConsumerProtocolAssignment`) row by row, without merging
 * rows that name one topic, so a caller can check them before building a topic map.
 * @see https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/ConsumerProtocolAssignment.json
 * @param {Buffer} buffer
 * @returns {{ version: number, topics: { topic: string|null, partitions: number[]|null }[]|null,
 *   userData: Buffer|null }|null} null when the buffer is shorter than its version; `topics` and a
 *   row's `partitions` are null for the null array
 * @throws {KafkaJSPartialMessageError} when the buffer ends inside a field
 */
const readAssignmentRows = (buffer) => {
  const decoder = new Decoder(buffer)
  if (!decoder.canReadInt16()) return null

  const version = decoder.readInt16()
  const topics = readNullableArray(decoder, readRow)
  return { version, topics, userData: decoder.readBytes() }
}

/**
 * Joins the rows of each topic, in row order, and keeps every partition as written.
 * A null partition list reads as empty.
 * @param {Array<{ topic: string|null, partitions: number[]|null }>} rows
 * @returns {Object<string, number[]>} partitions by topic
 */
const unionRows = (rows) => {
  const byTopic = new Map()
  for (const { topic, partitions } of rows) {
    const list = partitions ?? []
    const known = byTopic.get(topic)
    byTopic.set(topic, known ? known.concat(list) : list)
  }

  return Object.fromEntries(byTopic)
}

/**
 * Joins the rows of each topic and keeps each partition once, at its first place.
 * @param {Array<{ topic: string|null, partitions: number[]|null }>} rows
 * @returns {{ assignment: Object<string, number[]>,
 *   repeatedPartitions: Array<{ topic: string|null, partitions: number[] }>,
 *   repeatedTopics: Array<string|null> }} the partitions by topic, the partitions met again, and
 *   the topics written in more than one row
 */
const collapseRows = (rows) => {
  const unique = new Map()
  const repeated = new Map()
  const repeatedTopics = new Set()

  for (const { topic, partitions } of rows) {
    let kept = unique.get(topic)
    if (kept) {
      repeatedTopics.add(topic)
    } else {
      kept = new Set()
      unique.set(topic, kept)
    }

    for (const partition of partitions ?? []) {
      if (!kept.has(partition)) {
        kept.add(partition)
        continue
      }
      if (!repeated.has(topic)) repeated.set(topic, new Set())
      repeated.get(topic).add(partition)
    }
  }

  return {
    assignment: Object.fromEntries([...unique].map(([topic, kept]) => [topic, [...kept]])),
    repeatedPartitions: [...repeated].map(([topic, partitions]) => ({
      topic,
      partitions: [...partitions],
    })),
    repeatedTopics: [...repeatedTopics],
  }
}

/**
 * Decodes the assignment a classic member was handed, for applying it. Each topic is kept once with
 * the partitions of all its rows, each partition once, at its first place, so the member never
 * offset-fetches or fetches a partition twice. Java reads the same assignment into a set. When
 * anything was repeated, logs one warning for the assignment; nothing is thrown, because the
 * collapsed assignment is a valid one. The cost is one pass over the assignment per rebalance.
 *
 * @param {Buffer} buffer the SyncGroup answer's member assignment
 * @param {{ warn: (message: string, extra: object) => void }} logger
 * @param {{ groupId: string, memberId: string, generationId: number, groupProtocol: string }} context
 *   what the warning names; `groupProtocol` is the assignor the coordinator chose
 * @returns {{ version: number, assignment: Object<string, number[]>, userData: Buffer|null }|null}
 *   null when the buffer carries no version header
 */
const decodeApplied = (buffer, logger, context) => {
  const read = readAssignmentRows(buffer)
  if (read === null) {
    return null
  }

  const { assignment, repeatedPartitions, repeatedTopics } = collapseRows(read.topics ?? [])
  if (repeatedPartitions.length > 0 || repeatedTopics.length > 0) {
    logger.warn(REPEATED_MESSAGE, { ...context, repeatedPartitions, repeatedTopics })
  }

  return { version: read.version, assignment, userData: read.userData }
}

/**
 * The assignment a SyncGroup answer hands this member. The bytes come from the group leader, which
 * may be another client or a custom assigner, and Kafka relays them as written. Zero bytes mean
 * nothing assigned. A topic named in several rows gets the partitions of all of them, and a
 * repeated partition is kept once, in its first place, as the Java client's sets do; the repeats
 * are returned so the caller can warn about them.
 * @param {Buffer|null} bytes the answer's assignment
 * @param {string} [subject] what the refusal names as the source of the bytes
 * @returns {{ assignment: Object<string, number[]>, userData: Buffer|null,
 *   repeatedTopics: string[], repeated: { topic: string, partition: number }[] }}
 *   `repeatedTopics` names each topic of more than one row once
 * @throws {import('../errors').KafkaJSError} retriable, type `MALFORMED_GROUP_ANSWER`, for null
 *   bytes, a truncated assignment, a null topic list, a row without a topic name, a null partition
 *   list or a negative partition
 */
const readSyncAssignment = (bytes, subject = 'SyncGroup response') => {
  if (!Buffer.isBuffer(bytes)) {
    throw malformedGroupAnswer(`${subject} carries no assignment`)
  }
  if (bytes.length === 0)
    return { assignment: {}, userData: null, repeatedTopics: [], repeated: [] }

  let rows
  try {
    rows = readAssignmentRows(bytes)
  } catch (error) {
    if (!(error instanceof KafkaJSPartialMessageError)) throw error
    throw malformedGroupAnswer(`${subject} carries a truncated assignment: ${error.message}`)
  }
  if (rows === null) {
    throw malformedGroupAnswer(`${subject} carries an assignment shorter than its version`)
  }
  if (rows.topics === null) {
    throw malformedGroupAnswer(`${subject} carries an assignment with a null topic list`)
  }

  const partitionsOf = new Map()
  const repeatedTopics = new Set()
  const repeated = []
  for (const { topic, partitions } of rows.topics) {
    if (typeof topic !== 'string' || topic === '') {
      throw malformedGroupAnswer(`${subject} carries an assignment row with no topic`)
    }
    if (partitions === null) {
      throw malformedGroupAnswer(`${subject} carries a null partition list for topic ${topic}`)
    }
    let kept = partitionsOf.get(topic)
    if (kept === undefined) partitionsOf.set(topic, (kept = new Set()))
    else repeatedTopics.add(topic)
    for (const partition of partitions) {
      if (partition < 0) {
        throw malformedGroupAnswer(`${subject} assigns partition ${partition} of topic ${topic}`)
      }
      if (kept.has(partition)) repeated.push({ topic, partition })
      else kept.add(partition)
    }
  }

  return {
    assignment: Object.fromEntries(
      Array.from(partitionsOf, ([topic, kept]) => [topic, Array.from(kept)])
    ),
    userData: rows.userData,
    repeatedTopics: Array.from(repeatedTopics),
    repeated,
  }
}

module.exports = { readAssignmentRows, readSyncAssignment, unionRows, decodeApplied }
