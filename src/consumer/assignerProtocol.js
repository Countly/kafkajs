const Encoder = require('../protocol/encoder')
const Decoder = require('../protocol/decoder')
const { KafkaJSPartialMessageError } = require('../errors')
const { readAssignmentRows } = require('./assignmentRows')

/**
 * Reads a non-nullable INT32 array count and checks both the count ceiling and the minimum
 * remaining bytes before any allocation or loop runs.
 * @param {Decoder} decoder
 * @param {string} field the Kafka schema path, for the error message
 * @param {number} minBytesPerElement shortest valid wire size of one element
 * @returns {number} non-negative element count
 * @throws {KafkaJSPartialMessageError} when the count is negative (including -1), above the
 *   decoder limit, or larger than the remaining bytes can hold
 */
const readNonNullCount = (decoder, field, minBytesPerElement) => {
  const count = decoder.readInt32()
  if (count < 0) {
    throw new KafkaJSPartialMessageError(`${field} has invalid array count ${count}`)
  }
  decoder.assertCount(count, field)
  decoder.ensureReadable(count * minBytesPerElement, field)
  return count
}

/**
 * Advances `decoder` past a non-nullable array of non-nullable INT16-prefixed strings without
 * decoding any string or allocating an array.
 * @param {Decoder} decoder
 * @param {string} field the Kafka schema path, for the error message
 * @returns {void}
 * @throws {KafkaJSPartialMessageError} when the count or any string length is negative or truncated
 */
const skipStringArray = (decoder, field) => {
  const count = readNonNullCount(decoder, field, 2)
  for (let i = 0; i < count; i++) {
    const byteLength = decoder.readInt16()
    if (byteLength < 0) {
      throw new KafkaJSPartialMessageError(`${field}[${i}] has invalid string length ${byteLength}`)
    }
    decoder.ensureReadable(byteLength, field)
    decoder.forward(byteLength)
  }
}

/**
 * Advances `decoder` past a nullable INT32-prefixed byte string without slicing a `Buffer` view.
 * @param {Decoder} decoder
 * @param {string} field the Kafka schema path, for the error message
 * @returns {void}
 * @throws {KafkaJSPartialMessageError} when the length is below -1 or exceeds the remaining bytes
 */
const skipNullableBytes = (decoder, field) => {
  const byteLength = decoder.readInt32()
  if (byteLength === -1) {
    return
  }
  decoder.ensureReadable(byteLength, field)
  decoder.forward(byteLength)
}

/**
 * `ConsumerProtocolSubscription`, versions 0-3. `validVersions 0-3`, `flexibleVersions none`.
 *
 * The format is POSITIONAL - no field tags - so the `version` decides which groups are written,
 * and a value the caller omits takes its wire default. Skipping a group whose value happened to
 * be undefined would produce a buffer with a hole that no positional reader, here or in the Java
 * client, can decode.
 *
 * Decoding is version-guided AND bytes-limited: a group is read only when the declared version
 * carries it and bytes remain, so a `version: 1` buffer written by kafkajs 2.2.4 with three
 * fields still decodes to those three fields.
 *
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/resources/common/message/ConsumerProtocolSubscription.json
 */
const MemberMetadata = {
  /**
   * @param {object} metadata
   * @param {number} metadata.version 0-3; decides which groups are written
   * @param {string[]} metadata.topics
   * @param {Buffer|null} [metadata.userData] absent or `undefined` writes an empty byte string;
   *   a strict `null` writes the null sentinel, which is what Java's sticky assignor sends
   *   before it has ever been assigned anything
   * @param {Array<{topic: string, partitions: number[]}>} [metadata.ownedPartitions] v1+;
   *   defaults to `[]`
   * @param {number} [metadata.generationId] v2+; defaults to `-1`
   * @param {string|null} [metadata.rackId] v3+; defaults to `null`, and an empty string - the
   *   shipped default of the `rackId` consumer option - is coerced to that null
   * @returns {Buffer}
   */
  encode({ version, topics, userData, ownedPartitions, generationId, rackId }) {
    // `userData === null` must survive as null (INT32 -1); anything else absent is the empty
    // byte string the pre-3.0 destructuring default produced.
    const bytes = userData === undefined ? Buffer.alloc(0) : userData
    const encoder = new Encoder().writeInt16(version).writeArray(topics).writeBytes(bytes)

    if (version >= 1) {
      encoder.writeArray(
        (ownedPartitions || []).map(({ topic, partitions }) =>
          new Encoder().writeString(topic).writeArray(partitions)
        )
      )
    }

    if (version >= 2) {
      encoder.writeInt32(generationId === undefined ? -1 : generationId)
    }

    if (version >= 3) {
      encoder.writeString(rackId === undefined || rackId === '' ? null : rackId)
    }

    return encoder.buffer
  },

  /**
   * @param {Buffer} buffer
   * @returns {{ version: number, topics: string[], userData: Buffer,
   *   ownedPartitions?: Array<{topic: string, partitions: number[]}>,
   *   generationId?: number, rackId?: string|null }} the three v0 fields always, plus each
   *   optional group the buffer actually carries
   */
  decode(buffer) {
    const decoder = new Decoder(buffer)
    const version = decoder.readInt16()
    const metadata = {
      version,
      topics: decoder.readArray((d) => d.readString()),
      userData: decoder.readBytes(),
    }

    // Version-guided AND bytes-limited. The version guard is the format's own rule; the canRead
    // guard is what keeps a v1 buffer written by kafkajs 2.2.4 - which declared a version whose
    // fields it did not write - readable instead of a partial-message throw.
    if (version < 1 || !decoder.canReadInt32()) {
      return metadata
    }

    metadata.ownedPartitions = decoder.readArray((d) => ({
      topic: d.readString(),
      partitions: d.readArray((p) => p.readInt32()),
    }))

    if (version < 2 || !decoder.canReadInt32()) {
      return metadata
    }

    metadata.generationId = decoder.readInt32()

    if (version < 3 || !decoder.canReadInt16()) {
      return metadata
    }

    metadata.rackId = decoder.readString()

    return metadata
  },

  /**
   * Reads only the topics of a subscription, stopping before `userData` so nothing written after
   * the topic list (`userData`, `ownedPartitions`, `generationId` or `rackId`) can make the read
   * fail.
   * @param {Buffer|null|undefined} buffer
   * @returns {string[]} none when the buffer is absent or shorter than its two-byte version header
   * @throws {KafkaJSPartialMessageError} when the topic list or any topic name is null, negative
   *   or cut short
   */
  readTopics(buffer) {
    if (buffer == null || buffer.length < 2) return []
    const decoder = new Decoder(buffer)
    decoder.readInt16()
    const count = readNonNullCount(decoder, 'ConsumerProtocolSubscription.Topics', 2)
    const topics = new Array(count)
    for (let i = 0; i < count; i++) {
      topics[i] = Decoder.requireValue(decoder.readString(), 'ConsumerProtocolSubscription.Topics')
    }
    return topics
  },

  /**
   * Reads only the partitions a subscription reports owning: returns immediately for a version-0
   * subscription (which carries none), skips the topics and nullable `userData` by their encoded
   * lengths without allocating strings, arrays or `Buffer` views, and stops immediately after the
   * owned rows so nothing after them (`generationId` or `rackId`) is read.
   *
   * A legacy kafkajs 2.2.4 version-1 subscription that ends cleanly right after `userData` (0
   * bytes remaining) is accepted as owning nothing. A truncated `OwnedPartitions` count (1 to 3
   * remaining bytes on v1, or fewer than 4 bytes on v2+), a null array count (`-1`), a null topic
   * name or a truncated row throws `KafkaJSPartialMessageError` rather than returning an empty
   * claim list.
   *
   * @param {Buffer|null|undefined} buffer
   * @returns {Array<{topic: string, partitions: number[]}>}
   * @throws {KafkaJSPartialMessageError} when any field up to and including `OwnedPartitions` is
   *   null where forbidden, negative or cut short
   */
  readOwnedPartitions(buffer) {
    if (buffer == null || buffer.length < 2) return []
    const decoder = new Decoder(buffer)
    const version = decoder.readInt16()
    if (version < 1) return []

    skipStringArray(decoder, 'ConsumerProtocolSubscription.Topics')
    skipNullableBytes(decoder, 'ConsumerProtocolSubscription.UserData')

    if (version === 1 && !decoder.canReadBytes(1)) return []

    const rowCount = readNonNullCount(decoder, 'ConsumerProtocolSubscription.OwnedPartitions', 6)
    const owned = new Array(rowCount)
    for (let i = 0; i < rowCount; i++) {
      const topic = Decoder.requireValue(
        decoder.readString(),
        'ConsumerProtocolSubscription.OwnedPartitions.Topic'
      )
      const partCount = readNonNullCount(
        decoder,
        'ConsumerProtocolSubscription.OwnedPartitions.Partitions',
        4
      )
      const partitions = new Array(partCount)
      for (let j = 0; j < partCount; j++) {
        partitions[j] = decoder.readInt32()
      }
      owned[i] = { topic, partitions }
    }
    return owned
  },
}

const MemberAssignment = {
  /**
   * @param {object} options
   * @param {number} options.version
   * @param {Object<String,Array>} options.assignment, example:
   *                               {
   *                                 'topic-A': [0, 2, 4, 6],
   *                                 'topic-B': [0, 2],
   *                               }
   * @param {Buffer} [options.userData=Buffer.alloc(0)]
   *
   * @returns Buffer
   */
  encode({ version, assignment, userData = Buffer.alloc(0) }) {
    return new Encoder()
      .writeInt16(version)
      .writeArray(
        Object.keys(assignment).map((topic) =>
          new Encoder().writeString(topic).writeArray(assignment[topic])
        )
      )
      .writeBytes(userData).buffer
  },

  /**
   * Decodes an assignment as kafkajs always has: a topic named in two rows keeps the last row's
   * partitions, and a null topic or partition list reads as none.
   * @param {Buffer} buffer
   * @returns {Object|null} null when the buffer is shorter than its version
   */
  decode(buffer) {
    const rows = readAssignmentRows(buffer)
    if (rows === null) {
      return null
    }

    return {
      version: rows.version,
      assignment: Object.fromEntries(
        (rows.topics ?? []).map(({ topic, partitions }) => [topic, partitions ?? []])
      ),
      userData: rows.userData,
    }
  },
}

module.exports = {
  MemberMetadata,
  MemberAssignment,
}
