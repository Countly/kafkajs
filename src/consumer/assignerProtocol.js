const Encoder = require('../protocol/encoder')
const Decoder = require('../protocol/decoder')
const { readAssignmentRows } = require('./assignmentRows')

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
   * Reads only the topics of a subscription, as kafkajs 2.2.4 did, so nothing written after them
   * can make the read fail.
   * @param {Buffer|null|undefined} buffer
   * @returns {string[]} none when the buffer is shorter than its version header
   * @throws {import('../errors').KafkaJSPartialMessageError} when the topic list itself is cut short
   */
  readTopics(buffer) {
    if (buffer == null || buffer.length < 2) return []
    const decoder = new Decoder(buffer)
    decoder.readInt16()
    return decoder.readArray((d) => d.readString())
  },

  /**
   * Reads only the partitions a subscription reports owning: the topics and the length-prefixed
   * userData are skipped, and nothing after the owned partitions is read. Version-guided and
   * bytes-limited as `decode` is, so a version-0 subscription, or a version-1 one written without
   * the field, owns nothing.
   * @param {Buffer|null|undefined} buffer
   * @returns {Array<{topic: string, partitions: number[]}>}
   * @throws {import('../errors').KafkaJSPartialMessageError} when a field up to and including the
   *   owned partitions is cut short
   */
  readOwnedPartitions(buffer) {
    if (buffer == null || buffer.length < 2) return []
    const decoder = new Decoder(buffer)
    const version = decoder.readInt16()
    decoder.readArray((d) => d.readString())
    decoder.readBytes()
    if (version < 1 || !decoder.canReadInt32()) return []

    return decoder.readArray((d) => ({
      topic: d.readString(),
      partitions: d.readArray((p) => p.readInt32()),
    }))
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
