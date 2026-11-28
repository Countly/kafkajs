const Decoder = require('../../protocol/decoder')
const { KafkaJSPartialMessageError } = require('../../errors')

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
 * Reads only the topics of a `ConsumerProtocolSubscription`, stopping before `userData` so
 * nothing written after the topic list (`userData`, `ownedPartitions`, `generationId` or
 * `rackId`) can make the read fail. Internal to the group leader.
 * @param {Buffer|null|undefined} buffer
 * @returns {string[]} none when the buffer is absent or shorter than its two-byte version header
 * @throws {KafkaJSPartialMessageError} when the topic list or any topic name is null, negative
 *   or cut short
 */
const readTopics = (buffer) => {
  if (buffer == null || !Buffer.isBuffer(buffer) || buffer.length < 2) return []
  const decoder = new Decoder(buffer)
  decoder.readInt16()
  const count = readNonNullCount(decoder, 'ConsumerProtocolSubscription.Topics', 2)
  const topics = new Array(count)
  for (let i = 0; i < count; i++) {
    topics[i] = Decoder.requireValue(decoder.readString(), 'ConsumerProtocolSubscription.Topics')
  }
  return topics
}

/**
 * Reads `ConsumerProtocolSubscription.OwnedPartitions` rows from the current decoder position.
 * @param {Decoder} decoder
 * @returns {Array<{topic: string, partitions: number[]}>}
 * @throws {KafkaJSPartialMessageError} when the count, any topic name, or any partition array is
 *   null, negative, or cut short
 */
const readOwnedPartitionRows = (decoder) => {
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
}

/**
 * Reads only the partitions a `ConsumerProtocolSubscription` reports owning: returns immediately
 * for any version-0 header (which carries no owned partitions, without reading `topics` or
 * `userData`), skips the topics and nullable `userData` by their encoded lengths without
 * allocating strings, arrays or `Buffer` views, and stops immediately after the owned rows so
 * nothing after them (`generationId` or `rackId`) is read.
 *
 * Accepting a version-0 header here only satisfies the cooperative leadership ownership gate; an
 * assigner such as the built-in `cooperative-sticky` still decodes `topics` and `userData` when
 * computing the assignment.
 *
 * A legacy kafkajs 2.2.4 version-1 subscription that ends cleanly right after `userData` (0
 * bytes remaining) is accepted as owning nothing. Every other unreadable shape — absent or
 * shorter than the two-byte version header, a negative version, a version of 2 or more ending
 * after `userData`, a truncated `OwnedPartitions` count (1 to 3 remaining bytes on v1), a null
 * array count (`-1`), a null topic name or a truncated row — throws `KafkaJSPartialMessageError`.
 * Internal to the cooperative group leader.
 *
 * @param {Buffer|null|undefined} buffer
 * @returns {Array<{topic: string, partitions: number[]}>}
 * @throws {KafkaJSPartialMessageError} when the subscription header or any field up to and
 *   including `OwnedPartitions` is missing, negative, null where forbidden, or cut short
 */
const readOwnedPartitions = (buffer) => {
  if (buffer == null || !Buffer.isBuffer(buffer)) {
    throw new KafkaJSPartialMessageError('ConsumerProtocolSubscription is missing')
  }
  if (buffer.length < 2) {
    throw new KafkaJSPartialMessageError(
      `ConsumerProtocolSubscription is shorter than its 2-byte version header (${buffer.length} byte(s))`
    )
  }
  const decoder = new Decoder(buffer)
  const version = decoder.readInt16()
  if (version < 0) {
    throw new KafkaJSPartialMessageError(
      `ConsumerProtocolSubscription has negative version ${version}`
    )
  }
  if (version === 0) return []

  skipStringArray(decoder, 'ConsumerProtocolSubscription.Topics')
  skipNullableBytes(decoder, 'ConsumerProtocolSubscription.UserData')

  if (version === 1 && !decoder.canReadBytes(1)) return []

  return readOwnedPartitionRows(decoder)
}

/**
 * Selective subscription reader for the built-in `cooperative-sticky` assigner: reads `version`,
 * `topics`, `userData`, `ownedPartitions` (for v1+), and any readable `generationId` (for v2+),
 * then stops before `rackId` so a corrupt rack suffix after valid ownership never fails the
 * built-in assigner.
 *
 * Because `ConsumerProtocolSubscription.Topics` is a non-nullable array of non-nullable strings in
 * the Kafka schema, this reader rejects a null topic list (`-1`), null topic name, or truncated
 * topic/userData fields on v0+ with `KafkaJSPartialMessageError` (unlike public
 * `MemberMetadata.decode`, which reads a null topic list as `[]` and remains unchanged).
 * Internal to `cooperative-sticky`.
 *
 * @param {Buffer} buffer
 * @returns {{
 *   version: number,
 *   topics: string[],
 *   userData: Buffer|null,
 *   ownedPartitions: Array<{topic: string, partitions: number[]}>,
 *   generationId?: number
 * }}
 * @throws {KafkaJSPartialMessageError} when the subscription header, topics, userData, or
 *   required ownedPartitions are truncated or malformed
 */
const readCooperativeStickySubscription = (buffer) => {
  const decoder = new Decoder(buffer)
  const version = decoder.readInt16()
  const count = readNonNullCount(decoder, 'ConsumerProtocolSubscription.Topics', 2)
  const topics = new Array(count)
  for (let i = 0; i < count; i++) {
    topics[i] = Decoder.requireValue(decoder.readString(), 'ConsumerProtocolSubscription.Topics')
  }
  const userData = decoder.readBytes()

  if (version < 1 || (version === 1 && !decoder.canReadBytes(1))) {
    return { version, topics, userData, ownedPartitions: [] }
  }

  const ownedPartitions = readOwnedPartitionRows(decoder)
  if (version < 2 || !decoder.canReadInt32()) {
    return { version, topics, userData, ownedPartitions }
  }

  return {
    version,
    topics,
    userData,
    ownedPartitions,
    generationId: decoder.readInt32(),
  }
}

module.exports = {
  readTopics,
  readOwnedPartitions,
  readCooperativeStickySubscription,
}
