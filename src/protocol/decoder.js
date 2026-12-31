const {
  KafkaJSCorruptRecordError,
  KafkaJSPartialMessageError,
  KafkaJSInvalidVarIntError,
  KafkaJSInvalidLongError,
} = require('../errors')
const Long = require('../utils/long')

const INT8_SIZE = 1
const INT16_SIZE = 2
const INT32_SIZE = 4
const INT64_SIZE = 8
const DOUBLE_SIZE = 8

const MOST_SIGNIFICANT_BIT = 0x80 // 128
const OTHER_BITS = 0x7f // 127

const UUID_SIZE = 16

/** Largest decoded protocol array count; record headers are bounded by their batch budget instead. */
const MAX_ARRAY_COUNT = 1000000

/**
 * @param {*} value
 * @returns {boolean} whether `value` is a number of at least 0 (`Infinity` included, NaN not)
 */
const isBudgetValue = (value) => typeof value === 'number' && value >= 0

/** Shared result for a record without headers, so the common case costs no array. */
const NO_HEADERS = Object.freeze([])

/** Largest tagged-field count accepted in one tag section. */
const MAX_TAGGED_FIELDS = 10000

/**
 * Shared result for the common empty tag section, so the per-partition tag buffers of a
 * flexible response cost no allocation. Its mutators throw so it can never be poisoned.
 * @type {Map<number, Buffer>}
 */
const EMPTY_TAGGED_FIELDS = Object.freeze(
  Object.assign(new Map(), {
    set: () => {
      throw new TypeError('The empty tagged-fields Map is shared and read-only')
    },
    delete: () => {
      throw new TypeError('The empty tagged-fields Map is shared and read-only')
    },
    clear: () => {
      throw new TypeError('The empty tagged-fields Map is shared and read-only')
    },
  })
)

/**
 * @param {number} count the decoded count
 * @param {number} limit the limit it exceeds
 * @param {string} label what was being counted, for the message
 * @returns {KafkaJSPartialMessageError} the non-retriable error for an over-limit count
 */
const countLimitError = (count, limit, label) =>
  new KafkaJSPartialMessageError(`${label} count ${count} is above the limit of ${limit}`)

module.exports = class Decoder {
  static int32Size() {
    return INT32_SIZE
  }

  static decodeZigZag(value) {
    return (value >>> 1) ^ -(value & 1)
  }

  /**
   * Refuses a null array that the message definition does not allow to be null at the version
   * being read. `readUVarIntArray` and `readUVarIntArrayAsync` return null for a compact length
   * of 0, and reading that as an empty list would let a malformed answer stand for "nothing to
   * report", such as an ACL creation that confirms no ACL.
   * @template T
   * @param {T[]|null} array what a compact array reader returned
   * @param {string} field the response field, as `<Message>.<Path>` in the Apache message
   *   definition, for the error
   * @returns {T[]} `array`
   * @throws {KafkaJSPartialMessageError} when `array` is null
   */
  static requireArray(array, field) {
    if (array === null) {
      throw new KafkaJSPartialMessageError(
        `${field} is a null array, but the message definition does not allow null there`
      )
    }

    return array
  }

  /**
   * Refuses a null string or bytes value that the message definition does not allow to be null at
   * the version being read. The string and bytes readers return null for the null length, and a
   * required field read as null would reach the caller as the text `null` or a crash.
   * @template T
   * @param {T|null} value what a string or bytes reader returned
   * @param {string} field the response field, as `<Message>.<Path>` in the Apache message
   *   definition, for the error
   * @returns {T} `value`
   * @throws {KafkaJSPartialMessageError} when `value` is null
   */
  static requireValue(value, field) {
    if (value === null) {
      throw new KafkaJSPartialMessageError(
        `${field} is null, but the message definition does not allow null there`
      )
    }

    return value
  }

  constructor(buffer, budget = { remaining: buffer.length }) {
    this.arrayBudget = budget
    this.buffer = buffer
    this.offset = 0
  }

  /**
   * A response frame can be truncated or corrupt. Reading past the end of the buffer crashes
   * with Node's ERR_BUFFER_OUT_OF_BOUNDS (upstream #1374) instead of a typed, catchable error.
   * @param {number} length bytes the caller is about to consume
   * @param {string} reader name of the calling reader, for the message
   */
  ensureReadable(length, reader) {
    if (length < 0 || !this.canReadBytes(length)) {
      throw new KafkaJSPartialMessageError(
        `Tried to read ${length} byte(s) with ${reader} at offset ${this.offset}, ` +
          `but only ${this.buffer.length - this.offset} byte(s) remain`
      )
    }
  }

  /**
   * Allow one array entry per frame byte across this decoder and its slices.
   * Keep the separate one-million-entry cap on each individual allocation.
   * Complements `ensureReadable`, which only checks that the bytes exist: a large buffer could
   * otherwise make a hostile count allocate and decode millions of elements. Call it after the
   * reader's null and negative-length handling; compact readers pass the wire value minus one.
   * @param {number} count the decoded entry count
   * @param {string} label the reader or field, for the error
   * @returns {number} `count`
   * @throws {KafkaJSPartialMessageError} (non-retriable) when `count` is above the limit
   */
  assertCount(count, label) {
    if (count > MAX_ARRAY_COUNT) {
      throw countLimitError(count, MAX_ARRAY_COUNT, label)
    }
    if (count > this.arrayBudget.remaining) {
      throw countLimitError(count, this.arrayBudget.remaining, label)
    }
    this.arrayBudget.remaining -= count

    return count
  }

  readInt8() {
    this.ensureReadable(INT8_SIZE, 'readInt8')
    const value = this.buffer.readInt8(this.offset)
    this.offset += INT8_SIZE
    return value
  }

  canReadInt16() {
    return this.canReadBytes(INT16_SIZE)
  }

  readInt16() {
    this.ensureReadable(INT16_SIZE, 'readInt16')
    const value = this.buffer.readInt16BE(this.offset)
    this.offset += INT16_SIZE
    return value
  }

  canReadInt32() {
    return this.canReadBytes(INT32_SIZE)
  }

  readInt32() {
    this.ensureReadable(INT32_SIZE, 'readInt32')
    const value = this.buffer.readInt32BE(this.offset)
    this.offset += INT32_SIZE
    return value
  }

  canReadInt64() {
    return this.canReadBytes(INT64_SIZE)
  }

  readInt64() {
    this.ensureReadable(INT64_SIZE, 'readInt64')
    const first = this.buffer[this.offset]
    const last = this.buffer[this.offset + 7]

    const low =
      (first << 24) + // Overflow
      this.buffer[this.offset + 1] * 2 ** 16 +
      this.buffer[this.offset + 2] * 2 ** 8 +
      this.buffer[this.offset + 3]
    const high =
      this.buffer[this.offset + 4] * 2 ** 24 +
      this.buffer[this.offset + 5] * 2 ** 16 +
      this.buffer[this.offset + 6] * 2 ** 8 +
      last
    this.offset += INT64_SIZE

    return (BigInt(low) << 32n) + BigInt(high)
  }

  readDouble() {
    this.ensureReadable(DOUBLE_SIZE, 'readDouble')
    const value = this.buffer.readDoubleBE(this.offset)
    this.offset += DOUBLE_SIZE
    return value
  }

  readString() {
    const byteLength = this.readInt16()

    if (byteLength === -1) {
      return null
    }

    this.ensureReadable(byteLength, 'readString')
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    const value = stringBuffer.toString('utf8')
    this.offset += byteLength
    return value
  }

  readVarIntString() {
    const byteLength = this.readVarInt()

    if (byteLength === -1) {
      return null
    }

    this.ensureReadable(byteLength, 'readVarIntString')
    const value = this.buffer.toString('utf8', this.offset, this.offset + byteLength)
    this.offset += byteLength
    return value
  }

  readUVarIntString() {
    const byteLength = this.readUVarInt()

    if (byteLength === 0) {
      return null
    }

    this.ensureReadable(byteLength - 1, 'readUVarIntString')
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength - 1)
    const value = stringBuffer.toString('utf8')

    this.offset += byteLength - 1
    return value
  }

  canReadBytes(length) {
    return this.buffer.length - this.offset >= length
  }

  readBytes(byteLength = this.readInt32()) {
    if (byteLength === -1) {
      return null
    }

    this.ensureReadable(byteLength, 'readBytes')
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength
    return stringBuffer
  }

  readVarIntBytes() {
    const byteLength = this.readVarInt()

    if (byteLength === -1) {
      return null
    }

    this.ensureReadable(byteLength, 'readVarIntBytes')
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength
    return stringBuffer
  }

  /**
   * COMPACT_BYTES / COMPACT_NULLABLE_BYTES: an unsigned varint holding the payload length + 1,
   * then that many bytes. 0 is the null sentinel, 1 is empty.
   * @see https://kafka.apache.org/43/design/protocol
   * @returns {Buffer|null}
   */
  readUVarIntBytes() {
    const byteLength = this.readUVarInt()

    if (byteLength === 0) {
      return null
    }

    const payloadLength = byteLength - 1
    this.ensureReadable(payloadLength, 'readUVarIntBytes')
    const payload = this.buffer.slice(this.offset, this.offset + payloadLength)
    this.offset += payloadLength
    return payload
  }

  /**
   * A tagged field's size prefix is the raw serialized byte count, not the compact
   * "length + 1" used by COMPACT_BYTES, so tag sections cannot be read with
   * readUVarIntBytes().
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields
   * @returns {Buffer} exactly the next N bytes, where N is the unsigned varint just read
   */
  readRawUVarIntBytes() {
    const byteLength = this.readUVarInt()
    this.ensureReadable(byteLength, 'readRawUVarIntBytes')
    const payload = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength
    return payload
  }

  readBoolean() {
    return this.readInt8() === 1
  }

  /**
   * UUID: 16 raw big-endian bytes, rendered as the canonical lowercase 8-4-4-4-12 hex form.
   * The all-zero UUID is the "no UUID" sentinel and reads back as null.
   * @see https://kafka.apache.org/43/design/protocol
   * @returns {string|null}
   */
  readUuid() {
    this.ensureReadable(UUID_SIZE, 'readUuid')
    const hex = this.buffer.toString('hex', this.offset, this.offset + UUID_SIZE)
    this.offset += UUID_SIZE

    if (hex === '00000000000000000000000000000000') {
      return null
    }

    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(
      16,
      20
    )}-${hex.slice(20)}`
  }

  readAll() {
    const result = this.buffer.slice(this.offset)
    this.offset += Buffer.byteLength(this.buffer)
    return result
  }

  /**
   * INT32-counted ARRAY; a count of -1 reads as an empty array.
   * Reserves storage only after count and byte validation, at most one slot per remaining
   * byte. An element error throws without returning a partial array.
   * @param {(decoder: Decoder) => *} reader reads one element
   * @returns {Array}
   * @throws {KafkaJSPartialMessageError} when the count is above the limit or the bytes are short
   */
  readArray(reader) {
    const length = this.readInt32()

    if (length === -1) {
      return []
    }

    this.assertCount(length, 'readArray')
    this.ensureReadable(length, 'readArray')
    const array = new Array(length)
    for (let i = 0; i < length; i++) {
      array[i] = reader(this)
    }

    return array
  }

  /**
   * Signed-varint-counted record headers, bounded by the bytes left in this decoder and by the
   * headers left in the batch's budget, which every record of the batch draws on. A count of 0 or
   * -1 reads as a shared, frozen empty array. Any other result grows as entries decode, without
   * preallocating from the untrusted count; the count is debited from the budget once all of them
   * have decoded.
   * @param {(decoder: Decoder) => *} reader reads one header
   * @param {{ remaining: number, limit: number }} budget the headers the batch may still decode,
   *   and the batch's header ceiling
   * @returns {Array} headers in wire order
   * @throws {TypeError} when `remaining` or `limit` is not a number of at least 0, before any read
   * @throws {KafkaJSPartialMessageError} when the count is negative other than -1, exceeds the
   *   remaining bytes, or a header is truncated
   * @throws {KafkaJSCorruptRecordError} with reason `count` and the ceiling as `limit` when the
   *   count is above `remaining`, before any header is read
   */
  readVarIntArrayBytesBounded(reader, budget) {
    if (!isBudgetValue(budget?.remaining) || !isBudgetValue(budget.limit)) {
      throw new TypeError('The header budget needs a remaining and a limit of at least 0')
    }

    const length = this.readVarInt()

    if (length === 0 || length === -1) {
      return NO_HEADERS
    }

    this.ensureReadable(length, 'readVarIntArrayBytesBounded')

    if (length > budget.remaining) {
      throw new KafkaJSCorruptRecordError(
        `Record header count ${length} is above the ${budget.remaining} headers left of the batch header ceiling ${budget.limit}`,
        { reason: 'count', limit: budget.limit }
      )
    }

    const array = []
    for (let i = 0; i < length; i++) {
      array.push(reader(this))
    }

    budget.remaining -= length
    return array
  }

  /**
   * COMPACT_ARRAY: an unsigned varint holding the count + 1. According to the protocol type
   * documentation: https://kafka.apache.org/protocol#protocol_types, a compact array with length
   * zero is a null array. An array with length 1 is an empty array and needs no count or byte check.
   * Reserves storage only after count and byte validation; an element error returns no partial array.
   * @param {(decoder: Decoder) => *} reader reads one element
   * @returns {Array|null} null for the null array
   * @throws {KafkaJSPartialMessageError} when the count is above the limit or the bytes are short
   */
  readUVarIntArray(reader) {
    const length = this.readUVarInt()

    if (length === 0) {
      return null
    }

    if (length === 1) {
      return []
    }

    const count = length - 1
    this.assertCount(count, 'readUVarIntArray')
    this.ensureReadable(count, 'readUVarIntArray')
    const array = new Array(count)
    for (let i = 0; i < count; i++) {
      array[i] = reader(this)
    }

    return array
  }

  /**
   * `readArray` with each element read through an async reader, awaited one after another.
   * Reserves storage only after count and byte validation; rejects without publishing a partial array.
   * @param {(decoder: Decoder, context: *) => Promise<*>|*} reader reads one element
   * @param {*} [context] passed to every `reader` call, so a reader needs no closure per call
   * @returns {Promise<Array>}
   * @throws {KafkaJSPartialMessageError} when the count is above the limit or the bytes are short
   */
  async readArrayAsync(reader, context) {
    const length = this.readInt32()

    if (length === -1) {
      return []
    }

    this.assertCount(length, 'readArrayAsync')
    this.ensureReadable(length, 'readArrayAsync')
    const array = new Array(length)
    for (let i = 0; i < length; i++) {
      array[i] = await reader(this, context)
    }

    return array
  }

  /**
   * `readUVarIntArray`'s compact-array framing (a UVarInt length, 0 meaning null), with each
   * element read through an async reader. Used where an element decode itself awaits, such as a
   * Fetch v12+ partition's record batch.
   * Reserves storage only after count and byte validation; rejects without publishing a partial array.
   * @param {(decoder: Decoder, context: *) => Promise<*>} reader
   * @param {*} [context] passed to every `reader` call, so a reader needs no closure per call
   * @returns {Promise<Array|null>}
   * @throws {KafkaJSPartialMessageError} when the count is above the limit or the bytes are short
   */
  async readUVarIntArrayAsync(reader, context) {
    const length = this.readUVarInt()

    if (length === 0) {
      return null
    }

    const count = length - 1
    this.assertCount(count, 'readUVarIntArrayAsync')
    this.ensureReadable(count, 'readUVarIntArrayAsync')
    const array = new Array(count)
    for (let i = 0; i < count; i++) {
      array[i] = await reader(this, context)
    }

    return array
  }

  /**
   * Reads a signed INT32 varint (ZigZag), as a record writes its lengths and deltas.
   * @returns {number}
   * @throws {KafkaJSInvalidVarIntError} when the fifth byte still has its continuation bit: an INT32
   *         takes at most 5 bytes, and a longer one would wrap the shift into a wrong value; or when
   *         a fifth and last byte is above 0x0f, so it carries bits beyond 32
   * @throws {KafkaJSPartialMessageError} when the buffer ends inside the varint
   */
  readVarInt() {
    let currentByte
    let result = 0
    let i = 0

    do {
      if (i > 28) {
        throw new KafkaJSInvalidVarIntError('Invalid VarInt, must contain 5 bytes or less')
      }
      this.ensureReadable(1, 'readVarInt')
      currentByte = this.buffer[this.offset++]
      result += (currentByte & OTHER_BITS) << i
      i += 7
    } while (currentByte >= MOST_SIGNIFICANT_BIT)

    // i is 35 when the fifth byte ended the varint
    if (i === 35 && currentByte > 0x0f) {
      throw new KafkaJSInvalidVarIntError('Invalid VarInt, the fifth byte carries bits beyond 32')
    }

    return Decoder.decodeZigZag(result)
  }

  /**
   * Reads an unsigned INT32 varint, as flexible versions write compact lengths and tags. Bitwise
   * operators work on signed 32-bit integers, so `>>> 0` returns the result unsigned.
   * @returns {number}
   * @throws {KafkaJSInvalidVarIntError} when the fifth byte still has its continuation bit, or is
   *         above 0x0f and so carries bits beyond 32
   * @throws {KafkaJSPartialMessageError} when the buffer ends inside the varint
   */
  readUVarInt() {
    let currentByte
    let result = 0
    let i = 0
    this.ensureReadable(1, 'readUVarInt')
    while (((currentByte = this.buffer[this.offset++]) & MOST_SIGNIFICANT_BIT) !== 0) {
      result |= (currentByte & OTHER_BITS) << i
      i += 7
      if (i > 28) {
        throw new KafkaJSInvalidVarIntError('Invalid VarInt, must contain 5 bytes or less')
      }
      this.ensureReadable(1, 'readUVarInt')
    }
    if (i === 28 && currentByte > 0x0f) {
      throw new KafkaJSInvalidVarIntError('Invalid VarInt, the fifth byte carries bits beyond 32')
    }
    result |= currentByte << i
    return result >>> 0
  }

  /**
   * TAG_BUFFER: every structure in a flexible version ends with one. The section is a count,
   * then that many `(tag, length, value)` triples in strictly ascending tag order; an empty
   * section is a single 0x00 byte. Values are returned raw — the codec that knows the tag
   * decodes them; unknown tags are kept as bytes so nothing is silently dropped.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields
   * The returned Map is **read-only**: an empty section returns a single shared instance, because
   * every struct of a flexible message ends with a tag buffer and almost all of them are empty —
   * a Metadata v12 response with 100 topics of 50 partitions would otherwise allocate ~5 100 Maps
   * per refresh.
   *
   * @returns {Map<number, Buffer>} raw tagged values, in the order they appeared
   * @throws {KafkaJSPartialMessageError} when the section is malformed or truncated, or declares
   *   more than 10,000 fields (checked before the Map is allocated)
   */
  readTaggedFields() {
    const numberOfTaggedFields = this.readUVarInt()

    if (numberOfTaggedFields === 0) {
      return EMPTY_TAGGED_FIELDS
    }

    if (numberOfTaggedFields > MAX_TAGGED_FIELDS) {
      throw countLimitError(numberOfTaggedFields, MAX_TAGGED_FIELDS, 'Tagged fields')
    }

    const taggedFields = new Map()
    let previousTag = -1

    for (let i = 0; i < numberOfTaggedFields; i++) {
      const tag = this.readUVarInt()

      if (tag <= previousTag) {
        throw new KafkaJSPartialMessageError(
          `Tagged fields must be serialized in ascending tag order without duplicates, ` +
            `read tag ${tag} after ${previousTag} at offset ${this.offset}`
        )
      }

      previousTag = tag
      taggedFields.set(tag, this.readRawUVarIntBytes())
    }

    return taggedFields
  }

  /**
   * Reads a signed INT64 varint (ZigZag) as a `Long`, see {@link readVarLongValue}.
   * @returns {Long}
   */
  readVarLong() {
    return Long.fromValue(this.readVarLongValue())
  }

  /**
   * Reads a signed INT64 varint (ZigZag), as a record writes its timestamp delta.
   * @returns {number|bigint} a safe integer for a varint of at most 7 bytes, else a bigint
   * @throws {KafkaJSInvalidLongError} when the tenth byte still has its continuation bit, or is
   *         above 0x01 and so carries bits beyond 64: `Long` is not wrapped to 64 bits, so the value
   *         would leave the INT64 range
   * @throws {KafkaJSPartialMessageError} when the buffer ends inside the varint
   */
  readVarLongValue() {
    let currentByte
    let i = 0

    // Up to 7 bytes (49 bits) add up exactly in a Number: the common case, with no BigInt.
    let small = 0
    do {
      this.ensureReadable(1, 'readVarLong')
      currentByte = this.buffer[this.offset++]
      small += (currentByte & OTHER_BITS) * 2 ** i
      i += 7
    } while (currentByte >= MOST_SIGNIFICANT_BIT && i < 49)

    if (currentByte < MOST_SIGNIFICANT_BIT) {
      return small % 2 === 0 ? small / 2 : -(small + 1) / 2
    }

    let result = BigInt(small)
    do {
      if (i > 63) {
        throw new KafkaJSInvalidLongError('Invalid Long, must contain 9 bytes or less')
      }
      this.ensureReadable(1, 'readVarLong')
      currentByte = this.buffer[this.offset++]
      result += BigInt(currentByte & OTHER_BITS) << BigInt(i)
      i += 7
    } while (currentByte >= MOST_SIGNIFICANT_BIT)

    // i is 70 when the tenth byte ended the varint
    if (i === 70 && currentByte > 0x01) {
      throw new KafkaJSInvalidLongError('Invalid Long, the tenth byte carries bits beyond 64')
    }

    // zigzag
    return (result >> 1n) ^ -(result & 1n)
  }

  slice(size) {
    return new Decoder(this.buffer.slice(this.offset, this.offset + size), this.arrayBudget)
  }

  forward(size) {
    this.offset += size
  }
}
