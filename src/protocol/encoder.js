const Long = require('../utils/long')
const { KafkaJSInvariantViolation } = require('../errors')

const INT8_SIZE = 1
const INT16_SIZE = 2
const INT32_SIZE = 4
const INT64_SIZE = 8
const DOUBLE_SIZE = 8

const MOST_SIGNIFICANT_BIT = 0x80 // 128
const OTHER_BITS = 0x7f // 127
const UNSIGNED_INT32_MAX_NUMBER = 0xffffff80
const UNSIGNED_INT64_MAX_NUMBER = 0xffffffffffffff80n

const UUID_SIZE = 16
const UUID_STRING = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
const NO_UUID = Buffer.alloc(UUID_SIZE)
/** The next distinct valid uuid after this many entries clears the cache. */
const UUID_CACHE_LIMIT = 4096
/** @type {Map<string, Buffer>} the bytes of each remembered uuid string, never written to */
const uuidBytes = new Map()

/**
 * The 16 raw bytes of a canonical uuid string, parsed once and remembered, so a topic id that every
 * request carries is not parsed again for each request.
 * @param {string} value
 * @returns {Buffer|undefined} undefined when the string is not a canonical uuid
 */
const uuidBytesOf = (value) => {
  let raw = uuidBytes.get(value)
  if (raw === undefined && UUID_STRING.test(value)) {
    // A pooled view could keep a whole allocation pool alive for each cached uuid.
    raw = Buffer.alloc(UUID_SIZE)
    const written = raw.write(value.replace(/-/g, ''), 0, UUID_SIZE, 'hex')
    if (written !== UUID_SIZE) return undefined

    // Copy the validated ASCII text so a substring cannot keep its parent string alive.
    const key = Buffer.from(value, 'ascii').toString('ascii')
    if (uuidBytes.size >= UUID_CACHE_LIMIT) uuidBytes.clear()
    uuidBytes.set(key, raw)
  }
  return raw
}

module.exports = class Encoder {
  static encodeZigZag(value) {
    return (value << 1) ^ (value >> 31)
  }

  static encodeZigZag64(value) {
    const longValue = Long.fromValue(value)
    return longValue.shiftLeft(1).xor(longValue.shiftRight(63))
  }

  static sizeOfVarInt(value) {
    let encodedValue = this.encodeZigZag(value)
    let bytes = 1

    while ((encodedValue & UNSIGNED_INT32_MAX_NUMBER) !== 0) {
      bytes += 1
      encodedValue >>>= 7
    }

    return bytes
  }

  static sizeOfVarLong(value) {
    let longValue = Encoder.encodeZigZag64(value)
    let bytes = 1

    while (longValue.and(UNSIGNED_INT64_MAX_NUMBER).notEquals(Long.fromInt(0))) {
      bytes += 1
      longValue = longValue.shiftRightUnsigned(7)
    }

    return bytes
  }

  static sizeOfVarIntBytes(value) {
    const size = value == null ? -1 : Buffer.byteLength(value)

    if (size < 0) {
      return Encoder.sizeOfVarInt(-1)
    }

    return Encoder.sizeOfVarInt(size) + size
  }

  static nextPowerOfTwo(value) {
    return 1 << (31 - Math.clz32(value) + 1)
  }

  /**
   * The string a broker reads back from what `writeString` and `writeUVarIntString` wrote for
   * `name`. UTF-8 writes each lone surrogate as U+FFFD, so a broker's echo of such a name differs
   * from `name`. A well-formed name is returned as it is.
   * @param {string|null|undefined} name
   * @returns {string|null|undefined} `name`, with each lone surrogate replaced by U+FFFD
   */
  static sentForm(name) {
    return typeof name === 'string' ? name.toWellFormed() : name
  }

  /**
   * Whether `echoed` is the string a broker reads back from what `writeString` and
   * `writeUVarIntString` wrote for `sent`.
   * @param {string|null} echoed
   * @param {string} sent
   * @returns {boolean}
   */
  static isEchoOf(echoed, sent) {
    return echoed === sent || echoed === Encoder.sentForm(sent)
  }

  /**
   * An encoder over bytes already written, without a copy: its size is the buffer's length.
   * @param {Buffer} buffer
   * @returns {Encoder}
   */
  static wrap(buffer) {
    const encoder = Object.create(Encoder.prototype)
    encoder.buf = buffer
    encoder.offset = buffer.length
    return encoder
  }

  /**
   * Construct a new encoder with the given initial size
   *
   * @param {number} [initialSize] initial size
   */
  constructor(initialSize = 511) {
    // Not zero-filled: only bytes below `offset` are ever exposed, and every write fills them.
    // Never from Node's shared pool: a pooled slice measurably slowed later decoding and framing.
    this.buf = Buffer.allocUnsafeSlow(Encoder.nextPowerOfTwo(initialSize))
    this.offset = 0
  }

  /**
   * @param {Buffer} buffer
   */
  writeBufferInternal(buffer) {
    const bufferLength = buffer.length
    this.ensureAvailable(bufferLength)
    buffer.copy(this.buf, this.offset, 0)
    this.offset += bufferLength
  }

  ensureAvailable(length) {
    if (this.offset + length > this.buf.length) {
      const newLength = Encoder.nextPowerOfTwo(this.offset + length)
      const newBuffer = Buffer.allocUnsafeSlow(newLength)
      this.buf.copy(newBuffer, 0, 0, this.offset)
      this.buf = newBuffer
    }
  }

  get buffer() {
    return this.buf.slice(0, this.offset)
  }

  writeInt8(value) {
    this.ensureAvailable(INT8_SIZE)
    this.buf.writeInt8(value, this.offset)
    this.offset += INT8_SIZE
    return this
  }

  writeInt16(value) {
    this.ensureAvailable(INT16_SIZE)
    this.buf.writeInt16BE(value, this.offset)
    this.offset += INT16_SIZE
    return this
  }

  writeInt32(value) {
    this.ensureAvailable(INT32_SIZE)
    this.buf.writeInt32BE(value, this.offset)
    this.offset += INT32_SIZE
    return this
  }

  writeUInt32(value) {
    this.ensureAvailable(INT32_SIZE)
    this.buf.writeUInt32BE(value, this.offset)
    this.offset += INT32_SIZE
    return this
  }

  writeInt64(value) {
    this.ensureAvailable(INT64_SIZE)
    const longValue = Long.fromValue(value)
    this.buf.writeInt32BE(longValue.getHighBits(), this.offset)
    this.buf.writeInt32BE(longValue.getLowBits(), this.offset + INT32_SIZE)
    this.offset += INT64_SIZE
    return this
  }

  writeDouble(value) {
    this.ensureAvailable(DOUBLE_SIZE)
    this.buf.writeDoubleBE(value, this.offset)
    this.offset += DOUBLE_SIZE
    return this
  }

  writeBoolean(value) {
    value ? this.writeInt8(1) : this.writeInt8(0)
    return this
  }

  writeString(value) {
    if (value == null) {
      this.writeInt16(-1)
      return this
    }

    const byteLength = Buffer.byteLength(value, 'utf8')
    this.ensureAvailable(INT16_SIZE + byteLength)
    this.writeInt16(byteLength)
    this.buf.write(value, this.offset, byteLength, 'utf8')
    this.offset += byteLength
    return this
  }

  writeVarIntString(value) {
    if (value == null) {
      this.writeVarInt(-1)
      return this
    }

    const byteLength = Buffer.byteLength(value, 'utf8')
    this.writeVarInt(byteLength)
    this.ensureAvailable(byteLength)
    this.buf.write(value, this.offset, byteLength, 'utf8')
    this.offset += byteLength
    return this
  }

  writeUVarIntString(value) {
    if (value == null) {
      this.writeUVarInt(0)
      return this
    }

    const byteLength = Buffer.byteLength(value, 'utf8')
    this.writeUVarInt(byteLength + 1)
    this.ensureAvailable(byteLength)
    this.buf.write(value, this.offset, byteLength, 'utf8')
    this.offset += byteLength
    return this
  }

  writeBytes(value) {
    if (value == null) {
      this.writeInt32(-1)
      return this
    }

    if (Buffer.isBuffer(value)) {
      // raw bytes
      this.ensureAvailable(INT32_SIZE + value.length)
      this.writeInt32(value.length)
      this.writeBufferInternal(value)
    } else {
      const valueToWrite = String(value)
      const byteLength = Buffer.byteLength(valueToWrite, 'utf8')
      this.ensureAvailable(INT32_SIZE + byteLength)
      this.writeInt32(byteLength)
      this.buf.write(valueToWrite, this.offset, byteLength, 'utf8')
      this.offset += byteLength
    }

    return this
  }

  writeVarIntBytes(value) {
    if (value == null) {
      this.writeVarInt(-1)
      return this
    }

    if (Buffer.isBuffer(value)) {
      // raw bytes
      this.writeVarInt(value.length)
      this.writeBufferInternal(value)
    } else {
      const valueToWrite = String(value)
      const byteLength = Buffer.byteLength(valueToWrite, 'utf8')
      this.writeVarInt(byteLength)
      this.ensureAvailable(byteLength)
      this.buf.write(valueToWrite, this.offset, byteLength, 'utf8')
      this.offset += byteLength
    }

    return this
  }

  /**
   * COMPACT_BYTES / COMPACT_NULLABLE_BYTES: the payload length + 1 as an unsigned varint,
   * then the payload. null writes the single 0x00 sentinel.
   * @param {Buffer|string|null} [value]
   * @returns {Encoder} this
   */
  writeUVarIntBytes(value) {
    if (value == null) {
      this.writeUVarInt(0)
      return this
    }

    if (Buffer.isBuffer(value)) {
      // raw bytes
      this.writeUVarInt(value.length + 1)
      this.writeBufferInternal(value)
    } else {
      const valueToWrite = String(value)
      const byteLength = Buffer.byteLength(valueToWrite, 'utf8')
      this.writeUVarInt(byteLength + 1)
      this.ensureAvailable(byteLength)
      this.buf.write(valueToWrite, this.offset, byteLength, 'utf8')
      this.offset += byteLength
    }

    return this
  }

  writeEncoder(value) {
    if (value == null || !Buffer.isBuffer(value.buf)) {
      throw new Error('value should be an instance of Encoder')
    }

    this.writeBufferInternal(value.buffer)
    return this
  }

  writeEncoderArray(value) {
    if (!Array.isArray(value) || value.some((v) => v == null || !Buffer.isBuffer(v.buf))) {
      throw new Error('all values should be an instance of Encoder[]')
    }

    value.forEach((v) => {
      this.writeBufferInternal(v.buffer)
    })
    return this
  }

  writeBuffer(value) {
    if (!Buffer.isBuffer(value)) {
      throw new Error('value should be an instance of Buffer')
    }

    this.writeBufferInternal(value)
    return this
  }

  /**
   * @param {any[]} array
   * @param {'int32'|'number'|'string'|'object'} [type]
   */
  writeNullableArray(array, type) {
    // A null value is encoded with length of -1 and there are no following bytes
    // On the context of this library, empty array and null are the same thing
    const length = array.length !== 0 ? array.length : -1
    this.writeArray(array, type, length)
    return this
  }

  /**
   * @param {any[]} array
   * @param {'int32'|'number'|'string'|'object'} [type]
   * @param {number} [length]
   */
  writeArray(array, type, length) {
    const arrayLength = length == null ? array.length : length
    this.writeInt32(arrayLength)
    if (type !== undefined) {
      switch (type) {
        case 'int32':
        case 'number':
          array.forEach((value) => this.writeInt32(value))
          break
        case 'string':
          array.forEach((value) => this.writeString(value))
          break
        case 'object':
          this.writeEncoderArray(array)
          break
      }
    } else {
      array.forEach((value) => {
        switch (typeof value) {
          case 'number':
            this.writeInt32(value)
            break
          case 'string':
            this.writeString(value)
            break
          case 'object':
            this.writeEncoder(value)
            break
        }
      })
    }
    return this
  }

  writeVarIntArray(array, type) {
    if (type === 'object') {
      this.writeVarInt(array.length)
      this.writeEncoderArray(array)
    } else {
      const objectArray = array.filter((v) => typeof v === 'object')
      this.writeVarInt(objectArray.length)
      this.writeEncoderArray(objectArray)
    }
    return this
  }

  /**
   * Compact array (KIP-482): the element count plus one as an unsigned varint, then the elements.
   *
   * Without `type` only sub-encoders are written and everything else is dropped, which is why an
   * array of raw numbers - a `[]int32` field such as `ForgottenTopicsData.Partitions` - has to say
   * so explicitly.
   *
   * A null array is written as 0, whatever the type.
   *
   * @param {any[]|null} array
   * @param {'int32'|'number'|'object'} [type]
   * @returns {Encoder} this
   */
  writeUVarIntArray(array, type) {
    if (array === null) {
      this.writeUVarInt(0)
    } else if (type === 'object') {
      this.writeUVarInt(array.length + 1)
      this.writeEncoderArray(array)
    } else if (type === 'int32' || type === 'number') {
      this.writeUVarInt(array.length + 1)
      array.forEach((value) => this.writeInt32(value))
    } else {
      const objectArray = array.filter((v) => typeof v === 'object')
      this.writeUVarInt(objectArray.length + 1)
      this.writeEncoderArray(objectArray)
    }
    return this
  }

  // Based on:
  // https://en.wikipedia.org/wiki/LEB128 Using LEB128 format similar to VLQ.
  // https://github.com/addthis/stream-lib/blob/master/src/main/java/com/clearspring/analytics/util/Varint.java#L106
  writeVarInt(value) {
    return this.writeUVarInt(Encoder.encodeZigZag(value))
  }

  writeUVarInt(value) {
    while ((value & UNSIGNED_INT32_MAX_NUMBER) !== 0) {
      this.ensureAvailable(INT8_SIZE)
      this.buf[this.offset++] = (value & OTHER_BITS) | MOST_SIGNIFICANT_BIT
      value >>>= 7
    }
    this.ensureAvailable(INT8_SIZE)
    this.buf[this.offset++] = value & OTHER_BITS
    return this
  }

  writeVarLong(value) {
    const byteArray = []
    let longValue = Encoder.encodeZigZag64(value)

    while (longValue.and(UNSIGNED_INT64_MAX_NUMBER).notEquals(Long.fromInt(0))) {
      byteArray.push(longValue.and(OTHER_BITS).or(MOST_SIGNIFICANT_BIT).toInt())
      longValue = longValue.shiftRightUnsigned(7)
    }

    byteArray.push(longValue.toInt())

    this.writeBufferInternal(Buffer.from(byteArray))
    return this
  }

  /**
   * TAG_BUFFER: the count of tagged fields, then each field as
   * `(tag, byte length, value)` in strictly ascending tag order. An empty or omitted list is
   * the single 0x00 byte that every structure of a flexible version must still carry.
   *
   * Values arrive already serialized. Dropping a field whose value equals its default is the
   * codec's decision, not this method's.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields
   * @param {{ tag: number, value: Buffer|Encoder }[]} [fields]
   * @returns {Encoder} this
   * @throws {KafkaJSInvariantViolation} on a duplicate tag, which only a codec bug can produce
   */
  writeTaggedFields(fields) {
    if (fields == null || fields.length === 0) {
      return this.writeUVarInt(0)
    }

    const sorted = [...fields].sort((a, b) => a.tag - b.tag)
    this.writeUVarInt(sorted.length)

    let previousTag = -1
    for (const { tag, value } of sorted) {
      if (tag === previousTag) {
        throw new KafkaJSInvariantViolation(`duplicate tag ${tag} in a tagged-field section`)
      }

      previousTag = tag
      const buffer = Buffer.isBuffer(value) ? value : value.buffer
      this.writeUVarInt(tag)
      this.writeUVarInt(buffer.length)
      this.writeBufferInternal(buffer)
    }

    return this
  }

  /**
   * UUID: 16 raw big-endian bytes. The all-zero UUID is the "no UUID" sentinel, so null is
   * written as 16 zero bytes.
   * @see https://kafka.apache.org/43/design/protocol
   * @param {string|Buffer|null} [value] canonical 8-4-4-4-12 hex, raw 16 bytes, or null
   * @returns {Encoder} this
   * @throws {Error} when the value is neither a canonical uuid string nor 16 bytes
   */
  writeUuid(value) {
    let raw

    if (value == null) {
      raw = NO_UUID
    } else if (typeof value === 'string') {
      raw = uuidBytesOf(value)
    } else if (Buffer.isBuffer(value)) {
      raw = value
    } else if (UUID_STRING.test(value)) {
      raw = Buffer.from(String(value).replace(/-/g, ''), 'hex')
    }

    if (raw == null || raw.length !== UUID_SIZE) {
      throw new Error(`value is not a uuid: ${JSON.stringify(value)}`)
    }

    this.writeBufferInternal(raw)
    return this
  }

  size() {
    // We can use the offset here directly, because we anyways will not re-encode the buffer when writing
    return this.offset
  }

  toJSON() {
    return this.buffer.toJSON()
  }
}
