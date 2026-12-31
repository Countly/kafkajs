const Decoder = require('../decoder')
const { KafkaJSPartialMessageError } = require('../../errors')

/**
 * Reads the records section of one batch in place. One reader serves every record: entering a
 * record narrows the readable bytes to it, so no record needs a buffer view or a decoder of its
 * own, and a read past the record's end fails as it would on a view of that record alone.
 */
module.exports = class RecordReader extends Decoder {
  /**
   * @param {Buffer} buffer the bytes that hold the records section, up to its end
   * @param {number} offset where the records section starts
   */
  constructor(buffer, offset) {
    super(buffer)
    this.offset = offset
    this.start = 0
    this.end = buffer.length
  }

  canReadBytes(length) {
    return this.end - this.offset >= length
  }

  ensureReadable(length, reader) {
    if (length < 0 || this.end - this.offset < length) {
      throw new KafkaJSPartialMessageError(
        `Tried to read ${length} byte(s) with ${reader} at offset ${this.offset - this.start}, ` +
          `but only ${this.end - this.offset} byte(s) remain`
      )
    }
  }

  /**
   * Reads a record's length varint and narrows the reader to the record's body.
   * @returns {boolean} false for a length of -1, the null of a varint length, which no record has
   * @throws {KafkaJSPartialMessageError} when the length is negative otherwise or above the bytes left
   * @throws {KafkaJSInvalidVarIntError} when the length is not a valid varint
   */
  enterRecord() {
    const length = this.readVarInt()

    if (length === -1) {
      return false
    }

    this.ensureReadable(length, 'readVarIntBytes')
    this.start = this.offset
    this.end = this.offset + length
    return true
  }

  /**
   * Moves past the record entered last, whatever was read of it, and widens the reader again.
   * @returns {void}
   */
  leaveRecord() {
    this.offset = this.end
    this.start = 0
    this.end = this.buffer.length
  }
}
