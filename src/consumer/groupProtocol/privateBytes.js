const TypedArrayPrototype = Object.getPrototypeOf(Uint8Array.prototype)
const getArrayBuffer = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'buffer').get
const getByteOffset = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'byteOffset').get
const getByteLength = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'byteLength').get
const typedArraySet = TypedArrayPrototype.set

/**
 * Copies `value` into a fresh, unpooled `Buffer` backed by its own exact-sized `ArrayBuffer`,
 * without calling any method or getter on a `Buffer` input.
 *
 * `Buffer.from(buf)` is unsuitable at a trust boundary: Node invokes `buf.valueOf()` first (so a
 * `Buffer` whose `valueOf` returns an `ArrayBuffer` yields a view onto caller-owned memory), and
 * short copies share Node's pooled slab. Reading the intrinsic `TypedArray` internal slots
 * (`[[ViewedArrayBuffer]]`, `[[ByteOffset]]`, `[[ByteLength]]`) copies the bytes into a private
 * `ArrayBuffer` that neither a `Buffer` subclass, a retained pool slab nor a `SharedArrayBuffer`
 * writer can mutate afterwards.
 *
 * Non-`Buffer`, non-nullish values are converted once to their UTF-8 bytes, matching
 * `Encoder.writeBytes` and `Encoder.writeUVarIntBytes`, into a fresh unpooled `ArrayBuffer`.
 *
 * @param {Buffer|string|null|undefined} value
 * @returns {Buffer|null} `null` for `null` or `undefined`, otherwise a private unpooled `Buffer`
 * @throws {TypeError} when a forged `Buffer` (such as a `Proxy`) lacks genuine TypedArray slots
 */
const privateBytes = (value) => {
  if (value == null) {
    return null
  }

  if (Buffer.isBuffer(value)) {
    let sourceBuffer
    let sourceOffset
    let byteLength
    try {
      sourceBuffer = getArrayBuffer.call(value)
      sourceOffset = getByteOffset.call(value)
      byteLength = getByteLength.call(value)
    } catch {
      throw new TypeError('Expected a genuine Buffer')
    }
    const backing = new ArrayBuffer(byteLength)
    if (byteLength > 0) {
      typedArraySet.call(
        new Uint8Array(backing),
        new Uint8Array(sourceBuffer, sourceOffset, byteLength)
      )
    }
    return Buffer.from(backing)
  }

  const text = String(value)
  const byteLength = Buffer.byteLength(text, 'utf8')
  const backing = new ArrayBuffer(byteLength)
  const copy = Buffer.from(backing)
  if (byteLength > 0) {
    copy.write(text, 0, byteLength, 'utf8')
  }
  return copy
}

module.exports = privateBytes
