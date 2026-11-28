const { types } = require('util')

const BufferPrototype = Buffer.prototype
const getPrototypeOf = Reflect.getPrototypeOf
const TypedArrayPrototype = Object.getPrototypeOf(Uint8Array.prototype)
const getArrayBuffer = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'buffer').get
const getByteOffset = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'byteOffset').get
const getByteLength = Object.getOwnPropertyDescriptor(TypedArrayPrototype, 'byteLength').get
const typedArraySet = TypedArrayPrototype.set

/**
 * Whether `value` is both a genuine `Uint8Array` (internal V8 brand, never a `Proxy` or a
 * non-byte TypedArray such as `Int32Array`) and has `Buffer.prototype` in its prototype chain
 * without traversing any `Proxy` link. Walking `Reflect.getPrototypeOf` while stopping at any
 * `util.types.isProxy` node prevents prototype-chain `getPrototypeOf` traps from executing while
 * preserving ordinary `Buffer` subclasses and cross-realm `Uint8Array` inputs.
 * @param {*} value
 * @returns {boolean}
 */
const isGenuineBuffer = (value) => {
  if (!types.isUint8Array(value)) return false
  let proto = getPrototypeOf(value)
  while (proto !== null) {
    if (proto === BufferPrototype) return true
    if (types.isProxy(proto)) return false
    proto = getPrototypeOf(proto)
  }
  return false
}

/**
 * Copies a genuine `Buffer` into a fresh, unpooled `Buffer` backed by its own exact-sized
 * `ArrayBuffer`, reading only the intrinsic `TypedArray` internal slots.
 * @param {Buffer} value
 * @returns {Buffer}
 */
const copyGenuineBuffer = (value) => {
  const sourceBuffer = getArrayBuffer.call(value)
  const sourceOffset = getByteOffset.call(value)
  const byteLength = getByteLength.call(value)
  const backing = new ArrayBuffer(byteLength)
  if (byteLength > 0) {
    typedArraySet.call(
      new Uint8Array(backing),
      new Uint8Array(sourceBuffer, sourceOffset, byteLength)
    )
  }
  return Buffer.from(backing)
}

/**
 * Encodes a primitive string as UTF-8 into a fresh, unpooled `Buffer` backed by its own
 * exact-sized `ArrayBuffer`.
 * @param {string} text
 * @returns {Buffer}
 */
const copyString = (text) => {
  const byteLength = Buffer.byteLength(text, 'utf8')
  const backing = new ArrayBuffer(byteLength)
  const copy = Buffer.from(backing)
  if (byteLength > 0) {
    copy.write(text, 0, byteLength, 'utf8')
  }
  return copy
}

/**
 * Strict byte-copy for the outgoing plan boundary: admits only `null`/`undefined`, primitive
 * strings, and genuine `Buffer`s (genuine `Uint8Array` brand with `Buffer.prototype` in its
 * prototype chain and no `Proxy` links before it), copying bytes into a fresh unpooled
 * exact-sized `ArrayBuffer` without invoking any `Buffer` method, proxy trap, or `String`
 * conversion hook.
 *
 * `null` and `undefined` normalize to a fresh zero-length `Buffer` (`Buffer.alloc(0)`-equivalent)
 * representing no assignment in Kafka's non-nullable SyncGroup `BYTES`/`COMPACT_BYTES` schema.
 *
 * @param {Buffer|string|null|undefined} value
 * @returns {Buffer} a private unpooled `Buffer` (zero-length for `null` or `undefined`)
 * @throws {TypeError} when `value` is not a genuine `Buffer`, a primitive string, or nullish
 */
const strictPrivateBytes = (value) => {
  if (value == null) {
    return Buffer.from(new ArrayBuffer(0))
  }
  if (typeof value === 'string') {
    return copyString(value)
  }
  if (isGenuineBuffer(value)) {
    return copyGenuineBuffer(value)
  }
  throw new TypeError('Each assignment row must have a Buffer, string, or nullish memberAssignment')
}

/**
 * Compatibility byte-copy for protocol-offer metadata: copies a genuine `Buffer` into a fresh,
 * unpooled `Buffer` backed by its own exact-sized `ArrayBuffer`, without calling any method or
 * getter on a `Buffer` input.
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
 * @throws {TypeError} when a forged `Buffer` (such as a `Proxy` or non-byte TypedArray with
 *   `Buffer.prototype`) lacks genuine `Uint8Array` slots
 */
const privateBytes = (value) => {
  if (value == null) {
    return null
  }
  if (typeof value === 'string') {
    return copyString(value)
  }
  if (isGenuineBuffer(value)) {
    return copyGenuineBuffer(value)
  }
  if (Buffer.isBuffer(value)) {
    throw new TypeError('Expected a genuine Buffer')
  }
  return copyString(String(value))
}

privateBytes.strict = strictPrivateBytes

module.exports = privateBytes
