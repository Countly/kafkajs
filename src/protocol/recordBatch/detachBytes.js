/** A backing buffer below this size, or below four of Node's pool slabs, is never copied out of. */
const MIN_PINNED_BACKING_BYTES = 256 * 1024

/** A value is copied out only when its backing buffer is at least this many times its length. */
const MIN_PIN_RATIO = 16

/**
 * A decoded key, value or header value that does not keep a much larger buffer alive. A slice of a
 * Fetch response, or of a decompressed batch, shares that buffer's memory, so one small value the
 * application keeps would hold the whole multi-megabyte answer. Only a small value is copied: at
 * most half a pool slab (`Buffer.poolSize`), so the copy is a cheap pooled allocation, out of a
 * backing buffer of at least 256 KiB and four pool slabs that is at least 16 times its length. A
 * large value is never duplicated, and a small answer or a pooled buffer is never copied out of.
 * @param {Buffer|null} bytes the decoded bytes, or null for a null field
 * @returns {Buffer|null} the same bytes, in a buffer of their own when they were copied; null for
 *   null
 */
const detachBytes = (bytes) => {
  if (bytes === null) return null
  const { length } = bytes
  if (length > Buffer.poolSize >>> 1) return bytes
  const backing = bytes.buffer.byteLength
  if (
    backing < MIN_PINNED_BACKING_BYTES ||
    backing < 4 * Buffer.poolSize ||
    backing < length * MIN_PIN_RATIO
  ) {
    return bytes
  }
  return Buffer.from(bytes)
}

module.exports = detachBytes
