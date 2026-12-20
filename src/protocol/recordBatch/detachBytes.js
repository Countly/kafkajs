/**
 * A decoded key, value or header value that does not keep a much larger buffer alive. A slice of a
 * Fetch response, or of a decompressed batch, shares that buffer's memory, so one small value the
 * application keeps would hold the whole multi-megabyte answer. The bytes are copied when the
 * memory behind them is more than twice their length and more than two of Node's pool slabs
 * (`Buffer.poolSize`): a small copy lands in such a slab itself, so copying out of a small answer
 * or a pooled buffer would cost decode time and free nothing. Other values are returned unchanged.
 * @param {Buffer|null} bytes the decoded bytes, or null for a null field
 * @returns {Buffer|null} the same bytes, in a buffer of their own when they were copied; null for
 *   null
 */
const detachBytes = (bytes) => {
  if (bytes === null) return null
  const backing = bytes.buffer.byteLength
  if (backing <= 2 * Buffer.poolSize || backing <= bytes.length * 2) return bytes
  return Buffer.from(bytes)
}

module.exports = detachBytes
