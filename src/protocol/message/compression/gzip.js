const { promisify } = require('util')
const zlib = require('zlib')

const gzip = promisify(zlib.gzip)
const unzip = promisify(zlib.unzip)

/**
 * Below these sizes a threadpool round trip costs several times the work itself, so the work runs
 * on the calling thread. The output cap bounds that work for a small stream that expands a lot: a
 * stream whose trailer declares more is sent off the thread at once, and one that lies about it is
 * decompressed again off the thread under the caller's own bound.
 */
const SYNC_INPUT_BYTES = 4096
const SYNC_OUTPUT_BYTES = 262144

/**
 * @param {Buffer} buffer
 * @returns {number} ISIZE, the uncompressed length the gzip trailer declares (RFC 1952); 0 for a
 *   stream too short to have one, which zlib then rejects
 */
const declaredSize = (buffer) => (buffer.length >= 4 ? buffer.readUInt32LE(buffer.length - 4) : 0)

module.exports = {
  /**
   * @param {Encoder} encoder
   * @param {{ level?: number }} [options] gzip level; omitted keeps the zlib default
   * @returns {Promise<Buffer>} compressed bytes
   * @throws {Error} for an invalid zlib option or compression failure
   */
  async compress(encoder, { level } = {}) {
    const buffer = encoder.buffer
    if (buffer.length <= SYNC_INPUT_BYTES) return zlib.gzipSync(buffer, { level })
    return await gzip(buffer, { level })
  },

  /**
   * @param {Buffer} buffer
   * @param {{ maxOutputLength?: number }} [options] the most bytes to produce; Node refuses the
   *   output with `ERR_BUFFER_TOO_LARGE` while it is made, not after
   * @returns {Promise<Buffer>}
   * @throws {RangeError} `ERR_BUFFER_TOO_LARGE` past `maxOutputLength`
   * @throws {Error} for a corrupt or truncated stream (a zlib error with a `Z_` code)
   */
  async decompress(buffer, { maxOutputLength } = {}) {
    if (buffer.length <= SYNC_INPUT_BYTES && declaredSize(buffer) <= SYNC_OUTPUT_BYTES) {
      const bounded = maxOutputLength === undefined || maxOutputLength > SYNC_OUTPUT_BYTES
      try {
        return zlib.unzipSync(buffer, {
          maxOutputLength: bounded ? SYNC_OUTPUT_BYTES : maxOutputLength,
        })
      } catch (error) {
        if (!bounded || error.code !== 'ERR_BUFFER_TOO_LARGE') throw error
      }
    }
    return await unzip(buffer, { maxOutputLength })
  },
}
