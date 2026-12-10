const { KafkaJSInvalidFrameError } = require('../errors')

/** A frame of at most this many bytes that spans chunks is assembled in one buffer of its size. */
const SMALL_FRAME = 64 * 1024

/** The size of the staging blocks small pieces of a larger frame are copied into. */
const STAGING_SIZE = 16 * 1024

/** The smallest piece of a chunk kept by reference instead of copied. */
const KEEP_MIN = 4 * 1024

/** The stores kept pieces may keep alive beyond twice their bytes: one socket read slab. */
const PIN_ALLOWANCE = 64 * 1024

const LENGTH_PREFIX_SIZE = 4

/** Node's own copy, called on chunks so a chunk's own `copy` is never used. */
const { copy } = Buffer.prototype

/** The four size bytes of an HTTP response (`HTTP`) read as a signed int32. */
const HTTP_AS_SIZE = 0x48545450

/**
 * @param {Buffer} prefix the four size bytes of a frame
 * @returns {string} what the bytes look like when they are not a size, or an empty string
 */
const looksLike = (prefix) => {
  if (prefix.readInt32BE(0) === HTTP_AS_SIZE) {
    return ' The four size bytes read "HTTP": is the broker port correct?'
  }

  if (prefix[0] === 21 && prefix[1] === 3) {
    return ' The four size bytes look like a TLS alert: is this a plaintext connection to a TLS endpoint?'
  }

  return ''
}

/**
 * Holds the bytes received of a large frame before its body is allocated, in order, without a
 * buffer of the frame's size. A piece of at least 4 KiB is kept by reference while the stores the
 * kept pieces keep alive stay within 64 KiB plus twice their bytes; any other piece is copied into
 * 16 KiB staging blocks. So it holds at most 80 KiB plus twice its bytes, and at most two objects
 * per kept piece plus one per staging block, however small the pieces.
 */
class Gathering {
  constructor() {
    /** @type {Buffer[]} the pieces and staged runs, in order */
    this.parts = []
    this.clear()
  }

  /**
   * Drops every piece and staging block.
   * @returns {void}
   */
  clear() {
    this.parts.length = 0
    this.kept = 0
    this.pinned = 0
    this.lastStore = null
    this.staging = null
    this.stagedFrom = 0
    this.stagedTo = 0
    this.stagingBytes = 0
  }

  /** @returns {number} the bytes of the stores kept alive and the staging blocks allocated */
  get held() {
    return this.pinned + this.stagingBytes
  }

  /**
   * Adds the bytes of `chunk` from `start` to `end`.
   * @param {Buffer} chunk
   * @param {number} start
   * @param {number} end
   * @returns {number} the bytes copied: none for a piece kept by reference
   */
  add(chunk, start, end) {
    const taken = end - start
    if (taken >= KEEP_MIN && this.canKeep(chunk.buffer, taken)) {
      this.closeRun()
      if (chunk.buffer !== this.lastStore) {
        this.pinned += chunk.buffer.byteLength
        this.lastStore = chunk.buffer
      }
      this.kept += taken
      this.parts.push(chunk.subarray(start, end))
      return 0
    }

    this.stage(chunk, start, end)
    return taken
  }

  /**
   * @private
   * @param {ArrayBuffer} store
   * @param {number} taken
   * @returns {boolean} whether keeping `taken` bytes of `store` stays within the bound
   */
  canKeep(store, taken) {
    return (
      store === this.lastStore ||
      this.pinned + store.byteLength <= PIN_ALLOWANCE + 2 * (this.kept + taken)
    )
  }

  /**
   * Copies the bytes into the staging block, starting a new one when it is full.
   * @private
   * @param {Buffer} chunk
   * @param {number} start
   * @param {number} end
   * @returns {void}
   */
  stage(chunk, start, end) {
    while (start < end) {
      if (this.staging === null || this.stagedTo === STAGING_SIZE) {
        this.closeRun()
        this.staging = Buffer.allocUnsafeSlow(STAGING_SIZE)
        this.stagingBytes += STAGING_SIZE
        this.stagedFrom = this.stagedTo = 0
      }
      const count = Math.min(end - start, STAGING_SIZE - this.stagedTo)
      copy.call(chunk, this.staging, this.stagedTo, start, start + count)
      this.stagedTo += count
      start += count
    }
  }

  /**
   * Lists the bytes staged since the last listed run, so a kept piece after them stays in order.
   * @private
   * @returns {void}
   */
  closeRun() {
    if (this.stagedTo > this.stagedFrom) {
      this.parts.push(this.staging.subarray(this.stagedFrom, this.stagedTo))
      this.stagedFrom = this.stagedTo
    }
  }

  /**
   * Copies every byte held, in order, to the start of `target`, then drops them.
   * @param {Buffer} target large enough for every byte held
   * @returns {number} the bytes copied
   */
  moveTo(target) {
    this.closeRun()
    let at = 0
    for (const part of this.parts) {
      at += copy.call(part, target, at)
    }
    this.clear()
    return at
  }
}

/**
 * Splits a byte stream into Kafka response frames and validates each one before it waits for or
 * allocates its body. One per connection; `reset()` on every connect and every close.
 *
 * A frame is a 4-byte signed length, then that many bytes whose first four are the correlation id
 * of the request it answers. A frame that arrives whole inside one chunk is delivered as a
 * `subarray` of it, with no copy. A frame of at most 64 KiB that spans chunks is assembled in one
 * buffer of its size. A larger one is held in a `Gathering` until half of it has arrived; then its
 * body is allocated once, at its size, the bytes held are copied in, and the rest is copied in as
 * it arrives. So a frame in progress holds at most 80 KiB plus twice the bytes received, and a
 * peer that announces 100 MiB and sends one byte holds one 16 KiB staging block. The one
 * exception is the moment the body is allocated: the pieces and the new body then exist together,
 * up to about twice the frame's size, until the copy ends and the pieces are dropped. A byte staged
 * before the body exists is copied twice, every other byte once, so at most 1.5 times the frame.
 * No store is ever detached: on Node 26 detaching any `ArrayBuffer` invalidates V8's
 * `ArrayBufferDetaching` protector and slows typed-array code in the whole process.
 */
class FrameBuffer {
  /**
   * @param {object} options
   * @param {number} options.maxBodySize the largest body accepted, the 4-byte length prefix
   *   excluded; at least 4
   * @param {(body: Buffer) => void} options.onFrame called once per complete frame, in order, with
   *   the body, whose first four bytes are the correlation id. The body belongs to the callee.
   * @param {(correlationId: number) => number} [options.minBodyOf] the smallest body the request
   *   the correlation id names can have: 4, or 5 when its response header is flexible. Answers 4
   *   for an unknown id, whose frame is delivered all the same.
   * @param {string} [options.broker] `host:port`, named in the errors
   */
  constructor({ maxBodySize, onFrame, minBodyOf = () => 4, broker }) {
    this.maxBodySize = maxBodySize
    this.onFrame = onFrame
    this.minBodyOf = minBodyOf
    this.broker = broker
    /** The four bytes being read across chunks: a frame's size, then its correlation id. */
    this.prefix = Buffer.alloc(LENGTH_PREFIX_SIZE)
    this.gathering = new Gathering()
    this.copied = 0
    this.reset()
  }

  /**
   * Drops every buffered byte and the count of bytes copied.
   * @returns {void}
   */
  reset() {
    this.prefixLength = 0
    this.size = -1
    this.body = null
    this.gathering.clear()
    this.received = 0
    this.headerChecked = false
    this.copied = 0
  }

  /**
   * What the buffer holds and has moved, for diagnostics: the bytes of the frame in progress, the
   * bytes of storage it holds (its body, or the stores and staging blocks of its `Gathering`), and
   * the bytes copied since the last reset.
   * @returns {{ received: number, capacity: number, copied: number }}
   */
  get usage() {
    return {
      received: this.received,
      capacity: this.body === null ? this.gathering.held : this.body.length,
      copied: this.copied,
    }
  }

  /**
   * Delivers through `onFrame`, in order, every complete valid frame this chunk finishes, and
   * stops at the first invalid one.
   * @param {Buffer} chunk
   * @returns {void}
   * @throws {KafkaJSInvalidFrameError} at the first invalid frame, after the valid frames before it
   *   in the chunk were delivered; the buffer is cleared first, and nothing after the bad frame is
   *   delivered
   * @throws {Error} whatever `onFrame` throws, after the buffer is cleared
   */
  push(chunk) {
    let offset = 0
    while (offset < chunk.length) {
      if (this.size === -1) {
        offset = this.takePrefix(chunk, offset)
      } else if (this.received === 0 && chunk.length - offset >= this.size) {
        offset = this.deliverWhole(chunk, offset)
      } else {
        offset = this.accumulate(chunk, offset)
      }
    }
  }

  /**
   * @private
   * @param {Buffer} chunk
   * @param {number} offset
   * @returns {number} the offset after the prefix bytes taken
   * @throws {KafkaJSInvalidFrameError} when the size is negative, below a correlation id or above
   *   the limit
   */
  takePrefix(chunk, offset) {
    const taken = Math.min(LENGTH_PREFIX_SIZE - this.prefixLength, chunk.length - offset)
    copy.call(chunk, this.prefix, this.prefixLength, offset, offset + taken)
    this.prefixLength += taken

    if (this.prefixLength === LENGTH_PREFIX_SIZE) {
      this.beginFrame(this.prefix.readInt32BE(0))
    }

    return offset + taken
  }

  /**
   * @private
   * @param {number} size the size the prefix declared
   * @throws {KafkaJSInvalidFrameError}
   */
  beginFrame(size) {
    if (size < 0) {
      this.refuse(`A response frame declared a negative size (${size}).`, size, 'negative')
    }

    if (size < 4) {
      this.refuse(
        `A response frame declared ${size} bytes, too few for a correlation id.`,
        size,
        'too-short'
      )
    }

    if (size > this.maxBodySize) {
      this.refuse(
        `A response frame declared ${size} bytes, above maxResponseSize (${this.maxBodySize}).${looksLike(this.prefix)}`,
        size,
        'too-large'
      )
    }

    this.size = size
    this.received = 0
    this.prefixLength = 0
    this.headerChecked = false
  }

  /**
   * Delivers a frame that sits whole in the chunk, as a view of it.
   * @private
   * @param {Buffer} chunk
   * @param {number} offset where the body starts
   * @returns {number} the offset after the frame
   */
  deliverWhole(chunk, offset) {
    const body = chunk.subarray(offset, offset + this.size)
    this.checkHeader(body.readInt32BE(0))
    this.endFrame()
    this.deliver(body)

    return offset + body.length
  }

  /**
   * Takes what the chunk holds of the frame in progress: into its body once that is allocated,
   * else into the `Gathering`. Allocates the body, at the frame's size, when the frame is small or
   * half of it has arrived, and delivers the frame when this completes it.
   * @private
   * @param {Buffer} chunk
   * @param {number} offset
   * @returns {number} the offset after the bytes taken
   */
  accumulate(chunk, offset) {
    const taken = Math.min(this.size - this.received, chunk.length - offset)
    const end = offset + taken
    if (!this.headerChecked) {
      this.takeCorrelationId(chunk, offset, end)
    }

    if (
      this.body === null &&
      (this.size <= SMALL_FRAME || 2 * (this.received + taken) >= this.size)
    ) {
      this.body = Buffer.allocUnsafe(this.size)
      if (this.received > 0) {
        this.copied += this.gathering.moveTo(this.body)
      }
    }

    if (this.body === null) {
      this.copied += this.gathering.add(chunk, offset, end)
    } else {
      copy.call(chunk, this.body, this.received, offset, end)
      this.copied += taken
    }
    this.received += taken

    if (this.received === this.size) {
      const body = this.body
      this.endFrame()
      this.deliver(body)
    }

    return end
  }

  /**
   * Collects the correlation id's bytes in `prefix`, and checks the header once all four are in.
   * @private
   * @param {Buffer} chunk
   * @param {number} offset
   * @param {number} end
   * @throws {KafkaJSInvalidFrameError} from `checkHeader`
   */
  takeCorrelationId(chunk, offset, end) {
    const count = Math.min(LENGTH_PREFIX_SIZE - this.prefixLength, end - offset)
    copy.call(chunk, this.prefix, this.prefixLength, offset, offset + count)
    this.prefixLength += count
    if (this.prefixLength === LENGTH_PREFIX_SIZE) {
      this.checkHeader(this.prefix.readInt32BE(0))
    }
  }

  /**
   * @private
   * @param {number} correlationId read from the body
   * @throws {KafkaJSInvalidFrameError} when the body is smaller than its request's header needs
   */
  checkHeader(correlationId) {
    this.headerChecked = true
    // Called without a receiver, so the callback never holds the framer or its store.
    const { minBodyOf } = this
    const minimum = minBodyOf(correlationId)
    if (this.size < minimum) {
      this.refuse(
        `A response frame declared ${this.size} bytes, too few for the response header of correlation id ${correlationId} (${minimum}).`,
        this.size,
        'too-short'
      )
    }
  }

  /**
   * Ends the frame in progress: forgets its size, body and prefix bytes, and keeps the cumulative
   * copy counter, which only `reset()` clears. The `Gathering` is already empty: the body is
   * allocated before the last byte arrives.
   * @private
   * @returns {void}
   */
  endFrame() {
    this.size = -1
    this.body = null
    this.received = 0
    this.prefixLength = 0
    this.headerChecked = false
  }

  /**
   * @private
   * @param {Buffer} body
   * @throws whatever `onFrame` throws, after the buffer is cleared
   */
  deliver(body) {
    try {
      this.onFrame(body)
    } catch (error) {
      this.reset()
      throw error
    }
  }

  /**
   * @private
   * @param {string} message
   * @param {number} size
   * @param {'negative'|'too-short'|'too-large'} reason
   * @throws {KafkaJSInvalidFrameError} always, after the buffer is cleared
   */
  refuse(message, size, reason) {
    this.reset()
    throw new KafkaJSInvalidFrameError(message, { broker: this.broker, size, reason })
  }
}

module.exports = FrameBuffer
