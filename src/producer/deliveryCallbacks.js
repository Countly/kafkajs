const { AsyncLocalStorage } = require('node:async_hooks')
const { types } = require('node:util')
const { KafkaJSNonRetriableError } = require('../errors')
const { routingBuffer } = require('./state/recordSize')

/** Preserves native Error throws without reflective checks and normalizes non-Error throws. */
const codecError = (error) =>
  types.isNativeError(error)
    ? error
    : new Error('A custom codec threw a non-Error value', { cause: error })

/** Copies the Buffer view while keeping its shared bytes. */
const routingValue = (value) => (Buffer.isBuffer(value) ? routingBuffer(value) : value)

/** Isolates a custom partitioner's record, including repeated header values. */
const routingRecord = (message) => {
  const { headers } = message
  const copy = { ...message }
  if (Buffer.isBuffer(copy.key)) copy.key = routingBuffer(copy.key)
  if (Buffer.isBuffer(copy.value)) copy.value = routingBuffer(copy.value)
  if (headers != null) {
    const headerCopy = { ...headers }
    for (const name of Object.keys(headerCopy)) {
      const header = headerCopy[name]
      headerCopy[name] = Array.isArray(header)
        ? Object.freeze(header.map(routingValue))
        : routingValue(header)
    }
    copy.headers = Object.freeze(headerCopy)
  }
  return Object.freeze(copy)
}

/**
 * The codec frames of every producer in the current async context. One instance per process,
 * because on Node 22 each AsyncLocalStorage that has run stays in a process-wide list.
 * @type {AsyncLocalStorage<{ owner: DeliveryCallbacks, context: { active: boolean }, parent?: object }>}
 */
const codecFrames = new AsyncLocalStorage()

/** Tracks custom delivery code for one producer, including its transactions. */
class DeliveryCallbacks {
  #partitionerDepth = 0

  /** Throws before a public producer or transaction operation can do work. */
  check = () => {
    if (this.#partitionerDepth !== 0 || this.#codecActive()) {
      throw new KafkaJSNonRetriableError(
        'A custom partitioner or compression codec cannot call its own producer or transaction'
      )
    }
  }

  /**
   * Whether one of this producer's codecs is running in the current async context,
   * including below another producer's codec.
   * @returns {boolean}
   */
  #codecActive() {
    for (let frame = codecFrames.getStore(); frame; frame = frame.parent) {
      if (frame.owner === this && frame.context.active) return true
    }
    return false
  }

  /**
   * Runs `fn` inside a codec frame of this producer.
   * @param {{ active: boolean }} context
   * @param {Function} fn
   * @returns {*} what `fn` returns
   */
  #runCodec(context, fn) {
    return codecFrames.run({ owner: this, context, parent: codecFrames.getStore() }, fn)
  }

  /**
   * Gives the partitioner private routing inputs and refuses reentry while it runs.
   * @param {Function} partitioner
   * @returns {Function}
   */
  partitioner(partitioner) {
    return (routing) => {
      routing.message = routingRecord(routing.message)
      this.#partitionerDepth += 1
      try {
        const partition = partitioner(routing)
        if (types.isPromise(partition)) partition.catch(() => {})
        return partition
      } finally {
        this.#partitionerDepth -= 1
      }
    }
  }

  /**
   * Runs a custom codec factory and compressor with the same per-batch context.
   * @param {Function} factory
   * @param {object} receiver
   * @returns {{ compress: Function }}
   */
  codec(factory, receiver) {
    const context = { active: true }
    let implementation
    try {
      implementation = this.#runCodec(context, () => Reflect.apply(factory, receiver, []))
    } catch (error) {
      throw codecError(error)
    } finally {
      context.active = false
    }
    return {
      compress: async (...args) => {
        context.active = true
        try {
          return await this.#runCodec(context, async () => implementation.compress(...args))
        } catch (error) {
          throw codecError(error)
        } finally {
          context.active = false
        }
      },
    }
  }
}

module.exports = DeliveryCallbacks
