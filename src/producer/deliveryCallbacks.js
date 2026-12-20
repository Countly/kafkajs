const { AsyncLocalStorage } = require('node:async_hooks')
const { types } = require('node:util')
const { KafkaJSInvalidConfigurationError, KafkaJSNonRetriableError } = require('../errors')
const { routingBuffer } = require('./state/recordSize')

/** Preserves native Error throws without reflective checks and normalizes non-Error throws. */
const codecError = (error) =>
  types.isNativeError(error)
    ? error
    : new Error('A custom codec threw a non-Error value', { cause: error })

/** Copies the Buffer view while keeping its shared bytes. */
const routingValue = (value) => (Buffer.isBuffer(value) ? routingBuffer(value) : value)

/**
 * Isolates a custom partitioner's record, including repeated header values.
 * @param {object} message
 * @returns {object} a frozen copy
 * @throws {KafkaJSInvalidConfigurationError} when one of its Buffers is detached or out of bounds
 */
const routingRecord = (message) => {
  const { headers } = message
  const copy = { ...message }
  if (Buffer.isBuffer(copy.key)) copy.key = routingBuffer(copy.key)
  if (Buffer.isBuffer(copy.value)) copy.value = routingBuffer(copy.value)
  if (headers != null) {
    const headerCopy = { ...headers }
    for (const name of Object.keys(headerCopy)) {
      const header = headerCopy[name]
      if (Array.isArray(header)) {
        const parts = new Array(header.length)
        for (let i = 0; i < header.length; i++) {
          if (Object.hasOwn(header, i)) parts[i] = routingValue(header[i])
        }
        headerCopy[name] = Object.freeze(parts)
      } else {
        headerCopy[name] = routingValue(header)
      }
    }
    copy.headers = Object.freeze(headerCopy)
  }
  return Object.freeze(copy)
}

/**
 * The innermost codec context of each producer in the current async context, as an immutable map.
 * One instance per process, because on Node 22 each AsyncLocalStorage that has run stays in a
 * process-wide list.
 * @type {AsyncLocalStorage<ReadonlyMap<DeliveryCallbacks, { active: boolean }>>}
 */
const codecFrames = new AsyncLocalStorage()

/**
 * The refusals of a record whose Buffer became unreadable after its send's call. A `WeakSet`
 * keeps the mark off the error the caller receives.
 * @type {WeakSet<Error>}
 */
const unreadable = new WeakSet()

/** Tracks custom delivery code for one producer, including its transactions. */
class DeliveryCallbacks {
  #partitionerDepth = 0

  /**
   * Whether `error` is the refusal `partitioner` raises for a record whose Buffer became
   * unreadable after its send's call, as opposed to a failure of the partitioner itself.
   * @param {unknown} error
   * @returns {boolean}
   */
  static unreadable(error) {
    return unreadable.has(error)
  }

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
    return codecFrames.getStore()?.get(this)?.active === true
  }

  /**
   * Runs `fn` with `context` as this producer's codec context, keeping other producers' contexts.
   * @param {{ active: boolean }} context
   * @param {Function} fn
   * @returns {*} what `fn` returns
   */
  #runCodec(context, fn) {
    return codecFrames.run(new Map(codecFrames.getStore()).set(this, context), fn)
  }

  /**
   * Gives the partitioner private routing inputs and refuses reentry while it runs. A record with
   * a Buffer that can no longer be read is refused before the partitioner runs, as a partitioner
   * failure of that send; `DeliveryCallbacks.unreadable` tells that refusal from the partitioner's
   * own failures.
   * @param {Function} partitioner
   * @returns {Function} which throws `KafkaJSInvalidConfigurationError` for such a record
   */
  partitioner(partitioner) {
    return (routing) => {
      try {
        routing.message = routingRecord(routing.message)
      } catch (error) {
        if (error instanceof KafkaJSInvalidConfigurationError) unreadable.add(error)
        throw error
      }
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
