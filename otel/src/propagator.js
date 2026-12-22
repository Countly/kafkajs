/*
 * Copyright The OpenTelemetry Authors, Aspecto
 * SPDX-License-Identifier: Apache-2.0
 *
 * Modified by Countly from @opentelemetry/instrumentation-kafkajs 0.32.0; see README.md.
 */

/**
 * The longest propagation header value read, in UTF-8 bytes of the string it converts to. W3C
 * `baggage` is at most 8192 bytes and `tracestate` 512; a longer value is not converted or handed
 * to a propagator, so a producer cannot make each consumed message parse an arbitrarily large
 * header.
 */
const MAX_HEADER_BYTES = 16384

/**
 * @param {unknown} item a header value, or one element of a repeated key's array
 * @returns {number} the UTF-8 bytes of its `toString()`
 */
const byteLength = (item) => {
  if (item == null) return 0
  return Buffer.isBuffer(item) ? item.length : Buffer.byteLength(String(item), 'utf8')
}

/**
 * Measures a value as it converts to a string, a repeated key's elements joined by commas,
 * without converting it, and stops at the first element past the limit.
 * @param {unknown} value a header value; a key sent more than once is consumed as an array
 * @returns {boolean} whether its string would be longer than `MAX_HEADER_BYTES`
 */
const exceedsLimit = (value) => {
  if (!Array.isArray(value)) return byteLength(value) > MAX_HEADER_BYTES
  let total = -1
  for (const item of value) {
    total += 1 + byteLength(item)
    if (total > MAX_HEADER_BYTES) return true
  }
  return false
}

/**
 * The same as OpenTelemetry's `defaultTextMapGetter`, but it also reads a header whose value is a
 * Buffer, adding `toString()` so a string is always returned, and matches a key that differs only
 * in case. A value longer than `MAX_HEADER_BYTES` reads as absent.
 *
 * @type {import('@opentelemetry/api').TextMapGetter}
 */
const bufferTextMapGetter = {
  /**
   * @param {Record<string, unknown> | undefined} carrier the message headers
   * @param {string} key
   * @returns {string | undefined}
   */
  get(carrier, key) {
    if (!carrier) {
      return undefined
    }

    const keys = Object.keys(carrier)

    for (const carrierKey of keys) {
      if (carrierKey === key || carrierKey.toLowerCase() === key) {
        const value = carrier[carrierKey]
        return exceedsLimit(value) ? undefined : value?.toString()
      }
    }

    return undefined
  },

  /**
   * @param {Record<string, unknown> | undefined} carrier
   * @returns {string[]}
   */
  keys(carrier) {
    return carrier ? Object.keys(carrier) : []
  },
}

module.exports = { bufferTextMapGetter, MAX_HEADER_BYTES }
