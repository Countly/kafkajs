const { isNativeError } = require('util').types
const { KafkaJSNonRetriableError } = require('../errors')

/**
 * Normalizes a value thrown by a pre-write or authority guard so native Error instances propagate
 * unchanged and non-Error values (`null`, `undefined`, primitives, plain objects) are wrapped in
 * a `KafkaJSNonRetriableError` with `cause`.
 *
 * @param {unknown} error
 * @returns {Error}
 */
const normalizeGuardThrown = (error) =>
  isNativeError(error)
    ? error
    : new KafkaJSNonRetriableError('The pre-write guard threw a value that is not an error', {
        cause: error,
      })

/**
 * Evaluates an optional pre-write or authority guard, normalizing any thrown value with
 * `normalizeGuardThrown`.
 *
 * @param {((frameLength?: number) => Error|null)|null|undefined} guard
 * @param {number} [frameLength]
 * @returns {Error|null}
 */
const evaluateGuard = (guard, frameLength) => {
  if (!guard) {
    return null
  }
  try {
    return guard(frameLength) || null
  } catch (error) {
    return normalizeGuardThrown(error)
  }
}

/**
 * Evaluates an optional guard and throws its refusal (or normalized thrown value).
 *
 * @param {((frameLength?: number) => Error|null)|null|undefined} guard
 * @param {number} [frameLength]
 * @returns {void}
 */
const throwIfRefused = (guard, frameLength) => {
  const refusal = evaluateGuard(guard, frameLength)
  if (refusal) {
    throw refusal
  }
}

module.exports = {
  evaluateGuard,
  normalizeGuardThrown,
  throwIfRefused,
}
