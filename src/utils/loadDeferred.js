const { KafkaJSNonRetriableError } = require('../errors')

/**
 * Runs a deferred import. A module missing from the install fails the same way every time, so its
 * error must not be retried. Any other failure is rethrown unchanged; the next call loads again.
 * @template T
 * @param {() => T} load calls `require` with a literal path
 * @returns {T} the loaded module
 * @throws {KafkaJSNonRetriableError} when the module, or one it imports, is missing
 */
module.exports = (load) => {
  try {
    return load()
  } catch (error) {
    if (error?.code !== 'MODULE_NOT_FOUND') throw error
    throw new KafkaJSNonRetriableError(error, { cause: error })
  }
}
