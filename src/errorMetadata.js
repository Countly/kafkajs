/** Returns the error itself so the derived class places its private field on that error. */
class ErrorTarget {
  constructor(error) {
    return error
  }
}

/** Private fields preserve the trust boundary even for proxies and copied error properties. */
class Classification extends ErrorTarget {
  #value

  static get(error) {
    return #value in error ? error.#value : undefined
  }

  static set(error, value) {
    const target = #value in error ? error : new Classification(error)
    target.#value = value
  }
}

/**
 * Sets an error's public `category` and records its library-owned classification at construction,
 * preserving existing ancestry flags (such as `retriesExceeded`) across subclass restamping.
 * @param {Error} error
 * @param {string} category
 * @param {{ retriesExceeded?: boolean, categoryClass?: boolean }} [flags]
 * @returns {void}
 */
const setConstructedCategory = (error, category, flags) => {
  error.category = category
  const existing = Classification.get(error)
  const next = existing ? { ...existing, category } : { category }
  if (flags) Object.assign(next, flags)
  Classification.set(error, next)
}

/**
 * Reads the library-owned classification recorded when `error` was constructed by this package,
 * without touching any property on `error`.
 * @param {*} error
 * @returns {{ category: string, retriesExceeded?: boolean, categoryClass?: boolean }|undefined}
 */
const constructedClassificationOf = (error) =>
  error != null && typeof error === 'object' ? Classification.get(error) : undefined

/**
 * Trusted diagnostic metadata carried on internal failures so shutdown logging can read a code
 * without inspecting an untrusted `cause`.
 * @type {WeakMap<Error, { code: number|string|undefined }>}
 */
const diagnosticMetadata = new WeakMap()

/**
 * Records trusted diagnostic metadata for an internal failure.
 * @param {Error} error
 * @param {{ code?: number|string|undefined }} metadata
 * @returns {Error}
 */
const setDiagnosticMetadata = (error, metadata) => {
  diagnosticMetadata.set(error, { code: metadata.code })
  return error
}

/**
 * Reads the trusted diagnostic metadata recorded for `error`, if any.
 * @param {*} error
 * @returns {{ code: number|string|undefined }|undefined}
 */
const diagnosticMetadataOf = (error) =>
  error != null && typeof error === 'object' ? diagnosticMetadata.get(error) : undefined

module.exports = {
  setConstructedCategory,
  constructedClassificationOf,
  setDiagnosticMetadata,
  diagnosticMetadataOf,
}
