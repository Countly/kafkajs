/**
 * Library-owned classification recorded when a KafkaJS error is constructed, so local failure
 * boundaries can inspect it without reading caller-controlled properties on the error object.
 * @type {WeakMap<Error, { category: string, retriesExceeded?: boolean, categoryClass?: boolean }>}
 */
const constructedClassification = new WeakMap()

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
  const existing = constructedClassification.get(error)
  const next = existing ? { ...existing, category } : { category }
  if (flags) Object.assign(next, flags)
  constructedClassification.set(error, next)
}

/**
 * Reads the library-owned classification recorded when `error` was constructed by this package,
 * without touching any property on `error`.
 * @param {*} error
 * @returns {{ category: string, retriesExceeded?: boolean, categoryClass?: boolean }|undefined}
 */
const constructedClassificationOf = (error) =>
  error != null && typeof error === 'object' ? constructedClassification.get(error) : undefined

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
