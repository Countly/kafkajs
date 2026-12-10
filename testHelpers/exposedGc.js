const v8 = require('node:v8')
const vm = require('node:vm')

/**
 * The engine's full-collection function, for a spec that runs without `node --expose-gc`. The
 * flag is set only while one throwaway context is made, then restored: every context made while
 * it is set gets a `gc` global it cannot delete, so leaving it set would hand one to each later
 * test file of the same worker, and a spec that checks a missing collector could not remove it. A
 * process that already had the flag, however it was given, is left as it was.
 * @returns {() => void} a full collection
 */
const exposedGc = () => {
  const startedExposed = vm.runInNewContext('typeof gc') === 'function'
  v8.setFlagsFromString('--expose-gc')
  try {
    return vm.runInNewContext('gc')
  } finally {
    if (!startedExposed) v8.setFlagsFromString('--no-expose-gc')
  }
}

module.exports = { exposedGc }
