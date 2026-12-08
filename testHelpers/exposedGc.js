const v8 = require('node:v8')
const vm = require('node:vm')

/** Whether this process started with the flag, as some lanes start jest. */
const STARTED_EXPOSED = [
  ...process.execArgv,
  ...(process.env.NODE_OPTIONS ?? '').split(/\s+/),
].some((flag) => flag === '--expose-gc' || flag === '--expose_gc')

/**
 * The engine's full-collection function, for a spec that runs without `node --expose-gc`. The
 * flag is set only while one throwaway context is made, then restored: every context made while
 * it is set gets a `gc` global it cannot delete, so leaving it set would hand one to each later
 * test file of the same worker, and a spec that checks a missing collector could not remove it.
 * @returns {() => void} a full collection
 */
const exposedGc = () => {
  v8.setFlagsFromString('--expose-gc')
  try {
    return vm.runInNewContext('gc')
  } finally {
    if (!STARTED_EXPOSED) v8.setFlagsFromString('--no-expose-gc')
  }
}

module.exports = { exposedGc }
