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

/**
 * Counts the referenced objects a garbage collection leaves. One collection may leave objects that
 * nothing holds any more, so it collects again, each time in a later turn of the event loop,
 * because reading a `WeakRef` keeps its object for the rest of the turn.
 * @param {() => void} gc a full collection, as `exposedGc` returns it
 * @param {WeakRef<object>[]} refs
 * @param {number} [expected] stops as soon as no more than this many are left
 * @returns {Promise<number>} how many are left, at the latest after 20 collections
 */
const reachable = async (gc, refs, expected = 0) => {
  let left = Infinity
  for (let tries = 0; tries < 20 && left > expected; tries += 1) {
    await new Promise((resolve) => setImmediate(resolve))
    gc()
    left = refs.filter((ref) => ref.deref() !== undefined).length
  }
  return left
}

module.exports = { exposedGc, reachable }
