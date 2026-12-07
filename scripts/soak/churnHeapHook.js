'use strict'
/**
 * Heap snapshots at the quiet points of a producer-churn soak, for the churn heap diagnostic.
 * Preloaded with `node -r` when `CHURN_HEAP_DIR` is set, it writes a V8 heap snapshot right after
 * the soak appends a `baseline`, `phase-end` or `teardown` line to its evidence file, so each
 * snapshot holds the heap the quiet reading just measured. Files are named
 * `p00.hNN.heapsnapshot`, in order, the layout `heapSnapshotReport.js` compares. It hooks the
 * evidence write rather than the soak, so it runs unchanged on any tree whose soak records those
 * lines with `fs.appendFileSync`. Diagnostic only; it judges nothing.
 */
const fs = require('node:fs')
const path = require('node:path')
const v8 = require('node:v8')

const EVIDENCE = 'producer-churn.jsonl'
const QUIET_KINDS = ['baseline', 'phase-end', 'teardown']

/**
 * Wraps `files.appendFileSync` so a quiet-point line of the producer-churn evidence is followed by
 * a heap snapshot in `dir`.
 * @param {object} options
 * @param {string} options.dir where the snapshots go; created on first use
 * @param {{ appendFileSync: Function, mkdirSync: Function }} [options.files=fs]
 * @param {{ writeHeapSnapshot: (file: string) => string }} [options.heap=v8]
 * @returns {() => void} restores the original `appendFileSync`
 */
const install = ({ dir, files = fs, heap = v8 }) => {
  const append = files.appendFileSync
  let taken = 0
  files.appendFileSync = function (file, data, ...rest) {
    const result = append.call(this, file, data, ...rest)
    if (typeof file === 'string' && path.basename(file) === EVIDENCE) {
      const { kind } = JSON.parse(String(data))
      if (QUIET_KINDS.includes(kind)) {
        files.mkdirSync(dir, { recursive: true })
        const name = `p00.h${String(taken++).padStart(2, '0')}.heapsnapshot`
        heap.writeHeapSnapshot(path.join(dir, name))
      }
    }
    return result
  }
  return () => {
    files.appendFileSync = append
  }
}

if (process.env.CHURN_HEAP_DIR) install({ dir: process.env.CHURN_HEAP_DIR })

module.exports = { install }
