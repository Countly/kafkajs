'use strict'
/**
 * Heap snapshots at the quiet points of a producer-churn soak, for the churn heap diagnostic.
 * Preloaded with `node -r` when `CHURN_HEAP_DIR` is set, it writes a V8 heap snapshot right after
 * the soak appends a `baseline`, `phase-end` or `teardown` line to its evidence file, so each
 * snapshot holds the heap the quiet reading just measured. Files are named
 * `p00.hNN.heapsnapshot`, in order, the layout `heapSnapshotReport.js` compares. It hooks the
 * evidence write rather than the soak, so it runs unchanged on any tree whose soak records those
 * lines with `fs.appendFileSync`. Each quiet point also gets a later snapshot, `p01.hNN`, written
 * from `setImmediate`: after the current microtasks drain and V8 clears the objects that WeakRefs
 * keep alive for the current job. Comparing the two separates what is retained from what only the
 * reading's own job holds. In that later task it first collects twice and reads the used heap, and
 * appends `{ boundary, lane, freshTask }` to `readings.jsonl` in `dir`: `lane` is the quiet line's
 * own `snapshot.heapUsed`, read inside the reading's job. The next phase may already have started
 * by then, so `freshTask` can include its first allocations. Diagnostic only; it judges nothing.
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
 * @param {(callback: () => void) => void} [options.later=setImmediate] runs the later reading and
 *   snapshot
 * @param {Function} [options.gc=globalThis.gc] a full collection; without it `freshTask` is null
 * @param {() => number} [options.usedHeap] the V8 heap in use
 * @returns {() => void} restores the original `appendFileSync`
 */
const install = ({
  dir,
  files = fs,
  heap = v8,
  later = setImmediate,
  gc = globalThis.gc,
  usedHeap = () => v8.getHeapStatistics().used_heap_size,
}) => {
  const append = files.appendFileSync
  let taken = 0
  files.appendFileSync = function (file, data, ...rest) {
    const result = append.call(this, file, data, ...rest)
    if (typeof file === 'string' && path.basename(file) === EVIDENCE) {
      const { kind, snapshot } = JSON.parse(String(data))
      if (QUIET_KINDS.includes(kind)) {
        files.mkdirSync(dir, { recursive: true })
        const boundary = `h${String(taken++).padStart(2, '0')}`
        heap.writeHeapSnapshot(path.join(dir, `p00.${boundary}.heapsnapshot`))
        later(() => {
          let freshTask = null
          if (typeof gc === 'function') {
            gc()
            gc()
            freshTask = usedHeap()
          }
          const reading = { boundary, lane: snapshot?.heapUsed ?? null, freshTask }
          append.call(files, path.join(dir, 'readings.jsonl'), `${JSON.stringify(reading)}\n`)
          heap.writeHeapSnapshot(path.join(dir, `p01.${boundary}.heapsnapshot`))
        })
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
