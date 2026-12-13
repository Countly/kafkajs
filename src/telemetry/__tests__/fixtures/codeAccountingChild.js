'use strict'

/**
 * The code-accounting sanity of the data quantity, run in its own `node` process with the memory
 * flags by `resources.spec.js` on every Node line. It takes settled readings through the same
 * protocol the memory arms use and prints, per step, how the retained bytes, the engine-space
 * bytes, bytecode plus external script source, and the data bytes (object spaces plus external)
 * moved:
 *
 * - compiling and running distinct functions moves bytecode, which the source guard watches;
 * - a retained array a little over 1 MiB, on the heap and as a typed array, moves the data bytes
 *   by at least 1 MiB while the engine spaces stay near still, so a real leak is never engine.
 *
 * Every reading's spaces must add up to `heapUsed`, or `dataBytes` throws and the child fails; a
 * process without exactly `MEMORY_FLAGS` takes no reading.
 * It never calls `process.exit`.
 */
const path = require('node:path')

const ROOT = path.join(__dirname, '..', '..', '..', '..')
const { MEMORY_FLAGS, ProcessMemory, dataBytes, sourceBytes } = require(
  path.join(ROOT, 'testHelpers', 'processMemory.js')
)
const { splitCheckpoint } = require(path.join(ROOT, 'testHelpers', 'heapSpaces.js'))

const FUNCTIONS = 600
const STATEMENTS = 40
const MIB = 1048576
const HEAP_ELEMENTS = MIB / 8 + 8192
const TYPED_BYTES = MIB + 65536

/** @param {object} reading a settled reading @returns {object} its final checkpoint */
const last = (reading) => reading.gc.checkpoints.at(-1)

/** @param {object} reading a settled reading @returns {number} its engine-space bytes */
const engineBytes = (reading) => splitCheckpoint(last(reading)).engine

/**
 * @param {object} before the settled reading before a step @param {object} after the one after it
 * @returns {{retained: number, engine: number, source: number, data: number}} how far each
 *   quantity moved
 */
const moved = (before, after) => ({
  retained: after.retained - before.retained,
  engine: engineBytes(after) - engineBytes(before),
  source: sourceBytes(last(after)) - sourceBytes(last(before)),
  data: dataBytes(after) - dataBytes(before),
})

/**
 * @param {number} index function number @returns {Function} a function with its own source, so the
 *   engine compiles it rather than finding it in a cache; every call has run once
 */
const compiled = (index) => {
  const lines = Array.from(
    { length: STATEMENTS },
    (_, line) => `a[${line % 7}] = a[${(line + 1) % 7}] + ${index * STATEMENTS + line};`
  )
  // Compiling distinct source at run time is this fixture's whole purpose; it is a test fixture.
  // eslint-disable-next-line no-new-func
  const fn = new Function('a', `${lines.join('\n')}\nreturn a[0]`)
  fn([1, 2, 3, 4, 5, 6, 7])
  return fn
}

/** @returns {Promise<{compile: object, heapArray: object, typedArray: object}>} the three steps */
const run = async () => {
  const memory = new ProcessMemory({ flags: MEMORY_FLAGS })
  const keep = []
  const base = await memory.settled()
  for (let index = 0; index < FUNCTIONS; index++) keep.push(compiled(index))
  const afterCompile = await memory.settled()
  keep.push(Array.from({ length: HEAP_ELEMENTS }, () => 1))
  const afterHeap = await memory.settled()
  keep.push(new Uint8Array(TYPED_BYTES))
  const afterTyped = await memory.settled()
  memory.stop()
  return {
    functions: FUNCTIONS,
    compile: moved(base, afterCompile),
    heapArray: moved(afterCompile, afterHeap),
    typedArray: moved(afterHeap, afterTyped),
    kept: keep.length,
  }
}

run().then(
  (result) => process.stdout.write(`${JSON.stringify(result)}\n`),
  (error) => {
    process.stderr.write(`${error.stack}\n`)
    process.exitCode = 1
  }
)
