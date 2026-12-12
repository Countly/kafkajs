'use strict'

/**
 * The runtime floor of the single-client memory arms, run by `resources.spec.js` once per job with
 * exactly `MEMORY_FLAGS`. It loads only the builtin-only memory probe, never the package, and takes
 * the settled readings an arm's control takes. Its high water through `control:released` is what
 * Node and the flags cost before any product code, so an arm's setup peak above it is the cost of
 * the package and its fixtures. It prints one JSON line: `{ floor: { manifest, marks } }`.
 */
const path = require('node:path')

const ROOT = path.join(__dirname, '..', '..', '..', '..')
const { CONTROL_SETTLE_ROUNDS, MEMORY_FLAGS, ProcessMemory } = require(
  path.join(ROOT, 'testHelpers', 'processMemory.js')
)

const memory = new ProcessMemory({ flags: MEMORY_FLAGS })
memory.mark('startup')
memory.mark('loaded')

/** @returns {Promise<{manifest: object, marks: object[]}>} the floor's declarations and marks */
const measure = async () => {
  for (const phase of ['control:c0', 'control:c1']) {
    await memory.settled(null, null, CONTROL_SETTLE_ROUNDS)
    memory.mark(phase)
  }
  await memory.settled()
  memory.mark('control:released')
  memory.stop()
  const manifest = {
    node: process.version,
    v8: process.versions.v8,
    execArgv: process.execArgv,
    peakSource: memory.source,
  }
  return { manifest, marks: memory.marks }
}

measure().then(
  (floor) => process.stdout.write(`${JSON.stringify({ floor })}\n`),
  (error) => {
    process.stderr.write(`${error.stack}\n`)
    process.exitCode = 1
  }
)
