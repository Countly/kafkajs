'use strict'

/**
 * Preload (`node -r`) that samples `process.memoryUsage()` every 250 ms and, at exit, writes the
 * samples and the V8 heap spaces to the file `MEM_SAMPLES_OUT` names. Diagnostic only.
 */

const fs = require('node:fs')
const v8 = require('node:v8')

const out = process.env.MEM_SAMPLES_OUT
if (out) {
  const started = process.hrtime.bigint()
  const samples = []
  const sample = () => {
    const at = Number(process.hrtime.bigint() - started) / 1e6
    samples.push({ at, ...process.memoryUsage() })
  }
  setInterval(sample, 250).unref()
  process.on('exit', () => {
    sample()
    const spaces = v8.getHeapSpaceStatistics().map((s) => ({
      space: s.space_name,
      used: s.space_used_size,
      size: s.space_size,
    }))
    fs.writeFileSync(out, JSON.stringify({ samples, spaces }))
  })
}
