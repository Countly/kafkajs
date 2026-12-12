'use strict'

/**
 * Summarises `memorySampler.js` files, one directory per arm: per run the peak RSS, heap used,
 * external and arrayBuffers, and their means over the first and the last 10 s of the measured
 * window (the last 30 s before the workload ended), plus the heap spaces at exit. Diagnostic only.
 *
 * usage: node scripts/benchmarks/diagnostics/memorySummary.js <armDir>...
 */

const fs = require('node:fs')
const path = require('node:path')

const KEYS = ['rss', 'heapTotal', 'heapUsed', 'external', 'arrayBuffers']
const MIB = 1024 * 1024
const WINDOW_MS = 30000
const SLICE_MS = 10000

/** @param {number} bytes @returns {string} */
const mib = (bytes) => (bytes / MIB).toFixed(1).padStart(7)

/**
 * @param {object[]} samples
 * @param {string} key
 * @returns {number}
 */
const mean = (samples, key) => samples.reduce((s, x) => s + x[key], 0) / (samples.length || 1)

/**
 * @param {string} file
 * @returns {string[]} the lines of one run
 */
const runLines = (file) => {
  const { samples, spaces } = JSON.parse(fs.readFileSync(file, 'utf8'))
  const end = samples[samples.length - 1].at
  const window = samples.filter((s) => s.at >= end - WINDOW_MS)
  const first = window.filter((s) => s.at < window[0].at + SLICE_MS)
  const last = window.filter((s) => s.at >= end - SLICE_MS)
  return [
    `run ${path.basename(file)}: ${samples.length} samples over ${(end / 1000).toFixed(1)} s`,
    `  MiB          ${KEYS.map((k) => k.padStart(12)).join('')}`,
    `  peak         ${KEYS.map((k) => mib(Math.max(...samples.map((s) => s[k]))).padStart(12)).join('')}`,
    `  first 10 s   ${KEYS.map((k) => mib(mean(first, k)).padStart(12)).join('')}`,
    `  last 10 s    ${KEYS.map((k) => mib(mean(last, k)).padStart(12)).join('')}`,
    `  heap spaces at exit (used/size MiB): ${spaces
      .map((s) => `${s.space} ${mib(s.used).trim()}/${mib(s.size).trim()}`)
      .join(', ')}`,
  ]
}

if (require.main === module) {
  for (const dir of process.argv.slice(2)) {
    console.log(`## ${path.basename(dir)}`)
    const names = fs.readdirSync(dir).filter((n) => n.startsWith('mem-'))
    for (const name of names.sort()) {
      console.log(runLines(path.join(dir, name)).join('\n'))
    }
    console.log('')
  }
}
