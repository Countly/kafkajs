'use strict'

/**
 * Summarises V8 CPU profiles (`node --cpu-prof`) of produce-latency runs, one directory per arm:
 * the CPU time by category, the top functions by self and by inclusive time, and the inclusive
 * time by client source file. Diagnostic only; it judges nothing.
 *
 * usage: node scripts/benchmarks/diagnostics/sendLatencyProfile.js <armDir>... > summary.txt
 * Each `<armDir>` holds that arm's `*.cpuprofile` files and a `result.json` per run (the
 * clientCompare result line), whose `measuredMessages` and `elapsedMs` scale the totals per send.
 */

const fs = require('node:fs')
const path = require('node:path')

const TOP = 45

/**
 * @param {{ functionName: string, url: string, lineNumber: number }} frame
 * @returns {string}
 */
const keyOf = ({ functionName, url, lineNumber }) =>
  `${functionName || '(anonymous)'} ${shortUrl(url)}:${lineNumber + 1}`

/** @param {string} url @returns {string} */
const shortUrl = (url) =>
  url
    .replace(/^file:\/\//, '')
    .replace(/.*\/node_modules\/(@countly\/kafkajs|kafkajs)\//, '<$1>/')
    .replace(/.*\/scripts\/benchmarks\//, '<bench>/')

/**
 * @param {string} url
 * @param {string} name
 * @returns {string} the category of a function's self time
 */
const categoryOf = (url, name) => {
  if (name === '(idle)' || name === '(program)' || name === '(garbage collector)') return name
  if (/node_modules\/(@countly\/kafkajs|kafkajs)\//.test(url)) return 'client'
  if (url.startsWith('node:') || url === '') return 'node/native'
  if (url.includes('/scripts/benchmarks/')) return 'bench'
  return 'other'
}

/**
 * Adds one profile's self and inclusive times (µs) into the totals.
 * @param {object} profile a `.cpuprofile`
 * @param {{ self: Map<string, number>, total: Map<string, number>, files: Map<string, number>,
 *   categories: Map<string, number> }} into
 * @returns {void}
 */
const addProfile = (profile, into) => {
  const byId = new Map(profile.nodes.map((node) => [node.id, node]))
  const parent = new Map()
  for (const node of profile.nodes) {
    for (const child of node.children ?? []) parent.set(child, node.id)
  }
  const selfUs = new Map()
  profile.samples.forEach((id, i) => {
    selfUs.set(id, (selfUs.get(id) ?? 0) + (profile.timeDeltas[i + 1] ?? 0))
  })
  const add = (map, key, us) => map.set(key, (map.get(key) ?? 0) + us)
  for (const [id, us] of selfUs) {
    const { callFrame } = byId.get(id)
    add(into.self, keyOf(callFrame), us)
    add(into.categories, categoryOf(callFrame.url, callFrame.functionName), us)
    const seen = new Set()
    const seenFiles = new Set()
    for (let at = id; at !== undefined; at = parent.get(at)) {
      const frame = byId.get(at).callFrame
      const key = keyOf(frame)
      if (!seen.has(key)) {
        seen.add(key)
        add(into.total, key, us)
      }
      const file = shortUrl(frame.url)
      if (file.startsWith('<') && !file.startsWith('<bench>') && !seenFiles.has(file)) {
        seenFiles.add(file)
        add(into.files, file, us)
      }
    }
  }
}

/**
 * @param {Map<string, number>} map
 * @param {number} sends
 * @param {number} [limit]
 * @returns {string[]} rows of µs per send and the key, largest first
 */
const rows = (map, sends, limit = TOP) =>
  [...map]
    .sort((a, b) => b[1] - a[1])
    .slice(0, limit)
    .map(([key, us]) => `${(us / sends).toFixed(2).padStart(9)} µs/send  ${key}`)

/**
 * @param {string} dir
 * @returns {string} that arm's summary
 */
const summarise = (dir) => {
  const into = { self: new Map(), total: new Map(), files: new Map(), categories: new Map() }
  const names = fs.readdirSync(dir)
  let sends = 0
  const results = []
  for (const name of names.filter((n) => n.endsWith('.json') && n.startsWith('result'))) {
    const result = JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8'))
    results.push(result)
    // The warm-up is profiled too: count its sends at the measured rate.
    sends += result.measuredMessages * (1 + 5000 / result.elapsedMs)
  }
  const profiles = names.filter((n) => n.endsWith('.cpuprofile'))
  for (const name of profiles) {
    addProfile(JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8')), into)
  }
  const busy = [...into.categories].filter(([k]) => k !== '(idle)').reduce((s, [, v]) => s + v, 0)
  return [
    `## ${path.basename(dir)}: ${profiles.length} profiles, ~${Math.round(sends)} sends`,
    ...results.map(
      (r) =>
        `run: p50 ${r.p50.toFixed(4)} p90 ${r.p90.toFixed(4)} p99 ${r.p99.toFixed(4)} ms, ` +
        `${r.messagesPerSecond.toFixed(0)} msg/s`
    ),
    `busy (not idle): ${(busy / sends).toFixed(2)} µs/send`,
    '### by category',
    ...rows(into.categories, sends),
    '### by client file (inclusive)',
    ...rows(into.files, sends, 60),
    '### top self',
    ...rows(into.self, sends),
    '### top inclusive',
    ...rows(into.total, sends, 80),
    '',
  ].join('\n')
}

if (require.main === module) {
  for (const dir of process.argv.slice(2)) console.log(summarise(dir))
}

module.exports = { summarise, addProfile }
