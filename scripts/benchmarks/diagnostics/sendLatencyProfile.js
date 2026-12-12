'use strict'

/**
 * Summarises V8 CPU profiles (`node --cpu-prof`) of produce-latency runs, one directory per arm:
 * the CPU time by category, the top functions by self and by inclusive time, and the inclusive
 * time by client source file. Diagnostic only; it judges nothing.
 *
 * usage: node scripts/benchmarks/diagnostics/sendLatencyProfile.js [--under <fn>] [--per N]
 *          <armDir>... > summary.txt
 * Each `<armDir>` holds that arm's `*.cpuprofile` files and a `result.json` per run (the
 * clientCompare result line), whose `measuredMessages` and `elapsedMs` scale the totals per send
 * call of `--per` records (1 by default). `--under` keeps only samples whose stack holds that
 * benchmark-script function, such as `call`, the synchronous part of each `send()` call.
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
 * @param {string} [under] keep only samples below this benchmark-script function
 * @returns {void}
 */
const addProfile = (profile, into, under) => {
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
  const isUnder = (id) => {
    for (let at = id; at !== undefined; at = parent.get(at)) {
      const { functionName, url } = byId.get(at).callFrame
      if (functionName === under && url.includes('/scripts/benchmarks/')) return true
    }
    return false
  }
  for (const [id, us] of selfUs) {
    if (under && !isUnder(id)) continue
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
 * @param {{ under?: string, per?: number }} [options]
 * @returns {string} that arm's summary
 */
const summarise = (dir, { under, per = 1 } = {}) => {
  const into = { self: new Map(), total: new Map(), files: new Map(), categories: new Map() }
  const names = fs.readdirSync(dir)
  let sends = 0
  const results = []
  for (const name of names.filter((n) => n.endsWith('.json') && n.startsWith('result'))) {
    const result = JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8'))
    results.push(result)
    // The warm-up is profiled too: count its sends at the measured rate.
    sends += (result.measuredMessages * (1 + 5000 / result.elapsedMs)) / per
  }
  const profiles = names.filter((n) => n.endsWith('.cpuprofile'))
  for (const name of profiles) {
    addProfile(JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8')), into, under)
  }
  const busy = [...into.categories].filter(([k]) => k !== '(idle)').reduce((s, [, v]) => s + v, 0)
  return [
    `## ${path.basename(dir)}${under ? ` under ${under}` : ''}: ${profiles.length} profiles, ` +
      `~${Math.round(sends)} sends of ${per}`,
    ...results.map((r) => `run: ${JSON.stringify(r)}`),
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
  const args = process.argv.slice(2)
  const options = {}
  while (args[0]?.startsWith('--')) {
    const [flag, value] = args.splice(0, 2)
    if (flag === '--under') options.under = value
    else if (flag === '--per') options.per = Number(value)
    else throw new Error(`unknown flag ${flag}`)
  }
  for (const dir of args) console.log(summarise(dir, options))
}

module.exports = { summarise, addProfile }
