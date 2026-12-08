#!/usr/bin/env node
'use strict'
/**
 * Offline heap-growth report over the V8 heap snapshots a final soak run wrote at its quiet
 * boundaries (`<run dir>/heap/<slot>.<boundary>.heapsnapshot`, all kept in the artifact). For
 * each process it compares consecutive boundaries and prints where the live heap grew, by owner:
 * every reachable node is owned by the script of its own constructor or closure where the snapshot
 * names one, else by its immediate dominator's owner, and V8 code is its own rows (bytecode,
 * feedback, other compiled code). Owners are grouped as product (`src/`), harness (`scripts/soak/`,
 * `testHelpers/`), node internals (`node:`), dependencies, other scripts and unattributed. It then
 * lists the twenty constructors or closures whose self bytes grew most, each with the retainer path
 * of one instance new at the later boundary, and breaks the unattributed and other-compiled-code
 * growth down by node type and by type and name (thirty each), with the retainer path and immediate
 * dominator of one new instance. A node is unattributed when no node on its dominator chain up to the
 * root is code, a closure with a script, or an object whose constructor has a script: V8 internals
 * held from the synthetic roots, built-in objects and strings. Last, it lists what V8's kept-objects
 * table (the WeakRef targets held for the current job) holds at the later boundary, grouped by type,
 * name and owner, each group with a retainer path that avoids the table. Diagnostic only; it judges
 * nothing.
 *
 *   node scripts/soak/heapSnapshotReport.js <run dir> [<slot>...]
 *
 * Memory: two parsed snapshots are held at once, at about five times the file size each (measured:
 * a 342 MB snapshot beside a 5 MB one peaked at 1.7 GB RSS and took 21 s), so a pair of 100 MB
 * snapshots needs about 1 GB. For snapshots past 500 MB, run node with `--max-old-space-size=8192`.
 */
const fs = require('node:fs')
const path = require('node:path')
const { readSnapshot, analyseSnapshot } = require('../e2e/telemetry/retained/heapDiff')
const { selfLedger } = require('../e2e/telemetry/retained/ownership')

const FILE = /^(p\d\d)\.(h\d\d)\.heapsnapshot$/
const UNATTRIBUTED = '(unattributed)'
const INTERNAL = new Set([UNATTRIBUTED, 'v8:compiled-code'])
const TOP_GROUPS = 20
const TOP_INTERNAL = 30
const TOP_FILES = 10
const KEPT_TABLE = 'weak_refs_keep_during_job'
const PATH_HOPS = 10

/**
 * @param {string} owner a script path, `v8:<row>` or the unattributed owner
 * @returns {string} the owner's class: product, harness, node, dependency, other script, a V8 row
 *   or unattributed
 */
const classOf = (owner) => {
  if (owner.startsWith('v8:') || owner === UNATTRIBUTED) return owner
  if (owner.startsWith('node:')) return 'node'
  if (/[\\/]node_modules[\\/]/.test(owner)) return 'dependency'
  if (/[\\/](scripts[\\/]soak|testHelpers)[\\/]/.test(owner)) return 'harness'
  if (/[\\/]src[\\/]/.test(owner)) return 'product'
  return 'other script'
}

/**
 * Labels every reachable node of an analysed snapshot with its owner, in dominator order so a
 * dominator is labelled before what it dominates.
 * @param {object} graph an `analyseSnapshot` result
 * @returns {string[]} the owner of each node index; unreachable nodes are left undefined
 */
const ownersOf = (graph) => {
  const target = (v, type, name) =>
    graph.outgoing(v).find(({ edge }) => edge.type === type && edge.name === name)?.target
  const scripts = new Map()
  /** @param {number} closure @returns {string|null} the path of the script defining it */
  const scriptOf = (closure) => {
    if (!scripts.has(closure)) {
      const shared = target(closure, 'internal', 'shared')
      const script = shared === undefined ? undefined : target(shared, 'internal', 'script')
      scripts.set(closure, script === undefined ? null : graph.describe(script).name || null)
    }
    return scripts.get(closure)
  }
  const byMap = new Map()
  /** @param {number} object @returns {string|null} the script of its prototype's constructor */
  const constructorScript = (object) => {
    const map = target(object, 'internal', 'map')
    if (map === undefined) return null
    if (!byMap.has(map)) {
      const prototype = target(map, 'internal', 'prototype')
      const ctor =
        prototype === undefined ? undefined : target(prototype, 'property', 'constructor')
      byMap.set(
        map,
        ctor !== undefined && graph.describe(ctor).type === 'closure' ? scriptOf(ctor) : null
      )
    }
    return byMap.get(map)
  }
  const owners = new Array(graph.n)
  for (let i = 1; i <= graph.visited; i++) {
    const v = graph.vertex[i]
    const { type, name } = graph.describe(v)
    let owner = null
    if (type === 'code') {
      if (/Bytecode/.test(name)) owner = 'v8:bytecode'
      else if (/Feedback/.test(name)) owner = 'v8:feedback'
      else if (/^(node:|file:|\/|[A-Za-z]:\\)/.test(name)) owner = name
      else owner = 'v8:compiled-code'
    } else if (type === 'closure') owner = scriptOf(v)
    else if (type === 'object') owner = constructorScript(v)
    owners[v] = owner ?? (v === graph.root ? UNATTRIBUTED : owners[graph.idom[v]])
  }
  return owners
}

/**
 * Group keys. Each takes a node and its owner and returns its group, or null to leave it out.
 * @type {Record<string, (node: { type: string, name: string }, owner: string) =>
 *   { type: string, name: string, owner: string } | null>}
 */
const GROUPINGS = {
  objects: ({ type, name }, owner) =>
    type === 'object' || type === 'closure' ? { type, name, owner } : null,
  internalTypes: ({ type }, owner) => (INTERNAL.has(owner) ? { type, name: '', owner } : null),
  internal: ({ type, name }, owner) =>
    INTERNAL.has(owner)
      ? {
          type,
          name: /string/.test(type) ? `(${type})` : name.replace(/\s+/g, ' ').slice(0, 80),
          owner,
        }
      : null,
}

/** @param {{ type: string, name: string, owner: string }} g @returns {string} */
const keyOf = (g) => `${g.type}\0${g.name}\0${g.owner}`

/**
 * @param {object} graph @param {string[]} owners @param {Function} groupOf one of `GROUPINGS`
 * @returns {Map<string, object>} self bytes and counts of each group
 */
const groupsOf = (graph, owners, groupOf) => {
  const groups = new Map()
  for (let v = 0; v < graph.n; v++) {
    if (owners[v] === undefined) continue
    const node = graph.describe(v)
    const g = groupOf(node, owners[v])
    if (!g) continue
    const key = keyOf(g)
    const group = groups.get(key) ?? { ...g, count: 0, selfBytes: 0 }
    group.count++
    group.selfBytes += node.selfBytes
    groups.set(key, group)
  }
  return groups
}

/**
 * @param {object} graph @param {number} v @returns {string} the last hops of a shortest strong
 *   path from the roots to `v`, as `edge` steps ending at the node
 */
const retainerPath = (graph, v) => formatHops(graph.rootPath(v))

/**
 * @param {{ edge: { type: string, name: string|number }|null, node: object }[]} hops root first
 * @returns {string} the last hops as `edge` steps ending at the node
 */
const formatHops = (hops) => {
  const step = ({ edge, node }) => {
    const label = (node.name || node.type).replace(/\s+/g, ' ').slice(0, 40)
    if (!edge) return label
    const via = ['element', 'hidden'].includes(edge.type) ? `[${edge.name}]` : `.${edge.name}`
    return `${via} ${label}`
  }
  const shown = hops.slice(-PATH_HOPS).map(step)
  return (hops.length > PATH_HOPS ? '… ' : '') + shown.join(' > ')
}

/**
 * @param {object} graph an analysed snapshot
 * @returns {number|undefined} V8's kept-objects table (`(GC roots) > (Strong root list) >
 *   .weak_refs_keep_during_job`), which holds the targets of WeakRefs created or dereferenced in the
 *   current job until V8 clears it at the next microtask checkpoint
 */
const keptTableOf = (graph) => {
  const named = (v, name) =>
    graph.outgoing(v).find(({ target }) => graph.describe(target).name === name)?.target
  const gcRoots = named(graph.root, '(GC roots)')
  const strong = gcRoots === undefined ? undefined : named(gcRoots, '(Strong root list)')
  if (strong === undefined) return undefined
  return graph.outgoing(strong).find(({ edge }) => edge.name === KEPT_TABLE)?.target
}

/**
 * Shortest strong paths from the root that never pass through `skip`, found by one breadth-first
 * walk that stops once every target is reached.
 * @param {object} graph @param {number} skip @param {Iterable<number>} targets
 * @returns {(v: number) => string|null} the formatted path to a target, or null when `skip` is the
 *   only way to reach it
 */
const pathsAvoiding = (graph, skip, targets) => {
  const parent = new Int32Array(graph.n).fill(-1)
  const via = new Array(graph.n)
  const left = new Set(targets)
  const queue = [graph.root]
  parent[graph.root] = graph.root
  for (let i = 0; i < queue.length && left.size > 0; i++)
    for (const { target, edge } of graph.outgoing(queue[i])) {
      if (target === skip || parent[target] !== -1) continue
      parent[target] = queue[i]
      via[target] = edge
      left.delete(target)
      queue.push(target)
    }
  return (v) => {
    if (parent[v] === -1) return null
    const hops = []
    for (let u = v; u !== graph.root; u = parent[u])
      hops.push({ edge: via[u], node: graph.describe(u) })
    hops.push({ edge: null, node: graph.describe(graph.root) })
    return formatHops(hops.reverse())
  }
}

/**
 * What V8's kept-objects table holds: its own bytes, its distinct entries, and those entries grouped
 * by node type, name and owner with counts and self bytes.
 * @param {{ graph: object, owners: string[] }} side
 * @returns {{ table: number|undefined, bytes: number, entries: number, groups: Map<string, object> }}
 *   each group keeps one `sample` node index
 */
const keptObjectsOf = ({ graph, owners }) => {
  const table = keptTableOf(graph)
  const groups = new Map()
  if (table === undefined) return { table, bytes: 0, entries: 0, groups }
  const targets = new Set(graph.outgoing(table).map(({ target }) => target))
  for (const v of targets) {
    const { type, name, selfBytes } = graph.describe(v)
    const g = {
      type,
      name: /string/.test(type) ? `(${type})` : name.replace(/\s+/g, ' ').slice(0, 80),
      owner: owners[v] ?? UNATTRIBUTED,
    }
    const group = groups.get(keyOf(g)) ?? { ...g, count: 0, selfBytes: 0, sample: v }
    group.count++
    group.selfBytes += selfBytes
    groups.set(keyOf(g), group)
  }
  return { table, bytes: graph.describe(table).selfBytes, entries: targets.size, groups }
}

/**
 * Compares the kept-objects table of two snapshots and lists the top groups of the later one's
 * entries, each with a retainer path that does not pass through the table.
 * @param {{ graph: object, owners: string[] }} before @param {{ graph: object, owners: string[] }} after
 * @returns {{ before: { bytes: number, entries: number }, after: { bytes: number, entries: number },
 *   groups: object[] }} groups by count, each with `countBefore` and `path` (null when only the
 *   table holds the entry)
 */
const keptObjects = (before, after) => {
  const old = keptObjectsOf(before)
  const now = keptObjectsOf(after)
  const top = [...now.groups]
    .sort((a, b) => b[1].count - a[1].count || b[1].selfBytes - a[1].selfBytes)
    .slice(0, TOP_INTERNAL)
  const path =
    now.table === undefined
      ? () => null
      : pathsAvoiding(
          after.graph,
          now.table,
          top.map(([, g]) => g.sample)
        )
  return {
    before: { bytes: old.bytes, entries: old.entries },
    after: { bytes: now.bytes, entries: now.entries },
    groups: top.map(([key, { sample, ...g }]) => ({
      ...g,
      countBefore: old.groups.get(key)?.count ?? 0,
      path: path(sample),
    })),
  }
}

/**
 * Lists the groups that grew most between two snapshots, each with the self bytes, retainer path and
 * immediate dominator of its largest instance that is new in `after`.
 * @param {{ graph: object, owners: string[] }} before @param {{ graph: object, owners: string[] }} after
 * @param {Set<number>} ids node ids present in `before` @param {Function} groupOf one of `GROUPINGS`
 * @param {number} limit
 * @returns {object[]} groups with `delta`, `countDelta`, `sampleBytes`, `path` and `dominator`
 *   (null without a new instance)
 */
const grownGroups = (before, after, ids, groupOf, limit) => {
  const old = groupsOf(before.graph, before.owners, groupOf)
  const grown = [...groupsOf(after.graph, after.owners, groupOf)]
    .map(([key, g]) => ({
      key,
      ...g,
      countDelta: g.count - (old.get(key)?.count ?? 0),
      delta: g.selfBytes - (old.get(key)?.selfBytes ?? 0),
    }))
    .filter((g) => g.delta > 0)
    .sort((a, b) => b.delta - a.delta)
    .slice(0, limit)
  const wanted = new Map(grown.map((g) => [g.key, g]))
  const largest = new Map()
  for (let v = 0; v < after.graph.n; v++) {
    if (after.owners[v] === undefined) continue
    const node = after.graph.describe(v)
    const g = groupOf(node, after.owners[v])
    if (!g || !wanted.has(keyOf(g)) || ids.has(node.id)) continue
    if (node.selfBytes > (largest.get(keyOf(g))?.selfBytes ?? -1))
      largest.set(keyOf(g), { v, selfBytes: node.selfBytes })
  }
  for (const [key, { v, selfBytes }] of largest) {
    const dominator = after.graph.describe(after.graph.idom[v])
    Object.assign(wanted.get(key), {
      sampleBytes: selfBytes,
      path: retainerPath(after.graph, v),
      dominator: `${dominator.type} ${dominator.name}`.replace(/\s+/g, ' ').trim().slice(0, 80),
    })
  }
  return grown.map(({ key, ...g }) => ({ sampleBytes: null, path: null, dominator: null, ...g }))
}

/**
 * Compares two snapshots of one process.
 * @param {{ graph: object, owners: string[] }} before @param {{ graph: object, owners: string[] }} after
 * @returns {object} totals, rows by owner class, the top growing files and groups, and the
 *   unattributed and compiled-code growth by node type (`internalTypes`) and by type and name
 *   (`internal`)
 */
const compare = (before, after) => {
  const ledger = selfLedger(before.graph, after.graph, before.owners, after.owners)
  const classes = {}
  const files = []
  for (const [owner, row] of Object.entries(ledger)) {
    const into = (classes[classOf(owner)] ??= {
      before: 0,
      after: 0,
      delta: 0,
      added: 0,
      removed: 0,
    })
    for (const k of ['before', 'after', 'delta', 'added', 'removed']) into[k] += row[k]
    if (!owner.startsWith('v8:') && owner !== UNATTRIBUTED && row.delta !== 0)
      files.push({ owner, ...row })
  }
  const ids = new Set()
  for (let v = 0; v < before.graph.n; v++)
    if (before.owners[v] !== undefined) ids.add(before.graph.describe(v).id)
  const total = (side) => Object.values(classes).reduce((sum, row) => sum + row[side], 0)
  const grown = (grouping, limit) => grownGroups(before, after, ids, GROUPINGS[grouping], limit)
  return {
    before: total('before'),
    after: total('after'),
    classes,
    files: files.sort((a, b) => b.delta - a.delta).slice(0, TOP_FILES),
    groups: grown('objects', TOP_GROUPS),
    internalTypes: grown('internalTypes', TOP_INTERNAL),
    internal: grown('internal', TOP_INTERNAL),
    kept: keptObjects(before, after),
  }
}

/**
 * Finds the snapshots of a run directory and compares each process's consecutive boundaries,
 * holding at most two parsed snapshots at a time.
 * @param {string} dir the run directory @param {string[]} [slots] only these processes
 * @returns {{ slot: string, kind: string|null, from: string, to: string, diff: object }[]}
 */
function report(dir, slots = []) {
  const heap = path.join(dir, 'heap')
  const bySlot = new Map()
  for (const file of fs.readdirSync(heap).sort()) {
    const match = FILE.exec(file)
    if (!match || !fs.statSync(path.join(heap, file)).isFile()) continue
    if (slots.length > 0 && !slots.includes(match[1])) continue
    bySlot.set(match[1], [...(bySlot.get(match[1]) ?? []), { boundary: match[2], file }])
  }
  let config = null
  try {
    config = JSON.parse(fs.readFileSync(path.join(dir, 'config.json'), 'utf8'))
  } catch {}
  const kindOf = (slot) =>
    config?.clients.find((c) => c.process === slot && c.purpose !== 'observer')?.clientKind ??
    config?.processes.find((p) => p.slot === slot)?.role ??
    null
  const load = (file) => {
    const graph = analyseSnapshot(readSnapshot(path.join(heap, file)))
    return { graph, owners: ownersOf(graph) }
  }
  const results = []
  for (const [slot, list] of bySlot) {
    let before = null
    for (const { boundary, file } of list) {
      const after = load(file)
      if (before)
        results.push({
          slot,
          kind: kindOf(slot),
          from: before.boundary,
          to: boundary,
          diff: compare(before, after),
        })
      before = { ...after, boundary }
    }
  }
  return results
}

/** @param {number} n bytes @returns {string} signed, grouped */
const bytes = (n) => `${n > 0 ? '+' : ''}${Math.round(n).toLocaleString('en-US')}`

/**
 * @param {ReturnType<typeof report>} results
 * @returns {string} the printed report
 */
function format(results) {
  const lines = []
  const mib = (n) => (n / 1048576).toFixed(2)
  for (const { slot, kind, from, to, diff } of results) {
    lines.push(
      `${slot}${kind ? ` (${kind})` : ''} ${from} -> ${to}: live self bytes ${mib(diff.before)} -> ${mib(diff.after)} MiB (${bytes(diff.after - diff.before)} B)`,
      `  ${'owner'.padEnd(18)}${['before', 'after', 'delta', 'added', 'removed'].map((h) => h.padStart(14)).join('')}`
    )
    for (const [owner, row] of Object.entries(diff.classes).sort((a, b) => b[1].delta - a[1].delta))
      lines.push(
        `  ${owner.padEnd(18)}${['before', 'after'].map((k) => row[k].toLocaleString('en-US').padStart(14)).join('')}${['delta', 'added', 'removed'].map((k) => bytes(row[k]).padStart(14)).join('')}`
      )
    lines.push('  files by growth:')
    for (const f of diff.files)
      lines.push(`    ${bytes(f.delta).padStart(12)} B  ${classOf(f.owner).padEnd(12)} ${f.owner}`)
    lines.push(`  top ${TOP_GROUPS} growing constructors and closures:`)
    for (const g of diff.groups)
      lines.push(
        `    ${bytes(g.delta).padStart(12)} B ${bytes(g.countDelta).padStart(9)}  ${g.type} ${g.name}  [${classOf(g.owner)}] ${g.owner}`,
        `        retained by (largest new instance): ${g.path ?? '(no new instance)'}`
      )
    const internal = (title, list) => {
      lines.push(`  ${title}:`)
      for (const g of list)
        lines.push(
          `    ${bytes(g.delta).padStart(12)} B ${bytes(g.countDelta).padStart(9)}  ${g.owner}  ${g.type}${g.name ? ` ${g.name}` : ''}`,
          `        largest new instance ${g.sampleBytes === null ? '(none)' : `${g.sampleBytes.toLocaleString('en-US')} B`}, retained by: ${g.path ?? '(no new instance)'}`,
          `        dominator: ${g.dominator ?? '(no new instance)'}`
        )
    }
    internal(
      `top ${TOP_INTERNAL} growing unattributed and compiled-code node types`,
      diff.internalTypes
    )
    internal(
      `top ${TOP_INTERNAL} growing unattributed and compiled-code nodes by type and name`,
      diff.internal
    )
    const { kept } = diff
    lines.push(
      `  kept-objects table (${KEPT_TABLE}): ${from} ${kept.before.entries} entries ${kept.before.bytes.toLocaleString('en-US')} B -> ${to} ${kept.after.entries} entries ${kept.after.bytes.toLocaleString('en-US')} B`
    )
    for (const g of kept.groups)
      lines.push(
        `    ${String(g.count).padStart(7)} (was ${g.countBefore}) ${g.selfBytes.toLocaleString('en-US').padStart(12)} B  ${g.type} ${g.name}  [${classOf(g.owner)}] ${g.owner}`,
        `        retained without the table by: ${g.path ?? '(nothing: only the table holds it)'}`
      )
    lines.push('')
  }
  return lines.join('\n')
}

if (require.main === module) {
  const [dir, ...slots] = process.argv.slice(2)
  if (!dir) {
    console.error('usage: node scripts/soak/heapSnapshotReport.js <run dir> [<slot>...]')
    process.exit(2)
  }
  const results = report(path.resolve(dir), slots)
  if (results.length === 0) {
    console.error(`no two snapshots of one process under ${path.join(dir, 'heap')}`)
    process.exit(1)
  }
  process.stdout.write(format(results))
}

module.exports = { report, format, classOf, ownersOf, compare, UNATTRIBUTED }
