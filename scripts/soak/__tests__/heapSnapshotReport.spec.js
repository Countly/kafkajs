const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { spawnSync } = require('node:child_process')

const ROOT = path.join(__dirname, '../../..')
const FIXTURE = path.join(__dirname, 'fixtures/heapGrowth.js')
const REPORT = path.join(ROOT, 'scripts/soak/heapSnapshotReport.js')
const MARKERS = 20000

describe('final soak heap report', () => {
  let dir = null

  beforeAll(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'final-soak-heap-'))
    const child = spawnSync(process.execPath, [FIXTURE, dir, String(MARKERS)], {
      encoding: 'utf8',
    })
    expect([child.status, child.stderr]).toEqual([0, ''])
  }, 60000)

  afterAll(() => dir && fs.rmSync(dir, { recursive: true, force: true }))

  test('two real snapshots of a process that retained a known array name its owner file as the top growing file and constructor, with the retainer path', () => {
    const { report, classOf } = require('../heapSnapshotReport')
    const [result, ...rest] = report(dir)
    expect(rest).toEqual([])
    expect(result).toMatchObject({ slot: 'p03', kind: null, from: 'h00', to: 'h01' })
    const { files, groups, classes } = result.diff
    expect(files[0].owner).toBe(FIXTURE)
    expect(files[0].delta).toBeGreaterThan(MARKERS * 16)
    expect(classOf(FIXTURE)).toBe('harness')
    expect(classes.harness.delta).toBe(
      files.filter((f) => classOf(f.owner) === 'harness').reduce((sum, f) => sum + f.delta, 0)
    )
    expect(groups[0]).toMatchObject({
      type: 'object',
      name: 'GrowthMarker',
      owner: FIXTURE,
      countDelta: MARKERS,
    })
    expect(groups[0].path).toMatch(/\.kept Array > \[\d+\] GrowthMarker$/)
  }, 60000)

  test('the command line prints the owner rows, the growing file and the constructor with its retainer path', () => {
    const cli = spawnSync(process.execPath, [REPORT, dir], { encoding: 'utf8' })
    expect([cli.status, cli.stderr]).toEqual([0, ''])
    const lines = cli.stdout.split('\n')
    expect(lines[0]).toMatch(
      /^p03 h00 -> h01: live self bytes [\d.]+ -> [\d.]+ MiB \(\+[\d,]+ B\)$/
    )
    expect(lines).toContainEqual(expect.stringMatching(/^ {2}harness +[\d,]+ +[\d,]+ +\+[\d,]+/))
    const files = lines.indexOf('  files by growth:')
    expect(lines[files + 1]).toMatch(new RegExp(`^ +\\+[\\d,]+ B {2}harness +${FIXTURE}$`))
    const top = lines.findIndex((l) => /growing constructors and closures:$/.test(l))
    expect(lines[top + 1]).toContain(`+${MARKERS.toLocaleString('en-US')}  object GrowthMarker`)
    expect(lines[top + 2]).toMatch(/^ {8}retained by \(largest new instance\): .*GrowthMarker$/)
    expect(lines).toContain('  top 30 growing unattributed and compiled-code node types:')
    expect(lines).toContain(
      '  top 30 growing unattributed and compiled-code nodes by type and name:'
    )
    const empty = fs.mkdtempSync(path.join(os.tmpdir(), 'final-soak-heap-empty-'))
    try {
      fs.mkdirSync(path.join(empty, 'heap'))
      const none = spawnSync(process.execPath, [REPORT, empty], { encoding: 'utf8' })
      expect(none.status).toBe(1)
      expect(none.stderr).toContain('no two snapshots of one process')
    } finally {
      fs.rmSync(empty, { recursive: true, force: true })
    }
  }, 60000)
})

describe('unattributed and compiled-code breakdown', () => {
  /**
   * A graph whose node 0 is the root and dominates every other node; `rootPath` is one hop.
   * @param {object[]} nodes `{ id, type, name, selfBytes, owner }`
   * @param {[number, number, string, string|number][]} [edges] `[from, to, type, name]`
   */
  const side = (nodes, edges = []) => {
    const describe = (v) => ({ ...nodes[v], retainedBytes: 0 })
    return {
      graph: {
        n: nodes.length,
        root: 0,
        idom: nodes.map(() => 0),
        groupIndex: nodes.map(() => 0),
        describe,
        outgoing: (v) =>
          edges
            .filter(([from]) => from === v)
            .map(([, target, type, name]) => ({ target, edge: { type, name } })),
        rootPath: (v) => [
          { node: describe(0), edge: null },
          ...(v === 0 ? [] : [{ node: describe(v), edge: { type: 'internal', name: 'held' } }]),
        ],
      },
      owners: nodes.map((n) => n.owner),
    }
  }

  test('groups only unattributed and compiled-code growth by type and by type and name, with a new instance path and dominator', () => {
    const { compare, UNATTRIBUTED } = require('../heapSnapshotReport')
    const root = { id: 1, type: 'synthetic', name: '(GC roots)', selfBytes: 0, owner: UNATTRIBUTED }
    const old = { id: 2, type: 'string', name: 'old', selfBytes: 100, owner: UNATTRIBUTED }
    const code = (id, selfBytes) => ({
      id,
      type: 'code',
      name: 'foo',
      selfBytes,
      owner: 'v8:compiled-code',
    })
    const before = side([root, old, code(3, 50)])
    const after = side([
      root,
      old,
      code(3, 50),
      { id: 4, type: 'string', name: 'x', selfBytes: 40, owner: UNATTRIBUTED },
      { id: 5, type: 'concatenated string', name: 'y', selfBytes: 45, owner: UNATTRIBUTED },
      { id: 6, type: 'string', name: 'z', selfBytes: 40, owner: UNATTRIBUTED },
      code(7, 30),
      { id: 8, type: 'hidden', name: 'system / ScopeInfo', selfBytes: 20, owner: UNATTRIBUTED },
      { id: 9, type: 'object', name: 'Thing', selfBytes: 500, owner: '/app/src/thing.js' },
    ])
    const diff = compare(before, after)
    const row = (g) => [g.owner, g.type, g.name, g.delta, g.countDelta, g.path, g.dominator]
    expect(diff.internalTypes.map(row)).toEqual([
      [UNATTRIBUTED, 'string', '', 80, 2, '(GC roots) > .held x', 'synthetic (GC roots)'],
      [
        UNATTRIBUTED,
        'concatenated string',
        '',
        45,
        1,
        '(GC roots) > .held y',
        'synthetic (GC roots)',
      ],
      ['v8:compiled-code', 'code', '', 30, 1, '(GC roots) > .held foo', 'synthetic (GC roots)'],
      [
        UNATTRIBUTED,
        'hidden',
        '',
        20,
        1,
        '(GC roots) > .held system / ScopeInfo',
        'synthetic (GC roots)',
      ],
    ])
    expect(diff.internal.map(row)).toEqual([
      [UNATTRIBUTED, 'string', '(string)', 80, 2, '(GC roots) > .held x', 'synthetic (GC roots)'],
      [
        UNATTRIBUTED,
        'concatenated string',
        '(concatenated string)',
        45,
        1,
        '(GC roots) > .held y',
        'synthetic (GC roots)',
      ],
      ['v8:compiled-code', 'code', 'foo', 30, 1, '(GC roots) > .held foo', 'synthetic (GC roots)'],
      [
        UNATTRIBUTED,
        'hidden',
        'system / ScopeInfo',
        20,
        1,
        '(GC roots) > .held system / ScopeInfo',
        'synthetic (GC roots)',
      ],
    ])
    expect(diff.groups.map((g) => g.name)).toEqual(['Thing'])
    expect(diff.internal.map((g) => g.sampleBytes)).toEqual([40, 45, 30, 20])
    expect(diff.kept).toEqual({
      before: { bytes: 0, entries: 0 },
      after: { bytes: 0, entries: 0 },
      groups: [],
    })
  })

  test('samples the largest new instance of a group, not the first', () => {
    const { compare, UNATTRIBUTED } = require('../heapSnapshotReport')
    const root = { id: 1, type: 'synthetic', name: '(GC roots)', selfBytes: 0, owner: UNATTRIBUTED }
    const array = (id, selfBytes) => ({
      id,
      type: 'array',
      name: '',
      selfBytes,
      owner: UNATTRIBUTED,
    })
    const { internal } = compare(side([root]), side([root, array(2, 10), array(3, 500)]))
    expect(internal).toEqual([
      {
        type: 'array',
        name: '',
        owner: UNATTRIBUTED,
        count: 2,
        selfBytes: 510,
        countDelta: 2,
        delta: 510,
        sampleBytes: 500,
        path: '(GC roots) > .held array',
        dominator: 'synthetic (GC roots)',
      },
    ])
  })

  test('lists what the kept-objects table holds by type, name and owner, with a path that avoids the table or none', () => {
    const { compare, format, UNATTRIBUTED } = require('../heapSnapshotReport')
    const CLUSTER = '/app/src/cluster/index.js'
    const node = (id, type, name, selfBytes, owner) => ({ id, type, name, selfBytes, owner })
    const nodes = [
      node(1, 'synthetic', '', 0, UNATTRIBUTED),
      node(2, 'synthetic', '(GC roots)', 0, UNATTRIBUTED),
      node(3, 'synthetic', '(Strong root list)', 0, UNATTRIBUTED),
      node(4, 'array', '', 64, UNATTRIBUTED),
      node(5, 'object', 'Cluster', 100, CLUSTER),
      node(6, 'object', 'Cluster', 100, CLUSTER),
      node(7, 'object', 'Socket', 30, 'node:net'),
      node(8, 'object', 'holder', 10, '/app/scripts/soak/soak.js'),
    ]
    const roots = [
      [0, 1, 'element', 1],
      [1, 2, 'element', 23],
      [2, 3, 'internal', 'weak_refs_keep_during_job'],
      [0, 7, 'element', 2],
      [7, 4, 'property', 'cluster'],
    ]
    const before = side(nodes, [...roots, [3, 6, 'element', 0]])
    const after = side(nodes, [
      ...roots,
      [3, 4, 'element', 0],
      [3, 5, 'element', 1],
      [3, 6, 'element', 2],
      [3, 6, 'element', 3],
    ])
    const { kept } = compare(before, after)
    expect(kept).toEqual({
      before: { bytes: 64, entries: 1 },
      after: { bytes: 64, entries: 3 },
      groups: [
        {
          type: 'object',
          name: 'Cluster',
          owner: CLUSTER,
          count: 2,
          selfBytes: 200,
          countBefore: 0,
          path: 'synthetic > [2] holder > .cluster Cluster',
        },
        {
          type: 'object',
          name: 'Socket',
          owner: 'node:net',
          count: 1,
          selfBytes: 30,
          countBefore: 1,
          path: null,
        },
      ],
    })
    const diff = compare(before, after)
    const lines = format([{ slot: 'p00', kind: null, from: 'h01', to: 'h02', diff }]).split('\n')
    const at = lines.indexOf(
      '  kept-objects table (weak_refs_keep_during_job): h01 1 entries 64 B -> h02 3 entries 64 B'
    )
    expect(lines.slice(at + 1, at + 5)).toEqual([
      `          2 (was 0)          200 B  object Cluster  [product] ${CLUSTER}`,
      '        retained without the table by: synthetic > [2] holder > .cluster Cluster',
      '          1 (was 1)           30 B  object Socket  [node] node:net',
      '        retained without the table by: (nothing: only the table holds it)',
    ])
  })
})
