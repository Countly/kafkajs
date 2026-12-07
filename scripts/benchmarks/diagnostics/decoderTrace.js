/**
 * V8 diagnostic for one `arrayDecode.js` arm. Diagnostic only: it gates nothing and its output is
 * never acceptance evidence.
 *
 * `collect` runs the arm `--runs` times in a baseline tree (A) and a candidate tree (B), each run in
 * its own process, alternating AB and BA, plus any `--flags`, and keeps each process's output as its
 * log. `--mode` picks what else a process records:
 * - `trace` (default): --trace-opt --trace-deopt --trace-turbo-inlining in the log;
 * - `profile`: a V8 CPU profile (--cpu-prof, one sample every 100 µs) per process, no tracing;
 * - `plain`: nothing beyond the benchmark result.
 *
 * `analyse` calls a process slow when its ns/op exceeds the median of A by more than `--threshold`,
 * then compares slow with fast B processes, and B with A. Trace collections rank trace features
 * (optimised functions, aborted optimisations, deoptimisations with reasons, inlining decisions) by
 * how much more often they occur. Profile collections rank functions by their mean share of
 * self-time samples, with total-time shares and an estimate of self ns/op beside it.
 *
 * Usage: node scripts/benchmarks/diagnostics/decoderTrace.js collect --tree-a <dir> --tree-b <dir>
 *          --out <dir> [--mode trace|profile|plain] [--arm readUVarIntArrayAsync] [--runs 20]
 *          [--flags "<extra V8 flags>"]
 *        node scripts/benchmarks/diagnostics/decoderTrace.js analyse --out <dir> [--threshold 0.035]
 * `collect` writes <out>/runs.json, <out>/traces/<run>-<side>.log and, in profile mode,
 * <out>/profiles/<run>-<side>/*.cpuprofile; `analyse` also reads gzipped files (<file>.gz) and
 * writes <out>/summary.json and <out>/summary.md.
 */
const fs = require('fs')
const path = require('path')
const zlib = require('zlib')
const { fileURLToPath } = require('url')
const { execFileSync, spawnSync } = require('child_process')
const { ARMS } = require('../arrayDecode')
const { WORK_MULTIPLIERS } = require('../compareDecoderBounds')

const TRACE_FLAGS = ['--trace-opt', '--trace-deopt', '--trace-turbo-inlining']
const PROFILE_INTERVAL_US = 100
/** V8 flags each mode adds to every process; profile mode also adds its own --cpu-prof-dir. */
const MODE_FLAGS = {
  trace: TRACE_FLAGS,
  profile: ['--cpu-prof', `--cpu-prof-interval=${PROFILE_INTERVAL_US}`],
  plain: [],
}
const BENCHMARK = 'scripts/benchmarks/arrayDecode.js'
const PROCESS_TIMEOUT_MS = 10 * 60 * 1000
const DEFAULT_ARM = 'readUVarIntArrayAsync'
const DEFAULT_MODE = 'trace'
const DEFAULT_RUNS = 20
const DEFAULT_THRESHOLD = 0.035
const MARKDOWN_ROWS = 30
const USAGE =
  'usage: decoderTrace.js collect --tree-a <dir> --tree-b <dir> --out <dir> [--mode trace|profile|plain] [--arm <name>] [--runs <n>] [--flags "<v8 flags>"]\n' +
  '       decoderTrace.js analyse --out <dir> [--threshold <fraction>]'
const OPTIONS = {
  collect: ['tree-a', 'tree-b', 'out', 'mode', 'arm', 'runs', 'flags'],
  analyse: ['out', 'threshold'],
}

const FUNCTION = String.raw`<JSFunction (?:([^\s(]+) )?\(sfi[^>]*>`
const SHARED = String.raw`<SharedFunctionInfo ?([^>]*)>`

/**
 * @typedef {object} Trace
 * @property {object|null} result the last JSON line the benchmark printed
 * @property {{ fn: string, tier: string }[]} compiled completed optimisations
 * @property {{ fn: string, tier: string, reason: string }[]} aborted abandoned optimisations
 * @property {{ fn: string, kind: string, reason: string, code: string, position: string|null }[]} deopts
 * @property {{ callee: string, caller: string }[]} inlined
 * @property {{ callee: string, caller: string, reason: string }[]} notInlined
 * @property {{ used: number, max: number, candidates: number }[]} budgets inlining budget per compile
 */

/** @param {string} text @returns {object|null} the parsed JSON, or null when it is cut or mixed */
const parseJson = (text) => {
  try {
    return JSON.parse(text)
  } catch {
    return null
  }
}

/** @param {string} raw @returns {string} the function name, or `(anonymous)` */
const nameOf = (raw) => raw || '(anonymous)'

/**
 * Line patterns, tried in order. The result pattern is unanchored at the start because V8 flushes
 * its buffered trace output in chunks that can end mid-line, ahead of the benchmark's own write.
 * @type {Array<[RegExp, (trace: Trace, match: RegExpExecArray) => void]>}
 */
const LINE_PARSERS = [
  [
    /(\{"available".*\})\s*$/,
    (trace, [, json]) => {
      trace.result = parseJson(json) ?? trace.result
    },
  ],
  [
    new RegExp(
      String.raw`^\[(completed compiling|aborted optimizing) (?:0x[0-9a-f]+ )?${FUNCTION}(?: \(target ([A-Z_]+)\))?( OSR)?(?: because: (.*)\])?`
    ),
    (trace, [, event, fn, tier = 'UNKNOWN', osr, reason]) => {
      const entry = { fn: nameOf(fn), tier: osr ? `${tier} OSR` : tier }
      if (event === 'aborted optimizing') trace.aborted.push({ ...entry, reason })
      else trace.compiled.push(entry)
    },
  ],
  [
    new RegExp(
      String.raw`^\[bailout \(kind: ([^,]+), reason: (.*?)\): begin\. deoptimizing .*?${FUNCTION}, [^<]*<Code ([A-Z_]+)>`
    ),
    (trace, [, kind, reason, fn, code]) =>
      trace.deopts.push({ fn: nameOf(fn), kind, reason, code, position: null }),
  ],
  [
    /;;; deoptimize at (.+)$/,
    (trace, [, position]) => {
      const last = trace.deopts.at(-1)
      if (last && last.position === null)
        last.position = position.replace(/[^\s<>]*\/(?=(?:src|scripts)\/)/g, '')
    },
  ],
  [
    new RegExp(String.raw`^Inlining .*?${SHARED} into .*?${SHARED}`),
    (trace, [, callee, caller]) =>
      trace.inlined.push({ callee: nameOf(callee), caller: nameOf(caller) }),
  ],
  [
    new RegExp(String.raw`^Not inlining .*?${SHARED} into .*?${SHARED} because (.*?)\.?$`),
    (trace, [, callee, caller, reason]) =>
      trace.notInlined.push({ callee: nameOf(callee), caller: nameOf(caller), reason }),
  ],
  [
    /^Budget used: (\d+)\/(\d+) -- (\d+) candidate/,
    (trace, [, used, max, candidates]) =>
      trace.budgets.push({ used: Number(used), max: Number(max), candidates: Number(candidates) }),
  ],
]

/**
 * @param {string} text one process's combined output
 * @returns {Trace} its optimisation events and benchmark result; unknown lines are ignored
 */
const parseTrace = (text) => {
  const trace = {
    result: null,
    compiled: [],
    aborted: [],
    deopts: [],
    inlined: [],
    notInlined: [],
    budgets: [],
  }
  for (const line of text.split('\n')) {
    const trimmed = line.trim()
    for (const [pattern, apply] of LINE_PARSERS) {
      const match = pattern.exec(trimmed)
      if (match) {
        apply(trace, match)
        break
      }
    }
  }
  return trace
}

/**
 * Names each event of a trace as a feature; a feature seen more than once also yields a
 * `<feature> (<count> times)` feature, so a re-optimisation differs from a single one.
 * @param {Trace} trace
 * @returns {string[]} features, sorted
 */
const features = (trace) => {
  const counts = new Map()
  const add = (key) => counts.set(key, (counts.get(key) ?? 0) + 1)
  trace.compiled.forEach(({ fn, tier }) => add(`optimised ${fn} (${tier})`))
  trace.aborted.forEach(({ fn, tier, reason }) => add(`aborted ${fn} (${tier}): ${reason}`))
  trace.deopts.forEach(({ fn, kind, reason, code }) =>
    add(`deopt ${fn} (${code}, ${kind}): ${reason}`)
  )
  trace.inlined.forEach(({ callee, caller }) => add(`inlined ${callee} into ${caller}`))
  trace.notInlined.forEach(({ callee, caller, reason }) =>
    add(`not inlined ${callee} into ${caller}: ${reason}`)
  )
  return [...counts]
    .flatMap(([key, count]) => (count > 1 ? [key, `${key} (${count} times)`] : [key]))
    .sort()
}

/** @param {number[]} values at least one @returns {number} median, averaging the middle two */
const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2
}

/** @param {*} value @returns {boolean} a positive finite number */
const validNs = (value) => typeof value === 'number' && Number.isFinite(value) && value > 0

/**
 * @param {{ side: 'A'|'B', nsPerOp: number|null }[]} processes
 * @param {number} threshold slow means a ratio to the A median above 1 + threshold
 * @returns {{ reference: number|null, processes: object[] }} each process with `ratio` and `speed`
 *   (`fast`, `slow`, or `failed` when it or the reference has no ns/op)
 */
const classify = (processes, threshold) => {
  const baseline = processes.filter((p) => p.side === 'A' && validNs(p.nsPerOp))
  const reference = baseline.length ? median(baseline.map((p) => p.nsPerOp)) : null
  return {
    reference,
    processes: processes.map((entry) => {
      if (!validNs(entry.nsPerOp) || reference === null)
        return { ...entry, ratio: null, speed: 'failed' }
      const ratio = entry.nsPerOp / reference
      return { ...entry, ratio, speed: ratio > 1 + threshold ? 'slow' : 'fast' }
    }),
  }
}

/**
 * @param {string[][]} left feature lists of one group of processes
 * @param {string[][]} right feature lists of the other group
 * @returns {{ feature: string, left: number, right: number, difference: number }[]} every feature
 *   whose share of processes differs, largest difference first; empty when a group is empty
 */
const contrast = (left, right) => {
  if (!left.length || !right.length) return []
  const shareIn = (group) => {
    const counts = new Map()
    for (const list of group)
      for (const key of new Set(list)) counts.set(key, (counts.get(key) ?? 0) + 1)
    return (key) => (counts.get(key) ?? 0) / group.length
  }
  const [inLeft, inRight] = [shareIn(left), shareIn(right)]
  return [...new Set([...left, ...right].flat())]
    .map((feature) => ({
      feature,
      left: inLeft(feature),
      right: inRight(feature),
      difference: inLeft(feature) - inRight(feature),
    }))
    .filter(({ difference }) => difference !== 0)
    .sort(
      (a, b) =>
        Math.abs(b.difference) - Math.abs(a.difference) || a.feature.localeCompare(b.feature)
    )
}

/**
 * @param {{ features: string[] }[]} left processes of one group
 * @param {{ features: string[] }[]} right processes of the other group
 * @returns {ReturnType<typeof contrast>} their trace features contrasted
 */
const featureContrast = (left, right) =>
  contrast(
    left.map((p) => p.features),
    right.map((p) => p.features)
  )

/**
 * @typedef {object} FunctionShare
 * @property {number} self share of the process's samples taken in the function itself
 * @property {number} total share of samples with the function anywhere on the stack
 * @property {number[]} lines 1-based source lines the function was seen at
 */

/**
 * @param {string[]} dirs absolute directories, most specific first
 * @returns {(url: string) => string} maps a script URL to a path relative to the first directory
 *   containing it, or to the plain path (or the URL itself) when none does
 */
const relativeTo = (dirs) => (url) => {
  const file = url.startsWith('file://') ? fileURLToPath(url) : url
  const dir = dirs.find((candidate) => file.startsWith(candidate + path.sep))
  return dir ? path.relative(dir, file) : file
}

/**
 * Names a profile function. Named functions are keyed without their line, so a function that moved
 * between trees still compares; the line is kept in `lines`. V8's own entries such as
 * `(garbage collector)` have no URL and keep their bare name.
 * @param {{ functionName: string, url: string, lineNumber: number }} callFrame
 * @param {(url: string) => string} relative
 * @returns {string}
 */
const functionKey = ({ functionName, url, lineNumber }, relative) => {
  if (!url) return functionName || '(anonymous)'
  const where = relative(url)
  return functionName ? `${functionName} ${where}` : `(anonymous) ${where}:${lineNumber + 1}`
}

/**
 * Adds one CPU profile's sample counts to `counts`. Total counts each sample once per function,
 * however often a recursive function appears on its stack.
 * @param {Map<string, { self: number, total: number, lines: Set<number> }>} counts
 * @param {{ nodes: { id: number, callFrame: object, hitCount?: number, children?: number[] }[] }} profile
 *   a parsed `.cpuprofile`
 * @param {(url: string) => string} relative
 */
const addProfile = (counts, { nodes }, relative) => {
  const byId = new Map(nodes.map((node) => [node.id, node]))
  const children = new Set(nodes.flatMap((node) => node.children ?? []))
  const countOf = (key) =>
    counts.get(key) ?? counts.set(key, { self: 0, total: 0, lines: new Set() }).get(key)
  const visit = (node, onStack) => {
    const key = functionKey(node.callFrame, relative)
    const entry = countOf(key)
    const outermost = !onStack.has(key)
    let hits = node.hitCount ?? 0
    entry.self += hits
    if (node.callFrame.url) entry.lines.add(node.callFrame.lineNumber + 1)
    if (outermost) onStack.add(key)
    for (const id of node.children ?? []) hits += visit(byId.get(id), onStack)
    if (outermost) {
      onStack.delete(key)
      entry.total += hits
    }
    return hits
  }
  for (const root of nodes.filter((node) => !children.has(node.id))) visit(root, new Set())
}

/**
 * Reads every `.cpuprofile` (or `.cpuprofile.gz`) of one process.
 * @param {string} dir the process's profile directory
 * @param {(url: string) => string} relative
 * @returns {Map<string, FunctionShare>|null} shares per function, or null without a sample
 */
const readProfiles = (dir, relative) => {
  const files = fs.existsSync(dir)
    ? fs
        .readdirSync(dir)
        .filter((file) => /\.cpuprofile(\.gz)?$/.test(file))
        .sort()
    : []
  const counts = new Map()
  for (const file of files) {
    const profile = parseJson(readFile(path.join(dir, file)))
    if (Array.isArray(profile?.nodes)) addProfile(counts, profile, relative)
  }
  const samples = [...counts.values()].reduce((sum, { self }) => sum + self, 0)
  if (!samples) return null
  return new Map(
    [...counts].map(([key, { self, total, lines }]) => [
      key,
      { self: self / samples, total: total / samples, lines: [...lines].sort((a, b) => a - b) },
    ])
  )
}

/**
 * @param {{ nsPerOp: number, functions: Map<string, FunctionShare> }[]} left processes of one group
 * @param {{ nsPerOp: number, functions: Map<string, FunctionShare> }[]} right the other group
 * @returns {object[]} per function: mean self share (`left`, `right`, `difference`), mean total
 *   share, mean self share × ns/op as an estimate of self ns/op (the profile also covers start-up and
 *   warm-up) and the lines seen; largest self-share difference first, then total-share difference;
 *   functions with no difference are dropped, and the result is empty when a group is empty
 */
const profileContrast = (left, right) => {
  if (!left.length || !right.length) return []
  const mean = (group, value) => group.reduce((sum, p) => sum + value(p), 0) / group.length
  const share = (fn, field) => (p) => p.functions.get(fn)?.[field] ?? 0
  const lines = (group, fn) =>
    [...new Set(group.flatMap((p) => p.functions.get(fn)?.lines ?? []))].sort((a, b) => a - b)
  return [...new Set([...left, ...right].flatMap((p) => [...p.functions.keys()]))]
    .map((fn) => {
      const [selfLeft, selfRight] = [left, right].map((group) => mean(group, share(fn, 'self')))
      const [totalLeft, totalRight] = [left, right].map((group) => mean(group, share(fn, 'total')))
      const [selfNsLeft, selfNsRight] = [left, right].map((group) =>
        mean(group, (p) => share(fn, 'self')(p) * p.nsPerOp)
      )
      return {
        function: fn,
        left: selfLeft,
        right: selfRight,
        difference: selfLeft - selfRight,
        totalLeft,
        totalRight,
        totalDifference: totalLeft - totalRight,
        selfNsLeft,
        selfNsRight,
        linesLeft: lines(left, fn),
        linesRight: lines(right, fn),
      }
    })
    .filter(({ difference, totalDifference }) => difference !== 0 || totalDifference !== 0)
    .sort(
      (a, b) =>
        Math.abs(b.difference) - Math.abs(a.difference) ||
        Math.abs(b.totalDifference) - Math.abs(a.totalDifference) ||
        a.function.localeCompare(b.function)
    )
}

/**
 * @param {object[]} processes parsed processes with `side`, `nsPerOp` and what `compare` reads
 * @param {number} threshold see `classify`
 * @param {(left: object[], right: object[]) => object[]} [compare] contrasts two process groups
 * @returns {object} counts per side and speed, both contrasts and every classified process, without
 *   its profile shares
 */
const summarise = (processes, threshold, compare = featureContrast) => {
  const { reference, processes: classified } = classify(processes, threshold)
  const pick = (side, speeds) =>
    classified.filter((p) => p.side === side && speeds.includes(p.speed))
  const counts = Object.fromEntries(
    ['A', 'B'].map((side) => [
      side,
      Object.fromEntries(
        ['fast', 'slow', 'failed'].map((speed) => [speed, pick(side, [speed]).length])
      ),
    ])
  )
  return {
    threshold,
    reference,
    counts,
    slowVersusFastB: compare(pick('B', ['slow']), pick('B', ['fast'])),
    bVersusA: compare(pick('B', ['fast', 'slow']), pick('A', ['fast', 'slow'])),
    processes: classified.map(({ functions, ...entry }) => entry),
  }
}

/** @param {string} file @returns {string} its text, gunzipped when the name ends in `.gz` */
const readFile = (file) =>
  file.endsWith('.gz')
    ? zlib.gunzipSync(fs.readFileSync(file)).toString()
    : fs.readFileSync(file, 'utf8')

/** @param {string} file @returns {string} the trace text, from `<file>.gz` when only that exists */
const readTrace = (file) => {
  if (fs.existsSync(file)) return readFile(file)
  if (fs.existsSync(`${file}.gz`)) return readFile(`${file}.gz`)
  return ''
}

/** @param {string} dir @returns {string} the commit checked out in a tree */
const gitHead = (dir) => execFileSync('git', ['rev-parse', 'HEAD'], { cwd: dir }).toString().trim()

/**
 * Runs the arm in separate processes, AB then BA alternately, each writing its whole output to
 * its own log file and, in profile mode, its CPU profile to its own directory. A failed process
 * stays in the record with its status.
 * @param {object} options
 * @param {{ A: string, B: string }} options.trees baseline and candidate tree directories
 * @param {'trace'|'profile'|'plain'} [options.mode] what each process records
 * @param {string} options.arm an `arrayDecode.js` arm
 * @param {number} options.runs processes per tree
 * @param {string[]} options.flags extra V8 flags
 * @param {string} options.out output directory
 * @param {object} [deps]
 * @param {Function} [deps.spawn] `spawnSync`-compatible process runner
 * @param {(dir: string) => string} [deps.head] the commit of a tree
 * @returns {object} the record written to <out>/runs.json; `dirs` holds the absolute tree and
 *   working directories that profile URLs are made relative to
 */
const collect = (
  { trees, mode = DEFAULT_MODE, arm, runs, flags, out },
  { spawn = spawnSync, head = gitHead } = {}
) => {
  fs.mkdirSync(path.join(out, 'traces'), { recursive: true })
  const workMultiplier = String(WORK_MULTIPLIERS[`array-decode:${arm}`] ?? 1)
  const argv = [
    ...MODE_FLAGS[mode],
    ...flags,
    BENCHMARK,
    '--arm',
    arm,
    '--work-multiplier',
    workMultiplier,
  ]
  const processes = []
  for (let run = 0; run < runs; run++) {
    for (const side of run % 2 ? ['B', 'A'] : ['A', 'B']) {
      const trace = path.join('traces', `${run}-${side}.log`)
      const profile = mode === 'profile' ? path.join('profiles', `${run}-${side}`) : null
      const processArgv = profile ? [`--cpu-prof-dir=${path.resolve(out, profile)}`, ...argv] : argv
      const fd = fs.openSync(path.join(out, trace), 'w')
      try {
        const { status, signal, error } = spawn(process.execPath, processArgv, {
          cwd: trees[side],
          stdio: ['ignore', fd, fd],
          timeout: PROCESS_TIMEOUT_MS,
        })
        processes.push({
          run,
          side,
          trace,
          ...(profile && { profile }),
          status,
          signal,
          ...(error && { error: error.message }),
        })
      } finally {
        fs.closeSync(fd)
      }
    }
  }
  const record = {
    arm,
    mode,
    runs,
    node: process.version,
    argv,
    trees: { A: head(trees.A), B: head(trees.B) },
    dirs: { A: path.resolve(trees.A), B: path.resolve(trees.B), workspace: process.cwd() },
    processes,
  }
  fs.writeFileSync(path.join(out, 'runs.json'), `${JSON.stringify(record, null, 2)}\n`)
  return record
}

/** @param {string} text @returns {string} the text safe inside a Markdown table cell */
const cell = (text) => String(text).replaceAll('|', '\\|')

/** @param {number|null} value @param {number} digits @returns {string} */
const fixed = (value, digits) => (value === null ? '-' : value.toFixed(digits))

/**
 * @param {string} title section heading
 * @param {[string, string]} labels the two share columns
 * @param {ReturnType<typeof contrast>} rows
 * @returns {string[]} the section's Markdown lines
 */
const contrastSection = (title, [left, right], rows) => [
  `## ${title}`,
  '',
  ...(rows.length
    ? [
        `| Feature | ${left} | ${right} |`,
        '| --- | ---: | ---: |',
        ...rows
          .slice(0, MARKDOWN_ROWS)
          .map(
            (row) => `| ${cell(row.feature)} | ${fixed(row.left, 2)} | ${fixed(row.right, 2)} |`
          ),
      ]
    : ['No difference, or one group is empty.']),
  '',
]

/** @param {number} share @returns {string} the share as a percentage */
const percent = (share) => `${(share * 100).toFixed(2)}%`

/**
 * @param {string} title section heading
 * @param {[string, string]} labels the two groups
 * @param {ReturnType<typeof profileContrast>} rows
 * @returns {string[]} the section's Markdown lines
 */
const profileSection = (title, [left, right], rows) => [
  `## ${title}`,
  '',
  ...(rows.length
    ? [
        `| Function | Lines ${left} / ${right} | Self ${left} | Self ${right} | Total ${left} | Total ${right} | Self ns/op est. ${left} | Self ns/op est. ${right} |`,
        '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |',
        ...rows
          .slice(0, MARKDOWN_ROWS)
          .map((row) =>
            [
              '',
              cell(row.function),
              `${row.linesLeft.join(',') || '-'} / ${row.linesRight.join(',') || '-'}`,
              percent(row.left),
              percent(row.right),
              percent(row.totalLeft),
              percent(row.totalRight),
              fixed(row.selfNsLeft, 0),
              fixed(row.selfNsRight, 0),
              '',
            ]
              .join(' | ')
              .trim()
          ),
      ]
    : ['No difference, or one group is empty.']),
  '',
]

/**
 * @param {object} summary the written summary
 * @returns {string} a short Markdown report: counts, both contrasts and every process
 */
const formatMarkdown = (summary) => {
  const profile = summary.mode === 'profile'
  const section = profile ? profileSection : contrastSection
  const slowFast = profile ? ['slow', 'fast'] : ['Slow share', 'Fast share']
  const bA = profile ? ['B', 'A'] : ['B share', 'A share']
  return [
    `# Decoder diagnostic: ${summary.arm}`,
    '',
    'Diagnostic only; not acceptance evidence.',
    '',
    `A ${summary.trees.A}, B ${summary.trees.B}, Node ${summary.node}, \`${summary.argv.join(' ')}\``,
    '',
    `Mode ${summary.mode}. Slow means ns/op above the A median (${fixed(summary.reference, 1)}) × ${1 + summary.threshold}.`,
    '',
    '| Side | Fast | Slow | Failed |',
    '| --- | ---: | ---: | ---: |',
    ...['A', 'B'].map((side) => {
      const { fast, slow, failed } = summary.counts[side]
      return `| ${side} | ${fast} | ${slow} | ${failed} |`
    }),
    '',
    ...section(
      `Slow versus fast B processes (top ${MARKDOWN_ROWS})`,
      slowFast,
      summary.slowVersusFastB
    ),
    ...section(`B versus A (top ${MARKDOWN_ROWS})`, bA, summary.bVersusA),
    '## Processes',
    '',
    '| Run | Side | ns/op | Ratio | Speed | Inlining budget peak |',
    '| ---: | --- | ---: | ---: | --- | ---: |',
    ...summary.processes.map(
      (p) =>
        `| ${p.run} | ${p.side} | ${fixed(p.nsPerOp, 1)} | ${fixed(p.ratio, 4)} | ${p.speed} | ${fixed(p.budgetPeak, 2)} |`
    ),
    '',
  ].join('\n')
}

/**
 * Parses every log (and, for a profile collection, every CPU profile) of a collection and writes
 * summary.json and summary.md. A profiled process without a readable sample counts as failed.
 * @param {{ out: string, threshold: number }} options
 * @returns {object} the summary
 */
const analyse = ({ out, threshold }) => {
  const { processes, ...record } = JSON.parse(fs.readFileSync(path.join(out, 'runs.json'), 'utf8'))
  const mode = record.mode ?? DEFAULT_MODE
  const parsed = processes.map((entry) => {
    const trace = parseTrace(readTrace(path.join(out, entry.trace)))
    const nsPerOp = entry.status === 0 ? (trace.result?.nsPerOp ?? null) : null
    const parsedEntry = {
      ...entry,
      nsPerOp,
      budgetPeak: Math.max(0, ...trace.budgets.map(({ used, max }) => (max ? used / max : 0))),
      features: features(trace),
      deopts: trace.deopts,
    }
    if (mode !== 'profile') return parsedEntry
    const relative = relativeTo([record.dirs[entry.side], record.dirs.workspace])
    const functions = readProfiles(path.join(out, entry.profile), relative)
    return functions
      ? { ...parsedEntry, functions }
      : { ...parsedEntry, nsPerOp: null, error: entry.error ?? 'no CPU profile sample' }
  })
  const compare = mode === 'profile' ? profileContrast : featureContrast
  const summary = { ...record, mode, ...summarise(parsed, threshold, compare) }
  fs.writeFileSync(path.join(out, 'summary.json'), `${JSON.stringify(summary, null, 2)}\n`)
  fs.writeFileSync(path.join(out, 'summary.md'), formatMarkdown(summary))
  return summary
}

/**
 * @param {string[]} argv the command, then `--name value` pairs
 * @returns {object} validated options of `collect` or `analyse`, with the command as `command`
 * @throws {Error} the usage text for anything it does not accept
 */
const parseArgs = ([command, ...argv]) => {
  const options = {}
  for (let i = 0; i < argv.length; i += 2) {
    const [flag, value] = [argv[i], argv[i + 1]]
    const name = flag?.startsWith('--') ? flag.slice(2) : ''
    if (!OPTIONS[command]?.includes(name) || value === undefined || Object.hasOwn(options, name))
      throw new Error(USAGE)
    options[name] = value
  }
  if (!OPTIONS[command] || !options.out) throw new Error(USAGE)

  if (command === 'analyse') {
    const threshold = Number(options.threshold ?? DEFAULT_THRESHOLD)
    if (!(threshold > 0 && threshold < 1)) throw new Error(USAGE)
    return { command, out: options.out, threshold }
  }

  const runs = Number(options.runs ?? DEFAULT_RUNS)
  const mode = options.mode ?? DEFAULT_MODE
  const arm = options.arm ?? DEFAULT_ARM
  const flags = (options.flags ?? '').split(/\s+/).filter(Boolean)
  if (
    !Number.isInteger(runs) ||
    runs < 1 ||
    runs > 200 ||
    !Object.hasOwn(MODE_FLAGS, mode) ||
    !Object.hasOwn(ARMS, arm) ||
    !options['tree-a'] ||
    !options['tree-b'] ||
    flags.some((flag) => !/^--[\w-]+(=[\w.,:-]+)?$/.test(flag))
  )
    throw new Error(USAGE)
  return {
    command,
    out: options.out,
    mode,
    arm,
    runs,
    flags,
    trees: { A: options['tree-a'], B: options['tree-b'] },
  }
}

/**
 * @param {string[]} argv arguments after the script name
 * @param {(line: string) => void} [log]
 * @returns {number} 0, or 1 for bad arguments or when no process of a side reported ns/op
 */
const main = (argv, log = console.log) => {
  try {
    const options = parseArgs(argv)
    if (options.command === 'collect') {
      const { processes } = collect(options)
      const failed = processes.filter((p) => p.status !== 0).length
      log(`collected ${processes.length} processes, ${failed} failed`)
      return 0
    }
    const summary = analyse(options)
    log(formatMarkdown(summary))
    return ['A', 'B'].every((side) => summary.counts[side].fast + summary.counts[side].slow > 0)
      ? 0
      : 1
  } catch (error) {
    log(error.message)
    return 1
  }
}

if (require.main === module) process.exitCode = main(process.argv.slice(2))

module.exports = {
  MODE_FLAGS,
  TRACE_FLAGS,
  analyse,
  classify,
  collect,
  contrast,
  features,
  formatMarkdown,
  main,
  parseArgs,
  parseTrace,
  readProfiles,
  relativeTo,
  summarise,
}
