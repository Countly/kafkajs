/**
 * V8 optimisation diagnostic for one `arrayDecode.js` arm. Diagnostic only: it gates nothing and
 * its output is never acceptance evidence.
 *
 * `collect` runs the arm `--runs` times in a baseline tree (A) and a candidate tree (B), each run in
 * its own process, alternating AB and BA, under --trace-opt --trace-deopt --trace-turbo-inlining
 * plus any `--flags`, and keeps each process's output as its trace. `analyse` reads the traces,
 * calls a process slow when its ns/op exceeds the median of A by more than `--threshold`, and ranks
 * trace features (optimised functions, aborted optimisations, deoptimisations with reasons,
 * inlining decisions) by how much more often they occur in slow than in fast B processes, and in
 * B than in A.
 *
 * Usage: node scripts/benchmarks/diagnostics/decoderTrace.js collect --tree-a <dir> --tree-b <dir>
 *          --out <dir> [--arm readUVarIntArrayAsync] [--runs 20] [--flags "<extra V8 flags>"]
 *        node scripts/benchmarks/diagnostics/decoderTrace.js analyse --out <dir> [--threshold 0.035]
 * `collect` writes <out>/runs.json and <out>/traces/<run>-<side>.log; `analyse` also reads
 * gzipped traces (<file>.gz) and writes <out>/summary.json and <out>/summary.md.
 */
const fs = require('fs')
const path = require('path')
const zlib = require('zlib')
const { execFileSync, spawnSync } = require('child_process')
const { ARMS } = require('../arrayDecode')
const { WORK_MULTIPLIERS } = require('../compareDecoderBounds')

const TRACE_FLAGS = ['--trace-opt', '--trace-deopt', '--trace-turbo-inlining']
const BENCHMARK = 'scripts/benchmarks/arrayDecode.js'
const PROCESS_TIMEOUT_MS = 10 * 60 * 1000
const DEFAULT_ARM = 'readUVarIntArrayAsync'
const DEFAULT_RUNS = 20
const DEFAULT_THRESHOLD = 0.035
const MARKDOWN_ROWS = 30
const USAGE =
  'usage: decoderTrace.js collect --tree-a <dir> --tree-b <dir> --out <dir> [--arm <name>] [--runs <n>] [--flags "<v8 flags>"]\n' +
  '       decoderTrace.js analyse --out <dir> [--threshold <fraction>]'
const OPTIONS = {
  collect: ['tree-a', 'tree-b', 'out', 'arm', 'runs', 'flags'],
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
 * @param {object[]} processes parsed processes with `side`, `nsPerOp` and `features`
 * @param {number} threshold see `classify`
 * @returns {object} counts per side and speed, both contrasts and every classified process
 */
const summarise = (processes, threshold) => {
  const { reference, processes: classified } = classify(processes, threshold)
  const pick = (side, speeds) =>
    classified.filter((p) => p.side === side && speeds.includes(p.speed)).map((p) => p.features)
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
    slowVersusFastB: contrast(pick('B', ['slow']), pick('B', ['fast'])),
    bVersusA: contrast(pick('B', ['fast', 'slow']), pick('A', ['fast', 'slow'])),
    processes: classified,
  }
}

/** @param {string} file @returns {string} the trace text, from `<file>.gz` when only that exists */
const readTrace = (file) => {
  if (fs.existsSync(file)) return fs.readFileSync(file, 'utf8')
  if (fs.existsSync(`${file}.gz`)) return zlib.gunzipSync(fs.readFileSync(`${file}.gz`)).toString()
  return ''
}

/** @param {string} dir @returns {string} the commit checked out in a tree */
const gitHead = (dir) => execFileSync('git', ['rev-parse', 'HEAD'], { cwd: dir }).toString().trim()

/**
 * Runs the arm in separate processes, AB then BA alternately, each writing its whole output to
 * its own trace file. A failed process stays in the record with its status.
 * @param {object} options
 * @param {{ A: string, B: string }} options.trees baseline and candidate tree directories
 * @param {string} options.arm an `arrayDecode.js` arm
 * @param {number} options.runs processes per tree
 * @param {string[]} options.flags extra V8 flags
 * @param {string} options.out output directory
 * @param {object} [deps]
 * @param {Function} [deps.spawn] `spawnSync`-compatible process runner
 * @param {(dir: string) => string} [deps.head] the commit of a tree
 * @returns {object} the record written to <out>/runs.json
 */
const collect = ({ trees, arm, runs, flags, out }, { spawn = spawnSync, head = gitHead } = {}) => {
  fs.mkdirSync(path.join(out, 'traces'), { recursive: true })
  const workMultiplier = String(WORK_MULTIPLIERS[`array-decode:${arm}`] ?? 1)
  const argv = [
    ...TRACE_FLAGS,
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
      const fd = fs.openSync(path.join(out, trace), 'w')
      try {
        const { status, signal, error } = spawn(process.execPath, argv, {
          cwd: trees[side],
          stdio: ['ignore', fd, fd],
          timeout: PROCESS_TIMEOUT_MS,
        })
        processes.push({ run, side, trace, status, signal, ...(error && { error: error.message }) })
      } finally {
        fs.closeSync(fd)
      }
    }
  }
  const record = {
    arm,
    runs,
    node: process.version,
    argv,
    trees: { A: head(trees.A), B: head(trees.B) },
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

/**
 * @param {object} summary the written summary
 * @returns {string} a short Markdown report: counts, both contrasts and every process
 */
const formatMarkdown = (summary) =>
  [
    `# Decoder diagnostic: ${summary.arm}`,
    '',
    'Diagnostic only; not acceptance evidence.',
    '',
    `A ${summary.trees.A}, B ${summary.trees.B}, Node ${summary.node}, \`${summary.argv.join(' ')}\``,
    '',
    `Slow means ns/op above the A median (${fixed(summary.reference, 1)}) × ${1 + summary.threshold}.`,
    '',
    '| Side | Fast | Slow | Failed |',
    '| --- | ---: | ---: | ---: |',
    ...['A', 'B'].map((side) => {
      const { fast, slow, failed } = summary.counts[side]
      return `| ${side} | ${fast} | ${slow} | ${failed} |`
    }),
    '',
    ...contrastSection(
      `Slow versus fast B processes (top ${MARKDOWN_ROWS})`,
      ['Slow share', 'Fast share'],
      summary.slowVersusFastB
    ),
    ...contrastSection(
      `B versus A (top ${MARKDOWN_ROWS})`,
      ['B share', 'A share'],
      summary.bVersusA
    ),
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

/**
 * Parses every trace of a collection and writes summary.json and summary.md.
 * @param {{ out: string, threshold: number }} options
 * @returns {object} the summary
 */
const analyse = ({ out, threshold }) => {
  const { processes, ...record } = JSON.parse(fs.readFileSync(path.join(out, 'runs.json'), 'utf8'))
  const parsed = processes.map((entry) => {
    const trace = parseTrace(readTrace(path.join(out, entry.trace)))
    return {
      ...entry,
      nsPerOp: entry.status === 0 ? (trace.result?.nsPerOp ?? null) : null,
      budgetPeak: Math.max(0, ...trace.budgets.map(({ used, max }) => (max ? used / max : 0))),
      features: features(trace),
      deopts: trace.deopts,
    }
  })
  const summary = { ...record, ...summarise(parsed, threshold) }
  fs.writeFileSync(path.join(out, 'summary.json'), `${JSON.stringify(summary, null, 2)}\n`)
  fs.writeFileSync(path.join(out, 'summary.md'), formatMarkdown(summary))
  return summary
}

/**
 * @param {string[]} argv the mode, then `--name value` pairs
 * @returns {object} validated options of `collect` or `analyse`
 * @throws {Error} the usage text for anything it does not accept
 */
const parseArgs = ([mode, ...argv]) => {
  const options = {}
  for (let i = 0; i < argv.length; i += 2) {
    const [flag, value] = [argv[i], argv[i + 1]]
    const name = flag?.startsWith('--') ? flag.slice(2) : ''
    if (!OPTIONS[mode]?.includes(name) || value === undefined || Object.hasOwn(options, name))
      throw new Error(USAGE)
    options[name] = value
  }
  if (!OPTIONS[mode] || !options.out) throw new Error(USAGE)

  if (mode === 'analyse') {
    const threshold = Number(options.threshold ?? DEFAULT_THRESHOLD)
    if (!(threshold > 0 && threshold < 1)) throw new Error(USAGE)
    return { mode, out: options.out, threshold }
  }

  const runs = Number(options.runs ?? DEFAULT_RUNS)
  const arm = options.arm ?? DEFAULT_ARM
  const flags = (options.flags ?? '').split(/\s+/).filter(Boolean)
  if (
    !Number.isInteger(runs) ||
    runs < 1 ||
    runs > 200 ||
    !Object.hasOwn(ARMS, arm) ||
    !options['tree-a'] ||
    !options['tree-b'] ||
    flags.some((flag) => !/^--[\w-]+(=[\w.,:-]+)?$/.test(flag))
  )
    throw new Error(USAGE)
  return {
    mode,
    out: options.out,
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
    if (options.mode === 'collect') {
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
  summarise,
}
