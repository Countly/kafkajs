#!/usr/bin/env node
'use strict'

/**
 * Coverage verdict of the exit gate's `coverage-frozen` check.
 *
 * The check passes when every test passed and Jest met the coverage thresholds. While the
 * temporary ratchet is switched on (`COVERAGE_RATCHET_UNTIL_GREEN=1`), a run that misses a
 * threshold still passes when no judged file has a higher uncovered count (statements, branches,
 * functions, lines) than the same run on the base commit, and no `src/` line the change adds or
 * edits is uncovered. The judged files are the covered files the change touches, plus the `src/`
 * files a changed spec requires directly; every covered file when the change deletes a spec or
 * adds a skip to one. Rises in other files and in the threshold keys are listed as not judged and
 * do not fail the check. A missing base measurement fails the check.
 *
 * Usage: node scripts/ci/coverageRatchet.js --report <jest-json> --run-outcome <success|failure>
 *   [--base-dir <dir of downloaded base artifacts>] [--base-commit <sha>]
 */

const fs = require('fs')
const path = require('path')
const { execFileSync } = require('child_process')
const { parseArgs } = require('util')

const ROOT = path.resolve(__dirname, '..', '..')
const MEASURE_FILE = 'coverage-ratchet.json'
/** Jest checks the metrics in this order. */
const METRICS = ['statements', 'branches', 'lines', 'functions']
/** A Jest skip of a test or suite, on one source line. */
const SKIP = /\b(?:xit|xtest|xdescribe)\b|\b(?:it|test|describe)\.skip\b/
/** A plain `require` of a relative path. */
const REQUIRE = /\brequire\(\s*(['"])(\.{1,2}\/[^'"]+)\1\s*\)/g

/**
 * @typedef {{total: number, covered: number}} Count
 * @typedef {{statements: Count, branches: Count, lines: Count, functions: Count}} FileCounts
 * @typedef {FileCounts & {missing: boolean}} KeyCounts
 * @typedef {{commit: string, testsPassed: boolean, files: Object<string, FileCounts>}} Measure
 * @typedef {{status: string, path: string, from?: string}} Change one `git diff --name-status`
 *   entry: its status letter, new path, and old path for a rename or copy
 * @typedef {{files: Set<string>, reasons: string[]}} Judged files the ratchet judges, and why
 *   every file is judged when it is
 */

/**
 * Makes a path repo-relative with forward slashes.
 * @param {string} file absolute or relative path
 * @param {string} root repo root
 * @returns {string}
 */
const relativeTo = (file, root) =>
  (path.isAbsolute(file) ? path.relative(root, file) : path.normalize(file))
    .split(path.sep)
    .join('/')

/**
 * Reads the per-file counts of a Jest `json-summary` report.
 * @param {object} summary parsed `coverage-summary.json`, keyed by absolute file path
 * @param {string} [root] repo root the paths are made relative to
 * @returns {Object<string, FileCounts>} counts keyed by repo-relative path
 */
const filesFromSummary = (summary, root = ROOT) =>
  Object.fromEntries(
    Object.entries(summary)
      .filter(([file]) => file !== 'total')
      .map(([file, counts]) => [
        relativeTo(file, root),
        Object.fromEntries(
          METRICS.map((metric) => [
            metric,
            { total: counts[metric].total, covered: counts[metric].covered },
          ])
        ),
      ])
  )

/**
 * Turns a path threshold key into the prefix Jest matches files against: Jest resolves the key
 * and keeps a trailing slash, then tests `file.indexOf(prefix) === 0`.
 * @param {string} key threshold key other than `global`
 * @returns {string} repo-relative prefix
 * @throws {Error} for a glob key, which this check does not evaluate
 */
const prefixOf = (key) => {
  if (/[*?[\]{}]/.test(key))
    throw new Error(`Glob coverage threshold keys are not supported: ${key}`)
  const resolved = path.posix.normalize(key).replace(/\/+$/, '')
  if (resolved === '.') return ''
  return key.endsWith('/') ? `${resolved}/` : resolved
}

/** @returns {KeyCounts} empty counts */
const emptyCounts = () => ({
  ...Object.fromEntries(METRICS.map((metric) => [metric, { total: 0, covered: 0 }])),
  missing: false,
})

/**
 * Sums file counts per threshold key the way Jest groups files: a file under one or more path
 * keys counts in each of them and not in `global`; `global` takes every other file, or every file
 * when no file is left for it. A path key that matches no file is marked `missing`.
 * @param {Object<string, FileCounts>} files counts keyed by repo-relative path
 * @param {Object<string, object>} thresholds Jest `coverageThreshold`
 * @returns {Object<string, KeyCounts>} counts keyed by threshold key
 */
const groupCounts = (files, thresholds) => {
  const keys = Object.keys(thresholds)
  const prefixes = keys.filter((key) => key !== 'global').map((key) => [key, prefixOf(key)])
  const members = Object.fromEntries(keys.map((key) => [key, []]))
  for (const file of Object.keys(files)) {
    const matched = prefixes.filter(([, prefix]) => file.startsWith(prefix))
    for (const [key] of matched) members[key].push(file)
    if (!matched.length && members.global) members.global.push(file)
  }
  if (members.global && !members.global.length) members.global = Object.keys(files)
  return Object.fromEntries(
    keys.map((key) => {
      const counts = emptyCounts()
      counts.missing = key !== 'global' && !members[key].length
      for (const file of members[key])
        for (const metric of METRICS) {
          counts[metric].total += files[file][metric].total
          counts[metric].covered += files[file][metric].covered
        }
      return [key, counts]
    })
  )
}

/**
 * Istanbul's percentage, which Jest compares with a positive threshold.
 * @param {Count} count
 * @returns {number}
 */
const percent = ({ total, covered }) =>
  total > 0 ? Math.floor(((1000 * 100 * covered) / total + 5) / 10) / 100 : 100

/**
 * Applies Jest's threshold rule to grouped counts: a negative threshold is the largest allowed
 * uncovered count, a positive one the lowest allowed percentage.
 * @param {Object<string, KeyCounts>} counts from {@link groupCounts}
 * @param {Object<string, object>} thresholds Jest `coverageThreshold`
 * @returns {string[]} one line per unmet threshold or missing key
 */
const thresholdFailures = (counts, thresholds) =>
  Object.entries(thresholds).flatMap(([key, limits]) => {
    if (counts[key].missing) return [`${key}: no coverage data`]
    return METRICS.filter((metric) => limits[metric] !== undefined).flatMap((metric) => {
      const limit = limits[metric]
      const count = counts[key][metric]
      if (limit < 0)
        return count.total - count.covered > -limit
          ? [`${key} ${metric}: ${count.total - count.covered} uncovered, at most ${-limit}`]
          : []
      return percent(count) < limit ? [`${key} ${metric}: ${percent(count)}% < ${limit}%`] : []
    })
  })

/**
 * Reads the lines a change adds or edits from `git diff --unified=0 --src-prefix=a/ --dst-prefix=b/`
 * output. A deleted file has no new side and is skipped. A new-side header that is neither
 * `/dev/null` nor `b/<path>` (a quoted path, or a diff made without the prefixes) is reported, never
 * skipped, so the changed lines of that file cannot go unchecked.
 * @param {string} diff unified diff with no context lines
 * @returns {{lines: Map<string, Set<number>>, unreadable: string[]}} new-side line numbers keyed by
 *   repo-relative path, and the header lines that could not be read
 */
const changedLines = (diff) => {
  const lines = new Map()
  const unreadable = []
  let file = null
  let header = false
  for (const line of diff.split('\n')) {
    if (line.startsWith('diff --git ')) {
      header = true
      file = null
      continue
    }
    if (header && line.startsWith('+++ ')) {
      const target = line.slice('+++ '.length).replace(/\t.*$/, '')
      file = target.startsWith('b/') ? target.slice('b/'.length) : null
      if (file === null && target !== '/dev/null') unreadable.push(line)
      continue
    }
    const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/.exec(line)
    if (!hunk) continue
    header = false
    if (file === null) continue
    const start = Number(hunk[1])
    const length = hunk[2] === undefined ? 1 : Number(hunk[2])
    if (!lines.has(file)) lines.set(file, new Set())
    for (let at = start; at < start + length; at++) lines.get(file).add(at)
  }
  return { lines, unreadable }
}

/**
 * Reads `git diff --name-status -z` output.
 * @param {string} text NUL-separated fields
 * @returns {Change[]}
 */
const changedPaths = (text) => {
  const fields = text.split('\0')
  const changes = []
  for (let at = 0; at < fields.length && fields[at]; ) {
    const status = fields[at][0]
    if (status === 'R' || status === 'C') {
      changes.push({ status, from: fields[at + 1], path: fields[at + 2] })
      at += 3
    } else {
      changes.push({ status, path: fields[at + 1] })
      at += 2
    }
  }
  return changes
}

/**
 * Builds the spec-file test from Jest's `testRegex`, applied to the path as if it were absolute.
 * @param {string|string[]} testRegex Jest `testRegex`
 * @returns {(file: string) => boolean} tells whether a repo-relative path is a spec
 * @throws {Error} when no `testRegex` is set
 */
const specMatcher = (testRegex) => {
  const patterns = [].concat(testRegex ?? []).map((pattern) => new RegExp(pattern))
  if (!patterns.length) throw new Error('jest.config.js sets no testRegex: specs cannot be found')
  return (file) => patterns.some((pattern) => pattern.test(`/${file}`))
}

/**
 * Finds the covered files a spec requires directly through a relative `require('...')`, as Node
 * resolves it: the path, then `.js`, then `index.js`. Requires of requires are not followed.
 * @param {string} spec repo-relative spec path
 * @param {string} text spec source
 * @param {Set<string>} known covered repo-relative paths
 * @returns {string[]}
 */
const requiredSources = (spec, text, known) =>
  [...text.matchAll(REQUIRE)].flatMap(([, , request]) => {
    const target = path.posix.join(path.posix.dirname(spec), request)
    const hit = [target, `${target}.js`, `${target}/index.js`].find((file) => known.has(file))
    return hit ? [hit] : []
  })

/**
 * Picks the files the ratchet judges: the covered files the change touches and those a changed
 * spec requires. A deleted spec (or one renamed so it is no longer a spec), a skip added to a
 * spec, or a spec that cannot be read makes every covered file judged.
 * @param {object} input
 * @param {Change[]} input.changes the change's files from {@link changedPaths}
 * @param {Map<string, Set<number>>} input.addedLines lines the change adds or edits, by path
 * @param {Object<string, FileCounts>} input.files this run's counts by file
 * @param {(file: string) => boolean} input.isSpec from {@link specMatcher}
 * @param {(file: string) => string|null} input.readSpec reads a spec, null when it cannot
 * @returns {Judged}
 */
const judgedFiles = ({ changes, addedLines, files, isSpec, readSpec }) => {
  const known = new Set(Object.keys(files))
  const judged = new Set()
  const reasons = []
  for (const { status, path: file, from } of changes) {
    if (status !== 'D' && known.has(file)) judged.add(file)
    if (status !== 'D' && isSpec(file)) {
      const text = readSpec(file)
      if (text === null) {
        reasons.push(`${file} cannot be read`)
        continue
      }
      const lines = text.split('\n')
      if ([...(addedLines.get(file) ?? [])].some((at) => SKIP.test(lines[at - 1] ?? '')))
        reasons.push(`${file} adds a skip`)
      for (const source of requiredSources(file, text, known)) judged.add(source)
    } else if ((status === 'D' || status === 'R') && isSpec(from ?? file))
      reasons.push(`${from ?? file} is deleted`)
  }
  return reasons.length ? { files: known, reasons } : { files: judged, reasons }
}

/**
 * Reads the executable lines no test ran from an lcov report.
 * @param {string} lcov `lcov.info` text
 * @param {string} [root] repo root the `SF:` paths are made relative to
 * @returns {Map<string, Set<number>>} uncovered line numbers keyed by repo-relative path
 */
const uncoveredLines = (lcov, root = ROOT) => {
  const uncovered = new Map()
  let file = null
  for (const line of lcov.split('\n')) {
    if (line.startsWith('SF:')) {
      file = relativeTo(line.slice(3).trim(), root)
      uncovered.set(file, new Set())
    } else if (line.startsWith('DA:') && file !== null) {
      const [number, hits] = line.slice(3).split(',')
      if (Number(hits) === 0) uncovered.get(file).add(Number(number))
    } else if (line.startsWith('end_of_record')) file = null
  }
  return uncovered
}

/**
 * Tells whether a Jest `--json` report ran tests and none of them or their suites failed.
 * @param {object|null} report parsed report, or null when there is none
 * @returns {boolean}
 */
const testsPassed = (report) =>
  Boolean(report) &&
  report.numTotalTests > 0 &&
  report.numFailedTests === 0 &&
  report.numFailedTestSuites === 0 &&
  report.numRuntimeErrorTestSuites === 0

/**
 * Picks the base measurement: the newest one taken on the base commit whose tests all passed.
 * @param {{runId: number, measure: Measure}[]} candidates measurements from base runs
 * @param {string} commit base commit
 * @returns {Measure|null}
 */
const pickBase = (candidates, commit) =>
  candidates
    .filter(({ measure }) => measure?.commit === commit && measure.testsPassed && measure.files)
    .sort((a, b) => b.runId - a.runId)[0]?.measure ?? null

/**
 * Decides the check.
 * @param {object} input
 * @param {boolean} input.testsPassed every test passed
 * @param {boolean} input.runPassed Jest exited 0, so it met every threshold
 * @param {Object<string, object>} input.thresholds Jest `coverageThreshold`
 * @param {Object<string, FileCounts>} input.files this run's counts by file
 * @param {boolean} input.ratchet the temporary ratchet is switched on
 * @param {Measure|null} [input.base] base measurement
 * @param {string|null} [input.baseCommit] base commit
 * @param {Map<string, Set<number>>} [input.changed] lines the change adds or edits
 * @param {string[]} [input.unreadable] diff header lines whose file could not be read
 * @param {Map<string, Set<number>>|null} [input.uncovered] lines this run left uncovered; null
 *   when there is no lcov report
 * @param {Judged} [input.judged] files the ratchet judges, from {@link judgedFiles}; a judged file
 *   missing from the base counts as zero uncovered there
 * @returns {{ok: boolean, decidedBy: 'thresholds'|'ratchet'|null, problems: string[],
 *   thresholdFailures: string[], notJudged: string[], judged: {count: number, reasons: string[]},
 *   rows: {key: string, metric: string, uncovered: number, base: number|null}[]}}
 */
const judge = ({
  testsPassed: passed,
  runPassed,
  thresholds,
  files,
  ratchet,
  base = null,
  baseCommit = null,
  changed = new Map(),
  unreadable = [],
  uncovered = new Map(),
  judged = { files: new Set(), reasons: [] },
}) => {
  const current = groupCounts(files, thresholds)
  const before = base ? groupCounts(base.files, thresholds) : null
  const uncoveredOf = (counts, key, metric) =>
    counts[key].missing ? null : counts[key][metric].total - counts[key][metric].covered
  const rows = Object.keys(thresholds).flatMap((key) =>
    METRICS.map((metric) => ({
      key,
      metric,
      uncovered: uncoveredOf(current, key, metric),
      base: before ? uncoveredOf(before, key, metric) : null,
    }))
  )
  const failures = thresholdFailures(current, thresholds)
  const verdict = (decidedBy, problems, notJudged = []) => ({
    ok: problems.length === 0,
    decidedBy,
    problems,
    thresholdFailures: failures,
    notJudged,
    judged: { count: judged.files.size, reasons: judged.reasons },
    rows,
  })

  if (!passed) return verdict(null, ['the tests did not all run and pass'])
  if (runPassed) return verdict('thresholds', [])
  if (!failures.length)
    return verdict(null, [
      'Jest failed, yet every coverage threshold is met: not a coverage failure',
    ])
  if (!ratchet) return verdict('thresholds', failures)
  if (!base)
    return verdict('ratchet', [
      `no coverage-frozen measurement with passing tests on the base commit ${baseCommit || '(unknown)'}; run coverage-frozen on it`,
    ])

  const notJudged = rows.flatMap(({ key, metric, uncovered: now, base: then }) => {
    if (now === null || then === null) return [`${key} ${metric}: no coverage data to compare`]
    return now > then ? [`${key} ${metric}: ${now} uncovered, base ${then}`] : []
  })
  const problems = []
  const missed = (count) => count.total - count.covered
  for (const file of Object.keys(files).sort())
    for (const metric of METRICS) {
      const now = missed(files[file][metric])
      const then = base.files[file] ? missed(base.files[file][metric]) : 0
      if (now > then)
        (judged.files.has(file) ? problems : notJudged).push(
          `${file} ${metric}: ${now} uncovered, base ${then}`
        )
    }
  for (const line of unreadable)
    problems.push(
      `cannot read the diff file header ${JSON.stringify(line)}: its changed lines cannot be checked`
    )
  if (uncovered === null) problems.push('no lcov report: the changed lines cannot be checked')
  for (const [file, lines] of uncovered === null ? [] : changed) {
    const missed = uncovered.get(file)
    if (!missed) continue
    for (const line of [...lines].sort((a, b) => a - b))
      if (missed.has(line)) problems.push(`${file}:${line} is changed and not covered`)
  }
  return verdict('ratchet', [...new Set(problems)], notJudged)
}

/**
 * Reads the base measurements under a directory of downloaded artifacts, one subdirectory per
 * run id.
 * @param {string} dir download directory
 * @returns {{runId: number, measure: Measure}[]}
 */
const readCandidates = (dir) => {
  if (!dir || !fs.existsSync(dir)) return []
  return fs
    .readdirSync(dir, { recursive: true })
    .filter((file) => path.basename(file) === MEASURE_FILE)
    .flatMap((file) => {
      try {
        const measure = JSON.parse(fs.readFileSync(path.join(dir, file), 'utf8'))
        return [{ runId: Number(file.split(path.sep)[0]) || 0, measure }]
      } catch {
        return []
      }
    })
}

/**
 * @param {string} file path
 * @returns {string|null} its text, or null when it cannot be read
 */
const readText = (file) => {
  try {
    return fs.readFileSync(file, 'utf8')
  } catch {
    return null
  }
}

/**
 * Formats the verdict for the log and the job summary.
 * @param {ReturnType<typeof judge>} verdict
 * @returns {string} Markdown
 */
const format = (verdict) =>
  [
    `Coverage verdict: ${verdict.ok ? 'PASS' : 'FAIL'}, decided by ${verdict.decidedBy || 'neither'}`,
    '',
    '| Key | Metric | Uncovered | Base uncovered |',
    '| --- | --- | --- | --- |',
    ...verdict.rows.map(
      ({ key, metric, uncovered, base }) =>
        `| ${key} | ${metric} | ${uncovered ?? 'n/a'} | ${base ?? 'n/a'} |`
    ),
    '',
    ...verdict.thresholdFailures.map((line) => `- threshold: ${line}`),
    ...verdict.problems.map((line) => `- problem: ${line}`),
    ...(verdict.decidedBy === 'ratchet'
      ? [
          '',
          `Judged files: ${verdict.judged.count}`,
          ...verdict.judged.reasons.map((reason) => `- every file is judged: ${reason}`),
          '',
          'Not judged (does not block):',
          ...(verdict.notJudged.length ? verdict.notJudged.map((line) => `- ${line}`) : ['- none']),
        ]
      : []),
  ].join('\n')

/**
 * Runs the check from the command line and writes this run's measurement next to the coverage
 * reports, where later runs find it as their base.
 * The measurement is written before the verdict, so a run that cannot be judged still serves as
 * a base.
 * @param {string[]} argv arguments after the script name
 * @param {NodeJS.ProcessEnv} [env] environment
 * @param {string} [root] repo root holding `jest.config.js` and `coverage/`
 * @returns {number} exit code: 0 pass, 1 anything else
 */
const run = (argv, env = process.env, root = ROOT) => {
  const { values } = parseArgs({
    args: argv,
    options: {
      report: { type: 'string' },
      'run-outcome': { type: 'string' },
      'base-dir': { type: 'string' },
      'base-commit': { type: 'string' },
    },
  })
  const summaryText = readText(path.join(root, 'coverage', 'coverage-summary.json'))
  if (summaryText === null) {
    console.error('Coverage verdict: FAIL, coverage/coverage-summary.json is missing')
    return 1
  }
  const reportText = values.report ? readText(values.report) : null
  const report = reportText === null ? null : JSON.parse(reportText)
  const config = require(path.join(root, 'jest.config.js'))
  const thresholds = config.coverageThreshold
  const ratchet = env.COVERAGE_RATCHET_UNTIL_GREEN === '1'
  const baseCommit = values['base-commit'] || null
  const git = (...args) =>
    execFileSync('git', args, { cwd: root, encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 })
  const out = path.join(root, 'coverage', MEASURE_FILE)

  const files = filesFromSummary(JSON.parse(summaryText), root)
  const passed = testsPassed(report)
  const measure = { commit: git('rev-parse', 'HEAD').trim(), testsPassed: passed, files }
  fs.writeFileSync(out, JSON.stringify(measure))

  const input = {
    testsPassed: passed,
    runPassed: values['run-outcome'] === 'success',
    thresholds,
    files,
    ratchet,
    baseCommit,
  }
  if (ratchet && baseCommit) {
    input.base = pickBase(readCandidates(values['base-dir']), baseCommit)
    const changes = changedPaths(
      git('diff', '--name-status', '-z', '--no-ext-diff', '--find-renames', baseCommit, 'HEAD')
    )
    const isSpec = specMatcher(config.testRegex)
    const specs = changes.filter(({ status, path: file }) => status !== 'D' && isSpec(file))
    const { lines, unreadable } = changedLines(
      git(
        'diff',
        '--unified=0',
        '--no-color',
        '--no-ext-diff',
        '--find-renames',
        '--src-prefix=a/',
        '--dst-prefix=b/',
        baseCommit,
        'HEAD',
        '--',
        'src/',
        ...specs.map(({ path: file }) => `:(literal)${file}`)
      )
    )
    input.changed = lines
    input.unreadable = unreadable
    input.judged = judgedFiles({
      changes,
      addedLines: lines,
      files,
      isSpec,
      readSpec: (file) => readText(path.join(root, file)),
    })
    const lcov = readText(path.join(root, 'coverage', 'lcov.info'))
    input.uncovered = lcov === null ? null : uncoveredLines(lcov, root)
  }
  const verdict = judge(input)
  fs.writeFileSync(out, JSON.stringify({ ...measure, baseCommit, verdict }))
  const text = format(verdict)
  console.log(text)
  if (env.GITHUB_STEP_SUMMARY) fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `${text}\n`)
  return verdict.ok ? 0 : 1
}

module.exports = {
  filesFromSummary,
  groupCounts,
  thresholdFailures,
  changedLines,
  changedPaths,
  specMatcher,
  judgedFiles,
  uncoveredLines,
  testsPassed,
  pickBase,
  readCandidates,
  judge,
  run,
}

if (require.main === module) process.exitCode = run(process.argv.slice(2))
