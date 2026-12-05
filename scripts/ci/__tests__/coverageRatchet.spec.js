const fs = require('fs')
const os = require('os')
const path = require('path')
const { execFileSync } = require('child_process')
const {
  filesFromSummary,
  groupCounts,
  thresholdFailures,
  changedLines,
  uncoveredLines,
  testsPassed,
  pickBase,
  judge,
  run,
} = require('../coverageRatchet')

/**
 * @param {number} total
 * @param {number} covered
 * @returns {object} per-file counts with the same numbers for every metric
 */
const counts = (total, covered) => ({
  statements: { total, covered },
  branches: { total, covered },
  lines: { total, covered },
  functions: { total, covered },
})

const THRESHOLDS = {
  global: { statements: 100, branches: 100, lines: 100, functions: 100 },
  './src/inner/': { statements: 100, branches: 100, lines: 100, functions: 100 },
}

const PASSED_REPORT = {
  numTotalTests: 3,
  numFailedTests: 0,
  numFailedTestSuites: 0,
  numRuntimeErrorTestSuites: 0,
}

/**
 * @param {object} overrides judge input fields to replace
 * @returns {object} a ratchet input whose base matches this run exactly
 */
const ratchetInput = (overrides = {}) => {
  const files = { 'src/a.js': counts(10, 9), 'src/inner/b.js': counts(10, 8) }
  return {
    testsPassed: true,
    runPassed: false,
    thresholds: THRESHOLDS,
    files,
    ratchet: true,
    base: { commit: 'base', testsPassed: true, files },
    baseCommit: 'base',
    changed: new Map(),
    uncovered: new Map(),
    ...overrides,
  }
}

describe('scripts > ci > coverageRatchet', () => {
  describe('groupCounts', () => {
    test('a file under a path key counts in that key and not in global', () => {
      const grouped = groupCounts(
        { 'src/a.js': counts(10, 9), 'src/inner/b.js': counts(4, 1) },
        THRESHOLDS
      )
      expect(grouped.global.lines).toEqual({ total: 10, covered: 9 })
      expect(grouped['./src/inner/'].lines).toEqual({ total: 4, covered: 1 })
    })

    test('global takes every file when path keys hold them all', () => {
      const grouped = groupCounts({ 'src/inner/b.js': counts(4, 1) }, THRESHOLDS)
      expect(grouped.global.branches).toEqual({ total: 4, covered: 1 })
    })

    test('a key with a trailing slash matches a directory only, one without matches any name prefix', () => {
      const files = { 'src/innerX.js': counts(2, 1) }
      expect(groupCounts(files, { './src/inner/': {} })['./src/inner/'].missing).toBe(true)
      expect(groupCounts(files, { './src/inner': {} })['./src/inner'].functions).toEqual({
        total: 2,
        covered: 1,
      })
    })

    test('a file under two path keys counts in both', () => {
      const grouped = groupCounts(
        { 'src/inner/b.js': counts(3, 2) },
        {
          './src/': {},
          './src/inner/': {},
        }
      )
      expect(grouped['./src/'].lines).toEqual({ total: 3, covered: 2 })
      expect(grouped['./src/inner/'].lines).toEqual({ total: 3, covered: 2 })
    })

    test('a glob key is refused rather than evaluated differently from Jest', () => {
      expect(() => groupCounts({}, { './src/**/*.js': {} })).toThrow(/Glob/)
    })
  })

  describe('thresholdFailures', () => {
    test('applies the percentage rule with Istanbul rounding and the negative uncovered-count rule', () => {
      const grouped = groupCounts({ 'src/a.js': counts(1000, 989) }, { global: {} })
      expect(thresholdFailures(grouped, { global: { lines: 98.9 } })).toEqual([])
      expect(thresholdFailures(grouped, { global: { lines: 99 } })).toEqual([
        'global lines: 98.9% < 99%',
      ])
      expect(thresholdFailures(grouped, { global: { branches: -11 } })).toEqual([])
      expect(thresholdFailures(grouped, { global: { branches: -10 } })).toEqual([
        'global branches: 11 uncovered, at most 10',
      ])
    })

    test('reports a path key with no files', () => {
      const thresholds = { './src/none/': { lines: 1 } }
      expect(
        thresholdFailures(groupCounts({ 'src/a.js': counts(1, 1) }, thresholds), thresholds)
      ).toEqual(['./src/none/: no coverage data'])
    })
  })

  describe('changedLines', () => {
    test('reads added and edited lines, ignores deletions and removed files', () => {
      const diff = [
        'diff --git a/src/a.js b/src/a.js',
        '--- a/src/a.js',
        '+++ b/src/a.js',
        '@@ -3,0 +4,2 @@',
        '+one',
        '+++ two',
        '@@ -10 +12 @@',
        '-old',
        '+new',
        '@@ -20,2 +21,0 @@',
        '-gone',
        '-gone',
        'diff --git a/src/b.js b/src/b.js',
        '--- a/src/b.js',
        '+++ /dev/null',
        '@@ -1,2 +0,0 @@',
        '-x',
        '-y',
      ].join('\n')
      expect(changedLines(diff)).toEqual(new Map([['src/a.js', new Set([4, 5, 12])]]))
    })
  })

  describe('uncoveredLines', () => {
    test('keeps the executable lines with zero hits, by repo-relative path', () => {
      const lcov = [
        'SF:/repo/src/a.js',
        'DA:1,3',
        'DA:2,0',
        'DA:5,0',
        'end_of_record',
        'SF:src/b.js',
        'DA:1,1',
        'end_of_record',
      ].join('\n')
      expect(uncoveredLines(lcov, '/repo')).toEqual(
        new Map([
          ['src/a.js', new Set([2, 5])],
          ['src/b.js', new Set()],
        ])
      )
    })
  })

  describe('filesFromSummary', () => {
    test('drops the total row and makes paths repo-relative', () => {
      const summary = {
        total: counts(1, 1),
        '/repo/src/a.js': { ...counts(4, 3), lines: { total: 4, covered: 3, skipped: 0, pct: 75 } },
      }
      expect(filesFromSummary(summary, '/repo')).toEqual({ 'src/a.js': counts(4, 3) })
    })
  })

  describe('testsPassed', () => {
    test('needs tests to have run and no failed test, suite or runtime error', () => {
      expect(testsPassed(PASSED_REPORT)).toBe(true)
      expect(testsPassed(null)).toBe(false)
      expect(testsPassed({ ...PASSED_REPORT, numTotalTests: 0 })).toBe(false)
      expect(testsPassed({ ...PASSED_REPORT, numFailedTests: 1 })).toBe(false)
      expect(testsPassed({ ...PASSED_REPORT, numFailedTestSuites: 1 })).toBe(false)
      expect(testsPassed({ ...PASSED_REPORT, numRuntimeErrorTestSuites: 1 })).toBe(false)
    })
  })

  describe('pickBase', () => {
    test('takes the newest measurement on the base commit whose tests passed', () => {
      const measure = (commit, passed, tag) => ({ commit, testsPassed: passed, files: { tag } })
      const candidates = [
        { runId: 5, measure: measure('base', true, 'older') },
        { runId: 9, measure: measure('base', false, 'failed tests') },
        { runId: 8, measure: measure('other', true, 'other commit') },
        { runId: 7, measure: measure('base', true, 'newest') },
      ]
      expect(pickBase(candidates, 'base').files.tag).toBe('newest')
      expect(pickBase(candidates, 'missing')).toBeNull()
    })
  })

  describe('judge', () => {
    test('passes on the thresholds when Jest met them', () => {
      const verdict = judge(ratchetInput({ runPassed: true, ratchet: false, base: null }))
      expect(verdict).toMatchObject({ ok: true, decidedBy: 'thresholds', problems: [] })
    })

    test('fails when a test failed, whatever the coverage', () => {
      const verdict = judge(ratchetInput({ testsPassed: false, runPassed: true }))
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['the tests did not all run and pass'])
    })

    test('fails a Jest failure that is not a coverage threshold', () => {
      const files = { 'src/a.js': counts(1, 1), 'src/inner/b.js': counts(1, 1) }
      const verdict = judge(
        ratchetInput({ files, base: { commit: 'base', testsPassed: true, files } })
      )
      expect(verdict.ok).toBe(false)
      expect(verdict.problems[0]).toMatch(/not a coverage failure/)
    })

    test('without the ratchet a missed threshold fails', () => {
      const verdict = judge(ratchetInput({ ratchet: false }))
      expect(verdict).toMatchObject({ ok: false, decidedBy: 'thresholds' })
      expect(verdict.problems).toContain('global lines: 90% < 100%')
    })

    test('the ratchet passes a missed threshold when no count rose and no changed line is uncovered', () => {
      const verdict = judge(
        ratchetInput({
          changed: new Map([['src/a.js', new Set([1])]]),
          uncovered: new Map([['src/a.js', new Set([2])]]),
        })
      )
      expect(verdict).toMatchObject({ ok: true, decidedBy: 'ratchet', problems: [] })
      expect(verdict.rows).toContainEqual({
        key: './src/inner/',
        metric: 'branches',
        uncovered: 2,
        base: 2,
      })
    })

    test('the ratchet fails when one key has one more uncovered branch than the base', () => {
      const input = ratchetInput()
      const files = {
        ...input.files,
        'src/inner/b.js': { ...counts(10, 8), branches: { total: 10, covered: 7 } },
      }
      const verdict = judge({ ...input, files })
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['./src/inner/ branches: 3 uncovered, base 2'])
    })

    test('the ratchet compares global without the files of path keys', () => {
      const input = ratchetInput()
      const files = { ...input.files, 'src/inner/c.js': counts(5, 0) }
      const base = { ...input.base, files: { ...input.base.files, 'src/c.js': counts(5, 0) } }
      const verdict = judge({ ...input, files, base })
      expect(verdict.rows).toContainEqual({ key: 'global', metric: 'lines', uncovered: 1, base: 6 })
      expect(verdict.problems).toEqual([
        './src/inner/ statements: 7 uncovered, base 2',
        './src/inner/ branches: 7 uncovered, base 2',
        './src/inner/ lines: 7 uncovered, base 2',
        './src/inner/ functions: 7 uncovered, base 2',
      ])
    })

    test('the ratchet fails a changed line that is not covered even when no count rose', () => {
      const verdict = judge(
        ratchetInput({
          changed: new Map([['src/a.js', new Set([3, 4])]]),
          uncovered: new Map([['src/a.js', new Set([4])]]),
        })
      )
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['src/a.js:4 is changed and not covered'])
    })

    test('the ratchet fails without a base measurement', () => {
      const verdict = judge(ratchetInput({ base: null, baseCommit: 'abc123' }))
      expect(verdict).toMatchObject({ ok: false, decidedBy: 'ratchet' })
      expect(verdict.problems[0]).toMatch(/no coverage-frozen measurement .* abc123/)
    })

    test('the ratchet fails without an lcov report', () => {
      const verdict = judge(ratchetInput({ uncovered: null }))
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['no lcov report: the changed lines cannot be checked'])
    })
  })

  describe('run', () => {
    let root
    let baseDir
    const git = (...args) =>
      execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@example.com', ...args], {
        cwd: root,
        encoding: 'utf8',
      })
    const write = (file, text) => {
      fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true })
      fs.writeFileSync(path.join(root, file), text)
    }

    beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), 'coverage-ratchet-'))
      baseDir = path.join(root, 'downloads')
      git('init', '--quiet')
      write(
        'jest.config.js',
        'module.exports = { coverageThreshold: { global: { lines: 100 } } }\n'
      )
      write('src/a.js', 'a\nb\n')
      git('add', '.')
      git('commit', '--quiet', '-m', 'base')
      write('src/a.js', 'a\nb\nc\n')
      git('commit', '--quiet', '-am', 'change')
      write('report.json', JSON.stringify(PASSED_REPORT))
      write(
        'coverage/coverage-summary.json',
        JSON.stringify({ total: counts(4, 3), [path.join(root, 'src/a.js')]: counts(4, 3) })
      )
      jest.spyOn(console, 'log').mockImplementation(() => {})
    })

    afterEach(() => {
      jest.restoreAllMocks()
      fs.rmSync(root, { recursive: true, force: true })
    })

    /**
     * @param {string} lcov lcov text of this run
     * @returns {number} exit code of a ratchet run against the parent commit
     */
    const runRatchet = (lcov) => {
      const base = git('rev-parse', 'HEAD^').trim()
      write(
        'downloads/41/coverage/coverage-ratchet.json',
        JSON.stringify({ commit: base, testsPassed: true, files: { 'src/a.js': counts(4, 3) } })
      )
      write('coverage/lcov.info', lcov)
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      return run(
        [...argv, '--base-dir', baseDir, '--base-commit', base],
        { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
        root
      )
    }

    test('passes on the ratchet and records this run as a later base', () => {
      expect(runRatchet('SF:src/a.js\nDA:1,0\nDA:3,1\nend_of_record\n')).toBe(0)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure).toMatchObject({
        commit: git('rev-parse', 'HEAD').trim(),
        testsPassed: true,
        files: { 'src/a.js': counts(4, 3) },
        verdict: { ok: true, decidedBy: 'ratchet' },
      })
    })

    test('fails on the ratchet when the line the commit added is uncovered', () => {
      expect(runRatchet('SF:src/a.js\nDA:1,1\nDA:3,0\nend_of_record\n')).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.verdict.problems).toEqual(['src/a.js:3 is changed and not covered'])
    })

    test('without the switch a missed threshold fails even with a base', () => {
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      expect(run([...argv, '--base-commit', git('rev-parse', 'HEAD^').trim()], {}, root)).toBe(1)
    })
  })
})
