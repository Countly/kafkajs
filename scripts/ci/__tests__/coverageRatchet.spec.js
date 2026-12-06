const crypto = require('crypto')
const fs = require('fs')
const os = require('os')
const path = require('path')
const { execFileSync } = require('child_process')
const {
  filesFromSummary,
  locationsFromFinal,
  groupCounts,
  thresholdFailures,
  changedLines,
  changedPaths,
  coverageMatcher,
  changedCoverage,
  uncoveredLines,
  testsPassed,
  pickBase,
  readCandidates,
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

/** The order the ratchet reports a rise by metric. */
const METRIC_ORDER = ['statements', 'branches', 'lines', 'functions']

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
      expect(changedLines(diff)).toEqual({
        lines: new Map([['src/a.js', new Set([4, 5, 12])]]),
        unreadable: [],
      })
    })

    test('reads every line of a new file', () => {
      const diff = [
        'diff --git a/src/new.js b/src/new.js',
        'new file mode 100644',
        '--- /dev/null',
        '+++ b/src/new.js',
        '@@ -0,0 +1,3 @@',
        '+a',
        '+b',
        '+c',
      ].join('\n')
      expect(changedLines(diff)).toEqual({
        lines: new Map([['src/new.js', new Set([1, 2, 3])]]),
        unreadable: [],
      })
    })

    test('reads a renamed and edited file under its new path, and a pure rename as no change', () => {
      const diff = [
        'diff --git a/src/old/a.js b/src/new/a.js',
        'similarity index 90%',
        'rename from src/old/a.js',
        'rename to src/new/a.js',
        '--- a/src/old/a.js',
        '+++ b/src/new/a.js',
        '@@ -2 +2 @@',
        '-x',
        '+y',
        'diff --git a/src/old/b.js b/src/new/b.js',
        'similarity index 100%',
        'rename from src/old/b.js',
        'rename to src/new/b.js',
      ].join('\n')
      expect(changedLines(diff)).toEqual({
        lines: new Map([['src/new/a.js', new Set([2])]]),
        unreadable: [],
      })
    })

    test('keeps a path with a space, which git ends with a tab', () => {
      const diff = [
        'diff --git a/src/a b.js b/src/a b.js',
        '--- a/src/a b.js\t',
        '+++ b/src/a b.js\t',
        '@@ -1 +1 @@',
        '-x',
        '+y',
      ].join('\n')
      expect(changedLines(diff).lines).toEqual(new Map([['src/a b.js', new Set([1])]]))
    })

    test.each([
      ['a quoted path', '+++ "b/src/\\303\\251.js"'],
      ['a diff made without the prefixes', '+++ src/a.js'],
      ['a mnemonic prefix', '+++ w/src/a.js'],
    ])('reports %s instead of skipping its file', (name, header) => {
      const diff = ['diff --git x y', '--- x', header, '@@ -1 +1 @@', '-x', '+y'].join('\n')
      expect(changedLines(diff)).toEqual({ lines: new Map(), unreadable: [header] })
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

  describe('readCandidates', () => {
    let dir

    beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), 'coverage-candidates-'))
    })

    afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true })
    })

    const put = (file, text) => {
      fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true })
      fs.writeFileSync(path.join(dir, file), text)
    }

    test('reads each run folder as the artifact download lays it out, at any depth', () => {
      const measure = (commit) => JSON.stringify({ commit, testsPassed: true, files: {} })
      put('41/kafkajs/kafkajs/coverage/coverage-ratchet.json', measure('one'))
      put('42/coverage/coverage-ratchet.json', measure('two'))
      put('43/kafkajs/kafkajs/coverage/coverage-summary.json', '{}')
      const found = readCandidates(dir).sort((a, b) => a.runId - b.runId)
      expect(found.map(({ runId, measure: { commit } }) => [runId, commit])).toEqual([
        [41, 'one'],
        [42, 'two'],
      ])
    })

    test('skips a measurement that is not JSON and reads nothing from a missing folder', () => {
      put('7/coverage/coverage-ratchet.json', 'not json')
      expect(readCandidates(dir)).toEqual([])
      expect(readCandidates(path.join(dir, 'missing'))).toEqual([])
      expect(readCandidates(undefined)).toEqual([])
    })
  })

  describe('changedPaths', () => {
    test('reads statuses, new paths, and the old path of a rename or copy', () => {
      const fields = ['M', 'src/a b.js', 'R087', 'src/old.js', 'src/new.js', 'D', 'x.spec.js', '']
      const text = fields.join('\0')
      expect(changedPaths(text)).toEqual([
        { status: 'M', path: 'src/a b.js' },
        { status: 'R', from: 'src/old.js', path: 'src/new.js' },
        { status: 'D', path: 'x.spec.js' },
      ])
      expect(changedPaths('')).toEqual([])
    })
  })

  describe('coverageMatcher', () => {
    const collected = coverageMatcher({
      collectCoverageFrom: ['src/**/*.js', '!src/**/*.spec.js', '!src/**/__tests__/**'],
    })

    test('takes the files collectCoverageFrom keeps, not its negations or ignored paths', () => {
      expect(collected('src/a.js')).toBe(true)
      expect(collected('src/deep/er/b.js')).toBe(true)
      expect(collected('src/a.spec.js')).toBe(false)
      expect(collected('src/deep/__tests__/b.js')).toBe(false)
      expect(collected('scripts/a.js')).toBe(false)
      expect(collected('src/a.json')).toBe(false)
      const ignoring = coverageMatcher({
        collectCoverageFrom: ['src/**/*.js'],
        coveragePathIgnorePatterns: ['/src/generated/'],
      })
      expect(ignoring('src/generated/x.js')).toBe(false)
      expect(ignoring('src/x.js')).toBe(true)
    })

    test('collects nothing when the config names no collectCoverageFrom', () => {
      expect(coverageMatcher({})('src/a.js')).toBe(false)
    })

    test('refuses a glob it cannot evaluate', () => {
      expect(() => coverageMatcher({ collectCoverageFrom: ['src/**/*.{js,mjs}'] })).toThrow(
        /Unsupported/
      )
    })
  })

  describe('changedCoverage', () => {
    const files = { 'src/a.js': counts(1, 1), 'src/b.js': counts(1, 1) }
    const isCovered = coverageMatcher({
      collectCoverageFrom: ['src/**/*.js', '!src/**/__tests__/**', '!src/**/*.spec.js'],
    })
    const changedOf = (changes) => changedCoverage({ changes, files, isCovered })

    test('lists a changed file Jest should cover that the run has no counts for', () => {
      expect(
        changedOf([
          { status: 'A', path: 'src/new.js' },
          { status: 'M', path: 'src/a.js' },
          { status: 'D', path: 'src/gone.js' },
          { status: 'M', path: 'src/__tests__/x.js' },
          { status: 'M', path: 'README.md' },
        ]).missing
      ).toEqual(['src/new.js'])
    })

    test('records the old path of a renamed or copied file', () => {
      expect(
        changedOf([
          { status: 'R', from: 'src/old.js', path: 'src/a.js' },
          { status: 'C', from: 'src/x.js', path: 'src/b.js' },
          { status: 'M', path: 'src/a.js' },
        ]).renamed
      ).toEqual(
        new Map([
          ['src/a.js', 'src/old.js'],
          ['src/b.js', 'src/x.js'],
        ])
      )
    })

    test('a renamed file the run has no counts for is missing under its new path', () => {
      expect(changedOf([{ status: 'R', from: 'src/a.js', path: 'src/moved.js' }])).toEqual({
        missing: ['src/moved.js'],
        renamed: new Map([['src/moved.js', 'src/a.js']]),
      })
    })
  })

  describe('judge', () => {
    test('fails the ratchet on a diff header it cannot read', () => {
      const verdict = judge(ratchetInput({ unreadable: ['+++ "b/src/x.js"'] }))
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual([
        'cannot read the diff file header "+++ \\"b/src/x.js\\"": its changed lines cannot be checked',
      ])
    })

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

    test('the ratchet fails an untouched file whose uncovered count rose, naming the file and metric', () => {
      const input = ratchetInput()
      const files = {
        ...input.files,
        'src/inner/b.js': { ...counts(10, 8), branches: { total: 10, covered: 7 } },
      }
      const verdict = judge({ ...input, files })
      expect(verdict).toMatchObject({ ok: false, decidedBy: 'ratchet' })
      expect(verdict.problems).toEqual([
        './src/inner/ branches: 3 uncovered, base 2',
        'src/inner/b.js branches: 3 uncovered, base 2',
      ])
    })

    test('the ratchet fails a rise in global alone, when no file rose', () => {
      const inner = counts(10, 8)
      const input = ratchetInput({
        base: {
          commit: 'base',
          testsPassed: true,
          files: { 'src/a.js': counts(10, 9), 'src/inner/old.js': inner, 'src/inner/b.js': inner },
        },
        files: { 'src/a.js': counts(10, 9), 'src/moved.js': inner, 'src/inner/b.js': inner },
        changedFiles: { missing: [], renamed: new Map([['src/moved.js', 'src/inner/old.js']]) },
      })
      expect(judge(input).problems).toEqual([
        'global statements: 3 uncovered, base 1',
        'global branches: 3 uncovered, base 1',
        'global lines: 3 uncovered, base 1',
        'global functions: 3 uncovered, base 1',
      ])
    })

    test('the ratchet fails a file whose uncovered count rose even when global is level', () => {
      const inner = counts(10, 8)
      const input = ratchetInput({
        base: {
          commit: 'base',
          testsPassed: true,
          files: { 'src/a.js': counts(10, 9), 'src/c.js': counts(10, 5), 'src/inner/b.js': inner },
        },
        files: {
          'src/a.js': { ...counts(10, 9), branches: { total: 10, covered: 8 } },
          'src/c.js': { ...counts(10, 5), branches: { total: 10, covered: 6 } },
          'src/inner/b.js': inner,
        },
      })
      const verdict = judge(input)
      expect(verdict.rows).toContainEqual({
        key: 'global',
        metric: 'branches',
        uncovered: 6,
        base: 6,
      })
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['src/a.js branches: 2 uncovered, base 1'])
    })

    test('the ratchet fails a new file with uncovered lines, counting its base as zero', () => {
      const inner = counts(10, 8)
      const input = ratchetInput({
        base: {
          commit: 'base',
          testsPassed: true,
          files: { 'src/a.js': counts(10, 9), 'src/inner/b.js': inner },
        },
        files: {
          'src/a.js': counts(10, 10),
          'src/new.js': counts(1, 0),
          'src/inner/b.js': inner,
        },
      })
      const verdict = judge(input)
      expect(verdict.rows).toContainEqual({ key: 'global', metric: 'lines', uncovered: 1, base: 1 })
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual([
        'src/new.js statements: 1 uncovered, base 0',
        'src/new.js branches: 1 uncovered, base 0',
        'src/new.js lines: 1 uncovered, base 0',
        'src/new.js functions: 1 uncovered, base 0',
      ])
    })

    test('the ratchet compares global without the files of path keys, and fails a rise under a path key', () => {
      const input = ratchetInput()
      const files = { ...input.files, 'src/inner/c.js': counts(5, 0) }
      const base = { ...input.base, files: { ...input.base.files, 'src/c.js': counts(5, 0) } }
      const verdict = judge({ ...input, files, base })
      expect(verdict.rows).toContainEqual({ key: 'global', metric: 'lines', uncovered: 1, base: 6 })
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual([
        './src/inner/ statements: 7 uncovered, base 2',
        './src/inner/ branches: 7 uncovered, base 2',
        './src/inner/ lines: 7 uncovered, base 2',
        './src/inner/ functions: 7 uncovered, base 2',
        'src/inner/c.js statements: 5 uncovered, base 0',
        'src/inner/c.js branches: 5 uncovered, base 0',
        'src/inner/c.js lines: 5 uncovered, base 0',
        'src/inner/c.js functions: 5 uncovered, base 0',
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

    test('the ratchet names the base run that did not finish in time when it has no base measurement', () => {
      const note = 'the base run 7 did not finish in time; rerun this check once it has'
      const verdict = judge(ratchetInput({ base: null, baseCommit: 'abc123', baseNote: note }))
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual([
        `no coverage-frozen measurement with passing tests on the base commit abc123; run coverage-frozen on it; ${note}`,
      ])
    })

    test('the ratchet fails without an lcov report', () => {
      const verdict = judge(ratchetInput({ uncovered: null }))
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['no lcov report: the changed lines cannot be checked'])
    })

    test('the ratchet fails a path key with no coverage data in this run', () => {
      const files = { 'src/a.js': counts(10, 9) }
      const verdict = judge(
        ratchetInput({ files, base: { commit: 'base', testsPassed: true, files } })
      )
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['./src/inner/: no coverage data'])
    })

    test('the ratchet judges the files of a path key the base has no data for at zero', () => {
      const input = ratchetInput()
      const base = { ...input.base, files: { 'src/a.js': counts(10, 9) } }
      const verdict = judge({ ...input, base })
      expect(verdict.problems).toEqual([
        'src/inner/b.js statements: 2 uncovered, base 0',
        'src/inner/b.js branches: 2 uncovered, base 0',
        'src/inner/b.js lines: 2 uncovered, base 0',
        'src/inner/b.js functions: 2 uncovered, base 0',
      ])
    })

    test('the ratchet fails a changed file that has no coverage data in this run', () => {
      const verdict = judge(
        ratchetInput({ changedFiles: { missing: ['src/lost.js'], renamed: new Map() } })
      )
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['src/lost.js is changed and has no coverage data'])
    })

    test('the ratchet fails a changed covered file that is missing from the lcov report', () => {
      const verdict = judge(
        ratchetInput({
          changed: new Map([
            ['src/a.js', new Set([1])],
            ['README.md', new Set([1])],
          ]),
          uncovered: new Map([['src/other.js', new Set()]]),
        })
      )
      expect(verdict.ok).toBe(false)
      expect(verdict.problems).toEqual(['src/a.js is changed and missing from the lcov report'])
    })

    test('the ratchet compares a renamed file with the base counts of its old path', () => {
      const old = { ...counts(10, 8), branches: { total: 10, covered: 6 } }
      const input = ratchetInput({
        base: {
          commit: 'base',
          testsPassed: true,
          files: { 'src/old.js': old, 'src/inner/b.js': counts(10, 8) },
        },
        files: { 'src/new.js': old, 'src/inner/b.js': counts(10, 8) },
        changedFiles: { missing: [], renamed: new Map([['src/new.js', 'src/old.js']]) },
      })
      expect(judge(input)).toMatchObject({ ok: true, problems: [] })
      const risen = { ...input, files: { ...input.files, 'src/new.js': counts(10, 5) } }
      expect(judge(risen).problems).toEqual([
        'global statements: 5 uncovered, base 2',
        'global branches: 5 uncovered, base 4',
        'global lines: 5 uncovered, base 2',
        'global functions: 5 uncovered, base 2',
        'src/new.js statements: 5 uncovered, base 2',
        'src/new.js branches: 5 uncovered, base 4',
        'src/new.js lines: 5 uncovered, base 2',
        'src/new.js functions: 5 uncovered, base 2',
      ])
    })

    describe('locations of a rise', () => {
      const risen = (overrides) => {
        const input = ratchetInput()
        const base = { ...input.base, files: { ...input.files, 'src/a.js': counts(10, 10) } }
        return { ...input, base, ...overrides }
      }
      const at = (statements, branches = []) => ({ statements, branches })
      const NOTE = 'src/a.js changed in this change; locations not compared'
      const newlyUncovered = (verdict) =>
        verdict.problems.filter((line) => line.includes('newly uncovered'))

      test('a rising file with unchanged content names the statements and branches the base covered', () => {
        const base = {
          ...risen().base,
          locations: { 'src/a.js': at(['3:0'], ['9:2#1']) },
          hashes: { 'src/a.js': 'same' },
        }
        const verdict = judge(
          risen({
            base,
            locations: { 'src/a.js': at(['3:0', '7:4'], ['9:2#1', '12:0#0']) },
            hashes: { 'src/a.js': 'same' },
          })
        )
        expect(verdict.problems).toEqual(
          expect.arrayContaining([
            'src/a.js statements newly uncovered at 7:4',
            'src/a.js branches newly uncovered at 12:0#0',
          ])
        )
        expect(verdict.problems).not.toContain(NOTE)
      })

      test('a rising file whose content changed prints one note and no locations', () => {
        const base = {
          ...risen().base,
          locations: { 'src/a.js': at(['3:0']) },
          hashes: { 'src/a.js': 'before' },
        }
        const verdict = judge(
          risen({
            base,
            locations: { 'src/a.js': at(['4:0', '8:4']) },
            hashes: { 'src/a.js': 'after' },
          })
        )
        expect(newlyUncovered(verdict)).toEqual([])
        expect(verdict.problems.filter((line) => line === NOTE)).toEqual([NOTE])
      })

      test('a base without file hashes counts the file as changed', () => {
        const base = { ...risen().base, locations: { 'src/a.js': at(['3:0']) } }
        const verdict = judge(
          risen({
            base,
            locations: { 'src/a.js': at(['3:0', '7:4']) },
            hashes: { 'src/a.js': 'same' },
          })
        )
        expect(newlyUncovered(verdict)).toEqual([])
        expect(verdict.problems).toContain(NOTE)
      })

      test('a renamed file is compared by the hash of its old path', () => {
        const old = counts(10, 10)
        const input = ratchetInput({
          base: {
            commit: 'base',
            testsPassed: true,
            files: { 'src/old.js': old, 'src/inner/b.js': counts(10, 8) },
            locations: { 'src/old.js': at([]) },
            hashes: { 'src/old.js': 'same' },
          },
          files: { 'src/new.js': counts(10, 9), 'src/inner/b.js': counts(10, 8) },
          changedFiles: { missing: [], renamed: new Map([['src/new.js', 'src/old.js']]) },
          locations: { 'src/new.js': at(['5:0']) },
          hashes: { 'src/new.js': 'same' },
        })
        expect(newlyUncovered(judge(input))).toEqual([
          'src/new.js statements newly uncovered at 5:0',
        ])
      })

      test('names at most 20 locations per metric, then how many more', () => {
        const many = Array.from({ length: 25 }, (_, index) => `${index + 1}:0`)
        const base = {
          ...risen().base,
          locations: { 'src/a.js': at([]) },
          hashes: { 'src/a.js': 'same' },
        }
        const verdict = judge(
          risen({ base, locations: { 'src/a.js': at(many) }, hashes: { 'src/a.js': 'same' } })
        )
        expect(newlyUncovered(verdict)).toEqual([
          `src/a.js statements newly uncovered at ${many.slice(0, 20).join(', ')} and 5 more`,
        ])
      })

      test('names all locations when there are exactly 20', () => {
        const twenty = Array.from({ length: 20 }, (_, index) => `${index + 1}:0`)
        const base = {
          ...risen().base,
          locations: { 'src/a.js': at([]) },
          hashes: { 'src/a.js': 'same' },
        }
        const verdict = judge(
          risen({ base, locations: { 'src/a.js': at(twenty) }, hashes: { 'src/a.js': 'same' } })
        )
        expect(newlyUncovered(verdict)).toEqual([
          `src/a.js statements newly uncovered at ${twenty.join(', ')}`,
        ])
      })

      test('a file that did not rise prints no locations', () => {
        const input = ratchetInput()
        const base = { ...input.base, locations: { 'src/a.js': at([]) } }
        const verdict = judge({ ...input, base, locations: { 'src/a.js': at(['3:0']) } })
        expect(verdict.problems.filter((line) => line.includes('newly uncovered'))).toEqual([])
      })

      test('a base without location data keeps the count message only', () => {
        const verdict = judge(risen({ locations: { 'src/a.js': at(['3:0']) } }))
        expect(verdict.ok).toBe(false)
        expect(verdict.problems.filter((line) => line.includes('newly uncovered'))).toEqual([])
        expect(verdict.problems).toContain('src/a.js statements: 1 uncovered, base 0')
      })
    })
  })

  describe('locationsFromFinal', () => {
    test('lists zero-hit statements and branches by repo-relative path', () => {
      const final = {
        '/repo/src/a.js': {
          statementMap: {
            0: { start: { line: 1, column: 0 } },
            1: { start: { line: 4, column: 2 } },
          },
          s: { 0: 5, 1: 0 },
          branchMap: { 0: { loc: { start: { line: 6, column: 4 } } } },
          b: { 0: [1, 0] },
        },
      }
      expect(locationsFromFinal(final, '/repo')).toEqual({
        'src/a.js': { statements: ['4:2'], branches: ['6:4#1'] },
      })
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
        `module.exports = { collectCoverageFrom:['src/**/*.js', '!src/**/__tests__/**'], coverageThreshold: { global: { lines: 100 } } }\n`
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

    test('the saved measurement carries uncovered locations and file hashes when coverage-final.json exists', () => {
      write(
        'coverage/coverage-final.json',
        JSON.stringify({
          [path.join(root, 'src/a.js')]: {
            statementMap: { 0: { start: { line: 3, column: 0 } } },
            s: { 0: 0 },
            branchMap: {},
            b: {},
          },
        })
      )
      expect(runRatchet('SF:src/a.js\nDA:1,0\nDA:3,1\nend_of_record\n')).toBe(0)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.locations).toEqual({ 'src/a.js': { statements: ['3:0'], branches: [] } })
      expect(measure.hashes).toEqual({
        'src/a.js': crypto.createHash('sha1').update('a\nb\nc\n').digest('hex'),
      })
    })

    test('the saved measurement omits locations and hashes when coverage-final.json is missing', () => {
      expect(runRatchet('SF:src/a.js\nDA:1,0\nDA:3,1\nend_of_record\n')).toBe(0)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure).not.toHaveProperty('locations')
      expect(measure).not.toHaveProperty('hashes')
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

    test('with the switch on and no base commit the check fails and records why', () => {
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      expect(run(argv, { COVERAGE_RATCHET_UNTIL_GREEN: '1' }, root)).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.verdict.problems).toEqual([
        'no coverage-frozen measurement with passing tests on the base commit (unknown); run coverage-frozen on it',
      ])
    })

    test('a base note reaches the recorded verdict when the base commit has no measurement', () => {
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      const baseArgs = ['--base-commit', git('rev-parse', 'HEAD^').trim()]
      const noteArgs = ['--base-note', 'the base run 7 did not finish in time']
      expect(
        run([...argv, ...baseArgs, ...noteArgs], { COVERAGE_RATCHET_UNTIL_GREEN: '1' }, root)
      ).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.verdict.problems).toEqual([
        expect.stringMatching(/; the base run 7 did not finish in time$/),
      ])
    })

    test('fails when the coverage summary is missing, and writes no measurement', () => {
      const error = jest.spyOn(console, 'error').mockImplementation(() => {})
      fs.rmSync(path.join(root, 'coverage/coverage-summary.json'))
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'success']
      expect(run(argv, {}, root)).toBe(1)
      expect(error).toHaveBeenCalledWith(expect.stringContaining('coverage-summary.json'))
      expect(fs.existsSync(path.join(root, 'coverage/coverage-ratchet.json'))).toBe(false)
    })

    test('reads the changed lines when git is configured to print diffs without prefixes', () => {
      git('config', 'diff.noprefix', 'true')
      expect(runRatchet('SF:src/a.js\nDA:1,1\nDA:3,0\nend_of_record\n')).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.verdict.problems).toEqual(['src/a.js:3 is changed and not covered'])
    })

    /**
     * Runs the ratchet against a base measurement and returns what it recorded.
     * @param {string} base base commit
     * @param {object} baseFiles base per-file counts
     * @param {object} runFiles this run's per-file counts
     * @param {string} lcov lcov text of this run
     * @returns {{code: number, verdict: object}}
     */
    const judgeAgainst = (base, baseFiles, runFiles, lcov) => {
      write(
        'downloads/41/coverage/coverage-ratchet.json',
        JSON.stringify({ commit: base, testsPassed: true, files: baseFiles })
      )
      write(
        'coverage/coverage-summary.json',
        JSON.stringify({
          total: counts(1, 1),
          ...Object.fromEntries(
            Object.entries(runFiles).map(([file, value]) => [path.join(root, file), value])
          ),
        })
      )
      write('coverage/lcov.info', lcov)
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      const code = run(
        [...argv, '--base-dir', baseDir, '--base-commit', base],
        { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
        root
      )
      const { verdict } = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      return { code, verdict }
    }

    /**
     * @param {string} metric a coverage metric
     * @param {number} now uncovered now
     * @param {number} then uncovered in the base
     * @returns {string} the problem line for the global key
     */
    const globalRise = (metric, now, then) => `global ${metric}: ${now} uncovered, base ${then}`

    test('fails an untouched file that lost coverage, and a changed uncovered line, naming both', () => {
      const { code, verdict } = judgeAgainst(
        git('rev-parse', 'HEAD^').trim(),
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 2) },
        'SF:src/a.js\nDA:1,1\nDA:3,0\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.problems).toEqual([
        ...METRIC_ORDER.map((metric) => globalRise(metric, 3, 2)),
        ...METRIC_ORDER.map((metric) => `src/b.js ${metric}: 2 uncovered, base 1`),
        'src/a.js:3 is changed and not covered',
      ])
    })

    test('fails the src file a deleted spec covered when it lost coverage', () => {
      write('src/b.js', 'x\n')
      write('src/__tests__/b.spec.js', "require('../b')\ntest('x', () => {})\n")
      git('add', 'src')
      git('commit', '--quiet', '-m', 'spec base')
      const base = git('rev-parse', 'HEAD').trim()
      fs.rmSync(path.join(root, 'src/__tests__/b.spec.js'))
      git('add', '-A', 'src')
      git('commit', '--quiet', '-m', 'spec change')

      const { code, verdict } = judgeAgainst(
        base,
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 2) },
        'SF:src/a.js\nDA:1,1\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.problems).toEqual([
        ...METRIC_ORDER.map((metric) => globalRise(metric, 3, 2)),
        ...METRIC_ORDER.map((metric) => `src/b.js ${metric}: 2 uncovered, base 1`),
      ])
    })

    test('passes when no file and no key lost coverage', () => {
      const { code, verdict } = judgeAgainst(
        git('rev-parse', 'HEAD^').trim(),
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        'SF:src/a.js\nDA:1,1\nDA:3,1\nend_of_record\n'
      )
      expect(verdict.problems).toEqual([])
      expect(code).toBe(0)
    })

    /**
     * Commits a file and returns the commit as the base of the next change.
     * @param {string} file repo-relative path
     * @param {string} text content
     * @returns {string} the commit
     */
    const commitBase = (file, text) => {
      write(file, text)
      git('add', file)
      git('commit', '--quiet', '-m', `add ${file}`)
      return git('rev-parse', 'HEAD').trim()
    }

    test('passes a plain rename of a file that already had uncovered lines', () => {
      const base = commitBase('src/old.js', 'x\ny\nz\n')
      git('mv', 'src/old.js', 'src/new.js')
      git('commit', '--quiet', '-m', 'rename')
      const { code, verdict } = judgeAgainst(
        base,
        { 'src/a.js': counts(4, 3), 'src/old.js': counts(4, 2) },
        { 'src/a.js': counts(4, 3), 'src/new.js': counts(4, 2) },
        'SF:src/a.js\nDA:1,1\nend_of_record\nSF:src/new.js\nDA:1,0\nend_of_record\n'
      )
      expect(verdict.problems).toEqual([])
      expect(code).toBe(0)
    })

    test('fails a renamed file that gains an uncovered line', () => {
      const base = commitBase('src/old.js', 'l1\nl2\nl3\nl4\n')
      git('mv', 'src/old.js', 'src/new.js')
      write('src/new.js', 'l1\nl2\nl3\nl4\nl5\n')
      git('add', '-A', 'src')
      git('commit', '--quiet', '-m', 'rename and add a line')
      const { code, verdict } = judgeAgainst(
        base,
        { 'src/a.js': counts(4, 3), 'src/old.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/new.js': counts(5, 3) },
        'SF:src/a.js\nDA:1,1\nend_of_record\nSF:src/new.js\nDA:1,1\nDA:5,0\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.problems).toEqual([
        ...METRIC_ORDER.map((metric) => globalRise(metric, 3, 2)),
        'src/new.js statements: 2 uncovered, base 1',
        'src/new.js branches: 2 uncovered, base 1',
        'src/new.js lines: 2 uncovered, base 1',
        'src/new.js functions: 2 uncovered, base 1',
        'src/new.js:5 is changed and not covered',
      ])
    })

    test('fails a changed src file the coverage summary does not list', () => {
      const base = git('rev-parse', 'HEAD').trim()
      commitBase('src/c.js', 'x\n')
      const { code, verdict } = judgeAgainst(
        base,
        { 'src/a.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3) },
        'SF:src/a.js\nDA:1,1\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.problems).toEqual(['src/c.js is changed and has no coverage data'])
    })

    test('finds the base measurement in the layout the artifact download leaves', () => {
      const base = git('rev-parse', 'HEAD^').trim()
      write(
        'downloads/41/kafkajs/kafkajs/coverage/coverage-ratchet.json',
        JSON.stringify({ commit: base, testsPassed: true, files: { 'src/a.js': counts(4, 3) } })
      )
      write('coverage/lcov.info', 'SF:src/a.js\nDA:1,1\nDA:3,1\nend_of_record\n')
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      const code = run(
        [...argv, '--base-dir', baseDir, '--base-commit', base],
        { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
        root
      )
      expect(code).toBe(0)
    })
  })
})
