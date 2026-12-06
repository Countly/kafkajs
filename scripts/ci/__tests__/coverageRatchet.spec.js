const fs = require('fs')
const os = require('os')
const path = require('path')
const { execFileSync } = require('child_process')
const {
  filesFromSummary,
  groupCounts,
  thresholdFailures,
  changedLines,
  changedPaths,
  specMatcher,
  coverageMatcher,
  judgedFiles,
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

const SPEC_REGEX = '(/__tests__/.*\\.spec\\.js|(\\.|/)spec)\\.jsx?$'

const PASSED_REPORT = {
  numTotalTests: 3,
  numFailedTests: 0,
  numFailedTestSuites: 0,
  numRuntimeErrorTestSuites: 0,
}

/**
 * @param {...string} judged the judged files
 * @returns {object} a judged-files result with no reasons, missing files or renames
 */
const judgedSet = (...judged) => ({
  files: new Set(judged),
  reasons: [],
  missing: [],
  renamed: new Map(),
})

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
    runnerClass: 'github-hosted',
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
      expect(pickBase(candidates, 'base', 'github-hosted').files.tag).toBe('newest')
      expect(pickBase(candidates, 'missing', 'github-hosted')).toBeNull()
    })

    test('takes only a measurement from the same runner class; one with no class is github-hosted', () => {
      const measure = (runnerClass, tag) => ({
        commit: 'base',
        ...(runnerClass === undefined ? {} : { runnerClass }),
        testsPassed: true,
        files: { tag },
      })
      const candidates = [
        { runId: 3, measure: measure(undefined, 'unrecorded') },
        { runId: 4, measure: measure('self-hosted', 'self-hosted') },
        { runId: 2, measure: measure('github-hosted', 'hosted') },
      ]
      expect(pickBase(candidates, 'base', 'github-hosted').files.tag).toBe('unrecorded')
      expect(pickBase(candidates, 'base', 'self-hosted').files.tag).toBe('self-hosted')
      expect(pickBase([candidates[0], candidates[2]], 'base', 'self-hosted')).toBeNull()
      expect(pickBase(candidates, 'base', null)).toBeNull()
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

  describe('judgedFiles', () => {
    const files = {
      'src/a.js': counts(1, 1),
      'src/b.js': counts(1, 1),
      'src/dir/index.js': counts(1, 1),
    }
    const isSpec = specMatcher(SPEC_REGEX)
    const isCovered = coverageMatcher({
      collectCoverageFrom: ['src/**/*.js', '!src/**/__tests__/**', '!src/**/*.spec.js'],
    })
    const judgedOf = (changes, texts = {}, addedLines = new Map()) =>
      judgedFiles({
        changes,
        addedLines,
        files,
        isSpec,
        isCovered,
        readFile: (file) => texts[file] ?? null,
      })

    test('specMatcher refuses a config without testRegex rather than finding no spec', () => {
      expect(() => specMatcher(undefined)).toThrow(/testRegex/)
      expect(specMatcher([SPEC_REGEX, '\\.test\\.js$'])('src/x.test.js')).toBe(true)
    })

    test('takes the covered files the change touches, not deleted or uncovered ones', () => {
      expect(
        judgedOf([
          { status: 'M', path: 'src/a.js' },
          { status: 'D', path: 'src/gone.js' },
          { status: 'M', path: 'README.md' },
        ])
      ).toMatchObject({ files: new Set(['src/a.js']), reasons: [], missing: [] })
    })

    test('lists a changed file Jest should cover that the run has no counts for', () => {
      expect(
        judgedOf([
          { status: 'A', path: 'src/new.js' },
          { status: 'M', path: 'src/a.js' },
          { status: 'D', path: 'src/gone.js' },
          { status: 'M', path: 'src/__tests__/x.js' },
          { status: 'M', path: 'README.md' },
        ])
      ).toMatchObject({ files: new Set(['src/a.js']), missing: ['src/new.js'] })
    })

    test('records the old path of a renamed or copied file', () => {
      expect(
        judgedOf([
          { status: 'R', from: 'src/old.js', path: 'src/a.js' },
          { status: 'C', from: 'src/x.js', path: 'src/b.js' },
          { status: 'M', path: 'src/dir/index.js' },
        ]).renamed
      ).toEqual(
        new Map([
          ['src/a.js', 'src/old.js'],
          ['src/b.js', 'src/x.js'],
        ])
      )
    })

    test('a spec edit pulls in the src files it requires, resolving .js and index.js', () => {
      const spec = [
        "const b = require('../b')",
        "const dir = require('../dir')",
        "const fs = require('fs')",
        "const none = require('../missing')",
      ].join('\n')
      expect(
        judgedOf([{ status: 'M', path: 'src/__tests__/b.spec.js' }], {
          'src/__tests__/b.spec.js': spec,
        })
      ).toMatchObject({ files: new Set(['src/b.js', 'src/dir/index.js']), reasons: [] })
    })

    test('a spec requiring a directory by dot, dot-dot or a trailing slash judges its index.js', () => {
      const cases = [
        ['src/dir/a.spec.js', "require('.')"],
        ['src/dir/a.spec.js', "require('./')"],
        ['src/dir/__tests__/a.spec.js', "require('..')"],
        ['src/dir/__tests__/a.spec.js', "require('../')"],
        ['src/dir/__tests__/a.spec.js', 'require("../index")'],
      ]
      for (const [spec, text] of cases)
        expect(judgedOf([{ status: 'M', path: spec }], { [spec]: text }).files).toEqual(
          new Set(['src/dir/index.js'])
        )
    })

    test('a spec requires a src file with its extension or through jest.requireActual', () => {
      const spec = "require('../b.js')\njest.requireActual('../dir')\njest.mock('../a')\n"
      expect(
        judgedOf([{ status: 'M', path: 'src/__tests__/b.spec.js' }], {
          'src/__tests__/b.spec.js': spec,
        }).files
      ).toEqual(new Set(['src/b.js', 'src/dir/index.js']))
    })

    test('a changed testHelpers file judges the src files it requires directly', () => {
      const helper = "require('../src/b')\nrequire('./other')\nrequire('../src/dir')\n"
      expect(
        judgedOf([{ status: 'M', path: 'testHelpers/shared.js' }], {
          'testHelpers/shared.js': helper,
        })
      ).toMatchObject({ files: new Set(['src/b.js', 'src/dir/index.js']), reasons: [] })
    })

    test('a changed testHelpers file that cannot be read judges every covered file', () => {
      expect(judgedOf([{ status: 'M', path: 'testHelpers/shared.js' }])).toMatchObject({
        files: new Set(Object.keys(files)),
        reasons: ['testHelpers/shared.js cannot be read'],
      })
    })

    test('a changed, renamed or deleted jest.config.js judges every covered file', () => {
      for (const change of [
        { status: 'M', path: 'jest.config.js' },
        { status: 'D', path: 'jest.config.js' },
        { status: 'R', from: 'jest.config.js', path: 'jest.config.cjs' },
      ])
        expect(judgedOf([change])).toMatchObject({
          files: new Set(Object.keys(files)),
          reasons: ['jest.config.js is changed'],
        })
    })

    test.each([
      [
        'a deleted spec',
        [{ status: 'D', path: 'src/__tests__/a.spec.js' }],
        {},
        new Map(),
        'src/__tests__/a.spec.js is deleted',
      ],
      [
        'a spec renamed so it is no longer a spec',
        [{ status: 'R', from: 'src/a.spec.js', path: 'src/a.js.bak' }],
        {},
        new Map(),
        'src/a.spec.js is deleted',
      ],
      [
        'an added skip',
        [{ status: 'M', path: 'src/a.spec.js' }],
        { 'src/a.spec.js': "require('./b')\ntest.skip('x', () => {})\n" },
        new Map([['src/a.spec.js', new Set([2])]]),
        'src/a.spec.js adds a skip',
      ],
      [
        'an added xit',
        [{ status: 'A', path: 'src/a.spec.js' }],
        { 'src/a.spec.js': "xit('x', () => {})\n" },
        new Map([['src/a.spec.js', new Set([1])]]),
        'src/a.spec.js adds a skip',
      ],
      [
        'an added test.concurrent.skip',
        [{ status: 'M', path: 'src/a.spec.js' }],
        { 'src/a.spec.js': "test.concurrent.skip('x', async () => {})\n" },
        new Map([['src/a.spec.js', new Set([1])]]),
        'src/a.spec.js adds a skip',
      ],
      [
        'an added it.concurrent.skip',
        [{ status: 'M', path: 'src/a.spec.js' }],
        { 'src/a.spec.js': "it.concurrent.skip('x', async () => {})\n" },
        new Map([['src/a.spec.js', new Set([1])]]),
        'src/a.spec.js adds a skip',
      ],
    ])('%s judges every covered file', (name, changes, specs, addedLines, reason) => {
      expect(judgedOf(changes, specs, addedLines)).toMatchObject({
        files: new Set(Object.keys(files)),
        reasons: [reason],
      })
    })

    test('an added test.skip.each judges every covered file', () => {
      expect(
        judgedOf(
          [{ status: 'M', path: 'src/a.spec.js' }],
          { 'src/a.spec.js': "require('./b')\n  test.skip.each([1])('x %i', () => {})\n" },
          new Map([['src/a.spec.js', new Set([2])]])
        )
      ).toMatchObject({ reasons: ['src/a.spec.js adds a skip'] })
    })

    test('skip text inside a string on an added line judges only what the spec requires', () => {
      expect(
        judgedOf(
          [{ status: 'M', path: 'src/a.spec.js' }],
          { 'src/a.spec.js': "require('./b')\nconst fixture = \"test.skip('x', () => {})\"\n" },
          new Map([['src/a.spec.js', new Set([2])]])
        )
      ).toMatchObject({ files: new Set(['src/b.js']), reasons: [] })
    })

    test('a skip already in the spec, on a line the change does not add, judges only what it requires', () => {
      expect(
        judgedOf(
          [{ status: 'M', path: 'src/a.spec.js' }],
          { 'src/a.spec.js': "require('./b')\ntest.skip('x', () => {})\ntest('y', () => {})\n" },
          new Map([['src/a.spec.js', new Set([3])]])
        )
      ).toMatchObject({ files: new Set(['src/b.js']), reasons: [] })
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

    test('the ratchet passes an untouched file whose uncovered count rose, and lists it as not judged', () => {
      const input = ratchetInput()
      const files = {
        ...input.files,
        'src/inner/b.js': { ...counts(10, 8), branches: { total: 10, covered: 7 } },
      }
      const verdict = judge({ ...input, files })
      expect(verdict).toMatchObject({ ok: true, decidedBy: 'ratchet', problems: [] })
      expect(verdict.notJudged).toEqual([
        './src/inner/ branches: 3 uncovered, base 2',
        'src/inner/b.js branches: 3 uncovered, base 2',
      ])
    })

    test('the ratchet fails a changed file whose uncovered count rose, naming the file and metric', () => {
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
        judged: judgedSet('src/a.js'),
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

    test('the ratchet fails a new changed file with uncovered lines, counting its base as zero', () => {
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
        judged: judgedSet('src/new.js'),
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

    test('the ratchet compares global without the files of path keys', () => {
      const input = ratchetInput()
      const files = { ...input.files, 'src/inner/c.js': counts(5, 0) }
      const base = { ...input.base, files: { ...input.base.files, 'src/c.js': counts(5, 0) } }
      const verdict = judge({ ...input, files, base })
      expect(verdict.rows).toContainEqual({ key: 'global', metric: 'lines', uncovered: 1, base: 6 })
      expect(verdict.ok).toBe(true)
      expect(verdict.notJudged).toEqual([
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

    test('the ratchet names the runner class it found no base for, or that the class is unknown', () => {
      const missing = (runnerClass) =>
        judge(ratchetInput({ base: null, baseCommit: 'abc123', runnerClass })).problems
      expect(missing('self-hosted')).toEqual([
        'no coverage-frozen measurement with passing tests from a self-hosted runner on the base commit abc123; run coverage-frozen on it on a self-hosted runner',
      ])
      expect(missing(null)).toEqual([
        'the runner class of this run is unknown, so no measurement on the base commit abc123 can be compared; pass --runner-class',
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

    test('the ratchet lists a path key the base has no data for as not judged', () => {
      const input = ratchetInput()
      const base = { ...input.base, files: { 'src/a.js': counts(10, 9) } }
      const verdict = judge({ ...input, base, judged: judgedSet('src/inner/b.js') })
      expect(verdict.notJudged).toContain('./src/inner/ lines: no base coverage data to compare')
      expect(verdict.problems).toEqual([
        'src/inner/b.js statements: 2 uncovered, base 0',
        'src/inner/b.js branches: 2 uncovered, base 0',
        'src/inner/b.js lines: 2 uncovered, base 0',
        'src/inner/b.js functions: 2 uncovered, base 0',
      ])
    })

    test('the ratchet fails a changed file that has no coverage data in this run', () => {
      const verdict = judge(
        ratchetInput({ judged: { ...judgedSet('src/a.js'), missing: ['src/lost.js'] } })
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
        judged: { ...judgedSet('src/new.js'), renamed: new Map([['src/new.js', 'src/old.js']]) },
      })
      expect(judge(input)).toMatchObject({ ok: true, problems: [] })
      const risen = { ...input, files: { ...input.files, 'src/new.js': counts(10, 5) } }
      expect(judge(risen).problems).toEqual([
        'src/new.js statements: 5 uncovered, base 2',
        'src/new.js branches: 5 uncovered, base 4',
        'src/new.js lines: 5 uncovered, base 2',
        'src/new.js functions: 5 uncovered, base 2',
      ])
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
        `module.exports = { testRegex: ${JSON.stringify(SPEC_REGEX)}, collectCoverageFrom: ['src/**/*.js', '!src/**/__tests__/**'], coverageThreshold: { global: { lines: 100 } } }\n`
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
    const runRatchet = (lcov, runnerClass = 'github-hosted') => {
      const base = git('rev-parse', 'HEAD^').trim()
      write(
        'downloads/41/coverage/coverage-ratchet.json',
        JSON.stringify({ commit: base, testsPassed: true, files: { 'src/a.js': counts(4, 3) } })
      )
      write('coverage/lcov.info', lcov)
      const argv = ['--report', path.join(root, 'report.json'), '--run-outcome', 'failure']
      return run(
        [...argv, '--base-dir', baseDir, '--base-commit', base, '--runner-class', runnerClass],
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
        runnerClass: 'github-hosted',
        testsPassed: true,
        files: { 'src/a.js': counts(4, 3) },
        verdict: { ok: true, decidedBy: 'ratchet' },
      })
    })

    test('a self-hosted run does not compare with a github-hosted base and records its class', () => {
      expect(runRatchet('SF:src/a.js\nDA:1,0\nDA:3,1\nend_of_record\n', 'self-hosted')).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.runnerClass).toBe('self-hosted')
      expect(measure.verdict.problems).toEqual([
        expect.stringMatching(/^no coverage-frozen measurement .* from a self-hosted runner/),
      ])
    })

    test('an unknown runner class fails before anything is measured', () => {
      const error = jest.spyOn(console, 'error').mockImplementation(() => {})
      expect(runRatchet('SF:src/a.js\nDA:1,0\nDA:3,1\nend_of_record\n', 'laptop')).toBe(1)
      expect(error).toHaveBeenCalledWith('Coverage verdict: FAIL, unknown runner class "laptop"')
      expect(fs.existsSync(path.join(root, 'coverage/coverage-ratchet.json'))).toBe(false)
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
      expect(
        run(
          [...argv, '--runner-class', 'github-hosted'],
          { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
          root
        )
      ).toBe(1)
      const measure = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      expect(measure.verdict.problems).toEqual([
        'no coverage-frozen measurement with passing tests from a github-hosted runner on the base commit (unknown); run coverage-frozen on it on a github-hosted runner',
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
        [...argv, '--base-dir', baseDir, '--base-commit', base, '--runner-class', 'github-hosted'],
        { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
        root
      )
      const { verdict } = JSON.parse(
        fs.readFileSync(path.join(root, 'coverage/coverage-ratchet.json'), 'utf8')
      )
      return { code, verdict }
    }

    test('fails a changed uncovered line and lists an untouched file that rose as not judged', () => {
      const { code, verdict } = judgeAgainst(
        git('rev-parse', 'HEAD^').trim(),
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 2) },
        'SF:src/a.js\nDA:1,1\nDA:3,0\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.problems).toEqual(['src/a.js:3 is changed and not covered'])
      expect(verdict.notJudged).toContain('src/b.js lines: 2 uncovered, base 1')
      expect(verdict.notJudged).toContain('global lines: 3 uncovered, base 2')
    })

    test.each([
      ['edited', "require('../b')\ntest('more', () => {})\n", []],
      [
        'given a skip',
        "test('x', () => {})\ntest.skip('y', () => {})\n",
        ['src/__tests__/b.spec.js adds a skip'],
      ],
      ['deleted', null, ['src/__tests__/b.spec.js is deleted']],
    ])('judges src/b.js when its spec is %s', (name, after, reasons) => {
      write('src/b.js', 'x\n')
      write('src/__tests__/b.spec.js', "require('../b')\ntest('x', () => {})\n")
      git('add', 'src')
      git('commit', '--quiet', '-m', 'spec base')
      const base = git('rev-parse', 'HEAD').trim()
      if (after === null) fs.rmSync(path.join(root, 'src/__tests__/b.spec.js'))
      else write('src/__tests__/b.spec.js', after)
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
        'src/b.js statements: 2 uncovered, base 1',
        'src/b.js branches: 2 uncovered, base 1',
        'src/b.js lines: 2 uncovered, base 1',
        'src/b.js functions: 2 uncovered, base 1',
      ])
      expect(verdict.judged.reasons).toEqual(reasons)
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

    test('judges every file when jest.config.js changes', () => {
      const base = git('rev-parse', 'HEAD').trim()
      const config = fs.readFileSync(path.join(root, 'jest.config.js'), 'utf8')
      commitBase('jest.config.js', `${config}// changed\n`)
      const { code, verdict } = judgeAgainst(
        base,
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 3) },
        { 'src/a.js': counts(4, 3), 'src/b.js': counts(4, 2) },
        'SF:src/a.js\nDA:1,1\nend_of_record\n'
      )
      expect(code).toBe(1)
      expect(verdict.judged.reasons).toEqual(['jest.config.js is changed'])
      expect(verdict.problems).toEqual([
        'src/b.js statements: 2 uncovered, base 1',
        'src/b.js branches: 2 uncovered, base 1',
        'src/b.js lines: 2 uncovered, base 1',
        'src/b.js functions: 2 uncovered, base 1',
      ])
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
        [...argv, '--base-dir', baseDir, '--base-commit', base, '--runner-class', 'github-hosted'],
        { COVERAGE_RATCHET_UNTIL_GREEN: '1' },
        root
      )
      expect(code).toBe(0)
    })
  })
})
