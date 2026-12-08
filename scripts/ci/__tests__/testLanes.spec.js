const fs = require('fs')
const path = require('path')
const { LISTS, laneSelector, runsInLane, specFiles } = require('../testLanes')
const laneFilter = require('../laneFilter')

const ROOT = path.resolve(__dirname, '..', '..', '..')
const { scripts } = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'))
const PACKAGE_LANES = ['unit', 'coverage', 'heavy']
const NEW_SPEC = 'src/fresh/__tests__/brandNew.spec.js'

/**
 * @param {string} command a shell command line
 * @param {string} flag a Jest array option
 * @returns {RegExp[]} the single-quoted values that directly follow the flag
 */
const valuesOf = (command, flag) => {
  const words = command.match(/'[^']*'|\S+/g)
  const values = []
  for (let at = words.indexOf(flag) + 1; at > 0 && /^'.*'$/.test(words[at] ?? ''); at++)
    values.push(new RegExp(words[at].slice(1, -1)))
  return values
}

/** The `test:e2e:*` commands, with the regular-expression escapes of their path patterns removed. */
const E2E_COMMANDS = Object.entries(scripts)
  .filter(([name]) => name.startsWith('test:e2e:'))
  .map(([, command]) => command.replaceAll('\\', ''))

const GATE = fs.readFileSync(path.join(ROOT, 'scripts', 'ci', 'gate.json'), 'utf8')

/** The path patterns of the five integration groups, which together run all of `src/`. */
const GROUPS = ['broker', 'admin', 'producer', 'consumer', 'others'].flatMap((group) =>
  valuesOf(scripts[`test:group:${group}`], '--testPathPatterns')
)

/** The path patterns of the Jest commands in the memory gates workflow. */
const MEMORY_GATES = fs
  .readFileSync(path.join(ROOT, '.github', 'workflows', 'memory-gates.yml'), 'utf8')
  .split('\n')
  .filter((line) => /\bjest\b/.test(line))
  .flatMap((line) => valuesOf(line, '--testPathPatterns'))

/**
 * @param {string} file spec path relative to the repository root
 * @returns {Record<string, boolean>} whether each package lane runs the spec
 */
const packageLanesOf = (file) =>
  Object.fromEntries(PACKAGE_LANES.map((lane) => [lane, laneSelector(lane)(file)]))

/**
 * @param {string} file spec path relative to the repository root
 * @returns {string[]} every lane that runs the spec, package scripts and CI workflows alike
 */
const lanesOf = (file) => [
  ...PACKAGE_LANES.filter((lane) => laneSelector(lane)(file)),
  ...(LISTS.brokerOnly.includes(file) && GROUPS.some((pattern) => pattern.test(file))
    ? ['integration']
    : []),
  ...(LISTS.workflowOnly.includes(file) && MEMORY_GATES.some((pattern) => pattern.test(file))
    ? ['memory-gates']
    : []),
]

describe('test lanes', () => {
  test('every spec Jest finds runs in at least one lane', () => {
    const files = specFiles()
    expect(files.length).toBeGreaterThan(1000)
    expect(files.filter((file) => lanesOf(file).length === 0)).toEqual([])
  })

  test('each list names existing specs once, sorted, and no spec is in two lists', () => {
    const existing = new Set(specFiles())
    for (const [list, files] of Object.entries(LISTS)) {
      expect([list, files.filter((file) => !existing.has(file))]).toEqual([list, []])
      expect([list, files]).toEqual([list, [...new Set(files)].sort()])
    }
    const listed = Object.values(LISTS).flat()
    expect(listed.filter((file, at) => listed.indexOf(file) !== at)).toEqual([])
  })

  test('a new spec runs in both unit lanes without any list edit', () => {
    expect(packageLanesOf(NEW_SPEC)).toEqual({ unit: true, coverage: true, heavy: false })
    expect(packageLanesOf('scripts/fresh/__tests__/tool.spec.js')).toEqual({
      unit: true,
      coverage: true,
      heavy: false,
    })
    expect(packageLanesOf('src/fresh/node_modules/dep/index.spec.js')).toEqual({
      unit: false,
      coverage: false,
      heavy: false,
    })
  })

  test.each([
    ['brokerOnly', { unit: false, coverage: false, heavy: false }],
    ['heavy', { unit: false, coverage: true, heavy: true }],
    ['workflowOnly', { unit: false, coverage: false, heavy: false }],
    ['unitOnly', { unit: true, coverage: false, heavy: false }],
    ['coverageOnly', { unit: false, coverage: true, heavy: false }],
  ])('%s specs run in exactly the package lanes of their list', (list, lanes) => {
    expect(LISTS[list].length).toBeGreaterThan(0)
    for (const file of LISTS[list]) expect([file, packageLanesOf(file)]).toEqual([file, lanes])
  })

  test('a broker-only spec is run by an integration group and a workflow-only spec by the memory gates', () => {
    expect(GROUPS).toHaveLength(5)
    for (const file of LISTS.brokerOnly)
      expect([file, GROUPS.some((pattern) => pattern.test(file))]).toEqual([file, true])
    for (const file of LISTS.workflowOnly)
      expect([file, MEMORY_GATES.some((pattern) => pattern.test(file))]).toEqual([file, true])
  })

  test('a broker-only live spec is run by a test:e2e script or named by a gate check', () => {
    const live = LISTS.brokerOnly.filter((file) => /Live\.spec\.js$/.test(file))
    expect(live.length).toBeGreaterThan(0)
    for (const file of live) {
      const owned = E2E_COMMANDS.some((command) => command.includes(file)) || GATE.includes(file)
      expect([file, owned]).toEqual([file, true])
    }
  })

  test('runsInLane counts only existing specs the lane selects', () => {
    expect(runsInLane('unit', 'scripts/ci/__tests__/testLanes.spec.js')).toBe(true)
    expect(runsInLane('unit', 'scripts/ci/__tests__/renamedAway.spec.js')).toBe(false)
    expect(runsInLane('unit', 'scripts/ci')).toBe(false)
    expect(runsInLane('unit', LISTS.brokerOnly[0])).toBe(false)
    expect(runsInLane('heavy', LISTS.heavy[0])).toBe(true)
  })

  test('the package scripts that use the lane filter each name a known lane', () => {
    const lanes = Object.entries(scripts)
      .filter(([, command]) => command.includes('laneFilter.js'))
      .map(([name, command]) => [name, /^KAFKAJS_TEST_LANE=(\S+) jest /.exec(command)?.[1]])
    expect(Object.fromEntries(lanes)).toEqual({
      'test:unit': 'unit',
      'test:coverage:unit': 'coverage',
      'test:unit:heavy': 'heavy',
    })
  })
})

describe('lane filter', () => {
  const saved = process.env.KAFKAJS_TEST_LANE
  const absolute = (file) => path.join(ROOT, file)

  afterEach(() => {
    if (saved === undefined) delete process.env.KAFKAJS_TEST_LANE
    else process.env.KAFKAJS_TEST_LANE = saved
  })

  test('keeps the specs of the lane the environment names', () => {
    const paths = [LISTS.brokerOnly[0], LISTS.heavy[0], NEW_SPEC].map(absolute)
    process.env.KAFKAJS_TEST_LANE = 'unit'
    expect(laneFilter(paths)).toEqual({ filtered: [paths[2]] })
    process.env.KAFKAJS_TEST_LANE = 'coverage'
    expect(laneFilter(paths)).toEqual({ filtered: [paths[1], paths[2]] })
    process.env.KAFKAJS_TEST_LANE = 'heavy'
    expect(laneFilter(paths)).toEqual({ filtered: [paths[1]] })
  })

  test('refuses an unset or unknown lane even when Jest found nothing', () => {
    delete process.env.KAFKAJS_TEST_LANE
    expect(() => laneFilter([])).toThrow('Unknown test lane: undefined; set KAFKAJS_TEST_LANE')
    process.env.KAFKAJS_TEST_LANE = 'units'
    expect(() => laneFilter([])).toThrow('Unknown test lane: "units"')
  })

  test('refuses a spec outside the repository instead of running it by default', () => {
    process.env.KAFKAJS_TEST_LANE = 'unit'
    const outside = path.join(path.dirname(ROOT), 'elsewhere', NEW_SPEC)
    expect(() => laneFilter([outside])).toThrow('is outside the repository')
  })
})
