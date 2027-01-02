/**
 * Diagnosis on a temporary branch, never release evidence: is the `coalesced` row of frameDecode.js
 * slower than in 3.1.1 because of the client, or because its process loads fewer client files?
 *
 * Eight lanes on one machine: 3.1.1 and master, two copies of each, each as benchmarked today and
 * with the whole client loaded first. One process per lane and block; over every eight blocks each
 * lane runs once in every position and once after every other lane. The timed code and its
 * arguments are those of the release check. Nothing is measured before the preflight passes.
 * Usage: node scripts/benchmarks/frameLoading.js
 */
const fs = require('fs')
const os = require('os')
const path = require('path')
const { performance } = require('perf_hooks')
const { ARMS, prepareTree, runCommand } = require('./compareDecoderBounds')

const REPO_ROOT = path.resolve(__dirname, '..', '..')
const WORK = path.join(REPO_ROOT, '.tmp', 'frame-loading')
const OUT = path.join(REPO_ROOT, '.tmp', 'frame-loading.json')
const PROBE = path.join(__dirname, 'frameLoadingProbe.js')
const NODE = 'v26.15.1'
const OLD = 'eb1dfa462cddd99be41d6489f527c574ebe94ce3'
const NEW = 'e1487bca38ec3203d3f968c7ecb8eac0b842312f'
const TREES = { a: OLD, c: OLD, b: NEW, d: NEW }
const LANES = [true, false].flatMap((loaded) =>
  ['a', 'c', 'b', 'd'].map((tree) => ({
    name: `${tree}-${loaded ? 'loaded' : 'today'}`,
    tree,
    loaded,
  }))
)
/** What a client with a producer, a consumer and an admin loads; index.js alone defers these. */
const CLIENT = [
  './index.js',
  './src/cluster',
  './src/producer',
  './src/consumer',
  './src/admin',
].flatMap((file) => ['-r', file])
const ROW = ARMS.find(({ name }) => name === 'frame-decode:coalesced')
const ORDER = [0, 1, 7, 2, 6, 3, 5, 4]

const BLOCKS = 144
const MIN_BLOCKS = 96
const MAX_EXCLUDED = 4
const DEADLINE_MS = 55 * 60 * 1000
const PROCESS_TIMEOUT_MS = 60 * 1000
/** Three effects decide, so each interval has 1 - 0.05 / 3 coverage. */
const ALPHA = 0.05 / 3
const PRESENT = 1.01
const ABSENT = 1.02
const READING = {
  persists: 'persists with the client loaded',
  mostlyBenchmark: "mostly the benchmark: the client's part is below 2%",
  fewBlocks: 'still unknown: too few blocks',
  lostBlocks: 'still unknown: too many lost blocks',
  otherFiles: 'still unknown: a process loaded other files than the preflight',
  onlyLoaded: "still unknown: loaded slower, but today's gap did not reproduce",
  undecided: 'still unknown: the intervals do not decide',
}

/** @param {boolean} ok @param {string} message @returns {void} @throws {Error} when not ok */
const check = (ok, message) => {
  if (!ok) throw new Error(message)
}

/** @param {number[]} values @returns {number} */
const median = (values) => {
  const sorted = [...values].sort((x, y) => x - y)
  const half = sorted.length / 2
  return (sorted[Math.ceil(half) - 1] + sorted[Math.floor(half)]) / 2
}

/**
 * Median of log ratios with its exact order-statistic interval, as ratios.
 * @param {number[]} logs one per block
 * @returns {{ median: number, lower: number, upper: number }}
 */
const effectOf = (logs) => {
  const sorted = [...logs].sort((x, y) => x - y)
  const n = sorted.length
  let probability = 2 ** -n
  let cumulative = 0
  let k = 0
  for (let j = 1; j <= n / 2; j++) {
    cumulative += probability
    if (cumulative <= ALPHA / 2) k = j
    probability *= (n - j + 1) / j
  }
  check(k > 0, 'too few blocks for an interval')
  return {
    median: Math.exp(median(sorted)),
    lower: Math.exp(sorted[k - 1]),
    upper: Math.exp(sorted[n - k]),
  }
}

/**
 * @param {Array<Record<string, number>>} blocks nanoseconds per frame by lane name
 * @returns {{ blocks: number, effects: object|null, copies: object|null }} null for too few blocks
 */
const analyse = (blocks) => {
  if (blocks.length < MIN_BLOCKS) return { blocks: blocks.length, effects: null, copies: null }
  const change = (block, state) =>
    (Math.log(block[`b-${state}`]) +
      Math.log(block[`d-${state}`]) -
      Math.log(block[`a-${state}`]) -
      Math.log(block[`c-${state}`])) /
    2
  const copy = (second, first) => effectOf(blocks.map((b) => Math.log(b[second] / b[first])))
  return {
    blocks: blocks.length,
    effects: {
      loaded: effectOf(blocks.map((block) => change(block, 'loaded'))),
      today: effectOf(blocks.map((block) => change(block, 'today'))),
      difference: effectOf(blocks.map((b) => change(b, 'today') - change(b, 'loaded'))),
    },
    copies: {
      'old loaded': copy('c-loaded', 'a-loaded'),
      'new loaded': copy('d-loaded', 'b-loaded'),
      'old today': copy('c-today', 'a-today'),
      'new today': copy('d-today', 'b-today'),
    },
  }
}

/**
 * The reading rule, fixed before any data.
 * @param {ReturnType<typeof analyse>} analysis
 * @param {number} excluded blocks dropped for a failed process
 * @param {boolean} sameFiles every process loaded what its lane loaded in the preflight
 * @returns {string}
 */
const readingOf = ({ blocks, effects, copies }, excluded, sameFiles) => {
  if (excluded > MAX_EXCLUDED) return READING.lostBlocks
  if (blocks < MIN_BLOCKS) return READING.fewBlocks
  if (!sameFiles) return READING.otherFiles
  for (const [name, { lower, upper }] of Object.entries(copies)) {
    if (lower < 0.95 || upper > 1.05) return `still unknown: copies too noisy (${name})`
    if (lower > 1.01 || upper < 0.99) return `still unknown: copies differ (${name})`
  }
  const todayPresent = effects.today.lower > PRESENT
  if (effects.loaded.lower > PRESENT) return todayPresent ? READING.persists : READING.onlyLoaded
  if (todayPresent && effects.loaded.upper < ABSENT && effects.difference.lower > PRESENT)
    return READING.mostlyBenchmark
  return READING.undecided
}

/** Proves on made-up blocks that the rule gives each answer, before any time is spent. */
const checkRule = () => {
  const blocksOf = ({ today = 0, loaded = 0, bias = 0, blocks = BLOCKS }) =>
    Array.from({ length: blocks }, (_, block) =>
      Object.fromEntries(
        LANES.map((lane, at) => {
          const change = TREES[lane.tree] === NEW ? (lane.loaded ? loaded : today) : 0
          const noise = (block % 2 ? 0.002 : -0.002) * (at % 2 ? 1 : -1)
          return [lane.name, 1000 * Math.exp(change + noise + (lane.tree === 'c' ? bias : 0))]
        })
      )
    )
  for (const [input, expected] of [
    [{ today: 0.045 }, READING.mostlyBenchmark],
    [{ today: 0.045, loaded: 0.007 }, READING.mostlyBenchmark],
    [{ today: 0.015 }, READING.mostlyBenchmark],
    [{ today: 0.045, blocks: MIN_BLOCKS }, READING.mostlyBenchmark],
    [{ today: 0.045, loaded: 0.045 }, READING.persists],
    [{ today: 0.045, loaded: 0.02 }, READING.persists],
    [{ loaded: 0.02 }, READING.onlyLoaded],
    [{}, READING.undecided],
    [{ today: 0.005 }, READING.undecided],
    [{ today: 0.045, bias: 0.03 }, 'still unknown: copies differ (old loaded)'],
    [{ today: 0.045, bias: 0.06 }, 'still unknown: copies too noisy (old loaded)'],
    [{ today: 0.045, blocks: MIN_BLOCKS - 1 }, READING.fewBlocks],
    [{ blocks: 0 }, READING.fewBlocks],
    [{ today: 0.045, excluded: MAX_EXCLUDED + 1 }, READING.lostBlocks],
    [{ today: 0.045, sameFiles: false }, READING.otherFiles],
  ]) {
    const { excluded = 0, sameFiles = true } = input
    const actual = readingOf(analyse(blocksOf(input)), excluded, sameFiles)
    check(actual === expected, `rule check: ${JSON.stringify(input)} gave "${actual}"`)
  }
}

/**
 * One process of a lane.
 * @param {typeof LANES[number]} lane
 * @param {string[]} args arguments of frameDecode.js
 * @returns {Promise<object>} the benchmark's own result, and what the process had loaded
 * @throws {Error} when the process fails
 */
const runLane = async (lane, args) => {
  const cwd = path.join(WORK, `tree-${lane.tree}`)
  const probeFile = path.join(cwd, '.loaded.json')
  const [node, gcFlag, script] = ROW.argv
  const argv = [node, gcFlag, ...(lane.loaded ? CLIENT : []), '-r', PROBE, script, ...args]
  fs.rmSync(probeFile, { force: true })
  const startedAt = performance.now()
  const { status, stdout, stderr, timedOut } = await runCommand(cwd, argv, {
    timeoutMs: PROCESS_TIMEOUT_MS,
  })
  check(status === 0, `${lane.name} exited with ${status}, timed out ${timedOut}: ${stderr}`)
  return {
    lane: lane.name,
    wallMs: Math.round(performance.now() - startedAt),
    result: JSON.parse(stdout.trim().split('\n').pop()),
    ...JSON.parse(fs.readFileSync(probeFile, 'utf8')),
  }
}

/**
 * One untimed process per lane. Ends the run before any measurement when the lanes do not load
 * what the question assumes.
 * @returns {Promise<Record<string, object>>} by lane, its files and its state before the benchmark
 * @throws {Error} naming the first condition that does not hold
 */
const preflight = async () => {
  const lanes = {}
  for (const lane of LANES) {
    const { result, files, before } = await runLane(lane, [
      '--shape',
      'coalesced',
      '--control',
      '1',
    ])
    check(result.pass === true, `${lane.name}: frames fed and settled differ`)
    check(
      !before.resources.some((resource) => /Timeout|Immediate/.test(resource)),
      `${lane.name}: loading left a timer: ${before.resources}`
    )
    lanes[lane.name] = { files, before }
    console.log(`${lane.name}: ${files.length} files, ${JSON.stringify(before)}`)
  }
  const count = (name) => lanes[name].files.length
  for (const state of ['loaded', 'today']) {
    for (const [first, second] of ['ac', 'bd'])
      check(
        lanes[`${first}-${state}`].files.join() === lanes[`${second}-${state}`].files.join(),
        `copies ${first} and ${second} load different files (${state})`
      )
  }
  check(count('b-today') < count('a-today') / 2, 'master does not load far fewer files today')
  check(count('a-loaded') > count('a-today'), '3.1.1 loads no more with the client first')
  const ratio = count('b-loaded') / count('a-loaded')
  check(ratio > 0.85 && ratio < 1.15, `loaded lanes differ too much in files: ${ratio}`)
  return lanes
}

/** @param {{ median: number, lower: number, upper: number }} effect @returns {string} */
const percent = ({ median: middle, lower, upper }) =>
  [middle, lower, upper].map((ratio) => `${((ratio - 1) * 100).toFixed(2)} %`).join(' | ')

/** @returns {Promise<void>} */
const main = async () => {
  check(process.version === NODE, `expected Node ${NODE}, got ${process.version}`)
  checkRule()
  for (const [tree, sha] of Object.entries(TREES))
    prepareTree({
      repoRoot: REPO_ROOT,
      sha,
      dir: path.join(WORK, `tree-${tree}`),
      overlay: [ROW.overlay],
    })
  const lanes = await preflight()

  const machine = { cpu: os.cpus()[0].model, cpus: os.cpus().length, loadBefore: os.loadavg() }
  const invocations = []
  const complete = []
  const excluded = []
  const save = (extra = {}) => {
    const record = { node: NODE, trees: TREES, machine, lanes, excluded, invocations, ...extra }
    fs.writeFileSync(`${OUT}.part`, JSON.stringify(record))
    fs.renameSync(`${OUT}.part`, OUT)
  }
  save()
  const startedAt = performance.now()
  const elapsed = () => performance.now() - startedAt
  for (
    let block = 0;
    block < BLOCKS && excluded.length <= MAX_EXCLUDED && elapsed() <= DEADLINE_MS;
    block++
  ) {
    const values = {}
    const measuredLanes = []
    try {
      for (const at of ORDER) {
        const lane = LANES[(at + 3 * block) % LANES.length]
        const { files, before, ...measured } = await runLane(lane, ROW.argv.slice(3))
        const { nsPerFrame } = measured.result
        check(Number.isFinite(nsPerFrame) && nsPerFrame > 0, `${lane.name} reported no time`)
        values[lane.name] = nsPerFrame
        measuredLanes.push({
          block,
          files: files.length,
          sameFiles: files.join() === lanes[lane.name].files.join(),
          ...measured,
        })
      }
      complete.push(values)
      invocations.push(...measuredLanes)
    } catch (error) {
      excluded.push({ block, error: error.message, partial: measuredLanes })
    }
    // After every block, so that over eight blocks the write comes once before each lane.
    save()
  }
  const minutes = elapsed() / 60000
  Object.assign(machine, { loadAfter: os.loadavg(), minutes })
  save()

  const sameFiles = invocations.every((invocation) => invocation.sameFiles)
  const analysis = analyse(complete)
  const reading = readingOf(analysis, excluded.length, sameFiles)
  save({ sameFiles, analysis, reading })
  const medianOf = (name, digits, read) => {
    const values = invocations.filter(({ lane }) => lane === name).map(({ result }) => read(result))
    return values.length ? median(values).toFixed(digits) : 'none'
  }
  const report = [
    `# ${reading}`,
    '',
    `Diagnosis only, not release evidence. ${complete.length} complete blocks, ${excluded.length} excluded, ${minutes.toFixed(1)} min, ${machine.cpu}, Node ${NODE}.`,
    '',
    '| Lane | Files | ns per frame | Heap at end, MB |',
    '|---|---|---|---|',
    ...LANES.map(({ name }) => {
      const time = medianOf(name, 1, (result) => result.nsPerFrame)
      const heap = medianOf(name, 2, (result) => result.heapRetainedBytes / 1e6)
      return `| ${name} | ${lanes[name].files.length} | ${time} | ${heap} |`
    }),
    ...(analysis.effects
      ? [
          '',
          '| Master against 3.1.1 | Median | Lower | Upper |',
          '|---|---|---|---|',
          ...Object.entries(analysis.effects).map(([name, e]) => `| ${name} | ${percent(e)} |`),
          '',
          '| Copy against copy | Median | Lower | Upper |',
          '|---|---|---|---|',
          ...Object.entries(analysis.copies).map(([name, e]) => `| ${name} | ${percent(e)} |`),
        ]
      : []),
  ].join('\n')
  console.log(report)
  if (process.env.GITHUB_STEP_SUMMARY)
    fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${report}\n`)
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
