/**
 * Decoder performance gate: one fixed collection of 30 paired A/C/B blocks per registered row.
 * A is baseline, C is another baseline invocation and B is candidate. All six orders occur five
 * times in a seeded schedule saved before measurement. Identical benchmark scripts overlay all
 * trees; every invocation and its internal rounds remain in the output and raw files.
 *
 * Each side runs in its own extracted tree. The three trees lie side by side and their names have
 * one length, because the folder alone can move a row: with the same commit in both places,
 * `array-decode:readArray` was 5 % slower in the checkout than in a tree below it.
 *
 * Usage: node scripts/benchmarks/compareDecoderBounds.js --run --role pr|release-drift
 *          --baseline <40-hex sha> --partition frame-1m|frame-other|batch-array [--seed <uint32>]
 *          [--out <file>] [--raw <dir>]
 *        node scripts/benchmarks/compareDecoderBounds.js --combine --input <file> --input <file> --input <file>
 *          [--out <file>]
 *        node scripts/benchmarks/compareDecoderBounds.js --input <file>
 *
 * Live and offline modes use the same validation and verdict. Each row needs 30 positive finite
 * observations on A, C and B, paired by its invocation block/side and the recorded schedule.
 * Frame invocations also need three positive finite warm-up rounds, array invocations ten. Unavailable
 * codecs need all 90 invocations to report absence in both trees, without errors.
 *
 * The array rows judge steady decoding only: a candidate that is slower just while it starts up, within
 * the ten warm-up rounds (the first 600 timed decodes of a process), no longer fails them. Those rounds
 * are recorded for every side and shown, for information only, next to the row and in the job summary,
 * with the difference between the two baseline copies as the noise. Records from before the warm-up
 * rounds have no `arrayWarmupRounds`; they stay readable and say that startup is not recorded.
 *
 * Bonferroni median intervals use all 15 registered rows, including unavailable optional codecs.
 * A/A interval and median calibration and all three spreads determine validity. PASS requires
 * both the paired upper candidate bound and the unpaired median ratio at most 1.05. A valid lower
 * bound above 1.05 is REGRESSION; a failed median check is FAIL; otherwise INCONCLUSIVE. The
 * invalid-noise rule accepts ordinary INVALID rows only for the named interval/spread noise
 * problems when the unpaired median ratio is at most 1.05. Control-median calibration remains
 * blocking. The inconclusive-noise rule accepts an ordinary INCONCLUSIVE row without problems when
 * its unpaired median ratio is at most 1.05 and the evidence is complete. All other invalid,
 * inconclusive, fail, regression and timeout results exit 1 for ordinary rows. The frame rows in
 * INFORMATION_ONLY_ROWS are report-only for runner noise and retain their verdicts; valid FAIL or
 * REGRESSION, structural errors and timeouts still fail. Exceptions must remain empty.
 *
 * The role names what the baseline is: `pr`, the base the change was made on, or `release-drift`,
 * the fixed release baseline. It changes no statistic; a record without a known role, or partitions
 * of different roles, are not acceptance eligible. Every record names the role and both commits,
 * and every report and job summary starts with them.
 *
 * The summary holds { role, baselineSha, candidateSha, node, arrayWarmupRounds, registeredRows, seed,
 * schedule, arms, unavailable, unavailableInvocations, timedOut, repeats, result }. The result records
 * informationOnlyRows with their reasons, the startup of each array row, noiseAcceptedRows naming
 * strict rows accepted under either noise rule, and noiseAcceptedReasons giving each such row its
 * verdict and reason. --combine appends that table to $GITHUB_STEP_SUMMARY when it is set.
 * Arms retain oldNsPerOp, newNsPerOp,
 * baselineControlNsPerOp and invocations with explicit block and A/C/B side. The old unpaired
 * delta is printed as information only. Each round has its own 25-minute deadline and is never
 * extended. A timeout kills the running subprocess group and preserves partial data.
 *
 * Hosted runners differ in noise, so a partition whose first round is not clean (a row over a limit
 * or not validly measured) is measured in two more complete rounds on the same machine, each with
 * its own schedule. A row then fails when it is not clean in at least two of the three rounds,
 * whatever the reason. The limits are those of one round. Structural errors and timeouts are never
 * repeated and fail in any round. The record keeps the first round in its own fields and the other
 * two in `repeats`, and the result's `repeated` gives every row's verdict in each round; the report
 * and the job summary show them.
 */
const fs = require('fs')
const path = require('path')
const { randomBytes } = require('crypto')
const { performance } = require('perf_hooks')
const { execFileSync, spawn } = require('child_process')

const REPO_ROOT = path.resolve(__dirname, '..', '..')
const EXCEPTIONS_FILE = path.join(__dirname, 'decoderBoundsExceptions.json')
const WORK_DIR = path.join('.tmp', 'decoder-comparison')
const DEFAULT_OUT = path.join('.tmp', 'decoder-comparison.json')
const DEFAULT_RAW = path.join(WORK_DIR, 'raw')
/** Where each side runs: equal folders, so that only the code differs. */
const SIDE_DIRS = Object.freeze({
  A: path.join(REPO_ROOT, WORK_DIR, 'tree-a'),
  C: path.join(REPO_ROOT, WORK_DIR, 'tree-c'),
  B: path.join(REPO_ROOT, WORK_DIR, 'tree-b'),
})
const SHA = /^[0-9a-f]{40}$/
const ROLES = ['pr', 'release-drift']
const BLOCKS = 30
/** Rounds of a partition whose first round is not clean, that one included. */
const ROUNDS = 3
/** What every partition of a comparison, and every round of a partition, must agree on. */
const IDENTITY = ['role', 'baselineSha', 'candidateSha', 'node', 'arrayWarmupRounds']
/** Startup rounds each array invocation reports (see arrayDecode.js). */
const ARRAY_WARMUP_ROUNDS = 10
const COLLECTION_DEADLINE_MS = 25 * 60 * 1000
const MAX_RATIO = 1.05
const MIN_CONTROL_RATIO = 0.95
const MAX_SPREAD = 0.15
/** Exact problem identities the invalid-noise rule waives; the separate unpaired C/A calibration is retained. */
const NOISE_PROBLEMS = Object.freeze({
  CONTROL_INTERVAL: 'A/A interval outside [0.95, 1.05]',
  SPREAD: 'spread exceeds fifteen percent',
})
/** Information-only frame rows remain measured and reported; only noise is waived, a valid FAIL or regression still fails. */
const INFORMATION_ONLY_ROWS = Object.freeze({
  'frame-decode:1m': 'D167: GitHub-hosted runner noise; A/A unstable and C as noisy as B.',
  'frame-decode:64b': 'D167: GitHub-hosted runner noise; A/A unstable and C as noisy as B.',
  'frame-decode:coalesced': 'D167: GitHub-hosted runner noise; A/A unstable and C as noisy as B.',
  'frame-decode:64k':
    'D168 (extends D167): GitHub-hosted runner noise; A/A unstable on re-measure.',
  'frame-decode:byte-chunks':
    'D168 (extends D167): GitHub-hosted runner noise; A/A unstable on re-measure.',
})
const SIDES = { A: 'oldNsPerOp', C: 'baselineControlNsPerOp', B: 'newNsPerOp' }
const ORDERS = ['ACB', 'ABC', 'CAB', 'CBA', 'BAC', 'BCA']
const USAGE =
  'usage: node scripts/benchmarks/compareDecoderBounds.js ' +
  '(--run --role pr|release-drift --baseline <40-hex sha> --partition frame-1m|frame-other|batch-array ' +
  '[--seed <uint32>] [--out <file>] [--raw <dir>] | [--combine] --input <file> [--input <file>] [--out <file>])'

/** Fixed work per operation; the overlay and command use the same value on A, C and B. */
const WORK_MULTIPLIERS = {
  'frame-decode:64b': 16,
  'frame-decode:64k': 16,
  'frame-decode:1m': 64,
  'frame-decode:coalesced': 16,
  'frame-decode:byte-chunks': 16,
  'record-batch:uncompressed': 16,
  'record-batch:gzip': 2,
  'record-batch:zstd': 2,
  'record-batch:lz4': 1,
  'record-batch:snappy': 1,
  'array-decode:readArray': 1,
  'array-decode:record-headers': 1,
  'array-decode:readUVarIntArray': 1,
  'array-decode:readArrayAsync': 1,
  'array-decode:readUVarIntArrayAsync': 1,
}

/**
 * @typedef {object} Arm
 * @property {string} name unique registered row
 * @property {boolean} required unavailable required rows fail
 * @property {string[]} argv command and arguments, run with the tree as working directory
 * @property {string} metric nanoseconds per operation in the benchmark JSON
 * @property {string} overlay copied unchanged into every tree
 */
/** @type {Arm[]} */
const ARMS = [
  ...['64b', '64k', '1m', 'coalesced', 'byte-chunks'].map((shape) => ({
    name: `frame-decode:${shape}`,
    required: true,
    argv: ['node', '--expose-gc', 'scripts/benchmarks/frameDecode.js', '--shape', shape],
    metric: 'nsPerFrame',
    overlay: 'scripts/benchmarks/frameDecode.js',
  })),
  ...['uncompressed', 'gzip', 'zstd', 'lz4', 'snappy'].map((arm) => ({
    name: `record-batch:${arm}`,
    required: arm === 'uncompressed',
    argv: [
      'node',
      'scripts/benchmarks/recordBatchDecode.js',
      '--iterations',
      '20000',
      '--arm',
      arm,
    ],
    metric: 'nsPerOp',
    overlay: 'scripts/benchmarks/recordBatchDecode.js',
  })),
  ...[
    'readArray',
    'record-headers',
    'readUVarIntArray',
    'readArrayAsync',
    'readUVarIntArrayAsync',
  ].map((arm) => ({
    name: `array-decode:${arm}`,
    required: true,
    argv: ['node', 'scripts/benchmarks/arrayDecode.js', '--arm', arm],
    metric: 'nsPerOp',
    overlay: 'scripts/benchmarks/arrayDecode.js',
  })),
].map((arm) => ({
  ...arm,
  argv: [...arm.argv, '--work-multiplier', String(WORK_MULTIPLIERS[arm.name])],
}))
const REGISTERED_ROWS = ARMS.map(({ name }) => name)
const PARTITIONS = {
  'frame-1m': ['frame-decode:1m'],
  'frame-other': REGISTERED_ROWS.filter(
    (name) => name.startsWith('frame-decode:') && name !== 'frame-decode:1m'
  ),
  'batch-array': REGISTERED_ROWS.filter((name) => !name.startsWith('frame-decode:')),
}
const OVERLAY_FILES = [...new Set(ARMS.map(({ overlay }) => overlay))]

/** @param {number[]} values @returns {number} median, averaging the middle two for even counts */
const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2
    ? sorted[middle]
    : sorted[middle - 1] + (sorted[middle] - sorted[middle - 1]) / 2
}
/** @param {*} value @returns {boolean} positive finite number */
const validSample = (value) => typeof value === 'number' && Number.isFinite(value) && value > 0
/** @param {*} values @param {number} count @returns {boolean} complete positive finite samples */
const validSamples = (values, count = BLOCKS) =>
  Array.isArray(values) && values.length === count && Array.from(values).every(validSample)
/** @param {string} name registered row @returns {boolean} a row whose startup is recorded apart */
const isArrayRow = (name) => name.startsWith('array-decode:')
/** @param {*} seed @returns {boolean} a reproducible unsigned 32-bit seed */
const validSeed = (seed) => Number.isInteger(seed) && seed >= 0 && seed <= 0xffffffff

/**
 * Fisher-Yates shuffle of five copies of each order, using a uint32 seeded generator.
 * @param {number} seed unsigned 32-bit seed
 * @returns {string[][]} all 30 orders, in collection order
 * @throws {Error} when the seed is not a uint32
 */
const createSchedule = (seed) => {
  if (!validSeed(seed)) throw new Error('seed must be a uint32')
  let state = seed
  const schedule = ORDERS.flatMap((order) => Array.from({ length: 5 }, () => order.split('')))
  for (let i = schedule.length - 1; i > 0; i--) {
    state = (state + 0x6d2b79f5) >>> 0
    let value = Math.imul(state ^ (state >>> 15), state | 1)
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61)
    const j = Math.floor((((value ^ (value >>> 14)) >>> 0) / 4294967296) * (i + 1))
    ;[schedule[i], schedule[j]] = [schedule[j], schedule[i]]
  }
  return schedule
}

/**
 * Exact two-sided binomial order-statistic median interval, Bonferroni corrected for R and Q.
 * k = max{j: P[Binomial(30, .5) <= j-1] <= alpha/2}; endpoints are X(k), X(31-k).
 * @param {number[]} samples exactly 30 positive finite ratios
 * @param {number} m registered rows fixed before collection, including optional rows
 * @returns {{ alpha: number, k: number, lower: number, upper: number }} one-based index and bounds
 * @throws {Error} when samples or registration count are invalid
 */
const medianInterval = (samples, m) => {
  if (!validSamples(samples) || !Number.isInteger(m) || m < 1)
    throw new Error('invalid interval input')
  const alpha = 0.05 / (2 * m)
  let probability = 2 ** -BLOCKS
  let cumulative = 0
  let k = 0
  for (let j = 1; j <= BLOCKS / 2; j++) {
    cumulative += probability
    if (cumulative <= alpha / 2) k = j
    probability *= (BLOCKS - j + 1) / j
  }
  const sorted = [...samples].sort((a, b) => a - b)
  return { alpha, k, lower: sorted[k - 1] ?? 0, upper: sorted[BLOCKS - k] ?? Infinity }
}

/**
 * @param {object} row measured row
 * @param {string[][]} schedule pre-recorded order of each block
 * @param {boolean} [requireWork] require revised work accounting in each invocation
 * @param {number} [arrayWarmupRounds] startup rounds of each array invocation; none in an older record
 * @returns {string[]} errors in identity, samples, pairing or internal rounds
 */
const rowProblems = (row, schedule, requireWork = false, arrayWarmupRounds = 0) => {
  const problems = []
  const arm = ARMS.find(({ name }) => name === row?.name)
  if (!arm) return [`unknown arm ${String(row?.name)}`]
  for (const field of Object.values(SIDES)) {
    if (!validSamples(row[field]))
      problems.push(`${row.name}: ${field} needs 30 positive finite samples`)
  }
  if (!Array.isArray(row.invocations) || row.invocations.length !== BLOCKS * 3) {
    return [...problems, `${row.name}: needs 90 paired invocations`]
  }
  const arrayWarmups = isArrayRow(arm.name) ? arrayWarmupRounds : 0
  const warmups = arm.metric === 'nsPerFrame' ? 3 : arrayWarmups
  Array.from(row.invocations).forEach((invocation, index) => {
    const block = Math.floor(index / 3)
    const side = schedule?.[block]?.[index % 3]
    const rounds = arm.metric === 'nsPerFrame' ? 7 : 5
    if (
      !invocation ||
      invocation.block !== block ||
      !Object.hasOwn(SIDES, side ?? '') ||
      invocation.side !== side ||
      invocation.error ||
      (requireWork && invocation.workMultiplier !== WORK_MULTIPLIERS[row.name]) ||
      invocation.available === 0 ||
      !validSample(invocation[arm.metric]) ||
      invocation[arm.metric] !== row[SIDES[side]]?.[block] ||
      !validSamples(invocation.roundNsPerOp, rounds) ||
      !validSamples(invocation.warmupRoundNsPerOp ?? [], warmups) ||
      median(invocation.roundNsPerOp) !== invocation[arm.metric]
    )
      problems.push(`${row.name}: invalid invocation ${index} in block ${block}`)
  })
  return problems
}

/**
 * @param {*} input parsed summary
 * @returns {string[]} structural problems; no malformed or partial evidence is acceptance eligible
 */
const validateInput = (input) => {
  if (input === null || typeof input !== 'object') return ['the input is not an object']
  const problems = []
  if (!ROLES.includes(input.role)) problems.push(`role must be ${ROLES.join(' or ')}`)
  for (const key of ['baselineSha', 'candidateSha']) {
    if (!SHA.test(input[key] ?? '')) problems.push(`${key} must be a full 40-hex commit SHA`)
  }
  if (input.baselineSha === input.candidateSha)
    problems.push('baselineSha and candidateSha are the same commit')
  if (typeof input.node !== 'string' || !input.node)
    problems.push('node must name the shared Node version')
  if (![undefined, ARRAY_WARMUP_ROUNDS].includes(input.arrayWarmupRounds))
    problems.push(`arrayWarmupRounds must be ${ARRAY_WARMUP_ROUNDS}, or absent in an older record`)
  if (JSON.stringify(input.registeredRows) !== JSON.stringify(REGISTERED_ROWS))
    problems.push('registeredRows must include every registered row in order')
  if (
    !validSeed(input.seed) ||
    JSON.stringify(input.schedule) !== JSON.stringify(createSchedule(input.seed))
  )
    problems.push('schedule must match its seed and contain six orders five times each')
  if (input.timedOut) problems.push('collection timed out')
  if (!Array.isArray(input.arms)) return [...problems, 'arms must be an array']
  const partitioned = input.partition !== undefined
  const names =
    partitioned && Object.hasOwn(PARTITIONS, input.partition)
      ? PARTITIONS[input.partition]
      : REGISTERED_ROWS
  if (partitioned) {
    if (!Object.hasOwn(PARTITIONS, input.partition)) problems.push('unknown partition')
    if (JSON.stringify(input.workMultipliers) !== JSON.stringify(WORK_MULTIPLIERS))
      problems.push('workMultipliers must match the registered work table')
  }
  const seen = new Set()
  for (const row of input.arms) {
    if (!row || seen.has(row.name)) problems.push('arm name is missing or duplicated')
    seen.add(row?.name)
    if (partitioned && !names.includes(row?.name)) problems.push('row is outside its partition')
    problems.push(...rowProblems(row, input.schedule, partitioned, input.arrayWarmupRounds))
  }
  const declared = declaredUnavailable(input.unavailable, seen, problems)
  if (partitioned && declared.size)
    problems.push('every partition row must PASS; unavailable rows are non-green')
  if (declared.size > 0 || input.unavailableInvocations !== undefined) {
    const evidence = input.unavailableInvocations
    if (
      !Array.isArray(evidence) ||
      evidence.length !== declared.size ||
      new Set(evidence.map((row) => row?.name)).size !== declared.size
    ) {
      problems.push('unavailable codec evidence is incomplete or duplicated')
    } else {
      for (const row of evidence) {
        if (
          !declared.has(row?.name) ||
          !Array.isArray(row.invocations) ||
          row.invocations.length !== BLOCKS * 3 ||
          Array.from(row.invocations).some(
            (invocation, index) =>
              !invocation ||
              invocation.block !== Math.floor(index / 3) ||
              invocation.side !== input.schedule?.[Math.floor(index / 3)]?.[index % 3] ||
              invocation.available !== 0 ||
              invocation.error
          )
        ) {
          problems.push('unavailable codec evidence contains a measurement or control error')
        }
      }
    }
  }
  for (const { name, required } of ARMS.filter(({ name }) => names.includes(name))) {
    if (!seen.has(name) && (required || !declared.has(name))) {
      problems.push(
        required
          ? `required arm ${name} is missing`
          : `${name} has neither measurements nor an unavailable disposition`
      )
    }
  }
  return problems
}

/**
 * @param {*} unavailable optional codec names, absent means none
 * @param {Set<string>} measured measured names
 * @param {string[]} problems receives disposition violations
 * @returns {Set<string>} permitted unavailable names
 */
const declaredUnavailable = (unavailable = [], measured, problems) => {
  if (!Array.isArray(unavailable)) {
    problems.push('unavailable must be an array of arm names')
    return new Set()
  }
  const declared = new Set()
  for (const name of unavailable) {
    const arm = ARMS.find((known) => known.name === name)
    if (!arm) problems.push(`${String(name)} is not a known arm and cannot be unavailable`)
    else if (arm.required) problems.push(`required arm ${name} cannot be unavailable`)
    else if (measured.has(name)) problems.push(`${name} is both measured and unavailable`)
    else if (declared.has(name)) problems.push(`${name} is declared unavailable twice`)
    else declared.add(name)
  }
  return declared
}

/**
 * @param {*} entries parsed exceptions file
 * @returns {Map} empty exception set; exceptions never alter confidence or validity
 * @throws {Error} when exceptions are nonempty or malformed
 */
const parseExceptions = (entries) => {
  if (!Array.isArray(entries) || entries.length)
    throw new Error('decoder performance exceptions must remain empty')
  return new Map()
}

/** @param {number[]} samples @returns {number} second-highest minus second-lowest over median */
const spread = (samples) => {
  const sorted = [...samples].sort((a, b) => a - b)
  return (sorted[28] - sorted[1]) / median(sorted)
}
/** @param {number} a @param {number} b @returns {boolean} inclusive unpaired 5% upper check */
const medianWithin = (a, b) => {
  const scaled = b * 100
  const bound = a * 105
  return Number.isFinite(scaled) && Number.isFinite(bound) ? scaled <= bound : b / a <= MAX_RATIO
}

/**
 * Compares the startup of an array row between baseline A and candidate B, and between A and its copy
 * C. No verdict reads it.
 * @param {object} row structurally paired observations
 * @returns {{ first: object, all: object }|undefined} unpaired medians of the first startup round and
 *   of the mean of all of them, in nanoseconds per decode; undefined when the row records no startup
 */
const startupOf = ({ name, invocations }) => {
  if (!isArrayRow(name) || !invocations[0].warmupRoundNsPerOp) return undefined
  const medians = (read) => {
    const [oldMedian, newMedian, controlMedian] = ['A', 'B', 'C'].map((side) =>
      median(invocations.filter((i) => i.side === side).map((i) => read(i.warmupRoundNsPerOp)))
    )
    return {
      oldMedian,
      newMedian,
      controlMedian,
      slowdownPercent: (newMedian / oldMedian - 1) * 100,
      controlPercent: (controlMedian / oldMedian - 1) * 100,
    }
  }
  return {
    first: medians(([first]) => first),
    all: medians((rounds) => rounds.reduce((total, ns) => total + ns, 0) / rounds.length),
  }
}

/**
 * @param {object} row structurally paired observations
 * @returns {object} validity calibration, paired intervals, the strict verdict and an array row's startup
 */
const judgeRow = (row) => {
  const A = row.oldNsPerOp
  const B = row.newNsPerOp
  const C = row.baselineControlNsPerOp
  const oldMedian = median(A)
  const newMedian = median(B)
  const controlMedian = median(C)
  const R = B.map((b, i) => b / A[i])
  const Q = C.map((c, i) => c / A[i])
  if (!validSamples(R) || !validSamples(Q))
    return { name: row.name, verdict: 'invalid', problems: ['non-finite paired ratio'] }
  const ratioInterval = medianInterval(R, ARMS.length)
  const controlInterval = medianInterval(Q, ARMS.length)
  const spreads = { A: spread(A), C: spread(C), B: spread(B) }
  const problems = []
  if (controlInterval.lower < MIN_CONTROL_RATIO || controlInterval.upper > MAX_RATIO)
    problems.push(NOISE_PROBLEMS.CONTROL_INTERVAL)
  if (!medianWithin(oldMedian, controlMedian) || controlMedian / oldMedian < MIN_CONTROL_RATIO)
    problems.push('A/A median outside five percent')
  if (Object.values(spreads).some((value) => value > MAX_SPREAD))
    problems.push(NOISE_PROBLEMS.SPREAD)
  let verdict = 'invalid'
  if (!problems.length) {
    if (ratioInterval.upper <= MAX_RATIO && medianWithin(oldMedian, newMedian)) verdict = 'pass'
    else if (ratioInterval.lower > MAX_RATIO) verdict = 'regression'
    else if (!medianWithin(oldMedian, newMedian)) verdict = 'fail'
    else verdict = 'inconclusive'
  }
  return {
    name: row.name,
    oldMedian,
    newMedian,
    controlMedian,
    slowdownPercent: (newMedian / oldMedian - 1) * 100,
    ratioInterval,
    controlInterval,
    spreads,
    verdict,
    problems,
    startup: startupOf(row),
  }
}

/** Verdicts waived on the information-only rows: noise, never valid slowdown evidence. */
const WAIVED_NOISE = Object.freeze(['invalid', 'inconclusive'])
/** Summary reason and report label of each verdict accepted as runner noise on an ordinary row. */
const NOISE_ACCEPTANCE = Object.freeze({
  inconclusive: Object.freeze({
    reason: 'D194: noise-only inconclusive, median within 5 %',
    label: 'INCONCLUSIVE (noise; median within 5%, D194) ',
  }),
  invalid: Object.freeze({
    reason: 'D171: noise-only invalid, median within 5 %',
    label: 'INVALID (noise; median within 5%, D171) ',
  }),
})

/**
 * @param {object} row computed row verdict, problems and unpaired medians
 * @returns {boolean} strict INVALID accepted only for interval/spread noise within the 1.05 median bound
 */
const passesNoiseGate = ({ name, verdict, problems, oldMedian, newMedian }) =>
  !Object.hasOwn(INFORMATION_ONLY_ROWS, name) &&
  verdict === 'invalid' &&
  Array.isArray(problems) &&
  problems.length > 0 &&
  problems.every((problem) => Object.values(NOISE_PROBLEMS).includes(problem)) &&
  validSample(oldMedian) &&
  validSample(newMedian) &&
  medianWithin(oldMedian, newMedian)

/**
 * A valid INCONCLUSIVE row is noise only: no calibration problem, no proven regression and an
 * unpaired median within 5 %. Frame rows keep their information-only treatment instead.
 * @param {object} row computed row verdict, problems and unpaired medians
 * @returns {boolean} strict INCONCLUSIVE accepted within the 1.05 median bound
 */
const passesInconclusiveNoise = ({ name, verdict, problems, oldMedian, newMedian }) =>
  !Object.hasOwn(INFORMATION_ONLY_ROWS, name) &&
  verdict === 'inconclusive' &&
  Array.isArray(problems) &&
  problems.length === 0 &&
  validSample(oldMedian) &&
  validSample(newMedian) &&
  medianWithin(oldMedian, newMedian)

/**
 * @param {object} row computed row verdict; structural problems remain separate gate failures
 * @returns {boolean} PASS, information-only waiver, or noise-only acceptance
 */
const rowPassesGate = (row) =>
  row.verdict === 'pass' ||
  (Object.hasOwn(INFORMATION_ONLY_ROWS, row.name) && WAIVED_NOISE.includes(row.verdict)) ||
  passesNoiseGate(row) ||
  passesInconclusiveNoise(row)

/**
 * Lists the ordinary rows accepted as runner noise. The inconclusive-noise rule needs complete evidence, so any
 * structural, timeout or partition problem withholds an INCONCLUSIVE acceptance.
 * @param {object[]} arms computed rows
 * @param {string[]} problems evidence problems of the same result
 * @returns {{ noiseAcceptedRows: string[], noiseAcceptedReasons: Object<string, { verdict: string, reason: string }> }} names in row order and each verdict with its reason
 */
const noiseAcceptance = (arms, problems) => {
  const accepted = arms.filter(
    (row) => passesNoiseGate(row) || (!problems.length && passesInconclusiveNoise(row))
  )
  return {
    noiseAcceptedRows: accepted.map(({ name }) => name),
    noiseAcceptedReasons: Object.fromEntries(
      accepted.map(({ name, verdict }) => [
        name,
        { verdict, reason: NOISE_ACCEPTANCE[verdict].reason },
      ])
    ),
  }
}

/**
 * @param {*} input one complete round
 * @returns {ReturnType<typeof compare>} its own verdict
 */
const compareRound = (input) => {
  const problems = validateInput(input)
  const arms = (Array.isArray(input?.arms) ? input.arms : []).map((row) => {
    const issues = rowProblems(
      row,
      input.schedule,
      input.partition !== undefined,
      input.arrayWarmupRounds
    )
    return issues.length ? { name: row?.name, verdict: 'invalid', problems: issues } : judgeRow(row)
  })
  const unavailable = Array.isArray(input?.unavailable) ? input.unavailable : []
  return {
    pass: !problems.length && arms.every(rowPassesGate),
    problems,
    unavailable,
    arms,
    informationOnlyRows: INFORMATION_ONLY_ROWS,
    ...noiseAcceptance(arms, problems),
    repeated: [],
  }
}

/**
 * Judges a summary: its only round, or a row by row majority of three. The arms of a repeated
 * summary are, for each row, the first round that shows the row's outcome.
 * @param {*} input summary; live and offline use this same decision path
 * @returns {{ pass: boolean, problems: string[], unavailable: string[], arms: object[], informationOnlyRows: object, noiseAcceptedRows: string[], noiseAcceptedReasons: object, repeated: { name: string, pass: boolean, rounds: { clean: boolean, verdict: string, slowdownPercent?: number, problems: string[] }[] }[] }} gate verdict, information-only reasons, noise-only row acceptances and the rows measured in three rounds
 */
const compare = (input) => {
  const repeats = [].concat(input?.repeats ?? [])
  const rounds = [input, ...repeats].map(compareRound)
  if (rounds.length === 1) return rounds[0]
  const problems = rounds.flatMap((round, index) =>
    round.problems.map((problem) => `round ${index + 1}: ${problem}`)
  )
  if (rounds.length !== ROUNDS) problems.push(`a repeated partition needs ${ROUNDS} rounds`)
  if (rounds[0].pass) problems.push('a clean first round is not repeated')
  for (const key of ['partition', ...IDENTITY]) {
    if (repeats.some((round) => round?.[key] !== input[key]))
      problems.push(`${key} differs across rounds`)
  }
  const missing = { verdict: 'invalid', problems: ['not measured in this round'] }
  const rows = rounds[0].arms.map(({ name }) => {
    const seen = rounds.map(({ arms }) => arms.find((row) => row.name === name) ?? missing)
    const pass = seen.filter(rowPassesGate).length > ROUNDS / 2
    return { name, pass, seen }
  })
  const arms = rows.map(({ pass, seen }) => seen.find((row) => rowPassesGate(row) === pass))
  return {
    ...rounds[0],
    pass: !problems.length && rows.every(({ pass }) => pass),
    problems,
    arms,
    ...noiseAcceptance(arms, problems),
    repeated: rows.map(({ name, pass, seen }) => ({
      name,
      pass,
      rounds: seen.map((row) => ({
        clean: rowPassesGate(row),
        verdict: row.verdict,
        slowdownPercent: row.slowdownPercent,
        problems: row.problems,
      })),
    })),
  }
}

/**
 * Combines exactly the three complete, disjoint partitions. Seeds and clocks are independent;
 * tree identities, Node version, registration and work must agree. No unavailable row is a PASS.
 * @param {object[]} inputs partition evidence files, in any order
 * @returns {ReturnType<typeof compare>} all fifteen verdicts with information-only and noise-only treatment
 */
const combine = (inputs) => {
  if (!Array.isArray(inputs))
    return {
      pass: false,
      problems: ['partitions must be an array'],
      unavailable: [],
      arms: [],
      informationOnlyRows: INFORMATION_ONLY_ROWS,
      noiseAcceptedRows: [],
      noiseAcceptedReasons: {},
      repeated: [],
    }
  const problems = []
  const seen = new Set()
  const results = inputs.map((input) => {
    if (!Object.hasOwn(PARTITIONS, input?.partition ?? '') || seen.has(input.partition))
      problems.push('missing, unknown or duplicate partition')
    seen.add(input?.partition)
    for (const key of IDENTITY) {
      if (input?.[key] !== inputs[0]?.[key]) problems.push(`${key} differs across partitions`)
    }
    return compare(input)
  })
  if (
    inputs.length !== Object.keys(PARTITIONS).length ||
    Object.keys(PARTITIONS).some((id) => !seen.has(id))
  )
    problems.push('all three partitions are required')
  const arms = results.flatMap((result) => result.arms)
  const names = arms.map(({ name }) => name)
  if (
    names.length !== REGISTERED_ROWS.length ||
    new Set(names).size !== REGISTERED_ROWS.length ||
    REGISTERED_ROWS.some((name) => !names.includes(name))
  )
    problems.push('every registered row must occur exactly once')
  problems.push(...results.flatMap((result) => result.problems))
  return {
    pass: !problems.length && results.every((result) => result.pass) && arms.every(rowPassesGate),
    problems,
    unavailable: results.flatMap((result) => result.unavailable),
    arms,
    informationOnlyRows: INFORMATION_ONLY_ROWS,
    ...noiseAcceptance(arms, problems),
    repeated: results.flatMap((result) => result.repeated),
  }
}

/**
 * @param {ReturnType<typeof compare>['repeated'][number]['rounds'][number]} round one row's round
 * @returns {string} its verdict and unpaired delta, and that it was not clean
 */
const formatRound = ({ clean, verdict, slowdownPercent }) =>
  verdict +
  (slowdownPercent === undefined
    ? ''
    : ` ${slowdownPercent >= 0 ? '+' : ''}${slowdownPercent.toFixed(2)}%`) +
  (clean ? '' : ' (not clean)')

/** @param {number} percent @returns {string} the percentage with its sign */
const signed = (percent) => `${percent >= 0 ? '+' : ''}${percent.toFixed(2)}%`

/**
 * @param {object} [part] the first startup round or all of them, as `startupOf` compares them
 * @returns {string} baseline to candidate, and the baseline copy against the baseline
 */
const formatStartup = (part) =>
  part
    ? `${(part.oldMedian / 1000).toFixed(1)} to ${(part.newMedian / 1000).toFixed(1)} us ` +
      `${signed(part.slowdownPercent)} (baseline copy ${signed(part.controlPercent)})`
    : 'not recorded'

/** @param {ReturnType<typeof compare>} result @returns {string} per-row bounds and diagnostic delta */
const formatReport = ({
  pass,
  problems,
  unavailable,
  arms,
  noiseAcceptedReasons = {},
  repeated = [],
}) =>
  [
    ...repeated.map(
      ({ name, pass: accepted, rounds }) =>
        `ROUNDS       ${name.padEnd(29)}${rounds.map(formatRound).join(' | ')} => ${accepted ? 'accepted' : 'rejected'}`
    ),
    ...arms.map(
      (arm) =>
        (Object.hasOwn(noiseAcceptedReasons, arm.name)
          ? NOISE_ACCEPTANCE[arm.verdict].label
          : arm.verdict.toUpperCase().padEnd(13)) +
        `${String(arm.name).padEnd(29)}` +
        (Object.hasOwn(INFORMATION_ONLY_ROWS, arm.name) ? 'information only (D167)  ' : '') +
        (arm.ratioInterval
          ? `R [${arm.ratioInterval.lower.toFixed(4)}, ${arm.ratioInterval.upper.toFixed(4)}]  ` +
            `Q [${arm.controlInterval.lower.toFixed(4)}, ${arm.controlInterval.upper.toFixed(4)}]  ` +
            `unpaired ${arm.slowdownPercent >= 0 ? '+' : ''}${arm.slowdownPercent.toFixed(2)}% (information only)` +
            (isArrayRow(arm.name)
              ? `  startup (not judged): first round ${formatStartup(arm.startup?.first)}, ` +
                `all rounds ${formatStartup(arm.startup?.all)}`
              : '')
          : '') +
        (arm.problems.length ? `  ${arm.problems.join('; ')}` : '')
    ),
    ...unavailable.map((name) => `UNAVAILABLE ${name} (no such codec in either tree)`),
    ...problems.map((problem) => `PROBLEM  ${problem}`),
    pass ? 'decoder performance: PASS' : 'decoder performance: FAIL',
  ].join('\n')

/** One round: a fixed seeded collection. Errors remain evidence; no measurement in it is retried or extended. */
class MeasurementCollector {
  /**
   * @param {object} options dependencies
   * @param {{ A: string, C: string, B: string }} options.trees the tree directory of each side
   * @param {string} options.rawDir invocation evidence directory
   * @param {Function} options.run asynchronous subprocess runner with a remaining timeout
   * @param {Function} options.save synchronous evidence writer
   * @param {string} [options.partition] one fixed subset; omitted only for legacy offline fixtures
   * @param {number} [options.seed] unsigned seed, random by default
   * @param {Function} [options.now] monotonic milliseconds
   */
  constructor({
    trees,
    rawDir,
    run,
    save,
    partition,
    seed = randomBytes(4).readUInt32LE(0),
    now = () => performance.now(),
  }) {
    if (partition !== undefined && !Object.hasOwn(PARTITIONS, partition))
      throw new Error('unknown partition')
    Object.assign(this, { trees, rawDir, run, save, seed, now, partition })
    this.arms =
      partition === undefined
        ? ARMS
        : ARMS.filter(({ name }) => PARTITIONS[partition].includes(name))
    this.schedule = createSchedule(seed)
    this.deadlineMs = COLLECTION_DEADLINE_MS
  }

  /**
   * Records the schedule before the first invocation, then collects each block once.
   * @returns {Promise<object>} complete or partial observations, including timeout and error evidence
   */
  async collect() {
    const started = this.now()
    const registration = {
      ...(this.partition !== undefined && { partition: this.partition }),
      workMultipliers: { ...WORK_MULTIPLIERS },
      arrayWarmupRounds: ARRAY_WARMUP_ROUNDS,
      seed: this.seed,
      registeredRows: [...REGISTERED_ROWS],
      schedule: this.schedule,
    }
    this.save(path.join(this.rawDir, 'schedule.json'), `${JSON.stringify(registration, null, 2)}\n`)
    const rows = this.arms.map(({ name }) => ({
      name,
      oldNsPerOp: [],
      newNsPerOp: [],
      baselineControlNsPerOp: [],
      invocations: [],
    }))
    let timedOut = false
    for (let block = 0; block < BLOCKS && !timedOut; block++) {
      for (const [index, arm] of this.arms.entries()) {
        if (timedOut) break
        const row = rows[index]
        for (const side of this.schedule[block]) {
          const remaining = this.deadlineMs - (this.now() - started)
          if (remaining <= 0) {
            timedOut = true
            break
          }
          try {
            const measurement = await this.measure(arm, side, block, remaining)
            row.invocations.push({ ...measurement, block, side })
            if (measurement.available !== 0) row[SIDES[side]].push(measurement[arm.metric])
          } catch (error) {
            row.invocations.push({ block, side, error: error.message })
            if (error.timedOut) {
              timedOut = true
              break
            }
          }
        }
      }
    }
    if (this.now() - started >= this.deadlineMs) timedOut = true
    const unavailableRows = rows.filter(
      (row) =>
        !ARMS.find(({ name }) => name === row.name).required &&
        row.invocations.length === BLOCKS * 3 &&
        row.invocations.every((invocation) => invocation.available === 0 && !invocation.error)
    )
    const unavailable = unavailableRows.map(({ name }) => name)
    return {
      ...registration,
      timedOut,
      arms: rows.filter(({ name }) => !unavailable.includes(name)),
      unavailable,
      unavailableInvocations: unavailableRows,
    }
  }

  /**
   * @param {Arm} arm registered row
   * @param {'A'|'C'|'B'} side A and C hold the baseline, B the candidate
   * @param {number} block zero-based block identity
   * @param {number} timeoutMs remaining collection time
   * @returns {Promise<object>} unmodified parsed benchmark JSON, including every internal round
   * @throws {Error} failed process, invalid metric or timeout, always after preserving raw evidence
   */
  async measure(arm, side, block, timeoutMs) {
    const result = await this.run(this.trees[side], arm.argv, { timeoutMs })
    const { status, stdout, stderr } = result
    const file = path.join(this.rawDir, arm.name.replace(':', '-'), `${block}-${side}.txt`)
    this.save(
      file,
      `$ ${arm.argv.join(' ')}\nexit ${status}\ntimeout ${Boolean(result.timedOut)}\n--- stdout\n${stdout}\n--- stderr\n${stderr}\n`
    )
    if (result.timedOut || status !== 0) {
      const error = new Error(`${arm.name} failed in ${side} (exit ${status}); see ${file}`)
      error.timedOut = Boolean(result.timedOut)
      throw error
    }
    let parsed
    try {
      parsed = JSON.parse(stdout.trim().split('\n').pop())
    } catch {
      throw new Error(`${arm.name} printed no JSON line in ${side}; see ${file}`)
    }
    if (parsed?.available === 0) return parsed
    if (!validSample(parsed?.[arm.metric]))
      throw new Error(`${arm.name} reported no usable ${arm.metric} in ${side}`)
    return parsed
  }
}

/**
 * Measures a partition in one round, and in two more when that round is complete but not clean. A
 * clean round costs nothing extra; an error or a timeout is final.
 * @param {(round: number) => Promise<object>} measure collects one round, numbered from zero
 * @param {Function} [log] report sink
 * @returns {Promise<object>} the first round, with the other two in `repeats` when they were needed
 */
const measureRounds = async (measure, log = () => {}) => {
  const first = await measure(0)
  const { pass, problems } = compare(first)
  if (pass || problems.length) return first
  log(`round 1 of ${ROUNDS} was not clean: measuring ${ROUNDS - 1} more complete rounds`)
  const repeats = []
  for (let round = 1; round < ROUNDS; round++) repeats.push(await measure(round))
  return { ...first, repeats }
}

/**
 * Copies files of the candidate tree over the same paths of another tree, so that a benchmark
 * script the other tree predates runs there as the same bytes.
 * @param {object} options
 * @param {string} options.repoRoot the candidate tree
 * @param {string} options.dir the tree to copy into
 * @param {string[]} options.files paths relative to the tree roots
 * @returns {void}
 * @throws {Error} when a file is missing from the candidate tree
 */
const overlayFiles = ({ repoRoot, dir, files }) => {
  for (const file of files) {
    fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true })
    fs.copyFileSync(path.join(repoRoot, file), path.join(dir, file))
  }
}

/**
 * Extracts a commit into an empty directory, links this tree's dependencies into it and copies the
 * overlay files of this tree over it.
 * @param {object} options
 * @param {string} options.repoRoot the candidate tree
 * @param {string} options.sha the 40-hex commit of the side
 * @param {string} options.dir the directory to fill; anything already there is removed
 * @param {string[]} [options.overlay] files of the candidate tree to copy into the extracted tree
 * @returns {void}
 * @throws {Error} when the commit is not in this checkout, such as a shallow one
 */
const prepareTree = ({ repoRoot, sha, dir, overlay = [] }) => {
  try {
    execFileSync('git', ['cat-file', '-e', `${sha}^{commit}`], { cwd: repoRoot, stdio: 'pipe' })
  } catch {
    throw new Error(`commit ${sha} is not in this checkout; a full-history checkout is required`)
  }

  fs.rmSync(dir, { recursive: true, force: true })
  fs.mkdirSync(dir, { recursive: true })
  const tarball = `${dir}.tar`
  execFileSync('git', ['archive', '--format=tar', `--output=${tarball}`, sha], { cwd: repoRoot })
  execFileSync('tar', ['-xf', tarball, '-C', dir])
  fs.rmSync(tarball)
  fs.symlinkSync(path.join(repoRoot, 'node_modules'), path.join(dir, 'node_modules'), 'dir')
  overlayFiles({ repoRoot, dir, files: overlay })
}

/**
 * Runs a direct command in its own process group. The deadline kills the group, including any
 * descendants, with SIGKILL; it is not a graceful wait that could overrun the collection budget.
 * @param {string} cwd working directory
 * @param {string[]} argv command and arguments
 * @param {object} [options] subprocess dependencies and budget
 * @param {number} [options.timeoutMs] remaining collection milliseconds
 * @param {Function} [options.spawn] process factory
 * @param {Function} [options.kill] process-group signal sender
 * @returns {Promise<{ status: number, stdout: string, stderr: string, timedOut: boolean }>} evidence
 */
const runCommand = (
  cwd,
  argv,
  {
    timeoutMs = COLLECTION_DEADLINE_MS,
    spawn: start = spawn,
    kill = process.kill.bind(process),
  } = {}
) =>
  new Promise((resolve) => {
    const child = start(argv[0], argv.slice(1), {
      cwd,
      detached: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    let stdout = ''
    let stderr = ''
    let timedOut = false
    const timer = setTimeout(
      () => {
        timedOut = true
        try {
          kill(-child.pid, 'SIGKILL')
        } catch (error) {
          if (error.code !== 'ESRCH') stderr += error.message
        }
      },
      Math.max(1, Math.ceil(timeoutMs))
    )
    child.stdout.on('data', (chunk) => {
      stdout += chunk
    })
    child.stderr.on('data', (chunk) => {
      stderr += chunk
    })
    child.on('error', (error) => {
      stderr += error.message
    })
    child.on('close', (status) => {
      clearTimeout(timer)
      resolve({ status: timedOut ? 1 : (status ?? 1), stdout, stderr, timedOut })
    })
  })

/**
 * @param {string[]} argv arguments after the script name
 * @returns {object} strict run or offline options
 * @throws {Error} usage for invalid options
 */
const parseArgs = (argv) => {
  const options = { inputs: [] }
  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i]
    if (flag === '--run' || flag === '--combine') options[flag.slice(2)] = true
    else if (flag === '--input' && argv[i + 1]) options.inputs.push(argv[++i])
    else if (
      ['--role', '--baseline', '--out', '--raw', '--seed', '--partition'].includes(flag) &&
      argv[i + 1] &&
      options[flag.slice(2)] === undefined
    )
      options[flag.slice(2)] = argv[++i]
    else throw new Error(USAGE)
  }
  if (
    options.seed !== undefined &&
    (!/^\d+$/.test(options.seed) || !validSeed(Number(options.seed)))
  )
    throw new Error(USAGE)
  if (
    options.run &&
    !options.combine &&
    !options.inputs.length &&
    ROLES.includes(options.role) &&
    SHA.test(options.baseline ?? '') &&
    Object.hasOwn(PARTITIONS, options.partition ?? '')
  ) {
    return {
      mode: 'run',
      partition: options.partition,
      role: options.role,
      baseline: options.baseline,
      out: options.out ?? DEFAULT_OUT,
      raw: options.raw ?? DEFAULT_RAW,
      seed: options.seed === undefined ? randomBytes(4).readUInt32LE(0) : Number(options.seed),
    }
  }
  if (
    !options.run &&
    options.inputs.length &&
    !options.role &&
    !options.baseline &&
    !options.raw &&
    options.seed === undefined &&
    options.partition === undefined
  ) {
    if (options.combine || options.inputs.length > 1)
      return { mode: 'combine', inputs: options.inputs, out: options.out }
    if (!options.out) return { mode: 'input', input: options.inputs[0] }
  }
  throw new Error(USAGE)
}

/**
 * @param {*} input a partition record
 * @returns {string} the comparison's role and the commits it compares
 */
const formatIdentity = (input) => {
  const { role, baselineSha, candidateSha } = input ?? {}
  return `decoder comparison: role ${role}, baseline ${baselineSha}, candidate ${candidateSha}`
}

/**
 * Appends the comparison's role and commits, the rows accepted as runner noise with verdict and
 * reason, every round of the partitions measured three times, and the startup of the array rows, to
 * the GitHub job summary.
 * @param {string} file summary path from GITHUB_STEP_SUMMARY
 * @param {ReturnType<typeof combine>} result combined verdict
 * @param {object} identity a partition record naming the role and commits
 * @returns {void}
 */
const appendStepSummary = (file, { arms, noiseAcceptedReasons, repeated }, identity) => {
  const rows = Object.entries(noiseAcceptedReasons).map(
    ([name, { verdict, reason }]) => `| ${name} | ${verdict} | ${reason} |`
  )
  const table = rows.length
    ? ['| Row | Verdict | Reason |', '| --- | --- | --- |', ...rows]
    : ['None.']
  const rounds = repeated.length
    ? [
        '| Row | Round 1 | Round 2 | Round 3 | Result |',
        '| --- | --- | --- | --- | --- |',
        ...repeated.map(
          ({ name, pass, rounds }) =>
            `| ${name} | ${rounds.map(formatRound).join(' | ')} | ${pass ? 'accepted' : 'rejected'} |`
        ),
      ]
    : ['None: every first round was clean.']
  const lines = [formatIdentity(identity), '', '### Decoder rows accepted as runner noise', '']
  const repeats = ['', '### Decoder partitions measured in three rounds', '', ...rounds]
  const arrayRows = arms.filter(({ name }) => isArrayRow(String(name)))
  const startup = [
    '',
    '### Array row startup (not judged)',
    '',
    "Baseline to candidate, in the first measured round with the row's outcome.",
    '',
    '| Row | First startup round | All ten |',
    '| --- | --- | --- |',
    ...arrayRows.map(
      (arm) =>
        `| ${arm.name} | ${formatStartup(arm.startup?.first)} | ${formatStartup(arm.startup?.all)} |`
    ),
  ]
  fs.appendFileSync(file, `${[...lines, ...table, ...repeats, ...startup].join('\n')}\n`)
}

/** @param {string} file @param {string} text @returns {void} writes evidence with parent directories */
const saveFile = (file, text) => {
  fs.mkdirSync(path.dirname(file), { recursive: true })
  fs.writeFileSync(file, text)
}

/**
 * @param {string[]} argv arguments after the script name
 * @param {Function} [log] report sink
 * @param {object} [env] environment; --combine appends to its GITHUB_STEP_SUMMARY when set
 * @returns {Promise<number>} zero for complete accepted evidence with no proven regression
 */
const main = async (argv, log = console.log, env = process.env) => {
  let extracted = false
  try {
    const options = parseArgs(argv)
    parseExceptions(JSON.parse(fs.readFileSync(EXCEPTIONS_FILE, 'utf8')))
    let input
    if (options.mode === 'combine')
      input = options.inputs.map((file) => JSON.parse(fs.readFileSync(file, 'utf8')))
    else if (options.mode === 'input') input = JSON.parse(fs.readFileSync(options.input, 'utf8'))
    else {
      const git = (...args) => execFileSync('git', args, { cwd: REPO_ROOT }).toString().trim()
      if (git('status', '--porcelain', '--untracked-files=no'))
        throw new Error('the candidate is measured from HEAD: commit the changes first')
      const candidateSha = git('rev-parse', 'HEAD')
      extracted = true
      for (const [side, dir] of Object.entries(SIDE_DIRS))
        prepareTree({
          repoRoot: REPO_ROOT,
          sha: side === 'B' ? candidateSha : options.baseline,
          dir,
          overlay: OVERLAY_FILES,
        })
      input = await measureRounds(async (round) => {
        const collector = new MeasurementCollector({
          trees: SIDE_DIRS,
          rawDir: round ? path.join(options.raw, `round-${round + 1}`) : options.raw,
          partition: options.partition,
          seed: (options.seed + round) >>> 0,
          run: runCommand,
          save: saveFile,
        })
        return {
          role: options.role,
          baselineSha: options.baseline,
          candidateSha,
          node: process.version,
          commands: Object.fromEntries(ARMS.map((arm) => [arm.name, arm.argv.join(' ')])),
          ...(await collector.collect()),
        }
      }, log)
    }
    const result = options.mode === 'combine' ? combine(input) : compare(input)
    const identity = options.mode === 'combine' ? input[0] : input
    if (options.mode === 'combine' && options.out) {
      const { role, baselineSha, candidateSha } = identity ?? {}
      const record = { role, baselineSha, candidateSha, partitions: input, result }
      saveFile(options.out, `${JSON.stringify(record, null, 2)}\n`)
    }
    if (options.mode === 'combine' && env.GITHUB_STEP_SUMMARY)
      appendStepSummary(env.GITHUB_STEP_SUMMARY, result, identity)
    if (options.mode === 'run')
      saveFile(options.out, `${JSON.stringify({ ...input, result }, null, 2)}\n`)
    log(formatIdentity(identity))
    log(formatReport(result))
    return result.pass ? 0 : 1
  } catch (error) {
    log(error.message)
    return 1
  } finally {
    if (extracted)
      for (const dir of Object.values(SIDE_DIRS)) fs.rmSync(dir, { recursive: true, force: true })
  }
}

if (require.main === module)
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code
  })

module.exports = {
  ARMS,
  INFORMATION_ONLY_ROWS,
  PARTITIONS,
  SIDE_DIRS,
  WORK_MULTIPLIERS,
  MeasurementCollector,
  combine,
  compare,
  formatReport,
  main,
  measureRounds,
  medianInterval,
  createSchedule,
  overlayFiles,
  parseArgs,
  parseExceptions,
  prepareTree,
  runCommand,
  validateInput,
}
