const fs = require('fs')
const os = require('os')
const path = require('path')
const {
  ARMS,
  INFORMATION_ONLY_ROWS,
  PARTITIONS,
  WORK_MULTIPLIERS,
  MeasurementCollector,
  combine,
  compare,
  createSchedule,
  formatReport,
  main,
  measureRounds,
  parseArgs,
} = require('../compareDecoderBounds')

const D167_ROWS = [
  'frame-decode:1m',
  'frame-decode:64b',
  'frame-decode:coalesced',
  'frame-decode:64k',
  'frame-decode:byte-chunks',
]

const EXPECTED = {
  'frame-1m': ['frame-decode:1m'],
  'frame-other': ['64b', '64k', 'coalesced', 'byte-chunks'].map((s) => `frame-decode:${s}`),
  'batch-array': [
    ...['uncompressed', 'gzip', 'zstd', 'lz4', 'snappy'].map((s) => `record-batch:${s}`),
    ...[
      'readArray',
      'record-headers',
      'readUVarIntArray',
      'readArrayAsync',
      'readUVarIntArrayAsync',
    ].map((s) => `array-decode:${s}`),
  ],
}

/** @returns {object[]} deterministic complete partition evidence, with different seeds */
const evidence = () =>
  Object.entries(EXPECTED).map(([partition, names], index) => {
    const seed = 42 + index
    const schedule = createSchedule(seed)
    return {
      partition,
      role: 'pr',
      baselineSha: 'a'.repeat(40),
      candidateSha: 'b'.repeat(40),
      node: 'v26.0.0',
      seed,
      schedule,
      registeredRows: ARMS.map(({ name }) => name),
      workMultipliers: WORK_MULTIPLIERS,
      timedOut: false,
      unavailable: [],
      arms: names.map((name) => {
        const arm = ARMS.find((arm) => arm.name === name)
        return {
          name,
          oldNsPerOp: Array(30).fill(100),
          newNsPerOp: Array(30).fill(100),
          baselineControlNsPerOp: Array(30).fill(100),
          invocations: schedule.flatMap((order, block) =>
            order.map((side) => ({
              side,
              block,
              workMultiplier: WORK_MULTIPLIERS[name],
              [arm.metric]: 100,
              roundNsPerOp: Array(arm.metric === 'nsPerFrame' ? 7 : 5).fill(100),
              ...(arm.metric === 'nsPerFrame' && { warmupRoundNsPerOp: [100, 100, 100] }),
            }))
          ),
        }
      }),
    }
  })

/**
 * @param {object} startup ns per decode of the startup rounds of each side; the first round takes twice that
 * @returns {object[]} evidence whose array rows record their startup
 */
const startupEvidence = (startup) =>
  evidence().map((input) => {
    for (const { invocations } of input.arms.filter(({ name }) => name.startsWith('array-')))
      for (const invocation of invocations) {
        const ns = startup[invocation.side]
        invocation.warmupRoundNsPerOp = [2 * ns, ...Array(9).fill(ns)]
      }
    return { ...input, arrayWarmupRounds: 10 }
  })

/** @param {object} row paired row @param {string} side A/C/B @param {number[]} samples @returns {void} */
const setSamples = (row, side, samples) => {
  const fields = { A: 'oldNsPerOp', C: 'baselineControlNsPerOp', B: 'newNsPerOp' }
  const { metric } = ARMS.find(({ name }) => name === row.name)
  row[fields[side]] = samples
  for (const invocation of row.invocations.filter((invocation) => invocation.side === side)) {
    invocation[metric] = samples[invocation.block]
    invocation.roundNsPerOp.fill(samples[invocation.block])
  }
}

/** @param {string} partition @param {Function} now @param {Function} advance @returns {object} fake collector */
const collectorFor = (partition, now = () => 0, advance = () => {}) => {
  const calls = []
  const saved = new Map()
  const collector = new MeasurementCollector({
    partition,
    trees: { A: 'OLD', C: 'CONTROL', B: 'NEW' },
    rawDir: 'raw',
    seed: 42,
    now,
    save: (file, text) => saved.set(file, text),
    run: async (_cwd, argv, { timeoutMs }) => {
      calls.push({ argv, timeoutMs })
      advance()
      const arm = ARMS.find((arm) => arm.argv.join(' ') === argv.join(' '))
      const sample = {
        available: 1,
        workMultiplier: WORK_MULTIPLIERS[arm.name],
        [arm.metric]: 100,
        roundNsPerOp: Array(arm.metric === 'nsPerFrame' ? 7 : 5).fill(100),
        ...(arm.metric === 'nsPerFrame' && { warmupRoundNsPerOp: [100, 100, 100] }),
        ...(arm.name.startsWith('array-') && { warmupRoundNsPerOp: Array(10).fill(100) }),
      }
      return { status: 0, stdout: JSON.stringify(sample), stderr: '' }
    },
  })
  return { collector, calls, saved }
}

/** Changes one round makes to its partition's first row, by what the round then shows. */
const SHOWS = {
  clean: () => {},
  slow: ({ arms }) => setSamples(arms[0], 'B', Array(30).fill(107)),
  unmeasured: ({ arms }) => setSamples(arms[0], 'C', Array(30).fill(106)),
  'another row slow': ({ arms }) => setSamples(arms[1], 'B', Array(30).fill(107)),
  error: ({ arms }) => (arms[0].invocations[0].error = 'control failed'),
}

/** @param {...string} shows keys of `SHOWS`, one per round @returns {object[]} batch-array rounds */
const roundsOf = (...shows) =>
  shows.map((show) => {
    const round = evidence()[2]
    SHOWS[show](round)
    return round
  })

/** @param {...string} shows keys of `SHOWS` @returns {object[]} evidence with batch-array repeated */
const repeatedEvidence = (...shows) => {
  const [first, ...repeats] = roundsOf(...shows)
  return [...evidence().slice(0, 2), { ...first, repeats }]
}

describe('Decoder measurement partitions', () => {
  it('passes strict A/A interval-only INVALID rows at equal medians under D171 in compare and combine', () => {
    const inputs = evidence()
    const input = inputs.find(({ partition }) => partition === 'batch-array')
    const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
    setSamples(row, 'C', [...Array(23).fill(100), ...Array(7).fill(106)])
    for (const result of [compare(input), combine(inputs)]) {
      expect(result.problems).toEqual([])
      expect(result.arms.find(({ name }) => name === row.name)).toMatchObject({
        verdict: 'invalid',
        problems: ['A/A interval outside [0.95, 1.05]'],
        oldMedian: 100,
        newMedian: 100,
      })
      expect(result.pass).toBe(true)
      expect(result.noiseAcceptedRows).toEqual([row.name])
      expect(formatReport(result)).toContain(`INVALID (noise; median within 5%, D171) ${row.name}`)
    }
  })

  it('accepts strict spread-only INVALID rows through median 1.05 but rejects 1.051 under D171', () => {
    for (const side of ['A', 'C', 'B']) {
      for (const [newMedian, pass] of [
        [104.9, true],
        [105, true],
        [105.1, false],
      ]) {
        const inputs = evidence()
        const input = inputs.find(({ partition }) => partition === 'batch-array')
        const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
        setSamples(row, 'B', Array(30).fill(newMedian))
        const samples = Array(30).fill(side === 'B' ? newMedian : 100)
        samples[28] = samples[29] = 130
        setSamples(row, side, samples)
        for (const result of [compare(input), combine(inputs)]) {
          expect(result.problems).toEqual([])
          expect(result.arms.find(({ name }) => name === row.name)).toMatchObject({
            verdict: 'invalid',
            problems: ['spread exceeds fifteen percent'],
            oldMedian: 100,
            newMedian,
          })
          expect(result.pass).toBe(pass)
          expect(result.noiseAcceptedRows).toEqual(pass ? [row.name] : [])
          expect(formatReport(result).includes('noise; median within 5%, D171')).toBe(pass)
        }
      }
    }
  })

  it('accepts both named noise problems together but keeps unpaired control-median calibration blocking', () => {
    const inputs = evidence()
    const input = inputs.find(({ partition }) => partition === 'batch-array')
    const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
    setSamples(row, 'C', [...Array(23).fill(100), ...Array(7).fill(120)])
    for (const result of [compare(input), combine(inputs)]) {
      expect(result.arms.find(({ name }) => name === row.name).problems).toEqual([
        'A/A interval outside [0.95, 1.05]',
        'spread exceeds fifteen percent',
      ])
      expect(result.pass).toBe(true)
      expect(result.noiseAcceptedRows).toEqual([row.name])
    }
    setSamples(row, 'C', Array(30).fill(106))
    for (const result of [compare(input), combine(inputs)]) {
      expect(result.arms.find(({ name }) => name === row.name).problems).toEqual([
        'A/A interval outside [0.95, 1.05]',
        'A/A median outside five percent',
      ])
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
    }
  })

  it('keeps structural row and schedule errors missing evidence timeouts and partition errors blocking with D171 noise', () => {
    const mutations = [
      (inputs, input, row) => row.invocations.pop(),
      (inputs, input, row) => (row.invocations[0].error = 'control failed'),
      (inputs, input) => input.schedule[0].reverse(),
      (inputs, input) => input.arms.pop(),
      (inputs, input) => (input.timedOut = true),
      (inputs, input) => (input.partition = 'unknown'),
      (inputs, input) => delete input.workMultipliers,
    ]
    for (const mutate of mutations) {
      const inputs = evidence()
      const input = inputs.find(({ partition }) => partition === 'batch-array')
      const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
      setSamples(row, 'C', [...Array(23).fill(100), ...Array(7).fill(106)])
      expect(compare(input).pass).toBe(true)
      expect(combine(inputs).pass).toBe(true)
      mutate(inputs, input, row)
      for (const result of [compare(input), combine(inputs)]) {
        expect(result.problems.length).toBeGreaterThan(0)
        expect(result.pass).toBe(false)
      }
    }
    const inputs = evidence()
    const input = inputs.find(({ partition }) => partition === 'batch-array')
    setSamples(input.arms[0], 'C', [...Array(23).fill(100), ...Array(7).fill(106)])
    for (const invalid of [inputs.slice(1), [...inputs, inputs[0]]]) {
      expect(combine(invalid).pass).toBe(false)
      expect(combine(invalid).problems).toContain('all three partitions are required')
    }
  })

  it('keeps non-finite paired ratios INVALID and blocking under D171', () => {
    const inputs = evidence()
    const input = inputs.find(({ partition }) => partition === 'batch-array')
    const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
    setSamples(row, 'A', Array(30).fill(Number.MIN_VALUE))
    setSamples(row, 'C', Array(30).fill(Number.MIN_VALUE))
    setSamples(row, 'B', [...Array(23).fill(Number.MIN_VALUE), ...Array(7).fill(100)])
    for (const result of [compare(input), combine(inputs)]) {
      expect(result.problems).toEqual([])
      expect(result.arms.find(({ name }) => name === row.name)).toMatchObject({
        verdict: 'invalid',
        problems: ['non-finite paired ratio'],
      })
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
    }
  })

  it('accepts a valid noise-only INCONCLUSIVE row at its median bound in compare and combine', () => {
    const inputs = evidence()
    const input = inputs.find(({ partition }) => partition === 'batch-array')
    const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
    setSamples(row, 'B', [...Array(23).fill(100), ...Array(7).fill(106)])
    for (const result of [compare(input), combine(inputs)]) {
      expect(result.problems).toEqual([])
      expect(result.arms.find(({ name }) => name === row.name)).toMatchObject({
        verdict: 'inconclusive',
        problems: [],
        oldMedian: 100,
        newMedian: 100,
      })
      expect(result.pass).toBe(true)
      expect(result.noiseAcceptedRows).toEqual([row.name])
      expect(result.noiseAcceptedReasons).toEqual({
        [row.name]: {
          verdict: 'inconclusive',
          reason: 'D194: noise-only inconclusive, median within 5 %',
        },
      })
      expect(formatReport(result)).toContain(
        `INCONCLUSIVE (noise; median within 5%, D194) ${row.name}`
      )
    }
  })

  it('keeps valid strict FAIL and REGRESSION verdicts blocking under D171', () => {
    for (const [verdict, A, B] of [
      [
        'fail',
        [...Array(15).fill(100), ...Array(15).fill(114)],
        [114, ...Array(14).fill(105), ...Array(15).fill(119.7)],
      ],
      ['regression', Array(30).fill(100), Array(30).fill(106)],
    ]) {
      const inputs = evidence()
      const input = inputs.find(({ partition }) => partition === 'batch-array')
      const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
      setSamples(row, 'A', A)
      setSamples(row, 'C', A)
      setSamples(row, 'B', B)
      for (const result of [compare(input), combine(inputs)]) {
        expect(result.problems).toEqual([])
        expect(result.arms.find(({ name }) => name === row.name)).toMatchObject({
          verdict,
          problems: [],
        })
        expect(result.pass).toBe(false)
        expect(result.noiseAcceptedRows).toEqual([])
        expect(formatReport(result)).not.toContain('noise; median within 5%, D171')
      }
    }
  })

  it('preserves information-only INVALID acceptance above five percent without claiming D171 acceptance', () => {
    const inputs = evidence()
    for (const input of inputs.filter(({ partition }) => partition !== 'batch-array')) {
      for (const row of input.arms) {
        setSamples(row, 'C', Array(30).fill(106))
        setSamples(row, 'B', Array(30).fill(120))
      }
      const result = compare(input)
      expect(result.pass).toBe(true)
      expect(result.arms.every(({ verdict }) => verdict === 'invalid')).toBe(true)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(formatReport(result)).toContain('information only (D167)')
      expect(formatReport(result)).not.toContain('noise; median within 5%, D171')
    }
    expect(combine(inputs).pass).toBe(true)
    expect(combine(inputs).noiseAcceptedRows).toEqual([])
  })

  it('records D171 accepted strict rows in the combined summary while preserving INVALID verdicts', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-d171-'))
    try {
      const inputs = evidence()
      const input = inputs.find(({ partition }) => partition === 'batch-array')
      const row = input.arms.find(({ name }) => name === 'record-batch:uncompressed')
      setSamples(row, 'C', [...Array(23).fill(100), ...Array(7).fill(106)])
      const files = inputs.map((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return file
      })
      const out = path.join(dir, 'summary.json')
      const lines = []
      expect(
        await main(
          ['--combine', ...files.flatMap((file) => ['--input', file]), '--out', out],
          (line) => lines.push(line)
        )
      ).toBe(0)
      const summary = JSON.parse(fs.readFileSync(out, 'utf8'))
      expect(summary.result.noiseAcceptedRows).toEqual([row.name])
      expect(summary.result.arms.find(({ name }) => name === row.name).verdict).toBe('invalid')
      expect(summary.partitions).toEqual(inputs)
      expect(lines.join('\n')).toContain(`INVALID (noise; median within 5%, D171) ${row.name}`)
      expect(lines.join('\n')).toContain('decoder performance: PASS')
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('freezes exactly the five D167 and D168 frame rows as information only with hosted-runner noise reasons', () => {
    expect(Object.keys(INFORMATION_ONLY_ROWS)).toEqual(D167_ROWS)
    expect(Object.isFrozen(INFORMATION_ONLY_ROWS)).toBe(true)
    for (const [name, reason] of Object.entries(INFORMATION_ONLY_ROWS)) {
      expect(reason).toMatch(/D167/)
      expect(reason).toMatch(/GitHub-hosted/)
      expect(reason).toMatch(/A\/A unstable/)
      if (['frame-decode:64k', 'frame-decode:byte-chunks'].includes(name))
        expect(reason).toMatch(/^D168 \(extends D167\)/)
      else expect(reason).toMatch(/C as noisy as B/)
    }
  })

  it('reports INVALID D167 rows as information only while ordinary INVALID rows fail', () => {
    for (const { name } of ARMS) {
      const input = evidence().find((input) => input.arms.some((row) => row.name === name))
      setSamples(
        input.arms.find((row) => row.name === name),
        'C',
        Array(30).fill(106)
      )
      const result = compare(input)
      expect(result.problems).toEqual([])
      expect(result.arms.find((row) => row.name === name)).toMatchObject({ verdict: 'invalid' })
      expect(result.pass).toBe(D167_ROWS.includes(name))
      const line = formatReport(result)
        .split('\n')
        .find((line) => line.includes(name))
      expect(line).toContain('INVALID')
      if (D167_ROWS.includes(name)) expect(line).toContain('information only (D167)')
      else expect(line).not.toContain('information only (D167)')
    }
  })

  it('fails a valid REGRESSION on each D167 information-only row', () => {
    for (const name of D167_ROWS) {
      const input = evidence().find((input) => input.arms.some((row) => row.name === name))
      const row = input.arms.find((row) => row.name === name)
      setSamples(row, 'C', Array(30).fill(106))
      expect(compare(input).pass).toBe(true)
      setSamples(row, 'C', Array(30).fill(100))
      setSamples(row, 'B', Array(30).fill(106))
      const result = compare(input)
      expect(result.problems).toEqual([])
      expect(result.pass).toBe(false)
      expect(result.arms.find((row) => row.name === name)).toMatchObject({
        verdict: 'regression',
        problems: [],
        ratioInterval: { lower: 1.06, upper: 1.06, k: 7, alpha: 0.05 / 30 },
      })
      const line = formatReport(result)
        .split('\n')
        .find((line) => line.includes(name))
      expect(line).toContain('REGRESSION')
      expect(line).toContain('information only (D167)')
    }
  })

  it('waives PASS and INCONCLUSIVE but fails a valid FAIL on D167 information-only rows', () => {
    for (const name of D167_ROWS) {
      const input = evidence().find((input) => input.arms.some((row) => row.name === name))
      const row = input.arms.find((row) => row.name === name)
      for (const [verdict, A, B] of [
        ['pass', Array(30).fill(100), Array(30).fill(100)],
        ['inconclusive', Array(30).fill(100), [...Array(23).fill(100), ...Array(7).fill(106)]],
        [
          'fail',
          [...Array(15).fill(100), ...Array(15).fill(114)],
          [114, ...Array(14).fill(105), ...Array(15).fill(119.7)],
        ],
      ]) {
        setSamples(row, 'A', A)
        setSamples(row, 'C', A)
        setSamples(row, 'B', B)
        const result = compare(input)
        expect(result.pass).toBe(verdict !== 'fail')
        expect(result.arms.find((row) => row.name === name)).toMatchObject({
          verdict,
          problems: [],
        })
        const combined = evidence()
        const combinedRow = combined.flatMap(({ arms }) => arms).find((row) => row.name === name)
        setSamples(combinedRow, 'A', A)
        setSamples(combinedRow, 'C', A)
        setSamples(combinedRow, 'B', B)
        expect(combine(combined).pass).toBe(verdict !== 'fail')
        const line = formatReport(result)
          .split('\n')
          .find((line) => line.includes(name))
        expect(line).toContain(verdict.toUpperCase())
        expect(line).toContain('information only (D167)')
      }
    }
  })

  it('combines D167 noise without waiving ordinary INVALID rows or any valid REGRESSION', () => {
    for (const { name } of ARMS) {
      const inputs = evidence()
      const rows = inputs.flatMap(({ arms }) => arms)
      for (const row of rows.filter(({ name }) => D167_ROWS.includes(name)))
        setSamples(row, 'C', Array(30).fill(106))
      expect(combine(inputs).pass).toBe(true)
      expect(combine(inputs).arms).toHaveLength(15)
      const row = rows.find((row) => row.name === name)
      setSamples(row, 'C', Array(30).fill(106))
      expect(combine(inputs).pass).toBe(D167_ROWS.includes(name))
      setSamples(row, 'C', Array(30).fill(100))
      setSamples(row, 'B', Array(30).fill(106))
      const result = combine(inputs)
      expect(result.pass).toBe(false)
      expect(result.arms.find((row) => row.name === name)).toMatchObject({
        verdict: 'regression',
        problems: [],
      })
    }
  })

  it('records the D167 information-only list and reasons in the summary with all fifteen rows', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-d167-'))
    try {
      const inputs = evidence()
      for (const input of inputs) {
        for (const row of input.arms.filter(({ name }) => D167_ROWS.includes(name)))
          setSamples(row, 'C', Array(30).fill(106))
        expect(Object.keys(compare(input).informationOnlyRows)).toEqual(D167_ROWS)
      }
      const files = inputs.map((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return file
      })
      const out = path.join(dir, 'summary.json')
      const lines = []
      expect(
        await main(
          ['--combine', ...files.flatMap((file) => ['--input', file]), '--out', out],
          (line) => lines.push(line)
        )
      ).toBe(0)
      const summary = JSON.parse(fs.readFileSync(out, 'utf8'))
      expect(summary.result.informationOnlyRows).toEqual(INFORMATION_ONLY_ROWS)
      expect(Object.keys(summary.result.informationOnlyRows)).toEqual(D167_ROWS)
      expect(summary.result.arms).toHaveLength(15)
      expect(summary.partitions).toEqual(inputs)
      for (const input of summary.partitions) expect(input.registeredRows).toHaveLength(15)
      expect(lines.join('\n')).toContain('decoder performance: PASS')
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('fixes all fifteen work multipliers and passes and records them without changing units', async () => {
    expect(WORK_MULTIPLIERS).toEqual(
      Object.fromEntries(
        ARMS.map(({ name }) => [
          name,
          name === 'frame-decode:1m'
            ? 64
            : name.startsWith('frame-decode:') || name === 'record-batch:uncompressed'
              ? 16
              : ['record-batch:gzip', 'record-batch:zstd'].includes(name)
                ? 2
                : 1,
        ])
      )
    )
    for (const partition of Object.keys(EXPECTED)) {
      const { collector, calls, saved } = collectorFor(partition)
      const input = await collector.collect()
      expect(input.workMultipliers).toEqual(WORK_MULTIPLIERS)
      expect(JSON.parse(saved.get(path.join('raw', 'schedule.json'))).workMultipliers).toEqual(
        WORK_MULTIPLIERS
      )
      for (const { argv } of calls) {
        const arm = ARMS.find((arm) => arm.argv.join(' ') === argv.join(' '))
        expect(argv[argv.indexOf('--work-multiplier') + 1]).toBe(String(WORK_MULTIPLIERS[arm.name]))
      }
      expect(input.arms.every((row) => row.oldNsPerOp.every((n) => n === 100))).toBe(true)
    }
    const inputs = evidence()
    delete inputs[0].workMultipliers
    expect(combine(inputs).pass).toBe(false)
    const changed = evidence()
    changed[0].arms[0].invocations[0].workMultiplier = 1
    expect(combine(changed).pass).toBe(false)
  })

  it('collects exactly each partition rows with its own balanced thirty-block schedule and m fifteen', async () => {
    expect(PARTITIONS).toEqual(EXPECTED)
    for (const partition of Object.keys(EXPECTED)) {
      const { collector, calls } = collectorFor(partition)
      const input = await collector.collect()
      expect(input.partition).toBe(partition)
      expect(input.arms.map(({ name }) => name)).toEqual(EXPECTED[partition])
      expect(calls).toHaveLength(EXPECTED[partition].length * 30 * 3)
      const result = compare({ ...evidence().find((p) => p.partition === partition), ...input })
      expect(result.pass).toBe(true)
      for (const arm of result.arms) {
        expect(arm.ratioInterval).toMatchObject({ alpha: 0.05 / 30, k: 7 })
        expect(arm.controlInterval).toMatchObject({ alpha: 0.05 / 30, k: 7 })
      }
    }
  })

  it('a slower array startup passes and is in the log and the job summary, and a steady loss of 6 % still fails', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-startup-'))
    try {
      const argv = startupEvidence({ A: 400000, C: 404000, B: 480000 }).flatMap((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return ['--input', file]
      })
      const summary = path.join(dir, 'summary.md')
      const lines = []
      const env = { GITHUB_STEP_SUMMARY: summary }
      expect(await main(argv, (line) => lines.push(line), env)).toBe(0)
      const first = '800.0 to 960.0 us +20.00% (baseline copy +1.00%)'
      const all = '440.0 to 528.0 us +20.00% (baseline copy +1.00%)'
      const printed = `startup (not judged): first round ${first}, all rounds ${all}`
      expect(lines.join('\n').split(printed)).toHaveLength(6)
      const text = fs.readFileSync(summary, 'utf8')
      expect(text).toContain('### Array row startup (not judged)')
      expect(text.split(` | ${first} | ${all} |`)).toHaveLength(6)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
    for (const { name } of ARMS.filter(({ name }) => name.startsWith('array-'))) {
      const steady = startupEvidence({ A: 400000, C: 400000, B: 400000 })
      setSamples(
        steady[2].arms.find((row) => row.name === name),
        'B',
        Array(30).fill(106)
      )
      expect(combine(steady)).toMatchObject({ pass: false, problems: [] })
    }
  })

  it('a lost or short array startup fails, and a record from before it stays readable', () => {
    for (const lose of [
      (invocation) => delete invocation.warmupRoundNsPerOp,
      (invocation) => invocation.warmupRoundNsPerOp.pop(),
    ]) {
      for (const lost of ['A', 'C', 'B']) {
        const [, , input] = startupEvidence({ A: 100, C: 100, B: 100 })
        const row = input.arms.find(({ name }) => name === 'array-decode:readUVarIntArray')
        lose(row.invocations.find(({ side }) => side === lost))
        expect(compare(input).pass).toBe(false)
        expect(compare(input).problems).toEqual([expect.stringContaining('invalid invocation')])
      }
    }
    const [, , unannounced] = startupEvidence({ A: 100, C: 100, B: 100 })
    delete unannounced.arrayWarmupRounds
    expect(compare(unannounced).pass).toBe(false)
    const older = combine(evidence())
    expect(older.pass).toBe(true)
    expect(formatReport(older).split('first round not recorded')).toHaveLength(6)
  })

  it('combines only complete disjoint partitions from the same trees and keeps all fifteen rows', () => {
    const valid = combine(evidence())
    expect(valid.pass).toBe(true)
    expect(valid.arms).toHaveLength(15)
    const mutations = [
      (p) => p.pop(),
      (p) => p.push(p[0]),
      (p) => p[0].arms.push(p[0].arms[0]),
      (p) => p[1].arms.push(p[0].arms[0]),
      (p) => p[2].arms.pop(),
      (p) => (p[0].candidateSha = 'c'.repeat(40)),
      (p) => (p[0].node = 'v24.0.0'),
      (p) => (p[0].timedOut = true),
      (p) => p[0].schedule[0].reverse(),
    ]
    for (const mutate of mutations) {
      const inputs = evidence()
      mutate(inputs)
      expect(combine(inputs).pass).toBe(false)
    }
    const absent = evidence()
    const optional = absent[2].arms.find((r) => r.name === 'record-batch:gzip')
    absent[2].arms = absent[2].arms.filter((r) => r !== optional)
    absent[2].unavailable = [optional.name]
    absent[2].unavailableInvocations = [
      {
        name: optional.name,
        invocations: optional.invocations.map(({ side, block }) => ({ side, block, available: 0 })),
      },
    ]
    expect(combine(absent).pass).toBe(false)
  })

  it.each([
    [false, 'a loss of 7 % in every round', ['slow', 'slow', 'slow']],
    [false, 'a loss in two rounds', ['slow', 'clean', 'slow']],
    [false, 'two rounds without a valid measurement', ['unmeasured', 'unmeasured', 'clean']],
    [false, 'one round with a loss and one unmeasured', ['slow', 'unmeasured', 'clean']],
    [true, 'a loss in one round', ['slow', 'clean', 'clean']],
    [true, 'one round without a valid measurement', ['unmeasured', 'clean', 'clean']],
    [true, 'another row in each noisy round', ['slow', 'another row slow', 'clean']],
  ])('three rounds pass %s: %s', (pass, _, shows) => {
    const inputs = repeatedEvidence(...shows)
    expect(compare(inputs[2])).toMatchObject({ pass, problems: [] })
    expect(combine(inputs)).toMatchObject({ pass, problems: [] })
    expect(combine(inputs).arms).toHaveLength(15)
  })

  it('three rounds fail on an error in any round, a missing round, a clean first one or other commits', () => {
    const other = repeatedEvidence('slow', 'clean', 'clean')
    other[2].repeats[1].candidateSha = 'c'.repeat(40)
    for (const [inputs, problem] of [
      [repeatedEvidence('slow', 'clean', 'error'), /^round 3: .*invalid invocation 0/],
      [repeatedEvidence('slow', 'clean'), /needs 3 rounds/],
      [repeatedEvidence('clean', 'clean', 'clean'), /clean first round is not repeated/],
      [other, /candidateSha differs across rounds/],
    ]) {
      expect(combine(inputs).pass).toBe(false)
      expect(combine(inputs).problems).toEqual([expect.stringMatching(problem)])
    }
  })

  it('measures two more rounds only after a complete first round that is not clean', async () => {
    for (const [first, measured] of [
      ['clean', [0]],
      ['error', [0]],
      ['slow', [0, 1, 2]],
    ]) {
      const rounds = roundsOf(first, 'clean', 'clean')
      const calls = []
      const input = await measureRounds(async (round) => {
        calls.push(round)
        return rounds[round]
      })
      expect(calls).toEqual(measured)
      expect(input).toEqual(
        measured.length === 1 ? rounds[0] : { ...rounds[0], repeats: rounds.slice(1) }
      )
    }
  })

  it('keeps every round in the combined record, the report and the job summary', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-rounds-'))
    try {
      const inputs = repeatedEvidence('slow', 'clean', 'unmeasured')
      const argv = inputs.flatMap((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return ['--input', file]
      })
      const [out, summary] = [path.join(dir, 'combined.json'), path.join(dir, 'summary.md')]
      const lines = []
      const env = { GITHUB_STEP_SUMMARY: summary }
      expect(await main([...argv, '--out', out], (line) => lines.push(line), env)).toBe(1)
      expect(JSON.parse(fs.readFileSync(out, 'utf8')).partitions).toEqual(inputs)
      const rounds = ['regression +7.00% (not clean)', 'pass +0.00%', 'invalid +0.00% (not clean)']
      expect(lines.join('\n')).toContain(`${rounds.join(' | ')} => rejected`)
      const text = fs.readFileSync(summary, 'utf8')
      expect(text).toContain(`| record-batch:uncompressed | ${rounds.join(' | ')} | rejected |`)
      expect(text.match(/\| accepted \|/g)).toHaveLength(9)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('starts a separate twenty-five minute clock per partition and propagates one timeout globally', async () => {
    let clock = 0
    const first = collectorFor(
      'frame-1m',
      () => clock,
      () => {
        clock += 25 * 60 * 1000
      }
    )
    const timedOut = await first.collector.collect()
    expect(timedOut.timedOut).toBe(true)
    expect(first.calls).toHaveLength(1)
    const second = collectorFor(
      'frame-other',
      () => clock,
      () => {
        clock++
      }
    )
    const collected = await second.collector.collect()
    expect(second.calls[0].timeoutMs).toBe(25 * 60 * 1000)
    expect(collected.timedOut).toBe(false)
    const inputs = startupEvidence({ A: 100, C: 100, B: 100 })
    inputs[0] = { ...inputs[0], ...timedOut }
    expect(combine(inputs).pass).toBe(false)
    expect(combine(inputs).problems).toContain('collection timed out')
  })

  it('requires a run partition and combines offline files without collecting again', async () => {
    const run = ['--run', '--role', 'pr', '--baseline', 'a'.repeat(40)]
    expect(() => parseArgs(run)).toThrow(/usage/)
    expect(parseArgs([...run, '--partition', 'frame-1m'])).toMatchObject({
      partition: 'frame-1m',
    })
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-partitions-'))
    try {
      const files = evidence().map((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return file
      })
      const argv = files.flatMap((file) => ['--input', file])
      expect(await main(argv, () => {})).toBe(0)
      expect(await main(argv.slice(2), () => {})).toBe(1)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('combines partitions of one role only and states the role and baseline in its record, log and summary', async () => {
    const mixed = evidence()
    mixed[1].role = 'release-drift'
    const refused = combine(mixed)
    expect(refused.pass).toBe(false)
    expect(refused.problems).toContain('role differs across partitions')
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-role-'))
    try {
      const argv = evidence().flatMap((input) => {
        input.role = 'release-drift'
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return ['--input', file]
      })
      const out = path.join(dir, 'combined.json')
      const summary = path.join(dir, 'summary.md')
      const lines = []
      const env = { GITHUB_STEP_SUMMARY: summary }
      expect(await main([...argv, '--out', out], (line) => lines.push(line), env)).toBe(0)
      const identity = `decoder comparison: role release-drift, baseline ${'a'.repeat(40)}, candidate ${'b'.repeat(40)}`
      expect(lines[0]).toBe(identity)
      expect(fs.readFileSync(summary, 'utf8').split('\n')[0]).toBe(identity)
      const record = JSON.parse(fs.readFileSync(out, 'utf8'))
      expect(record).toMatchObject({
        role: 'release-drift',
        baselineSha: 'a'.repeat(40),
        candidateSha: 'b'.repeat(40),
        result: { pass: true },
      })
      expect(record.partitions.map(({ role }) => role)).toEqual(Array(3).fill('release-drift'))
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })
})
