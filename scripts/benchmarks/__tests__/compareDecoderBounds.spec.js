const fs = require('fs')
const os = require('os')
const path = require('path')
const { EventEmitter } = require('events')
const {
  ARMS,
  INFORMATION_ONLY_ROWS,
  PARTITIONS,
  WORK_MULTIPLIERS,
  MeasurementCollector,
  SIDE_DIRS,
  combine,
  compare,
  formatReport,
  main,
  medianInterval,
  createSchedule,
  overlayFiles,
  parseArgs,
  parseExceptions,
  runCommand,
} = require('../compareDecoderBounds')
const replay = require('./fixtures/decoderReplay.json')

const FIRST = 'frame-decode:64k'
const BASELINE = 'a'.repeat(40)
const CANDIDATE = 'b'.repeat(40)
const OPTIONAL = ARMS.filter(({ required }) => !required).map(({ name }) => name)
const constant = (value) => Array(30).fill(value)
const sortedMedian = (values) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]

/** @returns {object} complete paired observations with explicit invocation identity */
const row = (name, A = constant(100), B = A, C = A) => {
  const arm = ARMS.find((arm) => arm.name === name)
  const schedule = createSchedule(42)
  return {
    name,
    oldNsPerOp: A,
    newNsPerOp: B,
    baselineControlNsPerOp: C,
    invocations: schedule.flatMap((order, block) =>
      order.map((side) => ({
        block,
        side,
        [arm.metric]: { A, B, C }[side][block],
        roundNsPerOp: Array(arm.name.startsWith('frame-') ? 7 : 5).fill({ A, B, C }[side][block]),
        ...(arm.metric === 'nsPerFrame' && { warmupRoundNsPerOp: [120, 110, 100] }),
      }))
    ),
  }
}
const completeInput = (overrides = {}) => {
  const schedule = createSchedule(42)
  const unavailable = overrides.unavailable ?? [...OPTIONAL]
  return {
    role: 'pr',
    baselineSha: BASELINE,
    candidateSha: CANDIDATE,
    node: 'v26.0.0',
    registeredRows: ARMS.map(({ name }) => name),
    seed: 42,
    schedule,
    arms: ARMS.filter(({ required }) => required).map(({ name }) => row(name)),
    unavailable,
    unavailableInvocations: Array.isArray(unavailable)
      ? unavailable.map((name) => ({
          name,
          invocations: schedule.flatMap((order, block) =>
            order.map((side) => ({ block, side, available: 0 }))
          ),
        }))
      : [],
    ...overrides,
  }
}
const withRow = (arm) =>
  completeInput({ arms: completeInput().arms.map((a) => (a.name === arm.name ? arm : a)) })
const resultOf = (arm) => compare(withRow(arm)).arms.find(({ name }) => name === arm.name)
/** @returns {object[]} the three complete partition files built from the same paired rows */
const partitionInputs = () =>
  Object.entries(PARTITIONS).map(([partition, names]) => ({
    ...completeInput({ unavailable: [] }),
    partition,
    workMultipliers: WORK_MULTIPLIERS,
    arms: names.map((name) => {
      const paired = row(name)
      for (const invocation of paired.invocations)
        invocation.workMultiplier = WORK_MULTIPLIERS[name]
      return paired
    }),
  }))
/** @param {object[]} inputs partition files @param {string} name @returns {object} that row */
const rowIn = (inputs, name) =>
  inputs.flatMap(({ arms }) => arms).find((paired) => paired.name === name)
/** @param {object} paired row @param {object} samples replacement A/B/C samples @returns {void} */
const setSides = (paired, samples) => {
  const { metric } = ARMS.find(({ name }) => name === paired.name)
  const fields = { A: 'oldNsPerOp', B: 'newNsPerOp', C: 'baselineControlNsPerOp' }
  for (const [side, values] of Object.entries(samples)) {
    paired[fields[side]] = values
    for (const invocation of paired.invocations.filter((i) => i.side === side)) {
      invocation[metric] = values[invocation.block]
      invocation.roundNsPerOp.fill(values[invocation.block])
    }
  }
}
const STRADDLING = () => [...Array(23).fill(100), ...Array(7).fill(106)]
const ORDINARY = 'record-batch:uncompressed'
const NOISY_CONTROL = 'array-decode:readArray'
const INCONCLUSIVE_REASON = 'D194: noise-only inconclusive, median within 5 %'
const INVALID_REASON = 'D171: noise-only invalid, median within 5 %'
const runInput = async (input) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-compare-'))
  try {
    const file = path.join(dir, 'input.json')
    fs.writeFileSync(file, JSON.stringify(input))
    const lines = []
    return {
      status: await main(['--input', file], (line) => lines.push(line)),
      report: lines.join('\n'),
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
}

describe('Decoder performance comparison', () => {
  it('uses exact Bonferroni order statistics including optional registered rows and ties', () => {
    const samples = Array.from({ length: 30 }, (_, i) => i + 1)
    expect(ARMS).toHaveLength(15)
    expect(medianInterval(samples, 15)).toEqual({ alpha: 0.05 / 30, k: 7, lower: 7, upper: 24 })
    expect(medianInterval(samples, 1)).toEqual({ alpha: 0.025, k: 9, lower: 9, upper: 22 })
    expect(medianInterval(constant(1), 15)).toMatchObject({ lower: 1, upper: 1 })
    expect(resultOf(row(FIRST)).ratioInterval.k).toBe(7)
  })

  it('passes equal speed and inclusive five percent bounds but rejects stable regressions', async () => {
    for (const value of [60, 100, 105]) {
      const input = withRow(row(FIRST, constant(100), constant(value)))
      expect(compare(input).pass).toBe(true)
      expect((await runInput(input)).status).toBe(0)
    }
    for (const value of [105.001, 112, 1800]) {
      const input = withRow(row(FIRST, constant(100), constant(value)))
      expect(compare(input).pass).toBe(false)
      expect(resultOf(input.arms.find(({ name }) => name === FIRST)).verdict).toBe('regression')
      expect((await runInput(input)).status).toBe(1)
    }
  })

  it('a paired ratio pass cannot override a failed unpaired median check', () => {
    const A = [...Array(15).fill(100), ...Array(15).fill(114)]
    const B = [...Array(15).fill(105), ...Array(15).fill(119.7)]
    B[0] = 114
    const result = resultOf(row(FIRST, A, B, A))
    expect(result.ratioInterval.upper).toBeLessThanOrEqual(1.05)
    expect(result.newMedian / result.oldMedian).toBeGreaterThan(1.05)
    expect(result.verdict).toBe('fail')
  })

  it('an interval straddling five percent is inconclusive and passes only as median-bounded noise', async () => {
    const ordinary = 'record-batch:uncompressed'
    const arm = row(ordinary, constant(100), [...Array(23).fill(100), ...Array(7).fill(106)])
    expect(resultOf(arm).verdict).toBe('inconclusive')
    const result = compare(withRow(arm))
    expect(result.pass).toBe(true)
    expect(result.noiseAcceptedRows).toEqual([ordinary])
    expect((await runInput(withRow(arm))).status).toBe(0)
    const slower = row(ordinary, constant(100), [...Array(15).fill(105), ...Array(15).fill(106)])
    expect(resultOf(slower).verdict).toBe('fail')
    expect(compare(withRow(slower), new Map([[ordinary, { maxSlowdownPercent: 1000 }]])).pass).toBe(
      false
    )
    expect((await runInput(withRow(slower))).status).toBe(1)
    expect(() =>
      parseExceptions([{ arm: ordinary, maxSlowdownPercent: 1000, ruling: 'test' }])
    ).toThrow(/empty/)
    expect(parseExceptions([]).size).toBe(0)
    expect(JSON.parse(fs.readFileSync(require.resolve('../decoderBoundsExceptions.json')))).toEqual(
      []
    )
  })

  it('calibrates both the paired A/A interval and the unpaired control median inclusively', () => {
    for (const C of [95, 100, 105])
      expect(resultOf(row(FIRST, constant(100), constant(100), constant(C))).verdict).toBe('pass')
    for (const C of [94.999, 105.001])
      expect(resultOf(row(FIRST, constant(100), constant(100), constant(C))).verdict).toBe(
        'invalid'
      )
    const A = [...Array(15).fill(100), ...Array(15).fill(114)]
    const C = [...Array(15).fill(105), ...Array(15).fill(119.7)]
    C[0] = 114
    const result = resultOf(row(FIRST, A, A, C))
    expect(result.controlInterval.upper).toBeLessThanOrEqual(1.05)
    expect(result.verdict).toBe('invalid')
    const intervalDrift = [...Array(23).fill(100), ...Array(7).fill(106)]
    expect(resultOf(row(FIRST, constant(100), constant(100), intervalDrift)).verdict).toBe(
      'invalid'
    )
  })

  it('enforces the inclusive fifteen percent spread on every side and rejects bimodal samples', () => {
    for (const side of ['A', 'B', 'C']) {
      const make = (high) => {
        const samples = constant(100)
        samples[28] = samples[29] = high
        return row(
          FIRST,
          side === 'A' ? samples : constant(100),
          side === 'B' ? samples : constant(100),
          side === 'C' ? samples : constant(100)
        )
      }
      expect(resultOf(make(115)).verdict).toBe('pass')
      expect(resultOf(make(115.001)).verdict).toBe('invalid')
    }
    const bimodal = [...Array(15).fill(100), ...Array(15).fill(200)]
    expect(resultOf(row(FIRST, bimodal, bimodal, bimodal)).verdict).toBe('invalid')
  })

  it('rejects missing or duplicate blocks, malformed data, errors and changed registrations', async () => {
    const mutations = [
      (i) => i.arms[0].invocations.pop(),
      (i) => i.arms[0].invocations.push(i.arms[0].invocations[0]),
      (i) => (i.arms[0].invocations[0].block = 1),
      (i) => (i.arms[0].invocations[0].side = 'wrong'),
      (i) => (i.arms[0].invocations[0].error = 'control failed'),
      (i) => (i.arms[0].invocations[0].roundNsPerOp = [NaN]),
      (i) => (i.arms[0].oldNsPerOp[0] = 0),
      (i) => (i.arms[0].newNsPerOp[0] = Infinity),
      (i) => (i.arms[0].baselineControlNsPerOp = []),
      (i) => (i.arms[0].newNsPerOp = '100'),
      (i) => i.arms[0].newNsPerOp.pop(),
      (i) => i.registeredRows.pop(),
      (i) => i.schedule[0].reverse(),
      (i) => (i.seed = '42'),
      (i) => (i.baselineSha = 'abc'),
      (i) => (i.candidateSha = BASELINE),
      (i) => delete i.role,
      (i) => (i.role = 'drift'),
      (i) => delete i.node,
      (i) => i.arms.push(i.arms[0]),
      (i) => (i.arms[0].name = 'unknown'),
      (i) => (i.timedOut = true),
      (i) => (i.arms = {}),
    ]
    for (const mutate of mutations) {
      const input = completeInput()
      mutate(input)
      expect(compare(input).pass).toBe(false)
      expect((await runInput(input)).status).toBe(1)
    }
    expect(compare(null).pass).toBe(false)
  })

  test.each([
    ['missing', undefined],
    ['truncated', [120, 110]],
    ['NaN', [120, NaN, 100]],
    ['zero', [120, 0, 100]],
  ])('rejects %s frame warmup evidence', async (_label, warmup) => {
    expect(compare(completeInput()).pass).toBe(true)
    for (const { name } of ARMS.filter(({ metric }) => metric === 'nsPerFrame')) {
      for (const side of ['A', 'B', 'C']) {
        const input = completeInput()
        const frame = input.arms.find((arm) => arm.name === name)
        const invocation = frame.invocations.find((invocation) => invocation.side === side)
        if (warmup === undefined) delete invocation.warmupRoundNsPerOp
        else invocation.warmupRoundNsPerOp = warmup
        const result = compare(input)
        expect(result.pass).toBe(false)
        expect(result.arms.find((arm) => arm.name === name).verdict).toBe('invalid')
        expect((await runInput(input)).status).toBe(1)
      }
    }
  })

  it('rejects unavailable codecs without complete absence evidence for all paired invocations', async () => {
    expect(compare(completeInput()).pass).toBe(true)
    const measured = completeInput({ arms: ARMS.map(({ name }) => row(name)), unavailable: [] })
    delete measured.unavailableInvocations
    expect(compare(measured).pass).toBe(true)
    expect((await runInput(measured)).status).toBe(0)
    const mutations = [
      (i) => delete i.unavailableInvocations,
      (i) => (i.unavailableInvocations = []),
      (i) => i.unavailableInvocations.pop(),
      (i) => (i.unavailableInvocations[0] = i.unavailableInvocations[1]),
      (i) => i.unavailableInvocations[0].invocations.pop(),
      (i) => (i.unavailableInvocations[0].invocations[89].block = 0),
      (i) => (i.unavailableInvocations[0].invocations[89].side = 'wrong'),
      (i) => (i.unavailableInvocations[0].invocations[89].error = 'control failed'),
      ...['A', 'B', 'C'].map(
        (side) => (i) =>
          (i.unavailableInvocations[0].invocations.find(
            (invocation) => invocation.side === side
          ).available = 1)
      ),
    ]
    for (const mutate of mutations) {
      const input = completeInput()
      mutate(input)
      expect(compare(input).pass).toBe(false)
      expect((await runInput(input)).status).toBe(1)
    }
  })

  it('rejects a regressing optional codec reclassified as unavailable without evidence', async () => {
    const name = OPTIONAL[0]
    const input = completeInput({ unavailable: OPTIONAL.filter((other) => other !== name) })
    input.arms.push(row(name, constant(100), constant(112)))
    const result = compare(input)
    expect(result.pass).toBe(false)
    expect(result.arms.find((arm) => arm.name === name).verdict).toBe('regression')
    expect((await runInput(input)).status).toBe(1)
    input.arms.pop()
    input.unavailable.push(name)
    delete input.unavailableInvocations
    expect(compare(input).pass).toBe(false)
    expect((await runInput(input)).status).toBe(1)
  })

  test.each(OPTIONAL)('requires a measured or unavailable disposition for %s', async (name) => {
    const input = completeInput({ unavailable: OPTIONAL.filter((other) => other !== name) })
    expect(compare(input).problems).toContain(
      `${name} has neither measurements nor an unavailable disposition`
    )
    expect((await runInput(input)).status).toBe(1)
    input.arms.push(row(name))
    expect(compare(input).pass).toBe(true)
  })

  it('rejects unavailable required, unknown, duplicated or simultaneously measured codecs', () => {
    for (const unavailable of [
      [FIRST, ...OPTIONAL],
      [...OPTIONAL, 'unknown'],
      [...OPTIONAL, OPTIONAL[0]],
      'wrong',
    ]) {
      expect(compare(completeInput({ unavailable })).pass).toBe(false)
    }
    expect(compare(completeInput({ arms: [...completeInput().arms, row(OPTIONAL[0])] })).pass).toBe(
      false
    )
    const input = completeInput()
    input.arms.pop()
    expect(compare(input).pass).toBe(false)
  })

  it('reports the old unpaired median delta as information alongside paired bounds', async () => {
    const output = await runInput(withRow(row(FIRST, constant(100), constant(112))))
    expect(output.report).toContain('REGRESSION')
    expect(output.report).toContain('unpaired +12.00% (information only)')
    expect(output.report).toContain('R [1.1200, 1.1200]')
    expect(output.report).toContain('Q [1.0000, 1.0000]')
  })

  it('replays honestly derived median projections and keeps noisy Exit frames non-regressions', () => {
    expect(replay.derivation).toContain('synthetic')
    for (const [index, expectedDelta, verdict] of [
      [0, -4.07, 'pass'],
      [1, 6.59, 'regression'],
      [2, 19.71, 'regression'],
    ]) {
      const source = replay.sources[index].arm
      const derived = row(
        source.name,
        constant(sortedMedian(source.oldNsPerOp)),
        constant(sortedMedian(source.newNsPerOp)),
        constant(sortedMedian(source.baselineControlNsPerOp))
      )
      const result = resultOf(derived)
      expect(result.slowdownPercent).toBeCloseTo(expectedDelta, 2)
      expect(result.verdict).toBe(verdict)
      expect(source.oldNsPerOp).toHaveLength(7)
      expect(resultOf(source).verdict).toBe('invalid')
    }
    const source = replay.sources[3].arm
    const repeat = (samples) => Array.from({ length: 30 }, (_, n) => samples[n % samples.length])
    const derived = row(source.name, repeat(source.oldNsPerOp), repeat(source.newNsPerOp))
    derived.baselineControlNsPerOp = []
    derived.invocations = derived.invocations.filter(({ side }) => side !== 'C')
    const result = resultOf(derived)
    expect(
      (sortedMedian(source.newNsPerOp) / sortedMedian(source.oldNsPerOp) - 1) * 100
    ).toBeCloseTo(109.66, 2)
    expect(result.verdict).toBe('invalid')
    expect(compare(withRow(derived)).pass).toBe(false)
  })

  it('records a seeded balanced schedule before measurement and keeps every round without extension', async () => {
    const schedule = createSchedule(42)
    expect(createSchedule(42)).toEqual(schedule)
    expect(createSchedule(43)).not.toEqual(schedule)
    const counts = {}
    for (const order of schedule) counts[order.join('')] = (counts[order.join('')] || 0) + 1
    expect(counts).toEqual({ ACB: 5, ABC: 5, CAB: 5, CBA: 5, BAC: 5, BCA: 5 })
    const { collector, calls, saved } = collectorFor()
    const collected = await collector.collect()
    expect(calls).toHaveLength(15 * 30 * 3)
    expect(JSON.parse(saved.get(path.join('raw', 'schedule.json')))).toEqual({
      seed: 42,
      workMultipliers: WORK_MULTIPLIERS,
      arrayWarmupRounds: 10,
      registeredRows: ARMS.map(({ name }) => name),
      schedule,
    })
    for (const arm of collected.arms) {
      expect(arm.invocations).toHaveLength(90)
      expect(arm.invocations.map(({ side }) => side)).toEqual(schedule.flat())
      expect(arm.invocations.every(({ roundNsPerOp }) => roundNsPerOp.length >= 5)).toBe(true)
    }
    expect(compare(completeInput(collected)).pass).toBe(true)
    expect(saved.size).toBe(1 + calls.length)
  })

  it('runs each side in its own tree, and the three trees are equal folders side by side', async () => {
    const { collector, calls } = collectorFor()
    const { schedule } = await collector.collect()
    const treeOf = { A: 'OLD', C: 'CONTROL', B: 'NEW' }
    expect(calls.map(({ cwd }) => cwd)).toEqual(
      schedule.flatMap((order) => ARMS.flatMap(() => order.map((side) => treeOf[side])))
    )
    const dirs = Object.values(SIDE_DIRS)
    expect(new Set(dirs).size).toBe(3)
    expect(new Set(dirs.map((dir) => path.dirname(dir))).size).toBe(1)
    expect(new Set(dirs.map((dir) => dir.length)).size).toBe(1)
  })

  it('a control error invalidates its row without retry or extension', async () => {
    const setup = collectorFor()
    const measure = setup.collector.measure.bind(setup.collector)
    setup.collector.measure = (arm, side, block, timeout) =>
      side === 'C' && arm.name === FIRST && block === 0
        ? Promise.reject(new Error('control failed'))
        : measure(arm, side, block, timeout)
    const collected = await setup.collector.collect()
    const failed = collected.arms.find(({ name }) => name === FIRST)
    expect(failed.invocations).toHaveLength(90)
    expect(resultOf(failed).verdict).toBe('invalid')
    expect(setup.calls).toHaveLength(15 * 30 * 3 - 1)
  })

  it('allows only codecs absent in both trees and preserves their availability evidence', async () => {
    for (const missing of [
      ['OLD', 'CONTROL', 'NEW'],
      ['OLD', 'CONTROL'],
    ]) {
      const setup = collectorFor({ missing })
      const collected = await setup.collector.collect()
      expect(collected.unavailable).toEqual(missing.length === 3 ? [OPTIONAL[1]] : [])
      expect(compare(completeInput(collected)).pass).toBe(missing.length === 3)
      expect(setup.saved.size).toBeGreaterThan(1)
      if (missing.length === 3) {
        collected.unavailableInvocations[0].invocations.find(({ side }) => side === 'C').error =
          'control failed'
        expect(compare(completeInput(collected)).pass).toBe(false)
      }
    }
  })

  it('the fixed deadline stops collection with partial evidence and a non-green offline verdict', async () => {
    let clock = 0
    const setup = collectorFor({ now: () => clock, advance: () => (clock += 1) })
    setup.collector.deadlineMs = 4
    const collected = await setup.collector.collect()
    expect(collected.timedOut).toBe(true)
    expect(setup.calls).toHaveLength(4)
    expect(setup.calls.map(({ timeoutMs }) => timeoutMs)).toEqual([4, 3, 2, 1])
    expect(compare(completeInput(collected)).pass).toBe(false)
    expect((await runInput(completeInput(collected))).status).toBe(1)
  })

  it('kills the subprocess group at the deadline under a fake clock', async () => {
    jest.useFakeTimers()
    try {
      const child = new EventEmitter()
      child.stdout = new EventEmitter()
      child.stderr = new EventEmitter()
      child.pid = 1234
      const kill = jest.fn(() => child.emit('close', null, 'SIGKILL'))
      const pending = runCommand('tree', ['node', 'bench.js'], {
        timeoutMs: 50,
        spawn: () => child,
        kill,
      })
      jest.advanceTimersByTime(49)
      expect(kill).not.toHaveBeenCalled()
      jest.advanceTimersByTime(1)
      expect(await pending).toMatchObject({ status: 1, timedOut: true })
      expect(kill).toHaveBeenCalledWith(-1234, 'SIGKILL')
      expect(jest.getTimerCount()).toBe(0)
    } finally {
      jest.useRealTimers()
    }
  })

  it('overlays identical scripts for all frame, array and record-batch rows', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-overlay-'))
    try {
      const files = [...new Set(ARMS.map(({ overlay }) => overlay))]
      overlayFiles({ repoRoot: path.resolve(__dirname, '../../..'), dir, files })
      for (const file of files)
        expect(fs.readFileSync(path.join(dir, file))).toEqual(
          fs.readFileSync(path.resolve(__dirname, '../../..', file))
        )
      expect(ARMS.filter(({ name }) => name.startsWith('array-decode:'))).toHaveLength(5)
      expect(
        ARMS.slice(0, 5).every(({ argv }) => argv[0] === 'node' && argv[1] === '--expose-gc')
      ).toBe(true)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('parses run and offline modes strictly including reproducible seeds', async () => {
    expect(
      parseArgs([
        '--run',
        '--role',
        'pr',
        '--baseline',
        BASELINE,
        '--partition',
        'frame-1m',
        '--seed',
        '42',
      ])
    ).toMatchObject({
      mode: 'run',
      seed: 42,
    })
    expect(parseArgs(['--input', 'in.json'])).toEqual({ mode: 'input', input: 'in.json' })
    for (const argv of [
      [],
      ['--run'],
      ['--run', '--baseline', 'abc'],
      ['--input', 'i', '--seed', '42'],
      ['--run', '--baseline', BASELINE, '--seed', '-1'],
    ])
      expect(() => parseArgs(argv)).toThrow(/usage/)
    expect(await main(['--run'], () => {})).toBe(1)
    expect(await main(['--input', '/nonexistent/input.json'], () => {})).toBe(1)
  })

  it('a run names its role, pr or release-drift, and an offline judgement takes the role from the record', () => {
    const run = ['--run', '--baseline', BASELINE, '--partition', 'frame-1m']
    for (const role of ['pr', 'release-drift'])
      expect(parseArgs([...run, '--role', role])).toMatchObject({ mode: 'run', role })
    for (const argv of [
      run,
      [...run, '--role', 'drift'],
      [...run, '--role', 'pr', '--role', 'pr'],
      ['--input', 'in.json', '--role', 'pr'],
    ])
      expect(() => parseArgs(argv)).toThrow(/usage/)
  })

  it('a record without a known role is not acceptance eligible, and the report names role and commits', async () => {
    for (const role of ['pr', 'release-drift']) {
      const { status, report } = await runInput(completeInput({ role }))
      expect(status).toBe(0)
      expect(report.split('\n')[0]).toBe(
        `decoder comparison: role ${role}, baseline ${BASELINE}, candidate ${CANDIDATE}`
      )
    }
    for (const role of [undefined, 'drift', 'PR']) {
      const input = completeInput({ role })
      const result = compare(input)
      expect(result.pass).toBe(false)
      expect(result.problems).toContain('role must be pr or release-drift')
      expect((await runInput(input)).status).toBe(1)
    }
  })

  it('accepts a noise-only inconclusive non-frame row within 5 %', async () => {
    const ordinary = ARMS.filter(
      ({ name, required }) => required && !Object.hasOwn(INFORMATION_ONLY_ROWS, name)
    )
    expect(ordinary.length).toBeGreaterThan(0)
    for (const { name } of ordinary) {
      for (const B of [STRADDLING(), [...Array(15).fill(100), ...Array(15).fill(106)]]) {
        const input = withRow(row(name, constant(100), B))
        const result = compare(input)
        expect(result.problems).toEqual([])
        expect(result.arms.find((arm) => arm.name === name)).toMatchObject({
          verdict: 'inconclusive',
          problems: [],
          oldMedian: 100,
        })
        expect(result.pass).toBe(true)
        expect(result.noiseAcceptedRows).toEqual([name])
        expect(formatReport(result)).toContain(
          `INCONCLUSIVE (noise; median within 5%, D194) ${name}`
        )
        expect((await runInput(input)).status).toBe(0)
      }
    }
  })

  it('does not accept an inconclusive row with an invalid sample', () => {
    const mutations = [
      (paired) => (paired.newNsPerOp[0] = 0),
      (paired) => (paired.oldNsPerOp[0] = Infinity),
      (paired) => (paired.newNsPerOp[3] = NaN),
      (paired) => paired.baselineControlNsPerOp.pop(),
      (paired) => (paired.invocations[0].error = 'control failed'),
      (paired) => (paired.invocations[1].roundNsPerOp = [NaN]),
    ]
    for (const mutate of mutations) {
      const paired = row(ORDINARY, constant(100), STRADDLING())
      expect(compare(withRow(paired)).noiseAcceptedRows).toEqual([ORDINARY])
      mutate(paired)
      const result = compare(withRow(paired))
      const judged = result.arms.find(({ name }) => name === ORDINARY)
      expect(judged.verdict).toBe('invalid')
      expect(judged.problems.length).toBeGreaterThan(0)
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(result.noiseAcceptedReasons).toEqual({})
    }
  })

  it('does not accept an inconclusive row from a missing partition', () => {
    const inputs = partitionInputs()
    setSides(rowIn(inputs, ORDINARY), { B: STRADDLING() })
    expect(combine(inputs)).toMatchObject({ pass: true, noiseAcceptedRows: [ORDINARY] })
    const batch = inputs.find(({ partition }) => partition === 'batch-array')
    for (const partial of [[batch], inputs.filter((input) => input.partition !== 'frame-1m')]) {
      const result = combine(partial)
      expect(result.problems).toContain('all three partitions are required')
      expect(result.arms.find(({ name }) => name === ORDINARY).verdict).toBe('inconclusive')
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(result.noiseAcceptedReasons).toEqual({})
    }
    const missingRow = { ...batch, arms: batch.arms.filter(({ name }) => name !== NOISY_CONTROL) }
    for (const result of [
      compare(missingRow),
      combine(inputs.map((input) => (input === batch ? missingRow : input))),
    ]) {
      expect(result.problems).toContain(`required arm ${NOISY_CONTROL} is missing`)
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(result.noiseAcceptedReasons).toEqual({})
    }
  })

  it('never accepts fail, regression, a timeout or a row with problems', () => {
    const cases = [
      ['fail', row(ORDINARY, constant(100), [...Array(15).fill(105), ...Array(15).fill(106)])],
      ['regression', row(ORDINARY, constant(100), constant(106))],
      ['invalid', row(ORDINARY, constant(100), STRADDLING(), constant(106))],
      ['invalid', row(ORDINARY, constant(100), [...Array(15).fill(100), ...Array(15).fill(200)])],
    ]
    for (const [verdict, paired] of cases) {
      const result = compare(withRow(paired))
      expect(result.arms.find(({ name }) => name === ORDINARY).verdict).toBe(verdict)
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(result.noiseAcceptedReasons).toEqual({})
      expect(formatReport(result)).not.toContain('D194')
    }
    const timedOut = withRow(row(ORDINARY, constant(100), STRADDLING()))
    timedOut.timedOut = true
    const inputs = partitionInputs()
    setSides(rowIn(inputs, ORDINARY), { B: STRADDLING() })
    inputs.find(({ partition }) => partition === 'batch-array').timedOut = true
    for (const result of [compare(timedOut), combine(inputs)]) {
      expect(result.problems).toContain('collection timed out')
      expect(result.arms.find(({ name }) => name === ORDINARY).verdict).toBe('inconclusive')
      expect(result.pass).toBe(false)
      expect(result.noiseAcceptedRows).toEqual([])
      expect(result.noiseAcceptedReasons).toEqual({})
    }
  })

  it('frame rows keep the D167/D168 treatment', () => {
    for (const name of Object.keys(INFORMATION_ONLY_ROWS)) {
      const inputs = partitionInputs()
      setSides(rowIn(inputs, name), { B: STRADDLING() })
      const input = inputs.find(({ arms }) => arms.some((paired) => paired.name === name))
      for (const result of [compare(input), combine(inputs)]) {
        expect(result.arms.find((arm) => arm.name === name).verdict).toBe('inconclusive')
        expect(result.pass).toBe(true)
        expect(result.noiseAcceptedRows).toEqual([])
        expect(result.noiseAcceptedReasons).toEqual({})
        const line = formatReport(result)
          .split('\n')
          .find((text) => text.includes(name))
        expect(line).toContain('information only (D167)')
        expect(line).not.toContain('D194')
      }
      setSides(rowIn(inputs, name), { B: constant(106) })
      for (const result of [compare(input), combine(inputs)]) {
        expect(result.arms.find((arm) => arm.name === name).verdict).toBe('regression')
        expect(result.pass).toBe(false)
      }
    }
  })

  it('noiseAcceptedReasons gives the verdict and reason of every accepted row', () => {
    const inputs = partitionInputs()
    setSides(rowIn(inputs, ORDINARY), { B: STRADDLING() })
    setSides(rowIn(inputs, NOISY_CONTROL), { C: STRADDLING() })
    const batch = inputs.find(({ partition }) => partition === 'batch-array')
    for (const result of [compare(batch), combine(inputs)]) {
      expect(result.pass).toBe(true)
      expect(result.noiseAcceptedRows).toEqual([ORDINARY, NOISY_CONTROL])
      expect(result.noiseAcceptedReasons).toEqual({
        [ORDINARY]: { verdict: 'inconclusive', reason: INCONCLUSIVE_REASON },
        [NOISY_CONTROL]: { verdict: 'invalid', reason: INVALID_REASON },
      })
    }
    const clean = combine(partitionInputs())
    expect(clean.noiseAcceptedRows).toEqual([])
    expect(clean.noiseAcceptedReasons).toEqual({})
    expect(combine('not partitions').noiseAcceptedReasons).toEqual({})
  })

  it('combine writes accepted rows with verdict and reason to the step summary', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-summary-'))
    try {
      const inputs = partitionInputs()
      setSides(rowIn(inputs, ORDINARY), { B: STRADDLING() })
      setSides(rowIn(inputs, NOISY_CONTROL), { C: STRADDLING() })
      const argv = inputs.flatMap((input) => {
        const file = path.join(dir, `${input.partition}.json`)
        fs.writeFileSync(file, JSON.stringify(input))
        return ['--input', file]
      })
      const summary = path.join(dir, 'summary.md')
      fs.writeFileSync(summary, 'earlier step\n')
      const out = path.join(dir, 'combined.json')
      const env = { GITHUB_STEP_SUMMARY: summary }
      expect(await main(['--combine', ...argv, '--out', out], () => {}, env)).toBe(0)
      const text = fs.readFileSync(summary, 'utf8')
      expect(text.startsWith('earlier step\n')).toBe(true)
      expect(text).toContain('| Row | Verdict | Reason |')
      expect(text).toContain(`| ${ORDINARY} | inconclusive | ${INCONCLUSIVE_REASON} |`)
      expect(text).toContain(`| ${NOISY_CONTROL} | invalid | ${INVALID_REASON} |`)
      expect(JSON.parse(fs.readFileSync(out, 'utf8')).result.noiseAcceptedReasons).toEqual({
        [ORDINARY]: { verdict: 'inconclusive', reason: INCONCLUSIVE_REASON },
        [NOISY_CONTROL]: { verdict: 'invalid', reason: INVALID_REASON },
      })
      fs.writeFileSync(summary, '')
      expect(await main(argv.slice(4, 6), () => {}, env)).toBe(0)
      expect(fs.readFileSync(summary, 'utf8')).toBe('')
      expect(await main(['--combine', ...argv], () => {}, {})).toBe(0)
      expect(fs.readFileSync(summary, 'utf8')).toBe('')
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('the replay fixture verdict is unchanged except the accepted rows', () => {
    const repeat = (samples) => Array.from({ length: 30 }, (_, n) => samples[n % samples.length])
    const derived = replay.sources.map(({ arm: source }, index) =>
      index < 3
        ? row(
            source.name,
            constant(sortedMedian(source.oldNsPerOp)),
            constant(sortedMedian(source.newNsPerOp)),
            constant(sortedMedian(source.baselineControlNsPerOp))
          )
        : {
            ...row(source.name, repeat(source.oldNsPerOp), repeat(source.newNsPerOp)),
            baselineControlNsPerOp: [],
          }
    )
    const withoutControls = derived[3]
    withoutControls.invocations = withoutControls.invocations.filter(({ side }) => side !== 'C')
    const expected = ['pass', 'regression', 'regression', 'invalid']
    expect(replay.sources).toHaveLength(expected.length)
    for (const [index, paired] of derived.entries()) {
      for (const arm of [paired, replay.sources[index].arm]) {
        const result = compare(withRow(arm))
        const verdict = result.arms.find(({ name }) => name === arm.name).verdict
        expect(verdict).toBe(arm === paired ? expected[index] : 'invalid')
        expect(result.pass).toBe(verdict === 'pass')
        expect(result.noiseAcceptedRows).toEqual([])
        expect(result.noiseAcceptedReasons).toEqual({})
      }
    }
  })
})

/** @returns {object} collector driven by deterministic fake subprocess responses */
const collectorFor = ({ missing = [], now = () => 0, advance = () => {} } = {}) => {
  const calls = []
  const saved = new Map()
  const collector = new MeasurementCollector({
    trees: { A: 'OLD', C: 'CONTROL', B: 'NEW' },
    rawDir: 'raw',
    seed: 42,
    now,
    save: (file, text) => {
      if (file.endsWith('schedule.json')) expect(calls).toHaveLength(0)
      saved.set(file, text)
    },
    run: async (cwd, argv, { timeoutMs }) => {
      calls.push({ cwd, argv, timeoutMs })
      advance()
      const arm = ARMS.find((arm) => arm.argv.join(' ') === argv.join(' '))
      const measurement =
        argv.includes('zstd') && missing.includes(cwd)
          ? { available: 0 }
          : {
              available: 1,
              [arm.metric]: cwd === 'NEW' ? 101 : 100,
              roundNsPerOp: Array(arm.name.startsWith('frame-') ? 7 : 5).fill(
                cwd === 'NEW' ? 101 : 100
              ),
              ...(arm.metric === 'nsPerFrame' && { warmupRoundNsPerOp: [120, 110, 100] }),
              ...(arm.name.startsWith('array-') && { warmupRoundNsPerOp: Array(10).fill(120) }),
            }
      return { status: 0, stdout: `${JSON.stringify(measurement)}\n`, stderr: '' }
    },
  })
  return { collector, calls, saved }
}
