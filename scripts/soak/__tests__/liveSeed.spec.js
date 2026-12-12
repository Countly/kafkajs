const { Kafka } = require('../../../index')
const { PROFILES, TELEMETRY, TelemetryResourceVerdict, buildTelemetryChurn } = require('../soak')
const churn = require('../telemetryChurn')
const { verifyChurn } = require('../../e2e/telemetry/evidence')
const { LIVE_SEED, WARMUP_SEED, LiveSeed, seedViolations } = require('../liveSeed')

const RATE = TELEMETRY.slopeBytesPerMinute * 2
const INTERVAL = (RATE * TELEMETRY.sampleMs) / 60000

describe('live seeded control', () => {
  test('retains exactly twice the slope limit per sample interval through the product Kafka root', () => {
    const seed = LiveSeed.of(LIVE_SEED.mode, { root: Kafka, limits: TELEMETRY })
    try {
      expect(seed.rateBytesPerMinute).toBe(RATE)
      expect(seed.bytesPerInterval).toBe(INTERVAL)
      expect(INTERVAL).toBe(65536)
      for (let i = 0; i < TELEMETRY.sampleAt.length; i++) seed.retain()
      const held = Kafka[LIVE_SEED.root]
      expect(held).toHaveLength(TELEMETRY.sampleAt.length)
      for (const buffer of held) {
        expect(buffer).toHaveLength(INTERVAL)
        expect(buffer.equals(Buffer.alloc(INTERVAL, LIVE_SEED.fill))).toBe(true)
      }
      expect(seed.summary()).toEqual({
        mode: 'slope2x',
        rateBytesPerMinute: RATE,
        bytesPerInterval: INTERVAL,
        intervals: 11,
        buffers: 11,
        bytes: 11 * INTERVAL,
      })
    } finally {
      seed.release()
    }
    expect(Kafka[LIVE_SEED.root]).toBeUndefined()
  })

  test('derives its bytes from the limits and refuses an unknown mode', () => {
    for (const mode of [undefined, ''])
      expect(LiveSeed.of(mode, { root: {}, limits: TELEMETRY })).toBeNull()
    expect(() => LiveSeed.of('slope3x', { root: {}, limits: TELEMETRY })).toThrow(
      'Unknown telemetry seed mode slope3x'
    )
    const root = {}
    const seed = LiveSeed.of(LIVE_SEED.mode, {
      root,
      limits: { slopeBytesPerMinute: 1000, sampleMs: 15000 },
    })
    expect(seed.bytesPerInterval).toBe(500)
    seed.retain()
    expect(root[LIVE_SEED.root][0]).toHaveLength(500)
    expect(seed.summary().bytes).toBe(500)
  })

  describe('in a worker', () => {
    const worker = (env, root = {}) => {
      const proc = { send: jest.fn() }
      const runner = new churn.TelemetryWorkerProcess({
        kind: 'admin',
        soak: { Kafka: root, TELEMETRY },
        proc,
        env: { [churn.WORKER_TOKEN]: 'tok', ...env },
      })
      return { runner, proc, root }
    }
    const rows = ['baseline', 'sample', 'sample', 'sample', 'phase-end', 'teardown', 'verdict']

    test('retains one buffer for each recorded sample of a seeded worker and none for any other row', () => {
      const { runner, proc, root } = worker({ [LIVE_SEED.env]: LIVE_SEED.mode })
      const seed = runner.seeded()
      for (const kind of rows) runner.progress({ kind }, seed)
      expect(root[LIVE_SEED.root]).toHaveLength(3)
      expect(root[LIVE_SEED.root].every((buffer) => buffer.length === INTERVAL)).toBe(true)
      expect(seed.summary()).toMatchObject({ intervals: 3, bytes: 3 * INTERVAL })
      expect(proc.send).toHaveBeenCalledTimes(rows.length)
      expect(proc.send).toHaveBeenLastCalledWith({
        type: 'progress',
        row: { kind: 'verdict' },
        kind: 'admin',
        token: 'tok',
      })
    })

    test('keeps an unseeded worker untouched', () => {
      const { runner, proc, root } = worker({})
      const seed = runner.seeded()
      expect(seed).toBeNull()
      for (const kind of rows) runner.progress({ kind }, seed)
      expect(Reflect.ownKeys(root)).toEqual([])
      expect(proc.send).toHaveBeenCalledTimes(rows.length)
      expect(() => worker({ [LIVE_SEED.env]: 'other' }).runner.seeded()).toThrow(
        'Unknown telemetry seed mode other'
      )
    })
  })

  test('reports seeded growth without a five-minute slope failure and keeps the diagnostic raw slope', () => {
    const seed = LiveSeed.of(LIVE_SEED.mode, { root: {}, limits: TELEMETRY })
    const base = 10000000
    const samples = TELEMETRY.sampleAt.map((at) => {
      const retainedBytes = base + seed.summary().bytes
      seed.retain()
      return {
        admittedAtMs: at,
        completedAtMs: at + 300,
        snapshot: { registryDigest: 'diagnostic', memory: { retainedBytes } },
      }
    })
    const verdict = TelemetryResourceVerdict.evaluate({
      samples,
      measurementMs: TELEMETRY.measureMs,
      clientCount: 1,
      baseline: samples[0].snapshot,
      teardown: samples.at(-1).snapshot,
      cleanupMs: 1,
    })
    expect(verdict.violations).not.toContain('retained slope')
    expect(verdict.violations).not.toContain('retained endpoint')
    const shadow = churn.EngineCodeJournal.shadow(
      samples.map((sample) => ({
        minutes: sample.completedAtMs / 60000,
        raw: sample.snapshot.memory.retainedBytes,
        code: 0,
      }))
    )
    expect(shadow.raw.slopeBytesPerMinute).toBeCloseTo(verdict.measured.slopeBytesPerMinute, 3)
    expect(shadow.raw.slopeBytesPerMinute).toBeGreaterThan(RATE * 0.99)
    expect(shadow.raw.slopeBytesPerMinute).toBeLessThan(RATE * 1.01)
  })

  test('forwards the seed beside, never into, the judged resource verdict of each worker', () => {
    const record = jest.fn()
    const verdict = jest.fn(() => ({
      ok: true,
      outcome: 'passed',
      violations: [],
      inconclusive: [],
      measured: {},
    }))
    const run = new churn.TelemetryChurn({
      fixture: {},
      processes: { workers: new Map() },
      decoder: {},
      record,
      clock: { now: () => 0 },
      limits: {},
      verdict,
      brokers: [],
      stem: 'stem',
      line: '4.3.1',
      directory: '/evidence',
    })
    const seed = { mode: LIVE_SEED.mode, bytesPerInterval: INTERVAL, intervals: 11 }
    const results = churn.KINDS.map((kind) => ({
      kind,
      clientId: `stem-${kind}`,
      uuid: `uuid-${kind}`,
      input: {},
      facts: { requirements: { ok: true, violations: [] } },
      ...(kind === 'consumer' ? { seed } : {}),
    }))
    const exits = Object.fromEntries(churn.KINDS.map((kind) => [kind, { kind }]))
    const judged = run.judge(
      results,
      { errors: [], exits, oracle: null },
      { t0: 0, epochAt: 1, boundaryAt: 2, cleanupEndAt: 3 },
      new churn.TelemetrySchedule({ warmupMs: 60000, measureMs: 300000 })
    )
    const verdicts = record.mock.calls
      .map(([row]) => row)
      .filter((row) => row.kind === 'resource-verdict')
    expect(verdicts.find((row) => row.clientKind === 'consumer').seed).toEqual(seed)
    expect(judged.workers.find((entry) => entry.kind === 'consumer').seed).toEqual(seed)
    for (const row of verdicts) {
      expect(row.result).not.toHaveProperty('seed')
      if (row.clientKind !== 'consumer') expect(row).not.toHaveProperty('seed')
    }
    for (const [input] of verdict.mock.calls) expect(input).not.toHaveProperty('seed')
  })
})

describe('live seed isolation', () => {
  test('is refused by the churn archive verifier when any row carries a seed', () => {
    const read = () => {
      throw new Error('the archive was read')
    }
    const row = { kind: 'resource-verdict', clientKind: 'producer' }
    const seeded = { results: { rows: [{ ...row, seed: { mode: LIVE_SEED.mode } }] } }
    expect(() => verifyChurn(seeded, '/', { root: 'root' }, read)).toThrow(
      'A seeded run is never acceptance evidence'
    )
    expect(() => verifyChurn({ results: { rows: [row] } }, '/', { root: 'root' }, read)).toThrow(
      'the archive was read'
    )
  })

  test('refuses a seeded parent that would write the default scenario evidence', () => {
    const saved = { seed: process.env[LIVE_SEED.env], line: process.env.KAFKA_VERSION }
    const exposed = globalThis.gc
    process.env[LIVE_SEED.env] = LIVE_SEED.mode
    delete process.env.KAFKA_VERSION
    globalThis.gc = () => {}
    const build = (options = {}) =>
      buildTelemetryChurn({ brokers: [], phases: PROFILES.telemetry, ...options })
    try {
      expect(() => build()).toThrow('A seeded telemetry run records only to a control sink')
      expect(() => build({ record: () => {} })).toThrow('needs the configured broker line')
      delete process.env[LIVE_SEED.env]
      expect(() => build()).toThrow('needs the configured broker line')
    } finally {
      globalThis.gc = exposed
      for (const [name, value] of [
        [LIVE_SEED.env, saved.seed],
        ['KAFKA_VERSION', saved.line],
      ])
        if (value === undefined) delete process.env[name]
        else process.env[name] = value
    }
  })
})

describe('live seed storage', () => {
  const SAMPLES = 43
  const exact = {
    mode: LIVE_SEED.mode,
    rateBytesPerMinute: RATE,
    bytesPerInterval: INTERVAL,
    intervals: SAMPLES,
    buffers: SAMPLES,
    bytes: SAMPLES * INTERVAL,
  }
  const warm = {
    mode: WARMUP_SEED.mode,
    rateBytesPerMinute: 0,
    bytesPerInterval: WARMUP_SEED.bytesPerInterval,
    intervals: SAMPLES,
    buffers: WARMUP_SEED.intervals,
    bytes: WARMUP_SEED.intervals * WARMUP_SEED.bytesPerInterval,
  }
  const check = (seed, mode = LIVE_SEED.mode, samples = SAMPLES) =>
    seedViolations(seed, { mode, samples, limits: TELEMETRY })

  test('accepts what a real seed of each mode retains over its samples', () => {
    const slope = LiveSeed.of(LIVE_SEED.mode, { root: {}, limits: TELEMETRY })
    const warmup = LiveSeed.of(WARMUP_SEED.mode, { root: {}, limits: TELEMETRY })
    for (let i = 0; i < SAMPLES; i++) {
      slope.retain()
      warmup.retain()
    }
    expect(slope.summary()).toEqual(exact)
    expect(warmup.summary()).toEqual(warm)
    expect(check(slope.summary())).toEqual([])
    expect(check(warmup.summary(), WARMUP_SEED.mode)).toEqual([])
    expect(check(null, undefined)).toEqual([])
  })

  test.each([
    ['too few bytes', { bytes: 10 * INTERVAL }, `seed retained ${10 * INTERVAL} bytes`],
    [
      'half the bytes per interval',
      { bytesPerInterval: INTERVAL / 2, bytes: (SAMPLES * INTERVAL) / 2 },
      `seed bytes per interval ${INTERVAL / 2} are not ${INTERVAL}`,
    ],
    ['a missed interval', { intervals: SAMPLES - 1 }, `over ${SAMPLES - 1} intervals`],
    ['a missed buffer', { buffers: SAMPLES - 1 }, `seed kept ${SAMPLES - 1} buffers`],
    ['another mode', { mode: 'slope3x' }, 'seed mode slope3x is not slope2x'],
  ])('refuses a slope seed with %s', (_name, over, message) => {
    expect(check({ ...exact, ...over }).join('; ')).toContain(message)
  })

  test('refuses a missing seed, a seed in an unseeded run and a warm-up seed past its intervals', () => {
    expect(check(null)).toEqual(['seed mode undefined is not slope2x'])
    expect(check(exact, undefined)).toEqual(['an unseeded worker retained a seed'])
    expect(
      check({ ...warm, buffers: 13, bytes: 13 * 131072 }, WARMUP_SEED.mode).join('; ')
    ).toContain('seed kept 13 buffers')
    expect(check(exact, LIVE_SEED.mode, 0)).toContain('no samples to seed')
  })
})
