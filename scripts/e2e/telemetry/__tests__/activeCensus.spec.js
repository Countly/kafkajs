const path = require('node:path')
const { SPACE_KINDS } = require('../../../../testHelpers/heapSpaces')
const {
  CONTROL_SETTLE_ROUNDS,
  NativeJournal,
  PendingSampler,
  SETTLE,
} = require('../../../../testHelpers/processMemory')
const { LIMITS, MemoryOutput, phaseCatalogue } = require('../resourceArtifact')
const { packActiveReadings, unpackActiveReadings } = require('../retained/activeOutput')

const load = () => require(path.join(__dirname, '../retained/activeCensus'))
const reading = (at, heapUsed) => ({
  at,
  heapUsed,
  external: 10,
  arrayBuffers: 2,
  retained: heapUsed + 10,
  rss: 1000,
})
const setup = (variant = 'capture') => {
  const capture = jest.fn()
  const memory = {
    current: jest.fn().mockReturnValueOnce(reading(20, 200)).mockReturnValueOnce(reading(21, 80)),
    gc: jest.fn(),
  }
  const census = new (load().ActiveCensus)({ memory, capture, variant })
  census.baseline(reading(10, 50))
  const row = {
    id: 3,
    jobId: 7,
    codec: 'gzip',
    inputBytes: 372000,
    inputBackingBytes: 372000,
    submitted: { at: 19 },
    settled: null,
  }
  const journal = { live: new Set([row]) }
  return { census, memory, capture, row, journal }
}

test('active census pairs raw and explicit major GC with one pending job without retaining its input', () => {
  const { census, memory, capture, row, journal } = setup()
  census.phase = 'gzip'
  census.submit(row, journal)
  expect(memory.gc).toHaveBeenCalledWith({ type: 'major', execution: 'sync' })
  expect(capture.mock.calls.map(([name]) => name)).toEqual(['M', 'gzip'])
  const facts = capture.mock.calls[1][1]
  expect(facts).toMatchObject({
    diagnostic: true,
    acceptanceEligible: false,
    attributionComplete: false,
    stage: 'submission-during-active-settle',
    raw: reading(20, 200),
    afterMajorGc: reading(21, 80),
    rawMinusM: 150,
    afterMajorGcMinusM: 30,
    majorGc: true,
    pending: [
      {
        id: 3,
        jobId: 7,
        codec: 'gzip',
        inputBytes: 372000,
        inputBackingBytes: 372000,
        submittedAt: 19,
      },
    ],
  })
  expect(memory.current.mock.invocationCallOrder[0]).toBeLessThan(
    memory.gc.mock.invocationCallOrder[0]
  )
  expect(memory.gc.mock.invocationCallOrder[0]).toBeLessThan(
    memory.current.mock.invocationCallOrder[1]
  )
  expect(memory.current.mock.invocationCallOrder[1]).toBeLessThan(
    capture.mock.invocationCallOrder[1]
  )
  row.inputBytes = 1
  expect(facts.pending[0].inputBytes).toBe(372000)
  census.submit(row, journal)
  expect(capture).toHaveBeenCalledTimes(2)
  expect(memory.gc).toHaveBeenCalledTimes(1)
})

test('active census scalar companion observes the same seam without GC or captures outside active settlement', () => {
  const { census, memory, capture, row, journal } = setup('scalar')
  census.submit(row, journal)
  census.phase = 'zstd'
  census.submit(row, journal)
  census.phase = 'gzip'
  journal.live.clear()
  census.submit(row, journal)
  expect(capture).toHaveBeenCalledTimes(1)
  journal.live.add(row)
  census.submit(row, journal)
  expect(memory.gc).not.toHaveBeenCalled()
  expect(capture.mock.calls[1][1]).toMatchObject({
    raw: reading(20, 200),
    afterMajorGc: null,
    afterMajorGcMinusM: null,
    majorGc: false,
  })
})

test('active census fails incomplete codec coverage and preserves capture failures', () => {
  const { census, capture, row, journal } = setup()
  expect(() => census.complete(['gzip', 'zstd'])).toThrow('missing active census')
  census.phase = 'gzip'
  capture.mockImplementationOnce(() => {
    throw new Error('snapshot overflow')
  })
  expect(() => census.submit(row, journal)).toThrow('snapshot overflow')
  expect(() => census.complete(['gzip'])).toThrow('missing active census')
  census.submit(row, journal)
  expect(capture).toHaveBeenCalledTimes(2)
})

test('active census top owners carry additive self bytes and named retaining paths including unresolved owners', () => {
  const nodes = [
    { id: 1, name: 'TelemetryPayload', type: 'object', category: 'product', selfBytes: 40 },
    { id: 2, name: 'TelemetryPayload', type: 'object', category: 'product', selfBytes: 60 },
    { id: 3, name: 'UnknownOwner', type: 'object', category: 'unresolved', selfBytes: 200 },
  ]
  const graph = {
    rootPath: jest.fn((v) => [
      { node: { id: 0, name: 'root' } },
      { node: nodes[v], edge: { name: 'currentJob' } },
    ]),
  }
  const summary = load().topOwners({ nodes }, graph)
  expect(summary[0]).toMatchObject({ name: 'UnknownOwner', selfBytes: 200, count: 1 })
  expect(summary[1]).toMatchObject({ name: 'TelemetryPayload', selfBytes: 100, count: 2 })
  expect(summary[1].examples).toHaveLength(2)
  expect(summary[1].examples[0].rootPath[1].edge.name).toBe('currentJob')
  const cohort = load().topOwners({ nodes }, graph, new Set([2]))
  expect(cohort).toHaveLength(1)
  expect(cohort[0]).toMatchObject({ selfBytes: 60, count: 1 })
  expect(cohort[0].examples[0].rootPath[1].node.id).toBe(2)
})

test('active census replay rejects unpaired changed and nonfinite evidence without hiding raw overages', () => {
  const { census, capture, row, journal } = setup()
  census.phase = 'gzip'
  census.submit(row, journal)
  const event = { ...capture.mock.calls[1][1], name: 'gzip', startedAt: 22, endedAt: 23 }
  const options = {
    variant: 'capture',
    matched: reading(10, 50),
    native: { ...row, settled: { at: 24 } },
  }
  expect(() => load().validatePoint(event, options)).not.toThrow()
  const checkpoint = { ...event, name: 'gzip-checkpoint', stage: 'after-turn-2', round: 0 }
  expect(() => load().validatePoint(checkpoint, options)).not.toThrow()
  expect(() => load().validatePoint({ ...checkpoint, round: 6 }, options)).toThrow()
  for (const mutate of [
    (copy) => {
      copy.acceptanceEligible = true
    },
    (copy) => {
      copy.raw.at = NaN
    },
    (copy) => {
      copy.raw.retained++
    },
    (copy) => {
      copy.afterMajorGc.retained++
    },
    (copy) => {
      copy.rawMinusM++
    },
    (copy) => {
      copy.pending[0].jobId++
    },
    (copy) => {
      copy.pending.push(copy.pending[0])
    },
    (copy) => {
      copy.endedAt = 25
    },
    (copy) => {
      copy.startedAt = 19
    },
    (copy) => {
      copy.afterMajorGc = null
    },
  ]) {
    const changed = JSON.parse(JSON.stringify(event))
    mutate(changed)
    expect(() => load().validatePoint(changed, options)).toThrow()
  }
  const large = reading(20, 12 * 1024 * 1024)
  const overage = { ...event, raw: large, rawMinusM: large.retained - options.matched.retained }
  expect(() => load().validatePoint(overage, options)).not.toThrow()
  expect(() =>
    load().validatePoint(
      { ...event, name: 'M', reading: reading(9, 50), processRetainedBytes: 60 },
      options
    )
  ).toThrow('baseline changed')
})

test('active census captures the original pending post-turn checkpoint and reports absent overlaps', () => {
  const { census, memory, capture, row, journal } = setup()
  census.phase = 'gzip'
  census.submit(row, journal)
  memory.current.mockReturnValueOnce(reading(30, 300)).mockReturnValueOnce(reading(31, 90))
  for (const stage of ['after-second-gc', 'before-turn-1', 'after-turn-1', 'before-turn-2'])
    census.observe(0, stage, journal)
  expect(capture).toHaveBeenCalledTimes(2)
  census.observe(0, 'after-turn-2', journal)
  census.observe(1, 'after-turn-2', journal)
  expect(capture.mock.calls.map(([name]) => name)).toEqual(['M', 'gzip', 'gzip-checkpoint'])
  expect(capture.mock.calls[2][1]).toMatchObject({
    stage: 'after-turn-2',
    round: 0,
    raw: reading(30, 300),
    afterMajorGc: reading(31, 90),
  })
  expect(census.complete(['gzip']).checkpointCoverage).toEqual([
    { codec: 'gzip', pendingCheckpointCaptured: true },
  ])
  const absent = setup('scalar')
  absent.census.phase = 'gzip'
  absent.census.submit(absent.row, absent.journal)
  absent.journal.live.clear()
  absent.census.observe(0, 'after-turn-2', absent.journal)
  expect(absent.census.complete(['gzip']).checkpointCoverage).toEqual([
    { codec: 'gzip', pendingCheckpointCaptured: false },
  ])
})

test('active census fits full checkpoint and journal histories in stdout without losing evidence', () => {
  const manifest = {
    arm: 'public',
    kind: 'shareConsumer',
    childId: 'census',
    gc: { available: true },
    codecs: { gzip: true, zstd: true },
  }
  const uuid = '01020304-0506-0708-090a-0b0c0d0e0f10'
  const { kind, childId } = manifest
  const receipt = { receipt: 'disconnect', kind, childId, uuid, at: 50000 }
  const spaces = Object.fromEntries(Object.keys(SPACE_KINDS).map((name) => [name, 0]))
  let at = 0
  const settled = (rounds = SETTLE.rounds) => {
    const checkpoints = Array.from({ length: rounds }, () => {
      at += 101.125
      const heapUsed = 16000000 + Math.floor(at)
      return {
        ...reading(at, heapUsed),
        admittedAt: at - 100,
        observed: 3,
        spaces: { ...spaces, old_space: heapUsed - 2300000, code_space: 2300000 },
        heapUsedAfter: heapUsed + 100,
        heapRead: { attempts: 2, problem: null },
        engine: { bytecode: 1200000, code: 2300000, scripts: 3400000 },
      }
    })
    return { ...reading(at, checkpoints.at(-1).heapUsed), gc: { checkpoints } }
  }
  let tick = 10000
  const memory = { current: () => reading(++tick, 18000000 + tick) }
  const sampler = new PendingSampler(memory, { set: () => 1, clear: () => {} })
  const journal = new NativeJournal({ memory, sampler })
  const buffer = Buffer.alloc(372000)
  const result = Buffer.alloc(16384)
  for (let i = 0; i < journal.capacity; i++) {
    const codec = i < journal.capacity / 2 ? 'gzip' : 'zstd'
    journal.end(journal.begin(codec, { buffer }), result.subarray(0, 12000 + i))
  }
  const late = ['activeCensus', 'liveCensus', 'contract', 'settlement'].map(
    (name) => `scripts/e2e/telemetry/retained/${name}.js`
  )
  const readings = {
    manifest,
    uuid,
    diagnostic: true,
    acceptanceEligible: false,
    activeCensus: {
      checkpointCoverage: [
        { codec: 'gzip', pendingCheckpointCaptured: true },
        { codec: 'zstd', pendingCheckpointCaptured: false },
      ],
    },
    c0: settled(CONTROL_SETTLE_ROUNDS),
    between: Array.from({ length: 3 }, () => settled(CONTROL_SETTLE_ROUNDS)),
    c1: settled(CONTROL_SETTLE_ROUNDS),
    released: settled(),
    warmup: { m0: settled(), end: settled() },
    matched: settled(),
    actives: ['gzip', 'zstd', 'held'].map((phase) => ({ phase, ...settled() })),
    closed: settled(),
    native: journal.summary(),
    samples: sampler.summary(),
    marks: phaseCatalogue('public', true).map((phase, i) => ({
      phase,
      imports: { count: 1000, late: i < 2 ? [] : late },
    })),
  }
  const wire = (body) =>
    Buffer.from(`${JSON.stringify(receipt)}\n${JSON.stringify({ readings: body })}\n`)
  const plain = wire(readings)
  expect(plain.length).toBeGreaterThan(LIMITS.outputBytes)
  const overflow = new MemoryOutput(manifest)
  overflow.write(plain)
  expect(overflow.finish().failure).toBe('child output exceeded its bound')

  const packed = wire(packActiveReadings(readings))
  expect(packed.length).toBeLessThan((LIMITS.outputBytes * 7) / 8)
  const output = new MemoryOutput(manifest)
  output.write(packed)
  const parsed = output.finish()
  expect(parsed).toMatchObject({ failure: null, receipt, receipts: 1, results: 1 })
  expect(unpackActiveReadings(parsed.readings)).toStrictEqual(readings)
})

test('active census reads legacy evidence and rejects corrupt or oversized compressed data', () => {
  const original = {
    diagnostic: true,
    acceptanceEligible: false,
    matched: reading(1, 50),
    native: { rows: [] },
  }
  expect(unpackActiveReadings(original)).toBe(original)
  const packed = packActiveReadings(original)
  const invalid = { ...packed, censusGzip: `${packed.censusGzip}!` }
  expect(() => unpackActiveReadings(invalid)).toThrow('invalid census encoding')
  const truncated = { ...packed, censusGzip: packed.censusGzip.slice(0, -8) }
  expect(() => unpackActiveReadings(truncated)).toThrow()
  expect(() => unpackActiveReadings({ ...packed, matched: reading(1, 99) })).toThrow(
    'invalid census evidence'
  )
  const oversized = packActiveReadings({ ...original, excess: 'x'.repeat(256 * 1024) })
  expect(() => unpackActiveReadings(oversized)).toThrow()
})
