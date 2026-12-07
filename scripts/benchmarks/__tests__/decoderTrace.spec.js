const fs = require('fs')
const os = require('os')
const path = require('path')
const {
  TRACE_FLAGS,
  analyse,
  classify,
  collect,
  contrast,
  features,
  parseArgs,
  parseTrace,
} = require('../diagnostics/decoderTrace')

const RESULT = (nsPerOp) =>
  JSON.stringify({ available: 1, arm: 'readUVarIntArrayAsync', nsPerOp, elements: 2000 })

const DEOPT = [
  '[bailout (kind: deopt-eager, reason: wrong map): begin. deoptimizing 0x2a1c0901 <JSFunction readUVarIntArrayAsync (sfi = 0x2a1c0911)>, 0x3b00 <Code TURBOFAN_JS>, opt id 7, bytecode offset 45, deopt exit 3, FP to SP delta 96, caller SP 0x7ffd, pc 0x7f00]',
  '            ;;; deoptimize at </home/runner/work/_temp/tree-b/src/protocol/decoder.js:556:12>',
]

const EXCERPT = [
  '[marking 0x2a1c0829 <JSFunction readUVarInt (sfi = 0x2a1c0811)> for optimization to MAGLEV, ConcurrencyMode::kConcurrent, reason: hot and stable]',
  '[compiling method 0x2a1c0829 <JSFunction readUVarInt (sfi = 0x2a1c0811)> (target MAGLEV), mode: ConcurrencyMode::kConcurrent]',
  '[completed compiling 0x2a1c0829 <JSFunction readUVarInt (sfi = 0x2a1c0811)> (target MAGLEV) - took 0.000, 1.110, 0.025 ms]',
  '[completed compiling 0x2a1c0901 <JSFunction readUVarIntArrayAsync (sfi = 0x2a1c0911)> (target TURBOFAN_JS) OSR - took 0.100, 5.200, 0.300 ms]',
  '[aborted optimizing 0x2a1c0a01 <JSFunction (sfi = 0x2a1c0a11)> (target TURBOFAN_JS) because: Function is being debugged]',
  'Budget used: 230/920 -- 2 candidate(s) for inlining:',
  '- candidate: JSCall node #120 with frequency 2000, has_heapnum_param:0, 1 target(s):',
  'Inlining 0x55d0 <SharedFunctionInfo readUVarInt> into 0x55e0 <SharedFunctionInfo readUVarIntArrayAsync>',
  'Not inlining 0x55f0 <SharedFunctionInfo assertCount> into 0x55e0 <SharedFunctionInfo readUVarIntArrayAsync> because maximum inlining id has been reached.',
  ...DEOPT,
  `[completed compiling 0x2a1c0b01 <JSFunction dec${RESULT(1234.5)}`,
].join('\n')

describe('Benchmarks > decoderTrace diagnostic', () => {
  test('parses optimisations, deoptimisations, inlining and the result glued to a cut trace line', () => {
    const trace = parseTrace(EXCERPT)
    expect(trace.result).toEqual({
      available: 1,
      arm: 'readUVarIntArrayAsync',
      nsPerOp: 1234.5,
      elements: 2000,
    })
    expect(trace.compiled).toEqual([
      { fn: 'readUVarInt', tier: 'MAGLEV' },
      { fn: 'readUVarIntArrayAsync', tier: 'TURBOFAN_JS OSR' },
    ])
    expect(trace.aborted).toEqual([
      { fn: '(anonymous)', tier: 'TURBOFAN_JS', reason: 'Function is being debugged' },
    ])
    expect(trace.deopts).toEqual([
      {
        fn: 'readUVarIntArrayAsync',
        kind: 'deopt-eager',
        reason: 'wrong map',
        code: 'TURBOFAN_JS',
        position: '<src/protocol/decoder.js:556:12>',
      },
    ])
    expect(trace.inlined).toEqual([{ callee: 'readUVarInt', caller: 'readUVarIntArrayAsync' }])
    expect(trace.notInlined).toEqual([
      {
        callee: 'assertCount',
        caller: 'readUVarIntArrayAsync',
        reason: 'maximum inlining id has been reached',
      },
    ])
    expect(trace.budgets).toEqual([{ used: 230, max: 920, candidates: 2 }])
    expect(features(trace)).toEqual([
      'aborted (anonymous) (TURBOFAN_JS): Function is being debugged',
      'deopt readUVarIntArrayAsync (TURBOFAN_JS, deopt-eager): wrong map',
      'inlined readUVarInt into readUVarIntArrayAsync',
      'not inlined assertCount into readUVarIntArrayAsync: maximum inlining id has been reached',
      'optimised readUVarInt (MAGLEV)',
      'optimised readUVarIntArrayAsync (TURBOFAN_JS OSR)',
    ])
  })

  test('counts a repeated event as its own feature and finds no result in a trace without one', () => {
    const trace = parseTrace([...DEOPT, ...DEOPT, '{"available":1,"nsPerOp":'].join('\n'))
    expect(trace.result).toBeNull()
    expect(features(trace)).toEqual([
      'deopt readUVarIntArrayAsync (TURBOFAN_JS, deopt-eager): wrong map',
      'deopt readUVarIntArrayAsync (TURBOFAN_JS, deopt-eager): wrong map (2 times)',
    ])
  })

  test('classifies each process against the median ns/op of A and marks processes without one failed', () => {
    const { reference, processes } = classify(
      [
        { side: 'A', nsPerOp: 100 },
        { side: 'A', nsPerOp: 98 },
        { side: 'A', nsPerOp: 102 },
        { side: 'B', nsPerOp: 103 },
        { side: 'B', nsPerOp: 104 },
        { side: 'B', nsPerOp: null },
      ],
      0.035
    )
    expect(reference).toBe(100)
    expect(processes.map(({ side, speed }) => `${side}:${speed}`)).toEqual([
      'A:fast',
      'A:fast',
      'A:fast',
      'B:fast',
      'B:slow',
      'B:failed',
    ])
    expect(processes[4].ratio).toBeCloseTo(1.04, 10)
    const empty = classify([{ side: 'B', nsPerOp: 100 }], 0.035)
    expect(empty).toEqual({
      reference: null,
      processes: [{ side: 'B', nsPerOp: 100, ratio: null, speed: 'failed' }],
    })
  })

  test('ranks features by how much more often they occur in one group than the other', () => {
    expect(contrast([['a', 'b'], ['a']], [['b'], ['b', 'c']])).toEqual([
      { feature: 'a', left: 1, right: 0, difference: 1 },
      { feature: 'b', left: 0.5, right: 1, difference: -0.5 },
      { feature: 'c', left: 0, right: 0.5, difference: -0.5 },
    ])
    expect(contrast([['a']], [['a']])).toEqual([])
    expect(contrast([], [['a']])).toEqual([])
  })

  test('collects interleaved A/B processes under the trace flags and analyses their traces', () => {
    const out = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-trace-'))
    try {
      const calls = []
      const spawn = (command, argv, { cwd, stdio }) => {
        const run = calls.filter((call) => call.cwd === cwd).length
        calls.push({ command, argv, cwd })
        const slow = cwd === 'tree-b' && run % 2 === 1
        fs.writeSync(stdio[1], [...(slow ? DEOPT : []), RESULT(slow ? 110 : 100)].join('\n'))
        return { status: 0, signal: null }
      }
      const record = collect(
        {
          trees: { A: 'tree-a', B: 'tree-b' },
          arm: 'readUVarIntArrayAsync',
          runs: 2,
          flags: ['--no-concurrent-recompilation'],
          out,
        },
        { spawn, head: (dir) => `head-of-${dir}` }
      )
      expect(calls.map(({ cwd }) => cwd)).toEqual(['tree-a', 'tree-b', 'tree-b', 'tree-a'])
      expect(calls[0].command).toBe(process.execPath)
      expect(calls[0].argv).toEqual([
        ...TRACE_FLAGS,
        '--no-concurrent-recompilation',
        'scripts/benchmarks/arrayDecode.js',
        '--arm',
        'readUVarIntArrayAsync',
        '--work-multiplier',
        '1',
      ])
      expect(record.trees).toEqual({ A: 'head-of-tree-a', B: 'head-of-tree-b' })

      const summary = analyse({ out, threshold: 0.035 })
      expect(summary.counts).toEqual({
        A: { fast: 2, slow: 0, failed: 0 },
        B: { fast: 1, slow: 1, failed: 0 },
      })
      expect(summary.slowVersusFastB).toEqual([
        {
          feature: 'deopt readUVarIntArrayAsync (TURBOFAN_JS, deopt-eager): wrong map',
          left: 1,
          right: 0,
          difference: 1,
        },
      ])
      expect(summary.processes.map(({ run, side, speed }) => `${run}${side}:${speed}`)).toEqual([
        '0A:fast',
        '0B:fast',
        '1B:slow',
        '1A:fast',
      ])
      expect(JSON.parse(fs.readFileSync(path.join(out, 'summary.json'), 'utf8')).counts).toEqual(
        summary.counts
      )
      expect(fs.readFileSync(path.join(out, 'summary.md'), 'utf8')).toContain(
        '| deopt readUVarIntArrayAsync (TURBOFAN_JS, deopt-eager): wrong map | 1.00 | 0.00 |'
      )
    } finally {
      fs.rmSync(out, { recursive: true, force: true })
    }
  })

  test('parses collect and analyse arguments strictly', () => {
    expect(
      parseArgs(['collect', '--tree-a', 'a', '--tree-b', 'b', '--out', 'o', '--flags', ''])
    ).toEqual({
      mode: 'collect',
      out: 'o',
      arm: 'readUVarIntArrayAsync',
      runs: 20,
      flags: [],
      trees: { A: 'a', B: 'b' },
    })
    expect(parseArgs(['analyse', '--out', 'o'])).toEqual({
      mode: 'analyse',
      out: 'o',
      threshold: 0.035,
    })
    for (const argv of [
      [],
      ['measure', '--out', 'o'],
      ['analyse'],
      ['analyse', '--out', 'o', '--out', 'p'],
      ['analyse', '--out', 'o', '--threshold', '0'],
      ['analyse', '--out', 'o', '--runs', '3'],
      ['collect', '--tree-a', 'a', '--out', 'o'],
      ['collect', '--tree-a', 'a', '--tree-b', 'b', '--out', 'o', '--arm', 'nope'],
      ['collect', '--tree-a', 'a', '--tree-b', 'b', '--out', 'o', '--runs', '0'],
      ['collect', '--tree-a', 'a', '--tree-b', 'b', '--out', 'o', '--flags', 'rm -rf'],
    ])
      expect(() => parseArgs(argv)).toThrow(/^usage:/)
  })
})
