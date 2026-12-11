const fs = require('fs')
const {
  MEMORY_FLAGS,
  PEAK_SOURCE,
  WINDOW_CAPACITY,
  BoundaryWitness,
  ProcessMemory,
  PendingSampler,
  NativeJournal,
  dataBytes,
  engineFlags,
  flagsProblem,
  readProcStatus,
  selectPeakSource,
  sourceBytes,
  TREND,
} = require('../processMemory')
const { SPACE_KINDS, splitHeap } = require('../heapSpaces')

const STATUS = 'Name:\tnode\nVmHWM:\t    4096 kB\nVmRSS:\t    2048 kB\nThreads:\t4\n'

describe('the kernel high water', () => {
  afterEach(() => jest.restoreAllMocks())

  test('reads the high water and the current size in bytes from the process status', () => {
    jest.spyOn(fs, 'readFileSync').mockReturnValue(STATUS)

    expect(readProcStatus()).toEqual({ vmhwm: 4194304, vmrss: 2097152 })
  })

  test.each([
    ['a missing high water', 'VmRSS:\t 2048 kB\n'],
    ['a missing current size', 'VmHWM:\t 4096 kB\n'],
    ['an unparseable field', 'VmHWM:\t lots kB\nVmRSS:\t 2048 kB\n'],
  ])('is unavailable with %s', (_name, text) => {
    jest.spyOn(fs, 'readFileSync').mockReturnValue(text)

    expect(readProcStatus()).toBeNull()
  })

  test('is unavailable where the status cannot be read', () => {
    jest.spyOn(fs, 'readFileSync').mockImplementation(() => {
      throw new Error('ENOENT')
    })

    expect(readProcStatus()).toBeNull()
  })

  test('selects the source only when it can be read, and hands out a copy', () => {
    const selected = selectPeakSource(() => ({ vmhwm: 1, vmrss: 1 }))

    expect(selected).toEqual({ name: 'proc-self-status-vmhwm', units: 'bytes' })
    expect(selected).not.toBe(PEAK_SOURCE)
    expect(selectPeakSource(() => null)).toBeNull()
  })
})

describe('ProcessMemory', () => {
  const instances = []
  /** A meter over scripted readings, so each fact is exact. */
  const meter = (overrides = {}) => {
    const readings = { rss: 100, heapUsed: 10, external: 7, arrayBuffers: 3 }
    const status = { vmhwm: 500, vmrss: 100 }
    let tick = 0
    const sources = {
      read: () => status,
      gc: () => {},
      usage: () => ({ ...readings }),
      maxRss: () => 9999,
      now: () => ++tick,
      sleep: async () => {},
      ...overrides,
    }
    // Spaces that agree with the scripted heap, so a reading is never torn unless a test says so.
    sources.spaces ??= () => [
      { space_name: 'old_space', space_used_size: sources.usage().heapUsed },
    ]
    const memory = new ProcessMemory(sources)
    instances.push(memory)
    return { memory, readings, status }
  }

  afterEach(() => instances.splice(0).forEach((memory) => memory.stop()))

  test('freezes application imports at the loaded boundary and preserves later module names', () => {
    const files = ['probe.js']
    const { memory } = meter({ modules: () => [...files] })
    expect(memory.mark('startup').imports).toBeNull()
    files.push('client.js')
    memory.mark('loaded')
    expect(memory.mark('control:start').imports).toEqual({ count: 2, late: [] })
    files.push('lazy-wire.js')
    expect(memory.mark('control:c0').imports).toEqual({ count: 3, late: ['lazy-wire.js'] })
    expect(memory.mark('final').imports).toEqual({ count: 3, late: ['lazy-wire.js'] })
    expect(memory.mark('loaded').imports.late).toEqual(['lazy-wire.js'])
  })

  test('reads heap, external and RSS, and never adds the array buffers to the external bytes', () => {
    const { memory } = meter()

    expect(memory.current()).toEqual({
      at: 1,
      rss: 100,
      heapUsed: 10,
      external: 7,
      arrayBuffers: 3,
      retained: 17,
    })
  })

  test('records at a mark the high water, the raw maximum and what its interval covered', () => {
    const { memory, readings, status } = meter()
    readings.rss = 300
    readings.external = 40
    memory.current()
    readings.rss = 120
    readings.external = 9
    status.vmhwm = 800

    expect(memory.mark('first')).toEqual({
      phase: 'first',
      at: 2,
      rss: 120,
      vmhwm: 800,
      maxRss: 9999,
      covered: 300,
      coveredExternal: 40,
      imports: null,
    })
    expect(memory.mark('second')).toMatchObject({
      phase: 'second',
      covered: 120,
      coveredExternal: 9,
    })
    expect(memory.marks.map((mark) => mark.phase)).toEqual(['first', 'second'])
  })

  test('takes the current reading before the kernel high water, so the high water covers it', () => {
    const order = []
    const { memory } = meter({
      usage: () => {
        order.push('current')
        return { rss: 1, heapUsed: 1, external: 1, arrayBuffers: 0 }
      },
      read: () => {
        order.push('kernel')
        return { vmhwm: 5, vmrss: 1 }
      },
    })
    order.length = 0

    memory.mark('x')

    expect(order).toEqual(['current', 'kernel'])
  })

  test('has no high water, and reads no kernel status, without a selected source', () => {
    const read = jest.fn(() => null)
    const { memory } = meter({ read })
    read.mockClear()

    expect(memory.source).toBeNull()
    expect(memory.mark('x').vmhwm).toBeNull()
    expect(read).not.toHaveBeenCalled()
  })

  test('tells the engine collection function from a replacement', () => {
    expect(meter({ gc: null }).memory.gcCapability()).toEqual({
      available: false,
      native: false,
    })
    expect(meter({ gc: () => {} }).memory.gcCapability()).toEqual({
      available: true,
      native: false,
    })
    expect(meter({ gc: Math.max }).memory.gcCapability()).toEqual({
      available: true,
      native: true,
    })
  })

  test('settles successive collection pairs with callbacks delivered before every reading', async () => {
    const events = []
    const { memory } = meter({
      gc: () => events.push('gc'),
      sleep: async (ms) => events.push(`sleep ${ms}`),
      settleTurn: async () => events.push('collection callbacks'),
      usage: () => {
        events.push('read')
        return { rss: 100, heapUsed: 10, external: 7, arrayBuffers: 3 }
      },
      spaces: () => {
        events.push('spaces')
        return [{ space_name: 'old_space', space_used_size: 10 }]
      },
    })
    const settled = memory.settled()
    events.push('first await')
    const reading = await settled

    const heapRead = ['read', 'spaces', 'read', 'spaces', 'read']
    expect(events).toEqual([
      'gc',
      'sleep 100',
      'first await',
      'gc',
      'collection callbacks',
      'collection callbacks',
      'gc',
      ...heapRead,
      'gc',
      'sleep 100',
      'gc',
      'collection callbacks',
      'collection callbacks',
      'gc',
      ...heapRead,
    ])
    expect(reading).toMatchObject({ retained: 17, rss: 100 })
    expect(reading.gc.completedAt).toBe(reading.at)
    expect(reading.gc.admittedAt).toBeLessThan(reading.gc.completedAt)
  })

  test('counts the collections the engine reported while it settled', async () => {
    const owner = {}
    owner.memory = meter({ gc: () => (owner.memory.collections += 1) }).memory
    // Only the scripted collections may be reported; a real engine collection is not ours.
    owner.memory.observer.disconnect()

    expect((await owner.memory.settled()).gc.observed).toBe(6)
  })

  test('reads in the same tick as a final collection after the settlement turns, so turn garbage is not data', async () => {
    const events = []
    let heap = 1000
    const { memory } = meter({
      gc: () => {
        heap = 1000
        events.push('gc')
        queueMicrotask(() => events.push('tick'))
      },
      sleep: async () => events.push('sleep'),
      settleTurn: async () => {
        heap += 50000
        events.push('turn')
      },
      usage: () => {
        events.push('read')
        return { rss: 100, heapUsed: heap, external: 7, arrayBuffers: 3 }
      },
      spaces: () => {
        events.push('spaces')
        return [{ space_name: 'old_space', space_used_size: heap }]
      },
    })

    const reading = await memory.settled()

    const round = ['gc', 'sleep', 'tick', 'gc', 'turn', 'tick', 'turn', 'gc']
    const heapRead = ['read', 'spaces', 'read', 'spaces', 'read']
    expect(events.slice(0, round.length + heapRead.length + 1)).toEqual([
      ...round,
      ...heapRead,
      'tick',
    ])
    expect(reading.gc.checkpoints.map((point) => point.heapUsed)).toEqual([1000, 1000])
    expect(reading.retained).toBe(1007)
  })

  test('collects again before re-reading a torn checkpoint', async () => {
    const events = []
    let reads = 0
    const { memory } = meter({
      gc: () => events.push('gc'),
      spaces: () => {
        events.push('spaces')
        return [
          { space_name: 'old_space', space_used_size: 10 },
          { space_name: 'code_space', space_used_size: reads++ === 1 ? 1 : 0 },
        ]
      },
    })

    const point = (await memory.settled()).gc.checkpoints[0]

    expect(point.heapRead).toEqual({ attempts: 2, problem: null })
    expect(events.slice(0, 7)).toEqual(['gc', 'gc', 'gc', 'spaces', 'spaces', 'gc', 'spaces'])
  })

  test('takes a trend point: a settle round, the seed hook, then three reads each after its own collection', async () => {
    const events = []
    const { memory } = meter({
      gc: () => events.push('gc'),
      sleep: async (ms) => events.push(`sleep ${ms}`),
      settleTurn: async () => events.push('turn'),
      usage: () => {
        events.push('read')
        return { rss: 100, heapUsed: 10, external: 7, arrayBuffers: 3 }
      },
      spaces: () => {
        events.push('spaces')
        return [{ space_name: 'old_space', space_used_size: 10 }]
      },
    })

    const point = await memory.trendPoint(() => events.push('seed'))

    const heapRead = ['gc', 'read', 'spaces', 'read', 'spaces', 'read']
    expect(TREND).toEqual({ lifecycles: 40, reads: 3 })
    expect(events).toEqual([
      'gc',
      'sleep 100',
      'gc',
      'turn',
      'turn',
      'seed',
      ...heapRead,
      'turn',
      ...heapRead,
      'turn',
      ...heapRead,
    ])
    expect(point.reads).toHaveLength(3)
    expect(point.reads.every((read) => read.problem === null)).toBe(true)
    expect(point.engine).toEqual({ bytecode: expect.any(Number), scripts: expect.any(Number) })
  })

  test('refuses a trend point without a collection function or with the wrong flags', async () => {
    await expect(meter({ gc: null }).memory.trendPoint()).rejects.toThrow(
      'A trend point needs node --expose-gc'
    )
    const flagged = meter({ flags: ['--expose-gc'], execArgv: [] }).memory
    await expect(flagged.trendPoint()).rejects.toThrow('Invalid memory reading')
  })

  test('runs the trend into reserved storage, packing every read and keeping each first problem', async () => {
    const { runTrend } = require('../../src/telemetry/__tests__/fixtures/memoryForeground')
    let heap = 1000
    let torn = false
    const { memory } = meter({
      usage: () => ({ rss: 100, heapUsed: heap, external: 7, arrayBuffers: 3 }),
      spaces: () => {
        const old = { space_name: 'old_space', space_used_size: heap }
        // A collection that never stops: every space read moves old space.
        if (torn) heap++
        return [old, { space_name: 'code_space', space_used_size: 0 }]
      },
    })
    let cycles = 0
    const lasts = []
    const roles = []
    const trend = await runTrend({
      memory,
      roles: {
        run: (role, work) => {
          roles.push(role)
          return work()
        },
      },
      cycle: async (last) => {
        lasts.push(last)
        cycles++
        heap += 100
        torn = cycles === 7
      },
    })

    expect(cycles).toBe(TREND.lifecycles)
    expect(lasts.indexOf(true)).toBe(TREND.lifecycles - 1)
    expect(lasts.filter(Boolean)).toHaveLength(1)
    expect(roles).toEqual(Array(TREND.lifecycles).fill('fixture'))
    expect(trend.names).toEqual(['old_space', 'code_space'])
    expect(trend.points).toHaveLength(TREND.lifecycles)
    const [first, second] = trend.points
    expect(first.reads).toEqual([
      [1100, 1100, 7, 1100, 0],
      [0, 0, 0, 0, 0],
      [0, 0, 0, 0, 0],
    ])
    expect(second.reads[0]).toEqual([100, 100, 0, 100, 0])
    expect(trend.points.findIndex((point) => point.problem)).toBe(6)
    expect(trend.points.filter((point) => point.problem)).toEqual([
      expect.objectContaining({
        problem: expect.stringMatching(/old_space moved .* across the reading/),
      }),
    ])
  })

  test('keeps collecting past a delayed backing-store release and preserves every reading', async () => {
    let calls = 0
    const { memory } = meter({
      gc: () => (calls += 1),
      usage: () => ({
        rss: 100,
        heapUsed: calls < 6 ? 969696 : calls < 9 ? 900000 : 100,
        external: calls < 6 ? 131072 : calls < 9 ? 65536 : 0,
        arrayBuffers: calls < 6 ? 131072 : calls < 9 ? 65536 : 0,
      }),
    })
    const reading = await memory.settled()

    expect(calls).toBeGreaterThanOrEqual(12)
    expect(reading.gc.checkpoints.map((point) => point.retained)).toEqual([
      1100768, 965536, 100, 100,
    ])
    expect(reading.retained).toBe(100)
    expect(reading.gc.observed).toBeGreaterThanOrEqual(0)
    expect(memory.coveredExternal).toBe(131072)
  })

  test('bounds collection even when retained bytes never settle', async () => {
    let calls = 0
    const { memory } = meter({
      gc: () => (calls += 1),
      usage: () => ({ rss: 100, heapUsed: calls * 300000, external: 0, arrayBuffers: 0 }),
    })

    const reading = await memory.settled()

    expect(calls).toBe(18)
    expect(reading.gc.checkpoints).toHaveLength(6)
    expect(reading.retained).toBe(5400000)
  })

  test('gives only the resource control c0 and c1 twelve rounds', async () => {
    const { runControl } = require('../../src/telemetry/__tests__/fixtures/memoryForeground')
    let calls = 0
    const { memory } = meter({
      gc: () => calls++,
      usage: () => ({ rss: 100, heapUsed: calls * 32768, external: 0, arrayBuffers: 0 }),
    })
    const live = []
    try {
      const result = await runControl({
        kind: 'producer',
        lifecycles: 2,
        memory,
        roles: { run: (_role, work) => work(), read: () => ({}) },
        journal: { rows: [] },
        live,
      })
      expect(result.c0.gc.checkpoints).toHaveLength(12)
      expect(result.c1.gc.checkpoints).toHaveLength(12)
      expect(result.released.gc.checkpoints).toHaveLength(6)
      expect(live).toEqual([])
    } finally {
      for (const client of live) {
        await client.close(0)
        await client.drain()
        client.release()
      }
    }
  })

  test.each([7, 8, 9, 10, 11, 12])('allows a control to converge on round %i', async (rounds) => {
    let collections = 0
    const { memory } = meter({
      gc: () => collections++,
      usage: () => ({
        rss: 100,
        heapUsed: Math.min(collections / 3, rounds - 1) * 32768,
        external: 0,
        arrayBuffers: 0,
      }),
    })
    const reading = await memory.settled(null, null, 12)
    expect(reading.gc.checkpoints).toHaveLength(rounds)
    expect(reading.retained).toBe((rounds - 1) * 32768)
  })

  test('stops an unconverged control after twelve rounds', async () => {
    let calls = 0
    const { memory } = meter({
      gc: () => calls++,
      usage: () => ({ rss: 100, heapUsed: calls * 32768, external: 0, arrayBuffers: 0 }),
    })
    const reading = await memory.settled(null, null, 12)
    expect(calls).toBe(36)
    expect(reading.gc.checkpoints).toHaveLength(12)
    expect(reading.retained).toBe(1179648)
  })

  test.each(['heapUsed', 'external', 'arrayBuffers'])(
    'uses the exact 16384-byte convergence boundary for %s',
    async (field) => {
      for (const increment of [16384, 16385]) {
        let collections = 0
        const { memory } = meter({
          gc: () => collections++,
          usage: () => ({
            rss: 1,
            heapUsed: 1,
            external: 1,
            arrayBuffers: 1,
            [field]: (collections / 3) * increment,
          }),
        })
        const reading = await memory.settled()
        expect(reading.gc.checkpoints).toHaveLength(increment === 16384 ? 2 : 6)
      }
    }
  )

  test('declares eager compilation without invoking telemetry or warming native work', () => {
    expect(MEMORY_FLAGS).toEqual([
      '--expose-gc',
      '--no-lazy',
      '--no-lazy-feedback-allocation',
      '--no-flush-bytecode',
      '--min-semi-space-size=1',
      '--max-semi-space-size=1',
      ...engineFlags(),
    ])
  })

  test('turns off the V8 page pool from V8 14 and runs older engines single-threaded', () => {
    expect(engineFlags('12.4.254.21-node.57')).toEqual(['--single-threaded'])
    expect(engineFlags('13.6.233.17-node.63')).toEqual(['--single-threaded'])
    expect(engineFlags('14.0.365.4')).toEqual(['--no-memory-pool'])
    expect(engineFlags('14.6.202.34-node.40')).toEqual(['--no-memory-pool'])
    expect(MEMORY_FLAGS.slice(6)).toEqual(engineFlags(process.versions.v8))
  })

  test('takes no settled reading in a process without exactly the flags it requires', async () => {
    for (const execArgv of [
      [...MEMORY_FLAGS, '--single-threaded'],
      [...MEMORY_FLAGS, '--inspect'],
      [...MEMORY_FLAGS].reverse(),
      [],
    ]) {
      const gc = jest.fn()
      const { memory } = meter({ gc, flags: MEMORY_FLAGS, execArgv })
      await expect(memory.settled()).rejects.toThrow(
        `Invalid memory reading: node ran with [${execArgv.join(' ')}], not [${MEMORY_FLAGS.join(' ')}]`
      )
      expect(gc).not.toHaveBeenCalled()
    }
    expect(flagsProblem(MEMORY_FLAGS, [...MEMORY_FLAGS])).toBeNull()
    const { memory } = meter({
      flags: MEMORY_FLAGS,
      execArgv: [...MEMORY_FLAGS],
      spaces: () => [{ space_name: 'old_space', space_used_size: 10 }],
    })
    await expect(memory.settled()).resolves.toMatchObject({ heapUsed: 10 })
  })

  test('records the attempts of a checkpoint retried once, then exact', async () => {
    let reads = 0
    const { memory } = meter({
      spaces: () => [
        { space_name: 'old_space', space_used_size: 10 },
        { space_name: 'code_space', space_used_size: reads++ === 1 ? 1 : 0 },
      ],
    })

    const reading = await memory.settled()

    expect(reading.gc.checkpoints[0].heapRead).toEqual({ attempts: 2, problem: null })
    expect(reading.gc.checkpoints.at(-1)).not.toHaveProperty('heapRead')
    expect(dataBytes(reading)).toBe(17)
  })

  test('records every heap space, heapUsed read after them and the script source size at each checkpoint, with no read record when the first attempt is exact', async () => {
    const spaces = { old_space: 8, code_space: 2 }
    let heapUsed = 10
    const { memory } = meter({
      spaces: () => {
        heapUsed -= 1
        return Object.entries(spaces).map(([name, used]) => ({
          space_name: name,
          space_used_size: used,
        }))
      },
      usage: () => ({ rss: 100, heapUsed, external: 7, arrayBuffers: 3 }),
    })

    const point = (await memory.settled()).gc.checkpoints.at(-1)

    expect(point.spaces).toEqual(spaces)
    expect(point).toMatchObject({ heapUsed: 8, retained: 15, heapUsedAfter: 7 })
    expect(point).not.toHaveProperty('heapRead')
    expect(Number.isSafeInteger(point.engine.scripts)).toBe(true)
  })

  test('records a checkpoint torn on every attempt as invalid, so its data cannot be judged', async () => {
    let reads = 0
    const { memory } = meter({
      spaces: () => [
        { space_name: 'old_space', space_used_size: 10 },
        { space_name: 'code_space', space_used_size: reads++ % 2 },
      ],
    })

    const reading = await memory.settled()

    expect(reading.gc.checkpoints.at(-1).heapRead).toEqual({
      attempts: 10,
      problem: 'heap space code_space moved from 0 to 1 across the reading',
    })
    expect(() => dataBytes(reading)).toThrow(
      'Invalid memory reading: heap space code_space moved from 0 to 1 across the reading'
    )
  })

  test('refuses a settled reading without a collection function', async () => {
    const { memory } = meter({ gc: null })

    await expect(memory.settled()).rejects.toThrow('A settled reading needs node --expose-gc')
  })
})

describe('data bytes', () => {
  /** A settled reading whose final checkpoint has the given spaces. */
  const reading = (spaces, heapUsed, external = 7, heapUsedAfter = heapUsed) => ({
    gc: {
      checkpoints: [
        { heapUsed: 1, heapUsedAfter: 1, external: 1, spaces: { old_space: 1 } },
        { heapUsed, heapUsedAfter, external, spaces, engine: { bytecode: 40, scripts: 2 } },
      ],
    },
  })

  test('counts the object spaces and external memory of the final checkpoint, never engine spaces', () => {
    const spaces = { new_space: 10, old_space: 100, large_object_space: 5, code_space: 900 }

    expect(dataBytes(reading(spaces, 1015))).toBe(122)
    expect(sourceBytes(reading(spaces, 1015).gc.checkpoints.at(-1))).toBe(42)
  })

  test('refuses a reading with an unknown space or with spaces that do not sum to heapUsed', () => {
    expect(() => dataBytes(reading({ old_space: 10, mystery_space: 1 }, 11))).toThrow(
      'Invalid memory reading: unknown heap space mystery_space'
    )
    expect(() => dataBytes(reading({ old_space: 10 }, 10 + 16385))).toThrow(
      'Invalid memory reading: heap spaces sum to 10, heapUsed is 16395 before and 16395 after'
    )
    expect(() => dataBytes(reading({ old_space: 10 }, 10, 7, null))).toThrow(
      'Invalid memory reading: heap spaces sum to 10, heapUsed is 10 before and null after'
    )
    expect(() => dataBytes(reading(undefined, 10))).toThrow(
      'Invalid memory reading: heap spaces are missing'
    )
  })

  test('classifies every space once and accepts a sum within 16384 bytes of the heapUsed reads around it', () => {
    const kinds = Object.values(SPACE_KINDS)
    expect(kinds.filter((kind) => kind === 'object')).toHaveLength(6)
    expect(kinds.filter((kind) => kind === 'engine')).toHaveLength(7)
    expect(splitHeap({ old_space: 10, trusted_space: 4 }, 14 + 16384, 14 + 16384)).toEqual({
      object: 10,
      engine: 4,
      problem: null,
    })
    expect(splitHeap({ old_space: -1 }, 0, 0).problem).toBe(
      'heap space old_space size is not a count'
    )
  })

  test('refuses a sum that matches only the later heapUsed, as when the engine sweeps between the reads', () => {
    const spaces = { old_space: 200000 }
    expect(splitHeap(spaces, 350000, 200000).problem).toBe(
      'heap spaces sum to 200000, heapUsed is 350000 before and 200000 after'
    )
    expect(splitHeap(spaces, 200000, 350000).problem).toBe(
      'heap spaces sum to 200000, heapUsed is 200000 before and 350000 after'
    )
    expect(splitHeap(spaces, 216384, 200000).problem).toBeNull()
    expect(splitHeap(spaces, 200000, 216385).problem).toBe(
      'heap spaces sum to 200000, heapUsed is 200000 before and 216385 after'
    )
  })
})

describe('PendingSampler', () => {
  /** A sampler over a scripted clock and fake interval timers. */
  const sampler = () => {
    let tick = 0
    const intervals = new Map()
    let next = 0
    const memory = new ProcessMemory({
      read: () => null,
      gc: () => {},
      usage: () => ({ rss: ++tick * 10, heapUsed: 1, external: tick, arrayBuffers: 0 }),
      now: () => tick * 20,
    })
    const subject = new PendingSampler(memory, {
      set: (fn, ms) => {
        intervals.set(++next, { fn, ms })
        return next
      },
      clear: (handle) => intervals.delete(handle),
    })
    return { subject, intervals, memory }
  }

  test('starts one 20 ms interval for the first pending job and stops it with the last', () => {
    const { subject, intervals, memory } = sampler()

    subject.begin()
    subject.begin()
    expect([...intervals.values()].map((interval) => interval.ms)).toEqual([20])
    subject.end()
    expect(intervals.size).toBe(1)
    subject.end()
    expect(intervals.size).toBe(0)
    expect(subject.summary().windows).toBe(1)
    memory.stop()
  })

  test('reads at every submission, settlement and interval tick, and keeps a bounded summary', () => {
    const { subject, intervals, memory } = sampler()

    subject.begin()
    ;[...intervals.values()][0].fn()
    ;[...intervals.values()][0].fn()
    subject.end()

    expect(subject.summary()).toEqual({
      count: 4,
      windows: 1,
      pendingWindows: [{ begin: 20, end: 80, count: 4, rss: 40, external: 4 }],
      overflow: false,
      maxGapMs: 20,
      intervalMs: 20,
      peak: { rss: 40, heapUsed: 1, external: 4, arrayBuffers: 0 },
    })
    memory.stop()
  })

  test('describes each pending window from its submission to its settlement', () => {
    const { subject, intervals, memory } = sampler()

    const submitted = subject.begin()
    ;[...intervals.values()][0].fn()
    const settled = subject.end()
    subject.begin()
    subject.end()

    const [first, second] = subject.summary().pendingWindows
    expect(first).toEqual({ begin: submitted.at, end: settled.at, count: 3, rss: 30, external: 3 })
    expect(second).toEqual({ begin: 80, end: 100, count: 2, rss: 50, external: 5 })
    memory.stop()
  })

  test('reports more windows than it describes as an overflow instead of growing', () => {
    const { subject, memory } = sampler()

    for (let window = 0; window <= WINDOW_CAPACITY; window++) {
      subject.begin()
      subject.end()
    }

    const summary = subject.summary()
    expect(summary.windows).toBe(WINDOW_CAPACITY + 1)
    expect(summary.pendingWindows).toHaveLength(WINDOW_CAPACITY)
    expect(summary.overflow).toBe(true)
    memory.stop()
  })

  test('measures a gap only within one pending window', () => {
    const { subject, memory } = sampler()
    subject.begin()
    subject.end()
    subject.begin()
    subject.end()

    expect(subject.summary()).toMatchObject({ count: 4, windows: 2, maxGapMs: 20 })
    memory.stop()
  })

  test('keeps sampling a short native completion after cleanup requests a stop', () => {
    const { subject, intervals, memory } = sampler()
    memory.now = () => [3035.622099, 3043.31565][subject.count]
    const submitted = subject.begin()
    subject.stop()

    expect(intervals.size).toBe(1)
    const settled = subject.end()

    expect(intervals.size).toBe(0)
    expect(subject.pending).toBe(0)
    expect(settled.at - submitted.at).toBeLessThan(20)
    expect(subject.summary().pendingWindows).toEqual([
      { begin: submitted.at, end: settled.at, count: 2, rss: 20, external: 2 },
    ])
    memory.stop()
  })
})

describe('BoundaryWitness', () => {
  /** @returns {{witness: BoundaryWitness, settle: () => void, closed: Promise<void>}} */
  const disconnect = () => {
    let tick = 0
    let settle
    const closed = new Promise((resolve) => (settle = resolve))
    return { witness: new BoundaryWitness(() => ++tick), settle, closed }
  }

  test('records an action taken in the resolution continuation before its first yield', async () => {
    const { witness, settle, closed } = disconnect()
    const done = closed.then(() => {
      witness.resolved()
      witness.call('connect')
    })
    settle()
    await done
    await Promise.resolve()

    expect(witness.summary()).toEqual([
      { action: 'disconnect', at: 1 },
      { action: 'connect', at: 2 },
      { action: 'yield', at: 3 },
    ])
  })

  test('records an action behind an await after the first yield', async () => {
    const { witness, settle, closed } = disconnect()
    const done = closed.then(async () => {
      witness.resolved()
      await Promise.resolve()
      witness.call('connect')
    })
    settle()
    await done

    expect(witness.summary().map((event) => event.action)).toEqual([
      'disconnect',
      'yield',
      'connect',
    ])
  })
})

describe('NativeJournal', () => {
  const stops = []
  /** A journal over one codec module whose `compress` is the given function. */
  const journalOf = (compress, options = {}) => {
    let tick = 0
    const memory = new ProcessMemory({
      read: () => null,
      gc: () => {},
      usage: () => ({ rss: 1, heapUsed: 1, external: 1, arrayBuffers: 1 }),
      now: () => ++tick,
    })
    stops.push(() => memory.stop())
    const sampler = new PendingSampler(memory, { set: () => 1, clear: () => {} })
    const module = { compress }
    const journal = new NativeJournal({ memory, sampler, ...options })
    journal.observe('gzip', module)
    return { journal, module, sampler }
  }

  afterEach(() => stops.splice(0).forEach((stop) => stop()))

  test('returns exactly what the codec returned and journals the job, input and result', async () => {
    const backing = new ArrayBuffer(4096)
    const input = Buffer.from(backing, 0, 2000)
    const output = Buffer.alloc(100)
    const job = { buffer: input }
    const { journal, module } = journalOf(async () => output)

    const result = module.compress(job)
    expect(journal.live.size).toBe(1)

    expect(await result).toBe(output)
    expect(journal.live.size).toBe(0)
    const [row] = journal.summary().rows
    expect(row).toMatchObject({
      id: 1,
      codec: 'gzip',
      inputBytes: 2000,
      inputBackingBytes: 4096,
      outcome: 'resolved',
      resultBytes: 100,
      resultBackingBytes: 100,
      distinctBackingBytes: 4196,
      retired: false,
    })
    expect(new Set([row.jobId, row.inputId, row.inputBackingId, row.resultId]).size).toBe(4)
    expect(row.submitted.at).toBeLessThan(row.settled.at)
  })

  test('counts a backing store shared by the input and the result once', async () => {
    const backing = new ArrayBuffer(4096)
    const { module, journal } = journalOf(async () => Buffer.from(backing, 2000, 100))

    await module.compress({ buffer: Buffer.from(backing, 0, 2000) })

    const [row] = journal.summary().rows
    expect(row.inputBackingId).toBe(row.resultBackingId)
    expect(row.distinctBackingBytes).toBe(4096)
  })

  test('issues the same identity to the same object and never keeps it alive', async () => {
    const { journal, module } = journalOf(async () => Buffer.alloc(1))
    const object = {}

    expect(journal.idOf(object)).toBe(journal.idOf(object))
    expect(journal.idOf({})).not.toBe(journal.idOf(object))
    expect(journal.idOf(null)).toBeNull()
    expect(journal.idOf(3)).toBeNull()

    const job = { buffer: Buffer.alloc(2000) }
    await module.compress(job)
    expect(journal.issued).toBeInstanceOf(WeakMap)
    const roots = []
    const visit = (value, depth) => {
      if (value === null || typeof value !== 'object' || value instanceof WeakMap || depth > 4)
        return
      roots.push(value)
      for (const child of value instanceof Set || value instanceof Map
        ? value
        : Object.values(value))
        visit(child, depth + 1)
    }
    visit({ rows: journal.rows, live: journal.live, summary: journal.summary() }, 0)
    for (const held of [object, job, job.buffer, job.buffer.buffer])
      expect(roots.includes(held)).toBe(false)
  })

  test('preserves a rejection and records the job as rejected', async () => {
    const failure = new Error('codec failed')
    const { module, journal } = journalOf(async () => {
      throw failure
    })

    await expect(module.compress({ buffer: Buffer.alloc(10) })).rejects.toBe(failure)
    await Promise.resolve()

    expect(journal.summary().rows[0]).toMatchObject({ outcome: 'rejected', resultBytes: 0 })
    expect(journal.live.size).toBe(0)
  })

  test('preserves a synchronous throw and settles the row', () => {
    const failure = new Error('sync')
    const { module, journal } = journalOf(() => {
      throw failure
    })

    expect(() => module.compress({ buffer: Buffer.alloc(10) })).toThrow(failure)

    expect(journal.summary().rows[0]).toMatchObject({ outcome: 'rejected' })
    expect(journal.live.size).toBe(0)
  })

  test('marks a job that settles in a later lifecycle as retired', async () => {
    let epoch = 0
    let release
    const { module, journal } = journalOf(() => new Promise((resolve) => (release = resolve)), {
      epoch: () => epoch,
    })
    const pending = module.compress({ buffer: Buffer.alloc(10) })
    epoch += 1
    release(Buffer.alloc(1))
    await pending

    expect(journal.summary().rows[0].retired).toBe(true)
  })

  test('tells the arm about each submission, after the job was started', async () => {
    const order = []
    const { module } = journalOf(
      async () => {
        order.push('compress')
        return Buffer.alloc(1)
      },
      { onSubmit: (row) => order.push(`submitted ${row.id}`) }
    )

    await module.compress({ buffer: Buffer.alloc(10) })

    expect(order).toEqual(['compress', 'submitted 1'])
  })

  test('keeps at most its capacity and reports the overflow, while the codec still runs', async () => {
    const { module, journal } = journalOf(async () => Buffer.alloc(1), { capacity: 1 })

    await module.compress({ buffer: Buffer.alloc(10) })
    const second = await module.compress({ buffer: Buffer.alloc(10) })

    expect(second).toEqual(Buffer.alloc(1))
    expect(journal.summary()).toMatchObject({ overflow: true, live: 0 })
    expect(journal.summary().rows).toHaveLength(1)
  })

  test('records the most jobs it saw pending at once', async () => {
    const releases = []
    const { module, journal } = journalOf(() => new Promise((resolve) => releases.push(resolve)))
    const first = module.compress({ buffer: Buffer.alloc(10) })
    const second = module.compress({ buffer: Buffer.alloc(10) })
    releases.forEach((release) => release(Buffer.alloc(1)))
    await Promise.all([first, second])

    expect(journal.summary().maxLive).toBe(2)
  })

  test('restores every wrapped module', () => {
    const original = async () => Buffer.alloc(1)
    const { module, journal } = journalOf(original)
    expect(module.compress).not.toBe(original)

    journal.restoreAll()

    expect(module.compress).toBe(original)
  })
})
