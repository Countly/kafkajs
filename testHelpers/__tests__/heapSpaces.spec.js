const { READ_ATTEMPTS, readHeap, splitCheckpoint } = require('../heapSpaces')

/**
 * A scripted engine: each attempt is five reads, `heapUsed`, spaces, `heapUsed`, spaces,
 * `heapUsed`, taken from the given attempts in order; the last attempt repeats.
 * @param {Array<{heapUsed: number[], spaces: Array<Record<string, number>>}>} attempts
 */
const engine = (attempts) => {
  const log = []
  let attempt = 0
  let heapReads = 0
  let spaceReads = 0
  const current = () => attempts[Math.min(attempt, attempts.length - 1)]
  return {
    log,
    sources: {
      usage: () => {
        log.push('heapUsed')
        const heapUsed = current().heapUsed[heapReads++]
        return { heapUsed, rss: 1 }
      },
      statistics: () => {
        log.push('spaces')
        const spaces = current().spaces[spaceReads++]
        return Object.entries(spaces).map(([name, used]) => ({
          space_name: name,
          space_used_size: used,
        }))
      },
      turn: async () => {
        log.push('turn')
        attempt++
        heapReads = 0
        spaceReads = 0
      },
    },
  }
}

const SPACES = { new_space: 100000, old_space: 900000, code_space: 200000, trusted_space: 50000 }
const SUM = 1250000
const exact = { heapUsed: [SUM, SUM + 1500, SUM + 2000], spaces: [SPACES, { ...SPACES }] }
const READ = ['heapUsed', 'spaces', 'heapUsed', 'spaces', 'heapUsed']

describe('readHeap', () => {
  test('accepts an exact first reading with no turn, keeping the first memory and space reads', async () => {
    const { log, sources } = engine([exact])
    const heap = await readHeap(sources)
    expect(log).toEqual(READ)
    expect(heap).toMatchObject({
      usage: { heapUsed: SUM, rss: 1 },
      heapUsedAfter: SUM + 1500,
      attempts: 1,
      problem: null,
    })
    expect(heap.statistics).toContainEqual({ space_name: 'old_space', space_used_size: 900000 })
  })

  test('runs the collection right before every sequence, a retry included, with no turn between', async () => {
    const torn = { ...exact, spaces: [SPACES, { ...SPACES, old_space: SPACES.old_space + 1 }] }
    const { log, sources } = engine([torn, exact])
    const heap = await readHeap({ ...sources, collect: () => log.push('gc') })
    expect(log).toEqual(['gc', ...READ, 'turn', 'gc', ...READ])
    expect(heap).toMatchObject({ attempts: 2, problem: null })
  })

  test.each(['old_space', 'code_space', 'trusted_space'])(
    'retries a reading whose %s moved by one byte between the space reads, then accepts the next',
    async (name) => {
      const torn = { ...exact, spaces: [SPACES, { ...SPACES, [name]: SPACES[name] + 1 }] }
      const { log, sources } = engine([torn, exact])
      const heap = await readHeap(sources)
      expect(log).toEqual([...READ, 'turn', ...READ])
      expect(heap).toMatchObject({ attempts: 2, problem: null })
    }
  )

  test('retries a buffer taken between the space reads that every sum and heapUsed tolerance would hide', async () => {
    const lab = 10000
    const torn = {
      heapUsed: [SUM, SUM + lab, SUM + lab],
      spaces: [SPACES, { ...SPACES, code_space: SPACES.code_space + lab }],
    }
    const { sources } = engine([torn, exact])
    expect(await readHeap(sources)).toMatchObject({ attempts: 2, problem: null })
  })

  test('is invalid after ten torn attempts, never a pass', async () => {
    const torn = { ...exact, spaces: [SPACES, { ...SPACES, code_space: 212448 }] }
    const { log, sources } = engine([torn])
    const heap = await readHeap(sources)
    expect(READ_ATTEMPTS).toBe(10)
    expect(log.filter((read) => read === 'turn')).toHaveLength(9)
    expect(heap).toMatchObject({
      attempts: 10,
      problem: 'heap space code_space moved from 200000 to 212448 across the reading',
    })
    expect(
      splitCheckpoint({
        spaces: SPACES,
        heapUsed: SUM,
        heapUsedAfter: SUM,
        heapRead: { attempts: heap.attempts, problem: heap.problem },
      }).problem
    ).toBe(heap.problem)
  })

  test('accepts new_space jitter up to 16 KiB, the reads own allocation, and retries more', async () => {
    // heapUsed follows halfway, so only the new_space bound can refuse the second read.
    const jitter = (bytes) => ({
      heapUsed: [SUM, SUM + Math.trunc(bytes / 2), SUM + Math.trunc(bytes / 2)],
      spaces: [SPACES, { ...SPACES, new_space: SPACES.new_space + bytes }],
    })
    expect(await readHeap(engine([jitter(16384)]).sources)).toMatchObject({
      attempts: 1,
      problem: null,
    })
    expect(await readHeap(engine([jitter(-16384)]).sources)).toMatchObject({
      attempts: 1,
      problem: null,
    })
    expect(await readHeap(engine([jitter(16385), exact]).sources)).toMatchObject({
      attempts: 2,
      problem: null,
    })
    expect(await readHeap(engine([jitter(-16385)]).sources)).toMatchObject({
      attempts: 10,
      problem: 'heap space new_space moved from 100000 to 83615 across the reading',
    })
  })

  test.each([
    ['the second', [SUM, SUM + 16385, SUM + 16385]],
    ['the third', [SUM, SUM, SUM + 16385]],
    ['the second, falling', [SUM, SUM - 16385, SUM - 16385]],
    ['the third, drifting in steps under 16 KiB', [SUM, SUM + 10000, SUM + 20000]],
  ])('retries when %s heapUsed read disagrees by more than 16 KiB', async (_name, heapUsed) => {
    const { sources } = engine([{ ...exact, heapUsed }, exact])
    expect(await readHeap(sources)).toMatchObject({ attempts: 2, problem: null })
    const { sources: stuck } = engine([{ ...exact, heapUsed }])
    expect((await readHeap(stuck)).problem).not.toBeNull()
  })

  test('retries a space sum more than 16 KiB off the first heapUsed, and accepts 16 KiB', async () => {
    const off = (bytes) => ({
      heapUsed: [SUM + bytes, SUM + bytes, SUM + bytes],
      spaces: [SPACES, SPACES],
    })
    expect(await readHeap(engine([off(16384)]).sources)).toMatchObject({ attempts: 1 })
    const { sources } = engine([off(16385)])
    expect(await readHeap(sources)).toMatchObject({
      attempts: 10,
      problem: `heap spaces sum to ${SUM}, heapUsed is ${SUM + 16385} before and ${SUM + 16385} after`,
    })
  })

  test('is invalid for an unknown space name, in either space read', async () => {
    const first = { ...exact, spaces: [{ ...SPACES, mystery_space: 0 }, SPACES] }
    expect((await readHeap(engine([first]).sources)).problem).toBe(
      'unknown heap space mystery_space'
    )
    const second = { ...exact, spaces: [SPACES, { ...SPACES, mystery_space: 0 }] }
    expect((await readHeap(engine([second]).sources)).problem).toBe(
      'unknown heap space mystery_space'
    )
  })

  test('retries a space that appears or vanishes between the space reads', async () => {
    const appeared = { ...exact, spaces: [SPACES, { ...SPACES, shared_space: 0 }] }
    const heap = await readHeap(engine([appeared]).sources)
    expect(heap).toMatchObject({
      attempts: 10,
      problem: 'heap space shared_space moved from undefined to 0 across the reading',
    })
  })

  test('reads the real engine of this Node exactly', async () => {
    const heap = await readHeap({ usage: () => process.memoryUsage() })
    expect(heap.problem).toBeNull()
    expect(heap.attempts).toBeLessThanOrEqual(READ_ATTEMPTS)
  })
})
