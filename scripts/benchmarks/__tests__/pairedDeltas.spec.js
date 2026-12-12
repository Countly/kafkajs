const { pick } = require('../report')
const { pairedDeltas, pairedSchedule, ROUNDS, JUDGED_ROUNDS } = require('../pairedDeltas')

const PAIRED = { base: 'fork@base', control: 'fork@base-aa', candidate: 'fork' }
const entryOf = () => ({
  name: 'paired',
  arms: ['fork@base', 'fork', 'fork@base-aa'],
  metrics: [
    { key: 'cpu', unit: 'us' },
    { key: 'wall', unit: 'ms' },
  ],
  paired: { ...PAIRED, judged: 'cpu', metrics: ['cpu', 'wall'] },
})
/** Outcomes whose round `n` of each arm reports the arm's value at index `n` as cpu and wall. */
const outcomesOf = ({ base, control, candidate }) =>
  new Map([
    ['fork@base', { outputs: base.map((cpu) => ({ cpu, wall: cpu })) }],
    ['fork@base-aa', { outputs: control.map((cpu) => ({ cpu, wall: cpu })) }],
    ['fork', { outputs: candidate.map((cpu) => ({ cpu, wall: cpu })) }],
  ])
const judgedRow = (result) => result.detail.table.rows[0]
const verdictOf = (result) => judgedRow(result)[9]

// Round 1 is a wild warm-up: a = -100, d = +150, never judged. The judged base and control rounds
// differ by 1 either way, so median |a| is 1.
const QUIET = {
  base: [500, 100, 101, 99, 100, 100, 100, 101, 99, 100, 100, 101, 99],
  control: [400, 101, 100, 100, 99, 101, 101, 100, 100, 99, 101, 100, 100],
}
// 5 below the mean of base and control in every judged round, give or take 0.5.
const GAIN = [600, 95, 96, 94, 95, 95, 96, 95, 94, 95, 96, 95, 94]

describe('Benchmarks > pairedDeltas', () => {
  test('the schedule runs a warm-up round, then each of the six arm orders twice, every arm in every position four times', () => {
    const schedule = pairedSchedule(PAIRED)
    const rounds = Array.from({ length: ROUNDS }, (_, r) =>
      schedule.filter(([, round]) => round === r + 1).map(([arm]) => arm)
    )

    expect(schedule).toHaveLength(3 * ROUNDS)
    expect(rounds[0]).toEqual(['fork@base', 'fork', 'fork@base-aa'])
    const judged = rounds.slice(1).map((arms) => arms.join(' '))
    expect(new Set(judged).size).toBe(6)
    for (const order of new Set(judged)) {
      expect(judged.filter((each) => each === order)).toHaveLength(2)
    }
    for (const arm of ['fork@base', 'fork', 'fork@base-aa']) {
      for (const position of [0, 1, 2]) {
        expect(rounds.slice(1).filter((arms) => arms[position] === arm)).toHaveLength(
          JUDGED_ROUNDS / 3
        )
      }
    }
  })

  test('one slow base round does not hide a gain: the gain is shown, lower, where the largest A/A delta would have hidden it', () => {
    const base = [...QUIET.base]
    base[5] = 130

    const result = pairedDeltas(entryOf(), outcomesOf({ ...QUIET, base, candidate: GAIN }), pick)

    expect(judgedRow(result)).toEqual([
      'cpu',
      'judged',
      '-100, 150',
      '1, -1, 1, -1, -29, 1, -1, 1, -1, 1, -1, 1',
      '1',
      '29',
      '-5.5, -4.5, -5.5, -4.5, -20.5, -4.5, -5.5, -5.5, -4.5, -4.5, -5.5, -5.5',
      '-5.5',
      '12 of 12',
      'shown, lower',
      'us',
    ])
    expect(result.detail.table.rows[1][9]).toBe('info')
    expect(result.rows.slice(0, 2)).toEqual([
      expect.objectContaining({
        arm: 'fork@base-aa minus fork@base',
        metric: 'cpuDelta',
        status: 'valid',
        runs: 12,
      }),
      expect.objectContaining({
        arm: 'fork minus the mean of fork@base and fork@base-aa',
        status: 'valid',
        median: -5.5,
        runs: 12,
      }),
    ])
  })

  test('one slow candidate round does not hide a gain: 11 of 12 signs agree and it is shown', () => {
    const candidate = [...GAIN]
    candidate[5] = 130

    const result = pairedDeltas(entryOf(), outcomesOf({ ...QUIET, candidate }), pick)

    expect(judgedRow(result).slice(7, 10)).toEqual(['-4.5', '11 of 12', 'shown, lower'])
  })

  test('a candidate of the same code, with one slow round, is not shown', () => {
    const offsets = [0, 1, -1, 1, -1, -7, 1, -1, 1, -1, 1, -1, 1]
    const candidate = QUIET.base.map((b, i) => (b + QUIET.control[i]) / 2 + offsets[i])

    const result = pairedDeltas(entryOf(), outcomesOf({ ...QUIET, candidate }), pick)

    expect(judgedRow(result).slice(7, 10)).toEqual(['1', '6 of 12', 'not shown'])
  })

  test('a gain with only 10 of 12 signs agreeing is not shown', () => {
    const candidate = [...GAIN]
    candidate[2] = 102
    candidate[9] = 101

    const result = pairedDeltas(entryOf(), outcomesOf({ ...QUIET, candidate }), pick)

    expect(judgedRow(result).slice(7, 10)).toEqual(['-5.5', '10 of 12', 'not shown'])
  })

  test('a change no larger than the typical A/A delta is not shown, even with every sign agreeing', () => {
    const candidate = QUIET.base.map((b, i) => (b + QUIET.control[i]) / 2 - 0.5)

    const result = pairedDeltas(entryOf(), outcomesOf({ ...QUIET, candidate }), pick)

    expect(judgedRow(result).slice(4, 10)).toEqual([
      '1',
      '1',
      Array(12).fill('-0.5').join(', '),
      '-0.5',
      '12 of 12',
      'not shown',
    ])
  })

  test('11 judged rounds give inconclusive rows and no verdict, counted by the arm with the fewest runs', () => {
    const result = pairedDeltas(
      entryOf(),
      outcomesOf({ ...QUIET, candidate: GAIN.slice(0, 12) }),
      pick
    )

    expect(result.rows.map(({ status, runs }) => [status, runs])).toEqual(
      Array(4).fill(['inconclusive', 11])
    )
    expect(verdictOf(result)).toBe('11 of 12 judged rounds completed')
    expect(result.detail.status).toBe('inconclusive')
  })

  test('only a warm-up round, or a run that lacks the metric, makes the delta rows errors without numbers', () => {
    const warmupOnly = pairedDeltas(
      entryOf(),
      outcomesOf({ base: [1], control: [1], candidate: [1] }),
      pick
    )
    const outcomes = outcomesOf({ ...QUIET, candidate: GAIN })
    outcomes.get('fork').outputs[3] = { wall: 1 }
    const lacking = pairedDeltas(entryOf(), outcomes, pick)

    expect(verdictOf(warmupOnly)).toBe('no judged round completed')
    expect(lacking.rows.slice(0, 2)).toEqual([
      expect.objectContaining({ status: 'error', reason: 'a run of fork lacks cpu' }),
      expect.objectContaining({ status: 'error', reason: 'a run of fork lacks cpu' }),
    ])
    expect(lacking.rows.slice(0, 2).every((row) => row.median === undefined)).toBe(true)
    expect(lacking.detail.status).toBe('error')
  })
})
