const { pick } = require('../report')
const { pairedDeltas } = require('../pairedDeltas')

const entryOf = () => ({
  name: 'paired',
  arms: ['fork@base', 'fork', 'fork@base-aa'],
  metrics: [{ key: 'cpu', unit: 'us' }],
  paired: { base: 'fork@base', control: 'fork@base-aa', candidate: 'fork', metrics: ['cpu'] },
})
/** Outcomes whose round `n` of each arm reports the arm's value at index `n`. */
const outcomesOf = ({ base, control, candidate }) =>
  new Map([
    ['fork@base', { outputs: base.map((cpu) => ({ cpu })) }],
    ['fork@base-aa', { outputs: control.map((cpu) => ({ cpu })) }],
    ['fork', { outputs: candidate.map((cpu) => ({ cpu })) }],
  ])
const verdictOf = (result) => result.detail.table.rows[0][6]

describe('Benchmarks > pairedDeltas', () => {
  test('a candidate delta beyond the largest A/A delta with one sign in every round is shown', () => {
    const result = pairedDeltas(
      entryOf(),
      outcomesOf({
        base: [100, 102, 98, 101, 99],
        control: [101, 101, 99, 102, 98],
        candidate: [95, 97, 94, 96, 95],
      }),
      pick
    )

    expect(result.detail.table.rows[0].slice(0, 6)).toEqual([
      'cpu',
      '1, -1, 1, 1, -1',
      '1',
      '-5, -5, -4, -5, -4',
      '-5',
      'yes',
    ])
    expect(verdictOf(result)).toBe('shown')
    expect(result.rows).toEqual([
      expect.objectContaining({ arm: 'fork@base-aa minus fork@base', status: 'valid', median: 1 }),
      expect.objectContaining({ arm: 'fork minus fork@base', status: 'valid', median: -5 }),
    ])
  })

  test('a candidate delta within the A/A resolution is not shown', () => {
    const result = pairedDeltas(
      entryOf(),
      outcomesOf({
        base: [100, 100, 100, 100, 100],
        control: [106, 94, 100, 103, 97],
        candidate: [95, 96, 95, 95, 96],
      }),
      pick
    )

    expect(result.detail.table.rows[0][2]).toBe('6')
    expect(verdictOf(result)).toBe('not shown')
  })

  test('a candidate delta whose sign changes between rounds is not shown', () => {
    const result = pairedDeltas(
      entryOf(),
      outcomesOf({
        base: [100, 100, 100, 100, 100],
        control: [100, 100, 100, 100, 101],
        candidate: [90, 90, 90, 90, 102],
      }),
      pick
    )

    expect(result.detail.table.rows[0][5]).toBe('no')
    expect(verdictOf(result)).toBe('not shown')
  })

  test('fewer than five paired rounds give inconclusive rows, counted by the arm with the fewest runs', () => {
    const result = pairedDeltas(
      entryOf(),
      outcomesOf({
        base: [100, 100, 100, 100, 100],
        control: [100, 100, 100, 100],
        candidate: [90, 90, 90, 90, 90],
      }),
      pick
    )

    expect(result.rows.map(({ status, runs }) => [status, runs])).toEqual([
      ['inconclusive', 4],
      ['inconclusive', 4],
    ])
    expect(verdictOf(result)).toBe('4 paired rounds, fewer than 5')
    expect(result.detail.status).toBe('inconclusive')
  })

  test('a run that lacks the metric makes both delta rows errors without numbers', () => {
    const outcomes = outcomesOf({
      base: [100, 100, 100, 100, 100],
      control: [100, 100, 100, 100, 100],
      candidate: [90, 90, 90, 90, 90],
    })
    outcomes.get('fork').outputs[2] = {}

    const result = pairedDeltas(entryOf(), outcomes, pick)

    expect(result.rows).toEqual([
      expect.objectContaining({ status: 'error', reason: 'a run of fork lacks cpu' }),
      expect.objectContaining({ status: 'error', reason: 'a run of fork lacks cpu' }),
    ])
    expect(result.rows.every((row) => row.median === undefined)).toBe(true)
    expect(result.detail.status).toBe('error')
  })
})
