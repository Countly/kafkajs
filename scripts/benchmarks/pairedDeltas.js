/**
 * Paired deltas of an entry with `paired`: three arms run in interleaved rounds, a base build, the
 * same base build again (the A/A control) and a candidate build. Round `n` of each arm ran
 * back to back, so each round gives one A/A delta (control minus base) and one candidate delta
 * (candidate minus base) per metric. The largest absolute A/A delta is the resolution the runner
 * gave in this job; a candidate delta counts as shown only when its median is beyond that
 * resolution, every round has the same sign, and there are at least `MIN_ROUNDS` rounds.
 * Reported, never judged: nothing here fails the report.
 */
const { median } = require('./session')

/** The fewest rounds a verdict needs. */
const MIN_ROUNDS = 5

/**
 * @param {number} n
 * @returns {string} `n` to four significant digits
 */
const fmt = (n) => String(Number(n.toPrecision(4)))

/**
 * @param {number[]} deltas
 * @returns {{ median: number, min: number, max: number }}
 */
const statsOf = (deltas) => ({
  median: median(deltas),
  min: Math.min(...deltas),
  max: Math.max(...deltas),
})

/**
 * @param {import('./report').ManifestEntry & { paired: { base: string, control: string,
 *   candidate: string, metrics: string[] } }} entry
 * @param {Map<string, import('./report').Outcome>} outcomes by arm
 * @param {(output: object, key: string) => number|undefined} pick reads one metric of an output
 * @returns {{ rows: import('./report').Row[], detail: import('./report').Detail }} per metric one
 *   row of the A/A deltas and one of the candidate deltas (metric `<key>Delta`), `inconclusive`
 *   under `MIN_ROUNDS` rounds and `error` when an arm has no run or a run lacks the metric; and a
 *   table of every round's deltas, the A/A resolution and the verdict
 */
const pairedDeltas = (entry, outcomes, pick) => {
  const { base, control, candidate, metrics } = entry.paired
  const outputsOf = (arm) => outcomes.get(arm)?.outputs ?? []
  // An arm stops at its first failed run, so its first outputs are rounds 1, 2, ...
  const rounds = Math.min(...[base, control, candidate].map((arm) => outputsOf(arm).length))
  const pairs = [
    [control, 'A/A'],
    [candidate, 'candidate'],
  ]
  const rows = []
  const table = []
  for (const key of metrics) {
    const unit = entry.metrics.find((metric) => metric.key === key)?.unit ?? '-'
    const valuesOf = (arm) =>
      outputsOf(arm)
        .slice(0, rounds)
        .map((output) => pick(output, key))
    const baseValues = valuesOf(base)
    const deltas = pairs.map(([arm]) => valuesOf(arm).map((value, i) => value - baseValues[i]))
    const missing = [base, control, candidate].find((arm) => valuesOf(arm).includes(undefined))
    const reason =
      rounds === 0
        ? 'an arm has no successful run'
        : missing !== undefined
          ? `a run of ${missing} lacks ${key}`
          : rounds < MIN_ROUNDS
            ? `${rounds} paired rounds, fewer than ${MIN_ROUNDS}`
            : undefined
    const failed = rounds === 0 || missing !== undefined
    for (const [index, [arm]] of pairs.entries()) {
      const row = {
        benchmark: entry.name,
        arm: `${arm} minus ${base}`,
        metric: `${key}Delta`,
        unit,
        runs: rounds,
      }
      if (failed) rows.push({ ...row, status: 'error', reason })
      else
        rows.push({
          ...row,
          status: reason ? 'inconclusive' : 'valid',
          ...(reason && { reason }),
          ...statsOf(deltas[index]),
        })
    }
    if (failed) {
      table.push([key, '-', '-', '-', '-', '-', reason, unit])
      continue
    }
    const [aa, change] = deltas
    const resolution = Math.max(...aa.map(Math.abs))
    const middle = median(change)
    const sameSign = change.every((delta) => delta !== 0 && Math.sign(delta) === Math.sign(middle))
    const shown = !reason && Math.abs(middle) > resolution && sameSign
    table.push([
      key,
      aa.map(fmt).join(', '),
      fmt(resolution),
      change.map(fmt).join(', '),
      fmt(middle),
      sameSign ? 'yes' : 'no',
      reason ?? (shown ? 'shown' : 'not shown'),
      unit,
    ])
  }
  const status = rows.some((row) => row.status === 'error')
    ? 'error'
    : rows.some((row) => row.status === 'inconclusive')
      ? 'inconclusive'
      : 'valid'
  const detail = {
    status,
    controls: [],
    notes: [
      `paired rounds: ${rounds}; each round ran ${entry.arms.join(', ')} back to back`,
      `A/A delta = ${control} minus ${base} (the same build twice); candidate delta = ${candidate} minus ${base}`,
      `a candidate delta is shown when its median is beyond the largest absolute A/A delta and every round has its sign, with at least ${MIN_ROUNDS} rounds`,
    ],
    table: {
      caption: `${entry.name}: paired deltas per round`,
      header: [
        'metric',
        'A/A delta per round',
        'A/A resolution (largest |delta|)',
        'candidate delta per round',
        'candidate median delta',
        'same sign every round',
        'verdict',
        'unit',
      ],
      rows: table,
    },
  }
  return { rows, detail }
}

module.exports = { pairedDeltas, MIN_ROUNDS }
