/**
 * Paired deltas of an entry with `paired`: three arms, a base build, the same base build again
 * (the A/A control) and a candidate, run in `ROUNDS` rounds of one run each. Round 1 is a warm-up,
 * reported and never judged; the `JUDGED_ROUNDS` after it run the six orders of the three arms
 * twice, in the fixed order `ORDERS` then the same orders backwards, so every arm runs in every
 * position equally often, limiting simple position effects. Per judged round `i`:
 *
 *   a_i = control_i - base_i                       (A/A delta)
 *   d_i = candidate_i - (base_i + control_i) / 2   (candidate delta)
 *
 * The judged metric is shown when at least `MIN_AGREEING` of the judged `d_i` have the sign of
 * their median (a zero counts against), `|median(d)|` is above `median(|a|)`, and every judged round
 * completed; with fewer judged rounds it is `inconclusive`, never a verdict. The other metrics are
 * reported the same way and marked `info`. The largest `|a_i|` is printed as the worst round, so a
 * noisy runner stays visible. Reported, never gated: nothing here fails the report.
 */
const { median } = require('./session')

/** The warm-up rounds, run first and never judged. */
const WARMUP_ROUNDS = 1
/** The judged rounds: each order of `ORDERS` twice. */
const JUDGED_ROUNDS = 12
/** Every round of a paired entry. */
const ROUNDS = WARMUP_ROUNDS + JUDGED_ROUNDS
/** The judged candidate deltas that must have the sign of their median. */
const MIN_AGREEING = 11
/** The six orders of base (b), candidate (c) and control (a); the warm-up runs the first. */
const ORDERS = ['bca', 'bac', 'cba', 'cab', 'abc', 'acb']

/**
 * @param {{ base: string, control: string, candidate: string }} paired
 * @returns {string[][]} the arms of each round, in run order: the warm-up, then `ORDERS`, then
 *   `ORDERS` backwards
 */
const roundOrders = ({ base, control, candidate }) => {
  const arms = { b: base, c: candidate, a: control }
  const orders = [ORDERS[0], ...ORDERS, ...[...ORDERS].reverse()]
  return orders.map((order) => [...order].map((letter) => arms[letter]))
}

/**
 * @param {{ base: string, control: string, candidate: string }} paired
 * @returns {[string, number][]} every run of the entry as [arm, round], rounds numbered from 1
 */
const pairedSchedule = (paired) =>
  roundOrders(paired).flatMap((arms, i) => arms.map((arm) => [arm, i + 1]))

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
 * The verdict on one metric's judged rounds.
 * @param {number[]} aa the A/A deltas
 * @param {number[]} change the candidate deltas
 * @returns {{ middle: number, agreeing: number, typical: number, worst: number,
 *   shown: boolean }} the median candidate delta, how many deltas have its sign, the median and
 *   the largest absolute A/A delta, and whether the change is shown
 */
const judge = (aa, change) => {
  const middle = median(change)
  const sign = Math.sign(middle)
  const agreeing = change.filter((delta) => delta !== 0 && Math.sign(delta) === sign).length
  const typical = median(aa.map(Math.abs))
  const worst = Math.max(...aa.map(Math.abs))
  const shown = sign !== 0 && agreeing >= MIN_AGREEING && Math.abs(middle) > typical
  return { middle, agreeing, typical, worst, shown }
}

/**
 * @param {import('./report').ManifestEntry & { paired: { base: string, control: string,
 *   candidate: string, judged: string, metrics: string[] } }} entry
 * @param {Map<string, import('./report').Outcome>} outcomes by arm
 * @param {(output: object, key: string) => number|undefined} pick reads one metric of an output
 * @param {Map<string, { rows: import('./report').Row[], detail?: import('./report').Detail }>} [armResults]
 *   adapter results by arm, including metric rows and arm-wide controls
 * @returns {{ rows: import('./report').Row[], detail: import('./report').Detail }} per metric one
 *   row of the judged A/A deltas and one of the judged candidate deltas (metric `<key>Delta`),
 *   `inconclusive` with fewer than `JUDGED_ROUNDS` judged rounds and `error` when an arm has no
 *   run or a run lacks the metric; and a table of every round's deltas and the verdict
 */
const pairedDeltas = (entry, outcomes, pick, armResults) => {
  const { base, control, candidate, judged, metrics } = entry.paired
  const outputsOf = (arm) => outcomes.get(arm)?.outputs ?? []
  // An arm stops at its first failed run, so its first outputs are rounds 1, 2, ...
  const rounds = Math.min(...[base, control, candidate].map((arm) => outputsOf(arm).length))
  const judgedRounds = Math.max(0, rounds - WARMUP_ROUNDS)
  const rows = []
  const table = []
  for (const key of metrics) {
    const unit = entry.metrics.find((metric) => metric.key === key)?.unit ?? '-'
    const role = key === judged ? 'judged' : 'info'
    const valuesOf = (arm) =>
      outputsOf(arm)
        .slice(0, rounds)
        .map((output) => pick(output, key))
    const [b, a, c] = [base, control, candidate].map(valuesOf)
    const missing = [base, control, candidate].find((arm) => valuesOf(arm).includes(undefined))
    const invalid =
      armResults &&
      [base, control, candidate]
        .map((arm) => {
          const result = armResults.get(arm)
          const row = result?.rows.find((item) => item.metric === key)
          const controlFailure = result?.detail?.controls?.find((item) => !item.passed)
          if (!result || !row) {
            return { status: 'error', reason: `${arm} has no ${key} result` }
          }
          if (row.status === 'error' || !['valid', 'inconclusive'].includes(row.status)) {
            return { status: 'error', reason: `${arm}: ${row.reason ?? `invalid ${key} status`}` }
          }
          if (controlFailure || row.status === 'inconclusive') {
            return {
              status: 'inconclusive',
              reason: `${arm}: ${row.reason ?? controlFailure?.detail ?? 'control failed'}`,
            }
          }
          return undefined
        })
        .filter(Boolean)
    const armFailure = invalid?.find((item) => item.status === 'error') ?? invalid?.[0]
    const reason =
      judgedRounds === 0
        ? 'no judged round completed'
        : missing !== undefined
          ? `a run of ${missing} lacks ${key}`
          : (armFailure?.reason ??
            (judgedRounds < JUDGED_ROUNDS
              ? `${judgedRounds} of ${JUDGED_ROUNDS} judged rounds completed`
              : undefined))
    const failed = judgedRounds === 0 || missing !== undefined || armFailure?.status === 'error'
    const aa = a.map((value, i) => value - b[i])
    const change = c.map((value, i) => value - (b[i] + a[i]) / 2)
    const series = [
      [`${control} minus ${base}`, aa],
      [`${candidate} minus the mean of ${base} and ${control}`, change],
    ]
    for (const [arm, deltas] of series) {
      const row = { benchmark: entry.name, arm, metric: `${key}Delta`, unit, runs: judgedRounds }
      if (failed) rows.push({ ...row, status: 'error', reason })
      else
        rows.push({
          ...row,
          status: reason ? 'inconclusive' : 'valid',
          ...(reason && { reason }),
          ...statsOf(deltas.slice(WARMUP_ROUNDS)),
        })
    }
    if (failed) {
      table.push([key, role, '-', '-', '-', '-', '-', '-', '-', reason, unit])
      continue
    }
    const verdict = judge(aa.slice(WARMUP_ROUNDS), change.slice(WARMUP_ROUNDS))
    const direction = verdict.middle > 0 ? 'higher' : 'lower'
    table.push([
      key,
      role,
      `${fmt(aa[0])}, ${fmt(change[0])}`,
      aa.slice(WARMUP_ROUNDS).map(fmt).join(', '),
      fmt(verdict.typical),
      fmt(verdict.worst),
      change.slice(WARMUP_ROUNDS).map(fmt).join(', '),
      fmt(verdict.middle),
      `${verdict.agreeing} of ${judgedRounds}`,
      reason ?? (role === 'info' ? 'info' : verdict.shown ? `shown, ${direction}` : 'not shown'),
      unit,
    ])
  }
  const status = rows.some((row) => row.status === 'error')
    ? 'error'
    : rows.some((row) => row.status === 'inconclusive')
      ? 'inconclusive'
      : 'valid'
  const warmup = roundOrders(entry.paired)[0].join(', ')
  const detail = {
    status,
    controls: [],
    notes: [
      `rounds: ${rounds} of ${ROUNDS}; round 1 is a warm-up (${warmup}), never judged; the ${JUDGED_ROUNDS} judged rounds run the six orders of the three arms twice`,
      `a = ${control} minus ${base} (the same build twice); d = ${candidate} minus the mean of ${base} and ${control}`,
      `${judged} is judged: shown when at least ${MIN_AGREEING} of ${JUDGED_ROUNDS} judged d have the sign of median(d), |median(d)| is above median(|a|), and all ${JUDGED_ROUNDS} judged rounds completed; the other metrics are info`,
    ],
    table: {
      caption: `${entry.name}: paired deltas per round`,
      header: [
        'metric',
        'role',
        'warm-up a, d',
        'a per judged round',
        'median |a|',
        'worst round (largest |a|)',
        'd per judged round',
        'median d',
        'd with the sign of median d',
        'verdict',
        'unit',
      ],
      rows: table,
    },
  }
  return { rows, detail }
}

module.exports = { pairedDeltas, pairedSchedule, ROUNDS, JUDGED_ROUNDS, MIN_AGREEING }
