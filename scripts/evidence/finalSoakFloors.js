'use strict'

/**
 * The record-count floors of a final soak, judged against the length of the run that was measured.
 *
 * The matrix states each floor for its acceptance run (`acceptance.modes.acceptance.requestedMs`).
 * A run of another length, such as a rehearsal or a run cut short, owes the same share of the work:
 * the traffic floors follow the run length, and the distinct-offset floor follows the number of
 * quiet-bounded intervals, which is one fewer than the number of hourly boundaries.
 */

const OFFSET_BOUND = 'traffic.floors.distinctOffsets'

/**
 * @param {object} matrix the reviewed matrix
 * @param {string[]} roles the standing topic roles the checker indexes
 * @returns {string[]} the client kinds that produce to those topics, in matrix order
 */
function producerKindsOf(matrix, roles) {
  const topics = matrix.topology.topics.filter((t) => roles.includes(t.role))
  return [...new Set(topics.flatMap((t) => t.producers))]
}

/**
 * The processes whose distinct main offsets the matrix judges: the subject process of each kind
 * the offset-volume row names, and the seed process.
 * @param {object} matrix the reviewed matrix @param {object} config the run's config
 * @returns {string[]} process slots
 */
function measuredProcessesOf(matrix, config) {
  const row = matrix.rows.find((r) => r.bounds?.includes(OFFSET_BOUND))
  const kinds = row?.scope.kinds ?? []
  const subjects = config.clients.filter(
    (c) => c.purpose === 'subject' && kinds.includes(c.clientKind)
  )
  const seeds = config.processes.filter((p) => p.role === 'seed')
  return [...new Set([...subjects.map((c) => c.process), ...seeds.map((p) => p.slot)])]
}

/** The floors that follow the run length; the matrix also gives a smoke its own value for some. */
const TRAFFIC_FLOORS = Object.freeze([
  'visiblePerProducerKind',
  'mainPerGroup',
  'transactionsPerGroup',
  'confirmedCommits',
  'confirmedAborts',
])

/**
 * The floors owed by a run of the measured length. A floor the mode does not judge is null: a
 * smoke judges only the floors the matrix gives it and has no quiet-bounded interval.
 * @param {object} matrix the reviewed matrix @param {string} mode `smoke`, `rehearsal` or `acceptance`
 * @param {number} measuredMs the run's length, from the evidence record's run window
 * @returns {{ visiblePerProducerKind: ?number, mainPerGroup: ?number, transactionsPerGroup: ?number,
 *   confirmedCommits: ?number, confirmedAborts: ?number, distinctOffsets: ?number }}
 */
function scaledFloors(matrix, mode, measuredMs) {
  if (mode === 'smoke')
    return {
      ...Object.fromEntries(
        TRAFFIC_FLOORS.map((name) => [name, matrix.schedule.smoke.floors[name] ?? null])
      ),
      distinctOffsets: null,
    }
  const { floors } = matrix.traffic
  const referenceMs = matrix.acceptance.modes.acceptance.requestedMs.value
  const { hourMs } = matrix.schedule
  const perRun = (name) => Math.ceil((floors[name].value * Math.max(0, measuredMs)) / referenceMs)
  const perInterval = (name) =>
    Math.ceil((floors[name].value * Math.max(0, measuredMs - hourMs)) / (referenceMs - hourMs))
  return {
    ...Object.fromEntries(TRAFFIC_FLOORS.map((name) => [name, perRun(name)])),
    distinctOffsets: perInterval('distinctOffsets'),
  }
}

/**
 * Counts, per measured process, the distinct main offsets its handlers entered between the first
 * and the last quiet triplet. The count follows the order of the process's own records: the stream
 * keeps that order, and the quiet readings sit inside idle windows, which carry no entries.
 */
class OffsetVolume {
  /**
   * @param {object} options
   * @param {string[]} options.slots the measured processes
   * @param {number} options.capacity the largest offset counted, exclusive; one byte per offset
   * @param {number} options.readings quiet readings per boundary
   * @param {string} options.first the boundary whose completed triplet opens the interval
   * @param {string} options.last the boundary whose first reading closes the interval
   */
  constructor({ slots, capacity, readings, first, last }) {
    Object.assign(this, { capacity, readings, first, last })
    this.processes = new Map(slots.map((slot) => [slot, { seen: null, count: 0, closedAt: null }]))
  }

  /**
   * Counts an entry of a main offset when the process's interval is open. An offset beyond the
   * capacity is not counted: the journal reports more offered ids than its capacity as a problem.
   * @param {string} slot the process that emitted the entry
   * @param {string|number} offset the entered offset
   * @returns {void}
   */
  enter(slot, offset) {
    const p = this.processes.get(slot)
    if (!p?.seen || p.closedAt !== null) return
    const n = Number(offset)
    if (!Number.isSafeInteger(n) || n < 0 || n >= this.capacity || p.seen[n]) return
    p.seen[n] = 1
    p.count++
  }

  /**
   * Opens the interval after the last reading of the first boundary, and closes it, keeping the
   * count, at the first reading of the last boundary.
   * @param {string} slot @param {string} boundary `hNN` @param {number} reading
   * @returns {void}
   */
  quiet(slot, boundary, reading) {
    const p = this.processes.get(slot)
    if (!p) return
    if (boundary === this.first && reading === this.readings - 1 && !p.seen)
      p.seen = new Uint8Array(this.capacity)
    else if (boundary === this.last && reading === 0 && p.seen && p.closedAt === null)
      p.closedAt = p.count
  }

  /** @returns {Map<string, ?number>} each measured process with its count, null without a closed interval */
  counts() {
    return new Map([...this.processes].map(([slot, p]) => [slot, p.closedAt]))
  }
}

module.exports = { OffsetVolume, measuredProcessesOf, producerKindsOf, scaledFloors }
