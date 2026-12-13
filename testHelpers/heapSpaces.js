'use strict'

/**
 * The one classification of V8 heap spaces the memory gates use. Object spaces hold JavaScript
 * objects and their backing stores; engine spaces hold compiled code, its metadata and the
 * read-only snapshot. A space name not in the table makes a reading invalid: a new engine space
 * must never be counted, or dropped, by guess.
 */
const v8 = require('node:v8')

/** Every heap space name Node 22, 24 and 26 report, by kind. */
const SPACE_KINDS = Object.freeze({
  new_space: 'object',
  old_space: 'object',
  large_object_space: 'object',
  new_large_object_space: 'object',
  shared_space: 'object',
  shared_large_object_space: 'object',
  code_space: 'engine',
  code_large_object_space: 'engine',
  trusted_space: 'engine',
  trusted_large_object_space: 'engine',
  shared_trusted_space: 'engine',
  shared_trusted_large_object_space: 'engine',
  read_only_space: 'engine',
})

/**
 * How far the space sum may lie from `heapUsed`, the `heapUsed` reads from each other, and
 * `new_space` from its second read: the few objects the reads allocate, never a collection or a
 * background allocation buffer.
 */
const SPACE_SUM_TOLERANCE = 16384

/** The most synchronous reads one heap reading takes before it is invalid. */
const READ_ATTEMPTS = 10

/**
 * @typedef {Array<{space_name: string, space_used_size: number}>} SpaceStatistics the engine's
 *   heap space statistics
 */

/**
 * @param {SpaceStatistics} statistics heap space statistics
 * @returns {Record<string, number>} the used bytes of every space, empty ones included
 */
const usedBySpace = (statistics) =>
  Object.fromEntries(statistics.map((space) => [space.space_name, space.space_used_size]))

/** @returns {Promise<void>} resolves after one macrotask */
const nextTurn = () => new Promise((resolve) => setImmediate(resolve))

/**
 * Splits one reading's heap into object and engine bytes. Valid only when the spaces sum to
 * `heapUsed` read just before them, and `heapUsed` read just after them agrees, each within
 * `SPACE_SUM_TOLERANCE`.
 * @param {Record<string, number>|undefined} spaces used bytes by space name
 * @param {number} heapUsed `heapUsed` read just before the spaces
 * @param {number} heapUsedAfter `heapUsed` read just after the spaces
 * @returns {{object: number, engine: number, problem: string|null}} the two sums; `problem` names
 *   why the reading is invalid (missing spaces, an unknown name, a non-count size, or a sum or
 *   `heapUsedAfter` off `heapUsed`), and then the sums decide nothing
 */
const splitHeap = (spaces, heapUsed, heapUsedAfter) => {
  const sums = { object: 0, engine: 0 }
  if (!spaces || typeof spaces !== 'object' || Object.keys(spaces).length === 0)
    return { ...sums, problem: 'heap spaces are missing' }
  for (const [name, used] of Object.entries(spaces)) {
    const kind = Object.hasOwn(SPACE_KINDS, name) ? SPACE_KINDS[name] : null
    if (kind === null) return { ...sums, problem: `unknown heap space ${name}` }
    if (!Number.isSafeInteger(used) || used < 0)
      return { ...sums, problem: `heap space ${name} size is not a count` }
    sums[kind] += used
  }
  const total = sums.object + sums.engine
  if (
    ![heapUsed, heapUsedAfter].every(Number.isSafeInteger) ||
    Math.abs(total - heapUsed) > SPACE_SUM_TOLERANCE ||
    Math.abs(heapUsedAfter - heapUsed) > SPACE_SUM_TOLERANCE
  )
    return {
      ...sums,
      problem: `heap spaces sum to ${total}, heapUsed is ${heapUsed} before and ${heapUsedAfter} after`,
    }
  return { ...sums, problem: null }
}

/**
 * Checks one synchronous `heapUsed`, spaces, `heapUsed`, spaces, `heapUsed` sequence. Only the
 * main thread allocates outside `new_space` during it, so any other space that changed between
 * the two space reads was torn by a collection or a background allocation buffer.
 * @param {number[]} heapUsed the three `heapUsed` reads
 * @param {Record<string, number>} first the first space read
 * @param {Record<string, number>} second the second space read
 * @returns {string|null} why the sequence is torn or invalid, or null when it is exact
 */
const readProblem = ([m1, m2, m3], first, second) => {
  const problem = splitHeap(first, m1, m2).problem ?? splitHeap(second, m2, m3).problem
  if (problem) return problem
  if (Math.max(m1, m2, m3) - Math.min(m1, m2, m3) > SPACE_SUM_TOLERANCE)
    return `heapUsed moved ${m1}, ${m2}, ${m3} across the reading`
  const names = new Set([...Object.keys(first), ...Object.keys(second)])
  for (const name of names) {
    const moved = second[name] - first[name]
    if (name === 'new_space' ? !(Math.abs(moved) <= SPACE_SUM_TOLERANCE) : moved !== 0)
      return `heap space ${name} moved from ${first[name]} to ${second[name]} across the reading`
  }
  return null
}

/**
 * Takes one heap reading whose spaces are exact: `heapUsed`, spaces, `heapUsed`, spaces,
 * `heapUsed`, synchronously, accepted only when `readProblem` finds nothing. A torn sequence is
 * retried after one event-loop turn; after `attempts` torn sequences the reading is invalid.
 * When `collect` is given, every sequence starts with it, in the same tick as the reads, so no
 * garbage allocated in an earlier turn reaches the reading.
 * @param {object} sources
 * @param {() => {heapUsed: number}} sources.usage the memory reading, e.g. `process.memoryUsage`
 * @param {() => SpaceStatistics} [sources.statistics] the engine's heap space statistics
 * @param {() => Promise<void>} [sources.turn] the pause before a retry
 * @param {number} [sources.attempts] the most sequences to take
 * @param {(() => void)|null} [sources.collect] a full collection run right before each sequence
 * @returns {Promise<{usage: object, statistics: SpaceStatistics, heapUsedAfter: number,
 *   attempts: number, problem: string|null}>} the first memory and space reads of the last
 *   sequence, `heapUsed` read right after those spaces, the sequences taken, and why the reading
 *   is invalid, or null
 */
const readHeap = async ({
  usage,
  statistics = v8.getHeapSpaceStatistics,
  turn = nextTurn,
  attempts = READ_ATTEMPTS,
  collect = null,
}) => {
  for (let attempt = 1; ; attempt++) {
    if (collect) collect()
    const first = usage()
    const rows = statistics()
    const heapUsedAfter = usage().heapUsed
    const again = statistics()
    const last = usage().heapUsed
    const problem = readProblem(
      [first.heapUsed, heapUsedAfter, last],
      usedBySpace(rows),
      usedBySpace(again)
    )
    if (problem === null || attempt >= attempts)
      return { usage: first, statistics: rows, heapUsedAfter, attempts: attempt, problem }
    await turn()
  }
}

/**
 * @param {{spaces: Record<string, number>, heapUsed: number, heapUsedAfter: number,
 *   heapRead?: {problem: string|null}}} point one settled checkpoint
 * @returns {{object: number, engine: number, problem: string|null}} `splitHeap` of its spaces,
 *   invalid as well when its reading was
 */
const splitCheckpoint = (point) => {
  const split = splitHeap(point.spaces, point.heapUsed, point.heapUsedAfter)
  const problem = point.heapRead?.problem
  return problem ? { ...split, problem } : split
}

/**
 * Packs one `readHeap` reading into a flat row, so a long series of readings stays small in a
 * child's output: `[heapUsed, heapUsedAfter, external, ...used size of each named space]`. A space
 * the names do not list, or a name the reading lacks, packs as -1, which `unpackRead` turns into an
 * invalid reading; nothing is dropped silently.
 * @param {string[]} names the space names of the series, in their fixed order
 * @param {{usage: {heapUsed: number, external: number}, statistics: SpaceStatistics,
 *   heapUsedAfter: number}} reading what `readHeap` returned
 * @returns {number[]} the row
 */
const packRead = (names, { usage, statistics, heapUsedAfter }) => {
  const used = usedBySpace(statistics)
  const listed = Object.keys(used).every((name) => names.includes(name))
  return [
    usage.heapUsed,
    heapUsedAfter,
    usage.external,
    ...names.map((name) => (listed && Number.isSafeInteger(used[name]) ? used[name] : -1)),
  ]
}

/**
 * @param {string[]} names the space names of the series
 * @param {number[]} row what `packRead` returned
 * @returns {{heapUsed: number, heapUsedAfter: number, external: number,
 *   spaces: Record<string, number>}} the reading in the shape `splitHeap` and `splitCheckpoint` read
 */
const unpackRead = (names, row) => ({
  heapUsed: row[0],
  heapUsedAfter: row[1],
  external: row[2],
  spaces: Object.fromEntries(names.map((name, i) => [name, row[3 + i]])),
})

/**
 * Delta-encodes a series of packed rows so a long series stays small in a child's output: the
 * first row as it is, every later row minus the row before it. Lossless; `sumRows` undoes it.
 * @param {number[][]} rows packed rows of equal width, in reading order
 * @returns {number[][]} the encoded rows
 */
const deltaRows = (rows) =>
  rows.map((row, i) => (i === 0 ? [...row] : row.map((value, j) => value - rows[i - 1][j])))

/**
 * @param {number[][]} rows what `deltaRows` returned
 * @returns {number[][]} the original rows
 */
const sumRows = (rows) => {
  const sums = []
  for (const row of rows) sums.push(row.map((value, j) => value + (sums.at(-1)?.[j] ?? 0)))
  return sums
}

module.exports = {
  SPACE_KINDS,
  SPACE_SUM_TOLERANCE,
  READ_ATTEMPTS,
  usedBySpace,
  readProblem,
  readHeap,
  splitHeap,
  splitCheckpoint,
  packRead,
  unpackRead,
  deltaRows,
  sumRows,
}
