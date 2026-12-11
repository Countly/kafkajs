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
 * How far the sum of the spaces may lie outside the `heapUsed` read just before and just after
 * them: the few objects the reads allocate, never a whole space.
 */
const SPACE_SUM_TOLERANCE = 16384

/**
 * @param {() => Array<{space_name: string, space_used_size: number}>} [statistics] the engine's
 *   heap space statistics
 * @returns {Record<string, number>} the used bytes of every space, empty ones included
 */
const readSpaces = (statistics = v8.getHeapSpaceStatistics) =>
  Object.fromEntries(statistics().map((space) => [space.space_name, space.space_used_size]))

/**
 * Splits one reading's heap into object and engine bytes. The spaces are read one by one while
 * the engine may still sweep in the background or the reads allocate, so their sum is checked
 * against `heapUsed` read on both sides of them rather than at one instant.
 * @param {Record<string, number>|undefined} spaces used bytes by space name
 * @param {number} heapUsed `heapUsed` read just before the spaces
 * @param {number} heapUsedAfter `heapUsed` read just after the spaces
 * @returns {{object: number, engine: number, problem: string|null}} the two sums; `problem` names
 *   why the reading is invalid (missing spaces, an unknown name, a non-count size, or a sum more
 *   than `SPACE_SUM_TOLERANCE` outside the two `heapUsed` reads), and then the sums decide nothing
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
  const low = Math.min(heapUsed, heapUsedAfter)
  const high = Math.max(heapUsed, heapUsedAfter)
  if (
    ![heapUsed, heapUsedAfter].every(Number.isSafeInteger) ||
    total < low - SPACE_SUM_TOLERANCE ||
    total > high + SPACE_SUM_TOLERANCE
  )
    return {
      ...sums,
      problem: `heap spaces sum to ${total}, heapUsed is ${heapUsed} before and ${heapUsedAfter} after`,
    }
  return { ...sums, problem: null }
}

/**
 * @param {{spaces: Record<string, number>, heapUsed: number, heapUsedAfter: number}} point one
 *   settled checkpoint
 * @returns {{object: number, engine: number, problem: string|null}} `splitHeap` of its spaces
 */
const splitCheckpoint = (point) => splitHeap(point.spaces, point.heapUsed, point.heapUsedAfter)

module.exports = { SPACE_KINDS, SPACE_SUM_TOLERANCE, readSpaces, splitHeap, splitCheckpoint }
