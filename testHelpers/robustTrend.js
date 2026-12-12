'use strict'

/**
 * The robust statistics the memory gates judge with: a median and the Theil–Sen slope, the median
 * of the slopes between every pair of points. One outlying reading moves neither, so a single
 * collection that keeps or frees a few objects cannot pass or fail a trend on its own.
 */

/**
 * @param {number[]} values at least one
 * @returns {number} their median; the mean of the two middle values for an even count
 * @throws {Error} when there is no value
 */
const median = (values) => {
  if (values.length === 0) throw new Error('a median needs at least one value')
  const sorted = [...values].sort((a, b) => a - b)
  const middle = sorted.length >> 1
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2
}

/**
 * @param {Array<[number, number]>} points `[x, y]`
 * @returns {number} the Theil–Sen slope: the median of `(y2 - y1) / (x2 - x1)` over every pair
 *   with different x
 * @throws {Error} unless two points have different x
 */
const theilSen = (points) => {
  const slopes = []
  for (let i = 0; i < points.length; i++)
    for (let j = i + 1; j < points.length; j++)
      if (points[j][0] !== points[i][0])
        slopes.push((points[j][1] - points[i][1]) / (points[j][0] - points[i][0]))
  if (slopes.length === 0) throw new Error('a slope needs at least two different x')
  return median(slopes)
}

module.exports = { median, theilSen }
