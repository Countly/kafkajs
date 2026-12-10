const { laneSelector, relative } = require('./testLanes')

/**
 * Jest `--filter` module: keeps the specs of the lane that `KAFKAJS_TEST_LANE` names.
 * Path patterns given on the command line narrow the lane further.
 * @param {string[]} testPaths absolute paths of the specs Jest found
 * @returns {{filtered: string[]}} the paths the lane selects
 * @throws {Error} when `KAFKAJS_TEST_LANE` is unset or names no lane
 */
module.exports = (testPaths) => {
  const selects = laneSelector(process.env.KAFKAJS_TEST_LANE)
  return { filtered: testPaths.filter((file) => selects(relative(file))) }
}
