const fs = require('fs')
const path = require('path')
const jestConfig = require('../../jest.config')
const LISTS = require('./testLanes.json')

const ROOT = path.join(__dirname, '..', '..')

/**
 * Which list names a spec, by spec path relative to the repository root. The lists live in
 * `testLanes.json`, each list sorted:
 * - `brokerOnly`: needs a broker; the `test:group:*` runs, which together select all of `src/`, run it;
 * - `heavy`: runs one at a time in `test:unit:heavy`;
 * - `workflowOnly`: run by a workflow step of its own;
 * - `unitOnly` / `coverageOnly`: run by only one of `test:unit` and `test:coverage:unit`.
 * @type {Map<string, string>}
 */
const LIST_OF = new Map(
  Object.entries(LISTS).flatMap(([list, files]) => files.map((file) => [file, list]))
)

/**
 * Lanes run by the package scripts. `unit` and `coverage` take every spec Jest finds except the
 * lists they name, so a new spec runs without any list edit; `heavy` takes its own list.
 * @type {Record<string, (list: string|undefined) => boolean>}
 */
const LANES = {
  unit: (list) => !['brokerOnly', 'heavy', 'workflowOnly', 'coverageOnly'].includes(list),
  coverage: (list) => !['brokerOnly', 'workflowOnly', 'unitOnly'].includes(list),
  heavy: (list) => list === 'heavy',
}

/**
 * Builds the selector of a package lane.
 * @param {string} lane `unit`, `coverage` or `heavy`
 * @returns {(file: string) => boolean} tells whether the lane runs a spec, given its path
 *   relative to the repository root with `/` separators
 * @throws {Error} when the lane is unknown; the message names `KAFKAJS_TEST_LANE`, where the lane
 *   comes from in the package scripts
 */
const laneSelector = (lane) => {
  if (!Object.hasOwn(LANES, lane))
    throw new Error(
      `Unknown test lane: ${JSON.stringify(lane)}; set KAFKAJS_TEST_LANE to one of ${Object.keys(LANES).join(', ')}`
    )
  return (file) => !file.split('/').includes('node_modules') && LANES[lane](LIST_OF.get(file))
}

/**
 * Tells whether a lane runs a spec that exists. `laneSelector` alone selects any path no list
 * names, so a spec that was renamed or deleted would still count as run.
 * @param {string} lane `unit`, `coverage` or `heavy`
 * @param {string} file spec path relative to the repository root with `/` separators
 * @returns {boolean} true when the file exists and the lane selects it
 * @throws {Error} when the lane is unknown
 */
const runsInLane = (lane, file) =>
  laneSelector(lane)(file) &&
  fs.statSync(path.join(ROOT, file), { throwIfNoEntry: false })?.isFile() === true

/**
 * @param {string} file absolute path
 * @returns {string} the path relative to the repository root, with `/` separators
 * @throws {Error} when the path is outside the repository, so no list could ever match it
 */
const relative = (file) => {
  const inside = path.relative(ROOT, file)
  if (inside === '..' || inside.startsWith(`..${path.sep}`) || path.isAbsolute(inside))
    throw new Error(`${file} is outside the repository at ${ROOT}`)
  return inside.split(path.sep).join('/')
}

/**
 * Lists the spec files Jest discovers: files under the configured `roots` that match `testRegex`,
 * outside `node_modules`.
 * @returns {string[]} sorted paths relative to the repository root
 */
const specFiles = () => {
  const pattern = new RegExp(jestConfig.testRegex)
  return jestConfig.roots
    .map((root) => root.replace('<rootDir>/', ''))
    .flatMap((dir) =>
      fs
        .readdirSync(path.join(ROOT, dir), { recursive: true })
        .map((name) => `${dir}/${name.split(path.sep).join('/')}`)
    )
    .filter(
      (file) =>
        !file.split('/').includes('node_modules') &&
        pattern.test(file) &&
        fs.statSync(path.join(ROOT, file)).isFile()
    )
    .sort()
}

module.exports = { LISTS, laneSelector, relative, runsInLane, specFiles }
