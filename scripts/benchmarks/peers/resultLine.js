/**
 * Builds the output line of one run. The installed version is on every line, and on a successful
 * run also in `result.environment.client`, where lines written before `version` existed have it.
 * @param {object} run what was run, with the `version` of its client
 * @param {{ result?: object, error?: string }} answer what `runOne.js` sent
 * @returns {string} one JSON line
 */
const resultLine = (run, { result, error }) => {
  if (error) return `${JSON.stringify({ ...run, error })}\n`
  const environment = { ...result.environment, client: run.version }
  return `${JSON.stringify({ ...run, result: { ...result, environment } })}\n`
}

module.exports = { resultLine }
