#!/usr/bin/env node
'use strict'

/**
 * Chooses the commit the decoder rows are compared with and exports it, with the role of the
 * comparison, as `DECODER_BASELINE` and `DECODER_ROLE` for later steps.
 *
 * Role `pr` judges one change against the base it was made on. A pull request run compares its
 * merge commit with the merge commit's first parent, the base branch tip without the change. A
 * dispatch compares the branch tip with the base the coverage ratchet uses: the merge base with
 * the base branch of the branch's open pull request, or the parent commit on a branch without one.
 *
 * Role `release-drift` compares with the fixed release baseline, `decoderReleaseBaseline` in
 * `gate.json`, or with the 40-hex `BASELINE_INPUT` a dispatch names.
 *
 * Usage: node scripts/ci/decoderBaseline.js pr|release-drift (reads the GitHub Actions environment)
 */

const fs = require('fs')
const path = require('path')
const { execFileSync } = require('child_process')
const { CoverageBaseFinder } = require('./findCoverageBase')

const SHA = /^[0-9a-f]{40}$/
const ROLES = ['pr', 'release-drift']

/**
 * @param {object} options
 * @param {string} options.role `pr` or `release-drift`
 * @param {NodeJS.ProcessEnv} options.env the GitHub Actions environment
 * @param {(file: string, args: string[]) => string} options.exec runs git or gh and returns its
 *   output; throws when the command fails
 * @param {{ decoderReleaseBaseline?: string }} options.gate the parsed `gate.json`
 * @returns {{ role: string, baseline: string }} the role and the 40-hex baseline commit
 * @throws {Error} for an unknown role, a `pr` run that is neither a pull request on its merge
 *   commit nor a dispatch, a baseline that is not a 40-hex commit, or a failed git or gh command
 */
const chooseBaseline = ({ role, env, exec, gate }) => {
  if (!ROLES.includes(role)) throw new Error(`role must be ${ROLES.join(' or ')}, not ${role}`)
  let baseline
  if (role === 'release-drift') baseline = env.BASELINE_INPUT || gate.decoderReleaseBaseline
  else if (env.GITHUB_EVENT_NAME === 'pull_request') {
    try {
      exec('git', ['rev-parse', '--verify', '--quiet', 'HEAD^2'])
    } catch {
      throw new Error('a pull request run must check out the merge commit of the pull request')
    }
    baseline = exec('git', ['rev-parse', 'HEAD^1']).trim()
  } else if (env.GITHUB_EVENT_NAME === 'workflow_dispatch')
    baseline = new CoverageBaseFinder({ exec, env }).resolveBase().base
  else throw new Error(`a ${env.GITHUB_EVENT_NAME} run has no pull request base`)
  if (!SHA.test(baseline ?? ''))
    throw new Error(`baseline ${JSON.stringify(baseline)} is not a 40-hex commit`)
  return { role, baseline }
}

/**
 * Chooses the baseline for the real environment and appends it to `$GITHUB_ENV`.
 * @param {string} [role] the first command-line argument
 * @param {NodeJS.ProcessEnv} [env]
 * @returns {void}
 * @throws {Error} as `chooseBaseline`
 */
const main = (role = process.argv[2], env = process.env) => {
  const gate = JSON.parse(fs.readFileSync(path.join(__dirname, 'gate.json'), 'utf8'))
  const exec = (file, args) => execFileSync(file, args, { encoding: 'utf8' })
  const chosen = chooseBaseline({ role, env, exec, gate })
  fs.appendFileSync(
    env.GITHUB_ENV,
    `DECODER_ROLE=${chosen.role}\nDECODER_BASELINE=${chosen.baseline}\n`
  )
  console.log(`decoder rows: role ${chosen.role}, baseline ${chosen.baseline}`)
}

module.exports = { chooseBaseline, main }

if (require.main === module) {
  try {
    main()
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
