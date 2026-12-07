#!/usr/bin/env node
'use strict'

/**
 * Chooses the commit the decoder rows are compared with and exports it, with the role of the
 * comparison, as `DECODER_BASELINE` and `DECODER_ROLE` for later steps.
 *
 * Role `pr` judges one change against the base it was made on. A pull request run compares its
 * merge commit with the merge commit's first parent, the base branch tip without the change. A
 * dispatch compares the branch tip with its merge base with the base branch of the branch's open
 * pull request. A dispatch on a branch without an open pull request, or on a base branch, has no
 * change to judge and is refused: the drift workflow compares those with a fixed baseline.
 *
 * Role `release-drift` compares with the fixed release baseline, `decoderReleaseBaseline` in
 * `gate.json`, or with the 40-hex `BASELINE_INPUT` a dispatch names.
 *
 * Usage: node scripts/ci/decoderBaseline.js pr|release-drift (reads the GitHub Actions environment)
 */

const fs = require('fs')
const path = require('path')
const { execFileSync } = require('child_process')

const SHA = /^[0-9a-f]{40}$/
const ROLES = ['pr', 'release-drift']
/** The branches `decoder-drift.yml` runs on; a run on one of them is never a change to judge. */
const BASE_BRANCHES = ['master', 'p11/int']
const USE_DRIFT = 'use the decoder-drift workflow to compare with a fixed baseline'

/**
 * @param {{ env: NodeJS.ProcessEnv, exec: (file: string, args: string[]) => string }} options
 * @returns {string} the merge base of the dispatched branch with the base branch of its open pull request
 * @throws {Error} when the branch is a base branch, has no open pull request, or has no change
 *   beyond that base
 */
const dispatchBase = ({ env, exec }) => {
  const ref = env.GITHUB_REF_NAME
  if (BASE_BRANCHES.includes(ref)) throw new Error(`${ref} is a base branch; ${USE_DRIFT}`)
  const prBase = exec('gh', [
    ...['pr', 'list', '--repo', env.GITHUB_REPOSITORY, '--head', ref],
    ...['--state', 'open', '--json', 'baseRefName', '--jq', '.[0].baseRefName // empty'],
  ]).trim()
  if (!prBase) {
    const why = 'has no open pull request, so there is no base to compare with'
    throw new Error(`${ref} ${why}; ${USE_DRIFT}`)
  }
  const base = exec('git', ['merge-base', 'HEAD', `origin/${prBase}`]).trim()
  if (base === exec('git', ['rev-parse', 'HEAD']).trim())
    throw new Error(`${ref} has no commit beyond origin/${prBase}, so there is nothing to compare`)
  return base
}

/**
 * @param {object} options
 * @param {string} options.role `pr` or `release-drift`
 * @param {NodeJS.ProcessEnv} options.env the GitHub Actions environment
 * @param {(file: string, args: string[]) => string} options.exec runs git or gh and returns its
 *   output; throws when the command fails
 * @param {{ decoderReleaseBaseline?: string }} options.gate the parsed `gate.json`
 * @returns {{ role: string, baseline: string }} the role and the 40-hex baseline commit
 * @throws {Error} for an unknown role, a `pr` run that is neither a pull request on its merge
 *   commit nor a dispatch of a branch with an open pull request, a baseline that is not a 40-hex
 *   commit, or a failed git or gh command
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
  } else if (env.GITHUB_EVENT_NAME === 'workflow_dispatch') baseline = dispatchBase({ env, exec })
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

module.exports = { chooseBaseline, main, BASE_BRANCHES }

if (require.main === module) {
  try {
    main()
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
