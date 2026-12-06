#!/usr/bin/env node
'use strict'

/**
 * Finds the measurement the exit gate's `coverage-frozen` verdict compares a run with.
 *
 * The base is the merge base with the pull request's base branch, or the parent commit when the
 * run is on that branch itself. Every `coverage-frozen` run of the gate on the base commit started
 * by a push or a dispatch on the base branch is a candidate. When no finished candidate has a
 * measurement whose tests passed but a candidate is still running (two merges landed close
 * together), the script polls until that run's `coverage-frozen` job finishes, so the verdict never
 * fails on a base that is only minutes from being ready. The wait stops at a bound that leaves the
 * job a margin before its time limit; the missing-base problem then names the unfinished run.
 *
 * The base commit is exported as `COVERAGE_BASE` and an unfinished base run as
 * `COVERAGE_BASE_NOTE`; the downloaded evidence lands under `$RUNNER_TEMP/coverage-base/<run id>`.
 *
 * Usage: node scripts/ci/findCoverageBase.js (reads the GitHub Actions environment, plus
 * `JOB_STARTED_MS` from the job's first step)
 */

const fs = require('fs')
const path = require('path')
const { execFileSync } = require('child_process')
const { pickBase, readCandidates } = require('./coverageRatchet')

const CHECK_ID = 'coverage-frozen'
const ARTIFACT = `gate-evidence-${CHECK_ID}`
/** Milliseconds between looks at an unfinished base run. */
const POLL_MS = 60 * 1000
/** Longest wait for an unfinished base run. The check's `capMinutes` in `gate.json` includes it. */
const MAX_WAIT_MS = 30 * 60 * 1000
/** Time the job keeps before its limit when the wait ends, for judging and uploading. */
const MARGIN_MS = 10 * 60 * 1000

/** `gh api --jq` programs that print one tab-separated row per run or job. */
const RUNS_JQ = String.raw`.workflow_runs[] | select(.event == "push" or .event == "workflow_dispatch") | "\(.id)\t\(.head_branch)\t\(.status)"`
const JOBS_JQ = String.raw`.jobs[] | "\(.name)\t\(.status)"`

/**
 * @typedef {object} Deps
 * @property {(file: string, args: string[]) => string} exec runs a command and returns its output;
 *   throws when it fails
 * @property {(ms: number) => Promise<void>} sleep
 * @property {() => number} now milliseconds on the clock that `JOB_STARTED_MS` uses
 * @property {NodeJS.ProcessEnv} env the GitHub Actions environment
 * @property {(name: string, value: string) => void} exportEnv exports a variable to later steps
 * @property {number} capMinutes the job's time limit
 * @property {(text: string) => void} [log]
 */

/**
 * @param {string} text command output
 * @returns {string[][]} the tab-separated fields of each non-empty line
 */
const rows = (text) =>
  text
    .split('\n')
    .filter(Boolean)
    .map((line) => line.split('\t'))

/**
 * Resolves the base commit of a gate run and waits for the base run's `coverage-frozen` evidence.
 * All `git` and `gh` access goes through the injected `exec`, and all waiting through `sleep` and
 * `now`, so the whole wait runs on a fake clock in tests.
 */
class CoverageBaseFinder {
  /** @param {Deps} deps */
  constructor({ exec, sleep, now, env, exportEnv, capMinutes, log = () => {} }) {
    this.exec = exec
    this.sleep = sleep
    this.now = now
    this.env = env
    this.exportEnv = exportEnv
    this.capMinutes = capMinutes
    this.log = log
    this.repo = env.GITHUB_REPOSITORY
  }

  /**
   * @param {string[]} args
   * @returns {string} trimmed `git` output
   */
  git(...args) {
    return this.exec('git', args).trim()
  }

  /**
   * @param {string[]} args
   * @returns {string} `gh` output
   */
  gh(...args) {
    return this.exec('gh', args)
  }

  /**
   * Resolves the base branch and the base commit this run is measured against.
   * @returns {{branch: string, base: string}}
   * @throws {Error} when a git or gh command fails
   */
  resolveBase() {
    const { env } = this
    let branch
    if (env.GITHUB_EVENT_NAME === 'pull_request') branch = env.GITHUB_BASE_REF
    else if (env.GITHUB_EVENT_NAME === 'push') branch = env.GITHUB_REF_NAME
    else {
      const prBase = this.gh(
        ...['pr', 'list', '--repo', this.repo, '--head', env.GITHUB_REF_NAME],
        ...['--state', 'open', '--json', 'baseRefName', '--jq', '.[0].baseRefName // empty']
      ).trim()
      branch = prBase || env.GITHUB_REF_NAME
    }
    let base = this.git('merge-base', 'HEAD', `origin/${branch}`)
    if (base === this.git('rev-parse', 'HEAD')) base = this.git('rev-parse', 'HEAD^1')
    return { branch, base }
  }

  /**
   * @param {string} base base commit
   * @param {string} branch base branch
   * @returns {{id: string, status: string}[]} the candidate runs, this run excluded
   */
  candidates(base, branch) {
    const endpoint = `repos/${this.repo}/actions/workflows/gate.yml/runs?head_sha=${base}&per_page=100`
    return rows(this.gh('api', endpoint, '--jq', RUNS_JQ))
      .filter(([id, headBranch]) => headBranch === branch && id !== this.env.GITHUB_RUN_ID)
      .map(([id, , status]) => ({ id, status }))
  }

  /**
   * Tells whether a run may still produce its `coverage-frozen` evidence: it is not completed, and
   * its `coverage-frozen` job has not finished. Before that job is listed the run counts as pending
   * while its plan is unfinished or is the only job listed (the matrix is not created yet); once
   * other jobs are listed without `coverage-frozen`, the plan chose none and the run is not pending.
   * @param {{id: string, status: string}} run
   * @returns {boolean}
   */
  isPending({ id, status }) {
    if (status === 'completed') return false
    const endpoint = `repos/${this.repo}/actions/runs/${id}/jobs?per_page=100`
    const jobs = new Map(rows(this.gh('api', '--paginate', endpoint, '--jq', JOBS_JQ)))
    const coverage = jobs.get(CHECK_ID)
    if (coverage) return coverage !== 'completed'
    return jobs.get('plan') !== 'completed' || jobs.size === 1
  }

  /**
   * Downloads the evidence of each finished candidate once.
   * @param {string} base base commit
   * @param {string} branch base branch
   * @param {string} dir directory holding one subdirectory per run
   * @param {Set<string>} fetched ids already downloaded
   * @returns {string[]} ids of the candidates that are still pending
   * @throws {Error} when a run or job listing fails
   */
  poll(base, branch, dir, fetched) {
    const pending = []
    for (const run of this.candidates(base, branch)) {
      if (this.isPending(run)) pending.push(run.id)
      else if (!fetched.has(run.id)) {
        fetched.add(run.id)
        this.download(run.id, dir)
      }
    }
    return pending
  }

  /**
   * Downloads a run's `coverage-frozen` evidence; a run without it is logged and skipped.
   * @param {string} id run id
   * @param {string} dir directory holding one subdirectory per run
   */
  download(id, dir) {
    const target = path.join(dir, id)
    try {
      this.gh('run', 'download', id, '--repo', this.repo, '--name', ARTIFACT, '--dir', target)
    } catch {
      this.log(`run ${id} has no coverage-frozen evidence`)
    }
  }

  /**
   * Exports the base commit, then returns once a candidate has a passing measurement, once no
   * candidate can still produce one, or once the wait bound passes.
   * @returns {Promise<{base: string, note: string}>} the base commit, and a note naming the
   *   unfinished runs when the wait bound passed (empty otherwise)
   * @throws {Error} when the base cannot be resolved, or the runs cannot be listed twice in a row
   *   (a failed listing is retried once, after the poll interval)
   */
  async find() {
    const { base, branch } = this.resolveBase()
    this.exportEnv('COVERAGE_BASE', base)
    const dir = path.join(this.env.RUNNER_TEMP, 'coverage-base')
    const started = Number(this.env.JOB_STARTED_MS) || this.now()
    const deadline = Math.min(
      this.now() + MAX_WAIT_MS,
      started + this.capMinutes * 60 * 1000 - MARGIN_MS
    )
    const fetched = new Set()
    let retried = false
    for (;;) {
      let pending
      try {
        pending = this.poll(base, branch, dir, fetched)
        retried = false
      } catch (error) {
        if (retried || deadline - this.now() <= 0) throw error
        retried = true
        this.log(`listing the base runs failed (${error.message}); retrying once`)
        await this.sleep(Math.min(POLL_MS, deadline - this.now()))
        continue
      }
      if (pickBase(readCandidates(dir), base) || !pending.length) return { base, note: '' }
      const left = deadline - this.now()
      if (left <= 0) return { base, note: this.timeoutNote(pending) }
      this.log(`waiting for coverage-frozen of base run ${pending.join(', ')}`)
      await this.sleep(Math.min(POLL_MS, left))
    }
  }

  /**
   * @param {string[]} ids unfinished base runs
   * @returns {string} the sentence the verdict reports
   */
  timeoutNote(ids) {
    const server = this.env.GITHUB_SERVER_URL || 'https://github.com'
    const runs = ids.map((id) => `${id} (${server}/${this.repo}/actions/runs/${id})`)
    return `the base run ${runs.join(', ')} did not finish in time; rerun this check once it has`
  }
}

/**
 * Runs the finder on the real environment and exports its note.
 * @param {NodeJS.ProcessEnv} [env]
 * @returns {Promise<void>}
 */
const main = async (env = process.env) => {
  const gate = JSON.parse(fs.readFileSync(path.join(__dirname, 'gate.json'), 'utf8'))
  const exportEnv = (name, value) => fs.appendFileSync(env.GITHUB_ENV, `${name}=${value}\n`)
  const options = { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 }
  const finder = new CoverageBaseFinder({
    exec: (file, args) => execFileSync(file, args, options),
    sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    now: Date.now,
    env,
    exportEnv,
    capMinutes: gate.checks.find(({ id }) => id === CHECK_ID).capMinutes,
    log: console.log,
  })
  const { note } = await finder.find()
  if (note) {
    console.error(note)
    exportEnv('COVERAGE_BASE_NOTE', note)
  }
}

module.exports = { CoverageBaseFinder, POLL_MS, MAX_WAIT_MS, MARGIN_MS }

if (require.main === module)
  main().catch((error) => {
    console.error(error)
    process.exitCode = 1
  })
