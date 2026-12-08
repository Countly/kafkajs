const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { execFileSync } = require('node:child_process')
const yaml = require('js-yaml')
const { FULL_GATE_TITLE } = require('../../release/verify')

const WORKFLOWS = path.join(__dirname, '..', '..', '..', '.github', 'workflows')
const load = (file) => yaml.load(fs.readFileSync(path.join(WORKFLOWS, file), 'utf8'))
const nightly = load('nightly-gate.yml')
const gate = load('gate.yml')
const HEAD = 'c'.repeat(40)
const BRANCH = nightly.env.INTEGRATION_BRANCH

/**
 * A `gh` stand-in: it logs its arguments and answers `api .../git/ref/...`, `api .../runs...`,
 * `api .../runs/<id>/attempts/<n>` (file `attempt-<id>-attempts-<n>.json`, keyed from the path
 * argument) and `issue list` from
 * fixture files, applying the real `--jq` filter with jq.
 */
const FAKE_GH = `#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$GH_LOG"
filter=''
prev=''
for arg in "$@"; do [ "$prev" = --jq ] && filter="$arg"; prev="$arg"; done
case "$*" in
  *git/ref/*) fixture="$FIXTURES/ref.json" ;;
  *actions/runs/*/attempts/*)
    key="\${2#*actions/runs/}"
    fixture="$FIXTURES/attempt-\${key//\\//-}.json" ;;
  *actions/workflows/*) fixture="$FIXTURES/runs.json" ;;
  'issue list'*) fixture="$FIXTURES/issues.json" ;;
  *) exit 0 ;;
esac
jq -r "$filter" "$fixture"
`

let dir
afterEach(() => {
  if (dir) fs.rmSync(dir, { recursive: true, force: true })
  dir = null
})

/**
 * Runs one job's single step with the fake `gh`.
 * @param {string} job job id in nightly-gate.yml
 * @param {{ runs?: object[], issues?: object[], attempts?: Record<string, string[]>, env?: object }} fixtures
 *   `attempts` maps a run id to the conclusions of its attempts 1, 2, …
 * @returns {string[]} the `gh` calls, one argument string each
 */
const runStep = (job, { runs = [], issues = [], attempts = {}, env = {} } = {}) => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nightly-gate-'))
  fs.writeFileSync(path.join(dir, 'gh'), FAKE_GH, { mode: 0o755 })
  for (const [id, conclusions] of Object.entries(attempts)) {
    conclusions.forEach((conclusion, i) => {
      const file = path.join(dir, `attempt-${id}-attempts-${i + 1}.json`)
      fs.writeFileSync(file, JSON.stringify({ conclusion }))
    })
  }
  fs.writeFileSync(path.join(dir, 'ref.json'), JSON.stringify({ object: { sha: HEAD } }))
  fs.writeFileSync(path.join(dir, 'runs.json'), JSON.stringify({ workflow_runs: runs }))
  fs.writeFileSync(path.join(dir, 'issues.json'), JSON.stringify(issues))
  const log = path.join(dir, 'log')
  fs.writeFileSync(log, '')
  const [step] = nightly.jobs[job].steps
  execFileSync('bash', ['--noprofile', '--norc', '-eo', 'pipefail', '-c', step.run], {
    env: {
      PATH: `${dir}:${process.env.PATH}`,
      HOME: process.env.HOME,
      GH_LOG: log,
      FIXTURES: dir,
      GH_REPO: 'owner/repo',
      ...nightly.env,
      ...env,
    },
  })
  return fs.readFileSync(log, 'utf8').split('\n').filter(Boolean)
}

let nextRunId = 100
const fullRun = (overrides = {}) => ({
  id: nextRunId++,
  display_title: FULL_GATE_TITLE,
  status: 'completed',
  conclusion: 'success',
  run_attempt: 1,
  ...overrides,
})
const DISPATCH = `workflow run gate.yml --ref ${BRANCH} -f only=`
const attemptCall = (id, n) =>
  `api repos/owner/repo/actions/runs/${id}/attempts/${n} --jq .conclusion`

describe('nightly full gate workflow', () => {
  test('starts nightly or on demand, and follows completed exit gate runs on the integration branch only', () => {
    expect(nightly.on.schedule).toEqual([{ cron: expect.stringMatching(/^\d+ \d+ \* \* \*$/) }])
    expect(nightly.on).toHaveProperty('workflow_dispatch')
    expect(nightly.on.workflow_run).toEqual({
      workflows: [gate.name],
      types: ['completed'],
      branches: [BRANCH],
    })
    expect(gate.on.push.branches).toContain(BRANCH)
    expect(load('decoder-drift.yml').on.push.branches).toContain(BRANCH)
  })

  test('grants nothing at the top and only what each job needs', () => {
    expect(nightly.permissions).toEqual({})
    expect(nightly.jobs.dispatch.permissions).toEqual({ actions: 'write', contents: 'read' })
    expect(nightly.jobs.track.permissions).toEqual({ actions: 'read', issues: 'write' })
    expect(nightly.jobs.dispatch.concurrency['cancel-in-progress']).toBe(false)
  })

  test('the full run title is the one gate.yml gives an empty selection and the verifier reads', () => {
    expect(nightly.env.FULL_GATE_TITLE).toBe(FULL_GATE_TITLE)
    expect(gate['run-name']).toContain(`inputs.only == '' && '${FULL_GATE_TITLE}'`)
    expect(nightly.jobs.track.if).toContain(
      `github.event.workflow_run.display_title == '${FULL_GATE_TITLE}'`
    )
    expect(nightly.jobs.track.if).toContain(
      "github.event.workflow_run.event == 'workflow_dispatch'"
    )
  })

  describe('dispatch', () => {
    test('dispatches the full gate on the integration branch when its head has no full run', () => {
      const calls = runStep('dispatch')
      expect(calls[0]).toBe(`api repos/owner/repo/git/ref/heads/${BRANCH} --jq .object.sha`)
      expect(calls[1]).toContain(
        `actions/workflows/gate.yml/runs?event=workflow_dispatch&head_sha=${HEAD}`
      )
      expect(calls.at(-1)).toBe(DISPATCH)
    })

    test.each([
      ['still running', fullRun({ status: 'in_progress', conclusion: null })],
      ['queued', fullRun({ status: 'queued', conclusion: null })],
      ['green on its first attempt', fullRun()],
      ['red', fullRun({ conclusion: 'failure' })],
      ['timed out', fullRun({ conclusion: 'timed_out' })],
    ])('skips a head whose full run is %s', (_label, run) => {
      expect(
        runStep('dispatch', { runs: [fullRun({ conclusion: 'cancelled' }), run] })
      ).not.toContain(DISPATCH)
    })

    test.each([
      ['a run of named checks', fullRun({ display_title: 'Exit gate: only unit' })],
      ['cancelled', fullRun({ conclusion: 'cancelled' })],
    ])('dispatches again when the head only has a run that is %s', (_label, run) => {
      expect(runStep('dispatch', { runs: [run] })).toContain(DISPATCH)
    })

    test('dispatches again when the head only has a run that is green after a cancelled attempt', () => {
      const rerun = fullRun({ run_attempt: 2 })
      const calls = runStep('dispatch', { runs: [rerun], attempts: { [rerun.id]: ['cancelled'] } })
      expect(calls).toContain(attemptCall(rerun.id, 1))
      expect(calls).toContain(DISPATCH)
    })

    test.each(['failure', 'timed_out'])(
      'skips a head whose run went green only after an attempt that ended %s',
      (conclusion) => {
        const rerun = fullRun({ run_attempt: 3 })
        const attempts = { [rerun.id]: ['cancelled', conclusion] }
        expect(runStep('dispatch', { runs: [rerun], attempts })).not.toContain(DISPATCH)
      }
    )
  })

  describe('track', () => {
    const ended = (conclusion, extra = {}) => ({
      HEAD_BRANCH: BRANCH,
      HEAD_SHA: HEAD,
      CONCLUSION: conclusion,
      ATTEMPT: '1',
      RUN_URL: 'https://github.com/owner/repo/actions/runs/7',
      ...extra,
    })
    const OPEN = [{ number: 41 }]

    test('a red full run opens a labelled issue when none is open', () => {
      const calls = runStep('track', { env: ended('failure') })
      expect(calls).toContainEqual(expect.stringMatching(/^label create nightly-gate --force /))
      const create = calls.find((call) => call.startsWith('issue create'))
      expect(create).toContain(`--title Full gate is red on ${BRANCH} --label nightly-gate`)
      expect(create).toContain(`ended failure on ${HEAD}`)
      expect(create).toContain('https://github.com/owner/repo/actions/runs/7')
    })

    test('a red full run adds to the open issue instead of opening another', () => {
      const calls = runStep('track', { issues: OPEN, env: ended('timed_out') })
      expect(calls.filter((call) => call.startsWith('issue create'))).toEqual([])
      expect(calls).toContainEqual(
        expect.stringMatching(/^issue comment 41 --body .*ended timed_out/)
      )
    })

    test('a first-attempt green full run closes the open issue', () => {
      const calls = runStep('track', { issues: OPEN, env: ended('success') })
      expect(calls).toContainEqual(expect.stringMatching(/^issue close 41 --comment /))
    })

    test('a first-attempt green full run on a commit that also has a red full run leaves the issue open', () => {
      const runs = [fullRun(), fullRun({ conclusion: 'failure' })]
      const calls = runStep('track', { issues: OPEN, runs, env: ended('success') })
      expect(calls).toContainEqual(
        expect.stringContaining(
          `actions/workflows/gate.yml/runs?event=workflow_dispatch&head_sha=${HEAD}`
        )
      )
      expect(calls.filter((call) => call.startsWith('issue close'))).toEqual([])
    })

    test('a first-attempt green full run on a commit whose other full run went green only after a red attempt leaves the issue open', () => {
      const rerun = fullRun({ run_attempt: 2 })
      const runs = [fullRun(), rerun]
      const attempts = { [rerun.id]: ['failure'] }
      const calls = runStep('track', { issues: OPEN, runs, attempts, env: ended('success') })
      expect(calls).toContain(attemptCall(rerun.id, 1))
      expect(calls.filter((call) => call.startsWith('issue close'))).toEqual([])
    })

    test('a first-attempt green full run on a commit whose other full run only had a cancelled attempt closes the issue', () => {
      const rerun = fullRun({ run_attempt: 2 })
      const attempts = { [rerun.id]: ['cancelled'] }
      const calls = runStep('track', {
        issues: OPEN,
        runs: [fullRun(), rerun],
        attempts,
        env: ended('success'),
      })
      expect(calls).toContainEqual(expect.stringMatching(/^issue close 41 --comment /))
    })

    test.each([
      ['a rerun that passed', ended('success', { ATTEMPT: '2' })],
      ['a cancelled run', ended('cancelled')],
      ['a run on another branch', ended('failure', { HEAD_BRANCH: 'feature' })],
    ])('%s changes no issue', (_label, env) => {
      const calls = runStep('track', { issues: OPEN, env })
      expect(calls.filter((call) => !call.startsWith('issue list'))).toEqual([])
    })
  })
})
