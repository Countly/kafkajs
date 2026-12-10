const fs = require('fs')
const os = require('os')
const path = require('path')
const {
  CoverageBaseFinder,
  POLL_MS,
  MAX_WAIT_MS,
  MARGIN_MS,
  DOWNLOAD_ATTEMPTS,
  DOWNLOAD_BACKOFF_MS,
} = require('../findCoverageBase')

const MINUTE = 60 * 1000
const START = 1_000_000_000
const BASE = 'b'.repeat(40)
const HEAD = 'a'.repeat(40)
const PARENT = 'c'.repeat(40)
const THIS_RUN = '999'
const CAP_MINUTES = 123
const TRANSIENT_ERROR = 'error fetching artifacts: HTTP 503: 503 Egress is over the account limit\n'
const NO_ARTIFACT_ERROR = 'no artifact matches any of the names or patterns provided\n'

/**
 * A scripted `git` and `gh` on a fake clock. A run is described in minutes after START:
 * `finishesAt` when the whole run completes, `coverageDoneAt` when its coverage-frozen job and
 * artifact are done (the run's completion by default), `evidence` the measurement's `testsPassed`
 * (null: the run uploads none), `jobs` to replace the job list, `listedAt` when its matrix jobs
 * appear (before that only the finished plan is listed). `listFailures` makes the first calls that
 * list the runs fail; `downloadFailures` does the same for the artifact download, failing with the
 * text `downloadError`.
 */
class FakeGitHub {
  /**
   * @param {object[]} runs
   * @param {{mergeBase?: string, failOn?: string, listFailures?: number,
   *   downloadFailures?: number, downloadError?: string}} [options]
   */
  constructor(
    runs,
    {
      mergeBase = BASE,
      failOn = '',
      listFailures = 0,
      downloadFailures = 0,
      downloadError = TRANSIENT_ERROR,
    } = {}
  ) {
    this.listFailures = listFailures
    this.downloadFailures = downloadFailures
    this.downloadError = downloadError
    this.attempts = 0
    this.logs = []
    this.runs = runs.map((run) => {
      const merged = { branch: 'main', finishesAt: 0, evidence: true, ...run }
      return { ...merged, coverageDoneAt: merged.coverageDoneAt ?? merged.finishesAt }
    })
    this.mergeBase = mergeBase
    this.failOn = failOn
    this.clock = { at: START }
    this.sleeps = []
    this.calls = []
    this.downloads = []
    this.exported = {}
  }

  now = () => this.clock.at

  sleep = async (ms) => {
    this.sleeps.push(ms)
    this.clock.at += ms
  }

  exportEnv = (name, value) => {
    this.exported[name] = value
  }

  log = (text) => {
    this.logs.push(text)
  }

  /** @returns {number} milliseconds slept in total */
  get slept() {
    return this.sleeps.reduce((sum, ms) => sum + ms, 0)
  }

  /** @param {number} minutes @returns {boolean} whether the fake clock has passed it */
  after(minutes) {
    return this.clock.at >= START + minutes * MINUTE
  }

  exec = (file, args) => {
    this.calls.push([file, ...args].join(' '))
    if (this.failOn && args.includes(this.failOn)) throw new Error(`${this.failOn} failed`)
    if (file === 'git') return this.git(args)
    if (args[0] === 'pr') return 'main\n'
    if (args[0] === 'run') return this.download(args)
    const endpoint = args.find((arg) => arg.startsWith('repos/'))
    const jobs = /\/actions\/runs\/(\d+)\/jobs/.exec(endpoint)
    if (jobs) return this.jobs(this.runs.find(({ id }) => id === jobs[1]))
    if (this.listFailures-- > 0) throw new Error('gh api failed')
    return this.runs
      .map(
        (run) =>
          `${run.id}\t${run.branch}\t${this.after(run.finishesAt) ? 'completed' : 'in_progress'}\n`
      )
      .join('')
  }

  git(args) {
    if (args[0] === 'merge-base') return `${this.mergeBase}\n`
    return `${args[1] === 'HEAD^1' ? PARENT : HEAD}\n`
  }

  jobs(run) {
    const coverage = this.after(run.coverageDoneAt) ? 'completed' : 'in_progress'
    const listed = run.listedAt === undefined || this.after(run.listedAt)
    const planned = [['plan', 'completed']]
    const matrix = listed ? [['coverage-frozen', coverage]] : []
    const jobs = run.jobs ?? [...planned, ...matrix]
    return jobs.map(([name, status]) => `${name}\t${status}\n`).join('')
  }

  download(args) {
    const id = args[2]
    const run = this.runs.find((candidate) => candidate.id === id)
    this.attempts++
    if (this.downloadFailures-- > 0) throw new Error(this.downloadError)
    if (run.evidence === null || !this.after(run.coverageDoneAt)) throw new Error(NO_ARTIFACT_ERROR)
    const dir = args[args.indexOf('--dir') + 1]
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(
      path.join(dir, 'coverage-ratchet.json'),
      JSON.stringify({ commit: BASE, testsPassed: run.evidence, files: {} })
    )
    this.downloads.push({ id, at: this.clock.at })
    return ''
  }
}

describe('scripts > ci > findCoverageBase', () => {
  let temp

  beforeEach(() => {
    temp = fs.mkdtempSync(path.join(os.tmpdir(), 'find-coverage-base-'))
  })

  afterEach(() => {
    fs.rmSync(temp, { recursive: true, force: true })
  })

  /**
   * @param {FakeGitHub} github
   * @param {NodeJS.ProcessEnv} [env] variables to add or replace
   * @returns {CoverageBaseFinder}
   */
  const finderFor = (github, env = {}) =>
    new CoverageBaseFinder({
      exec: github.exec,
      sleep: github.sleep,
      now: github.now,
      exportEnv: github.exportEnv,
      log: github.log,
      capMinutes: CAP_MINUTES,
      env: {
        GITHUB_REPOSITORY: 'owner/repo',
        GITHUB_RUN_ID: THIS_RUN,
        GITHUB_EVENT_NAME: 'push',
        GITHUB_REF_NAME: 'main',
        RUNNER_TEMP: temp,
        JOB_STARTED_MS: String(START),
        ...env,
      },
    })

  test('takes passing evidence at once and never waits for another unfinished run', async () => {
    const github = new FakeGitHub([
      { id: '101' },
      { id: '102', finishesAt: Infinity, coverageDoneAt: Infinity },
    ])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
    expect(github.downloads.map(({ id }) => id)).toEqual(['101'])
    expect(github.exported).toEqual({ COVERAGE_BASE: BASE })
  })

  test('waits for a base run that is still running, then downloads its evidence', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: 3 }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS, POLL_MS, POLL_MS])
    expect(github.downloads).toEqual([{ id: '101', at: START + 3 * MINUTE }])
  })

  test('waits only for the coverage-frozen job, not for the rest of a long base run', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: Infinity, coverageDoneAt: 2 }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS, POLL_MS])
    expect(github.downloads).toEqual([{ id: '101', at: START + 2 * MINUTE }])
  })

  test('a base run whose coverage-frozen job already finished is read without waiting', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: Infinity, coverageDoneAt: 0 }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
    expect(github.downloads.map(({ id }) => id)).toEqual(['101'])
  })

  test('a base run that finishes with failed tests ends the wait with no note and no evidence', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: 2, evidence: false }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS, POLL_MS])
  })

  test('a base run that finished without uploading evidence returns at once', async () => {
    const github = new FakeGitHub([{ id: '101', evidence: null }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
    expect(github.downloads).toEqual([])
  })

  test('a base run with no coverage-frozen artifact is tried once, with no retry and no note', async () => {
    const github = new FakeGitHub([{ id: '101', evidence: null }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.attempts).toBe(1)
    expect(github.sleeps).toEqual([])
    expect(github.logs).toContain('run 101 has no coverage-frozen evidence')
  })

  test('a download that fails transiently is retried with a growing delay, then read', async () => {
    const github = new FakeGitHub([{ id: '101' }], { downloadFailures: 2 })
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.attempts).toBe(3)
    expect(github.sleeps).toEqual([DOWNLOAD_BACKOFF_MS, DOWNLOAD_BACKOFF_MS * 2])
    expect(github.downloads.map(({ id }) => id)).toEqual(['101'])
  })

  test('a download that keeps failing is reported as not downloaded, never as missing evidence', async () => {
    const github = new FakeGitHub([{ id: '101' }], { downloadFailures: Infinity })
    const { base, note } = await finderFor(github).find()
    expect(base).toBe(BASE)
    expect(note).toBe(
      'the evidence of base run 101 (https://github.com/owner/repo/actions/runs/101) could not be ' +
        `downloaded after ${DOWNLOAD_ATTEMPTS} attempts ` +
        '(error fetching artifacts: HTTP 503: 503 Egress is over the account limit), ' +
        'so its measurement is unknown, not missing; rerun this check'
    )
    expect(github.attempts).toBe(DOWNLOAD_ATTEMPTS)
    expect(github.sleeps).toEqual([
      DOWNLOAD_BACKOFF_MS,
      DOWNLOAD_BACKOFF_MS * 2,
      DOWNLOAD_BACKOFF_MS * 4,
    ])
    expect(github.logs).not.toContain('run 101 has no coverage-frozen evidence')
  })

  test('a failed download does not hide a measurement another run gave', async () => {
    const github = new FakeGitHub([{ id: '101' }, { id: '102' }], { downloadFailures: 4 })
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.downloads.map(({ id }) => id)).toEqual(['102'])
  })

  test('with no base run at all it returns at once', async () => {
    const github = new FakeGitHub([])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
  })

  test('a base run that is still planning is waited for', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: 2, jobs: [['plan', 'in_progress']] }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS, POLL_MS])
  })

  test('a base run whose plan chose no coverage-frozen job is not waited for', async () => {
    const github = new FakeGitHub([
      {
        id: '101',
        finishesAt: Infinity,
        jobs: [
          ['plan', 'completed'],
          ['unit', 'in_progress'],
        ],
        evidence: null,
      },
    ])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
  })

  test('a base run whose plan finished before its matrix jobs are listed is waited for', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: 3, listedAt: 2 }])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS, POLL_MS, POLL_MS])
    expect(github.downloads).toEqual([{ id: '101', at: START + 3 * MINUTE }])
  })

  test('a failed listing of the base runs is retried once after the poll interval', async () => {
    const github = new FakeGitHub([{ id: '101' }], { listFailures: 1 })
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([POLL_MS])
    expect(github.downloads.map(({ id }) => id)).toEqual(['101'])
  })

  test('a second failed listing in a row fails the wait', async () => {
    const github = new FakeGitHub([{ id: '101' }], { listFailures: 2 })
    await expect(finderFor(github).find()).rejects.toThrow('gh api failed')
    expect(github.sleeps).toEqual([POLL_MS])
  })

  test('names the unfinished base run once the wait bound passes', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: Infinity }])
    const { base, note } = await finderFor(github).find()
    expect(base).toBe(BASE)
    expect(note).toBe(
      'the base run 101 (https://github.com/owner/repo/actions/runs/101) did not finish in time; ' +
        'rerun this check once it has'
    )
    expect(github.slept).toBe(MAX_WAIT_MS)
    expect(github.downloads).toEqual([])
  })

  test('stops waiting before the margin the job needs to judge and upload', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: Infinity }])
    const used = 100 * MINUTE
    const { note } = await finderFor(github, { JOB_STARTED_MS: String(START - used) }).find()
    expect(note).toContain('did not finish in time')
    expect(github.slept).toBe(CAP_MINUTES * MINUTE - used - MARGIN_MS)
  })

  test('does not wait at all when the job is already inside its margin', async () => {
    const github = new FakeGitHub([{ id: '101', finishesAt: Infinity }])
    const used = (CAP_MINUTES - 5) * MINUTE
    const { note } = await finderFor(github, { JOB_STARTED_MS: String(START - used) }).find()
    expect(note).toContain('101')
    expect(github.sleeps).toEqual([])
  })

  test('never lists or downloads this run, and ignores runs of other branches', async () => {
    const github = new FakeGitHub([
      { id: THIS_RUN, finishesAt: Infinity },
      { id: '202', finishesAt: Infinity, branch: 'feature' },
      { id: '101' },
    ])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
    const touching = (id) =>
      github.calls.filter(
        (call) => call.includes(`/runs/${id}/`) || call.includes(`download ${id} `)
      )
    expect(touching(THIS_RUN)).toEqual([])
    expect(touching('202')).toEqual([])
    expect(touching('101')).not.toEqual([])
    const listing = github.calls.find((call) => call.includes('/workflows/gate.yml/runs?'))
    expect(listing).toContain(`head_sha=${BASE}`)
    expect(listing).toContain('select(.event == "push" or .event == "workflow_dispatch")')
  })

  test('with only this run and other branches listed there is nothing to wait for', async () => {
    const github = new FakeGitHub([
      { id: THIS_RUN, finishesAt: Infinity },
      { id: '202', finishesAt: Infinity, branch: 'feature' },
    ])
    expect(await finderFor(github).find()).toEqual({ base: BASE, note: '' })
    expect(github.sleeps).toEqual([])
  })

  describe('base commit', () => {
    test('a pull request run is measured against its base branch', async () => {
      const github = new FakeGitHub([])
      await finderFor(github, {
        GITHUB_EVENT_NAME: 'pull_request',
        GITHUB_BASE_REF: 'p11/int',
        GITHUB_REF_NAME: '7/merge',
      }).find()
      expect(github.calls).toContain('git merge-base HEAD origin/p11/int')
      expect(github.exported.COVERAGE_BASE).toBe(BASE)
    })

    test('a run on the base branch itself is measured against its parent commit', async () => {
      const github = new FakeGitHub([], { mergeBase: HEAD })
      await finderFor(github).find()
      expect(github.calls).toContain('git rev-parse HEAD^1')
      expect(github.exported.COVERAGE_BASE).toBe(PARENT)
    })

    test('a dispatch is measured against the base branch of its open pull request', async () => {
      const github = new FakeGitHub([])
      await finderFor(github, {
        GITHUB_EVENT_NAME: 'workflow_dispatch',
        GITHUB_REF_NAME: 'topic',
      }).find()
      expect(
        github.calls.some((call) => call.startsWith('gh pr list --repo owner/repo --head topic'))
      ).toBe(true)
      expect(github.calls).toContain('git merge-base HEAD origin/main')
    })

    test('fails when a command it needs fails, and exports no base', async () => {
      const github = new FakeGitHub([], { failOn: 'merge-base' })
      await expect(finderFor(github).find()).rejects.toThrow('merge-base failed')
      expect(github.exported).toEqual({})
    })

    test('fails when the runs cannot be listed', async () => {
      const github = new FakeGitHub([], { failOn: '--jq' })
      await expect(finderFor(github).find()).rejects.toThrow('--jq failed')
    })
  })

  test('the coverage-frozen job limit holds its run budget on top of the wait bound and margin', () => {
    const gate = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'gate.json'), 'utf8'))
    const { capMinutes } = gate.checks.find(({ id }) => id === 'coverage-frozen')
    expect(capMinutes * MINUTE).toBeGreaterThanOrEqual(93 * MINUTE + MAX_WAIT_MS)
    expect(MAX_WAIT_MS + MARGIN_MS).toBeLessThan(capMinutes * MINUTE)
  })
})
