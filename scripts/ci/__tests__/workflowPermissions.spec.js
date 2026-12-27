const fs = require('node:fs')
const path = require('node:path')
const yaml = require('js-yaml')

const WORKFLOWS_DIR = path.join(__dirname, '..', '..', '..', '.github', 'workflows')
const READ_ONLY = { contents: 'read' }
const PUBLISH_JOBS = ['release.yml#publish', 'release.yml#publish-otel']

/**
 * Parses every workflow file in the repository.
 * @returns {Object<string, any>} documents keyed by file name
 */
const loadWorkflows = () =>
  Object.fromEntries(
    fs
      .readdirSync(WORKFLOWS_DIR)
      .filter((file) => /\.ya?ml$/.test(file))
      .sort()
      .map((file) => [file, yaml.load(fs.readFileSync(path.join(WORKFLOWS_DIR, file), 'utf8'))])
  )

/**
 * @param {unknown} permissions a `permissions` value: a scope map or a `read-all`/`write-all` string
 * @returns {boolean} true when it lets the job mint an OIDC token
 */
const grantsIdToken = (permissions) =>
  permissions === 'write-all' || permissions?.['id-token'] === 'write'

describe('workflow permissions', () => {
  const workflows = loadWorkflows()

  test('ci and weekly grant only contents: read at top level', () => {
    expect(workflows['ci.yml'].permissions).toEqual(READ_ONLY)
    expect(workflows['weekly.yml'].permissions).toEqual(READ_ONLY)
  })

  test('every workflow has top-level permissions or per-job permissions on every job', () => {
    const files = Object.keys(workflows)
    const unrestricted = Object.entries(workflows)
      .filter(([, workflow]) => workflow.permissions === undefined)
      .flatMap(([file, workflow]) =>
        Object.entries(workflow.jobs)
          .filter(([, job]) => job.permissions === undefined)
          .map(([name]) => `${file}#${name}`)
      )

    expect(files).toEqual(expect.arrayContaining(['ci.yml', 'weekly.yml', 'release.yml']))
    expect(unrestricted).toEqual([])
  })

  test('id-token write appears only on release publish jobs', () => {
    const writers = Object.entries(workflows).flatMap(([file, workflow]) => [
      ...(grantsIdToken(workflow.permissions) ? [`${file}#<workflow>`] : []),
      ...Object.entries(workflow.jobs)
        .filter(([, job]) => grantsIdToken(job.permissions))
        .map(([name]) => `${file}#${name}`),
    ])

    expect(writers).toEqual(PUBLISH_JOBS)
  })
})

describe('line coverage badge', () => {
  const { jobs, permissions } = loadWorkflows()['gate.yml']
  const upload = jobs.check.steps.find((step) => step.id === 'badge_upload')
  const job = jobs['coverage-badge']

  test('only a successful master push can publish the frozen measurement', () => {
    expect(job.needs).toBe('verdict')
    expect(job.permissions).toEqual({ contents: 'write' })
    expect(job.if).toBe(
      "github.event_name == 'push' && github.ref == 'refs/heads/master' && " +
        "github.repository == 'Countly/kafkajs' && !cancelled() && needs.verdict.result == 'success'"
    )
    expect(upload.with.name).toBe('line-coverage-$' + '{{ github.run_attempt }}')
    expect(upload.if).toContain("matrix.id == 'coverage-frozen'")
    expect(upload.with.path).toBe('coverage/coverage-summary.json')
    const download = job.steps.find((step) => step.uses?.startsWith('actions/download-artifact'))
    expect(download.with).toEqual({
      pattern: 'line-coverage-*',
      path: 'evidence',
    })
  })

  test('only the publisher can write contents and all badge actions are pinned', () => {
    expect(permissions).toEqual(READ_ONLY)
    const writers = Object.keys(jobs).filter((name) => {
      const scope = jobs[name].permissions
      return scope === 'write-all' || scope?.contents === 'write'
    })
    expect(writers).toEqual(['coverage-badge'])
    expect([upload, ...job.steps].flatMap((step) => step.uses || [])).toEqual([
      'actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9',
      'actions/setup-node@8fccf151e3ba8038c300f83b40c8fd1e94f9c5ce',
      'actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333',
    ])
  })

  test('a badge upload failure warns without failing the check or relaxing evidence', () => {
    expect(upload['continue-on-error']).toBe(true)
    const warning = jobs.check.steps[jobs.check.steps.indexOf(upload) + 1]
    expect(warning.if).toBe("steps.badge_upload.outcome == 'failure'")
    expect(warning.run).toContain('::warning::')
    const evidence = jobs.check.steps.find((step) => step.with?.name?.startsWith('gate-evidence-'))
    expect(evidence['continue-on-error']).toBeUndefined()
    expect(jobs.check['continue-on-error']).toBeUndefined()
  })

  test('a publisher failure warns without failing the workflow or relaxing the verdict', () => {
    expect(job['continue-on-error']).toBe(true)
    expect(job.steps.at(-1)).toMatchObject({
      if: 'failure()',
      run: expect.stringContaining('::warning::'),
    })
    expect(jobs.verdict['continue-on-error']).toBeUndefined()
  })

  test.each([
    ['transport error', 128, 'current', 128, 0],
    ['competing creation', 2, 'current', 0, 2],
    ['superseded run', 2, 'newer', 0, 1],
  ])('handles %s when updating badges', (_, lookup, master, status, pushes) => {
    const publish = job.steps.find((step) => step.env?.GH_TOKEN)
    const result = require('node:child_process').spawnSync(
      'bash',
      [
        '-e',
        '-c',
        `
          gh() { :; }
          cp() { :; }
          cd() { :; }
          git() {
            case "$*" in
              "ls-remote --exit-code origin refs/heads/badges") return "$lookup" ;;
              "ls-remote --exit-code origin refs/heads/master") echo "$master" ;;
              "fetch "*) fetched=yes ;;
              "rev-parse HEAD") echo "$fetched" ;;
              "diff "*) return 1 ;;
              "push origin HEAD:refs/heads/badges")
                echo push
                if [ "$lookup" != 0 ]; then lookup=0; master=$next; return 1; fi
                test "$fetched" = yes ;;
            esac
          }
          ${publish.run}
        `,
      ],
      { encoding: 'utf8', env: { lookup, master: 'current', next: master, GITHUB_SHA: 'current' } }
    )
    expect(result.status).toBe(status)
    expect(result.stdout).toBe('push\n'.repeat(pushes))
  })

  test('renders total line coverage and rejects missing or invalid measurements', () => {
    const script = job.steps.find((step) => step.shell === 'node {0}').run
    const render = (pct, files = ['evidence/coverage-summary.json']) => {
      const writeFileSync = jest.fn()
      const report = JSON.stringify({ total: { lines: { total: 1000, pct } } })
      const readFileSync = jest.fn(() => report)
      const mockFs = { globSync: () => [...files], readFileSync, writeFileSync }
      require('node:vm').runInNewContext(script, { require: () => mockFs })
      expect(readFileSync).toHaveBeenCalledWith(files[0])
      expect(writeFileSync).toHaveBeenCalledWith('coverage.json', expect.any(String))
      return JSON.parse(writeFileSync.mock.calls[0][1])
    }
    expect(render(92.37)).toMatchObject({
      schemaVersion: 1,
      label: 'line coverage',
      message: '92.4%',
    })
    const attempts = [10, 2].map((n) => `evidence/line-coverage-${n}/coverage-summary.json`)
    expect(render(100, attempts).message).toBe('100.0%')
    expect(() => render()).toThrow('Invalid line coverage')
    expect(() => render(101)).toThrow('Invalid line coverage')
  })
})
