const fs = require('node:fs')
const path = require('node:path')
const yaml = require('js-yaml')
const vm = require('node:vm')

const WORKFLOWS_DIR = path.join(__dirname, '..', '..', '..', '.github', 'workflows')
const PENDING_UNTIL_PR_15_MERGES = ['memory-gates.yml']

describe('workflow run expressions', () => {
  test('no run script interpolates a workflow expression outside pending PR merges', () => {
    const files = fs.readdirSync(WORKFLOWS_DIR).filter((file) => /\.ya?ml$/.test(file))
    const violations = []

    for (const file of files) {
      const workflow = yaml.load(fs.readFileSync(path.join(WORKFLOWS_DIR, file), 'utf8'))
      if (PENDING_UNTIL_PR_15_MERGES.includes(file)) continue
      for (const [job, config] of Object.entries(workflow.jobs ?? {})) {
        for (const [index, step] of (config.steps ?? []).entries()) {
          if (typeof step.run === 'string' && step.run.includes('${{'))
            violations.push(`${file}#${job}:${step.name ?? step.id ?? index}`)
        }
      }
    }

    expect(files.length).toBeGreaterThan(0)
    expect(violations).toEqual([])
  })
})

describe('long-window acceptance workflow', () => {
  const workflow = () =>
    yaml.load(fs.readFileSync(path.join(WORKFLOWS_DIR, 'memory-gates.yml'), 'utf8'))

  test('selects three replicates on pull requests and by default on dispatch', () => {
    const config = workflow()
    const job = config.jobs['telemetry-long-window']
    expect(job.if).not.toMatch(/workflow_dispatch/)
    expect(config.on.workflow_dispatch.inputs.replicates.default).toBe('3')
    const expression = job.strategy.matrix.replicate.slice(3, -3)
    const evaluate = (replicates) => {
      const github = { event: { inputs: { replicates } } }
      return vm.runInNewContext(expression, { github, fromJSON: JSON.parse })
    }
    expect(evaluate(undefined)).toEqual([1, 2, 3])
    expect(evaluate('3')).toEqual([1, 2, 3])
    expect(evaluate('2')).toEqual([1, 2])
    expect(evaluate('1')).toEqual([1])
    const driver = job.steps.find((step) => step.run?.includes('longWindowDiagnostic.js'))
    expect(driver.run).toContain('--acceptance')
    expect(driver.run).toContain('--diagnostic-only')
  })

  test('requires the long-window artifact verdict and retires the five-minute seeded requirement', () => {
    const config = workflow()
    const job = config.jobs['telemetry-long-window-verdict']
    expect(job).toBeDefined()
    expect(job.needs).toEqual(['select', 'telemetry-long-window'])
    expect(job.if).toContain('always()')
    expect(job.if).toContain('telemetry-long-window-verdict')
    const download = job.steps.find((step) => step.uses?.startsWith('actions/download-artifact@'))
    expect(download.with.pattern).toBe('telemetry-long-window-node*')
    expect(download.with['merge-multiple']).not.toBe(true)
    const run = job.steps.find((step) => step.run?.includes('longWindowReport.js')).run
    for (const flag of ['--verdict', '--tree', '--run', '--attempt']) expect(run).toContain(flag)
    expect(run).not.toContain('--replay-diagnostic')
    expect(config.jobs.verdict.needs).toContain('telemetry-long-window-verdict')
    expect(config.jobs.verdict.needs).not.toContain('telemetry-seeded-control')
    const select = config.jobs.select.steps[0].run
    expect(select).toContain("['telemetry-long-window', 'telemetry-long-window-verdict']")
  })
})

describe('self-hosted runner routing', () => {
  const load = (file) => yaml.load(fs.readFileSync(path.join(WORKFLOWS_DIR, file), 'utf8'))
  const ci = load('ci.yml')
  const gate = load('gate.yml')
  const SELF_HOSTED = { HEAVY_RUNNER: 'heavy-set', DIND_RUNNER: 'dind-set', GATE_RUNNER: '' }

  /**
   * Evaluates a `runs-on` expression as Actions does for the operators it uses: a missing property
   * reads as null, and `endsWith`/`startsWith` ignore case and read null as ''.
   * @param {string} runsOn the `${{ }}` expression
   * @param {object} context `github`, `inputs`, `vars` and `matrix`
   * @returns {string} the runner label
   */
  const evaluate = (runsOn, context) => {
    const expression = runsOn.replace(/^\$\{\{|\}\}$/g, '').replace(/\.(?=[A-Za-z_])/g, '?.')
    const text = (value) => String(value ?? '').toLowerCase()
    return vm.runInNewContext(expression, {
      ...context,
      endsWith: (value, suffix) => text(value).endsWith(text(suffix)),
      startsWith: (value, prefix) => text(value).startsWith(text(prefix)),
    })
  }

  /**
   * @param {object} [options]
   * @returns {{github: object, inputs: object}} the context of one triggering event
   */
  const event = ({
    name = 'push',
    actor = 'maintainer',
    triggering = actor,
    author = 'maintainer',
    headRepo = 'org/repo',
    headRef = '',
    runner,
  } = {}) => ({
    github: {
      event_name: name,
      repository: 'org/repo',
      actor,
      triggering_actor: triggering,
      head_ref: headRef,
      event:
        name === 'pull_request'
          ? {
              pull_request: {
                head: { repo: headRepo === null ? null : { full_name: headRepo } },
                user: { login: author },
              },
            }
          : {},
    },
    inputs: runner === undefined ? {} : { runner },
  })

  const BOT = 'dependabot[bot]'
  const CASES = [
    ['a push', event(), true],
    ['a dispatch', event({ name: 'workflow_dispatch', runner: 'auto' }), true],
    ['a dispatch asking for hosted', event({ name: 'workflow_dispatch', runner: 'hosted' }), false],
    ['a same-repository pull request', event({ name: 'pull_request', headRef: 'f' }), true],
    [
      'a fork pull request',
      event({ name: 'pull_request', headRepo: 'x/repo', headRef: 'f' }),
      false,
    ],
    [
      'a deleted-fork pull request',
      event({ name: 'pull_request', headRepo: null, headRef: 'f' }),
      false,
    ],
    [
      'a Dependabot pull request',
      event({ name: 'pull_request', actor: BOT, author: BOT, headRef: 'dependabot/npm/x' }),
      false,
    ],
    [
      'a person re-running a Dependabot pull request',
      event({ name: 'pull_request', actor: BOT, triggering: 'maintainer', author: BOT }),
      false,
    ],
    [
      'a person pushing to a Dependabot branch',
      event({ name: 'pull_request', headRef: 'dependabot/npm/x' }),
      false,
    ],
    ['a push by a bot', event({ actor: 'github-actions[bot]' }), false],
  ]

  test('unit-heavy and coverage-frozen take the self-hosted runner only for trusted same-repository work', () => {
    const unit = ci.jobs['unit-heavy']['runs-on']
    const check = gate.jobs.check['runs-on']
    for (const [label, context, selfHosted] of CASES) {
      const vars = SELF_HOSTED
      expect([label, evaluate(unit, { ...context, vars })]).toEqual([
        label,
        selfHosted ? 'heavy-set' : 'ubuntu-latest',
      ])
      expect([
        label,
        evaluate(check, { ...context, vars, matrix: { id: 'coverage-frozen' } }),
      ]).toEqual([label, selfHosted ? 'dind-set' : 'ubuntu-latest'])
    }
  })

  test('empty runner variables keep both lanes hosted, and other gate checks keep GATE_RUNNER', () => {
    const vars = { HEAVY_RUNNER: '', DIND_RUNNER: '', GATE_RUNNER: '' }
    const check = gate.jobs.check['runs-on']
    expect(evaluate(ci.jobs['unit-heavy']['runs-on'], { ...event(), vars })).toBe('ubuntu-latest')
    expect(evaluate(check, { ...event(), vars, matrix: { id: 'coverage-frozen' } })).toBe(
      'ubuntu-latest'
    )
    const other = { ...SELF_HOSTED, GATE_RUNNER: 'gate-set' }
    expect(evaluate(check, { ...event(), vars: other, matrix: { id: 'unit' } })).toBe('gate-set')
  })

  test('a dispatch can choose the hosted runner, and gate dispatches are grouped by that choice', () => {
    for (const workflow of [ci, gate])
      expect(workflow.on.workflow_dispatch.inputs.runner).toMatchObject({
        type: 'choice',
        options: ['auto', 'hosted'],
        default: 'auto',
      })
    expect(gate.concurrency.group).toContain('inputs.runner')
  })

  test('a self-hosted gate job gets only pinned, checksum-verified tools and records its runner class', () => {
    const steps = gate.jobs.check.steps
    const tools = steps.find(({ name }) => name === 'Provide missing runner tools')
    expect(tools.if).toBe("runner.environment == 'self-hosted'")
    expect(tools.run.match(/sha256sum --check -/g)).toHaveLength(2)
    expect(tools.run).not.toMatch(/\/latest\//)
    const base = steps.findIndex(({ name }) => name === 'Find the coverage base')
    expect(steps.indexOf(tools)).toBeLessThan(base)
    const judge = steps.find(({ name }) => name === 'Judge coverage')
    expect(judge.env.RUNNER_CLASS).toBe('$' + '{{ runner.environment }}')
    expect(judge.run).toContain('--runner-class "$RUNNER_CLASS"')
  })
})
