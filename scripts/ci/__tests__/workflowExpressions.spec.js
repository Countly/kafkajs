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

describe('memory gates Node versions', () => {
  const load = (file) => yaml.load(fs.readFileSync(path.join(WORKFLOWS_DIR, file), 'utf8'))
  const evaluate = (text, context) => {
    const run = (_match, expression) => vm.runInNewContext(expression, context)
    return String(text).replace(/\$\{\{(.*?)\}\}/g, run)
  }
  const setupsOf = (job) =>
    (job.steps ?? []).filter((step) => step.uses?.startsWith('actions/setup-node@'))
  const { env, jobs } = load('memory-gates.yml')
  // Made-up patches stand in for the next manual bump of the pins alone, so a copy of a pin, as a
  // literal or in another variable, fails now.
  const next = Object.fromEntries(
    Object.entries(env).map(([name, value]) => [
      name,
      /^NODE_\d+$/.test(name) ? `${name.slice(5)}.999.999` : value,
    ])
  )
  // Also checks today's pin, so a major without an exact one fails.
  const nextPatch = (node) => {
    expect(env[`NODE_${node}`]).toMatch(new RegExp(`^${node}\\.\\d+\\.\\d+$`))
    return next[`NODE_${node}`]
  }

  test('every job that installs the package runs the exact patch pinned for its major', () => {
    const format = (text, value) => text.replace('{0}', value)
    for (const [id, job] of Object.entries(jobs)) {
      const setups = setupsOf(job)
      const installs = (job.steps ?? []).some((step) => step.run?.includes('npm ci'))
      expect([id, setups.length]).toEqual([id, installs ? 1 : 0])
      const { node: listed = [], include = [] } = job.strategy?.matrix ?? {}
      const nodes = [...listed, ...include.flatMap((row) => row.node ?? [])]
      for (const setup of setups)
        for (const node of nodes.length ? nodes : [24]) {
          const context = { env: { ...next, ...job.env, ...setup.env }, matrix: { node }, format }
          const version = evaluate(setup.with['node-version'], context)
          // The whole input is compared, so `check-latest` or a version file cannot float it either.
          expect([id, { ...setup.with, 'node-version': version }]).toEqual([
            id,
            { 'node-version': nextPatch(node), cache: 'npm' },
          ])
        }
    }
  })

  test('the called telemetry jobs run the same patches, and every other caller keeps the bare major', () => {
    const telemetry = load('telemetry.yml')
    const inputs = jobs['telemetry-verdicts'].with
    const plan = telemetry.jobs.plan.steps.find((step) => step.id === 'plan')
    let output
    vm.runInNewContext(plan.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1], {
      process: {
        env: {
          FULL: String(inputs.full),
          MEMORY_VERDICTS: String(inputs['memory-verdicts']),
          GITHUB_OUTPUT: 'output',
        },
      },
      require: () => ({
        appendFileSync: (_file, value) => {
          output = value
        },
      }),
    })
    const rows = JSON.parse(output.trim().slice('matrix='.length)).include
    const [setup, ...others] = setupsOf(telemetry.jobs.telemetry)
    const optionsFor = (node, versions) => {
      // GitHub reads `inputs.node-versions` as one name; JavaScript would subtract.
      const text = setup.with['node-version'].replace('inputs.node-versions', 'versions')
      const version = evaluate(text, { versions, matrix: { node }, fromJSON: JSON.parse })
      return { ...setup.with, 'node-version': version }
    }
    const passed = evaluate(jobs.select.outputs['node-versions'], {
      env: { ...next, ...jobs.select.env },
    })
    const fallback = telemetry.on.workflow_call.inputs['node-versions'].default

    expect(others).toEqual([])
    expect(inputs['node-versions']).toBe('$' + '{{ needs.select.outputs.node-versions }}')
    expect(rows.length).toBeGreaterThan(0)
    for (const { node } of rows) {
      expect(optionsFor(node, passed)).toEqual({ 'node-version': nextPatch(node), cache: 'npm' })
      expect(optionsFor(node, fallback)).toEqual({ 'node-version': String(node), cache: 'npm' })
    }
    expect(setupsOf(telemetry.jobs.resources).map((step) => step.with)).toEqual([
      { 'node-version': '$' + '{{ matrix.node }}', cache: 'npm' },
    ])
    expect(load('ci.yml').jobs.telemetry.with).toEqual({ full: false })
    expect(load('gate.yml').jobs.telemetry.with).toEqual({ full: true })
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
    expect(config.jobs).not.toHaveProperty('telemetry-seeded-control')
    const select = config.jobs.select.steps[0].run
    expect(select).toContain("['telemetry-long-window', 'telemetry-long-window-verdict']")
  })
})
