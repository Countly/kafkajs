const fs = require('fs')
const path = require('path')
const yaml = require('js-yaml')

const root = path.join(__dirname, '..', '..', '..')
const workflow = yaml.load(
  fs.readFileSync(path.join(root, '.github', 'workflows', 'decoder-drift.yml'), 'utf8')
)
const gate = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'gate.json'), 'utf8'))
const decoder = gate.checks.find(({ id }) => id === 'decoder-count-performance')
const expr = (text) => '$' + `{{ ${text} }}`

describe('decoder release-drift workflow', () => {
  test('runs on every push to master and the integration branch, and on dispatch with an optional baseline', () => {
    expect(workflow.on.push).toEqual({ branches: ['master', 'p11/int'] })
    expect(workflow.on.workflow_dispatch.inputs).toEqual({
      baseline: expect.objectContaining({ required: false, default: '' }),
    })
    expect(workflow.on.pull_request).toBeUndefined()
    expect(workflow.permissions).toEqual({ contents: 'read' })
  })

  test('runs pushes in parallel, one group per pushed commit, and never cancels a run', () => {
    expect(workflow.concurrency['cancel-in-progress']).toBe(false)
    for (const key of ['github.ref', 'github.sha', 'inputs.baseline'])
      expect(workflow.concurrency.group).toContain(expr(key))
  })

  test('measures the gate partitions with the gate command against the release-drift baseline', () => {
    const { measure } = workflow.jobs
    expect(measure.strategy.matrix.partition).toEqual(decoder.partitions)
    expect(measure.strategy['fail-fast']).toBe(false)
    expect(measure['timeout-minutes']).toBe(decoder.capMinutes)
    expect(measure.env).toEqual({ PARTITION: expr('matrix.partition') })
    const checkout = measure.steps.find(({ uses }) => uses?.startsWith('actions/checkout'))
    expect(checkout.with['fetch-depth']).toBe(0)
    const choose = measure.steps.find(({ name }) => name === 'Choose the decoder baseline')
    expect(choose.run).toBe('node scripts/ci/decoderBaseline.js release-drift')
    expect(choose.env).toEqual({ BASELINE_INPUT: expr('inputs.baseline') })
    const compare = measure.steps.find(({ name }) => name === 'Compare decoder rows')
    expect(compare.run).toBe(decoder.command)
    expect(measure.steps.indexOf(choose)).toBeLessThan(measure.steps.indexOf(compare))
    const upload = measure.steps.find(({ uses }) => uses?.startsWith('actions/upload-artifact'))
    expect(upload.if).toBe('always()')
    expect(upload.with.name).toBe(`decoder-partition-${expr('matrix.partition')}`)
  })

  test('every partition runs on the one exact Node version resolved before the matrix', () => {
    const { node, measure } = workflow.jobs
    expect(measure.needs).toBe('node')
    expect(node.outputs).toEqual({ version: expr('steps.node.outputs.version') })
    const resolve = node.steps.find(({ id }) => id === 'node')
    expect(resolve.run).toBe(
      'v=$(node -p process.versions.node) && [ -n "$v" ] || exit 1\necho "version=$v" >> "$GITHUB_OUTPUT"\n'
    )
    const setup = measure.steps.find(({ uses }) => uses?.startsWith('actions/setup-node'))
    expect(setup.with['node-version']).toBe(expr('needs.node.outputs.version'))
  })

  test('decoder-release-drift combines all three partitions after every measurement', () => {
    const { verdict } = workflow.jobs
    expect(verdict.name).toBe('decoder-release-drift')
    expect(verdict.needs).toBe('measure')
    expect(verdict.if).toBe('always()')
    const combine = verdict.steps.find(({ name }) => name === 'Combine decoder partitions')
    expect(combine.run).toContain('node scripts/benchmarks/compareDecoderBounds.js --combine')
    for (const partition of decoder.partitions)
      expect(combine.run).toContain(
        `--input .tmp/decoder-partitions/decoder-partition-${partition}/decoder-comparison.json`
      )
    expect(combine.run.trimEnd()).toMatch(/\|\| exit 1$/)
  })
})
