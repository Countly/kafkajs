const fs = require('node:fs')
const path = require('node:path')
const yaml = require('js-yaml')

const WORKFLOW = path.join(__dirname, '..', '..', '..', '.github', 'workflows', 'weekly.yml')
const KAFKA_LINES = ['4.0.2', '4.1.2', '4.2.2', '4.3.2', '4.4.0']
const MULTI_NODE_LINES = KAFKA_LINES.filter((kafka) => kafka !== '4.1.2')
const NODE_LINES = [22, 24, 26]
const GROUPS = ['broker', 'admin', 'producer', 'consumer', 'others', 'oauthbearer']

/**
 * @param {string} body expression text
 * @returns {string} the workflow expression `${{ body }}`
 */
const expr = (body) => `\${{ ${body} }}`

const source = fs.readFileSync(WORKFLOW, 'utf8')
const workflow = yaml.load(source)
const job = workflow.jobs.integration

/**
 * Expands a strategy matrix the way GitHub does: the product of its axes, minus every
 * combination that an `exclude` entry matches on all of that entry's keys.
 * @param {Object<string, any>} matrix a `strategy.matrix` object without `include`
 * @returns {Object<string, string>[]} one object per job, values as strings
 * @throws {Error} when the matrix has an `include` list, which this helper does not model
 */
const expand = (matrix) => {
  if (matrix.include !== undefined) throw new Error('include is not modelled')
  const { exclude = [], ...axes } = matrix
  const products = Object.entries(axes).reduce(
    (cells, [axis, values]) =>
      cells.flatMap((cell) => values.map((value) => ({ ...cell, [axis]: String(value) }))),
    [{}]
  )
  const matches = (cell, rule) =>
    Object.entries(rule).every(([axis, value]) => cell[axis] === String(value))
  return products.filter((cell) => !exclude.some((rule) => matches(cell, rule)))
}

/**
 * @param {Object<string, string>[]} jobs expanded matrix
 * @param {string} kafka Kafka line
 * @returns {string[]} the Node versions that run that Kafka line, without repeats
 */
const nodesOf = (jobs, kafka) => [
  ...new Set(jobs.filter((cell) => cell.kafka === kafka).map((cell) => cell.node)),
]

describe('weekly matrix', () => {
  const jobs = expand(job.strategy.matrix)

  test('covers Kafka 4.0.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 exactly', () => {
    expect(job.strategy.matrix.kafka).toEqual(KAFKA_LINES)
    expect([...new Set(jobs.map((cell) => cell.kafka))].sort()).toEqual(KAFKA_LINES)
  })

  test('runs every Kafka line but 4.1.2 on at least two Node versions and 4.4.0 on all three', () => {
    for (const kafka of MULTI_NODE_LINES) {
      expect(nodesOf(jobs, kafka).length).toBeGreaterThanOrEqual(2)
    }
    expect(nodesOf(jobs, '4.4.0').sort()).toEqual(NODE_LINES.map(String))
    expect([...new Set(jobs.map((cell) => cell.node))].sort()).toEqual(NODE_LINES.map(String))
  })

  test('weekly includes one Kafka 4.1.2 row on Node 24', () => {
    const row = jobs.filter((cell) => cell.kafka === '4.1.2')

    expect(nodesOf(jobs, '4.1.2')).toEqual(['24'])
    expect(row.map((cell) => cell.group)).toEqual(GROUPS)
    expect(jobs.filter((cell) => cell.kafka !== '4.1.2')).toHaveLength(54)
  })

  test('expands to ten Kafka-by-Node cells and 60 jobs', () => {
    const cells = new Set(jobs.map((cell) => `${cell.kafka}/${cell.node}`))

    expect(cells.size).toBe(10)
    expect(jobs).toHaveLength(60)
  })

  test('has no dispatch input and KAFKA_VERSION comes only from matrix.kafka', () => {
    expect(Object.keys(workflow.on)).toEqual(['schedule', 'workflow_dispatch'])
    expect(workflow.on.workflow_dispatch ?? {}).not.toHaveProperty('inputs')
    expect(job.env.KAFKA_VERSION).toBe(expr('matrix.kafka'))
    expect(source).not.toMatch(/github\.event\.inputs|inputs\.kafka_version/)
  })

  test('keeps the Monday 03:00 cron and the six groups', () => {
    expect(workflow.on.schedule).toEqual([{ cron: '0 3 * * 1' }])
    expect(job.strategy.matrix.group).toEqual(GROUPS)
    expect(job.env.MATRIX_GROUP).toBe(expr('matrix.group'))
    expect(job.steps.at(-1).run).toBe(
      './scripts/testWithKafka.sh "npm run test:group:$MATRIX_GROUP -- --ci --maxWorkers=4"'
    )
    expect(job.env.COMPOSE_FILE).toBe(
      expr(
        "matrix.group == 'oauthbearer' && 'docker-compose.oauthbearer.yml' || 'docker-compose.yml'"
      )
    )
  })

  test('runs all six groups on Kafka 4.0.2', () => {
    const floor = jobs.filter((cell) => cell.kafka === '4.0.2')

    expect(job.strategy.matrix.exclude.filter((rule) => 'group' in rule)).toEqual([])
    expect([...new Set(floor.map((cell) => cell.group))]).toEqual(GROUPS)
    expect(floor).toHaveLength(GROUPS.length * nodesOf(jobs, '4.0.2').length)
  })

  test('keeps max-parallel at 6', () => {
    expect(job.strategy['max-parallel']).toBe(6)
    expect(job.strategy['fail-fast']).toBe(false)
  })

  test('sets timeout-minutes', () => {
    expect(job['timeout-minutes']).toBe(expr('matrix.timeout || 20'))
  })

  test('runs the listener-move runner in the same ten Kafka-by-Node cells, each on the gate check of its line', () => {
    const runner = workflow.jobs['endpoint-ownership']
    const { include, ...matrix } = runner.strategy.matrix
    const cells = expand(matrix).map((cell) => {
      const added = include.filter((entry) => entry.kafka === cell.kafka)
      expect(added).toHaveLength(1)
      return { ...cell, check: added[0].check }
    })
    const gate = JSON.parse(
      fs.readFileSync(path.join(__dirname, '..', 'gate.json'), 'utf8')
    ).checks.filter(({ command }) => command?.includes('scripts/e2e/endpointOwnership.js'))
    const gateDefault = /^ {2}DEFAULT_KAFKA_VERSION: (\S+)$/m.exec(
      fs.readFileSync(path.join(path.dirname(WORKFLOW), 'gate.yml'), 'utf8')
    )[1]

    expect(cells.map(({ kafka, node }) => `${kafka}/${node}`).sort()).toEqual(
      [...new Set(jobs.map(({ kafka, node }) => `${kafka}/${node}`))].sort()
    )
    for (const { kafka, check } of cells) {
      const entry = gate.find(({ id }) => id === check)
      expect([check, Boolean(entry)]).toEqual([check, true])
      expect(entry.kafkaVersion ?? gateDefault).toBe(kafka)
    }
    expect(runner.env).toMatchObject({
      KAFKA_VERSION: expr('matrix.kafka'),
      CHECK_ID: expr('matrix.check'),
      COMPOSE_FILE: 'docker-compose.endpoint-move.yml',
    })
    expect(runner.steps.map(({ run }) => run).filter(Boolean)).toEqual([
      'npm ci',
      './scripts/testWithKafka.sh "$(jq -er --arg id "$CHECK_ID" \'.checks[] | select(.id == $id) | .command\' scripts/ci/gate.json)"',
      'node scripts/ci/checkNodeTests.js "$RUNNER_TEMP/node-tests.tap" "$CHECK_ID"',
      'docker compose -f "$COMPOSE_FILE" logs --no-color > "$RUNNER_TEMP/compose.log" 2>&1',
      'docker compose -f "$COMPOSE_FILE" down --volumes --remove-orphans',
    ])
    const upload = runner.steps.find(({ uses }) => uses?.startsWith('actions/upload-artifact'))
    expect(upload.if).toBe('failure()')
    expect(upload.with.path.split('\n').filter(Boolean)).toEqual([
      expr('runner.temp') + '/node-tests.tap',
      expr('runner.temp') + '/compose.log',
      '.tmp/e2e/',
    ])
  })

  test('drops a combination only when every key of an exclude entry matches', () => {
    const matrix = { node: [22, 24], kafka: ['a', 'b'], exclude: [{ node: 22, kafka: 'a' }] }

    expect(expand(matrix)).toEqual([
      { node: '22', kafka: 'b' },
      { node: '24', kafka: 'a' },
      { node: '24', kafka: 'b' },
    ])
    expect(() => expand({ ...matrix, include: [{ node: 26 }] })).toThrow(/include/)
  })
})
