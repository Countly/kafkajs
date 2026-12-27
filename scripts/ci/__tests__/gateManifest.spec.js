const fs = require('fs')
const path = require('path')
const { laneSelector } = require('../testLanes')

const root = path.join(__dirname, '..', '..', '..')
const gate = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'gate.json'), 'utf8'))
const workflow = fs.readFileSync(path.join(root, '.github', 'workflows', 'gate.yml'), 'utf8')

/** The live arms the exit gate must run, by the environment flag that enables each spec. */
const LIVE_ARMS = {
  GSSAPI_E2E: 'docker-compose.kerberos.yml',
  TLS_NEGATIVE_E2E: 'docker-compose.tls-required.yml',
  OAUTH_HELPERS_E2E: 'docker-compose.oauthbearer.yml',
  IDLE_REAP_E2E: 'docker-compose.yml',
  ADMIN_LEDGER_E2E: 'docker-compose.yml',
  ADMIN_LIFECYCLE_E2E: 'docker-compose.yml',
  ADMIN_QUOTA_E2E: 'docker-compose.yml',
  ADMIN_TOKENS_E2E: 'docker-compose.tokens.yml',
  ADMIN_LOGDIRS_E2E: 'docker-compose.logdirs.yml',
  ADMIN_TIERED_E2E: 'docker-compose.tiered.yml',
  SHARE_BUDGET_E2E: 'docker-compose.share.yml',
}

/** @returns {string[]} the `needs` flags the workflow's "Read check" step accepts */
const supportedNeeds = () =>
  JSON.parse(/const supported = (\[[^\]]*\])/.exec(workflow)[1].replace(/'/g, '"'))

/**
 * @param {object} check a gate check
 * @returns {RegExp[]} the Jest path patterns its `jest` arguments select
 */
const patternsOf = (check) => {
  const from = check.jest.indexOf('--testPathPatterns')
  if (from < 0) return []
  const patterns = []
  for (let at = from + 1; at < check.jest.length && !check.jest[at].startsWith('--'); at++)
    patterns.push(new RegExp(check.jest[at]))
  return patterns
}

/** The two slow tooling specs that run one at a time in their own job, never in the whole-suite unit run. */
const HEAVY = [
  'scripts/soak/__tests__/finalSoakRehearsal.spec.js',
  'scripts/soak/__tests__/originalSharePriming.spec.js',
  'src/network/__tests__/stalledSocket.spec.js',
]

describe('exit gate manifest', () => {
  test('decoder performance uses three parallel capped partitions and a combined check with the original id', () => {
    const yaml = require('js-yaml')
    const jobs = yaml.load(workflow).jobs
    const check = gate.checks.find(({ id }) => id === 'decoder-count-performance')
    expect(check.partitions).toEqual(['frame-1m', 'frame-other', 'batch-array'])
    // Three rounds of at most 25 minutes each, and five for the setup.
    expect(check.capMinutes).toBe(3 * 25 + 5)
    expect(check.command).toContain('--partition "$PARTITION"')
    expect(check.command).toMatch(/\|\| exit 1$/)
    const planStep = jobs.plan.steps.find(({ id }) => id === 'plan')
    expect(planStep.env.ONLY).toBe('$' + '{{ steps.scope.outputs.only }}')
    expect(planStep.env.SKIP).toBe('$' + '{{ steps.scope.outputs.skip }}')
    const plan = planStep.run
    expect(plan).toContain('process.env.ONLY')
    expect(jobs.check.env).toMatchObject({
      CHECK_ID: '$' + '{{ matrix.checkId || matrix.id }}',
      MATRIX_ID: '$' + '{{ matrix.id }}',
      PARTITION: '$' + '{{ matrix.partition }}',
    })
    const record = jobs.check.steps.find(({ name }) => name === 'Record result')
    expect(record.env.RESULT).toBe('$' + '{{ job.status }}')
    expect(record.run).toContain('process.env.MATRIX_ID')
    expect(record.run).toContain('process.env.RESULT')
    const summary = jobs.verdict.steps.find(({ name }) => name === 'Summarize results')
    expect(summary.env).toEqual({
      MATRIX: '$' + '{{ needs.plan.outputs.matrix }}',
      DECODER: '$' + '{{ needs.plan.outputs.decoder }}',
      PLAN_RESULT: '$' + '{{ needs.plan.result }}',
      CHECK_RESULT: '$' + '{{ needs.check.result }}',
      DECODER_RESULT: '$' + '{{ needs.decoder-combine.result }}',
      TELEMETRY: '$' + '{{ needs.plan.outputs.telemetry }}',
      TELEMETRY_RESULT: '$' + '{{ needs.telemetry.result }}',
    })
    const vm = require('vm')
    let output = ''
    vm.runInNewContext(plan.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1], {
      process: { env: { ONLY: check.id, GITHUB_OUTPUT: 'output' } },
      require: () => ({
        readFileSync: () => JSON.stringify(gate),
        appendFileSync: (_file, text) => {
          output += text
        },
      }),
    })
    const matrix = JSON.parse(
      output
        .split('\n')
        .find((line) => line.startsWith('matrix='))
        .slice('matrix='.length)
    ).include
    expect(matrix.map(({ partition }) => partition)).toEqual(check.partitions)
    expect(new Set(matrix.map(({ id }) => id)).size).toBe(3)
    expect(matrix.every(({ capMinutes }) => capMinutes === check.capMinutes)).toBe(true)
    expect(jobs.check.strategy['fail-fast']).toBe(false)
    expect(jobs['decoder-combine'].needs).toContain('check')
    expect(jobs['decoder-combine']['timeout-minutes']).toBeGreaterThan(0)
    expect(jobs.verdict.needs).toContain('decoder-combine')
    expect(JSON.stringify(jobs['decoder-combine'])).toContain(
      'gate-result-decoder-count-performance'
    )
    for (const job of Object.values(jobs)) {
      if (!job.uses) expect(job['timeout-minutes']).toBeDefined()
      for (const step of job.steps || []) if (step.run) expect(step.run).not.toContain('$' + '{{')
    }
  })

  describe('a rerun keeps the artifacts of earlier attempts', () => {
    const { spawnSync } = require('child_process')
    const os = require('os')
    const { jobs } = require('js-yaml').load(workflow)
    const stepOf = (job, name) => jobs[job].steps.find((step) => step.name === name)
    let dir

    beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gate-rerun-'))
    })
    afterEach(() => fs.rmSync(dir, { recursive: true, force: true }))

    const run = (step, env) =>
      spawnSync('bash', ['-e', '-c', step.run], {
        cwd: dir,
        encoding: 'utf8',
        env: { ...process.env, RUNNER_TEMP: dir, ...env },
      })

    /** The verdict over results recorded as `[check id, attempt, result]` by the jobs' own steps. */
    const verdict = (results, jobResults = {}) => {
      fs.mkdirSync(path.join(dir, 'results'))
      for (const [id, attempt, result] of results) {
        const [job, name] =
          id === 'decoder-count-performance'
            ? ['decoder-combine', 'Record combined decoder result']
            : ['check', 'Record result']
        const env = { MATRIX_ID: id, GITHUB_RUN_ATTEMPT: String(attempt), RESULT: result }
        expect(
          run(stepOf(job, name), { ...env, RUNNER_TEMP: path.join(dir, 'results') }).status
        ).toBe(0)
      }
      const { status } = run(stepOf('verdict', 'Summarize results'), {
        MATRIX: JSON.stringify({ include: [{ id: 'a' }, { id: 'b' }] }),
        DECODER: 'true',
        PLAN_RESULT: 'success',
        CHECK_RESULT: 'success',
        DECODER_RESULT: 'success',
        TELEMETRY: 'false',
        ...jobResults,
        GITHUB_STEP_SUMMARY: path.join(dir, 'summary.md'),
      })
      return { status, summary: fs.readFileSync(path.join(dir, 'summary.md'), 'utf8') }
    }
    const DECODER = 'decoder-count-performance'

    test('the verdict judges each check by its newest attempt', () => {
      const { status, summary } = verdict([
        ['a', 1, 'success'],
        ['b', 2, 'failure'],
        ['b', 10, 'success'],
        [DECODER, 1, 'failure'],
        [DECODER, 2, 'success'],
      ])
      expect(summary).toContain('| a | success |\n| b | success |')
      expect(status).toBe(0)
    })

    test.each([
      [
        'a newest attempt that failed',
        [
          ['b', 1, 'success'],
          ['b', 2, 'failure'],
        ],
        '| b | failure |',
      ],
      ['a check with no result', [], '| b | missing |'],
    ])('the verdict fails for %s', (_, results, row) => {
      const { status, summary } = verdict([
        ['a', 1, 'success'],
        [DECODER, 1, 'success'],
        ...results,
      ])
      expect(summary).toContain(row)
      expect(status).toBe(1)
    })

    test.each([
      ['plan', { PLAN_RESULT: 'failure' }],
      ['check', { CHECK_RESULT: 'failure' }],
      ['decoder-combine', { DECODER_RESULT: 'failure' }],
      ['decoder-combine', { DECODER_RESULT: 'cancelled' }],
      ['decoder-combine', { DECODER_RESULT: 'skipped' }],
      ['telemetry', { TELEMETRY: 'true', TELEMETRY_RESULT: 'failure' }],
    ])(
      'the verdict fails when %s ended before it uploaded, whatever an earlier attempt left (%j)',
      (_, jobResults) => {
        const passed = ['a', 'b', DECODER].map((id) => [id, 1, 'success'])
        expect(verdict(passed, jobResults).status).toBe(1)
      }
    )

    test('the decoder rows combined are the newest of each partition', () => {
      for (const name of [
        'frame-1m-attempt-1',
        'frame-other-attempt-1',
        'batch-array-attempt-2',
        'batch-array-attempt-10',
      ])
        fs.mkdirSync(path.join(dir, `.tmp/decoder-partitions/decoder-partition-${name}`), {
          recursive: true,
        })
      const step = stepOf('decoder-combine', 'Combine decoder partitions')
      const { stdout } = run({ run: `node() { printf '%s\\n' "$@"; }\n${step.run}` }, {})
      expect(
        stdout.split('\n').filter((line) => line.endsWith('/decoder-comparison.json'))
      ).toEqual(
        ['frame-1m-attempt-1', 'frame-other-attempt-1', 'batch-array-attempt-10'].map(
          (name) => `.tmp/decoder-partitions/decoder-partition-${name}/decoder-comparison.json`
        )
      )
    })

    test('every artifact a later job reads names its attempt', () => {
      const uploads = Object.values(jobs)
        .flatMap(({ steps = [] }) => steps)
        .filter(({ uses }) => uses?.startsWith('actions/upload-artifact'))
        .map(({ with: { name } }) => name)
        .filter((name) => /^(gate-result|decoder-partition)-/.test(name))
      expect(uploads).toHaveLength(3)
      for (const name of uploads) expect(name).toMatch(/-attempt-\$\{\{ github\.run_attempt \}\}$/)
    })
  })

  test('every check has a unique kebab-case id and a whole number of minutes', () => {
    const ids = gate.checks.map(({ id }) => id)
    expect(new Set(ids).size).toBe(ids.length)
    for (const { id, capMinutes } of gate.checks) {
      expect(id).toMatch(/^[a-z0-9][a-z0-9-]*$/)
      expect(Number.isInteger(capMinutes) && capMinutes >= 1).toBe(true)
    }
  })

  test('a check asks only for fixtures the workflow can prepare', () => {
    const supported = supportedNeeds()
    for (const check of gate.checks)
      for (const flag of Object.keys(check.needs || {})) expect(supported).toContain(flag)
  })

  test('a check names a broker release as major.minor.patch or not at all', () => {
    for (const { kafkaVersion } of gate.checks)
      if (kafkaVersion !== undefined) expect(kafkaVersion).toMatch(/^\d+\.\d+\.\d+$/)
  })

  test('the workflow rejects a malformed broker release in both of its steps that read checks', () => {
    expect(workflow.match(/Invalid kafkaVersion/g)).toHaveLength(2)
    expect(workflow).toContain('`KAFKA_VERSION=$' + '{check.kafkaVersion ||')
  })

  test.each(Object.entries(LIVE_ARMS))('%s runs in exactly one check, on %s', (flag, compose) => {
    const checks = gate.checks.filter((check) => check.env?.[flag] === '1')
    expect(checks).toHaveLength(1)
    expect(checks[0].kind).toBe('cluster')
    expect(checks[0].compose).toBe(compose)
  })

  test('a live arm lists the tests it must prove, so a self-skipping spec cannot pass', () => {
    for (const check of gate.checks) {
      const live = Object.keys(check.env || {}).some((name) => /_E2E$/.test(name))
      if (live && check.jest) expect(check.titles.length).toBeGreaterThan(0)
    }
  })

  test('the frozen coverage run tolerates every skip a group check on the same compose file tolerates', () => {
    const frozen = gate.checks.find(({ id }) => id === 'coverage-frozen')
    const tolerated = new Set(frozen.allowedSkips)
    const missing = gate.checks
      .filter(({ id, compose }) => id.startsWith('group-') && compose === frozen.compose)
      .flatMap(({ allowedSkips = [] }) => allowedSkips)
      .filter((skip) => !tolerated.has(skip))
    expect(missing).toEqual([])
  })

  test('the KDC image builds on the host network so its package fetch uses the runner DNS', () => {
    const build = workflow.split('\n').find((line) => /docker build .*gate-kdc:local/.test(line))
    expect(build).toMatch(/docker build --network=host /)
  })

  test('the heavy tooling specs run in their own check, and the whole-suite runs leave them out', () => {
    const { scripts } = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'))
    const byId = (wanted) => gate.checks.find(({ id }) => id === wanted)
    const filesOf = (check) => [...new Set(check.titles.map((title) => title.split(' › ')[0]))]
    const heavy = byId('unit-heavy')
    expect(heavy.jestScript).toBe('test:unit:heavy')
    expect(scripts['test:unit:heavy']).toBe(
      'KAFKAJS_TEST_LANE=heavy jest --runInBand --filter ./scripts/ci/laneFilter.js'
    )
    expect(filesOf(heavy).sort()).toEqual(HEAVY)
    const unit = byId('unit')
    expect(scripts[unit.jestScript]).toMatch(/^KAFKAJS_TEST_LANE=unit /)
    const [inHeavy, inUnit] = ['heavy', 'unit'].map(laneSelector)
    for (const file of [
      ...HEAVY,
      'scripts/soak/__tests__/soak.spec.js',
      'scripts/soak/__tests__/sharePriming.spec.js',
    ])
      expect([file, inHeavy(file), inUnit(file)]).toEqual([
        file,
        HEAVY.includes(file),
        !HEAVY.includes(file),
      ])
    expect(filesOf(unit).filter((file) => HEAVY.includes(file))).toEqual([])

    const frozen = byId('coverage-frozen')
    const skipped = frozen.jest
      .slice(frozen.jest.indexOf('--testPathIgnorePatterns') + 1)
      .map((pattern) => new RegExp(pattern))
    expect(skipped.some((pattern) => pattern.test(HEAVY[0]))).toBe(true)
    expect(skipped.some((pattern) => pattern.test(HEAVY[1]))).toBe(false)
    expect(filesOf(frozen)).not.toContain(HEAVY[0])
  })

  describe('coverage-frozen scheduling', () => {
    const yaml = require('js-yaml')
    const os = require('os')
    const { execFileSync } = require('child_process')
    const jobs = yaml.load(workflow).jobs
    let repo

    afterEach(() => {
      if (repo) fs.rmSync(repo, { recursive: true, force: true })
      repo = null
    })

    /** A `gh` stand-in that logs its arguments and answers `pr list` with `$STUB_PR`. */
    const FAKE_GH = `#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$GH_LOG"
printf '%s' "$STUB_PR"
`
    /** The `gh` calls of the last `scope` run, one argument string each. */
    let ghCalls

    /**
     * Runs the plan job's scope step in a repository whose last commit changes `files`.
     * @param {object} env event variables
     * @param {string[]} files paths the last commit adds
     * @param {string} [pr] the number of the open pull request `gh pr list` finds, if any
     * @returns {object} the step outputs
     */
    const scope = (env, files, pr = '') => {
      if (repo) fs.rmSync(repo, { recursive: true, force: true })
      repo = fs.mkdtempSync(path.join(os.tmpdir(), 'gate-scope-'))
      const git = (...args) =>
        execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@example.com', ...args], {
          cwd: repo,
        })
      const add = (file) => {
        fs.mkdirSync(path.dirname(path.join(repo, file)), { recursive: true })
        fs.writeFileSync(path.join(repo, file), file)
      }
      git('init', '--quiet')
      add('README.md')
      git('add', '.')
      git('commit', '--quiet', '-m', 'base')
      files.forEach(add)
      git('add', '.')
      git('commit', '--quiet', '-m', 'change')
      const output = path.join(repo, 'output')
      const bin = path.join(repo, '.bin')
      const log = path.join(repo, 'gh.log')
      fs.mkdirSync(bin)
      fs.writeFileSync(path.join(bin, 'gh'), FAKE_GH, { mode: 0o755 })
      fs.writeFileSync(log, '')
      const step = jobs.plan.steps.find(({ id }) => id === 'scope')
      execFileSync('bash', ['--noprofile', '--norc', '-eo', 'pipefail', '-c', step.run], {
        cwd: repo,
        env: {
          PATH: `${bin}:${process.env.PATH}`,
          HOME: process.env.HOME,
          GITHUB_OUTPUT: output,
          GITHUB_REPOSITORY: 'owner/repo',
          GITHUB_REF_TYPE: 'branch',
          GH_LOG: log,
          STUB_PR: pr,
          DRAFT: 'false',
          ONLY_INPUT: '',
          ...env,
        },
      })
      ghCalls = fs.readFileSync(log, 'utf8').split('\n').filter(Boolean)
      return Object.fromEntries(
        fs
          .readFileSync(output, 'utf8')
          .trim()
          .split('\n')
          .map((line) => line.split('='))
      )
    }

    test.each([
      ['src/a.js'],
      ['jest.config.js'],
      ['testHelpers/x.js'],
      ['scripts/ci/__tests__/x.spec.js'],
    ])('a draft pull request that changes %s runs coverage-frozen alone', (file) => {
      expect(scope({ GITHUB_EVENT_NAME: 'pull_request', DRAFT: 'true' }, [file])).toEqual({
        only: 'coverage-frozen',
        skip: '',
        run: 'true',
        telemetry: 'false',
      })
    })

    test('a draft pull request that changes neither code nor tests runs nothing', () => {
      const files = ['docs/Testing.md', 'scripts/ci/x.js']
      expect(scope({ GITHUB_EVENT_NAME: 'pull_request', DRAFT: 'true' }, files)).toEqual({
        only: 'coverage-frozen',
        skip: '',
        run: 'false',
        telemetry: 'false',
      })
    })

    test('a ready pull request runs every check, a push to master every check but the decoder rows, a push elsewhere coverage-frozen and the coordinator cache check', () => {
      const full = { only: '', skip: '', run: 'true', telemetry: 'true' }
      expect(scope({ GITHUB_EVENT_NAME: 'pull_request' }, ['docs/x.md'])).toEqual(full)
      expect(
        scope({ GITHUB_EVENT_NAME: 'push', GITHUB_REF_NAME: 'master' }, ['docs/x.md'])
      ).toEqual({ ...full, skip: 'decoder-count-performance' })
      const pushed = scope({ GITHUB_EVENT_NAME: 'push', GITHUB_REF_NAME: 'p11/int' }, ['docs/x.md'])
      expect(pushed).toEqual({
        only: 'coverage-frozen,e2e-consumer-protocol-states',
        skip: 'decoder-count-performance',
        run: 'true',
        telemetry: 'false',
      })
      const coordinator = gate.checks.find(({ id }) => id === 'e2e-consumer-protocol-states')
      expect(coordinator.compose).toBe('testHelpers/consumerGroupStates/compose.yml')
      expect(
        scope({ GITHUB_EVENT_NAME: 'workflow_dispatch', ONLY_INPUT: 'unit' }, ['docs/x.md'])
      ).toEqual({ only: 'unit', skip: '', run: 'true', telemetry: 'true' })
    })

    test('a full dispatch on a base branch or a tag leaves the decoder rows to the drift workflow', () => {
      const full = { only: '', skip: 'decoder-count-performance', run: 'true', telemetry: 'true' }
      const refs = [
        ['branch', 'master'],
        ['branch', 'p11/int'],
        ['tag', 'v3.0.0-rc.1'],
      ]
      for (const [type, name] of refs) {
        const dispatch = {
          GITHUB_EVENT_NAME: 'workflow_dispatch',
          GITHUB_REF_TYPE: type,
          GITHUB_REF_NAME: name,
        }
        expect(scope(dispatch, ['docs/x.md'], '12')).toEqual(full)
        expect(ghCalls).toEqual([])
        expect(scope({ ...dispatch, ONLY_INPUT: ' , ' }, ['docs/x.md'])).toEqual({
          ...full,
          only: ' , ',
        })
        expect(scope({ ...dispatch, ONLY_INPUT: 'unit' }, ['docs/x.md'])).toEqual({
          ...full,
          only: 'unit',
          skip: '',
        })
      }
    })

    test('a full dispatch on a branch plans the decoder rows only when it has an open pull request', () => {
      const full = { only: '', skip: '', run: 'true', telemetry: 'true' }
      const feature = { GITHUB_EVENT_NAME: 'workflow_dispatch', GITHUB_REF_NAME: 'feature' }
      expect(scope(feature, ['docs/x.md'], '12')).toEqual(full)
      expect(ghCalls).toEqual([
        expect.stringMatching(/^pr list --repo owner\/repo --head feature --state open /),
      ])
      expect(scope(feature, ['docs/x.md'])).toEqual({
        ...full,
        skip: 'decoder-count-performance',
      })
      expect(scope({ ...feature, ONLY_INPUT: 'unit' }, ['docs/x.md'])).toEqual({
        ...full,
        only: 'unit',
      })
      expect(ghCalls).toEqual([])
    })

    test('the scope step reads pull requests with a token that may', () => {
      const step = jobs.plan.steps.find(({ id }) => id === 'scope')
      expect(step.env.GH_TOKEN).toBe('$' + '{{ github.token }}')
      expect(jobs.plan.permissions).toEqual({ contents: 'read', 'pull-requests': 'read' })
    })

    test('a dispatch is named by its selection, so a full run reads as "Exit gate: full"', () => {
      const { FULL_GATE_TITLE } = require('../../release/verify')
      expect(FULL_GATE_TITLE).toBe('Exit gate: full')
      expect(yaml.load(workflow)['run-name']).toBe(
        '$' +
          "{{ github.event_name == 'workflow_dispatch' && (inputs.only == '' && 'Exit gate: full' || format('Exit gate: only {0}', inputs.only)) || '' }}"
      )
    })

    test('a push plans no decoder rows, and a pull request or dispatch compares them with its own base', () => {
      const vm = require('vm')
      const plan = jobs.plan.steps.find(({ id }) => id === 'plan').run
      const planned = (env) => {
        let output = ''
        vm.runInNewContext(plan.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1], {
          process: { env: { ...env, GITHUB_OUTPUT: 'output' } },
          require: () => ({
            readFileSync: () => JSON.stringify(gate),
            appendFileSync: (_file, text) => {
              output += text
            },
          }),
        })
        const line = (key) => output.split('\n').find((text) => text.startsWith(`${key}=`))
        const ids = JSON.parse(line('matrix').slice('matrix='.length)).include.map(({ id }) => id)
        return { decoder: line('decoder'), ids }
      }
      const pushed = planned({ ONLY: '', SKIP: 'decoder-count-performance' })
      expect(pushed.decoder).toBe('decoder=false')
      expect(pushed.ids.filter((id) => id.startsWith('decoder-'))).toEqual([])
      expect(pushed.ids).toContain('coverage-frozen')
      const ready = planned({ ONLY: '', SKIP: '' })
      expect(ready.decoder).toBe('decoder=true')
      expect(ready.ids.length).toBe(pushed.ids.length + 3)
      expect(() => planned({ ONLY: '', SKIP: 'no-such-check' })).toThrow('Unknown check')

      const steps = jobs.check.steps
      const choose = steps.find(({ name }) => name === 'Choose the decoder baseline')
      expect(choose).toMatchObject({
        if: "matrix.checkId == 'decoder-count-performance'",
        env: { GH_TOKEN: '$' + '{{ github.token }}' },
        run: 'node scripts/ci/decoderBaseline.js pr',
      })
      expect(steps.indexOf(choose)).toBeLessThan(steps.findIndex(({ id }) => id === 'run'))
      const checkout = steps.find(({ uses }) => uses?.startsWith('actions/checkout'))
      expect(checkout.with['fetch-depth']).toBe(0)
      // Partitions are combined only on one Node build, so the plan resolves it once for them all.
      expect(jobs.plan.outputs.node).toBe('$' + '{{ steps.node.outputs.version }}')
      const resolve = jobs.plan.steps.find(({ id }) => id === 'node')
      expect(resolve.if).toBeUndefined()
      expect(resolve.run).toBe(
        'v=$(node -p process.versions.node) && [ -n "$v" ] || exit 1\necho "version=$v" >> "$GITHUB_OUTPUT"\n'
      )
      const setup = steps.find(({ uses }) => uses?.startsWith('actions/setup-node'))
      expect(setup.with['node-version']).toBe('$' + '{{ needs.plan.outputs.node }}')
    })

    test('the jobs follow the scope, and a run without telemetry does not wait for it', () => {
      expect(jobs.plan.if).toBeUndefined()
      expect(jobs.plan.steps.find(({ id }) => id === 'plan').if).toBe(
        "steps.scope.outputs.run == 'true'"
      )
      expect(jobs.check.if).toBe("needs.plan.outputs.run == 'true'")
      expect(jobs.telemetry.if).toBe("needs.plan.outputs.telemetry == 'true'")
      expect(jobs.verdict.if).toContain("needs.plan.outputs.run != 'false'")
      const vm = require('vm')
      const summary = jobs.verdict.steps.find(({ name }) => name === 'Summarize results')
      const source = summary.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1]
      const verdict = (telemetry) => {
        const process = {
          env: {
            MATRIX: '{"include":[]}',
            PLAN_RESULT: 'success',
            CHECK_RESULT: 'success',
            TELEMETRY: telemetry,
            TELEMETRY_RESULT: 'skipped',
          },
        }
        const fakeFs = { existsSync: () => false, appendFileSync: () => {} }
        vm.runInNewContext(source, { process, require: () => fakeFs })
        return process.exitCode
      }
      expect(verdict('false')).toBeUndefined()
      expect(verdict('true')).toBe(1)
    })

    test('only a push to the integration branch is grouped by its commit, so master keeps cancel-on-newer', () => {
      const { group, 'cancel-in-progress': cancel } = yaml.load(workflow).concurrency
      expect(cancel).toBe(true)
      expect(group).toContain(
        "github.event_name == 'push' && github.ref == 'refs/heads/p11/int' && github.sha || github.ref"
      )
      expect(group).toContain('github.event_name')
      expect(group).toContain('inputs.only')
    })

    test('coverage-frozen is decided by its verdict, which can read the base run and is kept for later runs', () => {
      const steps = jobs.check.steps
      const run = steps.find(({ id }) => id === 'run')
      expect(run['continue-on-error']).toBe('$' + "{{ matrix.id == 'coverage-frozen' }}")
      expect(jobs.check.permissions).toEqual({
        contents: 'read',
        actions: 'read',
        'pull-requests': 'read',
      })
      const base = steps.find(({ name }) => name === 'Find the coverage base')
      const judge = steps.find(({ name }) => name === 'Judge coverage')
      expect(steps.indexOf(base)).toBeLessThan(steps.indexOf(judge))
      expect(base['continue-on-error']).toBe(true)
      expect(base.run).toBe('node scripts/ci/findCoverageBase.js')
      expect(steps.indexOf(steps.find(({ name }) => name === 'Record the job start'))).toBe(0)
      expect(judge.run).toMatch(/^node scripts\/ci\/coverageRatchet\.js /)
      expect(judge.run).toContain('--base-note "$' + '{COVERAGE_BASE_NOTE:-}"')
      expect(judge.env.RUN_OUTCOME).toBe('$' + '{{ steps.run.outcome }}')
      const upload = steps.find(
        ({ uses, with: options }) =>
          uses?.startsWith('actions/upload-artifact') && options.name.startsWith('gate-evidence-')
      )
      expect(steps.indexOf(judge)).toBeLessThan(steps.indexOf(upload))
      expect(upload.with.path).toContain('coverage/coverage-ratchet.json')
      expect(upload.with['retention-days']).toBe(
        '$' + "{{ matrix.id == 'coverage-frozen' && 90 || 14 }}"
      )
    })
  })

  test('every expected title names an existing spec that its check selects', () => {
    const { scripts } = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'))
    for (const check of gate.checks) {
      const lane = /^KAFKAJS_TEST_LANE=(\S+) /.exec(scripts[check.jestScript] ?? '')?.[1]
      if (!check.titles || !(check.jest || lane)) continue
      const patterns = check.jest ? patternsOf(check) : []
      const selects = lane ? laneSelector(lane) : () => true
      for (const file of new Set(check.titles.map((title) => title.split(' › ')[0]))) {
        expect([check.id, file, fs.existsSync(path.join(root, file))]).toEqual([
          check.id,
          file,
          true,
        ])
        if (patterns.length) expect(patterns.some((pattern) => pattern.test(file))).toBe(true)
        expect([check.id, file, selects(file)]).toEqual([check.id, file, true])
      }
    }
  })
})
