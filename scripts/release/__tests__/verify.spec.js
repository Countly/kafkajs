const { execFileSync, spawnSync } = require('node:child_process')
const crypto = require('node:crypto')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const {
  verifyRelease,
  distTagOf,
  createListRuns,
  createListJobs,
  createReadAttempt,
  createTagExists,
  createRegistry,
  verifyOtelManifest,
  verifyMemoryEvidence,
  verifyCoverageEvidence,
  createReadCoverageEvidence,
  verifyFullGate,
  FULL_GATE_TITLE,
  ReleaseVerificationError,
  main,
} = require('../verify')

const SHA = 'a'.repeat(40)
const OTHER_SHA = 'b'.repeat(40)
const VERSION = '3.0.0-rc.1'
const TAG = `v${VERSION}`
const CHANGELOG = `# Changelog\n\n## Unreleased — 3.0.0\n\n## ${VERSION} — 2026-11-20\n`
const TOKEN = 'ghs_never_print_this_token'
const REPOSITORY = 'Countly/kafkajs'
const MAIN_NAME = '@countly/kafkajs'
const OTEL_NAME = '@countly/opentelemetry-instrumentation-kafkajs'
const OTEL_VERSION = '0.1.1'
const PEER_RANGE = '>=3.0.0-0 <4'

const otelManifest = (overrides = {}) => ({
  name: OTEL_NAME,
  version: OTEL_VERSION,
  peerDependencies: { [MAIN_NAME]: PEER_RANGE, '@opentelemetry/api': '^1.3.0' },
  ...overrides,
})
const sriOf = (bytes) => `sha512-${crypto.createHash('sha512').update(bytes).digest('base64')}`

/** A registry lookup that holds no version and records its calls. */
const fakeLookup = () => {
  const calls = []
  const lookup = async (name, version) => {
    calls.push([name, version])
    return false
  }
  lookup.calls = calls
  return lookup
}

let nextId = 1
const run = (overrides = {}) => ({
  id: nextId++,
  event: 'push',
  head_branch: 'master',
  head_sha: SHA,
  status: 'completed',
  conclusion: 'success',
  created_at: '2026-11-10T10:00:00Z',
  run_attempt: 1,
  ...overrides,
})
const runs = (count, overrides) => Array.from({ length: count }, () => run(overrides))
const at = (hour, overrides = {}) =>
  run({ created_at: `2026-11-10T${String(hour).padStart(2, '0')}:00:00Z`, ...overrides })

const FIELD = { event: 'event', branch: 'head_branch', head_sha: 'head_sha' }

/** A `listRuns` that filters the fixtures by the query keys, as GitHub does, and records its calls. */
const fakeListRuns = (byWorkflow) => {
  const calls = []
  const listRuns = async (workflow, query) => {
    calls.push([workflow, query])
    return (byWorkflow[workflow] ?? []).filter((r) =>
      Object.entries(query).every(([key, value]) => r[FIELD[key]] === value)
    )
  }
  listRuns.calls = calls
  return listRuns
}

const green = () => ({
  'ci.yml': [run()],
  'gate.yml': [run()],
  'decoder-drift.yml': [run()],
  'weekly.yml': [run({ event: 'workflow_dispatch' })],
})

const MEMORY = 'memory-gates.yml'
const LONG_WINDOW_GROUPS = [22, 24, 26].flatMap((node) =>
  ['4.2.2', '4.3.1'].flatMap((kafka) =>
    ['unseeded', 'seeded'].map((arm) => `${node}, ${kafka}, ${arm}`)
  )
)

/** The latest-attempt jobs of a memory-gates run: a full three-replicate selection unless overridden. */
const memoryJobs = ({ replicates = [1, 2, 3], verdict = 'success', extra = [] } = {}) => [
  { name: 'select', conclusion: 'success' },
  { name: 'share-soak-controls', conclusion: 'success' },
  { name: 'share-soak-verdict', conclusion: 'success' },
  ...LONG_WINDOW_GROUPS.flatMap((group) =>
    replicates.map((r) => ({
      name: `telemetry-long-window (${group}, ${r})`,
      conclusion: 'success',
    }))
  ),
  ...[22, 24, 26].map((node) => ({
    name: `telemetry-long-window (${node}, 4.3.1, warmup-seed, 1)`,
    conclusion: 'success',
  })),
  { name: 'telemetry-long-window-verdict', conclusion: 'success' },
  ...extra,
  { name: 'memory-gates-verdict', conclusion: verdict },
]
const memoryRun = (overrides = {}) => run({ event: 'workflow_dispatch', ...overrides })

/** A `listJobs` over `{ [runId]: jobs }` that records the run ids it is asked for. */
const fakeListJobs = (byRun) => {
  const calls = []
  const listJobs = async (runId) => {
    calls.push(runId)
    return byRun[runId] ?? []
  }
  listJobs.calls = calls
  return listJobs
}

/** `listRuns`/`listJobs` over memory-gates runs, each paired with its jobs (a full set by default). */
const memorySeams = (...entries) => {
  const pairs = entries.map((entry) => (Array.isArray(entry) ? entry : [entry, memoryJobs()]))
  return {
    listRuns: fakeListRuns({ [MEMORY]: pairs.map(([r]) => r) }),
    listJobs: fakeListJobs(Object.fromEntries(pairs.map(([r, jobs]) => [r.id, jobs]))),
  }
}

const checkMemory = (seams) => verifyMemoryEvidence({ sha: SHA, ...seams })

const COVERAGE_ARTIFACT = 'gate-evidence-coverage-frozen'
const GATE_WORKFLOW = 'name: Exit gate\nenv:\n  DEFAULT_KAFKA_VERSION: 4.4.0\n'

/** The coverage measurement a gate run uploads: a pass decided by the thresholds unless overridden. */
const measurement = (overrides = {}) => ({
  commit: SHA,
  testsPassed: true,
  files: {},
  baseCommit: null,
  verdict: { ok: true, decidedBy: 'thresholds', problems: [], thresholdFailures: [], rows: [] },
  ...overrides,
})

/**
 * Runs rule 12 over gate push runs and the measurement of whichever run is asked for.
 * @param {object} [options]
 * @param {object|null} [options.evidence] what every run's artifact holds
 * @param {string} [options.gateWorkflow] text of the tagged gate.yml
 * @param {object[]} [options.gateRuns] gate.yml runs the list holds
 * @returns {Promise<void>} the check, with `readEvidence` recorded on `check.readEvidence`
 */
const checkCoverage = ({
  evidence = measurement(),
  gateWorkflow = GATE_WORKFLOW,
  gateRuns = [run()],
} = {}) => {
  const readEvidence = jest.fn(async () => evidence)
  const check = verifyCoverageEvidence({
    sha: SHA,
    gateWorkflow,
    listRuns: fakeListRuns({ 'gate.yml': gateRuns }),
    readEvidence,
  })
  check.readEvidence = readEvidence
  return check
}

/** A full gate dispatch: green on its first attempt unless overridden. */
const fullGateRun = (overrides = {}) =>
  run({ event: 'workflow_dispatch', display_title: FULL_GATE_TITLE, ...overrides })

/**
 * A `readAttempt` over `{ [runId]: [attempt 1 conclusion, attempt 2 conclusion, …] }` that answers
 * `success` for any attempt not listed and records its calls.
 */
const fakeReadAttempt = (byRun = {}) => {
  const calls = []
  const readAttempt = async (runId, attempt) => {
    calls.push([runId, attempt])
    return { conclusion: byRun[runId]?.[attempt - 1] ?? 'success' }
  }
  readAttempt.calls = calls
  return readAttempt
}

const checkFullGate = (gateRuns, earlier) =>
  verifyFullGate({
    sha: SHA,
    listRuns: fakeListRuns({ 'gate.yml': gateRuns }),
    readAttempt: fakeReadAttempt(earlier),
  })

const CRC_TABLE = Array.from({ length: 256 }, (_, n) => {
  let value = n
  for (let bit = 0; bit < 8; bit++) value = value & 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1
  return value >>> 0
})

/** @param {Buffer} data @returns {number} its CRC-32, as a zip entry records it */
const crc32 = (data) => {
  let value = 0xffffffff
  for (const byte of data) value = CRC_TABLE[(value ^ byte) & 0xff] ^ (value >>> 8)
  return (value ^ 0xffffffff) >>> 0
}

/**
 * A zip that stores each file as is, which is as much of the format as `unzip` needs.
 * @param {Record<string, string>} files text by entry name
 * @returns {Buffer}
 */
const zipOf = (files) => {
  const locals = []
  const directory = []
  let offset = 0
  for (const [name, text] of Object.entries(files)) {
    const entry = Buffer.from(name)
    const data = Buffer.from(text)
    const [crc, size] = [crc32(data), data.length]
    const local = Buffer.alloc(30)
    local.writeUInt32LE(0x04034b50, 0)
    local.writeUInt16LE(10, 4)
    local.writeUInt16LE(0x21, 12)
    local.writeUInt32LE(crc, 14)
    local.writeUInt32LE(size, 18)
    local.writeUInt32LE(size, 22)
    local.writeUInt16LE(entry.length, 26)
    const central = Buffer.alloc(46)
    central.writeUInt32LE(0x02014b50, 0)
    central.writeUInt16LE(10, 4)
    central.writeUInt16LE(10, 6)
    central.writeUInt16LE(0x21, 14)
    central.writeUInt32LE(crc, 16)
    central.writeUInt32LE(size, 20)
    central.writeUInt32LE(size, 24)
    central.writeUInt16LE(entry.length, 28)
    central.writeUInt32LE(offset, 42)
    locals.push(local, entry, data)
    directory.push(central, entry)
    offset += local.length + entry.length + size
  }
  const central = Buffer.concat(directory)
  const end = Buffer.alloc(22)
  end.writeUInt32LE(0x06054b50, 0)
  end.writeUInt16LE(Object.keys(files).length, 8)
  end.writeUInt16LE(Object.keys(files).length, 10)
  end.writeUInt32LE(central.length, 12)
  end.writeUInt32LE(offset, 16)
  return Buffer.concat([...locals, central, end])
}

/** The archive of a gate evidence artifact, laid out as the upload leaves it. */
const evidenceZip = (measure = measurement()) =>
  zipOf({
    'kafkajs/kafkajs/coverage/coverage-ratchet.json': JSON.stringify(measure),
    '_temp/report.json': '{}',
  })

const artifactEntry = (id, overrides = {}) => ({
  id,
  name: COVERAGE_ARTIFACT,
  expired: false,
  archive_download_url: `https://api.github.com/repos/${REPOSITORY}/actions/artifacts/${id}/zip`,
  ...overrides,
})

const verify = (overrides = {}) =>
  verifyRelease({
    tag: TAG,
    sha: SHA,
    packageJson: { version: VERSION },
    changelog: CHANGELOG,
    isOnMaster: () => true,
    listRuns: fakeListRuns(green()),
    ...overrides,
  })

const verifyWith = (byWorkflow, overrides) =>
  verify({ listRuns: fakeListRuns({ ...green(), ...byWorkflow }), ...overrides })

const expectRule = async (promise, rule, text = /./) => {
  const error = await promise.then(
    () => null,
    (e) => e
  )
  expect(error).toBeInstanceOf(ReleaseVerificationError)
  expect(error.message).toMatch(new RegExp(`^rule ${rule}: `))
  expect(error.message).toMatch(text)
}

/** A `fetch` serving `pagesByWorkflow[workflow][page - 1]` as GitHub's run list and recording requests. */
const stubFetch = (pagesByWorkflow, { status = 200, body } = {}) => {
  const requests = []
  const fetch = async (url, init) => {
    const parsed = new URL(String(url))
    requests.push({ url: parsed, init })
    const workflow = parsed.pathname.split('/').at(-2)
    const page = Number(parsed.searchParams.get('page'))
    const list = (pagesByWorkflow[workflow] ?? [])[page - 1] ?? []
    return new Response(JSON.stringify(body ?? { total_count: list.length, workflow_runs: list }), {
      status,
    })
  }
  fetch.requests = requests
  return fetch
}

const listRunsOver = (fetch) => createListRuns({ repository: REPOSITORY, token: TOKEN, fetch })

describe('verifyRelease', () => {
  describe('rule 1: the tag and the version', () => {
    test('rejects a tag that is not v plus the package version', async () => {
      await expectRule(verify({ tag: 'v3.0.0-rc.2' }), 1)
      await expectRule(verify({ tag: VERSION }), 1)
    })

    test.each(['3.0', '3.0.0+build', 'v3.0.0'])(
      'rejects a version that is not X.Y.Z or X.Y.Z-pre: %p',
      async (version) => {
        await expectRule(verify({ tag: `v${version}`, packageJson: { version } }), 1)
      }
    )

    test('rejects a package.json without a version', async () => {
      await expectRule(verify({ tag: 'vundefined', packageJson: {} }), 1)
    })
  })

  describe('rule 2: the tagged commit', () => {
    test('rejects a commit that is not on master', async () => {
      const isOnMaster = jest.fn(() => false)
      await expectRule(verify({ isOnMaster }), 2)
      expect(isOnMaster).toHaveBeenCalledWith(SHA)
    })

    test('reports the first failing rule when several fail', async () => {
      await expectRule(verify({ tag: 'v9.9.9', isOnMaster: () => false, changelog: '' }), 1)
      await expectRule(verify({ isOnMaster: () => false, changelog: '' }), 2)
      await expectRule(verify({ changelog: '' }), 3)
    })
  })

  describe('rule 3: the CHANGELOG heading', () => {
    test('rejects a missing CHANGELOG heading', async () => {
      await expectRule(verify({ changelog: '# Changelog\n\n## Unreleased — 3.0.0\n' }), 3)
    })

    test('does not accept a longer version heading for a shorter version', async () => {
      const changelog = '# Changelog\n\n## 3.0.0-rc.1 — 2026-11-20\n\n## 3.0.0.1\n'
      await expectRule(verify({ tag: 'v3.0.0', packageJson: { version: '3.0.0' }, changelog }), 3)
    })

    test('treats the dots in a version literally', async () => {
      await expectRule(
        verify({ tag: 'v3.0.0', packageJson: { version: '3.0.0' }, changelog: '## 3x0y0\n' }),
        3
      )
    })

    test.each(['### 3.0.0', ' ## 3.0.0', '3.0.0', '# 3.0.0'])(
      'only a level-two heading counts: %p',
      async (heading) => {
        await expectRule(
          verify({ tag: 'v3.0.0', packageJson: { version: '3.0.0' }, changelog: `${heading}\n` }),
          3
        )
      }
    )

    test.each(['## 3.0.0', '## 3.0.0 — 2026-12-01', '## 3.0.0\r'])(
      'accepts the heading %p, with or without a date suffix',
      async (heading) => {
        const changelog = `# Changelog\n${heading}\n`
        await expect(
          verify({ tag: 'v3.0.0', packageJson: { version: '3.0.0' }, changelog })
        ).resolves.toEqual({ version: '3.0.0', distTag: 'latest' })
      }
    )
  })

  describe('rule 4: ci.yml, gate.yml and decoder-drift.yml push runs', () => {
    test.each(['ci.yml', 'gate.yml', 'decoder-drift.yml'])(
      'rejects a missing %s run',
      async (workflow) => {
        await expectRule(
          verifyWith({ [workflow]: [] }),
          4,
          new RegExp(workflow.replace('.', '\\.'))
        )
      }
    )

    test('rejects a release whose newest decoder-drift.yml push run on master is red, whatever a dispatch says', async () => {
      const red = at(11, { conclusion: 'failure' })
      const dispatched = at(12, { event: 'workflow_dispatch' })
      await expectRule(
        verifyWith({ 'decoder-drift.yml': [at(9), red, dispatched] }),
        4,
        new RegExp(`decoder-drift\\.yml run ${red.id} is completed/failure`)
      )
      await expectRule(verifyWith({ 'decoder-drift.yml': [dispatched] }), 4, /decoder-drift\.yml/)
    })

    test('rejects a decoder-drift.yml push run that is green only after a rerun', async () => {
      const rerun = at(11, { run_attempt: 2 })
      await expectRule(
        verifyWith({ 'decoder-drift.yml': [rerun] }),
        4,
        new RegExp(`decoder-drift\\.yml run ${rerun.id} is attempt 2`)
      )
      const reruns = {
        'ci.yml': [at(11, { run_attempt: 2 })],
        'gate.yml': [at(11, { run_attempt: 3 })],
      }
      await expect(verifyWith(reruns)).resolves.toBeDefined()
    })

    test('rejects a dispatch-only success', async () => {
      await expectRule(verifyWith({ 'ci.yml': [run({ event: 'workflow_dispatch' })] }), 4)
      await expectRule(verifyWith({ 'gate.yml': [run({ event: 'pull_request' })] }), 4)
    })

    test('rejects a push run for another SHA', async () => {
      await expectRule(verifyWith({ 'ci.yml': [run({ head_sha: OTHER_SHA })] }), 4)
    })

    test('rejects a push run on another branch', async () => {
      await expectRule(verifyWith({ 'gate.yml': [run({ head_branch: 'p10/int' })] }), 4)
    })

    test.each([
      ['in_progress', null],
      ['queued', null],
    ])('rejects a pending run (%s)', async (status, conclusion) => {
      await expectRule(verifyWith({ 'ci.yml': [run({ status, conclusion })] }), 4)
    })

    test.each(['failure', 'cancelled', 'timed_out', 'skipped', 'neutral'])(
      'rejects a completed run that is %s',
      async (conclusion) => {
        await expectRule(verifyWith({ 'gate.yml': [run({ conclusion })] }), 4)
      }
    )

    test('rejects when the newest run failed even if an older one succeeded', async () => {
      const older = at(9)
      const newer = at(11, { conclusion: 'failure' })
      await expectRule(verifyWith({ 'ci.yml': [older, newer] }), 4)
      await expectRule(verifyWith({ 'ci.yml': [newer, older] }), 4)
    })

    test('picks the newest run by created_at, not by list order', async () => {
      const older = at(9, { conclusion: 'failure' })
      const newer = at(11)
      await expect(verifyWith({ 'gate.yml': [older, newer] })).resolves.toBeDefined()
      await expect(verifyWith({ 'gate.yml': [newer, older] })).resolves.toBeDefined()
    })

    test('breaks a created_at tie by the higher run id', async () => {
      const failed = run({ id: 2, conclusion: 'failure' })
      const passed = run({ id: 1 })
      await expectRule(verifyWith({ 'ci.yml': [passed, failed] }), 4)
      await expect(
        verifyWith({ 'ci.yml': [run({ id: 3, conclusion: 'failure' }), run({ id: 4 })] })
      ).resolves.toBeDefined()
    })

    test('rejects a run whose created_at cannot be read', async () => {
      await expectRule(verifyWith({ 'ci.yml': [run({ created_at: 'soon' })] }), 4, /created_at/)
    })

    test('ignores runs the server returns that do not match the request', async () => {
      const everything = [
        at(9),
        at(12, { head_sha: OTHER_SHA, conclusion: 'failure' }),
        at(12, { event: 'workflow_dispatch', conclusion: 'failure' }),
        at(12, { head_branch: 'p10/int', conclusion: 'failure' }),
      ]
      const listRuns = async (workflow) => (workflow === 'weekly.yml' ? [run()] : everything)
      await expect(verify({ listRuns })).resolves.toBeDefined()
      const onlyForeign = everything.slice(1)
      await expectRule(verify({ listRuns: async () => onlyForeign }), 4)
    })
  })

  describe('rule 5: weekly.yml', () => {
    test('rejects a missing weekly.yml run', async () => {
      await expectRule(verifyWith({ 'weekly.yml': [] }), 5, /weekly\.yml/)
    })

    test('rejects a failed weekly.yml run', async () => {
      await expectRule(verifyWith({ 'weekly.yml': [run({ conclusion: 'failure' })] }), 5)
    })

    test('rejects when weekly.yml has only failed runs', async () => {
      const failed = [at(9, { conclusion: 'failure' }), at(10, { conclusion: 'cancelled' })]
      await expectRule(verifyWith({ 'weekly.yml': failed }), 5)
    })

    test('accepts weekly.yml when any run for the SHA succeeded', async () => {
      const weekly = [at(9), at(11, { conclusion: 'failure' }), at(12, { status: 'in_progress' })]
      await expect(verifyWith({ 'weekly.yml': weekly })).resolves.toBeDefined()
    })

    test('a scheduled run counts when its SHA matches', async () => {
      await expect(
        verifyWith({ 'weekly.yml': [run({ event: 'schedule' })] })
      ).resolves.toBeDefined()
    })

    test('does not count a success for another SHA', async () => {
      const listRuns = async (workflow) =>
        workflow === 'weekly.yml' ? [run({ head_sha: OTHER_SHA })] : [run()]
      await expectRule(verify({ listRuns }), 5)
    })
  })

  test('passes with every run present and returns version and dist-tag', async () => {
    await expect(verify()).resolves.toEqual({ version: VERSION, distTag: 'next' })
    await expect(
      verify({ tag: 'v3.0.0', packageJson: { version: '3.0.0' }, changelog: '## 3.0.0\n' })
    ).resolves.toEqual({ version: '3.0.0', distTag: 'latest' })
  })

  test('asks ci.yml, gate.yml and decoder-drift.yml for push runs on master of the tagged SHA, and weekly.yml for the SHA only', async () => {
    const listRuns = fakeListRuns(green())
    await verify({ listRuns })
    expect(listRuns.calls).toEqual([
      ['ci.yml', { event: 'push', branch: 'master', head_sha: SHA }],
      ['gate.yml', { event: 'push', branch: 'master', head_sha: SHA }],
      ['decoder-drift.yml', { event: 'push', branch: 'master', head_sha: SHA }],
      ['weekly.yml', { head_sha: SHA }],
    ])
  })
})

describe('memory-gates evidence', () => {
  test('rejects a memory run on another SHA', async () => {
    await expectRule(
      checkMemory(memorySeams(memoryRun({ head_sha: OTHER_SHA }))),
      11,
      /no workflow_dispatch run of memory-gates\.yml for commit a{40}/
    )
    await expectRule(checkMemory(memorySeams(memoryRun({ event: 'pull_request' }))), 11)
  })

  test('rejects a partial memory dispatch', async () => {
    const skipped = memoryJobs({ verdict: 'skipped' })
    await expectRule(
      checkMemory(memorySeams([memoryRun(), skipped])),
      11,
      /memory-gates-verdict is skipped/
    )
    const noVerdict = memoryJobs().filter(({ name }) => name !== 'memory-gates-verdict')
    await expectRule(checkMemory(memorySeams([memoryRun(), noVerdict])), 11, /memory-gates-verdict/)
    for (const replicates of [[1], [1, 2], [1, 3], [1, 2, 3, 4]]) {
      await expectRule(
        checkMemory(memorySeams([memoryRun(), memoryJobs({ replicates })])),
        11,
        /replicates/
      )
    }
  })

  test('rejects a failed or cancelled memory run', async () => {
    for (const conclusion of ['failure', 'cancelled']) {
      await expectRule(
        checkMemory(memorySeams(memoryRun({ conclusion }))),
        11,
        new RegExp(`completed/${conclusion}`)
      )
    }
    await expectRule(
      checkMemory(memorySeams(memoryRun({ status: 'in_progress', conclusion: null }))),
      11
    )
    const cancelledJob = memoryJobs({
      extra: [{ name: 'share-peak (22, 4.2.2, enabled)', conclusion: 'cancelled' }],
    })
    await expectRule(
      checkMemory(memorySeams([memoryRun(), cancelledJob])),
      11,
      /share-peak \(22, 4\.2\.2, enabled\) is cancelled/
    )
  })

  test('accepts a full green memory run on the SHA', async () => {
    const green = memoryRun({ created_at: '2026-11-10T08:00:00Z' })
    const partial = memoryRun({ created_at: '2026-11-10T09:00:00Z' })
    const seams = memorySeams(green, [partial, memoryJobs({ verdict: 'failure' })])
    await expect(checkMemory(seams)).resolves.toBeUndefined()
    expect(seams.listRuns.calls).toEqual([[MEMORY, { event: 'workflow_dispatch', head_sha: SHA }]])
    expect(seams.listJobs.calls).toContain(green.id)
  })
})

describe('coverage evidence', () => {
  test('accepts a pass decided by the thresholds on the tagged commit', async () => {
    const check = checkCoverage()
    await expect(check).resolves.toBeUndefined()
    expect(check.readEvidence).toHaveBeenCalledTimes(1)
  })

  test('reads the evidence of the newest gate push run on master for the commit', async () => {
    const older = at(9)
    const newer = at(11)
    const foreign = [
      at(13, { head_sha: OTHER_SHA }),
      at(13, { event: 'workflow_dispatch' }),
      at(13, { head_branch: 'p11/int' }),
    ]
    const check = checkCoverage({ gateRuns: [older, newer, ...foreign] })
    await check
    expect(check.readEvidence).toHaveBeenCalledWith(newer.id)
  })

  test('rejects a commit with no gate push run on master', async () => {
    await expectRule(checkCoverage({ gateRuns: [] }), 12, /no push run of gate\.yml on master/)
    const foreign = [run({ head_sha: OTHER_SHA }), run({ event: 'workflow_dispatch' })]
    await expectRule(checkCoverage({ gateRuns: foreign }), 12, /no push run/)
  })

  test('rejects a pass that the ratchet decided, whatever else holds', async () => {
    const evidence = measurement({
      verdict: { ok: true, decidedBy: 'ratchet', problems: [], thresholdFailures: ['x'], rows: [] },
    })
    await expectRule(checkCoverage({ evidence }), 12, /decided by ratchet/)
  })

  test.each([
    ['a failing verdict', { verdict: { ok: false, decidedBy: 'thresholds', problems: ['x'] } }],
    ['a verdict decided by neither', { verdict: { ok: true, decidedBy: null, problems: [] } }],
    ['no verdict', { verdict: undefined }],
  ])('rejects %s', async (name, overrides) => {
    await expectRule(checkCoverage({ evidence: measurement(overrides) }), 12, /a release needs/)
  })

  test('rejects tests that did not all pass', async () => {
    const evidence = measurement({ testsPassed: false })
    await expectRule(checkCoverage({ evidence }), 12, /tests did not all pass/)
  })

  test('rejects a measurement of another commit', async () => {
    const evidence = measurement({ commit: OTHER_SHA })
    await expectRule(checkCoverage({ evidence }), 12, new RegExp(`measured ${OTHER_SHA}`))
  })

  test('rejects a run with no measurement', async () => {
    await expectRule(
      checkCoverage({ evidence: null }),
      12,
      /holds no gate-evidence-coverage-frozen/
    )
  })

  test('rejects a tagged gate.yml that still sets the ratchet switch, before reading any run', async () => {
    const gateWorkflow = `${GATE_WORKFLOW}  COVERAGE_RATCHET_UNTIL_GREEN: '1'\n`
    const check = checkCoverage({ gateWorkflow })
    await expectRule(check, 12, /COVERAGE_RATCHET_UNTIL_GREEN/)
    expect(check.readEvidence).not.toHaveBeenCalled()
  })

  test('accepts a gate.yml that only mentions the switch in a comment', async () => {
    const gateWorkflow = `${GATE_WORKFLOW}  # COVERAGE_RATCHET_UNTIL_GREEN was removed\n`
    await expect(checkCoverage({ gateWorkflow })).resolves.toBeUndefined()
  })
})

describe('full gate evidence', () => {
  test('accepts a full dispatch on the tagged commit that passed on its first attempt', async () => {
    const listRuns = fakeListRuns({ 'gate.yml': [run(), fullGateRun()] })
    const readAttempt = fakeReadAttempt()
    await expect(verifyFullGate({ sha: SHA, listRuns, readAttempt })).resolves.toBeUndefined()
    expect(listRuns.calls).toEqual([['gate.yml', { event: 'workflow_dispatch', head_sha: SHA }]])
    expect(readAttempt.calls).toEqual([])
  })

  test('rejects a commit with no full dispatch, whatever push, pull request or named-check runs say', async () => {
    await expectRule(checkFullGate([]), 13, /no full gate\.yml dispatch \("Exit gate: full"\)/)
    const others = [
      run(),
      run({ event: 'pull_request', display_title: FULL_GATE_TITLE }),
      fullGateRun({ display_title: 'Exit gate: only unit' }),
      fullGateRun({ display_title: 'Exit gate' }),
      fullGateRun({ head_sha: OTHER_SHA }),
    ]
    await expectRule(checkFullGate(others), 13, new RegExp(`for commit ${SHA}`))
  })

  test.each([
    ['completed', 'cancelled'],
    ['in_progress', null],
  ])('rejects a newest full run that is %s/%s', async (status, conclusion) => {
    const newest = at(12, {
      event: 'workflow_dispatch',
      display_title: FULL_GATE_TITLE,
      status,
      conclusion,
    })
    await expectRule(
      checkFullGate([fullGateRun(), newest]),
      13,
      new RegExp(`run ${newest.id} is ${status}/${conclusion}`)
    )
  })

  test('rejects a full run that went green only after a rerun', async () => {
    const rerun = fullGateRun({ run_attempt: 2 })
    await expectRule(
      checkFullGate([rerun]),
      13,
      new RegExp(`run ${rerun.id} is attempt 2; a rerun does not count`)
    )
  })

  test.each(['failure', 'timed_out'])(
    'a full run that ended %s is a barrier, whether it is the newest or an older one',
    async (conclusion) => {
      const red = at(9, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE, conclusion })
      const later = at(11, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE })
      const message = new RegExp(`run ${red.id} ended ${conclusion} on commit ${SHA}.*new commit`)
      await expectRule(checkFullGate([later, red]), 13, message)
      await expectRule(checkFullGate([red]), 13, message)
      const newest = at(12, {
        event: 'workflow_dispatch',
        display_title: FULL_GATE_TITLE,
        conclusion,
      })
      await expectRule(checkFullGate([later, newest]), 13, new RegExp(`run ${newest.id} ended`))
    }
  )

  test.each(['failure', 'timed_out'])(
    'an earlier attempt that ended %s is a barrier although the run was rerun to green',
    async (conclusion) => {
      const rerun = at(9, {
        event: 'workflow_dispatch',
        display_title: FULL_GATE_TITLE,
        run_attempt: 2,
      })
      const later = at(11, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE })
      const message = new RegExp(
        `run ${rerun.id} ended ${conclusion} in attempt 1 on commit ${SHA}.*new commit`
      )
      await expectRule(checkFullGate([rerun], { [rerun.id]: [conclusion] }), 13, message)
      await expectRule(checkFullGate([later, rerun], { [rerun.id]: [conclusion] }), 13, message)
    }
  )

  test('a cancelled earlier attempt is no barrier, so a rerun green run fails only as a rerun', async () => {
    const rerun = fullGateRun({ run_attempt: 3 })
    const readAttempt = fakeReadAttempt({ [rerun.id]: ['cancelled', 'cancelled'] })
    await expectRule(
      verifyFullGate({
        sha: SHA,
        listRuns: fakeListRuns({ 'gate.yml': [rerun] }),
        readAttempt,
      }),
      13,
      /attempt 3; a rerun does not count/
    )
    expect(readAttempt.calls).toEqual([
      [rerun.id, 1],
      [rerun.id, 2],
    ])
  })

  test('a cancelled or running run before a green one is no barrier, and an unreadable timestamp fails rule 13', async () => {
    const stopped = at(9, {
      event: 'workflow_dispatch',
      display_title: FULL_GATE_TITLE,
      conclusion: 'cancelled',
    })
    const running = at(10, {
      event: 'workflow_dispatch',
      display_title: FULL_GATE_TITLE,
      status: 'in_progress',
      conclusion: null,
    })
    const green = at(11, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE })
    await expect(checkFullGate([green, stopped, running])).resolves.toBeUndefined()
    await expectRule(checkFullGate([fullGateRun({ created_at: 'soon' })]), 13, /created_at/)
  })

  test('a red run of another commit or of named checks is no barrier', async () => {
    const others = [
      fullGateRun({ head_sha: OTHER_SHA, conclusion: 'failure' }),
      fullGateRun({ display_title: 'Exit gate: only unit', conclusion: 'failure' }),
    ]
    await expect(checkFullGate([fullGateRun(), ...others])).resolves.toBeUndefined()
  })
})

describe('createReadCoverageEvidence', () => {
  /** A `fetch` serving the run's artifact list and, for any other path, the archive bytes. */
  const artifactFetch = ({
    artifacts = [artifactEntry(7)],
    archive = evidenceZip(),
    status = 200,
  }) => {
    const requests = []
    const fetch = async (url, init) => {
      const parsed = new URL(String(url))
      requests.push({ url: parsed, init })
      if (parsed.pathname.endsWith('/artifacts')) {
        return new Response(JSON.stringify({ total_count: artifacts.length, artifacts }))
      }
      return new Response(archive, { status })
    }
    fetch.requests = requests
    return fetch
  }
  const readerOver = (fetch) =>
    createReadCoverageEvidence({ repository: REPOSITORY, token: TOKEN, fetch })

  test('reads the measurement from the folder layout the upload leaves', async () => {
    const fetch = artifactFetch({})
    await expect(readerOver(fetch)(42)).resolves.toEqual(measurement())
    const [list, download] = fetch.requests
    expect(list.url.pathname).toBe(`/repos/${REPOSITORY}/actions/runs/42/artifacts`)
    expect(list.url.searchParams.get('name')).toBe(COVERAGE_ARTIFACT)
    expect(download.url.pathname).toBe(`/repos/${REPOSITORY}/actions/artifacts/7/zip`)
    expect(download.init.headers.Authorization).toBe(`Bearer ${TOKEN}`)
  })

  test('downloads the newest unexpired artifact of that name', async () => {
    const artifacts = [
      artifactEntry(6),
      artifactEntry(9, { expired: true }),
      artifactEntry(8, { name: 'gate-evidence-unit' }),
      artifactEntry(5),
    ]
    const fetch = artifactFetch({ artifacts })
    await readerOver(fetch)(42)
    expect(fetch.requests.at(-1).url.pathname).toMatch(/\/artifacts\/6\/zip$/)
  })

  test('reads null when the run has no such artifact or the archive has no measurement', async () => {
    await expect(readerOver(artifactFetch({ artifacts: [] }))(42)).resolves.toBeNull()
    const expired = [artifactEntry(7, { expired: true })]
    await expect(readerOver(artifactFetch({ artifacts: expired }))(42)).resolves.toBeNull()
    const archive = zipOf({ '_temp/report.json': '{}' })
    await expect(readerOver(artifactFetch({ archive }))(42)).resolves.toBeNull()
  })

  test('rejects an archive that cannot be read, holds two measurements or holds text that is not JSON', async () => {
    const reader = (archive) => readerOver(artifactFetch({ archive }))(42)
    await expectRule(reader(Buffer.from('not a zip')), 12, /cannot read/)
    const twice = zipOf({ 'a/coverage-ratchet.json': '{}', 'b/coverage-ratchet.json': '{}' })
    await expectRule(reader(twice), 12, /more than one/)
    await expectRule(reader(zipOf({ 'a/coverage-ratchet.json': 'nope' })), 12, /not JSON/)
  })

  test('refuses a download address outside the GitHub API and sends no token to it', async () => {
    const artifacts = [artifactEntry(7, { archive_download_url: 'https://example.com/7.zip' })]
    const fetch = artifactFetch({ artifacts })
    await expect(readerOver(fetch)(42)).rejects.toThrow(/not served by/)
    expect(fetch.requests).toHaveLength(1)
  })

  test('fails on a download that GitHub refuses, without printing the token', async () => {
    const error = await readerOver(artifactFetch({ status: 404 }))(42).catch((e) => e)
    expect(error).toBeInstanceOf(ReleaseVerificationError)
    expect(error.message).toMatch(/404 downloading gate-evidence-coverage-frozen of run 42/)
    expect(error.message).not.toContain(TOKEN)
  })

  test.each([0, -1, 1.5, '42/../../x'])('rejects the run id %p', async (id) => {
    await expect(readerOver(artifactFetch({}))(id)).rejects.toThrow(ReleaseVerificationError)
  })
})

describe('the OTel package', () => {
  const checkOtel = (overrides = {}) =>
    verifyOtelManifest({
      mainVersion: VERSION,
      otelPackageJson: otelManifest(),
      lookup: fakeLookup(),
      ...overrides,
    })

  test('pre-pack mode checks manifests, versions and the peer range without any tarball', async () => {
    for (const version of ['1.0.0', '0.1.1-rc.0', '0.1.1-alpha.9f', '0.1.1-0a', '0.1.1-x-y']) {
      await expect(checkOtel({ otelPackageJson: otelManifest({ version }) })).resolves.toEqual({
        otelVersion: version,
        publishOtel: false,
      })
    }
    for (const otelPackageJson of [
      otelManifest({ version: undefined }),
      otelManifest({ version: '0.1' }),
      otelManifest({ version: 'v0.1.1' }),
      otelManifest({ version: '0.1.1+build' }),
      otelManifest({ version: '01.1.1' }),
      otelManifest({ version: '0.01.1' }),
      otelManifest({ version: '0.1.1-rc..0' }),
      otelManifest({ version: '0.1.1-01' }),
      otelManifest({ version: '0.1.1-.' }),
      otelManifest({ version: '0.1.1-' }),
      otelManifest({ version: '9007199254740992.0.0' }),
      otelManifest({ name: 'kafkajs-otel' }),
    ]) {
      await expectRule(checkOtel({ otelPackageJson }), 6)
    }
  })

  test('rejects a peer range that excludes the main version', async () => {
    const withPeer = (range) =>
      otelManifest({ peerDependencies: range === undefined ? {} : { [MAIN_NAME]: range } })
    for (const [range, mainVersion] of [
      ['>=3.0.0 <4', '3.0.0-rc.1'],
      ['>=2.0.0 <4', '3.0.0-rc.1'],
      ['>=4.0.0-alpha <4', '4.0.0-beta'],
      ['>=3.0.0-0 <3.0.0-rc.1', '3.0.0-rc.1'],
      [PEER_RANGE, '4.0.0-rc.1'],
      [PEER_RANGE, '4.0.0'],
      [PEER_RANGE, '2.2.4'],
      ['>=3.1', '3.0.0'],
      ['^3.0.0', '3.0.0'],
      ['3.x', '3.0.0'],
      ['>=03.0.0 <4', '3.0.0'],
      ['>=3.0.0-rc..0 <4', '3.0.0'],
      ['>=3.0.0-01 <4', '3.0.0-1'],
      ['', '3.0.0'],
      [undefined, '3.0.0'],
    ]) {
      await expectRule(checkOtel({ mainVersion, otelPackageJson: withPeer(range) }), 7)
    }
    for (const [range, mainVersion] of [
      [PEER_RANGE, '3.0.0-rc.1'],
      [PEER_RANGE, '3.0.0-alpha.9f'],
      [PEER_RANGE, '3.0.0'],
      [PEER_RANGE, '3.9.1'],
      ['<2 || >=3.0.0', '3.0.0'],
      ['=3.0.0-rc.1', '3.0.0-rc.1'],
    ]) {
      const checked = checkOtel({ mainVersion, otelPackageJson: withPeer(range) })
      await expect(checked).resolves.toMatchObject({ otelVersion: OTEL_VERSION })
    }
  })

  test('is published by a final release only when the registry does not hold its version, and never by a pre-release', async () => {
    const requested = []
    const registry = (status) =>
      createRegistry({
        fetch: async (url) => {
          requested.push(String(url))
          return Response.json({ dist: { integrity: 'sha512-any' } }, { status })
        },
      })
    for (const mainVersion of ['3.2.0', '3.2.1']) {
      for (const [status, publishOtel] of [
        [404, true],
        [200, false],
      ]) {
        await expect(checkOtel({ mainVersion, lookup: registry(status) })).resolves.toEqual({
          otelVersion: OTEL_VERSION,
          publishOtel,
        })
      }
    }
    await expect(checkOtel({ mainVersion: '3.2.0', lookup: registry(500) })).rejects.toThrow(/500/)
    expect(requested).toEqual(
      Array(5).fill(
        `https://registry.npmjs.org/@countly%2fopentelemetry-instrumentation-kafkajs/${OTEL_VERSION}`
      )
    )

    for (const [mainVersion, version] of [
      [VERSION, OTEL_VERSION],
      ['3.2.0', '0.2.0-rc.0'],
    ]) {
      const lookup = fakeLookup()
      const otelPackageJson = otelManifest({ version })
      await expect(checkOtel({ mainVersion, otelPackageJson, lookup })).resolves.toEqual({
        otelVersion: version,
        publishOtel: false,
      })
      expect(lookup.calls).toEqual([])
    }
  })
})

describe('distTagOf', () => {
  test.each([
    ['3.0.0-rc.1', 'next'],
    ['3.0.0-alpha.9f', 'next'],
    ['3.0.0', 'latest'],
  ])('gives %s the %s tag', (version, tag) => {
    expect(distTagOf(version)).toBe(tag)
  })

  test.each(['3.0', 'v3.0.0', '3.0.0+build', ''])('rejects %p', (version) => {
    expect(() => distTagOf(version)).toThrow(ReleaseVerificationError)
  })
})

describe('createListRuns', () => {
  const pages = (...lists) => lists

  test('an older green run on page 2 does not mask a newer failing run on page 1', async () => {
    const newestFailed = at(11, { conclusion: 'failure' })
    const fetch = stubFetch({
      'ci.yml': pages([newestFailed, ...runs(99, { conclusion: 'cancelled' })], [at(8)]),
      'gate.yml': pages([run()]),
      'weekly.yml': pages([run()]),
    })
    await expectRule(verify({ listRuns: listRunsOver(fetch) }), 4)
  })

  test('a newer failing run on page 2 is not hidden by an older green run on page 1', async () => {
    const fetch = stubFetch({
      'ci.yml': pages(
        [at(8), ...runs(99, { conclusion: 'cancelled', created_at: '2026-11-01T00:00:00Z' })],
        [at(11, { conclusion: 'failure' })]
      ),
      'gate.yml': pages([run()]),
      'weekly.yml': pages([run()]),
    })
    await expectRule(verify({ listRuns: listRunsOver(fetch) }), 4)
  })

  test('createListRuns finds a qualifying weekly.yml success that is only on page 2', async () => {
    const fetch = stubFetch({
      'ci.yml': pages([run()]),
      'gate.yml': pages([run()]),
      'decoder-drift.yml': pages([run()]),
      'weekly.yml': pages(runs(100, { conclusion: 'failure' }), [run()]),
    })
    await expect(verify({ listRuns: listRunsOver(fetch) })).resolves.toBeDefined()
    expect(fetch.requests.filter(({ url }) => url.pathname.includes('weekly.yml')).length).toBe(2)
  })

  test('createListRuns stops at the first page with fewer than 100 runs', async () => {
    const fetch = stubFetch({ 'ci.yml': pages(runs(100), runs(37), runs(100)) })
    const all = await listRunsOver(fetch)('ci.yml', { head_sha: SHA })
    expect(all).toHaveLength(137)
    expect(fetch.requests.map(({ url }) => url.searchParams.get('page'))).toEqual(['1', '2'])

    const single = stubFetch({ 'ci.yml': pages(runs(3)) })
    await listRunsOver(single)('ci.yml', { head_sha: SHA })
    expect(single.requests).toHaveLength(1)

    const exact = stubFetch({ 'ci.yml': pages(runs(100), []) })
    expect(await listRunsOver(exact)('ci.yml', { head_sha: SHA })).toHaveLength(100)
    expect(exact.requests).toHaveLength(2)
  })

  test('createListRuns throws instead of judging a truncated list when page 10 is still full', async () => {
    const full = Array.from({ length: 10 }, () => runs(100))
    const fetch = stubFetch({ 'ci.yml': full })
    const error = await listRunsOver(fetch)('ci.yml', { head_sha: SHA }).catch((e) => e)
    expect(error).toBeInstanceOf(ReleaseVerificationError)
    expect(error.message).toMatch(/truncated/)
    expect(fetch.requests).toHaveLength(10)
  })

  describe('requests', () => {
    let writes
    const spies = []
    beforeEach(() => {
      writes = []
      for (const method of ['log', 'info', 'warn', 'error', 'debug']) {
        spies.push(jest.spyOn(console, method).mockImplementation((...args) => writes.push(args)))
      }
      spies.push(
        jest.spyOn(process.stdout, 'write').mockImplementation((chunk) => {
          writes.push(chunk)
          return true
        })
      )
    })
    afterEach(() => {
      for (const spy of spies.splice(0)) spy.mockRestore()
    })

    test('createListRuns sends the bearer token and the event, branch, head_sha, per_page and page parameters, and never logs the token', async () => {
      const fetch = stubFetch({ 'ci.yml': pages(runs(1)), 'weekly.yml': pages(runs(1)) })
      const list = listRunsOver(fetch)
      await list('ci.yml', { event: 'push', branch: 'master', head_sha: SHA })
      await list('weekly.yml', { head_sha: SHA })

      const [ci, weekly] = fetch.requests
      expect(ci.url.origin).toBe('https://api.github.com')
      expect(ci.url.pathname).toBe(`/repos/${REPOSITORY}/actions/workflows/ci.yml/runs`)
      expect(Object.fromEntries(ci.url.searchParams)).toEqual({
        event: 'push',
        branch: 'master',
        head_sha: SHA,
        per_page: '100',
        page: '1',
      })
      expect(Object.fromEntries(weekly.url.searchParams)).toEqual({
        head_sha: SHA,
        per_page: '100',
        page: '1',
      })
      expect(ci.init.headers.Authorization).toBe(`Bearer ${TOKEN}`)
      expect(JSON.stringify(writes)).not.toContain(TOKEN)
    })

    test('an unsuccessful answer fails with its status and without the token', async () => {
      const fetch = stubFetch({}, { status: 403, body: { message: 'forbidden' } })
      const error = await listRunsOver(fetch)('ci.yml', { head_sha: SHA }).catch((e) => e)
      expect(error).toBeInstanceOf(ReleaseVerificationError)
      expect(error.message).toMatch(/403/)
      expect(`${error.message}${error.stack}`).not.toContain(TOKEN)
      expect(JSON.stringify(writes)).not.toContain(TOKEN)
    })
  })

  test('an answer without a workflow_runs list fails instead of reading as no runs', async () => {
    const fetch = stubFetch({}, { body: { message: 'unexpected' } })
    await expect(listRunsOver(fetch)('ci.yml', { head_sha: SHA })).rejects.toThrow(
      ReleaseVerificationError
    )
  })

  test.each(['', 'Countly', 'Countly/kafkajs/extra', 'Countly/kafka js', '../x/y'])(
    'rejects the repository name %p',
    (repository) => {
      expect(() => createListRuns({ repository, token: TOKEN, fetch: stubFetch({}) })).toThrow(
        ReleaseVerificationError
      )
    }
  )
})

describe('createListJobs', () => {
  test("createListJobs reads every page of a run's latest-attempt jobs", async () => {
    const all = Array.from({ length: 122 }, (_, i) => ({ name: `job ${i}`, conclusion: 'success' }))
    const requests = []
    const fetch = async (url, init) => {
      const parsed = new URL(String(url))
      requests.push({ url: parsed, init })
      const page = Number(parsed.searchParams.get('page'))
      const jobs = all.slice((page - 1) * 100, page * 100)
      return new Response(JSON.stringify({ total_count: all.length, jobs }), { status: 200 })
    }
    const jobs = await createListJobs({ repository: REPOSITORY, token: TOKEN, fetch })(42)
    expect(jobs).toEqual(all)
    expect(requests).toHaveLength(2)
    expect(requests[0].url.pathname).toBe(`/repos/${REPOSITORY}/actions/runs/42/jobs`)
    expect(Object.fromEntries(requests[1].url.searchParams)).toEqual({
      filter: 'latest',
      per_page: '100',
      page: '2',
    })
    expect(requests[0].init.headers.Authorization).toBe(`Bearer ${TOKEN}`)
    await expect(
      createListJobs({ repository: REPOSITORY, token: TOKEN, fetch })('42/../../x')
    ).rejects.toThrow(ReleaseVerificationError)
  })
})

describe('createReadAttempt', () => {
  test('reads one attempt of a run with the bearer token and rejects bad ids and answers', async () => {
    const requests = []
    const fetch = async (url, init) => {
      requests.push({ url: new URL(String(url)), init })
      return new Response(JSON.stringify({ conclusion: 'failure' }), { status: 200 })
    }
    const readAttempt = createReadAttempt({ repository: REPOSITORY, token: TOKEN, fetch })
    await expect(readAttempt(42, 1)).resolves.toEqual({ conclusion: 'failure' })
    expect(requests[0].url.pathname).toBe(`/repos/${REPOSITORY}/actions/runs/42/attempts/1`)
    expect(requests[0].init.headers.Authorization).toBe(`Bearer ${TOKEN}`)
    await expect(readAttempt('42/../../x', 1)).rejects.toThrow(ReleaseVerificationError)
    await expect(readAttempt(42, 0)).rejects.toThrow(ReleaseVerificationError)
    expect(requests).toHaveLength(1)

    const refused = async () => new Response('{}', { status: 404 })
    await expect(
      createReadAttempt({ repository: REPOSITORY, token: TOKEN, fetch: refused })(42, 1)
    ).rejects.toThrow(/404 reading run 42 attempt 1/)
    expect(() => createReadAttempt({ repository: 'Countly', token: TOKEN, fetch })).toThrow(
      ReleaseVerificationError
    )
  })
})

describe('main', () => {
  const sandboxes = []
  const git = (cwd, ...args) =>
    execFileSync(
      'git',
      [
        '-c',
        'user.name=release-test',
        '-c',
        'user.email=t@example.com',
        '-c',
        'commit.gpgsign=false',
        ...args,
      ],
      { cwd, encoding: 'utf8' }
    ).trim()

  const sandbox = () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'release-verify-'))
    sandboxes.push(dir)
    return dir
  }

  /** A repository whose single release commit is also `origin/master`. */
  const makeRepo = ({
    version = VERSION,
    changelog = CHANGELOG,
    gateWorkflow = GATE_WORKFLOW,
  } = {}) => {
    const dir = sandbox()
    git(dir, 'init', '-q', '-b', 'master')
    fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: MAIN_NAME, version }))
    fs.writeFileSync(path.join(dir, 'CHANGELOG.md'), changelog)
    fs.mkdirSync(path.join(dir, '.github', 'workflows'), { recursive: true })
    fs.writeFileSync(path.join(dir, '.github', 'workflows', 'gate.yml'), gateWorkflow)
    fs.mkdirSync(path.join(dir, 'otel'))
    fs.writeFileSync(path.join(dir, 'otel', 'package.json'), JSON.stringify(otelManifest()))
    git(dir, 'add', '.')
    git(dir, 'commit', '-q', '-m', 'release')
    const sha = git(dir, 'rev-parse', 'HEAD')
    git(dir, 'update-ref', 'refs/remotes/origin/master', sha)
    return { dir, sha }
  }

  const environment = ({ dir, sha }, overrides = {}) => ({
    GITHUB_REF_NAME: TAG,
    GITHUB_SHA: sha,
    GITHUB_REPOSITORY: REPOSITORY,
    GITHUB_TOKEN: TOKEN,
    GITHUB_WORKSPACE: dir,
    GITHUB_OUTPUT: path.join(sandbox(), 'output'),
    ...overrides,
  })

  /**
   * Answers GitHub and the registry: green CI runs for the queried commit, `memory(sha)` as the
   * memory-gates runs (returned unfiltered, as a server might), `jobs` as every run's jobs,
   * `evidence(sha)` as the coverage measurement every gate run holds (null for none) and
   * `fullGate(sha)` as the full gate dispatches beside the gate push run and `attempts(runId, n)`
   * as the conclusion of attempt n of a rerun run. The registry answers `npmStatus` for the main
   * package and `otelStatus` for the OTel package.
   */
  const fakeGitHub = ({
    memory = (sha) => [memoryRun({ head_sha: sha })],
    jobs = memoryJobs(),
    evidence = (sha) => measurement({ commit: sha }),
    fullGate = (sha) => [fullGateRun({ head_sha: sha })],
    attempts = () => 'success',
    tags = [],
    npmStatus = 404,
    otelStatus = 404,
  } = {}) => {
    let tagged
    return async (url) => {
      const parsed = new URL(String(url))
      const respond = (body) => new Response(JSON.stringify(body), { status: 200 })
      if (parsed.origin === 'https://registry.npmjs.org') {
        const isOtel = parsed.pathname.includes('opentelemetry')
        return new Response('', { status: isOtel ? otelStatus : npmStatus })
      }
      const tagMatch = /\/git\/ref\/tags\/(.+)$/.exec(parsed.pathname)
      if (tagMatch) {
        const requested = decodeURIComponent(tagMatch[1])
        const exact = tags.find((name) => name === requested)
        if (exact) return respond({ ref: `refs/tags/${exact}` })
        const prefixed = tags.filter((name) => name.startsWith(requested))
        if (prefixed.length > 0)
          return respond(prefixed.map((name) => ({ ref: `refs/tags/${name}` })))
        return new Response('{}', { status: 404 })
      }
      const attempt = /\/runs\/(\d+)\/attempts\/(\d+)$/.exec(parsed.pathname)
      if (attempt) return respond({ conclusion: attempts(Number(attempt[1]), Number(attempt[2])) })
      if (parsed.pathname.endsWith('/jobs')) return respond({ jobs })
      if (parsed.pathname.endsWith('/artifacts')) {
        return respond({ artifacts: evidence(tagged) ? [artifactEntry(77)] : [] })
      }
      if (parsed.pathname.endsWith('/zip')) return new Response(evidenceZip(evidence(tagged)))
      const sha = parsed.searchParams.get('head_sha')
      tagged = sha
      if (parsed.pathname.includes(`/${MEMORY}/`)) return respond({ workflow_runs: memory(sha) })
      const full = parsed.pathname.includes('/gate.yml/') ? fullGate(sha) : []
      return respond({ workflow_runs: [run({ head_sha: sha }), ...full] })
    }
  }

  let writes
  const spies = []
  beforeEach(() => {
    writes = []
    for (const method of ['log', 'info', 'warn', 'error']) {
      spies.push(jest.spyOn(console, method).mockImplementation((...args) => writes.push(args)))
    }
    spies.push(jest.spyOn(globalThis, 'fetch').mockImplementation(fakeGitHub()))
  })
  afterEach(() => {
    for (const spy of spies.splice(0)) spy.mockRestore()
    for (const dir of sandboxes.splice(0)) fs.rmSync(dir, { recursive: true, force: true })
  })

  test('verifies the checkout and writes the version, dist-tag and commit outputs', async () => {
    const repo = makeRepo()
    const env = environment(repo)
    await main(env)
    expect(fs.readFileSync(env.GITHUB_OUTPUT, 'utf8')).toBe(
      `version=${VERSION}\ndist-tag=next\nsha=${repo.sha}\notel-version=${OTEL_VERSION}\npublish_otel=false\n`
    )
    expect(fs.readdirSync(repo.dir).filter((file) => file.endsWith('.tgz'))).toEqual([])
    expect(JSON.stringify(writes)).not.toContain(TOKEN)
  })

  test('resolves an annotated tag object to the commit it points at', async () => {
    const repo = makeRepo()
    git(repo.dir, 'tag', '-a', '-m', 'release', TAG)
    const tagObject = git(repo.dir, 'rev-parse', TAG)
    expect(tagObject).not.toBe(repo.sha)
    const env = environment(repo, { GITHUB_SHA: tagObject })
    await main(env)
    expect(fs.readFileSync(env.GITHUB_OUTPUT, 'utf8')).toContain(`sha=${repo.sha}\n`)
  })

  test('rejects a tagged commit that is not on origin/master', async () => {
    const repo = makeRepo()
    fs.appendFileSync(path.join(repo.dir, 'CHANGELOG.md'), '\nmore\n')
    git(repo.dir, 'commit', '-q', '-am', 'unmerged')
    const sha = git(repo.dir, 'rev-parse', 'HEAD')
    await expectRule(main(environment({ ...repo, sha })), 2)
  })

  test('fails instead of reading a git error as "not on master" when origin/master is missing', async () => {
    const repo = makeRepo()
    git(repo.dir, 'update-ref', '-d', 'refs/remotes/origin/master')
    const error = await main(environment(repo)).catch((e) => e)
    expect(error).toBeInstanceOf(ReleaseVerificationError)
    expect(error.message).toMatch(/merge-base/)
    expect(error.message).not.toMatch(/^rule 2/)
  })

  test('rejects a checkout that is not at the commit being judged', async () => {
    const repo = makeRepo()
    fs.appendFileSync(path.join(repo.dir, 'CHANGELOG.md'), '\nmore\n')
    git(repo.dir, 'commit', '-q', '-am', 'later')
    await expect(main(environment(repo))).rejects.toThrow(/checkout is at/)
  })

  test.each([
    'GITHUB_REF_NAME',
    'GITHUB_SHA',
    'GITHUB_REPOSITORY',
    'GITHUB_TOKEN',
    'GITHUB_OUTPUT',
  ])('requires %s', async (name) => {
    const repo = makeRepo()
    await expect(main(environment(repo, { [name]: '' }))).rejects.toThrow(name)
  })

  test('rejects a GITHUB_SHA that is not a 40-hex commit id', async () => {
    const repo = makeRepo()
    await expect(main(environment(repo, { GITHUB_SHA: '--all' }))).rejects.toThrow(/GITHUB_SHA/)
  })

  test('without arguments, rejects a tagged commit with no full green memory-gates dispatch and writes nothing', async () => {
    const repo = makeRepo()
    const cases = [
      { memory: () => [] },
      { memory: () => [memoryRun({ head_sha: OTHER_SHA })] },
      { memory: (sha) => [run({ head_sha: sha, event: 'pull_request' })] },
      { memory: (sha) => [memoryRun({ head_sha: sha, conclusion: 'failure' })] },
      { memory: (sha) => [memoryRun({ head_sha: sha, conclusion: 'cancelled' })] },
      { jobs: memoryJobs({ verdict: 'skipped' }) },
      { jobs: memoryJobs({ replicates: [1, 2] }) },
    ]
    for (const github of cases) {
      globalThis.fetch.mockImplementation(fakeGitHub(github))
      const env = environment(repo)
      await expectRule(main(env, []), 11, new RegExp(`commit ${repo.sha}`))
      expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
    }
  })

  test('needs memory evidence on the tagged commit itself, even when an rc tag is named', async () => {
    const repo = makeRepo()
    git(repo.dir, 'tag', TAG)
    fs.writeFileSync(
      path.join(repo.dir, 'package.json'),
      JSON.stringify({ name: MAIN_NAME, version: '3.0.0' })
    )
    fs.writeFileSync(
      path.join(repo.dir, 'CHANGELOG.md'),
      CHANGELOG.replace(`## ${VERSION} — 2026-11-20`, '## 3.0.0 — 2026-11-25')
    )
    git(repo.dir, 'commit', '-q', '-am', 'final')
    const sha = git(repo.dir, 'rev-parse', 'HEAD')
    git(repo.dir, 'update-ref', 'refs/remotes/origin/master', sha)
    const rcOnly = () => [memoryRun({ head_sha: repo.sha })]
    globalThis.fetch.mockImplementation(fakeGitHub({ memory: rcOnly }))
    const env = environment({ ...repo, sha }, { GITHUB_REF_NAME: 'v3.0.0' })
    await expectRule(main(env, ['--reuse-from', TAG]), 11, new RegExp(`commit ${sha}`))
    expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
  })

  test('rejects a tagged commit whose coverage verdict the ratchet decided, and writes nothing', async () => {
    const repo = makeRepo()
    const ratchet = (sha) =>
      measurement({ commit: sha, verdict: { ok: true, decidedBy: 'ratchet', problems: [] } })
    globalThis.fetch.mockImplementation(fakeGitHub({ evidence: ratchet }))
    const env = environment(repo)
    await expectRule(main(env, []), 12, /decided by ratchet/)
    expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
  })

  test('rejects a tagged commit whose gate run holds no coverage measurement', async () => {
    const repo = makeRepo()
    globalThis.fetch.mockImplementation(fakeGitHub({ evidence: () => null }))
    await expectRule(main(environment(repo), []), 12, /holds no gate-evidence-coverage-frozen/)
  })

  test('rejects a tagged gate.yml that still sets the ratchet switch', async () => {
    const repo = makeRepo({ gateWorkflow: `${GATE_WORKFLOW}  COVERAGE_RATCHET_UNTIL_GREEN: '1'\n` })
    const env = environment(repo)
    await expectRule(main(env, []), 12, /COVERAGE_RATCHET_UNTIL_GREEN/)
    expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
  })

  test('rejects a tagged commit with no first-attempt green full gate dispatch, and writes nothing', async () => {
    const repo = makeRepo()
    const rerunGreen = (sha) =>
      at(9, {
        event: 'workflow_dispatch',
        display_title: FULL_GATE_TITLE,
        head_sha: sha,
        run_attempt: 2,
      })
    const cases = [
      { fullGate: () => [] },
      {
        fullGate: (sha) => [fullGateRun({ head_sha: sha, display_title: 'Exit gate: only unit' })],
      },
      { fullGate: (sha) => [fullGateRun({ head_sha: sha, conclusion: 'failure' })] },
      { fullGate: (sha) => [fullGateRun({ head_sha: sha, run_attempt: 2 })] },
      {
        fullGate: (sha) => [
          at(9, {
            event: 'workflow_dispatch',
            display_title: FULL_GATE_TITLE,
            head_sha: sha,
            conclusion: 'failure',
          }),
          at(11, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE, head_sha: sha }),
        ],
      },
      {
        fullGate: (sha) => [
          rerunGreen(sha),
          at(11, { event: 'workflow_dispatch', display_title: FULL_GATE_TITLE, head_sha: sha }),
        ],
        attempts: () => 'failure',
      },
    ]
    for (const github of cases) {
      globalThis.fetch.mockImplementation(fakeGitHub(github))
      const env = environment(repo)
      await expectRule(main(env, []), 13)
      expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
    }
  })

  test('writes nothing when verification fails', async () => {
    const repo = makeRepo({ changelog: '# Changelog\n' })
    const env = environment(repo)
    await expectRule(main(env), 3)
    expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
  })

  describe('workflow_dispatch on master', () => {
    const dispatchEnv = (repo, overrides = {}) =>
      environment(repo, {
        GITHUB_EVENT_NAME: 'workflow_dispatch',
        GITHUB_REF: 'refs/heads/master',
        GITHUB_REF_NAME: 'master',
        ...overrides,
      })

    test('verifies master and derives version and dist-tag from package.json', async () => {
      const repo = makeRepo({
        version: '3.1.0',
        changelog: '# Changelog\n\n## 3.1.0 — 2027-01-10\n',
      })
      for (const [otelStatus, publishOtel] of [
        [404, 'true'],
        [200, 'false'],
      ]) {
        globalThis.fetch.mockImplementation(fakeGitHub({ tags: ['v3.1.0-rc.1'], otelStatus }))
        const env = dispatchEnv(repo)
        await main(env)
        expect(fs.readFileSync(env.GITHUB_OUTPUT, 'utf8')).toBe(
          `version=3.1.0\ndist-tag=latest\nsha=${repo.sha}\notel-version=${OTEL_VERSION}\npublish_otel=${publishOtel}\n`
        )
      }
    })

    test.each(['refs/heads/release/3.1', 'refs/tags/v3.1.0', ''])(
      'rejects workflow_dispatch from non-master ref %p immediately',
      async (ref) => {
        const repo = makeRepo()
        const env = dispatchEnv(repo, { GITHUB_REF: ref })
        await expectRule(main(env), 1, /workflow_dispatch is only allowed on refs\/heads\/master/)
        expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
      }
    )

    test('rejects workflow_dispatch when tag v<version> already exists on GitHub', async () => {
      const repo = makeRepo({
        version: '3.1.0',
        changelog: '# Changelog\n\n## 3.1.0 — 2027-01-10\n',
      })
      globalThis.fetch.mockImplementation(fakeGitHub({ tags: ['v3.1.0'] }))
      const env = dispatchEnv(repo)
      await expectRule(main(env), 1, /tag v3\.1\.0 already exists on GitHub/)
      expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
    })

    test('rejects workflow_dispatch when version already exists on npm', async () => {
      const repo = makeRepo({
        version: '3.1.0',
        changelog: '# Changelog\n\n## 3.1.0 — 2027-01-10\n',
      })
      globalThis.fetch.mockImplementation(fakeGitHub({ npmStatus: 200 }))
      const env = dispatchEnv(repo)
      await expectRule(main(env), 8, /@countly\/kafkajs@3\.1\.0 is already on the registry/)
      expect(globalThis.fetch).toHaveBeenLastCalledWith(
        'https://registry.npmjs.org/@countly%2fkafkajs/3.1.0'
      )
      expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
    })

    test('rejects workflow_dispatch when full gate evidence is missing', async () => {
      const repo = makeRepo({
        version: '3.1.0',
        changelog: '# Changelog\n\n## 3.1.0 — 2027-01-10\n',
      })
      globalThis.fetch.mockImplementation(fakeGitHub({ fullGate: () => [] }))
      const env = dispatchEnv(repo)
      await expectRule(main(env), 13, /no full gate\.yml dispatch/)
      expect(fs.existsSync(env.GITHUB_OUTPUT)).toBe(false)
    })
  })

  test('createTagExists checks exact tag matches and rejects bad statuses', async () => {
    const exact = async () => Response.json({ ref: 'refs/tags/v3.1.0' })
    const prefixOnly = async () => Response.json([{ ref: 'refs/tags/v3.1.0-rc.1' }])
    const missing = async () => new Response('{}', { status: 404 })
    const error = async () => new Response('{}', { status: 500 })
    const opts = (fetch) => ({ repository: REPOSITORY, token: TOKEN, fetch })
    await expect(createTagExists(opts(exact))('v3.1.0')).resolves.toBe(true)
    await expect(createTagExists(opts(prefixOnly))('v3.1.0')).resolves.toBe(false)
    await expect(createTagExists(opts(missing))('v3.1.0')).resolves.toBe(false)
    await expect(createTagExists(opts(error))('v3.1.0')).rejects.toThrow(/500 checking tag/)
  })

  describe('post-pack mode', () => {
    /** Writes a gzip tarball whose package/package.json holds `manifest` and returns its path. */
    const tarball = (file, manifest) => {
      const content = sandbox()
      fs.mkdirSync(path.join(content, 'package'))
      fs.writeFileSync(path.join(content, 'package', 'package.json'), JSON.stringify(manifest))
      const target = path.join(sandbox(), file)
      execFileSync('tar', ['-czf', target, '-C', content, 'package'])
      return target
    }
    const postPack = (repo, { mainManifest, otelManifest: otel, mainSri } = {}) => {
      const mainTgz = tarball('main.tgz', mainManifest ?? { name: MAIN_NAME, version: VERSION })
      const otelTgz = tarball('otel.tgz', otel ?? otelManifest())
      const env = {
        GITHUB_REF_NAME: TAG,
        GITHUB_WORKSPACE: repo.dir,
        MAIN_SRI: mainSri ?? sriOf(fs.readFileSync(mainTgz)),
      }
      return {
        run: (args = [mainTgz, otelTgz]) => main(env, ['--post-pack', ...args]),
        mainTgz,
        otelTgz,
      }
    }

    test('post-pack mode rejects an OTel tarball whose name or version differs from its manifest', async () => {
      const repo = makeRepo()
      await expect(postPack(repo).run()).resolves.toBeUndefined()
      await expectRule(
        postPack(repo, { otelManifest: otelManifest({ version: '0.1.2' }) }).run(),
        9
      )
      await expectRule(
        postPack(repo, { otelManifest: otelManifest({ name: 'other-otel' }) }).run(),
        9
      )
      await expectRule(
        postPack(repo, { mainManifest: { name: MAIN_NAME, version: '3.0.0-rc.2' } }).run(),
        9
      )
      const swapped = postPack(repo)
      await expectRule(swapped.run([swapped.otelTgz, swapped.mainTgz]), 9)
    })

    test("post-pack mode rejects a main tarball whose SRI differs from the pack job's record", async () => {
      const repo = makeRepo()
      await expectRule(postPack(repo, { mainSri: sriOf('a different main tarball') }).run(), 10)
      await expect(postPack(repo, { mainSri: '' }).run()).rejects.toThrow(/MAIN_SRI/)
      const { run, mainTgz, otelTgz } = postPack(repo)
      await expect(run([mainTgz])).rejects.toThrow(/usage/)
      await expect(run([mainTgz, otelTgz, otelTgz])).rejects.toThrow(/usage/)
    })
  })

  test('the command line exits non-zero and names the problem without a stack', () => {
    const result = spawnSync(process.execPath, [path.join(__dirname, '..', 'verify.js')], {
      env: { PATH: process.env.PATH },
      encoding: 'utf8',
    })
    expect(result.status).toBe(1)
    expect(result.stderr).toMatch(/release verification failed: GITHUB_REF_NAME is not set/)
    expect(result.stderr).not.toMatch(/\n\s+at /)
  })
})
