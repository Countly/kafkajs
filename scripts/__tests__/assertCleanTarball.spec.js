const { spawnSync } = require('child_process')
const fs = require('fs')
const os = require('os')
const path = require('path')

const SCRIPT = path.join(__dirname, '..', 'assertCleanTarball.sh')
const LAYOUT = 'src/protocol/requests/describeCluster/layout.json'
const REFERENCE = 'src/protocol/recordBatch/record/v0/decoderEquality.reference.json'
const COMPLETE = [
  'package.json',
  'index.js',
  'src/protocol/requests/describeCluster/index.js',
  'docs/ShareConsumer.md',
  'docs/ClientTelemetry.md',
  'NOTICE',
  'LICENSE-APACHE-2.0',
]
const NOTICE_TEXT = [
  'This product includes software developed at',
  'The Apache Software Foundation (https://www.apache.org/).',
  'ported from AbstractStickyAssignor.java',
  '',
].join('\n')
const LICENSE_TEXT = ['Apache License', 'Version 2.0, January 2004', ''].join('\n')
const CONTENT = { NOTICE: NOTICE_TEXT, 'LICENSE-APACHE-2.0': LICENSE_TEXT }

describe('scripts/assertCleanTarball.sh spec-only JSON', () => {
  let workDir
  let packed = 0

  beforeAll(() => {
    workDir = fs.mkdtempSync(path.join(os.tmpdir(), 'assert-clean-tarball-json-'))
  })

  afterAll(() => {
    fs.rmSync(workDir, { recursive: true, force: true })
  })

  /**
   * Builds a tarball laid out as `npm pack` writes it: file entries under `package/`, no directory entries.
   * @param {string[]} files paths below `package/`
   * @param {Record<string, string>} [overrides] file contents replacing the defaults
   * @returns {string} the tarball's path
   */
  const pack = (files, overrides = {}) => {
    const stage = path.join(workDir, `stage-${++packed}`)
    const contents = { ...CONTENT, ...overrides }
    for (const file of files) {
      const target = path.join(stage, 'package', file)
      fs.mkdirSync(path.dirname(target), { recursive: true })
      fs.writeFileSync(target, contents[file] ?? '{}')
    }

    const tarball = `${stage}.tgz`
    const entries = files.map((file) => `package/${file}`)
    const tar = spawnSync('tar', ['-czf', tarball, '-C', stage, ...entries])
    expect(tar.status).toBe(0)
    return tarball
  }

  /**
   * Runs the guard script on one tarball.
   * @param {string} tarball the tarball's path
   * @returns {import('child_process').SpawnSyncReturns<string>} the finished process
   */
  const run = (tarball) => spawnSync('bash', [SCRIPT, tarball], { encoding: 'utf8' })

  it('fails a tarball containing a layout.json', () => {
    const result = run(pack([...COMPLETE, LAYOUT]))

    expect(result.status).toBe(1)
    expect(result.stdout).toContain(`package/${LAYOUT}`)
    expect(result.stderr).toContain('tarball contains test files')
  })

  it('fails a tarball containing a .reference.json', () => {
    const result = run(pack([...COMPLETE, REFERENCE]))

    expect(result.status).toBe(1)
    expect(result.stdout).toContain(`package/${REFERENCE}`)
    expect(result.stderr).toContain('tarball contains test files')
  })

  it.each([
    'scripts/benchmarks/peers/run.js',
    'benchmarks/run.js',
    'BENCHMARKS.md',
    'docs/Benchmarks.md',
    'docs/assets/benchmarks.svg',
  ])('fails a tarball containing %s', (file) => {
    const result = run(pack([...COMPLETE, file]))

    expect(result.status).toBe(1)
    expect(result.stdout).toContain(`package/${file}`)
    expect(result.stderr).toContain('tarball contains benchmark files')
  })

  it('passes a complete tarball without them', () => {
    const result = run(pack(COMPLETE))

    expect(result.status).toBe(0)
    expect(result.stdout).toBe('')
    expect(result.stderr).toBe('')
  })

  it.each(['NOTICE', 'LICENSE-APACHE-2.0'])('fails a tarball without %s', (missing) => {
    const result = run(pack(COMPLETE.filter((file) => file !== missing)))

    expect(result.status).toBe(1)
    expect(result.stderr).toContain(`tarball is missing ${missing}`)
  })

  it('fails a NOTICE that does not name the ported Kafka file', () => {
    const result = run(
      pack(COMPLETE, { NOTICE: 'The Apache Software Foundation (https://www.apache.org/).\n' })
    )

    expect(result.status).toBe(1)
    expect(result.stderr).toContain('NOTICE does not name the ported Kafka file')
  })

  it('fails a NOTICE without the Apache Software Foundation attribution', () => {
    const result = run(pack(COMPLETE, { NOTICE: 'ported from AbstractStickyAssignor.java\n' }))

    expect(result.status).toBe(1)
    expect(result.stderr).toContain('NOTICE does not carry the Apache Software Foundation')
  })

  it.each([
    ['empty', ''],
    ['another licence', 'MIT License\n\nPermission is hereby granted\n'],
    ['without a version', 'Apache License\n'],
  ])('fails a LICENSE-APACHE-2.0 that is %s', (_, text) => {
    const result = run(pack(COMPLETE, { 'LICENSE-APACHE-2.0': text }))

    expect(result.status).toBe(1)
    expect(result.stderr).toContain('LICENSE-APACHE-2.0 is not the Apache License 2.0 text')
  })
})
