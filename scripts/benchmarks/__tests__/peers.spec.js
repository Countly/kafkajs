const { spawnSync } = require('child_process')
const fs = require('fs')
const os = require('os')
const path = require('path')

const ROOT = path.join(__dirname, '..', '..', '..')
const PEERS = path.join(ROOT, 'scripts/benchmarks/peers')
const RUN = path.join(PEERS, 'run.js')
const { resultLine } = require('../peers/resultLine')

/** A client whose admin does nothing, so a run gets as far as the unreachable load generator. */
const CLIENT = `
const done = async () => {}
const admin = { connect: done, createTopics: done, deleteTopics: done, disconnect: done }
exports.logLevel = {}
exports.Kafka = class {
  admin() {
    return admin
  }
}
`

describe('Benchmarks > peers', () => {
  let packages

  beforeEach(() => {
    packages = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'peer-packages-')))
    const countly = path.join(packages, 'node_modules/@countly/kafkajs')
    fs.mkdirSync(countly, { recursive: true })
    fs.writeFileSync(path.join(countly, 'package.json'), '{ "version": "9.9.9" }')
    fs.writeFileSync(path.join(countly, 'index.js'), CLIENT)
  })

  afterEach(() => {
    fs.rmSync(packages, { recursive: true, force: true })
  })

  const run = (directory, ...args) => {
    const target = ['--broker', 'localhost:1', '--generator', 'localhost:1']
    const all = [RUN, '--packages', directory, ...target, '--workload', 'small-records', ...args]
    return spawnSync(process.execPath, all, { cwd: packages, encoding: 'utf8' })
  }

  it('the default needs no other client', () => {
    const { status, stdout } = run(packages, '--quick')
    const lines = fs.readFileSync(path.join(packages, 'results.jsonl'), 'utf8').trim().split('\n')

    expect(stdout).toContain('countly: @countly/kafkajs 9.9.9\n')
    expect(lines.map((line) => JSON.parse(line))).toEqual([
      expect.objectContaining({
        client: 'countly',
        version: '9.9.9',
        error: expect.stringContaining('ECONNREFUSED'),
      }),
    ])
    expect(status).toBe(1)
  }, 30000)

  it('a successful run has the version where earlier lines have it, and keeps its Node.js version', () => {
    const result = { records: 1, environment: { node: '26.15.1', cpu: 'a cpu' } }

    expect(JSON.parse(resultLine({ client: 'countly', version: '9.9.9' }, { result }))).toEqual({
      client: 'countly',
      version: '9.9.9',
      result: { records: 1, environment: { node: '26.15.1', cpu: 'a cpu', client: '9.9.9' } },
    })
  })

  it('a selected client that is not installed is refused with its install command', () => {
    const { status, stdout, stderr } = run(packages, '--clients', 'countly,platformatic')

    expect(stderr).toContain(
      `npm install --prefix '${packages}' --save-exact @platformatic/kafka@latest\n`
    )
    expect(stderr).not.toContain('confluentinc')
    expect(stdout).toBe('')
    expect(status).toBe(2)
  })

  it('a directory inside the repository is refused, also through a symbolic link', () => {
    const link = path.join(packages, 'link')
    fs.symlinkSync(PEERS, link)

    for (const directory of [PEERS, link]) {
      const { status, stderr } = run(directory)

      expect(stderr).toContain('--packages must be a directory outside the repository')
      expect(status).toBe(2)
    }
  })

  it.each(['missing', 'a-file'])('a path that is no directory is refused: %s', (name) => {
    fs.writeFileSync(path.join(packages, 'a-file'), '')
    const { status, stderr } = run(path.join(packages, name))

    expect(stderr).toContain('--packages is not an existing directory')
    expect(status).toBe(2)
  })
})
