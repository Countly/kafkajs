const { spawnSync } = require('child_process')
const fs = require('fs')
const os = require('os')
const path = require('path')

const ROOT = path.join(__dirname, '..', '..', '..')
const RUN = path.join(ROOT, 'scripts/benchmarks/peers/run.js')

describe('Benchmarks > peers', () => {
  let packages

  beforeEach(() => {
    packages = fs.mkdtempSync(path.join(os.tmpdir(), 'peer-packages-'))
    const countly = path.join(packages, 'node_modules/@countly/kafkajs')
    fs.mkdirSync(countly, { recursive: true })
    fs.writeFileSync(path.join(countly, 'package.json'), '{ "version": "9.9.9" }')
    fs.writeFileSync(path.join(countly, 'index.js'), "throw new Error('the client was loaded')")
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
    const { status, stdout, stderr } = run(packages)

    expect(stdout).toBe('countly: @countly/kafkajs 9.9.9\n')
    expect(stderr).toContain('the client was loaded')
    expect(status).toBe(1)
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

  it('a directory inside the repository is refused', () => {
    const { status, stderr } = run(path.join(ROOT, 'scripts/benchmarks/peers'))

    expect(stderr).toContain('--packages must be a directory outside the repository')
    expect(status).toBe(2)
  })
})
