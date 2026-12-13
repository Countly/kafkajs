const { spawnSync } = require('node:child_process')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const yaml = require('js-yaml')

const root = path.join(__dirname, '..', '..', '..')
const workflow = yaml.load(fs.readFileSync(path.join(root, '.github/workflows/ci.yml'), 'utf8'))
const steps = workflow.jobs.pack.steps
const pack = steps.find((step) => step.id === 'pack')
const check = steps.find((step) => step.name === 'Check candidate files exist')
const upload = steps.find((step) => step.name === 'Upload checked candidate')
const expr = (value) => `\${{ ${value} }}`
const dirs = []

afterEach(() => {
  for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true })
})

const runPack = (version, fail = '') => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'candidate-workflow-'))
  dirs.push(dir)
  for (const name of ['bin', 'scripts', 'otel', 'temp']) fs.mkdirSync(path.join(dir, name))
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version }))
  const writeScript = (file, body) =>
    fs.writeFileSync(path.join(dir, file), `#!/bin/bash\n${body}\n`, { mode: 0o755 })
  writeScript(
    'bin/npm',
    'if [[ "$PWD" = */otel ]]; then file=otel.tgz; else file=main.tgz; fi\necho archive > "$4/$file"\necho "$file"'
  )
  writeScript('bin/git', 'echo abc123')
  for (const name of ['packSmoke', 'assertCleanOtelTarball', 'otelPackSmoke']) {
    writeScript(`scripts/${name}.sh`, name === fail ? 'exit 1' : 'exit 0')
  }
  writeScript('scripts/sri.sh', 'echo "sha512-$(basename "$1")"')
  const output = path.join(dir, 'output')
  fs.writeFileSync(output, '')
  const result = spawnSync('bash', ['-c', pack.run], {
    cwd: dir,
    encoding: 'utf8',
    env: {
      ...process.env,
      PATH: `${path.join(dir, 'bin')}${path.delimiter}${process.env.PATH}`,
      RUNNER_TEMP: path.join(dir, 'temp'),
      GITHUB_OUTPUT: output,
      GITHUB_SHA: fail === 'checkout' ? 'def456' : 'abc123',
    },
  })
  return { dir, result, output: fs.readFileSync(output, 'utf8') }
}

describe('CI candidate artifact', () => {
  test('uploads only the checked main archive and receipt after successful checks', () => {
    expect(workflow.permissions).toEqual({ contents: 'read' })
    expect(workflow.jobs.pack.permissions).toBeUndefined()
    expect(steps.indexOf(pack)).toBeLessThan(steps.indexOf(check))
    expect(steps.indexOf(check)).toBeLessThan(steps.indexOf(upload))
    expect(check.if).toBe("steps.pack.outputs.candidate == 'true'")
    expect(upload.if).toBe(check.if)
    expect(check.run).toBe('test -s "$MAIN" && test -s "$RECEIPT"')
    expect(check.env).toEqual({
      MAIN: expr('steps.pack.outputs.main'),
      RECEIPT: expr('steps.pack.outputs.receipt'),
    })
    expect(upload.uses).toBe('actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9')
    expect(upload.with).toEqual({
      name: 'release-candidate',
      path: `${expr('steps.pack.outputs.main')}\n${expr('steps.pack.outputs.receipt')}\n`,
      'if-no-files-found': 'error',
    })
    expect(steps.filter((step) => step.uses?.startsWith('actions/upload-artifact@'))).toHaveLength(
      1
    )
    expect(pack.run.match(/npm pack/g) || []).toHaveLength(2)
    expect(pack.run).toContain('./scripts/packSmoke.sh "$main"')
    expect(pack.run).toContain('./scripts/otelPackSmoke.sh "$otel" "$main"')
    expect(pack.run).toContain('main_sri="$(./scripts/sri.sh "$main")"')
  })

  test('records the checked main archive, integrity and checkout commit for a candidate', () => {
    const { dir, result, output } = runPack('3.0.0-rc.0')
    expect(result.status).toBe(0)
    const tarballs = path.join(dir, 'temp', 'tarballs')
    expect(output).toBe(
      `main=${tarballs}/main.tgz\nreceipt=${tarballs}/integrity.txt\ncandidate=true\n`
    )
    expect(fs.readFileSync(path.join(tarballs, 'integrity.txt'), 'utf8')).toBe(
      'archive: main.tgz\nsri: sha512-main.tgz\ncommit: abc123\n'
    )
  })

  test.each(['3.0.0', '3.0.0-beta.1', '3.0.0-rc.1.extra'])(
    'does not select noncandidate version %s',
    (version) => {
      const { result, output } = runPack(version)
      expect(result.status).toBe(0)
      expect(output).toBe('')
    }
  )

  test.each(['packSmoke', 'assertCleanOtelTarball', 'otelPackSmoke', 'checkout'])(
    'does not select a candidate when %s fails',
    (failure) => {
      const { result, output } = runPack('3.0.0-rc.0', failure)
      expect(result.status).not.toBe(0)
      expect(output).toBe('')
    }
  )
})
