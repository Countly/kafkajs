const fs = require('fs')
const os = require('os')
const path = require('path')
const yaml = require('js-yaml')
const { chooseBaseline, main, BASE_BRANCHES } = require('../decoderBaseline')

const root = path.join(__dirname, '..', '..', '..')
const gateText = fs.readFileSync(path.join(__dirname, '..', 'gate.json'), 'utf8')
const gate = JSON.parse(gateText)
const BASE = 'b'.repeat(40)
const HEAD = 'c'.repeat(40)
const OTHER = 'd'.repeat(40)

/**
 * An `exec` that answers each `git`/`gh` command line from `answers` and records the calls; an
 * Error answer is thrown, and an unknown command fails the test.
 * @param {Object<string, string|Error>} answers output by command line
 * @returns {Function & { calls: string[] }}
 */
const fakeExec = (answers) => {
  const calls = []
  const exec = (file, args) => {
    const line = [file, ...args].join(' ')
    calls.push(line)
    if (!Object.hasOwn(answers, line)) throw new Error(`unexpected command: ${line}`)
    if (answers[line] instanceof Error) throw answers[line]
    return answers[line]
  }
  exec.calls = calls
  return exec
}

describe('scripts > ci > decoderBaseline', () => {
  test('a pull request is compared with the first parent of its merge commit', () => {
    const exec = fakeExec({
      'git rev-parse --verify --quiet HEAD^2': `${OTHER}\n`,
      'git rev-parse HEAD^1': `${BASE}\n`,
    })
    const env = { GITHUB_EVENT_NAME: 'pull_request', BASELINE_INPUT: OTHER }
    expect(chooseBaseline({ role: 'pr', env, exec, gate })).toEqual({ role: 'pr', baseline: BASE })
    expect(exec.calls).toContain('git rev-parse HEAD^1')
  })

  test('a pull request run that is not on a merge commit is refused', () => {
    const exec = fakeExec({ 'git rev-parse --verify --quiet HEAD^2': new Error('exit 1') })
    const env = { GITHUB_EVENT_NAME: 'pull_request' }
    expect(() => chooseBaseline({ role: 'pr', env, exec, gate })).toThrow(/merge commit/)
    expect(exec.calls).not.toContain('git rev-parse HEAD^1')
  })

  test('a dispatch is compared with the merge base of its open pull request base branch', () => {
    const env = {
      GITHUB_EVENT_NAME: 'workflow_dispatch',
      GITHUB_REF_NAME: 'feature',
      GITHUB_REPOSITORY: 'owner/repo',
    }
    const prList =
      'gh pr list --repo owner/repo --head feature --state open --json baseRefName --jq .[0].baseRefName // empty'
    const exec = fakeExec({
      [prList]: 'p11/int\n',
      'git merge-base HEAD origin/p11/int': `${BASE}\n`,
      'git rev-parse HEAD': `${HEAD}\n`,
    })
    expect(chooseBaseline({ role: 'pr', env, exec, gate })).toEqual({ role: 'pr', baseline: BASE })
    expect(exec.calls).toContain('git merge-base HEAD origin/p11/int')
  })

  describe('a dispatch with no pull request to judge', () => {
    const repo = 'owner/repo'
    const prList = (ref) =>
      `gh pr list --repo ${repo} --head ${ref} --state open --json baseRefName --jq .[0].baseRefName // empty`
    const dispatch = (ref) => ({
      GITHUB_EVENT_NAME: 'workflow_dispatch',
      GITHUB_REF_NAME: ref,
      GITHUB_REPOSITORY: repo,
    })

    test('on a branch without an open pull request is refused, not compared with its parent', () => {
      const exec = fakeExec({ [prList('feature')]: '\n' })
      expect(() => chooseBaseline({ role: 'pr', env: dispatch('feature'), exec, gate })).toThrow(
        /feature has no open pull request.*decoder-drift workflow/
      )
      expect(exec.calls).toEqual([prList('feature')])
    })

    test.each(BASE_BRANCHES)('on the base branch %s is refused before any lookup', (branch) => {
      const exec = fakeExec({})
      expect(() => chooseBaseline({ role: 'pr', env: dispatch(branch), exec, gate })).toThrow(
        new RegExp(`${branch} is a base branch.*decoder-drift workflow`)
      )
      expect(exec.calls).toEqual([])
    })

    test('whose pull request holds no commit beyond its base is refused', () => {
      const exec = fakeExec({
        [prList('feature')]: 'p11/int\n',
        'git merge-base HEAD origin/p11/int': `${HEAD}\n`,
        'git rev-parse HEAD': `${HEAD}\n`,
      })
      expect(() => chooseBaseline({ role: 'pr', env: dispatch('feature'), exec, gate })).toThrow(
        /no commit beyond origin\/p11\/int/
      )
    })

    test('the refused base branches are the push branches of the drift workflow', () => {
      const workflow = yaml.load(
        fs.readFileSync(path.join(root, '.github', 'workflows', 'decoder-drift.yml'), 'utf8')
      )
      expect(BASE_BRANCHES).toEqual(workflow.on.push.branches)
    })
  })

  test('a push has no pull request base', () => {
    const exec = fakeExec({})
    const env = { GITHUB_EVENT_NAME: 'push' }
    expect(() => chooseBaseline({ role: 'pr', env, exec, gate })).toThrow(
      'a push run has no pull request base'
    )
    expect(exec.calls).toEqual([])
  })

  test('the release-drift role uses the release baseline unless a dispatch names a 40-hex commit', () => {
    const exec = fakeExec({})
    const choose = (env) => chooseBaseline({ role: 'release-drift', env, exec, gate })
    for (const event of ['push', 'workflow_dispatch'])
      expect(choose({ GITHUB_EVENT_NAME: event, BASELINE_INPUT: '' })).toEqual({
        role: 'release-drift',
        baseline: gate.decoderReleaseBaseline,
      })
    expect(choose({ GITHUB_EVENT_NAME: 'workflow_dispatch', BASELINE_INPUT: BASE })).toEqual({
      role: 'release-drift',
      baseline: BASE,
    })
    for (const input of ['fecc6d97', BASE.toUpperCase(), `${BASE} `])
      expect(() =>
        choose({ GITHUB_EVENT_NAME: 'workflow_dispatch', BASELINE_INPUT: input })
      ).toThrow(/is not a 40-hex commit/)
    expect(() => chooseBaseline({ role: 'release-drift', env: {}, exec, gate: {} })).toThrow(
      /is not a 40-hex commit/
    )
    expect(exec.calls).toEqual([])
  })

  test('an unknown role is refused', () => {
    const env = { GITHUB_EVENT_NAME: 'pull_request' }
    for (const role of [undefined, 'drift', 'release'])
      expect(() => chooseBaseline({ role, env, exec: fakeExec({}), gate })).toThrow(
        /role must be pr or release-drift/
      )
  })

  test('the release baseline is one 40-hex commit kept only in gate.json', () => {
    const sha = gate.decoderReleaseBaseline
    expect(sha).toMatch(/^[0-9a-f]{40}$/)
    expect(gateText.split(sha)).toHaveLength(2)
    const workflows = path.join(root, '.github', 'workflows')
    for (const file of fs.readdirSync(workflows))
      expect([file, fs.readFileSync(path.join(workflows, file), 'utf8').includes(sha)]).toEqual([
        file,
        false,
      ])
    const decoder = gate.checks.find(({ id }) => id === 'decoder-count-performance')
    expect(decoder.command).toContain('--role "$DECODER_ROLE" --baseline "$DECODER_BASELINE"')
  })

  test('main exports the role and the baseline for the later steps', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decoder-baseline-'))
    const log = jest.spyOn(console, 'log').mockImplementation(() => {})
    try {
      const file = path.join(dir, 'env')
      fs.writeFileSync(file, 'EARLIER=1\n')
      main('release-drift', { GITHUB_EVENT_NAME: 'push', GITHUB_ENV: file })
      expect(fs.readFileSync(file, 'utf8')).toBe(
        `EARLIER=1\nDECODER_ROLE=release-drift\nDECODER_BASELINE=${gate.decoderReleaseBaseline}\n`
      )
      expect(log).toHaveBeenCalledWith(
        `decoder rows: role release-drift, baseline ${gate.decoderReleaseBaseline}`
      )
    } finally {
      log.mockRestore()
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })
})
