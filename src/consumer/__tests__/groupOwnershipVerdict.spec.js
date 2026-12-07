const GroupOwnership = require('../groupOwnership')

describe('Consumer > GroupOwnership refusal verdict', () => {
  const cause = new Error('membership lost')
  const verdict = { source: 'coordinator' }

  test('reads the verdict latched with the current identity by default', () => {
    const ownership = new GroupOwnership()
    ownership.lose(cause, ownership.token(), verdict)

    expect(ownership.refusalVerdict()).toBe(verdict)
  })

  test('is null for a loss latched without a verdict', () => {
    const ownership = new GroupOwnership()
    ownership.lose(cause, ownership.token())

    expect(ownership.refusalVerdict()).toBeNull()
  })

  test('is null for an identity that was not lost while the run is alive', () => {
    const ownership = new GroupOwnership()

    expect(ownership.refusalVerdict(ownership.token())).toBeNull()
    expect(ownership.refusalVerdict(99)).toBeNull()
  })

  test('gives an older identity still held by an operation the verdict of the abandoned run', () => {
    const ownership = new GroupOwnership()
    const held = ownership.token()
    const release = ownership.retain(held)
    ownership.renew()
    ownership.abandon(cause, ownership.token(), verdict)

    expect(ownership.lost(held)).toBe(cause)
    expect(ownership.refusalVerdict(held)).toBe(verdict)
    release()
  })

  test('gives an older held identity no verdict when the abandonment carried none', () => {
    const ownership = new GroupOwnership()
    const held = ownership.token()
    const release = ownership.retain(held)
    ownership.renew()
    ownership.abandon(cause, ownership.token())

    expect(ownership.refusalVerdict(held)).toBeNull()
    release()
  })
})
