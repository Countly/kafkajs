const { LookupRefusals, REPEAT_LOG_MS, exchangeAuthority } = require('../lookupRefusals')

const MEMBERSHIP = { revision: 1, generation: 4, token: 0 }

describe('Consumer > held heartbeat lookup refusals', () => {
  let now
  let refusals

  beforeEach(() => {
    now = 1000
    refusals = new LookupRefusals({ now: () => now })
  })

  test('logs the first refusal at once, suppresses repeats for 60 seconds and logs the first one after', () => {
    expect(refusals.logs(MEMBERSHIP)).toBe(true)
    now += REPEAT_LOG_MS - 1
    expect(refusals.logs(MEMBERSHIP)).toBe(false)
    now += 1
    expect(refusals.logs(MEMBERSHIP)).toBe(true)
    now += 1
    expect(refusals.logs(MEMBERSHIP)).toBe(false)
  })

  test('an applied heartbeat of the membership ends its log episode, so the next refusal is logged at once', () => {
    refusals.logs(MEMBERSHIP)
    now += 1

    refusals.accept(MEMBERSHIP)

    expect(refusals.logs(MEMBERSHIP)).toBe(true)
  })

  test("an applied heartbeat of another membership ends neither this one's held refusal nor its log episode", () => {
    const refused = new Error('refused')
    refusals.hold(refused, MEMBERSHIP)
    refusals.logs(MEMBERSHIP)
    now += 1

    refusals.accept({ ...MEMBERSHIP, token: 1 })

    expect(refusals.logs(MEMBERSHIP)).toBe(false)
    expect(refusals.claim(MEMBERSHIP)).toBe(refused)
  })

  test('a stop ends the held refusal and the log episode', () => {
    refusals.hold(new Error('refused'), MEMBERSHIP)
    refusals.logs(MEMBERSHIP)
    now += 1

    refusals.clear()

    expect(refusals.pending).toBeNull()
    expect(refusals.logs(MEMBERSHIP)).toBe(true)
  })

  test('a new membership starts its own log episode', () => {
    refusals.logs(MEMBERSHIP)
    now += 1

    expect(refusals.logs({ ...MEMBERSHIP, revision: 2 })).toBe(true)
  })

  test("holds a membership's first refusal only, and hands it over once", () => {
    const first = new Error('first')
    refusals.hold(first, MEMBERSHIP)
    refusals.hold(new Error('second'), MEMBERSHIP)

    expect(refusals.claim({ ...MEMBERSHIP })).toBe(first)
    expect(refusals.claim(MEMBERSHIP)).toBeNull()
  })

  test('a refusal of another membership replaces the one held, and is the one handed over', () => {
    const renewed = { ...MEMBERSHIP, token: 1 }
    refusals.hold(new Error('a'), MEMBERSHIP)
    const b = new Error('b')

    refusals.hold(b, renewed)

    expect(refusals.claim(renewed)).toBe(b)
    expect(refusals.claim(renewed)).toBeNull()
  })

  test.each([
    ['another revision', { revision: 2 }],
    ['another generation', { generation: 5 }],
    ['another ownership identity', { token: 1 }],
  ])('drops a refusal held for %s', (_kind, change) => {
    refusals.hold(new Error('refused'), MEMBERSHIP)

    expect(refusals.claim({ ...MEMBERSHIP, ...change })).toBeNull()
    expect(refusals.pending).toBeNull()
  })

  test.each([
    ['classic', { membershipRevision: 3, generationId: 8 }],
    ['consumer protocol', { membershipRevision: Symbol('membership'), generationId: 5 }],
  ])('names a %s membership by its revision, generation and ownership token', (_kind, state) => {
    const token = Symbol('token')

    expect(exchangeAuthority({ ...state, ownership: { token: () => token } })).toEqual({
      revision: state.membershipRevision,
      generation: state.generationId,
      token,
    })
    expect(exchangeAuthority(state).token).toBeUndefined()
  })
})
