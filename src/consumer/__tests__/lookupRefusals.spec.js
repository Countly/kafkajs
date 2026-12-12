const { LookupRefusals, REPEAT_LOG_MS } = require('../lookupRefusals')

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

  test('an accepted heartbeat ends the log episode, so the next refusal is logged at once', () => {
    refusals.logs(MEMBERSHIP)
    now += 1

    refusals.clear()

    expect(refusals.logs(MEMBERSHIP)).toBe(true)
  })

  test('a new membership starts its own log episode', () => {
    refusals.logs(MEMBERSHIP)
    now += 1

    expect(refusals.logs({ ...MEMBERSHIP, revision: 2 })).toBe(true)
  })

  test('holds the first refusal only, and hands it over once', () => {
    const first = new Error('first')
    refusals.hold(first, MEMBERSHIP)
    refusals.hold(new Error('second'), MEMBERSHIP)

    expect(refusals.claim({ ...MEMBERSHIP })).toBe(first)
    expect(refusals.claim(MEMBERSHIP)).toBeNull()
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

  test('sees each exchange once', () => {
    const refused = new Error('refused')

    expect(refusals.see(refused)).toBe(true)
    expect(refusals.see(refused)).toBe(false)
    expect(refusals.see(new Error('another exchange'))).toBe(true)
  })
})
