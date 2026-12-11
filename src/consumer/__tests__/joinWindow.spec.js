const { KafkaJSCommitFailedError } = require('../../errors')
const ConsumerGroup = require('../consumerGroup')
const Runner = require('../runner')
const JoinWindow = require('../joinWindow')
const { JoinWindowDeferral } = JoinWindow
const { COOPERATIVE, EAGER } = require('../groupProtocol/interface')
const { stampOffsetCommit } = require('../rebalanceErrorContract')
const { createErrorFromCode } = require('../../protocol/error')
const Generation = require('../../producer/generation')
const { newLogger } = require('testHelpers')

/** Lets queued promise continuations run. */
const settle = async () => {
  for (let turn = 0; turn < 10; turn++) await Promise.resolve()
}

/** A round whose bounded wait runs the work as it is. */
const ROUND = Object.freeze({ wait: (work) => work() })

/** @returns {boolean|Error} what `admit(origin)` did: admitted, or its refusal */
const admission = (window, origin) => {
  try {
    window.admit(origin)?.()
    return true
  } catch (error) {
    return error
  }
}

describe('JoinWindow', () => {
  const phases = {
    idle: () => new JoinWindow(),
    open: () => {
      const window = new JoinWindow()
      window.begin()
      return window
    },
    released: () => {
      const window = new JoinWindow()
      window.begin()
      window.release([])
      return window
    },
    ended: () => {
      const window = new JoinWindow()
      window.begin()
      window.release([])
      window.end({ applied: true })
      return window
    },
  }

  it.each([
    ['idle', { round: true, user: true, loop: true, auto: true }],
    ['open', { round: true, user: false, loop: false, auto: false }],
    ['released', { round: true, user: true, loop: false, auto: false }],
    ['ended', { round: true, user: true, loop: true, auto: true }],
  ])('admits, when %s, only the origins it lets reach the coordinator', (phase, expected) => {
    const window = phases[phase]()
    const admitted = Object.fromEntries(
      Object.keys(expected).map((origin) => [origin, admission(window, origin) === true])
    )
    expect(admitted).toEqual(expected)
  })

  it('refuses unsent with a JoinWindowDeferral, by default as loop work', () => {
    const window = phases.open()
    expect(admission(window)).toBeInstanceOf(JoinWindowDeferral)
    expect(window.inFlight).toBe(0)
  })

  it('owes one flush for any number of refused automatic commits, run only when the round applied', async () => {
    const flush = jest.fn(async () => {})
    const window = new JoinWindow({ flush })
    window.begin()
    admission(window, 'auto')
    admission(window, 'auto')
    admission(window, 'loop')
    window.release([])
    admission(window, 'auto')
    expect(flush).not.toHaveBeenCalled()
    await window.end({ applied: true })

    window.begin()
    admission(window, 'auto')
    await window.end({ applied: false })
    window.begin()
    admission(window, 'loop')
    admission(window, 'user')
    await window.end({ applied: true })

    expect(flush).toHaveBeenCalledTimes(1)
  })

  it('drains the requests admitted before it opened, and only those', async () => {
    const window = new JoinWindow()
    const first = window.admit('user')
    const second = window.admit('loop')
    window.admit('round')
    window.begin()
    let drained = false
    const drain = window.drain().then(() => {
      drained = true
    })

    first()
    first()
    await settle()
    expect({ drained, inFlight: window.inFlight }).toEqual({ drained: false, inFlight: 1 })
    second()
    await drain
    expect(window.drains.size).toBe(0)
    await expect(window.drain()).resolves.toBeUndefined()
  })

  it('gives up draining after its timeout, so a stuck coordinator delays the round only that long', async () => {
    jest.useFakeTimers()
    try {
      const window = new JoinWindow({ drainTimeout: 500 })
      window.admit('user')
      window.begin()
      let drained = false
      window.drain().then(() => {
        drained = true
      })

      jest.advanceTimersByTime(499)
      await settle()
      expect(drained).toBe(false)
      jest.advanceTimersByTime(1)
      await settle()
      expect({ drained, drains: window.drains.size }).toEqual({ drained: true, drains: 0 })
    } finally {
      jest.useRealTimers()
    }
  })

  it('lets release waits go in call order once the round knows its assignment, and end waits at the end', async () => {
    const window = phases.open()
    const order = []
    const atEnd = window.wait({ until: 'end' }).then(() => order.push('end'))
    const first = window.wait().then(() => order.push('first'))
    const second = window.wait({ until: 'release' }).then(() => order.push('second'))

    window.release([])
    await Promise.all([first, second])
    await settle()
    expect(order).toEqual(['first', 'second'])
    window.end({ applied: true })
    await atEnd

    expect(order).toEqual(['first', 'second', 'end'])
    expect(window.waiters.size).toBe(0)
  })

  it('rejects a held wait as soon as the round revokes a partition it refuses, and a later one at once', async () => {
    const window = phases.open()
    const refusal = new Error('revoked')
    const refuse = (revoked) => (revoked.has('t|2') ? refusal : null)
    const refused = window.wait({ until: 'end', refuse })
    const kept = window.wait({ until: 'end', refuse: (revoked) => revoked.has('t|0') && refusal })

    window.release([{ topic: 't', partitions: [2] }])

    await expect(refused).rejects.toBe(refusal)
    await expect(window.wait({ until: 'end', refuse })).rejects.toBe(refusal)
    window.end({ applied: true })
    await expect(kept).resolves.toEqual({ applied: true })
  })

  it("ends a held wait when the caller's fence closes", async () => {
    const window = phases.open()
    const fence = new Generation()
    const closed = new Error('deadline')
    const held = window.wait({ fence })

    fence.close(closed)

    await expect(held).rejects.toBe(closed)
    expect(window.waiters.size).toBe(0)
  })

  it('sends a user request again after the next release when a window opened before its write', async () => {
    const window = new JoinWindow()
    const send = jest.fn(async () => {
      window.admit('user')?.()
      return 'sent'
    })
    const sent = window.whenReleased(send)
    window.begin()
    await settle()
    expect(send).toHaveBeenCalledTimes(1)

    window.release([])

    await expect(sent).resolves.toBe('sent')
    expect(send).toHaveBeenCalledTimes(2)
  })

  it('runs an adoption at the renewal with the revoked partitions, or at once after it', () => {
    const window = phases.open()
    window.release([{ topic: 't', partitions: [2] }])
    const early = jest.fn()
    const late = jest.fn()

    window.adopt(early)
    expect(early).not.toHaveBeenCalled()
    window.renewed()
    window.adopt(late)

    expect(early).toHaveBeenCalledWith(new Set(['t|2']))
    expect(late).toHaveBeenCalledWith(new Set(['t|2']))
  })

  it('refuses held and later waits once stopped while a round holds them, until a new run resumes it', async () => {
    const window = phases.open()
    const stopping = new Error('stopping')
    const held = window.wait()

    window.stop(stopping)

    await expect(held).rejects.toBe(stopping)
    await expect(window.wait()).rejects.toBe(stopping)
    window.end({ applied: false })
    await expect(window.wait()).resolves.toEqual({ applied: true })
    window.resume()
    window.begin()
    const next = window.wait()
    window.release([])
    await expect(next).resolves.toEqual({ applied: true })
  })

  it('does nothing once ended', () => {
    const window = new JoinWindow()
    expect(window.end({ applied: true })).toBeNull()
    window.release([{ topic: 't', partitions: [0] }])
    expect({ phase: window.phase, waiters: window.waiters.size }).toEqual({
      phase: 'idle',
      waiters: 0,
    })
  })
})

describe('ConsumerGroup > the join window gate', () => {
  /** A group over a recording offset manager; only the window and its routing are real. */
  const groupOf = ({ kind = 'classic', protocol = COOPERATIVE } = {}) => {
    const group = Object.create(ConsumerGroup.prototype)
    const offsetManager = {
      commitOffsets: jest.fn(async () => {}),
      commitOffsetsIfNecessary: jest.fn(async () => {}),
      useMembership: jest.fn(),
    }
    Object.assign(group, {
      groupId: 'gate-group',
      groupMembership: { kind, rebalanceProtocol: () => protocol, generationId: 7, memberId: 'm' },
      joinWindow: new JoinWindow({ flush: () => group.flushHeldCommits() }),
      offsetManager,
      rebalanceCoordinator: null,
      logger: newLogger(),
    })
    return { group, offsetManager }
  }

  const topicsOf = (manager) => manager.commitOffsets.mock.calls.map(([o]) => o.topics[0].topic)

  it.each([
    ['the consumer protocol (KIP-848)', { kind: 'consumer' }],
    ['eager rebalancing', { protocol: EAGER }],
  ])('opens no window under %s, so its commits are sent as before', async (_, options) => {
    const { group, offsetManager } = groupOf(options)

    await group.beginJoinWindow(ROUND)
    await group.commitOffsets({}, { auto: true })
    await group.commitOffsets({ topics: [] }, {})

    expect(group.joinWindow.active).toBe(false)
    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(2)
  })

  it('waits before the JoinGroup for the requests admitted before the window opened', async () => {
    const { group } = groupOf()
    const leave = group.joinWindow.admit('user')
    let begun = false
    const begin = group.beginJoinWindow(ROUND).then(() => {
      begun = true
    })

    await settle()
    expect({ begun, phase: group.joinWindow.phase }).toEqual({ begun: false, phase: 'open' })
    leave()
    await begin
    expect(begun).toBe(true)
  })

  it("passes automatic commits and a rebalance callback's commits on at once, for the coordinator gate to judge", async () => {
    const { group, offsetManager } = groupOf()
    await group.beginJoinWindow(ROUND)

    await group.commitOffsets({}, { auto: true })
    await group.commitOffsetsIfNecessary({ auto: true })
    await group.commitOffsets({ topics: [] }, { origin: 'round' })

    expect(offsetManager.commitOffsets.mock.calls.map(([, options]) => options)).toEqual([
      { auto: true },
      { origin: 'round' },
    ])
    expect(offsetManager.commitOffsetsIfNecessary).toHaveBeenCalledWith({ auto: true })
  })

  it('flushes once after the round applied when the gate refused an automatic commit, and never after a failed round', async () => {
    const { group, offsetManager } = groupOf()
    await group.beginJoinWindow(ROUND)
    admission(group.joinWindow, 'auto')
    group.releaseHeldCommits([])
    admission(group.joinWindow, 'auto')

    await group.endJoinWindow({ applied: true })
    await group.beginJoinWindow(ROUND)
    admission(group.joinWindow, 'auto')
    await group.endJoinWindow({ applied: false, error: new Error('round failed') })

    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(1)
    expect(offsetManager.commitOffsets).toHaveBeenCalledWith(
      {},
      expect.objectContaining({ auto: true })
    )
  })

  it('holds user commits until the round knows its assignment, then sends them in call order under the joined generation', async () => {
    const { group, offsetManager } = groupOf()
    await group.beginJoinWindow(ROUND)
    const onRenewed = jest.fn()
    const first = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, { onRenewed })
    const second = group.commitOffsetsIfNecessary({})
    const third = group.commitOffsets({ topics: [{ topic: 'b', partitions: [] }] }, {})
    await settle()
    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()

    group.releaseHeldCommits([])
    await Promise.all([first, second, third])
    expect(onRenewed).not.toHaveBeenCalled()
    group.joinWindow.renewed()

    expect(offsetManager.useMembership).toHaveBeenCalledWith({ generationId: 7, memberId: 'm' })
    expect(topicsOf(offsetManager)).toEqual(['a', 'b'])
    expect(offsetManager.commitOffsetsIfNecessary).toHaveBeenCalledWith({ origin: 'user' })
    expect(offsetManager.commitOffsets.mock.calls[0][1]).toMatchObject({ origin: 'user' })
    expect(onRenewed).toHaveBeenCalledTimes(1)
  })

  it('lets a held commit go before anything the round waits for, and refuses one naming a revoked partition', async () => {
    const { group, offsetManager } = groupOf()
    await group.beginJoinWindow(ROUND)
    const refusal = new KafkaJSCommitFailedError('outlived', { reason: 'stale-assignment' })
    const refuseHeld = (revoked) => (revoked.has('b|3') ? refusal : null)
    const kept = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, {})
    const revoked = group.commitOffsets(
      { topics: [{ topic: 'b', partitions: [] }] },
      { refuseHeld }
    )

    group.releaseHeldCommits([{ topic: 'b', partitions: [3] }])
    await kept
    await expect(revoked).rejects.toBe(refusal)

    expect(topicsOf(offsetManager)).toEqual(['a'])
    expect(group.joinWindow.active).toBe(true)
  })

  it('sends a user commit again after the next release when the gate refused it unsent', async () => {
    const { group, offsetManager } = groupOf()
    offsetManager.commitOffsets.mockImplementationOnce(async () => {
      throw new JoinWindowDeferral()
    })
    const commit = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, {})
    await group.beginJoinWindow(ROUND)
    await settle()
    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(1)

    group.releaseHeldCommits([])
    await commit

    expect(topicsOf(offsetManager)).toEqual(['a', 'a'])
  })

  it('rejects a held commit whose round ended without its assignment, with the round failure as cause', async () => {
    const { group, offsetManager } = groupOf()
    await group.beginJoinWindow(ROUND)
    const cause = new Error('join deadline')
    const held = group.commitOffsets({ topics: [] }, { guard: () => null })

    group.endJoinWindow({ applied: false, error: cause })

    await expect(held).rejects.toMatchObject({
      name: 'KafkaJSCommitFailedError',
      reason: 'membership-lost',
      cause,
    })
    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()
  })

  it("rejects such a commit with the caller's own refusal first", async () => {
    const { group } = groupOf()
    await group.beginJoinWindow(ROUND)
    const refusal = new KafkaJSCommitFailedError('lost', { reason: 'membership-lost' })
    const held = group.commitOffsets({ topics: [] }, { guard: () => refusal })

    group.endJoinWindow({ applied: false })

    await expect(held).rejects.toBe(refusal)
  })
})

describe('Runner > an automatic commit refused by a rebalance', () => {
  /** A runner whose automatic commit fails with `failure`; only the refusal handling is real. */
  const runnerOf = ({ kind = 'classic', protocol = COOPERATIVE } = {}, failure) => {
    const runner = Object.create(Runner.prototype)
    Object.assign(runner, {
      consumerGroup: { kind, rebalanceProtocol: () => protocol, groupId: 'g', memberId: 'm' },
      rebalanceCoordinator: {
        classify: jest.fn(() => ({ kind: 'revoked' })),
        requestRejoin: jest.fn(),
      },
      logger: newLogger(),
      autoCommitOffsets: jest.fn(() => Promise.reject(failure)),
    })
    return runner
  }

  it.each([
    ['the consumer protocol (KIP-848)', 22, { kind: 'consumer' }],
    ['the consumer protocol (KIP-848)', 27, { kind: 'consumer' }],
    ['eager rebalancing', 22, { protocol: EAGER }],
    ['eager rebalancing', 27, { protocol: EAGER }],
  ])(
    'keeps the old path under %s for code %d: the commit fails as before',
    async (_, code, options) => {
      const failure = stampOffsetCommit(createErrorFromCode(code))
      const runner = runnerOf(options, failure)

      await expect(runner.autoCommitDelivered(null, false)).rejects.toBe(failure)
      expect(runner.rebalanceCoordinator.requestRejoin).not.toHaveBeenCalled()
    }
  )

  it.each([22, 27])(
    'fails it alone under classic cooperative rebalancing for code %d and asks for a rejoin',
    async (code) => {
      const runner = runnerOf({}, stampOffsetCommit(createErrorFromCode(code)))

      await expect(runner.autoCommitDelivered(null, false)).resolves.toBeUndefined()
      expect(runner.rebalanceCoordinator.requestRejoin).toHaveBeenCalledWith({ kind: 'revoked' })
    }
  )
})
