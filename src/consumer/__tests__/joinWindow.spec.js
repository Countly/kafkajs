const { KafkaJSCommitFailedError } = require('../../errors')
const ConsumerGroup = require('../consumerGroup')
const CoordinatorLookup = require('../coordinatorLookup')
const GroupOwnership = require('../groupOwnership')
const Runner = require('../runner')
const JoinWindow = require('../joinWindow')
const handlerContext = require('../handlerContext')
const { JoinWindowDeferral } = JoinWindow
const { COOPERATIVE, EAGER } = require('../groupProtocol/interface')
const { stampOffsetCommit } = require('../rebalanceErrorContract')
const { createErrorFromCode } = require('../../protocol/error')
const Generation = require('../../producer/generation')
const { newLogger } = require('testHelpers')
const { withCoordinatorLeases } = require('../../../testHelpers/coordinatorLeases')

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
    ['idle', { round: true, beat: true, user: true, loop: true, auto: true }],
    ['open', { round: true, beat: true, user: false, loop: false, auto: false }],
    ['released', { round: true, beat: true, user: true, loop: false, auto: false }],
    ['ended', { round: true, beat: true, user: true, loop: true, auto: true }],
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

  it("drains every request admitted before it opened, heartbeats and automatic commits included, and not the round's own", async () => {
    const window = new JoinWindow()
    const leaves = ['user', 'loop', 'auto', 'beat'].map((origin) => window.admit(origin))
    expect(window.admit('round')).toBeNull()
    expect(window.inFlight).toBe(4)
    window.begin()
    let drained = false
    const drain = window.drain().then(() => {
      drained = true
    })

    for (const leave of leaves.slice(0, -1)) {
      leave()
      leave()
      await settle()
      expect(drained).toBe(false)
    }
    expect(window.inFlight).toBe(1)
    leaves.at(-1)()
    await drain
    expect(window.drains.size).toBe(0)
    await expect(window.drain()).resolves.toBeUndefined()
  })

  it('ends a drain when the round ends while it waits', async () => {
    const window = new JoinWindow()
    window.admit('user')
    window.begin()
    let drained = false
    window.drain().then(() => {
      drained = true
    })

    window.end({ applied: false })
    await settle()

    expect({ drained, drains: window.drains.size }).toEqual({ drained: true, drains: 0 })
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

  it('refuses an end wait of a handler of its run whose own partition the round revokes, and only it', async () => {
    const run = { isCurrent: () => true }
    const window = new JoinWindow({ runIdentity: run })
    window.begin()
    const inHandler = (partition, work, runIdentity = run) =>
      handlerContext.run({ topic: 't', partition, runIdentity }, work)
    const named = new Error('the caller refuses first')
    const revokedHandler = inHandler(2, () => window.wait({ until: 'end' }))
    const refusedFirst = inHandler(2, () => window.wait({ refuse: () => named }))
    const releaseWait = inHandler(2, () => window.wait({ until: 'release' }))
    const keptHandler = inHandler(0, () => window.wait({ until: 'end' }))
    const otherRun = inHandler(2, () => window.wait({ until: 'end' }), { isCurrent: () => true })
    const detached = window.wait({ until: 'end' })

    window.release([{ topic: 't', partitions: [2] }])

    await expect(revokedHandler).rejects.toMatchObject({ type: 'CONSUMER_STOPPING' })
    await expect(refusedFirst).rejects.toBe(named)
    await expect(releaseWait).resolves.toEqual({ applied: true })
    await expect(inHandler(2, () => window.whenReleased(async () => 'answered'))).resolves.toBe(
      'answered'
    )
    await expect(inHandler(2, () => window.wait({ until: 'end' }))).rejects.toMatchObject({
      type: 'CONSUMER_STOPPING',
    })
    window.end({ applied: true })
    await expect(Promise.all([keptHandler, otherRun, detached])).resolves.toEqual([
      { applied: true },
      { applied: true },
      { applied: true },
    ])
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

  it('runs an adoption at the renewal with the revoked partitions and the identity it replaced, or at once after it', () => {
    const window = phases.open()
    window.release([{ topic: 't', partitions: [2] }])
    const early = jest.fn()
    const late = jest.fn()
    const ended = jest.fn()
    const next = jest.fn()

    window.adopt(early)
    expect(early).not.toHaveBeenCalled()
    window.renewed(4)
    window.adopt(late)
    window.end({ applied: true })
    window.adopt(ended)
    window.begin()
    window.end({ applied: false })
    window.adopt(next)

    expect(early).toHaveBeenCalledWith(new Set(['t|2']), 4)
    expect(late).toHaveBeenCalledWith(new Set(['t|2']), 4)
    expect(ended).toHaveBeenCalledWith(new Set(['t|2']), 4)
    expect(next).toHaveBeenCalledWith(new Set(), undefined)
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
      ownership: new GroupOwnership(),
      offsetManager,
      rebalanceCoordinator: null,
      logger: newLogger(),
    })
    return { group, offsetManager }
  }

  /** Renews the group's ownership as the round does once it applies (`ConsumerGroup#syncGroup`). */
  const renew = (group) => {
    const from = group.ownership.token()
    group.ownership.renew()
    group.joinWindow.renewed(from)
  }

  /** A commit answer the test gives; `answer()` lets every commit sent so far resolve. */
  const answerLater = (offsetManager) => {
    const claims = []
    let answer
    const answered = new Promise((resolve) => {
      answer = resolve
    })
    const sent = async (options) => {
      claims.push(options.claim)
      await answered
    }
    offsetManager.commitOffsets.mockImplementation((_, options) => sent(options))
    offsetManager.commitOffsetsIfNecessary.mockImplementation(sent)
    return { claims, answer }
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
    const first = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, {})
    const second = group.commitOffsetsIfNecessary({})
    const third = group.commitOffsets({ topics: [{ topic: 'b', partitions: [] }] }, {})
    await settle()
    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()

    group.releaseHeldCommits([])
    await Promise.all([first, second, third])

    const user = expect.objectContaining({
      origin: 'user',
      claim: { token: 0, release: expect.any(Function) },
    })
    expect(offsetManager.useMembership).toHaveBeenCalledWith({ generationId: 7, memberId: 'm' })
    expect(topicsOf(offsetManager)).toEqual(['a', 'b'])
    expect(offsetManager.commitOffsetsIfNecessary).toHaveBeenCalledWith(user)
    expect(offsetManager.commitOffsets.mock.calls.map(([, options]) => options)).toEqual([
      user,
      user,
    ])
  })

  describe('a user commit let go before the round renews its ownership', () => {
    const forms = [
      [
        'consumer.commitOffsets(), under its own claim',
        (group, claim) =>
          group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, { claim }),
      ],
      [
        "a handler's commitOffsetsIfNecessary(offsets)",
        (group) => group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, {}),
      ],
      ["a handler's commitOffsetsIfNecessary()", (group) => group.commitOffsetsIfNecessary({})],
    ]

    it.each(forms)(
      '%s moves, still in flight, to the renewed ownership, and retains nothing after it settles',
      async (_, commit) => {
        const { group, offsetManager } = groupOf()
        const { ownership } = group
        const { claims, answer } = answerLater(offsetManager)
        await group.beginJoinWindow(ROUND)
        const own = { token: ownership.token(), release: ownership.retain(ownership.token()) }
        const sent = commit(group, own)

        group.releaseHeldCommits([{ topic: 'b', partitions: [3] }])
        await settle()
        expect(claims.map(({ token }) => token)).toEqual([0])
        renew(group)
        answer()
        await sent
        own.release()

        expect(claims[0].token).toBe(ownership.token())
        expect(ownership.refusal(claims[0].token)).toBeNull()
        expect(ownership.states.get(ownership.token()).holders).toBe(0)
        expect(ownership.states.has(0)).toBe(false)
      }
    )

    it.each(forms)(
      '%s moves at once when the round renewed before it was sent',
      async (_, commit) => {
        const { group, offsetManager } = groupOf()
        const { claims, answer } = answerLater(offsetManager)
        await group.beginJoinWindow(ROUND)
        const sent = commit(group, { token: group.ownership.token() })

        // A round that revokes nothing renews in the same step as the release.
        group.releaseHeldCommits([])
        renew(group)
        await settle()
        answer()
        await sent

        expect(claims.map(({ token }) => token)).toEqual([group.ownership.token()])
      }
    )

    it('keeps its old ownership, so it is refused, when its membership was lost before the renewal', async () => {
      const { group, offsetManager } = groupOf()
      const { claims, answer } = answerLater(offsetManager)
      await group.beginJoinWindow(ROUND)
      const sent = group.commitOffsetsIfNecessary({})
      group.releaseHeldCommits([])
      await settle()

      group.ownership.lose(new Error('lost'), group.ownership.token())
      renew(group)
      const refusal = group.ownership.refusal(claims[0].token)
      answer()
      await sent

      expect(claims.map(({ token }) => token)).toEqual([0])
      expect(refusal).toMatchObject({ reason: 'membership-lost' })
    })

    it('keeps its old ownership when a renewal before this round had already replaced it', async () => {
      const { group, offsetManager } = groupOf()
      const { claims, answer } = answerLater(offsetManager)
      const claim = { token: group.ownership.token() }
      group.ownership.renew()
      await group.beginJoinWindow(ROUND)
      const sent = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, { claim })
      group.releaseHeldCommits([])
      await settle()

      renew(group)
      answer()
      await sent

      expect(claims).toEqual([{ token: 0 }])
    })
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

  it('wakes the idle fetchers when a window ends, so a partition it gated is fetched at once', async () => {
    const { group } = groupOf()
    group.idleWait = { wake: jest.fn() }

    group.endJoinWindow({ applied: true })
    expect(group.idleWait.wake).not.toHaveBeenCalled()
    await group.beginJoinWindow(ROUND)
    group.endJoinWindow({ applied: false })

    expect(group.idleWait.wake).toHaveBeenCalledTimes(1)
  })
})

describe('ConsumerGroup > the join window of a real group', () => {
  const groupOf = (options = {}) =>
    new ConsumerGroup({
      logger: newLogger(),
      topics: ['topic1'],
      topicConfigurations: { topic1: {} },
      cluster: withCoordinatorLeases({}),
      ...options,
    })

  it.each([
    ['the request timeout when it is the smaller', 20000, 60000, 20000],
    ['half the rebalance timeout when the request timeout is as large', 60000, 60000, 30000],
    ['half the rebalance timeout under a very large request timeout', 600000, 60000, 30000],
  ])(
    'bounds the drain before the JoinGroup by %s',
    (_, requestTimeout, rebalanceTimeout, drainTimeout) => {
      const group = groupOf({ requestTimeout, rebalanceTimeout })
      expect(group.joinWindow.drainTimeout).toBe(drainTimeout)
    }
  )

  it('lets a new run hold calls in a window again after a stop refused them', async () => {
    const group = groupOf({ rebalanceTimeout: 60000 })
    group.joinWindow.begin()
    group.onStopRequested()
    await expect(group.joinWindow.wait()).rejects.toMatchObject({ type: 'CONSUMER_STOPPING' })

    group.startIdleWait()
    const held = group.joinWindow.wait()
    group.joinWindow.release([])

    await expect(held).resolves.toEqual({ applied: true })
  })
})

describe('CoordinatorLookup > the join window gate', () => {
  it('admits a send that names no origin as loop work, which an open window refuses unwritten', async () => {
    const sendToCoordinator = jest.fn(async (lease, work) => work({}, {}))
    const cluster = { acquireCoordinatorLease: () => ({ active: true }), sendToCoordinator }
    const gate = new JoinWindow()
    const admit = jest.spyOn(gate, 'admit')
    const lookup = new CoordinatorLookup({ cluster, groupId: 'g', gate })

    await expect(lookup.send(async () => 'idle')).resolves.toBe('idle')
    gate.begin()
    await expect(lookup.send(async () => 'open')).rejects.toBeInstanceOf(JoinWindowDeferral)

    expect(admit.mock.calls).toEqual([['loop'], ['loop']])
    expect(sendToCoordinator).toHaveBeenCalledTimes(1)
  })

  it("ends a heartbeat's admission at its write and a commit's at its answer, so a drain waits only for the commit", async () => {
    let answer
    const answered = new Promise((resolve) => {
      answer = resolve
    })
    const writes = []
    const sendToCoordinator = jest.fn((lease, work, { onWrite }) => {
      writes.push(() => onWrite?.()?.())
      return answered.then(() => work({}, {}))
    })
    const cluster = { acquireCoordinatorLease: () => ({ active: true }), sendToCoordinator }
    const gate = new JoinWindow()
    const lookup = new CoordinatorLookup({ cluster, groupId: 'g', gate })
    const beat = lookup.send(async () => 'beat', { origin: 'beat' })
    const commit = lookup.send(async () => 'commit', { origin: 'user' })
    const admitted = gate.inFlight

    writes.forEach((write) => write())
    const afterWrite = gate.inFlight
    gate.begin()
    let drained = false
    const drain = gate.drain().then(() => {
      drained = true
    })
    await new Promise(setImmediate)
    const drainedBeforeAnswer = drained
    answer()

    await expect(Promise.all([beat, commit, drain])).resolves.toEqual(['beat', 'commit', undefined])
    expect({ admitted, afterWrite, drainedBeforeAnswer, inFlight: gate.inFlight }).toEqual({
      admitted: 2,
      afterWrite: 1,
      drainedBeforeAnswer: false,
      inFlight: 0,
    })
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
