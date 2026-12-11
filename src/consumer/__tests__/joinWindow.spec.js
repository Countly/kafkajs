const { KafkaJSCommitFailedError } = require('../../errors')
const ConsumerGroup = require('../consumerGroup')
const Runner = require('../runner')
const JoinWindow = require('../joinWindow')
const { COOPERATIVE, EAGER } = require('../groupProtocol/interface')
const { stampOffsetCommit } = require('../rebalanceErrorContract')
const { createErrorFromCode } = require('../../protocol/error')
const { newLogger } = require('testHelpers')

/** Lets queued promise continuations run. */
const settle = async () => {
  for (let turn = 0; turn < 10; turn++) await Promise.resolve()
}

describe('JoinWindow', () => {
  it('lets held commits go in call order once the round knows its assignment', async () => {
    const window = new JoinWindow()
    window.begin()
    const order = []
    const first = window.wait().then(() => order.push('first'))
    const second = window.wait().then(() => order.push('second'))

    window.release({ applied: true })
    await Promise.all([first, second])

    expect(order).toEqual(['first', 'second'])
    expect({ active: window.active, holding: window.holding }).toEqual({
      active: true,
      holding: false,
    })
  })

  it('owes one flush for any number of skipped commits, run only when the round applied', async () => {
    const flush = jest.fn(async () => {})
    const window = new JoinWindow()
    window.begin()
    window.skip(flush)
    window.skip(flush)
    window.release({ applied: true })
    expect(flush).not.toHaveBeenCalled()
    await window.end({ applied: true })

    window.begin()
    window.skip(flush)
    await window.end({ applied: false })

    expect(flush).toHaveBeenCalledTimes(1)
  })

  it('rejects a held commit as soon as the round revokes a partition it refuses', async () => {
    const window = new JoinWindow()
    window.begin()
    const refusal = new Error('revoked')
    const refused = window.wait((revoked) => (revoked.has('t|2') ? refusal : null))
    const kept = window.wait((revoked) => (revoked.has('t|0') ? refusal : null))

    window.revoke([{ topic: 't', partitions: [2] }])

    await expect(refused).rejects.toBe(refusal)
    expect(window.holding).toBe(true)
    window.release({ applied: true })
    await expect(kept).resolves.toEqual({ applied: true })
  })

  it('runs an adoption at the renewal with the revoked partitions, or at once after it', () => {
    const window = new JoinWindow()
    window.begin()
    window.revoke([{ topic: 't', partitions: [2] }])
    const early = jest.fn()
    const late = jest.fn()

    window.adopt(early)
    expect(early).not.toHaveBeenCalled()
    window.renewed()
    window.adopt(late)

    expect(early).toHaveBeenCalledWith(new Set(['t|2']))
    expect(late).toHaveBeenCalledWith(new Set(['t|2']))
  })

  it('refuses held and later waits once stopped, until a new run resumes it', async () => {
    const window = new JoinWindow()
    window.begin()
    const stopping = new Error('stopping')
    const held = window.wait()

    window.stop(stopping)
    window.begin()

    await expect(held).rejects.toBe(stopping)
    await expect(window.wait()).rejects.toBe(stopping)
    window.resume()
    const next = window.wait()
    window.release({ applied: true })
    await expect(next).resolves.toEqual({ applied: true })
  })

  it('does nothing once ended', () => {
    const window = new JoinWindow()
    expect(window.end({ applied: true })).toBeNull()
    window.revoke([{ topic: 't', partitions: [0] }])
    window.release({ applied: true })
    expect(window.waiters).toEqual([])
  })
})

describe('ConsumerGroup > the join window gate', () => {
  /** A group over a recording offset manager; only the gate's own state is real. */
  const groupOf = ({ kind = 'classic', protocol = COOPERATIVE, due = true } = {}) => {
    const group = Object.create(ConsumerGroup.prototype)
    const offsetManager = {
      commitOffsets: jest.fn(async () => {}),
      commitOffsetsIfNecessary: jest.fn(async () => {}),
      commitDue: jest.fn(() => due),
      useMembership: jest.fn(),
    }
    Object.assign(group, {
      groupId: 'gate-group',
      groupMembership: { kind, rebalanceProtocol: () => protocol, generationId: 7, memberId: 'm' },
      joinWindow: new JoinWindow(),
      offsetManager,
      rebalanceCoordinator: null,
      logger: newLogger(),
    })
    return { group, offsetManager }
  }

  it.each([
    ['the consumer protocol (KIP-848)', { kind: 'consumer' }],
    ['eager rebalancing', { protocol: EAGER }],
  ])('opens no window under %s, so its commits are sent as before', async (_, options) => {
    const { group, offsetManager } = groupOf(options)

    group.beginJoinWindow()
    await group.commitOffsets({}, { auto: true })
    await group.commitOffsets({ topics: [] }, {})

    expect(group.joinWindow.active).toBe(false)
    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(2)
  })

  it('skips automatic commits until the round applied, then sends one flush', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()

    await group.commitOffsets({}, { auto: true })
    group.releaseHeldCommits([])
    await group.commitOffsets({}, { auto: true })
    await group.commitOffsetsIfNecessary({ auto: true })
    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()
    expect(offsetManager.commitOffsetsIfNecessary).not.toHaveBeenCalled()

    await group.endJoinWindow({ applied: true })

    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(1)
    expect(offsetManager.commitOffsets).toHaveBeenCalledWith(
      {},
      expect.objectContaining({ auto: true })
    )
  })

  it.each([
    ['interval or threshold not due', { due: false }, 0],
    ['interval or threshold due', { due: true }, 1],
  ])(
    'flushes an interval or threshold commit only when it was due (%s)',
    async (_, options, sent) => {
      const { group, offsetManager } = groupOf(options)
      group.beginJoinWindow()

      await group.commitOffsetsIfNecessary({ auto: true })
      await group.endJoinWindow({ applied: true })

      expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(sent)
    }
  )

  it('sends no flush when the round ended without applying: the offsets stay resolved for later', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()
    await group.commitOffsets({}, { auto: true })

    await group.endJoinWindow({ applied: false, error: new Error('round failed') })

    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()
  })

  it('holds other commits until the round knows its assignment, then sends them in call order under the joined generation', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()
    const onRenewed = jest.fn()
    const first = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, { onRenewed })
    const second = group.commitOffsets({ topics: [{ topic: 'b', partitions: [] }] }, {})
    await settle()
    expect(offsetManager.commitOffsets).not.toHaveBeenCalled()

    group.releaseHeldCommits([])
    await Promise.all([first, second])
    expect(onRenewed).not.toHaveBeenCalled()
    group.joinWindow.renewed()

    expect(offsetManager.useMembership).toHaveBeenCalledWith({ generationId: 7, memberId: 'm' })
    expect(
      offsetManager.commitOffsets.mock.calls.map(([offsets]) => offsets.topics[0].topic)
    ).toEqual(['a', 'b'])
    expect(onRenewed).toHaveBeenCalledTimes(1)
  })

  it('lets a held commit go before anything the round waits for, while automatic ones stay skipped', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()
    const held = group.commitOffsets({ topics: [{ topic: 'a', partitions: [] }] }, {})

    group.releaseHeldCommits([{ topic: 'a', partitions: [3] }])
    await held
    await group.commitOffsets({}, { auto: true })

    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(1)
    expect(group.joinWindow.active).toBe(true)
  })

  it('rejects a held commit whose round ended without its assignment, with the round failure as cause', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()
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
    group.beginJoinWindow()
    const refusal = new KafkaJSCommitFailedError('lost', { reason: 'membership-lost' })
    const held = group.commitOffsets({ topics: [] }, { guard: () => refusal })

    group.endJoinWindow({ applied: false })

    await expect(held).rejects.toBe(refusal)
  })

  it('does not hold a commit the round itself makes (a rebalance callback)', async () => {
    const { group, offsetManager } = groupOf()
    group.beginJoinWindow()

    await group.commitOffsets({ topics: [] }, { withinRound: true })

    expect(offsetManager.commitOffsets).toHaveBeenCalledTimes(1)
    expect(group.joinWindow.active).toBe(true)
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
