const { ShareCloseWitness, driverDigest } = require('../shareThroughput')
const { ShareStateObserver } = require('../../soak/soak')
const { ShareRun } = require('../../../src/consumer/share/shareRun')
const { ShareCloseEpisode } = require('../../../src/consumer/share/shareCloseEpisode')

/** A real freeze on a fake node, observed through the existing weak-run observer. */
const fixture = () => {
  const observer = new ShareStateObserver({})
  const run = Object.create(ShareRun.prototype)
  const captured = {
    binding: { connection: {} },
    confirmed: true,
    descriptor: { apiKey: 79, epoch: -1 },
  }
  const node = {
    id: 1,
    dropped: 0,
    session: { epoch: 1 },
    loop: {
      disposed: false,
      captureFinal: () => captured,
      dispose() {
        this.disposed = true
      },
    },
    operation: { retire: () => {} },
    pacing: { retire: () => {} },
  }
  const failures = []
  const events = []
  Object.assign(run, {
    options: { groupId: 'group', logger: { error: () => {} } },
    nodes: new Map([[1, node]]),
    openBindings: new Map(),
    handlers: new Map(),
    manager: { shutdown: () => {}, stop: () => {} },
    poll: { stop: () => {}, retain: () => {} },
    captureCloseCoordinator: () => {},
    finalizeActive: () => {},
    retireLookups: () => {},
    notifyDrained: () => {},
    membership: { memberId: 'member' },
    coordinator: { binding: {}, current: () => true },
    transmit: async () => ({
      errorCode: run.leaveCode ?? 0,
      memberEpoch: -1,
      memberId: 'member',
      ...run.leaveOverrides,
    }),
    teardown: () => {},
    crashed: false,
    closing: null,
    beginClose() {
      const episode = new ShareCloseEpisode({ run, records: [node], requestTimeout: 10000 })
      episode.kind = 'disconnect'
      episode.forced = false
      this.closing = episode
      this.runner.closingRun = this
      return episode
    },
    crash() {},
    escalate() {},
  })
  run.runner = {
    current: run,
    closingRun: null,
    disconnectCalls: 0,
    disconnect: () => {
      run.runner.disconnectCalls++
      return run.beginClose('disconnect')
    },
    emit: (_, payload) => events.push({ payload, accepted: witness.accepts(payload) }),
  }
  const before = {
    beginClose: Object.getOwnPropertyDescriptor(run, 'beginClose'),
    disconnect: Object.getOwnPropertyDescriptor(run.runner, 'disconnect'),
  }
  observer.runs.push(new WeakRef(run))
  const witness = new ShareCloseWitness(
    observer.uniqueRun('group'),
    (error) => failures.push(error),
    [1]
  )
  const episode = run.runner.disconnect()
  witness.bind()
  return { run, node, episode, witness, failures, events, before, captured }
}

describe('benchmark share close witness', () => {
  test('driver identity covers the observer as well as the inline witness', () => {
    const digest = driverDigest('driver', 'observer')
    expect(driverDigest('changed driver', 'observer')).not.toBe(digest)
    expect(driverDigest('driver', 'changed observer')).not.toBe(digest)
  })
  test('accepts a confirmed real freeze and restores exact instance methods', async () => {
    const f = fixture()
    try {
      f.run.freeze(f.episode)
      expect(f.events).toEqual([
        { payload: { nodeId: 1, reason: 'membership', recordsDropped: 0 }, accepted: true },
      ])
      expect(f.failures).toEqual([])
      expect(f.witness.accepts(f.events[0].payload)).toBe(false)
      await f.run.transmit(f.run.coordinator.binding, {
        groupId: 'group',
        memberId: 'member',
        memberEpoch: -1,
      })
      f.episode.leaveClaimed = true
      f.episode.leaveWritten = true
      f.run.teardown(f.episode)
      f.witness.complete()
      expect(f.failures).toEqual([])
      expect(f.witness.outcomes).toEqual({
        nodes: [{ nodeId: 1, finalConfirmed: true, apiKey: 79, epoch: -1 }],
        leaveErrorCode: 0,
        leaveEpoch: -1,
        leaveMemberNull: false,
        leaveMemberMatched: true,
      })
    } finally {
      f.witness.restore()
    }
    expect(Object.hasOwn(f.run, 'freeze')).toBe(false)
    expect(Object.hasOwn(f.run, 'onSessionReset')).toBe(false)
    expect(Object.hasOwn(f.episode, 'guard')).toBe(false)
    expect(Object.hasOwn(f.episode, 'revoke')).toBe(false)
    expect(Object.getOwnPropertyDescriptor(f.run, 'beginClose')).toEqual(f.before.beginClose)
    expect(Object.getOwnPropertyDescriptor(f.run.runner, 'disconnect')).toEqual(f.before.disconnect)
  })

  test.each(['fence', 'poll', 'crash'])('rejects forced %s before freeze', (kind) => {
    const f = fixture()
    try {
      f.run.beginClose(kind)
      f.run.freeze(f.episode)
      expect(f.failures.length).toBeGreaterThan(0)
      expect(f.events[0].accepted).toBe(false)
    } finally {
      f.witness.restore()
    }
  })

  test.each(['escalate', 'crash', 'redisconnect', 'revoke', 'guard'])(
    'detects %s after natural freeze',
    (kind) => {
      const f = fixture()
      try {
        f.run.freeze(f.episode)
        if (kind === 'escalate') f.run.escalate(f.episode)
        if (kind === 'crash') f.run.crash(new Error('crash'))
        if (kind === 'redisconnect') f.run.runner.disconnect()
        if (kind === 'revoke') f.episode.revoke()
        if (kind === 'guard') {
          f.episode.finalDeadline = 0
          f.episode.guard()
        }
        expect(f.failures.length).toBeGreaterThan(0)
      } finally {
        f.witness.restore()
      }
    }
  )

  test('rejects a nested force while freeze is executing', () => {
    const f = fixture()
    f.node.loop.dispose = () => {
      f.node.loop.disposed = true
      f.run.escalate(f.episode)
    }
    try {
      f.run.freeze(f.episode)
      expect(f.failures.length).toBeGreaterThan(0)
      expect(f.events[0].accepted).toBe(false)
    } finally {
      f.witness.restore()
    }
  })

  test('rejects an expired handler boundary before the natural freeze', () => {
    const f = fixture()
    try {
      f.episode.handlerBoundary = 0
      f.run.freeze(f.episode)
      expect(f.failures.length).toBeGreaterThan(0)
      expect(f.events[0].accepted).toBe(false)
    } finally {
      f.witness.restore()
    }
  })

  test('rejects a disposal failure even if dispose marks the node disposed', () => {
    const f = fixture()
    f.node.loop.dispose = () => {
      f.node.loop.disposed = true
      throw new Error('disposal failed')
    }
    try {
      f.run.freeze(f.episode)
      expect(f.failures.length).toBeGreaterThan(0)
      expect(f.events[0].accepted).toBe(false)
    } finally {
      f.witness.restore()
    }
  })

  test('rejects a dropped record, a reset outside freeze and a wrong node', () => {
    const f = fixture()
    try {
      expect(f.witness.accepts({ nodeId: 1, reason: 'membership', recordsDropped: 0 })).toBe(false)
      expect(f.witness.accepts({ nodeId: 2, reason: 'membership', recordsDropped: 0 })).toBe(false)
      f.node.dropped = 1
      f.run.freeze(f.episode)
      expect(f.events[0].accepted).toBe(false)
    } finally {
      f.witness.restore()
    }
  })

  test.each([
    'missing capture',
    'stale node',
    'unconfirmed final',
    'lost final binding',
    'missing leave',
    'leave error',
    'wrong leave member',
    'missing leave member',
    'wrong leave epoch',
    'missing leave epoch',
    'stale coordinator',
    'missing reset',
    'revoked',
    'reentered disconnect',
  ])('refuses %s even after a zero-drop workload', async (fault) => {
    const f = fixture()
    try {
      if (fault === 'missing capture') f.node.loop.captureFinal = () => null
      if (fault === 'stale node') f.run.nodes.delete(1)
      f.run.freeze(f.episode)
      if (fault === 'unconfirmed final') f.captured.confirmed = false
      if (fault === 'lost final binding') f.episode.finals.clear()
      if (fault !== 'missing leave') {
        if (fault === 'leave error') f.run.leaveCode = 123
        if (fault === 'wrong leave member') f.run.leaveOverrides = { memberId: 'other' }
        if (fault === 'missing leave member') f.run.leaveOverrides = { memberId: undefined }
        if (fault === 'wrong leave epoch') f.run.leaveOverrides = { memberEpoch: 1 }
        if (fault === 'missing leave epoch') f.run.leaveOverrides = { memberEpoch: undefined }
        await f.run.transmit(f.run.coordinator.binding, {
          groupId: 'group',
          memberId: 'member',
          memberEpoch: -1,
        })
        f.episode.leaveClaimed = true
        f.episode.leaveWritten = true
      }
      if (fault === 'stale coordinator') f.run.coordinator.current = () => false
      if (fault === 'missing reset') f.witness.seen.clear()
      if (fault === 'revoked') f.episode.revoked = true
      if (fault === 'reentered disconnect') f.run.runner.disconnectCalls++
      f.run.teardown(f.episode)
      f.witness.complete()
      expect(f.failures.length).toBeGreaterThan(0)
    } finally {
      f.witness.restore()
    }
  })

  test('fails closed when the current run is missing or already closing', () => {
    expect(() => new ShareCloseWitness(null, () => {})).toThrow()
    const run = { runner: {}, closing: {} }
    run.runner.current = run
    expect(() => new ShareCloseWitness(run, () => {})).toThrow()
  })

  test('the observer refuses absent or duplicate group runs', () => {
    const observer = new ShareStateObserver({})
    const first = { options: { groupId: 'group' } }
    const second = { options: { groupId: 'group' } }
    expect(observer.uniqueRun('group')).toBeNull()
    observer.runs.push(new WeakRef(first))
    expect(observer.uniqueRun('group')).toBe(first)
    observer.runs.push(new WeakRef(second))
    expect(observer.uniqueRun('group')).toBeNull()
  })

  test('restores wrappers after a failed freeze', () => {
    const f = fixture()
    f.run.captureCloseCoordinator = () => {
      throw new Error('capture failed')
    }
    try {
      expect(() => f.run.freeze(f.episode)).toThrow('capture failed')
    } finally {
      f.witness.restore()
    }
    expect(Object.hasOwn(f.run, 'freeze')).toBe(false)
    expect(Object.hasOwn(f.episode, 'guard')).toBe(false)
  })
})
