const { ShareCloseWitness, ShareThroughput } = require('../shareThroughput')
const { ShareStateObserver } = require('../../soak/soak')
const { A, shareClient, until, ackAnswer, echo } = require('../../../testHelpers/shareHarness')

test.each([0, 25, 122, 123])(
  'checks scripted final result %i on public disconnect',
  async (code) => {
    const observer = new ShareStateObserver()
    observer.install()
    const h = shareClient()
    let witness
    const failures = []
    const resets = []
    const fetched = new Set()
    h.consumer.on(h.consumer.events.FETCH, ({ payload }) => fetched.add(payload.nodeId))
    let remove
    try {
      await h.consumer.subscribe({ topics: ['topic-a'] })
      await h.consumer.run({ eachMessage: async () => {} })
      const run = observer.uniqueRun('group')
      expect(run).not.toBeNull()
      await until(
        () => [...run.nodes.values()].some((node) => node.loop && !node.loop.disposed),
        'live share loop'
      )
      await until(() => fetched.size > 0, 'public share fetch')
      witness = new ShareCloseWitness(run, (error) => failures.push(error), fetched)
      if (code) h.script('ShareAcknowledge', [ackAnswer([], { errorCode: code })])
      remove = h.consumer.on(h.consumer.events.SESSION_RESET, ({ payload }) => {
        resets.push({ payload, accepted: witness.accepts(payload) })
      })
      const closing = h.consumer.disconnect({ timeout: 10000 })
      witness.bind()
      await closing
      witness.complete()
      if (code) {
        expect(failures.length).toBeGreaterThan(0)
        expect(witness.outcomes.nodes.some((row) => !row.finalConfirmed)).toBe(true)
        return
      }
      expect(failures).toEqual([])
      expect(resets.length).toBeGreaterThan(0)
      expect(
        resets.every(
          (row) =>
            row.accepted && row.payload.reason === 'membership' && row.payload.recordsDropped === 0
        )
      ).toBe(true)
      expect(witness.freezes).toBe(1)
      expect(witness.disconnects).toBe(1)
      expect(witness.outcomes.leaveErrorCode).toBe(0)
      expect(witness.outcomes.nodes.every((row) => row.finalConfirmed)).toBe(true)
      expect(h.frames(78).length).toBeGreaterThan(0)
    } finally {
      if (remove) remove()
      if (witness) witness.restore()
      try {
        await h.close()
      } finally {
        observer.restore()
      }
    }
  },
  30000
)

test.each(['keep assignment', 'revoke during drain'])(
  'driver listeners check %s across a held fetch and real disconnect',
  async (mode) => {
    const observer = new ShareStateObserver()
    observer.install()
    const h = shareClient({
      nodes: 3,
      topics: {
        'topic-a': { topicId: A, partitions: [0, 1, 2].map((leader) => ({ leader, epoch: 1 })) },
      },
    })
    const heldFetch = h.hold({
      api: 'ShareFetch',
      match: ({ fields }) => fields.shareSessionEpoch > 0,
    })
    const heldHeartbeat = h.hold({
      api: 'ShareGroupHeartbeat',
      match: ({ fields }) => fields.memberEpoch > 0,
    })
    const driver = new ShareThroughput(
      { arm: 'share' },
      {
        kafka: h.client,
        frames: { rows: [], failure: null },
        resources: {},
        trace: '',
      }
    )
    driver.groupId = 'group'
    driver.assignmentTopic = 'topic-a'
    driver.consumer = h.consumer
    driver.log = { failure: null, acknowledge: () => {} }
    driver.listen()
    let witness
    try {
      await h.consumer.subscribe({ topics: ['topic-a'] })
      await h.consumer.run({ eachMessage: async () => {} })
      await heldFetch.arrived()
      await heldHeartbeat.arrived()
      await until(
        () => new Set(driver.fetchEvents.map((row) => row.nodeId)).size === 3,
        'three fetching nodes'
      )
      const run = observer.uniqueRun('group')
      expect([...driver.assigned].sort()).toEqual([0, 1, 2])
      const nodes = new Set(driver.fetchEvents.map((row) => row.nodeId))
      witness = new ShareCloseWitness(
        run,
        (error) => driver.fail(error),
        nodes,
        () => driver.freezeAssignment(run)
      )
      driver.closeWitness = witness
      const closing = h.consumer.disconnect({ timeout: 10000 })
      witness.bind()
      await until(() => Boolean(run.closing?.drainGate), 'disconnect draining held fetch')
      const request = heldHeartbeat.call.fields
      heldHeartbeat.release({
        errorCode: 0,
        errorMessage: null,
        memberId: request.memberId,
        memberEpoch: request.memberEpoch,
        heartbeatIntervalMs: 50,
        assignment:
          mode === 'revoke during drain'
            ? { topicPartitions: [{ topicId: A, partitions: [0, 1] }] }
            : null,
      })
      if (mode === 'revoke during drain')
        await until(() => Boolean(driver.failure), 'pre-freeze assignment rejection')
      heldFetch.release(echo('ShareFetch', heldFetch.call.fields))
      await closing
      witness.complete()
      if (mode === 'revoke during drain') {
        expect(() => driver.check()).toThrow('Workload assignment revoked before freeze')
      } else {
        expect(() => driver.check()).not.toThrow()
        expect(driver.assignments.some((row) => row.afterFreeze && row.removed.length === 3)).toBe(
          true
        )
      }
    } finally {
      driver.closeWitness = null
      witness?.restore()
      for (const remove of driver.removers.splice(0)) remove()
      try {
        await h.close()
      } finally {
        observer.restore()
      }
    }
  },
  30000
)
