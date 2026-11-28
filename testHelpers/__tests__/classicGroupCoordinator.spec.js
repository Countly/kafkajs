const Connection = require('../../src/network/connection')
const { KafkaJSConnectionClosedError } = require('../../src/errors')
const { ClassicGroupCoordinator, STATES } = require('../classicGroupCoordinator')

const GROUP = 'classic-group'
const PROTOCOL = 'RoundRobinAssigner'
const METADATA = Buffer.from('metadata-1')
const PLAN_A = Buffer.from('plan-a')
const PLAN_B = Buffer.from('plan-b')

/**
 * @param {Promise<*>} promise
 * @returns {{ settled: () => boolean, promise: Promise<*> }} the promise, marked handled, and
 *   whether it has settled
 */
const watch = (promise) => {
  let settled = false
  const watched = promise.finally(() => (settled = true))
  watched.catch(() => {})
  return { settled: () => settled, promise: watched }
}

describe('ClassicGroupCoordinator', () => {
  let coordinator

  beforeEach(() => {
    coordinator = new ClassicGroupCoordinator({ groupId: GROUP })
  })

  afterEach(async () => {
    await coordinator.close()
    expect(coordinator.failures).toEqual([])
  })

  /** @returns {import('../../src/broker')} a production Broker of a new client of the group */
  const client = () => coordinator.connect().broker

  /**
   * @param {object} broker
   * @param {object} [fields] over a static-free first JoinGroup
   * @param {object} [options] the Broker's private join options
   * @returns {Promise<object>} the JoinGroup answer
   */
  const join = (broker, fields = {}, options) =>
    broker.joinGroup(
      {
        groupId: GROUP,
        sessionTimeout: 30000,
        rebalanceTimeout: 60000,
        memberId: '',
        groupInstanceId: null,
        protocolType: 'consumer',
        groupProtocols: [{ name: PROTOCOL, metadata: METADATA }],
        ...fields,
      },
      options
    )

  /**
   * @param {object} broker
   * @param {{ memberId: string, generationId: number, groupInstanceId?: string|null,
   *   groupAssignment?: object[] }} fields
   * @returns {Promise<object>} the SyncGroup answer
   */
  const sync = (broker, { memberId, generationId, groupInstanceId = null, groupAssignment = [] }) =>
    broker.syncGroup({
      groupId: GROUP,
      generationId,
      memberId,
      groupInstanceId,
      groupAssignment,
      protocolType: 'consumer',
      protocolName: PROTOCOL,
    })

  /**
   * @param {object} broker
   * @param {{ memberId: string, generationId: number, groupInstanceId?: string|null }} fields
   * @returns {Promise<object>}
   */
  const heartbeat = (broker, { memberId, generationId, groupInstanceId = null }) =>
    broker.heartbeat({ groupId: GROUP, groupGenerationId: generationId, memberId, groupInstanceId })

  /**
   * Member `b` of `completingPair` sends its SyncGroup of generation 2, which the coordinator
   * accepts before this resolves.
   * @param {{ broker: object, memberId: string }} b
   * @returns {Promise<{ settled: () => boolean, promise: Promise<object> }>} the watched SyncGroup
   */
  const followerSync = async (b) => {
    const watched = watch(
      sync(b.broker, { memberId: b.memberId, generationId: 2, groupInstanceId: 'b' })
    )
    await coordinator.whenAccepted('SyncGroup', ({ memberId }) => memberId === b.memberId)
    return watched
  }

  /** @returns {Promise<object>} once the coordinator has accepted a JoinGroup of instance `b` */
  const instanceBJoined = () =>
    coordinator.whenAccepted('JoinGroup', ({ groupInstanceId }) => groupInstanceId === 'b')

  /**
   * A stable group of one static member, instance `a`, holding PLAN_A in generation 1.
   * @returns {Promise<{ broker: object, memberId: string }>}
   */
  const stableLeader = async () => {
    const broker = client()
    const { memberId, generationId } = await join(broker, { groupInstanceId: 'a' })
    await sync(broker, {
      memberId,
      generationId,
      groupInstanceId: 'a',
      groupAssignment: [{ memberId, memberAssignment: PLAN_A }],
    })
    return { broker, memberId }
  }

  /**
   * Static member `b` joins the stable group of `stableLeader`; the leader learns of the rebalance
   * from its heartbeat and rejoins, which completes generation 2. Neither has synced in it yet.
   * @returns {Promise<{ a: object, b: object }>} each with `broker`, `memberId` and the `answer`
   *   of its JoinGroup in generation 2
   */
  const completingPair = async () => {
    const a = await stableLeader()
    const b = { broker: client() }
    const bJoin = join(b.broker, { groupInstanceId: 'b' })
    await instanceBJoined()
    expect(coordinator.describe().state).toBe(STATES.PREPARING)
    await expect(
      heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
    ).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS' })
    a.answer = await join(a.broker, { memberId: a.memberId, groupInstanceId: 'a' })
    b.answer = await bJoin
    b.memberId = b.answer.memberId
    return { a, b }
  }

  // Models GroupMetadataManager (Kafka 4.4.0 lines 7036-7449 and 7480-7572).
  describe('JoinGroup', () => {
    test('a new dynamic member is asked for a member id with 79, joins with it and leads generation 1 alone', async () => {
      const ids = []
      const answer = await join(client(), {}, { onMemberIdRequired: (id) => ids.push(id) })

      expect(ids).toHaveLength(1)
      expect(answer).toMatchObject({
        memberId: ids[0],
        generationId: 1,
        leaderId: ids[0],
        protocolType: 'consumer',
        groupProtocol: PROTOCOL,
        members: [{ memberId: ids[0], groupInstanceId: null, memberMetadata: METADATA }],
      })
      expect(coordinator.requests.map(({ api, request }) => [api, request.memberId])).toEqual([
        ['JoinGroup', ''],
        ['JoinGroup', ids[0]],
      ])
      expect(coordinator.describe()).toMatchObject({
        state: STATES.COMPLETING,
        generationId: 1,
        pending: [],
      })
    })

    test('a member offering no protocol every member supports is refused with 23 and changes nothing', async () => {
      const a = await stableLeader()

      await expect(
        join(client(), {
          groupInstanceId: 'b',
          groupProtocols: [{ name: 'OtherAssigner', metadata: METADATA }],
        })
      ).rejects.toMatchObject({ type: 'INCONSISTENT_GROUP_PROTOCOL' })
      expect(coordinator.describe()).toMatchObject({
        state: STATES.STABLE,
        generationId: 1,
        members: [{ memberId: a.memberId, groupInstanceId: 'a' }],
      })
    })

    test('a member joining a stable group waits until every member has rejoined, and the leader gets the metadata each member sent last', async () => {
      const a = await stableLeader()
      const b = client()
      const bJoin = watch(
        join(b, {
          groupInstanceId: 'b',
          groupProtocols: [{ name: PROTOCOL, metadata: Buffer.from('metadata-b') }],
        })
      )
      await instanceBJoined()
      const bId = coordinator.describe().members[1].memberId
      expect(coordinator.describe()).toMatchObject({
        state: STATES.PREPARING,
        awaitingJoin: [bId],
      })
      expect(bJoin.settled()).toBe(false)

      const changed = Buffer.from('metadata-a-2')
      const aAnswer = await join(a.broker, {
        memberId: a.memberId,
        groupInstanceId: 'a',
        groupProtocols: [{ name: PROTOCOL, metadata: changed }],
      })
      const bAnswer = await bJoin.promise

      expect(aAnswer).toMatchObject({
        generationId: 2,
        leaderId: a.memberId,
        members: [
          { memberId: a.memberId, groupInstanceId: 'a', memberMetadata: changed },
          {
            memberId: bAnswer.memberId,
            groupInstanceId: 'b',
            memberMetadata: Buffer.from('metadata-b'),
          },
        ],
      })
      expect(bAnswer).toMatchObject({ generationId: 2, leaderId: a.memberId, members: [] })
    })

    test('the rebalance timeout removes a dynamic member that did not rejoin and moves on without it', async () => {
      jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        const a = client()
        const aAnswer = await join(a, { rebalanceTimeout: 5000 })
        await sync(a, { memberId: aAnswer.memberId, generationId: 1 })
        const bJoin = watch(join(client(), { rebalanceTimeout: 5000 }))
        const { memberId: bId } = await coordinator.whenAccepted(
          'JoinGroup',
          ({ memberId }) => memberId !== '' && memberId !== aAnswer.memberId
        )
        expect(coordinator.describe().state).toBe(STATES.PREPARING)

        jest.advanceTimersByTime(4999)
        expect(coordinator.describe()).toMatchObject({
          state: STATES.PREPARING,
          generationId: 1,
          awaitingJoin: [bId],
        })
        jest.advanceTimersByTime(1)
        const bAnswer = await bJoin.promise

        expect(bAnswer).toMatchObject({
          generationId: 2,
          leaderId: bAnswer.memberId,
          members: [{ memberId: bAnswer.memberId }],
        })
        await expect(
          heartbeat(a, { memberId: aAnswer.memberId, generationId: 1 })
        ).rejects.toMatchObject({ type: 'UNKNOWN_MEMBER_ID' })
      } finally {
        jest.useRealTimers()
      }
    })

    test('a static member rejoining a stable group with an empty member id and the same protocols takes a new id without a rebalance; the answer names the leader before the replacement', async () => {
      const a = await stableLeader()

      const successor = await join(client(), { groupInstanceId: 'a' })

      expect(successor.memberId).not.toBe(a.memberId)
      expect(successor).toMatchObject({ generationId: 1, leaderId: a.memberId, members: [] })
      expect(coordinator.describe()).toMatchObject({
        state: STATES.STABLE,
        generationId: 1,
        leaderId: successor.memberId,
        members: [{ memberId: successor.memberId, groupInstanceId: 'a', assignment: PLAN_A }],
      })
      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'FENCED_INSTANCE_ID' })
    })

    test("a successor client joining with the instance of a completing member fences that member's parked SyncGroup with 82 and starts a rebalance", async () => {
      const { a, b } = await completingPair()
      const bSync = await followerSync(b)

      const successorJoin = watch(join(client(), { groupInstanceId: 'b' }))

      await expect(bSync.promise).rejects.toMatchObject({ type: 'FENCED_INSTANCE_ID' })
      expect(coordinator.describe().state).toBe(STATES.PREPARING)
      await join(a.broker, { memberId: a.memberId, groupInstanceId: 'a' })
      const successor = await successorJoin.promise
      expect(successor).toMatchObject({ generationId: 3, leaderId: a.memberId })
      expect(successor.memberId).not.toBe(b.memberId)
    })

    test('the initial rebalance is extended only by what is left of the rebalance timeout after the first delay: members arriving in later windows are answered when it runs out', async () => {
      jest.useFakeTimers({ now: 0, doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        coordinator = new ClassicGroupCoordinator({ groupId: GROUP, initialRebalanceDelay: 1000 })
        const joinInstance = async (groupInstanceId) => {
          const watched = watch(join(client(), { groupInstanceId, rebalanceTimeout: 1500 }))
          await coordinator.whenAccepted(
            'JoinGroup',
            (request) => request.groupInstanceId === groupInstanceId
          )
          return watched
        }

        const a = await joinInstance('a')
        jest.advanceTimersByTime(500)
        const b = await joinInstance('b')
        jest.advanceTimersByTime(700)
        const c = await joinInstance('c')
        jest.advanceTimersByTime(299)
        expect(coordinator.describe().state).toBe(STATES.PREPARING)
        expect(c.settled()).toBe(false)

        jest.advanceTimersByTime(1)
        expect(coordinator.describe()).toMatchObject({ state: STATES.COMPLETING, generationId: 1 })
        const answers = await Promise.all([a.promise, b.promise, c.promise])
        expect(answers.map(({ generationId }) => generationId)).toEqual([1, 1, 1])
      } finally {
        jest.useRealTimers()
      }
    })

    test('a pending dynamic member id presented with an instance id is answered -1 and changes nothing: the pending member still joins', async () => {
      const first = coordinator.hold('JoinGroup', 'acceptance')
      const second = coordinator.hold('JoinGroup', 'acceptance')
      const dynamicJoin = watch(join(client()))
      await first.reached
      first.release()
      const { memberId: pendingId } = await second.reached
      expect(coordinator.describe().pending).toEqual([pendingId])

      await expect(
        join(client(), { memberId: pendingId, groupInstanceId: 'x' })
      ).rejects.toMatchObject({ code: -1 })

      expect(coordinator.describe()).toMatchObject({ members: [], pending: [pendingId] })
      second.release()
      await expect(dynamicJoin.promise).resolves.toMatchObject({
        memberId: pendingId,
        generationId: 1,
      })
      expect(coordinator.describe()).toMatchObject({
        pending: [],
        members: [{ memberId: pendingId, groupInstanceId: null }],
      })
    })
  })

  // Models GroupMetadataManager (Kafka 4.4.0 lines 8273-8359 and 8436-8466).
  describe('SyncGroup', () => {
    test('a SyncGroup naming another generation is answered 22, and the stored assignment is unchanged', async () => {
      const a = await stableLeader()

      for (const generationId of [0, 2]) {
        await expect(
          sync(a.broker, {
            memberId: a.memberId,
            generationId,
            groupInstanceId: 'a',
            groupAssignment: [{ memberId: a.memberId, memberAssignment: PLAN_B }],
          })
        ).rejects.toMatchObject({ type: 'ILLEGAL_GENERATION' })
      }
      await expect(
        sync(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_A })
    })

    test('a SyncGroup of a member the group does not know is answered 25, and one naming an instance another id holds 82', async () => {
      const a = await stableLeader()

      await expect(sync(a.broker, { memberId: 'stranger', generationId: 1 })).rejects.toMatchObject(
        { type: 'UNKNOWN_MEMBER_ID' }
      )
      await expect(
        sync(a.broker, { memberId: 'stranger', generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'FENCED_INSTANCE_ID' })
    })

    test('a SyncGroup while the group prepares a rebalance is answered 27', async () => {
      const a = await stableLeader()
      watch(join(client(), { groupInstanceId: 'b' }))
      await instanceBJoined()
      expect(coordinator.describe().state).toBe(STATES.PREPARING)

      await expect(
        sync(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS' })
    })

    test("a follower's SyncGroup waits for the leader's, which stores its plan once: a later leader SyncGroup gets the stored bytes", async () => {
      const { a, b } = await completingPair()
      const bSync = await followerSync(b)
      expect(coordinator.describe()).toMatchObject({
        state: STATES.COMPLETING,
        awaitingSync: [b.memberId],
      })
      expect(bSync.settled()).toBe(false)

      const leaderSync = await sync(a.broker, {
        memberId: a.memberId,
        generationId: 2,
        groupInstanceId: 'a',
        groupAssignment: [
          { memberId: a.memberId, memberAssignment: PLAN_A },
          { memberId: b.memberId, memberAssignment: PLAN_B },
        ],
      })
      await expect(bSync.promise).resolves.toMatchObject({
        memberAssignment: PLAN_B,
        protocolType: 'consumer',
        protocolName: PROTOCOL,
      })
      expect(leaderSync.memberAssignment).toEqual(PLAN_A)

      const again = await sync(a.broker, {
        memberId: a.memberId,
        generationId: 2,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId: a.memberId, memberAssignment: Buffer.from('other') }],
      })
      expect(again.memberAssignment).toEqual(PLAN_A)
      await expect(
        sync(b.broker, { memberId: b.memberId, generationId: 2, groupInstanceId: 'b' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_B })
    })

    test("a member the leader's plan leaves out is given zero bytes", async () => {
      const { a, b } = await completingPair()
      const bSync = await followerSync(b)

      await sync(a.broker, {
        memberId: a.memberId,
        generationId: 2,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId: a.memberId, memberAssignment: PLAN_A }],
      })

      await expect(bSync.promise).resolves.toMatchObject({ memberAssignment: Buffer.alloc(0) })
    })

    test('a rebalance answers a parked SyncGroup with 27', async () => {
      const { a, b } = await completingPair()
      const bSync = await followerSync(b)

      // The leader rejoins with changed metadata, which starts a rebalance of the completing group.
      watch(
        join(a.broker, {
          memberId: a.memberId,
          groupInstanceId: 'a',
          groupProtocols: [{ name: PROTOCOL, metadata: Buffer.from('metadata-a-2') }],
        })
      )

      await expect(bSync.promise).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS' })
      expect(coordinator.describe().state).toBe(STATES.PREPARING)
    })
  })

  // Models GroupMetadataManager (Kafka 4.4.0 lines 8532-8597).
  describe('Heartbeat', () => {
    test('a heartbeat is answered 25 for an unknown member, 82 for an instance another id holds, 22 for another generation, 27 while a rebalance prepares, and success otherwise', async () => {
      const a = await stableLeader()
      const beat = (fields) =>
        heartbeat(a.broker, {
          memberId: a.memberId,
          generationId: 1,
          groupInstanceId: 'a',
          ...fields,
        })

      await expect(beat({ memberId: 'stranger', groupInstanceId: null })).rejects.toMatchObject({
        type: 'UNKNOWN_MEMBER_ID',
      })
      await expect(beat({ memberId: 'stranger' })).rejects.toMatchObject({
        type: 'FENCED_INSTANCE_ID',
      })
      await expect(beat({ generationId: 2 })).rejects.toMatchObject({ type: 'ILLEGAL_GENERATION' })
      await expect(beat({})).resolves.toMatchObject({ errorCode: 0 })

      watch(join(client(), { groupInstanceId: 'b' }))
      await instanceBJoined()
      expect(coordinator.describe().state).toBe(STATES.PREPARING)
      await expect(beat({})).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS' })
    })
  })

  // Models GroupMetadataManager (Kafka 4.4.0 lines 9049-9181).
  describe('LeaveGroup', () => {
    test("an empty member id with an instance id removes whoever holds the instance, whoever sends it, and the holder's next heartbeat is answered 25", async () => {
      const a = await stableLeader()

      const answer = await client().leaveGroup({
        groupId: GROUP,
        members: [{ memberId: '', groupInstanceId: 'a', reason: null }],
      })

      expect(answer.members).toEqual([{ memberId: '', groupInstanceId: 'a', errorCode: 0 }])
      expect(coordinator.describe().members).toEqual([])
      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'UNKNOWN_MEMBER_ID' })
    })

    test('a leave naming a replaced member id with its instance is answered 82 and removes nobody', async () => {
      const a = await stableLeader()
      const successor = await join(client(), { groupInstanceId: 'a' })

      await expect(
        a.broker.leaveGroup({ groupId: GROUP, memberId: a.memberId, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'FENCED_INSTANCE_ID' })
      expect(coordinator.describe().members).toEqual([
        expect.objectContaining({ memberId: successor.memberId, groupInstanceId: 'a' }),
      ])
    })

    test('a pending member id leaves without having joined, and the same id is unknown afterwards', async () => {
      const broker = client()
      let pending = null
      const options = {
        onMemberIdRequired: (id) => (pending = id),
        guard: () => (pending ? new Error('stopped after the member id') : null),
      }
      await expect(join(broker, {}, options)).rejects.toThrow('stopped after the member id')
      expect(coordinator.describe().pending).toEqual([pending])

      await expect(
        broker.leaveGroup({ groupId: GROUP, memberId: pending, groupInstanceId: null })
      ).resolves.toMatchObject({ errorCode: 0 })
      expect(coordinator.describe().pending).toEqual([])
      await expect(
        broker.leaveGroup({ groupId: GROUP, memberId: pending, groupInstanceId: null })
      ).rejects.toMatchObject({ type: 'UNKNOWN_MEMBER_ID' })
    })

    test('a leave of a member whose JoinGroup is parked answers that JoinGroup 25', async () => {
      await stableLeader()
      const b = client()
      const bJoin = watch(join(b, { groupInstanceId: 'b' }))
      await instanceBJoined()
      const bId = coordinator.describe().members[1].memberId
      expect(coordinator.describe().awaitingJoin).toEqual([bId])

      await client().leaveGroup({
        groupId: GROUP,
        members: [{ memberId: bId, groupInstanceId: 'b', reason: null }],
      })

      await expect(bJoin.promise).rejects.toMatchObject({ type: 'UNKNOWN_MEMBER_ID' })
    })
  })

  // Models GroupMetadataManager (Kafka 4.4.0 lines 7597-7668).
  describe('session expiry', () => {
    test('expireSession keeps a member that awaits its SyncGroup, and removes it once it does not, starting a rebalance', async () => {
      const { a, b } = await completingPair()
      const bSync = await followerSync(b)

      expect(coordinator.expireSession(b.memberId)).toBe(false)
      await sync(a.broker, {
        memberId: a.memberId,
        generationId: 2,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId: b.memberId, memberAssignment: PLAN_B }],
      })
      await expect(bSync.promise).resolves.toMatchObject({ memberAssignment: PLAN_B })

      expect(coordinator.expireSession(b.memberId)).toBe(true)
      expect(coordinator.describe()).toMatchObject({
        state: STATES.PREPARING,
        members: [{ memberId: a.memberId }],
      })
      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 2, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS' })
    })
  })

  describe('the three steps of a request', () => {
    test('a JoinGroup held before acceptance changes nothing until it is released', async () => {
      const a = await stableLeader()
      const held = coordinator.hold('JoinGroup', 'acceptance')
      const bJoin = watch(join(client(), { groupInstanceId: 'b' }))

      await expect(held.reached).resolves.toMatchObject({ groupInstanceId: 'b' })
      expect(coordinator.describe()).toMatchObject({ state: STATES.STABLE, generationId: 1 })
      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ errorCode: 0 })

      held.release()
      await instanceBJoined()
      const bId = coordinator.describe().members[1].memberId
      expect(coordinator.describe()).toMatchObject({
        state: STATES.PREPARING,
        awaitingJoin: [bId],
      })
      expect(bJoin.settled()).toBe(false)
    })

    test('a LeaveGroup held after acceptance has already removed the member: the client gives up and the removal stands', async () => {
      const a = await stableLeader()
      const held = coordinator.hold('LeaveGroup', 'reply')
      const leaver = coordinator.connect()
      const leave = watch(
        leaver.broker.leaveGroup({ groupId: GROUP, memberId: a.memberId, groupInstanceId: 'a' })
      )

      await held.reached
      expect(coordinator.describe().members).toEqual([])
      await leaver.close()
      held.release()

      await expect(leave.promise).rejects.toThrow()
      expect(coordinator.describe()).toMatchObject({ state: STATES.EMPTY, members: [] })
    })
  })

  describe('reply faults', () => {
    test('a faulted SyncGroup reply leaves the stored plan alone: the next SyncGroup of the member gets the stored bytes', async () => {
      const a = await stableLeader()
      coordinator.faultNextReply(
        'SyncGroup',
        (answer) => ({ ...answer, memberAssignment: Buffer.from([0]) }),
        { memberId: a.memberId }
      )

      const fields = { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' }
      await expect(sync(a.broker, fields)).resolves.toMatchObject({
        memberAssignment: Buffer.from([0]),
      })
      await expect(sync(a.broker, fields)).resolves.toMatchObject({ memberAssignment: PLAN_A })
    })

    test('a SyncGroup reply edited in place leaves the stored plan alone: the next SyncGroup of the member gets the stored bytes', async () => {
      const a = await stableLeader()
      coordinator.faultNextReply(
        'SyncGroup',
        (answer) => {
          answer.memberAssignment[0] ^= 0xff
          return answer
        },
        { memberId: a.memberId }
      )

      const fields = { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' }
      const faulted = await sync(a.broker, fields)

      expect(faulted.memberAssignment).not.toEqual(PLAN_A)
      await expect(sync(a.broker, fields)).resolves.toMatchObject({ memberAssignment: PLAN_A })
      expect(coordinator.describe().members[0].assignment).toEqual(PLAN_A)
    })

    test("a JoinGroup reply edited in place leaves the member's stored metadata alone: the leader's next answer still carries the bytes it offered", async () => {
      const broker = client()
      coordinator.faultNextReply('JoinGroup', (answer) => {
        answer.members[0].memberMetadata.fill(0)
        return answer
      })

      const faulted = await join(broker, { groupInstanceId: 'a' })
      expect(faulted.members[0].memberMetadata).not.toEqual(METADATA)

      const again = await join(broker, { memberId: faulted.memberId, groupInstanceId: 'a' })
      expect(again.members[0].memberMetadata).toEqual(METADATA)
      expect(again.generationId).toBe(faulted.generationId)
    })
  })

  describe('what the coordinator hands out is a copy', () => {
    test('a describe() snapshot edited in place leaves the stored plan alone', async () => {
      const a = await stableLeader()

      coordinator.describe().members[0].assignment.fill(0)

      await expect(
        sync(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_A })
      expect(coordinator.describe().members[0].assignment).toEqual(PLAN_A)
    })

    test('a recorded request edited in place leaves the stored plan alone', async () => {
      const a = await stableLeader()

      for (const { request } of coordinator.requests) {
        for (const { memberAssignment } of request.groupAssignment ?? []) memberAssignment.fill(0)
      }

      await expect(
        sync(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_A })
    })

    test("a SyncGroup request edited in place while its acceptance is held leaves the leader's plan and identity as the client sent them", async () => {
      const broker = client()
      const { memberId, generationId } = await join(broker, { groupInstanceId: 'a' })
      const held = coordinator.hold('SyncGroup', 'acceptance')
      const leaderSync = sync(broker, {
        memberId,
        generationId,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId, memberAssignment: PLAN_A }],
      })

      const request = await held.reached
      request.groupAssignment[0].memberAssignment.fill(0)
      request.groupAssignment[0].memberId = 'nobody'
      request.memberId = 'nobody'
      request.generationId = 99
      held.release()

      await expect(leaderSync).resolves.toMatchObject({ memberAssignment: PLAN_A })
      expect(coordinator.describe().members[0].assignment).toEqual(PLAN_A)
      await expect(
        sync(broker, { memberId, generationId, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_A })
    })

    test("a JoinGroup request edited in place while its acceptance is held leaves the member's protocol metadata and instance as the client sent them", async () => {
      const broker = client()
      const held = coordinator.hold('JoinGroup', 'acceptance')
      const joining = join(broker, { groupInstanceId: 'a' })

      const request = await held.reached
      request.groupProtocols[0].metadata.fill(0)
      request.groupProtocols[0].name = 'Other'
      request.groupInstanceId = 'z'
      held.release()

      const answer = await joining
      expect(answer.groupProtocol).toBe(PROTOCOL)
      expect(answer.members[0]).toMatchObject({ groupInstanceId: 'a', memberMetadata: METADATA })
      expect(coordinator.describe().members[0].groupInstanceId).toBe('a')
    })

    test('a request handed to whenAccepted, or to its match function, edited in place leaves what the next observer sees alone', async () => {
      const broker = client()
      const joining = join(broker, { groupInstanceId: 'a' })
      const seen = await coordinator.whenAccepted('JoinGroup', (request) => {
        request.groupProtocols[0].metadata.fill(0)
        return true
      })
      seen.groupProtocols[0].name = 'Other'
      await joining

      const again = await coordinator.whenAccepted('JoinGroup')
      expect(again.groupProtocols[0]).toEqual({ name: PROTOCOL, metadata: METADATA })
    })

    test('the accepted history edited in place leaves what whenAccepted later matches and returns alone', async () => {
      await join(client(), { groupInstanceId: 'a' })
      const recorded = coordinator.accepted.length
      const [record] = coordinator.accepted
      record.api = 'LeaveGroup'
      record.request.groupInstanceId = 'z'
      record.request.groupProtocols[0].metadata.fill(0)
      coordinator.accepted.push({ api: 'JoinGroup', request: { groupInstanceId: 'z' } })

      const original = await coordinator.whenAccepted(
        'JoinGroup',
        ({ groupInstanceId }) => groupInstanceId === 'a'
      )
      expect(original.groupProtocols[0]).toEqual({ name: PROTOCOL, metadata: METADATA })
      expect(coordinator.accepted).toHaveLength(recorded)
      expect(coordinator.accepted[0]).toMatchObject({
        api: 'JoinGroup',
        request: { groupInstanceId: 'a' },
      })
    })
    test('backing-store mutation of a small stored assignment or held request leaves coordinator state isolated', async () => {
      const broker = client()
      const { memberId, generationId } = await join(broker, { groupInstanceId: 'a' })
      const held = coordinator.hold('SyncGroup', 'acceptance')
      const leaderSync = sync(broker, {
        memberId,
        generationId,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId, memberAssignment: PLAN_A }],
      })

      const heldRequest = await held.reached
      const recordedSync = coordinator.requests.find(({ api }) => api === 'SyncGroup').request
      const heldBytes = heldRequest.groupAssignment[0].memberAssignment
      const recordedBytes = recordedSync.groupAssignment[0].memberAssignment
      expect(heldBytes.byteOffset).toBe(0)
      expect(heldBytes.buffer.byteLength).toBe(PLAN_A.length)
      expect(recordedBytes.byteOffset).toBe(0)
      expect(recordedBytes.buffer.byteLength).toBe(PLAN_A.length)
      expect(heldBytes.buffer).not.toBe(recordedBytes.buffer)

      new Uint8Array(heldBytes.buffer).fill(0)
      new Uint8Array(recordedBytes.buffer).fill(0xff)
      held.release()

      await expect(leaderSync).resolves.toMatchObject({ memberAssignment: PLAN_A })
      const snapshot = coordinator.describe().members[0].assignment
      expect(snapshot.byteOffset).toBe(0)
      expect(snapshot.buffer.byteLength).toBe(PLAN_A.length)
      expect(snapshot).toEqual(PLAN_A)

      new Uint8Array(snapshot.buffer).fill(0)
      await expect(
        sync(broker, { memberId, generationId, groupInstanceId: 'a' })
      ).resolves.toMatchObject({ memberAssignment: PLAN_A })
      expect(coordinator.describe().members[0].assignment).toEqual(PLAN_A)
    })
  })

  // Models GroupMetadataManager pending-sync expiry (Kafka 4.0.0 lines 4613-4634, 4.4.0 lines 7456-7488).
  describe('pending-SyncGroup deadline', () => {
    /**
     * Completes a two-member join (leader `a`, follower `b`) with `rebalanceTimeout: 5000` under
     * fake time, leaving both members in `pendingSync`.
     * @returns {Promise<{ a: object, b: object }>}
     */
    const completingPairTimed = async () => {
      const aBroker = client()
      const aJoin = join(aBroker, { groupInstanceId: 'a', rebalanceTimeout: 5000 })
      const aAnswer = await aJoin
      await sync(aBroker, {
        memberId: aAnswer.memberId,
        generationId: aAnswer.generationId,
        groupInstanceId: 'a',
        groupAssignment: [{ memberId: aAnswer.memberId, memberAssignment: PLAN_A }],
      })

      const bBroker = client()
      const bJoin = join(bBroker, { groupInstanceId: 'b', rebalanceTimeout: 5000 })
      await instanceBJoined()
      const aRejoin = join(aBroker, {
        memberId: aAnswer.memberId,
        groupInstanceId: 'a',
        rebalanceTimeout: 5000,
      })
      const [aNext, bNext] = await Promise.all([aRejoin, bJoin])
      return {
        a: { broker: aBroker, memberId: aNext.memberId, answer: aNext },
        b: { broker: bBroker, memberId: bNext.memberId, answer: bNext },
      }
    }

    test('removes a leader that withholds SyncGroup even while it keeps heartbeating, answers a parked follower with 27, and lets the follower lead the next generation', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        const { a, b } = await completingPairTimed()
        const bSync = await followerSync(b)

        await expect(
          heartbeat(a.broker, { memberId: a.memberId, generationId: 2, groupInstanceId: 'a' })
        ).resolves.toMatchObject({ errorCode: 0 })

        await jest.advanceTimersByTimeAsync(4999)
        expect(bSync.settled()).toBe(false)
        expect(coordinator.describe().state).toBe(STATES.COMPLETING)

        await jest.advanceTimersByTimeAsync(1)
        await expect(bSync.promise).rejects.toMatchObject({
          type: 'REBALANCE_IN_PROGRESS',
          code: 27,
        })
        expect(coordinator.describe()).toMatchObject({
          state: STATES.PREPARING,
          leaderId: b.memberId,
          members: [{ memberId: b.memberId, groupInstanceId: 'b' }],
        })

        const bNext = await join(b.broker, {
          memberId: b.memberId,
          groupInstanceId: 'b',
          rebalanceTimeout: 5000,
        })
        expect(bNext).toMatchObject({
          generationId: 3,
          leaderId: b.memberId,
          memberId: b.memberId,
        })
      } finally {
        jest.useRealTimers()
      }
    })

    test('removes a late follower that never sends SyncGroup after the leader makes the group stable, and triggers a rebalance', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        const { a, b } = await completingPairTimed()
        await expect(
          sync(a.broker, {
            memberId: a.memberId,
            generationId: 2,
            groupInstanceId: 'a',
            groupAssignment: [
              { memberId: a.memberId, memberAssignment: PLAN_A },
              { memberId: b.memberId, memberAssignment: PLAN_B },
            ],
          })
        ).resolves.toMatchObject({ memberAssignment: PLAN_A })
        expect(coordinator.describe().state).toBe(STATES.STABLE)

        await jest.advanceTimersByTimeAsync(4999)
        expect(coordinator.describe().state).toBe(STATES.STABLE)
        expect(coordinator.describe().members).toHaveLength(2)

        await jest.advanceTimersByTimeAsync(1)
        expect(coordinator.describe()).toMatchObject({
          state: STATES.PREPARING,
          leaderId: a.memberId,
          members: [{ memberId: a.memberId, groupInstanceId: 'a' }],
        })
        await expect(
          heartbeat(a.broker, { memberId: a.memberId, generationId: 2, groupInstanceId: 'a' })
        ).rejects.toMatchObject({ type: 'REBALANCE_IN_PROGRESS', code: 27 })
      } finally {
        jest.useRealTimers()
      }
    })

    test('advances the generation through prepareRebalance and completeJoin before entering Empty when every pending member expires', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        await completingPairTimed()
        expect(coordinator.describe()).toMatchObject({
          state: STATES.COMPLETING,
          generationId: 2,
        })

        await jest.advanceTimersByTimeAsync(4999)
        expect(coordinator.describe()).toMatchObject({
          state: STATES.COMPLETING,
          generationId: 2,
        })

        await jest.advanceTimersByTimeAsync(1)
        expect(coordinator.describe()).toMatchObject({
          state: STATES.EMPTY,
          generationId: 3,
          leaderId: null,
          protocolName: null,
          members: [],
        })

        const cNext = await join(client(), {
          groupInstanceId: 'c',
          rebalanceTimeout: 5000,
        })
        expect(cNext).toMatchObject({
          generationId: 4,
          leaderId: cNext.memberId,
        })
      } finally {
        jest.useRealTimers()
      }
    })

    test('cancels the pending-SyncGroup deadline once all members sync', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      const setTimeoutSpy = jest.spyOn(global, 'setTimeout')
      const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout')
      try {
        const { a, b } = await completingPairTimed()
        const deadlineHandle = setTimeoutSpy.mock.results.at(-1).value
        expect(jest.getTimerCount()).toBe(1)
        clearTimeoutSpy.mockClear()

        const bSync = await followerSync(b)
        await sync(a.broker, {
          memberId: a.memberId,
          generationId: 2,
          groupInstanceId: 'a',
          groupAssignment: [
            { memberId: a.memberId, memberAssignment: PLAN_A },
            { memberId: b.memberId, memberAssignment: PLAN_B },
          ],
        })
        await expect(bSync.promise).resolves.toMatchObject({ memberAssignment: PLAN_B })
        expect(clearTimeoutSpy).toHaveBeenCalledWith(deadlineHandle)
        expect(jest.getTimerCount()).toBe(0)

        await jest.advanceTimersByTimeAsync(10000)
        expect(coordinator.describe()).toMatchObject({
          state: STATES.STABLE,
          generationId: 2,
        })
        expect(coordinator.describe().members).toHaveLength(2)
      } finally {
        clearTimeoutSpy.mockRestore()
        setTimeoutSpy.mockRestore()
        jest.useRealTimers()
      }
    })

    test('cancels the pending-SyncGroup deadline handle directly on rebalance and on unload while a deadline remains pending', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      const setTimeoutSpy = jest.spyOn(global, 'setTimeout')
      const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout')
      try {
        await completingPairTimed()
        const rebalanceDeadlineHandle = setTimeoutSpy.mock.results.at(-1).value
        expect(jest.getTimerCount()).toBe(1)
        clearTimeoutSpy.mockClear()

        const cJoin = watch(join(client(), { groupInstanceId: 'c', rebalanceTimeout: 5000 }))
        await coordinator.whenAccepted(
          'JoinGroup',
          ({ groupInstanceId }) => groupInstanceId === 'c'
        )
        expect(clearTimeoutSpy).toHaveBeenCalledWith(rebalanceDeadlineHandle)
        await coordinator.close()
        await expect(cJoin.promise).rejects.toThrow()

        coordinator = new ClassicGroupCoordinator({ groupId: GROUP })
        await completingPairTimed()
        const unloadDeadlineHandle = setTimeoutSpy.mock.results.at(-1).value
        expect(jest.getTimerCount()).toBe(1)
        clearTimeoutSpy.mockClear()

        coordinator.unload()
        expect(clearTimeoutSpy).toHaveBeenCalledWith(unloadDeadlineHandle)
        expect(jest.getTimerCount()).toBe(0)
      } finally {
        clearTimeoutSpy.mockRestore()
        setTimeoutSpy.mockRestore()
        jest.useRealTimers()
      }
    })
  })

  // Models GroupMetadataManager (Kafka 4.4.0 onUnloaded).
  describe('unload', () => {
    test('unloading answers a parked JoinGroup with 16, and every later request too', async () => {
      const a = await stableLeader()
      const bJoin = watch(join(client(), { groupInstanceId: 'b' }))
      await instanceBJoined()
      expect(coordinator.describe().awaitingJoin).toHaveLength(1)

      coordinator.unload()

      // kafkajs names code 16 NOT_COORDINATOR_FOR_GROUP.
      const notCoordinator = { type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 }
      await expect(bJoin.promise).rejects.toMatchObject(notCoordinator)
      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject(notCoordinator)
    })

    test('teardown answers a request held at acceptance with 16, releases a decided reply held at reply, settles unreached queued gates with null, and releases unmatched whenAccepted observers on close', async () => {
      const notCoordinator = { type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 }
      const a = await stableLeader()

      // Acceptance-stage gate: unload releases it into accept(), which answers 16.
      const acceptGate = coordinator.hold('Heartbeat', 'acceptance')
      const queuedGate = coordinator.hold('LeaveGroup', 'acceptance')
      const unmatchedObserver = coordinator.whenAccepted('LeaveGroup', () => false)
      const acceptHb = watch(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      )
      await acceptGate.reached

      coordinator.unload()
      await expect(acceptHb.promise).rejects.toMatchObject(notCoordinator)
      await expect(queuedGate.reached).resolves.toBeNull()

      await coordinator.close()
      await expect(unmatchedObserver).resolves.toBeNull()
      expect(coordinator.acceptWaiters).toHaveLength(0)

      // Reply-stage gate: the answer was already decided before unload, so unload delivers it.
      coordinator = new ClassicGroupCoordinator({ groupId: GROUP })
      const b = await stableLeader()
      const replyGate = coordinator.hold('Heartbeat', 'reply')
      const replyHb = watch(
        heartbeat(b.broker, { memberId: b.memberId, generationId: 1, groupInstanceId: 'a' })
      )
      await replyGate.reached

      coordinator.unload()
      await expect(replyHb.promise).resolves.toMatchObject({ errorCode: 0 })
    })

    test('late hold() after unload() or close() settles reached immediately with null and does not park a subsequent request', async () => {
      const a = await stableLeader()

      coordinator.unload()

      const lateAccept = coordinator.hold('Heartbeat', 'acceptance')
      const lateReply = coordinator.hold('Heartbeat', 'reply')
      await expect(lateAccept.reached).resolves.toBeNull()
      await expect(lateReply.reached).resolves.toBeNull()
      lateAccept.release()
      lateReply.release()
      expect(coordinator.gates).toHaveLength(0)

      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject({ type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 })

      await coordinator.close()
      const afterClose = coordinator.hold('JoinGroup', 'acceptance')
      await expect(afterClose.reached).resolves.toBeNull()
      afterClose.release()
      expect(coordinator.gates).toHaveLength(0)
    })

    test('late expireSession() after unload() on a stable two-member group is inert and schedules no timers', async () => {
      jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
      try {
        const { a, b } = await completingPair()
        const bSync = await followerSync(b)
        await sync(a.broker, {
          memberId: a.memberId,
          generationId: 2,
          groupInstanceId: 'a',
          groupAssignment: [
            { memberId: a.memberId, memberAssignment: PLAN_A },
            { memberId: b.memberId, memberAssignment: PLAN_B },
          ],
        })
        await expect(bSync.promise).resolves.toMatchObject({ memberAssignment: PLAN_B })
        expect(jest.getTimerCount()).toBe(0)

        const before = coordinator.describe()
        coordinator.unload()

        expect(coordinator.expireSession(b.memberId)).toBe(false)
        expect(jest.getTimerCount()).toBe(0)
        expect(coordinator.describe()).toEqual(before)

        await coordinator.close()
        expect(coordinator.expireSession(b.memberId)).toBe(false)
        expect(jest.getTimerCount()).toBe(0)
        expect(coordinator.describe()).toEqual(before)
      } finally {
        jest.useRealTimers()
      }
    })

    test('close() while an acceptance or reply gate is actively held releases cleanly without hanging', async () => {
      const a = await stableLeader()
      const acceptGate = coordinator.hold('Heartbeat', 'acceptance')
      const acceptHb = watch(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      )
      await expect(acceptGate.reached).resolves.toMatchObject({ memberId: a.memberId })
      expect(coordinator.held.size).toBe(1)

      await coordinator.close()
      await expect(acceptHb.promise).rejects.toThrow()
      expect(coordinator.held.size).toBe(0)

      coordinator = new ClassicGroupCoordinator({ groupId: GROUP })
      const b = await stableLeader()
      const replyGate = coordinator.hold('Heartbeat', 'reply')
      const replyHb = watch(
        heartbeat(b.broker, { memberId: b.memberId, generationId: 1, groupInstanceId: 'a' })
      )
      await expect(replyGate.reached).resolves.toMatchObject({ memberId: b.memberId })
      expect(coordinator.held.size).toBe(1)

      await coordinator.close()
      await expect(replyHb.promise).rejects.toThrow()
      expect(coordinator.held.size).toBe(0)
    })

    test('unload() clears queued reply faults and ignores late faultNextReply() calls so post-unload heartbeats still receive 16', async () => {
      const notCoordinator = { type: 'NOT_COORDINATOR_FOR_GROUP', code: 16 }
      const a = await stableLeader()

      coordinator.faultNextReply('Heartbeat', () => ({ errorCode: 0 }))
      expect(coordinator.faults).toHaveLength(1)

      coordinator.unload()
      expect(coordinator.faults).toHaveLength(0)

      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject(notCoordinator)

      coordinator.faultNextReply('Heartbeat', () => ({ errorCode: 0 }))
      expect(coordinator.faults).toHaveLength(0)

      await expect(
        heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
      ).rejects.toMatchObject(notCoordinator)
    })

    test('close() refuses reconnection from a retained broker and rejects late connect() calls without dialing a live socket', async () => {
      const connectSpy = jest.spyOn(Connection.prototype, 'connect')
      try {
        const a = await stableLeader()
        const requestsBeforeClose = coordinator.requests.length
        const connectionsBeforeClose = coordinator.connections.length
        const dialsBeforeClose = connectSpy.mock.calls.length
        expect(dialsBeforeClose).toBeGreaterThan(0)
        expect(a.broker.isConnected()).toBe(true)

        await coordinator.close()
        expect(a.broker.isConnected()).toBe(false)

        await expect(
          heartbeat(a.broker, { memberId: a.memberId, generationId: 1, groupInstanceId: 'a' })
        ).rejects.toBeInstanceOf(KafkaJSConnectionClosedError)
        expect(a.broker.isConnected()).toBe(false)
        expect(coordinator.requests).toHaveLength(requestsBeforeClose)
        expect(connectSpy).toHaveBeenCalledTimes(dialsBeforeClose)

        expect(() => coordinator.connect()).toThrow(KafkaJSConnectionClosedError)
        expect(coordinator.connections).toHaveLength(connectionsBeforeClose)
        expect(connectSpy).toHaveBeenCalledTimes(dialsBeforeClose)
      } finally {
        connectSpy.mockRestore()
      }
    })
  })
})
