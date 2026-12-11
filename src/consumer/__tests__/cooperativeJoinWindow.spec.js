jest.mock('../fetchManager', () => {
  const actual = jest.requireActual('../fetchManager')
  const starts = { count: 0 }
  const counted = (...args) => {
    const manager = actual(...args)
    const start = manager.start
    manager.start = (...rest) => {
      starts.count += 1
      return start(...rest)
    }
    return manager
  }
  counted.starts = starts
  return counted
})

const { Kafka, PartitionAssigners } = require('../../../index')
const { KafkaJSCommitFailedError } = require('../../errors')
const createFetchManager = require('../fetchManager')
const ConsumerGroup = require('../consumerGroup')
const Runner = require('../runner')
const OffsetManager = require('../offsetManager')
const { MemberAssignment } = require('../assignerProtocol')
const { createScriptedCluster, groupScript } = require('../../../testHelpers/scriptedCluster')
const { prepareRecordBatches, buildRecordBatch, TOPIC } = require('./fixtures/fetchHarness')
const { waitForCondition } = require('./fixtures/liveScenario')

const OFFSET_OUT_OF_RANGE = 1
const ILLEGAL_GENERATION = 22
const UNKNOWN_MEMBER_ID = 25
const REBALANCE_IN_PROGRESS = 27
const NODES = [{ id: 0, host: 'node0', port: 9092 }]
const MEMBER = 'member-1'
const KEPT = [0, 1]
const REVOKED = 2
/** How long a parked group request holds the round open, in milliseconds. */
const PARKED_MS = 1000

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

/** Polls until `predicate` holds, and fails naming `what` when it never does. */
const until = async (predicate, what) => {
  if (!(await waitForCondition(predicate, { attempts: 600, delay: 5 }))) {
    throw new Error(`${what} did not happen`)
  }
}

/** Waits for a promise, failing with `what` after `ms` instead of leaving the test to time out. */
const within = (promise, ms, what) => {
  let timer
  const timeout = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} did not happen within ${ms} ms`)), ms)
  })
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer))
}

/**
 * A cooperative member over the scripted cluster, consuming three partitions whose Fetch answers
 * always carry the next record. While the test parks a JoinGroup or a SyncGroup, the coordinator
 * answers no OffsetCommit and no Heartbeat, as a broker that reads one request per connection at a
 * time does (its coordinator connection is busy with the parked request).
 */
describe('Consumer > a classic cooperative round parked at the coordinator', () => {
  let records
  let consumer
  let cluster
  let state
  const teardown = []

  beforeAll(async () => {
    await prepareRecordBatches()
    records = []
    for (let offset = 0; offset < 3000; offset++) {
      records.push(await buildRecordBatch({ firstOffset: String(offset) }))
    }
  })

  afterEach(async () => {
    for (const step of teardown.splice(0).reverse()) {
      try {
        step()
      } catch (_) {}
    }
    if (state) state.muted = null
    await consumer?.disconnect().catch(() => {})
    consumer = null
    jest.restoreAllMocks()
  })

  const requests = (api) => cluster.requests().filter((request) => request.api === api)
  const names = (request, partition) =>
    request.fields.topics.some(({ partitions }) =>
      partitions.some((entry) => entry.partition === partition)
    )

  /**
   * Starts the member over a new cluster and waits for a record on every partition. The cluster
   * keeps the offsets it was asked to commit, by partition, and OffsetFetch answers with them;
   * while `state.crashed` is set it records none. Fetch serves up to `state.end[partition]` when
   * `state.end` is set, and answers OFFSET_OUT_OF_RANGE for `state.outOfRange.partition` from
   * `state.outOfRange.from` on. The next SyncGroup answers an assignment the member refuses while
   * `state.refuseSync` is set.
   * @param {{ autoCommit?: boolean, autoCommitInterval?: number, autoCommitThreshold?: number }}
   *   [runOptions] the `run` options over the defaults
   * @param {MemberOptions} [memberOptions]
   * @returns {Promise<{ deliveries: object[], joins: object[], crashes: object[] }>}
   */
  const startMember = async (runOptions = {}, memberOptions = {}) => {
    state = {
      generation: 0,
      leader: true,
      assignment: [0, 1, REVOKED],
      feeding: true,
      muted: null,
      committed: {},
      crashed: false,
      end: null,
    }
    const serves = (partition, offset) =>
      state.feeding && (state.end === null || offset <= state.end[partition])
    cluster = groupScript(createScriptedCluster({ nodes: NODES }), { partitions: 3 })
      .answer('JoinGroup', ({ protocolType, groupProtocols: [protocol] }) => ({
        protocolType,
        memberId: MEMBER,
        generationId: ++state.generation,
        leaderId: state.leader ? MEMBER : 'other-member',
        groupProtocol: protocol.name,
        members: state.leader
          ? [{ memberId: MEMBER, groupInstanceId: null, memberMetadata: protocol.metadata }]
          : [],
      }))
      .answer('SyncGroup', () => {
        if (state.refuseSync) {
          state.refuseSync = false
          // Shorter than its version: the member refuses it.
          return { memberAssignment: '00' }
        }
        return {
          memberAssignment: MemberAssignment.encode({
            version: 1,
            assignment: { [TOPIC]: state.assignment },
          }).toString('hex'),
        }
      })
      .answer('Fetch', async ({ topics }) => {
        await sleep(10)
        return {
          partitions: topics[0].partitions.map(({ partition, fetchOffset }) => {
            const offset = Number(fetchOffset)
            const outOfRange = state.outOfRange
            if (outOfRange?.partition === partition && offset >= outOfRange.from) {
              outOfRange.answered = true
              return { partition, errorCode: OFFSET_OUT_OF_RANGE, records: false }
            }
            return {
              partition,
              errorCode: 0,
              records: (serves(partition, offset) && records[offset]) || false,
            }
          }),
        }
      })
      .answer('OffsetCommit', async ({ topics }) => {
        await state.muted
        for (const entry of topics) {
          for (const { partition, offset } of entry.partitions) {
            if (!state.crashed) state.committed[partition] = offset
          }
        }
        return {
          topics: topics.map((entry) => ({
            topic: entry.topic,
            partitions: entry.partitions.map(({ partition }) => ({ partition, errorCode: 0 })),
          })),
        }
      })
      .answer('OffsetFetch', ({ groupId, topics }) => ({
        groupId,
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({
            partition,
            offset: state.committed[partition] ?? '-1',
            leaderEpoch: -1,
            metadata: null,
            errorCode: 0,
          })),
        })),
      }))
      .answer('Heartbeat', async () => {
        await state.muted
        return {}
      })
    return joinMember(runOptions, memberOptions)
  }

  /**
   * @typedef {object} MemberOptions
   * @property {boolean} [waitForRecords=true] whether to wait for a record on every partition
   * @property {string|null} [offsetReset] the subscription's reset policy; `fromBeginning` when
   *   absent
   * @property {object[]} [assigners] the partition assigners; cooperative sticky by default
   */

  /**
   * Starts a member of the group over the current cluster.
   * @param {object} runOptions the `run` options over the defaults
   * @param {MemberOptions} [options]
   * @returns {Promise<{ deliveries: object[], joins: object[], crashes: object[] }>}
   */
  const joinMember = async (
    runOptions,
    {
      waitForRecords = true,
      offsetReset = null,
      assigners = [PartitionAssigners.cooperativeSticky],
    } = {}
  ) => {
    consumer = new Kafka(cluster.kafkaOptions({ requestTimeout: 20000 })).consumer({
      groupId: 'join-window',
      heartbeatInterval: 100,
      maxWaitTimeInMs: 20,
      partitionAssigners: assigners,
    })
    const deliveries = []
    const joins = []
    const crashes = []
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => joins.push(payload))
    consumer.on(consumer.events.CRASH, ({ payload }) => crashes.push(payload))
    await consumer.connect()
    await consumer.subscribe({
      topic: TOPIC,
      ...(offsetReset ? { offsetReset } : { fromBeginning: true }),
    })
    await consumer.run({
      ...runOptions,
      eachMessage: async ({ partition, message }) => {
        deliveries.push({ partition, offset: Number(message.offset), at: performance.now() })
        await state.onMessage?.({ partition, message })
      },
    })
    if (waitForRecords) {
      await until(
        () => [0, 1, REVOKED].every((p) => deliveries.some(({ partition }) => partition === p)),
        'a record on every partition'
      )
    }
    return { deliveries, joins, crashes }
  }

  /**
   * Starts a rebalance whose `park`ed request the coordinator holds, with the coordinator
   * connection muted while it is held. The round keeps partitions 0 and 1 and revokes 2.
   * @param {'JoinGroup'|'SyncGroup'} park the leader's JoinGroup or the follower's SyncGroup
   * @returns {Promise<{ start: number, commitsBefore: number, generation: number,
   *   release: () => void }>} `generation` is the one the parked round applies
   */
  const parkRound = async (park) => {
    state.leader = park === 'JoinGroup'
    state.assignment = KEPT
    const gate = cluster.schedule.hold({ api: park })
    let released = false
    let unmute
    const release = () => {
      if (released) return
      released = true
      gate.release()
      state.muted = null
      unmute?.()
    }
    teardown.push(release)
    cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: REBALANCE_IN_PROGRESS })
    await within(gate.arrived(), 5000, `the parked ${park}`)
    state.muted = new Promise((resolve) => {
      unmute = resolve
    })
    return {
      start: performance.now(),
      commitsBefore: requests('OffsetCommit').length,
      generation: park === 'JoinGroup' ? state.generation + 1 : state.generation,
      release,
    }
  }

  /** The last offset delivered on each partition. */
  const lastDelivered = (deliveries) =>
    Object.fromEntries(
      [0, 1, REVOKED].map((p) => [
        p,
        Math.max(...deliveries.filter(({ partition }) => partition === p).map((d) => d.offset)),
      ])
    )

  /**
   * The kept-partition deliveries in the second half of the parked window that began at `start`:
   * a handler path that awaits the parked coordinator has stalled by then.
   */
  const keptLate = (deliveries, start) =>
    deliveries.filter(
      ({ at, partition }) =>
        at >= start + PARKED_MS / 2 && at < start + PARKED_MS && KEPT.includes(partition)
    )

  /** The commit expected for each kept partition after its last delivery. */
  const keptCommits = (last) =>
    KEPT.map((p) => expect.objectContaining({ partition: p, offset: String(last[p] + 1) }))

  /**
   * Stops the records, lets the member finish what it fetched, ends the parked round and waits for
   * the commits that follow it to settle.
   * @returns {Promise<{ commitsInWindow: number, last: object, after: object[] }>}
   */
  const endRound = async ({ deliveries, commitsBefore, release }) => {
    state.feeding = false
    await sleep(300)
    const last = lastDelivered(deliveries)
    const beforeRelease = requests('OffsetCommit').length
    release()
    await until(
      () =>
        requests('OffsetCommit')
          .slice(beforeRelease)
          .some((r) => names(r, KEPT[0])),
      'the flush after the apply'
    )
    await sleep(300)
    return {
      commitsInWindow: beforeRelease - commitsBefore,
      last,
      after: requests('OffsetCommit').slice(beforeRelease),
    }
  }

  /** The commits of `after` naming a kept partition. */
  const flushesOf = (after) => after.filter((r) => KEPT.some((p) => names(r, p)))

  describe.each([
    ['the leader whose JoinGroup is parked', 'JoinGroup'],
    ['a follower whose SyncGroup is parked', 'SyncGroup'],
  ])('%s', (_, park) => {
    it('keeps delivering the kept partitions, sends no commit in the window and flushes once after the apply', async () => {
      const { deliveries, crashes } = await startMember()
      const parked = await parkRound(park)

      await sleep(PARKED_MS)
      const inWindow = keptLate(deliveries, parked.start)
      const { commitsInWindow, last, after } = await endRound({ deliveries, ...parked })

      const flushes = flushesOf(after)
      const releases = after.filter((r) => names(r, REVOKED))
      expect({ inWindow: inWindow.length >= 5, commitsInWindow, crashes }).toEqual({
        inWindow: true,
        commitsInWindow: 0,
        crashes: [],
      })
      expect(flushes).toHaveLength(1)
      expect(flushes[0].fields).toMatchObject({
        groupGenerationId: parked.generation,
        topics: [{ topic: TOPIC, partitions: expect.arrayContaining(keptCommits(last)) }],
      })
      expect(releases).toHaveLength(1)
      expect(releases[0].fields.topics[0].partitions).toEqual([
        expect.objectContaining({ partition: REVOKED, offset: String(last[REVOKED] + 1) }),
      ])
      expect(after.indexOf(releases[0])).toBeLessThan(after.indexOf(flushes[0]))
    }, 30000)

    it('keeps delivering while a heartbeat is due: the handler path sends no heartbeat in the window', async () => {
      const { deliveries } = await startMember({ autoCommit: false })
      // The handler path's `Runner#heartbeat` calls the group synchronously; the heartbeat timer,
      // which keeps the membership alive through the round, calls it on its own.
      let handlerPath = false
      const runnerHeartbeat = Runner.prototype.heartbeat
      jest.spyOn(Runner.prototype, 'heartbeat').mockImplementation(function (...args) {
        handlerPath = true
        try {
          return runnerHeartbeat.call(this, ...args)
        } finally {
          handlerPath = false
        }
      })
      const beats = []
      const groupHeartbeat = ConsumerGroup.prototype.heartbeat
      jest.spyOn(ConsumerGroup.prototype, 'heartbeat').mockImplementation(function (...args) {
        if (handlerPath && this.joinWindow.active) beats.push(new Error('in the window').stack)
        return groupHeartbeat.call(this, ...args)
      })
      const { start, release } = await parkRound(park)

      await sleep(PARKED_MS)
      const inWindow = keptLate(deliveries, start)
      const beatsInWindow = [...beats]
      release()

      expect({ delivered: inWindow.length >= 5, beatsInWindow }).toEqual({
        delivered: true,
        beatsInWindow: [],
      })
    }, 30000)
  })

  it.each([
    ['interval', { autoCommitInterval: 50 }],
    ['threshold', { autoCommitThreshold: 3 }],
  ])(
    'sends no %s commit in the window, then one flush',
    async (_, opts) => {
      const { deliveries } = await startMember(opts)
      const parked = await parkRound('SyncGroup')

      await sleep(PARKED_MS)
      const { commitsInWindow, last, after } = await endRound({ deliveries, ...parked })

      const [flush, ...more] = flushesOf(after)
      expect({ commitsInWindow, more }).toEqual({ commitsInWindow: 0, more: [] })
      expect(flush.fields.topics[0].partitions).toEqual(expect.arrayContaining(keptCommits(last)))
    },
    30000
  )

  it('holds user commits until the round knows its assignment, sends the kept ones in call order under the new generation and refuses the revoked one', async () => {
    await startMember({ autoCommit: false })
    const { commitsBefore, release } = await parkRound('SyncGroup')
    const answered = []
    const commit = (partition) =>
      consumer.commitOffsets([{ topic: TOPIC, partition, offset: '1' }]).then(() => {
        const sent = requests('OffsetCommit').find((r) => names(r, partition))
        answered.push({ partition, answered: sent?.answeredOrder != null })
      })
    const first = commit(0)
    const second = commit(1)
    const revoked = commit(REVOKED)
    revoked.catch(() => {})

    await sleep(300)
    const commitsInWindow = requests('OffsetCommit').length - commitsBefore
    release()
    await within(Promise.all([first, second]), 10000, 'the held commits')
    const refusal = await revoked.then(
      () => null,
      (error) => error
    )

    const sent = requests('OffsetCommit').slice(commitsBefore)
    expect(commitsInWindow).toBe(0)
    const partitionsOf = (r) => r.fields.topics[0].partitions.map(({ partition }) => partition)
    expect(sent.map(partitionsOf)).toEqual([[0], [1]])
    expect(sent.map((r) => r.fields.groupGenerationId)).toEqual([2, 2])
    expect(answered).toEqual([
      { partition: 0, answered: true },
      { partition: 1, answered: true },
    ])
    expect(refusal).toBeInstanceOf(KafkaJSCommitFailedError)
    expect(refusal.reason).toBe('stale-assignment')
  }, 30000)

  it('lets a held commit go before the revoke listener runs, so a listener awaiting it does not stall the round', async () => {
    let pending = null
    const { joins, crashes } = await startMember({
      autoCommit: false,
      rebalanceListener: { onPartitionsRevoked: () => pending },
    })
    const { commitsBefore, generation, release } = await parkRound('SyncGroup')
    state.onMessage = async ({ partition, message }) => {
      if (partition !== KEPT[0] || pending) return
      pending = consumer
        .commitOffsets([{ topic: TOPIC, partition, offset: String(Number(message.offset) + 1) }])
        .catch((error) => error)
      await pending
    }
    await until(() => pending !== null, 'a handler commit in the window')

    await sleep(300)
    const commitsInWindow = requests('OffsetCommit').length - commitsBefore
    release()
    await until(() => joins.length >= 2, 'the round after the release')

    const sent = requests('OffsetCommit')
      .slice(commitsBefore)
      .filter((r) => names(r, KEPT[0]))
    expect({ commitsInWindow, committed: await pending, crashes }).toEqual({
      commitsInWindow: 0,
      committed: undefined,
      crashes: [],
    })
    expect(sent[0].fields.groupGenerationId).toBe(generation)
  }, 30000)

  it('rejects a held commit whose round loses the membership, and sends nothing for it', async () => {
    const { crashes } = await startMember({ autoCommit: false })
    const { commitsBefore, release } = await parkRound('SyncGroup')
    const held = consumer.commitOffsets([{ topic: TOPIC, partition: KEPT[0], offset: '1' }]).then(
      () => null,
      (error) => error
    )
    let lost = false
    // Not muted: a scheduled answer goes around the answerer.
    cluster.schedule.once({ api: 'Heartbeat' }, () => {
      lost = true
      return { errorCode: UNKNOWN_MEMBER_ID }
    })
    await until(() => lost, 'a heartbeat answered UNKNOWN_MEMBER_ID in the window')

    release()
    const refusal = await within(held, 10000, 'the held commit to settle')
    await sleep(300)

    const sent = requests('OffsetCommit')
      .slice(commitsBefore)
      .filter((r) => names(r, KEPT[0]))
    expect(refusal).toBeInstanceOf(KafkaJSCommitFailedError)
    expect({ sent, crashes }).toEqual({ sent: [], crashes: [] })
  }, 30000)

  it('moves a held commit still in flight when the round renews its ownership to the renewed one', async () => {
    const { joins, crashes } = await startMember({ autoCommit: false })
    const { commitsBefore, generation, release } = await parkRound('SyncGroup')
    const commitGate = cluster.schedule.hold({
      api: 'OffsetCommit',
      match: (call) => names(call, KEPT[0]),
    })
    teardown.push(() => commitGate.release())
    const committed = consumer
      .commitOffsets([{ topic: TOPIC, partition: KEPT[0], offset: '1' }])
      .then(
        () => 'committed',
        (error) => error
      )

    await sleep(300)
    const commitsInWindow = requests('OffsetCommit').length - commitsBefore
    release()
    const sent = await within(commitGate.arrived(), 5000, 'the held commit on the wire')
    // GROUP_JOIN is emitted after the round renewed its ownership.
    await until(() => joins.length >= 2, 'the round to apply')
    commitGate.release()

    expect({ commitsInWindow, committed: await committed, crashes }).toEqual({
      commitsInWindow: 0,
      committed: 'committed',
      crashes: [],
    })
    expect(sent.fields.groupGenerationId).toBe(generation)
  }, 30000)

  /** Has the first handler for `partition` from here on run `call` once; `outcome()` settles it. */
  const callFromHandler = (partition, call) => {
    let pending = null
    state.onMessage = async ({ partition: delivered, message }) => {
      if (delivered !== partition || pending) return
      pending = call(message).then(
        (value) => ({ value }),
        (error) => ({ error })
      )
      await pending
    }
    return { started: () => pending !== null, outcome: () => pending }
  }

  describe('a handler of a partition the round revokes, under a revoke listener the apply waits on it for', () => {
    it.each([
      [
        'position() after a seek is refused when the round revokes it',
        () => {
          consumer.seek({ topic: TOPIC, partition: REVOKED, offset: '5' })
          return consumer.position({ topic: TOPIC, partition: REVOKED })
        },
        ({ error }) => expect(error).toMatchObject({ type: 'CONSUMER_STOPPING' }),
      ],
      [
        'consumer.committed() reads once the round has its assignment',
        () => consumer.committed([{ topic: TOPIC, partition: REVOKED }]),
        ({ value }) => expect(value).toEqual([expect.objectContaining({ partition: REVOKED })]),
      ],
      [
        'a held commit is refused for the revoked partition',
        () => consumer.commitOffsets([{ topic: TOPIC, partition: REVOKED, offset: '1' }]),
        ({ error }) => expect(error).toMatchObject({ reason: 'stale-assignment' }),
      ],
    ])(
      '%s, and the round applies without waiting for its deadline',
      async (_, read, check) => {
        const { joins, crashes } = await startMember({
          rebalanceListener: { onPartitionsRevoked: () => {} },
        })
        const parked = await parkRound('SyncGroup')
        const handler = callFromHandler(REVOKED, read)
        await until(handler.started, 'a read from a handler of the revoked partition')
        await sleep(300)
        let settled = false
        handler.outcome().then(() => (settled = true))
        await sleep(0)
        const settledInWindow = settled

        parked.release()
        await until(() => joins.length >= 2, 'the round to apply')

        expect({ settledInWindow, crashes }).toEqual({ settledInWindow: false, crashes: [] })
        check(await handler.outcome())
      },
      30000
    )
  })

  it('refuses a held commit at once when the round refuses its assignment, then verifies it in the same generation', async () => {
    const { joins, crashes } = await startMember({
      autoCommit: false,
      rebalanceListener: { onPartitionsLost: () => {} },
    })
    const parked = await parkRound('SyncGroup')
    const handler = callFromHandler(KEPT[0], (message) =>
      consumer.commitOffsets([
        { topic: TOPIC, partition: KEPT[0], offset: String(Number(message.offset) + 1) },
      ])
    )
    await until(handler.started, 'a handler commit in the window')
    const syncsFrom = requests('SyncGroup').length - 1
    state.refuseSync = true

    parked.release()
    const { error } = await within(handler.outcome(), 3000, 'the held commit to settle')
    await until(() => joins.length >= 2, 'the verified assignment to apply')

    const syncs = requests('SyncGroup').slice(syncsFrom)
    const sent = requests('OffsetCommit')
      .slice(parked.commitsBefore)
      .filter((r) => names(r, KEPT[0]))
    expect(error).toBeInstanceOf(KafkaJSCommitFailedError)
    expect({ reason: error.reason, sent, crashes }).toEqual({
      reason: 'membership-lost',
      sent: [],
      crashes: [],
    })
    expect(syncs.map((r) => r.fields.generationId)).toEqual([parked.generation, parked.generation])
  }, 30000)

  it.each([['stop'], ['disconnect']])(
    '%s inside the window refuses the held commit and read at once',
    async (close) => {
      const { crashes } = await startMember({ autoCommit: false })
      const parked = await parkRound('SyncGroup')
      const handler = callFromHandler(KEPT[0], (message) =>
        consumer.commitOffsets([
          { topic: TOPIC, partition: KEPT[0], offset: String(Number(message.offset) + 1) },
        ])
      )
      await until(handler.started, 'a handler commit in the window')
      const read = consumer.committed([{ topic: TOPIC, partition: KEPT[1] }]).then(
        () => null,
        (error) => error
      )
      await sleep(100)

      const closing = consumer[close]()
      const [{ error }, readError] = await within(
        Promise.all([handler.outcome(), read]),
        3000,
        'the held commit and read to settle while the round is parked'
      )
      parked.release()
      await within(closing, 10000, `the ${close}`)

      expect({ commit: error?.type, read: readError?.type, crashes }).toEqual({
        commit: 'CONSUMER_STOPPING',
        read: 'CONSUMER_STOPPING',
        crashes: [],
      })
    },
    30000
  )

  describe('a member that crashes inside a round re-delivers at most that round', () => {
    const PARTITIONS = [0, 1, REVOKED]

    /**
     * Crashes the member (the cluster records none of its commits from here on, as for a process
     * that died) and shuts it down, then starts a fresh member of the group that is served the
     * records up to the old member's `last` ones, and waits until it reads past them.
     * @param {object} last the old member's last delivered offset by partition
     * @returns {Promise<{ firstFetch: object, redelivered: object }>} by partition: the offset
     *   the fresh member fetched first and the offsets it delivered
     */
    const crashAndRestart = async (last) => {
      state.crashed = true
      await within(consumer.disconnect(), 10000, 'the crashed member to stop')
      const fetchesBefore = requests('Fetch').length
      Object.assign(state, {
        crashed: false,
        leader: true,
        assignment: PARTITIONS,
        feeding: true,
        end: last,
        muted: null,
      })
      const { deliveries } = await joinMember({}, { waitForRecords: false })
      const fetched = (p) =>
        requests('Fetch')
          .slice(fetchesBefore)
          .flatMap((r) => r.fields.topics[0].partitions)
          .filter(({ partition }) => partition === p)
          .map(({ fetchOffset }) => Number(fetchOffset))
      await until(
        () => PARTITIONS.every((p) => fetched(p).includes(last[p] + 1)),
        'the fresh member to read past the old one'
      )
      return {
        firstFetch: Object.fromEntries(PARTITIONS.map((p) => [p, fetched(p)[0]])),
        redelivered: Object.fromEntries(
          PARTITIONS.map((p) => [
            p,
            deliveries.filter(({ partition }) => partition === p).map(({ offset }) => offset),
          ])
        ),
      }
    }

    it.each([
      [
        'before the round applies',
        async ({ release }) => {
          state.crashed = true
          release()
        },
        (atOpen) => ({ kept: atOpen, revoked: atOpen }),
      ],
      [
        'after the apply, while the flush is held',
        async ({ release }) => {
          const flush = cluster.schedule.hold({
            api: 'OffsetCommit',
            match: (call) => KEPT.some((p) => names(call, p)),
          })
          teardown.push(() => flush.release())
          release()
          await within(flush.arrived(), 5000, 'the flush after the apply')
          state.crashed = true
          // The round awaits its flush before it ends, and so does the shutdown.
          flush.release()
        },
        (atOpen, next) => ({ kept: atOpen, revoked: next }),
      ],
      [
        'after the flush is answered',
        async ({ release }, last) => {
          release()
          await until(
            () => KEPT.every((p) => state.committed[p] === String(last[p] + 1)),
            'the flush to be answered'
          )
        },
        (atOpen, next) => ({ kept: next, revoked: next }),
      ],
    ])('%s', (_, crashPoint, expectedFrom) => crashMidRound(crashPoint, expectedFrom), 30000)

    /**
     * Crashes the member at `crashPoint` of a round whose SyncGroup is parked and checks what a
     * fresh member re-delivers.
     * @param {(parked: object, last: object) => Promise<void>} crashPoint runs the round up to
     *   the crash
     * @param {(atOpen: object, next: object) => { kept: object, revoked: object }} expectedFrom
     *   where the fresh member starts, from the offsets committed when the window opened and the
     *   ones after the old member's last delivery
     * @returns {Promise<void>}
     */
    const crashMidRound = async (crashPoint, expectedFrom) => {
      const { deliveries, crashes } = await startMember()
      const parked = await parkRound('SyncGroup')
      // Commits sent before the window have been answered by now; none is sent inside it.
      await sleep(50)
      const atOpen = Object.fromEntries(PARTITIONS.map((p) => [p, Number(state.committed[p])]))
      await sleep(PARKED_MS)
      const inWindow = keptLate(deliveries, parked.start)
      state.feeding = false
      await sleep(300)
      const last = lastDelivered(deliveries)
      const next = Object.fromEntries(PARTITIONS.map((p) => [p, last[p] + 1]))

      await crashPoint(parked, last)
      const { firstFetch, redelivered } = await crashAndRestart(last)

      const { kept, revoked } = expectedFrom(atOpen, next)
      const expected = { ...kept, [REVOKED]: revoked[REVOKED] }
      const roundRecords = (p) =>
        deliveries
          .filter(({ partition, offset }) => partition === p && offset >= expected[p])
          .map(({ offset }) => offset)
      expect({ inWindow: inWindow.length >= 5, crashes }).toEqual({ inWindow: true, crashes: [] })
      expect(KEPT.every((p) => atOpen[p] > 0)).toBe(true)
      expect(firstFetch).toEqual(expected)
      expect(redelivered).toEqual(Object.fromEntries(PARTITIONS.map((p) => [p, roundRecords(p)])))
    }

    it('with a seek made inside the round: the fresh member starts where the old one had committed', async () => {
      const { deliveries } = await startMember()
      const parked = await parkRound('SyncGroup')
      await sleep(50)
      const atOpen = Number(state.committed[KEPT[0]])
      consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: '1' })
      await sleep(300)
      const commitsInWindow = requests('OffsetCommit').length - parked.commitsBefore
      state.feeding = false
      await sleep(300)
      const last = lastDelivered(deliveries)

      state.crashed = true
      parked.release()
      const { firstFetch } = await crashAndRestart(last)

      expect({ commitsInWindow, first: firstFetch[KEPT[0]] }).toEqual({
        commitsInWindow: 0,
        first: atOpen,
      })
    }, 30000)
  })

  describe('a seek or an offset reset inside the round', () => {
    const SOUGHT = 5
    const commitsOf = (partition, from = 0) =>
      requests('OffsetCommit')
        .slice(from)
        .filter((r) => names(r, partition))
    const fetchesOf = (partition, from) =>
      requests('Fetch')
        .slice(from)
        .filter((r) => names(r, partition))
    const offsetOf = (request, partition) =>
      request.fields.topics[0].partitions.find((entry) => entry.partition === partition)
    const counts = () => ({
      commits: requests('OffsetCommit').length,
      offsetFetches: requests('OffsetFetch').length,
      listOffsets: requests('ListOffsets').length,
    })
    const since = (mark) => {
      const now = counts()
      return Object.fromEntries(Object.keys(mark).map((api) => [api, now[api] - mark[api]]))
    }
    const othersDelivered = (deliveries, start) =>
      keptLate(deliveries, start).filter(({ partition }) => partition === KEPT[1]).length >= 5
    const nothing = { commits: 0, offsetFetches: 0, listOffsets: 0 }

    it('applies a seek of a kept partition after the round: nothing for it in the window, then its commit under the new generation, which the flush leaves alone, before it is fetched', async () => {
      const { deliveries, crashes } = await startMember()
      const parked = await parkRound('SyncGroup')
      const mark = counts()
      consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: String(SOUGHT) })
      let read = null
      const position = consumer.position({ topic: TOPIC, partition: KEPT[0] }).then((offset) => {
        read = offset
        return offset
      })
      // A Fetch already under way when the seek is made may still name the partition.
      await sleep(100)
      const fetchMark = requests('Fetch').length
      await sleep(PARKED_MS)
      const inWindow = {
        ...since(mark),
        fetches: fetchesOf(KEPT[0], fetchMark).length,
        others: othersDelivered(deliveries, parked.start),
        read,
      }
      state.feeding = false
      await sleep(100)
      const releasedAt = cluster.requests().length
      const releasedTime = performance.now()
      parked.release()
      const sought = await within(position, 5000, 'the position after the round')
      await until(() => commitsOf(KEPT[0], mark.commits).length > 0, 'the seek commit')
      await until(
        () => commitsOf(KEPT[1], mark.commits).length > 0,
        'the flush of the other kept partition'
      )
      state.feeding = true
      await until(
        () =>
          deliveries.some(
            ({ partition, offset, at }) =>
              partition === KEPT[0] && offset === SOUGHT && at > releasedTime
          ),
        'a delivery from the sought offset after the round'
      )

      const all = cluster.requests()
      const [seekCommit] = commitsOf(KEPT[0], mark.commits)
      const [flush] = commitsOf(KEPT[1], mark.commits)
      const fetchedAfter = all
        .slice(releasedAt)
        .filter((r) => r.api === 'Fetch' && names(r, KEPT[0]))
      expect({ ...inWindow, sought, crashes }).toEqual({
        ...nothing,
        fetches: 0,
        others: true,
        read: null,
        sought: String(SOUGHT),
        crashes: [],
      })
      expect(seekCommit.fields.groupGenerationId).toBeGreaterThanOrEqual(parked.generation)
      expect(offsetOf(seekCommit, KEPT[0]).offset).toBe(String(SOUGHT))
      expect(flush.fields.groupGenerationId).toBe(parked.generation)
      expect(names(flush, KEPT[0])).toBe(false)
      expect(all.indexOf(fetchedAfter[0])).toBeGreaterThan(all.indexOf(seekCommit))
      expect(offsetOf(fetchedAfter[0], KEPT[0]).fetchOffset).toBe(String(SOUGHT))
    }, 30000)

    it.each([['-2'], ['-1']])(
      'resolves a %s seek after the round: no lookup and no Fetch of that partition in the window',
      async (sentinel) => {
        const { deliveries } = await startMember()
        const parked = await parkRound('SyncGroup')
        const mark = counts()
        consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: sentinel })
        await sleep(100)
        const fetchMark = requests('Fetch').length
        await sleep(PARKED_MS)
        const inWindow = {
          ...since(mark),
          fetches: fetchesOf(KEPT[0], fetchMark).length,
          others: othersDelivered(deliveries, parked.start),
        }
        const releasedAt = cluster.requests().length
        parked.release()
        await until(
          () =>
            cluster
              .requests()
              .slice(releasedAt)
              .some((r) => r.api === 'Fetch' && offsetOf(r, KEPT[0])?.fetchOffset === '0'),
          'a Fetch from the resolved position'
        )

        expect(inWindow).toEqual({ ...nothing, fetches: 0, others: true })
      },
      30000
    )

    it.each([
      ['earliest', 'earliest', '-2'],
      ['latest', 'latest', '-1'],
      ['by_duration', 'by_duration:PT1H', '0'],
    ])(
      'resets a kept partition answered OFFSET_OUT_OF_RANGE in the window after the round (%s)',
      async (_, offsetReset, committed) => {
        const { deliveries, crashes } = await startMember({}, { offsetReset })
        const parked = await parkRound('SyncGroup')
        const mark = counts()
        state.outOfRange = { partition: KEPT[0], from: lastDelivered(deliveries)[KEPT[0]] + 1 }
        await until(() => state.outOfRange.answered, 'an out-of-range answer in the window')
        const fetchMark = requests('Fetch').length
        await sleep(PARKED_MS)
        const inWindow = {
          ...since(mark),
          fetches: fetchesOf(KEPT[0], fetchMark).length,
          others: othersDelivered(deliveries, parked.start),
        }
        parked.release()
        // The round's flush may first commit the position the partition was consumed to.
        const resetOf = () =>
          commitsOf(KEPT[0], mark.commits).find((r) => offsetOf(r, KEPT[0]).offset === committed)
        await until(resetOf, 'the reset commit')

        expect({ ...inWindow, crashes }).toEqual({
          ...nothing,
          fetches: 0,
          others: true,
          crashes: [],
        })
        expect(resetOf().fields.groupGenerationId).toBeGreaterThanOrEqual(parked.generation)
      },
      30000
    )

    it('defers a by_duration reset whose lookup was under way when the round began, and commits it under the new generation', async () => {
      const { deliveries, crashes } = await startMember({}, { offsetReset: 'by_duration:PT1H' })
      const lookup = cluster.schedule.hold({ api: 'ListOffsets' })
      teardown.push(() => lookup.release())
      state.outOfRange = { partition: KEPT[0], from: lastDelivered(deliveries)[KEPT[0]] + 1 }
      await within(lookup.arrived(), 5000, 'the reset lookup')
      const parked = await parkRound('SyncGroup')
      lookup.release()
      await sleep(PARKED_MS / 2)
      const inWindow = commitsOf(KEPT[0], parked.commitsBefore).length
      parked.release()
      // The cooperative follow-up round after the revoke may defer it once more.
      const resetOf = () =>
        commitsOf(KEPT[0], parked.commitsBefore).find((r) => offsetOf(r, KEPT[0]).offset === '0')
      await until(resetOf, 'the reset commit after the round')

      expect({ inWindow, crashes }).toEqual({ inWindow: 0, crashes: [] })
      expect(resetOf().fields.groupGenerationId).toBeGreaterThanOrEqual(parked.generation)
    }, 30000)

    it('drops a seek of a partition the round revokes: nothing is sent for it', async () => {
      const { joins, crashes } = await startMember()
      const parked = await parkRound('SyncGroup')
      consumer.seek({ topic: TOPIC, partition: REVOKED, offset: String(SOUGHT) })
      await sleep(300)
      parked.release()
      await until(() => joins.length >= 2, 'the round to apply')
      await sleep(300)

      const sought = commitsOf(REVOKED).filter(
        (r) => offsetOf(r, REVOKED).offset === String(SOUGHT)
      )
      expect({ sought, crashes }).toEqual({ sought: [], crashes: [] })
    }, 30000)

    it('sends nothing for a seek under the generation a lost round leaves', async () => {
      await startMember()
      const parked = await parkRound('SyncGroup')
      consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: String(SOUGHT) })
      let lost = false
      cluster.schedule.once({ api: 'Heartbeat' }, () => {
        lost = true
        return { errorCode: UNKNOWN_MEMBER_ID }
      })
      await until(() => lost, 'a heartbeat answered UNKNOWN_MEMBER_ID in the window')
      await sleep(300)
      const inWindow = commitsOf(KEPT[0], parked.commitsBefore).length
      parked.release()
      await until(() => state.generation > parked.generation, 'the round after the loss')
      await sleep(1000)

      const sought = commitsOf(KEPT[0], parked.commitsBefore).filter(
        (r) => offsetOf(r, KEPT[0]).offset === String(SOUGHT)
      )
      // The partition comes back with the next round, and the seek is committed under it.
      expect(inWindow).toBe(0)
      expect(sought.length).toBeGreaterThan(0)
      expect(sought.map((r) => r.fields.groupGenerationId)).toEqual(
        sought.map(() => state.generation)
      )
    }, 30000)

    it('still commits a seek at once under eager rebalancing', async () => {
      await startMember({}, { assigners: [PartitionAssigners.roundRobin] })
      const before = requests('OffsetCommit').length
      consumer.seek({ topic: TOPIC, partition: 0, offset: String(SOUGHT) })

      await until(
        () => commitsOf(0, before).some((r) => offsetOf(r, 0).offset === String(SOUGHT)),
        'the seek commit'
      )
    }, 30000)

    it('applies a seek at once inside the round when auto-commit is off: it writes nothing to the group', async () => {
      const { deliveries, crashes } = await startMember({ autoCommit: false })
      const parked = await parkRound('SyncGroup')
      const mark = counts()
      const soughtAt = performance.now()
      consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: String(SOUGHT) })
      await until(
        () =>
          deliveries.some(
            ({ partition, offset, at }) =>
              partition === KEPT[0] && offset === SOUGHT && at > soughtAt
          ),
        'a delivery from the sought offset while the round is parked'
      )
      const inWindow = since(mark)
      parked.release()

      expect({ ...inWindow, crashes }).toEqual({ ...nothing, crashes: [] })
    }, 30000)

    /**
     * Holds, once, the commit of `offset` for `partition` before it is written, until `release`;
     * it then goes on towards its write.
     * @param {number} partition
     * @param {string} offset
     * @returns {{ arrived: Promise<void>, release: () => void }}
     */
    const holdCommitBeforeWrite = (partition, offset) => {
      const original = OffsetManager.prototype.sendOffsetCommit
      let release
      const gate = new Promise((resolve) => {
        release = resolve
      })
      let arrive
      const arrived = new Promise((resolve) => {
        arrive = resolve
      })
      let held = false
      jest
        .spyOn(OffsetManager.prototype, 'sendOffsetCommit')
        .mockImplementation(async function (payload, options) {
          const cell = payload.topics[0]?.partitions.find((entry) => entry.partition === partition)
          if (!held && cell && String(cell.offset) === offset) {
            held = true
            arrive()
            await gate
          }
          return original.call(this, payload, options)
        })
      teardown.push(release)
      return { arrived, release }
    }

    /**
     * Seeks `partition` to `offset` and holds the seek's commit before its write until the round
     * is parked; then lets it go on, into the open window.
     */
    const seekIntoRound = async (partition, offset) => {
      const commit = holdCommitBeforeWrite(partition, offset)
      consumer.seek({ topic: TOPIC, partition, offset })
      await within(commit.arrived, 5000, 'the seek commit before its write')
      const parked = await parkRound('SyncGroup')
      commit.release()
      return parked
    }

    const soughtCommits = (partition, offset, from) =>
      commitsOf(partition, from).filter((r) => offsetOf(r, partition).offset === offset)

    it('puts back a seek whose commit meets the round at its write, and commits it once under the new generation before fetching from it', async () => {
      const { deliveries, crashes } = await startMember()
      const parked = await seekIntoRound(KEPT[0], String(SOUGHT))
      await sleep(PARKED_MS / 2)
      const inWindow = commitsOf(KEPT[0], parked.commitsBefore).length
      const releasedAt = cluster.requests().length
      const releasedTime = performance.now()
      parked.release()
      await until(
        () => soughtCommits(KEPT[0], String(SOUGHT), parked.commitsBefore).length > 0,
        'the seek commit after the round'
      )
      await until(
        () =>
          deliveries.some(
            ({ partition, offset, at }) =>
              partition === KEPT[0] && offset === SOUGHT && at > releasedTime
          ),
        'a delivery from the sought offset after the round'
      )
      await sleep(300)

      const all = cluster.requests()
      const seekCommits = soughtCommits(KEPT[0], String(SOUGHT), parked.commitsBefore)
      const fetchedAfter = all
        .slice(releasedAt)
        .filter((r) => r.api === 'Fetch' && names(r, KEPT[0]))
      expect({ inWindow, seekCommits: seekCommits.length, crashes }).toEqual({
        inWindow: 0,
        seekCommits: 1,
        crashes: [],
      })
      expect(seekCommits[0].fields.groupGenerationId).toBeGreaterThanOrEqual(parked.generation)
      expect(all.indexOf(fetchedAfter[0])).toBeGreaterThan(all.indexOf(seekCommits[0]))
      expect(offsetOf(fetchedAfter[0], KEPT[0]).fetchOffset).toBe(String(SOUGHT))
    }, 30000)

    it('lets a newer seek made in the round replace one put back at its write: only the newer one is committed', async () => {
      const NEWER = SOUGHT + 2
      const { crashes } = await startMember()
      const parked = await seekIntoRound(KEPT[0], String(SOUGHT))
      consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: String(NEWER) })
      await sleep(PARKED_MS / 2)
      const inWindow = commitsOf(KEPT[0], parked.commitsBefore).length
      parked.release()
      await until(
        () => soughtCommits(KEPT[0], String(NEWER), parked.commitsBefore).length > 0,
        'the newer seek commit after the round'
      )
      await sleep(300)

      expect({
        inWindow,
        older: soughtCommits(KEPT[0], String(SOUGHT), parked.commitsBefore).length,
        newer: soughtCommits(KEPT[0], String(NEWER), parked.commitsBefore).length,
        crashes,
      }).toEqual({ inWindow: 0, older: 0, newer: 1, crashes: [] })
    }, 30000)

    it('sends nothing for a seek put back at its write when the round revokes its partition', async () => {
      const { joins, crashes } = await startMember()
      const parked = await seekIntoRound(REVOKED, String(SOUGHT))
      await sleep(PARKED_MS / 2)
      parked.release()
      await until(() => joins.length >= 2, 'the round to apply')
      await sleep(500)

      expect({
        sought: soughtCommits(REVOKED, String(SOUGHT), parked.commitsBefore),
        crashes,
      }).toEqual({ sought: [], crashes: [] })
    }, 30000)

    it('defers an earliest reset whose commit meets the round at its write, without failing the fetch, and commits it under the new generation', async () => {
      const { deliveries, crashes } = await startMember({}, { offsetReset: 'earliest' })
      const commit = holdCommitBeforeWrite(KEPT[0], '-2')
      state.outOfRange = { partition: KEPT[0], from: lastDelivered(deliveries)[KEPT[0]] + 1 }
      await within(commit.arrived, 5000, 'the reset commit before its write')
      const parked = await parkRound('SyncGroup')
      const starts = createFetchManager.starts.count
      commit.release()
      await sleep(PARKED_MS / 2)
      const inWindow = commitsOf(KEPT[0], parked.commitsBefore).length
      parked.release()
      const resetOf = () => soughtCommits(KEPT[0], '-2', parked.commitsBefore)[0]
      await until(resetOf, 'the reset commit after the round')

      expect({ inWindow, restarts: createFetchManager.starts.count - starts, crashes }).toEqual({
        inWindow: 0,
        restarts: 0,
        crashes: [],
      })
      expect(resetOf().fields.groupGenerationId).toBeGreaterThanOrEqual(parked.generation)
    }, 30000)
  })

  describe('reads of the group inside the round', () => {
    const offsetOf = (request, partition) =>
      request.fields.topics[0].partitions.find((entry) => entry.partition === partition)
    const count = (api, from = 0) => requests(api).slice(from).length

    it('reads no committed offset in the window for a partition a reset answered inside it cleared, and reads it after the round', async () => {
      const { deliveries, crashes } = await startMember({}, { offsetReset: 'earliest' })
      const reset = cluster.schedule.hold({
        api: 'OffsetCommit',
        match: (call) => names(call, KEPT[0]) && offsetOf(call, KEPT[0]).offset === '-2',
      })
      teardown.push(() => reset.release())
      state.outOfRange = { partition: KEPT[0], from: lastDelivered(deliveries)[KEPT[0]] + 1 }
      const held = await within(reset.arrived(), 5000, 'the reset commit on the wire')
      const parked = await parkRound('SyncGroup')
      const marks = { offsetFetch: count('OffsetFetch'), listOffsets: count('ListOffsets') }
      // Written before the round; its answer, which clears the partition, lands inside it.
      state.committed[KEPT[0]] = '-2'
      reset.release({
        topics: held.fields.topics.map(({ topic, partitions }) => ({
          topic,
          partitions: partitions.map(({ partition }) => ({ partition, errorCode: 0 })),
        })),
      })
      await sleep(100)
      const fetchMark = count('Fetch')
      await sleep(PARKED_MS)
      const inWindow = {
        offsetFetches: count('OffsetFetch', marks.offsetFetch),
        listOffsets: count('ListOffsets', marks.listOffsets),
        fetches: requests('Fetch')
          .slice(fetchMark)
          .filter((r) => names(r, KEPT[0])).length,
        others:
          keptLate(deliveries, parked.start).filter(({ partition }) => partition === KEPT[1])
            .length >= 5,
      }
      const releasedAt = cluster.requests().length
      parked.release()
      await until(
        () =>
          cluster
            .requests()
            .slice(releasedAt)
            .some((r) => r.api === 'Fetch' && offsetOf(r, KEPT[0])?.fetchOffset === '0'),
        'a Fetch from the earliest offset after the round'
      )

      expect({ ...inWindow, crashes }).toEqual({
        offsetFetches: 0,
        listOffsets: 0,
        fetches: 0,
        others: true,
        crashes: [],
      })
    }, 30000)

    it('holds consumer.committed() until the round has its assignment, then reads', async () => {
      await startMember()
      const parked = await parkRound('SyncGroup')
      const mark = count('OffsetFetch')
      let read = null
      const committed = consumer
        .committed([{ topic: TOPIC, partition: KEPT[0] }])
        .then((rows) => (read = rows))
      await sleep(300)
      const inWindow = { offsetFetches: count('OffsetFetch', mark), read }
      parked.release()
      const rows = await within(committed, 5000, 'the read after the round')

      expect(inWindow).toEqual({ offsetFetches: 0, read: null })
      expect(rows).toEqual([expect.objectContaining({ topic: TOPIC, partition: KEPT[0] })])
    }, 30000)

    describe('position() from a rebalance listener inside the round', () => {
      /**
       * Starts a member whose revoke listener, once `armed`, reads the position of the first kept
       * partition; `read()` gives what it got, an error included.
       */
      const startListening = async (memberOptions) => {
        const listener = { armed: false, value: undefined }
        const member = await startMember(
          {
            rebalanceListener: {
              onPartitionsRevoked: async () => {
                if (!listener.armed) return
                listener.value = await consumer
                  .position({ topic: TOPIC, partition: KEPT[0] })
                  .catch((error) => error)
              },
            },
          },
          memberOptions
        )
        return { ...member, listener }
      }

      it('applies a seek queued in the round, commits it under the new generation and returns it', async () => {
        const { joins, crashes, listener } = await startListening()
        const parked = await parkRound('SyncGroup')
        consumer.seek({ topic: TOPIC, partition: KEPT[0], offset: '5' })
        await sleep(300)
        const inWindow = count('OffsetCommit', parked.commitsBefore)
        listener.armed = true
        parked.release()
        await until(() => joins.length >= 2, 'the round to apply')

        const seekCommits = requests('OffsetCommit')
          .slice(parked.commitsBefore)
          .filter((r) => names(r, KEPT[0]) && offsetOf(r, KEPT[0]).offset === '5')
        expect({ inWindow, read: listener.value, crashes }).toEqual({
          inWindow: 0,
          read: '5',
          crashes: [],
        })
        expect(seekCommits.map((r) => r.fields.groupGenerationId)).toEqual([parked.generation])
      }, 30000)

      it('applies an out-of-range reset the round deferred and returns the reset position', async () => {
        const { deliveries, joins, crashes, listener } = await startListening({
          offsetReset: 'earliest',
        })
        const parked = await parkRound('SyncGroup')
        state.outOfRange = { partition: KEPT[0], from: lastDelivered(deliveries)[KEPT[0]] + 1 }
        await until(() => state.outOfRange.answered, 'an out-of-range answer in the window')
        // Nothing more to read, so the reset partition is not read up to the out-of-range point again.
        state.feeding = false
        await sleep(100)
        const inWindow = count('OffsetCommit', parked.commitsBefore)
        listener.armed = true
        parked.release()
        await until(() => joins.length >= 2, 'the round to apply')

        const resets = requests('OffsetCommit')
          .slice(parked.commitsBefore)
          .filter((r) => names(r, KEPT[0]) && offsetOf(r, KEPT[0]).offset === '-2')
        expect({ inWindow, read: listener.value, crashes }).toEqual({
          inWindow: 0,
          read: '0',
          crashes: [],
        })
        expect(resets.map((r) => r.fields.groupGenerationId)).toEqual([parked.generation])
      }, 30000)
    })
  })

  describe('an automatic commit refused by a rebalance', () => {
    it('REBALANCE_IN_PROGRESS fails that commit alone: no fetcher restart, a background round runs', async () => {
      const { deliveries, crashes } = await startMember()
      const starts = createFetchManager.starts.count
      const joinsBefore = requests('JoinGroup').length
      cluster.schedule.once({ api: 'OffsetCommit' }, ({ fields }) => ({
        topics: fields.topics.map(({ topic, partitions }) => ({
          topic,
          partitions: partitions.map(({ partition }) => ({
            partition,
            errorCode: REBALANCE_IN_PROGRESS,
          })),
        })),
      }))

      await until(() => requests('JoinGroup').length > joinsBefore, 'the rejoin it asks for')
      const delivered = deliveries.length
      await until(() => deliveries.length > delivered + 5, 'delivery after the refusal')

      expect(createFetchManager.starts.count - starts).toBe(0)
      expect(crashes).toEqual([])
    }, 30000)

    it('ILLEGAL_GENERATION about a generation the member left fails that commit alone: no fetcher restart', async () => {
      const { deliveries, joins, crashes } = await startMember()
      const starts = createFetchManager.starts.count
      const commitGate = cluster.schedule.hold({ api: 'OffsetCommit' })
      teardown.push(() => commitGate.release())
      const held = await within(commitGate.arrived(), 5000, 'a held commit')
      const sync = cluster.schedule.hold({ api: 'SyncGroup' })
      teardown.push(() => sync.release())
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: REBALANCE_IN_PROGRESS })
      // Answered mid-round: generation 2 is joined, its assignment not yet synced.
      await within(sync.arrived(), 5000, 'the SyncGroup of generation 2')

      commitGate.release({
        topics: held.fields.topics.map(({ topic, partitions }) => ({
          topic,
          partitions: partitions.map(({ partition }) => ({
            partition,
            errorCode: ILLEGAL_GENERATION,
          })),
        })),
      })
      await sleep(300)
      sync.release()
      await until(() => joins.length >= 2, 'the round to generation 2')
      const delivered = deliveries.length
      await until(() => deliveries.length > delivered + 5, 'delivery after the refusal')

      expect(held.fields.groupGenerationId).toBe(1)
      expect(createFetchManager.starts.count - starts).toBe(0)
      expect(crashes).toEqual([])
    }, 30000)
  })
})
