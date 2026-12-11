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
const { MemberAssignment } = require('../assignerProtocol')
const { createScriptedCluster, groupScript } = require('../../../testHelpers/scriptedCluster')
const { prepareRecordBatches, buildRecordBatch, TOPIC } = require('./fixtures/fetchHarness')
const { waitForCondition } = require('./fixtures/liveScenario')

const ILLEGAL_GENERATION = 22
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
   * Starts the member and waits for a record on every partition.
   * @param {{ autoCommit?: boolean, autoCommitInterval?: number, autoCommitThreshold?: number }}
   *   [runOptions] the `run` options over the defaults
   * @returns {Promise<{ deliveries: object[], joins: object[], crashes: object[] }>}
   */
  const startMember = async (runOptions = {}) => {
    state = { generation: 0, leader: true, assignment: [0, 1, REVOKED], feeding: true, muted: null }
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
      .answer('SyncGroup', () => ({
        memberAssignment: MemberAssignment.encode({
          version: 1,
          assignment: { [TOPIC]: state.assignment },
        }).toString('hex'),
      }))
      .answer('Fetch', async ({ topics }) => {
        await sleep(10)
        return {
          partitions: topics[0].partitions.map(({ partition, fetchOffset }) => ({
            partition,
            errorCode: 0,
            records: (state.feeding && records[Number(fetchOffset)]) || false,
          })),
        }
      })
      .answer('OffsetCommit', async ({ topics }) => {
        await state.muted
        return {
          topics: topics.map((entry) => ({
            topic: entry.topic,
            partitions: entry.partitions.map(({ partition }) => ({ partition, errorCode: 0 })),
          })),
        }
      })
      .answer('Heartbeat', async () => {
        await state.muted
        return {}
      })

    consumer = new Kafka(cluster.kafkaOptions({ requestTimeout: 20000 })).consumer({
      groupId: 'join-window',
      heartbeatInterval: 100,
      maxWaitTimeInMs: 20,
      partitionAssigners: [PartitionAssigners.cooperativeSticky],
    })
    const deliveries = []
    const joins = []
    const crashes = []
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => joins.push(payload))
    consumer.on(consumer.events.CRASH, ({ payload }) => crashes.push(payload))
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      ...runOptions,
      eachMessage: async ({ partition, message }) => {
        deliveries.push({ partition, offset: Number(message.offset), at: performance.now() })
        await state.onMessage?.({ partition, message })
      },
    })
    await until(
      () => [0, 1, REVOKED].every((p) => deliveries.some(({ partition }) => partition === p)),
      'a record on every partition'
    )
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

    it('keeps delivering while a heartbeat is due: the handler path sends none in the window', async () => {
      const { deliveries } = await startMember({ autoCommit: false })
      const { start, release } = await parkRound(park)

      await sleep(PARKED_MS)
      const inWindow = keptLate(deliveries, start)
      release()

      expect(inWindow.length).toBeGreaterThanOrEqual(5)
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
