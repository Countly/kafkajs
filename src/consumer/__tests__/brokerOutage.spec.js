const { Kafka, PartitionAssigners, logLevel } = require('../../../index')
const {
  KafkaJSConnectionError,
  KafkaJSDeliveryTimeout,
  LOOKUP_OUTCOMES,
  endedLookupOf,
  lookupOutcomeOf,
} = require('../../errors')
const createConsumer = require('../index')
const Runner = require('../runner')
const CoordinatorLookup = require('../coordinatorLookup')
const CoordinatorRegistry = require('../../cluster/coordinatorRegistry')
const ClassicMembership = require('../groupProtocol/classic')
const HeartbeatBackoff = require('../groupProtocol/heartbeatBackoff')
const { createCluster, newLogger } = require('testHelpers')
const {
  createScriptedCluster,
  groupScript,
  consumerProtocolScript,
} = require('../../../testHelpers/scriptedCluster')
const { prepareRecordBatches, TOPIC, TOPIC_ID } = require('./fixtures/fetchHarness')
const { RecordBatch } = require('../../protocol/recordBatch/v0')
const RecordEncoder = require('../../protocol/recordBatch/record/v0')
const { waitForCondition } = require('./fixtures/liveScenario')
const sleep = require('../../utils/sleep')

const LEADER = 0
const COORDINATOR = 1
const NODES = [
  { id: LEADER, host: 'node0', port: 9092 },
  { id: COORDINATOR, host: 'node1', port: 9092 },
]
const NOT_COORDINATOR = 16
const COORDINATOR_NOT_AVAILABLE = 15
const COORDINATOR_LOAD_IN_PROGRESS = 14
const GROUP_AUTHORIZATION_FAILED = 30
const OUTAGE_MS = 600
const SESSION_TIMEOUT = 4000
// One retry and 10 to 20 ms between attempts: without riding the outage out, the consumer would
// spend this budget in the first tens of milliseconds of the outage and crash.
const RETRY = { retries: 1, initialRetryTime: 10, maxRetryTime: 20 }

/**
 * @param {Error} error a crash's error
 * @returns {boolean} whether it, or an error in its chain of causes, is a lost connection
 */
const lostConnection = (error) => {
  for (let link = error; link; link = link.cause) {
    if (/^KafkaJS(Connection|RequestTimeout)/.test(link.name)) return true
  }
  return false
}

/**
 * Makes every Fetch return one new record at the offset it asks for, so records keep flowing and
 * every batch commits.
 * @param {ReturnType<typeof createScriptedCluster>} cluster
 * @returns {void}
 */
const endlessRecords = (cluster) => {
  cluster.answer('Fetch', async ({ topics }) => {
    await sleep(10)
    const partitions = []
    for (const { partition, fetchOffset } of topics[0].partitions) {
      const batch = await RecordBatch({
        firstOffset: fetchOffset,
        firstTimestamp: 1700000000000,
        maxTimestamp: 1700000000000,
        records: [RecordEncoder({ key: Buffer.from('key'), value: Buffer.from('value') })],
      })
      partitions.push({ partition, errorCode: 0, records: Buffer.from(batch.buffer) })
    }
    return { partitions }
  })
}

/** Polls until `predicate` holds, failing with `what` when it never does. */
const until = async (predicate, what, attempts = 1000) => {
  if (!(await waitForCondition(predicate, { attempts, delay: 5 }))) {
    throw new Error(`${what} did not happen`)
  }
}

/**
 * Lets a test take a node out the way a failure of `kind` does, until it is restored: `refused`
 * and `reset` reset its open connections and fail every new dial with that code, `closed` ends its
 * open connections and refuses new dials, and `timeout` keeps its connections open but answers
 * nothing, so every request on it times out.
 * @param {ReturnType<typeof createScriptedCluster>} cluster
 * @returns {{ take: (id: number, kind: string) => void, restore: (id: number) => void }}
 */
const outages = (cluster) => {
  const broken = new Map()
  const dial = cluster.socketFactory
  const nodeAt = ({ host, port }) =>
    cluster.nodes.find((node) => node.host === host && node.port === port)
  const failedDial = (options, code) => {
    const socket = cluster.fake.factory({ ...options, onConnect: () => {} })
    setImmediate(() => socket.destroy(Object.assign(new Error(`connect ${code}`), { code })))
    return socket
  }

  cluster.socketFactory = (options) => {
    const node = nodeAt(options)
    if (broken.get(node?.id) === 'reset') return failedDial(options, 'ECONNRESET')
    const socket = dial(options)
    const write = socket.write
    socket.write = (...args) => (broken.get(node?.id) === 'timeout' ? true : write(...args))
    return socket
  }

  return {
    take(id, kind) {
      broken.set(id, kind)
      if (kind === 'refused' || kind === 'closed') cluster.down(id)
      const { host, port } = cluster.nodes.find((node) => node.id === id)
      for (const socket of cluster.sockets()) {
        if (socket.destroyed || socket.endpoint.host !== host || socket.endpoint.port !== port) {
          continue
        }
        if (kind === 'closed') {
          socket.emit('end')
          socket.destroy()
        } else if (kind !== 'timeout') {
          socket.destroy(Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }))
        }
      }
    },
    restore(id) {
      broken.delete(id)
      cluster.up(id)
    },
  }
}

/**
 * A lost connection, or a coordinator that moved, is ridden out while it lasts less than the session
 * timeout: the consumer neither crashes nor rejoins, and carries on once the broker is back. A
 * longer outage is handled as before. The cases run the real consumer over the scripted cluster:
 * the partition is led by one node and the group is coordinated by the other.
 */
describe('Consumer > broker outages', () => {
  let consumer

  beforeAll(prepareRecordBatches)

  afterEach(async () => {
    await consumer?.disconnect()
    consumer = undefined
    jest.restoreAllMocks()
  })

  /**
   * @param {object} [options] consumer options over the scenario's
   * @param {object} [kafkaOptions]
   * @param {{ batches?: number, nodes?: object[], partitions?: number, profile?: string }} [script] how many Fetches carry the record batch
   * @returns {{ cluster: object, breaker: ReturnType<typeof outages>, events: object }}
   */
  const scenario = (
    options = {},
    kafkaOptions = {},
    { batches = 1, nodes = NODES, partitions = 1, profile } = {}
  ) => {
    const script = profile === 'consumer' ? consumerProtocolScript : groupScript
    const cluster = script(createScriptedCluster({ nodes, ...(profile && { profile }) }), {
      coordinator: COORDINATOR,
      partitions,
      batches,
    })
    const breaker = outages(cluster)
    const kafka = new Kafka(cluster.kafkaOptions({ retry: RETRY, ...kafkaOptions }))
    consumer = kafka.consumer({
      groupId: 'outage-group',
      sessionTimeout: SESSION_TIMEOUT,
      heartbeatInterval: 100,
      maxWaitTimeInMs: 20,
      retry: RETRY,
      ...options,
    })
    const events = { crashes: [], crashedAt: [], joins: [], rebalancing: [], records: [] }
    consumer.on(consumer.events.CRASH, ({ payload }) => {
      events.crashes.push(payload)
      events.crashedAt.push(performance.now())
    })
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => events.joins.push(payload))
    consumer.on(consumer.events.REBALANCING, ({ payload }) => events.rebalancing.push(payload))
    return { cluster, breaker, events }
  }

  const start = async (events, run = {}) => {
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    return consumer.run({
      eachMessage: async ({ message }) => events.records.push(message.offset),
      ...run,
    })
  }

  const wire = (cluster, api, from = 0) =>
    cluster
      .requests()
      .slice(from)
      .filter((request) => request.api === api)

  const answeredFetchOnLeader = (cluster, from) =>
    wire(cluster, 'Fetch', from).some(
      ({ node, answeredOrder }) => node === LEADER && answeredOrder !== undefined
    )

  it.each([['refused'], ['reset'], ['closed'], ['timeout']])(
    'a partition leader %s for longer than the retry budget costs no crash and no rejoin',
    async (kind) => {
      const { cluster, breaker, events } = scenario({}, { requestTimeout: 300 })
      await start(events)
      await until(() => events.records.length === 1, 'the first record')

      breaker.take(LEADER, kind)
      await sleep(OUTAGE_MS)
      const restoredAt = cluster.requests().length
      breaker.restore(LEADER)
      await until(
        () => answeredFetchOnLeader(cluster, restoredAt),
        'a Fetch answered by the leader after it is back'
      )

      expect(events.crashes).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      expect(events.rebalancing).toEqual([])
    }
  )

  it.each([['refused'], ['reset']])(
    'a coordinator %s during a cooperative rejoin costs no crash: the round joins once it is back',
    async (kind) => {
      const { cluster, breaker, events } = scenario({
        partitionAssigners: [PartitionAssigners.cooperativeSticky],
      })
      await start(events)
      await until(() => events.joins.length === 1, 'the first join')

      const join = cluster.schedule.hold({ api: 'JoinGroup' })
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: 27 })
      await join.arrived()
      breaker.take(COORDINATOR, kind)
      await sleep(OUTAGE_MS)
      breaker.restore(COORDINATOR)
      join.release()
      await until(() => events.joins.length === 2, 'the second join')

      expect(events.crashes).toEqual([])
      expect(events.rebalancing.map(({ reason }) => reason)).toEqual(['rebalance-in-progress'])
    }
  )

  it('recovers after a lost heartbeat when the skipped coordinator is refused and the surviving broker reports it unavailable', async () => {
    jest.spyOn(Math, 'random').mockReturnValue(0)
    const { cluster, breaker, events } = scenario()
    await start(events)
    await until(() => events.records.length === 1, 'the first record')

    const heartbeat = cluster.schedule.hold({ api: 'Heartbeat', node: COORDINATOR })
    await heartbeat.arrived()
    let unavailable = true
    cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: COORDINATOR,
        host: NODES[COORDINATOR].host,
        port: NODES[COORDINATOR].port,
        errorCode: unavailable ? 15 : 0,
        errorMessage: null,
      })),
    }))
    const outageAt = cluster.requests().length
    breaker.take(COORDINATOR, 'refused')
    heartbeat.release()
    await until(
      () =>
        wire(cluster, 'FindCoordinator', outageAt).some(
          ({ node, answeredOrder }) => node === LEADER && answeredOrder !== undefined
        ),
      'an unavailable coordinator answer from the surviving broker'
    )
    await sleep(OUTAGE_MS)
    const unavailableLookups = wire(cluster, 'FindCoordinator', outageAt).filter(
      ({ node, answeredOrder }) => node === LEADER && answeredOrder !== undefined
    )
    const restoredAt = cluster.requests().length
    unavailable = false
    breaker.restore(COORDINATOR)
    await until(
      () =>
        events.crashes.length > 0 ||
        wire(cluster, 'Heartbeat', restoredAt).some(
          ({ node, answeredOrder }) => node === COORDINATOR && answeredOrder !== undefined
        ),
      'a heartbeat answered after coordinator restoration or a crash'
    )

    expect(events.crashes).toEqual([])
    expect(unavailableLookups.length).toBeGreaterThan(0)
    expect(
      wire(cluster, 'Heartbeat', restoredAt).some(
        ({ node, answeredOrder }) => node === COORDINATOR && answeredOrder !== undefined
      )
    ).toBe(true)
    expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    expect(events.rebalancing).toEqual([])
  })

  it.each([['refused'], ['reset']])(
    'a coordinator %s at the first join costs no crash: the consumer joins once it is back',
    async (kind) => {
      const { breaker, events } = scenario()
      breaker.take(COORDINATOR, kind)
      const running = start(events)
      await sleep(OUTAGE_MS)
      breaker.restore(COORDINATOR)
      await running
      await until(() => events.records.length === 1, 'the first record')

      expect(events.crashes).toEqual([])
      expect(events.joins).toHaveLength(1)
    }
  )

  describe('a short restart of the only broker, its heartbeat answered NOT_COORDINATOR', () => {
    const ONLY = [NODES[LEADER]]

    it('rides out a coordinator lookup whose connection is lost and then refused: no crash, no rejoin, the same member carries on and no record is delivered twice', async () => {
      const { cluster, breaker, events } = scenario({}, {}, { nodes: ONLY })
      endlessRecords(cluster)
      await start(events)
      await until(() => events.records.length > 0, 'the first record')

      const outageAt = cluster.requests().length
      const lookup = cluster.schedule.hold({ api: 'FindCoordinator' })
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: NOT_COORDINATOR })
      await lookup.arrived()
      breaker.take(LEADER, 'refused')
      lookup.release()
      await sleep(OUTAGE_MS)
      const deliveredAtRestore = events.records.length
      const restoredAt = cluster.requests().length
      breaker.restore(LEADER)
      await until(
        () =>
          events.crashes.length > 0 ||
          (wire(cluster, 'Heartbeat', restoredAt).some(({ answeredOrder }) => answeredOrder) &&
            events.records.length > deliveredAtRestore),
        'a heartbeat answered and a record delivered after the restart, or a crash'
      )

      expect(events.crashes).toEqual([])
      expect(wire(cluster, 'FindCoordinator', outageAt).length).toBeGreaterThan(1)
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      expect(events.rebalancing).toEqual([])
      expect(new Set(wire(cluster, 'Heartbeat').map(({ fields }) => fields.memberId))).toEqual(
        new Set(['member-1'])
      )
      expect(new Set(events.records).size).toBe(events.records.length)
      expect(events.records).toEqual(events.records.map((_, offset) => String(offset)))
    })

    it.each(
      [
        ['spent its retries', { retries: 1 }, 'unavailable'],
        ['reached retry.maxTotalTime', { retries: 100, maxTotalTime: 60 }, 'deadline'],
      ].flatMap(([how, lookupRetry, outcome]) =>
        [14, 15, 16].map((code) => [how, code, lookupRetry, outcome])
      )
    )(
      'a classic join whose coordinator lookup %s on code %i is decided by that lookup, never as a fresh group answer, and writes no JoinGroup',
      async (_how, code, lookupRetry, outcome) => {
        const { cluster, events } = scenario(
          {
            sessionTimeout: 1000,
            retry: { ...RETRY, retries: 5, restartOnFailure: async () => false },
          },
          { retry: { ...RETRY, ...lookupRetry } },
          { nodes: ONLY }
        )
        cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
          coordinators: coordinatorKeys.map((key) => ({
            key,
            nodeId: -1,
            host: '',
            port: -1,
            errorCode: code,
            errorMessage: null,
          })),
        }))
        const startedAt = performance.now()
        await start(events)
        await until(() => events.crashes.length > 0, 'a crash', 1000)
        const crashedIn = events.crashedAt[0] - startedAt
        const { error } = events.crashes[0]

        expect(wire(cluster, 'JoinGroup')).toHaveLength(0)
        expect(lookupOutcomeOf(error)).toBe(outcome)
        expect(endedLookupOf(error).cause).toMatchObject({ code })
        if (outcome === 'deadline') {
          // Decided at once: the join's outage keeps retry.maxTotalTime, and the consumer's own
          // join retries do not start another discovery.
          expect(crashedIn).toBeLessThan(1000)
          expect(wire(cluster, 'FindCoordinator').length).toBeLessThanOrEqual(8)
        }
        await consumer.disconnect()
        consumer = undefined
      }
    )

    it('a classic join whose lookup spent its retries on one COORDINATOR_NOT_AVAILABLE answer rides that outage, looks the coordinator up again and joins', async () => {
      const { cluster, events } = scenario({}, { retry: { ...RETRY, retries: 0 } }, { nodes: ONLY })
      const [node] = ONLY
      let unavailableAnswers = 1
      cluster.answer('FindCoordinator', ({ coordinatorKeys }) => {
        const unavailable = unavailableAnswers > 0
        unavailableAnswers -= 1
        return {
          coordinators: coordinatorKeys.map((key) => ({
            key,
            nodeId: unavailable ? -1 : node.id,
            host: unavailable ? '' : node.host,
            port: unavailable ? -1 : node.port,
            errorCode: unavailable ? COORDINATOR_NOT_AVAILABLE : 0,
            errorMessage: null,
          })),
        }
      })
      const resolve = CoordinatorRegistry.prototype.resolve
      const outcomes = []
      jest.spyOn(CoordinatorRegistry.prototype, 'resolve').mockImplementation(function (...args) {
        return resolve.apply(this, args).catch((error) => {
          outcomes.push(lookupOutcomeOf(error))
          throw error
        })
      })

      await start(events)
      await until(
        () => events.records.length > 0 || events.crashes.length > 0,
        'the first record, or a crash'
      )

      expect({ crashes: events.crashes, outcomes: new Set(outcomes) }).toEqual({
        crashes: [],
        outcomes: new Set([LOOKUP_OUTCOMES.UNAVAILABLE]),
      })
      expect(wire(cluster, 'FindCoordinator').length).toBeGreaterThanOrEqual(2)
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    })

    it('rides out the same lost lookup when retry.maxTotalTime ends it first, as the fetch loop ignores that deadline', async () => {
      const { cluster, breaker, events } = scenario(
        {},
        { retry: { ...RETRY, retries: 100, maxTotalTime: 60 } },
        { nodes: ONLY }
      )
      endlessRecords(cluster)
      await start(events)
      await until(() => events.records.length > 0, 'the first record')

      // Every coordinator lookup the member ends, whichever of its requests asked; the outage stays
      // well inside sessionTimeout, past which a lost connection crashes by design.
      const resolve = CoordinatorRegistry.prototype.resolve
      const endedLookups = []
      jest.spyOn(CoordinatorRegistry.prototype, 'resolve').mockImplementation(function (...args) {
        return resolve.apply(this, args).catch((error) => {
          endedLookups.push({
            outcome: lookupOutcomeOf(error),
            timedOut: error instanceof KafkaJSDeliveryTimeout,
            lost: lostConnection(error),
          })
          throw error
        })
      })
      const lookup = cluster.schedule.hold({ api: 'FindCoordinator' })
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: NOT_COORDINATOR })
      await lookup.arrived()
      const outageAt = performance.now()
      breaker.take(LEADER, 'refused')
      lookup.release()
      await waitForCondition(
        () =>
          endedLookups.some(({ outcome }) => outcome === LOOKUP_OUTCOMES.DEADLINE) ||
          events.crashes.length > 0,
        { attempts: 300, delay: 5 }
      )
      await sleep(Math.max(0, OUTAGE_MS - (performance.now() - outageAt)))
      expect({ crashes: events.crashes, endedLookups }).toEqual({
        crashes: [],
        endedLookups: expect.arrayContaining([
          { outcome: LOOKUP_OUTCOMES.DEADLINE, timedOut: true, lost: true },
        ]),
      })
      const restoredAt = cluster.requests().length
      breaker.restore(LEADER)
      await until(
        () =>
          events.crashes.length > 0 ||
          wire(cluster, 'Heartbeat', restoredAt).some(({ answeredOrder }) => answeredOrder),
        'a heartbeat answered after the restart, or a crash'
      )

      expect(events.crashes).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      expect(new Set(wire(cluster, 'Heartbeat').map(({ fields }) => fields.memberId))).toEqual(
        new Set(['member-1'])
      )
    })

    it('rides out a coordinator lookup answered COORDINATOR_NOT_AVAILABLE past its retries: no crash, no rejoin, the same member carries on', async () => {
      const { cluster, events } = scenario({}, {}, { nodes: ONLY })
      const [node] = ONLY
      let unavailable = false
      cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: unavailable ? -1 : node.id,
          host: unavailable ? '' : node.host,
          port: unavailable ? -1 : node.port,
          errorCode: unavailable ? COORDINATOR_NOT_AVAILABLE : 0,
          errorMessage: null,
        })),
      }))
      endlessRecords(cluster)
      await start(events)
      await until(() => events.records.length > 0, 'the first record')

      const outageAt = cluster.requests().length
      unavailable = true
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: NOT_COORDINATOR })
      await until(
        () => events.crashes.length > 0 || wire(cluster, 'FindCoordinator', outageAt).length > 2,
        'lookups past one retry budget, or a crash'
      )
      await sleep(OUTAGE_MS)
      const deliveredAtRestore = events.records.length
      const restoredAt = cluster.requests().length
      unavailable = false
      await until(
        () =>
          events.crashes.length > 0 ||
          (wire(cluster, 'Heartbeat', restoredAt).some(({ answeredOrder }) => answeredOrder) &&
            events.records.length > deliveredAtRestore),
        'a heartbeat answered and a record delivered once the coordinator is available, or a crash'
      )

      expect(events.crashes).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      expect(events.rebalancing).toEqual([])
      expect(new Set(wire(cluster, 'Heartbeat').map(({ fields }) => fields.memberId))).toEqual(
        new Set(['member-1'])
      )
      expect(new Set(events.records).size).toBe(events.records.length)
    })

    it('still crashes when the lookup is refused with GROUP_AUTHORIZATION_FAILED, with the refusal as the cause', async () => {
      const { cluster, events } = scenario({}, {}, { nodes: ONLY })
      await start(events)
      await until(() => events.records.length === 1, 'the first record')

      cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: -1,
          host: '',
          port: -1,
          errorCode: GROUP_AUTHORIZATION_FAILED,
          errorMessage: null,
        })),
      }))
      cluster.schedule.once({ api: 'Heartbeat' }, { errorCode: NOT_COORDINATOR })
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      const [{ error }] = events.crashes
      const chain = []
      for (let link = error; link && !chain.includes(link); link = link.cause) chain.push(link)
      expect(chain.some(({ message }) => message === 'Failed to find group coordinator')).toBe(true)
      expect(chain.some(({ type }) => type === 'GROUP_AUTHORIZATION_FAILED')).toBe(true)
      expect(error.retriable).toBe(false)
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    })
  })

  it('a coordinator that moves while the old one stays up is looked up again, without a rejoin', async () => {
    const { cluster, events } = scenario()
    await start(events)
    await until(() => events.records.length === 1, 'the first record')

    const movedAt = cluster.requests().length
    const [newCoordinator] = NODES
    cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: newCoordinator.id,
        host: newCoordinator.host,
        port: newCoordinator.port,
        errorCode: 0,
        errorMessage: null,
      })),
    }))
    cluster.answer('Heartbeat', (_fields, { node }) =>
      node === COORDINATOR ? { errorCode: NOT_COORDINATOR } : {}
    )
    await until(
      () => wire(cluster, 'Heartbeat', movedAt).some(({ node }) => node === newCoordinator.id),
      'a heartbeat to the new coordinator'
    )

    expect(wire(cluster, 'Heartbeat', movedAt).some(({ node }) => node === COORDINATOR)).toBe(true)
    expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    expect(events.rebalancing).toEqual([])
    expect(events.crashes).toEqual([])
  })

  it.each([
    ['an eager', {}],
    ['a cooperative', { partitionAssigners: [PartitionAssigners.cooperativeSticky] }],
  ])(
    '%s member retries the commits a coordinator still loading answers COORDINATOR_LOAD_IN_PROGRESS, without a rejoin',
    async (_mode, assigners) => {
      const { cluster, events } = scenario(assigners)
      endlessRecords(cluster)
      let loading = false
      cluster.answer('OffsetCommit', ({ topics }) => ({
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({
            partition,
            errorCode: loading ? COORDINATOR_LOAD_IN_PROGRESS : 0,
          })),
        })),
      }))
      await start(events, { autoCommitInterval: 20 })
      await until(() => events.records.length > 0, 'the first record')

      const loadingAt = cluster.requests().length
      loading = true
      await until(
        () => wire(cluster, 'OffsetCommit', loadingAt).length > 1,
        'two commits sent while the coordinator loads'
      )
      await sleep(OUTAGE_MS)
      loading = false
      const loadedAt = cluster.requests().length
      await until(
        () =>
          wire(cluster, 'OffsetCommit', loadedAt).some(
            ({ answeredOrder }) => answeredOrder !== undefined
          ),
        'a commit answered once the coordinator has loaded'
      )

      expect(events.crashes).toEqual([])
      expect(events.rebalancing).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    }
  )

  const HELPER_SESSION = 1000

  /**
   * Runs a classic member whose handler commits through `commitOffsetsIfNecessary`, over a
   * coordinator that answers its first `failedAnswers` commits with `code`.
   * @param {number} failedAnswers
   * @param {{ code?: number, assigners?: object }} [options] the answer's error code (loading by
   *   default) and the member's assigner option
   * @returns {Promise<{ events: object, cluster: object, helper: { failed: number, completed: number, firstFailedAt?: number, crashedAt?: number } }>}
   */
  const startHelper = async (
    failedAnswers,
    { code = COORDINATOR_LOAD_IN_PROGRESS, assigners = {} } = {}
  ) => {
    const { cluster, events } = scenario({
      ...assigners,
      sessionTimeout: HELPER_SESSION,
      retry: { ...RETRY, restartOnFailure: async () => false },
    })
    endlessRecords(cluster)
    const helper = { failed: 0, completed: 0 }
    consumer.on(consumer.events.CRASH, () => {
      helper.crashedAt ??= performance.now()
    })
    cluster.answer('OffsetCommit', ({ topics }) => {
      const failing = helper.failed < failedAnswers
      if (failing) {
        helper.failed++
        helper.firstFailedAt ??= performance.now()
      }
      return {
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({
            partition,
            errorCode: failing ? code : 0,
          })),
        })),
      }
    })
    await start(events, {
      autoCommit: false,
      autoCommitThreshold: 1,
      eachMessage: undefined,
      eachBatch: async ({ batch, resolveOffset, commitOffsetsIfNecessary }) => {
        resolveOffset(batch.lastOffset())
        await commitOffsetsIfNecessary()
        helper.completed++
      },
    })
    return { events, cluster, helper }
  }

  describe('a commit helper that eachBatch calls while the coordinator is still loading', () => {
    it('retries a loading answer that is short, with no crash and no rejoin', async () => {
      const { events, cluster, helper } = await startHelper(6)
      await until(
        () => helper.completed > 0 || events.crashes.length > 0,
        'the helper to commit or the consumer to crash'
      )

      expect(events.crashes).toEqual([])
      expect(helper.failed).toBe(6)
      expect(events.rebalancing).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    })

    it('crashes with the loading error once the answer outlasts the session timeout, with no rejoin', async () => {
      const { events, cluster, helper } = await startHelper(Infinity)
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      expect(events.crashes).toHaveLength(1)
      const [{ error, restart }] = events.crashes
      expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
      expect(error.cause.code).toBe(COORDINATOR_LOAD_IN_PROGRESS)
      expect(restart).toBe(false)
      expect(helper.crashedAt - helper.firstFailedAt).toBeGreaterThanOrEqual(HELPER_SESSION)
      expect(events.rebalancing).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    })
  })

  describe('a handler that propagates a NOT_COORDINATOR from its own client call', () => {
    const ASSIGNERS = [
      ['an eager', {}],
      ['a cooperative', { partitionAssigners: [PartitionAssigners.cooperativeSticky] }],
    ]

    it('rides out the heartbeat() answers of an eager member, with no crash and no rejoin', async () => {
      const { cluster, events } = scenario({
        retry: { ...RETRY, restartOnFailure: async () => false },
      })
      endlessRecords(cluster)
      let rethrown = 0
      await start(events, {
        eachMessage: async ({ message, heartbeat }) => {
          events.records.push(message.offset)
          try {
            if (rethrown < 2) {
              const held = cluster.schedule.hold({ api: 'Heartbeat' })
              await held.arrived()
              // Share the pending wire request before releasing its answer: a fresh call can
              // otherwise be throttled after an automatic heartbeat renews the interval.
              const heartbeating = heartbeat()
              held.release({ errorCode: NOT_COORDINATOR })
              await heartbeating
            } else {
              await heartbeat()
            }
          } catch (e) {
            expect(e.code).toBe(NOT_COORDINATOR)
            rethrown++
            throw e
          }
        },
      })
      await until(() => rethrown === 2 || events.crashes.length > 0, 'two rethrown answers', 2000)
      const recordsAfter = events.records.length
      await until(
        () => events.records.length > recordsAfter + 3 || events.crashes.length > 0,
        'more records or a crash',
        2000
      )

      expect(events.crashes).toEqual([])
      expect(rethrown).toBe(2)
      expect(events.rebalancing).toEqual([])
      expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
    })

    it.each(ASSIGNERS)(
      'rides out the commit answers %s member propagates from eachBatch, with no crash and no rejoin',
      async (_mode, assigners) => {
        const { events, cluster, helper } = await startHelper(2, {
          code: NOT_COORDINATOR,
          assigners,
        })
        await until(
          () => helper.completed > 0 || events.crashes.length > 0,
          'the helper to commit or the consumer to crash'
        )

        expect(events.crashes).toEqual([])
        expect(helper.failed).toBe(2)
        expect(events.rebalancing).toEqual([])
        expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      }
    )

    it.each(ASSIGNERS)(
      'crashes %s member with the commit error once the answer outlasts the session timeout, with no rejoin',
      async (_mode, assigners) => {
        const { events, cluster, helper } = await startHelper(Infinity, {
          code: NOT_COORDINATOR,
          assigners,
        })
        await until(() => events.crashes.length > 0, 'a crash', 2000)

        expect(events.crashes).toHaveLength(1)
        const [{ error, restart }] = events.crashes
        expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
        expect(error.cause.code).toBe(NOT_COORDINATOR)
        expect(restart).toBe(false)
        expect(helper.crashedAt - helper.firstFailedAt).toBeGreaterThanOrEqual(HELPER_SESSION)
        expect(events.rebalancing).toEqual([])
        expect(wire(cluster, 'JoinGroup')).toHaveLength(1)
      }
    )
  })

  it.each(['classic', 'consumer'])(
    'a %s member whose fetch loop starts while the client knows no broker, as it starts again from the bootstrap list, waits for the brokers and reads on',
    async (groupProtocol) => {
      const profile = groupProtocol === 'consumer' ? 'consumer' : undefined
      const timing = profile && { sessionTimeout: undefined, heartbeatInterval: undefined }
      const { cluster, breaker, events } = scenario({ groupProtocol, ...timing }, {}, { profile })
      endlessRecords(cluster)
      const known = []
      const schedule = Runner.prototype.scheduleFetchManager
      jest.spyOn(Runner.prototype, 'scheduleFetchManager').mockImplementation(function () {
        const { fetchManager } = this
        const { brokerPool } = this.consumerGroup.cluster
        const startFetchers = fetchManager.start
        fetchManager.start = async () => {
          fetchManager.start = startFetchers
          for (const { id } of NODES) breaker.take(id, 'refused')
          await brokerPool.rebootstrap('no broker answers')
          known.push(brokerPool.getNodeIds().length)
          setTimeout(() => NODES.forEach(({ id }) => breaker.restore(id)), OUTAGE_MS)
          return startFetchers()
        }
        return schedule.call(this)
      })
      await start(events)
      await until(() => events.records.length > 5 || events.crashes.length > 0, 'reading on')

      expect(events.crashes).toEqual([])
      expect(known[0]).toBe(0)
      expect(events.records.slice(0, 3)).toEqual(['0', '1', '2'])
    }
  )

  it('reads a partition as soon as its broker is back, while the Fetch of the other broker still waits for records', async () => {
    const nodes = [...NODES, { id: 2, host: 'node2', port: 9092 }]
    const { cluster, events } = scenario({ maxWaitTimeInMs: 5000 }, {}, { nodes, partitions: 2 })
    let away = true
    const asked = []
    cluster.answer('Metadata', () => ({
      brokers: nodes
        .filter(({ id }) => !(away && id === 2))
        .map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
      controllerId: COORDINATOR,
      topics: [
        {
          errorCode: 0,
          name: TOPIC,
          topicId: TOPIC_ID,
          isInternal: false,
          topicAuthorizedOperations: -2147483648,
          partitions: [LEADER, away ? -1 : 2].map((leaderId, partitionIndex) => ({
            errorCode: leaderId === -1 ? 5 : 0,
            partitionIndex,
            leaderId,
            leaderEpoch: 5,
            replicas: [partitionIndex === 0 ? LEADER : 2],
            isr: [partitionIndex === 0 ? LEADER : 2],
            offlineReplicas: [],
          })),
        },
      ],
    }))
    cluster.answer('Fetch', async ({ maxWaitMs, topics }) => {
      asked.push(topics.flatMap(({ partitions }) => partitions.map(({ partition }) => partition)))
      await sleep(maxWaitMs)
      return { partitions: [] }
    })
    // `subscribe()` refuses a topic with a partition that has no leader.
    away = false
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    away = true
    const running = consumer.run({ eachMessage: async () => {} })
    await until(() => asked.length > 0, 'the first Fetch')
    await sleep(100)
    const before = asked.length

    away = false
    const back = performance.now()
    await until(() => asked.length > before, 'a Fetch from the broker that is back')

    expect(asked.at(-1)).toEqual([1])
    expect(performance.now() - back).toBeLessThan(2500)
    expect(events.crashes).toEqual([])
    await running
  })

  it('a disconnect while the fetch loop rides out a leader outage reports no crash', async () => {
    const { breaker, events } = scenario()
    await start(events)
    await until(() => events.records.length === 1, 'the first record')
    breaker.take(LEADER, 'refused')
    await sleep(OUTAGE_MS / 3)

    await consumer.disconnect()

    expect(events.crashes).toEqual([])
  })

  it('a handler that throws a lost connection of its own counts against the retries, as before', async () => {
    const { events } = scenario({ retry: { ...RETRY, retries: 0 } }, {}, { batches: 2 })
    const thrown = new KafkaJSConnectionError('the handler lost its own connection')
    await start(events, {
      eachMessage: async () => {
        throw thrown
      },
    })
    await until(() => events.crashes.length > 0, 'a crash')

    const [{ error, restart }] = events.crashes
    expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(error.cause).toBe(thrown)
    expect(restart).toBe(true)
  })

  it('a handler that throws a value that is not an error counts against the retries, as before', async () => {
    const { events } = scenario({ retry: { ...RETRY, retries: 0 } }, {}, { batches: 2 })
    const reason = 'the handler gave up'
    await start(events, {
      eachMessage: async () => {
        throw reason
      },
    })
    await until(() => events.crashes.length > 0, 'a crash')

    const [{ error, restart }] = events.crashes
    expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(error.cause).toBe(reason)
    expect(restart).toBe(true)
  })

  it("a handler that rethrows its own commit's COORDINATOR_NOT_AVAILABLE counts against the retries", async () => {
    const { cluster, events } = scenario({ retry: { ...RETRY, retries: 0 } }, {}, { batches: 2 })
    let moved = false
    cluster.answer('OffsetCommit', ({ topics }) => ({
      topics: topics.map((entry) => ({
        topic: entry.topic,
        partitions: entry.partitions.map(({ partition }) => ({
          partition,
          errorCode: moved ? 15 : 0,
        })),
      })),
    }))
    let calls = 0
    let callsAtCrash
    consumer.on(consumer.events.CRASH, () => {
      callsAtCrash ??= calls
    })
    await start(events, {
      eachMessage: undefined,
      eachBatch: async ({ batch, commitOffsetsIfNecessary }) => {
        calls++
        moved = true
        await commitOffsetsIfNecessary({
          topics: [
            { topic: batch.topic, partitions: [{ partition: batch.partition, offset: '1' }] },
          ],
        })
      },
    })
    await until(() => events.crashes.length > 0, 'a crash')

    const [{ error, restart }] = events.crashes
    expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(error.cause.type).toBe('GROUP_COORDINATOR_NOT_AVAILABLE')
    expect(restart).toBe(true)
    expect(callsAtCrash).toBe(1)
  })

  it('a handler that keeps throwing while another leader cannot be reached counts against the retries, as before', async () => {
    const nodes = [...NODES, { id: 2, host: 'node2', port: 9092 }]
    const cluster = groupScript(createScriptedCluster({ nodes }), {
      coordinator: COORDINATOR,
      partitions: 2,
      committed: { 0: '0', 1: '0' },
    })
    endlessRecords(cluster)
    cluster.answer('Metadata', () => ({
      brokers: nodes.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
      controllerId: LEADER,
      topics: [
        {
          errorCode: 0,
          name: TOPIC,
          topicId: TOPIC_ID,
          isInternal: false,
          topicAuthorizedOperations: -2147483648,
          partitions: [LEADER, 2].map((leaderId, partitionIndex) => ({
            errorCode: 0,
            partitionIndex,
            leaderId,
            leaderEpoch: 5,
            replicas: [leaderId],
            isr: [leaderId],
            offlineReplicas: [],
          })),
        },
      ],
    }))
    const breaker = outages(cluster)
    consumer = new Kafka(cluster.kafkaOptions({ retry: RETRY })).consumer({
      groupId: 'outage-group',
      sessionTimeout: SESSION_TIMEOUT,
      heartbeatInterval: 100,
      maxWaitTimeInMs: 20,
      retry: RETRY,
    })
    const events = { crashes: [], records: [] }
    consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
    breaker.take(2, 'refused')
    const poison = new Error('the handler cannot process this record')
    await start(events, {
      eachMessage: async () => {
        throw poison
      },
    })
    await until(() => events.crashes.length > 0, 'a crash', 2000)

    const [{ error, restart }] = events.crashes
    expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(error.cause).toBe(poison)
    expect(restart).toBe(true)
  })

  it.each([
    ['coordinator first', 0],
    ['leader first', 0.99],
  ])(
    'a disconnect after a heartbeat lost the coordinator sends no leave and looks for no coordinator (%s)',
    async (_order, random) => {
      jest.spyOn(Math, 'random').mockReturnValue(random)
      const retry = { retries: 5, initialRetryTime: 300, maxRetryTime: 2000 }
      let heartbeatFailure
      const heartbeat = ClassicMembership.prototype.heartbeat
      jest
        .spyOn(ClassicMembership.prototype, 'heartbeat')
        .mockImplementation(async function (options) {
          try {
            return await heartbeat.call(this, options)
          } catch (error) {
            heartbeatFailure ??= error
            throw error
          }
        })
      const { cluster, breaker, events } = scenario(
        { heartbeatInterval: 1000, sessionTimeout: 6000, retry },
        { retry },
        { batches: 0 }
      )
      const held = cluster.schedule.hold({ api: 'Heartbeat' })
      await start(events)
      // Make a Fetch straddle the stop: its late empty result must not start a heartbeat
      // (and a fresh coordinator lookup) after stop released the existing lookup waiters.
      const fetch = cluster.schedule.hold({ api: 'Fetch', node: LEADER })
      await fetch.arrived()
      await held.arrived()
      breaker.take(COORDINATOR, 'refused')
      // Observe the real rejection before fetch-manager draining can delay its log behind a lookup.
      await until(() => heartbeatFailure !== undefined, 'the heartbeat that lost the coordinator')
      held.release()

      const lostAt = cluster.requests().length
      const disconnectedAt = performance.now()
      const disconnecting = consumer.disconnect()
      fetch.release()
      await disconnecting

      expect(lostConnection(heartbeatFailure)).toBe(true)
      expect(wire(cluster, 'FindCoordinator', lostAt)).toEqual([])
      expect(wire(cluster, 'LeaveGroup', lostAt)).toEqual([])
      expect(performance.now() - disconnectedAt).toBeLessThan(1000)
      expect(events.crashes).toEqual([])
    },
    20000
  )

  it.each([
    ['eachMessage', false],
    ['eachBatch', false],
    ['eachMessage', true],
    ['eachBatch', true],
  ])(
    'a held %s returning after disconnect with autoCommit=%s sends no leave and looks for no coordinator',
    async (mode, autoCommit) => {
      jest.spyOn(Math, 'random').mockReturnValue(0.99)
      const retry = { retries: 5, initialRetryTime: 300, maxRetryTime: 2000 }
      let heartbeatFailure
      const heartbeat = ClassicMembership.prototype.heartbeat
      jest
        .spyOn(ClassicMembership.prototype, 'heartbeat')
        .mockImplementation(async function (options) {
          try {
            return await heartbeat.call(this, options)
          } catch (error) {
            heartbeatFailure ??= error
            throw error
          }
        })
      const { cluster, breaker, events } = scenario(
        { heartbeatInterval: 1000, sessionTimeout: 6000, retry },
        { retry }
      )
      let runner
      const fetch = Runner.prototype.fetch
      jest.spyOn(Runner.prototype, 'fetch').mockImplementation(function (nodeId) {
        runner = this
        return fetch.call(this, nodeId)
      })
      let releaseHandler
      const heldHandler = new Promise((resolve) => (releaseHandler = resolve))
      let handlerEntered = false
      const handler = async () => {
        // With auto-commit on, leave no eligible progress for a stop-time commit: those lookups
        // are allowed. The regression isolates the heartbeat after this handler returns.
        if (autoCommit) {
          runner.consumerGroup.resolveOffset({ topic: TOPIC, partition: 0, offset: '0' })
          await runner.autoCommitOffsets()
        }
        handlerEntered = true
        await heldHandler
      }
      const heldHeartbeat = cluster.schedule.hold({ api: 'Heartbeat' })
      await start(events, { autoCommit, eachMessage: undefined, [mode]: handler })
      await until(() => handlerEntered, 'the held handler')
      await heldHeartbeat.arrived()
      breaker.take(COORDINATOR, 'refused')
      await until(() => heartbeatFailure !== undefined, 'the heartbeat that lost the coordinator')
      heldHeartbeat.release()

      const lostAt = cluster.requests().length
      const disconnectedAt = performance.now()
      const disconnecting = consumer.disconnect()
      releaseHandler()
      await disconnecting

      expect(lostConnection(heartbeatFailure)).toBe(true)
      expect(wire(cluster, 'FindCoordinator', lostAt)).toEqual([])
      expect(wire(cluster, 'LeaveGroup', lostAt)).toEqual([])
      expect(wire(cluster, 'OffsetCommit')).toHaveLength(autoCommit ? 1 : 0)
      expect(wire(cluster, 'OffsetCommit', lostAt)).toEqual([])
      expect(performance.now() - disconnectedAt).toBeLessThan(1000)
      expect(events.crashes).toEqual([])
    },
    20000
  )

  it.each(['classic', 'consumer'])(
    'a %s stop-time final commit looks up a coordinator lost after stop, commits pending progress and then leaves',
    async (groupProtocol) => {
      const script = groupProtocol === 'classic' ? groupScript : consumerProtocolScript
      const cluster = script(
        createScriptedCluster({
          nodes: NODES,
          profile: groupProtocol === 'classic' ? 'default' : 'consumer',
        }),
        { coordinator: COORDINATOR, batches: 1 }
      )
      const breaker = outages(cluster)
      consumer = new Kafka(cluster.kafkaOptions({ retry: RETRY })).consumer({
        groupId: 'outage-group',
        groupProtocol,
        ...(groupProtocol === 'classic' && {
          sessionTimeout: SESSION_TIMEOUT,
          heartbeatInterval: 100,
        }),
        maxWaitTimeInMs: 20,
        retry: RETRY,
      })
      const events = { crashes: [] }
      consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
      let runner
      const fetch = Runner.prototype.fetch
      jest.spyOn(Runner.prototype, 'fetch').mockImplementation(function (nodeId) {
        runner = this
        return fetch.call(this, nodeId)
      })
      let releaseHandler
      const heldHandler = new Promise((resolve) => (releaseHandler = resolve))
      let handlerEntered = false
      await start(events, {
        autoCommit: true,
        eachBatchAutoResolve: false,
        eachMessage: undefined,
        eachBatch: async ({ batch, resolveOffset }) => {
          resolveOffset(batch.lastOffset())
          handlerEntered = true
          await heldHandler
        },
      })
      let heldHeartbeat
      let disconnecting
      let stoppedAt
      try {
        await until(() => handlerEntered, 'the handler with uncommitted progress')
        expect(wire(cluster, 'OffsetCommit')).toEqual([])
        expect(
          runner.consumerGroup.coordinatorLookup.currentBinding.transport.broker.isConnected()
        ).toBe(true)

        const heartbeatApi = groupProtocol === 'classic' ? 'Heartbeat' : 'ConsumerGroupHeartbeat'
        heldHeartbeat = cluster.schedule.hold({ api: heartbeatApi })
        await heldHeartbeat.arrived()
        disconnecting = consumer.disconnect()
        await until(() => runner.stopRequested, 'the latched stop')
        stoppedAt = cluster.requests().length
        // The in-flight heartbeat must lose the membership's coordinator as well as the offset
        // manager's connection, before the pending commit rediscovers it under close authority.
        breaker.take(COORDINATOR, 'reset')
        await until(() => {
          const membership = runner.consumerGroup.groupMembership
          return groupProtocol === 'classic'
            ? membership.coordinatorUnknown
            : membership.coordinator === null
        }, 'the heartbeat that lost the membership coordinator after stop')
        breaker.restore(COORDINATOR)
      } finally {
        heldHeartbeat?.release()
        releaseHandler()
        await disconnecting
      }

      const leaveApi = groupProtocol === 'classic' ? 'LeaveGroup' : 'ConsumerGroupHeartbeat'
      const closing = cluster
        .requests()
        .slice(stoppedAt)
        .filter(({ api }) => ['FindCoordinator', 'OffsetCommit', leaveApi].includes(api))
      expect(closing.map(({ api }) => api)).toEqual(['FindCoordinator', 'OffsetCommit', leaveApi])
      const [lookup, commit, leave] = closing
      expect(lookup.answeredOrder).toBeLessThan(commit.order)
      expect(commit.answeredOrder).toBeLessThan(leave.order)
      expect(commit.node).toBe(COORDINATOR)
      expect(commit.fields).toMatchObject({
        groupId: 'outage-group',
        groupGenerationId: 1,
        topics: [{ partitions: [{ partition: 0, offset: '1' }] }],
      })
      expect(leave.node).toBe(COORDINATOR)
      if (groupProtocol === 'consumer') expect(leave.fields.memberEpoch).toBe(-1)
      expect(leave.answeredOrder).toBeDefined()
      expect(events.crashes).toEqual([])
      consumer = undefined
      cluster.assertClean()
    }
  )

  it('a stop while the first join rides out an outage ends the join without a crash', async () => {
    const { breaker, events } = scenario()
    breaker.take(COORDINATOR, 'refused')
    const running = start(events)
    await sleep(OUTAGE_MS / 3)

    await consumer.disconnect()
    await running

    expect(events.crashes).toEqual([])
    expect(events.joins).toEqual([])
  })

  it.each([[15], [COORDINATOR_LOAD_IN_PROGRESS]])(
    'a stop during a join attempt answered %i that outlasts the session timeout ends the join without a crash',
    async (errorCode) => {
      // No retries: the first answer must reach the outage bound, not the join retrier.
      const { cluster, events } = scenario({
        sessionTimeout: 1000,
        retry: { ...RETRY, retries: 0, restartOnFailure: async () => false },
      })
      cluster.schedule.once({ api: 'JoinGroup' }, { errorCode })
      const held = cluster.schedule.hold({ api: 'JoinGroup' })
      const running = start(events)
      await held.arrived()

      const disconnecting = consumer.disconnect()
      await sleep(1200)
      held.release({ errorCode })
      await disconnecting
      await running

      expect(events.crashes).toEqual([])
      expect(events.joins).toEqual([])
      expect(cluster.sockets().filter((socket) => !socket.destroyed)).toEqual([])
    }
  )

  describe('independent broker fetch outages', () => {
    /**
     * Runs two partition leaders beside a separate coordinator, capturing the real runner while
     * keeping its Fetch and retry decisions intact. Both leaders continuously produce records.
     * Outage clocks are keyed by the pool's string node ids.
     * Reconnect backoff is capped at 100 ms so the crash timing measures the outage deadline,
     * not reconnect pacing.
     * @returns {object} the scenario, leaders, and access to the active runner
     */
    const leaders = () => {
      const nodes = [...NODES, { id: 2, host: 'node2', port: 9092 }]
      const rig = scenario(
        {
          sessionTimeout: 1000,
          heartbeatInterval: 100,
          retry: { ...RETRY, restartOnFailure: async () => false },
        },
        { reconnectBackoffMax: 100 },
        { nodes, partitions: 2 }
      )
      rig.cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
        controllerId: COORDINATOR,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [LEADER, 2].map((leaderId, partitionIndex) => ({
              errorCode: 0,
              partitionIndex,
              leaderId,
              leaderEpoch: 5,
              replicas: [leaderId],
              isr: [leaderId],
              offlineReplicas: [],
            })),
          },
        ],
      }))
      endlessRecords(rig.cluster)
      let runner
      const fetch = Runner.prototype.fetch
      jest.spyOn(Runner.prototype, 'fetch').mockImplementation(function (nodeId) {
        runner = this
        return fetch.call(this, nodeId)
      })
      return { ...rig, runner: () => runner }
    }

    it('expires a failed broker on its original deadline while its sibling keeps producing', async () => {
      const rig = leaders()
      await start(rig.events)
      await until(() => rig.events.records.length >= 4, 'both leaders producing')
      rig.breaker.take(2, 'reset')
      const runner = rig.runner()
      await until(() => runner.outages.fetch.nodes.has('2'), 'the failed broker clock')
      const first = runner.outages.fetch.nodes.get('2').since
      const records = rig.events.records.length
      await sleep(500)
      expect(rig.events.records.length).toBeGreaterThan(records)
      expect(runner.outages.fetch.nodes.get('2').since).toBe(first)
      expect(rig.events.crashes).toHaveLength(0)
      await until(() => rig.events.crashes.length > 0, 'the exhausted broker crash', 600)
      expect(rig.events.crashedAt[0] - first).toBeGreaterThanOrEqual(1000)
      expect(rig.events.crashedAt[0] - first).toBeLessThan(2500)
      expect(rig.events.crashes).toHaveLength(1)
      expect(rig.events.crashes[0].error.name).toBe('KafkaJSNumberOfRetriesExceeded')
      expect(lostConnection(rig.events.crashes[0].error)).toBe(true)
      expect(rig.events.crashes[0].restart).toBe(false)
    })

    it('clears only the recovered broker and keeps the other broker first failure time', async () => {
      const rig = leaders()
      await start(rig.events)
      await until(() => rig.events.records.length >= 4, 'both leaders producing')
      rig.breaker.take(LEADER, 'reset')
      rig.breaker.take(2, 'reset')
      const runner = rig.runner()
      await until(() => runner.outages.fetch.nodes.size === 2, 'both broker clocks')
      const first = runner.outages.fetch.nodes.get('2').since
      await sleep(200)
      rig.breaker.restore(LEADER)
      await until(
        () => !runner.outages.fetch.nodes.has(String(LEADER)),
        'the recovered broker clock cleared'
      )
      expect(runner.outages.fetch.nodes.get('2').since).toBe(first)
      expect(rig.events.crashes).toHaveLength(0)
      await until(() => rig.events.crashes.length > 0, 'the remaining broker crash', 600)
      expect(rig.events.crashes).toHaveLength(1)
      expect(lostConnection(rig.events.crashes[0].error)).toBe(true)
    })

    it('retires a removed broker clock before it returns and clears clocks on stop', async () => {
      const rig = leaders()
      await start(rig.events)
      await until(() => rig.events.records.length >= 4, 'both leaders producing')
      const runner = rig.runner()
      rig.breaker.take(2, 'reset')
      await until(() => runner.outages.fetch.nodes.has('2'), 'the failed broker clock')
      const first = runner.outages.fetch.nodes.get('2').since
      const getNodeIds = runner.consumerGroup.getNodeIds.bind(runner.consumerGroup)
      let removed = true
      jest
        .spyOn(runner.consumerGroup, 'getNodeIds')
        .mockImplementation(() => getNodeIds().filter((nodeId) => !removed || nodeId !== '2'))
      await until(() => !runner.outages.fetch.nodes.has('2'), 'the removed broker retired')
      removed = false
      await until(() => runner.outages.fetch.nodes.has('2'), 'the returning broker clock')
      expect(runner.outages.fetch.nodes.get('2').since).toBeGreaterThan(first)
      await consumer.stop()
      expect(runner.outages.fetch.nodes.size).toBe(0)
      expect(rig.events.crashes).toHaveLength(0)
    })

    it('keeps exhaustion through a healthy fetch completing during manager teardown and surfaces once', async () => {
      const rig = leaders()
      await start(rig.events)
      await until(() => rig.events.records.length >= 4, 'both leaders producing')
      const runner = rig.runner()
      const retry = runner.fetchRetryDelay.bind(runner)
      let exhausted = false
      jest.spyOn(runner, 'fetchRetryDelay').mockImplementation((error, nodeId) => {
        const delay = retry(error, nodeId)
        if (nodeId === '2' && delay === undefined) exhausted = true
        return delay
      })
      let release
      const held = new Promise((resolve) => {
        release = resolve
      })
      const answer = rig.cluster.answerers.get('Fetch')
      let holding = false
      rig.cluster.answer('Fetch', async (fields, record) => {
        if (record.node === LEADER) {
          holding = true
          await held
        }
        return answer(fields, record)
      })
      try {
        await until(() => holding, 'a healthy fetch held open')
        rig.breaker.take(2, 'reset')
        await until(() => runner.outages.fetch.nodes.has('2'), 'the failed broker clock')
        const first = runner.outages.fetch.nodes.get('2').since
        const outerChecks = []
        const ride = runner.rideOutage.bind(runner)
        jest.spyOn(runner, 'rideOutage').mockImplementation((error, nodeId) => {
          const delay = ride(error, nodeId)
          if (nodeId === undefined && runner.fetchNodes.get(error) === '2') {
            outerChecks.push({ since: runner.outages.fetch.nodes.get('2')?.since, delay })
          }
          return delay
        })
        await until(() => exhausted, 'budget exhaustion', 600)
        await sleep(30)
        expect(rig.events.crashes).toHaveLength(0)
        expect(runner.outages.fetch.nodes.get('2').since).toBe(first)
        release()
        await until(() => rig.events.crashes.length > 0, 'the single crash', 600)
        expect(rig.events.crashes).toHaveLength(1)
        expect(lostConnection(rig.events.crashes[0].error)).toBe(true)
        expect(outerChecks).toEqual([
          { since: first, delay: undefined },
          { since: first, delay: undefined },
        ])
        expect(rig.events.crashes[0].restart).toBe(false)
      } finally {
        release()
      }
    })
  })

  describe('an outage that outlasts the session timeout', () => {
    const SHORT = { sessionTimeout: 1000, heartbeatInterval: 100 }

    it('is not two shorter outages with a leader answering between them', async () => {
      const { cluster, breaker, events } = scenario(SHORT)
      await start(events)
      await until(() => events.records.length === 1, 'the first record')

      for (const outage of [1, 2]) {
        breaker.take(LEADER, 'refused')
        await sleep(OUTAGE_MS)
        const restoredAt = cluster.requests().length
        breaker.restore(LEADER)
        await until(
          () => answeredFetchOnLeader(cluster, restoredAt),
          `a Fetch answered by the leader after outage ${outage}`
        )
      }

      expect(events.crashes).toEqual([])
    })

    it('is not two shorter coordinator outages with a heartbeat and a commit answered between them', async () => {
      const { cluster, breaker, events } = scenario({ ...SHORT, autoCommitInterval: 20 })
      endlessRecords(cluster)
      await start(events)
      await until(() => events.records.length > 0, 'the first record')
      const answeredOnCoordinator = (api, from) =>
        wire(cluster, api, from).some(
          ({ node, answeredOrder }) => node === COORDINATOR && answeredOrder !== undefined
        )

      for (const outage of [1, 2]) {
        breaker.take(COORDINATOR, 'refused')
        await sleep(OUTAGE_MS)
        const restoredAt = cluster.requests().length
        breaker.restore(COORDINATOR)
        await until(
          () =>
            answeredOnCoordinator('Heartbeat', restoredAt) &&
            answeredOnCoordinator('OffsetCommit', restoredAt),
          `a heartbeat and a commit answered after coordinator outage ${outage}`
        )
      }

      expect(events.crashes).toEqual([])
    })

    it('is not two shorter commit outages with a commit answered between them', async () => {
      const { cluster, events } = scenario({ ...SHORT, autoCommitInterval: 20 })
      endlessRecords(cluster)
      let moved = false
      cluster.answer('OffsetCommit', ({ topics }) => ({
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({
            partition,
            errorCode: moved ? 15 : 0,
          })),
        })),
      }))
      await start(events)
      await until(() => events.records.length > 0, 'the first record')

      for (const outage of [1, 2]) {
        const movedAt = cluster.requests().length
        moved = true
        await sleep(OUTAGE_MS)
        moved = false
        const restoredAt = cluster.requests().length
        expect(wire(cluster, 'OffsetCommit', movedAt).length).toBeGreaterThan(0)
        await until(
          () =>
            wire(cluster, 'OffsetCommit', restoredAt).some(({ answeredOrder }) => answeredOrder),
          `a commit answered after commit outage ${outage}`
        )
      }

      expect(events.crashes).toEqual([])
      expect(events.rebalancing).toEqual([])
    })

    it('crashes the fetch loop when the automatic commits keep failing, with the default auto-commit settings', async () => {
      const { cluster, events } = scenario(SHORT)
      endlessRecords(cluster)
      let moved = false
      cluster.answer('OffsetCommit', ({ topics }) => ({
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({
            partition,
            errorCode: moved ? 15 : 0,
          })),
        })),
      }))
      await start(events)
      await until(() => events.records.length > 0, 'the first record')
      moved = true
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      const [{ error, restart }] = events.crashes
      expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
      expect(error.cause.type).toBe('GROUP_COORDINATOR_NOT_AVAILABLE')
      expect(restart).toBe(true)
    })

    it("crashes the fetch loop when a cooperative member's coordinator keeps answering NOT_COORDINATOR", async () => {
      const { cluster, events } = scenario({
        ...SHORT,
        partitionAssigners: [PartitionAssigners.cooperativeSticky],
      })
      await start(events)
      await until(() => events.records.length === 1, 'the first record')
      cluster.answer('Heartbeat', () => ({ errorCode: NOT_COORDINATOR }))
      cluster.answer('JoinGroup', () => ({ errorCode: NOT_COORDINATOR }))
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      const [{ error, restart }] = events.crashes
      expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
      expect(error.cause.type).toBe('NOT_COORDINATOR_FOR_GROUP')
      expect(restart).toBe(true)
    })

    it('crashes the first join as before, with the lost connection', async () => {
      const { breaker, events } = scenario(SHORT)
      breaker.take(COORDINATOR, 'refused')
      await start(events)
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      const [{ error, restart }] = events.crashes
      expect(restart).toBe(true)
      expect(lostConnection(error)).toBe(true)
      expect(events.joins).toEqual([])
    })

    it.each([
      ['a leader', LEADER],
      ['a coordinator', COORDINATOR],
    ])(
      'crashes the fetch loop when %s stops answering, however long each attempt takes',
      async (_name, node) => {
        const { breaker, events } = scenario(SHORT, { requestTimeout: 1000 })
        await start(events)
        await until(() => events.records.length === 1, 'the first record')
        breaker.take(node, 'timeout')
        await until(() => events.crashes.length > 0, 'a crash', 2000)

        const [{ error, restart }] = events.crashes
        expect(lostConnection(error)).toBe(true)
        expect(restart).toBe(true)
      }
    )

    it('crashes the fetch loop as before, once the retries are spent', async () => {
      const { breaker, events } = scenario(SHORT)
      await start(events)
      await until(() => events.records.length === 1, 'the first record')
      breaker.take(LEADER, 'refused')
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      const [{ error, restart }] = events.crashes
      expect(error.name).toBe('KafkaJSNumberOfRetriesExceeded')
      expect(lostConnection(error)).toBe(true)
      expect(restart).toBe(true)
    })
  })

  it('a consumer-protocol member rides a lost connection without spending retries', async () => {
    const cluster = consumerProtocolScript(
      createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
      { coordinator: COORDINATOR, batches: 1 }
    )
    const breaker = outages(cluster)
    const kafka = new Kafka(cluster.kafkaOptions({ retry: RETRY }))
    consumer = kafka.consumer({
      groupId: 'outage-group',
      groupProtocol: 'consumer',
      maxWaitTimeInMs: 20,
      retry: RETRY,
    })
    const events = { crashes: [], records: [], joins: [], rebalancing: [] }
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => events.joins.push(payload))
    consumer.on(consumer.events.REBALANCING, ({ payload }) => events.rebalancing.push(payload))
    consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
    await start(events)
    await until(() => events.records.length === 1, 'the first record')
    const joins = events.joins.length
    const rebalances = events.rebalancing.length
    breaker.take(LEADER, 'refused')
    await sleep(OUTAGE_MS)
    const before = cluster.requests().filter(({ api }) => api === 'Fetch').length
    breaker.restore(LEADER)
    await until(
      () => cluster.requests().filter(({ api }) => api === 'Fetch').length > before,
      'a restored Fetch'
    )
    expect(events.crashes).toEqual([])
    expect(events.joins).toHaveLength(joins)
    expect(events.rebalancing).toHaveLength(rebalances)
    await consumer.disconnect()
    consumer = undefined
    cluster.assertClean()
  })

  it('a consumer-protocol member whose coordinator moved and whose new lookup retry.maxTotalTime ended on COORDINATOR_NOT_AVAILABLE backs off, keeps its member id and epoch, and heartbeats once the coordinator is back', async () => {
    const cluster = consumerProtocolScript(
      createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
      { coordinator: COORDINATOR, batches: 1 }
    )
    let unavailable = false
    cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: unavailable ? -1 : COORDINATOR,
        host: unavailable ? '' : NODES[COORDINATOR].host,
        port: unavailable ? -1 : NODES[COORDINATOR].port,
        errorCode: unavailable ? COORDINATOR_NOT_AVAILABLE : 0,
        errorMessage: null,
      })),
    }))
    const kafka = new Kafka(
      cluster.kafkaOptions({ retry: { ...RETRY, retries: 100, maxTotalTime: 60 } })
    )
    consumer = kafka.consumer({
      groupId: 'outage-group',
      groupProtocol: 'consumer',
      maxWaitTimeInMs: 20,
      retry: RETRY,
    })
    const events = { crashes: [], records: [], joins: [], rebalancing: [] }
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => events.joins.push(payload))
    consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
    await start(events)
    await until(() => events.records.length === 1, 'the first record')
    const joins = events.joins.length

    const resolve = CoordinatorLookup.prototype.resolve
    const rejections = []
    jest.spyOn(CoordinatorLookup.prototype, 'resolve').mockImplementation(function (...args) {
      return resolve.apply(this, args).catch((error) => {
        rejections.push({ error, at: performance.now() })
        throw error
      })
    })
    const backoff = jest.spyOn(HeartbeatBackoff.prototype, 'onFailedAttempt')
    unavailable = true
    cluster.schedule.once({ api: 'ConsumerGroupHeartbeat' }, { errorCode: NOT_COORDINATOR })
    await until(
      () =>
        rejections.some(({ error }) => lookupOutcomeOf(error) === LOOKUP_OUTCOMES.DEADLINE) ||
        events.crashes.length > 0,
      'a heartbeat lookup that retry.maxTotalTime ended, or a crash',
      4000
    )
    const ended = rejections.find(
      ({ error }) => lookupOutcomeOf(error) === LOOKUP_OUTCOMES.DEADLINE
    )
    const backedOff = backoff.mock.calls.length
    const restoredAt = cluster.requests().length
    unavailable = false
    await until(
      () =>
        events.crashes.length > 0 ||
        wire(cluster, 'ConsumerGroupHeartbeat', restoredAt).some(
          ({ node, answeredOrder }) => node === COORDINATOR && answeredOrder !== undefined
        ),
      'a heartbeat answered after the coordinator is back, or a crash'
    )

    expect(events.crashes).toEqual([])
    expect(ended.error).toBeInstanceOf(KafkaJSDeliveryTimeout)
    expect(ended.error.cause).toMatchObject({ code: COORDINATOR_NOT_AVAILABLE })
    expect(backedOff).toBeGreaterThan(0)
    expect(events.joins).toHaveLength(joins)
    const members = wire(cluster, 'ConsumerGroupHeartbeat')
      .slice(1)
      .map(({ fields }) => [fields.memberId, fields.memberEpoch])
    expect(new Set(members.map(([memberId]) => memberId)).size).toBe(1)
    expect(new Set(members.map(([, epoch]) => epoch))).toEqual(new Set([1]))
    await consumer.disconnect()
    consumer = undefined
  })

  describe('a heartbeat coordinator lookup a broker refuses while the handler is busy', () => {
    /** Makes every coordinator lookup end refused with GROUP_AUTHORIZATION_FAILED, or answer again. */
    const refuseLookups = (cluster, refused = true) =>
      cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
        coordinators: coordinatorKeys.map((key) => ({
          key,
          nodeId: refused ? -1 : COORDINATOR,
          host: refused ? '' : NODES[COORDINATOR].host,
          port: refused ? -1 : NODES[COORDINATOR].port,
          errorCode: refused ? GROUP_AUTHORIZATION_FAILED : 0,
          errorMessage: null,
        })),
      }))

    /**
     * @param {'classic'|'consumer'} kind
     * @param {object} [retry] the consumer's retry options
     * @returns {{ cluster: object, events: object }}
     */
    const member = (kind, retry = RETRY) => {
      if (kind === 'classic') return scenario({ retry })
      const cluster = consumerProtocolScript(
        createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
        { coordinator: COORDINATOR, batches: 1 }
      )
      consumer = new Kafka(cluster.kafkaOptions({ retry: RETRY })).consumer({
        groupId: 'outage-group',
        groupProtocol: 'consumer',
        maxWaitTimeInMs: 20,
        retry,
      })
      const events = { crashes: [], records: [], joins: [], rebalancing: [] }
      consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => events.joins.push(payload))
      consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
      return { cluster, events }
    }

    /**
     * Moves the coordinator and refuses every lookup after it, so the next heartbeat meets the
     * refusal, and waits until a lookup was refused.
     * @returns {Promise<number>} the index of the first request after the move
     */
    const refuseHeartbeats = async (kind, cluster) => {
      const refusedAt = cluster.requests().length
      refuseLookups(cluster)
      cluster.schedule.once(
        { api: kind === 'classic' ? 'Heartbeat' : 'ConsumerGroupHeartbeat' },
        { errorCode: NOT_COORDINATOR }
      )
      await until(
        () =>
          wire(cluster, 'FindCoordinator', refusedAt).some(
            ({ answeredOrder }) => answeredOrder !== undefined
          ),
        'a refused coordinator lookup'
      )
      return refusedAt
    }

    /**
     * Holds every handler until released, and refuses the heartbeat lookups once `workers`
     * records are in their handlers, so only the heartbeat timer meets the refusal.
     * @returns {Promise<{ release: () => void, refusedAt: number }>}
     */
    const refuseWhileHeld = async (kind, cluster, events, run = {}, workers = 1) => {
      let release
      const held = new Promise((resolve) => (release = resolve))
      await start(events, {
        eachMessage: async ({ partition, message }) => {
          events.records.push(workers === 1 ? message.offset : `${partition}:${message.offset}`)
          await held
        },
        ...run,
      })
      await until(() => events.records.length === workers, 'a record in every worker')
      return { release, refusedAt: await refuseHeartbeats(kind, cluster) }
    }

    /** @returns {Error} the run's one crash, after checking it ended the run without a restart */
    const onlyCrash = (events) => {
      expect(events.crashes).toHaveLength(1)
      const [{ error, restart }] = events.crashes
      expect(restart).toBe(false)
      expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
      expect(endedLookupOf(error).cause).toMatchObject({ type: 'GROUP_AUTHORIZATION_FAILED' })
      return error
    }

    it.each(['classic', 'consumer'])(
      'a %s member keeps its membership while the handler runs, then crashes once with the refusal as the cause, delivering nothing more and not restarting',
      async (kind) => {
        const { cluster, events } = member(kind)
        const { release, refusedAt } = await refuseWhileHeld(kind, cluster, events)
        await sleep(300)

        expect(events.crashes).toEqual([])
        release()
        await until(() => events.crashes.length > 0, 'a crash', 2000)
        await sleep(100)

        expect(events.crashes).toHaveLength(1)
        const [{ error, restart }] = events.crashes
        expect(restart).toBe(false)
        expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
        expect(endedLookupOf(error).cause).toMatchObject({ type: 'GROUP_AUTHORIZATION_FAILED' })
        expect(events.records).toHaveLength(1)
        expect(events.joins).toHaveLength(1)
        // No rejoin was made up for the refusal: no JoinGroup, no joining (epoch 0) heartbeat.
        expect(
          kind === 'classic'
            ? wire(cluster, 'JoinGroup', refusedAt)
            : wire(cluster, 'ConsumerGroupHeartbeat', refusedAt).filter(
                ({ fields }) => fields.memberEpoch === 0
              )
        ).toEqual([])
        await consumer.disconnect()
        consumer = undefined
      }
    )

    it.each(['classic', 'consumer'])(
      'a %s member whose restartOnFailure returns true after the ACL is fixed is asked once and runs again',
      async (kind) => {
        const restartOnFailure = jest.fn(async () => {
          refuseLookups(cluster, false)
          return true
        })
        const { cluster, events } = member(kind, { ...RETRY, restartOnFailure })
        const { release } = await refuseWhileHeld(kind, cluster, events)
        release()
        await until(() => events.joins.length > 1, 'a join of the restarted run', 4000)

        expect(restartOnFailure).toHaveBeenCalledTimes(1)
        expect(events.crashes).toHaveLength(1)
        expect(events.crashes[0].restart).toBe(true)
        expect(lookupOutcomeOf(restartOnFailure.mock.calls[0][0])).toBe(LOOKUP_OUTCOMES.REFUSED)
        await consumer.disconnect()
        consumer = undefined
      }
    )

    it.each([
      [1, true],
      [1, false],
      [2, true],
      [2, false],
    ])(
      'a classic member with %i worker(s) and auto-commit %s lets the handlers already running finish, then delivers nothing more and crashes once with the refusal',
      async (workers, autoCommit) => {
        const { cluster, events } = scenario({}, {}, { partitions: 2, batches: 3 })
        const { release, refusedAt } = await refuseWhileHeld(
          'classic',
          cluster,
          events,
          { autoCommit, partitionsConsumedConcurrently: workers },
          workers
        )
        await sleep(300)
        const delivered = [...events.records]

        expect(events.crashes).toEqual([])
        release()
        await until(() => events.crashes.length > 0, 'a crash', 2000)
        await sleep(100)

        onlyCrash(events)
        expect(events.records).toEqual(delivered)
        expect(events.records).toHaveLength(workers)
        expect(wire(cluster, 'JoinGroup', refusedAt)).toEqual([])
        await consumer.disconnect()
        consumer = undefined
      }
    )

    it('a classic member whose fetcher is backing off from a lost leader crashes once with the refusal while the leader is still down', async () => {
      const warnings = []
      const { cluster, breaker, events } = scenario(
        {},
        {
          logLevel: logLevel.WARN,
          logCreator:
            () =>
            ({ log }) =>
              warnings.push(log.message),
        }
      )
      await start(events)
      await until(() => events.records.length === 1, 'the first record')
      breaker.take(LEADER, 'refused')
      await until(
        () => warnings.includes('Lost a connection while fetching, trying again'),
        'a local Fetch retry'
      )
      const refusingAt = performance.now()
      await refuseHeartbeats('classic', cluster)
      await until(() => events.crashes.length > 0, 'a crash', 2000)

      onlyCrash(events)
      // Without the admission on the fetcher's retry the round never ends, and only the end of
      // the leader outage window, a session timeout later, would crash it, with the Fetch error.
      expect(events.crashedAt[0] - refusingAt).toBeLessThan(SESSION_TIMEOUT)
      expect(events.records).toHaveLength(1)
      expect(events.joins).toHaveLength(1)
      await consumer.disconnect()
      consumer = undefined
      breaker.restore(LEADER)
    })

    it.each(['classic', 'consumer'])(
      'a %s member stopped while its restartOnFailure is still deciding is not restarted, even when the callback returns true',
      async (kind) => {
        let decide
        const restartOnFailure = jest.fn(() => new Promise((resolve) => (decide = resolve)))
        const { cluster, events } = member(kind, { ...RETRY, restartOnFailure })
        const { release } = await refuseWhileHeld(kind, cluster, events)
        release()
        await until(() => restartOnFailure.mock.calls.length === 1, 'the restart decision')

        refuseLookups(cluster, false)
        const stopping = consumer.stop()
        decide(true)
        await stopping
        await sleep(300)

        expect(restartOnFailure).toHaveBeenCalledTimes(1)
        expect(events.crashes).toHaveLength(1)
        expect(events.crashes[0].restart).toBe(false)
        expect(events.joins).toHaveLength(1)
        await consumer.disconnect()
        consumer = undefined
      }
    )
  })

  describe('a consumer-protocol member and its fencing', () => {
    // The client's default retry shape, so the heartbeat backoff is the one a user gets; enough
    // retries that the empty fetch rounds' heartbeat errors cannot crash the loop in the window.
    const SLOW_RETRY = { retries: 10, initialRetryTime: 300, maxRetryTime: 30000 }

    /**
     * @param {(request: { memberId: string, memberEpoch: number }) => object|null} [override]
     *   answers a heartbeat itself when it returns an answer
     * @returns {{ cluster: object, breaker: ReturnType<typeof outages>, heartbeats: number[] }}
     */
    const fencingScenario = (override = () => null) => {
      const cluster = consumerProtocolScript(
        createScriptedCluster({ nodes: NODES, profile: 'consumer' }),
        { coordinator: COORDINATOR, batches: 1 }
      )
      const heartbeats = []
      let epoch = 0
      cluster.answer('ConsumerGroupHeartbeat', (request) => {
        heartbeats.push(Date.now())
        const { memberId, memberEpoch } = request
        return (
          override(request) || {
            memberId,
            memberEpoch: memberEpoch === 0 ? ++epoch : memberEpoch,
            heartbeatIntervalMs: 100,
            assignment:
              memberEpoch === 0
                ? { topicPartitions: [{ topicId: TOPIC_ID, partitions: [0] }] }
                : null,
          }
        )
      })
      return { cluster, breaker: outages(cluster), heartbeats }
    }

    it("caps every heartbeat backoff at about a second while the coordinator is loading, as Java's retry.backoff.max.ms does", async () => {
      // The schedule itself, with no clock: uncapped it would be 0.3, 0.6, 1.2, 2.4 and 4.8 s
      // (each up to 20% either way), so the fourth step alone would already exceed the cap.
      const schedule = new HeartbeatBackoff(SLOW_RETRY)
      const steps = []
      for (let attempt = 0; attempt < 6; attempt++) {
        schedule.onFailedAttempt(0)
        steps.push(schedule.remaining(0))
      }
      expect(steps.every((delay) => delay <= 1000)).toBe(true)
      expect(steps.slice(-2).every((delay) => delay >= 800)).toBe(true)

      // The consumer's own heartbeat arms that same schedule. A lost connection never reaches it:
      // the coordinator lookup retries inside the cluster's retrier and the heartbeat only sees the
      // lookup's final failure. A coordinator that answers it is still loading does, on every
      // heartbeat, so every delay armed through that answer is within the cap.
      const armed = []
      const arm = HeartbeatBackoff.prototype.onFailedAttempt
      jest
        .spyOn(HeartbeatBackoff.prototype, 'onFailedAttempt')
        .mockImplementation(function (now, floor) {
          arm.call(this, now, floor)
          armed.push(this.remaining(now))
        })
      let loading = false
      const { cluster, heartbeats } = fencingScenario(({ memberId, memberEpoch }) =>
        loading
          ? {
              errorCode: COORDINATOR_LOAD_IN_PROGRESS,
              memberId,
              memberEpoch,
              heartbeatIntervalMs: 100,
              assignment: null,
            }
          : null
      )
      consumer = new Kafka(cluster.kafkaOptions({ retry: SLOW_RETRY })).consumer({
        groupId: 'outage-group',
        groupProtocol: 'consumer',
        maxWaitTimeInMs: 20,
        retry: SLOW_RETRY,
      })
      const events = { crashes: [], records: [] }
      consumer.on(consumer.events.CRASH, ({ payload }) => events.crashes.push(payload))
      await start(events, { autoCommit: false })
      await until(() => events.records.length === 1, 'the first record')

      loading = true
      await until(() => armed.length >= 5, 'five heartbeat backoffs while loading', 4000)
      loading = false
      const before = heartbeats.length
      await until(() => heartbeats.length > before, 'a heartbeat once loading ended', 4000)

      // Uncapped, the fourth and fifth delays are 2.4 and 4.8 s (each up to 20% either way).
      expect(armed.every((delay) => delay <= 1000)).toBe(true)
      expect(armed.slice(3, 5).every((delay) => delay >= 800)).toBe(true)
      expect(events.crashes).toEqual([])
    })

    it('delivers nothing more from a batch once a background heartbeat answers that it is fenced', async () => {
      const entered = []
      let inHandler = false
      let enteredAtFence = null
      // Only a heartbeat that arrives while a record is in the handler is fenced: that one is the
      // 100 ms timer's, never the runner's own per-message call, which runs after the handler.
      const { cluster } = fencingScenario(({ memberId, memberEpoch }) => {
        if (memberEpoch <= 0 || enteredAtFence !== null || !inHandler) return null
        enteredAtFence = entered.length
        return {
          errorCode: 110,
          memberId,
          memberEpoch,
          heartbeatIntervalMs: 100,
          assignment: null,
        }
      })
      cluster.answer('Fetch', async ({ maxWaitMs, topics }) => {
        const [{ partition, fetchOffset }] = topics[0].partitions
        if (fetchOffset !== '0' || entered.length > 0) {
          await sleep(maxWaitMs)
          return { partitions: [{ partition, errorCode: 0, records: false }] }
        }
        const batch = await RecordBatch({
          firstOffset: fetchOffset,
          firstTimestamp: 1700000000000,
          maxTimestamp: 1700000000000,
          records: [0, 1, 2].map((offsetDelta) =>
            RecordEncoder({ offsetDelta, key: Buffer.from('key'), value: Buffer.from('value') })
          ),
        })
        return { partitions: [{ partition, errorCode: 0, records: Buffer.from(batch.buffer) }] }
      })
      consumer = new Kafka(cluster.kafkaOptions({ retry: RETRY })).consumer({
        groupId: 'outage-group',
        groupProtocol: 'consumer',
        maxWaitTimeInMs: 20,
        retry: RETRY,
      })
      let enteredAtLoss = null
      consumer.on(consumer.events.PARTITIONS_LOST, () => {
        enteredAtLoss ??= entered.length
      })
      await consumer.connect()
      await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
      await consumer.run({
        autoCommit: false,
        eachMessage: async ({ message }) => {
          entered.push(message.offset)
          inHandler = true
          await sleep(300)
          inHandler = false
        },
      })
      await until(() => enteredAtLoss !== null, 'the lost partitions', 2000)

      expect(enteredAtFence).toBe(1)
      expect(entered.slice(0, enteredAtLoss)).toEqual(['0'])
    })
  })

  it('a classic member delivers nothing more once a background heartbeat answers that it is unknown, and gets every record again after its rejoin', async () => {
    const records = ['0', '1', '2', '3', '4', '5']
    const cluster = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: COORDINATOR,
    })
    const entered = []
    let inHandler = false
    let enteredAtFence = null
    cluster.answer('Heartbeat', () => {
      if (!inHandler || enteredAtFence !== null) return { errorCode: 0 }
      enteredAtFence = entered.length
      return { errorCode: 25 }
    })
    // A long poll keeps the fetch loop from settling for seconds after the loss, the window in
    // which the member used to go on delivering.
    cluster.answer('Fetch', async ({ maxWaitMs, topics }) => {
      const [{ partition, fetchOffset }] = topics[0].partitions
      const first = Number(fetchOffset)
      if (first >= records.length) {
        await sleep(maxWaitMs)
        return { partitions: [{ partition, errorCode: 0, records: false }] }
      }
      const batch = await RecordBatch({
        firstOffset: fetchOffset,
        firstTimestamp: 1700000000000,
        maxTimestamp: 1700000000000,
        records: records
          .slice(first)
          .map((_, offsetDelta) =>
            RecordEncoder({ offsetDelta, key: Buffer.from('key'), value: Buffer.from('value') })
          ),
      })
      return { partitions: [{ partition, errorCode: 0, records: Buffer.from(batch.buffer) }] }
    })
    consumer = new Kafka(cluster.kafkaOptions({ retry: RETRY })).consumer({
      groupId: 'outage-group',
      heartbeatInterval: 100,
      maxWaitTimeInMs: 3000,
      retry: RETRY,
    })
    let enteredAtLoss = null
    consumer.on(consumer.events.PARTITIONS_LOST, () => {
      enteredAtLoss ??= entered.length
    })
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      eachMessage: async ({ message }) => {
        entered.push(message.offset)
        inHandler = true
        await sleep(200)
        inHandler = false
      },
    })
    await until(() => enteredAtLoss !== null, 'the lost partitions', 2000)
    await until(() => entered.length >= enteredAtLoss + records.length, 'the redelivery', 2000)

    expect(entered.slice(0, enteredAtLoss)).toEqual(records.slice(0, enteredAtFence))
    expect(entered.slice(enteredAtLoss)).toEqual(records)
  })

  it('a cluster another consumer disconnected under a running one leaves no connection behind', async () => {
    const scripted = groupScript(createScriptedCluster({ nodes: NODES }), {
      coordinator: COORDINATOR,
      batches: 1,
    })
    const shared = createCluster(
      { socketFactory: scripted.socketFactory, connectionTimeout: 1000, requestTimeout: 5000 },
      NODES.map(({ host, port }) => `${host}:${port}`)
    )
    const unused = createConsumer({ cluster: shared, groupId: 'outage-group', logger: newLogger() })
    consumer = createConsumer({
      cluster: shared,
      groupId: 'outage-group',
      logger: newLogger(),
      heartbeatInterval: 100,
      maxWaitTimeInMs: 20,
    })
    const events = { records: [] }
    await start(events)
    await until(() => events.records.length === 1, 'the first record')

    await unused.disconnect()
    await sleep(OUTAGE_MS / 2)
    await consumer.disconnect()
    consumer = undefined
    const disconnectedAt = scripted.requests().length
    await sleep(OUTAGE_MS)

    expect(scripted.sockets().filter((socket) => !socket.destroyed)).toEqual([])
    expect(scripted.requests().slice(disconnectedAt)).toEqual([])
  })
})
