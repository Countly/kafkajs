const Broker = require('../src/broker')
const Cluster = require('../src/cluster')
const ConnectionPool = require('../src/network/connectionPool')
const InstrumentationEventEmitter = require('../src/instrumentation/emitter')
const { ConsumerOperation } = require('../src/consumer/groupProtocol/interface')
const { ShareSession } = require('../src/consumer/share/shareSession')
const { ShareFetchLoop } = require('../src/consumer/share/shareFetchLoop')
const {
  batch,
  record,
} = require('../src/protocol/requests/fetch/__tests__/fixtures/recordBatchBytes')
const { newLogger } = require('./index')
const { createScriptedCluster } = require('./scriptedCluster')
const { ShareSessionModel, installSessionModel } = require('./shareSessionModel')
const { Schedule } = require('./schedule')
const Kafka = require('../src')
require('./shareConsumerAccess')
const { performance: monotonicClock } = require('node:perf_hooks')
const monotonicNow = monotonicClock.now.bind(monotonicClock)

/** Two topic ids the share specs use as topics A and B. */
const A = '00112233-4455-6677-8899-aabbccddeeff'
const B = '10112233-4455-6677-8899-aabbccddeeff'

/**
 * @param {number|string|bigint} first First offset.
 * @param {number|string|bigint} last Last offset.
 * @param {number} [deliveryCount=1] Delivery count of the range.
 * @returns {object} One acquired range with the wire pair's literal string offsets.
 */
const acquired = (first, last, deliveryCount = 1) => ({
  firstOffset: String(first),
  lastOffset: String(last),
  deliveryCount,
})

/**
 * @param {number|string|bigint} base Base offset of the batch.
 * @param {string[]} values Record values, one record each.
 * @returns {string} Hex of one valid record batch carrying those records.
 */
const recordsHex = (base, values) =>
  batch({
    baseOffset: BigInt(base),
    records: values.map((value, i) => record({ offsetDelta: i, key: `k${i}`, value })),
  }).toString('hex')

/**
 * @param {object} options Partition answer fields; every one has a quiet default.
 * @param {number} options.partition Partition index.
 * @returns {object} A complete ShareFetch partition answer.
 */
const part = ({
  topicId = A,
  partition,
  code = 0,
  ack = 0,
  leader = { leaderId: -1, leaderEpoch: -1 },
  acquire = [],
  records = '',
}) => ({
  topicId,
  partitionIndex: partition,
  errorCode: code,
  errorMessage: null,
  acknowledgeErrorCode: ack,
  acknowledgeErrorMessage: null,
  currentLeader: leader,
  acquiredRecords: acquire,
  records,
})

/**
 * @param {object[]} rows Partition answers that carry their `topicId`.
 * @returns {object[]} The rows grouped by topic id the way the wire answer lists them.
 */
const group = (rows) => {
  const topics = new Map()
  for (const { topicId, ...partition } of rows) {
    if (!topics.has(topicId)) topics.set(topicId, { topicId, partitions: [] })
    topics.get(topicId).partitions.push(partition)
  }
  return [...topics.values()]
}

/**
 * @param {object[]} rows Complete partition answers.
 * @param {object} [extra] Top-level fields laid over the defaults.
 * @returns {object} A ShareFetch answer.
 */
const fetchAnswer = (rows, extra = {}) => ({
  errorCode: 0,
  errorMessage: null,
  throttleTime: 0,
  acquisitionLockTimeoutMs: 15000,
  nodeEndpoints: [],
  responses: group(rows),
  ...extra,
})

/**
 * @param {Array<{topicId?: string, partition: number, code?: number}>} rows One row per partition.
 * @param {object} [extra] Top-level fields laid over the defaults.
 * @returns {object} A ShareAcknowledge answer.
 */
const ackAnswer = (rows, extra = {}) => ({
  errorCode: 0,
  errorMessage: null,
  throttleTime: 0,
  acquisitionLockTimeoutMs: 15000,
  nodeEndpoints: [],
  responses: group(
    rows.map(({ topicId = A, partition, code = 0 }) => ({
      topicId,
      partitionIndex: partition,
      errorCode: code,
      errorMessage: null,
      currentLeader: { leaderId: -1, leaderEpoch: -1 },
    }))
  ),
  ...extra,
})

/**
 * @param {number} code Top-level error code.
 * @returns {object} A top-level failure answer with no partitions.
 */
const topError = (code) => fetchAnswer([], { errorCode: code })

/**
 * @param {'ShareFetch'|'ShareAcknowledge'} api The request's API name.
 * @param {object} fields The request's decoded fields.
 * @returns {object} The answer a quiet broker gives: every listed partition confirmed, no records.
 */
const echo = (api, fields) => {
  const listed = fields.topics.flatMap((topic) =>
    topic.partitions.map((partition) => ({
      topicId: topic.topicId,
      partition: partition.partitionIndex,
    }))
  )
  return api === 'ShareFetch'
    ? fetchAnswer(listed.map(({ topicId, partition }) => part({ topicId, partition })))
    : ackAnswer(listed)
}

/**
 * @param {object} cluster Scripted cluster.
 * @param {...number} keys API keys; both share APIs when none is given.
 * @returns {object[]} The share frames the client wrote, oldest first.
 */
const frames = (cluster, ...keys) =>
  cluster
    .requests()
    .filter(({ apiKey }) => (keys.length ? keys.includes(apiKey) : apiKey >= 78 && apiKey <= 79))

/**
 * Lets queued socket and promise work run without any timer. Use it to prove that something does
 * not happen after the stage that would cause it was reached; wait for a stage with `until`.
 * @returns {Promise<void>}
 */
const flush = async () => {
  for (let turn = 0; turn < 20; turn++) await new Promise(setImmediate)
}

/**
 * Waits for a condition without a timer: one macrotask turn per check. The bound uses the original
 * monotonic clock so fake application clocks stay under the test's control; real pacing and retry
 * timers still get time to run regardless of how quickly Node processes immediate callbacks.
 * @param {() => boolean} predicate The reached-stage condition.
 * @param {string} what What is awaited, named by the failure.
 * @returns {Promise<void>}
 * @throws {Error} When the condition does not hold within two real seconds.
 */
const until = async (predicate, what) => {
  const deadline = monotonicNow() + 2000
  while (!predicate() && monotonicNow() < deadline) await new Promise(setImmediate)
  if (!predicate()) throw new Error(`${what} did not happen`)
}

/** @returns {{promise: Promise<void>, resolve: () => void}} A promise the test settles by hand. */
const deferred = () => {
  const gate = {}
  gate.promise = new Promise((resolve) => {
    gate.resolve = resolve
  })
  return gate
}

/**
 * Fake timers plus a monotonic clock the test can move without delivering any timer. `setImmediate`
 * and microtasks stay real; `performance.now` reads the fake `Date` since `install`, so a due timer
 * reads the clock when it runs, and `skew` followed by a later `advance` models a delayed timer.
 * Call `restore` in guaranteed cleanup.
 */
class ShareClock {
  /** @returns {ShareClock} An uninstalled clock with no timer or spy ownership. */
  constructor() {
    this.skewMs = 0
    this.origin = 0
    this.reading = null
  }

  /** @returns {ShareClock} This clock, with fake timers installed and `performance.now` at zero. */
  install() {
    jest.useFakeTimers({
      now: 1000000,
      doNotFake: ['setImmediate', 'queueMicrotask', 'nextTick', 'hrtime', 'performance'],
    })
    this.origin = Date.now()
    this.reading = jest
      .spyOn(performance, 'now')
      .mockImplementation(() => Date.now() - this.origin + this.skewMs)
    return this
  }

  /**
   * @param {number} ms Milliseconds the clock jumps without any timer being delivered.
   * @returns {void}
   */
  skew(ms) {
    this.skewMs += ms
  }

  /**
   * @param {number} ms Milliseconds of fake time to deliver, timer by timer.
   * @returns {Promise<void>} Resolves once the scripted sockets answered what the timers started.
   */
  async advance(ms) {
    await jest.advanceTimersByTimeAsync(ms)
    await flush()
  }

  /** @returns {void} Restores real timers and the real `performance.now`. */
  restore() {
    this.reading?.mockRestore()
    jest.useRealTimers()
  }
}

/**
 * @param {number} partition Partition index.
 * @param {number|string|bigint} base First offset acquired.
 * @param {string[]} values One record value per offset.
 * @param {object} [extra] Partition fields laid over the defaults.
 * @returns {object} The partition answer of a fetch that acquires `values` of `partition` from `base`.
 */
const acquire = (partition, base, values, extra = {}) => {
  const first = BigInt(base)
  return part({
    partition,
    acquire: [acquired(first, first + BigInt(values.length - 1))],
    records: recordsHex(first, values),
    ...extra,
  })
}

/**
 * A scripted cluster with one Broker, pool, operation, session and loop per node. Answers come
 * from `script`, falling back to the quiet broker even when no script is installed. The loop's
 * clock `clock.time` moves only when a pacing sleep or the test moves it. A run's pacing sleeps
 * are waits of its operation, as in production, but their timers are the test's: call
 * `run.holdSleeps()` and every later sleep waits in `run.timers` until the test releases it, so
 * the test decides when "timer delivery" happens and what the clock says by then.
 * @param {object} [options] Harness options.
 * @param {number} [options.nodes=1] Node count, at most three.
 * @param {object} [options.loop] Overrides of the loop's options.
 * @param {object} [options.pool] Overrides of the connection pool's options.
 * @param {Map<string, string>} [options.names] Topic name by id for the mocked metadata.
 * @returns {Promise<object>} The harness: `cluster`, `schedule`, `clock`, `metadata`, `members`,
 *   `pools`, `newPool`, `runOn`, `gates`, `hold`, `script`, `scriptNodes`, `realCluster`, `close`.
 */
const harness = async ({
  nodes = 1,
  loop = {},
  pool: poolOptions = {},
  names = new Map([
    [A, 'topic-a'],
    [B, 'topic-b'],
  ]),
} = {}) => {
  const schedule = new Schedule()
  const topology = [0, 1, 2].slice(0, nodes).map((id) => ({ id, host: `node${id}`, port: 9092 }))
  const cluster = createScriptedCluster({ nodes: topology, profile: 'share', schedule })
  for (const api of ['ShareFetch', 'ShareAcknowledge'])
    cluster.answer(api, (fields) => echo(api, fields))
  const clock = { time: 1000 }
  const gates = []
  const pools = []
  const runs = []
  const closers = []
  const metadata = {
    topicName: jest.fn((id) => names.get(id)),
    topicId: jest.fn((name) => [...names].find(([, candidate]) => candidate === name)?.[0]),
    hasNode: jest.fn(() => true),
    cachedLeader: jest.fn(() => 0),
    hintWrite: jest.fn(() => ({ disconnects: 0, recoveries: 0, revision: 0 })),
    publishLeaderHints: jest.fn(({ hints }) => hints.length),
    refreshMetadata: jest.fn(async () => {}),
  }
  const routing = { cluster: metadata }
  const newPool = (node) => {
    const created = new ConnectionPool({
      host: node.host,
      port: node.port,
      clientId: 'test-client',
      socketFactory: cluster.socketFactory,
      logger: newLogger(),
      // The setup deadline runs on the real clock and is not what these tests are about. A poll that
      // misses it writes nothing, and its test then waits for a request that never comes.
      connectionTimeout: 120000,
      requestTimeout: 1000,
      enforceRequestTimeout: false,
      connectionsMaxIdle: 0,
      ...poolOptions,
    })
    pools.push(created)
    return created
  }
  /** One run on a node: its own operation, session, loop and observers, over the node's broker. */
  const runOn = ({ node, pool, broker }) => {
    const run = {
      node,
      pool,
      broker,
      want: [],
      handled: [],
      results: [],
      moves: [],
      fatals: [],
      resets: [],
      sleeps: [],
      timers: [],
    }
    let holding = false
    /**
     * Makes every later pacing sleep of this run wait in `run.timers` until the test releases it.
     * @returns {void}
     */
    run.holdSleeps = () => {
      holding = true
    }
    /** @returns {Promise<{delay: number, release: () => void}>} The oldest held pacing timer. */
    run.nextTimer = async () => {
      await until(() => run.timers.length > 0, 'a pacing timer')
      return run.timers[0]
    }
    run.operation = new ConsumerOperation()
    jest.spyOn(run.operation, 'sleep').mockImplementation((delay) => {
      run.sleeps.push(delay)
      if (!holding) {
        clock.time += delay
        return Promise.resolve()
      }
      const gate = deferred()
      const timer = {
        delay,
        release: () => {
          run.timers.splice(run.timers.indexOf(timer), 1)
          gate.resolve()
        },
      }
      run.timers.push(timer)
      return run.operation.wait(() => gate.promise)
    })
    run.session = new ShareSession({ operation: run.operation })
    run.dispatch = async (rows) => {
      for (const row of rows) {
        const offsets = []
        row.walk.deliver.records.forEach((message, i) => {
          run.handled.push({
            partition: row.partition,
            topicId: row.topicId,
            offset: message.offset,
            value: message.value.toString(),
            deliveryCount: row.walk.deliver.deliveryCounts[i],
            token: row.token,
          })
          offsets.push(message.offset)
        })
        if (offsets.length) row.ledger.complete(offsets, 'accept')
      }
    }
    runs.push(run)
    run.loop = new ShareFetchLoop({
      session: run.session,
      groupId: 'group',
      memberId: 'member',
      minBytes: 1,
      maxBytes: 1048576,
      maxRecords: 500,
      acquireMode: 'record_limit',
      broker,
      cluster: routing.cluster,
      logger: newLogger(),
      now: () => clock.time,
      wanted: () => run.want,
      onResults: (results, row) =>
        run.results.push(
          ...results.map((outcome) => ({
            ...outcome,
            partition: row.partition,
            topicId: row.topicId,
          }))
        ),
      onMove: (move) => run.moves.push(move),
      onFatal: (error) => run.fatals.push(error),
      onReset: (open, reason, cause) => run.resets.push({ reason, cause }),
      dispatch: (rows) => run.dispatch(rows),
      ...loop,
    })
    return run
  }
  const members = []
  for (const node of topology) {
    const pool = newPool(node)
    const broker = new Broker({ connectionPool: pool, logger: newLogger() })
    await broker.connect()
    members.push(runOn({ node, pool, broker }))
  }
  return {
    cluster,
    schedule,
    clock,
    metadata,
    members,
    pools,
    newPool,
    runOn,
    gates,
    /**
     * Holds every call that matches `selector` at the wire until the test releases it; `close`
     * releases a gate the test left unsettled.
     * @param {object} selector Which calls to hold, for example `{ api: 'ShareFetch' }`.
     * @returns {object} The schedule's gate: `arrived()`, `release(value?)` and `fail(error)`.
     */
    hold(selector) {
      const gate = schedule.hold(selector)
      gates.push(gate)
      return gate
    },
    /**
     * Answers the next calls of `api`, on any node, from `steps` in order.
     * @param {'ShareFetch'|'ShareAcknowledge'|'Metadata'} api The request's API name.
     * @param {Array<object|((fields: object, call: object) => object|undefined)>} [steps] One
     *   answer, or a function that builds it from the request's fields and may return nothing, per
     *   call. A call past the end, or a step that gives nothing, gets the quiet broker's answer.
     * @returns {void}
     */
    script(api, steps = []) {
      const queue = [...steps]
      cluster.answer(api, (fields, call) => {
        const step = queue.shift()
        const answer = typeof step === 'function' ? step(fields, call) : step
        return answer ?? echo(api, fields)
      })
    },
    /**
     * Like `script`, with a separate list of answers for each node, so concurrent nodes never take
     * each other's steps.
     * @param {'ShareFetch'|'ShareAcknowledge'} api The request's API name.
     * @param {Record<number, Array<object|((fields: object, call: object) => object|undefined)>>} byNode
     *   The ordered steps by node id; the lists are consumed.
     * @returns {void}
     */
    scriptNodes(api, byNode) {
      cluster.answer(api, (fields, call) => {
        const step = byNode[call.node]?.shift()
        const answer = typeof step === 'function' ? step(fields, call) : step
        return answer ?? echo(api, fields)
      })
    },
    /**
     * Puts a real Cluster, with its brokers, connections and metadata cache, behind the scripted
     * wire and gives it to every run's loop, now and later, in place of the mocked metadata.
     * @param {Record<string, {topicId: string, partitions: Array<{leader: number, epoch: number}>}>} topics
     *   The metadata the wire serves, by topic name; the test edits the returned `table` to change it.
     * @returns {Promise<{cluster: Cluster, table: Map<string, object>, recreated: object[], refreshes: () => number}>}
     *   The cluster, the served table, every topic-recreated event and the count of Metadata
     *   requests written since the cluster finished connecting.
     */
    async realCluster(topics) {
      const table = new Map(Object.entries(topics))
      cluster.answer('Metadata', (fields) => ({
        brokers: topology.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
        controllerId: 0,
        topics: (fields.topics ?? [...table.keys()].map((name) => ({ name }))).map(({ name }) => {
          const entry = table.get(name)
          return {
            errorCode: entry ? 0 : 3,
            name,
            topicId: entry ? entry.topicId : '00000000-0000-0000-0000-000000000000',
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: (entry ? entry.partitions : []).map(
              ({ leader, epoch }, partitionIndex) => ({
                errorCode: 0,
                partitionIndex,
                leaderId: leader,
                leaderEpoch: epoch,
                replicas: [leader],
                isr: [leader],
                offlineReplicas: [],
              })
            ),
          }
        }),
      }))
      const { clientId, brokers, socketFactory, connectionTimeout } = cluster.kafkaOptions()
      const real = new Cluster({
        logger: newLogger(),
        clientId,
        brokers,
        socketFactory,
        connectionTimeout,
        requestTimeout: 30000,
        enforceRequestTimeout: false,
        allowAutoTopicCreation: false,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        retry: { retries: 0 },
      })
      await real.connect()
      for (const name of table.keys()) await real.addTargetTopic(name)
      const recreated = []
      real.onTopicRecreated((event) => recreated.push(event))
      const metadataFrames = () => cluster.requests().filter(({ api }) => api === 'Metadata').length
      const baseline = metadataFrames()
      closers.push(() => real.disconnect())
      routing.cluster = real
      for (const run of runs) run.loop.cluster = real
      return { cluster: real, table, recreated, refreshes: () => metadataFrames() - baseline }
    },
    /**
     * Ends the harness: releases every unsettled gate and held timer, disposes every loop, closes
     * the real cluster and destroys every pool, then asks the scripted cluster for its first
     * recorded failure, such as a request it had no answer for.
     * @returns {Promise<void>}
     * @throws {Error} The scripted cluster's first recorded failure, or else the first failure to
     *   disconnect the real cluster; everything else is closed before either is thrown.
     */
    async close() {
      for (const gate of gates) if (gate.settle) gate.release()
      cluster.cancelReplyHolds()
      for (const run of runs) {
        run.loop.dispose()
        for (const timer of [...run.timers]) timer.release()
      }
      const disconnected = await Promise.allSettled(closers.map((close) => close()))
      await Promise.all(pools.map((created) => created.destroy({ drainTimeout: 0 })))
      cluster.assertClean()
      const failed = disconnected.find(({ status }) => status === 'rejected')
      if (failed) throw failed.reason
    },
  }
}

/**
 * The coordinator's answer to a share heartbeat: the member joins at epoch 1 with every partition
 * of its subscribed topics, steady beats repeat the epoch with no assignment, a leave echoes -1.
 * @param {object} fields The decoded request.
 * @param {{interval: number, epochs: Map<string, number>, topics: Map<string, object>}} context The
 *   client's scripted state.
 * @returns {object} A ShareGroupHeartbeat answer.
 */
const heartbeatAnswer = (fields, { interval, epochs, topics }) => {
  if (fields.memberEpoch === -1) {
    return {
      errorCode: 0,
      memberId: fields.memberId,
      memberEpoch: -1,
      heartbeatIntervalMs: 0,
      assignment: null,
    }
  }
  const joining = fields.memberEpoch === 0
  if (joining) epochs.set(fields.memberId, (epochs.get(fields.memberId) ?? 0) + 1)
  return {
    errorCode: 0,
    errorMessage: null,
    memberId: fields.memberId,
    memberEpoch: epochs.get(fields.memberId) ?? 1,
    heartbeatIntervalMs: interval,
    assignment: joining
      ? {
          topicPartitions: (fields.subscribedTopicNames ?? [])
            .filter((name) => topics.has(name))
            .map((name) => ({
              topicId: topics.get(name).topicId,
              partitions: topics.get(name).partitions.map((_, index) => index),
            })),
        }
      : null,
  }
}

/**
 * A real `Kafka` client and share consumer over the scripted share cluster: Metadata serves
 * `topics`, the coordinator is node 0, and heartbeats, fetches and acknowledgements answer like a
 * quiet broker until a test scripts them. Real timers drive it; wait for a stage with `until`.
 * @param {object} [options] Client options.
 * @param {number} [options.nodes=1] Node count, at most three.
 * @param {string} [options.profile='share'] The scripted cluster profile.
 * @param {Record<string, [number, number]>} [options.advertise] Single-version overrides.
 * @param {object} [options.kafka] Overrides of the Kafka options.
 * @param {object} [options.share] Overrides of the shareConsumer options.
 * @param {number} [options.interval=50] The `heartbeatIntervalMs` the coordinator answers.
 * @param {Record<string, {topicId: string, partitions: Array<{leader: number, epoch: number}>}>} [options.topics]
 *   The metadata the wire serves, by topic name; the test edits the returned `table` to change it.
 * @returns {object} `{ client, consumer, cluster, schedule, table, script, hold, frames, close }`.
 */
const shareClient = ({
  nodes = 1,
  profile = 'share',
  advertise,
  kafka = {},
  share = {},
  interval = 50,
  topics = { 'topic-a': { topicId: A, partitions: [{ leader: 0, epoch: 1 }] } },
} = {}) => {
  const schedule = new Schedule()
  const topology = Array.from({ length: nodes }, (_, id) => ({
    id,
    host: `node${id}`,
    port: 9092,
  }))
  const cluster = createScriptedCluster({
    nodes: topology,
    profile,
    schedule,
    ...(advertise && { advertise }),
  })
  const table = new Map(Object.entries(topics))
  const epochs = new Map()
  const queues = new Map()
  const gates = []
  const nameOf = (id) => [...table].find(([, entry]) => entry.topicId === id)?.[0]
  cluster.answer('Metadata', (fields) => ({
    brokers: topology.map(({ id, host, port }) => ({ nodeId: id, host, port, rack: null })),
    controllerId: 0,
    topics: (fields.topics ?? [...table.keys()].map((name) => ({ name }))).map((request) => {
      const name = request.name ?? nameOf(request.topicId)
      const entry = table.get(name)
      return {
        errorCode: entry ? 0 : 3,
        name,
        topicId: entry ? entry.topicId : '00000000-0000-0000-0000-000000000000',
        isInternal: false,
        topicAuthorizedOperations: -2147483648,
        partitions: (entry ? entry.partitions : []).map(({ leader, epoch }, partitionIndex) => ({
          errorCode: 0,
          partitionIndex,
          leaderId: leader,
          leaderEpoch: epoch,
          replicas: [leader],
          isr: [leader],
          offlineReplicas: [],
        })),
      }
    }),
  }))
  const fallback = {
    ShareGroupHeartbeat: (fields) => heartbeatAnswer(fields, { interval, epochs, topics: table }),
    ShareFetch: (fields) => echo('ShareFetch', fields),
    ShareAcknowledge: (fields) => echo('ShareAcknowledge', fields),
  }
  for (const [api, answer] of Object.entries(fallback)) {
    cluster.answer(api, (fields, call) => {
      const step = queues.get(api)?.shift()
      const result = typeof step === 'function' ? step(fields, call) : step
      return result ?? answer(fields, call)
    })
  }
  const retry = { initialRetryTime: 50, maxRetryTime: 100, retries: 2, factor: 0 }
  const client = new Kafka(cluster.kafkaOptions({ retry, ...kafka }))
  const consumer = client.shareConsumer({
    groupId: 'group',
    ...share,
    retry: { ...retry, ...share.retry },
  })
  return {
    client,
    consumer,
    cluster,
    schedule,
    table,
    /**
     * Answers the next calls of `api` from `steps` in order; a call past the end, or a step that
     * gives nothing, gets the quiet answer.
     * @param {'ShareGroupHeartbeat'|'ShareFetch'|'ShareAcknowledge'} api The request's API name.
     * @param {Array<object|((fields: object, call: object) => object|undefined)>} steps The answers.
     * @returns {void}
     */
    script(api, steps) {
      queues.set(api, [...steps])
    },
    /**
     * Holds every call that matches `selector` at the wire until the test releases it.
     * @param {object} selector Which calls to hold, for example `{ api: 'ShareFetch' }`.
     * @returns {object} The schedule's gate.
     */
    hold(selector) {
      const gate = schedule.hold(selector)
      gates.push(gate)
      return gate
    },
    /**
     * @param {...number} keys API keys; both share APIs when none is given.
     * @returns {object[]} The share frames the client wrote, oldest first.
     */
    frames: (...keys) => frames(cluster, ...keys),
    /**
     * Releases every unsettled gate, disconnects without waiting and reports the scripted
     * cluster's first recorded failure.
     * @returns {Promise<void>}
     */
    async close() {
      for (const gate of gates) if (gate.settle) gate.release()
      cluster.cancelReplyHolds()
      await consumer.disconnect({ timeout: 0 })
      cluster.assertClean()
    },
  }
}

/**
 * Subscribe before the broker recreates a topic with a new, initially unknown ID.
 * @param {object} h Scripted share client.
 * @param {string} known Existing topic.
 * @param {string} name Topic to recreate.
 * @returns {Promise<void>}
 */
const subscribeBeforeRecreation = async (h, known, name) => {
  h.table.set(name, {
    topicId: 'deadbeef-1234-4567-abcd-123456789abc',
    partitions: [{ leader: 0, epoch: 1 }],
  })
  await h.consumer.subscribe({ topics: [known, name] })
  h.table.delete(name)
}

module.exports = {
  subscribeBeforeRecreation,
  A,
  B,
  acquired,
  recordsHex,
  part,
  group,
  fetchAnswer,
  ackAnswer,
  topError,
  echo,
  frames,
  flush,
  until,
  deferred,
  ShareClock,
  acquire,
  harness,
  heartbeatAnswer,
  shareClient,
  ShareSessionModel,
  installSessionModel,
}
