'use strict'

/**
 * Live listener-move runner. Runs under `node --test` against `docker-compose.endpoint-move.yml`
 * (the gate's e2e-endpoint-ownership checks, one per supported Kafka line) and proves on a real
 * cluster that clients follow a port-only move of the broker that coordinates them:
 *
 * - every lane (plaintext, TLS, SASL_SSL with SCRAM-SHA-256 and with OAUTHBEARER, and with GSSAPI
 *   where the run supplies a KDC) runs a classic consumer, a consumer-protocol consumer, a
 *   producer, a transactional producer with sendOffsets and an admin client whose group and
 *   transaction coordinators are node 2;
 * - node 2 is recreated with other client ports (same id, host and data); then the node leading
 *   the KRaft metadata quorum is stopped while every lane makes a controller-directed admin call,
 *   and started again; then a preferred election hands the coordinators back to node 2, so the
 *   coordinator and the controller move independently of the port move;
 * - the written frames, observed on the sockets themselves, show heartbeats, TxnOffsetCommit and
 *   EndTxn (and under transaction version 1 AddPartitionsToTxn and AddOffsetsToTxn) on the new
 *   port, the transaction protocol of the cluster's finalized `transaction.version`, Metadata
 *   before the first frame to the new port and no write to the old port;
 * - no consumer is fenced or rejoins: none gives up partitions, the classic member id and the
 *   consumer-protocol membership (one epoch-0 join, epochs never going back) stay the same;
 * - each client role stays within its socket budget, the process within the broker connection
 *   quota set from those budgets, and within a memory ceiling.
 *
 * `ENDPOINT_OWNERSHIP_TRANSACTION_VERSION=1` lowers the cluster's `transaction.version` to 1
 * before the lanes start. The share segment skips, with the broker's refusal as its reason, on a
 * line that cannot run share groups; the gate's per-line contract says which lines must run it.
 * Facts go to `.tmp/e2e/endpoint-ownership.jsonl`, quota and capability facts in rows of their
 * own. The process must exit on its own once every client has disconnected, so a retained timer
 * or socket fails the check by its deadline.
 */
const { describe, test, before, after } = require('node:test')
const assert = require('node:assert/strict')
const { randomBytes } = require('crypto')
const {
  Kafka,
  logLevel,
  ConfigResourceTypes,
  AlterConfigOpTypes,
  KafkaJSShareGroupsNotSupportedError,
} = require('../../index')
require('../../testHelpers/shareConsumerAccess')
const Connection = require('../../src/network/connection')
const defaultSocketFactory = require('../../src/network/socketFactory')
const FindCoordinator = require('../../src/protocol/requests/findCoordinator')
const COORDINATOR_TYPES = require('../../src/protocol/coordinatorTypes')
const { createLogger, LEVELS } = require('../../src/loggers')
const LoggerConsole = require('../../src/loggers/console')
const { writeEvidence } = require('../../testHelpers/e2eEvidence')
const KdcFixture = require('../../testHelpers/kerberos')
const {
  API,
  HOST,
  MOVED_NODE,
  PORTS,
  SOCKET_BUDGET,
  ControllerMove,
  ListenerMove,
  SocketCensus,
  connectionQuota,
  coordinatorPartition,
  electPreferredLeaders,
  peakByNode,
  pickCoordinatedKeys,
  selectLanes,
  waitUntil,
} = require('./endpointOwnershipFixture')

const EVIDENCE = 'endpoint-ownership'
const OFFSETS_TOPIC = '__consumer_offsets'
const TRANSACTION_TOPIC = '__transaction_state'
const PARTITIONS = 3
const RECORDS = 10
const RETRY = { retries: 30, initialRetryTime: 300, maxRetryTime: 2000 }
const LANES = selectLanes()
const PINNED_TRANSACTION_VERSION =
  process.env.ENDPOINT_OWNERSHIP_TRANSACTION_VERSION === '1' ? 1 : null
const QUOTA = connectionQuota(LANES.length)
// A gross-retention ceiling for a run of a few minutes; long-window growth is the memory gates' job.
const RSS_CEILING = 512 * 1024 * 1024
const LANE_ROLES = ['producer', 'transactional', 'admin', 'classic', 'consumer']
/** kafka1's and kafka3's plaintext ports; kafka2's is the listener move's current one. */
const NODE_PLAINTEXT = { 1: 9092, 3: 9098 }
const nonce = randomBytes(4).toString('hex')

/**
 * @param {string} event the row kind
 * @param {object} fields the measured facts
 * @returns {void}
 */
const evidence = (event, fields) =>
  writeEvidence(EVIDENCE, { event, nonce, rss: process.memoryUsage().rss, ...fields })

/**
 * Waits for every promise, then rethrows the first rejection.
 * @param {Promise<*>[]} work
 * @returns {Promise<void>}
 * @throws {Error} the first rejection reason
 */
const settleAll = async (work) => {
  const failure = (await Promise.allSettled(work)).find(({ status }) => status === 'rejected')
  if (failure) throw failure.reason
}

/**
 * Runs one step of a segment and names it in its failure, so a failed run says which step failed.
 * @template T
 * @param {string} label
 * @param {() => Promise<T>} work
 * @returns {Promise<T>}
 * @throws {Error} the step's failure, its message prefixed with `label`, the original as cause
 */
const step = async (label, work) => {
  try {
    return await work()
  } catch (error) {
    throw new Error(`${label}: ${error?.message}`, { cause: error })
  }
}

/**
 * Runs `work`, then `cleanup` whatever happened; a cleanup failure never hides the work's own.
 * @param {() => Promise<*>} work
 * @param {() => Promise<*>} cleanup
 * @returns {Promise<void>}
 * @throws {Error} the work's failure, else the cleanup's
 */
const withCleanup = async (work, cleanup) => {
  let failure = null
  try {
    await work()
  } catch (error) {
    failure = error
  }
  try {
    await cleanup()
  } catch (error) {
    failure ??= error
  }
  if (failure) throw failure
}

/**
 * @param {import('../../types').Admin} admin a connected admin client
 * @param {string[]} topics topic names
 * @returns {Promise<object[][]>} each topic's partitions, in the order of `topics`, once every one
 *   has a leader and a full ISR
 */
const settledPartitions = (admin, topics) =>
  waitUntil(`leaders and full ISR of ${topics.join(', ')}`, 120000, async () => {
    const { topics: found } = await admin.fetchTopicMetadata({ topics })
    const byName = new Map(found.map(({ name, partitions }) => [name, partitions]))
    const settled = topics.every((topic) => {
      const partitions = byName.get(topic) ?? []
      return (
        partitions.length > 0 &&
        partitions.every(
          ({ leader, isr, replicas }) => leader >= 0 && isr.length === replicas.length
        )
      )
    })
    return settled && topics.map((topic) => byName.get(topic))
  })

/**
 * Asks one broker, over a connection of its own, which node coordinates each key.
 * @param {number} port the broker's plaintext port
 * @param {{ key: string, coordinatorType: number }[]} lookups
 * @param {string} expected the moved node's `host:port` on the plaintext listener
 * @returns {Promise<string[]>} one line per key the broker does not name the moved node and its
 *   address for, or answers with an error
 */
const disagreementsOf = async (port, lookups, expected) => {
  const connection = new Connection({
    host: HOST,
    port,
    logger: createLogger({ level: LEVELS.NOTHING, logCreator: LoggerConsole }),
    socketFactory: defaultSocketFactory(),
    clientId: `eo-coordinator-check-${nonce}`,
    connectionTimeout: 3000,
    requestTimeout: 10000,
  })
  const disagreements = []
  try {
    await connection.connect()
    const answers = await Promise.allSettled(
      lookups.map(({ key, coordinatorType }) =>
        connection.send(FindCoordinator.protocol({ version: 4 })({ groupId: key, coordinatorType }))
      )
    )
    answers.forEach((answer, i) => {
      const { key } = lookups[i]
      if (answer.status === 'rejected') {
        disagreements.push(`${key}: ${answer.reason?.message}`)
        return
      }
      const { coordinator } = answer.value
      if (
        coordinator.nodeId !== MOVED_NODE ||
        `${coordinator.host}:${coordinator.port}` !== expected
      ) {
        disagreements.push(
          `${key}: node ${coordinator.nodeId} (${coordinator.host}:${coordinator.port}), want node ${MOVED_NODE} (${expected})`
        )
      }
    })
  } catch (error) {
    disagreements.push(`connection: ${error?.message}`)
  } finally {
    await connection.disconnect()
  }
  return disagreements.map((line) => `port ${port} answers ${line}`)
}

/**
 * Waits until every key's coordinator partition is led by the moved node again, and until each
 * broker answers FindCoordinator with that node for every key, so no client is sent to another
 * node by a broker that has not applied the election yet.
 * @param {import('../../types').Admin} admin a connected admin client
 * @param {{ groups: string[], transactions: string[] }} keys the coordinated keys
 * @param {(nodeId: number) => number} plaintextPort a node's current plaintext port
 * @returns {Promise<void>}
 * @throws {Error} after 120 s each, naming the brokers that still answer otherwise
 */
const coordinatorsBack = async (admin, { groups, transactions }, plaintextPort) => {
  await waitUntil('coordinators back on the moved node', 120000, async () => {
    const [offsets, txn] = await settledPartitions(admin, [OFFSETS_TOPIC, TRANSACTION_TOPIC])
    const ledBy = (partitions, key) =>
      partitions.find(
        ({ partitionId }) => partitionId === coordinatorPartition(key, partitions.length)
      ).leader === MOVED_NODE
    return (
      groups.every((key) => ledBy(offsets, key)) && transactions.every((key) => ledBy(txn, key))
    )
  })
  const lookups = [
    ...groups.map((key) => ({ key, coordinatorType: COORDINATOR_TYPES.GROUP })),
    ...transactions.map((key) => ({ key, coordinatorType: COORDINATOR_TYPES.TRANSACTION })),
  ]
  const expected = `${HOST}:${plaintextPort(MOVED_NODE)}`
  let disagreements = []
  await waitUntil('every broker naming the moved node as coordinator', 120000, async () => {
    disagreements = (
      await Promise.all(
        [1, 2, 3].map((id) => disagreementsOf(plaintextPort(id), lookups, expected))
      )
    ).flat()
    return disagreements.length === 0
  }).catch((error) => {
    throw new Error(`${error.message}; ${disagreements.slice(0, 6).join('; ')}`, { cause: error })
  })
}

/**
 * Checks one role's sockets against its budget: its peak, and that it settles at or below its
 * settled count within 15 s.
 * @param {SocketCensus} census
 * @param {string} role a key of `SOCKET_BUDGET`
 * @param {string} label the lane or segment, for the message
 * @returns {Promise<void>}
 * @throws {AssertionError} when the role held or keeps more sockets than its budget
 */
const withinSocketBudget = async (census, role, label) => {
  const { peak, settled } = SOCKET_BUDGET[role]
  assert.ok(
    (census.peaks[role] ?? 0) <= peak,
    `${label}: ${role} held ${census.peaks[role]} sockets at once, budget ${peak}`
  )
  await waitUntil(`${label} ${role} settled`, 15000, () => census.open(role) <= settled).catch(() =>
    assert.fail(
      `${label}: ${role} keeps ${census.open(role)} sockets, budget ${settled}: ${census.openEndpoints(role)}`
    )
  )
}

/**
 * @param {import('../../types').Admin} admin a connected admin client
 * @param {number} brokerId
 * @returns {Promise<number>} the finalized `transaction.version` level that broker reports, 0 when
 *   the feature is not finalized
 */
const transactionVersionOf = async (admin, brokerId) => {
  const { finalizedFeatures } = await admin.describeFeatures({ brokerId })
  return finalizedFeatures['transaction.version']?.maxVersionLevel ?? 0
}

/**
 * Lowers the cluster's `transaction.version` to 1 (the safe downgrade the transaction version 1
 * cluster arm runs with `kafka-features.sh`) and waits until every broker reports it.
 * @param {import('../../types').Admin} admin a connected admin client
 * @returns {Promise<void>}
 * @throws {Error} when the controller refuses or a broker still reports another level after 120 s
 */
const pinTransactionVersionOne = async (admin) => {
  const [result] = await admin.updateFeatures({
    features: [{ name: 'transaction.version', maxVersionLevel: 1, upgradeType: 'safe-downgrade' }],
  })
  assert.equal(result.errorCode, 0, `transaction.version downgrade refused: ${result.errorMessage}`)
  await waitUntil('transaction.version 1 on every broker', 120000, async () => {
    const levels = await Promise.all([1, 2, 3].map((id) => transactionVersionOf(admin, id)))
    return levels.every((level) => level === 1)
  })
}

/**
 * Sets the cluster-wide `max.connections.per.ip` and waits until every broker reports it.
 * @param {import('../../types').Admin} admin a connected admin client
 * @param {number} quota
 * @returns {Promise<void>}
 * @throws {Error} when the change is refused or not visible on every broker within 60 s
 */
const setConnectionQuota = async (admin, quota) => {
  const name = 'max.connections.per.ip'
  const { resources } = await admin.incrementalAlterConfigs({
    resources: [
      {
        type: ConfigResourceTypes.BROKER,
        name: '',
        configEntries: [{ name, operation: AlterConfigOpTypes.SET, value: String(quota) }],
      },
    ],
  })
  assert.equal(resources[0].errorCode, 0, `${name} refused: ${resources[0].errorMessage}`)
  await waitUntil(`${name}=${quota} on every broker`, 60000, async () => {
    const { resources: described } = await admin.describeConfigs({
      includeSynonyms: false,
      resources: ['1', '2', '3'].map((id) => ({
        type: ConfigResourceTypes.BROKER,
        name: id,
        configNames: [name],
      })),
    })
    return described.every(({ configEntries }) =>
      configEntries.some(
        (entry) => entry.configName === name && entry.configValue === String(quota)
      )
    )
  })
}

/**
 * One security protocol's clients and what they observed: a census of their sockets, the records
 * each consumer received, the member ids each consumer joined with, every partition each consumer
 * gave up, the member epoch each answered consumer-protocol heartbeat was sent under, and any crash.
 */
class Lane {
  /**
   * @param {object} spec an entry of `LANES`
   * @param {{ classic: string, consumer: string, offsets: string, transactionalId: string }} keys
   *   group and transactional ids coordinated by the moved node
   */
  constructor(spec, keys) {
    this.spec = spec
    this.keys = keys
    this.topic = `eo-${spec.name}-${nonce}`
    this.output = `${this.topic}-out`
    this.census = new SocketCensus()
    this.received = { classic: new Set(), consumer: new Set() }
    this.memberIds = { classic: new Set(), consumer: new Set() }
    this.givenUp = []
    this.epochs = []
    this.crashes = []
    this.clients = []
    /** The clients' last warnings and errors, shown when a step of this lane fails. */
    this.log = []
  }

  /**
   * @param {string} role
   * @returns {Function} a log creator keeping this lane's first 30 and last 10 warning and error
   *   entries
   */
  logCreator(role) {
    return () =>
      ({ namespace, label, log: { message, nodeId, broker, error, retryCount, reason } }) => {
        this.log.push(
          `${label} ${role} ${namespace}: ${message} ${JSON.stringify({ nodeId, broker, error, retryCount, reason })}`
        )
        if (this.log.length > 40) this.log.splice(30, 1)
      }
  }

  /**
   * @param {string} role the client role, which the census tags its sockets with
   * @returns {Kafka} a client factory of its own for that role
   */
  kafka(role) {
    return new Kafka({
      clientId: `eo-${this.spec.name}-${role}-${nonce}`,
      brokers: [`${HOST}:${this.spec.seed}`],
      logLevel: logLevel.WARN,
      logCreator: this.logCreator(role),
      retry: RETRY,
      socketFactory: this.census.factory(role),
      ...this.spec.config(),
    })
  }

  /**
   * @param {'initial'|'moved'} side
   * @returns {string} node 2's address on this lane's listener
   */
  endpoint(side) {
    return `${HOST}:${PORTS[side][this.spec.listener]}`
  }

  /**
   * @template T
   * @param {T} client a client to disconnect when the lane closes
   * @returns {T}
   */
  own(client) {
    this.clients.push(client)
    return client
  }

  /** @returns {Promise<void>} once every client is connected and both consumers run */
  async start() {
    this.producer = this.own(this.kafka('producer').producer())
    this.transactional = this.own(
      this.kafka('transactional').producer({
        transactionalId: this.keys.transactionalId,
        maxInFlightRequests: 1,
      })
    )
    this.admin = this.own(this.kafka('admin').admin())
    await Promise.all([this.producer.connect(), this.transactional.connect(), this.admin.connect()])
    // A connected admin knows only its seed until it loads metadata; the controller move may stop
    // that seed, so the admin learns every broker first, as an admin in use would have.
    await this.admin.fetchTopicMetadata({ topics: [this.topic] })
    for (const protocol of ['classic', 'consumer']) {
      const consumer = this.own(
        this.kafka(protocol).consumer({ groupId: this.keys[protocol], groupProtocol: protocol })
      )
      consumer.on(consumer.events.GROUP_JOIN, ({ payload }) =>
        this.memberIds[protocol].add(payload.memberId)
      )
      for (const event of [consumer.events.PARTITIONS_REVOKED, consumer.events.PARTITIONS_LOST]) {
        consumer.on(event, ({ payload }) =>
          this.givenUp.push(`${protocol} ${event}: ${JSON.stringify(payload.partitions)}`)
        )
      }
      if (protocol === 'consumer') {
        consumer.on(consumer.events.HEARTBEAT, ({ payload }) =>
          this.epochs.push(payload.groupGenerationId)
        )
      }
      consumer.on(consumer.events.CRASH, ({ payload }) =>
        this.crashes.push(`${protocol}: ${payload.error?.name}: ${payload.error?.message}`)
      )
      await consumer.connect()
      await consumer.subscribe({ topic: this.topic, fromBeginning: true })
      await consumer.run({
        eachMessage: async ({ message }) => this.received[protocol].add(message.value.toString()),
      })
    }
  }

  /**
   * @param {string} phase the batch name
   * @returns {Promise<string[]>} the values sent
   */
  async produce(phase) {
    const values = Array.from({ length: RECORDS }, (_, i) => `${this.spec.name}-${phase}-${i}`)
    await this.producer.send({
      topic: this.topic,
      messages: values.map((value, i) => ({ key: String(i), value })),
    })
    return values
  }

  /**
   * @param {string[]} values values both consumers must have received
   * @returns {Promise<void>}
   */
  consumed(values) {
    return waitUntil(`${this.spec.name} consumers receiving ${values.length} records`, 90000, () =>
      Object.values(this.received).every((got) => values.every((value) => got.has(value)))
    )
  }

  /**
   * Commits one transaction that writes a record and the offsets group's positions.
   * @param {number} offset the position committed for every partition
   * @returns {Promise<number>} the frame position before the transaction
   */
  async commit(offset) {
    const mark = this.census.frames.mark()
    const transaction = await this.transactional.transaction()
    await transaction.send({ topic: this.output, messages: [{ value: `commit-${offset}` }] })
    await transaction.sendOffsets({
      consumerGroupId: this.keys.offsets,
      topics: [
        {
          topic: this.topic,
          partitions: Array.from({ length: PARTITIONS }, (_, partition) => ({
            partition,
            offset: String(offset),
          })),
        },
      ],
    })
    await transaction.commit()
    return mark
  }

  /**
   * @param {number} apiKey
   * @param {number} from a frame position
   * @returns {Promise<void>} once a frame of that API was written to node 2's moved address
   */
  writtenToMoved(apiKey, from) {
    return waitUntil(`${this.spec.name} API ${apiKey} on ${this.endpoint('moved')}`, 30000, () =>
      this.census.endpointsOf(apiKey, from).includes(this.endpoint('moved'))
    )
  }

  /**
   * Disconnects every client, then waits until none of their sockets is open.
   * @returns {Promise<void>}
   * @throws {Error} the first failed disconnect
   */
  async close() {
    await settleAll(this.clients.splice(0).map((client) => client.disconnect()))
    await waitUntil(`${this.spec.name} sockets closed`, 15000, () => this.census.open() === 0)
  }
}

describe('endpoint ownership (live)', () => {
  const move = new ListenerMove()
  const censuses = []
  let setup
  let transactionVersion
  /** @param {number} nodeId @returns {number} that node's current plaintext port */
  const plaintextPort = (nodeId) =>
    nodeId === MOVED_NODE ? move.current.plaintext : NODE_PLAINTEXT[nodeId]

  before(async () => {
    const census = new SocketCensus()
    censuses.push(census)
    const kafka = new Kafka({
      clientId: `eo-setup-${nonce}`,
      brokers: [`${HOST}:9092`],
      logLevel: logLevel.NOTHING,
      retry: RETRY,
      socketFactory: census.factory(),
    })
    const admin = kafka.admin()
    const warm = kafka.producer({ transactionalId: `eo-warm-${nonce}`, maxInFlightRequests: 1 })
    setup = { admin, warm }
    await admin.connect()
    const warmTopic = `eo-warm-${nonce}`
    await admin.createTopics({
      waitForLeaders: true,
      topics: [
        ...LANES.flatMap(({ name }) => [
          { topic: `eo-${name}-${nonce}`, numPartitions: PARTITIONS, replicationFactor: 2 },
          { topic: `eo-${name}-${nonce}-out`, numPartitions: 1, replicationFactor: 2 },
        ]),
        { topic: `eo-share-${nonce}`, numPartitions: 2, replicationFactor: 2 },
        { topic: warmTopic, numPartitions: 1, replicationFactor: 2 },
      ],
    })
    // FindCoordinator creates the two internal topics the coordinated keys are picked from.
    await admin.describeGroups([`eo-warm-${nonce}`])
    await warm.connect()
    const transaction = await warm.transaction()
    await transaction.send({ topic: warmTopic, messages: [{ value: 'warm' }] })
    await transaction.commit()
    await warm.disconnect()
    if (PINNED_TRANSACTION_VERSION === 1) await pinTransactionVersionOne(admin)
    transactionVersion = await transactionVersionOf(admin, MOVED_NODE)
    assert.ok([1, 2].includes(transactionVersion), `transaction.version ${transactionVersion}`)
    if (PINNED_TRANSACTION_VERSION !== null) {
      assert.equal(transactionVersion, PINNED_TRANSACTION_VERSION, 'pinned transaction.version')
    }
    await setConnectionQuota(admin, QUOTA)
    if (LANES.some(({ name }) => name === 'sasl-gssapi')) {
      const kdc = new KdcFixture()
      kdc.select(kdc.ticket('fresh'))
    }
    evidence('start', {
      kafkaVersion: process.env.KAFKA_VERSION ?? null,
      lanes: LANES.map(({ name }) => name),
      transactionVersion,
    })
    evidence('quota', { setting: 'max.connections.per.ip', value: QUOTA })
  })

  after(async () => {
    await setup?.admin.disconnect()
    // Leaves the fixture as it started, whatever the segments did.
    if (move.current !== PORTS.initial) await move.moveTo(PORTS.initial)
  })

  test('consumers, a transactional producer and an admin client follow a port-only move of their coordinator broker and a move of the active controller on every lane, within their socket budgets', async (t) => {
    const [offsets, transactions] = await settledPartitions(setup.admin, [
      OFFSETS_TOPIC,
      TRANSACTION_TOPIC,
    ])
    const lanes = LANES.map((spec) => {
      const prefix = `eo-${spec.name}-${nonce}`
      const [classic, consumer, groupOffsets] = pickCoordinatedKeys({
        prefix: `${prefix}-group`,
        count: 3,
        partitions: offsets,
      })
      const [transactionalId] = pickCoordinatedKeys({
        prefix: `${prefix}-txn`,
        count: 1,
        partitions: transactions,
      })
      return new Lane(spec, { classic, consumer, offsets: groupOffsets, transactionalId })
    })
    censuses.push(...lanes.map(({ census }) => census))
    const keys = {
      groups: lanes.flatMap(({ keys }) => [keys.classic, keys.consumer, keys.offsets]),
      transactions: lanes.map(({ keys }) => keys.transactionalId),
    }

    const closeLanes = () => settleAll(lanes.map((lane) => lane.close()))
    /**
     * @param {string} label
     * @param {(lane: Lane, i: number) => Promise<*>} work
     * @returns {Promise<*[]>} each lane's result, a failure naming the step and the lane and
     *   carrying the lane's last client warnings
     */
    const eachLane = (label, work) =>
      Promise.all(
        lanes.map((lane, i) =>
          step(`${label} (${lane.spec.name})`, () => work(lane, i)).catch((error) => {
            throw new Error(`${error.message}\nlast client warnings:\n${lane.log.join('\n')}`, {
              cause: error,
            })
          })
        )
      )
    await withCleanup(async () => {
      await eachLane('start', (lane) => lane.start())
      const before = await eachLane('first batch', (lane) => lane.produce('before'))
      await eachLane('first batch consumed', (lane, i) => lane.consumed(before[i]))
      await eachLane('first transaction', (lane) => lane.commit(1))

      const moveMarks = lanes.map(({ census }) => census.frames.mark())
      const moved = await step('port move', () => move.moveTo(PORTS.moved))
      const readyMarks = lanes.map(({ census }) => census.frames.mark())

      const later = await eachLane('second batch', (lane) => lane.produce('after'))
      await eachLane('second batch consumed', (lane, i) =>
        lane.consumed([...before[i], ...later[i]])
      )

      // Every lane makes a controller-directed call while the old active controller is down.
      const controllerMove = new ControllerMove({ plaintextPort })
      const controller = await step('controller move', () =>
        controllerMove.move(() =>
          eachLane('controller-directed call with the old controller down', (lane) =>
            lane.admin.createTopics({
              waitForLeaders: true,
              topics: [
                { topic: `${lane.topic}-controller`, numPartitions: 1, replicationFactor: 2 },
              ],
            })
          )
        )
      )

      await step('preferred election', () => electPreferredLeaders())
      await step('coordinators back', () => coordinatorsBack(setup.admin, keys, plaintextPort))
      const electedMarks = lanes.map(({ census }) => census.frames.mark())
      const commitMarks = await eachLane('second transaction', (lane) => lane.commit(2))

      // Under version 1 the transaction coordinator also takes AddPartitionsToTxn and
      // AddOffsetsToTxn; under version 2 neither is sent and EndTxn is v5 or later (KIP-890).
      const coordinatorApis =
        transactionVersion === 1
          ? [API.ADD_PARTITIONS_TO_TXN, API.ADD_OFFSETS_TO_TXN, API.TXN_OFFSET_COMMIT, API.END_TXN]
          : [API.TXN_OFFSET_COMMIT, API.END_TXN]
      for (const [i, lane] of lanes.entries()) {
        const name = lane.spec.name
        const newAddress = lane.endpoint('moved')
        for (const apiKey of coordinatorApis) {
          const written = lane.census.endpointsOf(apiKey, commitMarks[i])
          assert.ok(written.length > 0, `${name}: no API ${apiKey} frame after the election`)
          assert.deepEqual(new Set(written), new Set([newAddress]), `${name}: API ${apiKey}`)
        }
        const endTxnVersions = lane.census.frames
          .since(API.END_TXN)
          .map(({ apiVersion }) => apiVersion)
        assert.ok(
          endTxnVersions.length > 0 &&
            endTxnVersions.every((version) =>
              transactionVersion === 1 ? version <= 4 : version >= 5
            ),
          `${name}: EndTxn versions ${endTxnVersions} under transaction.version ${transactionVersion}`
        )
        if (transactionVersion !== 1) {
          assert.deepEqual(
            lane.census
              .written(0)
              .filter(({ apiKey }) =>
                [API.ADD_PARTITIONS_TO_TXN, API.ADD_OFFSETS_TO_TXN].includes(apiKey)
              ),
            [],
            `${name}: AddPartitionsToTxn or AddOffsetsToTxn under transaction.version 2`
          )
        }
        assert.equal(
          controller.outcome[i],
          true,
          `${name}: controller-directed admin call while node ${controller.from} was down`
        )
        await lane.writtenToMoved(API.HEARTBEAT, electedMarks[i])
        await lane.writtenToMoved(API.CONSUMER_GROUP_HEARTBEAT, electedMarks[i])
        // Only Metadata names the moved address, so one is written after the move and before the
        // first frame to that address.
        const sinceMove = lane.census.written(moveMarks[i])
        const firstToMoved = sinceMove.findIndex(({ endpoint }) => endpoint === newAddress)
        assert.ok(firstToMoved > 0, `${name}: nothing written to ${newAddress}`)
        assert.ok(
          sinceMove.slice(0, firstToMoved).some(({ apiKey }) => apiKey === API.METADATA),
          `${name}: no Metadata written between the move and the first frame to ${newAddress}`
        )
        // The move returns only once the old port refuses, so no new socket can reach it; a write
        // there means a client kept using a socket the move closed.
        const oldAddress = lane.endpoint('initial')
        assert.deepEqual(
          lane.census.written(readyMarks[i]).filter(({ endpoint }) => endpoint === oldAddress),
          [],
          `${name}: written to the old port after the move`
        )

        assert.deepEqual(lane.crashes, [], `${name}: consumer crashed`)
        // A fence or rejoin gives the assignment up (PARTITIONS_LOST or PARTITIONS_REVOKED); one
        // consumer per group never has to.
        assert.deepEqual(lane.givenUp, [], `${name}: a consumer gave up partitions`)
        assert.equal(lane.memberIds.classic.size, 1, `${name}: classic member id changed`)
        // The KIP-848 member id never changes, but every (re)join heartbeat is sent under epoch 0
        // and the epoch only grows within one membership.
        assert.equal(
          lane.epochs.filter((epoch) => epoch === 0).length,
          1,
          `${name}: consumer-protocol member joined more than once (epochs ${lane.epochs})`
        )
        assert.ok(
          lane.epochs.every((epoch, at) => at === 0 || epoch >= lane.epochs[at - 1]),
          `${name}: consumer-protocol member epoch went back (epochs ${lane.epochs})`
        )
        // EndTxn answers before the broker applies the commit markers, so a plain read can lag. A
        // stable read waits for them, and a commit that never lands still reads back as 1.
        const [{ topics: committed }] = await lane.admin.fetchOffsetsForGroups({
          groups: [{ groupId: lane.keys.offsets, topics: [{ topic: lane.topic }] }],
          requireStable: true,
        })
        const read = committed
          .flatMap(({ partitions }) => partitions)
          .map(({ partition, offset, errorCode }) => [partition, offset, errorCode ?? 0])
          .sort()
        assert.deepEqual(
          read,
          Array.from({ length: PARTITIONS }, (_, partition) => [partition, '2', 0]),
          `${name}: offsets read back after the move; an error code 88 means the stable read ran out of retries before the commit markers landed, offset 1 with code 0 means the commit never landed`
        )
        const { groups } = await lane.admin.describeGroups([lane.keys.classic])
        assert.equal(groups[0].state, 'Stable', `${name}: classic group state`)
        assert.deepEqual(
          groups[0].members.map(({ memberId }) => memberId),
          [...lane.memberIds.classic],
          `${name}: classic group members`
        )
        assert.equal(
          await lane.admin.createTopics({
            waitForLeaders: true,
            topics: [{ topic: `${lane.topic}-late`, numPartitions: 1, replicationFactor: 2 }],
          }),
          true,
          `${name}: controller-directed admin call after the move`
        )
        for (const role of LANE_ROLES) await withinSocketBudget(lane.census, role, name)
        const sockets = lane.census.summary()
        t.diagnostic(`${name} sockets by role: ${JSON.stringify(sockets.roles)}`)
        evidence('lane', {
          segment: name,
          transactionVersion,
          move: { from: moved.from, to: moved.to, ms: moved.readyAt - moved.startedAt },
          controller: { from: controller.from, to: controller.to },
          oldAddress: { address: oldAddress, ...lane.census.attempts(oldAddress, moved.readyAt) },
          memberIds: Object.fromEntries(
            Object.entries(lane.memberIds).map(([protocol, ids]) => [protocol, [...ids]])
          ),
          memberEpochs: lane.epochs,
          sockets,
        })
      }
    }, closeLanes).catch((error) => {
      // The checks after the steps run outside `eachLane`, so show every lane's warnings here.
      if (error?.message?.includes('last client warnings:')) throw error
      const logs = lanes
        .filter(({ log }) => log.length > 0)
        .map(({ spec, log }) => `[${spec.name}]\n${log.join('\n')}`)
      if (logs.length === 0) throw error
      throw new Error(`${error?.message}\nlast client warnings:\n${logs.join('\n')}`, {
        cause: error,
      })
    })
  })

  test('a share consumer follows a port-only move of its coordinator broker', async (t) => {
    const census = new SocketCensus()
    censuses.push(census)
    const kafka = (role) =>
      new Kafka({
        clientId: `eo-share-${role}-${nonce}`,
        brokers: [`${HOST}:9092`],
        logLevel: logLevel.NOTHING,
        retry: RETRY,
        socketFactory: census.factory(role),
      })
    const topic = `eo-share-${nonce}`
    const [offsets] = await settledPartitions(setup.admin, [OFFSETS_TOPIC])
    const [groupId] = pickCoordinatedKeys({
      prefix: `eo-share-${nonce}`,
      count: 1,
      partitions: offsets,
    })
    const consumer = kafka('share').shareConsumer({ groupId })
    const producer = kafka('producer').producer()
    const clients = [consumer]
    const received = new Set()

    const close = async () => {
      await settleAll(clients.map((client) => client.disconnect()))
      await waitUntil('share sockets closed', 15000, () => census.open() === 0)
    }
    await withCleanup(async () => {
      try {
        await consumer.connect()
      } catch (error) {
        if (!(error instanceof KafkaJSShareGroupsNotSupportedError)) throw error
        evidence('share-skipped', { reason: error.reason, apiName: error.apiName })
        t.skip(`share capability: ${error.reason} (${error.apiName})`)
        return
      }
      const { resources } = await setup.admin.incrementalAlterConfigs({
        resources: [
          {
            type: ConfigResourceTypes.GROUP,
            name: groupId,
            configEntries: [
              {
                name: 'share.auto.offset.reset',
                operation: AlterConfigOpTypes.SET,
                value: 'earliest',
              },
            ],
          },
        ],
      })
      assert.equal(resources[0].errorCode, 0, 'share.auto.offset.reset refused')
      clients.push(producer)
      await producer.connect()
      await consumer.subscribe({ topics: [topic] })
      await consumer.run({
        eachMessage: async ({ message }) => received.add(message.value.toString()),
      })
      const send = async (phase) => {
        const values = Array.from({ length: RECORDS }, (_, i) => `share-${phase}-${i}`)
        await producer.send({ topic, messages: values.map((value) => ({ value })) })
        return values
      }
      const all = await send('before')
      const consumed = () =>
        waitUntil('share consumer receiving every record', 90000, () =>
          all.every((value) => received.has(value))
        )
      await consumed()

      const target = move.current === PORTS.initial ? PORTS.moved : PORTS.initial
      const oldAddress = `${HOST}:${move.current.plaintext}`
      const newAddress = `${HOST}:${target.plaintext}`
      const moved = await move.moveTo(target)
      const ready = census.frames.mark()
      all.push(...(await send('after')))
      await consumed()

      await electPreferredLeaders()
      await coordinatorsBack(setup.admin, { groups: [groupId], transactions: [] }, plaintextPort)
      const elected = census.frames.mark()
      await waitUntil(`ShareGroupHeartbeat on ${newAddress}`, 30000, () =>
        census.endpointsOf(API.SHARE_GROUP_HEARTBEAT, elected).includes(newAddress)
      )
      assert.deepEqual(
        census.written(ready).filter(({ endpoint }) => endpoint === oldAddress),
        [],
        'share client wrote to the old port after the move'
      )
      for (const role of ['share', 'producer']) await withinSocketBudget(census, role, 'share')
      evidence('share', {
        move: { from: moved.from, to: moved.to, ms: moved.readyAt - moved.startedAt },
        oldAddress: { address: oldAddress, ...census.attempts(oldAddress, moved.readyAt) },
        sockets: census.summary(),
      })
    }, close)
  })

  test('no client socket outlives its client', async () => {
    await setup.admin.disconnect()
    await waitUntil('every census socket closed', 15000, () =>
      censuses.every((census) => census.open() === 0)
    )
    await waitUntil('no TCP handle left in the process', 15000, () =>
      // eslint-disable-next-line n/no-unsupported-features/node-builtins -- every gate Node line has it (22.16+, 24, 26)
      process.getActiveResourcesInfo().every((name) => !name.startsWith('TCP'))
    )
    evidence('closed', { sockets: censuses.map((census) => census.summary()) })
  })

  test('the run stays within the broker connection quota and the memory ceiling', (t) => {
    const peaks = peakByNode(censuses, performance.now())
    const maxRss = process.resourceUsage().maxRSS * 1024
    t.diagnostic(`peak sockets by node ${JSON.stringify(peaks)}, quota ${QUOTA}, maxRSS ${maxRss}`)
    evidence('limits', { quota: QUOTA, peaks, maxRss, rssCeiling: RSS_CEILING })
    for (const node of [1, 2, 3]) {
      assert.ok(peaks[node] > 0, `no socket to node ${node} was observed`)
      assert.ok(
        peaks[node] <= QUOTA,
        `node ${node}: ${peaks[node]} sockets at once from this process, quota ${QUOTA}`
      )
    }
    assert.ok(maxRss <= RSS_CEILING, `peak RSS ${maxRss} bytes, ceiling ${RSS_CEILING}`)
  })
})
