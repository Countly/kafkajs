'use strict'

/**
 * Live listener-move runner. Runs under `node --test` against `docker-compose.endpoint-move.yml`
 * (the gate's e2e-endpoint-ownership checks, one per supported Kafka line) and proves on a real
 * cluster that clients follow a port-only move of the broker that coordinates them:
 *
 * - every lane (plaintext, TLS, SASL_SSL with SCRAM-SHA-256) runs a classic consumer, a
 *   consumer-protocol consumer, a producer, a transactional producer with sendOffsets and an admin
 *   client whose group and transaction coordinators are node 2;
 * - node 2 is recreated with other client ports (same id, host and data), then a preferred
 *   election hands its coordinators back to it, so the coordinator moves independently of the
 *   port move;
 * - the written frames, observed on the sockets themselves, show heartbeats, TxnOffsetCommit and
 *   EndTxn on the new port, Metadata before the first frame to it and no write to the old port;
 * - no consumer is fenced or rejoins: none gives up partitions, the classic member id and the
 *   consumer-protocol membership (one epoch-0 join, epochs never going back) stay the same.
 *
 * The share segment skips, with the broker's refusal as its reason, on a line that cannot run
 * share groups; the gate's per-line contract says which lines must run it. Facts go to
 * `.tmp/e2e/endpoint-ownership.jsonl`. The process must exit on its own once every client has
 * disconnected, so a retained timer or socket fails the check by its deadline.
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
const { writeEvidence } = require('../../testHelpers/e2eEvidence')
const {
  API,
  HOST,
  LANES,
  MOVED_NODE,
  PORTS,
  ListenerMove,
  SocketCensus,
  coordinatorPartition,
  electPreferredLeaders,
  pickCoordinatedKeys,
  waitUntil,
} = require('./endpointOwnershipFixture')

const EVIDENCE = 'endpoint-ownership'
const OFFSETS_TOPIC = '__consumer_offsets'
const TRANSACTION_TOPIC = '__transaction_state'
const PARTITIONS = 3
const RECORDS = 10
const RETRY = { retries: 30, initialRetryTime: 300, maxRetryTime: 2000 }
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
 * Waits until every key's coordinator partition is led by the moved node again.
 * @param {import('../../types').Admin} admin a connected admin client
 * @param {{ groups: string[], transactions: string[] }} keys the coordinated keys
 * @returns {Promise<void>}
 */
const coordinatorsBack = (admin, { groups, transactions }) =>
  waitUntil('coordinators back on the moved node', 120000, async () => {
    const [offsets, txn] = await settledPartitions(admin, [OFFSETS_TOPIC, TRANSACTION_TOPIC])
    const ledBy = (partitions, key) =>
      partitions.find(
        ({ partitionId }) => partitionId === coordinatorPartition(key, partitions.length)
      ).leader === MOVED_NODE
    return (
      groups.every((key) => ledBy(offsets, key)) && transactions.every((key) => ledBy(txn, key))
    )
  })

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
    this.kafka = new Kafka({
      clientId: `eo-${spec.name}-${nonce}`,
      brokers: [`${HOST}:${spec.seed}`],
      logLevel: logLevel.NOTHING,
      retry: RETRY,
      socketFactory: this.census.factory(),
      ...spec.config(),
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
    this.producer = this.own(this.kafka.producer())
    this.transactional = this.own(
      this.kafka.producer({ transactionalId: this.keys.transactionalId, maxInFlightRequests: 1 })
    )
    this.admin = this.own(this.kafka.admin())
    await Promise.all([this.producer.connect(), this.transactional.connect(), this.admin.connect()])
    for (const protocol of ['classic', 'consumer']) {
      const consumer = this.own(
        this.kafka.consumer({ groupId: this.keys[protocol], groupProtocol: protocol })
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
    evidence('start', { kafkaVersion: process.env.KAFKA_VERSION ?? null })
  })

  after(async () => {
    await setup?.admin.disconnect()
    // Leaves the fixture as it started, whatever the segments did.
    if (move.current !== PORTS.initial) await move.moveTo(PORTS.initial)
  })

  test('consumers, a transactional producer and an admin client follow a port-only move of their coordinator broker on every lane', async () => {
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
    await withCleanup(async () => {
      await Promise.all(lanes.map((lane) => lane.start()))
      const before = await Promise.all(lanes.map((lane) => lane.produce('before')))
      await Promise.all(lanes.map((lane, i) => lane.consumed(before[i])))
      await Promise.all(lanes.map((lane) => lane.commit(1)))

      const moveMarks = lanes.map(({ census }) => census.frames.mark())
      const moved = await move.moveTo(PORTS.moved)
      const readyMarks = lanes.map(({ census }) => census.frames.mark())

      const later = await Promise.all(lanes.map((lane) => lane.produce('after')))
      await Promise.all(lanes.map((lane, i) => lane.consumed([...before[i], ...later[i]])))

      await electPreferredLeaders()
      await coordinatorsBack(setup.admin, keys)
      const electedMarks = lanes.map(({ census }) => census.frames.mark())
      const commitMarks = await Promise.all(lanes.map((lane) => lane.commit(2)))

      for (const [i, lane] of lanes.entries()) {
        const name = lane.spec.name
        const newAddress = lane.endpoint('moved')
        for (const apiKey of [API.TXN_OFFSET_COMMIT, API.END_TXN]) {
          const written = lane.census.endpointsOf(apiKey, commitMarks[i])
          assert.ok(written.length > 0, `${name}: no API ${apiKey} frame after the election`)
          assert.deepEqual(new Set(written), new Set([newAddress]), `${name}: API ${apiKey}`)
        }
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
        const [committed] = await lane.admin.fetchOffsets({
          groupId: lane.keys.offsets,
          topics: [lane.topic],
        })
        assert.deepEqual(
          committed.partitions.map(({ partition, offset }) => [partition, offset]).sort(),
          Array.from({ length: PARTITIONS }, (_, partition) => [partition, '2']),
          `${name}: offsets read back after the move`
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
        evidence('lane', {
          segment: name,
          move: { from: moved.from, to: moved.to, ms: moved.readyAt - moved.startedAt },
          oldAddress: { address: oldAddress, ...lane.census.attempts(oldAddress, moved.readyAt) },
          memberIds: Object.fromEntries(
            Object.entries(lane.memberIds).map(([protocol, ids]) => [protocol, [...ids]])
          ),
          memberEpochs: lane.epochs,
          sockets: lane.census.summary(),
        })
      }
    }, closeLanes)
  })

  test('a share consumer follows a port-only move of its coordinator broker', async (t) => {
    const census = new SocketCensus()
    censuses.push(census)
    const kafka = new Kafka({
      clientId: `eo-share-${nonce}`,
      brokers: [`${HOST}:9092`],
      logLevel: logLevel.NOTHING,
      retry: RETRY,
      socketFactory: census.factory(),
    })
    const topic = `eo-share-${nonce}`
    const [offsets] = await settledPartitions(setup.admin, [OFFSETS_TOPIC])
    const [groupId] = pickCoordinatedKeys({
      prefix: `eo-share-${nonce}`,
      count: 1,
      partitions: offsets,
    })
    const consumer = kafka.shareConsumer({ groupId })
    const producer = kafka.producer()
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
      await coordinatorsBack(setup.admin, { groups: [groupId], transactions: [] })
      const elected = census.frames.mark()
      await waitUntil(`ShareGroupHeartbeat on ${newAddress}`, 30000, () =>
        census.endpointsOf(API.SHARE_GROUP_HEARTBEAT, elected).includes(newAddress)
      )
      assert.deepEqual(
        census.written(ready).filter(({ endpoint }) => endpoint === oldAddress),
        [],
        'share client wrote to the old port after the move'
      )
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
})
