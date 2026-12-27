const { compressedBatch } = require('../../protocol/message/compression/fixtures/compressedBatch')
const { bombOf, MIB } = require('../../protocol/message/compression/fixtures/hostileCases')
const {
  TOPIC,
  TOPIC_ID,
  NODE_ID,
  createFetchGroup,
  prepareRecordBatches,
  fetchResponse,
  offsetForLeaderEpochResponse,
  trackFixtures,
  withheldAnswer,
} = require('./fixtures/fetchHarness')
const {
  events: { LOG_TRUNCATION },
} = require('../instrumentationEvents')
const { mulberry32 } = require('../../../testHelpers/fuzz')
const Batch = require('../batch')
const ConsumerGroup = require('../consumerGroup')
const PositionValidator = require('../positionValidator')
const SubscriptionState = require('../subscriptionState')
const { newLogger } = require('../../../testHelpers')
const { KafkaJSError } = require('../../errors')

/** Hand-built magic 2 batch at offset 0, one record `A`, correct CRC32C. */
const FIRST = Buffer.from(
  '0000000000000000000000390000000002e9d177b30000000000000000018bcfe568000000018bcfe56800ffffffffffffffffffffffffffff000000010e00000001024100',
  'hex'
)
/** The same shape at offset 1, one record `B`. */
const LAST = Buffer.from(
  '0000000000000001000000390000000002dd36df2a0000000000000000018bcfe568000000018bcfe56800ffffffffffffffffffffffffffff000000010e00000001024200',
  'hex'
)
/** One batch at offsets 0 and 1, records `A` and `B`, correct CRC32C. */
const TWO_RECORDS = Buffer.from(
  '0000000000000000000000410000000002bc552b590000000000010000018bcfe568000000018bcfe56800ffffffffffffffffffffffffffff000000020e000000010241000e00000201024200',
  'hex'
)

let harness
let CORRUPTED_RECORD_BATCH
trackFixtures()
beforeAll(async () => {
  ;({ CORRUPTED_RECORD_BATCH } = await prepareRecordBatches())
})
afterEach(() => {
  harness = null
})

/**
 * @param {object} batch a delivered batch
 * @returns {string[][]} `[offset, value]` of each of its messages
 */
const valuesOf = ({ messages }) => messages.map(({ offset, value }) => [offset, value.toString()])

/**
 * @param {object[]} batches the batches one round returned
 * @returns {object[]} every message they carry, in order
 */
const messagesOf = (batches) => batches.flatMap(({ messages }) => messages)

describe('a Fetch response with a cut trailing batch', () => {
  it('delivers the complete batches before it and halts nothing', async () => {
    harness = await createFetchGroup()
    const halted = []
    harness.group.instrumentationEmitter.addListener('consumer.partition_halted', (event) =>
      halted.push(event)
    )

    for (const cut of [1, 11, 12, 16, 60, LAST.length - 1]) {
      harness.setResponse(
        fetchResponse([
          { partition: 0, errorCode: 0, records: Buffer.concat([FIRST, LAST.subarray(0, cut)]) },
        ])
      )
      const batches = await harness.group.fetch(NODE_ID)

      expect(batches).toHaveLength(1)
      expect(valuesOf(batches[0])).toEqual([['0', 'A']])
      expect(harness.group.haltedPartitions.size).toBe(0)
      expect(halted).toEqual([])
      expect(harness.requestRejoin).not.toHaveBeenCalled()
    }
  })

  it('delivers both batches when the same bytes are complete', async () => {
    harness = await createFetchGroup()
    harness.setResponse(
      fetchResponse([{ partition: 0, errorCode: 0, records: Buffer.concat([FIRST, LAST]) }])
    )

    const batches = await harness.group.fetch(NODE_ID)

    expect(valuesOf(batches[0])).toEqual([
      ['0', 'A'],
      ['1', 'B'],
    ])
  })

  it('does not skip into a later batch after the cut', async () => {
    harness = await createFetchGroup()
    harness.setResponse(
      fetchResponse([
        {
          partition: 0,
          errorCode: 0,
          records: Buffer.concat([FIRST, LAST.subarray(0, 30), FIRST]),
        },
      ])
    )

    const batches = await harness.group.fetch(NODE_ID)

    expect(valuesOf(batches[0])).toEqual([['0', 'A']])
  })
})

describe('the Fetch response walk', () => {
  it('delivers batches in the response order, whatever order the request used', async () => {
    harness = await createFetchGroup({ partitions: [0, 1, 2] })
    harness.setResponse(
      fetchResponse([2, 0, 1].map((partition) => ({ partition, errorCode: 0, records: true })))
    )

    const batches = await harness.group.fetch(NODE_ID)

    expect(batches.map(({ partition }) => partition)).toEqual([2, 0, 1])
    expect(harness.fetchRequestPartitions().sort()).toEqual([0, 1, 2])
  })
})

describe('node selection', () => {
  it('keeps the input order and the corrected eligibility rules under randomized metadata', async () => {
    harness = await createFetchGroup()
    for (let seed = 1; seed <= 200; seed++) {
      const random = mulberry32(seed)
      const ids = Array.from({ length: 17 }, (_, i) => i)
      const metadata = ids
        .filter(() => random() > 0.1)
        .map((partitionId) => ({
          partitionId,
          leader: Math.floor(random() * 4) - 1,
          offlineReplicas: random() < 0.5 ? [1] : [0],
        }))
      const preferences = Object.fromEntries(
        ids
          .filter(() => random() < 0.5)
          .map((id) => [id, { nodeId: 1, expireAt: random() < 0.5 ? 0 : Number.MAX_SAFE_INTEGER }])
      )
      const expected = {}
      let leaderless = false
      for (const id of ids) {
        const row = metadata.find(({ partitionId }) => partitionId === id)
        if (!row) continue
        if (row.leader < 0) {
          leaderless = true
          continue
        }
        const preference = preferences[id]
        const node =
          preference &&
          preference.expireAt > performance.now() &&
          !row.offlineReplicas.includes(preference.nodeId)
            ? preference.nodeId
            : row.leader
        ;(expected[node] ||= []).push(id)
      }
      harness.cluster.findTopicPartitionMetadata = () => metadata
      harness.group.preferredReadReplicasPerTopicPartition[TOPIC] = preferences
      const routing = { expiresAt: Infinity, leaderless: false }
      try {
        expect(harness.group.findReadReplicaForPartitions(TOPIC, ids, routing)).toEqual(expected)
        expect(routing.leaderless).toBe(leaderless)
      } catch (error) {
        error.message += ` seed=${seed} metadata=${JSON.stringify(metadata)}`
        throw error
      }
    }
  })
})

describe('decoder limits of concurrent consumers', () => {
  /**
   * Creates one consumer per setting in the given order, answers every one with the same bytes,
   * and fetches from all of them at once.
   * @param {object[]} settings the options of each consumer, in construction order
   * @param {Buffer} records the Fetch response records every consumer is answered with
   * @param {number} [version] the Fetch version the harness advertises
   * @returns {Promise<{ batches: object[][], consumers: object[] }>} what each consumer returned
   */
  const fetchAll = async (settings, records, version = 18) => {
    const consumers = []
    for (const options of settings) {
      consumers.push(await createFetchGroup({ fetchMaxVersion: version, ...options }))
    }
    for (const consumer of consumers) {
      consumer.setResponse(
        fetchResponse([{ partition: 0, errorCode: 0, records }], { apiVersion: version })
      )
    }
    const batches = await Promise.all(consumers.map(({ group }) => group.fetch(NODE_ID)))
    return { batches, consumers }
  }

  it.each([
    [512, 1024],
    [1024, 512],
  ])('keeps the record ceiling private in construction order %j', async (...limits) => {
    const { batches, consumers } = await fetchAll(
      limits.map((maxDecompressedBatchBytes) => ({ maxDecompressedBatchBytes })),
      TWO_RECORDS
    )

    limits.forEach((limit, index) => {
      if (limit === 512) {
        expect(messagesOf(batches[index])).toEqual([])
        expect(consumers[index].group.haltedPartitions.get(`${TOPIC}|0`)).toMatchObject({
          error: { reason: 'count', limit: 1 },
        })
      } else {
        expect(valuesOf(batches[index][0])).toEqual([
          ['0', 'A'],
          ['1', 'B'],
        ])
        expect(consumers[index].group.haltedPartitions.size).toBe(0)
      }
    })
  })

  it.each([
    [true, false],
    [false, true],
  ])('keeps CRC checking private in construction order %j', async (...crcs) => {
    const { batches, consumers } = await fetchAll(
      crcs.map((checkCrcs) => ({ checkCrcs })),
      CORRUPTED_RECORD_BATCH
    )

    crcs.forEach((checkCrcs, index) => {
      if (checkCrcs) {
        expect(messagesOf(batches[index])).toEqual([])
        expect(consumers[index].group.haltedPartitions.get(`${TOPIC}|0`)).toMatchObject({
          error: { reason: 'checksum' },
        })
      } else {
        expect(messagesOf(batches[index])).toHaveLength(1)
        expect(consumers[index].group.haltedPartitions.size).toBe(0)
      }
    })
  })

  it.each([
    [4 * MIB, 9 * MIB],
    [9 * MIB, 4 * MIB],
  ])('keeps the decompressed byte bound private in construction order %j', async (...bounds) => {
    const bomb = await compressedBatch({
      codec: 'gzip',
      body: await bombOf('gzip', 8),
      records: 3,
    })
    const { consumers } = await fetchAll(
      bounds.map((maxDecompressedBatchBytes) => ({ maxDecompressedBatchBytes })),
      bomb
    )

    bounds.forEach((bound, index) => {
      const { error } = consumers[index].group.haltedPartitions.get(`${TOPIC}|0`)
      expect(error.reason).toBe(bound === 4 * MIB ? 'decompressed-size' : 'length')
    })
  })

  it.each([
    [2, 2, 0],
    [3, 2, 1],
  ])(
    'holds a batch of %d records to a ceiling of %d at its boundary',
    async (records, ceiling, halts) => {
      const { batches, consumers } = await fetchAll(
        [{ maxDecompressedBatchBytes: ceiling * 512 }],
        await compressedBatch({ codec: 'none', records })
      )

      expect(consumers[0].group.haltedPartitions.size).toBe(halts)
      expect(messagesOf(batches[0])).toHaveLength(halts ? 0 : records)
      if (halts) {
        expect(consumers[0].group.haltedPartitions.get(`${TOPIC}|0`).error).toMatchObject({
          reason: 'count',
          limit: ceiling,
        })
      }
    }
  )
})

/**
 * The linear-search routing this client shipped before, kept verbatim as the oracle.
 * @this {ConsumerGroup}
 * @param {string} topic
 * @param {Array<number|string>} partitions
 * @param {{expiresAt?: number, leaderless?: boolean}} [routing]
 * @returns {{[nodeId: number]: number[]}}
 */
function oracleReadReplicas(topic, partitions, routing) {
  const partitionMetadata = this.cluster.findTopicPartitionMetadata(topic)
  const preferredReadReplicas = this.preferredReadReplicasPerTopicPartition[topic]
  return partitions.reduce((result, id) => {
    const partitionId = parseInt(id, 10)
    const metadata = partitionMetadata.find((p) => p.partitionId === partitionId)
    if (!metadata) {
      return result
    }
    if (metadata.leader == null) {
      throw new KafkaJSError('Invalid partition metadata', { topic, partitionId, metadata })
    }
    if (metadata.leader < 0) {
      if (routing) routing.leaderless = true
      return result
    }
    let nodeId = metadata.leader
    if (preferredReadReplicas) {
      const { nodeId: preferredReadReplica, expireAt } = preferredReadReplicas[partitionId] || {}
      if (performance.now() >= expireAt) {
        this.logger.debug('Preferred read replica information has expired, using leader', {
          topic,
          partitionId,
          groupId: this.groupId,
          memberId: this.memberId,
          preferredReadReplica,
          leader: metadata.leader,
        })
        delete preferredReadReplicas[partitionId]
        this.routingChanged()
      } else if (preferredReadReplica != null) {
        const offlineReplicas = metadata.offlineReplicas
        if (Array.isArray(offlineReplicas) && offlineReplicas.includes(preferredReadReplica)) {
          this.logger.debug('Preferred read replica is offline, using leader', {
            topic,
            partitionId,
            groupId: this.groupId,
            memberId: this.memberId,
            preferredReadReplica,
            leader: metadata.leader,
          })
        } else {
          nodeId = preferredReadReplica
          if (routing && expireAt < routing.expiresAt) routing.expiresAt = expireAt
        }
      }
    }
    const current = result[nodeId] || []
    return { ...result, [nodeId]: [...current, partitionId] }
  }, {})
}

/**
 * The request builder this client shipped before, with its whole-assignment active set, kept as
 * the oracle. Its validation filter reads nothing of the group's validator: the test's own record
 * of each partition's validation and routing events says whether, and at which epoch, the
 * partition stands validated, and the expected request entry carries a validated entry of that
 * epoch.
 * @this {ConsumerGroup}
 * @param {{topic: string, partitions: number[]}[]} topicPartitions
 * @param {(topic: string, partition: number) => number|undefined} admittedAt the epoch the
 *   partition was last validated against when no routing change or new check has ended that since,
 *   `undefined` otherwise
 * @returns {object[]}
 */
function oracleBuildFetchRequests(topicPartitions, admittedAt) {
  const manager = this.offsetManager
  const activeTopicPartitions = {}
  this.subscriptionState.active().forEach(({ topic, partitions }) => {
    activeTopicPartitions[topic] = new Set(partitions)
  })
  return topicPartitions
    .filter(({ topic }) => this.obligations.current(topic) !== null)
    .map(({ topic, partitions }) => ({
      topic,
      partitions: partitions.reduce((requests, partition) => {
        const baseline = manager.heldOffsetAt(topic, partition)
        const epoch = admittedAt(topic, partition)
        if (
          baseline != null &&
          activeTopicPartitions[topic].has(partition) &&
          epoch !== undefined &&
          (this.haltedPartitions.size === 0 ||
            !this.haltedPartitions.has(`${topic}|${partition}`)) &&
          !(this.hasSeekGates() && this.isSeekGated(topic, partition))
        ) {
          requests.push({
            partition,
            fetchOffset: manager.nextOffset(topic, partition, baseline).toString(),
            currentLeaderEpoch: epoch,
            maxBytes: this.maxBytesPerPartition,
            admittedUnder: { validatedAgainst: epoch, admitted: true, pending: null },
          })
        }
        return requests
      }, []),
    }))
    .filter(({ partitions }) => partitions.length)
}

/**
 * A group with only the fields the fetch-round derivation reads, over generated state.
 * @param {object} fields overrides
 * @returns {ConsumerGroup}
 */
const derivationGroup = (fields) =>
  Object.assign(Object.create(ConsumerGroup.prototype), {
    groupId: 'g',
    groupMembership: { memberId: 'm' },
    logger: { debug: jest.fn() },
    routingChanged: jest.fn(),
    preferredReadReplicasPerTopicPartition: {},
    haltedPartitions: new Set(),
    hasSeekGates: () => false,
    maxBytesPerPartition: 1024,
    ...fields,
  })

/**
 * @param {() => number} random
 * @param {number} size how many partition ids to draw from
 * @returns {{ids: Array<number|string>, rows: object[], preferences: object}}
 */
const generateRouting = (random, size) => {
  const ids = Array.from({ length: size }, (_, i) => (random() < 0.05 ? String(i) : i))
  const rows = []
  for (let partitionId = 0; partitionId < size; partitionId++) {
    if (random() < 0.1) continue
    const leader = random() < 0.1 ? -1 : Math.floor(random() * 4)
    rows.push({ partitionId, leader, offlineReplicas: random() < 0.3 ? [7] : [] })
    if (random() < 0.05) rows.push({ partitionId, leader: 9, offlineReplicas: [] })
  }
  rows.sort(() => random() - 0.5)
  const preferences = {}
  for (let id = 0; id < size; id++) {
    if (random() < 0.3) {
      const expired = random() < 0.3
      preferences[id] = { nodeId: random() < 0.5 ? 7 : 5, expireAt: expired ? 0 : 1e15 + id }
    }
  }
  return { ids: random() < 0.5 ? ids : ids.reverse(), rows, preferences }
}

describe('Consumer > ConsumerGroup > fetch-round derivation', () => {
  it('routes generated assignments exactly as the linear search did', () => {
    for (let seed = 1; seed <= 300; seed++) {
      const random = mulberry32(seed)
      const size = [0, 1, 3, 8, 9, 17, 64, 200][seed % 8]
      const { ids, rows, preferences } = generateRouting(random, size)
      const run = (route) => {
        const group = derivationGroup({
          cluster: { findTopicPartitionMetadata: () => rows },
          preferredReadReplicasPerTopicPartition: { t: structuredClone(preferences) },
        })
        const routing = { expiresAt: Infinity, leaderless: false }
        const result = route.call(group, 't', ids, routing)
        return {
          result,
          routing,
          remaining: { ...group.preferredReadReplicasPerTopicPartition.t },
          changed: group.routingChanged.mock.calls.length,
          logs: group.logger.debug.mock.calls,
        }
      }
      try {
        const actual = run(ConsumerGroup.prototype.findReadReplicaForPartitions)
        expect(actual).toEqual(run(oracleReadReplicas))
        expect(Object.keys(actual.result)).toEqual(Object.keys(run(oracleReadReplicas).result))
      } catch (error) {
        error.message += ` seed=${seed}`
        throw error
      }
    }
  })

  it('builds the same request entries as the whole-assignment active set', () => {
    for (let seed = 1; seed <= 200; seed++) {
      const random = mulberry32(seed)
      const topics = Array.from({ length: 1 + (seed % 6) }, (_, i) => `t${i}`)
      const assignment = topics.map((topic) => ({
        topic,
        partitions: Array.from({ length: 1 + Math.floor(random() * 12) }, (_, i) => i),
      }))
      const state = new SubscriptionState()
      state.assign(assignment)
      for (const { topic, partitions } of assignment) {
        const roll = random()
        if (roll < 0.2) state.pause([{ topic }])
        if (roll < 0.1)
          state.resume([{ topic, partitions: partitions.filter(() => random() < 0.5) }])
        if (roll >= 0.2 && roll < 0.5) {
          state.pause([{ topic, partitions: partitions.filter(() => random() < 0.3) }])
        }
      }
      if (random() < 0.3) state.hold([{ topic: topics[0], partitions: [0, 1] }], {})
      const coin = (salt) => (topic, partition) =>
        mulberry32(seed * 1000 + salt + partition)() < 0.15
      // Each partition's history, applied to a real validator and recorded in the test's own
      // model: never validated; validated and standing; validated, then dropped by a routing change
      // (a leader that moved away and back to the same epoch); validated, dropped and validated
      // again at the same epoch; or validated, then checked again and awaiting the answer.
      const validator = new PositionValidator({ logger: newLogger() })
      const standing = new Map()
      for (const { topic, partitions } of assignment) {
        for (const partition of partitions) {
          if (coin(2)(topic, partition)) continue
          const epoch = partition % 3
          validator.markValidated(topic, partition, epoch)
          standing.set(`${topic}|${partition}`, epoch)
          if (coin(4)(topic, partition)) {
            validator.revoke(topic, partition)
            standing.delete(`${topic}|${partition}`)
            if (coin(6)(topic, partition)) {
              validator.markValidated(topic, partition, epoch)
              standing.set(`${topic}|${partition}`, epoch)
            }
          } else if (coin(5)(topic, partition)) {
            validator.request(topic, partition, {
              offset: '4',
              trackedEpoch: 1,
              currentLeaderEpoch: epoch + 1,
            })
            standing.delete(`${topic}|${partition}`)
          }
        }
      }
      const group = derivationGroup({
        subscriptionState: state,
        offsetManager: {
          heldOffsetAt: (topic, partition) => (coin(1)(topic, partition) ? null : '4'),
          nextOffset: (topic, partition, baseline) => BigInt(baseline) + BigInt(partition),
        },
        obligations: { current: (topic) => (topic === 't5' ? null : {}) },
        positionValidator: validator,
        haltedPartitions: new Set(random() < 0.5 ? ['t0|2', 't1|0'] : []),
        hasSeekGates: () => true,
        isSeekGated: coin(3),
        cluster: { leaderEpoch: (topic, partition) => partition % 3 },
      })
      // Node-filtered parts as a round sees them: every topic, a subset of its partitions.
      const parts = state.assigned().map(({ topic, partitions }) => ({
        topic,
        partitions: partitions.filter(() => random() < 0.6),
      }))
      const admittedAt = (topic, partition) => standing.get(`${topic}|${partition}`)
      try {
        expect(group.buildFetchRequests(parts)).toEqual(
          oracleBuildFetchRequests.call(group, parts, admittedAt)
        )
      } catch (error) {
        error.message += ` seed=${seed}`
        throw error
      }
    }
  })

  it('follows every change of its inputs from one round to the next', () => {
    const rows = [0, 1, 2].map((partitionId) => ({ partitionId, leader: 1 }))
    const cluster = { findTopicPartitionMetadata: () => rows, leaderEpoch: () => 0 }
    const state = new SubscriptionState()
    state.assign([{ topic: 't', partitions: [0, 1, 2] }])
    const validated = { validatedAgainst: 0, admitted: true }
    const group = derivationGroup({
      cluster,
      subscriptionState: state,
      offsetManager: { heldOffsetAt: () => '0', nextOffset: () => 0n },
      obligations: { current: () => ({}) },
      positionValidator: { entryOf: () => validated },
    })
    const route = () => group.filterPartitionsByNode(1, state.assigned())[0].partitions
    const fetched = () =>
      group
        .buildFetchRequests(state.assigned())
        .flatMap(({ partitions }) => partitions.map(({ partition }) => partition))

    expect(route()).toEqual([0, 1, 2])
    rows[1].leader = 2
    expect(route()).toEqual([0, 2])
    cluster.findTopicPartitionMetadata = () => [{ partitionId: 0, leader: 2 }]
    expect(route()).toEqual([])
    group.preferredReadReplicasPerTopicPartition.t = { 0: { nodeId: 1, expireAt: 1e15 } }
    expect(route()).toEqual([0])

    state.pause([{ topic: 't', partitions: [1] }])
    expect(fetched()).toEqual([0, 2])
    state.resume([{ topic: 't', partitions: [1] }])
    expect(fetched()).toEqual([0, 1, 2])
    const token = {}
    state.hold([{ topic: 't', partitions: [2] }], token)
    expect(fetched()).toEqual([0, 1])
    state.release(token)
    state.assign([{ topic: 't', partitions: [1] }])
    expect(group.buildFetchRequests([{ topic: 't', partitions: [0, 1] }])).toEqual([
      {
        topic: 't',
        partitions: [
          {
            partition: 1,
            fetchOffset: '0',
            currentLeaderEpoch: 0,
            maxBytes: 1024,
            admittedUnder: validated,
          },
        ],
      },
    ])
  })

  it('reads each metadata row a bounded number of times, however many partitions a topic has', () => {
    const reads = { count: 0 }
    const rows = Array.from({ length: 2000 }, (_, id) => {
      const row = { leader: id % 3 }
      Object.defineProperty(row, 'partitionId', {
        get: () => {
          reads.count += 1
          return id
        },
      })
      return row
    })
    const group = derivationGroup({ cluster: { findTopicPartitionMetadata: () => rows } })
    const ids = Array.from({ length: 2000 }, (_, id) => id)

    const result = group.findReadReplicaForPartitions('t', ids)

    expect(result[0]).toHaveLength(667)
    expect(reads.count).toBeLessThanOrEqual(2 * rows.length)
  })

  it('consults the pause and hold state only for the partitions the round asks for', () => {
    const state = new SubscriptionState()
    const assignment = Array.from({ length: 50 }, (_, i) => ({
      topic: `t${i}`,
      partitions: Array.from({ length: 40 }, (_, p) => p),
    }))
    state.assign(assignment)
    const isPaused = jest.spyOn(state, 'isPaused')
    const isHeld = jest.spyOn(state, 'isHeld')
    const group = derivationGroup({
      subscriptionState: state,
      offsetManager: { heldOffsetAt: () => '0', nextOffset: () => 0n },
      obligations: { current: () => ({}) },
      positionValidator: { entryOf: () => ({ validatedAgainst: 0, admitted: true }) },
      cluster: { leaderEpoch: () => 0 },
    })
    const parts = assignment.map(({ topic }) => ({
      topic,
      partitions: topic === 't7' ? [3, 9] : [],
    }))

    expect(group.buildFetchRequests(parts)).toHaveLength(1)
    expect(isPaused).toHaveBeenCalledTimes(2)
    expect(isHeld).toHaveBeenCalledTimes(2)
  })
})

describe('Consumer > ConsumerGroup > fetch round over the wire', () => {
  /**
   * Runs one round over generated leaders and pauses; the answer lists the requested partitions
   * in reverse order.
   * @param {number} seed
   * @param {boolean} oracle whether the group derives the round with the previous code
   * @returns {Promise<{frames: Buffer[], batches: object[]}>}
   */
  const round = async (seed, oracle) => {
    const random = mulberry32(seed)
    const partitions = Array.from({ length: 5 + (seed % 40) }, (_, i) => i).sort(
      () => random() - 0.5
    )
    // Partition 0 stays on this node and unpaused, so every round sends a Fetch.
    const partitionLeaders = Object.fromEntries(
      partitions.map((p) => [p, p === 0 || random() < 0.6 ? NODE_ID : 1 + Math.floor(random() * 2)])
    )
    const rig = await createFetchGroup({ partitions, partitionLeaders, knownNodes: [0, 1, 2] })
    if (oracle) {
      rig.group.findReadReplicaForPartitions = oracleReadReplicas
      // No routing changes here: each partition of the round stands validated against the cached
      // epoch, which the round's own preparation checked it against.
      rig.group.buildFetchRequests = (parts) =>
        oracleBuildFetchRequests.call(rig.group, parts, (topic, partition) =>
          rig.cluster.leaderEpoch(topic, partition)
        )
    }
    rig.group.pause([
      { topic: TOPIC, partitions: partitions.filter((p) => p !== 0 && random() < 0.2) },
    ])
    rig.setResponse(() =>
      fetchResponse(
        rig
          .fetchRequestPartitions()
          .reverse()
          .map((partition) => ({ partition, errorCode: 0, records: true }))
      )
    )
    // The broker shuffles a Fetch's partitions; both runs get the same shuffle.
    const shuffle = jest.spyOn(Math, 'random').mockImplementation(mulberry32(seed + 1000))
    const batches = await rig.group.fetch(NODE_ID).finally(() => shuffle.mockRestore())
    return {
      frames: rig.fetchFrames(),
      batches: batches.map(({ topic, partition, fetchedOffset, messages }) => ({
        topic,
        partition,
        fetchedOffset,
        offsets: messages.map(({ offset }) => offset),
      })),
    }
  }

  it('sends the same Fetch frames and delivers the same batches as the linear search did', async () => {
    for (let seed = 1; seed <= 12; seed++) {
      const actual = await round(seed, false)
      const expected = await round(seed, true)
      expect(actual.batches.length).toBeGreaterThan(0)
      expect(actual).toEqual(expected)
    }
  })

  it('looks up each answered partition in its request once', async () => {
    const partitions = Array.from({ length: 300 }, (_, i) => i)
    const rig = await createFetchGroup({ partitions })
    const reads = { count: 0 }
    const build = rig.group.buildFetchRequests.bind(rig.group)
    rig.group.buildFetchRequests = (parts) =>
      build(parts).map(({ topic, partitions: entries }) => ({
        topic,
        partitions: entries.map((entry) => {
          const { partition, ...rest } = entry
          return Object.defineProperty(rest, 'partition', {
            enumerable: true,
            get: () => {
              reads.count += 1
              return partition
            },
          })
        }),
      }))
    rig.setResponse(
      fetchResponse(partitions.map((partition) => ({ partition, errorCode: 0, records: true })))
    )

    const batches = await rig.group.fetch(NODE_ID)

    expect(batches).toHaveLength(300)
    expect(reads.count).toBeLessThanOrEqual(5 * partitions.length)
  })
})

describe('Consumer > ConsumerGroup > fetched data and the leader epoch it was admitted at', () => {
  /** Lets queued work run until `condition` holds, or fails the test. */
  const until = async (condition) => {
    for (let turns = 0; turns < 200 && !condition(); turns++) {
      await new Promise(setImmediate)
    }
    if (!condition()) throw new Error('the round never reached its hold point')
  }

  /** A Metadata image of TOPIC partition 0 alone. */
  const image = (brokers, leader, leaderEpoch) => ({
    brokers: brokers.map((nodeId) => ({ nodeId })),
    topicMetadata: [
      {
        topic: TOPIC,
        topicId: TOPIC_ID,
        partitionMetadata: [{ partitionId: 0, leader, leaderEpoch, offlineReplicas: [] }],
      },
    ],
  })

  const moves = [
    ['a metadata refresh at a newer leader epoch', (h) => h.installRouting(), 6],
    [
      'a leader that moves away and back at the admitted epoch',
      (h) => {
        // An older image that no longer names the leader makes it unknown; the next names it again.
        h.metadataCache.update(image([1], NODE_ID, 4))
        expect(h.metadataCache.leader(TOPIC, 0)).toBe(-1)
        h.metadataCache.update(image([NODE_ID], NODE_ID, 5))
      },
      5,
    ],
  ]

  it.each(moves)(
    '%s while the Fetch is in flight: the answer delivers nothing, and the next round asks at the validated epoch and delivers',
    async (_, move, nextEpoch) => {
      const h = await createFetchGroup({ liveRouting: true })
      const debug = jest.spyOn(h.logger, 'debug')
      const held = withheldAnswer()
      h.setResponse(() => held.promise)

      const round = h.group.fetch(NODE_ID)
      await until(() => h.fetchFrames().length === 1)
      expect(h.lastFetchRequest()[0].currentLeaderEpoch).toBe(5)

      move(h)
      expect([h.metadataCache.leader(TOPIC, 0), h.metadataCache.leaderEpoch(TOPIC, 0)]).toEqual([
        NODE_ID,
        nextEpoch,
      ])
      held.resolve(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))

      expect(await round).toEqual([])
      expect(debug).toHaveBeenCalledWith(
        'Dropping fetched partition',
        expect.objectContaining({ topic: TOPIC, partition: 0, reason: 'validation' })
      )

      h.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))
      const next = await h.group.fetch(NODE_ID)

      expect(h.lastFetchRequest()[0].currentLeaderEpoch).toBe(nextEpoch)
      expect(h.group.positionValidator.validatedAgainst(TOPIC, 0)).toBe(nextEpoch)
      expect(next.map(({ partition }) => partition)).toEqual([0])
      expect(next[0].messages.length).toBeGreaterThan(0)
    }
  )

  it('a routing change after the answer was walked ends the admission of the batch it returned', async () => {
    const h = await createFetchGroup({ liveRouting: true })
    h.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))

    const [batch] = await h.group.fetch(NODE_ID)
    expect(Batch.admissionOf(batch).admitted).toBe(true)

    h.installRouting()

    expect(Batch.admissionOf(batch).admitted).toBe(false)
    expect(h.group.positionValidator.entryOf(TOPIC, 0)).toBeUndefined()
  })

  it('a stopped run revokes every admission it recorded and stops listening to routing', async () => {
    const h = await createFetchGroup({ liveRouting: true })
    h.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))
    const [batch] = await h.group.fetch(NODE_ID)
    expect(h.metadataCache.partitionListeners.size).toBe(1)

    h.group.onStopRequested()

    expect(Batch.admissionOf(batch).admitted).toBe(false)
    expect(h.group.positionValidator.entryOf(TOPIC, 0)).toBeUndefined()
    expect(h.metadataCache.partitionListeners.size).toBe(0)
  })

  /** A Metadata image of TOPIC partitions 0 and 1, both led by NODE_ID, at these epochs. */
  const twoPartitionImage = (epoch0, epoch1) => ({
    brokers: [{ nodeId: NODE_ID, host: `kafka${NODE_ID}`, port: 9092 }],
    topicMetadata: [
      {
        topic: TOPIC,
        topicId: TOPIC_ID,
        partitionMetadata: [
          { partitionId: 0, leader: NODE_ID, leaderEpoch: epoch0, offlineReplicas: [] },
          { partitionId: 1, leader: NODE_ID, leaderEpoch: epoch1, offlineReplicas: [] },
        ],
      },
    ],
  })

  /** @param {object} frame a decoded Fetch frame @returns {number[][]} [partition, epoch] pairs */
  const sentPairs = (frame) =>
    frame.topics
      .flatMap(({ partitions }) => partitions)
      .map(({ partition, currentLeaderEpoch }) => [partition, currentLeaderEpoch])
      .sort((a, b) => a[0] - b[0])

  /**
   * Starts a round with the node's broker lookup held, so the request is built and waits before
   * its frame exists; moves partition 1 to epoch 6 while it waits, then lets it go.
   * @param {object} h the harness
   * @returns {Promise<import('../batch')[]>} the round
   */
  const roundWithPartitionOneMovedBeforeTheWrite = async (h) => {
    const lookups = h.findBrokerCalls.length
    const frames = h.fetchFrames().length
    const release = h.holdBrokerLookup(NODE_ID)
    const round = h.group.fetch(NODE_ID)
    await until(() => h.findBrokerCalls.length === lookups + 1)
    const lapsing = h.group.positionValidator.entryOf(TOPIC, 1)
    expect(lapsing.admitted).toBe(true)

    h.metadataCache.update(twoPartitionImage(5, 6))
    expect(lapsing.admitted).toBe(false)
    expect(h.fetchFrames()).toHaveLength(frames)
    release()
    return round
  }

  it('a partition whose leader epoch moves after the request was built and before its frame is written is left out of that frame; the round still fetches the partition that kept its admission', async () => {
    const h = await createFetchGroup({ partitions: [0, 1], liveRouting: true })
    h.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }]))

    const batches = await roundWithPartitionOneMovedBeforeTheWrite(h)

    expect(h.fetchFrames().map(sentPairs)).toEqual([[[0, 5]]])
    expect(batches.map(({ partition }) => partition)).toEqual([0])

    h.setResponse(
      fetchResponse([
        { partition: 0, errorCode: 0 },
        { partition: 1, errorCode: 0, records: true },
      ])
    )
    const next = await h.group.fetch(NODE_ID)

    expect(sentPairs(h.fetchFrames()[1])).toEqual([
      [0, 5],
      [1, 6],
    ])
    expect(next.find(({ partition }) => partition === 1).messages.length).toBeGreaterThan(0)
  })

  it('with a Fetch session, a partition whose leader epoch moves before the frame is written is forgotten in that incremental frame instead of staying in the session at its old epoch, and is added back at the new epoch', async () => {
    const h = await createFetchGroup({ partitions: [0, 1], liveRouting: true, fetchSessions: true })
    const shape = (frame) => ({
      sessionId: frame.sessionId,
      sessionEpoch: frame.sessionEpoch,
      sent: sentPairs(frame),
      forgotten: frame.forgottenTopics.flatMap(({ partitions }) => partitions),
    })
    h.setResponse(
      fetchResponse(
        [
          { partition: 0, errorCode: 0 },
          { partition: 1, errorCode: 0 },
        ],
        { sessionId: 7 }
      )
    )
    await h.group.fetch(NODE_ID)

    h.setResponse(fetchResponse([{ partition: 0, errorCode: 0, records: true }], { sessionId: 7 }))
    const batches = await roundWithPartitionOneMovedBeforeTheWrite(h)

    expect(batches.map(({ partition }) => partition)).toEqual([0])

    h.setResponse(fetchResponse([{ partition: 1, errorCode: 0, records: true }], { sessionId: 7 }))
    const next = await h.group.fetch(NODE_ID)

    expect(h.fetchFrames().map(shape)).toEqual([
      {
        sessionId: 0,
        sessionEpoch: 0,
        sent: [
          [0, 5],
          [1, 5],
        ],
        forgotten: [],
      },
      { sessionId: 7, sessionEpoch: 1, sent: [], forgotten: [1] },
      { sessionId: 7, sessionEpoch: 2, sent: [[1, 6]], forgotten: [] },
    ])
    expect(next.map(({ partition }) => partition)).toEqual([1])
  })

  /** The leader epochs each OffsetForLeaderEpoch frame asked partition 0 at, oldest first. */
  const askedEpochs = (h) =>
    h.validationRequests().map(({ topics }) => topics[0].partitions[0].currentLeaderEpoch)

  it('a validation answer that arrives after a routing change applies nothing; the preparation validates again at the new epoch and fetches there', async () => {
    const h = await createFetchGroup({ liveRouting: true, committedEpoch: 4, position: '120' })
    const truncations = []
    h.group.instrumentationEmitter.addListener(LOG_TRUNCATION, (e) => truncations.push(e.payload))
    const seek = jest.spyOn(h.offsetManager, 'seekLocally')
    const reset = jest.spyOn(h.offsetManager, 'resetLocally')
    const held = withheldAnswer()
    h.setValidationResponse(() => {
      // Every later frame is answered: the position exists at the new epoch.
      h.setValidationResponse((partitions) =>
        offsetForLeaderEpochResponse(
          partitions.map((partition) => ({ partition, leaderEpoch: 6, endOffset: '200' }))
        )
      )
      return held.promise
    })

    const round = h.group.fetch(NODE_ID)
    await until(() => h.validationRequests().length === 1)
    h.installRouting()
    // A divergence below the position: applied, it would rewind the partition to 100.
    held.resolve(offsetForLeaderEpochResponse([{ partition: 0, endOffset: '100' }]))
    await round

    expect(seek).not.toHaveBeenCalled()
    expect(reset).not.toHaveBeenCalled()
    expect(truncations).toEqual([])
    expect(h.offsetManager.lastConsumedEpoch(TOPIC, 0)).toBe(4)
    expect(askedEpochs(h)).toEqual([5, 6])
    expect(h.group.positionValidator.validatedAgainst(TOPIC, 0)).toBe(6)
    expect(h.fetchFrames()).toHaveLength(1)
    expect(h.lastFetchRequest()[0]).toMatchObject({ fetchOffset: '120', currentLeaderEpoch: 6 })
  })

  it('an attempt a routing change dropped is not recorded as validated when its answer leaves the partition out', async () => {
    const h = await createFetchGroup({ liveRouting: true, committedEpoch: 4, position: '10' })
    // Each answer arrives after the routing moved on: every attempt of the preparation is dropped.
    h.setValidationResponse(() => {
      h.installRouting()
      return offsetForLeaderEpochResponse([])
    })

    expect(await h.group.fetch(NODE_ID)).toEqual([])

    expect(askedEpochs(h)).toEqual([5, 6])
    expect(h.group.positionValidator.entryOf(TOPIC, 0)).toBeUndefined()
    expect(h.fetchFrames()).toHaveLength(0)
    expect(h.offsetManager.lastConsumedEpoch(TOPIC, 0)).toBe(4)
  })

  it('a check that ends without an answer after its position moved settles nothing, and the new position is checked before it is fetched', async () => {
    const h = await createFetchGroup({ committedEpoch: 4, position: '10' })
    let checks = 0
    h.setValidationResponse((partitions) => {
      checks += 1
      if (checks > 1) {
        return offsetForLeaderEpochResponse(
          partitions.map((partition) => ({ partition, leaderEpoch: 4, endOffset: '20' }))
        )
      }
      h.offsetManager.resolveOffset({ topic: TOPIC, partition: 0, offset: '10', leaderEpoch: 4 })
      return offsetForLeaderEpochResponse([])
    })

    await h.group.fetch(NODE_ID)
    await h.group.fetch(NODE_ID)

    expect(askedEpochs(h)).toEqual([5, 5])
    expect(h.fetchFrames()[0].topics[0].partitions[0]).toMatchObject({ fetchOffset: '11' })
    expect(h.offsetManager.lastConsumedEpoch(TOPIC, 0)).toBe(4)
  })

  it('a row the request did not carry is dropped before any of its effects', async () => {
    const h = await createFetchGroup({ partitions: [0, 1] })
    const debug = jest.spyOn(h.logger, 'debug')
    const batches = []

    const refresh = await h.group.handleFetchedPartition(
      { partition: 1, errorCode: 6, highWatermark: '0', messages: [] },
      {
        topicName: TOPIC,
        requestedPartitions: new Map(),
        preferredReadReplicas: {},
        hintsMoved: false,
        batches,
        debug: false,
      }
    )

    expect(refresh).toBe(false)
    expect(batches).toEqual([])
    expect([...h.group.consecutiveFetchErrors.keys()]).toEqual([])
    expect(debug).toHaveBeenCalledWith('Dropping fetched partition', {
      topic: TOPIC,
      partition: 1,
      reason: 'unrequested',
    })
  })
})
