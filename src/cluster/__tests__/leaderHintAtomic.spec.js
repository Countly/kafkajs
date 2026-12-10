const Cluster = require('../index')
const createProducer = require('../../producer')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { KafkaJSDeliveryTimeout } = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const NOT_LEADER_OR_FOLLOWER = 6
const TOPIC_A = '11111111-1111-4111-8111-111111111111'
const TOPIC_A2 = '22222222-2222-4222-8222-222222222222'
/** The id a Metadata answer gives a topic it knows no id for. */
const NO_TOPIC_ID = '00000000-0000-0000-0000-000000000000'
const RETRY = { retries: 3, initialRetryTime: 1, maxRetryTime: 5 }

/**
 * The scripted listeners. Node 2 can be reached at 9093 and, once an image or a hint moves it, at
 * 9096; listener 12 answers there. Listener 3 is node 3, which only a hint or a later image names.
 */
const LISTENERS = [
  { id: 1, host: HOST, port: 9092 },
  { id: 2, host: HOST, port: 9093 },
  { id: 3, host: HOST, port: 9094 },
  { id: 12, host: HOST, port: 9096 },
]

/** @returns {object} a Metadata broker row, or a node endpoint, of `nodeId` at `port` */
const row = (nodeId, port) => ({ nodeId, host: HOST, port, rack: null })

/** @returns {object} one leader hint on topic `a` */
const hint = (partition, leaderId, leaderEpoch) => ({
  topic: 'a',
  partition,
  leaderId,
  leaderEpoch,
})

/**
 * @param {{ name?: string, topicId: string, leaderId: number, leaderEpoch: number,
 *   partitions?: number[] }} topic `a` with partitions 0 and 1 unless named otherwise
 * @returns {object} the Metadata row of the topic, its partitions led alike
 */
const topicRow = ({ name = 'a', topicId, leaderId, leaderEpoch, partitions = [0, 1] }) => ({
  errorCode: 0,
  name,
  topicId,
  isInternal: false,
  topicAuthorizedOperations: -2147483648,
  partitions: partitions.map((partitionIndex) => ({
    errorCode: 0,
    partitionIndex,
    leaderId,
    leaderEpoch,
    replicas: [leaderId],
    isr: [leaderId],
    offlineReplicas: [],
  })),
})

/**
 * What the routing listeners see when told: every broker's port, and each partition's leader and
 * epoch.
 * @param {Cluster} cluster
 * @returns {object}
 */
const view = (cluster) => ({
  brokers: Object.fromEntries(
    Object.entries(cluster.brokerPool.topology.brokers).map(([id, broker]) => [
      id,
      broker.connectionPool.port,
    ])
  ),
  a0: [cluster.metadataCache.leader('a', 0), cluster.metadataCache.leaderEpoch('a', 0)],
  a1: [cluster.metadataCache.leader('a', 1), cluster.metadataCache.leaderEpoch('a', 1)],
})

/**
 * @param {Cluster} cluster
 * @returns {object[]} what the routing listeners were told from now on, as `view` sees it
 */
const observe = (cluster) => {
  const notes = []
  cluster.onRoutingChange(() => notes.push(view(cluster)))
  return notes
}

/**
 * A scripted Produce answerer. It answers a node's next entry of `state.produce[node]`: each
 * partition the entry names fails with NOT_LEADER_OR_FOLLOWER and carries its leader hint, the
 * answer carries `nodeEndpoints`, and `arrive` runs first, as leadership moving on the broker; other
 * partitions succeed. A node with no entry left accepts every partition. Topics keep the key the
 * request gave them: a name below v13, an id from v13.
 * @param {{ produce: Record<number, object[]> }} state
 * @returns {(fields: object, record: { node: number }) => object}
 */
const answerProduce =
  (state) =>
  ({ topics }, { node }) => {
    const { leaders = {}, nodeEndpoints = [], arrive } = state.produce[node]?.shift() ?? {}
    arrive?.()
    return {
      responses: topics.map(({ partitions, ...key }) => ({
        ...key,
        partitions: partitions.map(({ partition }) => {
          const leader = leaders[partition] ?? null
          return {
            partition,
            errorCode: leader ? NOT_LEADER_OR_FOLLOWER : 0,
            baseOffset: leader ? '-1' : '0',
            logAppendTime: '-1',
            logStartOffset: leader ? '-1' : '0',
            leader,
          }
        }),
      })),
      nodeEndpoints,
    }
  }

/**
 * @param {ScriptedCluster} scripted
 * @returns {Array<[number, number, Array<[string, number[]]>]>} every Produce request written, in
 *   order: its listener, its version, and each topic's key (a name, or from v13 an id) with the
 *   partitions it carried
 */
const produceWrites = (scripted) =>
  scripted
    .requests()
    .filter(({ api }) => api === 'Produce')
    .map(({ node, version, fields }) => [
      node,
      version,
      fields.topics.map(({ topic, topicId, partitions }) => [
        topic ?? topicId,
        partitions.map(({ partition }) => partition),
      ]),
    ])

/**
 * Lets the event loop turn until `condition` holds, then asserts it does.
 * @param {() => boolean} condition
 * @returns {Promise<void>}
 */
const until = async (condition) => {
  for (let turn = 0; turn < 200 && !condition(); turn += 1) {
    await new Promise((resolve) => setImmediate(resolve))
  }
  expect(condition()).toBe(true)
}

describe('Cluster > leader hints of one Produce answer', () => {
  const clusters = []
  const producers = []
  const scripts = []

  afterEach(async () => {
    for (const scripted of scripts.splice(0)) scripted.cancelReplyHolds()
    await Promise.all(producers.splice(0).map((producer) => producer.disconnect().catch(() => {})))
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted brokers, holding the image `[1:9092, 2:9093]` and topic `a`
   * with both partitions led by node 1 at epoch 5. Metadata answers `state.image` and
   * `state.topic` and records node 2's port in the client's table when the request arrives.
   * Produce answers a node's next entry of `state.produce[listener]`: each named partition fails
   * with NOT_LEADER_OR_FOLLOWER and carries its leader hint, the answer carries `nodeEndpoints`,
   * and `arrive` runs first, as leadership moving on the broker; other partitions succeed.
   * @returns {Promise<{ scripted: ScriptedCluster, cluster: Cluster, state: object }>}
   */
  const ready = async () => {
    const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes: LISTENERS })
    scripts.push(scripted)
    const state = {
      image: [row(1, 9092), row(2, 9093)],
      topic: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 5 },
      produce: {},
      portsAtMetadata: [],
    }
    const cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'leader-hint-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
      retry: RETRY,
    })
    clusters.push(cluster)
    scripted.answer('Metadata', () => {
      state.portsAtMetadata.push(cluster.brokerPool.topology.brokers[2]?.connectionPool.port)
      return {
        brokers: state.image,
        controllerId: state.image[0].nodeId,
        topics: [topicRow(state.topic)],
        errorCode: 0,
      }
    })
    scripted.answer('InitProducerId', () => ({ producerId: '1000', producerEpoch: 0 }))
    scripted.answer('Produce', answerProduce(state))
    await cluster.connect()
    await cluster.addTargetTopic('a')
    return { scripted, cluster, state }
  }

  /** @returns {Promise<object>} a connected idempotent producer on `cluster` */
  const producerOn = async (cluster) => {
    const producer = createProducer({ cluster, logger: newLogger(), retry: RETRY })
    producers.push(producer)
    await producer.connect()
    return producer
  }

  /** @returns {number[]} the listeners Produce requests were written to, in order of first use */
  const produceTo = (scripted) => [
    ...new Set(
      scripted
        .requests()
        .filter(({ api }) => api === 'Produce')
        .map(({ node }) => node)
    ),
  ]

  test('a hinted address is not bound to its epoch: the answer publishes once and coherently, a lagging image written later moves the broker back but keeps the epoch, a same-epoch hint is refused, and a fresh image moves the broker again', async () => {
    const { scripted, cluster, state } = await ready()
    const producer = await producerOn(cluster)
    const { topology } = cluster.brokerPool
    const notes = observe(cluster)
    state.produce[1] = [
      {
        leaders: { 0: { leaderId: 2, leaderEpoch: 6 }, 1: { leaderId: 2, leaderEpoch: 6 } },
        nodeEndpoints: [row(2, 9096)],
        // The image a broker answers next lags on the partitions and names node 2 at 9093.
        arrive: () => {
          state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 5 }
        },
      },
    ]

    await producer.send({
      topic: 'a',
      messages: [
        { partition: 0, value: 'x' },
        { partition: 1, value: 'y' },
      ],
    })

    // One note for the answer's hints, then one for the refresh the leadership error asks for: that
    // image lags on the epochs, so it keeps them, and names node 2 at 9093.
    expect(notes).toEqual([
      { brokers: { 1: 9092, 2: 9096 }, a0: [2, 6], a1: [2, 6] },
      { brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [2, 6] },
    ])
    expect(topology.brokers[2].connectionPool.port).toBe(9093)
    expect(produceTo(scripted)).toEqual([1, 2])

    state.produce[2] = [
      {
        leaders: { 0: { leaderId: 2, leaderEpoch: 6 } },
        nodeEndpoints: [row(2, 9096)],
        arrive: () => {
          state.image = [row(1, 9092), row(2, 9096)]
          state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
        },
      },
    ]
    await producer.send({ topic: 'a', messages: [{ partition: 0, value: 'z' }] })

    expect(state.produce[2]).toEqual([])
    expect(state.portsAtMetadata.at(-1)).toBe(9093)
    // The same-epoch hint is refused and tells no one; only the refresh does.
    expect(notes.slice(2)).toEqual([{ brokers: { 1: 9092, 2: 9096 }, a0: [2, 6], a1: [2, 6] }])
    expect(topology.brokers[2].connectionPool.port).toBe(9096)
    expect(view(cluster)).toMatchObject({ a0: [2, 6], a1: [2, 6] })
    expect(produceTo(scripted)).toEqual([1, 2, 12])
  })

  test('a hint answered after an image moved its broker cannot move the broker back', async () => {
    const { scripted, cluster, state } = await ready()
    const producer = await producerOn(cluster)
    state.produce[1] = [
      { leaders: { 0: { leaderId: 2, leaderEpoch: 6 } }, nodeEndpoints: [row(2, 9093)] },
    ]
    const hold = scripted.holdReply({ api: 'Produce' })
    const sent = producer.send({ topic: 'a', messages: [{ partition: 0, value: 'x' }] })
    await hold.executed()

    state.image = [row(1, 9092), row(2, 9096)]
    await cluster.refreshMetadata()
    state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
    const notes = observe(cluster)
    hold.deliver()
    await sent

    expect(notes).toEqual([{ brokers: { 1: 9092, 2: 9096 }, a0: [2, 6], a1: [2, 6] }])
    expect(produceTo(scripted)).toEqual([1, 12])
  })

  test('only the endpoints of the leaders an answer moves are published: a refused partition and an endpoint no hint leads change nothing', async () => {
    const { scripted, cluster, state } = await ready()
    const producer = await producerOn(cluster)
    const notes = observe(cluster)
    state.produce[1] = [
      {
        leaders: { 0: { leaderId: 2, leaderEpoch: 6 }, 1: { leaderId: 3, leaderEpoch: 4 } },
        nodeEndpoints: [row(2, 9093), row(3, 9094), row(4, 9098)],
        arrive: () => {
          state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
        },
      },
    ]

    await producer.send({
      topic: 'a',
      messages: [
        { partition: 0, value: 'x' },
        { partition: 1, value: 'y' },
      ],
    })

    expect(notes).toEqual([
      { brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [1, 5] },
      { brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [2, 6] },
    ])
    expect(produceTo(scripted)).toEqual([1, 2])
  })

  test('a hint whose leader the answer names at two addresses moves nothing', async () => {
    const { scripted, cluster, state } = await ready()
    const producer = await producerOn(cluster)
    const notes = observe(cluster)
    state.produce[1] = [
      {
        leaders: { 0: { leaderId: 2, leaderEpoch: 6 } },
        nodeEndpoints: [row(2, 9096), row(2, 9097)],
        arrive: () => {
          state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
        },
      },
    ]

    await producer.send({ topic: 'a', messages: [{ partition: 0, value: 'x' }] })

    expect(notes).toEqual([{ brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [2, 6] }])
    expect(produceTo(scripted)).toEqual([1, 2])
  })
})

describe('Cluster > leader hints of Produce answers, by producer kind', () => {
  const clusters = []
  const producers = []
  const scripts = []
  const KINDS = {
    plain: { idempotent: false },
    idempotent: { idempotent: true },
    transactional: { transactionalId: 'txn' },
  }

  afterEach(async () => {
    for (const scripted of scripts.splice(0)) scripted.cancelReplyHolds()
    await Promise.all(producers.splice(0).map((producer) => producer.disconnect().catch(() => {})))
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` and a connected producer of `kind` over scripted brokers holding the image
   * `[1:9092, 2:9093]`, topic `a` with both partitions led by node 1 at epoch 5, and topic `b`,
   * which has no id, with its one partition led by node 2 at epoch 5. A plain or idempotent
   * producer's brokers offer Produce v11 to v13, so a request whose topics all have ids goes at v13
   * and any other at v11; a transactional producer runs on transaction version 2 (Produce v12).
   * Metadata answers `state.image` and `state.topic`; Produce answers as `answerProduce` says.
   * `producerOf` connects another producer of `kind` on the cluster, with its own delivery deadline
   * and transactional id; `producer` is one whose deadline no test reaches.
   * @param {'plain'|'idempotent'|'transactional'} kind
   * @returns {Promise<{ scripted: ScriptedCluster, cluster: Cluster, state: object,
   *   producer: object, producerOf: Function }>}
   */
  const ready = async (kind) => {
    const scripted = new ScriptedCluster({
      schedule: new Schedule(),
      nodes: LISTENERS,
      ...(kind === 'transactional' ? { profile: 'tv2' } : { advertise: { Produce: [11, 13] } }),
    })
    scripts.push(scripted)
    const state = {
      image: [row(1, 9092), row(2, 9093)],
      topic: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 5 },
      produce: {},
    }
    const cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'leader-hint-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
      retry: RETRY,
    })
    clusters.push(cluster)
    scripted.answer('Metadata', () => ({
      brokers: state.image,
      controllerId: 1,
      topics: [
        topicRow(state.topic),
        topicRow({ name: 'b', topicId: NO_TOPIC_ID, leaderId: 2, leaderEpoch: 5, partitions: [0] }),
      ],
      errorCode: 0,
    }))
    scripted.answer('InitProducerId', () => ({ producerId: '1000', producerEpoch: 0 }))
    scripted.answer('Produce', answerProduce(state))
    await cluster.connect()
    await cluster.addMultipleTargetTopics(['a', 'b'])
    /**
     * @param {{ deliveryTimeout: number, transactionalId?: string }} options
     * @returns {Promise<object>} a connected producer of `kind` on the cluster
     */
    const producerOf = async ({ deliveryTimeout, transactionalId = 'txn' }) => {
      const producer = createProducer({
        cluster,
        logger: newLogger(),
        retry: RETRY,
        deliveryTimeout,
        ...KINDS[kind],
        ...(kind === 'transactional' ? { transactionalId } : {}),
      })
      producers.push(producer)
      await producer.connect()
      return producer
    }
    const producer = await producerOf({ deliveryTimeout: 60000 })
    return { scripted, cluster, state, producer, producerOf }
  }

  /**
   * Sends `messages` from `producer`, in a transaction of its own when `kind` is transactional.
   * @param {'plain'|'idempotent'|'transactional'} kind
   * @param {object} producer
   * @param {object} messages the send's topic and messages
   * @returns {{ sent: Promise<object[]>, commit: () => Promise<void> }} `commit` ends that
   *   transaction once the send resolved
   */
  const sendFrom = (kind, producer, messages) => {
    const transaction = kind === 'transactional' ? producer.transaction() : null
    const sent = transaction
      ? transaction.then((open) => open.send(messages))
      : producer.send(messages)
    return { sent, commit: async () => (await transaction)?.commit() }
  }

  test.each(['plain', 'idempotent', 'transactional'])(
    'Mixed v11/v13 partition results bind name/ID to the wire attempt before ordinary and expired-delivery settlement (%s send)',
    async (kind) => {
      const { scripted, cluster, state, producer, producerOf } = await ready(kind)
      // b's producer has a deadline its held answer outlives; a's has one no retry reaches.
      const expiring = await producerOf({ deliveryTimeout: 1000, transactionalId: 'txn-b' })
      const published = jest.spyOn(cluster, 'publishLeaderHints')
      state.produce[1] = [
        { leaders: { 0: { leaderId: 2, leaderEpoch: 6 } }, nodeEndpoints: [row(2, 9093)] },
      ]
      state.produce[2] = [
        { leaders: { 0: { leaderId: 1, leaderEpoch: 6 } }, nodeEndpoints: [row(1, 9092)] },
      ]
      const late = scripted.holdReply({ api: 'Produce', node: 2 })
      const recreated = scripted.holdReply({ api: 'Produce', node: 1 })

      // b has no id, so its request goes by name at v11; a's goes by id at v13. A transactional
      // producer sends both by name at v12, still holding a's id.
      const expired = sendFrom(kind, expiring, {
        topic: 'b',
        messages: [{ partition: 0, value: 'y' }],
      }).sent.catch((error) => error)
      await late.executed()
      const { sent, commit } = sendFrom(kind, producer, {
        topic: 'a',
        messages: [{ partition: 0, value: 'x' }],
      })
      await recreated.executed()

      // a is recreated while its request is on the wire: its answer's hint describes the old one.
      state.topic = { topicId: TOPIC_A2, leaderId: 1, leaderEpoch: 5 }
      await cluster.refreshMetadata()
      recreated.deliver()
      const acknowledged = await sent
      await commit()

      // b's delivery ends while its answer is held; the late answer is judged by its own write.
      const timedOut = await expired
      expect(timedOut).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(timedOut.outcome).toBe('unknown')
      expect(published).toHaveBeenCalledTimes(1)
      late.deliver()
      await until(() => published.mock.calls.length === 2)

      expect(
        published.mock.calls.map(([answer, request]) => [answer.hints, request.topicIds])
      ).toEqual([
        [[hint(0, 2, 6)], new Map([['a', TOPIC_A]])],
        [[{ topic: 'b', partition: 0, leaderId: 1, leaderEpoch: 6 }], new Map([['b', null]])],
      ])
      expect(published.mock.results.map(({ value }) => value)).toEqual([0, 1])
      expect(view(cluster)).toMatchObject({ a0: [1, 5] })
      expect(cluster.metadataCache.leaderEpoch('b', 0)).toBe(6)
      expect(acknowledged).toEqual([
        expect.objectContaining({ topicName: 'a', partition: 0, errorCode: 0 }),
      ])
      // a goes again to node 1, under its new id; b, settled, is never written again.
      expect(produceWrites(scripted)).toEqual(
        kind === 'transactional'
          ? [
              [2, 12, [['b', [0]]]],
              [1, 12, [['a', [0]]]],
              [1, 12, [['a', [0]]]],
            ]
          : [
              [2, 11, [['b', [0]]]],
              [1, 13, [[TOPIC_A, [0]]]],
              [1, 13, [[TOPIC_A2, [0]]]],
            ]
      )
    }
  )

  test.each(['plain', 'idempotent', 'transactional'])(
    '%s send: a moved leader is published with its answer, a hint whose leader the answer names at two endpoints is refused, and each batch is written, acknowledged and settled once',
    async (kind) => {
      const { scripted, cluster, state, producer } = await ready(kind)
      state.produce[1] = [
        {
          leaders: { 0: { leaderId: 2, leaderEpoch: 6 }, 1: { leaderId: 3, leaderEpoch: 6 } },
          nodeEndpoints: [row(2, 9093), row(3, 9094), row(3, 9098)],
          arrive: () => {
            state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
          },
        },
      ]
      const transaction = kind === 'transactional' ? await producer.transaction() : null
      const notes = observe(cluster)

      const acknowledged = await (transaction ?? producer).send({
        topic: 'a',
        messages: [
          { partition: 0, value: 'x' },
          { partition: 1, value: 'y' },
        ],
      })
      await transaction?.commit()

      // The answer's own publication moves only partition 0; the refresh it asks for moves 1.
      expect(notes[0]).toEqual({ brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [1, 5] })
      expect(view(cluster)).toEqual({ brokers: { 1: 9092, 2: 9093 }, a0: [2, 6], a1: [2, 6] })
      expect(acknowledged.map(({ partition, errorCode }) => [partition, errorCode]).sort()).toEqual(
        [
          [0, 0],
          [1, 0],
        ]
      )
      // Each partition is written once to node 1 and once to node 2, in one request or two.
      const [version, key] = kind === 'transactional' ? [12, 'a'] : [13, TOPIC_A]
      const written = produceWrites(scripted).flatMap(([node, at, topics]) =>
        topics.flatMap(([topic, partitions]) =>
          partitions.map((partition) => [node, at, topic, partition])
        )
      )
      expect(written.sort()).toEqual([
        [1, version, key, 0],
        [1, version, key, 1],
        [2, version, key, 0],
        [2, version, key, 1],
      ])
    }
  )
})

describe('Cluster > leader hint publication', () => {
  const clusters = []

  afterEach(async () => {
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted brokers with the image `state.image`, first `[1:9092, 2:9093]`,
   * and topic `a`, both partitions led by node 1 at epoch 5.
   * @returns {Promise<{ cluster: Cluster, state: object, publish: Function }>} `publish` commits
   *   one answer's hints for a request written now unless `request` says otherwise
   */
  const ready = async () => {
    const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes: LISTENERS })
    const state = {
      image: [row(1, 9092), row(2, 9093)],
      topic: { topicId: TOPIC_A, leaderId: 1, leaderEpoch: 5 },
    }
    scripted.answer('Metadata', () => ({
      brokers: state.image,
      controllerId: 1,
      topics: [topicRow(state.topic)],
      errorCode: 0,
    }))
    const cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'leader-hint-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 1,
      retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
    })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.addTargetTopic('a')
    const publish = (hints, nodeEndpoints, request = {}) =>
      cluster.publishLeaderHints(
        { hints, nodeEndpoints },
        { write: cluster.hintWrite(), topicIds: new Map([['a', TOPIC_A]]), ...request }
      )
    return { cluster, state, publish }
  }

  test('a hint for another incarnation of its topic, or an answer naming a partition twice differently, moves nothing', async () => {
    const { cluster, publish } = await ready()

    expect(publish([hint(0, 2, 6)], [], { topicIds: new Map([['a', TOPIC_A2]]) })).toBe(0)
    expect(publish([hint(0, 2, 6)], [], { topicIds: new Map([['a', null]]) })).toBe(0)
    expect(publish([hint(0, 2, 6), hint(0, 2, 7)], [])).toBe(0)
    expect(view(cluster)).toMatchObject({ a0: [1, 5], a1: [1, 5] })
  })

  test('a request never written, a closed producer lifecycle, or a write before a disconnect publishes nothing', async () => {
    const { cluster, publish } = await ready()

    expect(publish([hint(0, 2, 6)], [], { write: null })).toBe(0)
    expect(publish([hint(0, 2, 6)], [], { fence: { closed: true } })).toBe(0)

    const write = cluster.hintWrite()
    await cluster.disconnect()
    await cluster.connect()
    await cluster.addTargetTopic('a')
    await cluster.refreshMetadata()
    expect(publish([hint(0, 2, 6)], [], { write })).toBe(0)
    expect(view(cluster)).toMatchObject({ a0: [1, 5] })
  })

  test('an endpoint-free hint moves a partition to a broker the table holds, never to one it does not', async () => {
    const { cluster, publish } = await ready()

    expect(publish([hint(0, 3, 6)], [])).toBe(0)
    expect(publish([hint(1, 2, 6)], [])).toBe(1)
    expect(view(cluster)).toEqual({ brokers: { 1: 9092, 2: 9093 }, a0: [1, 5], a1: [2, 6] })
  })

  test('after the table changed since the write, a hint is kept only when its endpoint is where the broker already is', async () => {
    const { cluster, state, publish } = await ready()
    const write = cluster.hintWrite()
    state.image = [row(1, 9092), row(2, 9093), row(3, 9094)]
    await cluster.refreshMetadata()

    expect(publish([hint(0, 2, 6)], [row(2, 9093)], { write })).toBe(1)
    expect(publish([hint(1, 2, 6)], [row(2, 9096)], { write })).toBe(0)
    expect(view(cluster)).toEqual({
      brokers: { 1: 9092, 2: 9093, 3: 9094 },
      a0: [2, 6],
      a1: [1, 5],
    })
  })

  test('a broker only hints added retires once no cached partition is led by it', async () => {
    const { cluster, publish } = await ready()
    const { topology } = cluster.brokerPool

    expect(publish([hint(0, 3, 6), hint(1, 3, 6)], [row(3, 9094)])).toBe(2)
    const added = topology.brokers[3]
    expect(added.connectionPool.port).toBe(9094)

    expect(publish([hint(0, 2, 7)], [])).toBe(1)
    expect(topology.brokers[3]).toBe(added)

    expect(publish([hint(1, 2, 7)], [])).toBe(1)
    expect(topology.brokers[3]).toBeUndefined()
    expect(cluster.brokerPool.retiredBrokers.has(added)).toBe(true)
    expect(view(cluster)).toEqual({ brokers: { 1: 9092, 2: 9093 }, a0: [2, 7], a1: [2, 7] })
  })

  test('a lagging image that leaves out a broker only a hint added keeps the hinted epoch and leaves the leader unknown until an image at that epoch names one', async () => {
    const { cluster, state, publish } = await ready()
    const { topology } = cluster.brokerPool

    expect(publish([hint(0, 3, 6)], [row(3, 9094)])).toBe(1)
    expect(view(cluster)).toMatchObject({ a0: [3, 6], a1: [1, 5] })
    const added = topology.brokers[3]

    await cluster.refreshMetadata()

    expect(view(cluster)).toMatchObject({ a0: [-1, 6], a1: [1, 5] })
    expect(topology.brokers[3]).toBeUndefined()
    expect(cluster.brokerPool.retiredBrokers.has(added)).toBe(true)

    state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
    await cluster.refreshMetadata()

    expect(view(cluster)).toMatchObject({ a0: [2, 6], a1: [2, 6] })
  })
})

describe('Cluster > endpoint sources', () => {
  const clusters = []
  const scripts = []
  const LISTENER_AT = { 9092: 1, 9093: 2, 9094: 3, 9096: 12 }
  const GROUP = 'group-G'
  // Node 2 starts at P; the first source names Q, the second Q again (equal) or R (divergent).
  const P = 9093
  const Q = 9094
  const R = 9096

  afterEach(async () => {
    for (const scripted of scripts.splice(0)) scripted.cancelReplyHolds()
    await Promise.all(
      clusters.splice(0).map((cluster) => cluster.disconnect({ drainTimeout: 0 }).catch(() => {}))
    )
  })

  /**
   * A real `Cluster` over scripted brokers, seeded at 9092 by a dynamic seed list, holding the
   * image `[1:9092, 2:P]` and topic `a` led by node 1 at epoch 5. Metadata answers `state.image`,
   * FindCoordinator names node 2 at `state.coordinator`.
   * @returns {Promise<{ scripted: ScriptedCluster, cluster: Cluster, state: object }>}
   */
  const ready = async () => {
    const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes: LISTENERS })
    scripts.push(scripted)
    const state = { image: [row(1, 9092), row(2, P)], seeds: [`${HOST}:9092`], coordinator: null }
    scripted.answer('Metadata', () => ({
      brokers: state.image,
      controllerId: 1,
      topics: [topicRow({ topicId: TOPIC_A, leaderId: 1, leaderEpoch: 5 })],
      errorCode: 0,
    }))
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      throttleTime: 0,
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: 2,
        host: HOST,
        port: state.coordinator,
        errorCode: 0,
        errorMessage: '',
      })),
    }))
    scripted.answer('Heartbeat', () => ({ throttleTime: 0, errorCode: 0 }))
    const cluster = new Cluster({
      brokers: async () => state.seeds,
      clientId: 'leader-hint-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 5000,
      authenticationTimeout: 5000,
      requestTimeout: 5000,
      enforceRequestTimeout: false,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
      retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
    })
    clusters.push(cluster)
    await cluster.connect()
    await cluster.addTargetTopic('a')
    return { scripted, cluster, state }
  }

  /**
   * One source of node 2's address. `begin` writes its request, keeping a broker's reply, and
   * `finish` applies its answer. A seed is a rebootstrap to a seed at `port` and its discovery,
   * done in `begin`. A hint and a Metadata request also move the broker's own image to `port`.
   * @returns {{ begin: () => Promise<void>, finish: () => Promise<void> }}
   */
  const source = (kind, port, { scripted, cluster, state }, seen) => {
    let hold = null
    let done = null
    let write = null
    if (kind === 'Metadata') {
      return {
        begin: async () => {
          state.image = [row(1, 9092), row(2, port)]
          hold = scripted.holdReply({ api: 'Metadata' })
          done = cluster.refreshMetadata()
          await hold.executed()
        },
        finish: async () => {
          hold.deliver()
          await done
        },
      }
    }
    if (kind === 'hint') {
      return {
        begin: async () => {
          state.image = [row(1, 9092), row(2, port)]
          write = cluster.hintWrite()
        },
        finish: async () => {
          seen.hinted = cluster.publishLeaderHints(
            { hints: [hint(0, 2, 6)], nodeEndpoints: [row(2, port)] },
            { write, topicIds: new Map([['a', TOPIC_A]]) }
          )
        },
      }
    }
    if (kind === 'coordinator answer') {
      return {
        begin: async () => {
          state.coordinator = port
          seen.lease = cluster.acquireCoordinatorLease({
            coordinatorType: COORDINATOR_TYPES.GROUP,
            key: GROUP,
          })
          hold = scripted.holdReply({ api: 'FindCoordinator' })
          done = cluster.resolveCoordinator(seen.lease)
          await hold.executed()
        },
        finish: async () => {
          hold.deliver()
          await done
        },
      }
    }
    return {
      begin: async () => {
        state.seeds = [`${HOST}:${port}`]
        await cluster.brokerPool.rebootstrap('required')
        await cluster.refreshMetadata()
        seen.seed = {
          node: LISTENER_AT[port],
          generation: scripted.socketsOpenedTo({ host: HOST, port }),
        }
      },
      finish: async () => {},
    }
  }

  const KINDS = ['Metadata', 'hint', 'coordinator answer', 'seed']
  const PAIRS = KINDS.flatMap((kind, i) => KINDS.slice(i + 1).map((other) => [kind, other]))
  const CASES = PAIRS.flatMap(([x, y]) => [
    [x, y],
    [y, x],
  ]).flatMap(([first, second]) => [
    [first, second, 'equal'],
    [first, second, 'divergent'],
  ])

  test.each(CASES)(
    '%s then %s, %s addresses: a stale hint falls back, a fresh hint wins, the coordinator follows its answer and the seed only discovers, by the actual sends',
    async (first, second, addresses) => {
      const env = await ready()
      const { scripted, cluster } = env
      const ports = [Q, addresses === 'equal' ? Q : R]
      const seen = {}
      const [early, late] = [
        source(first, ports[0], env, seen),
        source(second, ports[1], env, seen),
      ]

      // The first source's answer arrives after the second's, except that a Metadata or coordinator
      // request is never left in flight across a rebootstrap.
      if (second === 'seed' && first !== 'hint') {
        await early.begin()
        await early.finish()
        await late.begin()
      } else {
        await early.begin()
        await late.begin()
        await late.finish()
        await early.finish()
      }

      // Ordinary routing follows the newest image or hint; a hint written before an image that
      // moved the broker elsewhere, or before a rebootstrap, moves nothing.
      const pair = [first, second]
      let ordinary = P
      pair.forEach((kind, i) => {
        if (kind === 'Metadata' || kind === 'hint') ordinary = ports[i]
      })
      const stale =
        first === 'hint' && ((second === 'Metadata' && ports[0] !== ports[1]) || second === 'seed')
      if (pair.includes('hint')) expect(seen.hinted).toBe(stale ? 0 : 1)

      const two = await cluster.brokerPool.findBroker({ nodeId: 2 })
      expect(two.connectionPool.port).toBe(ordinary)
      await two.metadata(['a'])
      const sent = scripted
        .requests()
        .filter(({ api }) => api === 'Metadata')
        .at(-1)
      expect(sent.node).toBe(LISTENER_AT[ordinary])

      if (pair.includes('coordinator answer')) {
        const answered = ports[pair.indexOf('coordinator answer')]
        if (first === 'coordinator answer' && second === 'seed') {
          seen.lease.release()
          seen.lease = cluster.acquireCoordinatorLease({
            coordinatorType: COORDINATOR_TYPES.GROUP,
            key: GROUP,
          })
          await cluster.resolveCoordinator(seen.lease)
        }
        await cluster.sendToCoordinator(seen.lease, (broker) =>
          broker.heartbeat({ groupId: GROUP, groupGenerationId: 1, memberId: 'member' })
        )
        const beat = scripted
          .requests()
          .filter(({ api }) => api === 'Heartbeat')
          .at(-1)
        expect(beat.node).toBe(LISTENER_AT[answered])
        seen.lease.release()
      }

      // Each bootstrap connection carried only discovery.
      for (const { node, generation } of [{ node: 1, generation: 1 }, seen.seed].filter(Boolean)) {
        const apis = scripted
          .requests()
          .filter((request) => request.node === node && request.generation === generation)
          .map(({ api }) => api)
        expect(apis).toContain('Metadata')
        expect(apis.filter((api) => api !== 'ApiVersions' && api !== 'Metadata')).toEqual([])
        expect([sent.node, sent.generation]).not.toEqual([node, generation])
      }
    }
  )
})
