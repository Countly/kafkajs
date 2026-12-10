const Cluster = require('../index')
const createProducer = require('../../producer')
const createConsumer = require('../../consumer')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { KafkaJSDeliveryTimeout, KafkaJSProducerClosedError } = require('../../errors')
const { ScriptedCluster, groupScript } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const shareHarness = require('../../../testHelpers/shareHarness')
const {
  TOPIC,
  TOPIC_ID,
  prepareRecordBatches,
} = require('../../consumer/__tests__/fixtures/fetchHarness')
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

  test('the telemetry owner and then the routing listeners are told of an answer that moves a broker, each seeing the new route and endpoint and no longer offered the replaced handle', async () => {
    const { cluster, state } = await ready()
    const producer = await producerOn(cluster)
    const { brokerPool } = cluster
    const replaced = await brokerPool.findBroker({ nodeId: 2 })
    await replaced.metadata(['a'])
    const transport = cluster.createTelemetryTransport({ now: () => Date.now() })
    const offered = () => transport.candidates().map(({ nodeId, port }) => [nodeId, port])
    expect(offered()).toContainEqual([2, 9093])
    const told = []
    const tell = (who) => () =>
      told.push([who, view(cluster), offered(), brokerPool.retiredBrokers.has(replaced)])
    transport.onCandidatesChanged(tell('telemetry'))
    cluster.onRoutingChange(tell('routing'))
    // What each publication tells while it runs; the refresh the leadership error asks for may
    // tell more afterwards.
    const publications = []
    const publish = cluster.publishLeaderHints.bind(cluster)
    jest.spyOn(cluster, 'publishLeaderHints').mockImplementation((...args) => {
      const before = told.length
      const moved = publish(...args)
      publications.push(told.slice(before))
      return moved
    })
    state.produce[1] = [
      {
        leaders: { 0: { leaderId: 2, leaderEpoch: 6 } },
        nodeEndpoints: [row(2, 9096)],
        arrive: () => {
          state.image = [row(1, 9092), row(2, 9096)]
          state.topic = { topicId: TOPIC_A, leaderId: 2, leaderEpoch: 6 }
        },
      },
    ]

    await producer.send({ topic: 'a', messages: [{ partition: 0, value: 'x' }] })

    // The answer's one publication tells each exactly once, telemetry first, after the handle it
    // replaced retired.
    const moved = { brokers: { 1: 9092, 2: 9096 }, a0: [2, 6], a1: [1, 5] }
    const notOffered = expect.not.arrayContaining([[2, 9093]])
    expect(publications).toEqual([
      [
        ['telemetry', moved, notOffered, true],
        ['routing', moved, notOffered, true],
      ],
    ])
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

/**
 * Polls with real timers until `condition` holds, then asserts it does.
 * @param {() => boolean} condition
 * @returns {Promise<void>}
 */
const waitFor = async (condition) => {
  for (let waited = 0; waited < 5000 && !condition(); waited += 5) {
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
  expect(condition()).toBe(true)
}

/** The id a recreated topic comes back with, in every family. */
const RECREATED_ID = '33333333-3333-4333-8333-333333333333'

/**
 * One partition row of an answer: `leader` is its hint, `[leaderId, leaderEpoch]`, on a
 * NOT_LEADER_OR_FOLLOWER failure; a row without one succeeds.
 * @typedef {{ partition: number, leader?: [number, number] }} AnswerRow
 */

/**
 * One API family of leader hints, driven end to end: a real `Cluster` and a real client over
 * scripted brokers. Topic partitions 0 and 1 start led by `from` at epoch 5; `to` is the other
 * leader the hints name, and every answer carries `to`'s endpoint as the table already holds it.
 * @typedef {object} Family
 * @property {boolean} duplicates whether an answer can name a partition twice. Such an answer is
 *   refused before any publication: Fetch refuses the whole answer as retriable (its coverage
 *   check), ShareFetch skips the repeated partition. Produce refuses one the same way and is not
 *   driven with one here
 * @property {boolean} recreationPublishes whether an answer for a recreated topic is still
 *   published (and refused): a request that named the topic by name or kept its name does; a
 *   ShareFetch answer names only the old id, which the client no longer maps to a name
 * @property {() => Promise<FamilyEnv>} ready
 */

/**
 * @typedef {object} FamilyEnv
 * @property {Cluster} cluster
 * @property {string} topic
 * @property {number} from
 * @property {number} to
 * @property {(key: 'old'|'new') => string} keyOf how the family's next request names the topic
 * @property {(image: { leaderId: number, leaderEpoch: number, recreated?: boolean }) => void}
 *   serve what the next Metadata answer says of the topic
 * @property {(rows: AnswerRow[], interpose: () => Promise<void>) => Promise<void>} exchange sends
 *   one request for partitions 0 and 1 to `from`, runs `interpose` while its answer is held, then
 *   delivers `rows` and waits until the client has handled them
 * @property {() => Promise<[number, string]>} next the node partition 0 goes to after the
 *   answer, and the topic key its request carries
 * @property {() => Promise<void>} close
 */

/** @type {Record<string, Family>} */
const FAMILIES = {
  'Produce v11': { duplicates: false, recreationPublishes: true, ready: () => producing(11) },
  'Produce v13': { duplicates: false, recreationPublishes: true, ready: () => producing(13) },
  'Fetch v18': { duplicates: true, recreationPublishes: true, ready: () => fetching() },
  'ShareFetch v2': { duplicates: true, recreationPublishes: false, ready: () => sharing() },
}

/**
 * A real `Cluster` over the scripted listeners with the image `[1:9092, 2:9093]`, answering
 * Metadata with `state.image` and the topic as `state.topic` says.
 * @param {object} options
 * @param {string} options.name the topic
 * @param {string} options.topicId its first id
 * @param {object} [options.scripted] ScriptedCluster options
 * @param {(scripted: ScriptedCluster) => void} [options.setup] scripts answers Metadata then
 *   replaces
 * @returns {{ scripted: ScriptedCluster, cluster: Cluster, state: object,
 *   serve: FamilyEnv['serve'] }}
 */
const scriptedTopic = ({ name, topicId, scripted: options = {}, setup = () => {} }) => {
  const scripted = new ScriptedCluster({ schedule: new Schedule(), nodes: LISTENERS, ...options })
  const state = {
    image: [row(1, 9092), row(2, 9093)],
    topic: { name, topicId, leaderId: 1, leaderEpoch: 5 },
  }
  setup(scripted)
  scripted.answer('Metadata', () => ({
    brokers: state.image,
    controllerId: 1,
    topics: [topicRow(state.topic)],
    errorCode: 0,
  }))
  const cluster = new Cluster({
    brokers: [`${HOST}:9092`],
    clientId: 'leader-hint-family',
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
  const serve = ({ leaderId, leaderEpoch, recreated = false }) => {
    state.topic = {
      ...state.topic,
      leaderId,
      leaderEpoch,
      ...(recreated && { topicId: RECREATED_ID }),
    }
  }
  return { scripted, cluster, state, serve }
}

/**
 * An idempotent producer whose brokers offer only Produce `version`: v11 names topics, v13 ids.
 * Besides the family's members it gives `scripted`, `state` (see `answerProduce`) and `producer`.
 * @param {11|13} version
 * @returns {Promise<FamilyEnv>}
 */
const producing = async (version) => {
  const { scripted, cluster, state, serve } = scriptedTopic({
    name: 'a',
    topicId: TOPIC_A,
    scripted: { advertise: { Produce: [version, version] } },
  })
  state.produce = {}
  scripted.answer('InitProducerId', () => ({ producerId: '1000', producerEpoch: 0 }))
  scripted.answer('Produce', answerProduce(state))
  await cluster.connect()
  await cluster.addTargetTopic('a')
  const producer = createProducer({ cluster, logger: newLogger(), retry: RETRY })
  await producer.connect()
  return {
    cluster,
    scripted,
    state,
    producer,
    topic: 'a',
    from: 1,
    to: 2,
    keyOf: (key) => (version === 11 ? 'a' : key === 'old' ? TOPIC_A : RECREATED_ID),
    serve,
    exchange: async (rows, interpose) => {
      const leaders = {}
      for (const { partition, leader } of rows) {
        if (leader) leaders[partition] = { leaderId: leader[0], leaderEpoch: leader[1] }
      }
      state.produce[1] = [{ leaders, nodeEndpoints: [row(2, 9093)] }]
      const hold = scripted.holdReply({ api: 'Produce', node: 1 })
      const sent = producer
        .send({
          topic: 'a',
          messages: [
            { partition: 0, value: 'x' },
            { partition: 1, value: 'y' },
          ],
        })
        .catch((error) => error)
      await hold.executed()
      await interpose()
      hold.deliver()
      expect(await sent).toHaveLength(2)
    },
    next: async () => {
      const [node, , topics] = produceWrites(scripted)
        .filter(([, , topics]) => topics.some(([, partitions]) => partitions.includes(0)))
        .at(-1)
      return [node, topics.find(([, partitions]) => partitions.includes(0))[0]]
    },
    close: async () => {
      scripted.cancelReplyHolds()
      await producer.disconnect().catch(() => {})
      await cluster.disconnect({ drainTimeout: 0 }).catch(() => {})
    },
  }
}

/**
 * A classic consumer of the fetch harness's topic, fetching without sessions, whose positions
 * carry no leader epoch so no validation runs. Fetch answers a node's next entry of
 * `fetches[node]` with its rows, and any other Fetch, after its wait, with nothing. A row may also
 * carry the harness's record batch at offset 0 (`records: true`) or name a preferred read replica.
 * Besides the family's members it gives `fetches`, `start` (connects, subscribes and runs, keeping
 * every delivered record in `delivered` as `[partition, offset]`), `consumer`, `fetchesOf` and
 * `fetchOffsetsOf`.
 * @returns {Promise<FamilyEnv>}
 */
const fetching = async () => {
  const fetches = {}
  const { scripted, cluster, serve } = scriptedTopic({
    name: TOPIC,
    topicId: TOPIC_ID,
    setup: (cluster) => groupScript(cluster, { partitions: 2, coordinator: 1 }),
  })
  scripted.answer('ListOffsets', ({ topics }) => ({
    topics: topics.map(({ name, partitions }) => ({
      name,
      partitions: partitions.map(({ partitionIndex }) => ({
        partitionIndex,
        errorCode: 0,
        timestamp: '-1',
        offset: '0',
        leaderEpoch: -1,
      })),
    })),
  }))
  scripted.answer('Fetch', async ({ maxWaitMs, topics }, { node }) => {
    const { topicId = TOPIC_ID, partitions = [] } = topics[0] ?? {}
    const rows = fetches[node]?.shift()
    if (rows) {
      return {
        topicId,
        nodeEndpoints: [row(2, 9093)],
        partitions: rows.map(({ partition, leader, records = false, preferredReadReplica }) => ({
          partition,
          errorCode: leader ? NOT_LEADER_OR_FOLLOWER : 0,
          records,
          ...(preferredReadReplica !== undefined && { preferredReadReplica }),
          ...(leader && { currentLeader: { leaderId: leader[0], leaderEpoch: leader[1] } }),
        })),
      }
    }
    await new Promise((resolve) => setTimeout(resolve, maxWaitMs))
    return {
      topicId,
      partitions: partitions.map(({ partition }) => ({ partition, errorCode: 0, records: false })),
    }
  })
  const consumer = createConsumer({
    cluster,
    groupId: 'leader-hint-family',
    maxWaitTimeInMs: 10,
    logger: newLogger(),
    retry: RETRY,
  })
  const delivered = []
  const start = async () => {
    await consumer.connect()
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true })
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        delivered.push([partition, message.offset])
      },
    })
  }
  /**
   * @returns {Array<[number, string]>} each Fetch written from request `from` on that carries
   *   `partition`: its listener and topic id
   */
  const fetchesOf = (partition, from = 0) =>
    scripted
      .requests()
      .slice(from)
      .filter(({ api }) => api === 'Fetch')
      .flatMap(({ node, fields }) =>
        fields.topics
          .filter(({ partitions }) => partitions.some((entry) => entry.partition === partition))
          .map(({ topicId }) => [node, topicId])
      )
  /** @returns {string[]} the fetch offset of `partition` in each Fetch written, in order */
  const fetchOffsetsOf = (partition) =>
    scripted
      .requests()
      .filter(({ api }) => api === 'Fetch')
      .flatMap(({ fields }) =>
        fields.topics.flatMap(({ partitions }) =>
          partitions
            .filter((entry) => entry.partition === partition)
            .map(({ fetchOffset }) => fetchOffset)
        )
      )
  let mark = 0
  const fetchesOfZero = () => fetchesOf(0, mark)
  return {
    cluster,
    fetches,
    start,
    delivered,
    consumer,
    fetchesOf,
    fetchOffsetsOf,
    topic: TOPIC,
    from: 1,
    to: 2,
    keyOf: (key) => (key === 'old' ? TOPIC_ID : RECREATED_ID),
    serve,
    exchange: async (rows, interpose) => {
      fetches[1] = [rows]
      const hold = scripted.holdReply({ api: 'Fetch', node: 1 })
      await start()
      await hold.executed()
      await interpose()
      mark = scripted.requests().length
      hold.deliver()
      await waitFor(() => fetchesOfZero().length > 0)
    },
    next: async () => fetchesOfZero()[0],
    close: async () => {
      scripted.cancelReplyHolds()
      await consumer.disconnect().catch(() => {})
      await cluster.disconnect({ drainTimeout: 0 }).catch(() => {})
    },
  }
}

/**
 * A share node on node 0 of the share harness, with a real `Cluster` serving `topic-a` (id `A`),
 * whose two partitions it acquires. Its moves are what a share run reroutes by. Besides the
 * family's members it gives the harness `h` and node 0's run `member`.
 * @returns {Promise<FamilyEnv>}
 */
const sharing = async () => {
  const { A, fetchAnswer, part } = shareHarness
  const h = await shareHarness.harness({ nodes: 3 })
  const [n0] = h.members
  n0.want = [
    { topicId: A, partition: 0 },
    { topicId: A, partition: 1 },
  ]
  const served = (topicId, leader, epoch) => ({
    topicId,
    partitions: [
      { leader, epoch },
      { leader, epoch },
    ],
  })
  const real = await h.realCluster({ 'topic-a': served(A, 0, 5) })
  return {
    cluster: real.cluster,
    h,
    member: n0,
    topic: 'topic-a',
    from: 0,
    to: 2,
    keyOf: (key) => (key === 'old' ? A : RECREATED_ID),
    serve: ({ leaderId, leaderEpoch, recreated = false }) =>
      real.table.set('topic-a', served(recreated ? RECREATED_ID : A, leaderId, leaderEpoch)),
    exchange: async (rows, interpose) => {
      const gate = h.hold({ api: 'ShareFetch' })
      const round = n0.loop.poll().catch((error) => error)
      await gate.arrived()
      await interpose()
      gate.release(
        fetchAnswer(
          rows.map(({ partition, leader }) =>
            part({
              partition,
              code: leader ? NOT_LEADER_OR_FOLLOWER : 0,
              ...(leader && { leader: { leaderId: leader[0], leaderEpoch: leader[1] } }),
            })
          ),
          { nodeEndpoints: [{ nodeId: 2, host: 'node2', port: 9092, rack: null }] }
        )
      )
      await round
    },
    // A share run sends partition 0 where the cache now leads it, under the topic's current id.
    next: async () => [real.cluster.cachedLeader('topic-a', 0), real.cluster.topicId('topic-a')],
    close: () => h.close(),
  }
}

/**
 * The cases each family runs: the rows of its answer, what an image interposed between the write
 * and the answer says, the one note the answer's own publication gives (none when it moves
 * nothing), and where partition 0 goes next.
 */
const MIXED = [
  {
    name: 'a newer epoch moves its partition in one note and the retry goes to the new leader',
    rows: ({ to }) => [{ partition: 0, leader: [to, 6] }, { partition: 1 }],
    note: ({ from, to }) => ({ p0: [to, 6], p1: [from, 5] }),
    next: ({ to }) => [to, 'old'],
  },
  {
    name: 'an image at the same epoch interposed before the answer refuses its hint',
    interpose: ({ from }) => ({ leaderId: from, leaderEpoch: 6 }),
    rows: ({ to }) => [{ partition: 0, leader: [to, 6] }, { partition: 1 }],
    next: ({ from }) => [from, 'old'],
  },
  {
    name: 'an image at a newer epoch interposed before the answer refuses its hint',
    interpose: ({ from }) => ({ leaderId: from, leaderEpoch: 7 }),
    rows: ({ to }) => [{ partition: 0, leader: [to, 6] }, { partition: 1 }],
    next: ({ from }) => [from, 'old'],
  },
  {
    name: 'a partition with no leader refreshes while its sibling moves in one note',
    rows: ({ to }) => [
      { partition: 0, leader: [-1, -1] },
      { partition: 1, leader: [to, 6] },
    ],
    note: ({ from, to }) => ({ p0: [from, 5], p1: [to, 6] }),
    next: ({ from }) => [from, 'old'],
  },
  {
    name: 'a topic recreated before the answer refuses its hint and the retry uses the current id',
    interpose: ({ from }) => ({ leaderId: from, leaderEpoch: 5, recreated: true }),
    rows: ({ to }) => [{ partition: 0, leader: [to, 6] }, { partition: 1 }],
    next: ({ from }) => [from, 'new'],
  },
  {
    name: 'a partition named twice differently moves nothing',
    duplicates: true,
    rows: ({ to }) => [
      { partition: 0, leader: [to, 6] },
      { partition: 0, leader: [to, 7] },
      { partition: 1 },
    ],
    next: ({ from }) => [from, 'old'],
  },
]

describe('Cluster > Produce v11/v13, Fetch and ShareFetch admit a mixed response atomically', () => {
  const envs = []

  afterEach(async () => {
    await Promise.all(envs.splice(0).map((env) => env.close()))
  })

  const CASES = Object.entries(FAMILIES).flatMap(([family, { duplicates }]) =>
    MIXED.filter((mixed) => duplicates || !mixed.duplicates).map((mixed) => [
      family,
      mixed.name,
      mixed,
    ])
  )

  test.each(CASES)('%s: %s', async (family, _name, mixed) => {
    const { ready, recreationPublishes } = FAMILIES[family]
    const env = await ready()
    envs.push(env)
    const { cluster, topic } = env
    const routing = () =>
      ['p0', 'p1'].reduce(
        (view, key, partition) => ({
          ...view,
          [key]: [
            cluster.metadataCache.leader(topic, partition),
            cluster.metadataCache.leaderEpoch(topic, partition),
          ],
        }),
        {}
      )
    const notes = []
    cluster.onRoutingChange(() => notes.push(routing()))
    // The notes each publication gives while it runs: one commit tells the listeners once.
    const publications = []
    const publish = cluster.publishLeaderHints.bind(cluster)
    jest.spyOn(cluster, 'publishLeaderHints').mockImplementation((...args) => {
      const before = notes.length
      const moved = publish(...args)
      publications.push(notes.slice(before))
      return moved
    })

    await env.exchange(mixed.rows(env), async () => {
      if (!mixed.interpose) return
      env.serve(mixed.interpose(env))
      await cluster.refreshMetadata()
    })

    // The answer is judged once, by the identity of the request that carried it, unless it was
    // refused before publication.
    const unpublished =
      mixed.duplicates || (mixed.interpose?.(env).recreated && !recreationPublishes)
    expect(publications).toHaveLength(unpublished ? 0 : 1)
    expect(publications.flat()).toEqual(mixed.note ? [mixed.note(env)] : [])
    const [node, key] = mixed.next(env)
    expect(await env.next()).toEqual([node, env.keyOf(key)])
  })
})

/**
 * Records every leader hint publication of `cluster`: how many partitions it moved and the
 * routing notes it gave while it ran, each as `[leader, epoch]` of partitions 0 and 1 of `topic`.
 * @param {Cluster} cluster
 * @param {string} topic
 * @returns {{ publications: Array<{ moved: number, notes: object[] }>, routing: () => object }}
 */
const watchPublications = (cluster, topic) => {
  const routing = () => ({
    p0: [cluster.metadataCache.leader(topic, 0), cluster.metadataCache.leaderEpoch(topic, 0)],
    p1: [cluster.metadataCache.leader(topic, 1), cluster.metadataCache.leaderEpoch(topic, 1)],
  })
  const notes = []
  cluster.onRoutingChange(() => notes.push(routing()))
  const publications = []
  const publish = cluster.publishLeaderHints.bind(cluster)
  jest.spyOn(cluster, 'publishLeaderHints').mockImplementation((...args) => {
    const before = notes.length
    const moved = publish(...args)
    publications.push({ moved, notes: notes.slice(before) })
    return moved
  })
  return { publications, routing }
}

/**
 * Ends the client lifecycle a request was written in while its answer is held, then brings the
 * client back to the image the request was written under. A disconnect is left draining, the held
 * request with it, and its promise is put in `pending`.
 * @type {Record<string, (cluster: Cluster, pending: Promise<void>[]) => Promise<void>>}
 */
const LIFECYCLES = {
  disconnect: async (cluster, pending) => {
    pending.push(cluster.disconnect().catch(() => {}))
    await cluster.connect()
    await cluster.refreshMetadata()
  },
  rebootstrap: async (cluster) => {
    await cluster.brokerPool.rebootstrap('required')
    await cluster.refreshMetadata()
  },
}

describe('Cluster > Produce v11/v13, Fetch and ShareFetch answers that outlive the lifecycle of their write', () => {
  const envs = []

  afterEach(async () => {
    await Promise.all(envs.splice(0).map((env) => env.close()))
  })

  const CASES = Object.keys(FAMILIES).flatMap((family) =>
    Object.keys(LIFECYCLES).map((lifecycle) => [family, lifecycle])
  )

  test.each(CASES)(
    '%s: an answer to a request written before a %s publishes nothing, though its hint is newer than the image served again',
    async (family, lifecycle) => {
      const env = await FAMILIES[family].ready()
      envs.push(env)
      const { cluster, topic, from, to } = env
      const { publications, routing } = watchPublications(cluster, topic)
      const pending = []

      await env.exchange([{ partition: 0, leader: [to, 6] }, { partition: 1 }], async () => {
        await LIFECYCLES[lifecycle](cluster, pending)
        // The image is the one the request was written under; only the lifecycle differs.
        expect(routing()).toEqual({ p0: [from, 5], p1: [from, 5] })
      })
      await Promise.all(pending)

      // The answer is judged once, against its own write, and moves nothing.
      expect(publications).toEqual([{ moved: 0, notes: [] }])
      expect(routing()).toEqual({ p0: [from, 5], p1: [from, 5] })
    }
  )
})

describe('Cluster > answers of a cancelled request publish nothing and deliver no stale records', () => {
  const envs = []

  beforeAll(prepareRecordBatches)

  afterEach(async () => {
    await Promise.all(envs.splice(0).map((env) => env.close()))
  })

  /**
   * Sends partitions 0 and 1 of topic `a` to node 1 and keeps the answer, which moves partition 0
   * to node 2 at epoch 6.
   * @param {FamilyEnv} env a Produce family's environment
   * @returns {Promise<{ hold: object, sent: Promise<*> }>} once the request executed
   */
  const heldProduce = async ({ scripted, state, producer }) => {
    state.produce[1] = [
      { leaders: { 0: { leaderId: 2, leaderEpoch: 6 } }, nodeEndpoints: [row(2, 9093)] },
    ]
    const hold = scripted.holdReply({ api: 'Produce', node: 1 })
    const sent = producer
      .send({
        topic: 'a',
        messages: [
          { partition: 0, value: 'x' },
          { partition: 1, value: 'y' },
        ],
      })
      .catch((error) => error)
    await hold.executed()
    return { hold, sent }
  }

  /** Lets the event loop turn often enough for a delivered answer to be read and handled. */
  const settle = async () => {
    for (let turn = 0; turn < 200; turn += 1) {
      await new Promise((resolve) => setImmediate(resolve))
    }
  }

  test.each([11, 13])(
    'Produce v%s: the held answer delivered to a producer still open publishes its hint',
    async (version) => {
      const env = await producing(version)
      envs.push(env)
      const { publications, routing } = watchPublications(env.cluster, 'a')
      const { hold, sent } = await heldProduce(env)

      hold.deliver()
      await settle()

      expect(publications).toEqual([{ moved: 1, notes: [{ p0: [2, 6], p1: [1, 5] }] }])
      expect(routing()).toEqual({ p0: [2, 6], p1: [1, 5] })
      expect(await sent).toHaveLength(2)
    }
  )

  test.each([11, 13])(
    'Produce v%s: a producer closed at once while its answer is held rejects the send as closed, and the answer delivered after the close publishes nothing',
    async (version) => {
      const env = await producing(version)
      envs.push(env)
      const { cluster, producer } = env
      const { publications, routing } = watchPublications(cluster, 'a')
      const { hold, sent } = await heldProduce(env)
      // The forced close ends the lifecycle first and then disconnects the cluster; the answer is
      // delivered in between, while the request is still on its open socket.
      const disconnect = cluster.disconnect.bind(cluster)
      let delivered = false
      jest.spyOn(cluster, 'disconnect').mockImplementationOnce(async (...args) => {
        hold.deliver()
        delivered = true
        await settle()
        return disconnect(...args)
      })

      await producer.disconnect({ timeout: 0 })

      expect(delivered).toBe(true)
      const closed = await sent
      expect(closed).toBeInstanceOf(KafkaJSProducerClosedError)
      expect(closed.outcome).toBe('unknown')
      expect(publications).toEqual([])
      expect(routing()).toEqual({ p0: [1, 5], p1: [1, 5] })
    }
  )

  test('ShareFetch v2: a session reset while its answer is held publishes nothing and hands no record to the handlers', async () => {
    const env = await sharing()
    envs.push(env)
    const { cluster, h, member } = env
    const { fetchAnswer, part, acquire } = shareHarness
    const { publications, routing } = watchPublications(cluster, 'topic-a')
    const gate = h.hold({ api: 'ShareFetch' })
    const round = member.loop.poll().catch((error) => error)
    await gate.arrived()

    member.session.reset('session-not-found')
    gate.release(
      fetchAnswer(
        [
          part({
            partition: 0,
            code: NOT_LEADER_OR_FOLLOWER,
            leader: { leaderId: 2, leaderEpoch: 6 },
          }),
          acquire(1, 10, ['stale']),
        ],
        { nodeEndpoints: [{ nodeId: 2, host: 'node2', port: 9092, rack: null }] }
      )
    )
    await round

    expect(member.handled).toEqual([])
    expect(member.moves).toEqual([])
    expect(publications).toEqual([])
    expect(routing()).toEqual({ p0: [0, 5], p1: [0, 5] })
  })

  test('Fetch v18: without a pause, the answer that moves partition 0 delivers its records of partition 1', async () => {
    const env = await fetching()
    envs.push(env)
    const { cluster, delivered } = env
    const { publications } = watchPublications(cluster, TOPIC)

    await env.exchange(
      [
        { partition: 0, leader: [2, 6] },
        { partition: 1, records: true },
      ],
      () => {}
    )
    await waitFor(() => delivered.length > 0)

    expect(publications).toEqual([{ moved: 1, notes: [{ p0: [2, 6], p1: [1, 5] }] }])
    expect(delivered).toEqual([[1, '0']])
  })

  test("Fetch v18: a routing listener that pauses a partition during the answer's publication keeps that answer's records of it from delivery, and the hint still moves its sibling", async () => {
    const env = await fetching()
    envs.push(env)
    const { cluster, consumer, delivered, fetches, fetchOffsetsOf } = env
    const { publications, routing } = watchPublications(cluster, TOPIC)
    let armed = false
    cluster.onRoutingChange(() => {
      if (!armed) return
      armed = false
      consumer.pause([{ topic: TOPIC, partitions: [1] }])
    })

    await env.exchange(
      [
        { partition: 0, leader: [2, 6] },
        { partition: 1, records: true },
      ],
      () => {
        armed = true
      }
    )

    expect(publications).toEqual([{ moved: 1, notes: [{ p0: [2, 6], p1: [1, 5] }] }])
    expect(consumer.paused()).toEqual([{ topic: TOPIC, partitions: [1] }])
    expect(routing()).toEqual({ p0: [2, 6], p1: [1, 5] })

    // Resumed, partition 1 is fetched again from offset 0, so the paused answer's record was never
    // consumed; the answer to that fetch delivers it once, and the next fetch moves past it.
    const before = fetchOffsetsOf(1).length
    fetches[1] = [[{ partition: 1, records: true }]]
    consumer.resume([{ topic: TOPIC, partitions: [1] }])
    await waitFor(() => fetchOffsetsOf(1).length >= before + 2)

    expect(fetchOffsetsOf(1).slice(before, before + 2)).toEqual(['0', '1'])
    expect(delivered).toEqual([[1, '0']])
  })
})

describe('Cluster > a stale preferred read replica', () => {
  const envs = []

  afterEach(async () => {
    await Promise.all(envs.splice(0).map((env) => env.close()))
  })

  test('Fetch v18: a preferred read replica that answers it no longer serves its partition is dropped, so the next Fetch of the partition goes to the leader', async () => {
    const env = await fetching()
    envs.push(env)
    const { fetches, fetchesOf } = env
    // The leader names node 2; node 2 then answers that it is not a replica of the partition.
    fetches[1] = [[{ partition: 0, preferredReadReplica: 2 }, { partition: 1 }]]
    fetches[2] = [[{ partition: 0, leader: [-1, -1] }]]

    await env.start()
    await waitFor(() => fetchesOf(0).length >= 3)

    expect(fetchesOf(0).slice(0, 3)).toEqual([
      [1, TOPIC_ID],
      [2, TOPIC_ID],
      [1, TOPIC_ID],
    ])
  })
})
