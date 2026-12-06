const { Kafka } = require('../../../index')
const Cluster = require('../../cluster')
const CoordinatorRegistry = require('../../cluster/coordinatorRegistry')
const TransactionCoordinators = require('../eosManager/transactionCoordinators')
const Generation = require('../generation')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')
const { newLogger } = require('testHelpers')
const { KafkaJSConnectionError } = require('../../errors')

const HOST = 'node0'
/** Node 0's ordinary listener and three coordinator listeners its FindCoordinator answers can name. */
const NODES = [
  { id: 0, host: HOST, port: 9092 },
  { id: 100, host: HOST, port: 19092 },
  { id: 101, host: HOST, port: 29092 },
  { id: 102, host: HOST, port: 39092 },
]
const NODE_AT = new Map(NODES.map(({ id, port }) => [port, id]))
const GROUP = 'lease-group'
const GROUP_KEY = 0
const TRANSACTION_KEY = 1
const NOT_COORDINATOR = 16
const ILLEGAL_GENERATION = 22
const PRODUCER_FENCED = 90
const RETRY = { retries: 5, initialRetryTime: 1, maxRetryTime: 5 }

/**
 * Polls `predicate` on real timers.
 * @param {() => boolean} predicate
 * @param {string} label
 * @returns {Promise<void>}
 * @throws {Error} when it does not hold within two seconds
 */
const waitFor = async (predicate, label) => {
  for (let turn = 0; turn < 2000; turn++) {
    if (predicate()) return
    await new Promise((resolve) => setTimeout(resolve, 1))
  }
  throw new Error(`Did not happen: ${label}`)
}

/**
 * Moves fake time one millisecond at a time, with a transport turn between steps, until
 * `predicate` holds.
 * @param {() => boolean} predicate
 * @param {string} label
 * @returns {Promise<void>}
 * @throws {Error} when it does not hold within one second of fake time
 */
const advanceUntil = async (predicate, label) => {
  for (let step = 0; step < 1000; step++) {
    if (predicate()) return
    await jest.advanceTimersByTimeAsync(1)
    await new Promise((resolve) => setImmediate(resolve))
  }
  throw new Error(`Did not happen: ${label}`)
}

/**
 * A scripted cluster whose Metadata lists only node 0's ordinary listener, and whose transaction
 * and group coordinators sit on node 0 at the port `ports` names. A transactional request written
 * to another listener is answered NOT_COORDINATOR, as a broker answers once its coordinator moved.
 * @param {'tv1'|'tv2'} profile
 * @returns {object} the cluster, its routing and what it accepted
 */
const scriptWire = (profile) => {
  const scripted = producerScript(createScriptedCluster({ nodes: NODES, profile }))
  const ports = { transaction: 9092, groups: new Map() }
  const groupPort = (groupId) => ports.groups.get(groupId) ?? 9092
  const atTransaction = (record) => record.node === NODE_AT.get(ports.transaction)
  const atGroup = (record, groupId) => record.node === NODE_AT.get(groupPort(groupId))
  /** Error codes the next TxnOffsetCommit answers at its coordinator take, in order. */
  const offsetErrors = []
  const accepted = []
  const closed = []
  const accept = (api, record, fields = {}) =>
    accepted.push({ api, node: record.node, generation: record.generation, ...fields })

  scripted.hook({ onSocketClosed: ({ node, generation }) => closed.push({ node, generation }) })
  scripted
    .answer('Metadata', () => ({
      brokers: [{ nodeId: 0, host: HOST, port: 9092, rack: null }],
      controllerId: 0,
      topics: [
        {
          errorCode: 0,
          name: TOPIC,
          topicId: TOPIC_ID,
          isInternal: false,
          topicAuthorizedOperations: -2147483648,
          partitions: [
            {
              errorCode: 0,
              partitionIndex: 0,
              leaderId: 0,
              leaderEpoch: 5,
              replicas: [0],
              isr: [0],
              offlineReplicas: [],
            },
          ],
        },
      ],
    }))
    .answer('FindCoordinator', ({ coordinatorKeys, keyType }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: 0,
        host: HOST,
        port: keyType === TRANSACTION_KEY ? ports.transaction : groupPort(key),
        errorCode: 0,
        errorMessage: null,
      })),
    }))
    .answer('InitProducerId', ({ transactionalId, producerEpoch }, record) => {
      if (transactionalId && !atTransaction(record)) {
        return { throttleTime: 0, errorCode: NOT_COORDINATOR, producerId: '-1', producerEpoch: -1 }
      }
      if (transactionalId) accept('InitProducerId', record, { producerEpoch })
      return {
        throttleTime: 0,
        errorCode: 0,
        producerId: transactionalId ? '1000' : '2000',
        producerEpoch: producerEpoch < 0 ? 0 : producerEpoch + 1,
      }
    })
    .answer('AddPartitionsToTxn', ({ topics }, record) => {
      const errorCode = atTransaction(record) ? 0 : NOT_COORDINATOR
      if (errorCode === 0) accept('AddPartitionsToTxn', record)
      return {
        throttleTime: 0,
        errors: topics.map((entry) => ({
          topic: entry.topic,
          partitionErrors: entry.partitions.map((partition) => ({ partition, errorCode })),
        })),
      }
    })
    .answer('AddOffsetsToTxn', (fields, record) => {
      const errorCode = atTransaction(record) ? 0 : NOT_COORDINATOR
      if (errorCode === 0) accept('AddOffsetsToTxn', record)
      return { throttleTime: 0, errorCode }
    })
    .answer('EndTxn', ({ producerEpoch, transactionResult }, record) => {
      const errorCode = atTransaction(record) ? 0 : NOT_COORDINATOR
      if (errorCode === 0) accept('EndTxn', record, { producerEpoch, transactionResult })
      return { throttleTime: 0, errorCode }
    })
    .answer('TxnOffsetCommit', ({ groupId, topics }, record) => {
      const errorCode = atGroup(record, groupId) ? (offsetErrors.shift() ?? 0) : NOT_COORDINATOR
      if (errorCode === 0) {
        accept('TxnOffsetCommit', record, { groupId, offset: topics[0].partitions[0].offset })
      }
      return {
        throttleTime: 0,
        topics: topics.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map(({ partition }) => ({ partition, errorCode })),
        })),
      }
    })

  return {
    scripted,
    ports,
    offsetErrors,
    accepted,
    closed,
    /** @returns {object[]} accepted requests of `api`, oldest first */
    acceptedOf: (api) => accepted.filter((entry) => entry.api === api),
    /** @returns {number} FindCoordinator requests written for `keyType`, optionally for `key` only */
    lookups: (keyType, key) =>
      scripted
        .requests()
        .filter(
          ({ api, fields }) =>
            api === 'FindCoordinator' &&
            fields.keyType === keyType &&
            (key === undefined || fields.coordinatorKeys.includes(key))
        ).length,
    /** @returns {number} ApiVersions negotiations written to scripted node `node` */
    handshakes: (node) =>
      scripted
        .requests()
        .filter((request) => request.api === 'ApiVersions' && request.node === node).length,
    /** @returns {number[]} the scripted node of every `api` request written, oldest first */
    nodesOf: (api) =>
      scripted
        .requests()
        .filter((request) => request.api === api)
        .map(({ node }) => node),
    opened: (port) => scripted.socketsOpenedTo({ host: HOST, port }),
  }
}

describe('Producer > transaction and sendOffsets coordinator leases', () => {
  const owned = []

  /**
   * A public transactional producer on a scripted wire, with the coordinator registry it uses and
   * every write of the shared committed-offset cache.
   * @param {'tv1'|'tv2'} profile
   * @param {object} [clientOptions] laid over the client options, e.g. `requestTimeout`
   * @returns {Promise<object>}
   */
  const openProducer = async (profile, clientOptions = {}) => {
    const wire = scriptWire(profile)
    const registries = new Set()
    const acquire = CoordinatorRegistry.prototype.acquireLease
    jest.spyOn(CoordinatorRegistry.prototype, 'acquireLease').mockImplementation(function (args) {
      registries.add(this)
      return acquire.call(this, args)
    })
    const writes = []
    const mark = Cluster.prototype.markOffsetAsCommitted
    jest.spyOn(Cluster.prototype, 'markOffsetAsCommitted').mockImplementation(function (offsets) {
      writes.push(offsets)
      return mark.call(this, offsets)
    })
    const producer = new Kafka(
      wire.scripted.kafkaOptions({ brokers: [`${HOST}:9092`], retry: RETRY, ...clientOptions })
    ).producer({ transactionalId: `lease-${profile}`, maxInFlightRequests: 1, retry: RETRY })
    owned.push({ producer, scripted: wire.scripted })
    await producer.connect()

    /**
     * One transaction: a record, the offset of `groups` (each at `offset`), and its commit.
     * @param {number} offset
     * @param {string[]} [groups]
     * @returns {Promise<void>}
     */
    const commit = async (offset, groups = [GROUP]) => {
      const transaction = await producer.transaction()
      await transaction.send({ topic: TOPIC, messages: [{ value: `value-${offset}` }] })
      for (const groupId of groups) {
        await transaction.sendOffsets({
          consumerGroupId: groupId,
          topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: String(offset) }] }],
        })
      }
      await transaction.commit()
    }

    return {
      ...wire,
      producer,
      commit,
      writes,
      /** @returns {CoordinatorRegistry} the one registry the producer's cluster owns */
      registry: () => {
        expect(registries.size).toBe(1)
        return [...registries][0]
      },
    }
  }

  afterEach(async () => {
    const failures = []
    for (const { producer, scripted } of owned.splice(0)) {
      try {
        await producer.disconnect()
        scripted.assertClean()
        expect(scripted.sockets().every((socket) => socket.destroyed)).toBe(true)
      } catch (error) {
        failures.push(error)
      }
    }
    jest.restoreAllMocks()
    if (failures.length > 0) throw failures[0]
  })

  test('Independent group and transaction port moves preserve committed offsets on tv1 and tv2', async () => {
    for (const profile of ['tv1', 'tv2']) {
      const wire = await openProducer(profile)

      await wire.commit(5)
      wire.ports.transaction = 19092
      await wire.commit(7)
      wire.ports.groups.set(GROUP, 29092)
      await wire.commit(9)

      expect(wire.writes).toEqual(
        ['5', '7', '9'].map((offset) => ({ groupId: GROUP, topic: TOPIC, partition: 0, offset }))
      )
      const offsetCommits = wire.acceptedOf('TxnOffsetCommit')
      expect(offsetCommits.map(({ node, offset }) => [node, offset])).toEqual([
        [0, '5'],
        [0, '7'],
        [101, '9'],
      ])
      // The transaction coordinator's move left the group connection in place, and the group
      // coordinator's move left the transaction connection in place.
      expect(offsetCommits[1].generation).toBe(offsetCommits[0].generation)
      const ends = wire.acceptedOf('EndTxn')
      expect(ends.map(({ node }) => node)).toEqual([0, 100, 100])
      expect(ends[2].generation).toBe(ends[1].generation)
      expect(wire.opened(19092)).toBe(1)
      expect(wire.opened(29092)).toBe(1)
      expect(wire.handshakes(100)).toBe(1)
      expect(wire.handshakes(101)).toBe(1)

      // One lookup per coordinator and move, and each refused request written once to the old
      // listener: nothing is sent there again after its NOT_COORDINATOR.
      expect(wire.lookups(TRANSACTION_KEY)).toBe(2)
      expect(wire.lookups(GROUP_KEY)).toBe(2)
      expect(wire.nodesOf('TxnOffsetCommit')).toEqual([0, 0, 0, 101])
      if (profile === 'tv1') {
        expect(wire.nodesOf('AddPartitionsToTxn')).toEqual([0, 0, 100, 100])
        expect(wire.nodesOf('AddOffsetsToTxn')).toEqual([0, 100, 100])
        expect(wire.nodesOf('EndTxn')).toEqual([0, 100, 100])
      } else {
        expect(wire.nodesOf('EndTxn')).toEqual([0, 0, 100, 100])
      }

      await wire.producer.disconnect()
      expect(wire.registry().slots.size).toBe(0)
      expect(wire.registry().transports.size).toBe(0)
      jest.restoreAllMocks()
    }
  })

  test('Repeated transactions for one stable group reuse both coordinator connections with no lookup or handshake', async () => {
    for (const profile of ['tv1', 'tv2']) {
      const wire = await openProducer(profile)
      wire.ports.transaction = 19092
      wire.ports.groups.set(GROUP, 29092)

      await wire.commit(1)
      const sockets = wire.scripted.sockets().length
      const negotiations = wire.nodesOf('ApiVersions').length
      await wire.commit(2)
      await wire.commit(3)

      expect(wire.lookups(TRANSACTION_KEY)).toBe(1)
      expect(wire.lookups(GROUP_KEY)).toBe(1)
      expect(wire.scripted.sockets()).toHaveLength(sockets)
      expect(wire.nodesOf('ApiVersions')).toHaveLength(negotiations)
      expect(wire.handshakes(100)).toBe(1)
      expect(wire.handshakes(101)).toBe(1)
      expect(wire.acceptedOf('EndTxn').map(({ node, generation }) => [node, generation])).toEqual([
        [100, 1],
        [100, 1],
        [100, 1],
      ])
      expect(
        wire.acceptedOf('TxnOffsetCommit').map(({ node, generation }) => [node, generation])
      ).toEqual([
        [101, 1],
        [101, 1],
        [101, 1],
      ])
      expect(wire.writes.map(({ offset }) => offset)).toEqual(['1', '2', '3'])

      await wire.producer.disconnect()
      jest.restoreAllMocks()
    }
  })

  test('The 33rd sendOffsets group evicts the least recently used group lease and closes its unshared connection', async () => {
    const wire = await openProducer('tv2')
    const groups = Array.from(
      { length: TransactionCoordinators.GROUP_CAPACITY + 1 },
      (_, n) => `g${n}`
    )
    wire.ports.groups.set('g0', 39092)

    await wire.commit(1, groups)

    const registry = wire.registry()
    const slots = [...registry.slots.keys()]
    expect(slots).toHaveLength(TransactionCoordinators.GROUP_CAPACITY + 1)
    expect(slots).toContain(`${TRANSACTION_KEY}:lease-tv2`)
    expect(slots).not.toContain(`${GROUP_KEY}:g0`)
    expect(slots).toContain(`${GROUP_KEY}:g32`)
    await waitFor(
      () => wire.closed.some(({ node }) => node === 102),
      'the evicted group connection closes'
    )
    expect(wire.writes).toHaveLength(groups.length)
    expect(wire.acceptedOf('TxnOffsetCommit').map(({ groupId }) => groupId)).toEqual(groups)

    // The evicted group is a cache miss: a lookup and a new connection. The most recent is not.
    await wire.commit(2, ['g0', 'g32'])
    expect(wire.lookups(GROUP_KEY, 'g0')).toBe(2)
    expect(wire.lookups(GROUP_KEY, 'g32')).toBe(1)
    expect(wire.opened(39092)).toBe(2)
    expect(wire.handshakes(102)).toBe(2)
    expect([...registry.slots.keys()]).not.toContain(`${GROUP_KEY}:g1`)
  })

  test('An abort after the transaction coordinator moved bumps the epoch on its new connection', async () => {
    const wire = await openProducer('tv1')

    await wire.commit(5)
    wire.ports.transaction = 19092
    wire.offsetErrors.push(ILLEGAL_GENERATION)
    const transaction = await wire.producer.transaction()
    await transaction.send({ topic: TOPIC, messages: [{ value: 'stale' }] })
    await expect(
      transaction.sendOffsets({
        consumerGroupId: GROUP,
        topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '6' }] }],
      })
    ).rejects.toMatchObject({ name: 'KafkaJSTransactionAbortableError' })
    await transaction.abort()
    await wire.commit(7)

    const [abort, next] = wire.acceptedOf('EndTxn').slice(1)
    expect(abort).toMatchObject({ node: 100, transactionResult: false, producerEpoch: 0 })
    const inits = wire.acceptedOf('InitProducerId')
    expect(inits.map(({ node, producerEpoch }) => [node, producerEpoch])).toEqual([
      [0, -1],
      [100, 0],
    ])
    expect(inits[1].generation).toBe(abort.generation)
    expect(next).toMatchObject({ node: 100, transactionResult: true, producerEpoch: 1 })
    expect(next.generation).toBe(abort.generation)
    expect(wire.lookups(TRANSACTION_KEY)).toBe(2)
    expect(wire.handshakes(100)).toBe(1)
    expect(wire.writes.map(({ offset }) => offset)).toEqual(['5', '7'])
  })

  test('A written EndTxn whose coordinator binding moves is answered on its old connection and never sent again', async () => {
    const wire = await openProducer('tv2')
    wire.ports.transaction = 19092
    await wire.commit(1)

    const transaction = await wire.producer.transaction()
    await transaction.send({ topic: TOPIC, messages: [{ value: 'value-2' }] })
    await transaction.sendOffsets({
      consumerGroupId: GROUP,
      topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '2' }] }],
    })
    const held = wire.scripted.schedule.hold({ api: 'EndTxn' })
    const committed = transaction.commit()
    const written = await held.arrived()
    const registry = wire.registry()
    const slot = registry.slots.get(`${TRANSACTION_KEY}:lease-tv2`)
    expect(
      registry.invalidateBinding(
        [...slot.leases][0],
        slot.binding,
        new KafkaJSConnectionError('moved')
      )
    ).toBe(true)
    held.release({ throttleTime: 0, errorCode: 0 })
    await committed

    expect(written).toMatchObject({ node: 100, generation: 1 })
    expect(wire.nodesOf('EndTxn')).toEqual([100, 100])
    expect(wire.writes.map(({ offset }) => offset)).toEqual(['1', '2'])
    await waitFor(
      () => wire.closed.some(({ node, generation }) => node === 100 && generation === 1),
      'the retired connection closes once its written request is answered'
    )

    wire.ports.transaction = 9092
    await wire.commit(3)
    expect(wire.lookups(TRANSACTION_KEY)).toBe(2)
    expect(wire.nodesOf('EndTxn')).toEqual([100, 100, 0])
    expect(wire.acceptedOf('EndTxn').map(({ node }) => node)).toEqual([100, 0])
  })

  test('A request timeout at the transaction coordinator loses its connection and the retry looks it up again', async () => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
    try {
      const wire = await openProducer('tv2', { requestTimeout: 200 })
      wire.ports.transaction = 19092
      await wire.commit(1)

      const held = wire.scripted.schedule.hold({ api: 'EndTxn' })
      const committing = wire.commit(2)
      let settled = false
      committing.then(
        () => (settled = true),
        () => (settled = true)
      )
      await advanceUntil(() => held.call !== null, 'the EndTxn is written and held')
      await advanceUntil(() => settled, 'the commit completes after the request timeout')
      await committing

      expect(wire.lookups(TRANSACTION_KEY)).toBe(2)
      expect(wire.opened(19092)).toBe(2)
      expect(wire.handshakes(100)).toBe(2)
      expect(wire.acceptedOf('EndTxn').map(({ node, generation }) => [node, generation])).toEqual([
        [100, 1],
        [100, 2],
      ])
      expect(wire.writes.map(({ offset }) => offset)).toEqual(['1', '2'])
      await advanceUntil(
        () => wire.closed.some(({ node, generation }) => node === 100 && generation === 1),
        'the timed-out connection closes'
      )
      held.release({ throttleTime: 0, errorCode: 0 })
    } finally {
      jest.useRealTimers()
    }
  })

  test('A fenced producer lifecycle releases its coordinator leases and closes their connections', async () => {
    const wire = await openProducer('tv1')
    wire.ports.transaction = 19092
    wire.scripted.answer('InitProducerId', ({ transactionalId, producerEpoch }) =>
      transactionalId
        ? { throttleTime: 0, errorCode: PRODUCER_FENCED, producerId: '-1', producerEpoch: -1 }
        : { throttleTime: 0, errorCode: 0, producerId: '2000', producerEpoch: producerEpoch + 1 }
    )

    await expect(wire.producer.transaction()).rejects.toMatchObject({
      name: 'KafkaJSApplicationRecoverableError',
    })

    expect(wire.nodesOf('InitProducerId').filter((node) => node === 100)).toHaveLength(1)
    const registry = wire.registry()
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
    await waitFor(
      () => wire.closed.some(({ node }) => node === 100),
      'the transaction coordinator connection closes before disconnect'
    )
  })

  test('A reconnected producer lifecycle acquires its own coordinator leases after disconnect released the earlier ones', async () => {
    const wire = await openProducer('tv2')
    wire.ports.transaction = 19092
    wire.ports.groups.set(GROUP, 29092)

    await wire.commit(1)
    await wire.producer.disconnect()
    const registry = wire.registry()
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
    expect(wire.closed.map(({ node }) => node)).toEqual(expect.arrayContaining([100, 101]))

    await wire.producer.connect()
    await wire.commit(2)

    expect(wire.opened(19092)).toBe(2)
    expect(wire.opened(29092)).toBe(2)
    expect(wire.lookups(TRANSACTION_KEY)).toBe(2)
    expect(wire.lookups(GROUP_KEY)).toBe(2)
    expect(wire.acceptedOf('EndTxn').map(({ node, generation }) => [node, generation])).toEqual([
      [100, 1],
      [100, 2],
    ])
    expect(wire.writes.map(({ offset }) => offset)).toEqual(['1', '2'])
  })

  test('A connected producer keeps its coordinator leases between transactions with no registration on its lifecycle, and disconnect releases them', async () => {
    const live = new Set()
    const { register, close } = Generation.prototype
    jest.spyOn(Generation.prototype, 'register').mockImplementation(function (cancel) {
      const open = !this.closed
      const unregister = register.call(this, cancel)
      if (!open) return unregister
      const entry = { generation: this, cancel }
      live.add(entry)
      return () => {
        live.delete(entry)
        unregister()
      }
    })
    jest.spyOn(Generation.prototype, 'close').mockImplementation(function (error) {
      close.call(this, error)
      for (const entry of live) if (entry.generation === this) live.delete(entry)
    })
    const wire = await openProducer('tv2')
    wire.ports.transaction = 19092
    wire.ports.groups.set(GROUP, 29092)

    await wire.commit(1)

    const registry = wire.registry()
    expect([...registry.slots.keys()].sort()).toEqual(
      [`${GROUP_KEY}:${GROUP}`, `${TRANSACTION_KEY}:lease-tv2`].sort()
    )
    await waitFor(() => live.size === 0, 'no registration outlives the finished transaction')

    await wire.producer.disconnect()
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
    expect(wire.closed.map(({ node }) => node)).toEqual(expect.arrayContaining([100, 101]))
  })
})

describe('TransactionCoordinators', () => {
  let scripted
  let cluster

  afterEach(async () => {
    try {
      await cluster?.disconnect()
      scripted?.assertClean()
    } finally {
      scripted = null
      cluster = null
    }
  })

  test('An evicted group lease leaves the operation in flight on its own reference until it releases', async () => {
    const wire = scriptWire('tv1')
    scripted = wire.scripted
    wire.ports.groups.set('gA', 39092)
    cluster = new Cluster({
      brokers: [`${HOST}:9092`],
      clientId: 'transaction-coordinators',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 2000,
      authenticationTimeout: 2000,
      requestTimeout: 5000,
      metadataMaxAge: 300000,
      allowAutoTopicCreation: false,
      maxInFlightRequests: 1,
      isolationLevel: 0,
      retry: RETRY,
      ssl: null,
      sasl: null,
    })
    await cluster.connect()
    await cluster.refreshMetadata()
    const registry = cluster.coordinatorRegistry
    const coordinators = new TransactionCoordinators({
      cluster,
      transactionalId: 'transaction',
      capacity: 1,
    })

    const held = scripted.schedule.hold({ api: 'TxnOffsetCommit' })
    const first = coordinators.group('gA')
    const coordinator = await first.find()
    const committed = coordinator.send((broker) =>
      broker.txnOffsetCommit({
        transactionalId: 'transaction',
        groupId: 'gA',
        producerId: '1000',
        producerEpoch: 0,
        topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '3' }] }],
      })
    )
    await held.arrived()

    const second = coordinators.group('gB')
    await second.find()
    second.release()
    expect(coordinators.groupCount).toBe(1)
    expect([...registry.slots.keys()]).toEqual([`${GROUP_KEY}:gA`, `${GROUP_KEY}:gB`])
    expect(wire.closed.some(({ node }) => node === 102)).toBe(false)

    held.release()
    await committed
    expect(wire.acceptedOf('TxnOffsetCommit')).toEqual([
      { api: 'TxnOffsetCommit', node: 102, generation: 1, groupId: 'gA', offset: '3' },
    ])
    expect(coordinator.current).toBe(true)

    first.release()
    first.release()
    expect([...registry.slots.keys()]).toEqual([`${GROUP_KEY}:gB`])
    await waitFor(
      () => wire.closed.some(({ node }) => node === 102),
      'the evicted group connection closes once its operation released'
    )

    coordinators.release()
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
  })
})
