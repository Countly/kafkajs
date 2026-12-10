const ProducerStateManager = require('..')
const { createErrorFromCode } = require('../../../protocol/error')
const {
  READY,
  IN_TRANSACTION,
  COMMITTING,
  FATAL_ERROR,
} = require('../../eosManager/transactionStates')
const { newLogger } = require('testHelpers')

const TOPIC = 'topic-a'
const NODE = { nodeId: 1 }
/** The entries an idempotent-only producer may create before its first reclaim. */
const FLOOR = 10000
/** Broker 1 leads every partition the cases use. */
const LEADERS = { [TOPIC]: { 1: Array.from({ length: 3 * FLOOR }, (_, partition) => partition) } }
const RECLAIMED = 'Producer epoch bumped to forget the sequences of idle partitions'
const TV2_COORDINATOR = {
  finalizedFeatures: { 'transaction.version': { minVersionLevel: 0, maxVersionLevel: 2 } },
  finalizedFeaturesEpoch: 1,
}

const REQUEST_TIMED_OUT = 7
const INVALID_PRODUCER_ID_MAPPING = 49

let ids = 0

/**
 * A one-record batch as the send path builds it: never numbered, never sent.
 * @param {number} partition
 */
const createBatch = (partition) => {
  ids += 1
  return {
    id: ids,
    topic: TOPIC,
    partition,
    messages: [{ value: 'value' }],
    acks: -1,
    timeout: 30000,
    compression: 0,
    firstSequence: null,
    producerId: null,
    producerEpoch: null,
    attempt: 0,
    settlers: [],
    backoffUntil: 0,
    createdAt: 0,
    sequenceReset: false,
  }
}

/** A coordinator answering InitProducerId: 1000 at epoch 0, or the epoch held plus one. */
const createCoordinator = () => ({
  nodeId: 1,
  negotiatedVersion: () => 5,
  initProducerId: jest.fn(async ({ producerId, producerEpoch }) =>
    String(producerId) === '-1'
      ? { producerId: '1000', producerEpoch: 0 }
      : { producerId: String(producerId), producerEpoch: producerEpoch + 1 }
  ),
})

/**
 * @param {{ transactional?: boolean, coordinator?: object, logger?: object }} [options]
 */
const createManager = ({
  transactional = false,
  coordinator = createCoordinator(),
  logger = newLogger(),
} = {}) =>
  new ProducerStateManager({
    logger,
    transactional,
    transactionalId: transactional ? 'test-transactional-id' : null,
    transactionTimeout: 30000,
    retry: { retries: 3, initialRetryTime: 1, maxRetryTime: 5 },
    findBroker: async () => coordinator,
    addPartitionsToTxn: async () => {},
  })

/** An initialized idempotent-only manager in READY. */
const idempotentManager = async (options) => {
  const manager = createManager(options)
  await manager.initialize()
  manager.transitionTo(READY)
  return manager
}

/** Queues the batches and drains the one request broker 1 may send now. */
const send = (manager, ...batches) => {
  manager.enqueue(batches)
  return manager.drain(NODE, LEADERS)
}

/**
 * Sends one batch to each partition from `from` up to `to`, in one request, and acknowledges them.
 * @returns {object[]} the batches the drain took
 */
const acknowledge = (manager, from, to) => {
  const batches = []
  for (let partition = from; partition < to; partition += 1) {
    batches.push(createBatch(partition))
  }
  const drained = send(manager, ...batches)
  drained.forEach((batch) => manager.complete(batch, { baseOffset: '0' }))
  return drained
}

/** The reclaim log lines a spied `info` recorded. */
const reclaims = (info) => info.mock.calls.filter(([message]) => message === RECLAIMED)

describe('Producer > state > sequence state reclaim', () => {
  test('an idempotent producer that acknowledged 10001 partitions bumps its epoch once and keeps only live partitions', async () => {
    const logger = newLogger()
    const info = jest.spyOn(logger, 'info')
    const manager = await idempotentManager({ logger })
    expect(acknowledge(manager, 0, FLOOR)).toHaveLength(FLOOR)
    expect(manager.producerEpoch).toEqual(0)

    const [next] = send(manager, createBatch(FLOOR))

    expect(manager.producerEpoch).toEqual(1)
    expect(next).toMatchObject({ firstSequence: 0, producerId: '1000', producerEpoch: 1 })
    expect(manager.sequencer.entry(TOPIC, 0)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR - 1)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR)).toMatchObject({ inFlight: [next] })
    expect(reclaims(info)).toEqual([
      [
        RECLAIMED,
        {
          entriesBefore: FLOOR + 1,
          entriesAfter: 1,
          producerId: '1000',
          producerEpoch: 0,
          newProducerEpoch: 1,
        },
      ],
    ])

    manager.complete(next, { baseOffset: '0' })
    const [again] = send(manager, createBatch(0))
    expect(again).toMatchObject({ firstSequence: 0, producerEpoch: 1 })
    expect(manager.producerEpoch).toEqual(1)
    expect(reclaims(info)).toHaveLength(1)
  })

  test('a partition with a batch in flight keeps its sequence and epoch, retries included, until the batch settles, then restarts at 0 under the new epoch', async () => {
    const manager = await idempotentManager()
    const [first] = send(manager, createBatch(0))
    manager.complete(first, { baseOffset: '0' })
    const [busy] = send(manager, createBatch(0))
    acknowledge(manager, 1, FLOOR)
    const behind = createBatch(0)
    const fresh = createBatch(FLOOR)

    expect(send(manager, behind, fresh)).toEqual([fresh])

    expect(manager.producerEpoch).toEqual(1)
    expect(busy).toMatchObject({ firstSequence: 1, producerId: '1000', producerEpoch: 0 })
    expect(manager.sequencer.entry(TOPIC, 0)).toMatchObject({
      stale: true,
      inFlight: [busy],
      queued: [behind],
    })
    expect(manager.fail(busy, createErrorFromCode(REQUEST_TIMED_OUT))).toEqual('RETRY_IN_ORDER')
    manager.sequencer.requeue(busy, 0)
    expect(manager.drain(NODE, LEADERS)).toEqual([busy])
    expect(busy).toMatchObject({ firstSequence: 1, producerId: '1000', producerEpoch: 0 })

    manager.complete(busy, { baseOffset: '1' })
    expect(manager.drain(NODE, LEADERS)).toEqual([behind])
    expect(behind).toMatchObject({ firstSequence: 0, producerId: '1000', producerEpoch: 1 })
  })

  test('after a reclaim that kept one partition, the next waits for 10001 new entries', async () => {
    const manager = await idempotentManager()
    acknowledge(manager, 0, FLOOR)
    acknowledge(manager, FLOOR, FLOOR + 1)
    expect(manager.producerEpoch).toEqual(1)

    acknowledge(manager, FLOOR + 1, 2 * FLOOR + 1)
    expect(manager.producerEpoch).toEqual(1)
    acknowledge(manager, 2 * FLOOR + 1, 2 * FLOOR + 2)
    expect(manager.producerEpoch).toEqual(2)
  })

  test('after a reclaim that kept 10001 queued partitions, the next waits for 10002 new entries', async () => {
    const manager = await idempotentManager()
    expect(acknowledge(manager, 0, FLOOR + 1)).toHaveLength(FLOOR + 1)
    expect(manager.producerEpoch).toEqual(1)

    acknowledge(manager, FLOOR + 1, 2 * FLOOR + 2)
    expect(manager.producerEpoch).toEqual(1)
    acknowledge(manager, 2 * FLOOR + 2, 2 * FLOOR + 3)
    expect(manager.producerEpoch).toEqual(2)
  })

  test('no reclaim while no producer id is held, while one is being acquired, or once FATAL_ERROR is armed', async () => {
    const unready = createManager()
    const batches = Array.from({ length: FLOOR + 1 }, (_, partition) => createBatch(partition))
    expect(send(unready, ...batches)).toEqual([])
    expect(unready.producerEpoch).toEqual(-1)
    expect(unready.sequencer.entry(TOPIC, 0).queued).toEqual([batches[0]])

    const acquiring = await idempotentManager()
    acknowledge(acquiring, 0, FLOOR)
    const initialized = acquiring.initialize()
    const [fresh] = send(acquiring, createBatch(FLOOR))
    expect(fresh).toMatchObject({ firstSequence: 0, producerEpoch: 0 })
    expect(acquiring.sequencer.entry(TOPIC, 0)).not.toBeNull()
    await initialized

    const fatal = await idempotentManager()
    acknowledge(fatal, 0, FLOOR)
    const error = createErrorFromCode(INVALID_PRODUCER_ID_MAPPING)
    fatal.classify(error, 'txn')
    fatal.arm(error)
    expect(fatal.state()).toEqual(FATAL_ERROR)
    expect(send(fatal, createBatch(FLOOR))).toEqual([])
    expect(fatal.producerEpoch).toEqual(0)
    expect(fatal.sequencer.entry(TOPIC, 0)).not.toBeNull()
  })

  test('a reclaim at the epoch ceiling with a batch in flight acquires a new producer id; the batch settles under its old pair and its partition restarts at 0 under the new one', async () => {
    const coordinator = createCoordinator()
    coordinator.initProducerId.mockResolvedValueOnce({ producerId: '1000', producerEpoch: 32767 })
    const manager = await idempotentManager({ coordinator })
    const [busy] = send(manager, createBatch(0))
    acknowledge(manager, 1, FLOOR)
    const behind = createBatch(0)
    const fresh = createBatch(FLOOR)
    coordinator.initProducerId.mockResolvedValueOnce({ producerId: '2000', producerEpoch: 0 })

    expect(send(manager, behind, fresh)).toEqual([])

    expect(manager.isInitialized()).toBe(false)
    expect(manager.sequencer.entry(TOPIC, 1)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, 0)).toMatchObject({
      stale: true,
      inFlight: [busy],
      queued: [behind],
    })
    await manager.ensureProducerId()
    expect([manager.producerId, manager.producerEpoch]).toEqual(['2000', 0])
    expect(coordinator.initProducerId).toHaveBeenCalledTimes(2)
    expect(manager.drain(NODE, LEADERS)).toEqual([fresh])
    expect(fresh).toMatchObject({ firstSequence: 0, producerId: '2000', producerEpoch: 0 })
    expect(busy).toMatchObject({ firstSequence: 0, producerId: '1000', producerEpoch: 32767 })

    manager.complete(busy, { baseOffset: '0' })
    expect(manager.drain(NODE, LEADERS)).toEqual([behind])
    expect(behind).toMatchObject({ firstSequence: 0, producerId: '2000', producerEpoch: 0 })
  })

  test("a transactional producer under transaction version 2 holds only the open transaction's partitions after a commit", async () => {
    const manager = createManager({ transactional: true })
    await manager.initialize()
    manager.transitionTo(READY)
    manager.version.begin(TV2_COORDINATOR)
    manager.transitionTo(IN_TRANSACTION)
    for (let partition = 0; partition <= FLOOR; partition += 1) {
      manager.addPartitionToTransaction(TOPIC, partition)
    }

    expect(acknowledge(manager, 0, FLOOR + 1)).toHaveLength(FLOOR + 1)
    expect(manager.producerEpoch).toEqual(0)
    manager.transitionTo(COMMITTING)
    manager.adopt({ producerId: '1000', producerEpoch: 1 })
    manager.transitionTo(READY)

    expect(manager.sequencer.entry(TOPIC, 0)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR)).toBeNull()
  })
})
