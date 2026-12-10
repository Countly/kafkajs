const ProducerStateManager = require('..')
const ProducerIdAndEpoch = require('../producerIdAndEpoch')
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
/** New entries past which a reclaim check runs; held entries above which a timed one does. */
const FLOOR = 10000
/** How long a partition must hold nothing and number nothing before a reclaim forgets it. */
const IDLE = 300000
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

/** A clock the cases move by hand, starting at 0. */
const createClock = () => {
  const clock = { time: 0, now: () => clock.time }
  return clock
}

/**
 * @param {{ transactional?: boolean, coordinator?: object, logger?: object,
 *   clock?: { now: () => number } }} [options]
 */
const createManager = ({
  transactional = false,
  coordinator = createCoordinator(),
  logger = newLogger(),
  clock = createClock(),
} = {}) =>
  new ProducerStateManager({
    logger,
    transactional,
    transactionalId: transactional ? 'test-transactional-id' : null,
    transactionTimeout: 30000,
    retry: { retries: 3, initialRetryTime: 1, maxRetryTime: 5 },
    findBroker: async () => coordinator,
    addPartitionsToTxn: async () => {},
    now: clock.now,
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

/** The reclaim log lines a spied `debug` recorded. */
const reclaims = (debug) => debug.mock.calls.filter(([message]) => message === RECLAIMED)

describe('Producer > state > sequence state reclaim', () => {
  test('an idempotent producer forgets the partitions idle for more than 300 s by one epoch bump, logged once at debug, and keeps the live ones', async () => {
    const clock = createClock()
    const logger = newLogger()
    const debug = jest.spyOn(logger, 'debug')
    const info = jest.spyOn(logger, 'info')
    const manager = await idempotentManager({ logger, clock })
    expect(acknowledge(manager, 0, FLOOR)).toHaveLength(FLOOR)
    expect(manager.producerEpoch).toEqual(0)

    clock.time = IDLE + 1
    const [next] = send(manager, createBatch(FLOOR))

    expect(manager.producerEpoch).toEqual(1)
    expect(next).toMatchObject({ firstSequence: 0, producerId: '1000', producerEpoch: 1 })
    expect(manager.sequencer.entry(TOPIC, 0)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR - 1)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR)).toMatchObject({ inFlight: [next] })
    expect(manager.sequencer.entryCount()).toEqual(1)
    expect(reclaims(debug)).toEqual([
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
    expect(reclaims(info)).toEqual([])

    manager.complete(next, { baseOffset: '0' })
    const [again] = send(manager, createBatch(0))
    expect(again).toMatchObject({ firstSequence: 0, producerEpoch: 1 })
    expect(manager.producerEpoch).toEqual(1)
    expect(reclaims(debug)).toHaveLength(1)
  })

  test('a partition with a batch in flight keeps its sequence and epoch, retries included, until the batch settles, then restarts at 0 under the new epoch', async () => {
    const clock = createClock()
    const manager = await idempotentManager({ clock })
    const [first] = send(manager, createBatch(0))
    manager.complete(first, { baseOffset: '0' })
    const [busy] = send(manager, createBatch(0))
    acknowledge(manager, 1, FLOOR)
    const behind = createBatch(0)
    const fresh = createBatch(FLOOR)
    clock.time = IDLE + 1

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

  test('a steady set of 10001 partitions, each written every 200 s, never bumps the epoch and is walked once per 300 s', async () => {
    const clock = createClock()
    const logger = newLogger()
    const debug = jest.spyOn(logger, 'debug')
    const manager = await idempotentManager({ logger, clock })
    const walks = jest.spyOn(manager.sequencer, 'hasIdleBefore')

    for (let round = 0; round < 6; round += 1) {
      clock.time = round * 200000
      expect(acknowledge(manager, 0, FLOOR + 1)).toHaveLength(FLOOR + 1)
    }

    expect(manager.producerEpoch).toEqual(0)
    expect(walks.mock.calls).toEqual([[-IDLE], [400000 - IDLE], [800000 - IDLE]])
    expect(manager.sequencer.entryCount()).toEqual(FLOOR + 1)
    expect(reclaims(debug)).toEqual([])
  })

  test('a check that finds nothing idle neither bumps nor logs, and the next waits for as many new entries as are held', async () => {
    const logger = newLogger()
    const debug = jest.spyOn(logger, 'debug')
    const manager = await idempotentManager({ logger })
    const walks = jest.spyOn(manager.sequencer, 'hasIdleBefore')

    acknowledge(manager, 0, FLOOR + 1)
    expect(walks).toHaveBeenCalledTimes(1)
    acknowledge(manager, FLOOR + 1, 2 * FLOOR + 2)
    expect(walks).toHaveBeenCalledTimes(1)
    acknowledge(manager, 2 * FLOOR + 2, 2 * FLOOR + 3)
    expect(walks).toHaveBeenCalledTimes(2)

    expect(manager.producerEpoch).toEqual(0)
    expect(manager.sequencer.entryCount()).toEqual(2 * FLOOR + 3)
    expect(reclaims(debug)).toEqual([])
  })

  test('a bump that moves neither the producer id nor the epoch forgets no partition and logs nothing', async () => {
    const clock = createClock()
    const logger = newLogger()
    const debug = jest.spyOn(logger, 'debug')
    const manager = await idempotentManager({ logger, clock })
    acknowledge(manager, 0, FLOOR)
    clock.time = IDLE + 1
    const bump = jest.spyOn(ProducerIdAndEpoch.prototype, 'bumpEpoch').mockImplementation(() => {})

    try {
      const [next] = send(manager, createBatch(FLOOR))

      expect(bump).toHaveBeenCalled()
      expect(manager.producerEpoch).toEqual(0)
      expect(next).toMatchObject({ firstSequence: 0, producerId: '1000', producerEpoch: 0 })
      expect(manager.sequencer.entry(TOPIC, 0)).not.toBeNull()
      expect(manager.sequencer.entryCount()).toEqual(FLOOR + 1)
      expect(reclaims(debug)).toEqual([])
    } finally {
      bump.mockRestore()
    }
  })

  test('after a burst of 10001 partitions, a small steady set makes no new entry, and the burst is forgotten once it was idle 300 s at a timed check', async () => {
    const clock = createClock()
    const manager = await idempotentManager({ clock })
    acknowledge(manager, 0, FLOOR + 1)

    for (let round = 1; round <= 5; round += 1) {
      clock.time = round * 100000
      acknowledge(manager, 0, 10)
    }
    expect(manager.producerEpoch).toEqual(0)
    expect(manager.sequencer.entry(TOPIC, FLOOR)).not.toBeNull()

    clock.time = 600000
    const steady = acknowledge(manager, 0, 10)

    expect(manager.producerEpoch).toEqual(1)
    const stamps = steady.map(({ firstSequence, producerEpoch }) => [firstSequence, producerEpoch])
    expect(stamps).toEqual(Array.from({ length: 10 }, () => [0, 1]))
    expect(manager.sequencer.entry(TOPIC, 10)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR)).toBeNull()
    expect(manager.sequencer.entryCount()).toEqual(10)
  })

  test('no reclaim while no producer id is held, while one is being acquired, or once FATAL_ERROR is armed', async () => {
    const clock = createClock()
    const unready = createManager({ clock })
    const batches = Array.from({ length: FLOOR + 1 }, (_, partition) => createBatch(partition))
    clock.time = IDLE + 1
    expect(send(unready, ...batches)).toEqual([])
    expect(unready.producerEpoch).toEqual(-1)
    expect(unready.sequencer.entry(TOPIC, 0).queued).toEqual([batches[0]])

    const acquiringClock = createClock()
    const acquiring = await idempotentManager({ clock: acquiringClock })
    acknowledge(acquiring, 0, FLOOR)
    acquiringClock.time = IDLE + 1
    const initialized = acquiring.initialize()
    const [fresh] = send(acquiring, createBatch(FLOOR))
    expect(fresh).toMatchObject({ firstSequence: 0, producerEpoch: 0 })
    expect(acquiring.sequencer.entry(TOPIC, 0)).not.toBeNull()
    await initialized

    const fatalClock = createClock()
    const fatal = await idempotentManager({ clock: fatalClock })
    acknowledge(fatal, 0, FLOOR)
    fatalClock.time = IDLE + 1
    const error = createErrorFromCode(INVALID_PRODUCER_ID_MAPPING)
    fatal.classify(error, 'txn')
    fatal.arm(error)
    expect(fatal.state()).toEqual(FATAL_ERROR)
    expect(send(fatal, createBatch(FLOOR))).toEqual([])
    expect(fatal.producerEpoch).toEqual(0)
    expect(fatal.sequencer.entry(TOPIC, 0)).not.toBeNull()
  })

  test('a reclaim at the epoch ceiling with a batch in flight acquires a new producer id; the batch settles under its old pair and its partition restarts at 0 under the new one', async () => {
    const clock = createClock()
    const coordinator = createCoordinator()
    coordinator.initProducerId.mockResolvedValueOnce({ producerId: '1000', producerEpoch: 32767 })
    const manager = await idempotentManager({ coordinator, clock })
    const [busy] = send(manager, createBatch(0))
    acknowledge(manager, 1, FLOOR)
    const behind = createBatch(0)
    const fresh = createBatch(FLOOR)
    coordinator.initProducerId.mockResolvedValueOnce({ producerId: '2000', producerEpoch: 0 })
    clock.time = IDLE + 1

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

  test('a transactional producer under transaction version 1 whose transactions keep writing the same 10001 partitions is never due to re-initialize, and is due once they were idle 300 s and nothing is in flight', async () => {
    const clock = createClock()
    const manager = createManager({ transactional: true, clock })
    await manager.initialize()
    manager.transitionTo(READY)
    const partitions = Array.from({ length: FLOOR + 1 }, (_, partition) => partition)
    const join = (partition) => manager.addPartitionToTransaction(TOPIC, partition)

    for (let round = 0; round < 5; round += 1) {
      clock.time = round * 200000
      expect(manager.reclaimDue()).toBe(false)
      manager.transitionTo(IN_TRANSACTION)
      await Promise.all(partitions.map(join))
      expect(acknowledge(manager, 0, FLOOR + 1)).toHaveLength(FLOOR + 1)
      manager.transitionTo(COMMITTING)
      manager.transitionTo(READY)
    }
    clock.time = 1000000
    expect(manager.reclaimDue()).toBe(false)

    clock.time = 1300001
    manager.transitionTo(IN_TRANSACTION)
    await manager.addPartitionToTransaction(TOPIC, 0)
    const [busy] = send(manager, createBatch(0))
    expect(manager.reclaimDue()).toBe(false)
    manager.complete(busy, { baseOffset: '0' })
    manager.transitionTo(COMMITTING)
    manager.transitionTo(READY)
    expect(manager.reclaimDue()).toBe(true)
    expect(manager.producerEpoch).toEqual(0)
  })

  test("a transactional producer under transaction version 2 holds only the open transaction's partitions after a commit, and is never due to re-initialize for its sequence state", async () => {
    const clock = createClock()
    const manager = createManager({ transactional: true, clock })
    await manager.initialize()
    manager.transitionTo(READY)
    manager.version.begin(TV2_COORDINATOR)
    manager.transitionTo(IN_TRANSACTION)
    for (let partition = 0; partition <= FLOOR; partition += 1) {
      manager.addPartitionToTransaction(TOPIC, partition)
    }

    expect(acknowledge(manager, 0, FLOOR + 1)).toHaveLength(FLOOR + 1)
    clock.time = IDLE + 1
    expect(manager.reclaimDue()).toBe(false)
    expect(manager.producerEpoch).toEqual(0)
    manager.transitionTo(COMMITTING)
    manager.adopt({ producerId: '1000', producerEpoch: 1 })
    manager.transitionTo(READY)

    expect(manager.sequencer.entry(TOPIC, 0)).toBeNull()
    expect(manager.sequencer.entry(TOPIC, FLOOR)).toBeNull()
  })
})
