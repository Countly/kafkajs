const OffsetOperations = require('../../consumer/offsetManager/offsetOperations')
const { newLogger } = require('testHelpers')
const createEosManager = require('.')
const Generation = require('../generation')
const FencedRetry = require('../../retry/fenced')
const ProducerStateManager = require('../state')
const {
  KafkaJSApplicationRecoverableError,
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSDeliveryTimeout,
  KafkaJSError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSInvalidConfigurationError,
  KafkaJSInvariantViolation,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSProducerClosedError,
  KafkaJSSASLAuthenticationError,
  KafkaJSTransactionAbortableError,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
} = require('../../errors')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { createErrorFromCode } = require('../../protocol/error')
const { withCoordinatorLeases } = require('../../../testHelpers/coordinatorLeases')

describe('Producer > eosManager', () => {
  const topic = 'topic-name'
  const producerId = 1000
  const producerEpoch = 1
  const mockInitProducerIdResponse = {
    producerId,
    producerEpoch,
  }

  let cluster, broker

  beforeEach(() => {
    broker = {
      initProducerId: jest.fn().mockReturnValue(mockInitProducerIdResponse),
      addPartitionsToTxn: jest.fn(),
      endTxn: jest.fn(),
      addOffsetsToTxn: jest.fn(),
      txnOffsetCommit: jest.fn(),
    }
    cluster = withCoordinatorLeases({
      offsetOperations: () => new OffsetOperations(),
      markOffsetAsCommitted: jest.fn(),
      refreshMetadataIfNecessary: jest.fn(),
      topicId: jest.fn(),
      findGroupCoordinator: jest.fn().mockReturnValue(broker),
      findControllerBroker: jest.fn().mockReturnValue(broker),
      findConnectedBroker: jest.fn().mockReturnValue(broker),
    })
  })

  test('initializing the producer id and epoch', async () => {
    const eosManager = createEosManager({
      logger: newLogger(),
      cluster,
      transactionTimeout: 30000,
    })

    expect(eosManager.getProducerId()).toEqual(-1)
    expect(eosManager.getProducerEpoch()).toEqual(0)
    expect(eosManager.getSequence(topic, 1)).toEqual(0)
    expect(eosManager.isInitialized()).toEqual(false)

    await eosManager.initProducerId()

    expect(cluster.refreshMetadataIfNecessary).not.toHaveBeenCalled()
    expect(cluster.findControllerBroker).not.toHaveBeenCalled()
    expect(cluster.findConnectedBroker).toHaveBeenCalledTimes(1)
    expect(broker.initProducerId).toHaveBeenCalledWith({
      transactionalId: null,
      transactionTimeout: 30000,
      producerId: -1,
      producerEpoch: -1,
    })

    expect(eosManager.getProducerId()).toEqual(mockInitProducerIdResponse.producerId)
    expect(eosManager.getProducerEpoch()).toEqual(mockInitProducerIdResponse.producerEpoch)
    expect(eosManager.isInitialized()).toEqual(true)
  })

  test('InitProducerId carries 60000 ms when no transaction timeout is configured', async () => {
    const eosManager = createEosManager({ logger: newLogger(), cluster })

    await eosManager.initProducerId()

    expect(broker.initProducerId).toHaveBeenCalledWith({
      transactionalId: null,
      transactionTimeout: 60000,
      producerId: -1,
      producerEpoch: -1,
    })
  })

  test.each([
    ['PRODUCER_FENCED', 90],
    ['TRANSACTION_ABORTABLE', 120],
  ])(
    '%s from initProducerId has its classified outcome, with no retry loop',
    async (type, code) => {
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
      })

      broker.initProducerId.mockImplementation(() => {
        throw createErrorFromCode(code)
      })

      await expect(eosManager.initProducerId()).rejects.toMatchObject(
        code === 90
          ? {
              name: 'KafkaJSApplicationRecoverableError',
              category: 'applicationRecoverable',
              cause: { name: 'KafkaJSProtocolError', type, code, retriable: false },
            }
          : { name: 'KafkaJSProtocolError', type, code, retriable: false }
      )

      expect(broker.initProducerId).toHaveBeenCalledTimes(1)
    }
  )

  test.each([47, 90])(
    'code %s from the first initProducerId is handed to onFenced',
    async (code) => {
      const onFenced = jest.fn()
      const eosManager = createEosManager({ logger: newLogger(), cluster, onFenced })
      broker.initProducerId.mockRejectedValue(createErrorFromCode(code))

      const error = await eosManager.initProducerId().catch((failure) => failure)

      expect(error.name).toBe('KafkaJSApplicationRecoverableError')
      expect(onFenced).toHaveBeenCalledTimes(1)
      expect(onFenced.mock.calls[0][0]).toBe(error)
      expect(eosManager.stateManager.transaction.armedError()).toBe(error)
    }
  )

  test('only a fenced first initProducerId reaches onFenced', async () => {
    const onFenced = jest.fn()
    const eosManager = createEosManager({
      logger: newLogger(),
      cluster,
      transactional: true,
      transactionalId: 'fence-notice',
      retry: { retries: 0 },
      onFenced,
    })
    broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(120))
    await expect(eosManager.initProducerId()).rejects.toMatchObject({ code: 120 })
    await eosManager.initProducerId()
    await eosManager.beginTransaction()
    broker.initProducerId.mockRejectedValue(createErrorFromCode(47))
    await expect(eosManager.abort({ droppedSequences: true })).rejects.toMatchObject({
      name: 'KafkaJSApplicationRecoverableError',
    })
    expect(eosManager.stateManager.state()).toBe('FATAL_ERROR')
    expect(onFenced).not.toHaveBeenCalled()
  })

  test('getting & updating the sequence per topic-partition', async () => {
    const eosManager = createEosManager({ logger: newLogger(), cluster })

    expect(eosManager.getSequence(topic, 1)).toEqual(0)
    eosManager.updateSequence(topic, 1, 10) // No effect if we haven't initialized
    expect(eosManager.getSequence(topic, 1)).toEqual(0)

    await eosManager.initProducerId()

    expect(eosManager.getSequence(topic, 1)).toEqual(0)
    eosManager.updateSequence(topic, 1, 5)
    eosManager.updateSequence(topic, 1, 10)
    expect(eosManager.getSequence(topic, 1)).toEqual(15)

    expect(eosManager.getSequence(topic, 2)).toEqual(0) // Different partition
    expect(eosManager.getSequence('foobar', 1)).toEqual(0) // Different topic

    eosManager.updateSequence(topic, 3, Math.pow(2, 31) - 100)
    expect(eosManager.getSequence(topic, 3)).toEqual(Math.pow(2, 31) - 100) // Rotates once we reach 2 ^ 31 (max Int32)
    eosManager.updateSequence(topic, 3, 100)
    expect(eosManager.getSequence(topic, 3)).toEqual(0) // Rotates once we reach 2 ^ 31 (max Int32)

    await eosManager.initProducerId()
    expect(eosManager.getSequence(topic, 1)).toEqual(0) // Sequences reset by initProducerId
  })

  describe('if transactional=true', () => {
    let transactionalId

    beforeEach(() => {
      transactionalId = `transactional-id`
    })

    test('initializing the producer id and epoch with the transactional id', async () => {
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      expect(eosManager.getProducerId()).toEqual(-1)
      expect(eosManager.getProducerEpoch()).toEqual(0)
      expect(eosManager.getSequence(topic, 1)).toEqual(0)
      expect(eosManager.isInitialized()).toEqual(false)

      await eosManager.initProducerId()

      expect(cluster.refreshMetadataIfNecessary).not.toHaveBeenCalled()
      expect(cluster.findConnectedBroker).not.toHaveBeenCalled()
      expect(cluster.findGroupCoordinator).toHaveBeenCalledWith({
        groupId: transactionalId,
        coordinatorType: COORDINATOR_TYPES.TRANSACTION,
        fence: expect.any(Generation),
      })
      expect(broker.initProducerId).toHaveBeenCalledWith({
        transactionalId,
        transactionTimeout: 30000,
        producerId: -1,
        producerEpoch: -1,
      })

      expect(eosManager.getProducerId()).toEqual(mockInitProducerIdResponse.producerId)
      expect(eosManager.getProducerEpoch()).toEqual(mockInitProducerIdResponse.producerEpoch)
      expect(eosManager.isInitialized()).toEqual(true)
    })

    test('adding partitions to transaction', async () => {
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionalId,
        transactional: true,
      })
      await eosManager.initProducerId()
      await eosManager.beginTransaction()

      const topicData = [
        {
          topic: 'test-1',
          partitions: [{ partition: 1 }, { partition: 2 }],
        },
        {
          topic: 'test-2',
          partitions: [{ partition: 1 }],
        },
      ]

      cluster.findGroupCoordinator.mockClear()
      await eosManager.addPartitionsToTransaction(topicData)

      // The transaction coordinator lease still holds the binding InitProducerId found.
      expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
      expect(broker.addPartitionsToTxn).toHaveBeenCalledTimes(1)
      expect(broker.addPartitionsToTxn).toHaveBeenCalledWith({
        transactionalId,
        producerId,
        producerEpoch,
        topics: [
          {
            topic: 'test-1',
            partitions: [1, 2],
          },
          {
            topic: 'test-2',
            partitions: [1],
          },
        ],
      })

      broker.addPartitionsToTxn.mockClear()
      await eosManager.addPartitionsToTransaction(topicData)
      expect(broker.addPartitionsToTxn).toHaveBeenCalledTimes(0) // No call if nothing new

      broker.addPartitionsToTxn.mockClear()
      await eosManager.addPartitionsToTransaction([
        ...topicData,
        { topic: 'test-2', partitions: [{ partition: 2 }] },
        { topic: 'test-3', partitions: [{ partition: 1 }] },
      ])
      expect(broker.addPartitionsToTxn).toHaveBeenCalledTimes(1) // Called if some new
      expect(broker.addPartitionsToTxn).toHaveBeenCalledWith({
        transactionalId,
        producerId,
        producerEpoch,
        topics: [
          {
            topic: 'test-2',
            partitions: [2],
          },
          {
            topic: 'test-3',
            partitions: [1],
          },
        ],
      })
    })

    test('committing a transaction', async () => {
      const consumerGroupId = 'consumer-group-id'
      const topics = [{ topic: 'test-topic-1', partitions: [{ partition: 0 }] }]
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      await expect(eosManager.commit()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "commit" in state "UNINITIALIZED"'
        )
      )
      await eosManager.initProducerId()
      await expect(eosManager.commit()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "commit" in state "READY"'
        )
      )
      await eosManager.beginTransaction()

      cluster.findGroupCoordinator.mockClear()
      await eosManager.addPartitionsToTransaction(topics)
      await eosManager.commit()

      expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
      expect(broker.endTxn).toHaveBeenCalledWith({
        producerId,
        producerEpoch,
        transactionalId,
        transactionResult: true,
        transactionVersion: 1,
      })

      await eosManager.beginTransaction()

      cluster.findGroupCoordinator.mockClear()
      broker.endTxn.mockClear()

      await eosManager.sendOffsets({ consumerGroupId, topics })
      await eosManager.commit()

      expect(cluster.findGroupCoordinator.mock.calls).toEqual([
        [
          {
            groupId: consumerGroupId,
            coordinatorType: COORDINATOR_TYPES.GROUP,
            fence: expect.any(Generation),
          },
        ],
      ])
      expect(broker.endTxn).toHaveBeenCalledWith({
        producerId,
        producerEpoch,
        transactionalId,
        transactionResult: true,
        transactionVersion: 1,
      })
    })

    test('aborting a transaction', async () => {
      const consumerGroupId = 'consumer-group-id'
      const topics = [{ topic: 'test-topic-1', partitions: [{ partition: 0 }] }]
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      await expect(eosManager.abort()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "abort" in state "UNINITIALIZED"'
        )
      )
      await eosManager.initProducerId()
      await expect(eosManager.abort()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "abort" in state "READY"'
        )
      )
      await eosManager.beginTransaction()

      cluster.findGroupCoordinator.mockClear()
      await eosManager.addPartitionsToTransaction(topics)
      await eosManager.abort()

      expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
      expect(broker.endTxn).toHaveBeenCalledWith({
        producerId,
        producerEpoch,
        transactionalId,
        transactionResult: false,
        transactionVersion: 1,
      })

      await eosManager.beginTransaction()

      cluster.findGroupCoordinator.mockClear()
      broker.endTxn.mockClear()

      await eosManager.sendOffsets({ consumerGroupId, topics })
      await eosManager.abort()

      expect(cluster.findGroupCoordinator.mock.calls).toEqual([
        [
          {
            groupId: consumerGroupId,
            coordinatorType: COORDINATOR_TYPES.GROUP,
            fence: expect.any(Generation),
          },
        ],
      ])
      expect(broker.endTxn).toHaveBeenCalledWith({
        producerId,
        producerEpoch,
        transactionalId,
        transactionResult: false,
        transactionVersion: 1,
      })
    })

    test('sending offsets', async () => {
      const consumerGroupId = 'consumer-group-id'
      const topics = [{ topic: 'test-topic-1', partitions: [{ partition: 0 }] }]
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      await expect(eosManager.sendOffsets()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "sendOffsets" in state "UNINITIALIZED"'
        )
      )
      await eosManager.initProducerId()
      await expect(eosManager.sendOffsets()).rejects.toEqual(
        new KafkaJSNonRetriableError(
          'Transaction state exception: Cannot call "sendOffsets" in state "READY"'
        )
      )
      await eosManager.beginTransaction()

      cluster.findGroupCoordinator.mockClear()

      await eosManager.sendOffsets({ consumerGroupId, topics })

      expect(cluster.findGroupCoordinator).toHaveBeenCalledWith({
        groupId: consumerGroupId,
        coordinatorType: COORDINATOR_TYPES.GROUP,
        fence: expect.any(Generation),
      })
      expect(broker.addOffsetsToTxn).toHaveBeenCalledWith({
        producerId,
        producerEpoch,
        transactionalId,
        groupId: consumerGroupId,
      })
      expect(broker.txnOffsetCommit).toHaveBeenCalledWith({
        transactionalId,
        producerId,
        producerEpoch,
        groupId: consumerGroupId,
        topics,
        generationId: -1,
        memberId: '',
        groupInstanceId: null,
        transactionVersion: 1,
        guard: expect.any(Function),
      })
    })

    describe('retrying addOffsetsToTxn on CONCURRENT_TRANSACTIONS', () => {
      test('code 51 is retried against a freshly looked-up transaction coordinator', async () => {
        const consumerGroupId = 'consumer-group-id'
        const topics = [{ topic: 'test-topic-1', partitions: [{ partition: 0 }] }]
        const eosManager = createEosManager({
          logger: newLogger(),
          cluster,
          transactionTimeout: 30000,
          transactional: true,
          transactionalId,
        })
        await eosManager.initProducerId()
        await eosManager.beginTransaction()

        let attempt = 0
        broker.addOffsetsToTxn.mockImplementation(() => {
          attempt += 1
          if (attempt === 1) throw createErrorFromCode(51)
        })

        await expect(eosManager.sendOffsets({ consumerGroupId, topics })).resolves.not.toThrow()

        expect(broker.addOffsetsToTxn).toHaveBeenCalledTimes(2)
        expect(broker.txnOffsetCommit).toHaveBeenCalled()
      })
    })

    describe('recovering from coordinator errors on txnOffsetCommit', () => {
      let consumerGroupId, topics

      beforeEach(() => {
        consumerGroupId = 'consumer-group-id'
        topics = [{ topic: 'test-topic-1', partitions: [{ partition: 0 }] }]
      })

      // sendOffsets also looks up the *transaction* coordinator (for addOffsetsToTxn), so count
      // only the group-coordinator lookups used for txnOffsetCommit.
      const groupCoordinatorLookups = () =>
        cluster.findGroupCoordinator.mock.calls.filter(
          ([{ coordinatorType }]) => coordinatorType === COORDINATOR_TYPES.GROUP
        ).length

      test('code 14 (coordinator loading) is retried against the same coordinator', async () => {
        const eosManager = createEosManager({
          logger: newLogger(),
          cluster,
          transactionTimeout: 30000,
          transactional: true,
          transactionalId,
        })
        await eosManager.initProducerId()
        await eosManager.beginTransaction()

        let attempt = 0
        broker.txnOffsetCommit.mockImplementation(() => {
          attempt += 1
          if (attempt === 1) throw createErrorFromCode(14)
        })

        cluster.findGroupCoordinator.mockClear()

        await expect(eosManager.sendOffsets({ consumerGroupId, topics })).resolves.not.toThrow()

        expect(broker.txnOffsetCommit).toHaveBeenCalledTimes(2)
        // Only the initial lookup from sendOffsets itself -- no extra re-discovery on retry.
        expect(groupCoordinatorLookups()).toBe(1)
      })

      test.each([[15], [16]])(
        'code %i refreshes the group coordinator before retrying',
        async (code) => {
          const eosManager = createEosManager({
            logger: newLogger(),
            cluster,
            transactionTimeout: 30000,
            transactional: true,
            transactionalId,
          })
          await eosManager.initProducerId()
          await eosManager.beginTransaction()

          let attempt = 0
          broker.txnOffsetCommit.mockImplementation(() => {
            attempt += 1
            if (attempt === 1) throw createErrorFromCode(code)
          })

          cluster.findGroupCoordinator.mockClear()

          await expect(eosManager.sendOffsets({ consumerGroupId, topics })).resolves.not.toThrow()

          expect(broker.txnOffsetCommit).toHaveBeenCalledTimes(2)
          // Initial lookup from sendOffsets itself, plus one re-discovery after the error.
          expect(groupCoordinatorLookups()).toBe(2)
          expect(cluster.findGroupCoordinator).toHaveBeenLastCalledWith({
            groupId: consumerGroupId,
            coordinatorType: COORDINATOR_TYPES.GROUP,
            fence: expect.any(Generation),
          })
        }
      )
    })

    test('aborting transaction when no operation have been made should not send EndTxn', async () => {
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      await eosManager.initProducerId()
      await eosManager.beginTransaction()

      await expect(eosManager.abort()).resolves.not.toThrow()
      expect(eosManager.isInTransaction()).toEqual(false)
      expect(broker.endTxn).not.toHaveBeenCalled()
    })

    test('commiting transaction when no operation have been made should not send EndTxn', async () => {
      const eosManager = createEosManager({
        logger: newLogger(),
        cluster,
        transactionTimeout: 30000,
        transactional: true,
        transactionalId,
      })

      await eosManager.initProducerId()
      await eosManager.beginTransaction()

      await expect(eosManager.commit()).resolves.not.toThrow()
      expect(eosManager.isInTransaction()).toEqual(false)
      expect(broker.endTxn).not.toHaveBeenCalled()
    })
  })

  describe('if transactional=false', () => {
    let eosManager

    beforeEach(async () => {
      eosManager = createEosManager({ logger: newLogger(), cluster })
      await eosManager.initProducerId()
    })

    function testTransactionalGuardAsync(method) {
      test(`${method} throws`, async () => {
        const eosManager = createEosManager({ logger: newLogger(), cluster })

        await expect(eosManager[method]()).rejects.toEqual(
          new KafkaJSNonRetriableError(
            `Transaction state exception: Cannot call "${method}" in state "UNINITIALIZED"`
          )
        )
      })
    }

    test(`beginTransaction rejects`, async () => {
      await expect(eosManager.beginTransaction()).rejects.toThrow(
        new KafkaJSNonRetriableError('Method unavailable if non-transactional')
      )
    })

    testTransactionalGuardAsync('addPartitionsToTransaction')
    testTransactionalGuardAsync('sendOffsets')
    testTransactionalGuardAsync('commit')
    testTransactionalGuardAsync('abort')
  })

  describe('over the producer state manager', () => {
    const transactionalId = 'transactional-id'
    const create = (options = {}) =>
      createEosManager({ logger: newLogger(), cluster, transactionTimeout: 30000, ...options })
    const transactionalManager = () => create({ transactional: true, transactionalId })

    test('exposes the manager it delegates to, read-only', () => {
      const eosManager = create()

      expect(eosManager.stateManager).toBeInstanceOf(ProducerStateManager)
      expect(Object.getOwnPropertyDescriptor(eosManager, 'stateManager').set).toBeUndefined()
    })

    test.each([
      ['getSequence', [topic, 1], 'nextSequence'],
      ['updateSequence', [topic, 1, 5], 'advance'],
    ])('%s forwards to the manager once, with the same arguments', async (method, args, member) => {
      const eosManager = create()
      await eosManager.initProducerId()
      const spy = jest.spyOn(eosManager.stateManager, member)

      eosManager[method](...args)

      expect(spy).toHaveBeenCalledTimes(1)
      expect(spy).toHaveBeenCalledWith(...args)
    })

    test('initProducerId, isInitialized, getProducerId and getProducerEpoch read the manager', async () => {
      const eosManager = create()
      const { stateManager } = eosManager
      const initialize = jest.spyOn(stateManager, 'initialize')
      const isInitialized = jest.spyOn(stateManager, 'isInitialized')
      const id = jest.spyOn(stateManager, 'producerId', 'get')
      const epoch = jest.spyOn(stateManager, 'producerEpoch', 'get')

      await eosManager.initProducerId()
      expect(initialize).toHaveBeenCalledTimes(1)
      expect(initialize).toHaveBeenCalledWith()
      initialize.mockClear()
      id.mockClear()
      epoch.mockClear()

      expect(eosManager.isInitialized()).toBe(true)
      expect(eosManager.getProducerId()).toEqual(producerId)
      expect(eosManager.getProducerEpoch()).toEqual(producerEpoch)
      expect(isInitialized).toHaveBeenCalled()
      expect(id).toHaveBeenCalledTimes(1)
      expect(epoch).toHaveBeenCalledTimes(1)
      expect(initialize).not.toHaveBeenCalled()
    })

    test('beginTransaction, commit, abort and isInTransaction move and read the manager state', async () => {
      const eosManager = transactionalManager()
      const transitions = jest.spyOn(eosManager.stateManager, 'transitionTo')
      await eosManager.initProducerId()

      await eosManager.beginTransaction()
      expect(eosManager.isInTransaction()).toBe(true)
      await eosManager.commit()
      await eosManager.beginTransaction()
      await eosManager.abort()

      expect(transitions.mock.calls.map(([state]) => state)).toEqual([
        'READY',
        'IN_TRANSACTION',
        'COMMITTING',
        'READY',
        'IN_TRANSACTION',
        'ABORTING',
        'READY',
      ])
      expect(eosManager.isInTransaction()).toBe(false)
    })

    test('addPartitionsToTransaction registers each partition with the manager once', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      await eosManager.beginTransaction()
      const register = jest.spyOn(eosManager.stateManager, 'addPartitionToTransaction')

      await eosManager.addPartitionsToTransaction([
        { topic: 'test-1', partitions: [{ partition: 1 }, { partition: 2 }] },
      ])

      expect(register.mock.calls).toEqual([
        ['test-1', 1],
        ['test-1', 2],
      ])
    })

    test('sendOffsets marks the offsets as part of the transaction on the manager', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      await eosManager.beginTransaction()
      const mark = jest.spyOn(eosManager.stateManager, 'markOffsetsAdded')

      await eosManager.sendOffsets({
        consumerGroupId: 'consumer-group-id',
        topics: [{ topic: 'test-topic-1', partitions: [{ partition: 0, offset: '1' }] }],
      })

      expect(mark).toHaveBeenCalledTimes(1)
      expect(eosManager.stateManager.transactionStarted()).toBe(true)
    })

    test('a producer id another call acquired during the retry backoff is kept, not replaced', async () => {
      const eosManager = transactionalManager()
      let requests = 0
      broker.initProducerId.mockImplementation(async () => {
        requests += 1
        if (requests === 1) {
          throw createErrorFromCode(51)
        }
        return { producerId: String(requests * 1000), producerEpoch: 0 }
      })

      await Promise.all([eosManager.initProducerId(), eosManager.initProducerId()])

      expect(broker.initProducerId).toHaveBeenCalledTimes(2)
      expect(eosManager.getProducerId()).toEqual('2000')
    })

    test('initProducerId on an initialized producer still acquires a new producer id after a retry', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(51))
      broker.initProducerId.mockResolvedValueOnce({ producerId: '2000', producerEpoch: 0 })

      await eosManager.initProducerId()

      expect(broker.initProducerId).toHaveBeenCalledTimes(3)
      expect(eosManager.getProducerId()).toEqual('2000')
    })

    test('beginTransaction outside READY is refused before the coordinator lookup', async () => {
      const eosManager = transactionalManager()

      await expect(eosManager.beginTransaction()).rejects.toThrow(
        'Transaction state exception: Cannot call "beginTransaction" in state "UNINITIALIZED"'
      )
      expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
    })

    test('initProducerId inside a transaction is refused before any request', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      await eosManager.beginTransaction()

      await expect(eosManager.initProducerId()).rejects.toThrow(
        'Transaction state exception: Cannot call "initProducerId" in state "IN_TRANSACTION"'
      )
      expect(broker.initProducerId).toHaveBeenCalledTimes(1)
      expect(eosManager.isInTransaction()).toBe(true)
    })

    test('commit() waits for an AddPartitionsToTxn still in flight before deciding whether to send EndTxn', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      await eosManager.beginTransaction()
      let added
      broker.addPartitionsToTxn.mockImplementation(
        () =>
          new Promise((resolve) => {
            added = resolve
          })
      )

      const adding = eosManager.addPartitionsToTransaction([
        { topic: 'test-1', partitions: [{ partition: 1 }] },
      ])
      const committing = eosManager.commit()
      await new Promise((resolve) => setImmediate(resolve))
      added({})
      await Promise.all([adding, committing])

      expect(broker.endTxn).toHaveBeenCalledWith(
        expect.objectContaining({ transactionResult: true })
      )
    })

    test('an AddPartitionsToTxn that fails while commit() waits for it makes commit() reject with the armed error', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      await eosManager.beginTransaction()
      broker.addPartitionsToTxn.mockRejectedValue(createErrorFromCode(120))

      const adding = eosManager
        .addPartitionsToTransaction([{ topic: 'test-1', partitions: [{ partition: 1 }] }])
        .catch((e) => e)
      const error = await eosManager.commit().catch((e) => e)

      expect(await adding).toMatchObject({ code: 120 })
      expect(error).toBe(eosManager.stateManager.transaction.armedError())
      expect(broker.endTxn).not.toHaveBeenCalled()
    })

    test.each([
      ['TRANSACTIONAL_ID_AUTHORIZATION_FAILED', 'none: the producer is fatal', 53, 0],
      ['GROUP_AUTHORIZATION_FAILED', 'one, since the AddOffsetsToTxn was sent', 30, 1],
    ])(
      'an AddOffsetsToTxn refused with %s leaves the transaction unconfirmed and sends no TxnOffsetCommit; the EndTxn abort() sends: %s',
      async (_, __, code, endTxns) => {
        broker.negotiatedVersion = jest.fn(() => 5)
        broker.initProducerId.mockImplementation(
          async ({ producerId: id, producerEpoch: epoch }) =>
            id === -1 ? mockInitProducerIdResponse : { producerId: id, producerEpoch: epoch + 1 }
        )
        broker.addOffsetsToTxn.mockRejectedValue(createErrorFromCode(code))
        const eosManager = transactionalManager()
        await eosManager.initProducerId()
        await eosManager.beginTransaction()

        await expect(
          eosManager.sendOffsets({
            consumerGroupId: 'consumer-group-id',
            topics: [{ topic: 'test-topic-1', partitions: [{ partition: 0, offset: '1' }] }],
          })
        ).rejects.toThrow()
        expect(eosManager.stateManager.transactionStarted()).toBe(false)
        await eosManager.abort().catch(() => {})

        expect(broker.txnOffsetCommit).not.toHaveBeenCalled()
        expect(broker.endTxn).toHaveBeenCalledTimes(endTxns)
      }
    )

    test('isTransactional and getTransactionalId answer from the options it was built with', () => {
      expect(transactionalManager().isTransactional()).toBe(true)
      expect(transactionalManager().getTransactionalId()).toEqual(transactionalId)
      expect(create().isTransactional()).toBeFalsy()
    })

    test('a partition that joined one transaction joins the next one again', async () => {
      const eosManager = transactionalManager()
      await eosManager.initProducerId()
      const topicData = [{ topic: 'test-1', partitions: [{ partition: 1 }] }]

      await eosManager.beginTransaction()
      await eosManager.addPartitionsToTransaction(topicData)
      await eosManager.commit()
      await eosManager.beginTransaction()
      await eosManager.addPartitionsToTransaction(topicData)

      expect(broker.addPartitionsToTxn).toHaveBeenCalledTimes(2)
    })

    test('CLUSTER_AUTHORIZATION_FAILED from InitProducerId is a configuration error naming both remedies, not retried', async () => {
      const eosManager = create()
      broker.initProducerId.mockImplementation(() => {
        throw createErrorFromCode(31)
      })

      const initialized = eosManager.initProducerId()

      await expect(initialized).rejects.toThrow(KafkaJSInvalidConfigurationError)
      await expect(initialized).rejects.toThrow(/IDEMPOTENT_WRITE.*idempotent: false/)
      expect(broker.initProducerId).toHaveBeenCalledTimes(1)
      expect(eosManager.isInitialized()).toBe(false)
    })

    describe('a sequence left unresolved, or a batch still in flight, at the end of a transaction', () => {
      const LEADERS = { [topic]: { 1: [0] } }
      const REQUEST_TIMED_OUT = 7

      /** A transaction (version 1) holding partition 0 of `topic`, whose one batch was sent once. */
      const sentOnce = async () => {
        broker.negotiatedVersion = jest.fn(() => 5)
        broker.initProducerId.mockImplementation(
          async ({ producerId: id, producerEpoch: epoch }) =>
            id === -1 ? mockInitProducerIdResponse : { producerId: id, producerEpoch: epoch + 1 }
        )
        const eosManager = create({ transactional: true, transactionalId, retry: { retries: 1 } })
        await eosManager.initProducerId()
        await eosManager.beginTransaction()
        await eosManager.addPartitionsToTransaction([{ topic, partitions: [{ partition: 0 }] }])
        const { stateManager } = eosManager
        const batch = {
          topic,
          partition: 0,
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
        stateManager.enqueue([batch])
        expect(stateManager.drain({ nodeId: 1 }, LEADERS)).toEqual([batch])
        broker.initProducerId.mockClear()
        return { eosManager, stateManager, batch }
      }

      /** The same, the batch re-sent until its retries ran out: its sequence is unresolved, nothing armed. */
      const unresolved = async () => {
        const sent = await sentOnce()
        const { stateManager, batch } = sent
        expect(stateManager.fail(batch, createErrorFromCode(REQUEST_TIMED_OUT))).toEqual(
          'RETRY_IN_ORDER'
        )
        stateManager.sequencer.requeue(batch, 0)
        expect(stateManager.drain({ nodeId: 1 }, LEADERS)).toEqual([batch])
        expect(stateManager.fail(batch, createErrorFromCode(REQUEST_TIMED_OUT))).toEqual(
          'FAIL_BATCH'
        )
        expect(stateManager.state()).toEqual('IN_TRANSACTION')
        return sent
      }

      test('commit() checks for it before EndTxn: it rejects, the transaction can only be aborted', async () => {
        const { eosManager } = await unresolved()

        const error = await eosManager.commit().catch((e) => e)

        expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
        expect(error.message).toMatch(/hasn't received acknowledgment/)
        expect(eosManager.stateManager.state()).toEqual('ABORTABLE_ERROR')
        expect(broker.endTxn).not.toHaveBeenCalled()
      })

      test('abort() checks for it before deciding on the epoch: under transaction version 1 it bumps', async () => {
        const { eosManager } = await unresolved()

        await eosManager.abort()

        expect(broker.endTxn).toHaveBeenCalledWith(
          expect.objectContaining({ transactionResult: false, transactionVersion: 1 })
        )
        expect(broker.initProducerId).toHaveBeenCalledTimes(1)
        expect(broker.initProducerId).toHaveBeenCalledWith(
          expect.objectContaining({ producerId, producerEpoch })
        )
        expect(eosManager.getProducerEpoch()).toEqual(producerEpoch + 1)
      })

      test.each(['commit', 'abort'])(
        '%s() sends no EndTxn while a batch is in flight, and the producer is unusable',
        async (end) => {
          const { eosManager } = await sentOnce()

          const error = await eosManager[end]().catch((e) => e)

          expect(error).toBeInstanceOf(KafkaJSApplicationRecoverableError)
          expect(error.cause).toBeInstanceOf(KafkaJSInvariantViolation)
          expect(broker.endTxn).not.toHaveBeenCalled()
        }
      )
    })

    describe('an abort that ends ABORTABLE_ERROR', () => {
      /** A transaction holding a partition, armed abortable by TRANSACTION_ABORTABLE. */
      const armed = async () => {
        broker.negotiatedVersion = jest.fn(() => 5)
        broker.initProducerId.mockImplementation(
          async ({ producerId: id, producerEpoch: epoch }) =>
            id === -1 ? mockInitProducerIdResponse : { producerId: id, producerEpoch: epoch + 1 }
        )
        const eosManager = transactionalManager()
        await eosManager.initProducerId()
        await eosManager.beginTransaction()
        await eosManager.addPartitionsToTransaction([{ topic, partitions: [{ partition: 0 }] }])
        const error = createErrorFromCode(120)
        eosManager.stateManager.classify(error, 'txn')
        eosManager.stateManager.arm(error)
        expect(eosManager.stateManager.state()).toEqual('ABORTABLE_ERROR')
        broker.initProducerId.mockClear()
        return eosManager
      }

      test('sends the EndTxn abort and then bumps the epoch with the current producer id', async () => {
        const eosManager = await armed()

        await eosManager.abort()

        expect(broker.endTxn).toHaveBeenCalledWith({
          producerId,
          producerEpoch,
          transactionalId,
          transactionResult: false,
          transactionVersion: 1,
        })
        expect(broker.initProducerId).toHaveBeenCalledTimes(1)
        expect(broker.initProducerId).toHaveBeenCalledWith({
          transactionalId,
          transactionTimeout: 30000,
          producerId,
          producerEpoch,
        })
        expect(eosManager.getProducerEpoch()).toEqual(producerEpoch + 1)
        expect(eosManager.stateManager.state()).toEqual('READY')
      })

      test('retries the bump while the coordinator still answers CONCURRENT_TRANSACTIONS', async () => {
        const eosManager = await armed()
        broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(51))

        await eosManager.abort()

        expect(broker.initProducerId).toHaveBeenCalledTimes(2)
        expect(eosManager.getProducerEpoch()).toEqual(producerEpoch + 1)
      })

      test('an ordinary abort bumps nothing', async () => {
        const eosManager = transactionalManager()
        await eosManager.initProducerId()
        await eosManager.beginTransaction()
        await eosManager.addPartitionsToTransaction([{ topic, partitions: [{ partition: 0 }] }])
        broker.initProducerId.mockClear()

        await eosManager.abort()

        expect(broker.endTxn).toHaveBeenCalledTimes(1)
        expect(broker.initProducerId).not.toHaveBeenCalled()
      })
    })

    describe('the retry option on a cluster that has none', () => {
      const concurrent = () => createErrorFromCode(51)

      test('bounds the InitProducerId retries on CONCURRENT_TRANSACTIONS', async () => {
        let attempts = 0
        broker.initProducerId.mockImplementation(async () => {
          attempts += 1
          // Answers beyond the budget only so a retrier that ignores it fails fast, not by timeout
          if (attempts > 3) return mockInitProducerIdResponse
          throw concurrent()
        })
        const eosManager = create({
          transactional: true,
          transactionalId,
          retry: { retries: 1, initialRetryTime: 1 },
        })

        await expect(eosManager.initProducerId()).rejects.toBeInstanceOf(
          KafkaJSNumberOfRetriesExceeded
        )

        expect(broker.initProducerId).toHaveBeenCalledTimes(2)
      })

      test('outlasts the default budget when the option is larger', async () => {
        let attempts = 0
        // 17 refusals: past the default budget of a run (5 retries) and of a test run (15)
        broker.initProducerId.mockImplementation(async () => {
          attempts += 1
          if (attempts <= 17) throw concurrent()
          return mockInitProducerIdResponse
        })
        const eosManager = create({
          transactional: true,
          transactionalId,
          retry: { retries: 20, initialRetryTime: 1, maxRetryTime: 1 },
        })

        await eosManager.initProducerId()

        expect(broker.initProducerId).toHaveBeenCalledTimes(18)
        expect(eosManager.getProducerId()).toEqual(producerId)
      })

      test('bounds the InitProducerId retries by maxTotalTime', async () => {
        let attempts = 0
        broker.initProducerId.mockImplementation(async () => {
          attempts += 1
          // Answers beyond the deadline only so a retrier that ignores it fails fast
          if (attempts > 3) return mockInitProducerIdResponse
          throw concurrent()
        })
        // The first wait (about 100 ms) would end past the 50 ms deadline
        const eosManager = create({
          transactional: true,
          transactionalId,
          retry: { retries: 20, initialRetryTime: 100, maxTotalTime: 50 },
        })

        await expect(eosManager.initProducerId()).rejects.toBeInstanceOf(KafkaJSDeliveryTimeout)

        expect(broker.initProducerId).toHaveBeenCalledTimes(1)
      })

      test('outlasts the default budget on AddOffsetsToTxn when the option is larger', async () => {
        const eosManager = create({
          transactional: true,
          transactionalId,
          retry: { retries: 20, initialRetryTime: 1, maxRetryTime: 1 },
        })
        await eosManager.initProducerId()
        await eosManager.beginTransaction()
        let attempts = 0
        broker.addOffsetsToTxn.mockImplementation(async () => {
          attempts += 1
          if (attempts <= 17) throw concurrent()
        })

        await eosManager.sendOffsets({
          consumerGroupId: 'consumer-group-id',
          topics: [{ topic, partitions: [{ partition: 0, offset: '0' }] }],
        })

        expect(broker.addOffsetsToTxn).toHaveBeenCalledTimes(18)
        expect(broker.txnOffsetCommit).toHaveBeenCalledTimes(1)
      })
    })
  })
})

describe('Epoch bump failure at transaction boundaries', () => {
  const { createFakeCluster } = require('../__tests__/fixtures/fakeCluster')
  /** Builds a manager that can bump its identity. @returns {Promise<object>} manager and broker @throws {Error} on initialization. */
  const fixture = async () => {
    const cluster = createFakeCluster()
    const broker = cluster.broker
    broker.negotiatedVersion = () => 5
    broker.initProducerId.mockImplementation(async ({ producerEpoch }) => ({
      producerId: '1000',
      producerEpoch: producerEpoch + 1,
    }))
    const manager = createEosManager({
      cluster,
      logger: newLogger(),
      transactional: true,
      transactionalId: 'bump',
      retry: { retries: 0 },
    })
    await manager.initProducerId()
    await manager.beginTransaction()
    return { manager, broker }
  }
  test('abort resolves a nonfatal bump failure and the next begin retries the owed bump', async () => {
    const { manager, broker } = await fixture()
    const failure = createErrorFromCode(7)
    broker.initProducerId.mockRejectedValueOnce(failure)
    await expect(manager.abort({ droppedSequences: true })).resolves.toBeUndefined()
    expect(manager.stateManager.state()).toBe('READY')
    expect(broker.initProducerId).toHaveBeenCalledTimes(2)
    await manager.beginTransaction()
    expect(broker.initProducerId).toHaveBeenCalledTimes(3)
    expect(manager.getProducerEpoch()).toBe(1)
    await manager.abort()
  })
  test('begin reports the same nonfatal failure and keeps the bump owed', async () => {
    const { manager, broker } = await fixture()
    const failure = createErrorFromCode(7)
    broker.initProducerId.mockRejectedValue(failure)
    await manager.abort({ droppedSequences: true })
    await expect(manager.beginTransaction()).rejects.toMatchObject({ code: 7 })
    expect(manager.stateManager.state()).toBe('READY')
    broker.initProducerId.mockImplementation(async () => ({ producerId: '1000', producerEpoch: 1 }))
    await manager.beginTransaction()
    expect(manager.getProducerEpoch()).toBe(1)
    await manager.abort()
  })
  test('a direct InitProducerId refusal with code 53 keeps the epoch bump owed', async () => {
    const { manager, broker } = await fixture()
    const refusal = createErrorFromCode(53)
    broker.initProducerId.mockRejectedValueOnce(refusal).mockRejectedValueOnce(refusal)

    await expect(manager.abort({ droppedSequences: true })).resolves.toBeUndefined()
    await expect(manager.beginTransaction()).rejects.toMatchObject({
      name: 'KafkaJSTransactionAbortableError',
      cause: refusal,
    })
    expect(manager.stateManager.state()).toBe('READY')
    expect(manager.getProducerEpoch()).toBe(0)
    expect(broker.initProducerId).toHaveBeenCalledTimes(3)

    await manager.beginTransaction()
    expect(manager.getProducerEpoch()).toBe(1)
    expect(broker.initProducerId).toHaveBeenCalledTimes(4)
    await manager.abort()
  })

  test.each(['abort', 'begin'])('a fatal bump failure rejects at %s', async (boundary) => {
    const { manager, broker } = await fixture()
    if (boundary === 'begin') {
      broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(7))
      await manager.abort({ droppedSequences: true })
    }
    broker.initProducerId.mockRejectedValue(createErrorFromCode(47))
    await expect(
      boundary === 'abort' ? manager.abort({ droppedSequences: true }) : manager.beginTransaction()
    ).rejects.toMatchObject({
      name: boundary === 'abort' ? 'KafkaJSApplicationRecoverableError' : 'KafkaJSProtocolError',
      category: 'applicationRecoverable',
    })
    expect(manager.stateManager.state()).toBe('FATAL_ERROR')
    await expect(manager.beginTransaction()).rejects.toMatchObject({
      name: 'KafkaJSApplicationRecoverableError',
    })
  })
})

describe('Sequence state reclaim at a transaction-version-1 begin', () => {
  const { createFakeCluster } = require('../__tests__/fixtures/fakeCluster')
  const FLOOR = 10000
  const IDLE = 300000
  const TOPIC = 'topic-a'
  const REQUEST_TIMED_OUT = 7
  const PRODUCER_FENCED = 90

  /**
   * A transactional producer in READY under transaction version 1, on a clock at 0, whose
   * sequencer holds `entries` partition entries made at 0 and never used since. Its coordinator
   * keeps the epoch as Kafka's `TransactionMetadata` does: an InitProducerId with the current
   * epoch bumps it, one with the epoch that bump replaced is a retry answered with the current
   * epoch, any other is fenced; an AddPartitionsToTxn under any epoch but the current one is
   * fenced.
   * @param {number} entries
   * @returns {Promise<object>} manager, broker, clock and the coordinator's `bump`
   */
  const fixture = async (entries) => {
    const clock = { time: 0 }
    const cluster = createFakeCluster()
    const broker = cluster.broker
    broker.negotiatedVersion = () => 5
    const coordinator = { epoch: -1, replaced: null }
    const bump = async ({ producerEpoch }) => {
      if (producerEpoch === coordinator.replaced) {
        return { producerId: '1000', producerEpoch: coordinator.epoch }
      }
      if (producerEpoch !== coordinator.epoch) {
        throw createErrorFromCode(PRODUCER_FENCED)
      }
      coordinator.replaced = coordinator.epoch
      coordinator.epoch += 1
      return { producerId: '1000', producerEpoch: coordinator.epoch }
    }
    broker.initProducerId.mockImplementation(bump)
    broker.addPartitionsToTxn.mockImplementation(async ({ producerEpoch }) => {
      if (producerEpoch !== coordinator.epoch) {
        throw createErrorFromCode(PRODUCER_FENCED)
      }
      return {}
    })
    const manager = createEosManager({
      cluster,
      logger: newLogger(),
      transactional: true,
      transactionalId: 'reclaim',
      retry: { retries: 0 },
      now: () => clock.time,
    })
    await manager.initProducerId()
    for (let partition = 0; partition < entries; partition += 1) {
      manager.stateManager.advance(TOPIC, partition, 1)
    }
    broker.initProducerId.mockClear()
    return { manager, broker, clock, bump }
  }

  test('a producer holding more than 10000 partition entries re-initializes before its next transaction only once some were idle for more than 300 s', async () => {
    const { manager, broker, clock } = await fixture(FLOOR)
    await manager.beginTransaction()
    manager.stateManager.advance(TOPIC, FLOOR, 1)
    await manager.abort()
    await manager.beginTransaction()
    await manager.abort()
    expect(broker.initProducerId).not.toHaveBeenCalled()

    clock.time = IDLE + 1
    await manager.beginTransaction()

    expect(broker.initProducerId).toHaveBeenCalledTimes(1)
    expect(manager.getProducerEpoch()).toBe(1)
    expect(manager.stateManager.sequencer.entry(TOPIC, 0)).toBeNull()
    expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
    await manager.abort()
  })

  test('a failed reclaim re-initialization rejects the begin, leaves the producer READY, and stays owed until one succeeds', async () => {
    const { manager, broker, clock } = await fixture(FLOOR + 1)
    clock.time = IDLE + 1
    broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(REQUEST_TIMED_OUT))

    await expect(manager.beginTransaction()).rejects.toMatchObject({ code: REQUEST_TIMED_OUT })

    expect(manager.stateManager.state()).toBe('READY')
    expect(manager.getProducerEpoch()).toBe(0)
    expect(manager.stateManager.sequencer.entry(TOPIC, 0)).not.toBeNull()
    expect(manager.stateManager.reclaimDue()).toBe(false)
    await manager.beginTransaction()
    expect(broker.initProducerId).toHaveBeenCalledTimes(2)
    expect(manager.getProducerEpoch()).toBe(1)
    expect(manager.stateManager.sequencer.entry(TOPIC, 0)).toBeNull()
    await manager.abort()
  })

  test('a reclaim re-initialization whose answer was lost after the coordinator bumped is repeated at the next begin, which takes the bumped epoch and is not fenced', async () => {
    const { manager, broker, clock, bump } = await fixture(FLOOR + 1)
    clock.time = IDLE + 1
    broker.initProducerId.mockImplementationOnce(async (request) => {
      await bump(request)
      throw createErrorFromCode(REQUEST_TIMED_OUT)
    })

    await expect(manager.beginTransaction()).rejects.toMatchObject({ code: REQUEST_TIMED_OUT })
    expect(manager.getProducerEpoch()).toBe(0)

    await manager.beginTransaction()
    await manager.addPartitionsToTransaction([{ topic: TOPIC, partitions: [{ partition: 0 }] }])

    const sentEpochs = broker.initProducerId.mock.calls.map(([request]) => request.producerEpoch)
    expect(sentEpochs).toEqual([0, 0])
    expect(manager.getProducerEpoch()).toBe(1)
    expect(broker.addPartitionsToTxn).toHaveBeenCalledWith(
      expect.objectContaining({ producerEpoch: 1 })
    )
    expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
    await manager.abort()
  })

  test('a fatal answer to the reclaim re-initialization rejects the begin and leaves the producer fatal', async () => {
    const { manager, broker, clock } = await fixture(FLOOR + 1)
    clock.time = IDLE + 1
    broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(47))

    await expect(manager.beginTransaction()).rejects.toMatchObject({
      category: 'applicationRecoverable',
    })

    expect(manager.stateManager.state()).toBe('FATAL_ERROR')
  })
})

describe('Initialization whose lifecycle closes after its retry succeeds', () => {
  const { createFakeCluster } = require('../__tests__/fixtures/fakeCluster')

  test('rejects with the fatal error and is not made ready', async () => {
    const generation = new Generation()
    const manager = createEosManager({
      cluster: createFakeCluster(),
      logger: newLogger(),
      getGeneration: () => generation,
    })
    const fatal = new KafkaJSApplicationRecoverableError('boundary fence', {
      cause: createErrorFromCode(47),
    })
    const finish = FencedRetry.prototype.finish
    const spy = jest
      .spyOn(FencedRetry.prototype, 'finish')
      .mockImplementation(function (error, value) {
        const succeeds = !this.done && !error && this.configs.fence === generation
        const result = finish.call(this, error, value)
        if (succeeds) {
          manager.stateManager.arm(fatal)
          generation.close(fatal)
        }
        return result
      })
    try {
      await expect(manager.initProducerId()).rejects.toBe(fatal)
      expect(manager.stateManager.state()).toBe('FATAL_ERROR')
    } finally {
      spy.mockRestore()
    }
  })
})

describe('The transaction coordinator lookup of a begin and of InitProducerId', () => {
  const { createFakeCluster } = require('../__tests__/fixtures/fakeCluster')
  const RETRY = { retries: 4, initialRetryTime: 1, maxRetryTime: 1, factor: 0 }
  const reset = () =>
    new KafkaJSConnectionError('Connection error: read ECONNRESET', { code: 'ECONNRESET' })
  const settle = () => new Promise((resolve) => setImmediate(resolve))
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

  /**
   * A transactional manager over the fake cluster, its producer id acquired when `begun` is set,
   * and its lookups counted from there.
   * @param {object} [options] manager options laid over the test's
   * @param {boolean} [options.begun=false] whether to initialize first
   * @returns {Promise<{ manager: object, cluster: object, broker: object }>}
   */
  const build = async ({ begun = false, ...options } = {}) => {
    const cluster = createFakeCluster()
    const { broker } = cluster
    const manager = createEosManager({
      cluster,
      logger: newLogger(),
      transactional: true,
      transactionalId: 'lookup',
      retry: RETRY,
      ...options,
    })
    if (begun) await manager.initProducerId()
    // The coordinator is lost, so the call under test looks it up again.
    cluster.dropCoordinatorBindings()
    cluster.findGroupCoordinator.mockClear()
    broker.initProducerId.mockClear()
    return { manager, cluster, broker }
  }

  /** @param {object} cluster @param {number} count @param {() => Error} [error] @returns {void} */
  const failLookups = (cluster, count, error = reset) => {
    for (let i = 0; i < count; i++) cluster.findGroupCoordinator.mockRejectedValueOnce(error())
  }

  const ENTRIES = [
    ['beginTransaction', { begun: true }],
    ['initProducerId', {}],
  ]

  describe.each(ENTRIES)('%s', (method, options) => {
    test.each([1, 4])('rides %i connection resets within the retry budget', async (count) => {
      const { manager, cluster, broker } = await build(options)
      failLookups(cluster, count)

      await expect(manager[method]()).resolves.toBeUndefined()

      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(count + 1)
      expect(broker.initProducerId).toHaveBeenCalledTimes(method === 'initProducerId' ? 1 : 0)
      expect(manager.stateManager.state()).toBe(
        method === 'initProducerId' ? 'READY' : 'IN_TRANSACTION'
      )
    })

    test('asks for the coordinator once when nothing fails', async () => {
      const { manager, cluster } = await build(options)

      await manager[method]()

      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    })

    test('rejects with the spent budget over the retriable error when the resets outlast it', async () => {
      const { manager, cluster, broker } = await build({
        ...options,
        retry: { ...RETRY, retries: 2 },
      })
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw reset()
      })

      const error = await manager[method]().catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
      expect(error.cause).toMatchObject({ code: 'ECONNRESET', retriable: true })
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(3)
      expect(broker.initProducerId).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe(options.begun ? 'READY' : 'UNINITIALIZED')
    })

    test.each([
      ['CLUSTER_AUTHORIZATION_FAILED', () => createErrorFromCode(31)],
      ['a TypeError', () => new TypeError('boom')],
      ...(method === 'beginTransaction'
        ? [['a coordinator that was not found', () => new KafkaJSGroupCoordinatorNotFound('none')]]
        : []),
    ])('rejects at once, as before, on %s', async (_name, make) => {
      const { manager, cluster, broker } = await build(options)
      const error = make()
      cluster.findGroupCoordinator.mockRejectedValueOnce(error)

      await expect(manager[method]()).rejects.toBe(error)

      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.initProducerId).not.toHaveBeenCalled()
    })

    test('rejects at once, as it is, on an error that is not retriable after a reset', async () => {
      const { manager, cluster, broker } = await build(options)
      const refused = createErrorFromCode(31)
      cluster.findGroupCoordinator.mockRejectedValueOnce(reset()).mockRejectedValueOnce(refused)

      await expect(manager[method]()).rejects.toBe(refused)

      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
      expect(broker.initProducerId).not.toHaveBeenCalled()
    })

    test.each([0, 1])(
      'arms FATAL_ERROR on TRANSACTIONAL_ID_AUTHORIZATION_FAILED after %i connection resets',
      async (resets) => {
        const { manager, cluster, broker } = await build(options)
        const refused = createErrorFromCode(53)
        failLookups(cluster, resets)
        cluster.findGroupCoordinator.mockRejectedValueOnce(refused)

        const error = await manager[method]().catch((e) => e)

        expect(error).toBe(manager.stateManager.transaction.armedError())
        expect(error.name).toBe('KafkaJSApplicationRecoverableError')
        expect(error.cause).toBe(refused)
        expect(manager.stateManager.state()).toBe('FATAL_ERROR')
        expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(resets + 1)
        expect(broker.initProducerId).not.toHaveBeenCalled()
      }
    )

    test('stops retrying when the producer lifecycle closes meanwhile, and writes nothing late', async () => {
      const generation = new Generation()
      const { manager, cluster, broker } = await build({
        ...options,
        getGeneration: () => generation,
        retry: { ...RETRY, retries: 10, initialRetryTime: 40, maxRetryTime: 40 },
      })
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw reset()
      })

      const outcome = manager[method]().catch((e) => e)
      await settle()
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      const closed = new KafkaJSProducerClosedError('The producer was closed', {
        outcome: 'unknown',
      })
      generation.close(closed)

      expect(await outcome).toBe(closed)
      await sleep(120)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.initProducerId).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe(options.begun ? 'READY' : 'UNINITIALIZED')
    })
  })

  test('a begin whose lifecycle closes before it handles a lookup refusal arms nothing', async () => {
    const generation = new Generation()
    const { manager, cluster, broker } = await build({
      begun: true,
      getGeneration: () => generation,
    })
    const closed = new KafkaJSProducerClosedError('The producer was closed', { outcome: 'unknown' })
    cluster.findGroupCoordinator.mockRejectedValueOnce(createErrorFromCode(53))
    // Close after the retry checks the open lifecycle, before begin handles its rejection.
    jest.spyOn(generation, 'check').mockImplementationOnce(() => {
      queueMicrotask(() => generation.close(closed))
    })

    await expect(manager.beginTransaction()).rejects.toBe(closed)

    expect(manager.stateManager.state()).toBe('READY')
    expect(broker.initProducerId).not.toHaveBeenCalled()
  })

  test('a begin does not outlive a producer made unusable while it retries', async () => {
    const generation = new Generation()
    const { manager, cluster } = await build({
      begun: true,
      getGeneration: () => generation,
      retry: { ...RETRY, retries: 10, initialRetryTime: 40, maxRetryTime: 40 },
    })
    cluster.findGroupCoordinator.mockImplementation(async () => {
      throw reset()
    })
    const fatal = new KafkaJSApplicationRecoverableError('fenced', {
      cause: createErrorFromCode(90),
    })

    const outcome = manager.beginTransaction().catch((e) => e)
    await settle()
    manager.stateManager.arm(fatal)
    generation.close(fatal)

    expect(await outcome).toBe(fatal)
    await sleep(120)
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(manager.stateManager.state()).toBe('FATAL_ERROR')
  })

  test('a begin that owes an epoch bump rides a lookup reset and bumps on the coordinator it found', async () => {
    const { manager, cluster, broker } = await build({ begun: true })
    broker.negotiatedVersion = () => 5
    broker.initProducerId.mockImplementation(async ({ producerEpoch }) => ({
      producerId: '1000',
      producerEpoch: producerEpoch + 1,
    }))
    await manager.beginTransaction()
    broker.initProducerId.mockRejectedValueOnce(createErrorFromCode(7))
    await manager.abort({ droppedSequences: true })
    const epoch = manager.getProducerEpoch()
    cluster.dropCoordinatorBindings()
    cluster.findGroupCoordinator.mockClear()
    broker.initProducerId.mockClear()
    cluster.findGroupCoordinator.mockRejectedValueOnce(reset())

    await expect(manager.beginTransaction()).resolves.toBeUndefined()

    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(2)
    expect(broker.initProducerId.mock.calls.map(([{ producerEpoch }]) => producerEpoch)).toEqual([
      epoch,
    ])
    expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
  })
})

describe('Transaction coordinator discovery that runs out', () => {
  const { createFakeCluster } = require('../__tests__/fixtures/fakeCluster')
  const RETRY = { retries: 3, initialRetryTime: 1, maxRetryTime: 1, factor: 0 }
  const PENDING =
    'The transaction coordinator could not be found; the commit is pending, call commit() again'
  const TOPICS = [{ topic: 'topic-a', partitions: [{ partition: 0, offset: '5' }] }]
  /**
   * @template {Error} E
   * @param {E} error
   * @returns {E} `error` as the end of a lookup whose retries ran out
   */
  const unavailable = (error) => markLookupOutcome(error, LOOKUP_OUTCOMES.UNAVAILABLE)
  /**
   * @template {Error} E
   * @param {E} error
   * @returns {E} `error` as the end of a lookup that `retry.maxTotalTime` ended
   */
  const pastDeadline = (error) => markLookupOutcome(error, LOOKUP_OUTCOMES.DEADLINE)
  const notFound = () =>
    unavailable(new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator'))
  const spent = () =>
    unavailable(
      new KafkaJSNumberOfRetriesExceeded(new KafkaJSBrokerNotFound('Broker 1 not found'), {
        retryCount: 3,
        retryTime: 1,
      })
    )

  /**
   * A transactional manager over the fake cluster at transaction version `level`, its producer id
   * acquired and a transaction begun; call counts start from there.
   * @param {{ level?: 1|2, begun?: boolean, generation?: Generation }} [options]
   * @returns {Promise<{ manager: object, cluster: object, broker: object }>}
   */
  const build = async ({ level = 1, begun = true, generation } = {}) => {
    const cluster = createFakeCluster()
    const { broker } = cluster
    Object.assign(broker, {
      finalizedFeatures: { 'transaction.version': { minVersionLevel: 0, maxVersionLevel: level } },
      finalizedFeaturesEpoch: 1,
      negotiatedVersion: () => 5,
      addOffsetsToTxn: jest.fn(async () => ({})),
      txnOffsetCommit: jest.fn(async () => ({})),
    })
    broker.initProducerId.mockImplementation(async ({ producerEpoch }) => ({
      producerId: '1000',
      producerEpoch: producerEpoch + 1,
    }))
    broker.endTxn.mockImplementation(async ({ producerEpoch }) =>
      level === 2 ? { producerId: '1000', producerEpoch: producerEpoch + 1 } : {}
    )
    const manager = createEosManager({
      cluster,
      logger: newLogger(),
      transactional: true,
      transactionalId: 'discovery',
      retry: RETRY,
      ...(generation ? { getGeneration: () => generation } : {}),
    })
    if (begun) {
      await manager.initProducerId()
      await manager.beginTransaction()
    }
    // The coordinator is lost, so the call under test looks it up again.
    cluster.dropCoordinatorBindings()
    cluster.findGroupCoordinator.mockClear()
    broker.initProducerId.mockClear()
    return { manager, cluster, broker }
  }

  /** @param {object} cluster @param {number} type @returns {number} lookups of that type */
  const lookupsOf = (cluster, type) =>
    cluster.findGroupCoordinator.mock.calls.filter(
      ([{ coordinatorType }]) => coordinatorType === type
    ).length

  /** @param {object} cluster @param {() => Error} make fails every lookup of the group coordinator */
  const failGroupLookups = (cluster, make) =>
    cluster.findGroupCoordinator.mockImplementation(async ({ coordinatorType }) => {
      if (coordinatorType === COORDINATOR_TYPES.GROUP) throw make()
      return cluster.broker
    })

  test('InitProducerId discovery exhaustion at connect is retriable and not fatal', async () => {
    const { manager, cluster, broker } = await build({ begun: false })
    const lost = notFound()
    cluster.findGroupCoordinator.mockRejectedValueOnce(lost)

    const error = await manager.initProducerId().catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error.retriable).toBe(true)
    expect(error.cause).toBe(lost)
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(broker.initProducerId).not.toHaveBeenCalled()
    expect(manager.stateManager.state()).toBe('UNINITIALIZED')

    await manager.initProducerId()
    expect(manager.stateManager.state()).toBe('READY')
    expect(broker.initProducerId).toHaveBeenCalledTimes(1)
  })

  test('AddPartitionsToTxn discovery exhaustion arms ABORTABLE_ERROR (TV1)', async () => {
    const { manager, cluster, broker } = await build()
    const lost = notFound()
    cluster.findGroupCoordinator.mockRejectedValueOnce(lost)

    const error = await manager
      .addPartitionsToTransaction([{ topic: 'topic-a', partitions: [{ partition: 0 }] }])
      .catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
    expect(error.cause).toBe(lost)
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(broker.addPartitionsToTxn).not.toHaveBeenCalled()
    expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
    await manager.abort()
    expect(manager.stateManager.state()).toBe('READY')
  })

  test('sendOffsets arms ABORTABLE_ERROR when the transaction coordinator cannot be found for AddOffsetsToTxn (TV1)', async () => {
    const { manager, cluster, broker } = await build()
    cluster.findGroupCoordinator.mockRejectedValueOnce(spent())

    const error = await manager
      .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
      .catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
    expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(broker.addOffsetsToTxn).not.toHaveBeenCalled()
    expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
  })

  test.each([
    ['sendOffsets arms ABORTABLE_ERROR when the group coordinator cannot be found (TV1)', 1],
    ['sendOffsets arms ABORTABLE_ERROR when the group coordinator cannot be found (TV2)', 2],
  ])('%s', async (_title, level) => {
    const { manager, cluster, broker } = await build({ level })
    failGroupLookups(cluster, notFound)

    const error = await manager
      .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
      .catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
    expect(error.cause).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(lookupsOf(cluster, COORDINATOR_TYPES.GROUP)).toBe(1)
    expect(broker.addOffsetsToTxn).toHaveBeenCalledTimes(level === 1 ? 1 : 0)
    expect(broker.txnOffsetCommit).not.toHaveBeenCalled()
    expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
    await manager.abort()
    expect(manager.stateManager.state()).toBe('READY')
  })

  /** @returns {Error} a refused connection, as the socket reports it */
  const connectionRefused = () =>
    new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', { code: 'ECONNREFUSED' })

  const SPENT_LOOKUPS = [
    [
      'spent its retries on COORDINATOR_NOT_AVAILABLE answers',
      () =>
        unavailable(
          new KafkaJSNumberOfRetriesExceeded(createErrorFromCode(15), {
            retryCount: 3,
            retryTime: 1,
          })
        ),
    ],
    [
      'spent its retries on reset connections',
      () =>
        unavailable(
          new KafkaJSNumberOfRetriesExceeded(
            new KafkaJSConnectionError('Connection error: read ECONNRESET', { code: 'ECONNRESET' }),
            { retryCount: 3, retryTime: 1 }
          )
        ),
    ],
    [
      'spent its retries on refused connections',
      () =>
        unavailable(
          new KafkaJSNumberOfRetriesExceeded(connectionRefused(), { retryCount: 3, retryTime: 1 })
        ),
    ],
    [
      'reached retry.maxTotalTime on refused connections',
      () =>
        pastDeadline(
          new KafkaJSDeliveryTimeout('Gave up after 2 attempts', { cause: connectionRefused() })
        ),
    ],
  ]

  test.each(SPENT_LOOKUPS)(
    'sendOffsets arms ABORTABLE_ERROR, not a fatal error, when the AddOffsetsToTxn lookup %s (TV1)',
    async (_how, make) => {
      const { manager, cluster, broker } = await build()
      const exhausted = make()
      cluster.findGroupCoordinator.mockRejectedValueOnce(exhausted)

      const error = await manager
        .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
        .catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
      expect(error.cause).toBe(exhausted)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.addOffsetsToTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
      await manager.abort()
      expect(manager.stateManager.state()).toBe('READY')
      await manager.beginTransaction()
      expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
    }
  )

  describe.each([1, 2])('transaction version %i group lookup', (level) => {
    test.each(SPENT_LOOKUPS)(
      'sendOffsets arms ABORTABLE_ERROR after one lookup budget when the group lookup %s',
      async (_how, make) => {
        const { manager, cluster, broker } = await build({ level })
        const exhausted = make()
        failGroupLookups(cluster, () => exhausted)

        const error = await manager
          .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
          .catch((e) => e)

        expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
        expect(error.cause).toBe(exhausted)
        expect(lookupsOf(cluster, COORDINATOR_TYPES.GROUP)).toBe(1)
        expect(broker.txnOffsetCommit).not.toHaveBeenCalled()
        expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
        await manager.abort()
        expect(manager.stateManager.state()).toBe('READY')
        await manager.beginTransaction()
        expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
      }
    )
  })

  test('an InitProducerId whose lookup a rejected login decided rejects with it, not as a lookup that ran out', async () => {
    const { manager, cluster, broker } = await build({ begun: false })
    const login = new KafkaJSSASLAuthenticationError('SASL PLAIN authentication failed')
    const refused = markLookupOutcome(
      Object.assign(
        new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', { cause: login }),
        { lastError: new KafkaJSConnectionError('Connection lost') }
      ),
      LOOKUP_OUTCOMES.REFUSED
    )
    cluster.findGroupCoordinator.mockRejectedValueOnce(refused)

    const error = await manager.initProducerId().catch((e) => e)

    expect(error).toBe(refused)
    expect(error.retriable).toBe(false)
    expect(broker.initProducerId).not.toHaveBeenCalled()
  })

  describe.each([1, 2])('transaction version %i', (level) => {
    test('commit holds the commit when the coordinator cannot be found', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const lost = notFound()
      cluster.findGroupCoordinator.mockRejectedValueOnce(lost)

      const error = await manager.commit().catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSError)
      expect(error).toMatchObject({ name: 'KafkaJSError', message: PENDING, retriable: true })
      expect(error.cause).toBe(lost)
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('COMMITTING')
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
      await expect(manager.beginTransaction()).rejects.toThrow()
    })

    test('a held commit resends the same EndTxn with the same producer id and epoch', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const epoch = manager.getProducerEpoch()
      cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())
      await expect(manager.commit()).rejects.toMatchObject({ message: PENDING })

      await manager.commit()

      expect(broker.endTxn).toHaveBeenCalledTimes(1)
      expect(broker.endTxn).toHaveBeenCalledWith({
        producerId: '1000',
        producerEpoch: epoch,
        transactionalId: 'discovery',
        transactionResult: true,
        transactionVersion: level,
      })
      expect(manager.stateManager.state()).toBe('READY')
    })

    test('commit after an unacknowledged EndTxn then a failed lookup stays pending', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const epoch = manager.getProducerEpoch()
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(7))
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(7))
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(7))
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(7))
      await expect(manager.commit()).rejects.toMatchObject({ code: 7, retriable: true })
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
      cluster.dropCoordinatorBindings()
      cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())

      await expect(manager.commit()).rejects.toMatchObject({ message: PENDING, retriable: true })

      expect(broker.endTxn).toHaveBeenCalledTimes(4)
      expect(manager.stateManager.state()).toBe('COMMITTING')
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
      await manager.commit()
      expect(broker.endTxn).toHaveBeenCalledTimes(5)
      expect(broker.endTxn.mock.calls.map(([{ producerEpoch }]) => producerEpoch)).toEqual(
        Array(5).fill(epoch)
      )
      expect(manager.stateManager.state()).toBe('READY')
    })

    test('a spent discovery budget is not retried again inside the same commit call', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const exhausted = spent()
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw exhausted
      })

      const error = await manager.commit().catch((e) => e)

      expect(error).toMatchObject({ message: PENDING, retriable: true })
      expect(error.cause).toBe(exhausted)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
    })

    test('a lookup that spent its retries on a refused connection holds the commit as one that found no coordinator', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const refused = unavailable(
        new KafkaJSNumberOfRetriesExceeded(
          new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
            code: 'ECONNREFUSED',
          }),
          { retryCount: 3, retryTime: 1 }
        )
      )
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw refused
      })

      const error = await manager.commit().catch((e) => e)

      expect(error).toMatchObject({ name: 'KafkaJSError', message: PENDING, retriable: true })
      expect(error.cause).toBe(refused)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('COMMITTING')
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
    })

    test('a lookup that spent its retries on COORDINATOR_NOT_AVAILABLE answers holds the commit as one that found no coordinator', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const exhausted = unavailable(
        new KafkaJSNumberOfRetriesExceeded(createErrorFromCode(15), {
          retryCount: 3,
          retryTime: 1,
        })
      )
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw exhausted
      })

      const error = await manager.commit().catch((e) => e)

      expect(error).toMatchObject({ name: 'KafkaJSError', message: PENDING, retriable: true })
      expect(error.cause).toBe(exhausted)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('COMMITTING')
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
    })

    test('a lookup that retry.maxTotalTime ended on a retriable answer holds the commit as one that found no coordinator', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const timedOut = pastDeadline(
        new KafkaJSDeliveryTimeout('Gave up after 2 attempts', { cause: createErrorFromCode(15) })
      )
      cluster.findGroupCoordinator.mockImplementation(async () => {
        throw timedOut
      })

      const error = await manager.commit().catch((e) => e)

      expect(error).toMatchObject({ name: 'KafkaJSError', message: PENDING, retriable: true })
      expect(error.cause).toBe(timedOut)
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('COMMITTING')
      expect(manager.stateManager.transaction.commitPending()).toBe(true)
    })

    test('an InitProducerId whose lookup retry.maxTotalTime ended on a retriable answer is retriable and arms nothing', async () => {
      const { manager, cluster, broker } = await build({ level, begun: false })
      const timedOut = pastDeadline(
        new KafkaJSDeliveryTimeout('Gave up after 2 attempts', { cause: createErrorFromCode(15) })
      )
      cluster.findGroupCoordinator.mockRejectedValueOnce(timedOut)

      const error = await manager.initProducerId().catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSError)
      expect(error).not.toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.retriable).toBe(true)
      expect(error.cause).toBe(timedOut)
      expect(broker.initProducerId).not.toHaveBeenCalled()
      expect(manager.stateManager.state()).toBe('UNINITIALIZED')

      await manager.initProducerId()
      expect(manager.stateManager.state()).toBe('READY')
      expect(broker.initProducerId).toHaveBeenCalledTimes(1)
    })

    /**
     * @param {object} broker
     * @returns {{ endTxn: Array, initProducerId: Array }} the pairs each request carried
     */
    const pairsSent = (broker) => ({
      endTxn: broker.endTxn.mock.calls.map(([r]) => [
        r.producerId,
        r.producerEpoch,
        r.transactionResult,
      ]),
      initProducerId: broker.initProducerId.mock.calls.map(([r]) => [
        r.producerId,
        r.producerEpoch,
      ]),
    })

    test('an abort whose EndTxn finds no coordinator resolves READY and owes the EndTxn, which the next start sends with the pair held', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const epoch = manager.getProducerEpoch()
      cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())

      await expect(manager.abort()).resolves.toBeUndefined()

      expect(manager.stateManager.state()).toBe('READY')
      expect(pairsSent(broker)).toEqual({ endTxn: [], initProducerId: [] })
      await manager.beginTransaction()
      expect(pairsSent(broker)).toEqual({
        endTxn: [['1000', epoch, false]],
        initProducerId: level === 1 ? [['1000', epoch]] : [],
      })
      expect(manager.getProducerEpoch()).toBe(epoch + 1)
      await manager.abort()
      await manager.beginTransaction()
      expect(broker.endTxn).toHaveBeenCalledTimes(1)
    })

    test('an owed EndTxn whose lookup runs out at the next start rejects it and stays owed, and the start after sends it', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const epoch = manager.getProducerEpoch()
      cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())
      await manager.abort()
      const lost = spent()
      cluster.findGroupCoordinator.mockRejectedValueOnce(lost)

      const error = await manager.beginTransaction().catch((e) => e)

      expect(error).toBe(lost)
      expect(manager.stateManager.state()).toBe('READY')
      expect(pairsSent(broker)).toEqual({ endTxn: [], initProducerId: [] })
      await manager.beginTransaction()
      expect(pairsSent(broker)).toEqual({
        endTxn: [['1000', epoch, false]],
        initProducerId: level === 1 ? [['1000', epoch]] : [],
      })
      expect(manager.getProducerEpoch()).toBe(epoch + 1)
      expect(manager.stateManager.state()).toBe('IN_TRANSACTION')
    })

    test('a fatal error armed while the owed EndTxn looked for the coordinator rejects the start with it', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const epoch = manager.getProducerEpoch()
      cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())
      await manager.abort()
      const fenced = new KafkaJSApplicationRecoverableError('fenced', {
        cause: createErrorFromCode(90),
      })
      // The begin finds the coordinator; the owed EndTxn loses it and looks it up again.
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(16))
      cluster.findGroupCoordinator
        .mockResolvedValueOnce(broker)
        .mockImplementationOnce(async () => {
          manager.stateManager.arm(fenced)
          throw spent()
        })

      await expect(manager.beginTransaction()).rejects.toBe(fenced)
      expect(manager.stateManager.state()).toBe('FATAL_ERROR')
      expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(3)
      expect(pairsSent(broker)).toEqual({ endTxn: [['1000', epoch, false]], initProducerId: [] })
    })

    test('a TxnOffsetCommit retry whose group lookup fails arms ABORTABLE_ERROR', async () => {
      const { manager, cluster, broker } = await build({ level })
      broker.txnOffsetCommit.mockRejectedValueOnce(createErrorFromCode(16))
      cluster.findGroupCoordinator.mockImplementation(async ({ coordinatorType }) => {
        if (
          coordinatorType === COORDINATOR_TYPES.GROUP &&
          lookupsOf(cluster, coordinatorType) > 1
        ) {
          throw notFound()
        }
        return broker
      })

      const error = await manager
        .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
        .catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
      expect(lookupsOf(cluster, COORDINATOR_TYPES.GROUP)).toBe(2)
      expect(broker.txnOffsetCommit).toHaveBeenCalledTimes(1)
      expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
    })

    test('an independent fatal error during a pending commit stays fatal', async () => {
      const { manager, cluster, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      const fenced = new KafkaJSApplicationRecoverableError('fenced', {
        cause: createErrorFromCode(90),
      })
      cluster.findGroupCoordinator.mockImplementationOnce(async () => {
        manager.stateManager.arm(fenced)
        throw notFound()
      })

      await expect(manager.commit()).rejects.toBe(fenced)
      expect(manager.stateManager.state()).toBe('FATAL_ERROR')

      const other = await build({ level })
      other.manager.stateManager.markOffsetsAdded()
      other.cluster.findGroupCoordinator.mockRejectedValueOnce(notFound())
      await expect(other.manager.commit()).rejects.toMatchObject({ message: PENDING })
      other.manager.stateManager.arm(fenced)

      await expect(other.manager.commit()).rejects.toBe(fenced)
      expect(other.manager.stateManager.state()).toBe('FATAL_ERROR')
      expect(broker.endTxn).not.toHaveBeenCalled()
      expect(other.broker.endTxn).not.toHaveBeenCalled()
    })

    test.each([['while its EndTxn looked for the coordinator', 1]])(
      'abort rejects with a fatal error armed %s',
      async (_when, lookup) => {
        const generation = new Generation()
        const { manager, cluster, broker } = await build({ level, generation })
        manager.stateManager.markOffsetsAdded()
        const fenced = new KafkaJSApplicationRecoverableError('fenced', {
          cause: createErrorFromCode(90),
        })
        cluster.findGroupCoordinator.mockImplementation(async () => {
          if (cluster.findGroupCoordinator.mock.calls.length === lookup) {
            manager.stateManager.arm(fenced)
          }
          throw lookup === 1 ? notFound() : spent()
        })

        await expect(manager.abort()).rejects.toBe(fenced)

        expect(generation.closed).toBe(false)
        expect(manager.stateManager.state()).toBe('FATAL_ERROR')
        expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(lookup)
        expect(broker.endTxn).not.toHaveBeenCalled()
        expect(broker.initProducerId).not.toHaveBeenCalled()
        await expect(manager.beginTransaction()).rejects.toBe(fenced)
        expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(lookup)
        expect(broker.initProducerId).not.toHaveBeenCalled()
      }
    )

    test('TRANSACTIONAL_ID_AUTHORIZATION_FAILED (53) stays fatal', async () => {
      const { manager, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(53))

      const error = await manager.commit().catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSApplicationRecoverableError)
      expect(error.cause).toMatchObject({ code: 53 })
      expect(manager.stateManager.state()).toBe('FATAL_ERROR')
    })

    test('PRODUCER_FENCED (90) stays fatal', async () => {
      const { manager, broker } = await build({ level })
      manager.stateManager.markOffsetsAdded()
      broker.endTxn.mockRejectedValueOnce(createErrorFromCode(90))

      const error = await manager.commit().catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSApplicationRecoverableError)
      expect(error.cause).toMatchObject({ code: 90 })
      expect(manager.stateManager.state()).toBe('FATAL_ERROR')
    })

    test('group authorization failure stays abortable', async () => {
      const { manager, broker } = await build({ level })
      broker.txnOffsetCommit.mockRejectedValueOnce(createErrorFromCode(30))

      const error = await manager
        .sendOffsets({ consumerGroupId: 'g', topics: TOPICS })
        .catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
      expect(error.cause).toMatchObject({ code: 30 })
      expect(manager.stateManager.state()).toBe('ABORTABLE_ERROR')
    })
  })
})
