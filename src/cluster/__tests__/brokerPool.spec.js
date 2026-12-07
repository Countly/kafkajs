const {
  createConnectionBuilder,
  plainTextBrokers,
  createConnectionPool,
  createTopic,
  newLogger,
  secureRandom,
} = require('testHelpers')
const { KafkaJSProtocolError, KafkaJSConnectionError } = require('../../errors')
const { createErrorFromCode, errorCodes } = require('../../protocol/error')
const BrokerPool = require('../brokerPool')
const Broker = require('../../broker')

describe('Cluster > BrokerPool', () => {
  let topicName, brokerPool

  beforeEach(async () => {
    topicName = `test-topic-${secureRandom()}`
    // KRaft answers UNKNOWN_TOPIC_OR_PARTITION while a topic is being auto-created; the client only
    // retries LEADER_NOT_AVAILABLE, see QUARANTINE.md R1. These tests
    // exercise the broker pool, not auto creation, so the topic is created up front.
    await createTopic({ topic: topicName })
    brokerPool = new BrokerPool({
      connectionPoolBuilder: createConnectionBuilder(),
      logger: newLogger(),
    })
  })

  afterEach(async () => {
    brokerPool && (await brokerPool.disconnect())
  })

  it('defaults metadataMaxAge to 0', () => {
    expect(brokerPool.metadataMaxAge).toEqual(0)
  })

  describe('#connect', () => {
    it('when the broker pool is created seed broker is null', async () => {
      expect(brokerPool.seedBroker).toEqual(undefined)
      await brokerPool.connect()
      expect(brokerPool.seedBroker.isConnected()).toEqual(true)
    })

    test('load the versions from the seed broker', async () => {
      expect(brokerPool.versions).toEqual(null)
      await brokerPool.connect()
      expect(brokerPool.versions).toEqual(brokerPool.seedBroker.versions)
    })

    test('select a different seed broker on ILLEGAL_SASL_STATE error', async () => {
      await brokerPool.bootstrap.replace(null)

      const originalSeedPort = brokerPool.seedBroker.connectionPool.port
      const illegalStateError = new KafkaJSProtocolError({
        message: 'ILLEGAL_SASL_STATE',
        type: 'ILLEGAL_SASL_STATE',
        code: 34,
      })

      brokerPool.seedBroker.connect = jest.fn(() => {
        throw illegalStateError
      })

      await brokerPool.connect()
      expect(brokerPool.seedBroker.connectionPool.port).not.toEqual(originalSeedPort)
    })

    test('select a different seed broker on connection errors', async () => {
      await brokerPool.bootstrap.replace(null)

      const originalSeedPort = brokerPool.seedBroker.connectionPool.port
      brokerPool.seedBroker.connect = jest.fn(() => {
        throw new KafkaJSConnectionError('Test connection error')
      })

      await brokerPool.connect()
      expect(brokerPool.seedBroker.connectionPool.port).not.toEqual(originalSeedPort)
    })

    it('does not connect to the seed broker if it is already connected', async () => {
      await brokerPool.connect()
      expect(brokerPool.seedBroker.isConnected()).toEqual(true)

      jest.spyOn(brokerPool.seedBroker, 'connect')
      await brokerPool.connect()
      expect(brokerPool.seedBroker.connect).not.toHaveBeenCalled()
    })

    it('builds no bootstrap broker once an ordinary broker is connected', async () => {
      await brokerPool.connect()
      await brokerPool.refreshMetadata([topicName])
      expect(brokerPool.seedBroker).toEqual(undefined)

      const broker = Object.values(brokerPool.brokers)[0]
      await broker.connect()
      expect(broker.isConnected()).toEqual(true)

      jest.spyOn(brokerPool.bootstrap, 'replace')
      await brokerPool.connect()
      expect(brokerPool.bootstrap.replace).not.toHaveBeenCalled()
      expect(brokerPool.seedBroker).toEqual(undefined)
    })

    it('connects an ordinary broker, not a bootstrap one, when the table has brokers', async () => {
      await brokerPool.connect()
      await brokerPool.refreshMetadata([topicName])
      for (const broker of Object.values(brokerPool.brokers)) await broker.disconnect()
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)

      jest.spyOn(brokerPool.bootstrap, 'replace')
      await brokerPool.connect()

      expect(brokerPool.bootstrap.replace).not.toHaveBeenCalled()
      expect(Object.values(brokerPool.brokers).some((broker) => broker.isConnected())).toEqual(true)
    })
  })

  describe('#disconnect', () => {
    beforeEach(async () => {
      await brokerPool.connect()
    })

    it('retires the bootstrap broker and empties its slot', async () => {
      const bootstrap = brokerPool.seedBroker
      expect(bootstrap.isConnected()).toEqual(true)
      await brokerPool.disconnect()
      expect(bootstrap.isConnected()).toEqual(false)
      expect(bootstrap.retired).toEqual(true)
      expect(brokerPool.seedBroker).toEqual(undefined)
    })

    it('disconnects all brokers in the broker pool', async () => {
      await brokerPool.refreshMetadata([topicName])
      const brokers = Object.values(brokerPool.brokers)

      for (const broker of brokers) {
        await brokerPool.connectBroker(broker)
      }

      expect(brokerPool.hasConnectedBrokers()).toEqual(true)
      await brokerPool.disconnect()

      for (const broker of brokers) {
        expect(broker.isConnected()).toEqual(false)
      }
    })

    it('erases metadata and broker pool information', async () => {
      await brokerPool.refreshMetadata([topicName])
      expect(brokerPool.metadata).not.toEqual(null)
      expect(brokerPool.versions).not.toEqual(null)
      expect(brokerPool.brokers).not.toEqual({})

      await brokerPool.disconnect()
      expect(brokerPool.metadata).toEqual(null)
      expect(brokerPool.versions).toEqual(null)
      expect(brokerPool.brokers).toEqual({})
    })
  })

  describe('#removeBroker', () => {
    let host, port

    beforeEach(async () => {
      await brokerPool.connect()
      await brokerPool.refreshMetadata([topicName])
      expect(Object.values(brokerPool.brokers).length).toBeGreaterThan(1)

      const brokerUri = plainTextBrokers().shift()
      const [hostToRemove, portToRemove] = brokerUri.split(':')
      host = hostToRemove
      port = Number(portToRemove)
    })

    it('removes the broker by host and port', () => {
      const numberOfBrokers = Object.values(brokerPool.brokers).length

      brokerPool.removeBroker({ host, port })

      const brokers = Object.values(brokerPool.brokers)
      expect(brokers.length).toEqual(numberOfBrokers - 1)
      expect(
        brokers.find(
          (broker) => broker.connectionPool.host === host && broker.connectionPool.port === port
        )
      ).toEqual(undefined)
    })

    it('builds a new bootstrap broker on the next connect once every broker is removed', async () => {
      const removed = Object.values(brokerPool.brokers)
      expect(brokerPool.seedBroker).toEqual(undefined)
      for (const broker of removed) {
        brokerPool.removeBroker({
          host: broker.connectionPool.host,
          port: broker.connectionPool.port,
        })
      }
      expect(brokerPool.brokers).toEqual({})

      await brokerPool.connect()

      expect(brokerPool.seedBroker.isConnected()).toEqual(true)
      expect(removed).not.toContain(brokerPool.seedBroker)
      expect(brokerPool.seedBroker.nodeId).toEqual(undefined)
    })

    it('erases metadataExpireAt to force a metadata refresh', () => {
      brokerPool.metadataExpireAt = Date.now() + 25
      brokerPool.removeBroker({ host, port })
      expect(brokerPool.metadataExpireAt).toEqual(null)
    })
  })

  describe('#hasConnectedBrokers', () => {
    it('returns true if the seed broker is connected', async () => {
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)
      await brokerPool.connect()
      expect(brokerPool.hasConnectedBrokers()).toEqual(true)
    })

    it('returns true if any of the brokers are connected', async () => {
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)
      await brokerPool.connect()
      await brokerPool.refreshMetadata([topicName])

      expect(brokerPool.seedBroker).toEqual(undefined)
      for (const broker of Object.values(brokerPool.brokers)) await broker.disconnect()
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)

      await Object.values(brokerPool.brokers)[0].connect()

      expect(brokerPool.hasConnectedBrokers()).toEqual(true)
    })

    it('returns false when nothing is connected', async () => {
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)
      await brokerPool.connect()
      await brokerPool.disconnect()
      expect(brokerPool.hasConnectedBrokers()).toEqual(false)
    })
  })

  describe('#refreshMetadata', () => {
    beforeEach(async () => {
      await brokerPool.connect()
    })

    it('updates the metadata object', async () => {
      expect(brokerPool.metadata).toEqual(null)
      await brokerPool.refreshMetadata([topicName])
      expect(brokerPool.metadata).not.toEqual(null)
    })

    it('updates the list of brokers', async () => {
      expect(brokerPool.brokers).toEqual({})
      await brokerPool.refreshMetadata([topicName])
      // The KRaft test cluster numbers its nodes 1-3 (`docker-compose.yml`); there is no broker 0.
      expect(Object.keys(brokerPool.brokers).sort()).toEqual(['1', '2', '3'])
      expect(Object.values(brokerPool.brokers)).toEqual(
        expect.arrayContaining([expect.any(Broker), expect.any(Broker), expect.any(Broker)])
      )
    })

    it('retires the bootstrap broker and gives its address an ordinary broker of its own', async () => {
      const bootstrap = brokerPool.seedBroker
      const { host, port } = bootstrap.connectionPool
      await brokerPool.refreshMetadata([topicName])

      const atSeedAddress = Object.values(brokerPool.brokers).find(
        (broker) => broker.connectionPool.host === host && broker.connectionPool.port === port
      )
      expect(atSeedAddress).toBeInstanceOf(Broker)
      expect(atSeedAddress).not.toBe(bootstrap)
      expect(bootstrap.nodeId).toEqual(undefined)
      expect(bootstrap.retired).toEqual(true)
      expect(brokerPool.seedBroker).toEqual(undefined)
    })

    it('cleans up unused brokers', async () => {
      await brokerPool.refreshMetadata([topicName])

      const nodeId = 'fakebroker'
      const fakeBroker = new Broker({
        connectionPool: createConnectionPool(),
        logger: newLogger(),
      })

      jest.spyOn(fakeBroker, 'disconnect')
      brokerPool.brokers[nodeId] = fakeBroker
      // The KRaft test cluster numbers its nodes 1-3 (`docker-compose.yml`); there is no broker 0.
      expect(Object.keys(brokerPool.brokers)).toEqual(['1', '2', '3', 'fakebroker'])

      await brokerPool.refreshMetadata([topicName])

      expect(fakeBroker.disconnect).toHaveBeenCalled()
      expect(Object.keys(brokerPool.brokers)).toEqual(['1', '2', '3'])
    })

    it('retries on LEADER_NOT_AVAILABLE errors', async () => {
      const leaderNotAvailableError = new KafkaJSProtocolError({
        message: 'LEADER_NOT_AVAILABLE',
        type: 'LEADER_NOT_AVAILABLE',
        code: 5,
      })

      brokerPool.findConnectedBroker = jest.fn(() => brokerPool.seedBroker)
      jest.spyOn(brokerPool.seedBroker, 'metadata').mockImplementationOnce(() => {
        throw leaderNotAvailableError
      })

      expect(brokerPool.metadata).toEqual(null)
      await brokerPool.refreshMetadata([topicName])
      expect(brokerPool.metadata).not.toEqual(null)
    })

    it('retries on UNKNOWN_TOPIC_OR_PARTITION errors', async () => {
      const unknownTopicError = new KafkaJSProtocolError({
        type: 'UNKNOWN_TOPIC_OR_PARTITION',
        code: 3,
        retriable: true,
        message: 'This server does not host this topic-partition',
      })

      brokerPool.findConnectedBroker = jest.fn(() => brokerPool.seedBroker)
      jest.spyOn(brokerPool.seedBroker, 'metadata').mockImplementationOnce(() => {
        throw unknownTopicError
      })

      expect(brokerPool.metadata).toEqual(null)
      await brokerPool.refreshMetadata([topicName])
      expect(brokerPool.metadata).not.toEqual(null)
    })

    describe(`without allowAutoTopicCreation`, () => {
      beforeEach(async () => {
        brokerPool && (await brokerPool.disconnect())
        topicName = `test-topic-${secureRandom()}`
        brokerPool = new BrokerPool({
          connectionPoolBuilder: createConnectionBuilder(),
          allowAutoTopicCreation: false,
          logger: newLogger(),
        })
        await brokerPool.connect()
      })

      afterEach(async () => {
        brokerPool && (await brokerPool.disconnect())
      })

      it('does not retry on UNKNOWN_TOPIC_OR_PARTITION errors', async () => {
        const unknownTopicError = new KafkaJSProtocolError({
          type: 'UNKNOWN_TOPIC_OR_PARTITION',
          code: 3,
          retriable: true,
          message: 'This server does not host this topic-partition',
        })

        brokerPool.findConnectedBroker = jest.fn(() => brokerPool.seedBroker)
        jest.spyOn(brokerPool.seedBroker, 'metadata').mockImplementationOnce(() => {
          throw unknownTopicError
        })

        expect(brokerPool.metadata).toEqual(null)
        await expect(brokerPool.refreshMetadata([topicName])).rejects.toEqual(unknownTopicError)
      })
    })

    describe('when replacing nodeIds with different host/port/rack', () => {
      let lastBroker, targetNodeId

      beforeEach(async () => {
        await brokerPool.refreshMetadata([topicName])
        // The KRaft test cluster numbers its nodes 1-3 (`docker-compose.yml`); there is no broker 0,
        // so the node to mutate is taken from the pool instead of being hard-coded.
        const nodeIds = Object.keys(brokerPool.brokers)
          .map(Number)
          .sort((a, b) => a - b)
        targetNodeId = nodeIds[0]
        lastBroker = brokerPool.brokers[nodeIds[nodeIds.length - 1]]
        jest.spyOn(brokerPool, 'findConnectedBroker').mockImplementation(() => lastBroker)
      })

      it('replaces the broker when the host change', async () => {
        jest.spyOn(lastBroker, 'metadata').mockImplementationOnce(() => ({
          ...brokerPool.metadata,
          brokers: brokerPool.metadata.brokers.map((broker) =>
            broker.nodeId === targetNodeId ? { ...broker, host: '0.0.0.0' } : broker
          ),
        }))

        await brokerPool.refreshMetadata([topicName])
        expect(brokerPool.brokers[targetNodeId].connectionPool.host).toEqual('0.0.0.0')
      })

      it('replaces the broker when the port change', async () => {
        jest.spyOn(lastBroker, 'metadata').mockImplementationOnce(() => ({
          ...brokerPool.metadata,
          brokers: brokerPool.metadata.brokers.map((broker) =>
            broker.nodeId === targetNodeId ? { ...broker, port: 4321 } : broker
          ),
        }))

        await brokerPool.refreshMetadata([topicName])
        expect(brokerPool.brokers[targetNodeId].connectionPool.port).toEqual(4321)
      })

      it('keeps the broker and records the new rack when only the rack changes', async () => {
        const before = brokerPool.brokers[targetNodeId]
        const revision = brokerPool.topology.revision
        jest.spyOn(lastBroker, 'metadata').mockImplementationOnce(() => ({
          ...brokerPool.metadata,
          brokers: brokerPool.metadata.brokers.map((broker) =>
            broker.nodeId === targetNodeId ? { ...broker, rack: 'south-1' } : broker
          ),
        }))

        await brokerPool.refreshMetadata([topicName])
        expect(brokerPool.brokers[targetNodeId]).toBe(before)
        expect(brokerPool.rackOf(targetNodeId)).toEqual('south-1')
        expect(brokerPool.topology.revision).toEqual(revision)
      })
    })
  })

  describe('#refreshMetadataIfNecessary', () => {
    beforeEach(() => {
      brokerPool.refreshMetadata = jest.fn()
      brokerPool.metadataMaxAge = 1
      brokerPool.metadata = {
        topicMetadata: [],
      }
    })

    it('calls refreshMetadata if metadataExpireAt is not defined', async () => {
      brokerPool.metadataExpireAt = null
      await brokerPool.refreshMetadataIfNecessary([topicName])
      expect(brokerPool.refreshMetadata).toHaveBeenCalledWith([topicName])
    })

    it('calls refreshMetadata if metadata is not initialized', async () => {
      brokerPool.metadataExpireAt = Date.now() + 1000
      brokerPool.metadata = null
      await brokerPool.refreshMetadataIfNecessary([topicName])
      expect(brokerPool.refreshMetadata).toHaveBeenCalledWith([topicName])
    })

    it('calls refreshMetadata if metadata is expired', async () => {
      brokerPool.metadataExpireAt = Date.now() - 1000
      await brokerPool.refreshMetadataIfNecessary([topicName])
      expect(brokerPool.refreshMetadata).toHaveBeenCalledWith([topicName])
    })

    it('calls refreshMetadata if metadata is not present', async () => {
      brokerPool.metadataExpireAt = Date.now() + 1000
      await brokerPool.refreshMetadataIfNecessary([topicName])
      expect(brokerPool.refreshMetadata).toHaveBeenCalledWith([topicName])
    })

    it('does not call refreshMetadata if metadata is valid and up to date', async () => {
      brokerPool.metadataExpireAt = Date.now() + 1000
      brokerPool.metadata = {
        topicMetadata: [
          {
            topic: topicName,
          },
        ],
      }
      await brokerPool.refreshMetadataIfNecessary([topicName])
      expect(brokerPool.refreshMetadata).not.toHaveBeenCalled()
    })
  })

  describe('#findBroker', () => {
    beforeEach(async () => {
      await brokerPool.refreshMetadata([topicName])
    })

    it('finds a broker by nodeId', async () => {
      const nodeId = Object.keys(brokerPool.brokers)[0]
      const broker = await brokerPool.findBroker({ nodeId })
      expect(broker).toEqual(brokerPool.brokers[nodeId])
    })

    it('connects the broker if it is not connected', async () => {
      const nodeId = Object.keys(brokerPool.brokers).find(
        (id) => !brokerPool.brokers[id].isConnected()
      )
      expect(brokerPool.brokers[nodeId].isConnected()).toEqual(false)

      const broker = await brokerPool.findBroker({ nodeId })
      expect(broker.isConnected()).toEqual(true)
    })

    it('recreates the connection on ILLEGAL_SASL_STATE error', async () => {
      const nodeId = 'fakebroker'
      const mockBroker = new Broker({
        connectionPool: createConnectionPool(),
        logger: newLogger(),
      })
      jest.spyOn(mockBroker, 'connect').mockImplementationOnce(() => {
        throw createErrorFromCode(errorCodes.find(({ type }) => type === 'ILLEGAL_SASL_STATE').code)
      })
      brokerPool.brokers[nodeId] = mockBroker

      const broker = await brokerPool.findBroker({ nodeId })
      expect(broker.isConnected()).toEqual(true)
    })

    it('throws an error when the broker is not found', async () => {
      await expect(brokerPool.findBroker({ nodeId: 627 })).rejects.toHaveProperty(
        'message',
        'Broker 627 not found in the cached metadata'
      )
    })
  })

  describe('#findConnectedBroker', () => {
    beforeEach(async () => {
      await brokerPool.refreshMetadata([topicName])
    })

    it('returns a connected broker if it is available', async () => {
      const broker = await brokerPool.findConnectedBroker()
      expect(broker).toBeInstanceOf(Broker)
      expect(broker.isConnected()).toEqual(true)
    })

    it('returns a known broker connecting it in the process', async () => {
      for (const broker of Object.values(brokerPool.brokers)) {
        await broker.disconnect()
      }

      const broker = await brokerPool.findConnectedBroker()
      expect(broker).toBeInstanceOf(Broker)
      expect(broker.isConnected()).toEqual(true)
    })

    it('returns a connected bootstrap broker when the table is empty', async () => {
      brokerPool.brokers = {}
      expect(brokerPool.seedBroker).toEqual(undefined)

      const broker = await brokerPool.findConnectedBroker()
      expect(broker).toBe(brokerPool.seedBroker)
      expect(broker.isConnected()).toEqual(true)
      expect(broker.nodeId).toEqual(undefined)
    })
  })
})

describe('Cluster > BrokerPool > #withBroker', () => {
  let brokerPool, brokers

  beforeEach(() => {
    jest.spyOn(Math, 'random').mockReturnValue(0.99)
    brokerPool = new BrokerPool({
      connectionPoolBuilder: createConnectionBuilder(),
      logger: newLogger(),
    })
    brokers = [0, 1].map((nodeId) => {
      const broker = new Broker({
        nodeId,
        connectionPool: createConnectionPool(),
        logger: newLogger(),
      })
      jest.spyOn(broker, 'isConnected').mockReturnValue(true)
      return broker
    })
    brokerPool.brokers = Object.fromEntries(brokers.map((broker) => [broker.nodeId, broker]))
  })

  afterEach(async () => {
    await brokerPool.disconnect()
    jest.restoreAllMocks()
  })

  it('throws an error if there are no brokers configured', async () => {
    brokerPool.brokers = {}
    await expect(brokerPool.withBroker(jest.fn())).rejects.toHaveProperty(
      'message',
      'No brokers in the broker pool'
    )
  })

  it('returns the result of the callback', async () => {
    const output = 'return-from-callback'
    const callback = jest.fn(() => output)
    await expect(brokerPool.withBroker(callback)).resolves.toEqual(output)
    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        nodeId: expect.any(String),
        broker: expect.any(Broker),
      })
    )
  })

  it('returns null if every broker connects but every callback fails', async () => {
    const callback = jest.fn(() => {
      throw new Error('never again!')
    })

    await expect(brokerPool.withBroker(callback)).resolves.toEqual(null)
    expect(callback).toHaveBeenCalledTimes(2)
  })

  it('keeps a skipped connection error retriable when a later callback fails', async () => {
    const unreachable = new KafkaJSConnectionError('connect ECONNREFUSED')
    brokers[0].isConnected.mockReturnValue(false)
    jest.spyOn(brokers[0], 'connect').mockRejectedValue(unreachable)
    const callback = jest.fn(async () => {
      throw createErrorFromCode(15)
    })

    const error = await brokerPool.withBroker(callback).catch((e) => e)

    expect(error).toBe(unreachable)
    expect(error.retriable).toBe(true)
    expect(callback).toHaveBeenCalledTimes(1)
    expect(callback).toHaveBeenCalledWith({ nodeId: '1', broker: brokers[1] })
  })
})
