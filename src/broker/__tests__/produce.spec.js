const zlib = require('zlib')
const Broker = require('../index')
const apiKeys = require('../../protocol/requests/apiKeys')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { Types: Compression } = require('../../protocol/message/compression')
const { KafkaJSProtocolError } = require('../../errors')
const {
  secureRandom,
  createConnectionPool,
  newLogger,
  createTopic,
  retryProtocol,
  retryNotLeader,
  waitFor,
} = require('testHelpers')

describe('Broker > Produce', () => {
  let topicName, broker, broker2
  const timestamp = 1509928155660

  const createHeader = () => ({
    headers: { [`hkey-${secureRandom()}`]: `hvalue-${secureRandom()}` },
  })

  const createTopicData = ({ headers = false, firstSequence = 0 } = {}) => [
    {
      topic: topicName,
      partitions: [
        {
          partition: 0,
          firstSequence,
          messages: [
            {
              key: `key-${secureRandom()}`,
              value: `some-value-${secureRandom()}`,
              timestamp,
              ...(headers ? createHeader() : {}),
            },
            {
              key: `key-${secureRandom()}`,
              value: `some-value-${secureRandom()}`,
              timestamp,
              ...(headers ? createHeader() : {}),
            },
            {
              key: `key-${secureRandom()}`,
              value: `some-value-${secureRandom()}`,
              timestamp,
              ...(headers ? createHeader() : {}),
            },
          ],
        },
      ],
    },
  ]

  beforeEach(async () => {
    topicName = `test-topic-${secureRandom()}`
    broker = new Broker({
      connectionPool: createConnectionPool(),
      logger: newLogger(),
    })
    await broker.connect()
    // The records carry a timestamp from 2017, which the brokers' retention check would delete.
    await createTopic({
      topic: topicName,
      config: [{ name: 'retention.ms', value: '-1' }],
    })
  })

  afterEach(async () => {
    broker && (await broker.disconnect())
    broker2 && (await broker2.disconnect())
  })

  test('rejects the Promise if lookupRequest is not defined', async () => {
    await broker.disconnect()
    broker = new Broker({
      connectionPool: createConnectionPool(),
      logger: newLogger(),
    })
    await expect(broker.produce({ topicData: [] })).rejects.toEqual(
      new Error('Broker not connected')
    )
  })

  test('request', async () => {
    const metadata = await retryProtocol(
      'LEADER_NOT_AVAILABLE',
      async () => await broker.metadata([topicName])
    )

    // Find leader of partition
    const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
    const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

    // Connect to the correct broker to produce message
    broker2 = new Broker({
      connectionPool: createConnectionPool(newBrokerData),
      logger: newLogger(),
    })
    await broker2.connect()

    const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
      retryNotLeader(() => broker2.produce({ topicData: createTopicData() }))
    )
    expect(response1).toEqual({
      topics: [
        {
          topicName,
          partitions: [
            {
              errorCode: 0,
              baseOffset: '0',
              partition: 0,
              logAppendTime: '-1',
              logStartOffset: '0',
              recordErrors: [],
              errorMessage: null,
              currentLeader: null,
            },
          ],
        },
      ],
      nodeEndpoints: [],
      clientSideThrottleTime: expect.optional(0),
      throttleTime: 0,
    })

    const response2 = await broker2.produce({ topicData: createTopicData() })
    expect(response2).toEqual({
      topics: [
        {
          topicName,
          partitions: [
            {
              errorCode: 0,
              baseOffset: '3',
              partition: 0,
              logAppendTime: '-1',
              logStartOffset: '0',
              recordErrors: [],
              errorMessage: null,
              currentLeader: null,
            },
          ],
        },
      ],
      nodeEndpoints: [],
      clientSideThrottleTime: expect.optional(0),
      throttleTime: 0,
    })
  })

  test('request with GZIP', async () => {
    const metadata = await retryProtocol(
      'LEADER_NOT_AVAILABLE',
      async () => await broker.metadata([topicName])
    )

    // Find leader of partition
    const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
    const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

    // Connect to the correct broker to produce message
    broker2 = new Broker({
      connectionPool: createConnectionPool(newBrokerData),
      logger: newLogger(),
    })
    await broker2.connect()

    const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
      retryNotLeader(() =>
        broker2.produce({
          compression: Compression.GZIP,
          topicData: createTopicData(),
        })
      )
    )

    expect(response1).toEqual({
      topics: [
        {
          topicName,
          partitions: [
            {
              errorCode: 0,
              baseOffset: '0',
              partition: 0,
              logAppendTime: '-1',
              logStartOffset: '0',
              recordErrors: [],
              errorMessage: null,
              currentLeader: null,
            },
          ],
        },
      ],
      nodeEndpoints: [],
      clientSideThrottleTime: expect.optional(0),
      throttleTime: 0,
    })

    const response2 = await broker2.produce({
      compression: Compression.GZIP,
      topicData: createTopicData(),
    })

    expect(response2).toEqual({
      topics: [
        {
          topicName,
          partitions: [
            {
              errorCode: 0,
              baseOffset: '3',
              partition: 0,
              logAppendTime: '-1',
              logStartOffset: '0',
              recordErrors: [],
              errorMessage: null,
              currentLeader: null,
            },
          ],
        },
      ],
      nodeEndpoints: [],
      clientSideThrottleTime: expect.optional(0),
      throttleTime: 0,
    })
  })

  describe('ZSTD (KIP-110)', () => {
    // eslint-disable-next-line n/no-unsupported-features/node-builtins -- feature detection, not a call
    const hasZstd = typeof zlib.zstdCompressSync === 'function'
    const testIfZstd = hasZstd ? test : test.skip

    testIfZstd(
      'a negotiated Produce version below v7 fails with UNSUPPORTED_COMPRESSION_TYPE',
      async () => {
        const metadata = await retryProtocol(
          'LEADER_NOT_AVAILABLE',
          async () => await broker.metadata([topicName])
        )

        const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
        const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

        broker2 = new Broker({
          connectionPool: createConnectionPool(newBrokerData),
          logger: newLogger(),
        })
        await broker2.connect()

        // KIP-110: zstd on the wire needs Produce >= v7. Force the negotiated version down to
        // simulate an older broker and confirm the client surfaces the broker's rejection cleanly.
        broker2.versions[apiKeys.Produce].maxVersion = 6

        await expect(
          retryProtocol('LEADER_NOT_AVAILABLE', () =>
            retryNotLeader(() =>
              broker2.produce({
                compression: Compression.ZSTD,
                topicData: createTopicData(),
              })
            )
          )
        ).rejects.toEqual(
          new KafkaJSProtocolError(
            'The requesting client does not support the compression type of given partition'
          )
        )
      }
    )
  })

  describe('Record batch', () => {
    test('request', async () => {
      const response1 = await waitFor(
        async () => {
          try {
            const metadata = await broker.metadata([topicName])
            const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
            const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)
            if (!newBrokerData) return false

            if (broker2) await broker2.disconnect()
            broker2 = new Broker({
              connectionPool: createConnectionPool(newBrokerData),
              logger: newLogger(),
            })
            await broker2.connect()
            return await broker2.produce({ topicData: createTopicData() })
          } catch (error) {
            if (
              ![
                'UNKNOWN_TOPIC_OR_PARTITION',
                'LEADER_NOT_AVAILABLE',
                'NOT_LEADER_FOR_PARTITION',
              ].includes(error.type)
            ) {
              throw error
            }
            return false
          }
        },
        {
          ignoreTimeout: false,
          maxWait: 30000,
          timeoutMessage: `Leader did not become ready for ${topicName}`,
        }
      )

      expect(response1).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '0',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })

      const response2 = await broker2.produce({ topicData: createTopicData() })
      expect(response2).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '3',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })
    })

    test('request with idempotent producer', async () => {
      // Get producer id & epoch
      const {
        coordinator: { host, port },
      } = await retryProtocol(
        'GROUP_COORDINATOR_NOT_AVAILABLE',
        async () =>
          await broker.findGroupCoordinator({
            groupId: `group-${secureRandom()}`,
            coordinatorType: COORDINATOR_TYPES.GROUP,
          })
      )

      const producerBroker = new Broker({
        connectionPool: createConnectionPool({ host, port }),
        logger: newLogger(),
      })

      let result
      try {
        await producerBroker.connect()
        // The transaction coordinator can still be loading __transaction_state on a cold 4.x cluster
        // (codes 14/16, which kafkajs still names GROUP_LOAD_IN_PROGRESS / NOT_COORDINATOR_FOR_GROUP).
        result = await retryProtocol('GROUP_LOAD_IN_PROGRESS', () =>
          retryProtocol('NOT_COORDINATOR_FOR_GROUP', () =>
            producerBroker.initProducerId({
              transactionTimeout: 30000,
            })
          )
        )
      } finally {
        await producerBroker.disconnect()
      }

      const producerId = result.producerId
      const producerEpoch = result.producerEpoch

      const metadata = await retryProtocol(
        'LEADER_NOT_AVAILABLE',
        async () => await broker.metadata([topicName])
      )

      // Find leader of partition
      const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
      const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

      // Connect to the correct broker to produce message
      broker2 = new Broker({
        connectionPool: createConnectionPool(newBrokerData),
        logger: newLogger(),
      })
      await broker2.connect()

      const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
        retryNotLeader(() =>
          broker2.produce({
            producerId,
            producerEpoch,
            topicData: createTopicData({ headers: false }),
          })
        )
      )

      expect(response1).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '0',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })

      // We have to synchronize the sequence number between the producer and the broker
      await expect(
        broker2.produce({
          producerId,
          producerEpoch,
          topicData: createTopicData({ headers: false, firstSequence: 1 }), // Too small
        })
      ).rejects.toEqual(
        new KafkaJSProtocolError('The broker received an out of order sequence number')
      )

      await expect(
        broker2.produce({
          producerId,
          producerEpoch,
          topicData: createTopicData({ headers: false, firstSequence: 5 }), // Too big
        })
      ).rejects.toEqual(
        new KafkaJSProtocolError('The broker received an out of order sequence number')
      )

      await broker2.produce({
        producerId,
        producerEpoch,
        topicData: createTopicData({ headers: false, firstSequence: 3 }), // Just right
      })
    })

    test('request with headers', async () => {
      const metadata = await retryProtocol(
        'LEADER_NOT_AVAILABLE',
        async () => await broker.metadata([topicName])
      )

      // Find leader of partition
      const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
      const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

      // Connect to the correct broker to produce message
      broker2 = new Broker({
        connectionPool: createConnectionPool(newBrokerData),
        logger: newLogger(),
      })
      await broker2.connect()

      const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
        retryNotLeader(() => broker2.produce({ topicData: createTopicData({ headers: true }) }))
      )

      expect(response1).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '0',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })

      const response2 = await broker2.produce({ topicData: createTopicData() })
      expect(response2).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '3',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })
    })

    test('request with GZIP', async () => {
      const metadata = await retryProtocol(
        'LEADER_NOT_AVAILABLE',
        async () => await broker.metadata([topicName])
      )

      // Find leader of partition
      const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
      const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

      // Connect to the correct broker to produce message
      broker2 = new Broker({
        connectionPool: createConnectionPool(newBrokerData),
        logger: newLogger(),
      })
      await broker2.connect()

      const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
        retryNotLeader(() =>
          broker2.produce({
            compression: Compression.GZIP,
            topicData: createTopicData(),
          })
        )
      )

      expect(response1).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '0',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })

      const response2 = await broker2.produce({
        compression: Compression.GZIP,
        topicData: createTopicData(),
      })

      expect(response2).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '3',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })
    })

    test('request to a topic with max timestamp difference configured', async () => {
      topicName = `test-max-timestamp-difference-${secureRandom()}`

      // Kafka 4.0 removed message.timestamp.difference.max.ms in favour of the
      // before/after pair; message.timestamp.before.max.ms is the equivalent knob.
      await createTopic({
        topic: topicName,
        config: [
          {
            name: 'message.timestamp.before.max.ms',
            value: '604800000', // 7 days
          },
        ],
      })

      const metadata = await retryProtocol(
        'LEADER_NOT_AVAILABLE',
        async () => await broker.metadata([topicName])
      )

      // Find leader of partition
      const partitionBroker = metadata.topicMetadata[0].partitionMetadata[0].leader
      const newBrokerData = metadata.brokers.find((b) => b.nodeId === partitionBroker)

      // Connect to the correct broker to produce message
      broker2 = new Broker({
        connectionPool: createConnectionPool(newBrokerData),
        logger: newLogger(),
      })
      await broker2.connect()

      const partitionData = {
        topic: topicName,
        partitions: [
          {
            partition: 0,
            messages: [{ key: `key-${secureRandom()}`, value: `some-value-${secureRandom()}` }],
          },
        ],
      }

      const response1 = await retryProtocol('LEADER_NOT_AVAILABLE', () =>
        retryNotLeader(() => broker2.produce({ topicData: [partitionData] }))
      )

      expect(response1).toEqual({
        topics: [
          {
            topicName,
            partitions: [
              {
                baseOffset: '0',
                errorCode: 0,
                logAppendTime: '-1',
                logStartOffset: '0',
                partition: 0,
                recordErrors: [],
                errorMessage: null,
                currentLeader: null,
              },
            ],
          },
        ],
        nodeEndpoints: [],
        clientSideThrottleTime: expect.optional(0),
        throttleTime: 0,
      })
    })
  })
})
