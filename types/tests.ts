import { KafkaJSPartialMessageError, KafkaJSSASLAuthenticationError, KafkaJSGroupCoordinatorNotFound, KafkaJSNotImplemented, KafkaJSTimeout, KafkaJSUnsupportedMagicByteInMessageSet, Admin } from './index'
import * as fs from 'fs'

import * as kafkajs from './index'
import {
  Producer,
  Kafka,
  PartitionAssigners,
  logLevel,
  CompressionTypes,
  CompressionCodecs,
  ConfigResourceTypes,
  ConfigSource,
  ConfigTypes,
  AlterConfigOpTypes,
  IncrementalAlterConfigEntry,
  IncrementalAlterConfigsResult,
  RemoveMembersResult,
  ITopicMetadata,
  ConfigEntries,
  DescribeTopicPartitionsPartition,
  DescribeTopicPartitionsTopic,
  Consumer,
  AclResourceTypes,
  AclOperationTypes,
  AclPermissionTypes,
  ResourcePatternTypes,
  LogEntry,
  KafkaJSError,
  KafkaJSOffsetOutOfRange,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSConnectionError,
  KafkaJSRequestTimeoutError,
  KafkaJSTopicMetadataNotLoaded,
  KafkaJSStaleTopicMetadataAssignment,
  PartitionMetadata,
  KafkaJSServerDoesNotSupportApiKey,
  AssignerProtocol,
  MemberMetadata,
  Assigner,
  GroupMember,
  ListGroupsOptions,
  GroupDescription,
  MemberDescription,
  ConsumerGroupState,
  TopicPartitions,
  Partitioners,
  Broker,
  Offsets,
  ConsumerGroupMetadata,
  TransactionOffsets,
  KafkaJSErrorCategory,
  KafkaJSNonRetriableError,
  KafkaJSNoOffsetError,
  KafkaJSRefreshRetriableError,
  KafkaJSTransactionAbortableError,
  KafkaJSApplicationRecoverableError,
  KafkaJSInvalidConfigurationError,
  KafkaJSDeliveryTimeout,
  KafkaJSProducerClosedError,
  KafkaJSAggregateError,
  KafkaJSFetcherRebalanceError,
  KafkaJSLockTimeout,
  KafkaJSOAuthBearerProviderError,
  KafkaJSProtocolError,
  KafkaJSInvalidFrameError,
  KafkaJSCorruptRecordError,
  KafkaJSCommitFailedError,
  KafkaJSBufferExhaustedError,
  KafkaJSRecordTooLargeError,
  KafkaJSConnectionClosedError,
  KafkaJSMemberIdRequired,
  KafkaJSInvariantViolation,
  KafkaJSInvalidVarIntError,
  KafkaJSInvalidLongError,
  KafkaJSCreateTopicError,
  KafkaJSNoBrokerAvailableError,
  Cluster,
  oauthBearer,
  OAuthBearerHelperOptions,
  OAuthBearerTokenProvider,
  AssertionSupplier,
} from './index'

const { roundRobin } = PartitionAssigners

// COMMON
const host = 'localhost'
const topic = 'topic-test'

const kafka = new Kafka({
  logLevel: logLevel.INFO,
  brokers: [`${host}:9094`, `${host}:9097`, `${host}:9100`],
  clientId: 'example-consumer',
  ssl: {
    rejectUnauthorized: false,
    ca: [fs.readFileSync('./testHelpers/certs/cert-signed', 'utf-8')],
  },
  sasl: {
    mechanism: 'plain',
    username: 'test',
    password: 'testtest',
  },
  logCreator: (logLevel: logLevel) => (entry: LogEntry) => {
    Date.parse(entry.log.timestamp);
  },
})

kafka.logger().error('Instantiated KafkaJS')

// CONSUMER
const consumer = kafka.consumer({ groupId: 'test-group' })
// @ts-expect-error message delivery uses run; there is no poll method
consumer.poll()
consumer.logger().info('Instantiated logger', { groupId: 'test-group' })

let removeListener = consumer.on(consumer.events.HEARTBEAT, e =>
  console.log(`heartbeat at ${e.timestamp}`)
)
removeListener()

// The committed leader epoch is part of the COMMIT_OFFSETS payload and of the uncommitted offsets
consumer.on(consumer.events.COMMIT_OFFSETS, e => {
  const committedLeaderEpoch: number | undefined = e.payload.topics[0].partitions[0].leaderEpoch
  const committedOffset: string = e.payload.topics[0].partitions[0].offset
  console.log(committedLeaderEpoch, committedOffset)

  // An automatic commit gives the partition as a string.
  const committedPartition: number = Number(e.payload.topics[0].partitions[0].partition)
  // @ts-expect-error the partition can be a string
  const numericPartition: number = e.payload.topics[0].partitions[0].partition
  console.log(committedPartition, numericPartition)
})

// A batch with no record at or after the fetch offset has no first offset.
consumer.on(consumer.events.END_BATCH_PROCESS, e => {
  const first: string | null = e.payload.firstOffset
  // @ts-expect-error the first offset can be null
  const firstOffset: string = e.payload.firstOffset
  console.log(first, firstOffset)
})

// The key is always there; a consumer without a group has no group id.
consumer.on(consumer.events.HANDLER_WAIT_EXCEEDED, e => {
  const waitingGroup: string = e.payload.groupId ?? ''
  // @ts-expect-error a consumer without a group gives undefined
  const waitingGroupId: string = e.payload.groupId
  console.log(waitingGroup, waitingGroupId)
})

const runConsumer = async () => {
  await consumer.connect()
  await consumer.subscribe({ topics: [topic] })
  await consumer.run({
    eachBatch: async ({
      batch,
      resolveOffset,
      heartbeat,
      commitOffsetsIfNecessary,
      uncommittedOffsets,
      isRunning,
      isStale,
    }) => {
      resolveOffset('123')
      resolveOffset(123)
      resolveOffset(BigInt(123))
      // @ts-expect-error a boolean is not an offset
      resolveOffset(true)
      await heartbeat()
      commitOffsetsIfNecessary({
        topics: [
          {
            topic: 'topic-name',
            partitions: [{ partition: 0, offset: '500', leaderEpoch: null }],
          },
        ],
      })
      commitOffsetsIfNecessary({
        topics: [
          {
            topic: 'topic-name',
            partitions: [
              { partition: 0, offset: 500 },
              { partition: 1, offset: BigInt(501) },
            ],
          },
        ],
      })
      commitOffsetsIfNecessary({
        topics: [
          {
            topic: 'topic-name',
            partitions: [
              // @ts-expect-error a boolean is not an offset
              { partition: 0, offset: true },
            ],
          },
        ],
      })
      const uncommitted = uncommittedOffsets()
      const uncommittedLeaderEpoch: number | undefined =
        uncommitted.topics[0].partitions[0].leaderEpoch
      console.log(uncommittedLeaderEpoch)
      isRunning()
      isStale()
      console.log(batch)
      console.log(batch.offsetLagLow())
    },
    eachMessage: async ({ topic, partition, message }) => {
      const prefix = `${topic}[${partition} | ${message.offset}] / ${message.timestamp}`
      console.log(`- ${prefix} ${message.key}#${message.value}`)
    },
  })

  consumer.pause([{ topic: 'topic1' }])
  consumer.pause([{ topic: 'topic2', partitions: [1, 2] }])

  consumer.resume([{ topic: 'topic1' }])
  consumer.resume([{ topic: 'topic1', partitions: [2] }])

  consumer.seek({ topic: 'topic1', partition: 0, offset: 12 })
  consumer.seek({ topic: 'topic1', partition: 0, offset: '12' })
  consumer.seek({ topic: 'topic1', partition: 0, offset: BigInt(12) })
  // @ts-expect-error a boolean is not an offset
  consumer.seek({ topic: 'topic1', partition: 0, offset: true })

  consumer.paused()
  consumer.paused().length
  consumer.paused()[0].topic
  consumer.paused()[0].partitions

  await consumer.commitOffsets([{ topic: 'topic-name', partition: 0, offset: '500' }])
  await consumer.commitOffsets([{ topic: 'topic-name', partition: 0, offset: 500 }])
  await consumer.commitOffsets([{ topic: 'topic-name', partition: 0, offset: BigInt(500) }])
  // @ts-expect-error a boolean is not an offset
  await consumer.commitOffsets([{ topic: 'topic-name', partition: 0, offset: true }])
  await consumer.commitOffsets([
    { topic: 'topic-name', partition: 0, offset: '501', metadata: null },
  ])
  await consumer.commitOffsets([
    { topic: 'topic-name', partition: 0, offset: '501', metadata: 'some-metadata' },
  ])
  await consumer.commitOffsets([
    { topic: 'topic-name', partition: 0, offset: '501', leaderEpoch: 4 },
    { topic: 'topic-name', partition: 1, offset: '502', leaderEpoch: null },
  ])
  // @ts-expect-error a string is not a leaderEpoch
  await consumer.commitOffsets([{ topic: 'topic-name', partition: 0, offset: '501', leaderEpoch: '4' }])
  const saved: kafkajs.TopicPartitionOffsetAndMetadata = { topic: 'topic-name', partition: 0, offset: '1' }
  const savedOffset: string = saved.offset
  savedOffset.length
  await consumer.commitOffsets([saved])
  await consumer.disconnect()
}

runConsumer().catch(console.error)

// PRODUCER
const producer = kafka.producer({ allowAutoTopicCreation: true })
producer.logger().debug('Instantiated producer')

removeListener = producer.on(producer.events.CONNECT, e =>
  console.log(`Producer connect at ${e.timestamp}`)
)
removeListener()

const getRandomNumber = () => Math.round(Math.random() * 1000)
const createMessage = (num: number) => ({
  key: Buffer.from(`key-${num}`),
  value: Buffer.from(`value-${num}-${new Date().toISOString()}`),
})

const sendMessage = () => {
  return producer
    .send({
      topic,
      compression: CompressionTypes.GZIP,
      messages: Array(getRandomNumber())
        .fill(0)
        .map(_ => createMessage(getRandomNumber())),
    })
    .then(console.log)
    .catch(console.error)
}

const runProducer = async () => {
  await producer.connect()
  setInterval(sendMessage, 3000)
  await producer.disconnect()
}

runProducer().catch(console.error)

// ADMIN
const admin = kafka.admin({ retry: { retries: 10 } })

// Options that default to false may be left out, so a value read from them may be undefined.
void admin.resetOffsets({ groupId: 'group', topic })
void admin.describeConfigs({ resources: [] })
void admin.alterConfigs({ resources: [] })
const readAdminOptions = (
  reset: Parameters<kafkajs.Admin['resetOffsets']>[0],
  describe: Parameters<kafkajs.Admin['describeConfigs']>[0],
  alter: Parameters<kafkajs.Admin['alterConfigs']>[0]
) => {
  const flags: boolean[] = [reset.earliest ?? false, describe.includeSynonyms ?? false, alter.validateOnly ?? false]
  // @ts-expect-error earliest is optional
  const earliest: boolean = reset.earliest
  // @ts-expect-error includeSynonyms is optional
  const includeSynonyms: boolean = describe.includeSynonyms
  // @ts-expect-error validateOnly is optional
  const validateOnly: boolean = alter.validateOnly
  return [...flags, earliest, includeSynonyms, validateOnly]
}
void readAdminOptions
admin.logger().warn('Instantiated admin')

removeListener = admin.on(admin.events.CONNECT, e => console.log(`Admin connect at ${e.timestamp}`))
removeListener()

const runAdmin = async () => {
  await admin.connect()

  const { controller, brokers, clusterId } = await admin.describeCluster()
  admin.logger().debug('Fetched cluster metadata', {
    controller,
    clusterId,
    brokers: brokers.map(({ nodeId, host, port }) => ({
      nodeId,
      host,
      port,
    })),
  })

  await admin.fetchTopicMetadata({ topics: ['string'] }).then(metadata => {
    metadata.topics.forEach(topic => {
      console.log(topic.name, topic.partitions)
    })
  })

  await admin.listTopics()

  await admin.fetchOffsets({ groupId: 'test-group' })
  await admin.fetchOffsets({ groupId: 'test-group', topics: ['topic1', 'topic2'] })

  await admin.createTopics({
    topics: [{ topic, numPartitions: 10, replicationFactor: 1 }],
    timeout: 30000,
    waitForLeaders: true,
  })

  await admin.describeConfigs({
    includeSynonyms: false,
    resources: [
      {
        type: ConfigResourceTypes.TOPIC,
        name: topic,
      },
    ],
  })

  const describeAcls = await admin.describeAcls({
    resourceName: 'topic-name',
    resourceType: AclResourceTypes.TOPIC,
    host: '*',
    permissionType: AclPermissionTypes.ALLOW,
    operation: AclOperationTypes.ANY,
    resourcePatternType: ResourcePatternTypes.LITERAL,
  })
  admin.logger().debug('Describe ACls', {
    resources: describeAcls.resources.map(r => ({
      resourceType: r.resourceType,
      resourceName: r.resourceName,
      resourcePatternType: r.resourcePatternType,
      acls: r.acls,
    })),
  })

  const createAcls = await admin.createAcls({
    acl: [
      {
        resourceType: AclResourceTypes.TOPIC,
        resourceName: 'topic-name',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:bob',
        host: '*',
        operation: AclOperationTypes.ALL,
        permissionType: AclPermissionTypes.DENY,
      },
    ],
  })
  admin.logger().debug('Create ACls', {
    created: createAcls === true,
  })

  const deleteAcls = await admin.deleteAcls({
    filters: [
      {
        resourceName: 'topic-name',
        resourceType: AclResourceTypes.TOPIC,
        host: '*',
        permissionType: AclPermissionTypes.ALLOW,
        operation: AclOperationTypes.ANY,
        resourcePatternType: ResourcePatternTypes.LITERAL,
      },
    ],
  })
  admin.logger().debug('Delete ACls', {
    filterResponses: deleteAcls.filterResponses.map(f => ({
      errorCode: f.errorCode,
      errorMessage: f.errorMessage,
      machingAcls: f.matchingAcls.map(m => ({
        errorCode: m.errorCode,
        errorMessage: m.errorMessage,
        resourceType: m.resourceType,
        resourceName: m.resourceName,
        resourcePatternType: m.resourcePatternType,
        principal: m.principal,
        host: m.host,
        operation: m.operation,
        permissionType: m.permissionType,
      })),
    })),
  })

  const { groups } = await admin.listGroups()
  const groupIds = groups.map(({ groupId }) => groupId)
  const groupDescription = await admin.describeGroups(groupIds)
  await admin.deleteGroups(groupDescription.groups.map(({ groupId }) => groupId))

  await admin.disconnect()
}

runAdmin().catch(console.error)

// OTHERS
const produceWithGZIP = async () => {
  await producer.send({
    topic: 'topic-name',
    compression: CompressionTypes.GZIP,
    messages: [{ key: Buffer.from('key1'), value: Buffer.from('hello world!') }],
  })
}

produceWithGZIP().catch(console.error)

const SnappyCodec: any = undefined
CompressionCodecs[CompressionTypes.Snappy] = SnappyCodec

kafka.consumer({
  groupId: 'my-group',
  partitionAssigners: [roundRobin],
})

// ERROR
new KafkaJSError('Invalid partition metadata', { retriable: true })
new KafkaJSError('The group is rebalancing')
new KafkaJSError(new Error('💣'), { retriable: true })

new KafkaJSOffsetOutOfRange(Object.assign(new Error(), { type: 'OFFSET_OUT_OF_RANGE', code: 1 }), {
  topic: topic,
  partition: 0,
})

new KafkaJSNumberOfRetriesExceeded(new Error(), { retryCount: 0, retryTime: 0 })

new KafkaJSConnectionError('Connection error: ECONNREFUSED', {
  broker: `${host}:9094`,
  code: 'ECONNREFUSED',
})
new KafkaJSConnectionError('Connection error: ECONNREFUSED', { code: 'ECONNREFUSED' })

new KafkaJSRequestTimeoutError('Request requestInfo timed out', {
  broker: `${host}:9094`,
  clientId: 'example-consumer',
  correlationId: 0,
  createdAt: 0,
  sentAt: 0,
  pendingDuration: 0,
})

new KafkaJSTopicMetadataNotLoaded('Topic metadata not loaded', { topic: topic })

new KafkaJSStaleTopicMetadataAssignment('Topic has been updated', {
  topic: topic,
  unknownPartitions: [2],
})

new KafkaJSServerDoesNotSupportApiKey(
  'The Kafka server does not support the requested API version',
  {
    apiKey: 0,
    apiName: 'Produce',
  }
)

// maxInFlightRequests: null is the documented opt-out, positive integers cap in-flight requests
kafka.producer({ maxInFlightRequests: null })
kafka.consumer({ groupId: 'g', maxInFlightRequests: 5 })

// The membership predicates are internal. If either ever reaches the public surface this stops
// compiling, which is the point: no predicate is exported, and these least of all.
const noInternalPredicateIsPublic: 'isPollIntervalExceeded' | 'isFatalMembership' extends keyof typeof kafkajs
  ? never
  : true = true
void noInternalPredicateIsPublic

// The documented custom assigner still compiles unchanged.
AssignerProtocol.MemberMetadata.encode({ version: 1, topics: ['t'] })
// The new fields are optional and typed.
AssignerProtocol.MemberMetadata.encode({
  version: 3,
  topics: ['t'],
  userData: null,
  ownedPartitions: [{ topic: 't', partitions: [0] }],
  generationId: 1,
  rackId: 'rack-1',
})
const decoded: MemberMetadata | null = AssignerProtocol.MemberMetadata.decode(Buffer.alloc(0))
void decoded

// The four typed listeners.
consumer.on(consumer.events.PARTITIONS_ASSIGNED, e => {
  const topics: string[] = e.payload.partitions.map(({ topic }) => topic)
  void topics
})
// A rejected member id is reported as null, on the rebalance and on the partition events alike.
consumer.on(consumer.events.REBALANCING, e => {
  const memberId: string | null = e.payload.memberId
  void memberId
})
consumer.on(consumer.events.PARTITIONS_LOST, e => {
  const memberId: string | null = e.payload.memberId
  // The generation is gone on this event, so it is nullable too.
  const generationId: number | null = e.payload.generationId
  void memberId
  void generationId
})
consumer.on(consumer.events.POSITION_CHECK_DELAYED, e => {
  const partitions: number[] = e.payload.partitions[0].partitions
  const waitedMs: number = e.payload.waitedMs
  const error: Error | null = e.payload.error
  void [partitions, waitedMs, error]
})
consumer.on(consumer.events.PARTITION_HALTED, e => {
  const partition: number = e.payload.partition
  void partition
  if (e.payload.reason === 'no-offset') {
    const missing: null = e.payload.offset
    const refusal: KafkaJSNoOffsetError = e.payload.error
    void missing
    void refusal
  } else if (e.payload.reason === 'offset-out-of-range') {
    const attempted: string | null = e.payload.offset
    const refusal: KafkaJSNoOffsetError = e.payload.error
    void attempted
    void refusal
  } else {
    const offset: string = e.payload.offset
    const reason: 'length' | 'magic' | 'count' | 'control' | 'checksum' | 'decompressed-size' | 'decompression' = e.payload.reason
    const error: KafkaJSCorruptRecordError = e.payload.error
    const nextOffset: string | undefined = e.payload.nextOffset
    const codec: 'gzip' | 'snappy' | 'lz4' | 'zstd' | undefined = e.payload.codec
    const limit: number | undefined = e.payload.limit
    // @ts-expect-error an unknown halt reason is not part of the event contract
    const unknownReason: 'unknown' = e.payload.reason
    void offset
    void reason
    void error
    void nextOffset
    void codec
    void limit
    void unknownReason
  }
})
consumer.on(consumer.events.POLL_INTERVAL_EXCEEDED, e => {
  const elapsed: number = e.payload.elapsedMs
  const isStatic: boolean = e.payload.isStatic
  const generationId: number | null = e.payload.generationId
  void elapsed
  void isStatic
  void generationId
})
consumer.on(consumer.events.HANDLER_WAIT_EXCEEDED, e => {
  const inFlight: number = e.payload.inFlightHandlers
  const waited: number = e.payload.waitedMs
  const memberId: string | null = e.payload.memberId
  void inFlight
  void waited
  void memberId
})
consumer.on(consumer.events.TOPIC_METADATA_STATUS, e => {
  const topic: string = e.payload.topic
  const groupId: string | null = e.payload.groupId
  if (e.payload.status === 'unavailable') {
    const code: 3 = e.payload.code
    const type: 'UNKNOWN_TOPIC_OR_PARTITION' = e.payload.type
    void code
    void type
  } else {
    const code: 0 = e.payload.code
    const type: null = e.payload.type
    void code
    void type
  }
  void topic
  void groupId
})
// The option and the deprecated alias both compile.
kafka.consumer({ groupId: 'g', maxPollInterval: 300000 })
kafka.consumer({ groupId: 'g', rebalanceTimeout: 60000 })
// A 2.2.4-shaped assigner literal still satisfies Assigner under strictFunctionTypes.
const legacyAssigner: Assigner = {
  name: 'legacy',
  version: 1,
  assign: async () => [],
  protocol: ({ topics }) => ({ name: 'legacy', metadata: Buffer.from(topics.join(',')) }),
}
void legacyAssigner
// The new built-ins are exported by name.
kafka.consumer({ groupId: 'g', partitionAssigners: [PartitionAssigners.cooperativeSticky] })
// GroupMember carries the optional static id.
const member: GroupMember = {
  memberId: 'm',
  memberMetadata: Buffer.alloc(0),
  groupInstanceId: null,
}
void member

// The two membership options and the prefetch knob compile.
kafka.consumer({ groupId: 'g', groupProtocol: 'consumer' })
kafka.consumer({ groupId: 'g', groupProtocol: 'consumer', groupRemoteAssignor: 'uniform' })
kafka.consumer({ groupId: 'g', groupProtocol: 'classic' })
kafka.consumer({ groupId: 'g', maxDecompressedBatchBytes: 4194304 })
// @ts-expect-error a number of bytes
kafka.consumer({ groupId: 'g', maxDecompressedBatchBytes: '4 MiB' })
kafka.consumer({ groupId: 'g', maxPrefetchBatches: 0 })
kafka.consumer({ groupId: 'g', maxPrefetchBatches: 1 })
// @ts-expect-error deeper prefetch is rejected at runtime, so it is a type error too
kafka.consumer({ groupId: 'g', maxPrefetchBatches: 2 })

// The regex subscription form.
const regexConsumer = kafka.consumer({ groupId: 'g', groupProtocol: 'consumer' })
regexConsumer.subscribe({ regex: '^orders-.*', fromBeginning: true })
// The two existing forms still compile.
regexConsumer.subscribe({ topics: ['t'], fromBeginning: false })
regexConsumer.subscribe({ topic: /^t-.*/ })
// @ts-expect-error a regex cannot be combined with topics; the runtime throws for this too
regexConsumer.subscribe({ regex: '^orders-.*', topics: ['t'] })
// @ts-expect-error nor with a single topic
regexConsumer.subscribe({ regex: '^orders-.*', topic: 't' })
// @ts-expect-error and the two topic forms stay mutually exclusive
regexConsumer.subscribe({ topic: 't', topics: ['t'] })

// The reset policy compiles on every subscribe form, and the error carries its reason.
regexConsumer.subscribe({ regex: '^orders-.*', offsetReset: 'by_duration:PT10M' })
regexConsumer.subscribe({ topics: ['t'], offsetReset: 'none' })
regexConsumer.subscribe({ topic: 't', offsetReset: 'earliest' })
// @ts-expect-error a duration is a string
regexConsumer.subscribe({ topics: ['t'], offsetReset: 600000 })
// @ts-expect-error not a policy
regexConsumer.subscribe({ topics: ['t'], offsetReset: 'sometimes' })
const noOffset = new KafkaJSNoOffsetError('x', { topic: 't', partition: 0, reason: 'no-offset' })
const noOffsetIsNonRetriable: KafkaJSNonRetriableError = noOffset
const noOffsetReason: 'no-offset' | 'offset-out-of-range' = noOffset.reason
const noOffsetPartition: number = noOffset.partition
// @ts-expect-error not a reason
new KafkaJSNoOffsetError('x', { topic: 't', partition: 0, reason: 'corrupt' })
void [noOffsetIsNonRetriable, noOffsetReason, noOffsetPartition]

// `groupRemoteAssignor: null` is the documented default and compiles under both protocols.
kafka.consumer({ groupId: 'g', groupRemoteAssignor: null })
kafka.consumer({ groupId: 'g', groupProtocol: 'consumer', groupRemoteAssignor: null })

// listGroups filters and the two new row fields.
const listGroupsOptions: ListGroupsOptions = { states: ['stable'], types: ['consumer'] }
admin.listGroups(listGroupsOptions).then(({ groups }) => {
  const state: string = groups[0].groupState
  // The union is open: a group type a newer broker introduces is passed through, so a consumer
  // reads it as a string and an exhaustive switch needs a default.
  const type: string = groups[0].groupType
  void state
  void type
})
admin.listGroups().then(({ groups }) => void groups)

// describeGroups keeps errorCode and adds the new fields.
admin.describeGroups(['g']).then(({ groups }) => {
  const group: GroupDescription = groups[0]
  const code: number = group.errorCode
  const state: ConsumerGroupState = group.state
  const epoch: number | null | undefined = group.groupEpoch
  const member: MemberDescription = group.members[0]
  const memberEpoch: number | null | undefined = member.memberEpoch
  const assignment: TopicPartitions[] | undefined = member.assignment
  void code
  void state
  void epoch
  void memberEpoch
  void assignment
})

// A 'Reconciling' state is assignable, and a made-up one is not.
const reconciling: ConsumerGroupState = 'Reconciling'
const assigning: ConsumerGroupState = 'Assigning'
void reconciling
void assigning
// @ts-expect-error not a group state
const notAState: ConsumerGroupState = 'Rebalancing'
void notAState

// The two event payloads.
regexConsumer.on(regexConsumer.events.GROUP_JOIN, e => {
  const membership: 'classic' | 'consumer' = e.payload.membershipProtocol
  const leader: string | null = e.payload.leaderId
  const assigner: string = e.payload.groupProtocol
  void membership
  void leader
  void assigner
})
regexConsumer.on(regexConsumer.events.REBALANCING, e => {
  const membership: 'classic' | 'consumer' = e.payload.membershipProtocol
  void membership
  if (e.payload.reason === 'assignment-changed' || e.payload.reason === 'fenced') {
    void e.payload.reason
  }
})

// The producer options: idempotent by default, the accumulator and the delivery deadline, and
// the retrier's deadline; every 2.2.4 form still compiles.
kafka.producer({ idempotent: true, maxInFlightRequests: 5 })
kafka.producer({ idempotent: false, transactionalId: 'tx', transactionTimeout: 30000 })
kafka.producer({ maxInFlightPerPartition: 1 })
kafka.producer({ maxInFlightPerPartition: 5 })
// @ts-expect-error maxInFlightPerPartition is a number of batches
kafka.producer({ maxInFlightPerPartition: '5' })
// @ts-expect-error maxInFlightPerPartition is at most 5
kafka.producer({ maxInFlightPerPartition: 6 })
// @ts-expect-error maxInFlightPerPartition is an integer
kafka.producer({ maxInFlightPerPartition: 1.5 })
kafka.producer({ linger: 5, batchSize: 16384, deliveryTimeout: 120000 })
kafka.producer({ linger: 0 })
kafka.producer({ retry: { retries: 5, maxTotalTime: 60000 } })
new Kafka({ brokers: ['localhost:9092'], retry: { maxTotalTime: 30000 } })
// @ts-expect-error linger is a number of milliseconds
kafka.producer({ linger: '5' })

// The uniform sticky partitioner, with its options or none.
kafka.producer({
  createPartitioner: Partitioners.UniformStickyPartitioner({ stickyBytes: 8192, ignoreKeys: true }),
})
kafka.producer({ createPartitioner: Partitioners.UniformStickyPartitioner() })
kafka.producer({ createPartitioner: Partitioners.UniformStickyPartitioner({ adaptive: true }) })
// @ts-expect-error adaptive is a boolean
Partitioners.UniformStickyPartitioner({ adaptive: 'yes' })
kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner })

// KIP-1123: the producer's rack and the opt-in to prefer the partitions led in it.
kafka.producer({ rackId: 'rack-a', rackAware: true })
kafka.producer({ rackId: 'rack-a' })
// @ts-expect-error rackId is a string
kafka.producer({ rackId: 7 })
// @ts-expect-error rackAware is a boolean
kafka.producer({ rackAware: 'yes' })

// groupMetadata() and the two sendOffsets shapes.
const runTransaction = async () => {
  const transactional = kafka.producer({ transactionalId: 'tx' })
  const metadata: ConsumerGroupMetadata = consumer.groupMetadata()
  const generationId: number = metadata.generationId
  const groupInstanceId: string | null = metadata.groupInstanceId
  void generationId
  void groupInstanceId
  const built: ConsumerGroupMetadata = {
    groupId: 'g',
    generationId: 1,
    memberId: 'member',
    groupInstanceId: null,
  }
  void built
  const offsets: TransactionOffsets['topics'] = [
    { topic, partitions: [{ partition: 0, offset: '5', leaderEpoch: 3, metadata: null }] },
  ]

  const transaction = await transactional.transaction()
  await transaction.sendOffsets({ consumerGroupMetadata: metadata, topics: offsets })
  await transaction.sendOffsets({ consumerGroupId: 'g', topics: offsets })
  // The 2.2.4 shape, partitions without a leader epoch.
  await transaction.sendOffsets({
    consumerGroupId: 'g',
    topics: [{ topic, partitions: [{ partition: 0, offset: '5' }] }],
  })
  // The 2.2.4 type, a value declared as Offsets with a group id.
  const legacy: Offsets & { consumerGroupId: string } = {
    consumerGroupId: 'g',
    topics: [{ topic, partitions: [{ partition: 0, offset: '5' }] }],
  }
  await transaction.sendOffsets(legacy)
  // @ts-expect-error both identifiers at once; the runtime throws for this too
  await transaction.sendOffsets({ consumerGroupMetadata: metadata, consumerGroupId: 'g', topics: offsets })
  // @ts-expect-error neither identifier
  await transaction.sendOffsets({ topics: offsets })
  await transaction.commit()

  await consumer.run({
    eachBatch: async ({ uncommittedOffsets }) => {
      const next = await transactional.transaction()
      // The uncommitted offsets of a batch are what sendOffsets takes.
      await next.sendOffsets({
        consumerGroupMetadata: consumer.groupMetadata(),
        topics: uncommittedOffsets().topics,
      })
      await next.commit()
    },
  })
}
runTransaction().catch(console.error)

// Every error carries its category, and the five classes exist.
const categoryOf = (error: KafkaJSError): KafkaJSErrorCategory => error.category
categoryOf(new KafkaJSError('x'))
const categories: KafkaJSErrorCategory[] = [
  'retriable',
  'refreshRetriable',
  'abortable',
  'applicationRecoverable',
  'invalidConfiguration',
]
void categories
const cause = new Error('cause')
const abortable: KafkaJSNonRetriableError = new KafkaJSTransactionAbortableError('x', { cause })
const recoverable: KafkaJSNonRetriableError = new KafkaJSApplicationRecoverableError('x')
const invalid: KafkaJSNonRetriableError = new KafkaJSInvalidConfigurationError('x', { cause })
const expired: KafkaJSNonRetriableError = new KafkaJSDeliveryTimeout('x', { cause })
const refresh: KafkaJSError = new KafkaJSRefreshRetriableError('x')
void [abortable, recoverable, invalid, expired, refresh]
const aggregateCategory: KafkaJSErrorCategory = new KafkaJSAggregateError('x', []).category
const rebalanceCategory: KafkaJSErrorCategory = new KafkaJSFetcherRebalanceError('x').category
void aggregateCategory
void rebalanceCategory
// @ts-expect-error not a category
const notACategory: KafkaJSErrorCategory = 'fatal'
void notACategory

// The error classes of a refused frame, a corrupt record batch and a refused commit.
const frameError = new KafkaJSInvalidFrameError('x', {
  broker: 'localhost:9092',
  size: -1,
  reason: 'negative',
})
const frameIsConnectionError: KafkaJSConnectionError = frameError
const frameReason: 'negative' | 'too-short' | 'too-large' | 'unreadable' = frameError.reason
const frameSize: number | null = frameError.size
const corruptError = new KafkaJSCorruptRecordError('x', { reason: 'length', offset: '42', cause })
const corruptIsNonRetriable: KafkaJSNonRetriableError = corruptError
const corruptReason:
  | 'length'
  | 'magic'
  | 'count'
  | 'control'
  | 'checksum'
  | 'decompressed-size'
  | 'decompression' = corruptError.reason
const boundError = new KafkaJSCorruptRecordError('x', {
  reason: 'decompressed-size',
  offset: '42',
  nextOffset: '50',
  codec: 'lz4',
  limit: 4194304,
})
const boundNext: string | undefined = boundError.nextOffset
const boundCodec: 'gzip' | 'snappy' | 'lz4' | 'zstd' | undefined = boundError.codec
const boundLimit: number | undefined = boundError.limit
// @ts-expect-error not a reason
new KafkaJSCorruptRecordError('x', { reason: 'bomb' })
const commitError = new KafkaJSCommitFailedError('x', { reason: 'membership-lost', cause })
const commitIsNonRetriable: KafkaJSNonRetriableError = commitError
const commitReason:
  | 'membership-lost'
  | 'poll-interval-exceeded'
  | 'stale-assignment'
  | 'assignment-refused' = commitError.reason
const commitCause: Error | undefined = commitError.cause
const commitType: string | undefined = commitError.type
const commitCode: number | string | undefined = commitError.code
const staleCommit = new KafkaJSCommitFailedError('x', { reason: 'stale-assignment' })
const staleCause: Error | undefined = staleCommit.cause
// @ts-expect-error not a reason
new KafkaJSInvalidFrameError('x', { reason: 'too-big' })
void [frameIsConnectionError, frameReason, frameSize, corruptIsNonRetriable, corruptReason]
void [boundNext, boundCodec, boundLimit]
void [commitIsNonRetriable, commitReason, commitCause, commitType, commitCode, staleCause]

// The error classes of a closed connection, a join that needs its member id, a broken invariant,
// an undecodable number, a refused topic creation and a consumer with no broker to fetch from.
const closedError = new KafkaJSConnectionClosedError('x', { host: 'localhost', port: 9092 })
const closedIsConnectionError: KafkaJSConnectionError = closedError
const closedBroker: string = closedError.broker
const closedHost: string | undefined = closedError.host
const closedPort: number | undefined = closedError.port
new KafkaJSConnectionClosedError('x')
const protocolSource = { type: 'MEMBER_ID_REQUIRED', code: 79, message: 'Member ID required' }
new KafkaJSMemberIdRequired(new Error('x'), { memberId: 'member-1' })
const memberIdError = new KafkaJSMemberIdRequired(protocolSource, { memberId: 'member-1' })
const memberIdIsProtocolError: KafkaJSProtocolError = memberIdError
const requiredMemberId: string = memberIdError.memberId
// @ts-expect-error the assigned member id is required
new KafkaJSMemberIdRequired(protocolSource)
const invariantError: KafkaJSNonRetriableError = new KafkaJSInvariantViolation('x')
const invariantHelpUrl: string | undefined = new KafkaJSInvariantViolation(new Error('x')).helpUrl
const varIntError: KafkaJSNonRetriableError = new KafkaJSInvalidVarIntError('x', { cause })
const longError: KafkaJSNonRetriableError = new KafkaJSInvalidLongError('x')
const createTopicError = new KafkaJSCreateTopicError(protocolSource, topic)
const createTopicIsProtocolError: KafkaJSProtocolError = createTopicError
const createTopicName: string | undefined = createTopicError.topic
const noBrokerError: KafkaJSError = new KafkaJSNoBrokerAvailableError()
// @ts-expect-error it takes no arguments
new KafkaJSNoBrokerAvailableError('x')
void [closedIsConnectionError, closedBroker, closedHost, closedPort]
void [memberIdIsProtocolError, requiredMemberId, invariantError, invariantHelpUrl]
void [varIntError, longError, createTopicIsProtocolError, createTopicName, noBrokerError]

// The aggregate says whether its children can be retried.
const aggregateRetriable: boolean = new KafkaJSAggregateError('x', ['y']).retriable
void aggregateRetriable

// A node id is a string, as `Object.keys` of the broker table makes it.
declare const cluster: Cluster
const nodeIds: string[] = cluster.getNodeIds()
// @ts-expect-error a node id never equals a number
void (nodeIds[0] === 1)

// The client option for the response-size limit.
new Kafka({ brokers: ['localhost:9092'], maxResponseSize: 1048576 })
new Kafka({ brokers: ['localhost:9092'], metadataClusterCheck: false })
// @ts-expect-error the cluster check is a boolean
new Kafka({ brokers: ['localhost:9092'], metadataClusterCheck: 'false' })

// KafkaJSLockTimeout stays exported.
new KafkaJSLockTimeout('lock')

// The retriable OAUTHBEARER provider failure is a KafkaJSError.
const oauthProviderError: KafkaJSError = new KafkaJSOAuthBearerProviderError('provider failed')

// The broker surface transactions use.
const useBroker = async (broker: Broker) => {
  await broker.fetch({
    topics: [{ topic, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1048576 }] }],
    checkCrcs: true,
    maxDecompressedBatchBytes: 4194304,
  })
  const offsets: TransactionOffsets['topics'] = [
    { topic, partitions: [{ partition: 0, offset: '5' }] },
  ]
  const level: number = broker.finalizedFeatures['transaction.version'].maxVersionLevel
  const featuresEpoch: number = broker.finalizedFeaturesEpoch
  void level
  void featuresEpoch
  const { producerId, producerEpoch } = await broker.initProducerId({
    transactionalId: 'tx',
    transactionTimeout: 60000,
    producerId: '1000',
    producerEpoch: 3,
  })
  const heldProducerId: string = producerId
  const heldProducerEpoch: number = producerEpoch
  void heldProducerId
  void heldProducerEpoch
  await broker.initProducerId({ transactionalId: null, transactionTimeout: 60000 })
  // The defaults: no transaction timeout, no producer id held.
  await broker.initProducerId({ transactionalId: 'tx' })
  await broker.initProducerId({})
  await broker.produce({ topicData: [], transactionalId: 'tx', transactionVersion: 2 })
  await broker.produce({ topicData: [], producerId: '1000', producerEpoch: 3 })
  await broker.produce({ topicData: [], producerId: 1000, producerEpoch: 3 })
  // @ts-expect-error only transaction versions 1 and 2 exist
  await broker.produce({ topicData: [], transactionalId: 'tx', transactionVersion: 3 })
  await broker.offsetFetch({ groupId: 'g', topics: [], requireStable: true })
  await broker.offsetFetch({ groupId: 'g', topics: [], memberId: null, memberEpoch: -1 })
  await broker.txnOffsetCommit({
    transactionalId: 'tx',
    groupId: 'g',
    producerId,
    producerEpoch,
    topics: [{ topic, partitions: [{ partition: 0, offset: '5', leaderEpoch: 3 }] }],
    generationId: 7,
    memberId: 'member',
    groupInstanceId: null,
    transactionVersion: 2,
  })
  // The defaults: an unfenced commit under transaction version 1.
  await broker.txnOffsetCommit({
    transactionalId: 'tx',
    groupId: 'g',
    producerId,
    producerEpoch,
    topics: offsets,
  })
  const ended = await broker.endTxn({
    transactionalId: 'tx',
    producerId,
    producerEpoch,
    transactionResult: true,
    transactionVersion: 2,
  })
  const bumped: string | undefined = ended.producerId
  void bumped
  // @ts-expect-error the producer id is a decimal string
  const bumpedAsNumber: number | undefined = ended.producerId
  void bumpedAsNumber
  // @ts-expect-error the pair is absent from an EndTxn response below v5
  void ended.producerId.length
  // @ts-expect-error likewise the epoch
  const bumpedEpoch: number = ended.producerEpoch
  void bumpedEpoch
  // @ts-expect-error only transaction versions 1 and 2 exist
  await broker.endTxn({ transactionalId: 'tx', producerId, producerEpoch, transactionResult: false, transactionVersion: 3 })
}
void useBroker

// Configuration administration: individual entries, the new resource types and sources.
const useConfigAdmin = async () => {
  const entries: IncrementalAlterConfigEntry[] = [
    { name: 'retention.ms', operation: AlterConfigOpTypes.SET, value: '60000' },
    { name: 'cleanup.policy', operation: AlterConfigOpTypes.APPEND, value: 'compact' },
    { name: 'cleanup.policy', operation: AlterConfigOpTypes.SUBTRACT, value: 'delete' },
    { name: 'retention.bytes', operation: AlterConfigOpTypes.DELETE },
    { name: 'retention.bytes', operation: AlterConfigOpTypes.DELETE, value: null },
  ]
  const result = await admin.incrementalAlterConfigs({
    validateOnly: true,
    resources: [{ type: ConfigResourceTypes.TOPIC, name: topic, configEntries: entries }],
  })
  const failed = result.resources.filter(({ errorCode }) => errorCode !== 0)
  const failure: string | null = failed[0].errorMessage
  const failedType: ConfigResourceTypes = failed[0].resourceType
  const failedName: string = failed[0].resourceName
  void [failure, failedType, failedName]
  // The cluster-wide default broker config is the BROKER resource with an empty name.
  await admin.incrementalAlterConfigs({
    resources: [{ type: ConfigResourceTypes.BROKER, name: '', configEntries: entries }],
  })
  // @ts-expect-error the resource type is a ConfigResourceTypes, not any number
  await admin.incrementalAlterConfigs({ resources: [{ type: 99, name: topic, configEntries: entries }] })
  // @ts-expect-error a SET needs a value
  const setWithoutValue: IncrementalAlterConfigEntry = { name: 'a', operation: AlterConfigOpTypes.SET }
  // A DELETE's value is ignored at run time.
  const deleteWithValue: IncrementalAlterConfigEntry = { name: 'a', operation: AlterConfigOpTypes.DELETE, value: 'x' }
  // @ts-expect-error the operation is an AlterConfigOpTypes
  const unknownOperation: IncrementalAlterConfigEntry = { name: 'a', operation: 9, value: 'x' }
  void [setWithoutValue, deleteWithValue, unknownOperation]
  // Entries kept in a variable without an annotation, or built by a helper, carry the whole enum.
  const stored = [
    { name: 'retention.ms', operation: AlterConfigOpTypes.SET, value: '60000' },
    { name: 'cleanup.policy', operation: AlterConfigOpTypes.APPEND, value: 'compact' },
  ]
  const entry = (name: string, operation: AlterConfigOpTypes, value: string) => ({ name, operation, value })
  await admin.incrementalAlterConfigs({
    resources: [
      { type: ConfigResourceTypes.TOPIC, name: topic, configEntries: stored },
      { type: ConfigResourceTypes.TOPIC, name: topic, configEntries: [entry('retention.ms', AlterConfigOpTypes.SET, '1')] },
    ],
  })
  // @ts-expect-error a resource has a name, which is empty for the cluster-wide default broker config
  await admin.incrementalAlterConfigs({ resources: [{ type: ConfigResourceTypes.BROKER, configEntries: entries }] })

  const described = await admin.describeConfigs({
    includeSynonyms: false,
    includeDocumentation: true,
    resources: [
      { type: ConfigResourceTypes.GROUP, name: 'group-id' },
      { type: ConfigResourceTypes.CLIENT_METRICS, name: 'metrics-subscription', configNames: ['interval.ms'] },
    ],
  })
  const described0 = described.resources[0].configEntries[0]
  const configType: ConfigTypes | undefined = described0.configType
  const documentation: string | null | undefined = described0.documentation
  const configSource: ConfigSource = ConfigSource.GROUP_CONFIG
  const metricsSource: ConfigSource = ConfigSource.CLIENT_METRICS_CONFIG
  const passwordType: ConfigTypes = ConfigTypes.PASSWORD
  void [configType, documentation, configSource, metricsSource, passwordType]

  await admin.createAcls({
    acl: [
      {
        resourceType: AclResourceTypes.USER,
        resourceName: 'User:bob',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:alice',
        host: '*',
        operation: AclOperationTypes.ALTER,
        permissionType: AclPermissionTypes.ALLOW,
      },
    ],
  })
}
void useConfigAdmin

// What the new result types may hold: every nullable and optional field in its other state.
const noTopicId: ITopicMetadata = { name: topic, partitions: [] }
const nullTopicId: ITopicMetadata = { name: topic, partitions: [], topicId: null, isInternal: false }
const trackedElr: PartitionMetadata = {
  partitionErrorCode: 0,
  partitionId: 0,
  leader: 1,
  replicas: [1],
  isr: [1],
  leaderEpoch: 3,
  eligibleLeaderReplicas: [1],
  lastKnownElr: [],
}
const untrackedElr: PartitionMetadata = { ...trackedElr, eligibleLeaderReplicas: null, lastKnownElr: null }
const undocumented: ConfigEntries = {
  configName: 'a',
  configValue: 'b',
  isDefault: true,
  configSource: ConfigSource.DEFAULT_CONFIG,
  isSensitive: false,
  readOnly: false,
  configSynonyms: [],
  configType: ConfigTypes.STRING,
  documentation: null,
}
const unmessaged: IncrementalAlterConfigsResult = {
  resources: [{ errorCode: 0, errorMessage: null, resourceType: ConfigResourceTypes.TOPIC, resourceName: topic }],
}
const removed: RemoveMembersResult = [{ memberId: 'm', groupInstanceId: null, errorCode: 0, error: null }]
const undescribed: DescribeTopicPartitionsPartition = {
  errorCode: 0,
  partitionIndex: 0,
  leaderId: 1,
  leaderEpoch: 0,
  replicaNodes: [1],
  isrNodes: [1],
  eligibleLeaderReplicas: null,
  lastKnownElr: null,
  offlineReplicas: [],
}
// A topic the broker cannot describe comes back with the all-zero id, which reads as null; the schema also allows a null name.
const unauthorized: DescribeTopicPartitionsTopic = {
  errorCode: 29,
  name: null,
  topicId: null,
  isInternal: false,
  partitions: [],
  topicAuthorizedOperations: 0,
}
const lastPage: Awaited<ReturnType<Broker['describeTopicPartitions']>> = {
  throttleTime: 0,
  clientSideThrottleTime: 0,
  topics: [unauthorized],
  nextCursor: null,
}
const staticLeft: Awaited<ReturnType<Broker['leaveGroup']>> = {
  throttleTime: 0,
  clientSideThrottleTime: 0,
  errorCode: 0,
  members: [{ memberId: '', groupInstanceId: null, errorCode: 0 }],
}
// The entry of a describeConfigs answer below DescribeConfigs v3 has neither new key.
const bareEntry: ConfigEntries = {
  configName: 'a',
  configValue: 'b',
  isDefault: true,
  configSource: ConfigSource.DEFAULT_CONFIG,
  isSensitive: false,
  readOnly: false,
  configSynonyms: [],
}
void [noTopicId, nullTopicId, trackedElr, untrackedElr, undocumented, unmessaged, removed, undescribed]
void [unauthorized, lastPage, staticLeft, bareEntry]

// Removing members of a group, and what a failed topic call reports.
const useGroupAndTopicAdmin = async () => {
  const everyone = await admin.removeMembersFromConsumerGroup({ groupId: 'g' })
  const some = await admin.removeMembersFromConsumerGroup({
    groupId: 'g',
    members: [{ groupInstanceId: 'instance-1' }],
    reason: 'the instance is gone',
  })
  await admin.removeMembersFromConsumerGroup({ groupId: 'g', reason: null })
  // @ts-expect-error a member is named by its groupInstanceId
  await admin.removeMembersFromConsumerGroup({ groupId: 'g', members: [{}] })
  const refused = [...everyone, ...some].filter(({ error }) => error !== null)
  const refusedType: string | undefined = refused[0].error?.type
  const memberId: string = refused[0].memberId
  const instance: string | null = refused[0].groupInstanceId
  const code: number = refused[0].errorCode
  void [refusedType, memberId, instance, code]

  try {
    await admin.deleteTopics({ topics: [topic] })
  } catch (error) {
    if (error instanceof KafkaJSProtocolError) {
      const rows: Array<{ topic: string; errorCode: number }> | undefined = error.topicErrors
      const message: string | null | undefined = error.topicErrors?.[0].errorMessage
      const rowTopicId: string | null | undefined = error.topicErrors?.[0].topicId
      void [rows, message, rowTopicId]
      // @ts-expect-error a row names a topic, never a partition
      void error.topicErrors?.[0].partition
    }
  }

  const described = await admin.fetchTopicMetadata({ topics: [topic], useDescribeTopicPartitions: true })
  const first = described.topics[0]
  const topicId: string | null | undefined = first.topicId
  const isInternal: boolean | undefined = first.isInternal
  const partition = first.partitions[0]
  const epoch: number | undefined = partition.leaderEpoch
  const eligible: number[] | null | undefined = partition.eligibleLeaderReplicas
  const lastKnown: number[] | null | undefined = partition.lastKnownElr
  void [topicId, isInternal, epoch, eligible, lastKnown]
  // Without topics the option takes the Metadata path, as it does without the option.
  await admin.fetchTopicMetadata({ useDescribeTopicPartitions: true })
  await admin.fetchTopicMetadata({ topics: [topic] })
  await admin.fetchTopicMetadata()
  // @ts-expect-error the option is a boolean
  await admin.fetchTopicMetadata({ topics: [topic], useDescribeTopicPartitions: 'yes' })
}
void useGroupAndTopicAdmin

// Leaving the group when the consumer disconnects.
const useDisconnect = async () => {
  await consumer.disconnect()
  await consumer.disconnect({})
  await consumer.disconnect({ leaveGroup: true })
  await consumer.disconnect({ leaveGroup: false })
  // The 2.2.4 pattern: disconnect is handed to a signal handler, which passes the signal name.
  const onSignal: (signal: 'SIGTERM') => void = consumer.disconnect
  void onSignal
  // The parameters of an overloaded function come from its last signature: none, as in 2.2.4.
  const noParameters: Parameters<Consumer['disconnect']> = []
  // A wrapper that forwards an options argument it may not have.
  const forwarded = (options?: { leaveGroup?: boolean }) => consumer.disconnect(options)
  void [noParameters, forwarded]
  // @ts-expect-error a boolean is not an options object (the runtime ignores it)
  await consumer.disconnect(true)
  // @ts-expect-error leaveGroup is a boolean
  await consumer.disconnect({ leaveGroup: 'yes' })
  await consumer.stop()
}
void useDisconnect

// The broker methods behind the new admin calls and the group and offset additions.
const useBrokerAdditions = async (broker: Broker) => {
  const incremental = await broker.incrementalAlterConfigs({
    validateOnly: false,
    resources: [
      {
        type: ConfigResourceTypes.TOPIC,
        name: topic,
        configEntries: [{ name: 'retention.ms', operation: AlterConfigOpTypes.SET, value: '1' }],
      },
    ],
  })
  const incrementalCode: number = incremental.resources[0].errorCode
  const incrementalThrottle: number = incremental.clientSideThrottleTime
  void [incrementalCode, incrementalThrottle]
  const bare = await broker.incrementalAlterConfigs({
    resources: [{ type: ConfigResourceTypes.TOPIC, name: topic, configEntries: [] }],
  })
  const bareThrottle: number = bare.throttleTime
  void bareThrottle
  await broker.describeConfigs({ resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }] })
  await broker.describeConfigs({
    resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }],
    includeSynonyms: true,
    includeDocumentation: true,
  })

  const page = await broker.describeTopicPartitions({
    topics: [topic],
    responsePartitionLimit: 100,
    cursor: { topicName: topic, partitionIndex: 3 },
  })
  await broker.describeTopicPartitions({ topics: [topic] })
  await broker.describeTopicPartitions({ topics: [topic], cursor: null })
  const next: { topicName: string; partitionIndex: number } | null = page.nextCursor
  const described = page.topics[0]
  const describedId: string | null = described.topicId
  const describedName: string | null = described.name
  const describedPartition = described.partitions[0]
  const leaderId: number = describedPartition.leaderId
  const eligible: number[] | null = describedPartition.eligibleLeaderReplicas
  const authorized: number = described.topicAuthorizedOperations
  void [next, describedId, describedName, leaderId, eligible, authorized]

  // One member, which throws the first member's error; or several, which report each member.
  await broker.leaveGroup({ groupId: 'g', memberId: 'm', groupInstanceId: null, reason: 'closing' })
  await broker.leaveGroup({ groupId: 'g' })
  const left = await broker.leaveGroup({
    groupId: 'g',
    members: [{ memberId: '', groupInstanceId: 'instance-1', reason: null }, { memberId: 'm2' }],
  })
  const memberCode: number = left.members[0].errorCode
  const memberInstance: string | null = left.members[0].groupInstanceId
  void [memberCode, memberInstance]
  // @ts-expect-error a batch member has a memberId, which is empty to name a static member by instance id
  await broker.leaveGroup({ groupId: 'g', members: [{ groupInstanceId: 'instance-1' }] })
  // @ts-expect-error the batch form and the single-member fields exclude each other
  await broker.leaveGroup({ groupId: 'g', memberId: 'm', members: [] })
  await broker.syncGroup({
    groupId: 'g',
    generationId: 1,
    memberId: 'm',
    groupInstanceId: null,
    groupAssignment: [{ memberId: 'm', memberAssignment: Buffer.alloc(0) }],
    protocolType: 'consumer',
    protocolName: 'RoundRobinAssigner',
    sessionTimeout: 30000,
    rebalanceTimeout: 60000,
  })
  await broker.syncGroup({ groupId: 'g', generationId: 1, memberId: 'm', groupAssignment: [] })

  await broker.offsetCommit({
    groupId: 'g',
    groupGenerationId: 1,
    memberId: 'm',
    topics: [
      {
        topic,
        topicId: '01020304-0506-0708-090a-0b0c0d0e0f10',
        partitions: [{ partition: 0, offset: '5' }],
      },
      { topic, topicId: null, partitions: [{ partition: 0, offset: '5' }] },
    ],
  })
  await broker.offsetFetch({
    groupId: 'g',
    topics: [{ topic, topicId: '01020304-0506-0708-090a-0b0c0d0e0f10', partitions: [{ partition: 0, offset: '0' }] }],
  })
  await broker.offsetFetch({ groupId: 'g', topics: [{ topic, topicId: null, partitions: [{ partition: 0, offset: '0' }] }] })
}
void useBrokerAdditions

// Compression levels are optional and available on both the producer and direct broker API.
const producerWithCompressionLevels = new Kafka({ brokers: ['localhost:9092'] }).producer({
  compressionLevels: { gzip: 9, zstd: 7 },
})
void producerWithCompressionLevels
declare const compressionLevelBroker: import('./index').Broker
compressionLevelBroker.produce({
  topicData: [], compression: CompressionTypes.GZIP, compressionLevel: 1,
})

const deliveryEvidence = new KafkaJSDeliveryTimeout('delivery deadline passed', {
  cause: new Error('last failure'),
  outcome: 'unknown',
})
const maybeDelivered: 'unsent' | 'unknown' | undefined = deliveryEvidence.outcome
new KafkaJSDeliveryTimeout('retry deadline passed')
// @ts-expect-error an outcome is a transmission classification
new KafkaJSDeliveryTimeout('delivery deadline passed', { outcome: 'sent' })

// The producer's buffer: its two options and the two errors its refusals reject with.
kafka.producer({ bufferMemory: 33554432, maxBlockMs: 60000 })
kafka.producer({ bufferMemory: Number.MAX_SAFE_INTEGER, maxBlockMs: 0 })
// @ts-expect-error bufferMemory is a number of bytes
kafka.producer({ bufferMemory: '32m' })
const exhausted = new KafkaJSBufferExhaustedError('no room', {
  reason: 'queue-full',
  requested: 600,
  available: 0,
  capacity: 1024,
  waitedMs: 0,
})
const exhaustedIsRetriableClass: KafkaJSError = exhausted
const exhaustedReason: 'timeout' | 'queue-full' = exhausted.reason
const exhaustedFields: number[] = [
  exhausted.requested,
  exhausted.available,
  exhausted.capacity,
  exhausted.waitedMs,
]
// @ts-expect-error not a reason
new KafkaJSBufferExhaustedError('x', { reason: 'full', requested: 1, available: 0, capacity: 1, waitedMs: 0 })
const tooLarge = new KafkaJSRecordTooLargeError('never fits', {
  reason: 'bufferMemory',
  scope: 'record',
  size: 2048,
  limit: 1024,
  topic: 'topic-a',
})
const tooLargeIsNonRetriable: KafkaJSNonRetriableError = tooLarge
const tooLargeType: 'MESSAGE_TOO_LARGE' = tooLarge.type
const tooLargeCode: 10 = tooLarge.code
const tooLargeScope: 'record' | 'send' = tooLarge.scope
const tooLargeTopic: string | undefined = tooLarge.topic
new KafkaJSRecordTooLargeError('never fits', { reason: 'bufferMemory', scope: 'send', size: 2048, limit: 1024 })
// @ts-expect-error not a scope
new KafkaJSRecordTooLargeError('x', { reason: 'bufferMemory', scope: 'batch', size: 1, limit: 0 })
const narrowed = (error: KafkaJSError) => {
  if (error.name === 'KafkaJSBufferExhaustedError') return (error as KafkaJSBufferExhaustedError).waitedMs
  if (error instanceof KafkaJSRecordTooLargeError) return error.size
  return 0
}
void [exhaustedIsRetriableClass, exhaustedReason, exhaustedFields]
void [tooLargeIsNonRetriable, tooLargeType, tooLargeCode, tooLargeScope, tooLargeTopic, narrowed]

// The request-size bound and its refusal.
kafka.producer({ maxRequestSize: 1048576 })
kafka.producer({ maxRequestSize: 2147483647, transactionalId: 'tx' })
// @ts-expect-error maxRequestSize is a number of bytes
kafka.producer({ maxRequestSize: '1m' })
const requestTooLarge = new KafkaJSRecordTooLargeError('never fits a request', {
  reason: 'maxRequestSize',
  scope: 'record',
  size: 1048577,
  limit: 1048409,
  topic: 'topic-a',
})
const tooLargeReason: 'maxRequestSize' | 'bufferMemory' = requestTooLarge.reason
// @ts-expect-error not a reason
new KafkaJSRecordTooLargeError('x', { reason: 'frame', scope: 'record', size: 1, limit: 0 })
void [tooLargeReason]



// Producer lifecycle calls preserve the signal handler and no-argument parameter tuple.
const lifecycleProducer = new Kafka({ brokers: ['localhost:9092'] }).producer({ metadataMaxIdle: 5000 })
void lifecycleProducer.flush()
void lifecycleProducer.flush({ timeout: 0 })
void lifecycleProducer.flush({ timeout: 2147483647 })
void lifecycleProducer.disconnect({ timeout: 0 })
process.on('SIGTERM', lifecycleProducer.disconnect)
const noCloseArguments: Parameters<Producer['disconnect']> = []
void noCloseArguments
const closeEvidence = new KafkaJSProducerClosedError('closed', { outcome: 'unknown' })
const closeOutcome: 'unsent' | 'unknown' = closeEvidence.outcome
void closeOutcome

// @ts-expect-error the close outcome is required
new KafkaJSProducerClosedError('closed', {})
// @ts-expect-error transmission evidence is readonly
closeEvidence.outcome = 'unsent'

new Kafka({ brokers: ['localhost:9092'] }).producer({ metadataMaxIdle: 5000 })
new Kafka({ brokers: ['localhost:9092'] }).producer({ metadataMaxIdle: 2147483647 })

const unionAssignerContract: kafkajs.Assigner = {
  name: 'union-contract',
  version: 0,
  async assign({ members, topics, groupTopics, groupTopicMetadata }) {
    const names: string[] = groupTopics ?? topics
    const rows: PartitionMetadata[] = groupTopicMetadata?.get(names[0]) ?? []
    void members
    void rows
    if (groupTopicMetadata) {
      // @ts-expect-error A supplied group snapshot is readonly.
      groupTopicMetadata.set('orders', [])
    }
    return []
  },
  protocol() {
    return { name: 'union-contract', metadata: Buffer.alloc(0) }
  },
}
void unionAssignerContract.assign({ members: [], topics: [] })
void unionAssignerContract.assign({
  members: [],
  topics: ['orders'],
  groupTopics: ['orders'],
  groupTopicMetadata: new Map<string, PartitionMetadata[]>(),
})

// Range rack matching is opt-in and the factory sees a boolean.
kafka.consumer({ groupId: 'rack-range', rackAwareAssignment: true })
kafka.consumer({ groupId: 'rack-range', rackAwareAssignment: false })
// @ts-expect-error the rack-aware option is a boolean
kafka.consumer({ groupId: 'rack-range', rackAwareAssignment: 'true' })

const rackFactory: kafkajs.PartitionAssigner = ({ rackAware, ...config }) => {
  const enabled: boolean = rackAware ?? false
  void enabled
  return PartitionAssigners.range({ ...config, rackAware })
}
kafka.consumer({ groupId: 'custom-rack-range', partitionAssigners: [rackFactory], rackAwareAssignment: true })

{
  const kafka = new Kafka({ brokers: ['unused:9092'] })
  const direct: import('.').DirectConsumerConfig = {}
  const grouped: import('.').ConsumerConfig = { groupId: 'typed-group' }
  const configs: Parameters<Kafka['consumer']>[0][] = [direct, grouped, { groupId: undefined }]
  for (const config of configs) kafka.consumer(config)
  const consumer = kafka.consumer(direct)
  consumer.assign([{ topic: '__proto__', partitions: [0, 2147483647] }], {
    offsetReset: 'by_duration:PT0.000000001S',
  })
  consumer.assign([{ topic: 'records', partitions: [0] }], {
    offsetReset: 'earliest',
    fromBeginning: true,
  })
  consumer.unsubscribe()
  const assignment: import('.').TopicPartitions[] = consumer.assignment()
  const subscription: string[] = consumer.subscription()
  const position: Promise<string> = consumer.position({ topic: 'records', partition: 0 })
  const committed: Promise<import('.').ConsumerCommittedOffset[]> = consumer.committed([])
  const group: import('.').ConsumerGroupMetadata = consumer.groupMetadata()
  const noParameters: Parameters<typeof consumer.disconnect> = []
  consumer.disconnect()
  consumer.disconnect({ leaveGroup: true })
  process.on('SIGTERM', consumer.disconnect)
  // @ts-expect-error groupId is still required on the grouped configuration
  const invalidGrouped: import('.').ConsumerConfig = {}
  // @ts-expect-error runtime and declarations reject null group identity
  kafka.consumer({ groupId: null })
  // @ts-expect-error offsets are returned as decimal strings
  const invalidPosition: Promise<number> = consumer.position({ topic: 'records', partition: 0 })
  // @ts-expect-error reset policy must use a declared string form
  consumer.assign([{ topic: 'records', partitions: [0] }], { offsetReset: 1 })
  const corrupt = new KafkaJSCorruptRecordError('bad', {
    reason: 'decompression',
    offset: '12',
    codec: 'gzip',
    limit: 1024,
    nextOffset: '18',
  })
  const none = new KafkaJSNoOffsetError('missing', {
    topic: 'records',
    partition: 0,
    reason: 'no-offset',
  })
  const inherited: import('.').ConsumerPartitionHaltedEventPayload = {
    groupId: 'typed-group',
    memberId: 'member',
    topic: 'records',
    partition: 0,
    reason: 'decompression',
    offset: '12',
    error: corrupt,
    codec: 'gzip',
    limit: 1024,
    nextOffset: '18',
  }
  const missing: import('.').ConsumerPartitionHaltedEventPayload = {
    groupId: null,
    memberId: '',
    topic: 'records',
    partition: 0,
    reason: 'no-offset',
    offset: null,
    error: none,
  }
  const outside: import('.').ConsumerPartitionHaltedEventPayload = {
    groupId: null,
    memberId: '',
    topic: 'records',
    partition: 0,
    reason: 'offset-out-of-range',
    offset: '99',
    error: none,
  }
  /** @param {import('.').ConsumerPartitionHaltedEventPayload} payload actual event payload */
  const narrow = (payload: import('.').ConsumerPartitionHaltedEventPayload): void => {
    const id: string | null = payload.groupId
    if (payload.reason === 'no-offset') {
      const offset: null = payload.offset
      const error: KafkaJSNoOffsetError = payload.error
      void [offset, error, id]
    } else if (payload.reason === 'offset-out-of-range') {
      const offset: string | null = payload.offset
      const error: KafkaJSNoOffsetError = payload.error
      void [offset, error]
    } else {
      const offset: string = payload.offset
      const codec: 'gzip' | 'snappy' | 'lz4' | 'zstd' | undefined = payload.codec
      const error: KafkaJSCorruptRecordError = payload.error
      const limit: number | undefined = payload.limit
      const next: string | undefined = payload.nextOffset
      void [offset, codec, error, limit, next]
    }
  }
  narrow(inherited)
  narrow(missing)
  narrow(outside)
  consumer.on(consumer.events.CRASH, (event) => {
    const id: string | null = event.payload.groupId
    void id
  })
  consumer.on(consumer.events.PARTITION_HALTED, (event) => narrow(event.payload))
  void [
    assignment,
    subscription,
    position,
    committed,
    group,
    noParameters,
    invalidGrouped,
    invalidPosition,
  ]
}

import {
  ConsumerRebalanceListener as AwaitedListener,
  KafkaJSRebalanceListenerError as ListenerFailure,
} from './index'
{
  const hookConsumer = new Kafka({ brokers: ['localhost:1'] }).consumer({ groupId: 'hooks' })
  const listener: AwaitedListener = {
    onPartitionsAssigned: async (payload) => {
      const member: string | null = payload.memberId
      const generation: number | null = payload.generationId
      void member
      void generation
      void payload.partitions
    },
  }
  void hookConsumer.run({ rebalanceListener: listener })
  void hookConsumer.enforceRebalance('external offsets changed')
  const error = new ListenerFailure('callback', {
    hook: 'onPartitionsAssigned',
    reason: 'threw',
    cause: new Error(),
    thrownValue: Symbol('store'),
  })
  const cause: Error = error.cause
  const original: unknown = error.thrownValue
  void cause
  void original
  // @ts-expect-error callback must be a function
  hookConsumer.run({ rebalanceListener: { onPartitionsLost: 1 } })
  // @ts-expect-error reason must be a string
  hookConsumer.enforceRebalance(5)
}

import {
  ConsumerAssignOptions,
  ConsumerCommittedOffset,
  ConsumerOffsetReset,
  ConsumerPartitionHaltedBase,
  ConsumerRebalancePayload,
} from './index'
{
  const resets: ConsumerOffsetReset[] = ['earliest', 'latest', 'none', 'by_duration:PT10M']
  const assignOptions: ConsumerAssignOptions = { fromBeginning: true, offsetReset: resets[0] }
  const payload: ConsumerRebalancePayload = { groupId: 'g', memberId: null, generationId: null, partitions: [] }
  const base: ConsumerPartitionHaltedBase = { groupId: null, memberId: '', topic: 't', partition: 0 }
  const row: ConsumerCommittedOffset = { topic: 't', partition: 0, offset: null, metadata: null }
  const offset: string | null = row.offset
  const metadata: string | null = row.metadata
  const listenerFailure = new ListenerFailure('callback', {
    hook: 'onPartitionsRevoked',
    reason: 'timeout',
    cause: new Error(),
  })
  const hook: 'onPartitionsRevoked' | 'onPartitionsAssigned' | 'onPartitionsLost' = listenerFailure.hook
  const reason: 'threw' | 'timeout' = listenerFailure.reason
  const name: string = listenerFailure.name
  void [resets, assignOptions, payload, base, offset, metadata, hook, reason, name]
  // @ts-expect-error a reset policy outside the declared forms
  const invalidReset: ConsumerOffsetReset = 'sometimes'
  // @ts-expect-error the duration form needs its prefix
  const invalidDuration: ConsumerOffsetReset = 'PT10M'
  void [invalidReset, invalidDuration]
}

/**
 * Checks bounded consumer close without changing the legacy signal signature.
 * @param target consumer whose overloads are checked
 * @returns resolved when the accepted examples have closed
 */
async function useBoundedDisconnect(target: import('./index').Consumer): Promise<void> {
  await target.disconnect({ timeout: 0 })
  await target.disconnect({ timeout: 2147483647, leaveGroup: false })
  await target.disconnect({ timeout: undefined, leaveGroup: true })
  const signal: (name: 'SIGTERM') => void = target.disconnect
  const parameters: Parameters<typeof target.disconnect> = []
  void signal
  void parameters
  // @ts-expect-error Timeout is a millisecond number.
  await target.disconnect({ timeout: '1000' })
  // @ts-expect-error Leave choice remains boolean.
  await target.disconnect({ timeout: 1000, leaveGroup: 'yes' })
}
void useBoundedDisconnect

{
  kafka.consumer({ groupId: 'sessions', fetchSessions: true })
  kafka.consumer({ groupId: 'sessions', fetchSessions: false })
  kafka.consumer({ fetchSessions: true })
  const config: Parameters<Kafka['consumer']>[0] = { fetchSessions: false }
  kafka.consumer(config)
  // @ts-expect-error fetchSessions accepts only booleans
  kafka.consumer({ groupId: 'sessions', fetchSessions: 'true' })
}

const setupOptions: kafkajs.KafkaConfig = {
  brokers: ['localhost:9092'],
  connectionTimeout: 1000,
  connectionTimeoutMax: 30000,
  reconnectBackoff: 50,
  reconnectBackoffMax: 1000,
  authenticationTimeout: 10000,
}
const setupConstructor: ConstructorParameters<typeof Kafka> = [setupOptions]
new Kafka(...setupConstructor)
// @ts-expect-error New timeout maximum accepts numbers only.
const invalidSetupMaximum: kafkajs.KafkaConfig = { brokers: [], connectionTimeoutMax: '30000' }
// @ts-expect-error Backoff options accept numbers only.
const invalidSetupBackoff: kafkajs.KafkaConfig = { brokers: [], reconnectBackoff: null }

// OAUTH BEARER HELPERS
const helperOptions: OAuthBearerHelperOptions = {
  timeout: 5000,
  maxRetryTime: 8000,
  retry: { initial: 100, max: 10000 },
  refreshWindow: 0.8,
  refreshJitter: 0.05,
  minRefreshPeriod: 60000,
  refreshBuffer: 300000,
  clockSkew: 30000,
  extensions: { trace: 'one' },
  allowInsecure: false,
  fetch,
}
const helperProvider: OAuthBearerTokenProvider = oauthBearer.clientCredentials({
  ...helperOptions,
  tokenEndpointUrl: 'https://issuer.example/token',
  clientId: 'id',
  clientSecret: 'secret',
  scope: 'read',
})
const bareCallback: () => Promise<kafkajs.OauthbearerProviderResponse> = helperProvider
const signedAssertion: AssertionSupplier = oauthBearer.signAssertion({
  privateKey: Buffer.from('pem'),
  algorithm: 'ES256',
  claims: { iss: 'id', sub: 'id', aud: ['issuer'], tenant: { region: 'eu' } },
  expiresIn: 300,
  notBefore: 60,
  jti: true,
  keyId: 'key-one',
  passphrase: 'phrase',
})
declare const keyObject: import('crypto').KeyObject
const fileKeyAssertion: AssertionSupplier = oauthBearer.signAssertion({ privateKey: { file: 'key.pem' } })
const objectKeyAssertion: kafkajs.AssertionSupplier = kafkajs.oauthBearer.signAssertion({ privateKey: keyObject })
const asyncAssertion: AssertionSupplier = async () => 'header.payload.signature'
oauthBearer.clientCredentials({ tokenEndpointUrl: 'https://issuer.example/token', clientId: 'id', clientAssertion: signedAssertion })
oauthBearer.jwtBearer({ ...helperOptions, tokenEndpointUrl: 'https://issuer.example/token', assertion: asyncAssertion })
const fileProvider: kafkajs.OAuthBearerTokenProvider = kafkajs.oauthBearer.fileToken({ path: 'access.jwt', clockSkew: 1000 })
const closeResult: void = fileProvider.close()
const helperResponse: Promise<kafkajs.OauthbearerProviderResponse> = helperProvider()
const extensionValue: Promise<string | undefined> = helperResponse.then((response) => response.extensions?.trace)
const legacyCallback: kafkajs.SASLOptions = {
  mechanism: 'oauthbearer',
  oauthBearerProvider: async () => ({ value: 'token', extensions: { trace: 'one' } }),
}
const helperCallback: kafkajs.SASLOptions = { mechanism: 'oauthbearer', oauthBearerProvider: helperProvider }
const authzCallback: kafkajs.SASLOptions = { mechanism: 'oauthbearer', oauthBearerProvider: helperProvider, authorizationIdentity: 'principal' }
// @ts-expect-error secret and assertion are exclusive
oauthBearer.clientCredentials({ tokenEndpointUrl: 'https://issuer.example/token', clientId: 'id', clientSecret: 'secret', clientAssertion: signedAssertion })
// @ts-expect-error one credential form is required
oauthBearer.clientCredentials({ tokenEndpointUrl: 'https://issuer.example/token', clientId: 'id' })
// @ts-expect-error a bare callback has no helper lifecycle
bareCallback.close()
// @ts-expect-error the algorithm is a closed union
oauthBearer.signAssertion({ privateKey: 'pem', algorithm: 'HS256' })
// @ts-expect-error extension values are strings
oauthBearer.fileToken({ path: 'access.jwt', extensions: { trace: 1 } })
void fileKeyAssertion
void objectKeyAssertion
void closeResult
void extensionValue
void legacyCallback
void helperCallback

// Idle connection configuration remains optional in constructor inference.
const idleConnectionConfig: ConstructorParameters<typeof Kafka>[0] = { brokers: ['localhost:9092'], connectionsMaxIdle: 0 }
new Kafka(idleConnectionConfig)
const idleConnectionArgs: ConstructorParameters<typeof Kafka> = [idleConnectionConfig]
new Kafka(...idleConnectionArgs)
new Kafka({ brokers: ['localhost:9092'], connectionsMaxIdle: 2147483647 })
// @ts-expect-error new idle durations do not accept numeric strings
new Kafka({ brokers: ['localhost:9092'], connectionsMaxIdle: '1000' })


// Admin option overloads preserve the original tuple-based wrappers.
type AdminTupleEqual<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type AdminTupleAssert<T extends true> = T
type AdminListTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['listTopics']>, []>>
type AdminGroupTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['describeGroups']>, [groupIds: string[]]>>
type AdminDeleteGroupTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['deleteGroups']>, [groupIds: string[]]>>
type AdminOffsetsTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['fetchTopicOffsets']>, [topic: string]>>
type AdminTimestampTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['fetchTopicOffsetsByTimestamp']>, [topic: string, timestamp?: number]>>
type AdminClusterTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['describeCluster']>, []>>
type AdminDisconnectTuple = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['disconnect']>, []>>
declare const deadlineAdmin: kafkajs.Admin
const adminDeadlineConfig: kafkajs.AdminConfig = { apiTimeout: 2147483647 }
const adminCallBudget: kafkajs.ApiTimeoutOption = { apiTimeout: 1 }
deadlineAdmin.listTopics(adminCallBudget)
deadlineAdmin.describeGroups(['g'], { apiTimeout: 5, includeAuthorizedOperations: true })
deadlineAdmin.deleteGroups(['g'], adminCallBudget)
deadlineAdmin.fetchTopicOffsets('t', adminCallBudget)
deadlineAdmin.fetchTopicOffsetsByTimestamp('t', 1, adminCallBudget)
deadlineAdmin.describeCluster(adminCallBudget)
deadlineAdmin.fetchTopicMetadata({ topics: ['t'], includeTopicAuthorizedOperations: true, apiTimeout: 10 })
deadlineAdmin.createTopics({ topics: [{ topic: 't' }], timeout: 30000, apiTimeout: 5000 })

// DeleteGroups v3 answers a message per group: text, null, or absent from an older broker; never a number.
const deleteGroupsWithText: kafkajs.DeleteGroupsResult = { groupId: 'g', errorCode: 134, errorMessage: 'cleanup failed' }
const deleteGroupsWithNull: kafkajs.DeleteGroupsResult = { groupId: 'g', errorCode: 0, errorMessage: null }
const deleteGroupsWithoutMessage: kafkajs.DeleteGroupsResult = { groupId: 'g', errorCode: 0 }
// @ts-expect-error the broker's message is text, never a number
const deleteGroupsWithNumber: kafkajs.DeleteGroupsResult = { groupId: 'g', errorCode: 134, errorMessage: 7 }
declare const deleteGroupsFailure: kafkajs.KafkaJSDeleteGroupsError
const failedGroupMessage: string | null | undefined = deleteGroupsFailure.groups[0].errorMessage
process.on('SIGTERM', deadlineAdmin.disconnect)
const oldAdminTupleWrapper = (...args: Parameters<kafkajs.Admin['describeGroups']>) => deadlineAdmin.describeGroups(...args)
oldAdminTupleWrapper(['g'])
// @ts-expect-error tuple wrapper retains one argument
oldAdminTupleWrapper(['g'], adminCallBudget)
// @ts-expect-error budgets have number type
deadlineAdmin.listTopics({ apiTimeout: '10' })
// @ts-expect-error flags have boolean type
deadlineAdmin.describeGroups(['g'], { includeAuthorizedOperations: 1 })
// @ts-expect-error topic flags have boolean type
deadlineAdmin.fetchTopicMetadata({ includeTopicAuthorizedOperations: 'true' })
void adminDeadlineConfig

const inheritedNonRetriableErrors: KafkaJSNonRetriableError[] = [
  new KafkaJSPartialMessageError('partial'), new KafkaJSSASLAuthenticationError('sasl'),
  new KafkaJSGroupCoordinatorNotFound('coordinator'), new KafkaJSNotImplemented('todo'),
  new KafkaJSTimeout('timeout'), new KafkaJSUnsupportedMagicByteInMessageSet('magic'),
]
const inheritedLockTimeout: KafkaJSTimeout = new KafkaJSLockTimeout('lock')
const createTopicDetail: string | null = new KafkaJSCreateTopicError(protocolSource, 't', 'detail').errorMessage
async function offsetIsolationOptions(admin: Admin) {
  await admin.fetchTopicOffsets('t', {isolationLevel: 'read_uncommitted', apiTimeout: 10})
  await admin.fetchTopicOffsetsByTimestamp('t', 123, {isolationLevel: 'read_committed'})
  // @ts-expect-error isolation is an exact lower-case value
  await admin.fetchTopicOffsets('t', {isolationLevel: 'READ_COMMITTED'})
  const deleting: () => Promise<void> = () => admin.deleteTopicRecords({topic: 't', partitions: [{partition: 0, offset: '1'}]})
  return deleting
}

async function groupOffsetMethods(admin: import('./index').Admin) {
  const deleted = await admin.deleteOffsets({groupId:'g',topics:[{topic:'t',partitions:[0]}],apiTimeout:20})
  const code: number = deleted.topics[0].partitions[0].errorCode
  const fetched = await admin.fetchOffsetsForGroups({groups:[{groupId:'g',topics:[{topic:'t',partitions:[0]}]}],requireStable:true})
  const offset: string = fetched[0].topics[0].partitions[0].offset
  const metadata: string | null = fetched[0].topics[0].partitions[0].metadata
  const epoch: number | null = fetched[0].topics[0].partitions[0].leaderEpoch
  await admin.fetchOffsets({groupId:'g',resolveOffsets:false,requireStable:true})
  // @ts-expect-error partitions are numbers, not wire objects
  await admin.deleteOffsets({groupId:'g',topics:[{topic:'t',partitions:[{partition:0}]}]})
  // @ts-expect-error requireStable is a boolean
  await admin.fetchOffsetsForGroups({groups:[{groupId:'g'}],requireStable:'yes'})
  return {code,offset,metadata,epoch}
}

const transactionDescription: Promise<kafkajs.TransactionDescription[]> = admin.describeTransactions({ transactionalIds: ['tx'], apiTimeout: 10 })
const transactionProducers = admin.describeProducers({ topicPartitions: [{ topic: 'orders', partitions: [0] }], brokerId: 0 })
const transactionList = admin.listTransactions({ producerIds: ['9007199254740993', 1], durationFilter: 0, transactionalIdPattern: 'tx.*' })
const transactionAbort: Promise<void> = admin.abortTransaction({ topic: 'orders', partition: 0, producerId: '9007199254740993', producerEpoch: 7, coordinatorEpoch: 9 })
const transactionFence = admin.fenceProducers({ transactionalIds: ['tx'], transactionTimeout: 60000 })
transactionProducers.then((rows) => { const id: string = rows[0].partitions[0].activeProducers[0].producerId; void id })
transactionFence.then((rows) => { const id: string | null = rows[0].producerId; const error: kafkajs.KafkaJSError | null = rows[0].error; void id; void error })
// @ts-expect-error broker RE2 filters are strings
admin.listTransactions({ transactionalIdPattern: /tx/ })
// @ts-expect-error transaction timeout is a number
admin.fenceProducers({ transactionalIds: ['tx'], transactionTimeout: '60000' })
// @ts-expect-error abort has no item result
const transactionAbortItems: Promise<kafkajs.AdminItemResult[]> = admin.abortTransaction({ topic: 'orders', partition: 0, producerId: 1, producerEpoch: 0, coordinatorEpoch: 0 })
// @ts-expect-error force termination is an equivalent invocation, not a new method
admin.forceTerminateTransaction('tx')
void transactionDescription; void transactionList; void transactionAbort; void transactionAbortItems


const directoryRows = admin.describeLogDirs({brokers:[1],topicPartitions:[{topic:'orders',partitions:[0]}],apiTimeout:1000})
void directoryRows.then(rows=>{const capacity:string|null=rows[0].logDirs[0].totalBytes;const size:string=rows[0].logDirs[0].topics[0].partitions[0].size;void capacity;void size})
void admin.describeReplicaLogDirs({replicas:[{topic:'orders',partition:0,brokerId:1}]})
void admin.alterReplicaLogDirs({replicas:[{topic:'orders',partition:0,brokerId:1,logDir:'/data/b'}]})
const deletingById:Promise<void>=admin.deleteTopics({topicIds:['00112233-4455-6677-8899-aabbccddeeff'],timeout:1000,apiTimeout:2000})
void deletingById
// @ts-expect-error names and ids are exclusive
void admin.deleteTopics({topics:['orders'],topicIds:['00112233-4455-6677-8899-aabbccddeeff']})
// @ts-expect-error one deletion identity form is required
void admin.deleteTopics({})
void admin.fetchTopicOffsetsByTimestamp('orders','maxTimestamp')
void admin.fetchTopicOffsetsByTimestamp('orders','earliestLocal',{isolationLevel:'read_uncommitted'})
void admin.fetchTopicOffsetsByTimestamp('orders','latestTiered')
void admin.fetchTopicOffsetsByTimestamp('orders','earliestPendingUpload',{apiTimeout:1000})
// @ts-expect-error named offset specs use exact spelling
void admin.fetchTopicOffsetsByTimestamp('orders','maximumTimestamp')
void admin.alterPartitionReassignments({topics:[{topic:'orders',partitionAssignment:[{partition:0,replicas:[1,2]}]}],allowReplicationFactorChange:false})


async function quotaAndCredentialAdministration(admin: import('./index').Admin) {
  const quotas = await admin.describeClientQuotas({components:[{entityType:'user',matchType:'default'}],strict:true,apiTimeout:10})
  const values: Record<string,number> = quotas[0].values
  const changed = await admin.alterClientQuotas({entries:[{entity:[{entityType:'user',entityName:null}],ops:[{key:'producer_byte_rate',value:1},{key:'consumer_byte_rate',remove:true}]}],validateOnly:true})
  const credentials = await admin.describeUserScramCredentials({users:null})
  const users = await admin.alterUserScramCredentials({upsertions:[{user:'test-user',mechanism:'SCRAM-SHA-256',iterations:4096,password:'password-marker-only-test',salt:Buffer.alloc(32)}],deletions:[{user:'other-user',mechanism:'SCRAM-SHA-512'}]})
  // @ts-expect-error quota assignment and removal are exclusive
  const invalidQuota: import('./index').QuotaOperation = {key:'k',value:1,remove:true}
  // @ts-expect-error only SCRAM mechanisms can be administered
  await admin.alterUserScramCredentials({deletions:[{user:'test-user',mechanism:'PLAIN'}]})
  void [values,changed,credentials,users,invalidQuota]
}
void quotaAndCredentialAdministration

async function tokenAdministration(admin: import('./index').Admin) {
  const token: import('./index').DelegationToken = await admin.createDelegationToken({owner:{principalType:'User',principalName:'owner'},maxLifetimeMs:'9223372036854775807'})
  const bytes: Buffer = token.hmac
  const expiry: string = (await admin.renewDelegationToken({hmac:bytes,renewPeriodMs:-1})).expiryTimestampMs
  await admin.expireDelegationToken({hmac:bytes,expiryTimePeriodMs:0})
  const tokens: import('./index').DelegationToken[] = await admin.describeDelegationToken()
  // @ts-expect-error token HMACs are buffers
  await admin.renewDelegationToken({hmac:'test-hmac'})
  void [expiry,tokens]
}
void tokenAdministration

admin.electLeaders({topicPartitions:null,apiTimeout:10,electionType:'unclean'}).then(rows=>{const p:number=rows[0].partitions[0].partition;const e:KafkaJSError|null=rows[0].partitions[0].error;void p;void e})
admin.describeFeatures({brokerId:0}).then(r=>{const epoch:string|null=r.finalizedFeaturesEpoch;void epoch})
admin.updateFeatures({features:[{name:'metadata.version',maxVersionLevel:0,upgradeType:'safe-downgrade'}],validateOnly:true}).then(rows=>{const f:string=rows[0].feature;void f})
admin.listConfigResources({resourceTypes:[ConfigResourceTypes.CLIENT_METRICS]}).then(r=>{const t:ConfigResourceTypes=r.resources[0].type;void t})
admin.unregisterController({controllerId:7,apiTimeout:10}).then(done=>{const none:void=done;void none})
admin.describeCluster({includeAuthorizedOperations:true,includeFencedBrokers:true}).then(r=>{const f:boolean|undefined=r.brokers[0].fenced;const m:number|null|undefined=r.authorizedOperations;void f;void m})
// @ts-expect-error election type is a declared enum
admin.electLeaders({electionType:'random'})
// @ts-expect-error upgrade type is a declared enum
admin.updateFeatures({features:[{name:'a',maxVersionLevel:1,upgradeType:'random'}]})
// @ts-expect-error cluster flags are boolean
admin.describeCluster({includeFencedBrokers:'true'})
// @ts-expect-error resource types are numeric enum members
admin.listConfigResources({resourceTypes:['CLIENT_METRICS']})
// @ts-expect-error the controller id is a number
admin.unregisterController({controllerId:'7'})
// @ts-expect-error the controller id is required
admin.unregisterController({})

// GSSAPI
const gssapiOptions: import('./index').GssapiSaslOptions = { mechanism: 'gssapi' }
new Kafka({ brokers: ['localhost:9192'], sasl: gssapiOptions })
new Kafka({ brokers: ['localhost:9192'], sasl: { mechanism: 'gssapi', serviceName: 'kafka', principal: 'client@KAFKAJS.TEST' } })
const invalidGssapiService: import('./index').GssapiSaslOptions = {
  mechanism: 'gssapi',
  // @ts-expect-error service names are strings
  serviceName: 42,
}
const invalidGssapiPassword: import('./index').GssapiSaslOptions = {
  mechanism: 'gssapi',
  // @ts-expect-error credentials come from the environment
  password: 'unsupported',
}
void [invalidGssapiService, invalidGssapiPassword]

// The final overload retains signal-handler and parameter-tuple compatibility.
const adminCloseOptions: Promise<void> = admin.disconnect({ timeout: 0 })
const adminCloseNatural: Promise<void> = admin.disconnect()
type AdminDisconnectParameters = AdminTupleAssert<AdminTupleEqual<Parameters<kafkajs.Admin['disconnect']>, []>>
process.once('SIGTERM', admin.disconnect)
// @ts-expect-error timeout is numeric
admin.disconnect({ timeout: '1' })
// @ts-expect-error public options are an object
admin.disconnect('SIGTERM')

import { KafkaJSShareGroupsNotSupportedError, ShareGroupsNotSupportedReason } from './index'
{
  const shareUnsupported = new KafkaJSShareGroupsNotSupportedError('ShareFetch requires v2', {
    apiKey: 78, apiName: 'ShareFetch', reason: 'api-version-range', shareVersion: 0,
    brokerRange: [1, 1], clientRange: [2, 2],
  })
  const base: KafkaJSServerDoesNotSupportApiKey = shareUnsupported
  const reason: ShareGroupsNotSupportedReason = shareUnsupported.reason
  const level: number | null = shareUnsupported.shareVersion
  const brokerRange: [number, number] | null = shareUnsupported.brokerRange
  const clientRange: [number, number] | null = shareUnsupported.clientRange
  const retained: KafkaJSServerDoesNotSupportApiKey = new KafkaJSShareGroupsNotSupportedError('absent', { apiKey: 76, apiName: 'ShareGroupHeartbeat', reason: 'api-not-advertised' })
  void [base, reason, level, brokerRange, clientRange, retained]
  // @ts-expect-error a range is a [min, max] pair
  new KafkaJSShareGroupsNotSupportedError('x', { apiKey: 78, apiName: 'ShareFetch', reason: 'api-version-range', brokerRange: [1] })
  // @ts-expect-error the ranges are read-only
  shareUnsupported.clientRange = [2, 2]
  // @ts-expect-error the refusal stage is required
  new KafkaJSShareGroupsNotSupportedError('x', { apiKey: 78, apiName: 'ShareFetch' })
  // @ts-expect-error the stage is one of the four refusal stages
  new KafkaJSShareGroupsNotSupportedError('x', { apiKey: 78, apiName: 'ShareFetch', reason: 'unknown' })
  // @ts-expect-error the stage is read-only
  shareUnsupported.reason = 'feature-disabled'
}

import { KafkaJSShareAcknowledgementError as CompactAckError } from './index'
const compactAckCause = new Error('broker refusal')
const compactAckError = new CompactAckError('not confirmed', {
  reason: 'rejected-by-broker', topic: 'topic', partition: 0,
  ranges: [{ firstOffset: '9007199254740993', lastOffset: '9223372036854775807' }],
  cause: compactAckCause,
})
const compactAckReason: 'unacknowledged' | 'session-lost' | 'membership-lost' | 'not-sent' | 'rejected-by-broker' = compactAckError.reason
const compactAckRanges: Array<{ firstOffset: string; lastOffset: string }> = compactAckError.ranges
const compactAckOptionalCause: Error | undefined = compactAckError.cause
void [compactAckReason, compactAckRanges, compactAckOptionalCause]
// @ts-expect-error reason is readonly
compactAckError.reason = 'session-lost'
// @ts-expect-error ranges is readonly
compactAckError.ranges = []
// @ts-expect-error acknowledgement outcomes do not introduce a retry reason
new CompactAckError('bad', { reason: 'retry', topic: 'topic', partition: 0, ranges: [] })
// @ts-expect-error offsets are exact decimal strings
new CompactAckError('bad', { reason: 'not-sent', topic: 'topic', partition: 0, ranges: [{ firstOffset: 1, lastOffset: '2' }] })
// @ts-expect-error constructor never exposes a retry option
new CompactAckError('bad', { reason: 'not-sent', topic: 'topic', partition: 0, ranges: [], retriable: true })

import type { Admin as ShareAdmin, ShareGroupDescription, ShareGroupTopicOffsets, ShareGroupAlterOffsetsResult, ShareGroupDeleteOffsetsResult } from './index'

/** Compiles the additive administration surface and exact public result domains. */
async function shareAdminTypes(admin: ShareAdmin) {
  const described: { groups: ShareGroupDescription[] } = await admin.describeShareGroups(['share'], { includeAuthorizedOperations: true, apiTimeout: 1000 })
  const mask: number | null = described.groups[0].authorizedOperations
  const listed: ShareGroupTopicOffsets[] = await admin.listShareGroupOffsets({ groupId: 'share' })
  const lag: string | null = listed[0].partitions[0].lag
  const changed: ShareGroupAlterOffsetsResult[] = await admin.alterShareGroupOffsets({ groupId: 'share', topics: [{ topic: 'alpha', partitions: [{ partition: 0, offset: '9007199254740993' }] }], apiTimeout: 1000 })
  const deleted: ShareGroupDeleteOffsetsResult[] = await admin.deleteShareGroupOffsets({ groupId: 'share', topics: ['alpha'], apiTimeout: 1000 })
  await admin.listShareGroupOffsets({ groupId: 'share', topics: [] })
  await admin.listShareGroupOffsets({ groupId: 'share', topics: [{ topic: 'alpha', partitions: [0] }] })
  // @ts-expect-error Offsets must remain exact decimal strings.
  await admin.alterShareGroupOffsets({ groupId: 'share', topics: [{ topic: 'alpha', partitions: [{ partition: 0, offset: 9007199254740994 }] }] })
  // @ts-expect-error Authorization is a raw signed mask, never an array.
  const operations: string[] = described.groups[0].authorizedOperations
  // @ts-expect-error Unknown lag is null rather than a number.
  const numericLag: number = listed[0].partitions[0].lag
  // @ts-expect-error Delete selects topic names, not partition objects.
  await admin.deleteShareGroupOffsets({ groupId: 'share', topics: [{ topic: 'alpha' }] })
  // @ts-expect-error Share deletion uses the existing generic method.
  await admin.deleteShareGroups(['share'])
  // @ts-expect-error Timeout keeps the existing integer number domain.
  await admin.describeShareGroups(['share'], { apiTimeout: '1000' })
  return { mask, lag, changed, deleted }
}

import * as ShareSurface from './index'

namespace ShareConsumerSurface {
  const kafka = new ShareSurface.Kafka({ brokers: [] })
  const share = kafka.shareConsumer({ groupId: 'g' })
  const full = kafka.shareConsumer({ groupId: 'g', acknowledgementMode: 'explicit', acquireMode: 'batch_optimized', maxRecords: 500, minBytes: 0, maxBytes: 10485760, maxWaitTimeInMs: 0, metadataMaxAge: 300000, maxPollInterval: 300000, rackId: '', checkCrcs: true, allowAutoTopicCreation: false, maxInFlightRequests: null, retry: { retries: 5, restartOnFailure: async (error) => error instanceof Error } })
  share.run({ eachMessage: async ({ topic, partition, message, acknowledge, renew, isRunning }) => {
    const count: number = message.deliveryCount; const offset: string = message.offset
    const value: Buffer | null = message.value; const key: Buffer | null = message.key
    acknowledge(); acknowledge('release'); const duration: number = await renew()
    const running: boolean = isRunning(); void [topic, partition, count, offset, value, key, duration, running]
  } })
  full.run({ eachBatch: async ({ batch, acknowledge, renew, isRunning }) => {
    acknowledge(batch.messages[0], 'reject'); acknowledge({ offset: batch.messages[0].offset })
    const duration: number = await renew([batch.messages[0], { offset: batch.messages[0].offset }])
    await renew(); const running: boolean = isRunning(); void [duration, running, batch.acquisitionLockTimeoutMs]
  } })
  share.on(share.events.ACKNOWLEDGE, ({ payload }) => {
    const first: string = payload.firstOffset; const last: string = payload.lastOffset
    const error: ShareSurface.KafkaJSShareAcknowledgementError | null = payload.error; void [first, last, error]
  })
  share.on(share.events.REQUEST, ({ payload }) => { void payload })
  const event: ShareSurface.ShareConsumerEvents[keyof ShareSurface.ShareConsumerEvents] = share.events.FETCH
  share.on(event, (record) => { void record.type })
  process.on('SIGTERM', share.disconnect)
  const parameters: Parameters<ShareSurface.ShareConsumer['disconnect']> = []
  const duration: number | null = share.acquisitionLockTimeoutMs()
  void [parameters, duration, share.subscription(), share.assignment(), share.logger(), share.stop(), share.disconnect({ timeout: 0 })]
  const admin = kafka.admin()
  void [admin.describeShareGroups(['g']), admin.listShareGroupOffsets({ groupId: 'g' }), admin.alterShareGroupOffsets({ groupId: 'g', topics: [{ topic: 't', partitions: [{ partition: 0, offset: '9007199254740993' }] }] }), admin.deleteShareGroupOffsets({ groupId: 'g', topics: ['t'] }), admin.deleteGroups(['g']), admin.listGroups({ types: ['share'] })]
  const error: Error = new ShareSurface.KafkaJSShareGroupsNotSupportedError('unsupported', { apiKey: 78, apiName: 'shareFetch', reason: 'api-version-range' })
  if (error instanceof ShareSurface.KafkaJSShareGroupsNotSupportedError) {
    const base: ShareSurface.KafkaJSServerDoesNotSupportApiKey = error; void [base, error.reason]
  }
  // @ts-expect-error Group isolation is configured on the broker.
  kafka.shareConsumer({ groupId: 'g', readUncommitted: true })
  // @ts-expect-error Offset reset is configured on the broker.
  kafka.shareConsumer({ groupId: 'g', fromBeginning: true })
  // @ts-expect-error Share groups have no static membership.
  kafka.shareConsumer({ groupId: 'g', groupInstanceId: 'member' })
  // @ts-expect-error Only implicit and explicit modes exist.
  kafka.shareConsumer({ groupId: 'g', acknowledgementMode: 'manual' })
  // @ts-expect-error Only the two documented acquisition modes exist.
  kafka.shareConsumer({ groupId: 'g', acquireMode: 'strict' })
  // @ts-expect-error A group id is required.
  kafka.shareConsumer({})
  // @ts-expect-error Topics are strings.
  share.subscribe({ topics: [/topic/] })
  // @ts-expect-error Regex subscription is unavailable.
  share.subscribe({ topics: ['t'], regex: /topic/ })
  // @ts-expect-error Offset reset is a group configuration.
  share.subscribe({ topics: ['t'], offsetReset: 'earliest' })
  // @ts-expect-error Renew is a separate operation.
  const terminalType: ShareSurface.ShareAcknowledgeType = 'renew'
  // @ts-expect-error Numeric disconnect arguments are accepted only at runtime for signals.
  share.disconnect(5)
  // @ts-expect-error A handler receives the share payload.
  share.run({ eachMessage: async (payload: string) => { void payload } })
  // @ts-expect-error Only share event names are accepted.
  share.on('share_consumer.missing', () => {})
  // @ts-expect-error Lock duration is a number or null.
  const stringDuration: string = share.acquisitionLockTimeoutMs()
  void [terminalType, stringDuration]
}

// Telemetry is additive to the existing root configuration and returned client types.
const telemetryKafka = new kafkajs.Kafka({ brokers: ['localhost:9092'], enableMetricsPush: true, telemetryMaxBytes: 1048576 })
const telemetryProducer = telemetryKafka.producer({ enableMetricsPush: false, telemetryMaxBytes: 1 })
const telemetryConsumer = telemetryKafka.consumer({ groupId: 'telemetry-types', enableMetricsPush: true })
const telemetryAdmin = telemetryKafka.admin({ enableMetricsPush: true })
declare const telemetrySum: bigint
for (const client of [telemetryProducer, telemetryConsumer, telemetryAdmin]) {
  const id: Promise<string> = client.clientInstanceId({ timeout: 0 })
  const registered: void = client.registerMetricForSubscription({ name: 'com.example.depth', type: 'gauge', value: -0.5 })
  client.registerMetricForSubscription({ name: 'com.example.total', type: 'sum', value: telemetrySum })
  const removed: void = client.unregisterMetricFromSubscription({ name: 'com.example.depth' })
  void [id, registered, removed]
  // @ts-expect-error callbacks are not numeric snapshots
  client.registerMetricForSubscription({ name: 'com.example.depth', type: 'gauge', value: () => 1 })
  // @ts-expect-error sums require bigint
  client.registerMetricForSubscription({ name: 'com.example.total', type: 'sum', value: 1 })
  // @ts-expect-error timeout is numeric
  client.clientInstanceId({ timeout: '1' })
}
const telemetryError = new kafkajs.KafkaJSTelemetryError('Client telemetry disabled', { reason: 'disabled', apiKey: 71, cause: new Error('safe') })
const telemetryReason: kafkajs.KafkaJSTelemetryErrorReason = telemetryError.reason
// @ts-expect-error reason is readonly
telemetryError.reason = 'timeout'
// @ts-expect-error the reason union is closed
new kafkajs.KafkaJSTelemetryError('x', { reason: 'fatal' })
// @ts-expect-error the Kafka factory has no instance ID
telemetryKafka.clientInstanceId()
// @ts-expect-error boolean configuration only
new kafkajs.Kafka({ brokers: [], enableMetricsPush: 1 })
// @ts-expect-error the transaction handle has no telemetry surface
telemetryProducer.transaction().then(transaction => transaction.clientInstanceId())
type TelemetryEqual<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
const telemetryConstructor: TelemetryEqual<ConstructorParameters<typeof kafkajs.Kafka>, [config: kafkajs.KafkaConfig]> = true
const telemetryProducerDisconnect: TelemetryEqual<Parameters<kafkajs.Producer['disconnect']>, []> = true
const telemetryConsumerDisconnect: TelemetryEqual<Parameters<kafkajs.Consumer['disconnect']>, []> = true
const telemetryAdminDisconnect: TelemetryEqual<Parameters<kafkajs.Admin['disconnect']>, []> = true
process.on('SIGTERM', telemetryProducer.disconnect)
process.on('SIGTERM', telemetryConsumer.disconnect)
process.on('SIGTERM', telemetryAdmin.disconnect)
telemetryProducer.disconnect({ timeout: 0 })
telemetryConsumer.disconnect({ timeout: 0, leaveGroup: false })
void [telemetryReason, telemetryConstructor, telemetryProducerDisconnect, telemetryConsumerDisconnect, telemetryAdminDisconnect]

const telemetryShare = telemetryKafka.shareConsumer({ groupId: 'telemetry-types', enableMetricsPush: true, telemetryMaxBytes: 1 })
const telemetryShareSurface: kafkajs.ClientTelemetry = telemetryShare
const telemetryShareId: Promise<string> = telemetryShare.clientInstanceId({ timeout: 0 })
telemetryShare.registerMetricForSubscription({ name: 'com.example.share', type: 'sum', value: telemetrySum })
telemetryShare.unregisterMetricFromSubscription({ name: 'com.example.share' })
const telemetryShareDisconnect: TelemetryEqual<Parameters<kafkajs.ShareConsumer['disconnect']>, []> = true
process.on('SIGTERM', telemetryShare.disconnect)
telemetryShare.disconnect({ timeout: 0 })
// @ts-expect-error callbacks are not share metric snapshots
telemetryShare.registerMetricForSubscription({ name: 'com.example.share', type: 'gauge', value: () => 1 })
// @ts-expect-error the ID getter does not accept signal strings
telemetryShare.clientInstanceId('SIGTERM')
void [telemetryShareSurface, telemetryShareId, telemetryShareDisconnect]

import { KafkaJSRebalanceNotConvergedError as NotConverged } from './index'
{
  const notConverged = new NotConverged('cooperative rebalance did not converge in 20 rounds')
  const asBase: KafkaJSError = notConverged
  const retriable: boolean = notConverged.retriable
  void asBase
  void retriable
  new NotConverged('x', { cause: new Error('y') })
}

import { KafkaJSTopicRecreatedError as TopicRecreated } from './index'
{
  const recreated = new TopicRecreated('topic orders was recreated', {
    topic: 'orders',
    previousTopicId: 'old-id',
    topicId: 'new-id',
    groupId: 'billing',
    cause: new Error('y'),
  })
  const asBase: KafkaJSNonRetriableError = recreated
  const topic: string = recreated.topic
  const previousTopicId: string = recreated.previousTopicId
  const topicId: string = recreated.topicId
  const groupId: string | null = recreated.groupId
  void [asBase, topic, previousTopicId, topicId, groupId]
  new TopicRecreated('x', { topic: 'orders', previousTopicId: 'old-id', topicId: 'new-id' })
  // @ts-expect-error the topic and both ids are required
  new TopicRecreated('x', { topic: 'orders' })
  // @ts-expect-error the fields are read-only
  recreated.topicId = 'other'
}

import {
  KafkaJSUnknownOutcomeError as UnknownOutcome,
  UnknownOutcomeRequest,
  KafkaJSNonRetriableError as NonRetriableBase,
} from './index'
{
  const lost = new UnknownOutcome('lost', {
    requests: [{ api: 'DeleteRecords', apiVersion: 2, nodeId: 1, items: [{ topic: 't' }] }],
    cause: new Error('closed'),
  })
  const asBase: NonRetriableBase = lost
  const outcome: 'unknown' = lost.outcome
  const request: UnknownOutcomeRequest = lost.requests[0]
  const items: unknown[] | null = request.items
  void asBase
  void outcome
  void items
  new UnknownOutcome('lost')
  // @ts-expect-error outcome is always 'unknown'
  const other: 'applied' = lost.outcome
  void other
}

// Error declarations match what the constructors read and what the fields hold.
{
  const protocolError = Object.assign(new Error('x'), { type: 'OFFSET_OUT_OF_RANGE', code: 1 })
  new KafkaJSTimeout('timed out', { cause: new Error('socket') })
  // @ts-expect-error the constructor reads the message
  new KafkaJSTimeout()
  new KafkaJSNonRetriableError('x', { cause: new Error('y') })
  new KafkaJSError('x', { cause: new Error('y') })
  new kafkajs.KafkaJSMetadataNotLoaded('x', { retriable: false, cause: new Error('y') })
  // @ts-expect-error the constructor reads the message
  new kafkajs.KafkaJSBrokerNotFound()
  new KafkaJSProtocolError(protocolError, { retriable: false })
  // @ts-expect-error a protocol error is built from a protocol error
  new KafkaJSProtocolError('x')
  // @ts-expect-error the topic and partition are required
  new KafkaJSOffsetOutOfRange(protocolError)
  // @ts-expect-error the retry counts are required
  new KafkaJSNumberOfRetriesExceeded(new Error('x'))
  const ids: number[] | undefined = ({} as KafkaJSStaleTopicMetadataAssignment).unknownPartitions
  // @ts-expect-error the partitions are absent when no metadata was passed
  const definiteIds: number[] = ({} as KafkaJSStaleTopicMetadataAssignment).unknownPartitions
  // @ts-expect-error the topic is absent when no metadata was passed
  const definiteTopic: string = ({} as KafkaJSStaleTopicMetadataAssignment).topic
  new KafkaJSStaleTopicMetadataAssignment('x')
  new KafkaJSStaleTopicMetadataAssignment('x', { topic: 't', unknownPartitions: [1] })
  // @ts-expect-error a wrapped Node.js error has a string code
  const numericCode: number | undefined = ({} as KafkaJSError).code
  const refused: boolean = ({} as KafkaJSConnectionError).code === 'ECONNREFUSED'
  // @ts-expect-error the broker can be unknown
  const known: string = ({} as KafkaJSConnectionError).broker
  const closed: string = ({} as KafkaJSConnectionClosedError).broker
  const first: number | undefined = ({} as kafkajs.KafkaJSDeleteTopicRecordsError).partitions[0]?.partition
  new kafkajs.KafkaJSDeleteTopicRecordsError({ partitions: [] })
  const row = ({} as kafkajs.KafkaJSDeleteTopicRecordsError).partitions[0]
  const rowOffset: string | undefined = row.offset
  // @ts-expect-error the offset is undefined when the response row matched no request
  const definiteOffset: string = row.offset
  const rowError: KafkaJSError | null | undefined = row.error
  // @ts-expect-error a row can carry no error
  const definiteError: KafkaJSError = row.error
  new kafkajs.KafkaJSDeleteTopicRecordsError({
    topic: 't',
    partitions: [{ partition: 0, offset: undefined, error: null }],
  })
  new kafkajs.KafkaJSDeleteTopicRecordsError({ partitions: [{ partition: 0, offset: '1' }] })
  const groupMessage: string | null | undefined = ({} as kafkajs.KafkaJSDeleteGroupsErrorGroups).errorMessage
  new KafkaJSProtocolError({
    type: 'OFFSET_OUT_OF_RANGE',
    code: 1,
    message: 'out of range',
    retriable: false,
    helpUrl: 'https://kafka.apache.org/',
    category: 'invalidConfiguration',
  })
  new KafkaJSOffsetOutOfRange(
    { type: 'OFFSET_OUT_OF_RANGE', code: 1, message: 'out of range', helpUrl: 'https://kafka.apache.org/' },
    { topic: 't', partition: 0 }
  )
  void [
    ids,
    definiteIds,
    definiteTopic,
    numericCode,
    refused,
    known,
    closed,
    first,
    rowOffset,
    definiteOffset,
    rowError,
    definiteError,
    groupMessage,
  ]
}

// Admin results are declared with the fields the calls return.
declare const resultShapeBroker: kafkajs.Broker
const useAdminResultShapes = async () => {
  const row = (await admin.listPartitionReassignments({})).topics[0]
  const rowName: string = row.name
  const rowPartition: number = row.partitions[0].partition
  const rowAdding: number[] = row.partitions[0].addingReplicas
  const rowRemoving: number[] = row.partitions[0].removingReplicas
  const rowReplicas: number[] = row.partitions[0].replicas
  const ongoing: kafkajs.OngoingPartitionReassignment = { partition: 0, replicas: [1], addingReplicas: [], removingReplicas: [] }
  // The objects carry both identity keys, so only the missing array decides each assignment.
  const addingOmitted = { partition: 0, partitionIndex: 0, replicas: [1], removingReplicas: [] }
  const removingOmitted = { partition: 0, partitionIndex: 0, replicas: [1], addingReplicas: [] }
  // @ts-expect-error a row always carries addingReplicas
  const noAdding: kafkajs.OngoingPartitionReassignment = addingOmitted
  // @ts-expect-error a row always carries removingReplicas
  const noRemoving: kafkajs.OngoingPartitionReassignment = removingOmitted
  const brokerReply = await resultShapeBroker.listPartitionReassignments({})
  const brokerCode: number = brokerReply.errorCode
  const brokerThrottle: number = brokerReply.throttleTime
  const brokerClientThrottle: number = brokerReply.clientSideThrottleTime
  const brokerTopics: kafkajs.OngoingTopicReassignment[] = brokerReply.topics
  await resultShapeBroker.listPartitionReassignments({ topics: null })
  await admin.listPartitionReassignments({ topics: null })
  await admin.listPartitionReassignments({ topics: [{ topic, partitions: [0] }] })

  const described = await admin.describeConfigs({
    includeSynonyms: true,
    resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }],
  })
  const entry = described.resources[0].configEntries[0]
  // @ts-expect-error a sensitive or unset config has no value
  const entryText: string = entry.configValue
  const entryValue: string | null = entry.configValue
  // @ts-expect-error a synonym of an unset config has no value
  const synonymText: string = entry.configSynonyms[0].configValue
  const synonymValue: string | null = entry.configSynonyms[0].configValue
  // @ts-expect-error a resource without an error has no message
  const resourceText: string = described.resources[0].errorMessage
  const resourceMessage: string | null = described.resources[0].errorMessage
  // @ts-expect-error describeConfigs never sets the throttle time
  const describedThrottle: number = described.throttleTime
  const describedThrottleUnset: undefined = described.throttleTime

  const acls = await admin.describeAcls({
    resourceType: AclResourceTypes.TOPIC,
    resourcePatternType: ResourcePatternTypes.LITERAL,
    operation: AclOperationTypes.ANY,
    permissionType: AclPermissionTypes.ALLOW,
  })
  // @ts-expect-error describeAcls never sets the throttle time
  const aclsThrottle: number = acls.throttleTime
  // @ts-expect-error describeAcls never sets an error code
  const aclsCode: number = acls.errorCode
  const aclsMessage: undefined = acls.errorMessage
  const aclsResources: kafkajs.DescribeAclResource[] = acls.resources

  const deleted = await admin.deleteAcls({
    filters: [
      {
        resourceType: AclResourceTypes.TOPIC,
        resourcePatternType: ResourcePatternTypes.LITERAL,
        operation: AclOperationTypes.ANY,
        permissionType: AclPermissionTypes.ALLOW,
      },
    ],
  })
  // @ts-expect-error deleteAcls never sets the throttle time
  const deletedThrottle: number = deleted.throttleTime
  // @ts-expect-error a filter without an error has no message
  const filterText: string | undefined = deleted.filterResponses[0].errorMessage
  const filterMessage: string | null | undefined = deleted.filterResponses[0].errorMessage
  // @ts-expect-error a matching ACL without an error has no message
  const matchingText: string | undefined = deleted.filterResponses[0].matchingAcls[0].errorMessage
  const matchingMessage: string | null | undefined = deleted.filterResponses[0].matchingAcls[0].errorMessage

  // @ts-expect-error createPartitions resolves nothing
  const created: boolean = await admin.createPartitions({ topicPartitions: [] })
  const createdNothing: void = await admin.createPartitions({ topicPartitions: [] })

  await admin.electLeaders()
  await admin.electLeaders({ electionType: 'unclean' })
  await admin.fetchTopicOffsetsByTimestamp(topic, '1700000000000')
  await admin.fetchTopicOffsetsByTimestamp(topic, '-1', { isolationLevel: 'read_committed' })
  await admin.fetchTopicOffsetsByTimestamp(topic, 'maxTimestamp')

  // @ts-expect-error an 'any' match takes no name
  await admin.describeClientQuotas({ components: [{ entityType: 'user', matchType: 'any', match: 'x' }] })
  // @ts-expect-error a 'default' match takes no name
  await admin.describeClientQuotas({ components: [{ entityType: 'user', matchType: 'default', match: 'x' }] })
  // @ts-expect-error an exact match needs a name
  await admin.describeClientQuotas({ components: [{ entityType: 'user', matchType: 'exact' }] })
  await admin.describeClientQuotas({
    components: [
      { entityType: 'user', matchType: 'exact', match: 'u' },
      { entityType: 'client-id', matchType: 'default' },
      { entityType: 'ip', matchType: 'any' },
    ],
  })

  const errored: GroupDescription['groupType'] = ''
  void [
    rowName,
    rowPartition,
    rowAdding,
    rowRemoving,
    rowReplicas,
    ongoing,
    noAdding,
    noRemoving,
    brokerCode,
    brokerThrottle,
    brokerClientThrottle,
    brokerTopics,
    entryText,
    entryValue,
    synonymText,
    synonymValue,
    resourceText,
    resourceMessage,
    describedThrottle,
    describedThrottleUnset,
    aclsThrottle,
    aclsCode,
    aclsMessage,
    aclsResources,
    deletedThrottle,
    filterText,
    filterMessage,
    matchingText,
    matchingMessage,
    created,
    createdNothing,
    errored,
  ]
}
void useAdminResultShapes

import * as net from 'net'
import * as tls from 'tls'

// Declarations of the consumer, producer, assigner and event surface match what the runtime does.
namespace ConsumerProducerEventDeclarations {
  const kafka = new kafkajs.Kafka({ brokers: [] })
  const producer = kafka.producer()
  const share = kafka.shareConsumer({ groupId: 'g' })
  declare const bigTimestamp: bigint

  // A rebalance reason can be one the client names, or the text given to `enforceRebalance`.
  type Reason = kafkajs.ConsumerRebalancingEvent['payload']['reason']
  const named: Reason = 'rebalance-in-progress'
  const subscriptionChanged: Reason = 'subscription-changed'
  const enforced: Reason = 'enforced-rebalance'
  const custom: Reason = 'custom'
  const absent: Reason = undefined
  // @ts-expect-error a reason is text
  const numeric: Reason = 5
  void [named, subscriptionChanged, enforced, custom, absent, numeric]

  // A decoded assigner buffer can carry no user data: Java members send none.
  const metadata = AssignerProtocol.MemberMetadata.decode(Buffer.alloc(0))
  // @ts-expect-error decoded userData can be null
  void (metadata && metadata.userData.length)
  void (metadata && metadata.userData && metadata.userData.length)
  const assignment = AssignerProtocol.MemberAssignment.decode(Buffer.alloc(0))
  // @ts-expect-error decoded userData can be null
  void assignment?.userData.length
  void assignment?.userData?.length
  const nullableUserData: Buffer | null | undefined = assignment?.userData
  void nullableUserData

  // `MemberAssignment.encode` defaults the user data, and accepts the null the wire carries.
  const encodedWithout: Buffer = AssignerProtocol.MemberAssignment.encode({ version: 1, assignment: {} })
  const encodedNull: Buffer = AssignerProtocol.MemberAssignment.encode({ version: 1, assignment: { t: [0] }, userData: null })
  const encodedBytes: Buffer = AssignerProtocol.MemberAssignment.encode({ version: 1, assignment: { t: [0] }, userData: Buffer.alloc(0) })
  void [encodedWithout, encodedNull, encodedBytes]

  // A record timestamp is a string, a number, a `Date` or a `bigint`, as `send` has always taken.
  const sendTimestamps = async () => {
    await producer.send({ topic: 't', messages: [{ value: 'a', timestamp: '1' }] })
    await producer.send({ topic: 't', messages: [{ value: 'a', timestamp: Date.now() }] })
    await producer.send({ topic: 't', messages: [{ value: 'a', timestamp: new Date() }] })
    await producer.send({ topic: 't', messages: [{ value: 'a', timestamp: bigTimestamp }] })
    // @ts-expect-error a timestamp is not a boolean
    await producer.send({ topic: 't', messages: [{ value: 'a', timestamp: true }] })
  }
  void sendTimestamps

  // A share consumer runs exactly one handler.
  const runShare = async () => {
    await share.run({ eachMessage: async () => {} })
    await share.run({ eachBatch: async () => {} })
    // @ts-expect-error exactly one handler
    await share.run({})
    // @ts-expect-error exactly one handler
    await share.run({ eachMessage: async () => {}, eachBatch: async () => {} })
  }
  void runShare

  // A socket factory gets `ssl` as configured: `true`, an options object, `false` or `null`.
  const factory: kafkajs.ISocketFactory = (args) => {
    const enabled: boolean = args.ssl === true
    const disabled: boolean = args.ssl === false || args.ssl === null
    const options: tls.ConnectionOptions | undefined = typeof args.ssl === 'object' && args.ssl ? args.ssl : undefined
    void [enabled, disabled, options]
    return new net.Socket()
  }
  void factory

  // A halted partition can have no member id yet.
  const halted = {} as kafkajs.ConsumerPartitionHaltedEventPayload
  const haltedMember: string | null = halted.memberId
  // @ts-expect-error a halted partition can have no member
  const haltedId: string = halted.memberId
  void [haltedMember, haltedId]

  // The root logger has no namespace.
  const entry = {} as kafkajs.LogEntry
  const entryNamespace: string | undefined = entry.namespace
  // @ts-expect-error the root logger has no namespace
  const ns: string = entry.namespace
  void [entryNamespace, ns]
}
