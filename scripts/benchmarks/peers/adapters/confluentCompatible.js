const settings = require('../settings')

const ASSIGN_PARTITIONS = -175

/**
 * `eachBatch` of the KafkaJS-compatible API of `@confluentinc/kafka-javascript`. Both byte limits
 * go in the `kafkaJS` block: the library derives its per-partition fetch size from `maxBytes` there
 * (10 MiB when it is not set), which overrides a limit set outside the block. The limit of a whole
 * fetch has no `kafkaJS` setting, so it is set outside. `rebalance_cb` returns nothing, because a
 * truthy answer says the callback assigned the partitions itself.
 */
module.exports = async (options, handle) => {
  const { Kafka, logLevel } = options.load(options.package).KafkaJS
  const classic = options.protocol !== 'consumer'
  const consumer = new Kafka().consumer({
    'bootstrap.servers': options.brokers.join(','),
    'client.id': settings.CLIENT_ID,
    'check.crcs': true,
    'fetch.min.bytes': settings.MIN_BYTES,
    'fetch.max.bytes': settings.MAX_BYTES,
    'js.consumer.max.batch.size': String(options.batchSize),
    ...(classic ? {} : { 'group.protocol': 'consumer' }),
    rebalance_cb: (error) => {
      options.onEvent(error.code === ASSIGN_PARTITIONS ? 'join' : 'revoke')
    },
    kafkaJS: {
      groupId: options.groupId,
      fromBeginning: true,
      autoCommit: true,
      autoCommitInterval: settings.COMMIT_INTERVAL_MS,
      maxBytes: settings.MAX_BYTES_PER_PARTITION,
      maxBytesPerPartition: settings.MAX_BYTES_PER_PARTITION,
      maxWaitTimeInMs: settings.MAX_WAIT_MS,
      rebalanceTimeout: settings.MAX_POLL_INTERVAL_MS,
      ...(classic && {
        sessionTimeout: settings.SESSION_TIMEOUT_MS,
        heartbeatInterval: settings.HEARTBEAT_INTERVAL_MS,
      }),
      logLevel: logLevel.NOTHING,
    },
  })

  await consumer.connect()
  await consumer.subscribe({ topic: options.topic })
  await consumer.run({
    partitionsConsumedConcurrently: options.concurrency,
    eachBatch: ({ batch }) => handle(batch.partition, batch.messages),
  })

  return { stop: () => consumer.disconnect() }
}
