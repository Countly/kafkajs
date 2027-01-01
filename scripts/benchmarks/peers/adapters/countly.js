const settings = require('../settings')

/**
 * `eachBatch` of `@countly/kafkajs`. A release without `maxPollInterval` takes the same value as
 * `rebalanceTimeout`.
 */
module.exports = async (options, handle) => {
  const { Kafka, logLevel } = options.load(options.package)
  const kafka = new Kafka({
    clientId: settings.CLIENT_ID,
    brokers: options.brokers,
    logLevel: logLevel.NOTHING,
  })
  const pollLimit =
    options.package === '@countly/kafkajs'
      ? { maxPollInterval: settings.MAX_POLL_INTERVAL_MS }
      : { rebalanceTimeout: settings.MAX_POLL_INTERVAL_MS }
  const group =
    options.protocol === 'consumer'
      ? { groupProtocol: 'consumer' }
      : {
          sessionTimeout: settings.SESSION_TIMEOUT_MS,
          heartbeatInterval: settings.HEARTBEAT_INTERVAL_MS,
        }
  const consumer = kafka.consumer({
    groupId: options.groupId,
    checkCrcs: true,
    maxWaitTimeInMs: settings.MAX_WAIT_MS,
    minBytes: settings.MIN_BYTES,
    maxBytesPerPartition: settings.MAX_BYTES_PER_PARTITION,
    maxBytes: settings.MAX_BYTES,
    ...pollLimit,
    ...group,
  })

  consumer.on(consumer.events.GROUP_JOIN, () => options.onEvent('join'))
  consumer.on(consumer.events.CRASH, ({ payload }) => options.onFailure(payload.error))

  await consumer.connect()
  await consumer.subscribe({ topics: [options.topic], fromBeginning: true })
  await consumer.run({
    autoCommit: true,
    autoCommitInterval: settings.COMMIT_INTERVAL_MS,
    partitionsConsumedConcurrently: options.concurrency,
    eachBatch: ({ batch }) => handle(batch.partition, batch.messages),
  })

  return {
    stop: async () => {
      await consumer.stop()
      await consumer.disconnect()
    },
  }
}
