const { setTimeout: sleep } = require('node:timers/promises')
const settings = require('../settings')

const CONSUME_TIMEOUT_MS = 100
const ERROR_PAUSE_MS = 100

const settle = (call) =>
  new Promise((resolve, reject) => {
    call((error, result) => (error ? reject(error) : resolve(result)))
  })

/**
 * `consume(n, callback)` of the native API of `@confluentinc/kafka-javascript`. One call returns
 * records of several partitions, so they are split by partition and up to `concurrency` partitions
 * are handled at once; the next call waits for all of them. An offset is stored, and so committed,
 * only after its record was handled. The timeout applies to the first record alone: otherwise a
 * call waits for it again before every further record.
 */
module.exports = async (options, handle) => {
  const { KafkaConsumer, CODES } = options.load(options.package)
  const group =
    options.protocol === 'consumer'
      ? { 'group.protocol': 'consumer' }
      : {
          'session.timeout.ms': settings.SESSION_TIMEOUT_MS,
          'heartbeat.interval.ms': settings.HEARTBEAT_INTERVAL_MS,
        }
  const consumer = new KafkaConsumer(
    {
      'bootstrap.servers': options.brokers.join(','),
      'client.id': settings.CLIENT_ID,
      'group.id': options.groupId,
      'check.crcs': true,
      'enable.auto.commit': true,
      'auto.commit.interval.ms': settings.COMMIT_INTERVAL_MS,
      'enable.auto.offset.store': false,
      'fetch.wait.max.ms': settings.MAX_WAIT_MS,
      'fetch.min.bytes': settings.MIN_BYTES,
      'max.partition.fetch.bytes': settings.MAX_BYTES_PER_PARTITION,
      'fetch.max.bytes': settings.MAX_BYTES,
      'max.poll.interval.ms': settings.MAX_POLL_INTERVAL_MS,
      ...group,
      rebalance_cb: (error, assignment) => {
        const assigned = error.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS
        const cooperative = consumer.rebalanceProtocol() === 'COOPERATIVE'
        options.onEvent(assigned ? 'join' : 'revoke')
        if (assigned && cooperative) consumer.incrementalAssign(assignment)
        else if (assigned) consumer.assign(assignment)
        else if (cooperative) consumer.incrementalUnassign(assignment)
        else consumer.unassign()
      },
    },
    { 'auto.offset.reset': 'earliest' }
  )
  consumer.on('event.error', () => options.onEvent('error'))

  await settle((done) => consumer.connect({}, done))
  consumer.subscribe([options.topic])
  consumer.setDefaultConsumeTimeout(CONSUME_TIMEOUT_MS)
  consumer.setDefaultIsTimeoutOnlyForFirstMessage(true)

  const handleAll = async (messages) => {
    const byPartition = new Map()
    for (const message of messages) {
      const records = byPartition.get(message.partition)
      if (records) records.push(message)
      else byPartition.set(message.partition, [message])
    }

    const waiting = [...byPartition]
    const work = async () => {
      while (waiting.length > 0) {
        const [partition, records] = waiting.shift()
        await handle(partition, records)
        const offset = records[records.length - 1].offset + 1
        consumer.offsetsStore([{ topic: options.topic, partition, offset }])
      }
    }
    await Promise.all(Array.from({ length: options.concurrency }, work))
  }

  const pauseAfterError = async () => {
    options.onEvent('error')
    await sleep(ERROR_PAUSE_MS)
    return []
  }
  const state = { stopping: false }
  const poll = async () => {
    while (!state.stopping) {
      const consumed = settle((done) => consumer.consume(options.batchSize, done))
      await handleAll(await consumed.catch(pauseAfterError))
    }
  }
  const polling = poll().catch(options.onFailure)

  return {
    stop: async () => {
      state.stopping = true
      await polling
      await settle((done) => consumer.disconnect(done))
    },
  }
}
