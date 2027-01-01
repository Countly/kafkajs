const { pathToFileURL } = require('node:url')
const settings = require('../settings')

/**
 * The batch stream of `@platformatic/kafka`. Each batch holds one partition. Batches of different
 * partitions are handled at the same time, up to `concurrency`, and those of one partition in
 * order; the stream is not read while the limit is reached. Automatic commits follow what was
 * fetched, so they are off and the offsets of handled records are committed on the shared interval.
 */
module.exports = async (options, handle) => {
  const entry = pathToFileURL(options.load.resolve(options.package)).href
  const { Consumer, MessagesStreamModes, MessagesStreamFallbackModes } = await import(entry)
  const group =
    options.protocol === 'consumer'
      ? { groupProtocol: 'consumer' }
      : {
          sessionTimeout: settings.SESSION_TIMEOUT_MS,
          heartbeatInterval: settings.HEARTBEAT_INTERVAL_MS,
          rebalanceTimeout: settings.MAX_POLL_INTERVAL_MS,
        }
  const consumer = new Consumer({
    clientId: settings.CLIENT_ID,
    groupId: options.groupId,
    bootstrapBrokers: options.brokers,
    checkCrcs: true,
    ...group,
  })
  consumer.on('consumer:group:join', () => options.onEvent('join'))
  consumer.on('consumer:group:rebalance', () => options.onEvent('revoke'))
  consumer.on('error', () => options.onEvent('error'))

  const stream = await consumer.consume({
    topics: [options.topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    autocommit: false,
    batch: options.batchSize,
    maxWaitTime: settings.MAX_WAIT_MS,
    minBytes: settings.MIN_BYTES,
    maxBytesPerPartition: settings.MAX_BYTES_PER_PARTITION,
    maxBytes: settings.MAX_BYTES,
  })

  const handledOffsets = new Map()
  const commit = async () => {
    const offsets = [...handledOffsets.values()]
    handledOffsets.clear()
    if (offsets.length > 0) await consumer.commit({ offsets })
  }
  const timer = setInterval(() => commit().catch(options.onFailure), settings.COMMIT_INTERVAL_MS)

  const state = { stopping: false, active: 0, wake: () => {} }
  const lastOfPartition = new Map()
  const handleBatch = async (previous, { partition, messages }) => {
    await previous
    await handle(partition, messages)
    const { offset, leaderEpoch } = messages[messages.length - 1]
    handledOffsets.set(partition, {
      topic: options.topic,
      partition,
      offset: offset + 1n,
      leaderEpoch,
    })
  }
  const release = () => {
    state.active--
    state.wake()
  }
  const read = async () => {
    for await (const batch of stream) {
      if (state.stopping) return
      const previous = lastOfPartition.get(batch.partition)
      const current = handleBatch(previous, batch).catch(options.onFailure).finally(release)
      lastOfPartition.set(batch.partition, current)
      state.active++
      while (state.active >= options.concurrency && !state.stopping) {
        await new Promise((resolve) => {
          state.wake = resolve
        })
      }
    }
    if (!state.stopping) throw new Error('the message stream ended')
  }
  const reading = read().catch((error) => {
    if (!state.stopping) options.onFailure(error)
  })

  return {
    stop: async () => {
      state.stopping = true
      state.wake()
      await Promise.all(lastOfPartition.values())
      clearInterval(timer)
      await commit()
      await stream.close().catch(() => options.onEvent('error'))
      await reading
      await consumer.close(true)
    },
  }
}
