/**
 * Measures one client in this process, which `run.js` forks: joins the group, warms up, measures,
 * closes, and then compares the committed offsets with the handled ones.
 * Usage: node runOne.js '<json>'   sends `{ result }` or `{ error }` to its parent
 */
const fs = require('node:fs')
const os = require('node:os')
const { setTimeout: sleep } = require('node:timers/promises')
const { PerformanceObserver, monitorEventLoopDelay } = require('node:perf_hooks')
const settings = require('./settings')
const { load, versionOf, startClient } = require('./clients')
const { connectLoad } = require('./loadClient')

const MIB = 1024 * 1024
const WORST_WINDOW_SECONDS = 10
const STALL_MS = 1000
const SINK_WAIT_MS = 5
const PROGRESS_MS = 50
const LAG_SAMPLE_MS = 10000
const MAX_LATENCY_MS = 120000
const FIRST_RECORD_TIMEOUT_MS = 120000
const CLOSE_TIMEOUT_MS = 90000
/** Part of the backlog that must be written before the consumer starts. */
const BACKLOG_READY = 0.9

const sum = (values) => values.reduce((total, value) => total + value, 0)
const quantile = (sorted, q) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))]
const ascending = (values) => values.toSorted((a, b) => a - b)
const median = (values) => quantile(ascending(values), 0.5)

/**
 * @param {number[]} perSecond records handled in each whole second
 * @returns {number} the lowest mean rate of any ten consecutive seconds
 */
const worstWindow = (perSecond) => {
  const size = Math.min(WORST_WINDOW_SECONDS, perSecond.length)
  let worst = Infinity
  for (let from = 0; from + size <= perSecond.length; from++) {
    worst = Math.min(worst, sum(perSecond.slice(from, from + size)) / size)
  }
  return worst
}

/**
 * @param {Uint32Array} histogram records counted by whole milliseconds
 * @param {number} q
 * @returns {number} the latency in ms that the share `q` of the records did not exceed
 */
const latencyAt = (histogram, q) => {
  const target = sum(histogram) * q
  let seen = 0
  for (let ms = 0; ms < histogram.length; ms++) {
    seen += histogram[ms]
    if (seen >= target) return ms
  }
  return histogram.length - 1
}

const measure = async (config, onFailure) => {
  const { client, workload, brokers, topic, groupId, partitions } = config
  const nextOffset = new Array(partitions).fill(0)
  const lastHandledAt = new Array(partitions).fill(null)
  const latency = new Uint32Array(MAX_LATENCY_MS + 1)
  const perSecond = new Array(workload.measureSeconds).fill(0)
  const recordsPerCall = []
  const memory = []
  const events = {}
  const gc = { totalMs: 0, longestMs: 0 }
  const stalls = { count: 0, longestMs: 0 }
  const state = { measuring: false, startedAt: 0, handled: 0, sink: 0 }
  const totals = { records: 0, bytes: 0, missing: 0, duplicates: 0 }

  const noteGap = (partition, now) => {
    const since = lastHandledAt[partition] ?? state.startedAt
    const gap = now - since
    stalls.longestMs = Math.max(stalls.longestMs, gap)
    if (gap > STALL_MS) stalls.count++
    lastHandledAt[partition] = now
  }

  const account = (partition, messages) => {
    let bytes = 0
    for (const message of messages) {
      const offset = Number(message.offset)
      const expected = nextOffset[partition]
      if (offset < expected) {
        totals.duplicates++
      } else {
        totals.missing += offset - expected
        nextOffset[partition] = offset + 1
      }
      bytes += message.value.length
    }
    state.handled += messages.length
    if (!state.measuring) return

    const now = performance.now()
    const second = Math.floor((now - state.startedAt) / 1000)
    if (second < perSecond.length) perSecond[second] += messages.length
    totals.records += messages.length
    totals.bytes += bytes
    recordsPerCall.push(messages.length)
    noteGap(partition, now)
  }

  const handle = async (partition, messages) => {
    if (workload.paced && state.measuring) {
      const now = Date.now()
      for (const message of messages) {
        const ms = now - Number(message.timestamp)
        latency[Math.min(MAX_LATENCY_MS, Math.max(0, ms))]++
      }
    }
    if (workload.handler === 'parse') {
      for (const message of messages) state.sink += JSON.parse(message.value).amount
    } else {
      for (const message of messages) state.sink += Number(message.offset) + message.value.length
    }
    if (workload.handler === 'sink') await sleep(SINK_WAIT_MS)
    account(partition, messages)
  }
  const handleOrFail = (partition, messages) =>
    handle(partition, messages).catch((error) => {
      onFailure(error)
      throw error
    })

  const generator = await connectLoad(config.generator)
  const sizes = workload.valueBytes.join(',')
  const goal = workload.paced ? `RATE ${config.rate}` : `WINDOW ${workload.window}`
  await generator.ask(`LOAD ${topic} ${partitions} ${sizes} ${goal}`)
  if (!workload.paced) {
    const ready = workload.window * BACKLOG_READY
    for (;;) {
      const { acked, errors, lastError } = await generator.ask('STATS')
      if (errors > 0) throw new Error(`the load generator failed: ${lastError}`)
      if (acked.every((offset) => offset >= ready)) break
      await sleep(200)
    }
  }

  new PerformanceObserver((list) => {
    if (!state.measuring) return
    for (const { duration } of list.getEntries()) {
      gc.totalMs += duration
      gc.longestMs = Math.max(gc.longestMs, duration)
    }
  }).observe({ entryTypes: ['gc'] })

  const joinedFrom = performance.now()
  const consumer = await startClient(
    client,
    {
      brokers,
      topic,
      groupId,
      concurrency: workload.concurrency,
      protocol: config.protocol,
      onEvent: (type) => {
        events[type] = (events[type] ?? 0) + 1
      },
      onFailure,
    },
    handleOrFail
  )
  const progress = setInterval(() => generator.send(`P ${nextOffset.join(' ')}`), PROGRESS_MS)
  while (state.handled === 0) {
    if (performance.now() - joinedFrom > FIRST_RECORD_TIMEOUT_MS) {
      throw new Error(`no record within ${FIRST_RECORD_TIMEOUT_MS} ms`)
    }
    await sleep(10)
  }
  const firstRecordMs = performance.now() - joinedFrom
  await sleep(workload.warmupSeconds * 1000)

  const sampler = setInterval(() => memory.push(process.memoryUsage()), 1000)
  const loopDelay = monitorEventLoopDelay({ resolution: 10 })
  const lag = []
  generator.send('MEASURE')
  loopDelay.enable()
  const cpuBefore = process.cpuUsage()
  state.startedAt = performance.now()
  state.measuring = true
  const endsAt = state.startedAt + workload.measureSeconds * 1000
  while (performance.now() < endsAt) {
    await sleep(Math.min(LAG_SAMPLE_MS, Math.max(1, endsAt - performance.now())))
    const { acked } = await generator.ask('STATS')
    lag.push(sum(acked.map((offset, partition) => offset - nextOffset[partition])))
  }
  state.measuring = false
  const endedAt = performance.now()
  const seconds = (endedAt - state.startedAt) / 1000
  const cpu = process.cpuUsage(cpuBefore)
  loopDelay.disable()
  clearInterval(sampler)
  for (let partition = 0; partition < partitions; partition++) noteGap(partition, endedAt)
  const peakRssKib = Number(/VmHWM:\s+(\d+)/.exec(fs.readFileSync('/proc/self/status', 'utf8'))[1])

  const closeFrom = performance.now()
  const closed = await Promise.race([
    consumer.stop().then(() => true),
    sleep(CLOSE_TIMEOUT_MS, false, { ref: false }),
  ])
  const closeMs = performance.now() - closeFrom
  clearInterval(progress)
  const produced = await generator.ask('STOP')
  generator.close()

  const { Kafka, logLevel } = load('@countly/kafkajs')
  const admin = new Kafka({
    clientId: settings.CLIENT_ID,
    brokers,
    logLevel: logLevel.NOTHING,
  }).admin()
  await admin.connect()
  const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] })
  await admin.disconnect()
  const isAhead = ({ partition, offset }) => Number(offset) > nextOffset[partition]
  const committedAhead = committed.partitions.some(isAhead)

  const steady = memory.slice(Math.floor((memory.length * 2) / 3))
  const calls = ascending(recordsPerCall)
  const problems = []
  if (!closed) problems.push(`the consumer did not close within ${CLOSE_TIMEOUT_MS} ms`)
  if (totals.missing > 0) problems.push(`${totals.missing} records were never handled`)
  if (committedAhead) problems.push('an offset past the last handled record was committed')
  if (produced.errors > 0) problems.push(`the load generator failed: ${produced.lastError}`)
  if (!workload.paced && (produced.lagSamples === 0 || produced.emptySamples > 0)) {
    problems.push('a partition ran out of backlog, so the rate is not the consumer limit')
  }

  return {
    problems,
    records: totals.records,
    seconds,
    recordsPerSecond: totals.records / seconds,
    worstTenSecondsPerSecond: worstWindow(perSecond),
    megabytesPerSecond: totals.bytes / 1e6 / seconds,
    recordsPerCallP50: calls.length > 0 ? quantile(calls, 0.5) : null,
    recordsPerCallP99: calls.length > 0 ? quantile(calls, 0.99) : null,
    cpuMicrosPerRecord: (cpu.user + cpu.system) / totals.records,
    peakRssMib: peakRssKib / 1024,
    steadyRssMib: median(steady.map(({ rss }) => rss)) / MIB,
    steadyHeapMib: median(steady.map(({ heapUsed }) => heapUsed)) / MIB,
    partitionStalls: stalls.count,
    longestPartitionGapMs: stalls.longestMs,
    eventLoopDelayMaxMs: loopDelay.max / 1e6,
    gc,
    latencyMs: workload.paced
      ? {
          p50: latencyAt(latency, 0.5),
          p99: latencyAt(latency, 0.99),
          p999: latencyAt(latency, 0.999),
        }
      : null,
    lag,
    lowestLag: Math.min(...produced.lowestLag),
    firstRecordMs,
    closeMs,
    duplicates: totals.duplicates,
    events,
    environment: {
      node: process.versions.node,
      client: versionOf(client),
      cpu: os.cpus()[0].model,
    },
  }
}

const main = async () => {
  const failure = {}
  const failed = new Promise((resolve, reject) => {
    failure.raise = reject
  })
  try {
    const config = JSON.parse(process.argv[2])
    return { result: await Promise.race([measure(config, failure.raise), failed]) }
  } catch (error) {
    return { error: error.stack }
  }
}

main().then((answer) => process.send(answer, () => process.exit(0)))
