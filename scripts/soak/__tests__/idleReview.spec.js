jest.mock('../../../src/utils/shuffle', () => (values) => values)
const { instrument, IdleSocketCheck, PROFILES } = require('../soak')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { logLevel } = require('../../../index')

/** The public `metadataMaxAge` default, in milliseconds. */
const DEFAULT_METADATA_MAX_AGE = 300000

/**
 * Counts the metadata refreshes a send after cache expiry must have started. The first observation
 * that sees one more answered Metadata request is an upper bound on when that answer stamped the
 * cache, so the cache expires by then plus `maxAge`; a send starting later must refresh, and no
 * further one is counted until the next answer is observed.
 * @param {number} maxAge metadata cache age in milliseconds
 * @param {() => number} answered answered Metadata requests so far
 * @returns {{observe: () => void, starting: () => void, forced: () => number}} the tally
 */
const forcedRefreshes = (maxAge, answered) => {
  let seen = 0
  let expiry = Infinity
  let count = 0
  return {
    observe: () => {
      const total = answered()
      if (total > seen) {
        seen = total
        expiry = Date.now() + maxAge
      }
    },
    starting: () => {
      if (Date.now() > expiry) {
        count++
        expiry = Infinity
      }
    },
    forced: () => count,
  }
}

/**
 * Exercises real producer metadata, sockets and reaping on a fixed valid broker order.
 * @param {object} options producer cache age and measured profile length
 * @param {number} [options.metadataMaxAge] omitted preserves the public default
 * @param {number} [options.duration=0] fake-clock profile length; zero runs one cycle
 * @param {number} [options.idleFor=0] fake milliseconds the producer idles, all its sockets reaped,
 *   after a first cycle has stamped its metadata cache; counted in the profile's duration
 * @returns {Promise<void>}
 * @throws {Error} an ordinary healthy-success assertion or fixture cleanup failure
 */
const healthyIdle = async ({ metadataMaxAge, duration = 0, idleFor = 0 } = {}) => {
  jest.useFakeTimers({ doNotFake: ['setImmediate', 'queueMicrotask', 'hrtime'] })
  const nodes = [
    { id: 1, host: 'localhost', port: 9093 },
    { id: 0, host: 'localhost', port: 9092 },
  ]
  const seam = producerScript(createScriptedCluster({ nodes }), { topic: 'idle-topic' })
  const box = instrument(
    {
      brokers: ['localhost:9092'],
      socketFactory: seam.socketFactory,
      logLevel: logLevel.NOTHING,
      connectionsMaxIdle: 5000,
      connectionTimeout: 1000,
    },
    { activeResources: false, socketIdentities: true }
  )
  const producer = box.kafka.producer({
    idempotent: true,
    ...(metadataMaxAge === undefined ? {} : { metadataMaxAge }),
  })
  const readings = []
  /** Reads the real instrumented producer counters without changing them.
   * @returns {Promise<object>} resource reading */
  const probe = {
    snapshot: async () => {
      const row = await pump(box.probe.snapshot())
      readings.push(row)
      return row
    },
  }
  const refreshes = forcedRefreshes(
    metadataMaxAge ?? DEFAULT_METADATA_MAX_AGE,
    () =>
      seam
        .requests()
        .filter(({ api, answeredOrder }) => api === 'Metadata' && answeredOrder !== undefined)
        .length
  )
  /** Observes one bounded producer operation and moves fake time only while it waits on a timer.
   * The scripted sockets answer on real `setImmediate` turns, so those are flushed first, until the
   * seam reports two quiet turns in a row (nothing unanswered, no dial pending) or 200 turns are
   * spent as a progress bound; then the clock jumps to the next due timer. It costs a few real
   * yields per fired timer, not per fake millisecond.
   * @param {Promise<*>} promise producer work, observed immediately
   * @returns {Promise<*>} result
   * @throws {Error} the operation error or fixture progress failure */
  const pump = async (promise) => {
    let finished = false
    let result
    let problem
    promise.then(
      (value) => {
        finished = true
        result = value
      },
      (error) => {
        finished = true
        problem = error
      }
    )
    for (let jump = 0; jump < 400; jump++) {
      let quiet = 0
      for (let hop = 0; hop < 200 && quiet < 2; hop++) {
        if (finished) break
        await new Promise((resolve) => setImmediate(resolve))
        quiet = seam.isQuiet() ? quiet + 1 : 0
      }
      if (finished) break
      await jest.advanceTimersToNextTimerAsync()
    }
    if (!finished)
      throw new Error(
        'Fixture did not settle: ' + JSON.stringify(seam.requests().map(({ api }) => api))
      )
    if (problem) throw problem
    return result
  }
  /** Moves fake time over a quiet interval, which has no outstanding sends or observations.
   * @param {number} ms fake milliseconds
   * @returns {Promise<void>} */
  const nap = async (ms) => {
    jest.advanceTimersByTime(ms)
    await jest.advanceTimersByTimeAsync(0)
    refreshes.observe()
  }
  const check = new IdleSocketCheck({
    producer: {
      send: async (...args) => {
        refreshes.observe()
        refreshes.starting()
        try {
          return await pump(producer.send(...args))
        } finally {
          refreshes.observe()
        }
      },
    },
    probe,
    topic: 'idle-topic',
    record: () => {},
    nap,
  })
  try {
    await pump(producer.connect())
    refreshes.observe()
    const startedAt = Date.now()
    let outcome
    try {
      const deadline = Date.now() + duration
      if (idleFor) {
        // Connect fetches no metadata; the first send does. Stamp the cache before idling, or the
        // expiry would start after the lead-in.
        await check.cycle()
        await nap(idleFor)
        for (let hop = 0; hop < 200 && !seam.isQuiet(); hop++) {
          await new Promise((resolve) => setImmediate(resolve))
        }
      }
      do {
        await check.cycle()
      } while (Date.now() < deadline)
    } catch (error) {
      outcome = error
    }
    const elapsed = Date.now() - startedAt
    // After the cold first reading only a metadata refresh, which uses the bootstrap node, can
    // leave a second socket open next to the leader's.
    const expansion = readings
      .map(({ sockets }, index) => ({ index, sockets }))
      .filter(({ index, sockets }) => index > 0 && sockets.open === 2)
    const metadataRequests = seam.requests().filter(({ api }) => api === 'Metadata').length
    process.stdout.write(
      JSON.stringify({
        metadataMaxAge: metadataMaxAge ?? 'default',
        elapsed,
        readingCount: readings.length,
        metadataRequests,
        expansion: expansion.slice(0, 1),
        readings: readings.slice(-5).map(({ sockets }) => sockets),
        outcome: outcome?.message,
      }) + '\n'
    )
    expect(outcome).toBeUndefined()
    expect(elapsed).toBeGreaterThanOrEqual(duration)
    if (duration) expect(elapsed).toBeLessThan(duration + 13000)
    if (duration || metadataMaxAge === 9000) {
      // Metadata is refreshed lazily by the first send after expiry, so which reading of a cycle
      // shows the expansion follows from where the expiry falls in the cycle and is not asserted.
      expect(expansion.length).toBeGreaterThan(0)
      // An idle lead-in must still leave a whole steady cycle before the expiry.
      if (idleFor) expect(expansion[0].index).toBeGreaterThanOrEqual(10)
      // The expansion needs a refresh after the cold start, so at least two requests were written.
      expect(metadataRequests).toBeGreaterThanOrEqual(Math.max(2, 1 + refreshes.forced()))
    }
    for (let index = 0; index < readings.length; index += 5) {
      const [warmup, warmIdle, before, idle, reopened] = readings.slice(index, index + 5)
      for (const row of [warmIdle, idle]) {
        expect(row.sockets.open).toBe(0)
        expect(row.sockets.live).toEqual([])
        expect(row.queueDepth).toBe(0)
      }
      for (const [previous, next] of [
        [warmIdle, before],
        [idle, reopened],
      ]) {
        expect(next.sockets.live.length).toBe(next.sockets.open)
        expect(new Set(next.sockets.live.map(({ node }) => node)).size).toBe(next.sockets.open)
        expect(
          next.sockets.live.every(
            ({ id, node }) => id > previous.sockets.created && next.socketNodes.includes(node)
          )
        ).toBe(true)
      }
      expect(warmup.sockets.open).toBeGreaterThan(0)
    }
  } finally {
    await pump(producer.disconnect({ timeout: 0 }))
    seam.assertClean()
    expect(jest.getTimerCount()).toBe(0)
    jest.useRealTimers()
  }
}

test('a healthy idle cycle succeeds when the bootstrap differs from the topic leader', async () => {
  await healthyIdle()
})

test('a healthy idle cycle completes when GC enables delayed heap sampling', async () => {
  const gc = globalThis.gc
  try {
    globalThis.gc = () => {}
    await healthyIdle()
  } finally {
    globalThis.gc = gc
    jest.useRealTimers()
  }
})

/**
 * Every cycle ends with its sockets reaped and its queue empty (asserted on each idle reading), and
 * the metadata stamped by the first send is the only state that ages, so the cycles before its
 * expiry repeat the single-cycle cases. After that first cycle the producer idles through them and
 * cycles from two cycles (each at least 12000 ms of naps) before the default expiry to the end of
 * the profile.
 */
test('healthy default metadata expiry does not fail a full duration idle profile', async () => {
  expect(PROFILES.idle).toEqual([{ name: 'idle', workload: 'idle', ms: 420000 }])
  const duration = PROFILES.idle[0].ms
  const idleFor = DEFAULT_METADATA_MAX_AGE - 30000
  const cycleMs = 2 * 6000 // the two naps of IdleSocketCheck.cycle
  expect(duration - DEFAULT_METADATA_MAX_AGE).toBeGreaterThan(2 * cycleMs)
  await healthyIdle({ duration, idleFor })
}, 300000)

test('healthy metadata expiry at 9000 ms permits an additional metadata socket', async () => {
  await healthyIdle({ metadataMaxAge: 9000 })
})

/**
 * Advances bounded fixture time while observing the task from its creation.
 * @param {Promise<*>} work an immediately observed foreground operation
 * @returns {Promise<*>} its result
 * @throws {Error} the operation error or a fixture progress failure
 */
const drive = async (work) => {
  let done = false
  let result
  let problem
  work.then(
    (value) => {
      done = true
      result = value
    },
    (error) => {
      done = true
      problem = error
    }
  )
  for (let turn = 0; turn < 1000; turn++) {
    if (done) break
    await jest.advanceTimersByTimeAsync(50)
  }
  if (!done) throw new Error('Idle main fixture did not settle')
  if (problem) throw problem
  return result
}

test('main routes idle through the measured workload and closes its counted producer', async () => {
  jest.useFakeTimers({ doNotFake: ['setImmediate', 'queueMicrotask', 'hrtime'] })
  jest.setSystemTime(10000)
  const seam = producerScript(
    createScriptedCluster({
      nodes: [
        { id: 1, host: 'localhost', port: 9093 },
        { id: 0, host: 'localhost', port: 9092 },
      ],
    }),
    { topic: 'soak-10000' }
  )
  const rows = []
  const gc = globalThis.gc
  const disconnect = jest.fn(async () => {})
  const consumer = {
    connect: async () => {},
    subscribe: async () => {},
    run: async () => {},
    disconnect,
  }
  const admin = {
    connect: async () => {},
    createTopics: async () => {},
    disconnect: async () => {},
  }
  let driver, running
  try {
    globalThis.gc = () => {}
    jest.doMock('../../../src/network/socketFactory', () => () => seam.socketFactory)
    jest.doMock('../../../testHelpers/e2eEvidence', () => ({
      writeEvidence: (_stem, row) => rows.push(row),
    }))
    jest.doMock('../../../testHelpers/resourceProbe', () => {
      const real = jest.requireActual('../../../testHelpers/resourceProbe')
      return {
        ...real,
        createResourceProbe: (ports) =>
          real.createResourceProbe({ ...ports, activeResources: false }),
      }
    })
    jest.doMock('../../clients', () => ({
      Clients: {
        use: async (_kafka, body) => {
          try {
            return await body({ admin: () => admin, consumer: () => consumer })
          } finally {
            await consumer.disconnect()
          }
        },
      },
    }))
    jest.isolateModules(() => {
      driver = require('../soak')
    })
    running = jest.spyOn(driver.Soak.prototype, 'run').mockImplementation(async function () {
      expect(this.context.idleSocketCheck).toBeInstanceOf(driver.IdleSocketCheck)
      await this.workloads.idle(this.context, 1)
      return { ok: true }
    })
    expect(
      await drive(driver.main('idle', { brokers: ['localhost:9092'], phaseSeconds: 1 }))
    ).toEqual({ ok: true })
    expect(running).toHaveBeenCalledTimes(1)
    const cycles = rows.filter(({ kind }) => kind === 'idle-cycle')
    expect(cycles).toHaveLength(1)
    expect(cycles[0]).toMatchObject({
      config: { connectionsMaxIdle: 5000 },
      wireVersions: { Produce: expect.any(Number) },
      warmIdle: { sockets: { open: 0 } },
      idle: { sockets: { open: 0 } },
      before: { sockets: { open: 1 } },
      reopened: { sockets: { open: 1 } },
    })
    expect(seam.requests().filter(({ api }) => api === 'Produce')).toHaveLength(3)
    expect(seam.sockets().every((socket) => socket.destroyed)).toBe(true)
    expect(disconnect).toHaveBeenCalled()
    seam.assertClean()
  } finally {
    running?.mockRestore()
    jest.dontMock('../../../src/network/socketFactory')
    jest.dontMock('../../../testHelpers/e2eEvidence')
    jest.dontMock('../../clients')
    jest.dontMock('../../../testHelpers/resourceProbe')
    globalThis.gc = gc
    expect(jest.getTimerCount()).toBe(0)
    jest.useRealTimers()
  }
})

test('identity observations stay coherent when heap sampling spans an idle expiry', async () => {
  jest.useFakeTimers({ doNotFake: ['setImmediate', 'queueMicrotask', 'hrtime'] })
  const gc = globalThis.gc
  const seam = producerScript(
    createScriptedCluster({ nodes: [{ id: 0, host: 'localhost', port: 9092 }] }),
    { topic: 'idle-topic' }
  )
  let producer
  try {
    globalThis.gc = () => {}
    const box = instrument(
      {
        brokers: ['localhost:9092'],
        socketFactory: seam.socketFactory,
        logLevel: logLevel.NOTHING,
        connectionsMaxIdle: 5000,
      },
      { activeResources: false, socketIdentities: true }
    )
    producer = box.kafka.producer({ idempotent: true })
    await drive(producer.connect())
    await drive(
      producer.send({ topic: 'idle-topic', messages: [{ partition: 0, value: 'sample' }] })
    )
    await jest.advanceTimersByTimeAsync(4900)
    const row = await drive(box.probe.snapshot())
    expect(row.sockets.open).toBeGreaterThan(0)
    expect(row.sockets.live).toHaveLength(row.sockets.open)
    expect(seam.sockets().every((socket) => socket.destroyed)).toBe(true)
  } finally {
    if (producer) await drive(producer.disconnect({ timeout: 0 }))
    seam.assertClean()
    globalThis.gc = gc
    expect(jest.getTimerCount()).toBe(0)
    jest.useRealTimers()
  }
})
