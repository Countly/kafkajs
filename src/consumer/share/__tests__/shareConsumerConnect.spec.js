const Cluster = require('../../../cluster')
const BrokerPool = require('../../../cluster/brokerPool')
const apiKeys = require('../../../protocol/requests/apiKeys')
const { requests } = require('../../../protocol/requests')
const { ShareRun } = require('../shareRun')
const { TelemetryFactory } = require('../../../telemetry/factory')
const { LEVELS: logLevel } = require('../../../loggers')
const {
  A,
  acquire,
  deferred,
  fetchAnswer,
  flush,
  shareClient,
  topError,
  until,
} = require('../../../../testHelpers/shareHarness')
const {
  KafkaJSError,
  KafkaJSNonRetriableError,
  KafkaJSServerDoesNotSupportApiKey,
  KafkaJSShareGroupsNotSupportedError,
} = require('../../../errors')

const FATAL_JOIN_CODES = [30, 29, 81, 42, 35]
const RETRIABLE_JOIN_CODES = [14, 15, 16]
const REQUEST_TIMEOUT = 5000

/** Fake timers over a zero-based monotonic clock; no timer runs until `advance` delivers it. */
class Clock {
  /** @returns {void} Installs fake timers and a `performance.now` that starts at zero. */
  install() {
    jest.useFakeTimers({
      now: 1000000,
      doNotFake: ['setImmediate', 'queueMicrotask', 'nextTick', 'hrtime', 'performance'],
    })
    const origin = Date.now()
    jest.spyOn(performance, 'now').mockImplementation(() => Date.now() - origin)
  }

  /**
   * @param {number} ms Milliseconds of fake time to deliver, timer by timer.
   * @returns {Promise<void>} Resolves once the scripted sockets answered what the timers started.
   */
  async advance(ms) {
    await jest.advanceTimersByTimeAsync(ms)
    await flush()
  }

  /**
   * @param {() => boolean} predicate The reached-stage condition.
   * @param {string} what What is awaited, named by the failure.
   * @param {{step?: number, limit?: number}} [options] Fake milliseconds per check (100) and the
   *   most checks (40).
   * @returns {Promise<void>}
   * @throws {Error} When the condition does not hold after `limit` steps.
   */
  async advanceUntil(predicate, what, { step = 100, limit = 40 } = {}) {
    for (let turn = 0; turn < limit && !predicate(); turn++) await this.advance(step)
    if (!predicate()) throw new Error(`${what} did not happen`)
  }
}

describe('public share connection contract', () => {
  let clients = []
  const gates = []
  const settling = []
  /** @returns {{promise: Promise<void>, resolve: () => void}} A handler gate the cleanup releases. */
  const hold = () => {
    const gate = deferred()
    gates.push(gate)
    return gate
  }
  /**
   * @param {Function} handler An `eachMessage` handler that may wait on a held gate.
   * @returns {Function} The handler, whose promise the cleanup awaits once its gate is released.
   */
  const tracked = (handler) => (payload) => {
    const handled = handler(payload)
    settling.push(handled)
    return handled
  }
  /** @param {object} [options] Options of `shareClient`. @returns {object} A tracked client. */
  const open = (options) => {
    const h = shareClient(options)
    clients.push(h)
    return h
  }
  /** @param {object} h A client. @returns {{crashes: object[], joins: object[]}} Observed events. */
  const observe = (h) => {
    const seen = { crashes: [], joins: [], connects: [] }
    h.consumer.on(h.consumer.events.CRASH, ({ payload }) => seen.crashes.push(payload))
    h.consumer.on(h.consumer.events.GROUP_JOIN, ({ payload }) => seen.joins.push(payload))
    h.consumer.on(h.consumer.events.CONNECT, () => seen.connects.push(true))
    return seen
  }
  /** @param {object} h A client. @returns {Promise<void>} Subscribes to the one scripted topic. */
  const subscribe = (h) => h.consumer.subscribe({ topics: ['topic-a'] })
  /** @param {object} h A client. @param {object} [more] Handler overrides. @returns {Promise<void>} */
  const run = (h, more) => h.consumer.run({ eachMessage: async () => {}, ...more })
  /** @param {object} h A client. @param {object} features Replacement finalized-feature fields. */
  const advertise = (h, features) =>
    h.cluster.answer('ApiVersions', () => ({ ...h.cluster.apiVersionsAnswer(), ...features }))

  afterEach(async () => {
    const closing = clients
    clients = []
    for (const gate of gates.splice(0)) gate.resolve()
    await Promise.allSettled(settling.splice(0))
    jest.restoreAllMocks()
    jest.useRealTimers()
    for (const h of closing) await h.close()
  })

  test('refuses missing share APIs before sending a share frame', async () => {
    const h = open({ profile: 'default' })
    const error = await h.consumer.connect().catch((e) => e)
    expect(error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(error).toBeInstanceOf(KafkaJSServerDoesNotSupportApiKey)
    expect(error).toMatchObject({ reason: 'api-not-advertised', apiKey: 76, retriable: false })
    expect(h.frames(76, 78, 79)).toHaveLength(0)
    const control = open()
    await expect(control.consumer.connect()).resolves.toBeUndefined()
  })

  test('refuses a preview-only fetch version before sending a share frame', async () => {
    const h = open({ advertise: { ShareFetch: [1, 1] } })
    const error = await h.consumer.connect().catch((e) => e)
    expect(error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(error).toMatchObject({
      reason: 'api-version-range',
      apiKey: 78,
      apiName: 'ShareFetch',
      shareVersion: 1,
      retriable: false,
    })
    expect(h.cluster.apiVersionsTable()).toContainEqual({
      apiKey: 78,
      minVersion: 1,
      maxVersion: 1,
    })
    expect(h.frames(76, 78, 79)).toHaveLength(0)
    const released = open({ advertise: { ShareFetch: [2, 2] } })
    await expect(released.consumer.connect()).resolves.toBeUndefined()
  })

  test('checks finalized share support after API versions', async () => {
    const missing = open()
    advertise(missing, { finalizedFeatures: [], finalizedFeaturesEpoch: 7 })
    await expect(missing.consumer.connect()).rejects.toMatchObject({ reason: 'feature-disabled' })
    const disabled = open()
    advertise(disabled, {
      finalizedFeatures: [{ name: 'share.version', minVersionLevel: 0, maxVersionLevel: 0 }],
    })
    await expect(disabled.consumer.connect()).rejects.toMatchObject({
      reason: 'feature-disabled',
      shareVersion: 0,
    })
    const noApi = open({ profile: 'default' })
    advertise(noApi, { finalizedFeatures: [], finalizedFeaturesEpoch: 7 })
    await expect(noApi.consumer.connect()).rejects.toMatchObject({ reason: 'api-not-advertised' })
    const badRange = open({ advertise: { ShareFetch: [1, 1] } })
    advertise(badRange, { finalizedFeatures: [], finalizedFeaturesEpoch: 7 })
    await expect(badRange.consumer.connect()).rejects.toMatchObject({ reason: 'api-version-range' })
    for (const h of [missing, disabled, noApi, badRange])
      expect(h.frames(76, 78, 79)).toHaveLength(0)
    await expect(open().consumer.connect()).resolves.toBeUndefined()
  })

  test('a connect refusal names the API, both version ranges and its feature level', async () => {
    const implemented = (name) => {
      const versions = requests[name].versions.map(Number)
      return [Math.min(...versions), Math.max(...versions)]
    }
    const span = ([min, max]) => `v${min}-v${max}`

    const missing = open({ profile: 'default' })
    const absent = await missing.consumer.connect().catch((e) => e)
    expect(absent).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(absent).toMatchObject({
      reason: 'api-not-advertised',
      apiName: 'ShareGroupHeartbeat',
      brokerRange: null,
      clientRange: implemented('ShareGroupHeartbeat'),
    })
    expect(absent.message).toBe(
      'Share groups refused: api-not-advertised; ShareGroupHeartbeat: client implements ' +
        `${span(implemented('ShareGroupHeartbeat'))}, broker supports no version`
    )

    const preview = open({ advertise: { ShareFetch: [1, 1] } })
    const outside = await preview.consumer.connect().catch((e) => e)
    expect(outside).toMatchObject({
      reason: 'api-version-range',
      apiName: 'ShareFetch',
      brokerRange: [1, 1],
      clientRange: implemented('ShareFetch'),
    })
    expect(outside.message).toBe(
      'Share groups refused: api-version-range; ShareFetch: client implements ' +
        `${span(implemented('ShareFetch'))}, broker supports v1-v1`
    )

    const disabled = open()
    advertise(disabled, {
      finalizedFeatures: [{ name: 'share.version', minVersionLevel: 0, maxVersionLevel: 0 }],
    })
    const [heartbeat] = disabled.cluster
      .apiVersionsTable()
      .filter(({ apiKey }) => apiKey === apiKeys.ShareGroupHeartbeat)
    const off = await disabled.consumer.connect().catch((e) => e)
    expect(off).toMatchObject({
      reason: 'feature-disabled',
      apiName: 'ShareGroupHeartbeat',
      shareVersion: 0,
      brokerRange: [heartbeat.minVersion, heartbeat.maxVersion],
      clientRange: implemented('ShareGroupHeartbeat'),
    })
    expect(off.message).toBe(
      'Share groups refused: feature-disabled; ShareGroupHeartbeat: client implements ' +
        `${span(implemented('ShareGroupHeartbeat'))}, broker supports ` +
        `${span([heartbeat.minVersion, heartbeat.maxVersion])}; share.version level 0`
    )
  })

  test('defers unknown finalized features to the runtime answer', async () => {
    const restartOnFailure = jest.fn(async () => true)
    const h = open({ share: { retry: { restartOnFailure } } })
    advertise(h, { finalizedFeatures: [], finalizedFeaturesEpoch: -1 })
    const seen = observe(h)
    await subscribe(h)
    h.script('ShareGroupHeartbeat', [{ errorCode: 35 }])
    const error = await run(h).catch((e) => e)
    expect(error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(error).toMatchObject({ reason: 'refused-by-broker', apiKey: 76 })
    const advertisedOf = (client, apiKey) => {
      const [row] = client.cluster.apiVersionsTable().filter((entry) => entry.apiKey === apiKey)
      return [row.minVersion, row.maxVersion]
    }
    const implementedOf = (name) => {
      const versions = requests[name].versions.map(Number)
      return [Math.min(...versions), Math.max(...versions)]
    }
    expect(error.brokerRange).toEqual(advertisedOf(h, 76))
    expect(error.clientRange).toEqual(implementedOf('ShareGroupHeartbeat'))
    expect(error.message).toBe(
      'Share groups refused: refused-by-broker; ShareGroupHeartbeat: client implements ' +
        `v${implementedOf('ShareGroupHeartbeat').join('-v')}, broker supports ` +
        `v${advertisedOf(h, 76).join('-v')}`
    )
    await until(() => seen.crashes.length === 1, 'the crash event')
    expect(seen.crashes[0].error).toBe(error)
    expect(seen.crashes[0].restart).toBe(false)
    expect(restartOnFailure).toHaveBeenCalledTimes(1)
    expect(restartOnFailure).toHaveBeenCalledWith(error)

    const fetching = open({ share: { retry: { restartOnFailure } } })
    advertise(fetching, { finalizedFeatures: [], finalizedFeaturesEpoch: -1 })
    const second = observe(fetching)
    await subscribe(fetching)
    fetching.script('ShareFetch', [topError(35)])
    await run(fetching)
    await until(() => second.crashes.length === 1, 'the fetch crash event')
    expect(second.crashes[0].error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(second.crashes[0].error).toMatchObject({ reason: 'refused-by-broker', apiKey: 78 })
    expect(second.crashes[0].error.brokerRange).toEqual(advertisedOf(fetching, 78))
    expect(second.crashes[0].error.clientRange).toEqual(implementedOf('ShareFetch'))
    expect(second.crashes[0].restart).toBe(false)
  })

  test('gates each new leader before a share request without blocking a supported sibling', async () => {
    const h = open({
      nodes: 2,
      topics: {
        'topic-a': {
          topicId: A,
          partitions: [
            { leader: 0, epoch: 1 },
            { leader: 1, epoch: 1 },
          ],
        },
      },
    })
    h.cluster.answer('ApiVersions', (fields, record) => {
      const base = h.cluster.apiVersionsAnswer()
      return record.node === 1
        ? { ...base, apiKeys: base.apiKeys.filter(({ apiKey }) => apiKey !== 78) }
        : base
    })
    h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['a'])])])
    const seen = observe(h)
    jest.spyOn(BrokerPool.prototype, 'withBroker').mockImplementation(async function (
      callback,
      { fence } = {}
    ) {
      const broker = await this.findBroker({ nodeId: 0, fence })
      return callback({ nodeId: '0', broker })
    })
    await subscribe(h)
    const gate = h.hold({ api: 'ApiVersions', node: 1 })
    const handled = []
    await run(h, {
      eachMessage: async ({ partition, message }) => {
        handled.push([partition, message.offset])
      },
    })
    await until(() => gate.call !== null, 'the new leader capability gate')
    await until(() => handled.length === 1, 'the supported sibling delivery')
    expect(handled).toEqual([[0, '0']])
    expect(seen.crashes).toHaveLength(0)
    expect(h.frames(78, 79).filter(({ node }) => node === 1)).toHaveLength(0)
    gate.release()
    await until(() => seen.crashes.length === 1, 'the unsupported leader crash')
    expect(seen.crashes).toHaveLength(1)
    expect(seen.crashes[0].error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    const fetchVersions = requests.ShareFetch.versions.map(Number)
    const fetchRange = [Math.min(...fetchVersions), Math.max(...fetchVersions)]
    expect(seen.crashes[0].error).toMatchObject({
      reason: 'api-not-advertised',
      apiKey: 78,
      apiName: 'ShareFetch',
      brokerRange: null,
      clientRange: fetchRange,
    })
    expect(seen.crashes[0].error.message).toBe(
      'Share groups refused: api-not-advertised; ShareFetch: client implements ' +
        `v${fetchRange[0]}-v${fetchRange[1]}, broker supports no version`
    )
    expect(seen.crashes[0].restart).toBe(false)
    expect(h.frames(78, 79).filter(({ node }) => node === 1)).toHaveLength(0)
    expect(h.consumer.assignment()).toEqual([])
    const frames = h.frames(76, 78, 79).length
    await flush()
    expect(h.frames(76, 78, 79)).toHaveLength(frames)
    await expect(h.consumer.stop()).resolves.toBeUndefined()
  })

  test('coalesces repeated connect and preserves independent clients', async () => {
    const h = open()
    const seen = observe(h)
    await Promise.all([h.consumer.connect(), h.consumer.connect()])
    const negotiations = h.cluster.apiVersionTrace().length
    await h.consumer.connect()
    expect(h.cluster.apiVersionTrace()).toHaveLength(negotiations)
    expect(seen.connects).toHaveLength(1)
    const ordinary = h.client.consumer({ groupId: 'ordinary' })
    const producer = h.client.producer()
    const admin = h.client.admin()
    expect(Object.keys(ordinary.events)).toHaveLength(27)
    expect(Object.keys(h.consumer.events)).toHaveLength(18)
    expect(ordinary.events.TOPIC_METADATA_STATUS).toBe('consumer.topic_metadata_status')
    expect(h.consumer.events).not.toHaveProperty('TOPIC_METADATA_STATUS')
    expect(ordinary.events).not.toBe(h.consumer.events)
    expect(typeof ordinary.commitOffsets).toBe('function')
    expect(typeof producer.send).toBe('function')
    expect(typeof admin.describeShareGroups).toBe('function')
    expect(h.consumer.commitOffsets).toBeUndefined()
    expect(h.consumer.seek).toBeUndefined()
  })

  test('keeps share and ordinary clients on separate clusters, emitters and listeners', async () => {
    const clusters = []
    const connect = Cluster.prototype.connect
    jest.spyOn(Cluster.prototype, 'connect').mockImplementation(function (...args) {
      clusters.push(this)
      return connect.apply(this, args)
    })
    const h = open()
    const ordinary = h.client.consumer({ groupId: 'ordinary' })
    const admin = h.client.admin()
    const shareConnects = jest.fn()
    const ordinaryConnects = jest.fn()
    const removeShare = h.consumer.on(h.consumer.events.CONNECT, shareConnects)
    ordinary.on(ordinary.events.CONNECT, ordinaryConnects)
    await h.consumer.connect()
    expect([shareConnects.mock.calls.length, ordinaryConnects.mock.calls.length]).toEqual([1, 0])
    await ordinary.connect()
    await admin.connect()
    expect([shareConnects.mock.calls.length, ordinaryConnects.mock.calls.length]).toEqual([1, 1])
    const distinct = [...new Set(clusters)]
    expect(distinct).toHaveLength(3)
    expect(new Set(distinct.map(({ instrumentationEmitter }) => instrumentationEmitter)).size).toBe(
      3
    )
    expect(distinct.slice(0, 2).map(({ isolationLevel }) => isolationLevel)).toEqual([0, 1])
    removeShare()
    removeShare()
    await h.consumer.disconnect()
    await h.consumer.connect()
    await ordinary.disconnect()
    await ordinary.connect()
    expect([shareConnects.mock.calls.length, ordinaryConnects.mock.calls.length]).toEqual([1, 2])
    await ordinary.disconnect()
    await admin.disconnect()
  })

  test('cleans up a failed connection without leaving a ready client', async () => {
    const h = open()
    const seen = observe(h)
    advertise(h, { finalizedFeatures: [], finalizedFeaturesEpoch: 7 })
    await expect(h.consumer.connect()).rejects.toMatchObject({ reason: 'feature-disabled' })
    expect(seen.connects).toHaveLength(0)
    h.cluster.answer('ApiVersions', () => h.cluster.apiVersionsAnswer())
    await expect(h.consumer.connect()).resolves.toBeUndefined()
    expect(seen.connects).toHaveLength(1)

    const raced = open()
    const second = observe(raced)
    const gate = raced.hold({ api: 'ApiVersions' })
    const connecting = raced.consumer.connect().catch((e) => e)
    await gate.arrived()
    const closing = raced.consumer.disconnect({ timeout: 0 })
    gate.release()
    const error = await connecting
    await closing
    expect(error).toBeInstanceOf(Error)
    expect(second.connects).toHaveLength(0)
    await expect(raced.consumer.connect()).resolves.toBeUndefined()
    expect(second.connects).toHaveLength(1)
  })

  test('a disconnect whose transport teardown rejects leaves the client disconnected, so connect connects again', async () => {
    const h = open()
    const seen = observe(h)
    const disconnects = []
    h.consumer.on(h.consumer.events.DISCONNECT, () => disconnects.push(true))
    await h.consumer.connect()
    const failure = new Error('teardown failed')
    const disconnect = Cluster.prototype.disconnect
    jest.spyOn(Cluster.prototype, 'disconnect').mockImplementationOnce(async function (...args) {
      await disconnect.apply(this, args)
      throw failure
    })

    await expect(h.consumer.disconnect()).rejects.toBe(failure)

    expect(disconnects).toEqual([])
    await expect(h.consumer.connect()).resolves.toBeUndefined()
    expect(seen.connects).toHaveLength(2)
  })

  test('retires a coordinator lookup held across a disconnect and reconnects nothing', async () => {
    const lookups = []
    const original = Cluster.prototype.resolveCoordinator
    jest.spyOn(Cluster.prototype, 'resolveCoordinator').mockImplementation(function (...args) {
      const promise = original.apply(this, args)
      lookups.push(promise)
      return promise
    })
    const h = open()
    await subscribe(h)
    const gate = h.hold({ api: 'FindCoordinator' })
    const running = run(h)
    await gate.arrived()
    expect(lookups).toHaveLength(1)
    await h.consumer.disconnect({ timeout: 0 })
    await running
    const sockets = h.cluster.sockets().length
    await expect(lookups[0]).rejects.toThrow('Share membership is no longer current')
    gate.release()
    await flush()
    expect(h.cluster.sockets()).toHaveLength(sockets)
    expect(h.frames(76)).toHaveLength(0)
  })

  test('resolves run after the first accepted join', async () => {
    const h = open()
    const seen = observe(h)
    const handled = jest.fn()
    await subscribe(h)
    const gate = h.hold({ api: 'ShareGroupHeartbeat' })
    let settled = false
    const running = run(h, { eachMessage: handled }).then(() => {
      settled = true
    })
    await gate.arrived()
    await flush()
    expect(settled).toBe(false)
    expect(handled).not.toHaveBeenCalled()
    h.script('ShareFetch', [])
    gate.release()
    await running
    expect(seen.joins).toEqual([{ groupId: 'group', memberId: expect.any(String), memberEpoch: 1 }])

    const empty = open({ topics: {} })
    const second = observe(empty)
    empty.table.set('topic-a', { topicId: A, partitions: [] })
    await subscribe(empty)
    await run(empty)
    expect(second.joins).toHaveLength(1)
  })

  test('does not settle run or publish GROUP_JOIN on an epoch-zero reply', async () => {
    const clock = new Clock()
    clock.install()
    const h = open()
    const seen = observe(h)
    await subscribe(h)
    const unjoined = (fields) => ({
      errorCode: 0,
      errorMessage: null,
      memberId: fields.memberId,
      memberEpoch: 0,
      heartbeatIntervalMs: 5,
      assignment: null,
    })
    h.script('ShareGroupHeartbeat', [unjoined])
    const first = h.hold({ api: 'ShareGroupHeartbeat' })
    const second = h.hold({ api: 'ShareGroupHeartbeat' })
    let settled = false
    const running = run(h).then(() => {
      settled = true
    })
    await first.arrived()
    first.release()
    await clock.advanceUntil(() => second.call !== null, 'the heartbeat after the epoch-zero reply')
    await flush()
    expect(settled).toBe(false)
    expect(seen.joins).toEqual([])

    second.release()
    await running
    expect(seen.joins).toEqual([{ groupId: 'group', memberId: expect.any(String), memberEpoch: 1 }])
  })

  test('run reconnects a retained subscription after disconnect, checking share support again', async () => {
    const h = open()
    const seen = observe(h)
    await subscribe(h)
    await run(h)
    await h.consumer.disconnect({ timeout: 0 })
    expect(h.consumer.subscription()).toEqual(['topic-a'])
    const heartbeats = h.frames(76).length

    advertise(h, { finalizedFeatures: [], finalizedFeaturesEpoch: 7 })
    await expect(run(h)).rejects.toMatchObject({ reason: 'feature-disabled' })
    expect(seen.connects).toHaveLength(1)
    expect(h.frames(76)).toHaveLength(heartbeats)

    h.cluster.answer('ApiVersions', () => h.cluster.apiVersionsAnswer())
    await expect(run(h)).resolves.toBeUndefined()
    expect(seen.connects).toHaveLength(2)
    expect(seen.joins).toHaveLength(2)
  })

  test.each(RETRIABLE_JOIN_CODES)(
    'keeps a retriable join pending until stop settles it (coordinator code %p)',
    async (code) => {
      const clock = new Clock()
      clock.install()
      const h = open()
      const seen = observe(h)
      await subscribe(h)
      h.script(
        'ShareGroupHeartbeat',
        Array.from({ length: 50 }, () => ({ errorCode: code }))
      )
      let settled = false
      const running = run(h).then(() => {
        settled = true
      })
      await clock.advanceUntil(() => h.frames(76).length >= 3, 'repeated join attempts')
      expect(settled).toBe(false)
      expect(seen.crashes).toEqual([])
      await h.consumer.stop()
      await running
      const sent = h.frames(76).length
      await clock.advance(5000)
      expect(h.frames(76)).toHaveLength(sent)
      expect(h.frames(76).every(({ fields }) => fields.memberEpoch === 0)).toBe(true)
      expect(seen.crashes).toEqual([])
    }
  )

  test.each(FATAL_JOIN_CODES)(
    'rejects fatal first joins and reports later terminal errors once (%p)',
    async (code) => {
      const restartOnFailure = jest.fn(async () => true)
      const h = open({ share: { retry: { restartOnFailure } } })
      const seen = observe(h)
      await subscribe(h)
      h.script('ShareGroupHeartbeat', [{ errorCode: code }])
      const error = await run(h).catch((e) => e)
      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      if (code !== 35) expect(error.cause.code).toBe(code)
      await until(() => seen.crashes.length === 1, 'the crash event')
      await flush()
      expect(seen.crashes).toHaveLength(1)
      expect(seen.crashes[0].error).toBe(error)
      expect(seen.crashes[0]).toMatchObject({ groupId: 'group', restart: false })
      expect(restartOnFailure).toHaveBeenCalledTimes(1)
    }
  )

  test('reports a terminal error after the join once, without rejecting run again', async () => {
    const h = open()
    const seen = observe(h)
    await subscribe(h)
    h.script('ShareGroupHeartbeat', [undefined, { errorCode: 30 }])
    await run(h)
    await until(() => seen.crashes.length === 1, 'the crash event')
    expect(seen.crashes[0].error.cause.code).toBe(30)
    expect(seen.crashes[0].restart).toBe(false)
    await flush()
    expect(seen.crashes).toHaveLength(1)
  })

  test.each([
    ['restarts after a retriable cause', new KafkaJSError('transient', { retriable: true }), true],
    ['does not restart after a non-retriable cause', new KafkaJSNonRetriableError('fatal'), false],
  ])('without restartOnFailure a crash %s', async (_, error, restart) => {
    const clock = new Clock()
    clock.install()
    const h = open()
    const seen = observe(h)
    jest.spyOn(ShareRun.prototype, 'pollNode').mockRejectedValueOnce(error)
    await subscribe(h)
    await run(h)
    await until(() => seen.crashes.length === 1, 'the crash event')
    expect(seen.crashes).toEqual([{ error, groupId: 'group', restart }])
    expect(seen.crashes[0].error).toBe(error)
    await clock.advance(1000)
    expect(seen.joins).toHaveLength(restart ? 2 : 1)
    expect(seen.crashes).toHaveLength(1)
  })

  test('a run after a crash without restart resumes the telemetry the crash suspended', async () => {
    const clock = new Clock()
    clock.install()
    const calls = []
    jest
      .spyOn(TelemetryFactory.prototype, 'suspend')
      .mockImplementation(() => calls.push('suspend'))
    jest.spyOn(TelemetryFactory.prototype, 'resume').mockImplementation(() => calls.push('resume'))
    const h = open()
    const seen = observe(h)
    jest
      .spyOn(ShareRun.prototype, 'pollNode')
      .mockRejectedValueOnce(new KafkaJSNonRetriableError('fatal'))
    await subscribe(h)
    await run(h)
    await until(() => seen.crashes.length === 1, 'the crash event')
    await clock.advance(1000)
    expect(seen.crashes[0].restart).toBe(false)
    expect(calls.at(-1)).toBe('suspend')

    await run(h)
    await clock.advanceUntil(() => seen.joins.length === 2, 'the second join')
    expect(calls.at(-1)).toBe('resume')
    expect(seen.connects).toHaveLength(1)
  })

  test('restarts with a fresh member only after bounded cleanup', async () => {
    const clock = new Clock()
    clock.install()
    const h = open({
      kafka: { enforceRequestTimeout: false },
      share: { retry: { retries: 1 } },
      topics: {
        'topic-a': {
          topicId: A,
          partitions: [
            { leader: 0, epoch: 1 },
            { leader: 5, epoch: 1 },
          ],
        },
      },
    })
    const seen = observe(h)
    let frozenAt
    const freeze = ShareRun.prototype.freeze
    jest.spyOn(ShareRun.prototype, 'freeze').mockImplementation(function (episode) {
      frozenAt ??= performance.now()
      return freeze.call(this, episode)
    })
    h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['a'])])])
    const final = h.hold({ api: 'ShareAcknowledge' })
    const started = deferred()
    const gate = hold()
    h.consumer.on(h.consumer.events.CRASH, () => {
      h.table.set('topic-a', { topicId: A, partitions: [{ leader: 0, epoch: 1 }] })
    })
    await subscribe(h)
    await run(h, {
      eachMessage: tracked(async ({ acknowledge }) => {
        acknowledge()
        started.resolve()
        await gate.promise
      }),
    })
    await started.promise
    const finals = () => h.frames(79).filter(({ fields }) => fields.shareSessionEpoch === -1)
    await clock.advanceUntil(() => finals().length === 1, 'the crash close to write its final', {
      step: 1,
      limit: 400,
    })
    await final.arrived()
    expect(finals()[0].answeredOrder).toBeUndefined()
    await clock.advance(frozenAt + REQUEST_TIMEOUT - 1 - performance.now())
    expect(performance.now()).toBe(frozenAt + REQUEST_TIMEOUT - 1)
    expect(seen.crashes).toHaveLength(0)
    expect(h.frames(76).filter(({ fields }) => fields.memberEpoch === 0)).toHaveLength(1)
    await clock.advance(1)
    await until(() => seen.crashes.length === 1, 'the crash event')
    expect(seen.crashes[0].restart).toBe(true)
    await clock.advanceUntil(() => seen.joins.length === 2, 'the restarted join', { step: 50 })
    const joins = h.frames(76).filter(({ fields }) => fields.memberEpoch === 0)
    expect(new Set(joins.map(({ fields }) => fields.memberId)).size).toBe(2)
    expect(h.consumer.subscription()).toEqual(['topic-a'])
    expect(seen.joins[0].memberId).not.toBe(seen.joins[1].memberId)
    expect(finals()).toHaveLength(1)
    expect(finals()[0].order).toBeLessThan(joins[1].order)
  })

  test('does not restart after stop while the callback is pending', async () => {
    const clock = new Clock()
    clock.install()
    let verdict
    const restartOnFailure = jest.fn(
      () =>
        new Promise((resolve) => {
          verdict = resolve
        })
    )
    const h = open({ share: { retry: { retries: 1, restartOnFailure } } })
    const seen = observe(h)
    h.table.set('topic-a', { topicId: A, partitions: [{ leader: 5, epoch: 1 }] })
    await subscribe(h)
    await run(h)
    await clock.advanceUntil(() => verdict !== undefined, 'the restart callback')
    await h.consumer.stop()
    verdict(true)
    await until(() => seen.crashes.length === 1, 'the crash event')
    expect(seen.crashes[0].restart).toBe(false)
    const joins = h.frames(76).length
    await flush()
    await clock.advance(5000)
    expect(h.frames(76)).toHaveLength(joins)
    expect(seen.joins).toHaveLength(1)
  })

  test.each([
    ['natural', undefined],
    ['zero-timeout', { timeout: 0 }],
  ])(
    'a %s disconnect from the crash listener leaves no restart timer and starts no run',
    async (_, options) => {
      const clock = new Clock()
      clock.install()
      const h = open({
        share: { retry: { retries: 1, initialRetryTime: 60000, maxRetryTime: 60000 } },
      })
      const seen = observe(h)
      h.table.set('topic-a', { topicId: A, partitions: [{ leader: 5, epoch: 1 }] })
      let closing
      h.consumer.on(h.consumer.events.CRASH, () => {
        closing = h.consumer.disconnect(options)
      })
      await subscribe(h)
      await run(h)
      await clock.advanceUntil(() => closing !== undefined, 'the crash listener disconnect', {
        step: 1000,
        limit: 400,
      })
      await closing
      await flush()
      expect(seen.crashes).toEqual([expect.objectContaining({ restart: true })])
      expect(jest.getTimerCount()).toBe(0)
      const joins = h.frames(76).length
      await clock.advance(60001)
      expect(h.frames(76)).toHaveLength(joins)
      expect(seen.joins).toHaveLength(1)
      expect(h.cluster.sockets().filter((socket) => !socket.destroyed)).toHaveLength(0)
    }
  )

  test('logs the restart delay with the group while the delay is pending, before restarting', async () => {
    const clock = new Clock()
    clock.install()
    const lines = []
    const h = open({
      kafka: { logLevel: logLevel.ERROR, logCreator: () => (entry) => lines.push(entry) },
      share: {
        retry: { retries: 1, initialRetryTime: 50, maxRetryTime: 1000, multiplier: 2, factor: 0 },
      },
    })
    const seen = observe(h)
    h.table.set('topic-a', { topicId: A, partitions: [{ leader: 5, epoch: 1 }] })
    await subscribe(h)
    h.consumer.on(h.consumer.events.CRASH, () => {
      h.table.set('topic-a', { topicId: A, partitions: [{ leader: 0, epoch: 1 }] })
    })
    await run(h)
    await clock.advanceUntil(() => seen.crashes.length === 1, 'the crash event', { step: 10 })
    const { retryTime } = seen.crashes[0].error
    expect(retryTime).toBe(100)
    const restarts = () => lines.filter(({ log }) => log.message.startsWith('Restarting'))
    const joins = () => h.frames(76).filter(({ fields }) => fields.memberEpoch === 0)
    expect(restarts().map(({ level, log }) => [level, log.message, log.groupId])).toEqual([
      [logLevel.ERROR, 'Restarting the share consumer in 100ms', 'group'],
    ])
    expect(joins()).toHaveLength(1)

    await clock.advance(retryTime - 1)
    expect(joins()).toHaveLength(1)
    await clock.advance(1)
    await until(() => seen.joins.length === 2, 'the restarted join')
    expect(joins()).toHaveLength(2)
    expect(restarts()).toHaveLength(1)
  })

  test('logs a rejected restart callback and restarts while active', async () => {
    const restartOnFailure = jest.fn(async () => {
      throw new Error('callback failed')
    })
    const h = open({ share: { retry: { retries: 1, restartOnFailure } } })
    const seen = observe(h)
    h.table.set('topic-a', { topicId: A, partitions: [{ leader: 5, epoch: 1 }] })
    await subscribe(h)
    h.consumer.on(h.consumer.events.CRASH, () => {
      h.table.set('topic-a', { topicId: A, partitions: [{ leader: 0, epoch: 1 }] })
    })
    await run(h)
    await until(() => seen.joins.length === 2, 'the restarted join')
    expect(seen.crashes[0].restart).toBe(true)
  })
})
