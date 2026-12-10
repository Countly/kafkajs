const Broker = require('../index')
const ConnectionPool = require('../../network/connectionPool')
const apiKeys = require('../../protocol/requests/apiKeys')
const { requests } = require('../../protocol/requests')
const {
  KafkaJSConnectionClosedError,
  KafkaJSError,
  KafkaJSSASLAuthenticationError,
} = require('../../errors')
const { withRequestAuthority } = require('../privateOptions')
const { newLogger } = require('testHelpers')
const { createScriptedCluster, shareScript } = require('../../../testHelpers/scriptedCluster')
const literal = require('../../../testHelpers/wire/expected')
const { flush } = require('../../../testHelpers/shareHarness')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')

const NODE = { id: 0, host: 'node0', port: 9092 }
const SASL = { mechanism: 'plain', username: 'u', password: 'p' }

/** @type {Array<{ broker: Broker, cluster: object }>} closed and checked after each test */
const opened = []
afterEach(async () => {
  for (const { broker, cluster } of opened.splice(0)) {
    await broker.disconnect({ drainTimeout: 0 })
    cluster.assertClean()
  }
})

/**
 * A Broker over a real two-slot pool on a scripted single-node cluster. ShareFetch answers with
 * its literal response.
 * @param {object} [options]
 * @param {string} [options.profile='share'] what the cluster advertises
 * @param {object} [options.sasl] makes every socket authenticate
 * @param {Record<string, [number, number]>} [options.advertise] versions the cluster accepts
 * @param {number} [options.poolSize] slot width; 1 is a coordinator transport's pool
 * @returns {{ broker: Broker, pool: ConnectionPool, cluster: object }}
 */
const open = ({ profile = 'share', sasl, advertise, poolSize } = {}) => {
  const cluster = createScriptedCluster({ nodes: [NODE], profile, ...(advertise && { advertise }) })
  if (profile === 'share') {
    shareScript(cluster, [
      { api: 'ShareFetch', response: { ...literal.shareFetchV2.response, throttleTime: 0 } },
    ])
  }
  const pool = new ConnectionPool({
    host: NODE.host,
    port: NODE.port,
    clientId: 'test-client',
    socketFactory: cluster.socketFactory,
    logger: newLogger(),
    connectionTimeout: 1000,
    requestTimeout: 1000,
    enforceRequestTimeout: false,
    connectionsMaxIdle: 0,
    ...(sasl && { sasl }),
    ...(poolSize && { poolSize }),
  })
  const broker = new Broker({ connectionPool: pool, logger: newLogger() })
  opened.push({ broker, cluster })
  return { broker, pool, cluster }
}

/** @param {object} cluster @returns {string[]} each request as `socket:api`, sockets counted from 1 */
const wire = (cluster) => cluster.requests().map(({ generation, api }) => `${generation}:${api}`)

describe('Broker > one setup per slot', () => {
  test.each([
    ['Fetch', apiKeys.Fetch],
    ['ShareFetch', apiKeys.ShareFetch],
    ['ShareAcknowledge', apiKeys.ShareAcknowledge],
  ])('connect for %s opens only the data slot and negotiates on it', async (_name, apiKey) => {
    const { broker, pool, cluster } = open()

    await broker.connect({ apiKey })

    expect(cluster.sockets()).toHaveLength(1)
    expect(pool.pool[0].isConnected()).toBe(false)
    expect(pool.pool[1].isConnected()).toBe(true)
    expect(wire(cluster)).toEqual(['1:ApiVersions'])
    expect(broker.isConnected({ apiKey })).toBe(true)
    expect(broker.isConnected({ apiKey: apiKeys.Metadata })).toBe(false)
    expect(broker.isConnected()).toBe(true)
  })

  test('a share fetch on a fetch-only broker uses its one socket', async () => {
    const { broker, cluster } = open()

    await broker.connect({ apiKey: apiKeys.ShareFetch })
    await broker.shareFetch(literal.shareFetchV2.request)

    expect(cluster.sockets()).toHaveLength(1)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '1:ShareFetch'])
  })

  test('a request that opens the other slot negotiates on that socket before it is written', async () => {
    const { broker, cluster } = open()
    await broker.connect()

    await broker.shareFetch(literal.shareFetchV2.request)

    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions', '2:ShareFetch'])
  })

  test('each slot builds its requests from the versions negotiated on its own socket', async () => {
    const { broker, cluster } = open({ profile: 'default' })
    cluster.answer('ApiVersions', (_fields, { generation }) => ({
      apiKeys: cluster
        .apiVersionsTable()
        .map((entry) =>
          entry.apiKey === apiKeys.Fetch
            ? { ...entry, minVersion: 4, maxVersion: generation === 1 ? 12 : 13 }
            : entry
        ),
    }))

    await broker.connect({ apiKey: apiKeys.Fetch })
    await broker.connect({ apiKey: apiKeys.Metadata })

    expect(cluster.sockets()).toHaveLength(2)
    expect(broker.negotiatedVersion(apiKeys.Fetch, requests.Fetch)).toBe(12)
    expect(broker.versions[apiKeys.Fetch].maxVersion).toBe(13)
    expect(broker.versionsFor(apiKeys.Metadata)[apiKeys.Fetch].maxVersion).toBe(13)
  })

  test('Metadata is answered on the other slot while a share fetch is held', async () => {
    const { broker, cluster } = open()
    await broker.connect()
    await broker.connect({ apiKey: apiKeys.ShareFetch })
    const gate = cluster.schedule.hold({ api: 'ShareFetch' })
    const fetching = broker.shareFetch(literal.shareFetchV2.request)
    try {
      await gate.arrived()

      await expect(broker.metadata([])).resolves.toMatchObject({ brokers: expect.any(Array) })
      expect(wire(cluster)).toEqual([
        '1:ApiVersions',
        '2:ApiVersions',
        '2:ShareFetch',
        '1:Metadata',
      ])
    } finally {
      gate.release()
      await fetching
    }
  })

  test('a socket error on the data slot re-dials and re-negotiates that slot only', async () => {
    const { broker, pool, cluster } = open()
    await broker.connect()
    await broker.shareFetch(literal.shareFetchV2.request)
    const control = pool.pool[0].socket

    pool.pool[1].socket.emit('end')
    await flush()
    expect(pool.pool[1].isConnected()).toBe(false)
    await broker.shareFetch(literal.shareFetchV2.request)

    expect(pool.pool[0].socket).toBe(control)
    expect(control.destroyed).toBe(false)
    expect(wire(cluster)).toEqual([
      '1:ApiVersions',
      '2:ApiVersions',
      '2:ShareFetch',
      '3:ApiVersions',
      '3:ShareFetch',
    ])
  })

  test('each slot authenticates on its own socket, and reauthenticates alone', async () => {
    const { broker, pool, cluster } = open({ profile: 'sasl', sasl: SASL })
    const authentications = (generation) =>
      cluster
        .requests()
        .filter((record) => record.api === 'SaslAuthenticate' && record.generation === generation)
        .length

    await broker.connect({ apiKey: apiKeys.Fetch })
    await broker.connect({ apiKey: apiKeys.Metadata })
    expect([authentications(1), authentications(2)]).toEqual([1, 1])

    pool.pool[1].authenticatedAt = null
    expect(broker.isConnected({ apiKey: apiKeys.Fetch })).toBe(false)
    expect(broker.isConnected({ apiKey: apiKeys.Metadata })).toBe(true)
    await broker.connect({ apiKey: apiKeys.Fetch })

    expect([authentications(1), authentications(2)]).toEqual([2, 1])
    expect(cluster.sockets()).toHaveLength(2)
    expect(cluster.requests().filter(({ api }) => api === 'ApiVersions')).toHaveLength(2)
  })

  test('an authentication blackout refuses to set up the data slot without dialling it', async () => {
    const { broker, pool, cluster } = open({ profile: 'default' })
    await broker.connect()

    pool.recordAuthenticationFailure('bad credentials')

    await expect(broker.connect({ apiKey: apiKeys.Fetch })).rejects.toBeInstanceOf(
      KafkaJSSASLAuthenticationError
    )
    expect(cluster.sockets()).toHaveLength(1)
    await expect(broker.metadata([])).resolves.toMatchObject({ brokers: expect.any(Array) })
  })

  /**
   * Opens the first slot, closes it, then makes each later setup close its socket right after it
   * returns, while `closes(setup)` says so: the gap between a setup and the acquisition.
   * @param {(setup: number) => boolean} closes whether the n-th later setup (from 1) is undone
   * @returns {Promise<{ broker: Broker, cluster: object, setups: () => number }>}
   */
  const closingAfterSetup = async (closes) => {
    const { broker, pool, cluster } = open({ profile: 'default' })
    await broker.connect()
    await pool.pool[0].disconnect({ drainTimeout: 0 })
    const connect = broker.connect.bind(broker)
    let setups = 0
    broker.connect = async (...args) => {
      await connect(...args)
      setups += 1
      if (closes(setups)) await pool.pool[0].disconnect({ drainTimeout: 0 })
    }
    return { broker, cluster, setups: () => setups }
  }

  test('a socket that closes after its first setup is set up again and the request written on it', async () => {
    const { broker, cluster, setups } = await closingAfterSetup((setup) => setup === 1)

    await expect(broker.metadata([])).resolves.toMatchObject({ brokers: expect.any(Array) })

    expect(setups()).toBe(2)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions', '3:ApiVersions', '3:Metadata'])
  })

  test('a socket that closes after both setups refuses the request unwritten and never re-dials it raw', async () => {
    const { broker, cluster, setups } = await closingAfterSetup(() => true)

    const error = await broker.metadata([]).catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSConnectionClosedError)
    expect(error.retriable).toBe(true)
    expect(setups()).toBe(2)
    expect(cluster.sockets()).toHaveLength(3)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions', '3:ApiVersions'])
  })
})

describe('Broker > a request scoped to a coordinator transport', () => {
  /**
   * A coordinator broker (one slot) readied once, as the registry does before its work, whose
   * slot then closed. Its transport `ensureReady` sets the slot up again and then closes it,
   * while `closes(setup)` says so, before the request acquires it.
   * @param {(setup: number) => boolean} closes whether the n-th setup (from 1) is undone
   * @returns {Promise<{ cluster: object, send: () => Promise, setups: () => number }>}
   */
  const scoped = async (closes) => {
    const { broker, pool, cluster } = open({ profile: 'default', poolSize: 1 })
    await broker.connect()
    await pool.pool[0].disconnect({ drainTimeout: 0 })
    let setups = 0
    const ensureReady = async () => {
      await broker.connect()
      setups += 1
      if (closes(setups)) await pool.pool[0].disconnect({ drainTimeout: 0 })
    }
    const send = () => withRequestAuthority({ broker, ensureReady }, () => broker.metadata([]))
    return { cluster, send, setups: () => setups }
  }

  test('a slot that closes after both readiness passes refuses the request unwritten and never dials it raw', async () => {
    const { cluster, send, setups } = await scoped(() => true)

    const error = await send().catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSConnectionClosedError)
    expect(error.retriable).toBe(true)
    expect(setups()).toBe(2)
    expect(cluster.sockets()).toHaveLength(3)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions', '3:ApiVersions'])
  })

  test('a slot that closes after its first readiness pass is readied again and the request written on it', async () => {
    const { cluster, send, setups } = await scoped((setup) => setup === 1)

    await expect(send()).resolves.toMatchObject({ brokers: expect.any(Array) })

    expect(setups()).toBe(2)
    expect(cluster.sockets()).toHaveLength(3)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions', '3:ApiVersions', '3:Metadata'])
  })
})

describe('Broker > a request built before its slot negotiated', () => {
  test('is refused unwritten when its socket offers a lower Fetch range, then built again from that socket', async () => {
    const { broker, cluster } = open({ profile: 'default', advertise: { Fetch: [12, 18] } })
    // Socket 1 (the first slot) offers Fetch up to v18; socket 2, the fetch slot opened later on a
    // broker rolled back meanwhile, offers up to v12.
    cluster.answer('ApiVersions', (_fields, { generation }) => ({
      apiKeys: cluster
        .apiVersionsTable()
        .map((entry) =>
          entry.apiKey === apiKeys.Fetch
            ? { ...entry, minVersion: 4, maxVersion: generation === 1 ? 18 : 12 }
            : entry
        ),
    }))
    cluster.answer('Fetch', () => ({
      partitions: [{ partition: 0, errorCode: 0, records: false }],
    }))
    await broker.connect()
    const fetch = () =>
      broker.fetch({
        maxWaitTime: 0,
        minBytes: 1,
        maxBytes: 1024,
        topics: [
          { topic: TOPIC, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1024 }] },
        ],
        topicIds: new Map([[TOPIC, TOPIC_ID]]),
      })
    const fetches = () =>
      cluster
        .requests()
        .filter(({ api }) => api === 'Fetch')
        .map(({ generation, version }) => `${generation}:v${version}`)

    const refused = await fetch().catch((e) => e)

    expect(refused).toBeInstanceOf(KafkaJSError)
    expect(refused.retriable).toBe(true)
    expect(wire(cluster)).toEqual(['1:ApiVersions', '2:ApiVersions'])

    await fetch()

    expect(fetches()).toEqual(['2:v12'])
    expect(cluster.requests().filter(({ api }) => api === 'ApiVersions')).toHaveLength(2)
  })
})
