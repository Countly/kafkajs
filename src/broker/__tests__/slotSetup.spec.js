const Broker = require('../index')
const ConnectionPool = require('../../network/connectionPool')
const apiKeys = require('../../protocol/requests/apiKeys')
const { requests } = require('../../protocol/requests')
const { KafkaJSSASLAuthenticationError } = require('../../errors')
const { newLogger } = require('testHelpers')
const { createScriptedCluster, shareScript } = require('../../../testHelpers/scriptedCluster')
const literal = require('../../../testHelpers/wire/expected')
const { flush } = require('../../../testHelpers/shareHarness')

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
 * @returns {{ broker: Broker, pool: ConnectionPool, cluster: object }}
 */
const open = ({ profile = 'share', sasl } = {}) => {
  const cluster = createScriptedCluster({ nodes: [NODE], profile })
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
})
