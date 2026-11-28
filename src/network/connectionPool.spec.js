const apiKeys = require('../protocol/requests/apiKeys')
const { connectionOpts, createFakeSocketFactory } = require('testHelpers')
const ConnectionPool = require('./connectionPool')

describe('ConnectionPool', () => {
  /** @type {ConnectionPool} */
  let pool

  beforeEach(() => {
    pool = new ConnectionPool(connectionOpts({ socketFactory: createFakeSocketFactory().factory }))
  })

  afterEach(async () => {
    pool && (await pool.destroy())
  })

  it('should connect on getConnect()', async () => {
    const connection = await pool.getConnection()
    expect(connection.isConnected()).toBe(true)

    expect(pool.isConnected()).toBe(true)
    await pool.destroy()
    expect(pool.isConnected()).toBe(false)

    expect(connection.isConnected()).toBe(false)
  })

  it('should return different connection for Fetch requests', async () => {
    const heartbeatConnection = await pool.getConnectionByRequest({
      request: { apiKey: apiKeys.Heartbeat },
    })
    const fetchConnection = await pool.getConnectionByRequest({
      request: { apiKey: apiKeys.Fetch },
    })
    expect(heartbeatConnection !== fetchConnection).toBe(true)
  })

  it('should reconnect connection if it disconnects', async () => {
    let connection = await pool.getConnection()

    expect(connection.isConnected()).toBe(true)
    await connection.disconnect()
    expect(connection.isConnected()).toBe(false)

    connection = await pool.getConnection()
    expect(connection.isConnected()).toBe(true)
  })
})

describe('ConnectionPool authentication blackout', () => {
  afterEach(() => {
    jest.useRealTimers()
  })

  it('a new authentication failure drops the expired pauses of other addresses', () => {
    jest.useFakeTimers({ now: 0 })
    const blackout = new Map()
    for (let index = 0; index < 200; index++) {
      blackout.set(`broker-${index}:9092`, { until: 500, errorMessage: 'x' })
    }
    const pool = new ConnectionPool(
      connectionOpts({ host: 'failing', port: 9092, authenticationBlackout: blackout })
    )
    jest.advanceTimersByTime(1000)

    pool.recordAuthenticationFailure('m')

    expect([...blackout.keys()]).toEqual(['failing:9092'])
    expect(blackout.get('failing:9092')).toEqual({ until: 2000, errorMessage: 'm' })
  })

  it('a pause that has not ended survives another address’s failure and a pool rebuild', () => {
    jest.useFakeTimers({ now: 0 })
    const blackout = new Map()
    const options = { port: 9092, authenticationBlackout: blackout }
    new ConnectionPool(connectionOpts({ ...options, host: 'first' })).recordAuthenticationFailure(
      'first failed'
    )
    jest.advanceTimersByTime(500)

    new ConnectionPool(connectionOpts({ ...options, host: 'second' })).recordAuthenticationFailure(
      'second failed'
    )
    const rebuilt = new ConnectionPool(connectionOpts({ ...options, host: 'first' }))

    expect([...blackout.keys()]).toEqual(['first:9092', 'second:9092'])
    expect(rebuilt.authenticationBlackoutEntry()).toEqual({
      remainingMs: 500,
      errorMessage: 'first failed',
    })
  })
})

describe('ConnectionPool structural invariant', () => {
  it.each([1, 2, 3])('sums every connection generation for %i entries', (size) => {
    const pool = new ConnectionPool(connectionOpts())
    pool.pool = Array.from({ length: size }, (_, i) => ({ generation: i + 3 }))
    const sum = Array.from({ length: size }, (_, i) => i + 3).reduce((a, b) => a + b, 0)
    expect(pool.generation).toBe(sum)
    pool.continueGenerationFrom(7)
    expect(pool.generation).toBe(7 + sum)
  })

  it('routes every api only within its two connection slots', async () => {
    const pool = new ConnectionPool(connectionOpts())
    expect(pool.pool).toHaveLength(2)
    const get = jest.spyOn(pool, 'getConnection').mockResolvedValue({})
    for (const apiKey of [...Object.values(apiKeys), -1, 1000]) {
      await pool.getConnectionByRequest({ request: { apiKey } })
      expect(get.mock.calls.at(-1)[0]).toBe(
        [apiKeys.Fetch, apiKeys.ShareFetch, apiKeys.ShareAcknowledge].includes(apiKey) ? 1 : 0
      )
    }
    expect(get.mock.calls.every(([index]) => index >= 0 && index < pool.pool.length)).toBe(true)
  })

  it('keeps width-1 pools on slot 0 for every API and computes generation from instance width', async () => {
    const single = new ConnectionPool(
      connectionOpts({
        socketFactory: createFakeSocketFactory().factory,
        poolSize: 1,
        role: 'coordinator',
        generation: 10,
      })
    )
    try {
      expect(single.pool).toHaveLength(1)
      expect(single.role).toBe('coordinator')
      for (const apiKey of [
        apiKeys.Fetch,
        apiKeys.ShareFetch,
        apiKeys.ShareAcknowledge,
        apiKeys.Heartbeat,
        apiKeys.GroupCoordinator,
      ]) {
        expect(single.connectionIndexFor(apiKey)).toBe(0)
      }

      const connection = await single.getConnectionByRequest({
        request: { apiKey: apiKeys.Fetch },
      })
      expect(connection).toBe(single.pool[0])
      expect(single.generation).toBe(11)
      expect(single.generationFor(apiKeys.Fetch)).toBe(11)
      expect(single.generationFor(apiKeys.Heartbeat)).toBe(11)

      single.continueGenerationFrom(25)
      expect(single.generation).toBe(26)
      expect(single.generationFor(apiKeys.Fetch)).toBe(26)
    } finally {
      await single.destroy({ drainTimeout: 0 })
    }
  })

  it('revokes only matching pending owner requests across pool slots', () => {
    const pool = new ConnectionPool(
      connectionOpts({
        socketFactory: createFakeSocketFactory().factory,
        poolSize: 1,
      })
    )
    const ownerG = { id: 'G' }
    const reason = new Error('revoked')
    const spy = jest.spyOn(pool.pool[0], 'revokePending').mockReturnValue(2)

    expect(pool.revokePending(ownerG, reason)).toBe(2)
    expect(spy).toHaveBeenCalledTimes(1)
    expect(spy).toHaveBeenCalledWith(ownerG, reason)
  })
})
