const apiKeys = require('../protocol/requests/apiKeys')
const Encoder = require('../protocol/encoder')
const {
  connectionOpts,
  createFakeSocketFactory,
  readRequestHeader,
  respondWithFrame,
} = require('testHelpers')
const ConnectionPool = require('./connectionPool')
const { KafkaJSConnectionError } = require('../errors')
const { ConnectionSetupPolicy, NodeSetupStates } = require('./connectionSetup')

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

  /** @returns {NodeSetupStates} shared setup state on the fake wall clock */
  const sharedStates = () =>
    new NodeSetupStates(ConnectionSetupPolicy.resolve({}), { now: () => Date.now() })

  it('ended pauses of other addresses leave without further access, and a new failure records its own', () => {
    jest.useFakeTimers({ now: 0 })
    const setupStates = sharedStates()
    const blackout = setupStates.blackouts
    for (let index = 0; index < 200; index++) {
      setupStates.recordAuthenticationFailure(`broker-${index}:9092`, 'x', 500)
    }
    const pool = new ConnectionPool(connectionOpts({ host: 'failing', port: 9092, setupStates }))
    jest.advanceTimersByTime(1000)
    expect(blackout.size).toBe(0)

    pool.recordAuthenticationFailure('m')

    expect([...blackout.keys()]).toEqual(['failing:9092'])
    expect(blackout.get('failing:9092')).toEqual({ until: 2000, errorMessage: 'm' })
    setupStates.clear()
  })

  it('a pause that has not ended survives another address’s failure and a pool rebuild', () => {
    jest.useFakeTimers({ now: 0 })
    const setupStates = sharedStates()
    const blackout = setupStates.blackouts
    const options = { port: 9092, setupStates }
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
    setupStates.clear()
  })
})

describe('ConnectionPool private setup state', () => {
  afterEach(() => {
    jest.useRealTimers()
  })

  it('a private state is cleared at the final close, so its retention timer does not outlive the pool', async () => {
    jest.useFakeTimers({ now: 0 })
    const pool = new ConnectionPool(connectionOpts({ host: 'private', port: 9092 }))
    pool.recordAuthenticationFailure('m')
    expect(jest.getTimerCount()).toBe(1)

    pool.retire()
    await pool.destroy()

    expect(jest.getTimerCount()).toBe(0)
    expect(pool.setupStates.blackout('private:9092')).toBeNull()
  })

  it('a private state is cleared when the owner replaces it with its shared state', () => {
    jest.useFakeTimers({ now: 0 })
    const pool = new ConnectionPool(connectionOpts({ host: 'moved', port: 9092 }))
    pool.recordAuthenticationFailure('m')
    const privateStates = pool.setupStates
    expect(jest.getTimerCount()).toBe(1)

    pool.setupStates = new NodeSetupStates(ConnectionSetupPolicy.resolve({}))

    expect(privateStates.blackouts.size).toBe(0)
    expect(jest.getTimerCount()).toBe(0)
  })

  it('a shared state keeps its blackout and its timer after the pool closes finally', async () => {
    jest.useFakeTimers({ now: 0 })
    const setupStates = new NodeSetupStates(ConnectionSetupPolicy.resolve({}))
    const pool = new ConnectionPool(connectionOpts({ host: 'shared', port: 9092, setupStates }))
    pool.recordAuthenticationFailure('m')

    pool.retire()
    await pool.destroy()

    expect(setupStates.blackout('shared:9092')).not.toBeNull()
    expect(jest.getTimerCount()).toBe(1)
    setupStates.clear()
  })
})

describe('ConnectionPool request overrides', () => {
  const pool = new ConnectionPool(connectionOpts())
  /** A connected stand-in that returns the request it was asked to send. */
  const connection = { isConnected: () => true, send: async (request) => request }
  const refusal = (name) => new Error(name)

  it('asks the caller guard before the request guard and stops at the first refusal', async () => {
    const calls = []
    const guard = (outcome) => (frameLength) => {
      calls.push([outcome, frameLength])
      return outcome
    }
    const run = async (callerOutcome, requestOutcome) => {
      calls.length = 0
      const sent = await pool.send({ request: {}, guard: guard(requestOutcome) }, connection, {
        guard: guard(callerOutcome),
      })
      return sent.guard(7)
    }
    const callerError = refusal('caller')
    const requestError = refusal('request')

    expect(await run(null, null)).toBeNull()
    expect(calls).toEqual([
      [null, 7],
      [null, 7],
    ])
    expect(await run(callerError, requestError)).toBe(callerError)
    expect(calls).toEqual([[callerError, 7]])
    expect(await run(null, requestError)).toBe(requestError)
  })

  it('runs both pre-write hooks in order and both after-write callbacks in order', async () => {
    const events = []
    const hook = (name) => () => {
      events.push(name)
      return () => events.push(`after ${name}`)
    }
    const sent = await pool.send({ request: {}, onWrite: hook('request') }, connection, {
      onWrite: hook('caller'),
    })

    sent.onWrite()()

    expect(events).toEqual(['caller', 'request', 'after caller', 'after request'])
  })

  it('returns no after-write callback when neither pre-write hook returns one', async () => {
    const events = []
    const hook = (name) => () => {
      events.push(name)
    }
    const sent = await pool.send({ request: {}, onWrite: hook('request') }, connection, {
      onWrite: hook('caller'),
    })

    expect(sent.onWrite()).toBeUndefined()
    expect(events).toEqual(['caller', 'request'])
  })

  it('runs the only after-write callback when just one hook returns one', async () => {
    const events = []
    const sent = await pool.send(
      { request: {}, onWrite: () => () => events.push('after request') },
      connection,
      { onWrite: () => {} }
    )

    sent.onWrite()()

    expect(events).toEqual(['after request'])
  })

  it('runs the only after-write callback when just the caller hook returns one', async () => {
    const events = []
    const sent = await pool.send({ request: {}, onWrite: () => {} }, connection, {
      onWrite: () => () => events.push('after caller'),
    })

    sent.onWrite()()

    expect(events).toEqual(['after caller'])
  })

  it.each([
    ['two single owners', 'a', 'b', ['a', 'b']],
    ['an owner list and a single owner', ['a', 'b'], 'c', ['a', 'b', 'c']],
    ['a single owner and an owner list', 'a', ['b', 'c'], ['a', 'b', 'c']],
  ])('keeps every owner when %s are given', async (_, caller, own, expected) => {
    const sent = await pool.send({ request: {}, owner: own }, connection, { owner: caller })

    expect(sent.owner).toEqual(expected)
  })

  it('checks the revalidation after a request guard that passes, and not after one that refuses', async () => {
    const revalidateError = refusal('revalidate')
    const revalidate = jest.fn(() => revalidateError)
    const requestError = refusal('request')
    const passing = await pool.send({ request: {}, guard: () => null }, connection, { revalidate })
    expect(passing.guard(3)).toBe(revalidateError)
    expect(revalidate).toHaveBeenCalledTimes(1)

    const refusing = await pool.send({ request: {}, guard: () => requestError }, connection, {
      revalidate,
    })
    expect(refusing.guard(3)).toBe(requestError)
    expect(revalidate).toHaveBeenCalledTimes(1)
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

  it('revokes only matching pending owner requests across pool slots', async () => {
    const sockets = []
    const factory = (opts) => {
      const created = createFakeSocketFactory()
      sockets.push(created.state)
      return created.factory(opts)
    }
    const widthTwo = new ConnectionPool(
      connectionOpts({
        socketFactory: factory,
        poolSize: 2,
        maxInFlightRequests: 1,
      })
    )
    const makeProtocol = (apiKey, apiName) => ({
      request: {
        apiKey,
        apiVersion: 0,
        apiName,
        encode: async () => new Encoder().writeInt32(1),
      },
      response: {
        decode: async () => ({ ok: true }),
        parse: async (data) => data,
      },
    })
    const ownerG = { id: 'G' }
    const ownerH = { id: 'H' }
    const reason = new Error('revoked')

    try {
      const controlConn = await widthTwo.getConnectionByRequest({
        request: { apiKey: apiKeys.Heartbeat },
      })
      const fetchConn = await widthTwo.getConnectionByRequest({
        request: { apiKey: apiKeys.Fetch },
      })
      expect(controlConn).toBe(widthTwo.pool[0])
      expect(fetchConn).toBe(widthTwo.pool[1])
      expect(sockets).toHaveLength(2)

      // Slot 0 (control): written in-flight G0, queued G1, queued H0.
      const g0 = widthTwo.send(makeProtocol(apiKeys.Heartbeat, 'Heartbeat'), controlConn, {
        owner: ownerG,
      })
      await new Promise(setImmediate)
      const g1 = widthTwo.send(makeProtocol(apiKeys.Heartbeat, 'Heartbeat'), controlConn, {
        owner: ownerG,
      })
      const h0 = widthTwo.send(makeProtocol(apiKeys.Heartbeat, 'Heartbeat'), controlConn, {
        owner: ownerH,
      })

      // Slot 1 (Fetch): written in-flight G2, queued G3, queued H1.
      const g2 = widthTwo.send(makeProtocol(apiKeys.Fetch, 'Fetch'), fetchConn, {
        owner: ownerG,
      })
      await new Promise(setImmediate)
      const g3 = widthTwo.send(makeProtocol(apiKeys.Fetch, 'Fetch'), fetchConn, {
        owner: ownerG,
      })
      const h1 = widthTwo.send(makeProtocol(apiKeys.Fetch, 'Fetch'), fetchConn, {
        owner: ownerH,
      })
      await new Promise(setImmediate)

      expect(sockets[0].writes).toHaveLength(1)
      expect(sockets[1].writes).toHaveLength(1)

      // Revoking ownerG across the pool detaches only pending G1 (slot 0) and G3 (slot 1),
      // leaving written G0/G2 and queued H0/H1 intact.
      expect(widthTwo.revokePending(ownerG, reason)).toBe(2)
      await expect(g1).rejects.toBe(reason)
      await expect(g3).rejects.toBe(reason)

      // Complete written G0 and G2 -> H0 and H1 write next on their respective slots.
      const header0 = readRequestHeader(sockets[0].writes[0])
      respondWithFrame(sockets[0], header0.correlationId, 0, Buffer.alloc(0))
      const header1 = readRequestHeader(sockets[1].writes[0])
      respondWithFrame(sockets[1], header1.correlationId, 0, Buffer.alloc(0))
      await Promise.all([g0, g2])

      await new Promise(setImmediate)
      expect(sockets[0].writes).toHaveLength(2)
      expect(sockets[1].writes).toHaveLength(2)

      const headerH0 = readRequestHeader(sockets[0].writes[1])
      respondWithFrame(sockets[0], headerH0.correlationId, 0, Buffer.alloc(0))
      const headerH1 = readRequestHeader(sockets[1].writes[1])
      respondWithFrame(sockets[1], headerH1.correlationId, 0, Buffer.alloc(0))
      await Promise.all([h0, h1])
    } finally {
      await widthTwo.destroy({ drainTimeout: 0 })
    }
  })

  it('retiring refuses what is queued unwritten on both slots and what reaches a connection later, each with its own error before any reply, and still answers the written requests', async () => {
    const sockets = []
    const factory = (opts) => {
      const created = createFakeSocketFactory()
      sockets.push(created.state)
      return created.factory(opts)
    }
    const widthTwo = new ConnectionPool(
      connectionOpts({ socketFactory: factory, poolSize: 2, maxInFlightRequests: 1 })
    )
    const protocolOf = (apiKey, apiName) => ({
      request: { apiKey, apiVersion: 0, apiName, encode: async () => new Encoder().writeInt32(1) },
      response: { decode: async () => ({ ok: true }), parse: async (data) => data },
    })
    const heartbeat = () => protocolOf(apiKeys.Heartbeat, 'Heartbeat')
    const fetch = () => protocolOf(apiKeys.Fetch, 'Fetch')
    const settled = (promise) => {
      const state = { done: false, value: undefined }
      const record = (value) => Object.assign(state, { done: true, value })
      promise.then(record, record)
      return state
    }

    try {
      const control = await widthTwo.getConnectionByRequest({
        request: { apiKey: apiKeys.Heartbeat },
      })
      const fetching = await widthTwo.getConnectionByRequest({ request: { apiKey: apiKeys.Fetch } })
      const written = [widthTwo.send(heartbeat(), control), widthTwo.send(fetch(), fetching)]
      await new Promise(setImmediate)
      const queued = [
        settled(widthTwo.send(heartbeat(), control)),
        settled(widthTwo.send(fetch(), fetching)),
      ]
      await new Promise(setImmediate)
      expect(control.requestQueue.pending).toHaveLength(1)
      expect(fetching.requestQueue.pending).toHaveLength(1)

      widthTwo.retire()

      const late = [settled(control.send(heartbeat())), settled(control.send(heartbeat()))]
      await new Promise(setImmediate)
      const outcomes = [...queued, ...late]
      expect(outcomes.map(({ done }) => done)).toEqual([true, true, true, true])
      const refused = outcomes.map(({ value }) => value)
      for (const error of refused) {
        expect(error.constructor).toBe(KafkaJSConnectionError)
        expect(error.message).toBe('This broker connection was replaced')
      }
      expect(new Set(refused).size).toBe(refused.length)
      expect(control.requestQueue.pending).toHaveLength(0)
      expect(fetching.requestQueue.pending).toHaveLength(0)

      for (const socket of sockets) {
        const { correlationId } = readRequestHeader(socket.writes[0])
        respondWithFrame(socket, correlationId, 0, Buffer.alloc(0))
      }
      await expect(Promise.all(written)).resolves.toEqual([{ ok: true }, { ok: true }])
      await new Promise(setImmediate)
      expect(sockets.map(({ writes }) => writes.length)).toEqual([1, 1])
    } finally {
      await widthTwo.destroy({ drainTimeout: 0 })
    }
  })
})
