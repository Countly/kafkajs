jest.mock('../../broker/saslAuthenticator')

const SASLAuthenticator = require('../../broker/saslAuthenticator')
const Connection = require('../connection')
const { requests } = require('../../protocol/requests')
const apiKeys = require('../../protocol/requests/apiKeys')
const Encoder = require('../../protocol/encoder')
const createRequest = require('../../protocol/request')
const { frameSync } = require('../../protocol/request')
const { KafkaJSError } = require('../../errors')
const {
  newLogger,
  createFakeSocketFactory,
  readRequestHeader,
  respondWithFrame,
} = require('testHelpers')

/** A promise and the function that resolves it. */
const deferred = () => {
  let resolve
  const promise = new Promise((done) => {
    resolve = done
  })
  return { promise, resolve }
}

/** Lets every pending promise callback run. */
const settle = () => new Promise((done) => setImmediate(done))

/**
 * A connected `Connection` over a fake socket that records what is written.
 * @param {object} [options] extra `Connection` options
 */
const connectedConnection = async (options = {}) => {
  const { factory, state } = createFakeSocketFactory()
  const connection = new Connection({
    host: '127.0.0.1',
    port: 9092,
    logger: newLogger(),
    socketFactory: factory,
    clientId: 'test-client',
    connectionTimeout: 1000,
    requestTimeout: 1000,
    enforceRequestTimeout: false,
    ...options,
  })
  await connection.connect()
  return { connection, state }
}

/**
 * A Produce v7 request and its response codec, for `partitions` of `topic-a`, one record each;
 * more partitions take longer to encode. `acks: 0`, so nothing waits for an answer.
 * @param {number[]} partitions
 */
const produceRequest = (partitions) =>
  requests.Produce.protocol({ version: 7 })({
    acks: 0,
    timeout: 30000,
    compression: 0,
    producerId: 1000,
    producerEpoch: 0,
    topicData: [
      {
        topic: 'topic-a',
        partitions: partitions.map((partition) => ({
          partition,
          firstSequence: 0,
          messages: [{ value: `value-${partition}`, timestamp: 1700000000000 }],
        })),
      },
    ],
  })

describe('Network > Connection > send order', () => {
  beforeEach(() => {
    SASLAuthenticator.mockReset()
  })

  test('requests reach the socket in the order send() was called, whatever they take to encode', async () => {
    const { connection, state } = await connectedConnection()
    const larger = produceRequest([0, 1, 2, 3])
    const smaller = produceRequest([0])

    const sends = [connection.send(larger), connection.send(smaller)].map((sent) =>
      sent.catch(() => {})
    )
    await settle()
    await connection.disconnect()
    await Promise.all(sends)

    const written = state.writes.map((frame) => readRequestHeader(frame))
    expect(written.map(({ correlationId }) => correlationId)).toEqual([0, 1])
    expect(state.writes[0].length).toBeGreaterThan(state.writes[1].length)
  })

  test('requests sent while the connection authenticates are queued in call order once it has', async () => {
    const authenticated = deferred()
    SASLAuthenticator.mockImplementation(() => ({
      authenticate: () => authenticated.promise,
      sessionLifetime: 0,
    }))
    const { connection, state } = await connectedConnection({
      sasl: { mechanism: 'plain', username: 'user', password: 'secret' },
    })

    const sends = [
      connection.send(produceRequest([0, 1, 2, 3])),
      connection.send(produceRequest([0])),
    ].map((sent) => sent.catch(() => {}))
    await settle()
    expect(state.writes).toEqual([])

    authenticated.resolve()
    await settle()
    await connection.disconnect()
    await Promise.all(sends)

    expect(SASLAuthenticator).toHaveBeenCalledTimes(1)
    expect(state.writes.map((frame) => readRequestHeader(frame).correlationId)).toEqual([0, 1])
    expect(state.writes[0].length).toBeGreaterThan(state.writes[1].length)
  })

  test('requests encode at once, side by side, and are still queued in call order', async () => {
    const { connection, state } = await connectedConnection()
    const started = []
    const releases = []
    const heldEncode = (partition) => {
      const plain = produceRequest([partition])
      const release = deferred()
      releases.push(release)
      return {
        ...plain,
        request: {
          ...plain.request,
          encode: async () => {
            started.push(partition)
            await release.promise
            return plain.request.encode()
          },
        },
      }
    }

    const sends = [connection.send(heldEncode(0)), connection.send(heldEncode(1))]
    await settle()
    expect(started).toEqual([0, 1])
    expect(state.writes).toEqual([])

    releases[1].resolve()
    await settle()
    expect(state.writes).toEqual([])
    releases[0].resolve()
    await Promise.all(sends)
    await connection.disconnect()

    expect(state.writes.map((frame) => readRequestHeader(frame).correlationId)).toEqual([0, 1])
  })

  test('a failing authentication is attempted once, however many requests wait for it', async () => {
    const failure = new Error('authentication failed')
    const authenticate = jest.fn(async () => {
      await settle()
      throw failure
    })
    SASLAuthenticator.mockImplementation(() => ({ authenticate, sessionLifetime: 0 }))
    const { connection, state } = await connectedConnection({
      sasl: { mechanism: 'plain', username: 'user', password: 'secret' },
    })

    const outcomes = await Promise.all(
      [0, 1, 2, 3, 4].map((partition) =>
        connection.send(produceRequest([partition])).catch((e) => e)
      )
    )
    await connection.disconnect()

    expect(authenticate).toHaveBeenCalledTimes(1)
    expect(outcomes).toEqual([failure, failure, failure, failure, failure])
    expect(state.writes).toEqual([])
  })

  test('what authentication itself sends is not held behind the requests waiting for it', async () => {
    const saslRequest = (apiKey, apiName) => ({
      request: {
        apiKey,
        apiVersion: 1,
        apiName,
        expectResponse: () => false,
        encode: async () => new Encoder().writeString('PLAIN'),
      },
      response: {},
    })
    SASLAuthenticator.mockImplementation((connection) => ({
      authenticate: async () => {
        await connection.send(saslRequest(apiKeys.SaslHandshake, 'SaslHandshake'))
        await connection.send(saslRequest(apiKeys.SaslAuthenticate, 'SaslAuthenticate'))
      },
      sessionLifetime: 0,
    }))
    const { connection, state } = await connectedConnection({
      sasl: { mechanism: 'plain', username: 'user', password: 'secret' },
    })

    await Promise.all([connection.send(produceRequest([0])), connection.send(produceRequest([1]))])
    await connection.disconnect()

    expect(state.writes.map((frame) => readRequestHeader(frame).apiKey)).toEqual([
      apiKeys.SaslHandshake,
      apiKeys.SaslAuthenticate,
      apiKeys.Produce,
      apiKeys.Produce,
    ])
  })

  test('a request that fails before it is queued does not hold up the next one', async () => {
    const { connection, state } = await connectedConnection()
    const valid = produceRequest([0])
    const broken = {
      ...valid,
      request: { ...valid.request, encode: async () => Promise.reject(new Error('bad')) },
    }

    const failed = connection.send(broken).catch((e) => e)
    const sent = connection.send(produceRequest([1])).catch(() => {})
    await settle()
    await connection.disconnect()

    expect((await failed).message).toEqual('bad')
    await sent
    expect(state.writes).toHaveLength(1)
  })

  test('a request that fails while the one before it still encodes rejects its caller only', async () => {
    const unhandled = jest.fn()
    process.on('unhandledRejection', unhandled)
    const { connection, state } = await connectedConnection()
    const encoded = deferred()
    const valid = produceRequest([0])
    const slow = {
      ...valid,
      request: {
        ...valid.request,
        encode: async () => {
          await encoded.promise
          return valid.request.encode()
        },
      },
    }
    const broken = {
      ...valid,
      request: { ...valid.request, encode: async () => Promise.reject(new Error('bad')) },
    }

    const sent = connection.send(slow).catch(() => {})
    const failed = connection.send(broken).catch((e) => e)
    await new Promise((done) => setTimeout(done, 10))
    encoded.resolve()
    await sent
    await connection.disconnect()
    process.off('unhandledRejection', unhandled)

    expect((await failed).message).toEqual('bad')
    expect(unhandled).not.toHaveBeenCalled()
    expect(state.writes).toHaveLength(1)
  })

  test('a request whose connection closes while it encodes rejects, and so does the one behind it', async () => {
    const { connection, state } = await connectedConnection()
    const encoded = deferred()
    const valid = produceRequest([0])
    const slow = {
      ...valid,
      request: {
        ...valid.request,
        encode: async () => {
          await encoded.promise
          return valid.request.encode()
        },
      },
    }

    const first = connection.send(slow).catch((e) => e)
    const second = connection.send(produceRequest([1])).catch((e) => e)
    await settle()
    await connection.disconnect()
    encoded.resolve()

    for (const error of [await first, await second]) {
      expect(error).toMatchObject({ name: 'KafkaJSConnectionError', message: 'Not connected' })
    }
    expect(state.writes).toHaveLength(0)
  })
})

describe('Network > Connection > session at write', () => {
  const SESSION_LIFETIME = '1000'
  const SESSION_REFUSAL = {
    name: 'KafkaJSError',
    retriable: true,
    message:
      'The SASL session was not valid when the request was due to be written; it was not sent',
  }
  const sasl = { mechanism: 'plain', username: 'user', password: 'secret' }
  let connection
  let state

  beforeEach(() => {
    SASLAuthenticator.mockReset()
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
  })

  afterEach(async () => {
    try {
      await connection?.disconnect({ drainTimeout: 0 })
    } finally {
      connection = null
      state = null
      jest.useRealTimers()
    }
  })

  /** A SaslHandshake frame that expects no answer, as the mocked authenticator's exchange. */
  const handshakeRequest = () => ({
    request: {
      apiKey: apiKeys.SaslHandshake,
      apiVersion: 1,
      apiName: 'SaslHandshake',
      expectResponse: () => false,
      encode: async () => new Encoder().writeString('PLAIN'),
    },
    response: {},
  })

  /**
   * A Metadata request that expects an answer; its codec reports `throttle` ms of throttling.
   * @param {number} [throttle=0]
   */
  const answeredRequest = (throttle = 0) => ({
    request: {
      apiKey: apiKeys.Metadata,
      apiVersion: 1,
      apiName: 'Metadata',
      encode: async () => new Encoder().writeInt32(-1),
    },
    response: {
      decode: async () => ({ clientSideThrottleTime: throttle }),
      parse: async (decoded) => decoded,
    },
  })

  /**
   * Mocks an authenticator that writes one SaslHandshake frame and grants a one-second session.
   * @param {Array<Promise<void>|undefined>} [holds] what each successive authentication waits for
   *   before its frame
   * @returns {jest.Mock} called once at the start of each authentication
   */
  const mockAuthenticator = (holds = []) => {
    const authenticate = jest.fn()
    SASLAuthenticator.mockImplementation((owner) => ({
      authenticate: async () => {
        authenticate()
        await holds[authenticate.mock.calls.length - 1]
        await owner.send(handshakeRequest())
      },
      sessionLifetime: SESSION_LIFETIME,
    }))
    return authenticate
  }

  /**
   * Connects over a fake socket with one request in flight at most and no re-authentication margin.
   * @param {object} [options] extra `Connection` options
   */
  const open = async (options = {}) => {
    ;({ connection, state } = await connectedConnection({
      maxInFlightRequests: 1,
      reauthenticationThreshold: 0,
      ...options,
    }))
  }

  /** @returns {number[]} the API key of every frame written, in order */
  const writtenApis = () => state.writes.map((frame) => readRequestHeader(frame).apiKey)

  /** Answers the newest Metadata frame written. */
  const answerMetadata = () => {
    const { correlationId } = state.writes
      .map((frame) => readRequestHeader(frame))
      .filter(({ apiKey }) => apiKey === apiKeys.Metadata)
      .pop()
    respondWithFrame(state, correlationId, 0, Buffer.from('ack'))
  }

  /**
   * Writes an unanswered Metadata request, queues `queued` behind it at the in-flight limit, lets
   * `elapse` ms pass, then answers the Metadata request so the queued one reaches the head.
   * @param {object} queued what to send second
   * @param {number} elapse fake milliseconds between queueing and the answer
   * @param {() => void} [beforeAnswer] runs just before the answer
   * @returns {Promise<*>} the queued request's result, or the error it rejected with
   */
  const queuedBehindAnswer = async (queued, elapse, beforeAnswer = () => {}) => {
    const first = connection.send(answeredRequest())
    await settle()
    const outcome = connection.send(queued).catch((error) => error)
    await settle()
    expect(connection.requestQueue.pending).toHaveLength(1)
    await jest.advanceTimersByTimeAsync(elapse)
    beforeAnswer()
    answerMetadata()
    await first
    return outcome
  }

  test('a request held by the in-flight limit past the session deadline is refused unsent', async () => {
    mockAuthenticator()
    await open({ sasl })

    const outcome = await queuedBehindAnswer(produceRequest([0]), 1500)

    expect(outcome).toBeInstanceOf(KafkaJSError)
    expect(outcome).toMatchObject(SESSION_REFUSAL)
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake, apiKeys.Metadata])
  })

  test('a request held by throttling past the session deadline is refused unsent', async () => {
    mockAuthenticator()
    await open({ sasl })
    const throttled = connection.send(answeredRequest(1500))
    await settle()
    answerMetadata()
    await throttled
    const outcome = connection.send(produceRequest([0])).catch((error) => error)
    await settle()
    expect(connection.requestQueue.pending).toHaveLength(1)

    await jest.advanceTimersByTimeAsync(1500)

    expect(await outcome).toMatchObject(SESSION_REFUSAL)
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake, apiKeys.Metadata])
  })

  test('a request reaching the head while a re-authentication runs is refused unsent', async () => {
    const reauthentication = deferred()
    const authenticate = mockAuthenticator([undefined, reauthentication.promise])
    await open({ sasl, reauthenticationThreshold: 500 })
    const first = connection.send(answeredRequest())
    await settle()
    const held = connection.send(produceRequest([0])).catch((error) => error)
    await settle()
    expect(connection.requestQueue.pending).toHaveLength(1)
    await jest.advanceTimersByTimeAsync(600)
    const next = connection.send(produceRequest([1]))
    await settle()
    expect(authenticate).toHaveBeenCalledTimes(2)

    answerMetadata()
    await first
    reauthentication.resolve()
    await next

    expect(await held).toMatchObject(SESSION_REFUSAL)
    expect(writtenApis()).toEqual([
      apiKeys.SaslHandshake,
      apiKeys.Metadata,
      apiKeys.SaslHandshake,
      apiKeys.Produce,
    ])
  })

  test("a session-refused frame never reaches the caller's frame-time guard call", async () => {
    mockAuthenticator()
    await open({ sasl })
    let committed = false
    const guard = jest.fn((frameLength) => {
      if (frameLength !== undefined) committed = true
      return null
    })

    const outcome = await queuedBehindAnswer({ ...produceRequest([0]), guard }, 1500)

    expect(outcome).toMatchObject(SESSION_REFUSAL)
    expect(committed).toBe(false)
    expect(guard.mock.calls).toEqual([[], []])
  })

  test('a caller refusal that needs no frame length still wins over the session refusal', async () => {
    mockAuthenticator()
    await open({ sasl })
    const own = new KafkaJSError('refused by the caller', { retriable: false })
    let refusing = false
    const guard = jest.fn((frameLength) => (refusing && frameLength === undefined ? own : null))

    const outcome = await queuedBehindAnswer({ ...produceRequest([0]), guard }, 1500, () => {
      refusing = true
    })

    expect(outcome).toBe(own)
    expect(guard.mock.calls).toEqual([[], []])
  })

  test("the caller's frame-time refusal still applies on a valid session", async () => {
    mockAuthenticator()
    await open({ sasl })
    const own = new KafkaJSError('refused at the frame', { retriable: false })
    const guard = jest.fn((frameLength) => (frameLength === undefined ? null : own))

    const outcome = await connection.send({ ...produceRequest([0]), guard }).catch((e) => e)

    expect(outcome).toBe(own)
    expect(guard).toHaveBeenLastCalledWith(expect.any(Number))
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake])
  })

  test("on a valid session the caller's guard is asked once at the write, with the frame length", async () => {
    mockAuthenticator()
    await open({ sasl })
    const guard = jest.fn(() => null)

    await connection.send({ ...produceRequest([0]), guard })

    expect(guard.mock.calls).toEqual([[], [expect.any(Number)]])
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake, apiKeys.Produce])
  })

  test('the next send after a refusal re-authenticates before it encodes', async () => {
    const authenticate = mockAuthenticator()
    await open({ sasl })
    const refused = await queuedBehindAnswer(produceRequest([0]), 1500)
    const plain = produceRequest([1])
    const encode = jest.fn(plain.request.encode)

    await connection.send({ ...plain, request: { ...plain.request, encode } })

    expect(refused).toMatchObject(SESSION_REFUSAL)
    expect(authenticate).toHaveBeenCalledTimes(2)
    expect(authenticate.mock.invocationCallOrder[1]).toBeLessThan(
      encode.mock.invocationCallOrder[0]
    )
    expect(writtenApis()).toEqual([
      apiKeys.SaslHandshake,
      apiKeys.Metadata,
      apiKeys.SaslHandshake,
      apiKeys.Produce,
    ])
  })

  test('a negative re-authentication margin still re-authenticates on the next send after a refusal', async () => {
    const authenticate = mockAuthenticator()
    await open({ sasl, reauthenticationThreshold: -5000 })
    const refused = await queuedBehindAnswer(produceRequest([0]), 1500)

    const retried = await connection.send(produceRequest([1])).catch((error) => error)

    expect(refused).toMatchObject(SESSION_REFUSAL)
    expect(retried).toBeUndefined()
    expect(authenticate).toHaveBeenCalledTimes(2)
    expect(writtenApis()).toEqual([
      apiKeys.SaslHandshake,
      apiKeys.Metadata,
      apiKeys.SaslHandshake,
      apiKeys.Produce,
    ])
  })

  test('a negative re-authentication margin does not re-authenticate within the session', async () => {
    const authenticate = mockAuthenticator()
    await open({ sasl, reauthenticationThreshold: -5000 })

    const outcome = await queuedBehindAnswer(produceRequest([0]), 500)

    expect(outcome).toBeUndefined()
    expect(authenticate).toHaveBeenCalledTimes(1)
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake, apiKeys.Metadata, apiKeys.Produce])
  })

  test('a request written within the session is not refused', async () => {
    mockAuthenticator()
    await open({ sasl })

    const outcome = await queuedBehindAnswer(produceRequest([0]), 500)

    expect(outcome).toBeUndefined()
    expect(writtenApis()).toEqual([apiKeys.SaslHandshake, apiKeys.Metadata, apiKeys.Produce])
  })

  test('a connection without SASL never refuses for the session', async () => {
    await open()

    const outcome = await queuedBehindAnswer(produceRequest([0]), 1500)

    expect(outcome).toBeUndefined()
    expect(SASLAuthenticator).not.toHaveBeenCalled()
    expect(writtenApis()).toEqual([apiKeys.Metadata, apiKeys.Produce])
  })
})

describe('Network > Connection > a membership frame built at its write', () => {
  const TOPIC_ID = '00000000-0000-0000-0000-000000000002'

  const int16 = (n) => {
    const buf = Buffer.alloc(2)
    buf.writeInt16BE(n, 0)
    return buf
  }
  const int32 = (n) => {
    const buf = Buffer.alloc(4)
    buf.writeInt32BE(n, 0)
    return buf
  }
  const str = (s) =>
    s == null ? int16(-1) : Buffer.concat([int16(Buffer.byteLength(s)), Buffer.from(s)])
  const bytes = (b) => (b == null ? int32(-1) : Buffer.concat([int32(b.length), b]))
  const cstr = (s) =>
    s == null
      ? Buffer.from([0])
      : Buffer.concat([Buffer.from([Buffer.byteLength(s) + 1]), Buffer.from(s)])
  const cbytes = (b) =>
    b == null ? Buffer.from([0]) : Buffer.concat([Buffer.from([b.length + 1]), b])
  const arr = (items) => Buffer.concat([int32(items.length), ...items])
  const carr = (items) =>
    items == null ? Buffer.from([0]) : Buffer.concat([Buffer.from([items.length + 1]), ...items])
  const tag = () => Buffer.from([0])
  const uuid = (value) => Buffer.from(value.replace(/-/g, ''), 'hex')

  /** Independent raw Kafka wire framer, sharing neither `Encoder` nor `frameSync`. */
  const rawFrame = (apiKey, apiVersion, correlationId, clientId, flexibleHeader, body) => {
    const header = Buffer.concat([
      int16(apiKey),
      int16(apiVersion),
      int32(correlationId),
      str(clientId),
      ...(flexibleHeader ? [tag()] : []),
    ])
    const payload = Buffer.concat([header, body])
    return Buffer.concat([int32(payload.length), payload])
  }

  const rawHeartbeatBody = (
    version,
    {
      groupId,
      memberId,
      memberEpoch,
      instanceId = null,
      rackId = null,
      rebalanceTimeoutMs = -1,
      subscribedTopicNames = null,
      subscribedTopicRegex = null,
      serverAssignor = null,
      topicPartitions = null,
    }
  ) =>
    Buffer.concat([
      cstr(groupId),
      cstr(memberId),
      int32(memberEpoch),
      cstr(instanceId),
      cstr(rackId),
      int32(rebalanceTimeoutMs),
      carr(subscribedTopicNames == null ? null : subscribedTopicNames.map(cstr)),
      ...(version >= 1 ? [cstr(subscribedTopicRegex)] : []),
      cstr(serverAssignor),
      carr(
        topicPartitions == null
          ? null
          : topicPartitions.map(({ topicId, partitions }) =>
              Buffer.concat([uuid(topicId), carr(partitions.map(int32)), tag()])
            )
      ),
      tag(),
    ])

  const rawJoinGroupBody = (
    version,
    {
      groupId,
      sessionTimeout,
      rebalanceTimeout = 0,
      memberId,
      groupInstanceId = null,
      protocolType,
      groupProtocols,
      reason = null,
    }
  ) => {
    if (version >= 6) {
      return Buffer.concat([
        cstr(groupId),
        int32(sessionTimeout),
        int32(rebalanceTimeout),
        cstr(memberId),
        cstr(groupInstanceId),
        cstr(protocolType),
        carr(
          groupProtocols.map(({ name, metadata = Buffer.alloc(0) }) =>
            Buffer.concat([cstr(name), cbytes(metadata), tag()])
          )
        ),
        ...(version >= 8 ? [cstr(reason)] : []),
        tag(),
      ])
    }
    return Buffer.concat([
      str(groupId),
      int32(sessionTimeout),
      ...(version >= 1 ? [int32(rebalanceTimeout)] : []),
      str(memberId),
      ...(version >= 5 ? [str(groupInstanceId)] : []),
      str(protocolType),
      arr(
        groupProtocols.map(({ name, metadata = Buffer.alloc(0) }) =>
          Buffer.concat([str(name), bytes(metadata)])
        )
      ),
    ])
  }

  /** @param {object[]|null} topicPartitions @returns {object} a ConsumerGroupHeartbeat v1 */
  const heartbeat = (topicPartitions) =>
    requests.ConsumerGroupHeartbeat.protocol({ version: 1 })({
      groupId: 'group',
      memberId: 'member',
      memberEpoch: 3,
      topicPartitions,
    })

  beforeEach(() => {
    SASLAuthenticator.mockReset()
  })

  test('keeps its place behind an unanswered request and is written as the state is when it leaves', async () => {
    const { connection, state } = await connectedConnection({ maxInFlightRequests: 1 })
    const debug = jest.spyOn(connection.logger, 'debug')
    let owned = [{ topicId: TOPIC_ID, partitions: [0] }]
    const onSent = jest.fn()
    const blocker = connection.send(heartbeat(null)).catch((error) => error)
    const built = connection
      .send({ ...heartbeat(owned), prepareAtWrite: () => heartbeat(owned).request, onSent })
      .catch((error) => error)
    const after = connection.send(heartbeat(null)).catch((error) => error)
    await settle()
    expect(state.writes).toHaveLength(1)
    expect(onSent).not.toHaveBeenCalled()

    owned = []
    // Any answer frees the one slot; this one does not decode, so its caller is refused.
    respondWithFrame(state, 0, 1, Buffer.from([0]))
    await settle()
    expect(onSent).toHaveBeenCalledTimes(1)
    respondWithFrame(state, 1, 1, Buffer.from([0]))
    await settle()
    // The last heartbeat is never answered: close without waiting for it.
    await connection.disconnect({ drainTimeout: 0 })
    await Promise.all([blocker, built, after])

    expect(state.writes.map((frame) => readRequestHeader(frame).correlationId)).toEqual([0, 1, 2])
    const expected = rawFrame(
      apiKeys.ConsumerGroupHeartbeat,
      1,
      1,
      'test-client',
      true,
      rawHeartbeatBody(1, {
        groupId: 'group',
        memberId: 'member',
        memberEpoch: 3,
        topicPartitions: [],
      })
    )
    expect(state.writes[1].equals(expected)).toBe(true)
    const writeLog = debug.mock.calls.find(
      ([msg, extra]) =>
        msg.startsWith('Request ConsumerGroupHeartbeat') && extra?.correlationId === 1
    )
    expect(writeLog).toBeDefined()
    expect(writeLog[1].size).toBe(state.writes[1].length)
  })

  test('a frame whose build fails at its write is refused alone and the next request is written', async () => {
    const { connection, state } = await connectedConnection()
    const debug = jest.spyOn(connection.logger, 'debug')
    const failure = new KafkaJSError('the build failed')
    const onSent = jest.fn()
    const failing = connection
      .send({
        ...heartbeat(null),
        prepareAtWrite: () => {
          throw failure
        },
        onSent,
      })
      .catch((error) => error)
    const next = connection.send(heartbeat(null)).catch((error) => error)
    await settle()

    expect(await failing).toBe(failure)
    expect(onSent).not.toHaveBeenCalled()
    expect(state.writes.map((frame) => readRequestHeader(frame).correlationId)).toEqual([1])
    const refusedLog = debug.mock.calls.find(
      ([msg, extra]) =>
        msg.startsWith('Request ConsumerGroupHeartbeat') && extra?.correlationId === 0
    )
    expect(refusedLog).toBeUndefined()
    await connection.disconnect({ drainTimeout: 0 })
    await next
  })

  test('a write-time frame whose socket write throws synchronously never calls onSent', async () => {
    const { connection, state } = await connectedConnection()
    const writeFailure = new Error('socket write failed synchronously')
    jest.spyOn(state.socket, 'write').mockImplementationOnce(() => {
      throw writeFailure
    })
    const onSent = jest.fn()
    const outcome = await connection
      .send({
        ...heartbeat([]),
        prepareAtWrite: () => heartbeat([]).request,
        onSent,
      })
      .catch((error) => error)

    expect(outcome).toBe(writeFailure)
    expect(onSent).not.toHaveBeenCalled()
    await connection.disconnect({ drainTimeout: 0 })
  })

  test('a throwing debug log sink after a write-time socket write does not interrupt settlement', async () => {
    const { connection, state } = await connectedConnection()
    jest.spyOn(connection.logger, 'debug').mockImplementation((message) => {
      if (message.startsWith('Request ConsumerGroupHeartbeat')) {
        throw new Error('log sink failed')
      }
    })
    const onSent = jest.fn()
    const pending = connection
      .send({
        ...heartbeat([]),
        prepareAtWrite: () => heartbeat([]).request,
        onSent,
      })
      .catch((error) => error)
    await settle()
    expect(state.writes).toHaveLength(1)
    expect(onSent).toHaveBeenCalledTimes(1)

    await connection.disconnect({ drainTimeout: 0 })
    const result = await pending
    expect(result).toBeInstanceOf(Error)
    expect(result.message).not.toBe('log sink failed')
  })

  test('every negotiated membership request version matches independent golden frames across sync and async framing', async () => {
    const clientId = 'golden-client'
    const correlationId = 7

    for (const version of [0, 1]) {
      for (const topicPartitions of [null, [], [{ topicId: TOPIC_ID, partitions: [0, 2] }]]) {
        const fields = {
          groupId: 'grp',
          memberId: 'mem-1',
          memberEpoch: 4,
          instanceId: 'inst-1',
          rackId: 'rack-a',
          rebalanceTimeoutMs: 45000,
          subscribedTopicNames: ['orders'],
          ...(version >= 1 && { subscribedTopicRegex: 'orders-.*' }),
          serverAssignor: 'uniform',
          topicPartitions,
        }
        const { request } = requests.ConsumerGroupHeartbeat.protocol({ version })(fields)
        const syncBuf = frameSync({ correlationId, clientId, request }).buffer
        const asyncBuf = (await createRequest({ correlationId, clientId, request })).buffer
        const golden = rawFrame(
          apiKeys.ConsumerGroupHeartbeat,
          version,
          correlationId,
          clientId,
          true,
          rawHeartbeatBody(version, fields)
        )
        expect(syncBuf.equals(golden)).toBe(true)
        expect(asyncBuf.equals(golden)).toBe(true)
      }
    }

    const opaque = Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x01, 0x02])
    for (const version of [0, 1, 2, 3, 4, 5, 6, 7, 8]) {
      const fields = {
        groupId: 'grp',
        sessionTimeout: 30000,
        rebalanceTimeout: 60000,
        memberId: 'mem-1',
        groupInstanceId: version >= 5 ? 'static-1' : null,
        protocolType: 'consumer',
        groupProtocols: [{ name: 'custom-assigner', metadata: opaque }],
        ...(version >= 8 && { reason: 'rebalance-reason' }),
      }
      const { request } = requests.JoinGroup.protocol({ version })(fields)
      const syncBuf = frameSync({ correlationId, clientId, request }).buffer
      const asyncBuf = (await createRequest({ correlationId, clientId, request })).buffer
      const golden = rawFrame(
        apiKeys.JoinGroup,
        version,
        correlationId,
        clientId,
        version >= 6,
        rawJoinGroupBody(version, fields)
      )
      expect(syncBuf.equals(golden)).toBe(true)
      expect(asyncBuf.equals(golden)).toBe(true)
    }
  })

  test('only a membership frame can be built at its write', async () => {
    const { connection, state } = await connectedConnection()
    await expect(
      connection.send({ ...produceRequest([0]), prepareAtWrite: () => produceRequest([0]).request })
    ).rejects.toThrow('cannot be built at its write')
    expect(state.writes).toEqual([])
    await connection.disconnect()
  })
})

describe('Network > Connection > a full socket', () => {
  beforeEach(() => {
    SASLAuthenticator.mockReset()
  })

  afterEach(() => {
    jest.useRealTimers()
  })

  /**
   * Makes the newest socket answer every write as not taken until the returned function runs,
   * which lets it take writes again and emits `'drain'`.
   * @param {{ socket: import('events').EventEmitter }} state
   * @returns {() => void}
   */
  const fill = (state) => {
    const { socket } = state
    const write = socket.write
    let full = true
    socket.write = (buffer) => {
      write(buffer)
      return !full
    }
    return () => {
      full = false
      socket.emit('drain')
    }
  }

  /** The state of a promise, read without waiting for it. */
  const watch = (promise) => {
    const watched = { state: 'pending', value: undefined }
    promise.then(
      (value) => Object.assign(watched, { state: 'fulfilled', value }),
      (value) => Object.assign(watched, { state: 'rejected', value })
    )
    return watched
  }

  /** A Metadata request that expects an answer. */
  const answeredRequest = () => ({
    request: {
      apiKey: apiKeys.Metadata,
      apiVersion: 1,
      apiName: 'Metadata',
      encode: async () => new Encoder().writeInt32(-1),
    },
    response: {
      decode: async () => ({}),
      parse: async (decoded) => decoded,
    },
  })

  test('serial acks 0 sends wait while the socket is full', async () => {
    const { connection, state } = await connectedConnection()
    const drain = fill(state)

    const first = watch(connection.send(produceRequest([0])))
    await settle()
    expect(state.writes).toHaveLength(1)
    expect(first.state).toBe('pending')
    const second = watch(connection.send(produceRequest([1])))
    await settle()
    expect(state.writes).toHaveLength(1)

    drain()
    await settle()
    expect(state.writes.map((frame) => readRequestHeader(frame).correlationId)).toEqual([0, 1])
    expect([first.state, second.state]).toEqual(['fulfilled', 'fulfilled'])
    await connection.disconnect()
  })

  test('disconnect resolves once a waiting acks 0 request drains', async () => {
    const { connection, state } = await connectedConnection()
    const drain = fill(state)
    const sent = watch(connection.send(produceRequest([0])))
    await settle()

    const closing = watch(connection.disconnect())
    await settle()
    expect(closing.state).toBe('pending')
    drain()
    await settle()

    expect(closing).toEqual({ state: 'fulfilled', value: true })
    expect(sent.state).toBe('fulfilled')
  })

  test('disconnect with drainTimeout 0 releases a request waiting for drain when request timeouts are off', async () => {
    const { connection, state } = await connectedConnection({ enforceRequestTimeout: false })
    const { socket } = state
    fill(state)
    const sent = watch(connection.send(produceRequest([0])))
    await settle()

    await expect(connection.disconnect({ drainTimeout: 0 })).resolves.toBe(true)
    await settle()

    expect(sent.state).not.toBe('pending')
    expect(connection.requestQueue.isIdle()).toBe(true)
    expect(socket.listenerCount('drain')).toEqual(0)
  })

  test('a reconnect after a timeout leaves no drain listener on the old socket', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask'] })
    const { connection, state } = await connectedConnection({
      enforceRequestTimeout: true,
      requestTimeout: 100,
    })
    const old = state.socket
    fill(state)
    const sent = connection.send(answeredRequest()).catch((error) => error)
    await settle()

    await jest.advanceTimersByTimeAsync(250)
    expect((await sent).name).toEqual('KafkaJSRequestTimeoutError')
    expect(old.listenerCount('drain')).toEqual(0)

    await connection.connect()
    expect(state.socket).not.toBe(old)
    await connection.send(produceRequest([1]))
    expect(old.listenerCount('drain')).toEqual(0)
    expect(state.socket.listenerCount('drain')).toEqual(0)
    await connection.disconnect({ drainTimeout: 0 })
  })
})
