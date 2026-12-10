const { EventEmitter } = require('events')
const {
  API,
  NODE_BUDGET,
  PORTS,
  SOCKET_BUDGET,
  ControllerMove,
  ListenerMove,
  SocketCensus,
  connectionQuota,
  coordinatorPartition,
  electPreferredLeaders,
  javaHashCode,
  nodeOf,
  peakByNode,
  pickCoordinatedKeys,
  selectLanes,
} = require('../endpointOwnershipFixture')
const { composeArgs } = require('../../../testHelpers/leaderElection')

/** @returns {EventEmitter & { write: Function }} a socket that accepts writes and emits on demand */
const fakeSocket = () => Object.assign(new EventEmitter(), { write: () => true })

/**
 * @param {number} apiKey
 * @returns {Buffer} a request frame header carrying that API key
 */
const frame = (apiKey) => {
  const buffer = Buffer.alloc(12)
  buffer.writeInt32BE(8, 0)
  buffer.writeInt16BE(apiKey, 4)
  return buffer
}

/**
 * Polls like `waitUntil`, retrying a throwing probe, but ten times and without timers.
 * @param {string} label
 * @param {number} budgetMs unused
 * @param {Function} probe
 * @returns {Promise<true>}
 * @throws {Error} when the probe never holds
 */
const syncWait = async (label, budgetMs, probe) => {
  for (let i = 0; i < 10; i++) {
    try {
      if (await probe()) return true
    } catch {
      // retried, as the real poller does
    }
  }
  throw new Error(`${label} never held`)
}

describe('endpoint ownership fixture', () => {
  test('maps a key to the internal-topic partition the broker computes, including the minimum hash', () => {
    expect([javaHashCode(''), javaHashCode('hello'), javaHashCode('zzzzzz')]).toEqual([
      0, 99162322, -685785664,
    ])
    expect(javaHashCode('polygenelubricants')).toBe(-2147483648)
    expect([
      coordinatorPartition('hello', 50),
      coordinatorPartition('zzzzzz', 50),
      coordinatorPartition('polygenelubricants', 50),
    ]).toEqual([22, 14, 0])
  })

  test('picks only keys whose partition the node both leads and prefers', () => {
    const partitions = [
      { partitionId: 0, leader: 2, replicas: [2, 1] },
      { partitionId: 1, leader: 2, replicas: [3, 2] },
      { partitionId: 2, leader: 1, replicas: [2, 1] },
      { partitionId: 3, leader: 3, replicas: [3, 1] },
    ]
    const keys = pickCoordinatedKeys({ prefix: 'g', count: 3, partitions })

    expect(new Set(keys).size).toBe(3)
    for (const key of keys) expect(coordinatorPartition(key, 4)).toBe(0)
    expect(() =>
      pickCoordinatedKeys({ prefix: 'g', count: 1, partitions: partitions.slice(1) })
    ).toThrow('No 1 keys with prefix g are coordinated by node 2')
  })

  test('the socket census records endpoint, connect, failure, close and each written frame', () => {
    const sockets = []
    let clock = 0
    const census = new SocketCensus({
      inner: (options) => {
        const socket = fakeSocket()
        sockets.push({ socket, options })
        return socket
      },
      now: () => clock,
    })
    const factory = census.factory()
    const connected = []

    const good = factory({ host: 'localhost', port: 9195, onConnect: () => connected.push(1) })
    clock = 5
    sockets[0].options.onConnect()
    good.write(frame(API.END_TXN))
    clock = 10
    factory({ host: 'localhost', port: 9095, onConnect: () => connected.push(2) })
    sockets[1].socket.emit('error', Object.assign(new Error('refused'), { code: 'ECONNREFUSED' }))
    sockets[1].socket.emit('close')

    expect(connected).toEqual([1])
    expect(census.attempts('localhost:9195')).toEqual({ connected: 1, failed: 0 })
    expect(census.attempts('localhost:9095')).toEqual({ connected: 0, failed: 1 })
    expect(census.attempts('localhost:9095', 11)).toEqual({ connected: 0, failed: 0 })
    expect(census.endpointsOf(API.END_TXN, 0)).toEqual(['localhost:9195'])
    expect(census.written(0).map(({ endpoint, apiKey }) => [endpoint, apiKey])).toEqual([
      ['localhost:9195', API.END_TXN],
    ])
    expect(census.written(1)).toEqual([])
    expect([census.open(), census.peak]).toEqual([1, 2])
    sockets[0].socket.emit('close')
    expect(census.summary()).toEqual({
      opened: 2,
      open: 0,
      peak: 2,
      roles: { client: { open: 0, peak: 2 } },
      endpoints: {
        'localhost:9195': { opened: 1, connected: 1, failed: 0 },
        'localhost:9095': { opened: 1, connected: 0, failed: 1 },
      },
    })
  })

  test('a listener move recreates only kafka2 with the new ports and waits for the old port to refuse', async () => {
    const runs = []
    const answering = new Set([PORTS.initial.plaintext])
    const move = new ListenerMove({
      run: async (args, env) => {
        runs.push({ args, env })
        answering.delete(PORTS.initial.plaintext)
        answering.add(PORTS.moved.plaintext)
      },
      probe: async ({ port }) => answering.has(port),
      wait: syncWait,
      now: () => runs.length,
    })

    const result = await move.moveTo(PORTS.moved)

    expect(runs).toEqual([
      {
        args: composeArgs(['up', '-d', '--no-deps', 'kafka2']),
        env: {
          KAFKA2_PLAINTEXT_PORT: '9195',
          KAFKA2_SSL_PORT: '9196',
          KAFKA2_SASL_SSL_PORT: '9197',
        },
      },
    ])
    expect(result).toEqual({ from: PORTS.initial, to: PORTS.moved, startedAt: 0, readyAt: 1 })
    expect(move.current).toBe(PORTS.moved)
  })

  test('a listener move fails while the old port still answers', async () => {
    const move = new ListenerMove({
      run: async () => {},
      probe: async () => true,
      wait: syncWait,
    })

    await expect(move.moveTo(PORTS.moved)).rejects.toThrow('kafka2 answering on 9195 never held')
  })

  test('the preferred election covers every partition and is retried until the tool succeeds', async () => {
    const calls = []
    await electPreferredLeaders(async (argv) => {
      calls.push(argv)
      if (calls.length < 3) throw new Error('PREFERRED_LEADER_NOT_AVAILABLE')
    }, syncWait)

    expect(calls).toHaveLength(3)
    expect(calls[2]).toEqual([
      '/opt/kafka/bin/kafka-leader-election.sh',
      '--bootstrap-server',
      'kafka1:29092',
      '--election-type',
      'PREFERRED',
      '--all-topic-partitions',
    ])
  })

  test("the socket census tags each socket with its client role and keeps each role's peak", () => {
    const sockets = []
    const census = new SocketCensus({
      inner: () => {
        const socket = fakeSocket()
        sockets.push(socket)
        return socket
      },
      now: () => 0,
    })
    const admin = census.factory('admin')
    const consumer = census.factory('consumer')

    admin({ host: 'localhost', port: 9092 })
    admin({ host: 'localhost', port: 9095 })
    consumer({ host: 'localhost', port: 9098 })
    sockets[0].emit('close')
    admin({ host: 'localhost', port: 9195 })

    expect([census.open('admin'), census.open('consumer'), census.open()]).toEqual([2, 1, 3])
    expect(census.peaks).toEqual({ admin: 2, consumer: 1 })
    expect(census.openEndpoints('admin')).toEqual(['localhost:9095', 'localhost:9195'])
    expect(census.summary().roles).toEqual({
      admin: { open: 2, peak: 2 },
      consumer: { open: 1, peak: 1 },
    })
  })

  test("the per-node peak counts every census together, maps both of kafka2's port sets to node 2 and ends a close before an open at the same instant", () => {
    const entry = (endpoint, openedAt, closedAt) => ({ endpoint, openedAt, closedAt })
    const first = { sockets: [entry('localhost:9095', 0, 10), entry('localhost:9092', 0, null)] }
    const second = {
      sockets: [
        entry('localhost:9197', 5, 20),
        entry('localhost:9096', 10, 12),
        entry('elsewhere:1234', 0, 5),
      ],
    }

    expect([nodeOf('localhost:9196'), nodeOf('localhost:9100'), nodeOf('x:1')]).toEqual([
      2,
      3,
      null,
    ])
    // Node 2: [0,10) and [5,20) overlap, [10,12) starts as [0,10) ends; node 1 stays open.
    expect(peakByNode([first, second], 30)).toEqual({ 1: 1, 2: 2 })
    second.sockets.push(entry('localhost:9095', 6, 8))
    expect(peakByNode([first, second], 30)).toEqual({ 1: 1, 2: 3 })
  })

  test('the socket budgets and the connection quota follow the documented connection model on three brokers', () => {
    expect(SOCKET_BUDGET).toEqual({
      producer: { peak: 4, settled: 3 },
      transactional: { peak: 6, settled: 5 },
      admin: { peak: 5, settled: 3 },
      classic: { peak: 8, settled: 7 },
      consumer: { peak: 8, settled: 7 },
      share: { peak: 8, settled: 7 },
    })
    expect(NODE_BUDGET).toEqual({
      producer: 2,
      transactional: 4,
      admin: 3,
      classic: 4,
      consumer: 4,
    })
    // Each lane's five clients at 17 sockets a broker, the setup admin and two move probes.
    expect([connectionQuota(4), connectionQuota(5)]).toEqual([73, 90])
  })

  test('a controller move stops the quorum leader, waits for another leader, runs the work and starts the node again', async () => {
    const calls = []
    let leader = 1
    const move = new ControllerMove({
      run: async (args) => {
        calls.push(args)
        const command = args.slice(composeArgs([]).length)
        if (command[0] === 'stop') leader = 3
        if (command[0] === 'exec') return { stdout: `ClusterId: x\nLeaderId:     ${leader}\n` }
        return { stdout: '' }
      },
      wait: syncWait,
      probe: async ({ port }) => {
        calls.push(['probe', port])
        return calls.some((args) => args.includes('start'))
      },
    })

    const result = await move.move(async (from, to) => [from, to, calls.length])

    expect(result).toEqual({ from: 1, to: 3, outcome: [1, 3, 3] })
    expect(calls.filter(([first]) => first === 'probe')).toEqual([['probe', 9092]])
    const docker = calls.filter(([first]) => first !== 'probe')
    expect(docker.map((args) => args.slice(composeArgs([]).length))).toEqual([
      [
        'exec',
        '-T',
        'kafka1',
        '/opt/kafka/bin/kafka-metadata-quorum.sh',
        '--bootstrap-server',
        'kafka1:29092',
        'describe',
        '--status',
      ],
      ['stop', 'kafka1'],
      [
        'exec',
        '-T',
        'kafka2',
        '/opt/kafka/bin/kafka-metadata-quorum.sh',
        '--bootstrap-server',
        'kafka2:29095',
        'describe',
        '--status',
      ],
      ['start', 'kafka1'],
    ])
    expect(() => ControllerMove.parseLeader('ClusterId: x\n')).toThrow('No LeaderId')
  })

  test('a controller move starts the stopped node again when the work fails', async () => {
    const commands = []
    const move = new ControllerMove({
      run: async (args) => {
        const command = args.slice(composeArgs([]).length)
        commands.push(command.slice(0, 2).join(' '))
        const stopped = commands.includes('stop kafka2')
        return { stdout: `LeaderId: ${stopped ? 1 : 2}\n` }
      },
      wait: syncWait,
    })

    await expect(
      move.move(async () => {
        throw new Error('admin call failed')
      })
    ).rejects.toThrow('admin call failed')
    expect(commands.slice(1)).toEqual(['stop kafka2', 'exec -T', 'start kafka2'])
  })

  test('the lanes add OAUTHBEARER always and GSSAPI only when the run supplies a KDC', () => {
    const names = (env) => selectLanes(env).map(({ name }) => name)
    const oauth = selectLanes({})
      .find(({ name }) => name === 'sasl-oauthbearer')
      .config()

    expect(names({})).toEqual(['plaintext', 'ssl', 'sasl-scram-sha-256', 'sasl-oauthbearer'])
    expect(names({ ENDPOINT_OWNERSHIP_GSSAPI: '1' })).toEqual([
      'plaintext',
      'ssl',
      'sasl-scram-sha-256',
      'sasl-oauthbearer',
      'sasl-gssapi',
    ])
    expect(oauth.sasl.mechanism).toBe('oauthbearer')
    expect(oauth.sasl.oauthBearerProvider().value).toMatch(/^[\w-]+\.[\w-]+\.$/)
    expect(
      selectLanes({ ENDPOINT_OWNERSHIP_GSSAPI: '1' })
        .find(({ name }) => name === 'sasl-gssapi')
        .config().sasl
    ).toEqual({ mechanism: 'gssapi', principal: 'client@KAFKAJS.TEST' })
  })
})
