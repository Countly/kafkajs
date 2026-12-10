const { EventEmitter } = require('events')
const {
  API,
  PORTS,
  ListenerMove,
  SocketCensus,
  coordinatorPartition,
  electPreferredLeaders,
  javaHashCode,
  pickCoordinatedKeys,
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
})
