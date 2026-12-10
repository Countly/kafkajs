'use strict'

const fs = require('fs')
const path = require('path')
const { execFile } = require('child_process')
const { promisify } = require('util')
const defaultSocketFactory = require('../../src/network/socketFactory')
const { FrameLog } = require('../../src/producer/__tests__/fixtures/liveWire')
const { answers, composeArgs, execInKafka1Async } = require('../../testHelpers/leaderElection')

const HOST = 'localhost'
const MOVED_NODE = 2
const MOVED_SERVICE = 'kafka2'
const CA = path.join(__dirname, '..', '..', 'testHelpers', 'certs', 'cert-signed')

/** kafka2's client listener ports before and after a move, by lane. */
const PORTS = Object.freeze({
  initial: Object.freeze({ plaintext: 9095, ssl: 9096, sasl: 9097 }),
  moved: Object.freeze({ plaintext: 9195, ssl: 9196, sasl: 9197 }),
})

/** The Compose variables `docker-compose.endpoint-move.yml` reads kafka2's ports from. */
const PORT_VARIABLES = Object.freeze({
  plaintext: 'KAFKA2_PLAINTEXT_PORT',
  ssl: 'KAFKA2_SSL_PORT',
  sasl: 'KAFKA2_SASL_SSL_PORT',
})

/** API keys whose written frames the runner checks. */
const API = Object.freeze({
  METADATA: 3,
  FIND_COORDINATOR: 10,
  HEARTBEAT: 12,
  END_TXN: 26,
  TXN_OFFSET_COMMIT: 28,
  CONSUMER_GROUP_HEARTBEAT: 68,
  SHARE_GROUP_HEARTBEAT: 76,
})

/**
 * The client lanes: each reaches the cluster through kafka1's listener of its security protocol
 * only, so every other broker address it uses comes from Metadata.
 * @type {ReadonlyArray<{ name: string, listener: 'plaintext'|'ssl'|'sasl', seed: number,
 *   config: () => object }>}
 */
const LANES = Object.freeze([
  { name: 'plaintext', listener: 'plaintext', seed: 9092, config: () => ({}) },
  {
    name: 'ssl',
    listener: 'ssl',
    seed: 9093,
    config: () => ({ ssl: tlsOptions() }),
  },
  {
    name: 'sasl-scram-sha-256',
    listener: 'sasl',
    seed: 9094,
    config: () => ({
      ssl: tlsOptions(),
      sasl: { mechanism: 'scram-sha-256', username: 'testscram', password: 'testtestscram=256' },
    }),
  },
])

/** @returns {object} TLS options that trust the fixture's certificate authority */
const tlsOptions = () => ({
  servername: HOST,
  rejectUnauthorized: false,
  ca: [fs.readFileSync(CA, 'utf-8')],
})

/**
 * Java's `String#hashCode` over UTF-16 code units, with 32-bit overflow.
 * @param {string} text
 * @returns {number} a signed 32-bit integer
 */
const javaHashCode = (text) => {
  let hash = 0
  for (let i = 0; i < text.length; i++) hash = (Math.imul(31, hash) + text.charCodeAt(i)) | 0
  return hash
}

/**
 * The internal-topic partition the broker assigns a group or transactional id to: Kafka's
 * `Utils.abs(key.hashCode()) % partitions`, where `Utils.abs` maps the minimum integer to 0.
 * @param {string} key a group id or transactional id
 * @param {number} partitions the internal topic's partition count
 * @returns {number}
 * @see https://github.com/apache/kafka/blob/4.0/clients/src/main/java/org/apache/kafka/common/utils/Utils.java
 */
const coordinatorPartition = (key, partitions) => {
  const hash = javaHashCode(key)
  return (hash === -2147483648 ? 0 : Math.abs(hash)) % partitions
}

/**
 * Picks keys whose coordinator partition both is led by and prefers `nodeId`, so the coordinator
 * returns to that node after a preferred election.
 * @param {object} options
 * @param {string} options.prefix every key starts with it
 * @param {number} options.count how many keys
 * @param {Array<{ partitionId: number, leader: number, replicas: number[] }>} options.partitions
 *   the internal topic's partitions
 * @param {number} [options.nodeId] the coordinator node wanted
 * @param {number} [options.attempts] candidates tried before giving up
 * @returns {string[]} `count` distinct keys
 * @throws {Error} when the partitions offer no such key within `attempts` candidates
 */
const pickCoordinatedKeys = ({
  prefix,
  count,
  partitions,
  nodeId = MOVED_NODE,
  attempts = 100000,
}) => {
  const owned = new Set(
    partitions
      .filter(({ leader, replicas }) => leader === nodeId && replicas[0] === nodeId)
      .map(({ partitionId }) => partitionId)
  )
  const keys = []
  for (let i = 0; i < attempts && keys.length < count; i++) {
    const key = `${prefix}-${i}`
    if (owned.has(coordinatorPartition(key, partitions.length))) keys.push(key)
  }
  if (keys.length < count) {
    throw new Error(`No ${count} keys with prefix ${prefix} are coordinated by node ${nodeId}`)
  }
  return keys
}

/**
 * Observes every socket a client opens, independently of the client's own bookkeeping: the
 * endpoint, whether and when it connected or failed, when it closed, and every frame written on
 * it. Bytes pass through untouched.
 */
class SocketCensus {
  /**
   * @param {object} [options]
   * @param {Function} [options.inner] the socket factory to wrap
   * @param {() => number} [options.now] the clock
   */
  constructor({ inner = defaultSocketFactory(), now = () => performance.now() } = {}) {
    this.inner = inner
    this.now = now
    this.frames = new FrameLog()
    /** @type {Array<{ endpoint: string, openedAt: number, connectedAt: number|null,
     *   error: string|null, closedAt: number|null }>} */
    this.sockets = []
    this.peak = 0
  }

  /** @returns {Function} a Kafka `socketFactory` whose sockets this census observes */
  factory() {
    return this.frames.observe((options) => {
      const entry = {
        endpoint: `${options.host}:${options.port}`,
        openedAt: this.now(),
        connectedAt: null,
        error: null,
        closedAt: null,
      }
      this.sockets.push(entry)
      const socket = this.inner({
        ...options,
        onConnect: (...args) => {
          entry.connectedAt = this.now()
          return options.onConnect?.(...args)
        },
      })
      socket.once('error', (error) => {
        entry.error ??= error.code || error.message
      })
      socket.once('close', () => {
        entry.closedAt = this.now()
      })
      this.peak = Math.max(this.peak, this.open())
      return socket
    })
  }

  /** @returns {number} sockets opened and not yet closed */
  open() {
    return this.sockets.filter(({ closedAt }) => closedAt === null).length
  }

  /**
   * @param {string} endpoint `host:port`
   * @param {number} [since] only sockets opened at or after this time
   * @returns {{ connected: number, failed: number }} sockets to that endpoint by outcome
   */
  attempts(endpoint, since = 0) {
    const opened = this.sockets.filter((s) => s.endpoint === endpoint && s.openedAt >= since)
    return {
      connected: opened.filter(({ connectedAt }) => connectedAt !== null).length,
      failed: opened.filter(({ connectedAt, error }) => connectedAt === null && error).length,
    }
  }

  /**
   * @param {number} apiKey
   * @param {number} from a position `FrameLog#mark` returned
   * @returns {string[]} the endpoint of each frame of that API written since
   */
  endpointsOf(apiKey, from) {
    return this.frames.since(apiKey, from).map(({ endpoint }) => endpoint)
  }

  /**
   * @param {number} from a position `FrameLog#mark` returned
   * @returns {Array<{ endpoint: string, apiKey: number }>} every frame written since, oldest first
   */
  written(from) {
    return this.frames.frames.slice(from)
  }

  /** @returns {object} the census's facts, for the evidence file */
  summary() {
    const endpoints = {}
    for (const { endpoint, connectedAt, error } of this.sockets) {
      const row = (endpoints[endpoint] ??= { opened: 0, connected: 0, failed: 0 })
      row.opened++
      if (connectedAt !== null) row.connected++
      else if (error) row.failed++
    }
    return { opened: this.sockets.length, open: this.open(), peak: this.peak, endpoints }
  }
}

/**
 * Polls until `probe` returns a truthy value.
 * @template T
 * @param {string} label what is awaited, for the error
 * @param {number} budgetMs how long to keep polling
 * @param {() => Promise<T>|T} probe
 * @param {number} [delayMs]
 * @returns {Promise<T>} the first truthy value
 * @throws {Error} the last probe error, or a timeout naming `label`
 */
const waitUntil = async (label, budgetMs, probe, delayMs = 250) => {
  const deadline = performance.now() + budgetMs
  let last
  for (;;) {
    try {
      const value = await probe()
      if (value) return value
      last = null
    } catch (error) {
      last = error
    }
    if (performance.now() >= deadline) {
      throw new Error(`${label} not reached within ${budgetMs} ms`, { cause: last ?? undefined })
    }
    await new Promise((resolve) => setTimeout(resolve, delayMs))
  }
}

/**
 * Moves kafka2's client listeners to other ports by recreating its container with the new ports.
 * The node keeps its id, host, data and controller listener, so the move is port-only. The move
 * returns once the node answers on the new plaintext port and the old one refuses.
 */
class ListenerMove {
  /**
   * @param {object} [boundary] the outside world; a unit spec replaces it
   * @param {(args: string[], env: object) => Promise<*>} [boundary.run] runs Docker
   * @param {(node: { host: string, port: number }) => Promise<boolean>} [boundary.probe]
   * @param {(label: string, budgetMs: number, probe: Function) => Promise<*>} [boundary.wait]
   * @param {() => number} [boundary.now]
   */
  constructor({
    run = (args, env) =>
      promisify(execFile)('timeout', ['--kill-after=10s', '180s', 'docker', ...args], {
        env: { ...process.env, ...env },
        maxBuffer: 256 * 1024,
      }),
    probe = answers,
    wait = waitUntil,
    now = () => performance.now(),
  } = {}) {
    Object.assign(this, { run, probe, wait, now })
    this.current = PORTS.initial
  }

  /**
   * @param {{ plaintext: number, ssl: number, sasl: number }} ports
   * @returns {object} the Compose variables that select those ports
   */
  static environment(ports) {
    return Object.fromEntries(
      Object.entries(PORT_VARIABLES).map(([listener, name]) => [name, String(ports[listener])])
    )
  }

  /**
   * @param {{ plaintext: number, ssl: number, sasl: number }} ports the new ports
   * @returns {Promise<{ from: object, to: object, startedAt: number, readyAt: number }>}
   * @throws {Error} when Docker fails, or the node does not answer on the new port or still
   *   answers on the old one within two minutes
   */
  async moveTo(ports) {
    const from = this.current
    const startedAt = this.now()
    await this.run(
      composeArgs(['up', '-d', '--no-deps', MOVED_SERVICE]),
      ListenerMove.environment(ports)
    )
    this.current = ports
    await this.wait(`${MOVED_SERVICE} answering on ${ports.plaintext}`, 120000, async () => {
      const [fresh, stale] = await Promise.all([
        this.probe({ host: HOST, port: ports.plaintext }),
        this.probe({ host: HOST, port: from.plaintext }),
      ])
      return fresh && !stale
    })
    return { from, to: ports, startedAt, readyAt: this.now() }
  }
}

/**
 * Hands every partition back to its preferred replica, retrying while a returning replica is
 * still out of sync. The tool runs without blocking the event loop, so the clients under test keep
 * heartbeating while it starts.
 * @param {(argv: string[]) => Promise<*>|*} [exec] runs a command in the kafka1 container
 * @param {Function} [wait] the poller
 * @returns {Promise<void>}
 * @throws {Error} when the election tool keeps failing for two minutes
 */
const electPreferredLeaders = (exec = execInKafka1Async, wait = waitUntil) =>
  wait(
    'preferred leader election',
    120000,
    async () => {
      await exec([
        '/opt/kafka/bin/kafka-leader-election.sh',
        '--bootstrap-server',
        'kafka1:29092',
        '--election-type',
        'PREFERRED',
        '--all-topic-partitions',
      ])
      return true
    },
    1000
  )

module.exports = {
  API,
  HOST,
  LANES,
  MOVED_NODE,
  PORTS,
  ListenerMove,
  SocketCensus,
  coordinatorPartition,
  electPreferredLeaders,
  javaHashCode,
  pickCoordinatedKeys,
  waitUntil,
}
