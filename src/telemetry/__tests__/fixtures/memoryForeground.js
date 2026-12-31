'use strict'

/**
 * The fixed foreground workload of the single-client memory arms. The same public kind, ordinary
 * options, scripted core protocol and bounded input population run twice in one process: with
 * telemetry disabled as the control, and with it enabled as the arm under measurement. Both run
 * the same fixed catalogue of ordinary operations at every lifecycle, so any difference between
 * them is telemetry.
 *
 * Loading this module imports the application and the helpers an arm needs, including the
 * share-only helpers, so an arm can finish all loading before its control.
 */
const path = require('node:path')
const { CONTROL_SETTLE_ROUNDS, TREND } = require('../../../../testHelpers/processMemory')
const { deltaRows, packRead, usedBySpace } = require('../../../../testHelpers/heapSpaces')

const ROOT = path.join(__dirname, '..', '..', '..', '..')
const { Kafka } = require(path.join(ROOT, 'index.js'))
const { createScriptedCluster, groupScript, producerScript } = require(
  path.join(ROOT, 'testHelpers', 'scriptedCluster.js')
)
const share = require(path.join(ROOT, 'testHelpers', 'shareHarness.js'))
const { TOPIC } = require('../../../consumer/__tests__/fixtures/fetchHarness')

const {
  OPERATION,
  OPS_PER_LIFECYCLE,
  RECORD_BYTES,
  foregroundCatalogue,
  maximumDescriptor,
  registryEntry,
  registryFingerprint,
} = require(path.join(ROOT, 'scripts', 'e2e', 'telemetry', 'resourceArtifact.js'))

/**
 * The finite protocol population this wire advertises, including both discovery attempts and
 * enabled-only APIs. Loading both directions does not build a request, collect a sample or run a
 * codec. Plain children do not use Jest's eager protocol imports.
 */
const MEMORY_PROTOCOLS = Object.freeze([
  ['apiVersions', 5],
  ['apiVersions', 4],
  ['metadata', 13],
  ['findCoordinator', 6],
  ['listOffsets', 9],
  ['fetch', 18],
  ['offsetForLeaderEpoch', 4],
  ['joinGroup', 8],
  ['syncGroup', 5],
  ['heartbeat', 4],
  ['leaveGroup', 5],
  ['offsetFetch', 9],
  ['offsetCommit', 9],
  ['initProducerId', 5],
  ['produce', 13],
  ['shareGroupHeartbeat', 1],
  ['shareGroupDescribe', 1],
  ['shareFetch', 2],
  ['shareAcknowledge', 2],
  ['describeShareGroupOffsets', 1],
  ['alterShareGroupOffsets', 0],
  ['deleteShareGroupOffsets', 0],
  ['getTelemetrySubscriptions', 0],
  ['pushTelemetry', 0],
])

/**
 * The modules `src/index.js`, the share consumer, the telemetry factory, the connection and the
 * SASL authenticator import on first use. An arm loads the implementations of every kind up front,
 * so none of them is counted as memory of the client it measures.
 */
const DEFERRED_MODULES = Object.freeze([
  'cluster/index.js',
  'instrumentation/emitter.js',
  'instrumentation/channels.js',
  'producer/index.js',
  'consumer/index.js',
  'consumer/topicMetadataStatus.js',
  'consumer/share/shareRunner.js',
  'admin/index.js',
  'telemetry/metrics.js',
  'telemetry/client.js',
  'broker/saslAuthenticator/index.js',
  'broker/saslAuthenticator/plain.js',
  'broker/saslAuthenticator/scram256.js',
  'broker/saslAuthenticator/scram512.js',
  'broker/saslAuthenticator/awsIam.js',
  'broker/saslAuthenticator/oauthBearer.js',
  'broker/saslAuthenticator/gssapi.js',
])

/**
 * Loads the deferred client modules and the same finite core/telemetry wire and production modules
 * before either mode constructs a client. The discovery fallback's v0 response is a separate lazy
 * production import.
 * @param {(file: string) => *} [load] module loader, replaceable for a catalogue unit test
 * @returns {void} all modules are loaded, without invoking protocol or native operations
 * @throws {Error} when a declared module cannot load; a missing fixture cannot certify a run
 */
const preloadProtocols = (load = require) => {
  for (const file of DEFERRED_MODULES) load(path.join(ROOT, 'src', file))
  for (const [api, version] of MEMORY_PROTOCOLS) {
    for (const direction of ['request', 'response'])
      load(path.join(ROOT, 'src', 'protocol', 'requests', api, `v${version}`, `${direction}.js`))
    load(path.join(ROOT, 'testHelpers', 'wire', `${api}V${version}.js`))
  }
  load(path.join(ROOT, 'src', 'protocol', 'requests', 'apiVersions', 'v0', 'response.js'))
}

preloadProtocols()

/** The UUID the scripted broker assigns, and the sizes of the maximum descriptor population. */
const MEMORY_UUID = '01020304-0506-0708-090a-0b0c0d0e0f10'
const DESCRIPTORS = 128
const DESCRIPTOR_BYTES = 2768
const WAIT_MS = 30000

/** The live bounds of the scripted wire the arms run over. */
const WIRE_BOUNDS = Object.freeze({ maxLiveSockets: 8, maxLiveRequests: 64, maxHeldDials: 4 })

/**
 * @param {() => boolean} predicate observed condition
 * @param {string} what names the condition in the failure
 * @returns {Promise<void>} resolves once the predicate holds
 * @throws {Error} when it does not hold within the bound
 */
const until = async (predicate, what) => {
  const deadline = Date.now() + WAIT_MS
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`)
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

/**
 * @param {Promise<*>} promise work that must settle
 * @param {string} what names the work in the failure
 * @returns {Promise<*>} its own outcome, or a rejection once the bound passes
 */
const within = (promise, what) => {
  let timer
  const limit = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`Timed out waiting for ${what}`)), WAIT_MS)
  })
  return Promise.race([promise, limit]).finally(() => clearTimeout(timer))
}

/**
 * @param {number} index descriptor number
 * @returns {object} the largest descriptor the public fields allow, with a Sum value above 2^53
 */
const descriptor = (index) => ({ ...maximumDescriptor(index), value: 9007199254740993n })

/**
 * The seeded controls: a deliberate leak through a product-reachable root, to prove the memory
 * gates see it. The bytes hang from the product's own exported `Kafka` class, so they outlive any
 * client and its release, exactly as a leak in a product singleton would.
 */
const SEED = Object.freeze({
  root: Symbol.for('resource.seed.root'),
  modes: Object.freeze([
    'close',
    'close-warmup',
    'warmup-only',
    'graph',
    'array',
    'function',
    'tierup',
    'young',
  ]),
  closeBytes: 131072,
  warmupBytes: 1048577,
  warmupAtClose: 2,
  graphObjects: 1024,
  graphBufferBytes: 65536,
  arrayLength: 37500,
  functionStatements: 256,
  tierUpFunctions: 48,
  tierUpStatements: 160,
  tierUpIterations: 20000,
  tierUpTrendPoint: 20,
})

/**
 * The functions the `tierup` seed makes hot, built by `ProductSeed.prepare` in a child seeded
 * with it: one set for the measured pass and one for the middle of its trend. Each function has
 * its own source, so each optimizes to its own code; each set grows compiled code by more than
 * 256 KiB.
 * @type {{pass: ReadonlyArray<(n: number) => number>, trend: ReadonlyArray<(n: number) => number>}}
 */
let tierUp = { pass: [], trend: [] }

/**
 * @param {ReadonlyArray<(n: number) => number>} functions one prepared set
 * @returns {number} a checksum of running each function hot, so the work is not dead code
 */
const heat = (functions) => functions.reduce((sum, hot) => sum + hot(SEED.tierUpIterations), 0)

/**
 * Leaks on the public closes of one pass, and of the trend lifecycles after it, through the
 * product's own `Kafka` class. Every mode but `close-warmup` and `warmup-only` leaks in the
 * measured pass and its trend only:
 *
 * | Mode | What each close keeps |
 * |---|---|
 * | `close`, `close-warmup` | a `SEED.closeBytes` Buffer (and in the warm-up too for `close-warmup`) |
 * | `warmup-only` | a `SEED.warmupBytes` Buffer once, at the warm-up close after its matched position |
 * | `graph` | `SEED.graphObjects` small objects with their own strings, plus a 64 KiB Buffer |
 * | `array` | one array of `SEED.arrayLength` doubles (300,000 bytes), at every close after matched |
 * | `function` | a function compiled from fresh source; it keeps code, not data |
 * | `tierup` | nothing: at the first close after matched it makes the pass set hot, and at the close after trend point `SEED.tierUpTrendPoint` the trend set |
 * | `young` | nothing at a close; just before each trend point's reads it keeps `SEED.graphObjects` small objects, still young |
 */
class ProductSeed {
  /**
   * @param {string} mode one of `SEED.modes`
   * @param {boolean} warm whether this is the warm-up pass
   * @returns {ProductSeed|null} the seed of this pass, or null when this pass does not leak
   * @throws {Error} for an unknown mode
   */
  static of(mode, warm) {
    if (!mode) return null
    if (!SEED.modes.includes(mode)) throw new Error(`Unknown seed mode ${mode}`)
    const leaks =
      mode === 'close-warmup' ||
      (mode === 'warmup-only' && warm) ||
      (mode !== 'warmup-only' && !warm)
    return leaks ? new ProductSeed(mode) : null
  }

  /**
   * Builds both `tierup` sets, once. Called after the control is released and before the
   * warm-up's first reading: their compilation stays out of the setup peak, and their bytecode
   * (`--no-lazy`) and feedback (each runs once) exist before any gated reading, so the seed then
   * grows only engine spaces, never bytecode or data.
   * @param {string|undefined} mode the seed mode of this child
   * @returns {void}
   */
  static prepare(mode) {
    if (mode !== 'tierup' || tierUp.pass.length) return
    // A modulus per set keeps every source distinct, so no set reuses another's compiled code.
    const build = (modulus) =>
      Object.freeze(
        Array.from({ length: SEED.tierUpFunctions }, (_, k) => {
          const body = Array.from(
            { length: SEED.tierUpStatements },
            (_, s) => `x = (x * ${s + 31} + i + ${k}) % ${modulus}`
          )
          const source = `let x = ${k}\nfor (let i = 0; i < n; i++) {\n${body.join('\n')}\n}\nreturn x`
          // eslint-disable-next-line no-new-func -- distinct source per function, so none share code
          const hot = new Function('n', source)
          hot(0)
          return hot
        })
      )
    tierUp = Object.freeze({ pass: build(1000003), trend: build(1000033) })
  }

  /** @param {string} mode the seed mode @returns {ProductSeed} a seed that has leaked nothing */
  constructor(mode) {
    this.mode = mode
    this.closes = 0
    this.reads = 0
    this.bytes = 0
    this.matchedBytes = null
    this.checksum = null
    this.trendChecksum = null
  }

  /** @returns {void} leaks what this mode leaks at one public close */
  close() {
    this.closes += 1
    this.keep(this.leak())
  }

  /**
   * @returns {void} counts the trend points of the `young` and `tierup` modes; `young` keeps fresh
   *   small objects right before each point's reads
   */
  beforeRead() {
    if (this.mode !== 'young' && this.mode !== 'tierup') return
    this.reads += 1
    if (this.mode === 'young') this.keep({ value: this.objects(this.reads), bytes: 0 })
  }

  /** @param {{value: *, bytes: number}|null} kept what to keep @returns {void} */
  keep(kept) {
    if (kept === null) return
    Kafka[SEED.root] ??= []
    Kafka[SEED.root].push(kept.value)
    this.bytes += kept.bytes
  }

  /**
   * @param {number} round which close or read this is, so every label is distinct
   * @returns {Array<{index: number, label: string}>} `SEED.graphObjects` small objects, each with
   *   its own 64-character string
   */
  objects(round) {
    return Array.from({ length: SEED.graphObjects }, (_, i) => ({
      index: round * SEED.graphObjects + i,
      label: `seed-${round}-${i}-`.padEnd(64, 'x'),
    }))
  }

  /**
   * @returns {{value: *, bytes: number}|null} what this close keeps and its nominal data bytes, or
   *   null when it keeps nothing
   */
  leak() {
    const buffer = (bytes) => ({ value: Buffer.alloc(bytes, 0x5a), bytes })
    switch (this.mode) {
      case 'warmup-only':
        return this.closes === SEED.warmupAtClose ? buffer(SEED.warmupBytes) : null
      case 'graph': {
        const nodes = this.objects(this.closes)
        return { value: { nodes, ...buffer(SEED.graphBufferBytes) }, bytes: SEED.graphBufferBytes }
      }
      case 'array':
        return this.matchedBytes !== null
          ? { value: new Array(SEED.arrayLength).fill(0.5), bytes: SEED.arrayLength * 8 }
          : null
      case 'function': {
        const body = Array.from(
          { length: SEED.functionStatements },
          (_, k) => `x = (x * ${k + 7} + ${this.closes}) % 1000003`
        )
        // eslint-disable-next-line no-new-func -- the seeded control compiles fresh source on purpose
        const fresh = new Function('x', `${body.join('\n')}\nreturn x`)
        fresh(1)
        return { value: fresh, bytes: 0 }
      }
      case 'tierup':
        if (this.matchedBytes !== null && this.checksum === null) this.checksum = heat(tierUp.pass)
        if (this.reads === SEED.tierUpTrendPoint && this.trendChecksum === null)
          this.trendChecksum = heat(tierUp.trend)
        return null
      case 'young':
        return null
      default:
        return buffer(SEED.closeBytes)
    }
  }

  /** @returns {void} records how much leaked up to the matched position */
  matched() {
    this.matchedBytes = this.bytes
  }

  /**
   * @returns {{mode: string, closes: number, reads: number, bytes: number,
   *   afterMatched: number}} what this pass and its trend leaked in all and after the matched
   *   position, and how many trend points the `young` mode kept objects before
   */
  summary() {
    const { mode, closes, reads, bytes } = this
    return { mode, closes, reads, bytes, afterMatched: bytes - (this.matchedBytes ?? 0) }
  }

  /** @returns {void} drops every leaked buffer from the product root */
  static release() {
    delete Kafka[SEED.root]
  }
}

/**
 * One public client of a kind over a bounded scripted wire that answers the core protocol and the
 * telemetry APIs. Telemetry is enabled or disabled by the constructor; the wire and the
 * operations are the same either way. It owns the client, its wire and the fixture timers, and
 * keeps only counts and the first accepted payload of each codec.
 */
class MemoryForeground {
  /**
   * @param {string} kind producer, consumer, admin or shareConsumer
   * @param {{enabled: boolean, seed?: ProductSeed|null, witnesses?: object|null}} options whether `enableMetricsPush` is
   *   set, and the seeded control's leak on every public close of this client, normally none
   * @param {object|null} [options.witnesses] diagnostic-only weak inventory of build inputs
   * @returns {MemoryForeground} an object with no client yet
   */
  constructor(kind, { enabled, seed = null, witnesses = null }) {
    this.kind = kind
    this.enabled = enabled
    this.seed = seed
    if (witnesses) this.witnesses = witnesses
    this.codecs = [0]
    this.timers = new Set()
    this.ops = { count: 0, bytes: 0 }
    this.opened = 0
    this.joins = 0
    this.handled = null
    this.removers = []
    this.pushes = {}
    this.registry = []
    this.registered = []
    this.client = null
    this.wire = null
  }

  /**
   * Builds the client and the wire, and starts counting accepted ordinary Pushes by codec.
   * @returns {MemoryForeground} this object
   */
  build() {
    const advertise = { GetTelemetrySubscriptions: [0, 0], PushTelemetry: [0, 0] }
    const options = { enableMetricsPush: this.enabled }
    this.witnesses?.track('foreground:advertise', advertise)
    this.witnesses?.track('foreground:options', options)
    if (this.kind === 'shareConsumer') {
      this.harness = share.shareClient({
        advertise,
        kafka: options,
        share: { groupId: 'telemetry-g', maxWaitTimeInMs: 5 },
        profile: 'share',
      })
      this.wire = this.harness.cluster.bound(WIRE_BOUNDS)
      this.client = this.harness.consumer
    } else {
      this.wire = createScriptedCluster({
        nodes: [{ id: 1, host: 'a', port: 9092 }],
        profile: 'default',
        advertise,
        bounded: WIRE_BOUNDS,
      })
      const kafka = new Kafka(this.wire.kafkaOptions(options))
      this.witnesses?.track('foreground:kafka', kafka)
      if (this.kind === 'producer') this.client = kafka.producer({ idempotent: false })
      else if (this.kind === 'admin') this.client = kafka.admin()
      else
        this.client = kafka.consumer({
          groupId: 'telemetry-g',
          maxWaitTimeInMs: 20,
          heartbeatInterval: 100,
        })
      if (this.kind === 'consumer')
        groupScript(this.wire, { batches: 0, brokerAnswerTimers: this.timers })
      else producerScript(this.wire)
    }
    this.wire.answer('GetTelemetrySubscriptions', (fields) => ({
      clientInstanceId: fields.clientInstanceId ?? MEMORY_UUID,
      subscriptionId: 7,
      acceptedCompressionTypes: this.codecs,
      pushIntervalMs: 100,
      telemetryMaxBytes: 1048576,
      deltaTemporality: true,
      requestedMetrics: ['*'],
    }))
    this.wire.answer('PushTelemetry', () => ({}))
    this.removers.push(
      this.wire.watch((event, record) => {
        if (event !== 'answered' || record.api !== 'PushTelemetry' || record.fields.terminating)
          return
        const type = record.fields.compressionType
        const entry = (this.pushes[type] ??= { accepted: 0, transmittedBytes: 0, first: null })
        entry.accepted += 1
        if (entry.first === null && type !== 0) {
          entry.first = Buffer.from(record.fields.metrics, 'hex')
          entry.transmittedBytes = entry.first.length
        }
      })
    )
    if (this.kind === 'consumer')
      this.removers.push(this.client.on(this.client.events.GROUP_JOIN, () => (this.joins += 1)))
    this.witnesses?.track('foreground:built', this)
    return this
  }

  /**
   * Registers one descriptor through the public API and journals it only once that call returned.
   * @param {object} metric the descriptor
   * @returns {void}
   * @throws {Error} the public refusal, with nothing journaled
   */
  register(metric) {
    this.client.registerMetricForSubscription(metric)
    this.registry.push(registryEntry(metric))
    this.registered.push(metric)
  }

  /**
   * Fingerprints the population the production client holds, from its own answers. A new
   * identity must be refused at the registry limit; then every journaled descriptor is registered
   * again, and only those the client updated in place enter the fingerprint. At the limit, all of
   * them updating proves the client holds exactly the journaled population, so a descriptor
   * swapped for another of the same size leaves the fingerprint one short. Call it after a settled
   * reading, so the probe is not measured.
   * @param {string} uuid the assigned client instance id
   * @returns {{uuid: string, descriptors: number, charge: number, hash: string,
   *   overflow: string|null}} what the retained comparison must keep; `descriptors` counts the
   *   journaled descriptors the client updated in place
   */
  fingerprint(uuid) {
    const outcome = (metric) => {
      try {
        this.client.registerMetricForSubscription(metric)
        return 'updated'
      } catch (error) {
        return error.reason ?? 'refused'
      }
    }
    const overflow = outcome(descriptor(DESCRIPTORS))
    const present = this.registered.filter((metric) => outcome(metric) === 'updated')
    return {
      ...registryFingerprint(present.map(registryEntry), uuid),
      overflow: overflow === 'updated' ? null : overflow,
    }
  }

  /** @returns {number} accepted ordinary Pushes of a codec so far @param {number} type codec id */
  accepted(type) {
    return this.pushes[type]?.accepted ?? 0
  }

  /**
   * Connects the public client, starts what its kind needs and runs the fixed operations once.
   * @returns {Promise<void>} the lifecycle is open and has worked
   */
  async open() {
    await this.client.connect()
    await this.resume()
    await this.work()
  }

  /**
   * Starts the run a consumer or share consumer needs after a public connect; the producer and
   * the admin client have nothing to resume.
   * @returns {Promise<void>} the membership exists
   */
  async resume() {
    if (this.kind === 'consumer') {
      const before = this.joins
      await this.client.subscribe({ topic: TOPIC, fromBeginning: true })
      await this.client.run({ autoCommit: false, eachMessage: async () => {} })
      await until(() => this.joins > before, 'the group join')
    } else if (this.kind === 'shareConsumer') {
      await this.client.subscribe({ topics: ['topic-a'] })
      await this.client.run({
        eachMessage: async (payload) => {
          this.handled = payload.message.offset
        },
      })
    }
  }

  /**
   * Runs the fixed number of ordinary operations of this kind and counts them, keeping no rows, so
   * the harness itself does not grow with the lifecycles it measures.
   * @returns {Promise<void>} every operation had its expected outcome
   * @throws {Error} when an operation fails or returns something other than its expected outcome
   */
  async work() {
    const lifecycle = this.opened++
    for (let index = 0; index < OPS_PER_LIFECYCLE; index++) {
      const ok = await this.operate(lifecycle * OPS_PER_LIFECYCLE + index)
      if (!ok) throw new Error(`The ${OPERATION[this.kind]} operation did not return as expected`)
      this.ops.count += 1
      this.ops.bytes += RECORD_BYTES
    }
  }

  /**
   * @returns {{op: string, lifecycles: number, count: number, bytes: number}} the operations run
   *   so far, in the shape of `foregroundCatalogue(...).ops`
   */
  opsSoFar() {
    return { op: OPERATION[this.kind], lifecycles: this.opened, ...this.ops }
  }

  /**
   * @param {number} index operation number across the whole schedule
   * @returns {Promise<boolean>} whether the operation had its expected outcome
   */
  async operate(index) {
    if (this.kind === 'producer') {
      const result = await this.client.send({
        topic: TOPIC,
        messages: [{ value: Buffer.alloc(RECORD_BYTES, index) }],
      })
      return Array.isArray(result) && result.length === 1
    }
    if (this.kind === 'admin') {
      const result = await this.client.fetchTopicMetadata({ topics: [TOPIC] })
      return typeof result === 'object' && result !== null
    }
    if (this.kind === 'consumer') {
      await this.client.commitOffsets([{ topic: TOPIC, partition: 0, offset: String(index + 1) }])
      return true
    }
    const offset = 100 + index
    this.harness.script('ShareFetch', [
      share.fetchAnswer([
        share.part({
          topicId: share.A,
          partition: 0,
          acquire: [share.acquired(offset, offset)],
          records: share.recordsHex(offset, ['x'.repeat(RECORD_BYTES)]),
        }),
      ]),
    ])
    await until(() => this.handled === String(offset), 'the share handler')
    return true
  }

  /**
   * Starts the public close with the same budget for every kind, and returns its own promise, so
   * a caller can continue in its resolution; the scripted broker's answer timers are joined
   * separately by `drain`.
   * @param {number} timeout the public close budget, passed as `disconnect({ timeout })`
   * @returns {Promise<void>} the original public disconnect promise
   */
  close(timeout) {
    this.seed?.close()
    return this.client.disconnect({ timeout })
  }

  /**
   * @returns {Promise<void>} resolves once the scripted broker's answer timers have fired, so no
   *   fixture timer or unanswered request outlives a close
   */
  drain() {
    return until(() => this.timers.size === 0, 'the broker answer timers')
  }

  /**
   * @returns {{enabled:boolean, api71:number, api72:number, liveSockets:number,
   *   liveRequests:number, ops:object}} what the wire saw and the operations that ran; a
   *   disabled client must show no telemetry request
   */
  facts() {
    return {
      enabled: this.enabled,
      api71: this.wire.tally('GetTelemetrySubscriptions'),
      api72: this.wire.tally('PushTelemetry'),
      liveSockets: this.wire.sockets().length,
      liveRequests: this.wire.requests().length,
      ops: this.opsSoFar(),
    }
  }

  /**
   * Releases the listeners, the fixture timers and every reference to the client and its wire.
   * @returns {void}
   * @throws {Error} the first failure the scripted cluster itself recorded
   */
  release() {
    for (const remove of this.removers.splice(0)) remove()
    for (const timer of this.timers) clearTimeout(timer)
    this.timers.clear()
    const wire = this.wire
    this.client = null
    this.wire = null
    this.harness = null
    this.pushes = {}
    wire.assertClean()
  }
}

/**
 * Runs the disabled control of an arm: the same kind, wire and fixed operations as the enabled
 * client, over `lifecycles` public opens, with settled readings C0 after the first, one after
 * each lifecycle in between, and C1 after the last (all with the client connected and idle), then
 * a public close, release of the client and of everything it owned, and a settled reading once
 * nothing of it remains. The control makes no telemetry call; its facts say so. C0, the readings
 * in between and C1 may take twelve collection pairs; the released reading retains the six-pair
 * budget.
 * @param {object} arm
 * @param {string} arm.kind public client kind
 * @param {number} arm.lifecycles how many times the client is opened and works
 * @param {import('../../../../testHelpers/processMemory').ProcessMemory} arm.memory the arm's meter
 * @param {import('../../../../testHelpers/resourceProbe').ResourceRoles} arm.roles the started roles
 * @param {import('../../../../testHelpers/processMemory').NativeJournal} arm.journal observing
 *   the native codecs, which must see no call
 * @param {MemoryForeground[]} arm.live the clients a failed run still has to close
 * @returns {Promise<{c0:object, between:object[], c1:object, released:object, facts:object,
 *   releasedResources:object}>} the settled readings, the control's facts and the roles still
 *   live after its release
 */
const runControl = async ({ kind, lifecycles, memory, roles, journal, live }) => {
  const settled = (rounds) => roles.run('fixture', () => memory.settled(null, null, rounds))
  const turn = () => new Promise((resolve) => setImmediate(resolve))
  return roles.run('control', async () => {
    memory.mark('control:start')
    const client = new MemoryForeground(kind, { enabled: false }).build()
    live.push(client)
    await client.open()
    const c0 = await settled(CONTROL_SETTLE_ROUNDS)
    memory.mark('control:c0')
    const between = []
    for (let index = 1; index < lifecycles; index++) {
      await client.close(0)
      await client.drain()
      await client.open()
      if (index < lifecycles - 1) between.push(await settled(CONTROL_SETTLE_ROUNDS))
    }
    const c1 = await settled(CONTROL_SETTLE_ROUNDS)
    memory.mark('control:c1')
    const probe = await client.client.clientInstanceId({ timeout: 0 }).then(
      () => 'resolved',
      (error) => error.reason
    )
    await client.close(0)
    await client.drain()
    await turn()
    await turn()
    const facts = { ...client.facts(), nativeSubmissions: journal.rows.length, probe }
    client.release()
    live.splice(live.indexOf(client), 1)
    const released = await settled()
    memory.mark('control:released')
    return { c0, between, c1, released, facts, releasedResources: roles.read() }
  })
}

/**
 * Runs the data trend of an arm after its measured pass: `TREND.lifecycles` lifecycles, each
 * followed by one trend point (`ProcessMemory#trendPoint`). The readings go into storage reserved
 * before the first lifecycle, so the record itself does not grow with the lifecycles it measures.
 * @param {object} trend
 * @param {import('../../../../testHelpers/processMemory').ProcessMemory} trend.memory the meter
 * @param {import('../../../../testHelpers/resourceProbe').ResourceRoles} trend.roles the roles
 * @param {(last: boolean) => Promise<void>} trend.cycle one lifecycle of the arm, ending once it
 *   is released; `last` is true for the final lifecycle only
 * @param {(() => void)|null} [trend.beforeRead] seeded-control hook run just before each point's reads
 * @returns {Promise<{names: string[], points: Array<{at: number, bytecode: number,
 *   scripts: number, reads: number[][], problem?: string}>}>} the space names and per point its
 *   time in whole milliseconds rounded up, bytecode and external script source, and its reads
 *   packed by `packRead` and delta-encoded across the whole series by `deltaRows`; `problem` is the
 *   first reason a read of that point is invalid
 */
const runTrend = async ({ memory, roles, cycle, beforeRead = null }) => {
  const names = Object.keys(usedBySpace(memory.spaces()))
  const { lifecycles, reads } = TREND
  const width = 3 + names.length
  const rows = new Float64Array(lifecycles * reads * width)
  const scalars = new Float64Array(lifecycles * 3)
  const problems = new Array(lifecycles).fill(null)
  for (let lifecycle = 0; lifecycle < lifecycles; lifecycle++) {
    await cycle(lifecycle === lifecycles - 1)
    const point = await roles.run('fixture', () => memory.trendPoint(beforeRead))
    point.reads.forEach((read, index) => {
      rows.set(packRead(names, read), (lifecycle * reads + index) * width)
      problems[lifecycle] ??= read.problem
    })
    scalars.set([Math.ceil(point.at), point.engine.bytecode, point.engine.scripts], lifecycle * 3)
  }
  const series = deltaRows(
    Array.from({ length: lifecycles * reads }, (_, k) =>
      Array.from(rows.subarray(k * width, (k + 1) * width))
    )
  )
  return {
    names,
    points: problems.map((problem, lifecycle) => ({
      at: scalars[lifecycle * 3],
      bytecode: scalars[lifecycle * 3 + 1],
      scripts: scalars[lifecycle * 3 + 2],
      reads: series.slice(lifecycle * reads, (lifecycle + 1) * reads),
      ...(problem && { problem }),
    })),
  }
}

/**
 * Builds one current payload and one actually retired native completion in a separate async
 * scope. Only scalar proof leaves this scope: neither the successful Buffer nor the resolved
 * promises can remain in the caller's loop frame through its closed memory checkpoint.
 * @param {object} builder the persistent production payload builder
 * @param {object} snapshot the strict maximum collector sample
 * @param {{name:string,type:number}} codec the real codec to select
 * @param {() => void} retire advances the journal's lifecycle while the second job is pending
 * @param {object|null} [witnesses] diagnostic-only weak inventory of payload temporaries
 * @returns {Promise<object>} the byte/point/retirement facts, with no payload references
 * @throws {Error} preserves a failed native build
 */
const nativePair = async (builder, snapshot, codec, retire, witnesses = null) => {
  const options = {
    telemetryMaxBytes: 1048576,
    acceptedCompressionTypes: [codec.type, 0],
    isCurrent: () => true,
  }
  witnesses?.track('catalogue:native-options', options)
  const current = await builder.buildPayload(snapshot, options)
  witnesses?.track('catalogue:native-current', current)
  let valid = true
  const retiring = builder.buildPayload(snapshot, { ...options, isCurrent: () => valid })
  witnesses?.track('catalogue:native-retiring', retiring)
  retire()
  valid = false
  return {
    codec: codec.name,
    compressionType: current.compressionType,
    rawBytes: current.rawBytes,
    transmittedBytes: current.transmittedBytes,
    points: current.includedIdentities.length,
    retiredCompletion: (await retiring) === null,
  }
}

module.exports = {
  DESCRIPTORS,
  DESCRIPTOR_BYTES,
  MEMORY_UUID,
  MemoryForeground,
  ProductSeed,
  SEED,
  WAIT_MS,
  descriptor,
  foregroundCatalogue,
  runControl,
  runTrend,
  nativePair,
  preloadProtocols,
  until,
  within,
}
