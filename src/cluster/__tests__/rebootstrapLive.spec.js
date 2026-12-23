const { execFileSync } = require('child_process')
const { Kafka, logLevel } = require('../../../index')
const { secureRandom } = require('testHelpers')

const COMPOSE_FILE = 'docker-compose.rebootstrap.yml'
const ORIGINAL = ['localhost:9092', 'localhost:9095', 'localhost:9098']
const FRESH = ['localhost:9192']

/**
 * Runs a `docker compose` subcommand against this spec's own compose file (the shared 3-node
 * cluster plus the independent `kafkaFresh` service), synchronously so the test never races the
 * container it just told to stop or start.
 *
 * @param {...string} args `docker compose -f docker-compose.rebootstrap.yml <args>`
 * @returns {Buffer} the command's stdout
 * @throws {Error} if the `docker` CLI exits non-zero
 */
const compose = (...args) => {
  const guard = process.env.KAFKAJS_CLUSTER_GUARD
  const manifest = process.env.KAFKAJS_CLUSTER_MANIFEST
  if (!guard && !manifest)
    return execFileSync('docker', ['compose', '-f', COMPOSE_FILE, ...args], { stdio: 'pipe' })
  if (!guard || !manifest || !['stop', 'start'].includes(args[0]))
    throw new Error('Invalid guarded rebootstrap control')
  // Keep both clusters for the owner's evidence verification before removal.
  if (args[0] === 'stop' && args.length === 2 && args[1] === 'kafkaFresh') return Buffer.alloc(0)
  for (const service of args.slice(1))
    execFileSync(
      'timeout',
      ['--kill-after=10s', '120s', 'node', guard, 'control', manifest, args[0], service],
      { stdio: 'pipe' }
    )
}

// Needs this spec's own compose file and a cluster to itself: `npm run test:e2e:rebootstrap`.
const enabled = process.env.REBOOTSTRAP_E2E === '1'
const describeLive = enabled ? describe : describe.skip

describeLive('Cluster > rebootstrap (live, cluster replaced on new ports)', () => {
  let addresses
  let kafka
  let producer
  let consumer
  let topic

  beforeAll(() => {
    addresses = [...ORIGINAL]
  })

  afterAll(async () => {
    producer && (await producer.disconnect().catch(() => {}))
    consumer && (await consumer.disconnect().catch(() => {}))
    compose('start', 'kafka1', 'kafka2', 'kafka3')
    // The wrapper's compose-down covers this too, but a direct run must not leave it behind.
    compose('stop', 'kafkaFresh')
    // Three brokers start and one stops here, which takes longer than Jest's 5 s on a busy machine.
  }, 120000)

  test('a client whose entire cluster is replaced rebootstraps and resumes producing and consuming', async () => {
    topic = `test-topic-${secureRandom()}`
    kafka = new Kafka({
      clientId: 'rebootstrap-e2e',
      brokers: () => addresses,
      logLevel: logLevel.NOTHING,
      metadataRecoveryStrategy: 'rebootstrap',
      metadataRecoveryRebootstrapTriggerMs: 3000,
      retry: { retries: 30, initialRetryTime: 300, maxRetryTime: 1000 },
    })

    producer = kafka.producer()
    const rebootstraps = []
    producer.on(producer.events.REBOOTSTRAP, (event) => rebootstraps.push(event.payload))

    // The first cluster creates topics with two partitions, the fresh one with one. A record already
    // assigned to partition 1 has nowhere to go there and holds its send for the full 30 s.
    await producer.connect()
    await producer.send({ topic, messages: [{ value: 'before', partition: 0 }] })

    // Every broker the client knows about disappears, and the address list now points at a
    // cluster that shares nothing with the old one: different id, different port, empty log.
    compose('stop', 'kafka1', 'kafka2', 'kafka3')
    addresses = [...FRESH]

    await expect(
      (async () => {
        const deadline = Date.now() + 60000
        while (Date.now() < deadline) {
          try {
            await producer.send({ topic, messages: [{ value: 'after', partition: 0 }] })
            return true
          } catch (e) {
            await new Promise((resolve) => setTimeout(resolve, 500))
          }
        }
        throw new Error('producer never recovered onto the fresh cluster')
      })()
    ).resolves.toBe(true)

    // Which trigger fires is decided by the plan's own ordering, and it is (c), not (a): the
    // producer's next refresh enters findConnectedBroker(), every cached broker fails to
    // connect, `brokers` is non-empty and the pre-stop success armed the trigger - so
    // rebootstrap('all-brokers-unavailable') runs on the first attempt after the stop,
    // the bootstrap build re-resolves `brokers: () => addresses` onto the fresh cluster, and the
    // client recovers long before the continuous-failure clock reaches 3000 ms. Asserting
    // 'timeout' here would be asserting against the design.
    expect(rebootstraps.length).toBeGreaterThanOrEqual(1)
    for (const { reason } of rebootstraps) {
      expect(['timeout', 'required', 'all-brokers-unavailable']).toContain(reason)
    }
    expect(rebootstraps.map(({ reason }) => reason)).toContain('all-brokers-unavailable')

    consumer = kafka.consumer({ groupId: `test-group-${secureRandom()}` })
    await consumer.connect()
    await consumer.subscribe({ topic, fromBeginning: true })

    const received = []
    await consumer.run({
      eachMessage: async ({ message }) => received.push(message.value.toString()),
    })

    const deadline = Date.now() + 30000
    while (received.length === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 200))
    }

    // The fresh cluster has no history, so only the post-rebootstrap record exists.
    expect(received).toEqual(['after'])
  }, 180000)
})
