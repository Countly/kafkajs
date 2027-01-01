/**
 * Runs one workload against several clients, one fresh process, topic and group per run. The order
 * of the clients rotates every round and is reversed every other round, so drift reaches them all.
 * Usage: see README.md
 */
const fs = require('node:fs')
const path = require('node:path')
const { fork } = require('node:child_process')
const { parseArgs } = require('node:util')
const { setTimeout: sleep } = require('node:timers/promises')
const workloads = require('./workloads')
const settings = require('./settings')
const { CLIENTS, loadFrom, versionOf, physicalDirectory, packagesProblem } = require('./clients')
const { resultLine } = require('./resultLine')

const PARTITIONS = 12
const SEGMENT_BYTES = 64 * 1024 * 1024
const PAUSE_BETWEEN_RUNS_MS = 2000
/** Time one run may take beside its warm-up and measured window. */
const OVERHEAD_MS = 240000

const { values: args } = parseArgs({
  options: {
    broker: { type: 'string' },
    generator: { type: 'string' },
    workload: { type: 'string' },
    packages: { type: 'string' },
    clients: { type: 'string', default: 'countly' },
    rounds: { type: 'string', default: '8' },
    rate: { type: 'string' },
    protocol: { type: 'string', default: 'classic' },
    out: { type: 'string', default: 'results.jsonl' },
    quick: { type: 'boolean', default: false },
  },
})

const fail = (message) => {
  console.error(message)
  process.exit(2)
}

const names = args.clients.split(',')
const rounds = args.quick ? 1 : Number(args.rounds)
const rate = Number(args.rate)
const workload = workloads[args.workload]
if (!args.broker || !args.generator) fail('--broker and --generator are required')
if (!workload) fail(`--workload must be one of ${Object.keys(workloads).join(', ')}`)
if (names.some((name) => !CLIENTS[name])) fail(`--clients takes ${Object.keys(CLIENTS).join(', ')}`)
if (!(Number.isInteger(rounds) && rounds > 0)) fail('--rounds must be a positive integer')
if (workload.paced && !(rate > 0)) fail('--rate (records per second) is required for this workload')
if (!['classic', 'consumer'].includes(args.protocol)) fail('--protocol is classic or consumer')
if (!args.packages) fail('--packages is required: the directory the clients are installed in')
const packages = physicalDirectory(args.packages)
if (!packages) fail(`--packages is not an existing directory: ${args.packages}`)
const problem = packagesProblem(packages, names)
if (problem) fail(problem)

const shape = args.quick ? { ...workload, warmupSeconds: 3, measureSeconds: 10 } : workload

/**
 * @param {number} round
 * @returns {string[]} the order of the clients in this round
 */
const orderOf = (round) => {
  const shift = round % names.length
  const order = [...names.slice(shift), ...names.slice(0, shift)]
  return round % 2 === 1 ? order.reverse() : order
}

/**
 * @param {object} config
 * @returns {Promise<object>} `{ result }`, or `{ error }` when the run failed or took too long
 */
const runOne = (config) =>
  new Promise((resolve) => {
    const child = fork(path.join(__dirname, 'runOne.js'), [JSON.stringify(config)])
    const limit = (shape.warmupSeconds + shape.measureSeconds) * 1000 + OVERHEAD_MS
    const timer = setTimeout(() => child.kill('SIGKILL'), limit)
    child.once('message', resolve)
    child.once('exit', (code, signal) => {
      clearTimeout(timer)
      resolve({ error: `the process ended with ${signal ?? code}` })
    })
  })

const main = async () => {
  for (const name of names) {
    console.log(`${name}: ${CLIENTS[name].package} ${versionOf(packages, name)}`)
  }

  const { Kafka, logLevel } = loadFrom(packages)('@countly/kafkajs')
  const admin = new Kafka({
    clientId: settings.CLIENT_ID,
    brokers: [args.broker],
    logLevel: logLevel.NOTHING,
  }).admin()
  await admin.connect()

  for (let round = 0; round < rounds; round++) {
    for (const client of orderOf(round)) {
      const topic = `peer-benchmark-${client}-${round}-${Date.now()}`
      await admin.createTopics({
        waitForLeaders: true,
        topics: [
          {
            topic,
            numPartitions: PARTITIONS,
            replicationFactor: 1,
            configEntries: [
              { name: 'retention.bytes', value: String(shape.retentionBytes) },
              { name: 'retention.ms', value: '-1' },
              { name: 'segment.bytes', value: String(SEGMENT_BYTES) },
            ],
          },
        ],
      })
      const startedAt = new Date().toISOString()
      const answer = await runOne({
        client,
        packages,
        workload: shape,
        brokers: [args.broker],
        generator: args.generator,
        topic,
        groupId: topic,
        partitions: PARTITIONS,
        rate,
        protocol: args.protocol,
      })
      const run = {
        workload: args.workload,
        client,
        version: versionOf(packages, client),
        round,
        protocol: args.protocol,
        startedAt,
      }
      if (workload.paced) run.rate = rate
      fs.appendFileSync(args.out, resultLine(run, answer))

      const problems = answer.error ? [answer.error] : answer.result.problems
      if (problems.length > 0) process.exitCode = 1
      const figure = answer.error ? '' : `${Math.round(answer.result.recordsPerSecond)} records/s`
      console.log(`round ${round} ${client}: ${[figure, ...problems].filter(Boolean).join('; ')}`)
      await admin.deleteTopics({ topics: [topic] })
      await sleep(PAUSE_BETWEEN_RUNS_MS)
    }
  }
  await admin.disconnect()
}

main().catch((error) => {
  console.error(error)
  process.exit(1)
})
