const fs = require('node:fs')
const path = require('node:path')
const { createRequire } = require('node:module')

const load = createRequire(path.join(__dirname, 'package.json'))

/**
 * The clients a run can measure. `countly-control` is `countly` again: the difference between the
 * two is the noise of the setup. `package` is the directory below `node_modules`.
 */
const CLIENTS = {
  countly: { adapter: 'countly', package: '@countly/kafkajs' },
  'countly-control': { adapter: 'countly', package: '@countly/kafkajs' },
  'countly-previous': { adapter: 'countly', package: 'countly-kafkajs-previous' },
  'confluent-compatible-32': {
    adapter: 'confluentCompatible',
    package: '@confluentinc/kafka-javascript',
    batchSize: 32,
  },
  'confluent-compatible-1000': {
    adapter: 'confluentCompatible',
    package: '@confluentinc/kafka-javascript',
    batchSize: 1000,
  },
  'confluent-native': {
    adapter: 'confluentNative',
    package: '@confluentinc/kafka-javascript',
    batchSize: 1000,
  },
  platformatic: { adapter: 'platformatic', package: '@platformatic/kafka', batchSize: 1000 },
}

/**
 * @param {string} name a key of `CLIENTS`
 * @returns {string} the installed version of the client's package
 */
const versionOf = (name) => {
  const file = path.join(__dirname, 'node_modules', CLIENTS[name].package, 'package.json')
  return JSON.parse(fs.readFileSync(file, 'utf8')).version
}

/**
 * Starts one consumer that reads the topic from its first record and commits handled records only.
 * @param {string} name a key of `CLIENTS`
 * @param {object} options
 * @param {string[]} options.brokers
 * @param {string} options.topic
 * @param {string} options.groupId
 * @param {number} options.concurrency partitions handled at the same time
 * @param {'classic'|'consumer'} options.protocol the group protocol
 * @param {(type: string) => void} options.onEvent counts a join, a rebalance or an error
 * @param {(error: Error) => void} options.onFailure ends the run
 * @param {(partition: number, messages: object[]) => Promise<void>} handle one partition's records
 * @returns {Promise<{ stop: () => Promise<void> }>} `stop` commits what was handled and closes
 */
const startClient = (name, options, handle) => {
  const client = CLIENTS[name]
  const start = require(`./adapters/${client.adapter}`)
  return start({ ...options, load, package: client.package, batchSize: client.batchSize }, handle)
}

module.exports = { CLIENTS, load, versionOf, startClient }
