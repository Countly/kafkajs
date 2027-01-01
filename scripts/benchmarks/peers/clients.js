const fs = require('node:fs')
const path = require('node:path')
const { createRequire } = require('node:module')

const ROOT = fs.realpathSync(path.join(__dirname, '../../..'))
const COUNTLY = '@countly/kafkajs'

/**
 * The clients a run can measure. `countly-control` is `countly` again: the difference between the
 * two is the noise of the setup. `package` is the directory below `node_modules`.
 */
const CLIENTS = {
  countly: { adapter: 'countly', package: COUNTLY },
  'countly-control': { adapter: 'countly', package: COUNTLY },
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

const manifestOf = (packages, name) => path.join(packages, 'node_modules', name, 'package.json')

/**
 * @param {string} packages absolute path of the directory the clients are installed in
 * @returns {NodeJS.Require} `require` as a module in that directory sees it
 */
const loadFrom = (packages) => createRequire(path.join(packages, 'package.json'))

/**
 * @param {string} packages absolute path of the directory the clients are installed in
 * @param {string} name a key of `CLIENTS`
 * @returns {string} the installed version of the client's package
 */
const versionOf = (packages, name) =>
  JSON.parse(fs.readFileSync(manifestOf(packages, CLIENTS[name].package), 'utf8')).version

/**
 * @param {string} directory
 * @returns {string|null} its absolute path without symbolic links, or null when it is no directory
 */
const physicalDirectory = (directory) => {
  try {
    const physical = fs.realpathSync(directory)
    return fs.statSync(physical).isDirectory() ? physical : null
  } catch {
    return null
  }
}

/**
 * Checks the directory the clients are installed in. It must be outside the repository, where an
 * install would change the tracked manifests, and hold every package the run uses.
 * @param {string} packages the directory, from `physicalDirectory`
 * @param {string[]} names keys of `CLIENTS`
 * @returns {string|null} what is wrong and the commands that fix it, or null
 */
const packagesProblem = (packages, names) => {
  if (`${packages}${path.sep}`.startsWith(`${ROOT}${path.sep}`)) {
    return `--packages must be a directory outside the repository, not ${packages}`
  }
  // The runner itself uses `COUNTLY` to create topics and read committed offsets.
  const needed = new Set([COUNTLY, ...names.map((name) => CLIENTS[name].package)])
  const missing = [...needed].filter((name) => !fs.existsSync(manifestOf(packages, name)))
  if (missing.length === 0) return null

  const { version } = require('../../../package.json')
  const specs = {
    [COUNTLY]: `'${path.join(packages, `countly-kafkajs-${version}.tgz`)}'`,
    'countly-kafkajs-previous': 'countly-kafkajs-previous@npm:@countly/kafkajs@3.1.1',
  }
  const install = missing.map((name) => specs[name] ?? `${name}@latest`).join(' ')
  return [
    `Not installed in ${packages}: ${missing.join(', ')}`,
    'Prepare the directory as scripts/benchmarks/peers/README.md describes, then run:',
    ...(missing.includes(COUNTLY)
      ? [
          '(this packs the checkout of the runner; pack another source tree to measure that one)',
          `  npm pack '${ROOT}' --pack-destination '${packages}'`,
        ]
      : []),
    `  npm install --prefix '${packages}' --save-exact ${install}`,
  ].join('\n')
}

/**
 * Starts one consumer that reads the topic from its first record and commits handled records only.
 * @param {string} name a key of `CLIENTS`
 * @param {object} options
 * @param {string} options.packages absolute path of the directory the clients are installed in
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
  const load = loadFrom(options.packages)
  return start({ ...options, load, package: client.package, batchSize: client.batchSize }, handle)
}

module.exports = {
  CLIENTS,
  loadFrom,
  versionOf,
  physicalDirectory,
  packagesProblem,
  startClient,
}
