const fs = require('fs')
const path = require('path')
const { createHash } = require('crypto')
const yaml = require('js-yaml')

const root = path.join(__dirname, '..', '..', '..')
const groupStates = path.join('testHelpers', 'consumerGroupStates')

/**
 * @param {...string} parts path segments below the repository root
 * @returns {string} the file's text
 */
const read = (...parts) => fs.readFileSync(path.join(root, ...parts), 'utf8')

const gate = JSON.parse(read('scripts', 'ci', 'gate.json'))
const workflow = read('.github', 'workflows', 'gate.yml')

/**
 * @param {string} id a gate check id
 * @returns {object} that check
 * @throws {Error} when the manifest has no such check
 */
const check = (id) => {
  const found = gate.checks.find((entry) => entry.id === id)
  if (!found) throw new Error(`The gate manifest has no check ${id}`)
  return found
}

/**
 * @param {string} text file text
 * @returns {string[]} every distinct `kafka-storage-<version>-test*.jar` file name it carries
 */
const storageJars = (text) => [
  ...new Set(text.match(/kafka-storage-\d+\.\d+\.\d+-test(?:-fixtures)?\.jar/g) || []),
]

/** @returns {string} the digest the workflow pins for the tiered storage jar */
const tieredJarDigest = () => /^ {2}TIERED_JAR_SHA256: (\S+)$/m.exec(workflow)[1]

/** @returns {string} the broker release of every check that pins none */
const defaultBroker = () => /^ {2}DEFAULT_KAFKA_VERSION: (\S+)$/m.exec(workflow)[1]

const RUNNER = 'scripts/e2e/endpointOwnership.js'
const SHARE_TEST =
  'endpoint ownership (live) > a share consumer follows a port-only move of its coordinator broker'

const FOCUSED = [
  'e2e-api-identity',
  'e2e-txn-offset-commit-v6',
  'e2e-delete-groups-v3',
  'e2e-rack-aware-producer',
  'e2e-share',
]
const CONTROLS = FOCUSED.filter((id) => id !== 'e2e-share').map((id) => `${id}-kafka-4-3`)

describe('exit gate broker', () => {
  test('the Exit gate default broker is Kafka 4.4.0', () => {
    expect(/^ {2}DEFAULT_KAFKA_VERSION: (\S+)$/m.exec(workflow)[1]).toBe('4.4.0')
  })

  test('the focused checks run on the default broker and no -kafka-4-4 id remains', () => {
    for (const id of FOCUSED) expect(check(id).kafkaVersion).toBeUndefined()
    expect(gate.checks.map(({ id }) => id).filter((id) => id.endsWith('-kafka-4-4'))).toEqual([])
  })

  test('the four old-broker controls run on Kafka 4.3.2', () => {
    expect(CONTROLS).toHaveLength(4)
    for (const id of CONTROLS) expect(check(id).kafkaVersion).toBe('4.3.2')
  })

  test('the floor checks run on Kafka 4.0.2', () => {
    const floors = gate.checks.filter(({ id }) => id.startsWith('floor-'))
    expect(floors.length).toBeGreaterThan(0)
    for (const { kafkaVersion } of floors) expect(kafkaVersion).toBe('4.0.2')
  })

  test('only the floor checks, the old-broker controls and the listener-move runner pin a broker version', () => {
    const pins = Object.fromEntries(
      gate.checks
        .filter((entry) => entry.kafkaVersion)
        .map(({ id, kafkaVersion }) => [id, kafkaVersion])
    )
    expect(pins).toEqual({
      'floor-conditional': '4.0.2',
      'floor-core': '4.0.2',
      'floor-gssapi': '4.0.2',
      'floor-oauth': '4.0.2',
      'floor-tokens': '4.0.2',
      'e2e-api-identity-kafka-4-3': '4.3.2',
      'e2e-txn-offset-commit-v6-kafka-4-3': '4.3.2',
      'e2e-delete-groups-v3-kafka-4-3': '4.3.2',
      'e2e-rack-aware-producer-kafka-4-3': '4.3.2',
      'e2e-endpoint-ownership-kafka-4-0': '4.0.2',
      'e2e-endpoint-ownership-kafka-4-1': '4.1.2',
      'e2e-endpoint-ownership-kafka-4-2': '4.2.2',
      'e2e-endpoint-ownership-kafka-4-3': '4.3.2',
    })
  })

  test('The gate invokes the listener-move runner on every supported Kafka line and preserves share capability skips', () => {
    const lines = yaml.load(read('.github', 'workflows', 'weekly.yml')).jobs.integration.strategy
      .matrix.kafka
    const features = JSON.parse(read('scripts', 'protocol', 'brokerFeatures.json'))
    const runner = read(...RUNNER.split('/'))
    const runs = gate.checks.filter(
      ({ command, env }) => command?.includes(RUNNER) && Object.keys(env).length === 0
    )
    const byLine = new Map(runs.map((entry) => [entry.kafkaVersion ?? defaultBroker(), entry]))

    expect(runs).toHaveLength(lines.length)
    expect([...byLine.keys()].sort()).toEqual([...lines].sort())
    for (const [line, entry] of byLine) {
      const share = (features[line]?.['share.version'] ?? 0) >= 1
      const [names] = entry.nodeTest.liveNames
      const tests = names.filter((name) => name.includes(' > '))
      expect(entry).toMatchObject({
        kind: 'cluster',
        compose: 'docker-compose.endpoint-move.yml',
        jest: null,
        jestScript: null,
      })
      expect(entry.command).toContain(
        '--test-reporter=tap --test-reporter-destination="$NODE_TEST_REPORT"'
      )
      expect([
        line,
        entry.nodeTest.blocks,
        entry.nodeTest.skipped,
        names.includes(SHARE_TEST),
      ]).toEqual([line, 1, share ? 'none' : 'allowed', share])
      expect(entry.nodeTest.liveTests).toEqual([tests.length])
      for (const name of tests) expect(runner).toContain(`test('${name.split(' > ')[1]}'`)
    }
    expect(runner).toMatch(
      /instanceof KafkaJSShareGroupsNotSupportedError\)\) throw error[\s\S]*t\.skip\(/
    )
  })

  test('The gate runs the listener-move runner under transaction version 1 and with a GSSAPI lane on the default line, with the same live tests', () => {
    const variants = gate.checks.filter(
      ({ command, env }) => command?.includes(RUNNER) && Object.keys(env).length > 0
    )
    const defaultRun = check('e2e-endpoint-ownership')
    const compose = read('docker-compose.endpoint-move.yml')

    expect(variants.map(({ id }) => id).sort()).toEqual([
      'e2e-endpoint-ownership-gssapi',
      'e2e-endpoint-ownership-tv1',
    ])
    for (const entry of variants) {
      expect(entry.kafkaVersion).toBeUndefined()
      expect([entry.command, entry.compose, entry.nodeTest, entry.evidence]).toEqual([
        defaultRun.command,
        defaultRun.compose,
        defaultRun.nodeTest,
        defaultRun.evidence,
      ])
    }
    expect(check('e2e-endpoint-ownership-tv1')).toMatchObject({
      env: { ENDPOINT_OWNERSHIP_TRANSACTION_VERSION: '1' },
      needs: {},
    })
    // needs.kerberos turns SCRAM setup off and waits for kafka1 only; the runner needs both back.
    expect(check('e2e-endpoint-ownership-gssapi')).toMatchObject({
      env: {
        COMPOSE_PROFILES: 'gssapi',
        ENDPOINT_OWNERSHIP_GSSAPI: '1',
        SKIP_SCRAM: '0',
        WAIT_FOR_KAFKA_NODES: 'kafka1,kafka2,kafka3',
      },
      needs: { kerberos: true },
    })
    expect(compose).toContain("profiles: ['gssapi']")
    expect(compose).toContain(['OAUTHBEARER$', '{ENDPOINT_OWNERSHIP_GSSAPI:+,GSSAPI}'].join(''))
  })

  test('the tiered storage test-fixtures jar is the 4.4.0 jar in gate.yml and docker-compose.tiered.yml', () => {
    const jar = ['kafka-storage-4.4.0-test-fixtures.jar']
    expect(storageJars(workflow)).toEqual(jar)
    expect(storageJars(read('docker-compose.tiered.yml'))).toEqual(jar)
    expect(workflow).toContain('/kafka-storage/4.4.0/kafka-storage-4.4.0-test-fixtures.jar')
    expect(tieredJarDigest()).toMatch(/^[a-f0-9]{64}$/)
  })

  test('the admin tiered spec checks the jar and digest the gate pins', () => {
    const spec = read('src', 'admin', '__tests__', 'adminTieredLive.spec.js')
    expect(storageJars(spec)).toEqual(['kafka-storage-4.4.0-test-fixtures.jar'])
    expect(/const jarHash = '([a-f0-9]{64})'/.exec(spec)[1]).toBe(tieredJarDigest())
  })

  test('the consumer-group-state build knows Kafka 4.4.0', () => {
    const lines = /case "\$version" in ([^)]+)\)/.exec(read(groupStates, 'build.sh'))[1].split('|')
    expect(lines).toContain('4.4.0')
    const patch = fs.readFileSync(path.join(root, groupStates, '4.4.0.patch'))
    const entry = JSON.parse(read(groupStates, 'provenance.json'))['4.4.0']
    expect(entry.url).toContain('/apache/kafka/4.4.0/')
    expect(entry.sha256).toMatch(/^[a-f0-9]{64}$/)
    expect(entry.gatePatchSha256).toBe(createHash('sha256').update(patch).digest('hex'))
  })

  test('the consumer-group-state image and its state fixture default to Kafka 4.4.0', () => {
    expect(read(groupStates, 'Dockerfile')).toMatch(/^ARG KAFKA_VERSION=4\.4\.0$/m)
    expect(read(groupStates, 'compose.yml')).toMatch(
      /image: consumer-group-states:\$\{KAFKA_VERSION:-4\.4\.0\}/
    )
    const fixture = JSON.parse(
      read('src', 'consumer', '__tests__', 'fixtures', 'consumerProtocolStates.json')
    )
    expect(fixture['4.4.0']).toBeTruthy()
  })
})
