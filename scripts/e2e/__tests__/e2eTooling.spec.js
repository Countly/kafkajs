const { spawnSync } = require('child_process')
const fs = require('fs')
const os = require('os')
const path = require('path')
const { evidencePath, writeEvidence, useEvidenceRun } = require('testHelpers')
const { STAMP_FIELDS } = require('../../../testHelpers/e2eEvidence')
const { decode } = require('../../../src/protocol/requests/apiVersions/v4/response')
const { readSpec } = require('../../compat/parse')
const leaderElection = require('../../../testHelpers/leaderElection')
const {
  BROKER_VERSION_ARGV,
  parseBrokerVersion,
  readBrokerVersion,
} = require('../../../testHelpers/brokerVersion')
const { transactionVersionOf } = require('../transactionVersionProbe')
const { errorCodeOf } = require('../idempotentAuthzProbe')
const {
  PROBED_APIS,
  versionsOf,
  allVersionsOf,
  apiNames,
  rangeOf,
  SHARE_VERSION,
  featuresOf,
  recordRanges,
  assertSameVersion,
  main,
} = require('../apiVersionsProbe')

describe('E2E tooling', () => {
  describe('evidence files', () => {
    const name = `e2e-tooling-spec-${process.pid}`
    // Supplied here, so the unit lane needs no Docker, no Git and no environment.
    const run = {
      brokerVersion: '4.3.1',
      node: 'v26.7.0',
      tree: '0123456789abcdef0123456789abcdef01234567',
      lane: 'docker',
    }
    const stamps = { ...run, wireVersions: {}, config: {} }

    beforeEach(() => useEvidenceRun(run))

    afterEach(() => {
      useEvidenceRun()
      fs.rmSync(evidencePath(name), { force: true })
    })

    test('appends one JSON line per record under .tmp/e2e', () => {
      writeEvidence(name, { arm: 'tv2', overlap: 5 })
      writeEvidence(name, { arm: 'tv1', overlap: 2 })

      const lines = fs
        .readFileSync(evidencePath(name), 'utf8')
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line))

      expect(lines).toEqual([
        { at: expect.any(String), arm: 'tv2', overlap: 5, ...stamps },
        { at: expect.any(String), arm: 'tv1', overlap: 2, ...stamps },
      ])
      expect(evidencePath(name)).toMatch(/\/\.tmp\/e2e\/e2e-tooling-spec-\d+\.jsonl$/)
    })

    test('stamps every line with each mandatory field, the run’s identity winning over the record’s', () => {
      writeEvidence(name, { arm: 'tv2', tree: 'forged', lane: 'fake' })

      const [line] = fs
        .readFileSync(evidencePath(name), 'utf8')
        .trim()
        .split('\n')
        .map((row) => JSON.parse(row))

      expect(Object.keys(line)).toEqual(expect.arrayContaining(STAMP_FIELDS))
      expect(line).toMatchObject({ arm: 'tv2', ...stamps })
    })

    test.each([
      ['brokerVersion', ''],
      ['node', undefined],
      ['tree', ''],
      ['lane', 'chaos'],
    ])('refuses a run whose %s is %p, so no line is stamped with a guess', (field, value) => {
      expect(() => useEvidenceRun({ ...run, [field]: value })).toThrow(`no valid ${field}`)
    })

    test.each(['../escape', 'Upper', '', 'a/b'])(
      'rejects %p as a name: it names a file, never a path',
      (bad) => {
        expect(() => evidencePath(bad)).toThrow('Evidence name must be lower-case kebab-case')
      }
    )
  })

  describe('transaction-version probe', () => {
    test('reads the finalized level and epoch off an ApiVersions response', () => {
      expect(
        transactionVersionOf({
          finalizedFeaturesEpoch: '12',
          finalizedFeatures: [
            { name: 'metadata.version', maxVersionLevel: 27, minVersionLevel: 27 },
            { name: 'transaction.version', maxVersionLevel: 1, minVersionLevel: 1 },
          ],
        })
      ).toEqual({ finalizedFeaturesEpoch: 12, maxVersionLevel: 1 })
    })

    test.each([
      [
        '4.3.1',
        require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka431.json'),
        148,
      ],
      [
        '4.1.2',
        require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka412.json'),
        142,
      ],
    ])(
      'reads level 2 and the epoch off a response captured from a Kafka %s broker',
      async (_version, fixture, epoch) => {
        const response = await decode(Buffer.from(fixture))

        expect(transactionVersionOf(response)).toEqual({
          finalizedFeaturesEpoch: epoch,
          maxVersionLevel: 2,
        })
      }
    )

    test('reports no level for an absent feature, and the -1 of a broker that sent no features', () => {
      expect(transactionVersionOf({ finalizedFeaturesEpoch: '-1', finalizedFeatures: [] })).toEqual(
        {
          finalizedFeaturesEpoch: -1,
          maxVersionLevel: null,
        }
      )
    })
  })

  describe('idempotent-authz probe', () => {
    test('reads the first numeric code down the cause chain', () => {
      const protocolError = Object.assign(new Error('denied'), { code: 31 })
      const wrapped = new Error('gave up', {
        cause: new Error('wrapper', { cause: protocolError }),
      })

      expect(errorCodeOf(wrapped)).toEqual(31)
    })

    test('answers null for an error carrying no code, and stops on a cycle', () => {
      const looping = new Error('loop')
      looping.cause = looping

      expect(errorCodeOf(new Error('plain'))).toBeNull()
      expect(errorCodeOf(looping)).toBeNull()
    })
  })

  describe('api-versions probe', () => {
    const SNAPSHOT = path.join(__dirname, '..', '..', 'compat', 'messages', '4.3.1')
    const ON_4_3 = {
      Metadata: [0, 13],
      OffsetCommit: [2, 10],
      OffsetFetch: [1, 10],
      JoinGroup: [0, 9],
      SyncGroup: [0, 5],
      Heartbeat: [0, 4],
      LeaveGroup: [0, 5],
      CreateTopics: [2, 7],
      DeleteTopics: [1, 6],
      CreatePartitions: [0, 3],
      DeleteRecords: [0, 2],
      DeleteGroups: [0, 2],
      DescribeAcls: [1, 3],
      CreateAcls: [1, 3],
      DeleteAcls: [1, 3],
      DescribeConfigs: [1, 4],
      AlterConfigs: [0, 2],
      IncrementalAlterConfigs: [0, 1],
      DescribeTopicPartitions: [0, 0],
    }
    // A 4.1 broker hides the unstable OffsetCommit and OffsetFetch v10 from ApiVersions.
    const ON_4_1 = { ...ON_4_3, OffsetCommit: [2, 9], OffsetFetch: [1, 9] }

    test.each([
      [
        '4.3.1',
        require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka431.json'),
        ON_4_3,
      ],
      [
        '4.1.2',
        require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka412.json'),
        ON_4_1,
      ],
    ])(
      'reads the probed ranges off a response captured from a Kafka %s broker',
      async (_v, fixture, expected) => {
        const { apiVersions } = await decode(Buffer.from(fixture))

        expect(versionsOf(apiVersions)).toEqual(expected)
      }
    )

    test('lists the nineteen probed APIs in the order the line prints them', () => {
      expect(Object.keys(versionsOf([]))).toEqual([
        'Metadata',
        'OffsetCommit',
        'OffsetFetch',
        'JoinGroup',
        'SyncGroup',
        'Heartbeat',
        'LeaveGroup',
        'CreateTopics',
        'DeleteTopics',
        'CreatePartitions',
        'DeleteRecords',
        'DeleteGroups',
        'DescribeAcls',
        'CreateAcls',
        'DeleteAcls',
        'DescribeConfigs',
        'AlterConfigs',
        'IncrementalAlterConfigs',
        'DescribeTopicPartitions',
      ])
    })

    test('reports null for an API the broker does not list', () => {
      const versions = versionsOf([{ apiKey: 3, minVersion: 0, maxVersion: 13 }])

      expect(versions.Metadata).toEqual([0, 13])
      expect(versions.DescribeTopicPartitions).toBeNull()
      expect(Object.values(versions).filter((range) => range === null)).toHaveLength(18)
    })

    test.each(Object.entries(PROBED_APIS))(
      '%s is key %i in the committed Kafka 4.3.1 message definition, whose newest version is what a 4.3.1 broker offers',
      (name, apiKey) => {
        const spec = readSpec(path.join(SNAPSHOT, `${name}Request.json`))

        expect(spec.apiKey).toEqual(apiKey)
        expect(spec.validVersions.max).toEqual(ON_4_3[name][1])
      }
    )
  })

  describe('api-versions probe, the full table', () => {
    const CAPTURES = {
      '4.3.1': require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka431.json'),
      '4.1.2': require('../../../src/protocol/requests/apiVersions/fixtures/v4_response_kafka412.json'),
    }
    const RANGES = path.join(__dirname, '..', '..', 'protocol', 'brokerRanges.json')
    const decoded = async (version) => (await decode(Buffer.from(CAPTURES[version]))).apiVersions

    test('lists every API a broker offers, by the name the client gives it, in key order', async () => {
      const all = allVersionsOf(await decoded('4.3.1'))

      expect(Object.keys(all)).toHaveLength(75)
      expect(Object.keys(all).slice(0, 5)).toEqual([
        'Produce',
        'Fetch',
        'ListOffsets',
        'Metadata',
        'OffsetCommit',
      ])
      expect(all).toMatchObject({
        Metadata: [0, 13],
        GroupCoordinator: [0, 6],
        ConsumerGroupHeartbeat: [0, 1],
        DescribeTopicPartitions: [0, 0],
      })
    })

    test('orders the APIs by key whatever order the broker sent them in', () => {
      const all = allVersionsOf([
        { apiKey: 3, minVersion: 0, maxVersion: 13 },
        { apiKey: 0, minVersion: 0, maxVersion: 13 },
        { apiKey: 18, minVersion: 0, maxVersion: 4 },
      ])

      expect(Object.keys(all)).toEqual(['Produce', 'Metadata', 'ApiVersions'])
    })

    test('names a key the name table lacks ApiKey<n>', async () => {
      const all = allVersionsOf(await decoded('4.3.1'), new Map())

      expect(Object.keys(all)).toHaveLength(75)
      expect(all.ApiKey3).toEqual([0, 13])
      expect(all.Metadata).toBeUndefined()
      expect(allVersionsOf([{ apiKey: 9999, minVersion: 1, maxVersion: 2 }])).toEqual({
        ApiKey9999: [1, 2],
      })
    })

    test('the name table prefers the client name to the definition name and has none for an unknown key', () => {
      const names = apiNames()

      expect(names.get(10)).toBe('GroupCoordinator')
      expect(names.get(75)).toBe('DescribeTopicPartitions')
      expect(names.get(9999)).toBeUndefined()
    })

    describe('rangeOf', () => {
      test('reads a range by the name the client gives the key', () => {
        expect(rangeOf({ Metadata: [0, 13] }, 3)).toEqual([0, 13])
      })

      test.each([
        ['has no name for the key', new Map()],
        ['names the key after the entry was recorded', new Map([[47, 'OffsetDelete']])],
      ])('reads a range recorded as ApiKey<n> when the table %s', (_why, names) => {
        expect(rangeOf({ ApiKey47: [0, 0] }, 47, names)).toEqual([0, 0])
      })

      test('prefers the name when the entry was recorded with it', () => {
        const names = new Map([[47, 'OffsetDelete']])

        expect(rangeOf({ OffsetDelete: [0, 1], ApiKey47: [0, 0] }, 47, names)).toEqual([0, 1])
      })

      test('gives undefined for a key the entry holds under neither name', () => {
        expect(rangeOf({ Metadata: [0, 13] }, 9999)).toBeUndefined()
      })
    })

    test('a 4.1 broker offers fewer APIs and hides the unstable OffsetCommit v10', async () => {
      const all = allVersionsOf(await decoded('4.1.2'))

      expect(Object.keys(all)).toHaveLength(73)
      expect(all.OffsetCommit).toEqual([2, 9])
    })

    describe('assertSameVersion', () => {
      test.each([
        ['4.3.1', '4.3.1'],
        ['4.0.2', undefined],
        ['4.1.2', ''],
      ])('accepts a broker reporting %s when %p was asked for', (reported, requested) => {
        expect(() => assertSameVersion(reported, requested)).not.toThrow()
      })

      test('refuses a broker that is not the version the lane asked for, naming both', () => {
        expect(() => assertSameVersion('4.1.2', '4.3.1')).toThrow(
          'The broker reports 4.1.2 but KAFKA_VERSION=4.3.1: stopping'
        )
      })
    })

    describe('recordRanges', () => {
      let directory

      beforeEach(() => {
        directory = fs.mkdtempSync(path.join(os.tmpdir(), 'broker-ranges-spec-'))
      })

      afterEach(() => fs.rmSync(directory, { recursive: true, force: true }))

      const read = (file) => JSON.parse(fs.readFileSync(file, 'utf8'))

      test('creates the table, adds a version without touching the others and orders them', () => {
        const file = path.join(directory, 'ranges.json')

        recordRanges(file, '4.3.1', { Metadata: [0, 13] })
        recordRanges(file, '4.0.2', { Metadata: [0, 12] })
        recordRanges(file, '4.10.0', { Metadata: [0, 14] })

        expect(Object.keys(read(file))).toEqual(['4.0.2', '4.3.1', '4.10.0'])
        expect(read(file)['4.3.1']).toEqual({ Metadata: [0, 13] })
        expect(fs.readFileSync(file, 'utf8').endsWith('}\n')).toBe(true)
      })

      test('replaces the entry of a version it already holds', () => {
        const file = path.join(directory, 'ranges.json')
        recordRanges(file, '4.3.1', { Metadata: [0, 13], Fetch: [4, 11] })
        recordRanges(file, '4.1.2', { Metadata: [0, 12] })

        recordRanges(file, '4.3.1', { Metadata: [1, 13] })

        expect(read(file)).toEqual({
          '4.1.2': { Metadata: [0, 12] },
          '4.3.1': { Metadata: [1, 13] },
        })
      })

      test.each(['4.3', 'latest', '4.3.1-rc1', ''])('refuses %p as a version', (version) => {
        expect(() => recordRanges(path.join(directory, 'ranges.json'), version, {})).toThrow(
          'A broker version is major.minor.patch'
        )
      })
    })

    describe('main', () => {
      const asked = process.env.KAFKA_VERSION
      let directory
      let file
      let io

      beforeEach(() => {
        delete process.env.KAFKA_VERSION
        directory = fs.mkdtempSync(path.join(os.tmpdir(), 'broker-ranges-spec-'))
        file = path.join(directory, 'ranges.json')
        io = {
          readApiVersions: jest.fn(async () => ({ apiVersions: await decoded('4.1.2') })),
          readBrokerVersion: jest.fn(() => '4.0.2'),
          writeEvidence: jest.fn(),
        }
        jest.spyOn(console, 'log').mockImplementation(() => {})
      })

      afterEach(() => {
        jest.restoreAllMocks()
        fs.rmSync(directory, { recursive: true, force: true })
        if (asked === undefined) {
          delete process.env.KAFKA_VERSION
        } else {
          process.env.KAFKA_VERSION = asked
        }
      })

      const printed = () => JSON.parse(console.log.mock.calls[0][0])

      const lineOf = (apiVersions) => ({
        event: 'api-versions',
        kafkaVersion: '4.0.2',
        versions: allVersionsOf(apiVersions),
      })

      test('stops on a broker that is not the version asked for, before it writes anything', async () => {
        process.env.KAFKA_VERSION = '4.3.1'
        io.readBrokerVersion.mockReturnValue('4.1.2')
        fs.writeFileSync(file, '{"4.0.2":{"Metadata":[0,12]}}\n')

        await expect(main([`--record=${file}`], io)).rejects.toThrow(
          'The broker reports 4.1.2 but KAFKA_VERSION=4.3.1: stopping'
        )

        expect(fs.readFileSync(file, 'utf8')).toBe('{"4.0.2":{"Metadata":[0,12]}}\n')
        expect(io.writeEvidence).not.toHaveBeenCalled()
        expect(console.log).not.toHaveBeenCalled()
      })

      test('--all lists every API under the version the broker reports and records nothing', async () => {
        const { apiVersions } = await io.readApiVersions()

        await main(['--all'], io)

        expect(printed()).toEqual(lineOf(apiVersions))
        expect(io.writeEvidence).toHaveBeenCalledWith('api-versions-probe', lineOf(apiVersions))
        expect(fs.readdirSync(directory)).toEqual([])
      })

      test('--record writes that full table under the version the broker reports', async () => {
        const { apiVersions } = await io.readApiVersions()

        await main([`--record=${file}`], io)

        expect(printed()).toEqual(lineOf(apiVersions))
        expect(io.writeEvidence).toHaveBeenCalledWith('api-versions-probe', lineOf(apiVersions))
        expect(JSON.parse(fs.readFileSync(file, 'utf8'))).toEqual({
          '4.0.2': allVersionsOf(apiVersions),
        })
      })

      test.each([
        ['4.1.2', '4.1.2'],
        [undefined, '4.4.0'],
      ])(
        'lists the probed APIs under KAFKA_VERSION=%p, as %p, without asking the broker',
        async (requested, kafkaVersion) => {
          if (requested) {
            process.env.KAFKA_VERSION = requested
          }
          const { apiVersions } = await io.readApiVersions()

          await main([], io)

          expect(printed()).toEqual({
            event: 'api-versions',
            kafkaVersion,
            versions: versionsOf(apiVersions),
          })
          expect(io.readBrokerVersion).not.toHaveBeenCalled()
          expect(io.writeEvidence).toHaveBeenCalledTimes(1)
          expect(fs.readdirSync(directory)).toEqual([])
        }
      )

      test.each([['--record='], ['--record']])(
        'refuses %p, which names no file, before it reads or writes anything',
        async (flag) => {
          await expect(main([flag, file], io)).rejects.toThrow('Usage: node')

          expect(io.readApiVersions).not.toHaveBeenCalled()
          expect(io.writeEvidence).not.toHaveBeenCalled()
          expect(fs.readdirSync(directory)).toEqual([])
        }
      )

      test.each([['--record='], ['--record']])(
        'exits 1 with the usage on the command line for %p',
        (flag) => {
          const probe = path.join(__dirname, '..', 'apiVersionsProbe.js')

          const run = spawnSync(process.execPath, [probe, flag, file], { encoding: 'utf8' })

          expect(run.status).toBe(1)
          expect(run.stderr).toContain('Usage: node scripts/e2e/apiVersionsProbe.js')
          expect(run.stdout).toBe('')
          expect(fs.readdirSync(directory)).toEqual([])
        }
      )

      describe('--record-features', () => {
        const features = () => path.join(directory, 'features.json')
        const answerOf = async (version) => decode(Buffer.from(CAPTURES[version]))

        test('records the finalized share.version under the version the broker reports, after the API line', async () => {
          const answer = await answerOf('4.3.1')
          io.readApiVersions.mockResolvedValue(answer)
          io.readBrokerVersion.mockReturnValue('4.3.1')
          fs.writeFileSync(features(), '{\n  "4.0.2": {}\n}\n')
          const featureLine = {
            event: 'finalized-features',
            kafkaVersion: '4.3.1',
            features: { 'share.version': 1 },
          }

          await main([`--record-features=${features()}`], io)

          expect(console.log.mock.calls.map(([text]) => JSON.parse(text).event)).toEqual([
            'api-versions',
            'finalized-features',
          ])
          expect(io.readBrokerVersion).toHaveBeenCalledTimes(1)
          expect(JSON.parse(console.log.mock.calls[1][0])).toEqual(featureLine)
          expect(io.writeEvidence.mock.calls).toEqual([
            [
              'api-versions-probe',
              {
                event: 'api-versions',
                kafkaVersion: '4.3.1',
                versions: allVersionsOf(answer.apiVersions),
              },
            ],
            ['api-versions-probe', featureLine],
          ])
          expect(fs.readFileSync(features(), 'utf8')).toBe(
            '{\n  "4.0.2": {},\n  "4.3.1": {\n    "share.version": 1\n  }\n}\n'
          )
          expect(fs.readdirSync(directory)).toEqual(['features.json'])
        })

        test('writes both tables from one answer when --record comes too', async () => {
          const answer = await answerOf('4.1.2')
          io.readApiVersions.mockResolvedValue(answer)
          io.readBrokerVersion.mockReturnValue('4.1.2')

          await main([`--record=${file}`, `--record-features=${features()}`], io)

          expect(io.readApiVersions).toHaveBeenCalledTimes(1)
          expect(JSON.parse(fs.readFileSync(file, 'utf8'))).toEqual({
            '4.1.2': allVersionsOf(answer.apiVersions),
          })
          expect(JSON.parse(fs.readFileSync(features(), 'utf8'))).toEqual({
            '4.1.2': { 'share.version': 0 },
          })
        })

        test.each([['--record-features='], ['--record-features']])(
          'refuses %p, which names no file, before it reads or writes anything',
          async (flag) => {
            await expect(main([flag], io)).rejects.toThrow('Usage: node')

            expect(io.readApiVersions).not.toHaveBeenCalled()
            expect(io.writeEvidence).not.toHaveBeenCalled()
            expect(fs.readdirSync(directory)).toEqual([])
          }
        )

        test('stops before it writes anything on an answer that carries no finalized features', async () => {
          await expect(
            main([`--record=${file}`, `--record-features=${features()}`], io)
          ).rejects.toThrow('The broker sent no finalized features (epoch -1): nothing to record')

          expect(io.writeEvidence).not.toHaveBeenCalled()
          expect(console.log).not.toHaveBeenCalled()
          expect(fs.readdirSync(directory)).toEqual([])
        })
      })
    })

    describe('scripts/protocol/brokerRanges.json', () => {
      const table = () => JSON.parse(fs.readFileSync(RANGES, 'utf8'))

      test('every entry is a Kafka version holding [min, max] pairs of non-negative integers', () => {
        for (const [version, versions] of Object.entries(table())) {
          expect(version).toMatch(/^\d+\.\d+\.\d+$/)
          expect(Object.keys(versions).length).toBeGreaterThan(40)
          for (const range of Object.values(versions)) {
            expect(range).toHaveLength(2)
            expect(range.every((n) => Number.isInteger(n) && n >= 0)).toBe(true)
            expect(range[0]).toBeLessThanOrEqual(range[1])
          }
        }
      })

      test.each(['4.3.1', '4.1.2'])(
        'the %s entry is what the capture of that broker offers',
        async (version) => {
          const entry = table()[version]
          const captured = await decoded(version)

          expect(Object.keys(entry)).toHaveLength(captured.length)
          for (const { apiKey, minVersion, maxVersion } of captured) {
            expect(rangeOf(entry, apiKey)).toEqual([minVersion, maxVersion])
          }
        }
      )

      test('holds the floor image, the three lines the suite runs on and the 4.3.2 and 4.4.0 captures', () => {
        const versions = Object.keys(table())

        expect(versions).toHaveLength(6)
        expect(versions).toEqual(
          expect.arrayContaining(['4.1.2', '4.2.2', '4.3.1', '4.3.2', '4.4.0'])
        )
        expect(versions.filter((version) => /^4\.0\.\d+$/.test(version))).toHaveLength(1)
      })
    })

    describe('finalized features', () => {
      const supported = [{ name: 'share.version', minVersion: 0, maxVersion: 1 }]

      test.each([
        ['4.3.1', { 'share.version': 1 }],
        ['4.1.2', { 'share.version': 0 }],
      ])(
        'reads the share.version of a Kafka %s broker off its capture',
        async (version, expected) => {
          expect(featuresOf(await decode(Buffer.from(CAPTURES[version])))).toEqual(expected)
        }
      )

      test.each([
        [
          'the finalized maximum level',
          {
            supportedFeatures: supported,
            finalizedFeatures: [{ name: 'share.version', minVersionLevel: 0, maxVersionLevel: 1 }],
            finalizedFeaturesEpoch: '45',
          },
          { 'share.version': 1 },
        ],
        [
          'the finalized level 2 of a synthetic answer that supports 0 to 2',
          {
            supportedFeatures: [{ name: 'share.version', minVersion: 0, maxVersion: 2 }],
            finalizedFeatures: [{ name: 'share.version', minVersionLevel: 0, maxVersionLevel: 2 }],
            finalizedFeaturesEpoch: '120',
          },
          { 'share.version': 2 },
        ],
        [
          '0 for a feature supported but not finalized',
          { supportedFeatures: supported, finalizedFeatures: [], finalizedFeaturesEpoch: '359' },
          { 'share.version': 0 },
        ],
        [
          '0 for a feature supported but not finalized, at epoch 0',
          { supportedFeatures: supported, finalizedFeatures: [], finalizedFeaturesEpoch: '0' },
          { 'share.version': 0 },
        ],
        [
          'no key for a broker without the feature',
          {
            supportedFeatures: [{ name: 'group.version', minVersion: 0, maxVersion: 1 }],
            finalizedFeatures: [{ name: 'group.version', minVersionLevel: 1, maxVersionLevel: 1 }],
            finalizedFeaturesEpoch: '25',
          },
          {},
        ],
        [
          'a finalized level even when the broker lists no support for it',
          {
            supportedFeatures: [],
            finalizedFeatures: [{ name: 'share.version', minVersionLevel: 2, maxVersionLevel: 2 }],
            finalizedFeaturesEpoch: '7',
          },
          { 'share.version': 2 },
        ],
      ])('records %s', (_what, answer, expected) => {
        expect(featuresOf(answer)).toEqual(expected)
      })

      test.each([['-1'], [undefined]])(
        'refuses an answer whose finalized-features epoch is %p',
        (finalizedFeaturesEpoch) => {
          expect(() =>
            featuresOf({
              supportedFeatures: supported,
              finalizedFeatures: [],
              finalizedFeaturesEpoch,
            })
          ).toThrow('The broker sent no finalized features (epoch -1): nothing to record')
        }
      )
    })

    describe('scripts/protocol/brokerFeatures.json', () => {
      const FEATURES = path.join(__dirname, '..', '..', 'protocol', 'brokerFeatures.json')
      const features = () => JSON.parse(fs.readFileSync(FEATURES, 'utf8'))
      const ranges = () => JSON.parse(fs.readFileSync(RANGES, 'utf8'))
      const SHARE_API_KEYS = [76, 77, 78, 79, 90, 91, 92]

      const { readBrokerCapture } = require('../../../testHelpers/brokerCapture')

      test.each(Object.entries(features()))(
        '%s records the share.version its capture showed',
        (line, entry) => {
          expect(line).toMatch(/^\d+\.\d+\.\d+$/)
          expect(entry).toEqual(expect.any(Object))
          expect(Array.isArray(entry)).toBe(false)
          expect(Object.keys(entry).filter((name) => name !== SHARE_VERSION)).toEqual([])
          if (Object.hasOwn(entry, SHARE_VERSION)) {
            expect(Number.isInteger(entry[SHARE_VERSION])).toBe(true)
            expect(entry[SHARE_VERSION]).toBeGreaterThanOrEqual(0)
          }

          const { features: evidence } = readBrokerCapture(line)
          const expected = {}
          for (const feature of evidence.finalizedFeatures) {
            if (feature.name === SHARE_VERSION) expected[SHARE_VERSION] = feature.maxVersionLevel
          }
          if (
            !Object.hasOwn(expected, SHARE_VERSION) &&
            evidence.supportedFeatures.some((feature) => feature.name === SHARE_VERSION)
          ) {
            expected[SHARE_VERSION] = 0
          }
          expect(entry).toEqual(expected)
        }
      )

      test('covers the lines of brokerRanges.json, in the layout the recorder writes', () => {
        expect(Object.keys(features())).toEqual(Object.keys(ranges()))
        expect(fs.readFileSync(FEATURES, 'utf8')).toBe(`${JSON.stringify(features(), null, 2)}\n`)
      })

      test.each(Object.keys(features()))(
        'the %s line records share.version exactly when it offers the seven share APIs',
        (line) => {
          const offered = SHARE_API_KEYS.filter((apiKey) => rangeOf(ranges()[line] ?? {}, apiKey))

          expect([0, SHARE_API_KEYS.length]).toContain(offered.length)
          expect(SHARE_VERSION in features()[line]).toBe(offered.length === SHARE_API_KEYS.length)
        }
      )

      test.each(['4.3.1', '4.1.2'])(
        'the %s entry is what the probe reads off the capture of that broker',
        async (version) => {
          const answer = await decode(Buffer.from(CAPTURES[version]))

          expect(features()[version]).toEqual(featuresOf(answer))
        }
      )
    })
  })

  describe('share compose variants', () => {
    const ROOT = path.join(__dirname, '..', '..', '..')
    const VARIANTS = ['docker-compose.share.yml', 'docker-compose.share-limit.yml']
    const read = (file) => fs.readFileSync(path.join(ROOT, file), 'utf8')
    const DEAD_LETTER_QUEUE = /KAFKA_ERRORS_DEADLETTERQUEUE_|errors\.deadletterqueue\./i
    const ANCHOR = "    KAFKA_CONNECTIONS_MAX_REAUTH_MS: '15000'\n"

    /**
     * The lines of a compose or property file that set something: every line but a full-line comment.
     * @param {string} text
     * @returns {string[]}
     */
    const settingsOf = (text) => text.split('\n').filter((line) => /^\s*[^\s#]/.test(line))

    /**
     * The settings that configure a dead-letter queue, whether written as a broker environment key
     * (`KAFKA_ERRORS_DEADLETTERQUEUE_*`) or as a property or JVM option (`errors.deadletterqueue.*`).
     * @param {string} text
     * @returns {string[]}
     */
    const deadLetterSettings = (text) =>
      settingsOf(text).filter((line) => DEAD_LETTER_QUEUE.test(line))

    /**
     * Every file a variant takes broker settings from: itself, the base file it extends and the
     * broker config files it mounts.
     * @param {string} name the variant
     * @returns {string[]} repository-relative paths
     */
    const sourcesOf = (name) => {
      const mounted = [...read(name).matchAll(/^\s+- \.\/(testHelpers\/kafka\/[^:\s]+):/gm)]
      return [name, 'docker-compose.yml', ...mounted.map(([, file]) => file)]
    }

    test.each(VARIANTS)('%s and the configuration it inherits set no dead-letter queue', (name) => {
      const sources = sourcesOf(name)

      expect(sources).toEqual([
        name,
        'docker-compose.yml',
        'testHelpers/kafka/dns.security',
        'testHelpers/kafka/server-jaas.conf',
      ])
      expect(
        sources.flatMap((file) =>
          deadLetterSettings(read(file)).map((line) => `${file}: ${line.trim()}`)
        )
      ).toEqual([])
    })

    test.each([
      ['an environment key', "    KAFKA_ERRORS_DEADLETTERQUEUE_TOPIC_NAME: 'dlq'"],
      ['a property', 'errors.deadletterqueue.topic.name=dlq'],
      ['a JVM option', "    KAFKA_OPTS: '-Derrors.deadletterqueue.copy.record.enable=true'"],
    ])('flags %s as a dead-letter-queue setting', (_form, line) => {
      expect(deadLetterSettings(`services:\n${line}\n`)).toEqual([line])
    })

    test('does not flag a comment that names a dead-letter-queue setting', () => {
      expect(deadLetterSettings('# errors.deadletterqueue.topic.name is never set\n')).toEqual([])
    })

    test.each(VARIANTS)(
      'flags a dead-letter-queue key added to the environment every broker of %s shares',
      (name) => {
        const added = "    KAFKA_ERRORS_DEADLETTERQUEUE_TOPIC_NAME: 'dlq'"
        const text = read(name)

        expect(text.split(ANCHOR)).toHaveLength(2)
        expect(deadLetterSettings(text.replace(ANCHOR, `${ANCHOR}${added}\n`))).toEqual([added])
      }
    )
  })

  describe('the broker version command', () => {
    afterEach(() => jest.restoreAllMocks())

    test.each([
      ['4.0.2\n', '4.0.2'],
      ['4.3.1 (Commit:abcdef0123456789)\n', '4.3.1'],
      ['\n  4.1.2  \nCommit Id: 9.9.9\n', '4.1.2'],
      [Buffer.from('4.2.2\n'), '4.2.2'],
    ])('reads the version from %p', (output, version) => {
      expect(parseBrokerVersion(output)).toBe(version)
    })

    test.each([
      '',
      '\n',
      'usage: kafka-broker-api-versions\n',
      '4.3\n',
      'WARNING\n4.3.1\n',
      '4.3.1-SNAPSHOT\n',
      '4.0.2.1\n',
      'log4j:WARN No appenders (1.2.17)\n4.0.2\n',
    ])('refuses %p: the first non-empty line does not start with major.minor.patch', (output) => {
      expect(() => parseBrokerVersion(output)).toThrow('Cannot read a broker version')
    })

    test('runs its argv in kafka1, on a copy, and returns what the tool prints', () => {
      const exec = jest
        .spyOn(leaderElection, 'execInKafka1')
        .mockReturnValue(Buffer.from('4.0.2\n'))

      expect(readBrokerVersion()).toBe('4.0.2')

      expect(exec).toHaveBeenCalledTimes(1)
      expect(exec.mock.calls[0][0]).toEqual([
        '/opt/kafka/bin/kafka-broker-api-versions.sh',
        '--version',
      ])
      expect(exec.mock.calls[0][0]).not.toBe(BROKER_VERSION_ARGV)
      expect(Object.isFrozen(BROKER_VERSION_ARGV)).toBe(true)
    })

    test('lets the failure of the container call through', () => {
      jest.spyOn(leaderElection, 'execInKafka1').mockImplementation(() => {
        throw new Error('no such service: kafka1')
      })

      expect(() => readBrokerVersion()).toThrow('no such service: kafka1')
    })
  })

  describe('Java member launcher', () => {
    let directory
    let cache
    let bin
    const launcher = path.join(__dirname, '..', 'javaConsumer', 'run.sh')

    beforeEach(() => {
      directory = fs.mkdtempSync(path.join(os.tmpdir(), 'java-launcher-'))
      cache = path.join(directory, 'cache')
      bin = path.join(directory, 'bin')
      fs.mkdirSync(cache)
      fs.mkdirSync(bin)
      for (const name of ['kafka-clients-4.3.1.jar', 'slf4j-api-1.7.36.jar']) {
        fs.writeFileSync(path.join(cache, name), '')
      }
      const tool = `#!/usr/bin/env node
const fs = require('fs')
const path = require('path')
const command = path.basename(process.argv[1])
const args = process.argv.slice(2)
fs.appendFileSync(process.env.JAVA_TOOL_LOG, JSON.stringify({ command, args }) + '\\n')
if (command === 'curl') process.exit(91)
if (command === 'java' && process.env.JAVA_TOOL_FAILURE) {
  process.stderr.write('NoClassDefFoundError: missing class\\n')
  process.exit(23)
}
if (command === 'java') process.stdout.write(JSON.stringify({ args }) + '\\n')
`
      for (const name of ['java', 'javac', 'curl']) {
        fs.writeFileSync(path.join(bin, name), tool, { mode: 0o755 })
      }
    })

    afterEach(() => fs.rmSync(directory, { recursive: true, force: true }))

    /**
     * Executes the real shell launcher with cached jars and recording tool doubles. The launcher's
     * offline switch and extra classpath, and the doubles' failure switch, are reset so an
     * inherited value cannot change the result.
     * @param {string[]} args arguments passed unchanged to the selected Java member
     * @param {object} overrides environment additions; a key set to undefined is removed from the
     *   child environment
     * @returns {{status: number|null, stdout: string, stderr: string, calls: object[]}}
     */
    const launch = (args, overrides = {}) => {
      const log = path.join(directory, 'tools.jsonl')
      const run = spawnSync('timeout', ['600', 'bash', launcher, ...args], {
        env: {
          ...process.env,
          PATH: `${bin}${path.delimiter}${process.env.PATH}`,
          JAVA_E2E_WORK_DIR: cache,
          JAVA_E2E_OFFLINE: '0',
          JAVA_CODEC_CLASSPATH: '',
          JAVA_TOOL_FAILURE: '',
          JAVA_TOOL_LOG: log,
          KAFKA_CLIENTS_VERSION: '4.3.1',
          SLF4J_VERSION: '1.7.36',
          ...overrides,
        },
        encoding: 'utf8',
      })
      const calls = fs.existsSync(log)
        ? fs.readFileSync(log, 'utf8').trim().split('\n').map(JSON.parse)
        : []
      return { status: run.status, stdout: run.stdout, stderr: run.stderr, calls }
    }

    test.each([
      ['group probe', ['--probe'], 'JavaGroupMember'],
      [
        'consumer protocol',
        ['--group-protocol', 'consumer', 'host', 'group', 'topic', 'uniform', '100'],
        'JavaGroupMember',
      ],
      [
        'transactional producer',
        ['--role', 'transactional-producer', '--probe'],
        'JavaTransactionalMember',
      ],
      [
        'committed reader',
        ['--role', 'read-committed-consumer', '--probe'],
        'JavaTransactionalMember',
      ],
      ['unknown legacy role', ['--role', 'unknown', '--probe'], 'JavaTransactionalMember'],
      [
        'near-match share role',
        ['--role', 'share-member-extra', '--probe'],
        'JavaTransactionalMember',
      ],
      ['share probe', ['--role', 'share-member', '--probe'], 'JavaShareMember'],
      [
        'share poll journal',
        ['--role', 'share-member', '--report-polls', 'host', 'group', 'topic', '100'],
        'JavaShareMember',
      ],
      [
        'share halt',
        ['--role', 'share-member', '--halt-after', '2', 'host', 'group', 'topic', '100'],
        'JavaShareMember',
      ],
    ])('routes %s with its arguments intact', (_name, args, member) => {
      const run = launch(args)
      expect(run.status).toBe(0)
      expect(JSON.parse(run.stdout).args).toEqual([
        '-cp',
        [
          path.join(cache, 'kafka-clients-4.3.1.jar'),
          path.join(cache, 'slf4j-api-1.7.36.jar'),
          cache,
        ].join(path.delimiter),
        member,
        ...args,
      ])
      expect(run.calls.map(({ command }) => command)).toEqual(['javac', 'java'])
    })

    test('compiles all three members against the inherited two-jar classpath', () => {
      const run = launch(['--role', 'share-member', '--probe'])
      const source = path.dirname(launcher)
      expect(run.status).toBe(0)
      expect(run.calls[0].args).toEqual([
        '-cp',
        [
          path.join(cache, 'kafka-clients-4.3.1.jar'),
          path.join(cache, 'slf4j-api-1.7.36.jar'),
        ].join(path.delimiter),
        '-d',
        cache,
        ...['JavaGroupMember.java', 'JavaTransactionalMember.java', 'JavaShareMember.java'].map(
          (name) => path.join(source, name)
        ),
      ])
    })

    test('keeps both jar-version overrides and leaves the caller-owned cache untouched', () => {
      const planted = {
        'kafka-clients-custom.jar': 'cached clients bytes',
        'slf4j-api-custom.jar': 'cached slf4j bytes',
        'caller-sentinel.txt': 'owned by the caller',
      }
      for (const [name, content] of Object.entries(planted)) {
        fs.writeFileSync(path.join(cache, name), content)
      }
      const run = launch(['--probe'], { KAFKA_CLIENTS_VERSION: 'custom', SLF4J_VERSION: 'custom' })
      expect(run.status).toBe(0)
      expect(JSON.parse(run.stdout).args[1]).toBe(
        [
          path.join(cache, 'kafka-clients-custom.jar'),
          path.join(cache, 'slf4j-api-custom.jar'),
          cache,
        ].join(path.delimiter)
      )
      for (const [name, content] of Object.entries(planted)) {
        expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(content)
      }
      expect(run.calls.map(({ command }) => command)).toEqual(['javac', 'java'])
    })

    test('falls back to the default jar versions when neither override is set', () => {
      const run = launch(['--probe'], {
        KAFKA_CLIENTS_VERSION: undefined,
        SLF4J_VERSION: undefined,
      })
      const classpath = [
        path.join(cache, 'kafka-clients-4.3.1.jar'),
        path.join(cache, 'slf4j-api-1.7.36.jar'),
      ].join(path.delimiter)
      expect(run.status).toBe(0)
      expect(run.calls.map(({ command }) => command)).toEqual(['javac', 'java'])
      expect(run.calls[0].args[1]).toBe(classpath)
      expect(run.calls[1].args[1]).toBe([classpath, cache].join(path.delimiter))
    })

    test('places the extra codec classpath after the jars in both the javac and java classpaths', () => {
      const codec = [path.join(directory, 'codec-one.jar'), path.join(directory, 'codec-two.jar')]
      const run = launch(['--probe'], { JAVA_CODEC_CLASSPATH: codec.join(path.delimiter) })
      const compiled = [
        path.join(cache, 'kafka-clients-4.3.1.jar'),
        path.join(cache, 'slf4j-api-1.7.36.jar'),
        ...codec,
      ].join(path.delimiter)
      expect(run.status).toBe(0)
      expect(run.calls.map(({ command }) => command)).toEqual(['javac', 'java'])
      expect(run.calls[0].args[1]).toBe(compiled)
      expect(run.calls[1].args[1]).toBe([compiled, cache].join(path.delimiter))
    })

    test('propagates a selected member classpath failure', () => {
      const run = launch(['--role', 'share-member', '--probe'], { JAVA_TOOL_FAILURE: '1' })
      expect(run.status).toBe(23)
      expect(run.stdout).toBe('')
      expect(run.stderr).toContain('NoClassDefFoundError: missing class')
      expect(run.calls.at(-1).args[2]).toBe('JavaShareMember')
    })
  })
})

describe('broker telemetry fixture', () => {
  const { createHash } = require('crypto')
  const root = path.resolve(__dirname, '../../..')
  const read = (name) => fs.readFileSync(path.join(root, name))
  const digest = (name) => createHash('sha256').update(read(name)).digest('hex')
  const fixture = 'scripts/e2e/telemetry/'

  test('retains the reviewed reporter and corrected host fixture identities', () => {
    const file = fixture + 'fixtures/manifest.json'
    expect(digest(file)).toBe('7ff429d35f29b68431235e3303dbdd6c9d4e6a5cce6fe5eb7f103265b8de51be')
    const manifest = JSON.parse(read(file))
    expect(digest('docker-compose.telemetry.yml')).toBe(
      manifest.composeSha256['docker-compose.telemetry.yml']
    )
    for (const name of [
      'CountingTelemetryReporter.java',
      'build.sh',
      'prepare-reporter-source.sh',
      'prepare-client-source.sh',
      'legacy/JavaTelemetryClient.java',
    ])
      expect(digest(fixture + name)).toBe(manifest.scripts[name])
    for (const name of ['fetch.sh', 'download.sh'])
      expect(digest(fixture + name)).toBe(manifest.scripts[name])
    expect(digest(fixture + 'fixtures/inputs.sha256')).toBe(
      '221be9594f870c453fc4a56126fcadaadcb4d3741750a0d727e6a08e332553b3'
    )
    for (const line of ['4.4.0', '4.3.1', '4.2.2']) {
      for (const kind of ['reporterJar', 'javaClientJar']) {
        const jar = manifest.lines[line][kind]
        expect(fs.statSync(path.join(root, jar.path)).isFile()).toBe(true)
        expect(digest(jar.path)).toBe(jar.sha256)
      }
    }
    expect(manifest.sink).toMatchObject({
      queueCapacity: 128,
      maxFileBytesPerNode: 2097152,
      maxRecordBytes: 4096,
    })
    for (const jar of [
      'counting-telemetry-reporter-4.4.0.jar',
      'counting-telemetry-reporter-4.3.1.jar',
      'java-telemetry-client-4.4.0.jar',
      'java-telemetry-client-4.3.1.jar',
    ])
      expect(read('.gitignore').toString()).toContain(`!scripts/e2e/telemetry/fixtures/${jar}`)
    expect(read('scripts/assertCleanTarball.sh').toString()).toContain('scripts/e2e/telemetry/')
    expect(read('scripts/assertCleanTarball.sh').toString()).toContain('.*\\.jar$')
  })

  test('keeps fixture startup separate from offline verification and decoding', () => {
    const runner = read(fixture + 'run.sh').toString()
    expect(runner).toContain('FullTelemetryDecoder "$RAW"')
    expect(runner).toContain('FullTelemetryDecoder.java')
    expect(runner).toContain('fixtures/full-telemetry-decoder.jar')
    expect(runner).toContain('TELEMETRY_JAVA_CACHE')
    expect(runner).toContain('sha256')
    expect(runner).not.toMatch(/docker compose|docker pull|curl |wget |npm run test:kafka/)
    const compose = read('docker-compose.telemetry.yml').toString()
    for (const port of [19092, 19095, 19098])
      expect(compose).toContain('PLAINTEXT_HOST://localhost:' + port)
    expect(compose).not.toContain('container_name:')
  })

  test('selects one guarded file and title for each telemetry script', () => {
    const scripts = JSON.parse(read('package.json')).scripts
    const selected = Object.entries(scripts).filter(([name]) =>
      name.startsWith('test:e2e:telemetry-')
    )
    expect(selected).toHaveLength(9)
    for (const [, command] of selected) {
      expect(command).toContain(
        'timeout -k 10s 600s node "' + '$' + '{P9_CLUSTER_GUARD:?set sole live guard}"'
      )
      expect(command).toContain(' tv2 TELEMETRY_E2E src/telemetry/__tests__/')
      expect(command).not.toMatch(/test:kafka|forceExit|--testPathPatterns/)
      expect(command.match(/src\/telemetry\/__tests__\/[^ ]+\.spec\.js/g)).toHaveLength(1)
    }
  })

  test('wires retained fixtures and all live combinations through isolated CI ownership', () => {
    const scripts = JSON.parse(read('package.json')).scripts
    const exact = (script, title) => {
      expect(scripts[script]).toContain('TELEMETRY_E2E=1 jest --detectOpenHandles --runInBand')
      expect(scripts[script]).not.toContain('forceExit')
      expect(scripts[script]).toContain(
        "--testPathPatterns 'src/telemetry/__tests__/reporterLive\\.spec\\.js'"
      )
      expect(scripts[script]).toContain(`--testNamePattern '${title}'`)
    }
    exact('test:group:telemetry-reporter', '^(reporter export|reporter no-resource control)$')
    exact('test:group:telemetry-base', '^reporter no-plugin control$')
    const live = [
      ['prefix', 'subscriptionLive', 'subscription updates'],
      ['custom', 'subscriptionLive', 'custom numeric snapshots'],
      ['payload', 'subscriptionLive', 'bounded compressed payload'],
      ['unsupported', 'unsupportedLive', 'unsupported telemetry'],
      ['java', 'javaInteropLive', 'java telemetry interoperability'],
      ['outcomes', 'outcomesLive', 'foreground outcomes'],
      ['shutdown', 'shutdownLive', 'close and reopen'],
      ['soak', 'shutdownLive', 'telemetry churn'],
    ]
    for (const [name, file, title] of live) {
      const script = scripts['test:group:telemetry-' + name]
      expect(script).toContain('TELEMETRY_E2E=1 jest --detectOpenHandles --runInBand')
      expect(script).not.toContain('forceExit')
      expect(script).toContain(`--testPathPatterns 'src/telemetry/__tests__/${file}\\.spec\\.js'`)
      expect(script).toContain(`--testNamePattern '^${title}$'`)
    }
    const yaml = require('js-yaml')
    const parse = (file) => yaml.load(read(file).toString())
    const ci = parse('.github/workflows/ci.yml')
    const gate = parse('.github/workflows/gate.yml')
    const workflow = parse('.github/workflows/telemetry.yml')
    expect(ci.jobs.telemetry.uses).toBe('./.github/workflows/telemetry.yml')
    expect(ci.jobs.telemetry.with.full).toBe(false)
    expect(gate.jobs.telemetry.uses).toBe('./.github/workflows/telemetry.yml')
    expect(gate.jobs.telemetry.with.full).toBe(true)
    expect(gate.jobs.telemetry.needs).toBe('plan')
    expect(gate.jobs.verdict.needs).toContain('telemetry')
    const summary = gate.jobs.verdict.steps.find((step) => step.name === 'Summarize results')
    expect(summary.env.TELEMETRY_RESULT).toBe('$' + '{{ needs.telemetry.result }}')
    expect(summary.run).toContain(
      "rows.push({ id: 'telemetry-full', result: process.env.TELEMETRY_RESULT })"
    )
    expect(gate.jobs.telemetry.if).toBe("needs.plan.outputs.telemetry == 'true'")
    expect(gate.on.pull_request.types).toEqual([
      'opened',
      'synchronize',
      'reopened',
      'ready_for_review',
    ])
    expect(gate.on.push.branches).toEqual(['master', 'p11/int'])
    expect(gate.on).toHaveProperty('workflow_dispatch')
    const plan = workflow.jobs.plan.steps.find((step) => step.id === 'plan')
    const source = plan.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1]
    const vm = require('vm')
    const verdictSource = summary.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1]
    for (const [status, expected] of [
      ['success', undefined],
      ['failure', 1],
      ['skipped', 1],
    ]) {
      const process = {
        env: {
          MATRIX: '{"include":[]}',
          PLAN_RESULT: 'success',
          CHECK_RESULT: 'success',
          TELEMETRY_RESULT: status,
        },
      }
      vm.runInNewContext(verdictSource, { process, require: () => ({ appendFileSync: () => {} }) })
      expect(process.exitCode).toBe(expected)
    }
    const catalogue = (full) => {
      let output
      vm.runInNewContext(source, {
        process: { env: { FULL: String(full), GITHUB_OUTPUT: 'output' } },
        require: () => ({
          appendFileSync: (file, value) => {
            output = value
          },
        }),
      })
      return JSON.parse(output.trim().slice('matrix='.length)).include
    }
    const configuredGroups = [
      'telemetry-reporter',
      'telemetry-prefix',
      'telemetry-custom',
      'telemetry-payload',
      'telemetry-java',
      'telemetry-outcomes',
      'telemetry-shutdown',
    ]
    const configured = (node, kafkas) =>
      configuredGroups.flatMap((group) =>
        kafkas.map((kafka) => ({ node, kafka, group, compose: 'docker-compose.telemetry.yml' }))
      )
    const base = (node, group, kafkas) =>
      kafkas.map((kafka) => ({ node, kafka, group, compose: 'docker-compose.yml' }))
    const noPlugin = ['4.4.0', '4.2.2', '4.1.2', '4.0.2']
    const rowsOf = (node, full) => {
      const rows = []
      for (const group of configuredGroups)
        rows.push(
          ...configured(node, full ? ['4.4.0', '4.2.2'] : ['4.4.0']).filter(
            (r) => r.group === group
          )
        )
      rows.push(...base(node, 'telemetry-base', full ? noPlugin : ['4.4.0']))
      rows.push(...base(node, 'telemetry-unsupported', full ? noPlugin : ['4.4.0']))
      if (full) rows.push(...base(node, 'telemetry-outcomes', ['4.4.0', '4.1.2']))
      return rows
    }
    expect(catalogue(false)).toEqual(rowsOf(24, false))
    expect(catalogue(false)).toHaveLength(9)
    const required = [22, 24, 26].flatMap((node) => rowsOf(node, true))
    expect(catalogue(true)).toEqual(required)
    expect(new Set(catalogue(true).map(JSON.stringify)).size).toBe(72)
    expect(
      new Set(catalogue(true).map((r) => `${r.group}-${r.kafka}-${r.node}-${r.compose}`)).size
    ).toBe(72)
    const resources = workflow.jobs.resources
    expect(resources['timeout-minutes']).toBe(45)
    expect(resources.needs).toBeUndefined()
    const alone = resources.steps.find((step) => step.run?.includes('resources\\.spec'))
    expect(alone.run).toContain('--runInBand')
    expect(alone.run).toContain('--expose-gc')
    expect(alone.run).not.toContain('forceExit')
    expect(alone.run).toContain("--testNamePattern '^(?!.*resource memory for)'")
    expect(alone.env.TELEMETRY_RESOURCES_QUIET).toBe('1')
    expect(alone['timeout-minutes']).toBeGreaterThan(0)
    const names = resources.steps.map((step) => step.name ?? step.uses)
    expect(names).toEqual([
      'actions/checkout@v4',
      'actions/setup-node@v4',
      undefined,
      'Run the bounded-resource schedules',
    ])
    expect(resources.env).toBeUndefined()
    expect(resources.strategy.matrix.node).toBe(
      '$' + "{{ fromJSON(inputs.full && '[22, 24, 26]' || '[24]') }}"
    )
    expect(workflow.jobs['retained-diagnostic']).toBeUndefined()
    expect(workflow.jobs.telemetry.steps.some((step) => step.name?.includes('churn soak'))).toBe(
      false
    )
    expect(
      workflow.jobs.telemetry.steps.find((step) => step.name === 'Run telemetry lane').if
    ).toBeUndefined()
    const job = workflow.jobs.telemetry
    expect(job.env.MATRIX_GROUP).toBe('$' + '{{ matrix.group }}')
    expect(job.steps.find((step) => step.name === 'Run telemetry lane').run).toBe(
      'timeout -k 10s 270s npm run "test:group:$MATRIX_GROUP" -- --ci'
    )
    expect(
      job.steps.find((step) => step.name === 'Verify telemetry evidence before teardown').run
    ).toContain(
      'verifyEvidence(process.env.MATRIX_GROUP, process.env.TELEMETRY_EVIDENCE_DIR, files)'
    )
    for (const identity of ['github.run_id', 'github.run_attempt', 'strategy.job-index'])
      expect(job.env.COMPOSE_PROJECT_NAME).toContain(identity)
    const steps = job.steps.filter((step) => step.run)
    for (const step of steps) expect(step['timeout-minutes']).toBeGreaterThan(0)
    const position = (text) => steps.findIndex((step) => step.run.includes(text))
    const ordered = [
      'run.sh verify',
      'ci.js preflight',
      'docker compose -f "$COMPOSE_FILE" pull',
      'docker compose -f "$COMPOSE_FILE" up',
      'ci.js capture',
      'test:group:',
      'verifyEvidence(',
      'ci.js stop',
    ]
    const positions = ordered.map(position)
    expect(positions.every((index) => index >= 0)).toBe(true)
    expect([...positions].sort((a, b) => a - b)).toEqual(positions)
    const stop = steps[position('ci.js stop')]
    expect(stop.if).toBe('always()')
    expect(stop.run).toContain('timeout -k 5s 150s')
    expect(job.steps.at(-1).if).toBe('always()')
    expect(steps[position('telemetry/fetch.sh')]['timeout-minutes']).toBeGreaterThanOrEqual(5)
    const serialized = JSON.stringify(job)
    expect(serialized).not.toContain('build.sh')
    expect(serialized).not.toContain('testWithKafka')
    const owner = read(fixture + 'ci.js').toString()
    expect(owner).toContain("'down', '-v', '--remove-orphans'")
    for (const type of ['containers', 'networks', 'volumes']) expect(owner).toContain(type)
    expect(serialized).not.toMatch(/forceExit|docker (pull|system prune)/)
  })

  test('keeps memory acceptance behind the exact PR head and base with full Node and broker coverage', () => {
    const yaml = require('js-yaml')
    const workflow = yaml.load(read('.github/workflows/memory-gates.yml').toString())
    for (const job of Object.values(workflow.jobs)) {
      for (const step of job.steps ?? []) expect(step.run ?? '').not.toContain('$' + '{{')
    }
    expect(workflow.on).toHaveProperty('workflow_dispatch')
    expect(workflow.on.pull_request.types).toEqual([
      'opened',
      'synchronize',
      'reopened',
      'ready_for_review',
    ])
    expect(Object.keys(workflow.jobs)).toEqual([
      'select',
      'unit',
      'share-soak',
      'share-soak-verify',
      'share-soak-verdict',
      'resources',
      'active-owner-census',
      'warmup-witnesses',
      'journal-controls',
      'retained-diagnostic',
      'telemetry-soak',
      'telemetry-seeded-control',
      'live-owner-census',
      'share-peak',
      'telemetry-long-window',
      'telemetry-long-window-verdict',
      'telemetry-verdicts',
      'telemetry-verdict-controls',
      'verdict',
    ])
    expect(workflow.jobs['share-soak'].needs).toEqual(['select', 'unit'])
    expect(workflow.jobs['share-soak'].strategy.matrix.include.map((row) => row.profile)).toEqual([
      'short',
      'full',
    ])
    expect(workflow.jobs['share-soak-verify'].needs).toEqual(['select', 'share-soak'])
    expect(workflow.jobs['share-soak-verify'].strategy.matrix.profile).toEqual(['short', 'full'])
    expect(workflow.jobs['share-soak-verdict'].needs).toEqual([
      'select',
      'share-soak',
      'share-soak-verify',
    ])
    expect(workflow.jobs.verdict.needs).toEqual([
      'select',
      'unit',
      'share-soak-verdict',
      'resources',
      'journal-controls',
      'retained-diagnostic',
      'telemetry-soak',
      'telemetry-long-window-verdict',
      'live-owner-census',
      'telemetry-verdicts',
      'telemetry-verdict-controls',
    ])
    const gate = workflow.jobs.select
    expect(gate.if).toBe(
      "github.event_name == 'workflow_dispatch' || (github.event_name == 'pull_request' && github.head_ref == 'p9m/memory-gates' && github.base_ref == 'master')"
    )
    for (const [event, head, base, expected] of [
      ['pull_request', 'p9m/memory-gates', 'master', true],
      ['pull_request', 'p9m/q9', 'p9m/memory-gates', false],
      ['pull_request', 'p9m/q9', 'master', false],
      ['pull_request', 'p9m/memory-gates', 'p9m/other', false],
      ['pull_request', 'feature', 'master', false],
      ['workflow_dispatch', 'feature', 'other', true],
      ['push', 'p9m/memory-gates', 'master', false],
    ]) {
      expect(
        require('vm').runInNewContext(gate.if, {
          github: { event_name: event, head_ref: head, base_ref: base },
        })
      ).toBe(expected)
    }
    expect(workflow.jobs['share-soak-verdict'].if).toBe(
      "always() && needs.select.result == 'success'"
    )
    expect(workflow.jobs.verdict.if).toBe("always() && needs.select.result == 'success'")
    expect(workflow.jobs['share-soak-verdict'].steps[0].run).toContain(
      'test "$PRODUCED" = success && test "$RECHECKED" = success'
    )
    expect(JSON.stringify(workflow.jobs.verdict)).toContain("job.result !== 'success'")
    for (const [name, job] of Object.entries(workflow.jobs)) {
      if (
        [
          'select',
          'share-soak-verdict',
          'verdict',
          'telemetry-long-window',
          'telemetry-long-window-verdict',
        ].includes(name)
      )
        continue
      const selected = `contains(fromJSON(needs.select.outputs.jobs), '${name}')`
      expect(job.if).toBe(
        name === 'share-soak-verify'
          ? `always() && needs.select.result == 'success' && ${selected}`
          : selected
      )
      if (!['share-soak', 'share-soak-verify'].includes(name)) expect(job.needs).toEqual(['select'])
      if (job.uses) {
        expect(job.uses).toBe('./.github/workflows/telemetry.yml')
        expect(job.with).toEqual({ full: true, 'memory-verdicts': true })
        expect(job['continue-on-error']).toBeUndefined()
        continue
      }
      const checkout = job.steps.findIndex((step) => step.uses === 'actions/checkout@v4')
      expect(checkout).toBeGreaterThanOrEqual(0)
      if (name === 'share-soak') expect(job.steps[checkout].with['fetch-depth']).toBe(2)
      expect(job.steps[checkout + 1].uses).toBe('actions/setup-node@v4')
      if (name === 'unit') continue
      expect(job.steps.at(-1)).toMatchObject({
        if: 'always()',
        uses: 'actions/upload-artifact@v4',
        with: { 'include-hidden-files': true },
      })
    }
    const shared = yaml.load(read('.github/workflows/telemetry.yml').toString())
    const plan = shared.jobs.plan.steps[0]
    const source = plan.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1]
    let output
    require('vm').runInNewContext(source, {
      process: { env: { FULL: 'true', MEMORY_VERDICTS: 'true', GITHUB_OUTPUT: 'output' } },
      require: () => ({
        appendFileSync: (_file, value) => {
          output = value
        },
      }),
    })
    const rows = JSON.parse(output.trim().slice('matrix='.length)).include
    const expected = [22, 24, 26].flatMap((node) => [
      ...['telemetry-outcomes', 'telemetry-shutdown'].flatMap((group) =>
        ['4.4.0', '4.2.2'].map((kafka) => ({
          node,
          kafka,
          group,
          compose: 'docker-compose.telemetry.yml',
        }))
      ),
      ...['4.4.0', '4.2.2', '4.1.2', '4.0.2'].map((kafka) => ({
        node,
        kafka,
        group: 'telemetry-unsupported',
        compose: 'docker-compose.yml',
      })),
      ...['4.4.0', '4.1.2'].map((kafka) => ({
        node,
        kafka,
        group: 'telemetry-outcomes',
        compose: 'docker-compose.yml',
      })),
    ])
    expect(rows).toEqual(expected)
    const verdict = shared.jobs.telemetry.steps.find((step) =>
      step.run?.includes('verifyMemoryEvidence')
    )
    expect(verdict.if).toBe('$' + '{{ always() && inputs.memory-verdicts }}')
    expect(shared.jobs.telemetry.env.MATRIX_GROUP).toBe('$' + '{{ matrix.group }}')
    expect(verdict.run).toContain(
      'verifyMemoryEvidence(process.env.MATRIX_GROUP, process.env.TELEMETRY_EVIDENCE_DIR, files)'
    )
    expect(verdict['continue-on-error']).toBeUndefined()
    expect(shared.on.workflow_call.inputs['memory-verdicts'].default).toBe(false)
    const mutationControls = workflow.jobs['telemetry-verdict-controls']
    const controlsRun = mutationControls.steps.find((step) =>
      step.run?.includes('memoryVerdicts.spec.js')
    )
    expect(controlsRun.run).toContain('testHelpers/__tests__/telemetryFixtures.spec.js')
    expect(controlsRun['continue-on-error']).toBeUndefined()
    const resources = workflow.jobs.resources
    expect(resources['timeout-minutes']).toBe(120)
    expect(resources.strategy).toEqual({ 'fail-fast': false, matrix: { node: [22, 24, 26] } })
    expect(resources.env.TELEMETRY_RESOURCES_ARTIFACT_DIR).toContain('telemetry-resources')
    expect(resources.steps.map((step) => step.name ?? step.uses)).toEqual([
      'actions/checkout@v4',
      'actions/setup-node@v4',
      undefined,
      'Stamp the run and prepare the artifact directory',
      'Measure single-client memory alone on the idle runner',
      'Validate the recorded measurements for this tree and Node',
      'Compare journal ownership and real-time retained sensitivity serially',
      'Upload resource and calibration evidence',
    ])
    const memory = resources.steps.find((step) => step.name?.startsWith('Measure'))
    expect(memory.env.TELEMETRY_RESOURCES_QUIET).toBe('1')
    expect(memory.run).toContain('timeout -k 10s 1500s node --expose-gc')
    expect(memory.run).toContain("--testNamePattern 'resource memory for'")
    expect(memory.run).toContain('--runInBand --ci --detectOpenHandles')
    const validate = resources.steps.find((step) => step.run?.includes('resourceArtifact.js'))
    expect(validate.if).toBe('always()')
    expect(validate.run).toContain('--tree "$KAFKAJS_TREE" --node "$(node -p process.version)"')
    const calibration = resources.steps.find((step) => step.name?.startsWith('Compare journal'))
    expect(calibration.run).toContain(
      '--kinds=producer,consumer,shareConsumer --protocols=resource || exit 1'
    )
    expect(calibration['timeout-minutes']).toBe(85)
    expect(resources.steps.at(-1)).toMatchObject({
      name: 'Upload resource and calibration evidence',
      if: 'always()',
      'timeout-minutes': 2,
      uses: 'actions/upload-artifact@v4',
    })
    const journals = workflow.jobs['journal-controls']
    expect(journals['timeout-minutes']).toBe(60)
    expect(journals.steps.map((step) => step.name ?? step.uses)).toEqual([
      'actions/checkout@v4',
      'actions/setup-node@v4',
      undefined,
      'Run the admin and live-flags journal controls serially on the idle runner',
      'Upload journal control evidence',
    ])
    expect(journals.strategy).toEqual({
      'fail-fast': false,
      matrix: {
        node: [22, 24, 26],
        group: [
          { name: 'admin', kinds: 'admin', protocols: 'resource,live' },
          { name: 'live-flags', kinds: 'producer,consumer,shareConsumer', protocols: 'live' },
        ],
      },
    })
    const parity = journals.steps.find((step) => step.run?.includes('journalControls.js'))
    expect(parity.env).toEqual({
      JOURNAL_KINDS: '$' + '{{ matrix.group.kinds }}',
      JOURNAL_PROTOCOLS: '$' + '{{ matrix.group.protocols }}',
    })
    expect(parity.run).toBe(
      'timeout -k 10s 2900s node scripts/soak/journalControls.js "$JOURNAL_CONTROLS_DIR" --kinds="$JOURNAL_KINDS" --protocols="$JOURNAL_PROTOCOLS" || exit 1'
    )
    expect(parity['timeout-minutes'] * 60).toBeGreaterThan(2900)
    expect(journals['timeout-minutes']).toBeGreaterThan(parity['timeout-minutes'] + 5 + 2)
    for (const step of journals.steps.filter((row) => row.run))
      expect(step['timeout-minutes']).toBeGreaterThan(0)
    expect(journals.steps.at(-1)).toMatchObject({
      if: 'always()',
      uses: 'actions/upload-artifact@v4',
      with: {
        name: 'journal-controls-$' + '{{ matrix.group.name }}-node$' + '{{ matrix.node }}',
        path: '.tmp/journal-controls/',
        'if-no-files-found': 'error',
      },
    })
    expect(resources.steps.at(-1).with).toMatchObject({
      name: 'resources-node$' + '{{ matrix.node }}',
      path: '.tmp/telemetry-resources/',
      'if-no-files-found': 'error',
    })
    const diagnostic = workflow.jobs['retained-diagnostic']
    expect(diagnostic.steps[1].with['node-version']).toBe('24')
    expect(diagnostic.env.TELEMETRY_RESOURCES_QUIET).toBe('1')
    const controls = diagnostic.steps.find((step) => step.name?.includes('control groups'))
    expect(controls.env.TELEMETRY_RESOURCES_QUIET).toBe('0')
    expect(controls.run).toContain('timeout -k 5s 110s npx jest --maxWorkers=2 --ci')
    expect(controls.run).toContain('timeout -k 5s 50s npx jest --maxWorkers=2 --ci')
    const diagnose = diagnostic.steps.find((step) => step.run?.includes('retainedDiagnostic.js'))
    expect(diagnose.run).toContain('timeout -k 10s 1750s')
    expect(diagnose.run).toContain('--diagnostic-only "$RETAINED_DIAGNOSTIC_DIR"')
    const analyse = diagnostic.steps.find((step) => step.name?.startsWith('Analyse'))
    expect(analyse.if).toBe('always()')
    expect(analyse.run).toContain('timeout -k 5s 590s node --max-old-space-size=6144')
    expect(diagnostic.steps.at(-1).with).toMatchObject({
      name: 'retained-diagnostic-node24',
      path: '.tmp/retained-diagnostic/',
      'if-no-files-found': 'error',
    })
    const soak = workflow.jobs['telemetry-soak']
    expect(soak.strategy).toEqual({
      'fail-fast': false,
      matrix: { node: [22, 24, 26], kafka: ['4.3.1', '4.2.2'] },
    })
    expect(soak.env.COMPOSE_FILE).toBe('docker-compose.telemetry.yml')
    for (const identity of ['github.run_id', 'github.run_attempt', 'strategy.job-index'])
      expect(soak.env.COMPOSE_PROJECT_NAME).toContain(identity)
    const steps = soak.steps.filter((step) => step.run)
    for (const step of steps) expect(step['timeout-minutes']).toBeGreaterThan(0)
    const ordered = [
      'run.sh verify',
      'fetch.sh',
      'prepareDecoder.js',
      'ci.js preflight',
      'docker compose -f "$COMPOSE_FILE" pull',
      'docker compose -f "$COMPOSE_FILE" -f .tmp/telemetry-churn-reporter/compose.json up',
      'ci.js capture',
      'timeout -k 10s 600s npm run test:group:telemetry-soak -- --ci',
      "verifyEvidence('telemetry-soak'",
      'ci.js stop',
    ]
    const positions = ordered.map((text) => steps.findIndex((step) => step.run.includes(text)))
    expect(positions.every((index) => index >= 0)).toBe(true)
    expect([...positions].sort((a, b) => a - b)).toEqual(positions)
    expect(steps[positions[8]].if).toBe('always()')
    expect(steps[positions[8]].run).toContain("'scripts/evidence/verify.js'")
    expect(steps[positions[9]].if).toBe('always()')
    expect(steps[positions[9]].run).toContain('verifyCleanup(')
    expect(soak.steps.at(-1).with).toMatchObject({
      name: 'e2e-telemetry-soak-$' + '{{ matrix.kafka }}-node$' + '{{ matrix.node }}',
      'if-no-files-found': 'error',
    })
    expect(JSON.stringify(soak)).not.toContain('forceExit')
  })

  test('selects exact memory job ids and share dependencies while running both verdicts on partial dispatches', () => {
    const workflow = require('js-yaml').load(read('.github/workflows/memory-gates.yml').toString())
    expect(workflow.on.workflow_dispatch.inputs.only).toEqual(
      expect.objectContaining({ type: 'string', required: false, default: '' })
    )
    expect(workflow.jobs.select).toBeDefined()
    const step = workflow.jobs.select.steps.find((step) => step.id === 'select')
    expect(step.env.ONLY).toBe('$' + '{{ inputs.only }}')
    expect(workflow.jobs.select.outputs).toEqual({
      jobs: '$' + '{{ steps.select.outputs.jobs }}',
      full: '$' + '{{ steps.select.outputs.full }}',
    })
    const source = step.run.match(/node <<'NODE'\n([\s\S]*?)\nNODE/)[1]
    const vm = require('vm')
    /** @param {string} only Dispatch input. @returns {object} Real selector outputs. */
    const select = (only) => {
      let output = ''
      vm.runInNewContext(source, {
        process: { env: { ONLY: only, GITHUB_OUTPUT: 'output' } },
        require: (id) => {
          expect(id).toBe('node:fs')
          return {
            appendFileSync: (file, value) => {
              expect(file).toBe('output')
              output += value
            },
          }
        },
      })
      return Object.fromEntries(
        output
          .trim()
          .split('\n')
          .map((line) => {
            const index = line.indexOf('=')
            return [line.slice(0, index), line.slice(index + 1)]
          })
      )
    }
    /** @param {object} outputs Selector outputs. @param {string} event Trigger. @returns {string[]} Runnable jobs. */
    const runnable = (outputs, event = 'workflow_dispatch') =>
      Object.entries(workflow.jobs)
        .filter(([id]) => id !== 'select')
        .filter(([, job]) =>
          vm.runInNewContext(job.if, {
            github: { event_name: event },
            needs: { select: { result: 'success', outputs } },
            always: () => true,
            fromJSON: JSON.parse,
            contains: (array, item) => array.includes(item),
          })
        )
        .map(([id]) => id)
    const all = Object.keys(workflow.jobs).filter((id) => id !== 'select')
    const full = select('')
    expect(full.full).toBe('true')
    const defaults = all.filter((id) => id !== 'telemetry-seeded-control')
    expect(JSON.parse(full.jobs).sort()).toEqual([...defaults].sort())
    expect(runnable(full)).toEqual(defaults)
    expect(runnable(full, 'pull_request')).toEqual(defaults)
    const share = ['unit', 'share-soak', 'share-soak-verify', 'share-soak-verdict']
    const verdicts = ['share-soak-verdict', 'verdict']
    const long = ['telemetry-long-window', 'telemetry-long-window-verdict']
    const withVerdicts = (ids) => all.filter((id) => ids.includes(id) || verdicts.includes(id))
    for (const id of all.filter((id) => id !== 'verdict')) {
      const outputs = select(id)
      expect(outputs.full).toBe('false')
      expect(runnable(outputs)).toEqual(
        withVerdicts(id.startsWith('share-soak') ? share : long.includes(id) ? long : [id])
      )
    }
    expect(runnable(select(' resources, telemetry-verdicts,resources '))).toEqual(
      withVerdicts(['resources', 'telemetry-verdicts'])
    )
    expect(runnable(select('share-soak,telemetry-long-window'))).toEqual(
      withVerdicts([...share, ...long])
    )
    expect(runnable(select('telemetry-long-window'), 'pull_request')).toEqual(withVerdicts(long))
    expect(runnable(select('verdict'))).toEqual(verdicts)
    for (const input of [' ', ',']) {
      expect(select(input).full).toBe('false')
      expect(runnable(select(input))).toEqual(defaults)
    }
    for (const input of ['soak', 'share-soak-extra', 'resources,unknown', 'select'])
      expect(() => select(input)).toThrow(/Unknown job/)
    for (const id of ['share-soak-verify', 'share-soak-verdict', 'verdict']) {
      expect(
        vm.runInNewContext(workflow.jobs[id].if, {
          needs: { select: { result: 'skipped', outputs: {} } },
          always: () => true,
        })
      ).toBe(false)
    }
  })

  test('requires the adopted long-window lane on pull requests with three replicates and bounded jobs', () => {
    const yaml = require('js-yaml')
    const workflow = yaml.load(read('.github/workflows/memory-gates.yml').toString())
    const expr = (text) => '$' + `{{ ${text} }}`
    const job = workflow.jobs['telemetry-long-window']
    expect(workflow.jobs.verdict.needs).not.toContain('telemetry-long-window')
    expect(workflow.jobs.verdict.needs).toContain('telemetry-long-window-verdict')
    expect(workflow.on.workflow_dispatch.inputs.replicates).toMatchObject({
      type: 'choice',
      default: '3',
      options: ['1', '2', '3'],
    })
    expect(job.if).toBe("contains(fromJSON(needs.select.outputs.jobs), 'telemetry-long-window')")
    expect(job.needs).toEqual(['select'])
    expect(job['timeout-minutes']).toBeLessThanOrEqual(75)
    const { matrix } = job.strategy
    expect(job.strategy['fail-fast']).toBe(false)
    expect(matrix.node).toEqual([22, 24, 26])
    expect(matrix.kafka).toEqual(['4.2.2', '4.3.1'])
    expect(matrix.arm).toEqual(['unseeded', 'seeded'])
    expect(matrix.replicate).toBe(
      expr(
        "fromJSON(github.event.inputs.replicates == '1' && '[1]' || github.event.inputs.replicates == '2' && '[1,2]' || '[1,2,3]')"
      )
    )
    expect(matrix.include).toEqual(
      [22, 24, 26].map((node) => ({ node, kafka: '4.3.1', arm: 'warmup-seed', replicate: 1 }))
    )
    expect(
      matrix.node.length * matrix.kafka.length * matrix.arm.length * 3 + matrix.include.length
    ).toBe(39)
    expect(job.env.COMPOSE_FILE).toBe('docker-compose.telemetry.yml')
    for (const identity of ['github.run_id', 'github.run_attempt', 'strategy.job-index'])
      expect(job.env.COMPOSE_PROJECT_NAME).toContain(identity)
    expect(job.env.LONG_WINDOW_ARM).toBe(expr('matrix.arm'))
    expect(job.env.LONG_WINDOW_REPLICATE).toBe(expr('matrix.replicate'))
    for (const step of job.steps) expect(step['timeout-minutes']).toBeGreaterThan(0)
    const run = job.steps.find((step) => step.run?.includes('longWindowDiagnostic.js'))
    expect(run.run).toContain('mode=--acceptance')
    expect(run.run).toContain('if [ "$REPLICATES" != \'3\' ]; then mode=--diagnostic-only; fi')
    expect(run.run).toContain(
      'timeout -k 10s 1980s node --expose-gc scripts/soak/longWindowDiagnostic.js "$mode" "$LONG_WINDOW_ROOT"'
    )
    expect(run['timeout-minutes'] * 60).toBeGreaterThan(1990)
    expect(run.if).toBeUndefined()
    const stop = job.steps.find((step) => step.run?.includes('ci.js stop'))
    expect(stop.if).toBe('always()')
    expect(stop.run).toContain('verifyCleanup(')
    expect(job.steps.at(-1)).toMatchObject({
      if: 'always()',
      'timeout-minutes': 2,
      uses: 'actions/upload-artifact@v4',
      with: { 'if-no-files-found': 'error', 'include-hidden-files': true },
    })
    expect(job.steps.at(-1).with.name).toBe(
      'telemetry-long-window-node' +
        expr('matrix.node') +
        '-' +
        expr('matrix.kafka') +
        '-' +
        expr('matrix.arm') +
        '-r' +
        expr('matrix.replicate')
    )
    expect(job.steps.at(-1).with.path).toContain('.tmp/long-window/')
    expect(JSON.stringify(job)).not.toContain('forceExit')
  })

  test('covers all six live census lanes with capture and scalar companions', () => {
    const yaml = require('js-yaml')
    const workflow = yaml.load(read('.github/workflows/memory-gates.yml').toString())
    const census = workflow.jobs['live-owner-census']
    expect(census.strategy).toEqual({
      'fail-fast': false,
      matrix: {
        node: [22, 24, 26],
        kafka: ['4.3.1', '4.2.2'],
        variant: ['capture', 'scalar'],
      },
    })
    expect(census.env.KAFKA_VERSION).toBe('$' + '{{ matrix.kafka }}')
    expect(census.steps[1].with['node-version']).toBe('$' + '{{ matrix.node }}')
    for (const identity of ['github.run_id', 'github.run_attempt', 'strategy.job-index'])
      expect(census.env.COMPOSE_PROJECT_NAME).toContain(identity)
    expect(census.env.TELEMETRY_RESOURCES_ARTIFACT_DIR).toBeUndefined()
    const steps = census.steps.filter((step) => step.run)
    for (const step of steps) expect(step['timeout-minutes']).toBeGreaterThan(0)
    const { censusFlags } = require('../telemetry/retained/liveDiagnostic')
    expect(censusFlags()).toEqual(require('../../soak/telemetryChurn').WORKER_FLAGS)
    expect(censusFlags()).toEqual([
      '--expose-gc',
      '--min-semi-space-size=1',
      '--max-semi-space-size=1',
    ])
    const capture = steps.find((step) => step.run.includes('liveDiagnostic.js'))
    expect(capture.env.CENSUS_VARIANT).toBe('$' + '{{ matrix.variant }}')
    expect(capture.run).toBe(
      'timeout -k 10s 700s node --expose-gc scripts/e2e/telemetry/retained/liveDiagnostic.js --diagnostic-only "$LIVE_CENSUS_ROOT" "$CENSUS_VARIANT"'
    )
    expect(capture['timeout-minutes'] * 60).toBeGreaterThan(710)
    const analyse = steps.find((step) => step.run.includes('analyseLive.js'))
    expect(analyse.if).toBe('always()')
    expect(analyse.run).toContain('analyseLive.js "$LIVE_CENSUS_ROOT"')
    const stop = steps.find((step) => step.run.includes('ci.js stop'))
    expect(stop.if).toBe('always()')
    expect(stop.run).toContain('verifyCleanup(')
    expect(census['timeout-minutes']).toBeGreaterThan(
      census.steps.reduce((sum, step) => sum + (step['timeout-minutes'] ?? 0), 0)
    )
    expect(JSON.stringify(census)).not.toMatch(/verifyEvidence|resourceArtifact\.js|forceExit/)
    expect(census.steps.at(-1)).toMatchObject({
      if: 'always()',
      uses: 'actions/upload-artifact@v4',
      with: { 'if-no-files-found': 'error', 'include-hidden-files': true },
    })
    expect(census.steps.at(-1).with.name).toBe(
      'live-owner-census-$' +
        '{{ matrix.kafka }}-node$' +
        '{{ matrix.node }}-$' +
        '{{ matrix.variant }}'
    )
    expect(census.steps.at(-1).with.path).toContain('.tmp/live-census/')
  })

  test('wires the seeded live control as its own job whose records stay out of acceptance evidence', () => {
    const yaml = require('js-yaml')
    const { LIVE_SEED } = require('../../soak/liveSeed')
    const { TELEMETRY } = require('../../soak/soak')
    const workflow = yaml.load(read('.github/workflows/memory-gates.yml').toString())
    const control = workflow.jobs['telemetry-seeded-control']
    const soak = workflow.jobs['telemetry-soak']
    expect(control.strategy).toEqual({ 'fail-fast': false, matrix: { node: [22, 24, 26] } })
    expect(control.env.KAFKA_VERSION).toBe('4.3.1')
    expect(control.env.COMPOSE_FILE).toBe('docker-compose.telemetry.yml')
    for (const identity of ['github.run_id', 'github.run_attempt', 'strategy.job-index'])
      expect(control.env.COMPOSE_PROJECT_NAME).toContain(identity)
    expect(control.env.COMPOSE_PROJECT_NAME).not.toBe(soak.env.COMPOSE_PROJECT_NAME)
    expect(control.env.TELEMETRY_EVIDENCE_DIR).not.toBe(soak.env.TELEMETRY_EVIDENCE_DIR)
    for (const [name, job] of Object.entries(workflow.jobs)) {
      const sets = [job.env, ...(job.steps ?? []).map((step) => step.env)].filter(
        (env) => env && LIVE_SEED.env in env
      )
      expect({ name, sets: sets.length }).toEqual({
        name,
        sets: name === 'telemetry-seeded-control' ? 1 : 0,
      })
    }
    const steps = control.steps.filter((step) => step.run)
    for (const step of steps) expect(step['timeout-minutes']).toBeGreaterThan(0)
    const ordered = [
      'run.sh verify',
      'fetch.sh',
      'prepareDecoder.js',
      'ci.js preflight',
      'docker compose -f "$COMPOSE_FILE" pull',
      'docker compose -f "$COMPOSE_FILE" -f .tmp/telemetry-churn-reporter/compose.json up',
      'ci.js capture',
      'test:group:telemetry-seeded-control',
      'requireControl(',
      'ci.js stop',
    ]
    const positions = ordered.map((text) => steps.findIndex((step) => step.run.includes(text)))
    expect(positions.every((index) => index >= 0)).toBe(true)
    expect([...positions].sort((a, b) => a - b)).toEqual(positions)
    const run = steps[positions[7]]
    expect(run.env[LIVE_SEED.env]).toBe(LIVE_SEED.mode)
    expect(run.run).toBe('timeout -k 10s 600s npm run test:group:telemetry-seeded-control -- --ci')
    const soakRun = soak.steps.find((step) => step.run?.includes('test:group:telemetry-soak'))
    expect(run['timeout-minutes']).toBe(soakRun['timeout-minutes'])
    expect(TELEMETRY.caseMs / 1000 + 10).toBeLessThanOrEqual(600)
    expect(run['timeout-minutes'] * 60).toBeGreaterThan(600)
    expect(control['timeout-minutes']).toBe(soak['timeout-minutes'])
    const total = steps.reduce((sum, step) => sum + step['timeout-minutes'], 0)
    expect(control['timeout-minutes']).toBeGreaterThan(total)
    expect(steps[positions[8]].run).toContain(
      "require('./scripts/soak/liveSeed').requireControl(process.env.TELEMETRY_EVIDENCE_DIR)"
    )
    expect(steps[positions[9]].if).toBe('always()')
    expect(steps[positions[9]].run).toContain('verifyCleanup(')
    expect(control.steps.at(-1)).toMatchObject({
      if: 'always()',
      uses: 'actions/upload-artifact@v4',
      with: {
        name: 'e2e-telemetry-seeded-node$' + '{{ matrix.node }}',
        'if-no-files-found': 'error',
        'include-hidden-files': true,
      },
    })
    const serialized = JSON.stringify(control)
    expect(serialized).not.toMatch(/verifyEvidence|scripts\/evidence\/verify\.js|forceExit/)
    expect(workflow.jobs.verdict.needs).not.toContain('telemetry-seeded-control')
  })
})

describe('Java telemetry role runner', () => {
  const runner = path.resolve(__dirname, '../telemetry/run.sh')
  const directories = []

  afterEach(() => {
    for (const directory of directories.splice(0))
      fs.rmSync(directory, { recursive: true, force: true })
  })

  /**
   * Exercises shell argument composition with finite offline tool stubs, never a client or broker.
   * @param {string} mode runner mode
   * @param {string} role literal role argument
   * @returns {{ result: object, argv: string[] | null }} exit and Java argv
   * @throws {Error} for local fixture creation failures
   */
  const invoke = (mode, role = 'producer') => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'telemetry-runner-'))
    directories.push(directory)
    const argvFile = path.join(directory, 'java.json')
    fs.writeFileSync(path.join(directory, 'node'), '#!/bin/sh\ncat >/dev/null\n', {
      mode: 0o700,
    })
    fs.writeFileSync(
      path.join(directory, 'java'),
      '#!/bin/sh\nexec "$ROLE_TEST_NODE" -e \'require("fs").writeFileSync(process.env.ROLE_TEST_ARGV, JSON.stringify(process.argv.slice(1)))\' -- "$@"\n',
      { mode: 0o700 }
    )
    const result = spawnSync(
      'timeout',
      [
        '-k',
        '1s',
        '5s',
        'bash',
        runner,
        mode,
        '4.3.1',
        role,
        'localhost:19092',
        'telemetry-java-client',
        'telemetry-java-topic',
        'telemetry-java-group',
        '5000',
        'active-close',
      ],
      {
        encoding: 'utf8',
        env: {
          ...process.env,
          PATH: directory + path.delimiter + process.env.PATH,
          TMPDIR: directory,
          TELEMETRY_INTEROP_CACHE: directory,
          TELEMETRY_JAVA_CACHE: '',
          ROLE_TEST_NODE: process.execPath,
          ROLE_TEST_ARGV: argvFile,
        },
      }
    )
    return {
      result,
      argv: fs.existsSync(argvFile) ? JSON.parse(fs.readFileSync(argvFile, 'utf8')) : null,
    }
  }

  test.each(['producer', 'consumer', 'admin'])(
    'passes literal %s client arguments once',
    (role) => {
      const { result, argv } = invoke('client', role)
      expect(result.status).toBe(0)
      expect(result.signal).toBeNull()
      expect(argv.slice(-7)).toEqual([
        role,
        'localhost:19092',
        'telemetry-java-client',
        'telemetry-java-topic',
        'telemetry-java-group',
        '5000',
        'active-close',
      ])
      expect(argv).not.toContain('--check')
      const cp = argv[argv.indexOf('--class-path') + 1].split(path.delimiter)
      expect(cp.map((file) => path.basename(file))).toEqual([
        'kafka-clients-4.3.1.jar',
        'slf4j-api-1.7.36.jar',
        'lz4-java-1.10.2.jar',
        'snappy-java-1.1.10.7.jar',
        'zstd-jni-1.5.6-10.jar',
      ])
      expect(argv[argv.length - 8]).toBe(
        path.join(path.dirname(runner), 'JavaTelemetryClient.java')
      )
    }
  )

  test('places the no-network readiness flag before role arguments', () => {
    const { result, argv } = invoke('client-check', 'consumer')
    expect(result.status).toBe(0)
    expect(argv.slice(-8, -6)).toEqual(['--check', 'consumer'])
    expect(argv.filter((value) => value === '--check')).toHaveLength(1)
  })

  test('rejects an unknown mode before invoking Java', () => {
    const { result, argv } = invoke('client-unknown')
    expect(result.status).toBe(2)
    expect(argv).toBeNull()
  })

  test('keeps the Java sources, pin lists and retained probe at their reviewed identities', () => {
    const { createHash } = require('crypto')
    const root = path.resolve(__dirname, '../../..')
    const fixture = path.join(root, 'scripts/e2e/telemetry')
    const digest = (file) => createHash('sha256').update(fs.readFileSync(file)).digest('hex')
    expect(digest(path.join(fixture, 'JavaTelemetryClient.java'))).toBe(
      '8c9254fd4e929ce95dd6b8d8cfbca8513f8ce8fe37d19d596421e4fa3e7736c3'
    )
    expect(digest(path.join(fixture, 'telemetryWireProbe.js'))).toBe(
      '139afdbec5034f7c1498b90306889fd918ae13097efee1ea9f435b03dcf9b1b1'
    )
    const source = fs.readFileSync(path.join(fixture, 'JavaTelemetryClient.java'), 'utf8')
    for (const preserved of [
      'gauge.double',
      'gauge.long',
      'sum.total',
      '42.5',
      '4242L',
      '7.0',
      'active-close',
    ])
      expect(source).toContain(preserved)
    const pins = Object.fromEntries(
      fs
        .readFileSync(path.join(fixture, 'interop.sha256'), 'utf8')
        .trim()
        .split('\n')
        .map((line) => line.split(/\s+/).reverse())
    )
    const script = fs.readFileSync(path.join(fixture, 'run.sh'), 'utf8')
    expect(Object.keys(pins)).toHaveLength(5)
    for (const [name, sha] of Object.entries(pins)) expect(script).toContain(`'${name}': '${sha}'`)
    const fetcher = fs.readFileSync(path.join(fixture, 'fetch-interop.sh'), 'utf8')
    for (const name of Object.keys(pins)) expect(fetcher).toContain(name)
    expect(fetcher).not.toMatch(/docker|--forceExit/)
  })
})

describe('broker cache retirement trace', () => {
  const { cacheRetirement } = require('../telemetry/cacheTrace')
  const uuid = '00112233-4455-6677-8899-aabbccddeeff'
  const registered = '172.18.0.3:9092-172.18.0.1:54321-3'
  const removing = (id) =>
    `TRACE Removing client connection id [${id}] from the client instance cache`
  const input = () => ({
    node: '1',
    localPort: '9092',
    uuid,
    since: '2026-11-07T10:00:00Z',
    completedAt: '2026-11-07T10:00:05Z',
    source: { sha256: 'a'.repeat(64) },
    get: {
      socketId: 1,
      node: '1',
      requestKey: 'r1',
      clientId: 'candidate',
      correlation: 7,
      uuid: '00000000-0000-0000-0000-000000000000',
      response: { errorCode: 0, uuid },
    },
    connect: {
      socketId: 1,
      node: '1',
      localAddress: '127.0.0.1',
      localPort: 54321,
      remoteAddress: '127.0.0.1',
      remotePort: 19092,
    },
    logs: {
      1: {
        text: `TRACE Completed request:RequestHeader(apiKey=GET_TELEMETRY_SUBSCRIPTIONS, clientId=candidate, correlationId=7) -- GetTelemetrySubscriptionsRequestData(clientInstanceId=00000000-0000-0000-0000-000000000000) with response:GetTelemetrySubscriptionsResponseData(clientInstanceId=${uuid}) from connection ${registered};totalTime:1\n${removing(registered)}`,
      },
      2: { text: '' },
      3: { text: '' },
    },
  })
  test('joins the captured Get, UUID and client endpoints through the exact server connection', () => {
    expect(cacheRetirement(input())).toMatchObject({
      connectionId: registered,
      connectionIdentity: { uuid, connectionId: registered, client: { localPort: 54321 } },
    })
  })
  test.each([
    [
      'a duplicate exact retirement',
      (i) => {
        i.logs[1].text += `\n${removing(registered)}`
      },
    ],
    [
      'another connection on the same listener',
      (i) => {
        i.logs[1].text = i.logs[1].text.replace(
          removing(registered),
          removing('172.18.0.3:9092-172.18.0.1:54322-4')
        )
      },
    ],
    [
      'another UUID',
      (i) => {
        i.uuid = '11223344-4455-6677-8899-aabbccddeeff'
      },
    ],
    [
      'another node',
      (i) => {
        i.logs[2] = i.logs[1]
        i.logs[1] = { text: '' }
      },
    ],
    [
      'a delayed not-found line',
      (i) => {
        i.logs[1].text += `\nTRACE Client connection id [${registered}] is not found in the client instance cache`
      },
    ],
    [
      'a truncated log',
      (i) => {
        i.logs[3].truncated = true
      },
    ],
    [
      'an unavailable log',
      (i) => {
        delete i.logs[2]
      },
    ],
    [
      'an incomplete episode',
      (i) => {
        i.completedAt = i.since
      },
    ],
    [
      'a wrong correlation',
      (i) => {
        i.get.correlation = 8
      },
    ],
  ])('rejects %s', (_name, change) => {
    const value = input()
    change(value)
    expect(() => cacheRetirement(value)).toThrow()
  })
})

describe('live telemetry scenario evidence accounting', () => {
  const evidence = require('../telemetry/evidence')
  const request = (extra) => ({
    type: 'request',
    requestKey: 'r1',
    apiKey: 72,
    apiVersion: 0,
    socketId: 1,
    terminating: false,
    response: { errorCode: 0 },
    ...extra,
  })
  const owners = (record) => ({ producer: { records: [record] } })

  test('allows only the exact request captured at a public-close boundary', () => {
    const r = request({ writeAt: 10, response: undefined })
    const transcript = {
      records: [r],
      sockets: [{ id: 1, closedAt: 13 }],
      closures: [{ at: 11, end: 12, pending: ['r1'] }],
      cancellations: [
        {
          requestKey: 'r1',
          apiKey: 72,
          socketId: 1,
          writeAt: 10,
          at: 11,
          end: 13,
          disposition: 'close-in-flight',
        },
      ],
    }
    expect(() => evidence.assertStreamAccounted({ producer: transcript })).not.toThrow()
    expect(() =>
      evidence.assertStreamAccounted({
        producer: {
          ...transcript,
          records: [
            ...transcript.records,
            request({ requestKey: 'r2', apiKey: 71, writeAt: 9, response: undefined }),
          ],
        },
      })
    ).toThrow('Unanswered')
    for (const field of [
      'requestKey',
      'apiKey',
      'socketId',
      'writeAt',
      'at',
      'end',
      'disposition',
    ]) {
      const bad = JSON.parse(JSON.stringify(transcript))
      bad.cancellations[0][field] = 'foreign'
      expect(() => evidence.assertStreamAccounted({ producer: bad })).toThrow()
    }
  })
  test('does not allow an unanswered final or all requests of a faulted socket implicitly', () => {
    expect(() =>
      evidence.assertStreamAccounted(owners(request({ terminating: true, response: undefined })))
    ).toThrow('Unanswered')
    expect(() =>
      evidence.assertStreamAccounted(owners(request({ response: undefined })), {
        faultedSockets: { producer: [1] },
      })
    ).toThrow('Unanswered')
  })

  test.each([
    [
      'an undeclared error code',
      request({ response: { errorCode: 118 } }),
      { errors: { producer: [117] } },
      'Undeclared error 118',
    ],
    [
      'an error declared for another owner',
      request({ response: { errorCode: 117 } }),
      { errors: { admin: [117] } },
      'Undeclared error 117',
    ],
    ['an unanswered normal Push', request({ response: undefined }), {}, 'Unanswered'],
    [
      'an unanswered Get off a faulted socket',
      request({ apiKey: 71, socketId: 3, response: undefined }),
      { faultedSockets: { producer: [2] } },
      'Unanswered',
    ],
  ])('rejects %s', (_name, record, allowed, message) => {
    expect(() => evidence.assertStreamAccounted(owners(record), allowed)).toThrow(message)
  })

  const corpus = () => ({
    count: 1000,
    expectedSha256: 'a',
    logSha256: 'a',
    handlerSha256: 'a',
    handlerEntries: 1000,
    rawCommitted: { 0: '334', 1: '333', 2: '333' },
    processedNext: { 0: '334', 1: '333', 2: '333' },
    rawEnd: { 0: '334', 1: '333', 2: '333' },
  })

  test('requires the durable log, handler set and raw commits to agree', () => {
    expect(() => evidence.assertCorpus(corpus())).not.toThrow()
    expect(() => evidence.assertCorpus({ ...corpus(), logSha256: 'b' })).toThrow(
      'Durable log differs'
    )
    expect(() => evidence.assertCorpus({ ...corpus(), handlerSha256: 'b' })).toThrow(
      'Handler set differs'
    )
    expect(() => evidence.assertCorpus({ ...corpus(), handlerEntries: 1001 })).toThrow(
      'Handler entries differ'
    )
    expect(() =>
      evidence.assertCorpus({ ...corpus(), rawCommitted: { 0: '300', 1: '333', 2: '333' } })
    ).toThrow('Raw commits differ from processed')
    expect(() =>
      evidence.assertCorpus({
        ...corpus(),
        rawCommitted: { 0: '334', 1: '333', 2: '333' },
        processedNext: { 0: '334', 1: '333', 2: '333' },
        rawEnd: { 0: '335', 1: '333', 2: '333' },
      })
    ).toThrow('Raw commits are not at the log end')
  })

  test.each(['telemetry-prefix', 'telemetry-java', 'telemetry-unsupported'])(
    'requires exactly the %s scenario in its lane',
    (group) => {
      expect(() => evidence.verifyEvidence(group, os.tmpdir(), [])).toThrow(
        'Scenario catalogue mismatch'
      )
      expect(() => evidence.verifyEvidence('telemetry-unknown', os.tmpdir(), [])).toThrow(
        'Unknown telemetry lane'
      )
    }
  )
})

describe('complete telemetry evidence controls', () => {
  const { assertCatalogue, assertCadence, assertJavaRows } = require('../telemetry/semantics')
  const pushes = [
    { owner: 'a', requestKey: 'r1' },
    { owner: 'a', requestKey: 'r2' },
  ]
  test('rejects an omitted, invented or duplicated accepted Push', () => {
    expect(() => assertCatalogue(pushes, pushes)).not.toThrow()
    for (const bad of [
      pushes.slice(0, 1),
      [...pushes, { owner: 'a', requestKey: 'r3' }],
      [pushes[0], pushes[0]],
    ])
      expect(() => assertCatalogue(bad, pushes)).toThrow('Incomplete Push catalogue')
  })
  test('rejects the first premature poll even when a later poll is on time', () => {
    expect(() => assertCadence([{ writeAt: 1100 }, { writeAt: 2100 }], 100, 1000)).not.toThrow()
    expect(() => assertCadence([{ writeAt: 200 }, { writeAt: 1100 }], 100, 1000)).toThrow(
      'Early telemetry request'
    )
  })
  test('rejects a Push before the full response-relative interval', () => {
    expect(() =>
      assertCadence([{ writeAt: 1000, response: { responseAt: 1050 } }, { writeAt: 2000 }], 0, 1000)
    ).toThrow('Early telemetry request')
  })
  const { javaRow: row } = require('../../../testHelpers/javaTelemetryArchive')
  const episode = {
    clientId: 'java-producer',
    closing: { closing: true, epochMs: 30 },
    closed: { closed: true, epochMs: 40 },
  }
  test('checks every Java row and the actual closed marker', () => {
    const rows = [row(), row(false, true), row(true, true)]
    expect(() => assertJavaRows('producer', rows, episode)).not.toThrow()
    for (const mutate of [
      (r) => {
        r[1].metrics[1].points[0].asDouble = '41.0'
      },
      (r) => {
        r[1].resources[2].attrs.push(['unexpected', 'string', 'value'])
      },
      (r) => {
        r[1].resources[2].droppedAttributes = 1
      },
      (r) => {
        r[1].metrics[2].res = 0
      },
      (r) => {
        r[1].metrics.shift()
      },
      (r) => {
        r[1].metrics.push(r[1].metrics[0])
      },
      (r) => {
        r[1].metrics.push({ ...r[1].metrics[0], name: 'org.apache.kafka.tf1.custom.extra' })
      },
    ]) {
      const bad = JSON.parse(JSON.stringify(rows))
      mutate(bad)
      expect(() => assertJavaRows('producer', bad, episode)).toThrow()
    }
    expect(() =>
      assertJavaRows('producer', rows, { ...episode, closed: { closed: false, epochMs: 40 } })
    ).toThrow()
  })
  describe('pinned Java admin checkpoint and replay', () => {
    const { createHash } = require('crypto')
    const { verifyJavaInterop } = require('../telemetry/evidence')
    const {
      JavaAdminHandshake,
      selectJavaCheckpoint,
      javaSampleSummary,
    } = require('../telemetry/semantics')
    const { canonicalUuid } = require('../../../testHelpers/telemetryFixtures')
    const digest = (bytes) => createHash('sha256').update(bytes).digest('hex')
    const clone = (value) => JSON.parse(JSON.stringify(value))

    const {
      createJavaInteropArchive: archive,
    } = require('../../../testHelpers/javaTelemetryArchive')

    test.each([false, true])(
      'verifies the complete version-2 scenario sidecar archive (admin final=%s)',
      (final) => {
        const a = archive(final)
        try {
          const { verifyScenario } = require('../telemetry/evidence')
          const { record, directory } = a
          const archiveRoot = 'case-case'
          const target = path.join(directory, archiveRoot)
          fs.mkdirSync(target)
          const files = []
          const retain = (relative, value) => {
            const bytes = Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value))
            const file = path.join(target, relative)
            fs.mkdirSync(path.dirname(file), { recursive: true })
            fs.writeFileSync(file, bytes)
            files.push({
              path: `${archiveRoot}/${relative}`,
              bytes: bytes.length,
              sha256: digest(bytes),
            })
          }
          const owners = {}
          record.pushes = []
          record.zeroPushes = []
          record.allowed = {}
          record.status = 'passed'
          record.run.line = '4.3.1'
          retain('oracles.json', {})
          const nodeOne = [...a.rows.producer]
          // Fixed OTLP sums, checked offline with the retained independent Java decoder.
          const rawHex = {
            producer:
              '0a5f125d125b0a336f72672e6170616368652e6b61666b612e70726f64756365722e636f6e6e656374696f6e2e6372656174696f6e2e746f74616c1a01313a210a1b11010000000000000019020000000000000031010000000000000010011801',
            consumer:
              '0a5f125d125b0a336f72672e6170616368652e6b61666b612e636f6e73756d65722e636f6e6e656374696f6e2e6372656174696f6e2e746f74616c1a01313a210a1b11010000000000000019020000000000000031010000000000000010011801',
            admin:
              '0a5c125a12580a306f72672e6170616368652e6b61666b612e61646d696e2e636f6e6e656374696f6e2e6372656174696f6e2e746f74616c1a01313a210a1b11010000000000000019020000000000000031010000000000000010011801',
          }
          for (const kind of ['producer', 'consumer', 'admin', 'share']) {
            const owner = `js-${kind}`
            const suffix = kind === 'share' ? 'consumer' : kind
            const raw = Buffer.from(rawHex[suffix], 'hex')
            const hash = digest(raw)
            const body = {
              dataBytes: raw.length,
              dataSha256: hash,
              parse: 'ok',
              unknownFieldBytes: 0,
              resourceMetricsCount: 1,
              metricsTotal: 1,
              pointsTotal: 1,
              metricsKept: 1,
              truncated: false,
              resources: [{ attrs: [], droppedAttributes: 0, hasResource: false, schemaUrl: '' }],
              metrics: [
                {
                  res: 0,
                  scope: 0,
                  scopeName: '',
                  scopeVersion: '',
                  scopeDroppedAttributes: 0,
                  name: `org.apache.kafka.${suffix}.connection.creation.total`,
                  unit: '1',
                  kind: 'SUM',
                  temporality: 'AGGREGATION_TEMPORALITY_DELTA',
                  monotonic: true,
                  points: [
                    {
                      attrs: [],
                      startNs: '1',
                      timeNs: '2',
                      flags: 0,
                      valueKind: 'AS_INT',
                      asInt: '1',
                    },
                  ],
                  pointsInMessage: 1,
                },
              ],
            }
            const uuid = record.results.uuids.js[kind]
            const get = {
              type: 'request',
              apiKey: 71,
              apiVersion: 0,
              requestKey: 'g1',
              clientId: `case-${owner}`,
              socketId: 1,
              uuid: '00000000-0000-0000-0000-000000000000',
              writeAt: 10,
              response: {
                ...a.transcripts[owner].records[0].response,
                uuid,
                subscriptionId: 1,
                telemetryMaxBytes: 4096,
                responseAt: 20,
              },
            }
            const requests = [get]
            retain(`${owner}/raw-${hash}.bin`, raw)
            retain(`${owner}/decoder-${hash}.json`, {
              rawSha256: hash,
              code: 0,
              signal: null,
              line: '4.3.1',
              stdout:
                JSON.stringify({ verified: true, line: '4.3.1' }) +
                '\n' +
                JSON.stringify(body) +
                '\n',
            })
            for (let index = 0; index < 3; index++) {
              const requestKey = `r${index + 2}`
              const terminating = index === 2
              const seq = nodeOne.length + 1
              const request = {
                type: 'request',
                apiKey: 72,
                apiVersion: 0,
                requestKey,
                socketId: 1,
                node: '1',
                clientId: `case-${owner}`,
                uuid,
                subscriptionId: 1,
                terminating,
                compressionType: 0,
                metricsBytes: raw.length,
                metricsSha256: hash,
                writeAt: 100 + index * 1000,
                response: { errorCode: 0, responseAt: 101 + index * 1000 },
              }
              requests.push(request)
              nodeOne.push({
                ...body,
                v: 1,
                node: '1',
                seq,
                clientId: `case-${owner}`,
                clientInstanceId: uuid,
                terminating,
                pushIntervalMs: 1000,
                tsMs: 5000 + seq,
              })
              retain(`${owner}/push-${requestKey}.bin`, raw)
              retain(`${owner}/decoded-${requestKey}.json`, {
                requestKey,
                uuid,
                node: '1',
                compressionType: 0,
                transmittedSha256: hash,
                transmittedBytes: raw.length,
                rawSha256: hash,
                rawBytes: raw.length,
                decoded: body,
                exportIdentity: { node: '1', seq },
              })
              record.pushes.push({ owner, requestKey })
            }
            retain(`${owner}/transcript.json`, {
              records: requests,
              failures: [],
              cleanup: { children: 0, timers: 0, stillOpen: [], attached: 0 },
            })
            owners[owner] = `${archiveRoot}/${owner}/transcript.json`
          }
          for (const [node, rows] of [
            ['1', nodeOne],
            ['2', a.rows.consumer],
            ['3', a.rows.admin],
          ])
            retain(
              `exports-${node}.jsonl`,
              Buffer.from(rows.map((r) => JSON.stringify(r) + '\n').join(''))
            )
          record.sidecars = { scenario: 'telemetry-java', root: archiveRoot, files, owners }
          expect(() => verifyScenario(record, directory)).not.toThrow()
          record.results.java.admin.normalExports++
          expect(() => verifyScenario(record, directory)).toThrow('Forged Java normal count')
        } finally {
          a.close()
        }
      }
    )

    test.each([false, true])(
      'replays a complete version-2 Java archive with optional admin final=%s',
      (final) => {
        const a = archive(final)
        try {
          expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).not.toThrow()
        } finally {
          a.close()
        }
      }
    )

    test('replays the exact Java subscription in any broker prefix order for every JS kind', () => {
      const a = archive()
      try {
        for (const [index, transcript] of Object.values(a.transcripts).entries()) {
          const prefixes = transcript.records[0].response.requestedMetrics
          transcript.records[0].response.requestedMetrics = [
            ...prefixes.slice(index + 1),
            ...prefixes.slice(0, index + 1),
          ].reverse()
        }
        const before = clone(a.transcripts)
        expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).not.toThrow()
        expect(a.transcripts).toEqual(before)
      } finally {
        a.close()
      }
    })

    test.each(['producer', 'consumer', 'admin', 'share'])(
      'rejects an altered Java subscription on any successful Get for JS %s',
      (kind) => {
        const a = archive()
        try {
          const transcript = a.transcripts[`js-${kind}`]
          const first = transcript.records[0]
          const prefixes = first.response.requestedMetrics
          const altered = clone(first)
          transcript.records.push(altered)
          for (const requestedMetrics of [
            prefixes.slice(1),
            prefixes.filter((p) => p !== 'org.apache.kafka.admin.connection.creation.total'),
            prefixes.filter((p) => p !== 'org.apache.kafka.admin.client.connection.creation.total'),
            [...prefixes, 'org.apache.kafka.'],
            [...prefixes, prefixes[0]],
            prefixes.map((p, i) => (i === 0 ? prefixes[1] : p)),
            prefixes.map((p) => p.replace('admin.client.', 'admin-client.')),
          ]) {
            altered.response.requestedMetrics = requestedMetrics
            expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).toThrow(
              'Wrong narrow Java requested metrics'
            )
          }
          altered.response.requestedMetrics = [...prefixes].reverse()
          expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).not.toThrow()
        } finally {
          a.close()
        }
      }
    )

    test.each([
      [
        'old format',
        (a) => {
          a.record.results.javaEvidenceVersion = 1
        },
        'version 2',
      ],
      [
        'another client version',
        (a) => {
          a.record.results.provenance.clientVersion = '4.4.0'
        },
        'Unqualified Java client version',
      ],
      [
        'wrong jar',
        (a) => {
          a.record.results.provenance.cache[0].sha256 = '0'.repeat(64)
        },
        'Wrong Java pinned input catalogue',
      ],
      [
        'wrong source',
        (a) => {
          a.record.results.provenance.sourceSha256 = '0'.repeat(64)
          a.record.fixture.clientSourceSha256 = '0'.repeat(64)
        },
        'Wrong Java candidate source',
      ],
      [
        'bare final switch',
        (a) => {
          delete a.record.results.java.admin.checkpoint
          a.record.results.java.admin.finalRequired = false
        },
        'Missing admin checkpoint/cessation',
      ],
      [
        'forged normal count',
        (a) => {
          a.record.results.java.admin.normalExports = 3
        },
        'Forged Java normal count',
      ],
      [
        'forged final count',
        (a) => {
          a.record.results.java.admin.finalExports = 1
        },
        'Forged Java final count',
      ],
      [
        'wrong command row hash',
        (a) => {
          a.record.results.java.admin.checkpoint.command.raw =
            a.record.results.java.admin.checkpoint.command.raw.replace(
              a.rows.admin[1].dataSha256,
              '0'.repeat(64)
            )
        },
        'Wrong admin close command',
      ],
      [
        'negative exit interval',
        (a) => {
          a.record.results.children.admin.exitAt = 299
        },
        'Invalid Java close-to-exit interval',
      ],
      [
        'short drain',
        (a) => {
          a.record.results.java.admin.cessation.drain.pop()
        },
        'Short admin drain',
      ],
      [
        'short quiet',
        (a) => {
          a.record.results.java.admin.cessation.quiet.pop()
        },
        'Short admin quiet',
      ],
      [
        'untimed quiet',
        (a) => {
          delete a.record.results.java.admin.cessation.quiet[3].at
        },
        'Incomplete admin timed capture',
      ],
      [
        'missing node',
        (a) => {
          fs.unlinkSync(path.join(a.directory, 'exports-2.jsonl'))
        },
        '',
      ],
      [
        'missing capture node',
        (a) => {
          delete a.record.results.java.admin.checkpoint.proof.nodes[2]
        },
        'Missing Java node capture',
      ],
      [
        'stderr',
        (a) => {
          a.record.results.children.admin.stderr = 'unexpected failure'
        },
        'Unexpected Java stderr',
      ],
      [
        'overflow',
        (a) => {
          a.record.results.children.admin.overflow = true
        },
        'Java output overflow',
      ],
      [
        'killed child',
        (a) => {
          a.record.results.children.admin.signal = 'SIGKILL'
        },
        '',
      ],
      [
        'failed close',
        (a) => {
          a.record.results.children.admin.code = 1
        },
        'Java child did not exit naturally',
      ],
      [
        'undrained pipes',
        (a) => {
          a.record.results.children.admin.pipesDrained = false
        },
        'Java pipes not drained',
      ],
      [
        'surviving descendant',
        (a) => {
          a.record.results.children.admin.liveDescendants = [1]
        },
        'Surviving Java descendant',
      ],
      [
        'missing producer final',
        (a) => {
          a.rows.producer.pop()
          a.record.results.java.producer.finalExports = 0
          a.record.results.java.producer.exports.pop()
          fs.writeFileSync(
            path.join(a.directory, 'exports-1.jsonl'),
            a.rows.producer.map((r) => JSON.stringify(r) + '\n').join('')
          )
        },
        'Missing Java final',
      ],
      [
        'admin policy for producer',
        (a) => {
          a.record.results.java.producer.closePolicy = 'preclose-checkpoint-v1'
        },
        'Wrong Java close policy',
      ],
      [
        'changed Get selection',
        (a) => {
          a.transcripts['js-admin'].records[0].response.requestedMetrics.pop()
        },
        '',
      ],
      [
        'early subscription removal',
        (a) => {
          a.record.results.subscription.deletion.startedAt = 1000
        },
        'Java subscription removed before cessation',
      ],
    ])('rejects %s at the intended replay gate', (_name, mutate, diagnostic) => {
      const a = archive()
      try {
        mutate(a)
        expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).toThrow(diagnostic)
      } finally {
        a.close()
      }
    })

    test.each([
      [
        'three metrics',
        (r) => {
          r[1].metrics.pop()
        },
      ],
      [
        'JS admin name',
        (r) => {
          r[1].metrics[0].name = 'org.apache.kafka.admin.connection.creation.total'
        },
      ],
      [
        'wrong Java name',
        (r) => {
          r[1].metrics[0].name = 'org.apache.kafka.admin.client.connection.creation.rate'
        },
      ],
      [
        'duplicate counter',
        (r) => {
          r[1].metrics.push(r[1].metrics[0])
        },
      ],
      [
        'duplicate resource',
        (r) => {
          r[1].metrics[2].res = 0
        },
      ],
      [
        'duplicate point',
        (r) => {
          r[1].metrics[1].points.push(r[1].metrics[1].points[0])
        },
      ],
      [
        'double bits',
        (r) => {
          r[1].metrics[1].points[0].asDoubleBits = '0'.repeat(16)
        },
      ],
      [
        'integer value',
        (r) => {
          r[1].metrics[2].points[0].asInt = '4243'
        },
      ],
      [
        'sum history',
        (r) => {
          r[1].metrics[3].points[0].asDouble = '7'
        },
      ],
      [
        'foreign UUID',
        (r) => {
          r[1].clientInstanceId = '10112233-4455-6677-8899-aabbccddee03'
        },
      ],
    ])('never releases on %s', async (_name, mutate) => {
      const a = archive()
      try {
        const rows = clone(a.rows.admin)
        mutate(rows)
        const ready = JSON.parse(a.record.results.children.admin.markers[2].line)
        expect(() => selectJavaCheckpoint(rows, ready, { clientId: 'case-java-admin' })).toThrow()
      } finally {
        a.close()
      }
    })

    /** @param {object} a archive inputs @returns {void} updates byte receipts without changing cursors */
    const reseal = (a) => {
      for (const rows of Object.values(a.rows))
        fs.writeFileSync(
          path.join(a.directory, `exports-${rows[0].node}.jsonl`),
          rows.map((r) => JSON.stringify(r) + '\n').join('')
        )
      const admin = a.record.results.java.admin
      for (const receipt of [
        admin.checkpoint.proof,
        ...admin.cessation.drain,
        ...admin.cessation.quiet,
      ]) {
        for (const node of ['1', '2', '3']) {
          const bytes = Buffer.from(
            Object.values(a.rows)
              .find((r) => r[0].node === node)
              .slice(0, receipt.cursors[node])
              .map((r) => JSON.stringify(r) + '\n')
              .join('')
          )
          receipt.nodes[node] = { bytes: bytes.length, sha256: digest(bytes) }
        }
      }
      for (const role of ['producer', 'consumer', 'admin']) {
        const java = a.record.results.java[role]
        const child = a.record.results.children[role]
        java.timing = javaSampleSummary(a.rows[role])
        java.normalExports = a.rows[role].filter((r) => !r.terminating).length
        java.finalExports = a.rows[role].filter((r) => r.terminating).length
        java.exports = a.rows[role].map(({ node, seq, terminating, dataSha256 }) => ({
          node,
          seq,
          terminating,
          dataSha256,
        }))
        child.stdout = child.markers.map((m) => m.line + '\n').join('')
        java.markers = child.markers
        java.stdout = child.stdout
      }
    }

    test.each([
      [
        'stale checkpoint',
        (a) => {
          const m = a.record.results.children.admin.markers[2]
          const f = JSON.parse(m.line)
          f.epochMs = 250
          m.line = JSON.stringify(f)
        },
        'Missing fresh admin checkpoint',
      ],
      [
        'future checkpoint',
        (a) => {
          const m = a.record.results.children.admin.markers[2]
          const f = JSON.parse(m.line)
          f.epochMs = 280
          m.line = JSON.stringify(f)
        },
        'Admin epoch order',
      ],
      [
        'duplicate ready',
        (a) => {
          const m = a.record.results.children.admin.markers
          m.splice(3, 0, m[2])
        },
        'Missing or duplicate Java closeReady',
      ],
      [
        'missing release',
        (a) => {
          a.record.results.children.admin.markers.splice(3, 1)
        },
        'Missing or duplicate Java closeReleased',
      ],
      [
        'reordered markers',
        (a) => {
          const m = a.record.results.children.admin.markers
          ;[m[3].line, m[4].line] = [m[4].line, m[3].line]
          a.record.results.java.admin.closeToExitMs = 50
        },
        'Admin checkpoint marker order',
      ],
      [
        'late collection',
        (a) => {
          a.rows.admin[1].metrics[0].points[0].timeNs = '311000000'
        },
        'Sample collected after Java close',
      ],
      [
        'two admin finals',
        (a) => {
          a.rows.admin.push({ ...clone(a.rows.admin[2]), seq: 4, tsMs: 330 })
          for (const r of [
            ...a.record.results.java.admin.cessation.drain,
            ...a.record.results.java.admin.cessation.quiet,
          ])
            r.cursors[3] = 4
        },
        'Two admin finals',
      ],
      [
        'final before close',
        (a) => {
          for (const m of a.rows.admin[2].metrics) m.points[0].timeNs = '299000000'
        },
        'Final outside Java close episode',
      ],
      [
        'collection after final',
        (a) => {
          for (const m of a.rows.admin[1].metrics) m.points[0].timeNs = '306000000'
        },
        'Further collection after admin final',
      ],
      [
        'reused sequence',
        (a) => {
          a.rows.admin[1].seq = 1
        },
        'sequence or node mismatch',
      ],
      [
        'activity during quiet',
        (a) => {
          const late = clone(a.rows.admin[1])
          late.seq = 4
          late.tsMs = 2400
          a.rows.admin.push(late)
          for (const r of a.record.results.java.admin.cessation.quiet.slice(1)) r.cursors[3] = 4
        },
        'Admin activity during quiet window',
      ],
    ])('rejects resealed %s at its diagnostic', (_name, mutate, diagnostic) => {
      const a = archive(true)
      try {
        mutate(a)
        reseal(a)
        expect(() => verifyJavaInterop(a.record, a.directory, a.transcripts)).toThrow(diagnostic)
      } finally {
        a.close()
      }
    })

    test('keeps the KafkaJS admin spelling on the real collector', () => {
      const TelemetryMetrics = require('../../../src/telemetry/metrics')
      const metrics = new TelemetryMetrics({ kind: 'admin' })
      metrics.observeConnection({})
      const subscription = {
        revision: 1n,
        requestedMetrics: ['org.apache.kafka.admin.connection.creation.total'],
        deltaTemporality: true,
      }
      metrics.select(subscription)
      const points = metrics.snapshot(subscription).points
      expect(points).toHaveLength(1)
      expect(points[0]).toMatchObject({
        name: 'org.apache.kafka.admin.connection.creation.total',
        type: 'sum',
        unit: '1',
        value: 1n,
      })
    })

    test.each(['old sample', 'broker time only', 'one normal'])(
      'does not acknowledge %s',
      (mode) => {
        const a = archive()
        try {
          const rows = clone(a.rows.admin)
          if (mode === 'one normal') rows.pop()
          else for (const m of rows[1].metrics) m.points[0].timeNs = '200000000'
          if (mode === 'broker time only') rows[1].tsMs = 999999
          const ready = JSON.parse(a.record.results.children.admin.markers[2].line)
          expect(selectJavaCheckpoint(rows, ready, { clientId: 'case-java-admin' })).toBeUndefined()
        } finally {
          a.close()
        }
      }
    )

    test.each([
      'valid',
      'early exit',
      'exit during capture',
      'source timeout',
      'malformed row',
      'wrong ready UUID',
    ])('joins the parent handshake for %s', async (mode) => {
      const a = archive()
      const writes = []
      let exit
      const done = new Promise((resolve) => {
        exit = resolve
      })
      let captureCancelled = false
      let pending = 0
      try {
        const childRecord = a.record.results.children.admin
        const marker = (key) =>
          childRecord.markers
            .map((r) => ({ ...r, fields: JSON.parse(r.line) }))
            .find((m) => (key === 'clientInstanceId' ? m.fields.closed === false : m.fields[key]))
        if (mode === 'wrong ready UUID')
          marker('closeReady').fields.clientInstanceId = 'x'.repeat(22)
        const ready = marker('closeReady')
        if (mode === 'wrong ready UUID') ready.fields.clientInstanceId = 'x'.repeat(22)
        const handshake = new JavaAdminHandshake({
          child: {
            marker: (key) => (key === 'closeReady' ? ready : marker(key)),
            done: mode === 'early exit' ? Promise.resolve({ code: 0 }) : done,
          },
          signal: new AbortController().signal,
          clientId: 'case-java-admin',
          now: () => 261,
          find: async (signal, _label, _ms, lookup) => {
            pending++
            try {
              await Promise.resolve()
              if (signal.aborted) throw signal.reason
              if (mode === 'source timeout') throw new Error('source timeout')
              const found = await lookup(signal)
              if (!found) throw new Error('checkpoint timeout')
              return found
            } finally {
              pending--
            }
          },
          capture: async (signal) => {
            if (mode === 'exit during capture') {
              exit({ code: 0 })
              await Promise.resolve()
              captureCancelled = signal.aborted
            }
            return a.capture(260, true)
          },
          rowsOf: (id) => {
            expect(id).toBe(canonicalUuid(ready.fields.clientInstanceId))
            const rows = clone(a.rows.admin)
            if (mode === 'malformed row') rows[1].metrics.pop()
            return rows
          },
          send: async (raw) => {
            writes.push(raw)
          },
        })
        if (mode === 'valid') {
          await expect(handshake.run()).resolves.toMatchObject({
            command: { raw: a.record.results.java.admin.checkpoint.command.raw },
          })
          expect(writes).toHaveLength(1)
        } else {
          await expect(handshake.run()).rejects.toThrow()
          expect(writes).toHaveLength(0)
        }
        if (mode === 'exit during capture') expect(captureCancelled).toBe(true)
        expect(pending).toBe(0)
      } finally {
        a.close()
      }
    })
  })
})

describe('physical telemetry absence controls', () => {
  const { ordinaryOwnership } = require('../telemetry/semantics')
  test('rejects an additional socket that sent only setup frames', () => {
    const identity = { owner: 'producer', clientId: 'foreground' }
    const baseline = {
      owner: 'producer',
      records: [
        { type: 'request', owner: 'producer', clientId: 'foreground', apiKey: 18, socketId: 1 },
      ],
      sockets: [{ id: 1, node: '1', kind: 'normal', foregroundBootstrap: true }],
    }
    expect(ordinaryOwnership(baseline, identity)).toEqual(['1:bootstrap'])
    for (const kind of ['undecided', 'normal', 'telemetry'])
      expect(() =>
        ordinaryOwnership(
          {
            ...baseline,
            sockets: [...baseline.sockets, { id: 2, node: '1', kind }],
          },
          identity
        )
      ).toThrow()
  })
})

describe('raw share acknowledgement evidence', () => {
  const { confirmedDecisions } = require('../telemetry/shareEvidence')
  const Encoder = require('../../../src/protocol/encoder')
  const request = require('../../../src/protocol/requests/shareAcknowledge/fixtures/java/shareAcknowledgeRequest-v2-uniform10.json')
  const response = require('../../../src/protocol/requests/shareAcknowledge/fixtures/java/shareAcknowledgeResponse-v2-mixed.json')
  const frame = (bytes) => new Encoder().writeInt32(bytes.length).writeBuffer(bytes).buffer
  const raw = () => ({
    requestHex: frame(
      new Encoder()
        .writeInt16(79)
        .writeInt16(2)
        .writeInt32(7)
        .writeString('tap')
        .writeTaggedFields([])
        .writeBuffer(Buffer.from(request.hex, 'hex')).buffer
    ).toString('hex'),
    responseHex: frame(
      new Encoder()
        .writeInt32(7)
        .writeTaggedFields([])
        .writeBuffer(Buffer.from(response.hex, 'hex')).buffer
    ).toString('hex'),
    responseAt: 12,
  })
  test('joins original request ranges and successful broker partition responses without losing int64 precision', () => {
    const decisions = confirmedDecisions([raw()], 'share-group')
    expect(decisions.map((d) => [d.offset, d.type])).toEqual(
      Array.from({ length: 10 }, (_, i) => [String(9007199254740993n + BigInt(i)), 1])
    )
  })
  test('rejects a foreign correlation and refuses unsuccessful broker confirmations', () => {
    const foreign = raw()
    const bytes = Buffer.from(foreign.responseHex, 'hex')
    bytes.writeInt32BE(8, 4)
    foreign.responseHex = bytes.toString('hex')
    expect(() => confirmedDecisions([foreign], 'share-group')).toThrow()
    const refused = raw()
    const error = Buffer.from(refused.responseHex, 'hex')
    error.writeInt16BE(121, 13)
    refused.responseHex = error.toString('hex')
    expect(confirmedDecisions([refused], 'share-group')).toEqual([])
  })
})

describe('custom metric archive conclusions', () => {
  const { verifyCustom } = require('../telemetry/evidence')
  const fixture = () => {
    const sample = (index, values, startNs = '1') => ({
      request: {
        requestKey: `r${index}`,
        apiKey: 72,
        index,
        response: { errorCode: 0 },
        metricsBytes: 10,
      },
      exportIdentity: { node: '1', seq: index / 10 },
      decoded: {
        metrics: Object.entries(values).map(([name, value]) => ({
          name: `com.example.${name}`,
          unit: '1',
          kind: name === 'total' ? 'SUM' : 'GAUGE',
          ...(name === 'total'
            ? { monotonic: true, temporality: 'AGGREGATION_TEMPORALITY_DELTA' }
            : {}),
          points: [
            {
              attrs: [['series', 'string', 'live']],
              startNs,
              timeNs: '200',
              valueKind: name === 'total' ? 'AS_INT' : 'AS_DOUBLE',
              ...(name === 'total' ? { asInt: value } : { asDouble: value }),
              ...(name === 'zero'
                ? { asDoubleBits: '0' }
                : name === 'negative' && value === '-2.5'
                  ? { asDoubleBits: 'c004000000000000' }
                  : {}),
            },
          ],
        })),
      },
    })
    const samples = [
      sample(10, { anchor: '1.0', zero: '0.0', negative: '-2.5', total: '9007199254740993' }),
      sample(20, { anchor: '1.0', zero: '6.25', negative: '-3.5', total: '9' }),
      sample(30, { anchor: '1.0', zero: '6.25', negative: '-3.5', total: '0' }),
      sample(40, { anchor: '1.0', negative: '-3.5' }),
      sample(50, { anchor: '1.0', negative: '-3.5', total: '1' }, '100'),
    ]
    for (const sample of samples) {
      Object.assign(sample.decoded, {
        resourceMetricsCount: 1,
        resources: [{ attrs: [], droppedAttributes: 0 }],
        metricsTotal: sample.decoded.metrics.length,
        metricsKept: sample.decoded.metrics.length,
        pointsTotal: sample.decoded.metrics.length,
      })
      for (const metric of sample.decoded.metrics)
        Object.assign(metric, { res: 0, pointsInMessage: 1 })
    }
    const results = {
      firstRequestKey: 'r10',
      update: { updateFence: 15, requestKeys: ['r20', 'r30'], states: ['updated', 'following'] },
      removal: {
        requestKey: 'r40',
        removeFence: 35,
        cursor: { 1: 3 },
        names: ['com.example.anchor', 'com.example.negative'],
      },
      readded: { requestKey: 'r50', readdFence: 45, startNs: '100', asInt: '1' },
      unregisterFence: 55,
    }
    return {
      results,
      samples: Object.fromEntries(samples.map((s) => [`producer:${s.request.requestKey}`, s])),
      transcript: { records: samples.map((s) => s.request) },
    }
  }
  test('replays update, removal and new-origin fences from the complete sample stream', () => {
    const { results, samples, transcript } = fixture()
    expect(() => verifyCustom(results, samples, transcript)).not.toThrow()
  })
  test.each([
    'changed-update',
    'missing-update',
    'stale-removal',
    'reused-origin',
    'contradicted-result',
  ])('rejects %s', (change) => {
    const { results, samples, transcript } = fixture()
    if (change === 'changed-update')
      samples['producer:r20'].decoded.metrics[1].points[0].asDouble = '8.0'
    if (change === 'missing-update') results.update.requestKeys.pop()
    if (change === 'stale-removal')
      samples['producer:r40'].decoded.metrics.push(samples['producer:r30'].decoded.metrics.at(-1))
    if (change === 'reused-origin')
      samples['producer:r50'].decoded.metrics.at(-1).points[0].startNs = '1'
    if (change === 'contradicted-result') results.removal.names.push('com.example.zero')
    expect(() => verifyCustom(results, samples, transcript)).toThrow()
  })
})

describe('telemetry churn evidence', () => {
  const { verifyEvidence } = require('../telemetry/evidence')

  test('knows the soak lane and refuses an unknown one with a different diagnostic', () => {
    expect(() => verifyEvidence('telemetry-soak', '/', [])).toThrow('Scenario catalogue mismatch')
    expect(() => verifyEvidence('telemetry-nonexistent', '/', [])).toThrow('Unknown telemetry lane')
  })
})

describe('segmented evidence in the cleanup manifest', () => {
  const crypto = require('crypto')
  const { CiOwnership } = require('../telemetry/ci')
  const { verifyCleanup } = require('../telemetry/evidence')
  const { SEGMENT_FORMAT, segmentCatalogue } = require('../../../testHelpers/telemetrySegments')
  let root
  let owner
  const sha = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex')
  const archive = (
    segments = segmentCatalogue('telemetry-shutdown').length,
    format = SEGMENT_FORMAT
  ) => {
    const dir = path.join(owner.directory, 'case-telemetry-shutdown-abc')
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(
      path.join(dir, 'index.json'),
      JSON.stringify({
        format,
        scenario: 'telemetry-shutdown',
        segments: Array.from({ length: segments }, (_, index) => ({ id: `s${index}` })),
      })
    )
    const record = { sidecars: { format, root: 'case-telemetry-shutdown-abc' } }
    fs.writeFileSync(
      path.join(path.dirname(owner.receiptFile), 'telemetry-shutdown.jsonl'),
      JSON.stringify(record) + '\n'
    )
  }
  const finalize = () => {
    const receipt = {
      project: owner.project,
      compose: owner.file,
      preflightPassed: true,
      removalVerified: true,
      journalComplete: true,
      startedAt: 'start',
      removalProof: { containers: [], networks: [], volumes: [] },
      ownedRemovalProof: { containers: [], networks: [], volumes: [] },
    }
    owner.save(receipt)
    owner.finalize(receipt)
    return JSON.parse(fs.readFileSync(path.join(owner.directory, 'cleanup-manifest.json')))
  }
  const verify = () =>
    verifyCleanup(owner.directory, path.dirname(owner.receiptFile), owner.project)

  beforeEach(() => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), 'segment-manifest-'))
    owner = new CiOwnership({
      env: {
        CI: 'true',
        COMPOSE_PROJECT_NAME: 'telemetry-1-1-1',
        COMPOSE_FILE: 'docker-compose.telemetry.yml',
        TELEMETRY_EVIDENCE_DIR: path.join(root, 'sink'),
        KAFKA_VERSION: '4.3.1',
      },
      docker: () => '',
    })
    owner.receiptFile = path.join(root, 'stamps', 'ownership.json')
    fs.mkdirSync(owner.directory, { recursive: true })
    fs.mkdirSync(path.dirname(owner.receiptFile), { recursive: true })
  })
  afterEach(() => fs.rmSync(root, { recursive: true, force: true }))

  test('names every segment index with its digest, format and count', () => {
    archive()
    const manifest = finalize()
    const bytes = fs.readFileSync(
      path.join(owner.directory, 'case-telemetry-shutdown-abc/index.json')
    )
    expect(manifest.segmented).toEqual([
      {
        path: 'case-telemetry-shutdown-abc/index.json',
        bytes: bytes.length,
        sha256: sha(bytes),
        format: SEGMENT_FORMAT,
        scenario: 'telemetry-shutdown',
        segments: segmentCatalogue('telemetry-shutdown').length,
      },
    ])
    expect(() => verify()).not.toThrow()
  })

  test('lists no index for a run without segmented archives', () => {
    expect(finalize().segmented).toEqual([])
    expect(() => verify()).not.toThrow()
  })

  test.each([
    [
      'a stamped segmented record whose index the manifest omits',
      'Segment index catalogue differs',
      (manifest) => {
        manifest.segmented = []
      },
    ],
    [
      'an index that changed after it was listed',
      'Segment index digest differs',
      (manifest) => {
        manifest.segmented[0].sha256 = 'f'.repeat(64)
      },
    ],
    [
      'an index of another format',
      'Segment index format differs',
      (manifest) => {
        manifest.segmented[0].format = 'legacy'
      },
    ],
    [
      'an index with fewer segments than the schedule',
      'Segment index count differs from the schedule',
      (manifest) => {
        manifest.segmented[0].segments = 87
      },
    ],
  ])('rejects %s', (_name, diagnostic, change) => {
    archive()
    const manifest = finalize()
    change(manifest)
    fs.writeFileSync(path.join(owner.directory, 'cleanup-manifest.json'), JSON.stringify(manifest))
    expect(() => verify()).toThrow(diagnostic)
  })
})

describe('quiet-window resource identities', () => {
  const { verifyQuietResources } = require('../telemetry/evidence')
  /** Baseline and final readings of a case that left exactly what it found. */
  const readings = () => {
    const reading = () => ({
      activeResources: { Timeout: 2, TCPWRAP: 0 },
      identities: { openSockets: [], pending: [], undischarged: [] },
      resources: { case: {}, quiet: {}, unknown: { Timeout: [4, 9] } },
      registrations: { process: { id: 1, events: { exit: [2], warning: [3] } } },
    })
    return { baseline: reading(), final: reading() }
  }
  const verify = (change = () => {}) => {
    const input = readings()
    change(input)
    return () => verifyQuietResources(input)
  }

  test('accepts a case that left exactly the baseline identities', () => {
    expect(verify()).not.toThrow()
    expect(verify(({ final }) => (final.resources.unknown.Timeout = [9]))).not.toThrow()
  })

  test.each([
    [
      'a same-count substituted timer',
      ({ final }) => (final.resources.unknown.Timeout = [4, 12]),
      'An unknown-owner resource created during the case survives',
    ],
    [
      'a surviving unknown-owner handle',
      ({ final }) => (final.resources.unknown.TCPWRAP = [30]),
      'An unknown-owner resource created during the case survives',
    ],
    [
      'a surviving case timer',
      ({ final }) => (final.resources.case = { Timeout: [17] }),
      'A case resource survives the quiet window',
    ],
    [
      'a surviving quiet-window timer',
      ({ final }) => (final.resources.quiet = { Timeout: [18] }),
      'A quiet resource survives the quiet window',
    ],
    [
      'a duplicate listener registration',
      ({ final }) => (final.registrations.process.events.exit = [2, 2]),
      'Listener registrations differ from the baseline',
    ],
    [
      'a substituted listener at the same count',
      ({ final }) => (final.registrations.process.events.warning = [5]),
      'Listener registrations differ from the baseline',
    ],
    [
      'a pending public call',
      ({ final }) => (final.identities.pending = [3]),
      'Owned resources survive the quiet window',
    ],
    [
      'a missing identity source',
      ({ baseline }) => delete baseline.identities.pending,
      'Required resource source catalogue differs',
    ],
    [
      'a missing role source',
      ({ final }) => delete final.resources.quiet,
      'Required resource role catalogue differs',
    ],
    [
      'a missing registration source',
      ({ final }) => delete final.registrations,
      'Required registration source differs',
    ],
    [
      'a changed event-loop count',
      ({ final }) => (final.activeResources.Timeout = 3),
      'Quiet resources differ',
    ],
  ])('refuses %s', (_name, change, message) => {
    expect(verify(change)).toThrow(message)
  })
})

describe('subscription deletion final telemetry outcome', () => {
  const { assertStreamAccounted } = require('../telemetry/evidence')
  const uuid = '11223344-5566-7788-9900-aabbccddeeff'
  const fixture = () => {
    const request = (apiKey, requestKey, writeAt, responseAt, fields) => ({
      type: 'request',
      apiKey,
      apiVersion: 0,
      requestKey,
      writeAt,
      socketId: 2,
      node: '1',
      uuid,
      clientId: 'candidate',
      ...fields,
      response: { errorCode: 0, responseAt, ...fields.response },
    })
    const entries = {
      metrics: 'com.example.',
      'interval.ms': '1000',
      match: 'client_id=^candidate$',
    }
    const resource = { resourceType: 16, resourceName: 'subscription', errorCode: 0 }
    return {
      transcript: {
        records: [
          request(71, 'r1', 10, 11, {
            response: {
              uuid,
              subscriptionId: -7,
              pushIntervalMs: 1000,
              requestedMetrics: ['com.example.'],
            },
          }),
          request(72, 'r2', 1011, 1012, { subscriptionId: -7, terminating: false }),
          request(72, 'r3', 1201, 1202, {
            subscriptionId: -7,
            terminating: true,
            response: { errorCode: 117 },
          }),
        ],
        sockets: [{ id: 2, closedAt: 1204 }],
        closures: [{ at: 1200, end: 1203, pending: [] }],
      },
      receipt: {
        name: 'subscription',
        entries,
        createdAt: 1,
        readback: {
          ...resource,
          configEntries: Object.entries(entries).map(([configName, configValue]) => ({
            configName,
            configValue,
          })),
        },
        deletion: {
          startedAt: 1100,
          responseAt: 1101,
          response: { resources: [resource] },
          listedAt: 1102,
          listing: { resources: [] },
        },
      },
    }
  }
  const verify = ({ transcript, receipt }) =>
    assertStreamAccounted(
      { producer: transcript },
      { errors: { producer: [117] } },
      { subscriptionDeletions: { producer: receipt } }
    )
  test('qualifies only the current subscription final after verified resource deletion', () => {
    const { transcript, receipt } = fixture()
    expect(() =>
      assertStreamAccounted(
        { producer: transcript },
        {},
        {
          subscriptionDeletions: { producer: receipt },
        }
      )
    ).not.toThrow()
  })
  test.each([
    [
      'missing deletion receipt',
      (f) => {
        delete f.receipt
      },
    ],
    [
      'failed deletion',
      (f) => {
        f.receipt.deletion.response.resources[0].errorCode = 7
      },
    ],
    [
      'resource still listed',
      (f) => {
        f.receipt.deletion.listing.resources.push({ type: 16, name: 'subscription' })
      },
    ],
    [
      'deletion after close',
      (f) => {
        f.receipt.deletion.listedAt = 1201
      },
    ],
    [
      'foreign readback',
      (f) => {
        f.receipt.readback.resourceName = 'foreign'
      },
    ],
    [
      'foreign subscription',
      (f) => {
        f.transcript.records[2].subscriptionId = -8
      },
    ],
    [
      'foreign UUID',
      (f) => {
        f.transcript.records[2].uuid = '22334455-6677-8899-0011-aabbccddeeff'
      },
    ],
    [
      'foreign socket',
      (f) => {
        f.transcript.records[2].socketId = 3
      },
    ],
    [
      'outside close boundary',
      (f) => {
        f.transcript.records[2].writeAt = 1199
      },
    ],
    [
      'no successful preceding Push',
      (f) => {
        f.transcript.records.splice(1, 1)
      },
    ],
    [
      'refresh after final',
      (f) => {
        f.transcript.records.push({ ...f.transcript.records[0], requestKey: 'r4', writeAt: 1203 })
      },
    ],
    [
      'duplicate final',
      (f) => {
        f.transcript.records.push({ ...f.transcript.records[2], requestKey: 'r4' })
      },
    ],
  ])('rejects %s despite an owner-wide 117 allowance', (_name, mutate) => {
    const value = fixture()
    mutate(value)
    expect(() => verify(value)).toThrow('Unqualified final subscription error')
  })
})

describe('Java node export capture', () => {
  const crypto = require('crypto')
  const {
    assertJavaCaptures,
    captureJavaExports,
    readNodeExports,
  } = require('../telemetry/semantics')
  const { TelemetryExportReader } = require('../../../testHelpers/telemetryFixtures')
  const { createJavaInteropArchive } = require('../../../testHelpers/javaTelemetryArchive')
  const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex')
  const line = (node, seq) => JSON.stringify({ node, seq }) + '\n'
  /** @returns {string} an evidence directory where node 3 has not exported yet */
  const directory = () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'java-capture-'))
    fs.writeFileSync(path.join(dir, 'exports-1.jsonl'), line(1, 1))
    fs.writeFileSync(path.join(dir, 'exports-2.jsonl'), line(2, 1))
    return dir
  }
  /** @returns {object} a capture receipt over the given per-node byte prefixes */
  const receipt = (prefixes) => ({
    nodes: Object.fromEntries(
      Object.entries(prefixes).map(([node, bytes]) => [
        node,
        { bytes: bytes.length, sha256: sha256(bytes) },
      ])
    ),
    cursors: Object.fromEntries(
      Object.entries(prefixes).map(([node, bytes]) => [node, bytes.length ? 1 : 0])
    ),
  })

  test('reads a node that has not exported yet as empty', () => {
    const dir = directory()
    expect(readNodeExports(dir, '3')).toEqual(Buffer.alloc(0))
    expect(readNodeExports(dir, '1').toString()).toBe(line(1, 1))
  })

  test('accepts an absent node file captured with zero bytes', () => {
    const dir = directory()
    const prefixes = {
      1: Buffer.from(line(1, 1)),
      2: Buffer.from(line(2, 1)),
      3: Buffer.alloc(0),
    }
    expect(() => assertJavaCaptures([receipt(prefixes)], dir)).not.toThrow()
  })

  test('rejects an absent node file whose capture recorded bytes', () => {
    const dir = directory()
    const prefixes = {
      1: Buffer.from(line(1, 1)),
      2: Buffer.from(line(2, 1)),
      3: Buffer.from(line(3, 1)),
    }
    expect(() => assertJavaCaptures([receipt(prefixes)], dir)).toThrow('Invalid capture length')
  })

  describe('live reads', () => {
    let archive, file, full, scope, options
    beforeEach(() => {
      archive = createJavaInteropArchive()
      file = path.join(archive.directory, 'exports-2.jsonl')
      full = fs.readFileSync(file)
      fs.truncateSync(file, full.length - 1)
      scope = new AbortController()
      options = {
        reader: new TelemetryExportReader(archive.directory),
        signal: scope.signal,
        now: jest.fn(() => 100),
        delay: jest.fn(),
        deadline: 500,
      }
    })
    afterEach(() => archive.close())

    test('captures the exact completed append on every node', async () => {
      options.delay.mockImplementationOnce(() => {
        fs.appendFileSync(file, '\n')
        options.now.mockReturnValue(110)
      })
      const result = await captureJavaExports(options)
      expect(options.delay).toHaveBeenCalledTimes(1)
      expect(result).toEqual(archive.capture(110))
      expect(() => assertJavaCaptures([result], archive.directory)).not.toThrow()
    })

    test('captures absent and empty nodes with zero cursors', async () => {
      fs.unlinkSync(path.join(archive.directory, 'exports-1.jsonl'))
      fs.appendFileSync(file, '\n')
      fs.truncateSync(path.join(archive.directory, 'exports-3.jsonl'), 0)
      const empty = { bytes: 0, sha256: sha256(Buffer.alloc(0)) }
      const result = await captureJavaExports(options)
      expect(result.cursors).toEqual({ 1: 0, 2: 3, 3: 0 })
      expect(result.nodes).toEqual({
        1: empty,
        2: { bytes: full.length, sha256: sha256(full) },
        3: empty,
      })
      expect(() => assertJavaCaptures([result], archive.directory)).not.toThrow()
    })

    test.each([
      [
        'a stub',
        '{"v":1,"node":"2","seq":4,"stub":true,"truncated":true}\n',
        'Invalid telemetry export record',
      ],
      ['malformed JSON before a partial tail', '{broken}\n{', SyntaxError],
    ])('never accepts or retries %s appended during capture', async (_name, append, error) => {
      fs.appendFileSync(file, '\n')
      const { ino } = fs.statSync(file)
      const { fstatSync } = fs
      // The validation read has a fixed size. A second read for hashing would see the append.
      const stat = jest.spyOn(fs, 'fstatSync').mockImplementation((fd) => {
        const info = fstatSync(fd)
        if (info.ino === ino && info.size === full.length) fs.appendFileSync(file, append)
        return info
      })
      try {
        await expect(captureJavaExports(options)).resolves.toEqual(archive.capture(100))
      } finally {
        stat.mockRestore()
      }
      await expect(captureJavaExports(options)).rejects.toThrow(error)
      expect(options.delay).not.toHaveBeenCalled()
    })

    test('bounds an unfinished append and identifies its node', async () => {
      await expect(captureJavaExports(options)).rejects.toThrow(
        'Partial Java node capture on node 2'
      )
      expect(options.delay).toHaveBeenCalledTimes(5)
    })

    test('rejects a valid replacement of the observed prefix', async () => {
      options.delay.mockImplementationOnce(() => {
        // Change only the last observed byte. The completed record still parses identically.
        const replacement = full.toString().replace(/}\n$/, ' }\n')
        fs.writeFileSync(file, replacement)
      })
      await expect(captureJavaExports(options)).rejects.toThrow(
        'Changed Java capture prefix on node 2'
      )
      expect(options.delay).toHaveBeenCalledTimes(1)
    })

    test('rejects truncation back to a complete row', async () => {
      options.delay.mockImplementationOnce(() => fs.truncateSync(file, full.indexOf(10) + 1))
      await expect(captureJavaExports(options)).rejects.toThrow(
        'Changed Java capture prefix on node 2'
      )
    })

    test('stops before rereading on cancellation', async () => {
      options.delay.mockImplementationOnce((signal) => {
        expect(signal).toBe(scope.signal)
        scope.abort(new Error('capture cancelled'))
      })
      const reads = jest.spyOn(options.reader, 'readSnapshot')
      await expect(captureJavaExports(options)).rejects.toThrow('capture cancelled')
      expect(reads).toHaveBeenCalledTimes(1)
    })

    test('rejects an append completed after the sample deadline', async () => {
      options.delay.mockImplementationOnce(() => {
        fs.appendFileSync(file, '\n')
        options.now.mockReturnValue(501)
      })
      await expect(captureJavaExports(options)).rejects.toThrow('Late Java node capture')
    })

    test('does not retry malformed complete JSON', async () => {
      fs.appendFileSync(file, '\n{broken}\n')
      await expect(captureJavaExports(options)).rejects.toThrow(SyntaxError)
      expect(options.delay).not.toHaveBeenCalled()
    })

    test('does not retry a duplicate sequence', async () => {
      fs.appendFileSync(file, '\n' + JSON.stringify(archive.rows.consumer[0]) + '\n')
      await expect(captureJavaExports(options)).rejects.toThrow('sequence or node mismatch')
      expect(options.delay).not.toHaveBeenCalled()
    })

    test('does not retry overflow even with a partial tail', async () => {
      fs.writeFileSync(path.join(archive.directory, 'OVERFLOW-2.json'), '{}')
      await expect(captureJavaExports(options)).rejects.toThrow('Telemetry fixture overflow')
      expect(options.delay).not.toHaveBeenCalled()
    })

    test('replay rejects a matching hash over a partial prefix', () => {
      const proof = archive.capture(100)
      const partial = fs.readFileSync(file)
      proof.nodes[2] = { bytes: partial.length, sha256: sha256(partial) }
      fs.appendFileSync(file, '\n')
      expect(() => assertJavaCaptures([proof], archive.directory)).toThrow(
        'Partial Java node capture'
      )
    })

    test('replay rejects changed hashes and forged cursors', () => {
      fs.appendFileSync(file, '\n')
      const changed = archive.capture(100)
      changed.nodes[2].sha256 = sha256(full.subarray(0, -1))
      expect(() => assertJavaCaptures([changed], archive.directory)).toThrow(
        'Changed Java capture prefix'
      )
      const forged = archive.capture(100)
      forged.cursors[2]--
      expect(() => assertJavaCaptures([forged], archive.directory)).toThrow(
        'Forged Java capture cursor'
      )
    })
  })
})

/**
 * A curl, sleep and date double for the pinned download scripts: a fake clock in FAKE_STATE, every call logged to
 * FAKE_LOG, and curl answers chosen by FAKE_FAILURES/FAKE_FAILURE, FAKE_PLAN (`[seconds, exit, kind]` per call, kind
 * `pinned`, `partial`, `wrong`, `archive` copying FAKE_ARCHIVE, `hang` spending the call's whole `--max-time` with no
 * answer, or none) or FAKE_BLOCK.
 */
const fetchDouble = `#!/usr/bin/env node
const fs = require('fs')
const path = require('path')
const tool = path.basename(process.argv[1])
const args = process.argv.slice(2)
const state = process.env.FAKE_STATE
const clock = path.join(state, 'clock')
const now = () => (fs.existsSync(clock) ? Number(fs.readFileSync(clock, 'utf8')) : 1000000)
const advance = (seconds) => fs.writeFileSync(clock, String(now() + seconds))
const block = () => {
  fs.writeFileSync(path.join(state, 'blocked'), '')
  setInterval(() => {}, 1000)
}
if (tool === 'date') {
  process.stdout.write(now() + '\\n')
} else {
  fs.appendFileSync(process.env.FAKE_LOG, JSON.stringify({ tool, args }) + '\\n')
  if (tool === 'sleep') {
    if (process.env.FAKE_BLOCK === 'sleep') block()
    else advance(Number(args[0]))
  } else {
    const url = args.at(-1)
    const out = args[args.indexOf('-o') + 1]
    const counter = path.join(state, encodeURIComponent(url))
    const seen = fs.existsSync(counter) ? Number(fs.readFileSync(counter, 'utf8')) : 0
    fs.writeFileSync(counter, String(seen + 1))
    const index = fs.existsSync(path.join(state, 'curls')) ? fs.readFileSync(path.join(state, 'curls'), 'utf8').length : 0
    fs.appendFileSync(path.join(state, 'curls'), '.')
    const failure = { partial: [0, 18, 'partial'], wrong: [0, 0, 'wrong'] }[process.env.FAKE_FAILURE]
    const planned = process.env.FAKE_PLAN ? JSON.parse(process.env.FAKE_PLAN)[index] : undefined
    const served = (prefix) => process.env[prefix] && url.startsWith(process.env[prefix])
    const [cost, exit, kind] = served('FAKE_MISSING')
      ? [0, 22, 'none']
      : served('FAKE_WRONG')
        ? [0, 0, 'wrong']
        : planned || (seen < Number(process.env.FAKE_FAILURES) ? failure : [0, 0, 'pinned'])
    advance(cost)
    if (kind === 'hang') advance(Number(args[args.indexOf('--max-time') + 1]))
    if (kind === 'partial') fs.writeFileSync(out, 'partial')
    if (kind === 'wrong') fs.writeFileSync(out, '<html>error page</html>\\n')
    if (kind === 'pinned') fs.writeFileSync(out, 'pinned ' + path.basename(url) + '\\n')
    if (kind === 'archive') fs.copyFileSync(process.env.FAKE_ARCHIVE, out)
    if (process.env.FAKE_BLOCK === 'curl') block()
    else process.exit(exit)
  }
}
`

describe.each([
  ['fetch.sh', 'TF1_CACHE', 'fixtures/inputs.sha256', 3, 6],
  ['fetch-interop.sh', 'TELEMETRY_INTEROP_CACHE', 'interop.sha256', 2, 5],
])('pinned input download by %s', (script, cacheVariable, sums, sources, mavenFiles) => {
  const { createHash } = require('crypto')
  const { spawn } = require('child_process')
  const telemetry = path.resolve(__dirname, '../telemetry')
  const names = fs
    .readFileSync(path.join(telemetry, sums), 'utf8')
    .trim()
    .split('\n')
    .map((line) => line.split(/\s+/)[1])
  const body = (name) => `pinned ${path.basename(name)}\n`
  const share = Math.ceil(150 / sources)
  let directory
  let cache

  beforeEach(() => {
    directory = fs.mkdtempSync(path.join(os.tmpdir(), 'pinned-fetch-'))
    cache = path.join(directory, 'cache')
    for (const name of ['bin', 'state', 'scripts/fixtures']) {
      fs.mkdirSync(path.join(directory, name), { recursive: true })
    }
    for (const name of fs.readdirSync(telemetry).filter((file) => file.endsWith('.sh'))) {
      fs.copyFileSync(path.join(telemetry, name), path.join(directory, 'scripts', name))
    }
    const digest = (name) => createHash('sha256').update(body(name)).digest('hex')
    fs.writeFileSync(
      path.join(directory, 'scripts', sums),
      names.map((name) => `${digest(name)}  ${name}\n`).join('')
    )
    for (const name of ['curl', 'sleep', 'date']) {
      fs.writeFileSync(path.join(directory, 'bin', name), fetchDouble, { mode: 0o755 })
    }
  })

  afterEach(() => fs.rmSync(directory, { recursive: true, force: true }))

  /**
   * Builds the environment for a copy of the real fetch script run against the curl, sleep and date doubles.
   * @param {number} failures attempts per URL that fail before one succeeds
   * @param {object} [extra] further variables: FAKE_FAILURE (`partial` exits 18 after a partial body, `wrong` exits 0
   *   with the wrong bytes), FAKE_PLAN (JSON `[seconds, exit, body]` per curl call) or FAKE_BLOCK (`curl` or `sleep`)
   * @returns {object} the environment
   */
  const environment = (failures, extra) => ({
    ...process.env,
    PATH: `${path.join(directory, 'bin')}${path.delimiter}${process.env.PATH}`,
    [cacheVariable]: cache,
    FAKE_LOG: path.join(directory, 'tools.jsonl'),
    FAKE_STATE: path.join(directory, 'state'),
    FAKE_FAILURES: String(failures),
    FAKE_FAILURE: 'partial',
    ...extra,
  })
  const calls = () => {
    const log = path.join(directory, 'tools.jsonl')
    return fs.existsSync(log) ? fs.readFileSync(log, 'utf8').trim().split('\n').map(JSON.parse) : []
  }

  /**
   * Runs a copy of the real fetch script to completion against the doubles.
   * @param {number} failures attempts per URL that fail before one succeeds
   * @param {object} [extra] further double variables, see `environment`
   * @returns {{status: number|null, signal: string|null, stdout: string, stderr: string, calls: object[]}}
   */
  const fetch = (failures, extra = {}) => {
    fs.rmSync(path.join(directory, 'tools.jsonl'), { force: true })
    const run = spawnSync('bash', [path.join(directory, 'scripts', script)], {
      env: environment(failures, extra),
      encoding: 'utf8',
      timeout: 60000,
    })
    const { status, signal, stdout, stderr } = run
    return { status, signal, stdout, stderr, calls: calls() }
  }

  /**
   * Starts the fetch script in its own process group, waits until a double blocks, then sends SIGTERM to the whole
   * group as `timeout` does.
   * @param {object} extra double variables; must set FAKE_BLOCK
   * @returns {Promise<{code: number|null, signal: string|null}>}
   */
  const kill = async (extra) => {
    const child = spawn('bash', [path.join(directory, 'scripts', script)], {
      env: environment(Infinity, extra),
      detached: true,
      stdio: 'ignore',
    })
    const exited = new Promise((resolve) =>
      child.on('exit', (code, signal) => resolve({ code, signal }))
    )
    while (!fs.existsSync(path.join(directory, 'state', 'blocked'))) {
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
    process.kill(-child.pid, 'SIGTERM')
    return exited
  }
  const curls = (list) => list.filter((call) => call.tool === 'curl')
  const sleeps = (list) => list.filter((call) => call.tool === 'sleep').map(({ args }) => args)
  const limits = (list) =>
    curls(list).map(({ args }) => Number(args[args.indexOf('--max-time') + 1]))
  const cached = () =>
    fs
      .readdirSync(cache, { recursive: true })
      .map(String)
      .filter((name) => fs.statSync(path.join(cache, name)).isFile())
  const fill = () => {
    for (const name of names) {
      fs.mkdirSync(path.dirname(path.join(cache, name)), { recursive: true })
      fs.writeFileSync(path.join(cache, name), body(name))
    }
  }

  test('retries a failed download and keeps the file once it arrives', () => {
    const result = fetch(2)
    expect(result.status).toBe(0)
    for (const name of names)
      expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(body(name))
    expect(curls(result.calls)).toHaveLength(names.length * 3)
    expect(limits(result.calls).slice(0, 3)).toEqual(
      [0, 2, 6].map((spent) => Math.min(60, share - spent))
    )
    expect(cached().filter((name) => name.includes('.part'))).toEqual([])
  })

  test('stops after four attempts per source with a 2, 4 and 6 second backoff and names the file and URL that failed', () => {
    const result = fetch(Infinity)
    expect(result.signal).toBeNull()
    expect(result.status).toBe(1)
    const attempts = curls(result.calls)
    expect(attempts).toHaveLength(4 * sources)
    const url = attempts[0].args.at(-1)
    expect(attempts.filter(({ args }) => args.at(-1) === url)).toHaveLength(4)
    expect(sleeps(result.calls)).toEqual(
      Array(sources)
        .fill([['2'], ['4'], ['6']])
        .flat()
    )
    expect(result.stderr).toContain(`${names[0]} from ${url}: curl exit 18`)
    expect(cached()).toEqual([])
  })

  test('shares one deadline across files, shortening the last attempt and its backoff', () => {
    const plan = [
      [0, 0, 'pinned'],
      [60, 28, 'partial'],
      [13, 28, 'partial'],
      [60, 28, 'partial'],
      [5, 0, 'pinned'],
      [2, 22, 'none'],
      [3, 22, 'none'],
    ]
    const result = fetch(0, { FAKE_PLAN: JSON.stringify(plan) })
    expect(result.signal).toBeNull()
    expect(result.status).toBe(1)
    expect(limits(result.calls)).toEqual([Math.min(60, share), 60, 13, 60, 13, 4, 4])
    expect(sleeps(result.calls)).toEqual([['2'], ['2'], ['2'], ['1']])
    const [first, second] = curls(result.calls)
      .slice(5)
      .map(({ args }) => args.at(-1))
    expect(result.stderr).toContain(
      `${names[2]} from ${first}: curl exit 22; from ${second}: curl exit 22`
    )
    expect(cached().sort()).toEqual([names[0], names[1]].sort())
  })

  test('never lets an interrupted download satisfy the cache check', () => {
    expect(fetch(Infinity).status).toBe(1)
    const retry = fetch(0)
    expect(retry.status).toBe(0)
    expect(curls(retry.calls)).toHaveLength(names.length)
    expect(fs.readFileSync(path.join(cache, names[0]), 'utf8')).toBe(body(names[0]))
  })

  test('retries a response with the wrong bytes without publishing it', () => {
    const result = fetch(1, { FAKE_FAILURE: 'wrong' })
    expect(result.status).toBe(0)
    expect(curls(result.calls)).toHaveLength(names.length * 2)
    for (const name of names)
      expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(body(name))
    expect(cached().filter((name) => name.includes('.part'))).toEqual([])
  })

  test('fails on wrong bytes naming the file, URL and digest mismatch, and a clean rerun recovers', () => {
    const result = fetch(Infinity, { FAKE_FAILURE: 'wrong' })
    expect(result.status).toBe(1)
    const attempts = curls(result.calls)
    expect(attempts).toHaveLength(4 * sources)
    expect(result.stderr).toContain(`${names[0]} from ${attempts[0].args.at(-1)}: digest mismatch`)
    expect(cached()).toEqual([])
    const retry = fetch(0)
    expect(retry.status).toBe(0)
    expect(curls(retry.calls)).toHaveLength(names.length)
  })

  test('keeps a present file with the pinned digest offline', () => {
    fill()
    const result = fetch(0)
    expect(result.status).toBe(0)
    expect(result.calls).toEqual([])
  })

  test('fetches a cached file whose digest is wrong again', () => {
    fill()
    fs.writeFileSync(path.join(cache, names[0]), 'wrong\n')
    const result = fetch(0)
    expect(result.status).toBe(0)
    expect(curls(result.calls)).toHaveLength(1)
    expect(fs.readFileSync(path.join(cache, names[0]), 'utf8')).toBe(body(names[0]))
  })

  test('leaves no file under the real name when killed after the bytes arrive', async () => {
    const exit = await kill({ FAKE_FAILURES: '0', FAKE_BLOCK: 'curl' })
    expect(exit.code === 143 || exit.signal === 'SIGTERM').toBe(true)
    expect(cached()).toEqual([])
  }, 30000)

  test('leaves no file under the real name when killed during the backoff', async () => {
    const exit = await kill({ FAKE_BLOCK: 'sleep' })
    expect(exit.code === 143 || exit.signal === 'SIGTERM').toBe(true)
    expect(cached()).toEqual([])
  }, 30000)

  const central = 'https://repo1.maven.org/maven2/'
  const mirror = 'https://maven-central.storage-download.googleapis.com/maven2/'

  test('gives every Maven Central file a second source at the same path on the Google mirror', () => {
    const text = fs.readFileSync(path.join(telemetry, script), 'utf8')
    expect(text).toContain(`\nM=${central.slice(0, -1)}\nG=${mirror.slice(0, -1)}\n`)
    const entries = text
      .slice(text.indexOf('<<LIST\n') + 7, text.indexOf('\nLIST\n'))
      .split('\n')
      .map((line) => line.split(' '))
    expect(entries.map(([name]) => name).sort()).toEqual([...names].sort())
    const maven = entries.filter(([, first]) => first.startsWith('$M/'))
    expect(maven).toHaveLength(mavenFiles)
    for (const [, first, second] of maven) expect(second).toBe('$G/' + first.slice(3))
  })

  test('fetches every Maven Central file from the mirror when Maven Central answers 404', () => {
    const result = fetch(0, { FAKE_MISSING: central })
    expect(result.status).toBe(0)
    for (const name of names)
      expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(body(name))
    const urls = curls(result.calls).map(({ args }) => args.at(-1))
    const failed = urls.filter((url) => url.startsWith(central))
    expect(failed).toHaveLength(4 * mavenFiles)
    expect(urls.filter((url) => url.startsWith(mirror))).toEqual(
      [...new Set(failed)].map((url) => mirror + url.slice(central.length))
    )
    expect(urls).toHaveLength(5 * mavenFiles + names.length - mavenFiles)
  })

  test('rejects a mirror copy with the wrong digest and caches nothing', () => {
    const result = fetch(0, { FAKE_MISSING: central, FAKE_WRONG: mirror })
    expect(result.status).toBe(1)
    const first = curls(result.calls)[0].args.at(-1)
    expect(first.startsWith(central)).toBe(true)
    expect(result.stderr).toContain(
      `${names[0]} from ${first}: curl exit 22; from ${mirror + first.slice(central.length)}: digest mismatch`
    )
    expect(cached()).toEqual([])
  })
})

describe('pinned download from a second source', () => {
  const { createHash, randomBytes } = require('crypto')
  const telemetry = path.resolve(__dirname, '../telemetry')
  const name = 'tools/protoc'
  const pinned = 'pinned protoc\n'
  const first = 'https://first.example/protoc.exe'
  const second = 'https://second.example/protoc.zip'
  let directory
  let cache

  /**
   * Computes the CRC-32 a zip entry header records.
   * @param {Buffer} data the bytes
   * @returns {number} the unsigned checksum
   */
  const crc32 = (data) => {
    let crc = ~0
    for (const byte of data) {
      crc ^= byte
      for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ (0xedb88320 & -(crc & 1))
    }
    return ~crc >>> 0
  }

  /**
   * Writes a zip archive holding one stored (uncompressed) member.
   * @param {string} member member path inside the archive
   * @param {string} text member content
   * @returns {string} the archive path
   */
  const archive = (member, text) => {
    const data = Buffer.from(text)
    const file = Buffer.from(member)
    const entry = (signature, size) => {
      const header = Buffer.alloc(size)
      header.writeUInt32LE(signature, 0)
      return header
    }
    const local = entry(0x04034b50, 30)
    local.writeUInt16LE(10, 4)
    local.writeUInt32LE(crc32(data), 14)
    local.writeUInt32LE(data.length, 18)
    local.writeUInt32LE(data.length, 22)
    local.writeUInt16LE(file.length, 26)
    const central = entry(0x02014b50, 46)
    central.writeUInt16LE(10, 4)
    central.writeUInt16LE(10, 6)
    central.writeUInt32LE(crc32(data), 16)
    central.writeUInt32LE(data.length, 20)
    central.writeUInt32LE(data.length, 24)
    central.writeUInt16LE(file.length, 28)
    const end = entry(0x06054b50, 22)
    end.writeUInt16LE(1, 8)
    end.writeUInt16LE(1, 10)
    end.writeUInt32LE(46 + file.length, 12)
    end.writeUInt32LE(30 + file.length + data.length, 16)
    const out = path.join(directory, `archive-${randomBytes(4).toString('hex')}.zip`)
    fs.writeFileSync(out, Buffer.concat([local, file, data, central, file, end]))
    return out
  }

  /**
   * Sources the real download.sh and fetches the pinned file from the first URL, then the second URL's zip member.
   * @param {Array<[number, number, string]>} plan the double's answer per curl call
   * @param {string} member the archive member content served by the second source
   * @param {number} [left] seconds of the shared deadline left when the fetch starts; 150 if absent
   * @returns {{status: number|null, stderr: string, calls: object[]}}
   */
  const fetch = (plan, member, left) => {
    const log = path.join(directory, 'tools.jsonl')
    const run = spawnSync(
      'bash',
      [
        '-c',
        '. "$1/download.sh"; [ -z "$FETCH_LEFT" ] || FETCH_DEADLINE=$(($(date +%s) + FETCH_LEFT)); fetch "$2" "$3" tools/protoc "$4" "$5#bin/protoc"',
        'fetch',
        telemetry,
        path.join(directory, 'inputs.sha256'),
        cache,
        first,
        second,
      ],
      {
        env: {
          ...process.env,
          PATH: `${path.join(directory, 'bin')}${path.delimiter}${process.env.PATH}`,
          FAKE_LOG: log,
          FAKE_STATE: path.join(directory, 'state'),
          FAKE_FAILURES: '0',
          FAKE_PLAN: JSON.stringify(plan),
          FAKE_ARCHIVE: archive('bin/protoc', member),
          FETCH_LEFT: left === undefined ? '' : String(left),
        },
        encoding: 'utf8',
        timeout: 60000,
      }
    )
    const calls = fs.existsSync(log)
      ? fs.readFileSync(log, 'utf8').trim().split('\n').map(JSON.parse)
      : []
    return { status: run.status, stderr: run.stderr, calls }
  }
  const urls = (calls) =>
    calls.filter((call) => call.tool === 'curl').map(({ args }) => args.at(-1))
  const cached = () => fs.readdirSync(cache, { recursive: true }).map(String)
  const missing = [0, 22, 'none']

  beforeEach(() => {
    directory = fs.mkdtempSync(path.join(os.tmpdir(), 'pinned-second-'))
    cache = path.join(directory, 'cache')
    fs.mkdirSync(path.join(directory, 'state'))
    fs.mkdirSync(path.join(directory, 'bin'))
    for (const tool of ['curl', 'sleep', 'date'])
      fs.writeFileSync(path.join(directory, 'bin', tool), fetchDouble, { mode: 0o755 })
    const digest = createHash('sha256').update(pinned).digest('hex')
    fs.writeFileSync(path.join(directory, 'inputs.sha256'), `${digest}  ${name}\n`)
  })

  afterEach(() => fs.rmSync(directory, { recursive: true, force: true }))

  test('accepts the archive member from the second source when the first source answers 404', () => {
    const result = fetch([missing, missing, missing, missing, [0, 0, 'archive']], pinned)
    expect(result.status).toBe(0)
    expect(urls(result.calls)).toEqual([first, first, first, first, second])
    expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(pinned)
    expect(cached().sort()).toEqual(['tools', name])
  })

  test('gives the second source its own share of the deadline when the first source hangs', () => {
    const hang = [0, 28, 'hang']
    const result = fetch([hang, hang, [0, 0, 'archive']], pinned)
    expect(result.status).toBe(0)
    expect(urls(result.calls)).toEqual([first, first, second])
    expect(
      result.calls
        .filter((call) => call.tool === 'curl')
        .map(({ args }) => Number(args[args.indexOf('--max-time') + 1]))
    ).toEqual([60, 13, 60])
    expect(fs.readFileSync(path.join(cache, name), 'utf8')).toBe(pinned)
  })

  test('gives the first source an attempt when fewer seconds than sources are left', () => {
    const result = fetch([missing], pinned, 1)
    expect(result.status).toBe(1)
    expect(urls(result.calls)).toEqual([first])
    expect(
      result.calls
        .filter((call) => call.tool === 'curl')
        .map(({ args }) => Number(args[args.indexOf('--max-time') + 1]))
    ).toEqual([1])
    expect(result.stderr).toContain(`from ${first}: curl exit 22; from ${second}: deadline spent`)
  })

  test('rejects a second-source member with the wrong digest and caches nothing', () => {
    const wrong = [0, 0, 'archive']
    const result = fetch([missing, missing, missing, missing, wrong, wrong, wrong, wrong], 'evil\n')
    expect(result.status).toBe(1)
    expect(urls(result.calls)).toEqual([first, first, first, first, second, second, second, second])
    expect(cached()).toEqual(['tools'])
    expect(result.stderr).toContain(`from ${second}: digest mismatch`)
  })

  test('fails with one error naming both sources when both fail', () => {
    const result = fetch(Array(8).fill(missing), pinned)
    expect(result.status).toBe(1)
    expect(result.stderr.trim().split('\n')).toEqual([
      `Download failed: ${path.join(cache, name)} from ${first}: curl exit 22; from ${second}: curl exit 22`,
    ])
    expect(cached()).toEqual(['tools'])
  })

  test('gives protoc the protobuf release archive of the same version after the mirror', () => {
    const script = fs.readFileSync(path.join(telemetry, 'fetch.sh'), 'utf8')
    expect(script).toContain(
      'tools/protoc-3.25.5-linux-x86_64.exe $M/com/google/protobuf/protoc/3.25.5/protoc-3.25.5-linux-x86_64.exe ' +
        '$G/com/google/protobuf/protoc/3.25.5/protoc-3.25.5-linux-x86_64.exe ' +
        'https://github.com/protocolbuffers/protobuf/releases/download/v25.5/protoc-25.5-linux-x86_64.zip#bin/protoc\n'
    )
  })
})

describe('telemetry download cache', () => {
  const root = path.resolve(__dirname, '../../..')
  const steps = require('js-yaml').load(
    fs.readFileSync(path.join(root, '.github/workflows/telemetry.yml'), 'utf8')
  ).jobs.telemetry.steps
  const pinned = /^actions\/cache\/(restore|save)@[0-9a-f]{40}$/
  const expression = (text) => '$' + `{{ ${text} }}`

  test('gives every step that calls run.sh the private temporary directory it requires', () => {
    const callers = steps.filter((step) => step.run?.includes('scripts/e2e/telemetry/run.sh'))
    expect(callers.length).toBeGreaterThanOrEqual(2)
    for (const step of callers) expect(step.env?.TMPDIR).toBe(expression('runner.temp'))
  })

  test.each([
    [
      'inputs',
      'fetch.sh',
      ['.tmp/telemetry-cache/tools', '.tmp/telemetry-cache/jars', '.tmp/telemetry-cache/proto'],
      'scripts/e2e/telemetry/fixtures/inputs.sha256',
    ],
    [
      'interop',
      'fetch-interop.sh',
      ['.tmp/telemetry-interop'],
      'scripts/e2e/telemetry/interop.sha256',
    ],
  ])(
    'restores the %s cache before %s and saves it even when a later step fails',
    (id, script, paths, sums) => {
      const index = (predicate) => steps.findIndex(predicate)
      const fetch = index((step) => step.run?.includes(`scripts/e2e/telemetry/${script}`))
      const restore = index((step) => step.id === `${id}-cache`)
      const save = index(
        (step) => step.uses?.startsWith('actions/cache/save@') && step.if?.includes(`steps.${id}.`)
      )
      expect(steps[fetch].id).toBe(id)
      expect(restore).toBeGreaterThanOrEqual(0)
      expect(restore).toBeLessThan(fetch)
      expect(steps[restore].uses).toMatch(pinned)
      expect(steps[restore].if).toBe(steps[fetch].if)
      expect(steps[restore].with.path.trim().split('\n')).toEqual(paths)
      expect(steps[restore].with.key).toBe(
        `telemetry-${id}-${expression('runner.os')}-${expression(`hashFiles('${sums}')`)}`
      )
      expect(save).toBeGreaterThan(fetch)
      expect(steps[save].uses).toMatch(pinned)
      expect(steps[save].uses.split('@')[1]).toBe(steps[restore].uses.split('@')[1])
      expect(steps[save].if).toBe(
        `always() && steps.${id}.outcome == 'success' && steps.${id}-cache.outputs.cache-hit != 'true'`
      )
      expect(steps[save].with).toEqual({
        path: steps[restore].with.path,
        key: expression(`steps.${id}-cache.outputs.cache-primary-key`),
      })
    }
  )
})
