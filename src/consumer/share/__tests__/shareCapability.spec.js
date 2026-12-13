const shareCapability = require('../shareCapability')
const { requests } = require('../../../protocol/requests')
const apiKeys = require('../../../protocol/requests/apiKeys')
const ranges = require('../../../../scripts/protocol/brokerRanges.json')
const features = require('../../../../scripts/protocol/brokerFeatures.json')
const { readBrokerCapture } = require('../../../../testHelpers/brokerCapture')
const {
  KafkaJSShareGroupsNotSupportedError,
  KafkaJSServerDoesNotSupportApiKey,
} = require('../../../errors')

const NAMES = [
  'ShareGroupHeartbeat',
  'ShareGroupDescribe',
  'ShareFetch',
  'ShareAcknowledge',
  'DescribeShareGroupOffsets',
  'AlterShareGroupOffsets',
  'DeleteShareGroupOffsets',
]
const implemented = Object.fromEntries(NAMES.map((name) => [apiKeys[name], requests[name]]))
const all = Object.fromEntries(
  NAMES.map((name) => [
    apiKeys[name],
    {
      minVersion: Number(requests[name].versions[0]),
      maxVersion: Number(requests[name].versions[0]),
    },
  ])
)

/** The consumer's required keys, each with its name and the one version this client implements. */
const CONSUMER = [
  [76, 'ShareGroupHeartbeat', 1],
  [78, 'ShareFetch', 2],
  [79, 'ShareAcknowledge', 2],
]

/**
 * @param {object} [overrides] Capability input changes.
 * @returns {object} Independent valid defaults: every share API at its implemented version and
 *   `share.version` finalized at level 1.
 */
const input = (overrides = {}) => ({
  versions: all,
  finalizedFeaturesEpoch: '7',
  finalizedFeatures: { 'share.version': { minVersionLevel: 1, maxVersionLevel: 1 } },
  implemented,
  required: [76, 78, 79],
  ...overrides,
})

/**
 * Loads `shareCapability` in a fresh module registry whose `selectVersion` is a spy that runs the
 * real selector unless told otherwise, so the registry's real errors stay the ones it recognizes.
 * @param {(real: Function) => Function} [behavior] Builds the selector's behavior from the real one.
 * @returns {{ capability: Function, selectVersion: jest.Mock }} The isolated function and its spy.
 */
const loadWithSelectorSpy = (behavior = (real) => real) => {
  let loaded
  jest.isolateModules(() => {
    const actual = jest.requireActual('../../../protocol/requests')
    const selectVersion = jest.fn(behavior(actual.selectVersion))
    jest.doMock('../../../protocol/requests', () => ({ ...actual, selectVersion }))
    loaded = { capability: require('../shareCapability'), selectVersion }
  })
  return loaded
}

/**
 * What a consumer must be told about a broker, derived from its capture alone: the numeric ranges
 * the broker advertised and the finalized level it reported, never from the committed tables or
 * from the code under test.
 * @param {Record<string, number[]>} apiRanges Captured `[min, max]` by numeric API key.
 * @param {number} level Finalized `share.version` level, 0 when the feature is not finalized.
 * @returns {object} `{ ok: true }` or the refusal the stages in order must produce.
 */
const judge = (apiRanges, level) => {
  for (const [key, name] of CONSUMER) {
    if (!Object.hasOwn(apiRanges, key)) {
      return { ok: false, reason: 'api-not-advertised', apiKey: key, apiName: name }
    }
  }
  for (const [key, name, version] of CONSUMER) {
    const [min, max] = apiRanges[key]
    if (version < min || version > max) {
      return {
        ok: false,
        reason: 'api-version-range',
        apiKey: key,
        apiName: name,
        brokerRange: [min, max],
        clientRange: [version, version],
      }
    }
  }
  return level >= 1
    ? { ok: true }
    : { ok: false, reason: 'feature-disabled', apiKey: 76, apiName: 'ShareGroupHeartbeat' }
}

describe('share capability', () => {
  describe.each(Object.keys(ranges))('the recorded %s broker', (line) => {
    test('is judged as its capture says, from the committed ranges and features', () => {
      const { apiRanges, features: evidence } = readBrokerCapture(line)
      const shared = evidence.finalizedFeatures.find((feature) => feature.name === 'share.version')
      const level = shared ? shared.maxVersionLevel : 0
      const versions = Object.fromEntries(
        NAMES.filter((name) => Object.hasOwn(ranges[line], name)).map((name) => [
          apiKeys[name],
          { minVersion: ranges[line][name][0], maxVersion: ranges[line][name][1] },
        ])
      )
      const finalizedFeatures = Object.fromEntries(
        Object.entries(features[line]).map(([name, value]) => [name, { maxVersionLevel: value }])
      )

      const result = shareCapability(
        input({
          versions,
          finalizedFeatures,
          finalizedFeaturesEpoch: evidence.finalizedFeaturesEpoch,
        })
      )

      const expected = judge(apiRanges, level)
      if (expected.ok) expect(result).toEqual({ ok: true })
      else expect(result).toMatchObject({ ...expected, shareVersion: level })
    })
  })

  test.each([1, 2])('accepts a finalized share.version level of %s', (maxVersionLevel) => {
    expect(
      shareCapability(input({ finalizedFeatures: { 'share.version': { maxVersionLevel } } }))
    ).toEqual({ ok: true })
  })

  test('refuses a preview ShareFetch range even when the feature is finalized', () => {
    expect(
      shareCapability(input({ versions: { ...all, 78: { minVersion: 1, maxVersion: 1 } } }))
    ).toMatchObject({
      reason: 'api-version-range',
      apiKey: 78,
      apiName: 'ShareFetch',
      shareVersion: 1,
      brokerRange: [1, 1],
      clientRange: [2, 2],
    })
  })

  test('checks every advertisement before any overlap or feature refusal', () => {
    const versions = { ...all, 76: { minVersion: 0, maxVersion: 0 } }
    delete versions[79]
    expect(shareCapability(input({ versions, finalizedFeatures: {} }))).toMatchObject({
      reason: 'api-not-advertised',
      apiKey: 79,
    })
  })

  test.each([{}, { 'share.version': { maxVersionLevel: 0 } }])(
    'treats the finalized features %j as disabled',
    (finalizedFeatures) => {
      expect(shareCapability(input({ finalizedFeatures }))).toMatchObject({
        reason: 'feature-disabled',
        shareVersion: 0,
        apiKey: 76,
        apiName: 'ShareGroupHeartbeat',
      })
    }
  )

  test.each(['-1', -1, -1n])(
    'defers an absent feature epoch %p to runtime',
    (finalizedFeaturesEpoch) => {
      expect(shareCapability(input({ finalizedFeatures: {}, finalizedFeaturesEpoch }))).toEqual({
        ok: true,
      })
    }
  )

  test.each(['9223372036854775807', 9223372036854775807n])(
    'accepts the largest int64 feature epoch %p',
    (finalizedFeaturesEpoch) => {
      expect(
        shareCapability(input({ finalizedFeaturesEpoch, finalizedFeatures: {} }))
      ).toMatchObject({ reason: 'feature-disabled', shareVersion: 0 })
    }
  )

  test('does not read share support out of the API version map', () => {
    expect(
      shareCapability(
        input({
          versions: { ...all, 'share.version': { maxVersionLevel: 1 } },
          finalizedFeatures: {},
        })
      )
    ).toMatchObject({ reason: 'feature-disabled' })
  })

  test.each([
    [77, 'ShareGroupDescribe'],
    [90, 'DescribeShareGroupOffsets'],
    [91, 'AlterShareGroupOffsets'],
    [92, 'DeleteShareGroupOffsets'],
  ])('checks only admin key %s', (key, apiName) => {
    expect(shareCapability(input({ versions: { [key]: all[key] }, required: [key] }))).toEqual({
      ok: true,
    })
    expect(shareCapability(input({ versions: {}, required: [key] }))).toMatchObject({
      reason: 'api-not-advertised',
      apiKey: key,
      apiName,
    })
    expect(shareCapability(input({ required: [key], finalizedFeatures: {} }))).toMatchObject({
      reason: 'feature-disabled',
      apiKey: key,
      apiName,
    })
  })

  test('an unadvertised API reports the client range and no broker range', () => {
    const versions = { ...all }
    delete versions[78]
    expect(shareCapability(input({ versions }))).toMatchObject({
      reason: 'api-not-advertised',
      apiKey: 78,
      brokerRange: null,
      clientRange: [2, 2],
    })
  })

  test('a disabled feature reports the ranges of the first required API', () => {
    expect(
      shareCapability(
        input({
          versions: { ...all, 76: { minVersion: 0, maxVersion: 1 } },
          finalizedFeatures: {},
        })
      )
    ).toMatchObject({
      reason: 'feature-disabled',
      apiKey: 76,
      shareVersion: 0,
      brokerRange: [0, 1],
      clientRange: [1, 1],
    })
  })

  test('an advertised range without a minimum starts at zero', () => {
    expect(
      shareCapability(
        input({
          versions: { ...all, 76: { maxVersion: 1 } },
          finalizedFeatures: {},
        })
      )
    ).toMatchObject({ reason: 'feature-disabled', apiKey: 76, brokerRange: [0, 1] })
  })

  test('uses the inherited selector and reports both non-overlapping ranges', () => {
    expect(
      shareCapability(input({ versions: { ...all, 78: { minVersion: 3, maxVersion: 4 } } }))
    ).toMatchObject({
      reason: 'api-version-range',
      apiKey: 78,
      brokerRange: [3, 4],
      clientRange: [2, 2],
    })
  })

  describe('through an isolated selector spy', () => {
    afterEach(() => jest.dontMock('../../../protocol/requests'))

    test('asks the inherited selector once per required key with the supplied versions and definition', () => {
      const { capability, selectVersion } = loadWithSelectorSpy()
      const value = input()

      expect(capability(value)).toEqual({ ok: true })

      expect(selectVersion).toHaveBeenCalledTimes(3)
      selectVersion.mock.calls.forEach((call, index) => {
        const [versions, apiKey, definition] = call
        expect(call).toHaveLength(3)
        expect(versions).toBe(value.versions)
        expect(apiKey).toBe(value.required[index])
        expect(definition).toBe(value.implemented[apiKey])
      })
    })

    test('lets an unexpected selector error propagate instead of refusing', () => {
      const failure = new TypeError('selector failed')
      const { capability, selectVersion } = loadWithSelectorSpy(() => () => {
        throw failure
      })
      let thrown

      try {
        capability(input())
      } catch (error) {
        thrown = error
      }

      expect(thrown).toBe(failure)
      expect(selectVersion).toHaveBeenCalledTimes(1)
    })
  })

  test('keeps caller snapshots unchanged', () => {
    const value = input()
    const before = JSON.stringify(value)
    expect(shareCapability(value)).toEqual({ ok: true })
    expect(JSON.stringify(value)).toBe(before)
  })

  test('materializes a named non-retriable subclass from the pure refusal', () => {
    const result = shareCapability(input({ versions: {} }))
    const error = new KafkaJSShareGroupsNotSupportedError('ShareGroupHeartbeat is absent', result)
    expect(error).toBeInstanceOf(KafkaJSServerDoesNotSupportApiKey)
    expect(error).toMatchObject({
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      reason: 'api-not-advertised',
      retriable: false,
    })
  })
})

describe('share capability > rangesFor', () => {
  test("reads each key from its own slot's table and leaves an unadvertised key absent", () => {
    const data = { [apiKeys.ShareFetch]: { minVersion: 1, maxVersion: 2 } }
    const control = { [apiKeys.ShareGroupHeartbeat]: { minVersion: 1, maxVersion: 1 } }
    const tables = {
      [apiKeys.ShareFetch]: data,
      [apiKeys.ShareAcknowledge]: data,
      [apiKeys.ShareGroupHeartbeat]: control,
    }
    const broker = { versionsFor: (key) => tables[key] ?? null }

    const read = shareCapability.rangesFor(broker, [
      apiKeys.ShareGroupHeartbeat,
      apiKeys.ShareFetch,
      apiKeys.ShareAcknowledge,
      apiKeys.ShareGroupDescribe,
    ])

    expect(read).toEqual({
      [apiKeys.ShareGroupHeartbeat]: control[apiKeys.ShareGroupHeartbeat],
      [apiKeys.ShareFetch]: data[apiKeys.ShareFetch],
    })
    expect(Object.hasOwn(read, apiKeys.ShareAcknowledge)).toBe(false)
    expect(Object.hasOwn(read, apiKeys.ShareGroupDescribe)).toBe(false)
  })
})
