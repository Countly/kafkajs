const { requests } = require('../../../protocol/requests')
const { createErrorFromCode } = require('../../../protocol/error')
const { capabilityRefusal, runtimeRefusal } = require('../shareRefusal')
const {
  KafkaJSShareGroupsNotSupportedError,
  KafkaJSServerDoesNotSupportApiKey,
} = require('../../../errors')

/**
 * @param {object} [overrides] Verdict fields to change.
 * @returns {object} A refusal as `shareCapability` returns it.
 */
const verdict = (overrides = {}) => ({
  ok: false,
  reason: 'api-version-range',
  apiKey: 78,
  apiName: 'ShareFetch',
  shareVersion: 1,
  brokerRange: [1, 1],
  clientRange: [2, 2],
  ...overrides,
})

describe('share capability refusal', () => {
  test('carries the verdict as fields of a non-retriable unsupported-API error', () => {
    const error = capabilityRefusal(verdict())

    expect(error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(error).toBeInstanceOf(KafkaJSServerDoesNotSupportApiKey)
    expect(error).toMatchObject({
      reason: 'api-version-range',
      apiKey: 78,
      apiName: 'ShareFetch',
      shareVersion: 1,
      brokerRange: [1, 1],
      clientRange: [2, 2],
      retriable: false,
    })
  })

  test.each([
    [
      'api-version-range',
      verdict(),
      'Share groups refused: api-version-range; ShareFetch: client implements v2-v2, broker supports v1-v1',
    ],
    [
      'api-not-advertised',
      verdict({ reason: 'api-not-advertised', brokerRange: null, shareVersion: 0 }),
      'Share groups refused: api-not-advertised; ShareFetch: client implements v2-v2, broker supports no version',
    ],
    [
      'feature-disabled',
      verdict({ reason: 'feature-disabled', brokerRange: [2, 3], shareVersion: 0 }),
      'Share groups refused: feature-disabled; ShareFetch: client implements v2-v2, broker supports v2-v3; share.version level 0',
    ],
  ])(
    'words the %s message with the API, both ranges and the feature level',
    (_, input, message) => {
      expect(capabilityRefusal(input).message).toBe(message)
    }
  )
})

describe('share runtime refusal', () => {
  const heartbeat = requests.ShareGroupHeartbeat.versions.map(Number)
  const clientRange = [Math.min(...heartbeat), Math.max(...heartbeat)]
  const advertised = { 76: { minVersion: 1, maxVersion: 1 } }

  test('carries the client range, the cached broker range and the protocol error', () => {
    const cause = createErrorFromCode(35)
    const error = runtimeRefusal(cause, {
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      versions: advertised,
    })

    expect(error).toBeInstanceOf(KafkaJSShareGroupsNotSupportedError)
    expect(error).toMatchObject({
      reason: 'refused-by-broker',
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      shareVersion: null,
      brokerRange: [1, 1],
      clientRange,
      retriable: false,
      type: 'UNSUPPORTED_VERSION',
      code: 35,
    })
    expect(error.cause).toBe(cause)
  })

  test('names the API and both ranges in the message', () => {
    const error = runtimeRefusal(createErrorFromCode(35), {
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      versions: advertised,
    })

    expect(error.message).toBe(
      'Share groups refused: refused-by-broker; ShareGroupHeartbeat: client implements ' +
        `v${clientRange[0]}-v${clientRange[1]}, broker supports v1-v1`
    )
  })

  test.each([
    ['no ranges are cached', undefined, 'broker range unknown'],
    ['the API is missing from the cached ranges', {}, 'broker supports no version'],
    ['the cached entry has no maximum', { 76: { minVersion: 1 } }, 'broker supports no version'],
  ])('reports no broker range when %s, and still the client range', (_, versions, wording) => {
    const error = runtimeRefusal(createErrorFromCode(35), {
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      versions,
    })

    expect(error.brokerRange).toBeNull()
    expect(error.clientRange).toEqual(clientRange)
    expect(error.message).toBe(
      'Share groups refused: refused-by-broker; ShareGroupHeartbeat: client implements ' +
        `v${clientRange[0]}-v${clientRange[1]}, ${wording}`
    )
  })

  test('starts a cached range without a minimum at zero', () => {
    const error = runtimeRefusal(createErrorFromCode(35), {
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      versions: { 76: { maxVersion: 1 } },
    })

    expect(error.brokerRange).toEqual([0, 1])
  })
})
