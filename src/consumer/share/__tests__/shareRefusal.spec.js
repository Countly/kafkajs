const { capabilityRefusal } = require('../shareRefusal')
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
