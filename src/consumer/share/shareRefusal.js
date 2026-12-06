const { requests } = require('../../protocol/requests')
const { KafkaJSShareGroupsNotSupportedError } = require('../../errors')

/**
 * @param {[number, number]|null} range Inclusive `[min, max]` version range.
 * @returns {string} `v<min>-v<max>`, or `no version` for a missing range.
 */
const span = (range) => (range ? `v${range[0]}-v${range[1]}` : 'no version')

/**
 * @param {Object<number, {minVersion?: number, maxVersion: number}>|null|undefined} versions A broker's
 *   cached ApiVersions ranges by API key.
 * @param {number} apiKey The API asked about.
 * @returns {[number, number]|null} The advertised `[min, max]`, or `null` when the broker advertised
 *   nothing for the API or no ranges are cached.
 */
const brokerRangeOf = (versions, apiKey) => {
  const advertised = versions?.[apiKey]
  return advertised && advertised.maxVersion != null
    ? [advertised.minVersion ?? 0, advertised.maxVersion]
    : null
}

/**
 * @param {{versions: string[]}} definition An implemented request definition.
 * @returns {[number, number]} The lowest and highest version this client implements.
 */
const clientRangeOf = (definition) => {
  const versions = definition.versions.map(Number)
  return [Math.min(...versions), Math.max(...versions)]
}

/**
 * @param {object} refusal The refusal's fields.
 * @param {string} refusal.reason Stage that refused.
 * @param {string} refusal.apiName Protocol name of the refused API.
 * @param {[number, number]|null} refusal.brokerRange Advertised range, if any.
 * @param {[number, number]} refusal.clientRange Implemented range.
 * @param {number|null} [refusal.shareVersion] Finalized `share.version`, named for `feature-disabled`.
 * @param {boolean} [brokerUnknown=false] True when no ApiVersions were cached for the broker, so a
 *   missing `brokerRange` means unknown rather than "advertised none".
 * @returns {string} The one message layout of every share refusal.
 */
const messageOf = (
  { reason, apiName, brokerRange, clientRange, shareVersion },
  brokerUnknown = false
) => {
  const level = reason === 'feature-disabled' ? `; share.version level ${shareVersion}` : ''
  const broker =
    brokerUnknown && !brokerRange ? 'broker range unknown' : `broker supports ${span(brokerRange)}`
  return (
    `Share groups refused: ${reason}; ${apiName}: client implements ${span(clientRange)}, ` +
    `${broker}${level}`
  )
}

/**
 * Builds the typed refusal for a failed capability verdict, so every capability check reports the
 * refused API, both version ranges and the finalized feature level the same way, as
 * `selectVersion` does for an ordinary API.
 * @param {object} verdict A refusal returned by `shareCapability`.
 * @returns {KafkaJSShareGroupsNotSupportedError} Non-retriable error carrying the verdict's reason,
 *   API, `shareVersion`, `brokerRange` and `clientRange`, and naming them in its message.
 */
const capabilityRefusal = (verdict) =>
  new KafkaJSShareGroupsNotSupportedError(messageOf(verdict), verdict)

/**
 * Builds the typed refusal for a broker that answered a share request with UNSUPPORTED_VERSION. The
 * answer contradicts what the broker advertised, so both ranges are reported: what the broker
 * advertised (its cached versions when the error is built; a reconnect replaces them) and what this client
 * implements.
 * @param {Error} cause The decoded UNSUPPORTED_VERSION protocol error; its `type`, `code` and help URL
 *   are kept on the refusal.
 * @param {object} refused The refused request.
 * @param {number} refused.apiKey Share API key.
 * @param {string} refused.apiName Protocol name of that API, a key of the implemented requests.
 * @param {Object<number, {minVersion?: number, maxVersion: number}>|null} [refused.versions] The
 *   answering broker's cached ApiVersions ranges (`Broker#versions`). When none are cached (for
 *   example the coordinator lookup itself answered), the broker range is `null` and the message
 *   says it is unknown; when they are cached without the API it is `null` and the message says the
 *   broker advertised no version.
 * @returns {KafkaJSShareGroupsNotSupportedError} Non-retriable error with reason `refused-by-broker`,
 *   `brokerRange`, `clientRange` and the protocol error as `cause`.
 */
const runtimeRefusal = (cause, { apiKey, apiName, versions }) => {
  const metadata = {
    apiKey,
    apiName,
    reason: 'refused-by-broker',
    brokerRange: brokerRangeOf(versions, apiKey),
    clientRange: clientRangeOf(requests[apiName]),
    cause,
  }
  return new KafkaJSShareGroupsNotSupportedError(
    {
      message: messageOf(metadata, versions == null),
      type: cause.type,
      code: cause.code,
      helpUrl: cause.helpUrl,
    },
    metadata
  )
}

module.exports = { brokerRangeOf, capabilityRefusal, clientRangeOf, runtimeRefusal }
