const { KafkaJSShareGroupsNotSupportedError } = require('../../errors')

/**
 * @param {[number, number]|null} range Inclusive `[min, max]` version range.
 * @returns {string} `v<min>-v<max>`, or `no version` for a missing range.
 */
const span = (range) => (range ? `v${range[0]}-v${range[1]}` : 'no version')

/**
 * Builds the typed refusal for a failed capability verdict, so every capability check reports the
 * refused API, both version ranges and the finalized feature level the same way, as
 * `selectVersion` does for an ordinary API.
 * @param {object} verdict A refusal returned by `shareCapability`.
 * @returns {KafkaJSShareGroupsNotSupportedError} Non-retriable error carrying the verdict's reason,
 *   API, `shareVersion`, `brokerRange` and `clientRange`, and naming them in its message.
 */
const capabilityRefusal = (verdict) => {
  const { reason, apiName, shareVersion, brokerRange, clientRange } = verdict
  const level = reason === 'feature-disabled' ? `; share.version level ${shareVersion}` : ''
  return new KafkaJSShareGroupsNotSupportedError(
    `Share groups refused: ${reason}; ${apiName}: client implements ${span(clientRange)}, ` +
      `broker supports ${span(brokerRange)}${level}`,
    verdict
  )
}

module.exports = { capabilityRefusal }
