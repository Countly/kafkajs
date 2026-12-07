const Encoder = require('../../../encoder')
const { Metadata: apiKey } = require('../../apiKeys')

/**
 * Metadata Request (Version: 1) => [topics]
 *   topics => STRING
 *
 * An empty `topics` list is written as the null array ("every topic"); `brokersOnly` writes the
 * empty array instead, which a v1+ broker answers with its brokers and no topic.
 * @param {object} options
 * @param {string[]} options.topics
 * @param {boolean} [options.brokersOnly=false] ask for no topic
 */

module.exports = ({ topics, brokersOnly = false }) => ({
  apiKey,
  apiVersion: 1,
  apiName: 'Metadata',
  encode: async () => {
    const encoder = new Encoder()
    return brokersOnly ? encoder.writeArray([]) : encoder.writeNullableArray(topics)
  },
})
