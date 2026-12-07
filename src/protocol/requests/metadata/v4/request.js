const Encoder = require('../../../encoder')
const { Metadata: apiKey } = require('../../apiKeys')

/**
 * Metadata Request (Version: 4) => [topics] allow_auto_topic_creation
 *   topics => STRING
 *   allow_auto_topic_creation => BOOLEAN
 *
 * An empty `topics` list is written as the null array ("every topic"); `brokersOnly` writes the
 * empty array instead, which the broker answers with its brokers and no topic.
 * @param {object} options
 * @param {string[]} options.topics
 * @param {boolean} [options.allowAutoTopicCreation=true]
 * @param {boolean} [options.brokersOnly=false] ask for no topic
 */

module.exports = ({ topics, allowAutoTopicCreation = true, brokersOnly = false }) => ({
  apiKey,
  apiVersion: 4,
  apiName: 'Metadata',
  encode: async () => {
    const encoder = new Encoder()
    return (brokersOnly ? encoder.writeArray([]) : encoder.writeNullableArray(topics)).writeBoolean(
      allowAutoTopicCreation
    )
  },
})
