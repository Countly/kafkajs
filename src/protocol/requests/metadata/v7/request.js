const requestV6 = require('../v6/request')

/**
 * MetadataRequest (Version: 7) — identical to v6 on the wire; v7 only adds LeaderEpoch to the
 * response.
 * @see clients/src/main/resources/common/message/MetadataRequest.json
 *
 * @param {object} options
 * @param {string[]} options.topics
 * @param {boolean} [options.allowAutoTopicCreation=true]
 * @param {boolean} [options.brokersOnly=false] ask for no topic (the empty array, not null)
 */
module.exports = ({ topics, allowAutoTopicCreation = true, brokersOnly }) =>
  Object.assign(requestV6({ topics, allowAutoTopicCreation, brokersOnly }), { apiVersion: 7 })

module.exports.schema = {
  api: 'Metadata',
  version: 7,
  direction: 'request',
  fields: [
    { name: 'Topics', type: '[]MetadataRequestTopic', versions: '0+', nullable: true },
    { name: 'Topics.Name', type: 'string', versions: '0+' },
    { name: 'AllowAutoTopicCreation', type: 'bool', versions: '4+' },
  ],
}
