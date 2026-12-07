const requestV1 = require('../v1/request')

/**
 * Metadata Request (Version: 2) => [topics]
 *   topics => STRING
 */

module.exports = ({ topics, brokersOnly }) =>
  Object.assign(requestV1({ topics, brokersOnly }), { apiVersion: 2 })
