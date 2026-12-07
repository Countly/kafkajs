const { failure, createErrorFromCode } = require('../../error')
const { checkPartitions: checkPartitionsV0 } = require('./v0/response')

const LEADER_NOT_AVAILABLE = 5

/**
 * The builder of one version from v1 on. Its request reads only the options that version encodes,
 * `brokersOnly` among them.
 * @param {number} version
 * @returns {(options: object) => { request: object, response: object }}
 */
const versioned = (version) => (options) => ({
  request: require(`./v${version}/request`)(options),
  response: require(`./v${version}/response`),
})

const versions = {
  0: ({ topics }) => {
    const request = require('./v0/request')
    const response = require('./v0/response')
    return { request: request({ topics }), response }
  },
  1: versioned(1),
  2: versioned(2),
  3: versioned(3),
  4: versioned(4),
  5: versioned(5),
  6: versioned(6),
  7: versioned(7),
  8: versioned(8),
  9: versioned(9),
  10: versioned(10),
  11: versioned(11),
  12: versioned(12),
  13: versioned(13),
}

/**
 * Parses the answer to a request for every topic. Only the top-level error code, which v13 added
 * (`REBOOTSTRAP_REQUIRED`, say), throws; a topic or partition error code stays in the data, so
 * one leaderless partition anywhere in the cluster does not fail the whole answer. The Java
 * `Admin#listTopics` reads such an answer the same way.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/admin/KafkaAdminClient.java
 * @param {object} data the decoded response
 * @returns {Promise<object>} data, unchanged
 * @throws {import('../../../errors').KafkaJSProtocolError} on a top-level error code
 */
const parseAllTopics = async (data) => {
  if (data.errorCode != null && failure(data.errorCode)) {
    throw createErrorFromCode(data.errorCode)
  }

  return data
}

/**
 * Wraps a version's own parse so that a partition without a leader stays in the data. Every other
 * topic or partition error still throws, as the wrapped parse decides.
 * @param {(data: object) => Promise<object>|object} parse the version's own parse
 * @returns {(data: object) => Promise<object>} a parse that resolves with `data`, unchanged
 */
const allowingLeaderless = (parse) => async (data) => {
  await parse({
    ...data,
    topicMetadata: data.topicMetadata.map((topic) => ({
      ...topic,
      partitionMetadata: topic.partitionMetadata.filter(
        ({ partitionErrorCode }) => partitionErrorCode !== LEADER_NOT_AVAILABLE
      ),
    })),
  })
  return data
}

/**
 * Wraps a version's parse so that only a top-level error code throws: every topic and partition
 * error code stays in the data. The caller judges each topic's own error first and then calls
 * `checkPartitions` on the topics it keeps, so the strict precedence holds for it too: a
 * top-level error, then a topic error, then a partition error.
 * @param {(data: object) => Promise<object>|object} parse the version's own parse
 * @returns {(data: object) => Promise<object>} a parse that resolves with `data`, unchanged
 */
const retainingTopicErrors = (parse) => async (data) => {
  await parse({ ...data, topicMetadata: [] })
  return data
}

/**
 * The partition step of the strict parse, for topics a caller kept after judging their own errors.
 * @param {object[]} topicMetadata decoded topics answered without a topic error
 * @param {{ allowLeaderless?: boolean }} [options] lets a partition without a leader through
 * @returns {void}
 * @throws {import('../../../errors').KafkaJSProtocolError} the first other partition error code
 */
const checkPartitions = (topicMetadata, { allowLeaderless = false } = {}) =>
  checkPartitionsV0(
    allowLeaderless
      ? topicMetadata.map((topic) => ({
          ...topic,
          partitionMetadata: topic.partitionMetadata.filter(
            ({ partitionErrorCode }) => partitionErrorCode !== LEADER_NOT_AVAILABLE
          ),
        }))
      : topicMetadata
  )

/**
 * Builds one request at `version`. A request for every topic, an empty `topics` list written as
 * the null array, is parsed by `parseAllTopics`; a request that names topics keeps its version's
 * own parse, which throws the first topic, then partition, error code, unless `allowLeaderless`
 * lets a partition without a leader through and `retainTopicErrors` leaves topic and partition
 * errors to the caller (see `checkPartitions`). `brokersOnly` with an empty `topics` list writes the
 * empty array from v1 on, which asks for the brokers and no topic; v0 cannot ask that and still
 * asks for every topic.
 * @param {number|string} version
 * @param {{ topics?: Array<string|{ topicId: string }>, allowAutoTopicCreation?: boolean, lenient?: boolean, allowLeaderless?: boolean, retainTopicErrors?: boolean, brokersOnly?: boolean }} options
 *   `topics` is absent only when a request is built for its api key and version alone
 * @returns {{ request: object, response: { decode: Function, parse: Function } }}
 */
const build = (version, options) => {
  const built = versions[version](options)
  if (options.lenient || options.topics?.length === 0) {
    return { ...built, response: { ...built.response, parse: parseAllTopics } }
  }
  let { parse } = built.response
  if (options.allowLeaderless) parse = allowingLeaderless(parse)
  if (options.retainTopicErrors) parse = retainingTopicErrors(parse)
  return parse === built.response.parse
    ? built
    : { ...built, response: { ...built.response, parse } }
}

module.exports = {
  versions: Object.keys(versions),
  protocol:
    ({ version }) =>
    (options) =>
      build(version, options),
  checkPartitions,
}
