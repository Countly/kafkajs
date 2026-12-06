const {
  KafkaJSConnectionError,
  KafkaJSRequestTimeoutError,
  isStaleCoordinator,
} = require('../errors')

/**
 * Whether an error from a coordinator request means the coordinator binding it was sent on is
 * lost: the connection failed, closed or timed out, or the broker answered that it is not, or not
 * yet, the coordinator (NOT_COORDINATOR 16, COORDINATOR_NOT_AVAILABLE 15). The owner of the
 * request drops that binding so the next request looks the coordinator up again, as the Java
 * client marks its coordinator unknown on the same errors.
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 * @param {unknown} error
 * @returns {boolean}
 */
const losesCoordinator = (error) =>
  error instanceof KafkaJSConnectionError ||
  error instanceof KafkaJSRequestTimeoutError ||
  (error != null && isStaleCoordinator(error))

module.exports = losesCoordinator
