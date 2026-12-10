const {
  KafkaJSAggregateError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSDeliveryTimeout,
  KafkaJSInvariantViolation,
} = require('../errors')
const apiKeys = require('../protocol/requests/apiKeys')
const Encoder = require('../protocol/encoder')
const { failure } = require('../protocol/error')
const { endsCall, isAnsweredError } = require('./deadline')

/**
 * Checks that an answer has exactly one row for each item its request sent: no item without a
 * row, no row twice, and no row for an item that was not sent.
 * @param {Iterable<string>} sent the key of every item sent; a key listed twice counts once,
 *   since a broker answers a repeated item once
 * @param {string[]} answered the key of every row of the answer, in answer order
 * @param {string} what names the answer in the error
 * @returns {void}
 * @throws {KafkaJSInvariantViolation} when a row is missing, repeated or foreign
 */
const exactCoverage = (sent, answered, what) => {
  const expected = new Set(sent)
  const seen = new Set()
  for (const key of answered) {
    if (!expected.has(key)) throw new KafkaJSInvariantViolation(`${what} answers an item not sent`)
    if (seen.has(key)) throw new KafkaJSInvariantViolation(`${what} answers an item twice`)
    seen.add(key)
  }
  if (seen.size !== expected.size)
    throw new KafkaJSInvariantViolation(`${what} leaves a sent item unanswered`)
}

/** @param {string} topic @param {number} partition @returns {string} one partition's key */
const partitionKey = (topic, partition) => JSON.stringify([topic, partition])

/** @param {string} name @returns {string} the name a broker echoes for it */
const wire = (name) => Encoder.sentForm(name)

/**
 * The items each per-item mutation sends and the items its decoded answer has rows for, as keys.
 * `answered` returns null for an answer refused as a whole, which has no rows to check.
 * @type {Record<number, (args: any) => { sent: string[], answered: (data: object) => string[]|null }>}
 */
const ANSWERED_ITEMS = {
  [apiKeys.CreateTopics]: ({ topics }) => ({
    sent: topics.map(({ topic }) => wire(topic)),
    answered: ({ topicErrors }) => topicErrors.map(({ topic }) => topic),
  }),
  [apiKeys.CreatePartitions]: ({ topicPartitions }) => ({
    sent: topicPartitions.map(({ topic }) => wire(topic)),
    answered: ({ topicErrors }) => topicErrors.map(({ topic }) => topic),
  }),
  [apiKeys.DeleteTopics]: ({ topics, topicIds }) =>
    topicIds === undefined
      ? {
          sent: topics.map(wire),
          answered: ({ topicErrors }) => topicErrors.map(({ topic }) => topic),
        }
      : {
          sent: topicIds,
          answered: ({ topicErrors }) => topicErrors.map(({ topicId }) => topicId),
        },
  [apiKeys.DeleteRecords]: ({ topics }) => ({
    sent: topics.flatMap(({ topic, partitions }) =>
      partitions.map(({ partition }) => partitionKey(wire(topic), partition))
    ),
    answered: (data) =>
      data.topics.flatMap(({ topic, partitions }) =>
        partitions.map(({ partition }) => partitionKey(topic, partition))
      ),
  }),
  [apiKeys.AlterPartitionReassignments]: ({ topics }) => ({
    sent: topics.flatMap(({ topic, partitionAssignment }) =>
      partitionAssignment.map(({ partition }) => partitionKey(wire(topic), partition))
    ),
    answered: ({ errorCode, responses }) =>
      failure(errorCode)
        ? null
        : responses.flatMap(({ topic, partitions }) =>
            partitions.map(({ partition }) => partitionKey(topic, partition))
          ),
  }),
  [apiKeys.DeleteGroups]: (groupIds) => ({
    sent: groupIds.map(wire),
    answered: ({ results }) => results.map(({ groupId }) => groupId),
  }),
  [apiKeys.IncrementalAlterConfigs]: ({ resources }) => ({
    sent: resources.map(({ type, name }) => JSON.stringify([type, wire(name)])),
    answered: ({ resources }) =>
      resources.map(({ resourceType, resourceName }) =>
        JSON.stringify([resourceType, resourceName])
      ),
  }),
}

/**
 * Wraps a request definition whose answer has one row per item, so every built request checks
 * `exactCoverage` on its decoded answer before the version's own `parse` reads the rows. An
 * answer refused as a whole reaches `parse` unchecked, which throws its error. The sent items are
 * read from the arguments when an answer is parsed, so a request built only to read its shape
 * (no items) still builds.
 * @param {number} apiKey
 * @param {{ versions: string[], protocol: Function }} definition
 * @returns {{ versions: string[], protocol: Function }} the definition, or a wrapped copy for an
 *   API listed in `ANSWERED_ITEMS`
 */
const coveredDefinition = (apiKey, definition) => {
  const itemsOf = ANSWERED_ITEMS[apiKey]
  if (!itemsOf) return definition
  return {
    ...definition,
    protocol(options) {
      const build = definition.protocol(options)
      if (!build) return build
      return (args, ...rest) => {
        const built = build(args, ...rest)
        const { response } = built
        return {
          ...built,
          response: {
            ...response,
            parse: async (data) => {
              const { sent, answered } = itemsOf(args)
              const rows = answered(data)
              if (rows !== null) exactCoverage(sent, rows, `${built.request.apiName} response`)
              return response.parse(data)
            },
          },
        }
      }
    },
  }
}

/**
 * Whether a failure names the items it is about: an aggregate with a list of children, at least
 * one. Anything else, including an aggregate with no list, says nothing about which items went
 * through, so it ends the call as it is.
 * @param {Error} error what a CreateTopics or AlterPartitionReassignments request threw
 * @returns {boolean}
 */
const isPerItemFailure = (error) =>
  error instanceof KafkaJSAggregateError && Array.isArray(error.errors) && error.errors.length > 0

/**
 * Splits the children of an aggregate by whether sending the request again can change them.
 * A child is retryable only when it says `retriable === true`, the rule the aggregate itself
 * uses: a child with no flag, a string, a null or a hole cannot be classified, so it is terminal,
 * which is stricter than the retrier's "absent means retriable". Reads by index, so it never
 * throws and never copies the list, whatever its length.
 * @param {KafkaJSAggregateError} error what a CreateTopics or AlterPartitionReassignments answer
 *   threw, one child per failed topic or partition; a missing list counts as no children
 * @param {(child: Error) => string} keyOf the key of the item a child answers for
 * @returns {{ retryable: Error[], terminal: Error[], failed: Set<string> }} the two groups, and
 *   the keys of every child that has one (the items that did not go through in this answer)
 */
const settleAggregate = (error, keyOf) => {
  const children = Array.isArray(error.errors) ? error.errors : []
  const settled = { retryable: [], terminal: [], failed: new Set() }

  for (let index = 0; index < children.length; index++) {
    const child = children[index]
    if (child?.retriable === true) {
      settled.retryable.push(child)
    } else {
      settled.terminal.push(child)
    }
    if (child != null) {
      settled.failed.add(keyOf(child))
    }
  }

  return settled
}

/**
 * What the retrier ended with, as a list of children: the aggregate of the last attempt when the
 * retrier gave up on it (retries or deadline), else the error itself.
 * @param {Error} outstanding
 * @returns {Error[]}
 */
const childrenOf = (outstanding) => {
  const gaveUp =
    outstanding instanceof KafkaJSNumberOfRetriesExceeded ||
    outstanding instanceof KafkaJSDeliveryTimeout
  const source = gaveUp ? outstanding.cause : outstanding

  return isPerItemFailure(source) ? source.errors : [source]
}

/**
 * The outcome of one call that sends many items and is answered per item (`createTopics`,
 * `alterPartitionReassignments`), kept across the attempts of its retrier.
 *
 * The original request is never changed: each attempt sends `pending`, the part of it that is
 * still retryable, so a mutation the broker confirmed is never sent again. Terminal outcomes are
 * kept whatever a later attempt does, and `finish` turns the whole call into one result.
 */
class AggregateOutcome {
  /**
   * @param {object} options
   * @param {string[]} options.keys the key of every item of the original request
   * @param {(child: Error) => string} options.keyOf the key of the item a child answers for
   * @param {(keys: Set<string>) => object[]} options.select the part of the original request that
   *   holds exactly those keys, in request order; must not change the original
   * @param {string} options.message the message of the aggregate `finish` rejects with
   * @param {(child: Error) => boolean} [options.isBenign] a terminal child that does not fail the
   *   call (a topic that already exists): it only turns the result of `finish` to `false`
   */
  constructor({ keys, keyOf, select, message, isBenign = () => false }) {
    this.keyOf = keyOf
    this.select = select
    this.message = message
    this.isBenign = isBenign
    this.pendingKeys = new Set(keys)
    /** @type {Set<string>} the keys a response confirmed */
    this.created = new Set()
    /** @type {Error[]} the children that will not be retried, in the order they were seen */
    this.terminal = []
  }

  /** @returns {object[]} the part of the original request the next attempt sends */
  get pending() {
    return this.select(this.pendingKeys)
  }

  /**
   * An attempt went through: every item it sent is confirmed.
   * @returns {void}
   */
  succeeded() {
    for (const key of this.pendingKeys) {
      this.created.add(key)
    }
    this.pendingKeys = new Set()
  }

  /**
   * An attempt threw an aggregate. Items it does not list are confirmed, terminal children are
   * kept for good, and the retryable children become the next `pending`.
   * @param {KafkaJSAggregateError} error
   * @returns {KafkaJSAggregateError|null} an aggregate of only the retryable children, for the
   *   attempt to throw so the retrier backs off; null when none is left to retry
   */
  settle(error) {
    const { retryable, terminal, failed } = settleAggregate(error, this.keyOf)
    for (const key of this.pendingKeys) {
      if (!failed.has(key)) {
        this.created.add(key)
      }
    }
    for (const child of terminal) {
      this.terminal.push(child)
    }
    this.pendingKeys = new Set(retryable.map(this.keyOf))

    return retryable.length > 0 ? new KafkaJSAggregateError(error.message, retryable) : null
  }

  /**
   * Ends the call. Call it once the retrier has settled.
   * @param {Error} [outstanding] what the retrier rejected with (retries spent, deadline, a bail);
   *   omitted when it resolved
   * @returns {boolean} true when every item went through; false when the only terminal children
   *   were benign
   * @throws {Error} `outstanding` itself when no terminal child was kept, or when it is a
   *   coverage violation, which is never folded into an aggregate; otherwise a non-retriable
   *   `KafkaJSAggregateError` of the terminal children, followed by the children `outstanding`
   *   left behind, so no terminal outcome is lost
   */
  finish(outstanding) {
    if (outstanding) {
      if (
        endsCall(outstanding) ||
        isAnsweredError(outstanding) ||
        outstanding instanceof KafkaJSInvariantViolation ||
        this.terminal.length === 0
      ) {
        throw outstanding
      }
      throw new KafkaJSAggregateError(this.message, [...this.terminal, ...childrenOf(outstanding)])
    }

    if (this.terminal.some((child) => !this.isBenign(child))) {
      throw new KafkaJSAggregateError(this.message, this.terminal)
    }

    return this.terminal.length === 0
  }
}

module.exports = {
  isPerItemFailure,
  settleAggregate,
  AggregateOutcome,
  exactCoverage,
  coveredDefinition,
}
