const {
  currentDeadline,
  currentMutation,
  checked,
  withAdminGuard,
  sharedSetup,
} = require('../admin/deadline')
const Lock = require('../utils/lock')
const describeThrown = require('../network/describeThrown')
const { evaluateGuard, throwIfRefused } = require('../network/evaluateGuard')
const { Types: Compression } = require('../protocol/message/compression')
const Encoder = require('../protocol/encoder')
const { requests, lookup, selectVersion } = require('../protocol/requests')
const { partitionResults } = require('../protocol/requests/produce/partitionResults')
const { captureEntries, RecordEntries, OWNED_RECORDS } = require('../protocol/recordBatch/entries')
const { requireCoverage } = require('../protocol/requests/responseCoverage')
const { validateTopics } = require('../protocol/requests/offsetFetch/responseIdentity')
const { NO_TOPIC_ID, usableTopicIds } = require('../protocol/requests/topicIds')
const { assertSameProtocol, assertJoinAnswer } = require('../protocol/requests/groupProtocolCheck')
const {
  KafkaJSCommitFailedError,
  KafkaJSConnectionClosedError,
  KafkaJSError,
  KafkaJSInvariantViolation,
  KafkaJSNonRetriableError,
  KafkaJSProtocolError,
  KafkaJSServerDoesNotSupportApiKey,
  KafkaJSTransactionAbortableError,
} = require('../errors')
const { attachFailureSource } = require('./failureSource')
const {
  ADMIN_MUTATION,
  ON_WRITE,
  ON_QUEUED,
  OWNER,
  ON_DECODED,
  UNCHECKED_ROWS,
  currentRequestAuthority,
} = require('./privateOptions')
const {
  readResults: readGroupDescriptionResults,
} = require('../protocol/requests/describeGroups/responseRows')
const apiKeys = require('../protocol/requests/apiKeys')
const { GROUP_STATES, GROUP_TYPES, toDisplayName } = require('../protocol/groupTypes')
const shuffle = require('../utils/shuffle')

// The last Fetch version keyed by topic name. A request that supplies no topic ids cannot be sent
// above it, whatever the broker advertises.
// @see clients/src/main/resources/common/message/FetchRequest.json (Apache Kafka 4.3.1)
const FETCH_TOPIC_NAMES_MAX_VERSION = 12

// How a full Fetch answer is held to its request: a pair may be missing (a broker may leave a
// partition out), never unrequested, and never answered more often than the request named it. A
// request repeats a pair only through a custom assigner that assigns a partition twice or a direct
// broker call. Keyed by id, an entry whose id the request did not carry has a null name and is
// left to the caller. Built once: the check runs on every full answer, and an answer in request
// order costs no allocation.
const BY_NAME = Object.freeze({ rowTopic: 'topicName', missing: 'allow' })
const BY_ID = Object.freeze({ ...BY_NAME, skipUnnamed: true })

/**
 * Whether a Fetch answer's session id can answer a session request (KIP-227): a full one (epoch 0)
 * opens a session or none, so the id is never negative; an incremental one keeps its session or
 * ends it with 0. An answer below v7 carries no id.
 * @param {number|undefined} answered the answer's session id
 * @param {number} sessionId the request's session id
 * @param {number} sessionEpoch the request's epoch, 0 or above
 * @returns {boolean}
 */
const answersSession = (answered, sessionId, sessionEpoch) =>
  answered === undefined ||
  (sessionEpoch === 0 ? answered >= 0 : answered === 0 || answered === sessionId)

// The last OffsetCommit and OffsetFetch version keyed by topic name. A request that carries no
// topic ids cannot be sent above it, whatever the broker advertises.
// @see clients/src/main/resources/common/message/OffsetCommitRequest.json (Apache Kafka 4.3.1)
const OFFSETS_TOPIC_NAMES_MAX_VERSION = 9

/**
 * The topic ids an OffsetCommit or OffsetFetch may be keyed by. All or nothing, as Java's consumer
 * does: one topic without a usable id (or no named topic at all, which is how an OffsetFetch asks
 * for every topic of the group) keeps the whole request keyed by name, because the answer to an
 * all-topics request names topics this client may never have seen.
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CommitRequestManager.java
 * @param {{ topic: string, topicId?: string|null }[]|null} [topics] the request's topic entries
 * @returns {Map<string, string>|undefined} topic name to topic id, or undefined for a request by name
 */
const offsetsTopicIds = (topics) => {
  if (topics == null || topics.length === 0) {
    return undefined
  }

  const topicIds = new Map()
  for (const { topic, topicId } of topics) {
    if (topicId == null || topicId === NO_TOPIC_ID) {
      return undefined
    }

    topicIds.set(topic, topicId)
  }

  return topicIds
}

// The last SyncGroup version that does not carry the group's protocol type and name. From v5 a
// coordinator answers INCONSISTENT_GROUP_PROTOCOL to a request with either one null, so a request
// that names only one of them, or neither, cannot be sent above it.
// @see clients/src/main/java/org/apache/kafka/common/requests/SyncGroupRequest.java (Apache Kafka 4.3.1, areMandatoryProtocolTypeAndNamePresent)
const SYNC_GROUP_NO_PROTOCOL_MAX_VERSION = 4

// v11 is the retained ceiling for a request that carries no topic ids (safe for transaction
// version 1); v12 is still name-keyed, v13+ uses TopicId.
// @see clients/src/main/resources/common/message/ProduceRequest.json (Apache Kafka 4.4.0)
const PRODUCE_TOPIC_NAMES_MAX_VERSION = 11

// The last Produce, EndTxn and TxnOffsetCommit versions a transaction may use while its
// coordinator runs transaction version 1: the next version of each carries the second part of
// KIP-890 (partitions and offsets added implicitly, the epoch bumped per transaction).
// @see clients/src/main/java/org/apache/kafka/common/requests/EndTxnRequest.java (Apache Kafka 4.3, LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2)
const TRANSACTION_V1_MAX_VERSIONS = {
  [apiKeys.Produce]: 11,
  [apiKeys.EndTxn]: 4,
  [apiKeys.TxnOffsetCommit]: 4,
}

/**
 * The version cap a transactional EndTxn or TxnOffsetCommit takes: the last version before the
 * second part of KIP-890 under transaction version 1, none under 2.
 * @param {number} apiKey
 * @param {number} transactionVersion only 2 means transaction version 2
 * @returns {number|undefined} undefined when nothing caps the request
 */
const transactionVersionCap = (apiKey, transactionVersion) =>
  transactionVersion === 2 ? undefined : TRANSACTION_V1_MAX_VERSIONS[apiKey]

// The last TxnOffsetCommit version keyed by topic name. A request whose topics do not all have a
// usable id cannot be sent above it, whatever the broker advertises.
// @see clients/src/main/resources/common/message/TxnOffsetCommitRequest.json (Apache Kafka 4.4.0)
const TXN_OFFSET_COMMIT_TOPIC_NAMES_MAX_VERSION = 5

/**
 * The highest TxnOffsetCommit version one request may negotiate: the lower of its transaction
 * version's ceiling and its topic ids'. A transaction under version 1 stays at v4 or below even
 * when every topic has an id, because v5 and up carry the second part of KIP-890; a request
 * keyed by name stays at v5 or below. Only transaction version 2 with every topic's id lifts both.
 * @param {1|2} transactionVersion only 2 means transaction version 2
 * @param {Map<string, string>|undefined} topicIds the ids of every topic, when all of them have one
 * @returns {number|undefined} undefined when nothing caps the request
 */
const txnOffsetCommitCeiling = (transactionVersion, topicIds) => {
  const ceilings = [
    transactionVersionCap(apiKeys.TxnOffsetCommit, transactionVersion),
    topicIds === undefined ? TXN_OFFSET_COMMIT_TOPIC_NAMES_MAX_VERSION : undefined,
  ].filter((ceiling) => ceiling !== undefined)

  return ceilings.length === 0 ? undefined : Math.min(...ceilings)
}

// A transactional Produce under transaction version 2 is sent at exactly this version: v13 keys
// topics by id, while a transaction tracks its partitions by name.
// @see clients/src/main/resources/common/message/ProduceRequest.json (Apache Kafka 4.3.1)
const TRANSACTION_V2_PRODUCE_VERSION = 12

/**
 * The highest Produce version one request may negotiate before the caller's own `maxVersion`.
 * A request without topic ids is keyed by name, so it stays at v11 or below. A transactional one
 * is gated by its transaction version instead, whatever ids it carries: v11 or below under 1,
 * exactly v12 under 2, whose broker adds the partitions to the transaction itself (KIP-890).
 * @param {object} request
 * @param {string|null} [request.transactionalId]
 * @param {number} request.transactionVersion only 2 means transaction version 2
 * @param {Map<string, string>} [request.topicIds]
 * @returns {number|undefined} undefined when nothing caps the request
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense
 */
const produceCeiling = ({ transactionalId, transactionVersion, topicIds }) => {
  if (transactionalId != null) {
    return transactionVersion === 2
      ? TRANSACTION_V2_PRODUCE_VERSION
      : TRANSACTION_V1_MAX_VERSIONS[apiKeys.Produce]
  }

  return topicIds == null ? PRODUCE_TOPIC_NAMES_MAX_VERSION : undefined
}

/**
 * The library's own copy of a Produce request's `topicData`, read once by index: each topic's
 * name and partitions, each partition's index and first sequence, and its records taken over as
 * owned entries (`captureEntries`), the ones without a timestamp at `now`. A partition the
 * producer already took over carries its entries under `OWNED_RECORDS`, and they are used as they
 * are and taken from it, so the caller's object does not hold them until the answer. Nothing the
 * caller passed is read again.
 * @param {{ topic: string, partitions: { partition: number, firstSequence?: number,
 *   messages: object[] }[] }[]} topicData
 * @param {number} now
 * @returns {{ topic: string, partitions: { partition: number, firstSequence?: number,
 *   messages: import('../protocol/recordBatch/entries').RecordEntries }[] }[]}
 * @throws {import('../errors').KafkaJSInvalidConfigurationError} (a `KafkaJSNonRetriableError`) for
 *   a partition's `messages` that is not an array, a record that is missing or not an object, a
 *   record field that cannot be written, or a Buffer detached or out of bounds while it is read
 */
const captureTopicData = (topicData, now) => {
  const topics = []
  for (let t = 0, count = topicData.length; t < count; t++) {
    const { topic, partitions: sent } = topicData[t]
    const partitions = []
    for (let p = 0, length = sent.length; p < length; p++) {
      const {
        partition,
        firstSequence,
        compressionCodec,
        messages,
        [OWNED_RECORDS]: owned,
      } = sent[p]
      const taken = RecordEntries.is(owned)
      if (taken) sent[p][OWNED_RECORDS] = null
      partitions.push({
        partition,
        firstSequence,
        compressionCodec,
        messages: taken ? owned : captureEntries(messages, { now }),
      })
    }
    topics.push({ topic, partitions })
  }
  return topics
}

/**
 * Drops the records of a captured `topicData`, keeping each topic and partition its answer is
 * checked against.
 * @param {ReturnType<typeof captureTopicData>} topics
 * @returns {void}
 */
const releaseRecords = (topics) => {
  for (const { partitions } of topics) {
    for (const partition of partitions) {
      partition.messages = null
    }
  }
}

const PRIVATE = {
  SEND_REQUEST: Symbol('private:Broker:sendRequest'),
  API_VERSIONS_AT: Symbol('private:Broker:apiVersionsAt'),
  NEGOTIATE_API_VERSIONS_VERSION: Symbol('private:Broker:negotiateApiVersionsVersion'),
  NEGOTIATE: Symbol('private:Broker:negotiate'),
  IDENTITY: Symbol('private:Broker:apiVersionsIdentity'),
  RECOVER: Symbol('private:Broker:recoverFromApiVersions'),
  CAPPED_LOOKUPS: Symbol('private:Broker:cappedLookups'),
  SLOT_LOOKUP: Symbol('private:Broker:slotLookup'),
}

/** Acquires a socket as it is: the Broker sets each socket up itself before it writes. */
const NO_DIAL = Object.freeze({ dial: false })

/** @type {import("../protocol/requests").Lookup} */
const notInitializedLookup = () => {
  throw new Error('Broker not connected')
}

/**
 * @param {{ apiVersions: { apiKey: number, minVersion: number, maxVersion: number }[] }} response
 * @returns {import("../../types").ApiVersions}
 */
const toVersionMap = (response) =>
  response.apiVersions.reduce(
    (obj, version) =>
      Object.assign(obj, {
        [version.apiKey]: {
          minVersion: version.minVersion,
          maxVersion: version.maxVersion,
        },
      }),
    {}
  )

/**
 * The finalized features an ApiVersions response carries from v3 (tagged fields 1 and 2), keyed by
 * feature name. A response below v3, or one without the tags, finalizes nothing: `{}` and -1.
 * The epoch is an int64 the codec decodes as a decimal string.
 * @param {{ finalizedFeatures?: { name: string, minVersionLevel: number, maxVersionLevel: number }[], finalizedFeaturesEpoch?: string }} response
 * @returns {{ finalizedFeatures: { [name: string]: { minVersionLevel: number, maxVersionLevel: number } }, finalizedFeaturesEpoch: number }}
 * @see clients/src/main/resources/common/message/ApiVersionsResponse.json (Apache Kafka 4.3.1)
 */
const toFinalizedFeatures = ({ finalizedFeatures = [], finalizedFeaturesEpoch = '-1' }) => ({
  finalizedFeatures: Object.fromEntries(
    finalizedFeatures.map(({ name, minVersionLevel, maxVersionLevel }) => [
      name,
      { minVersionLevel, maxVersionLevel },
    ])
  ),
  finalizedFeaturesEpoch: Number(finalizedFeaturesEpoch),
})

/**
 * @param {string[]} typeFilters display names
 * @returns {boolean} whether dropping the filter on a broker with no group types yields the same
 *   set of groups: true only for `{Classic}` and for `{Classic, Consumer}`, because on such a
 *   broker every group is classic
 */
const isDroppableTypeFilter = (typeFilters) => {
  const requested = new Set(typeFilters)
  return (
    requested.has(GROUP_TYPES.classic) &&
    [...requested].every((type) => type === GROUP_TYPES.classic || type === GROUP_TYPES.consumer)
  )
}

/**
 * Each node in a Kafka cluster is called broker. This class contains
 * the high-level operations a node can perform.
 *
 * @type {import("../../types").Broker}
 */
module.exports = class Broker {
  /**
   * @param {Object} options
   * @param {import("../network/connectionPool")} options.connectionPool
   * @param {import("../../types").Logger} options.logger
   * @param {number} [options.nodeId]
   * @param {import("../../types").ApiVersions} [options.versions=null] The object with all available versions and APIs
   *                                 supported by this cluster. The output of broker#apiVersions
   * @param {Function|null} [options.onReady=null] private ready-advertisement notification, contained
   * @param {number} [options.authenticationTimeout=10000]
   * @param {boolean} [options.allowAutoTopicCreation=true] If this and the broker config 'auto.create.topics.enable'
   *                                                are true, topics that don't exist will be created when
   *                                                fetching metadata.
   * @param {() => {clusterId: string|null, nodeId: number}} [options.metadataIdentity] private
   *   getter of the cluster and node this broker is meant to be (KIP-1242), read when each
   *   ApiVersions request is built and never cached; without one the requests name no identity
   * @param {boolean} [options.metadataClusterCheck=true] `false` sends no identity in ApiVersions
   *   v5 whatever the strategy; it does not change how a `REBOOTSTRAP_REQUIRED` answer is handled
   * @param {'rebootstrap'|'none'} [options.metadataRecoveryStrategy='rebootstrap'] `'none'` sends no
   *   identity and ignores `REBOOTSTRAP_REQUIRED` as a recovery trigger
   * @param {(error: Error, source: {broker: Broker, pool: object, guard?: (frameLength?: number) => Error|null}) => Promise<void>} [options.onApiVersionsFailure]
   *   private observer of a `REBOOTSTRAP_REQUIRED` answer to this broker's ApiVersions request,
   *   awaited before the error is thrown; it must not reject. `guard` is the lifecycle check the
   *   failed `connect()` was called with, so recovery can stop when that lifecycle closes
   * @param {{ enter: () => void, leave: () => void }|null} [options.metadataHold=null] private
   *   counter of this broker's Metadata requests: entered when one is queued, left when it settles
   */
  constructor({
    connectionPool,
    logger,
    nodeId = null,
    versions = null,
    onReady = null,
    authenticationTimeout = 10000,
    allowAutoTopicCreation = true,
    metadataIdentity = null,
    metadataClusterCheck = true,
    metadataRecoveryStrategy = 'rebootstrap',
    onApiVersionsFailure = null,
    metadataHold = null,
  }) {
    this.connectionPool = connectionPool
    this.onReady = onReady
    this.metadataHold = metadataHold

    /**
     * Whether this broker was replaced (`retire()`). It never goes back: a pool offered later is
     * refused, so the pool attached to a retired broker is itself retired.
     * @type {boolean}
     */
    this.retired = false
    this.nodeId = nodeId
    this.rootLogger = logger
    this.logger = logger.namespace('Broker')
    this.versions = versions

    /**
     * The finalized features of the ApiVersions response `versions` came from (v3+), keyed by
     * feature name. Replaced together with `versions` at every negotiation, so both always
     * describe the same connection generation; `{}` before the first one.
     * @type {{ [name: string]: { minVersionLevel: number, maxVersionLevel: number } }}
     */
    this.finalizedFeatures = {}

    /**
     * The epoch `finalizedFeatures` were finalized at: -1 when the broker sent none, which every
     * response below ApiVersions v3 does. The features are meaningful only when it is >= 0.
     * @type {number}
     */
    this.finalizedFeaturesEpoch = -1

    /**
     * Per pool slot, the table that slot negotiated on its own socket and the slot generation
     * (`connectionPool.generationAt`) it was learned at. KIP-35 makes versions valid per
     * connection, so a slot whose socket was (re)established since is negotiated again before it
     * carries a request; versions handed in by `BrokerPool` are a hint only. Empty before the
     * first negotiation and after the pool is replaced.
     * @type {Array<{ generation: number, versions: import("../../types").ApiVersions,
     *   lookup: import("../protocol/requests").Lookup }|undefined>}
     */
    this.slotTables = []
    this.authenticationTimeout = authenticationTimeout
    this.allowAutoTopicCreation = allowAutoTopicCreation
    this.metadataIdentity = metadataIdentity
    this.metadataClusterCheck = metadataClusterCheck
    this.metadataRecoveryStrategy = metadataRecoveryStrategy
    this.onApiVersionsFailure = onApiVersionsFailure

    // Standalone and replacement pools must honor the Broker's legacy authenticationTimeout.
    this.connectionPool.authenticationTimeout = authenticationTimeout
    for (const connection of this.connectionPool.pool) {
      connection.authenticationTimeout = authenticationTimeout
    }

    // A queued caller must outlast one complete setup and its maximum reconnect wait.
    const lockTimeout =
      this.connectionPool.setupPolicy.timeoutCeiling +
      Math.ceil(1.2 * this.connectionPool.setupPolicy.waitCeiling)
    this.brokerAddress = `${this.connectionPool.host}:${this.connectionPool.port}`

    this.lock = new Lock({
      timeout: lockTimeout,
      description: `connect to broker ${this.brokerAddress}`,
    })

    this.lookupRequest = notInitializedLookup
    this[PRIVATE.CAPPED_LOOKUPS] = new Map()

    /**
     * The `lookupRequest` installed by the first negotiation: builds each request from the table
     * of the slot it is sent on (`tableFor`). A slot that has not negotiated on this pool yet
     * builds from `versions`, a hint `SEND_REQUEST` checks against the slot's own table once that
     * slot is set up, before anything is written.
     * @type {import("../protocol/requests").Lookup}
     */
    this[PRIVATE.SLOT_LOOKUP] = (apiKey, definition) => {
      const table = this.tableFor(apiKey)
      return table ? table.lookup(apiKey, definition) : lookup(this.versions)(apiKey, definition)
    }
  }

  /**
   * Swaps in a whole new connection pool (e.g. after `ILLEGAL_SASL_STATE`, which the old pool
   * can't recover from). The replacement is numbered on from the generation of the pool it
   * replaces, so a `(broker, generation)` pair never repeats while the broker lives and a failure
   * of the old pool cannot be mistaken for one of the new. It must be unconnected. Dropping the
   * slot tables here, rather than leaving that to the caller, guarantees each slot of the
   * replacement pool negotiates on its own socket before it carries a request.
   *
   * A retired broker stays retired: the pool offered is retired and closed in the background,
   * having opened nothing, and the broker keeps its own. This does not throw, so a caller that
   * built the pool before the broker was retired (the illegal-SASL recovery, an endpoint hint)
   * finds the broker retired at its next `connect()`, which refuses.
   *
   * @public
   * @param {import("../network/connectionPool")} connectionPool
   * @returns {boolean} whether the pool was installed; false for a retired broker
   */
  replaceConnectionPool(connectionPool) {
    if (this.retired) {
      connectionPool.retire()
      this.closeInBackground(connectionPool, 'Failed to close the pool of a retired broker')
      return false
    }

    connectionPool.continueGenerationFrom(this.connectionPool.generation)
    this.connectionPool = connectionPool
    this.connectionPool.authenticationTimeout = this.authenticationTimeout
    for (const connection of this.connectionPool.pool) {
      connection.authenticationTimeout = this.authenticationTimeout
    }
    this.slotTables = []
    this[PRIVATE.CAPPED_LOOKUPS].clear()
    return true
  }

  /**
   * A broker is only "connected" once it can actually serve a request: one of its pool's sockets
   * is up, authenticated where required, **and** has negotiated ApiVersions on itself since it was
   * last (re)established (KIP-35 rule 7: a table learned over another or a superseded socket is
   * not valid for this one). A request for a slot that is not ready yet sets that slot up first,
   * so one ready socket is enough to serve every request. Without the negotiation term, a caller
   * outside `connect()`'s lock (`BrokerPool#connectBroker`'s own check, most notably) could see a
   * freshly connected socket as ready, skip `connect()`, and crash the first real request on
   * "Broker not connected".
   *
   * This tightens `isConnected()`'s public meaning: it used to report only socket-level
   * connectivity, so a `Broker` handed to user code (e.g. via `Cluster#findBroker`) could see
   * `true` before this broker was actually able to serve a request. The only direction this can
   * change an answer is false-"connected" becoming a correct `false`.
   *
   * @public
   * @param {object} [options]
   * @param {number} [options.apiKey] asks about the one slot this API's requests use instead
   * @returns {boolean}
   */
  isConnected(options) {
    const pool = this.connectionPool
    if (options?.apiKey !== undefined)
      return this.slotReady(pool, pool.connectionIndexFor(options.apiKey))
    for (let index = 0; index < pool.pool.length; index += 1) {
      if (this.slotReady(pool, index)) return true
    }
    return false
  }

  /**
   * Whether one slot can carry a request now: its socket is up, authenticated where required,
   * and negotiated on itself.
   * @private
   * @param {import("../network/connectionPool")} pool
   * @param {number} index slot index
   * @returns {boolean}
   */
  slotReady(pool, index) {
    const connection = pool.pool[index]
    return (
      connection.isConnected() &&
      (!pool.sasl || connection.isAuthenticated()) &&
      this.slotNegotiated(pool, index)
    )
  }

  /**
   * Whether one slot's current socket negotiated the table recorded for it. Connected or not is
   * not asked: a socket the pool re-established since has a new generation, so it is false.
   * @private
   * @param {import("../network/connectionPool")} pool
   * @param {number} index slot index
   * @returns {boolean}
   */
  slotNegotiated(pool, index) {
    const table = this.slotTables[index]
    return table !== undefined && table.generation === pool.generationAt(index)
  }

  /**
   * Records the table one slot negotiated on its own socket. It also becomes the broker's
   * `versions` and finalized features (the latest negotiation on any slot), and from the first
   * one on `lookupRequest` builds each request from its own slot's table (`tableFor`).
   * @internal
   * @param {number} index slot index
   * @param {number} generation the slot generation (`connectionPool.generationAt`) it was learned at
   * @param {import("../../types").ApiVersions} versions
   * @param {ReturnType<typeof toFinalizedFeatures>} [features] none finalized when omitted
   * @returns {void}
   */
  recordSlotVersions(
    index,
    generation,
    versions,
    { finalizedFeatures, finalizedFeaturesEpoch } = toFinalizedFeatures({})
  ) {
    this.slotTables[index] = { generation, versions, lookup: lookup(versions) }
    this.versions = versions
    this.finalizedFeatures = finalizedFeatures
    this.finalizedFeaturesEpoch = finalizedFeaturesEpoch
    this.lookupRequest = this[PRIVATE.SLOT_LOOKUP]
    this[PRIVATE.CAPPED_LOOKUPS].clear()
  }

  /**
   * The table the slot of `apiKey` negotiated last on this pool. Its socket may have been
   * re-established since; the send path then negotiates that slot again and checks the request
   * against the new table before it writes (see `SEND_REQUEST`).
   * @private
   * @param {number} apiKey
   * @returns {{ generation: number, versions: import("../../types").ApiVersions,
   *   lookup: import("../protocol/requests").Lookup }|null} null while that slot has not
   *   negotiated on this pool
   */
  tableFor(apiKey) {
    const tables = this.slotTables
    if (!tables?.length) return null
    return tables[this.connectionPool.connectionIndexFor(apiKey)] ?? null
  }

  /**
   * The version ranges requests for `apiKey` are chosen from: its slot's table (see `tableFor`),
   * else `versions`, the latest negotiation on any slot or the hint the broker was built with.
   * @internal
   * @param {number} apiKey
   * @returns {import("../../types").ApiVersions|null}
   */
  versionsFor(apiKey) {
    return this.tableFor(apiKey)?.versions ?? this.versions
  }

  /**
   * Sets up one socket of the pool: dials it, negotiates API versions on it and authenticates it,
   * all within one setup budget, the way the Java client readies each connection.
   *
   * Only the slot a request needs is opened. With `apiKey`, that is the slot this API's requests
   * use; without, nothing happens while any slot is ready (`isConnected()`), else the first slot,
   * which carries every request but Fetch, ShareFetch and ShareAcknowledge. So a broker that only
   * leads partitions a consumer fetches from holds one socket.
   *
   * ApiVersions is re-run on a slot whenever its socket was (re)established since that slot last
   * negotiated (KIP-35 rule 7: version information is valid only for the connection it was learned
   * on), and the table is used for that slot's requests only. The same negotiation also retains
   * the broker's finalized features (`finalizedFeatures`, `finalizedFeaturesEpoch`).
   *
   * An established, negotiated connection reauthenticates under the SASL cap without starting
   * another physical setup budget or changing the node's setup failure state. A replaced pool
   * cancels its setup without recording a physical failure.
   *
   * @public
   * @param {object} [options]
   * @param {(frameLength?: number) => Error|null} [options.guard] a producer's private check of its
   *   lifecycle, asked before the lock, the connection, the negotiation and the authentication, and
   *   after each: an error it returns is thrown, so a closed producer goes no further
   * @param {number} [options.apiKey] sets up the slot this API's requests use
   * @returns {Promise}
   * @throws {KafkaJSConnectionError} when this broker was retired
   * @throws {KafkaJSConnectionClosedError} when its pool was replaced while connecting
   * @throws {Error} the error the guard returned
   */
  async connect({ guard, preDialGuard, preDialCancel, apiKey } = {}) {
    const operation = currentDeadline()
    if (operation)
      return operation.wait(() =>
        sharedSetup(() => this.connect({ guard, preDialGuard, preDialCancel, apiKey }))
      )
    this.throwIfRetired()
    this.throwIfRefused(guard)
    this.throwIfRefused(preDialGuard)
    await this.lock.acquire()
    try {
      this.throwIfRetired()
      this.throwIfRefused(guard)
      this.throwIfRefused(preDialGuard)
      if (this.isConnected(apiKey === undefined ? undefined : { apiKey })) {
        return
      }

      const pool = this.connectionPool
      const index = apiKey === undefined ? 0 : pool.connectionIndexFor(apiKey)
      const connection = pool.pool[index]
      const blackout = pool.authenticationBlackoutEntry()
      if (blackout && (!connection.isConnected() || (pool.sasl && !connection.isAuthenticated()))) {
        await pool.getConnection(index)
      }
      if (
        connection.isConnected() &&
        !connection.setupAttempt &&
        this.slotNegotiated(pool, index)
      ) {
        const generation = pool.generation
        try {
          await connection.authenticate()
          this.throwIfRefused(guard)
          this.throwIfRetired()
          this.throwIfReplaced(pool)
        } catch (error) {
          attachFailureSource(error, { broker: this, generation })
          throw error
        }
        return
      }
      const existingAttempt = connection.setupAttempt?.status === 'active'
      const attempt = existingAttempt ? connection.setupAttempt : pool.beginSetup()
      attempt.brokerManaged = true
      let setupGeneration = pool.generation
      const originalPool = () => {
        attempt.assertCurrent()
        this.throwIfRefused(guard)
        this.throwIfRetired()
        this.throwIfReplaced(pool)
      }
      try {
        await connection.connect({
          attempt,
          ...(existingAttempt ? null : { preDialGuard, preDialCancel }),
        })
        originalPool()

        // Read once, right after the dial: the socket the table below is learned on.
        const generation = pool.generationAt(index)
        setupGeneration = pool.generation
        if (!this.slotNegotiated(pool, index)) {
          const response = await attempt.guard(
            this[PRIVATE.NEGOTIATE](() => attempt.refusal() || (guard && guard()), connection),
            { phase: 'ApiVersions' }
          )
          originalPool()
          this.recordSlotVersions(
            index,
            generation,
            toVersionMap(response),
            toFinalizedFeatures(response)
          )
        }

        this.throwIfRetired()
        connection.setVersions(this.slotTables[index].versions)

        await connection.authenticate({ attempt })
        originalPool()
        connection.finishSetup(attempt)
        try {
          this.onReady?.()
        } catch {}
      } catch (error) {
        if (this.connectionPool !== pool) {
          attempt.cancel(error)
        } else {
          attempt.fail(error)
        }
        attachFailureSource(error, { broker: this, generation: setupGeneration })
        await this[PRIVATE.RECOVER](error, pool, guard)
        throw error
      }
    } finally {
      await this.lock.release()
    }
  }

  /**
   * Closes the connections of this broker. It stays reusable: a later `connect()` works.
   * @public
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms to wait for the requests of each connection; the
   *   pool's own bound when omitted, which is none unless the cluster set one
   * @returns {Promise}
   */
  async disconnect(options) {
    await this.connectionPool.destroy(options)
  }

  /**
   * Retires a broker that was replaced: its pool opens nothing again, so an operation that held a
   * reference across an await fails with a retriable `KafkaJSConnectionError` (from `connect()`,
   * `getConnection()` or `send()`) and looks the broker up again, and its connections drain for at
   * most `drainTimeout`. A retired broker stays retired. The connections are closed even when
   * fencing the pool throws; the first failure rejects once they are.
   * @private
   * @param {object} [options]
   * @param {number} [options.drainTimeout] ms to wait for requests; the pool's own when omitted
   * @returns {Promise<void>} settles when the connections are closed
   * @throws {Error} the fencing failure, else the close failure
   */
  async retire(options) {
    this.retired = true
    // Boxed, so a falsy reason still counts as a failure.
    let failure = null
    try {
      this.connectionPool.retire()
    } catch (reason) {
      failure = { reason }
    }
    try {
      await this.disconnect(options)
    } catch (reason) {
      failure ??= { reason }
    }
    if (failure) throw failure.reason
  }

  /**
   * @private
   * @throws {KafkaJSConnectionError} when this broker was retired, whichever pool is attached
   */
  throwIfRetired() {
    if (this.retired && !this.connectionPool.retired) {
      this.connectionPool.retire()
    }

    this.connectionPool.throwIfRetired()
  }

  /**
   * Negotiates the API versions of the current connection (KIP-35, KIP-511).
   *
   * The client asks for the highest ApiVersions version it implements. A broker that does not
   * support it answers UNSUPPORTED_VERSION (35) with a **v0-shaped body** that still carries the
   * `api_keys` entry for ApiVersions itself, so the retry can pick the exact best version in one
   * step; a broker below Kafka 4.4 therefore completes the negotiation at v4 after a first v5
   * request that named no identity it could check. An empty array means a pre-2.4 broker: fall
   * back to v0. INVALID_REQUEST (42) means the broker rejected the client software name or version
   * and is fatal for this connection; it is only handled on the first attempt, since the retried
   * version is always ≤ v4 and sends no identity for a broker to reject.
   *
   * A v5 request names the cluster and node this broker is meant to be once both are known
   * (KIP-1242). A broker that disagrees answers REBOOTSTRAP_REQUIRED (129), which this throws as
   * the typed error; its two callers, `connect()` and `apiVersions()`, hand it to the pool's
   * observer before they throw it on. Under `metadataRecoveryStrategy: 'none'` no identity is
   * sent and the observer is never asked.
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-511%3A+Collect+and+Expose+Client%27s+Name+and+Version+in+the+Brokers
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-1242%3A+Rebootstrap+on+cluster+or+node+mismatch
   *
   * @public
   * @param {object} [options] internal fresh-response selection
   * @param {boolean} [options.includeFeatures=false] return the complete fresh response
   * @returns {Promise<import("../../types").ApiVersions>} version map by default, the complete
   *   decoded response when `includeFeatures` is set
   * @throws {Error} negotiation, protocol, lifecycle or deadline failure
   */
  async apiVersions({ includeFeatures = false } = {}) {
    const pool = this.connectionPool
    let response
    try {
      response = await this[PRIVATE.NEGOTIATE]()
    } catch (error) {
      await this[PRIVATE.RECOVER](error, pool)
      throw error
    }

    return includeFeatures ? response : toVersionMap(response)
  }

  /**
   * The ApiVersions round trip behind `apiVersions()`, resolving the whole decoded response so
   * `connect()` can keep its finalized features as well as its version table.
   * @private
   * @param {(frameLength?: number) => Error|null} [guard] a producer's private pre-write check
   * @returns {Promise<object>} the decoded ApiVersions response
   * @throws {KafkaJSNonRetriableError} when the broker rejects this client's software identity
   */
  async [PRIVATE.NEGOTIATE](guard, connection = null) {
    const bestImplementedVersion = Math.max(...requests.ApiVersions.versions.map(Number))

    try {
      return await this[PRIVATE.API_VERSIONS_AT](bestImplementedVersion, guard, connection)
    } catch (e) {
      this.throwIfRefused(guard)
      if (e.type === 'INVALID_REQUEST') {
        await this.disconnect()
        throw new KafkaJSNonRetriableError(
          {
            message: `The broker rejected this client's software name or version (INVALID_REQUEST); see KIP-511`,
            type: e.type,
            code: e.code,
          },
          { cause: e }
        )
      }

      if (e.type !== 'UNSUPPORTED_VERSION') {
        throw e
      }

      const retryVersion = this[PRIVATE.NEGOTIATE_API_VERSIONS_VERSION](
        e.apiVersions,
        bestImplementedVersion
      )

      return await this[PRIVATE.API_VERSIONS_AT](retryVersion, guard, connection)
    }
  }

  /**
   * The version `lookup()` would select for one API on this broker's current table, as a number.
   *
   * `lookup()` returns a *builder*, so a caller cannot read the negotiated version without
   * building a request; this answers the question directly. It never throws: a broker that
   * advertises nothing usable answers `null`, which callers read as "this API is not available
   * here" and degrade rather than crash.
   *
   * @internal
   * @param {number} apiKey
   * @param {object} definition the entry from `requests`
   * @param {{ [apiKey: number]: number }} [maxVersions] the same optional ceiling `lookup` takes
   * @returns {number|null} the version, or null when this broker cannot serve the API - including
   *   before it has been connected, when nothing has been negotiated yet
   */
  negotiatedVersion(apiKey, definition, maxVersions) {
    const versions = this.versionsFor(apiKey)
    // Null until the first successful connect(), and `selectVersion` would dereference it.
    if (versions == null) {
      return null
    }

    try {
      return selectVersion(versions, apiKey, definition, maxVersions)
    } catch (e) {
      if (e.name === 'KafkaJSServerDoesNotSupportApiKey') {
        return null
      }

      throw e
    }
  }

  /**
   * `lookupRequest`, with an optional per-request ceiling.
   *
   * A capped builder is memoised per `(apiKey, maxVersion)` because the cap is a hot-path
   * decision — a fetch keyed by name capped at v12, a produce held at v11 or
   * v12 by its transaction version — and rebuilding the selector per request would allocate on
   * it. The map holds one entry per cap a caller uses, a handful per `Broker` instance. An API's
   * key selects its slot, so one entry has one table (`tableFor`); the map is cleared whenever a
   * slot records a table or the pool is replaced, so it can never outlive the table it was derived
   * from.
   *
   * @internal
   * @param {number} apiKey
   * @param {object} definition the entry from `requests`
   * @param {number} [maxVersion] the highest version this request may negotiate
   * @returns {import("../protocol/requests").Request}
   * @throws {Error} `Broker not connected` before the first successful `connect()`, same as
   *   `lookupRequest` itself — a cap must not bypass that guard by reaching for `this.versions`
   *   (still `null` at that point) directly.
   * @throws {KafkaJSServerDoesNotSupportApiKey} when no implemented version is at or below the cap
   */
  lookupRequestWithMax(apiKey, definition, maxVersion) {
    if (maxVersion === undefined || this.lookupRequest === notInitializedLookup) {
      return this.lookupRequest(apiKey, definition)
    }

    const key = `${apiKey}:${maxVersion}`
    const memoised = this[PRIVATE.CAPPED_LOOKUPS].get(key)

    if (memoised) {
      return memoised
    }

    const built = lookup(this.versionsFor(apiKey), { [apiKey]: maxVersion })(apiKey, definition)
    this[PRIVATE.CAPPED_LOOKUPS].set(key, built)
    return built
  }

  /**
   * @private
   * @param {number} version
   * @param {(frameLength?: number) => Error|null} [guard] a producer's private pre-write check
   */
  async [PRIVATE.API_VERSIONS_AT](version, guard, connection = null) {
    this.throwIfRefused(guard)
    const apiVersions = requests.ApiVersions.protocol({ version })(this[PRIVATE.IDENTITY]())
    if (connection) return connection.send({ ...apiVersions, guard, responseGuard: guard })
    return await this[PRIVATE.SEND_REQUEST](
      {
        ...apiVersions,
        requestTimeout: this.connectionPool.connectionTimeout,
      },
      guard
    )
  }

  /**
   * The identity a v5 ApiVersions request names, read now and never cached, so a cluster the pool
   * has since learned or replaced is the one a later request names. Versions below 5 take no
   * identity, so what this returns never reaches their bytes.
   * @private
   * @returns {{clusterId: string|null, nodeId: number}|undefined} undefined when the cluster check
   *   is off, under the `none` strategy and for a broker built without a getter, which name no
   *   identity
   */
  [PRIVATE.IDENTITY]() {
    if (
      !this.metadataClusterCheck ||
      this.metadataRecoveryStrategy === 'none' ||
      !this.metadataIdentity
    )
      return undefined
    return this.metadataIdentity()
  }

  /**
   * Hands a REBOOTSTRAP_REQUIRED answer to the pool's observer, unless this broker no longer owns
   * the pool the request went out on or the strategy is `none`; any other error is left alone. It
   * runs only after the caller has finished with its own state (`connect()` has recorded the
   * failed attempt), because recovery retires this broker and cancels what is still set up on it.
   * The caller throws the answer either way: the round trip that got it never succeeds or
   * publishes anything.
   * @private
   * @param {Error} error what the negotiation failed with
   * @param {import("../network/connectionPool")} pool the pool the negotiation started on
   * @param {(frameLength?: number) => Error|null} [guard] the lifecycle check of the `connect()`
   *   that negotiated, handed on so the recovery it starts stops when that lifecycle closes
   * @returns {Promise<void>} settles once the observer has; the observer does not reject
   */
  async [PRIVATE.RECOVER](error, pool, guard) {
    if (
      error?.type !== 'REBOOTSTRAP_REQUIRED' ||
      this.metadataRecoveryStrategy !== 'rebootstrap' ||
      !this.onApiVersionsFailure ||
      this.retired ||
      this.connectionPool !== pool
    ) {
      return
    }

    await this.onApiVersionsFailure(error, { broker: this, pool, guard })
  }

  /**
   * @private
   * @param {{ apiKey: number, maxVersion: number }[]} [brokerVersions] the api_keys array the
   *        broker returned alongside UNSUPPORTED_VERSION
   * @param {number} bestImplementedVersion
   * @returns {number} the single version to retry with
   */
  [PRIVATE.NEGOTIATE_API_VERSIONS_VERSION](brokerVersions, bestImplementedVersion) {
    const advertised = (brokerVersions || []).find(
      (version) => version.apiKey === apiKeys.ApiVersions
    )

    if (advertised == null) {
      return 0
    }

    const candidate = Math.min(bestImplementedVersion, advertised.maxVersion)

    // A malformed api_keys entry (missing or negative maxVersion) must not turn the retry into
    // `versions[undefined] is not a function`; v0 is always implemented and always parseable.
    return requests.ApiVersions.versions.includes(String(candidate)) ? candidate : 0
  }

  /**
   * @public
   * @type {import("../../types").Broker['metadata']}
   * @param {string[]} [topics=[]] An array of topics to fetch metadata for.
   *                            If no topics are specified fetch metadata for all topics
   * @param {object} [options]
   * @param {(frameLength?: number) => Error|null} [options.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @param {boolean} [options.allowAutoTopicCreation] overrides only this request
   * @param {boolean} [options.includeTopicAuthorizedOperations=false] requests raw topic masks from v8
   * @param {boolean} [options.includeClusterAuthorizedOperations=false] requests the raw cluster mask
   *   on Metadata v8-v10, capping the version at 10 when the broker offers one
   * @param {boolean} [options.lenient=false] retains per-topic/partition errors in data
   * @param {boolean} [options.allowLeaderless=false] keeps a partition without a leader in data;
   *   other errors still throw
   * @param {boolean} [options.retainTopicErrors=false] keeps every topic and partition error in
   *   data for the caller to judge, topics first (see the Metadata `checkPartitions`); only a
   *   top-level error throws
   * @param {() => (() => void)|void} [options[ON_WRITE]] internal (`./privateOptions`): called once,
   *   immediately before the request is written to the socket
   * @returns {Promise<object>} decoded response; no cache installation
   * @throws {Error} original transport/auth/parse failure or guard refusal
   */
  async metadata(topics = [], options = {}) {
    // Counted from the call to the settlement, on every exit, so telemetry waits for the answer.
    const hold = this.metadataHold
    hold?.enter()
    try {
      const {
        guard,
        lenient = false,
        allowLeaderless = false,
        retainTopicErrors = false,
        includeTopicAuthorizedOperations = false,
        includeClusterAuthorizedOperations = false,
        allowAutoTopicCreation = this.allowAutoTopicCreation,
      } = options
      this.throwIfRefused(guard)
      const cap =
        includeClusterAuthorizedOperations &&
        this.negotiatedVersion(apiKeys.Metadata, requests.Metadata, { [apiKeys.Metadata]: 10 }) !==
          null
          ? 10
          : undefined
      const metadata = this.lookupRequestWithMax(apiKeys.Metadata, requests.Metadata, cap)
      const shuffledTopics = shuffle(topics)
      const protocolRequest = metadata({
        topics: shuffledTopics,
        allowAutoTopicCreation,
        lenient,
        allowLeaderless,
        retainTopicErrors,
        includeTopicAuthorizedOperations,
        includeClusterAuthorizedOperations,
      })
      if (options[ON_WRITE]) protocolRequest.onWrite = options[ON_WRITE]
      return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
    } finally {
      hold?.leave()
    }
  }

  /**
   * Describes topics partition by partition, one page at a time (KIP-966). Any broker answers.
   *
   * The broker returns topics in name order, at most `responsePartitionLimit` partitions per page,
   * and `nextCursor` names where the next page starts, or is `null` after the last one. A topic the
   * broker cannot describe comes back as a row with its own `errorCode` and a `null` topic id, not
   * as an error. An empty `topics` list asks for every topic.
   * @public
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas
   * @param {object} request
   * @param {string[]} request.topics the topic names to describe
   * @param {number} [request.responsePartitionLimit=2000] the most partitions one page holds; the
   *   broker clamps it to at least 1 and at most its own limit
   * @param {{ topicName: string, partitionIndex: number }|null} [request.cursor=null] the topic and
   *   partition to resume from; the topic must be in `topics`
   * @returns {Promise<{ throttleTime: number, clientSideThrottleTime: number, topics: object[],
   *   nextCursor: { topicName: string, partitionIndex: number }|null }>}
   * @throws {KafkaJSServerDoesNotSupportApiKey} when the broker does not offer the API
   */
  async describeTopicPartitions({ topics, responsePartitionLimit = 2000, cursor = null }) {
    const describeTopicPartitions = this.lookupRequest(
      apiKeys.DescribeTopicPartitions,
      requests.DescribeTopicPartitions
    )
    return await this[PRIVATE.SEND_REQUEST](
      describeTopicPartitions({ topics, responsePartitionLimit, cursor })
    )
  }

  /**
   * Sends one Produce request. `topicData` is read once, during this call and before it first
   * waits: each record becomes bytes the library owns, and a record without a timestamp takes the
   * time of this call. Changing a record, a Buffer or the arrays afterwards changes nothing sent.
   * @public
   * @param {Object} request
   * @param {Array} request.topicData An array of messages per topic and per partition, example:
   *                          [
   *                            {
   *                              topic: 'test-topic-1',
   *                              partitions: [
   *                                {
   *                                  partition: 0,
   *                                  firstSequence: 0,
   *                                  messages: [
   *                                    { key: '1', value: 'A' },
   *                                    { key: '2', value: 'B' },
   *                                  ]
   *                                },
   *                                {
   *                                  partition: 1,
   *                                  firstSequence: 0,
   *                                  messages: [
   *                                    { key: '3', value: 'C' },
   *                                  ]
   *                                }
   *                              ]
   *                            },
   *                            {
   *                              topic: 'test-topic-2',
   *                              partitions: [
   *                                {
   *                                  partition: 4,
   *                                  firstSequence: 0,
   *                                  messages: [
   *                                    { key: '32', value: 'E' },
   *                                  ]
   *                                },
   *                              ]
   *                            },
   *                          ]
   * @param {number} [request.acks=-1] Control the number of required acks.
   *                           -1 = all replicas must acknowledge
   *                            0 = no acknowledgments
   *                            1 = only waits for the leader to acknowledge
   * @param {number} [request.timeout=30000] The time to await a response in ms
   * @param {string} [request.transactionalId=null]
   * @param {number} [request.producerId=-1] Broker assigned producerId
   * @param {number} [request.producerEpoch=0] Broker assigned producerEpoch
   * @param {import("../../types").CompressionTypes} [request.compression=CompressionTypes.None] Compression codec
   * @param {number} [request.compressionLevel] optional level for the selected codec
   * @param {?Function} [request.compressionCodec] the codec factory a producer send pinned at its
   *   call, used instead of the registry; absent, the registry's factory for `compression` at
   *   encode. Internal: serves the producer's send path; not typed.
   * @param {Map<string, string>} [request.topicIds] topic name to topic id. When every topic in
   *   this request has one, the request can be negotiated at v13, which keys topics by id
   *   (KIP-516); the inverse map is derived here and bound onto the response codec so the decoded
   *   shape - and the `topic` field of a produce error - is unchanged at every version.
   * @param {number} [request.maxVersion] the highest version this request may negotiate
   * @param {1|2} [request.transactionVersion=1] the transaction version in force for a request
   *   carrying a `transactionalId`: 1 keeps it at v11 or below; 2 sends it at v12, whose broker
   *   adds the partitions to the transaction itself (KIP-890). A transactional request never uses
   *   v13. Ignored without a `transactionalId`.
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check;
   *   the complete encoded frame length is supplied only at transmission
   * @param {*} [request[OWNER]] internal attempt or binding identity for pending revocation
   * @param {() => void} [request[ON_WRITE]] internal (`./privateOptions`): called once,
   *   synchronously, at the physical write, after the final guard
   * @param {() => void} [request[ON_QUEUED]] internal (`./privateOptions`): called once,
   *   synchronously, when the request takes its place in its connection's write order
   * @param {boolean} [request.perPartitionResults=false] resolve every partition's outcome, a
   *   failing one included, instead of throwing the first failing partition's error. With
   *   `acks: 0` the broker sends no response, so the call resolves `undefined` either way. An
   *   answer with a duplicate row, or a row the request did not carry, rejects with a retriable
   *   `KafkaJSError`; a row that is missing is not an error here, and the caller retries the
   *   batch it belonged to. A request without this option keeps its existing parse and is not
   *   checked. Internal: serves the producer's send path; not typed.
   * @returns {Promise<object|import('../protocol/requests/produce/partitionResults').PartitionResult[]|undefined>}
   *   the decoded response, or with `perPartitionResults` one `PartitionResult` per partition;
   *   `undefined` with `acks: 0`
   * @throws {KafkaJSServerDoesNotSupportApiKey} under transaction version 2, when the version the
   *   request would negotiate is below Produce v12 - this broker offers no v12, or `maxVersion` is
   *   under 12 - because a lower version would not add the partition to the transaction
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense
   */
  async produce({
    topicData,
    topicIds,
    transactionalId,
    producerId,
    producerEpoch,
    acks = -1,
    timeout = 30000,
    compression = Compression.None,
    compressionLevel,
    compressionCodec,
    maxVersion,
    transactionVersion = 1,
    perPartitionResults = false,
    guard,
    [OWNER]: owner,
    [ON_WRITE]: onWrite,
    [ON_QUEUED]: onQueued,
  }) {
    this.throwIfRefused(guard)
    // The ceiling is permanent, not scaffolding: `Broker` is a public type and
    // `broker.produce({ topicData })` must keep working forever. A caller may still ask for less.
    const ceiling = produceCeiling({
      transactionalId,
      transactionVersion,
      topicIds,
    })
    const cap =
      ceiling === undefined
        ? maxVersion
        : Math.min(ceiling, maxVersion === undefined ? Infinity : maxVersion)

    const produce = this.lookupRequestWithMax(apiKeys.Produce, requests.Produce, cap)
    // Asked rather than read off the built request, unlike `fetch`: the id -> name map below has
    // to exist before the builder runs, because the response codec is bound to it.
    // `negotiatedVersion` with no cap map is the uncapped question; passing a sentinel through the
    // map to mean "no cap" would be a workaround for `undefined`.
    const version =
      cap === undefined
        ? this.negotiatedVersion(apiKeys.Produce, requests.Produce)
        : this.negotiatedVersion(apiKeys.Produce, requests.Produce, {
            [apiKeys.Produce]: cap,
          })

    if (ceiling === TRANSACTION_V2_PRODUCE_VERSION && version < TRANSACTION_V2_PRODUCE_VERSION) {
      const { minVersion, maxVersion: offeredMax } = this.versionsFor(apiKeys.Produce)[
        apiKeys.Produce
      ]
      const offers = `Broker ${this.brokerAddress} offers Produce v${minVersion}-v${offeredMax}`
      throw new KafkaJSServerDoesNotSupportApiKey(
        offeredMax < TRANSACTION_V2_PRODUCE_VERSION
          ? `${offers}, but a transaction under transaction version 2 needs v${TRANSACTION_V2_PRODUCE_VERSION}`
          : `${offers}, but maxVersion ${maxVersion} leaves a transaction under transaction version 2 ` +
              `below the v${TRANSACTION_V2_PRODUCE_VERSION} it needs`,
        { apiKey: apiKeys.Produce, apiName: 'Produce' }
      )
    }

    // Built only at v13, the only version that needs it: below that nothing extra is allocated.
    let topicNames
    if (topicIds != null && version >= 13) {
      topicNames = new Map()
      for (const [name, id] of topicIds) {
        topicNames.set(id, name)
      }
    }

    // Taken over before the first await: what the caller changes later never reaches the wire.
    const captured = captureTopicData(topicData, Date.now())
    const protocolRequest = produce({
      acks,
      timeout,
      compression,
      compressionLevel,
      compressionCodec,
      topicData: captured,
      topicIds,
      topicNames,
      transactionalId,
      producerId,
      producerEpoch,
    })
    if (owner != null) protocolRequest.owner = owner
    if (onWrite) protocolRequest.onWrite = onWrite
    if (onQueued) protocolRequest.onQueued = onQueued
    // The request lives until its answer arrives; its records are not needed after the encoding.
    const releasing = (encode) => async (header) => {
      try {
        return await encode(header)
      } finally {
        releaseRecords(captured)
      }
    }
    const { request } = protocolRequest
    request.encode = releasing(request.encode)
    if (request.encodeFramed) request.encodeFramed = releasing(request.encodeFramed)

    if (!perPartitionResults) {
      return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
    }

    return await this[PRIVATE.SEND_REQUEST](
      {
        ...protocolRequest,
        response: {
          decode: protocolRequest.response.decode,
          parse: (data) => {
            requireCoverage('Produce', captured, data.topics, {
              rowTopic: 'topicName',
              repeats: 'refuse',
              missing: 'allow',
            })
            return partitionResults(data)
          },
        },
      },
      guard
    )
  }

  /**
   * @public
   * @param {Object} request
   * @param {number} [request.replicaId=-1] Broker id of the follower. For normal consumers, use -1
   * @param {number} [request.isolationLevel=1] This setting controls the visibility of transactional records. Default READ_COMMITTED.
   * @param {number} [request.maxWaitTime=5000] Maximum time in ms to wait for the response
   * @param {number} [request.minBytes=1] Minimum bytes to accumulate in the response
   * @param {number} [request.maxBytes=10485760] Maximum bytes to accumulate in the response. Note that this is
   *                                   not an absolute maximum, if the first message in the first non-empty
   *                                   partition of the fetch is larger than this value, the message will still
   *                                   be returned to ensure that progress can be made. Default 10MB.
   * @param {Array} request.topics Topics to fetch
   *                        [
   *                          {
   *                            topic: 'topic-name',
   *                            partitions: [
   *                              {
   *                                partition: 0,
   *                                fetchOffset: '4124',
   *                                maxBytes: 2048
   *                              }
   *                            ]
   *                          }
   *                        ]
   * @param {string} [request.rackId=''] A rack identifier for this client. This can be any string value which indicates where this
   *                           client is physically located. It corresponds with the broker config `broker.rack`.
   * @param {boolean} [request.checkCrcs=true] Verify the CRC32C checksum of every record batch in the response
   *                           and the CRC-32 of every message of an old-format (magic 0 or 1) message set
   *                           (Java's `check.crcs`). A mismatch is a corrupt batch or message
   *                           (`KafkaJSCorruptRecordError`, reason `checksum`) that ends its partition's records
   *                           in the response.
   * @param {number} [request.maxDecompressedBatchBytes=1073741824] The most a record batch or compressed
   *                           message may decompress to, in bytes, for every codec. It also sets the record
   *                           ceiling, `max(1, floor(bytes / 512))` records per batch or compressed message. One
   *                           past either is a corrupt batch or message (`KafkaJSCorruptRecordError`) that ends its
   *                           partition's records in the response. It is also the budget of the
   *                           whole response across its compressed batches: a batch that does not
   *                           fit what is left ends its partition's records like a cut tail, and
   *                           that partition carries `deferred: true`.
   * @param {{topic: string, partition: number}|null} [request.expansionTurn=null] the partition, by
   *   topic name, whose first compressed batch gets the full `maxDecompressedBatchBytes` whatever
   *   the response has left
   * @param {Map<string, string>} [request.topicIds] topic name -> topic id, for every topic in
   *   this request. A request that supplies none is capped at the last version keyed by name, so a
   *   caller that knows nothing about topic ids keeps working unchanged.
   * @param {number} [request.maxVersion] an additional ceiling; the lower of the two wins.
   * @param {number} [request.sessionId=0] the Fetch session this request belongs to (KIP-227)
   * @param {number} [request.sessionEpoch=-1] -1 is sessionless or a session close, 0 a full
   *   request, a positive value an incremental one. An incremental request is sent exactly as
   *   given: its topics are a diff, so they are neither shuffled nor consolidated.
   * @param {{topic: string, topicId?: string, partitions: number[]}[]} [request.forgottenTopics=[]]
   *   partitions removed from the session; a `topicId` is the one recorded when they were added
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   consumer's fetch round; an error it returns rejects this one request before it is written
   * @param {() => void} [request[ON_WRITE]] internal (`./privateOptions`): called once,
   *   synchronously, at the physical write, after the final guard
   * @returns {Promise<object>} `{ responses: [{ topicName, partitions }] }` at every version. An
   *   id this request did not ask for (a broker bug) comes back as `topicName: null` with its
   *   `topicId` intact; deciding what to do about that belongs to the caller, which is why nothing
   *   is logged here.
   * @throws {import('../errors').KafkaJSError} retriable, when the answer to a full request
   *   (`sessionEpoch` -1 or 0) names a partition or topic the request did not carry, or names a
   *   partition more often than the request named it (a request repeats a pair only through a
   *   custom assigner that assigns a partition twice or a direct broker call); partitions it leaves
   *   out are allowed. An answer in request order is checked without allocating.
   *   Also retriable, when the answer to a session request (`sessionEpoch` 0 or above) and without
   *   a top-level error carries a session id that cannot answer it: negative on a full request, or
   *   on an incremental one neither the request's id nor 0.
   */
  async fetch({
    replicaId,
    isolationLevel,
    maxWaitTime = 5000,
    minBytes = 1,
    maxBytes = 10485760,
    topics,
    topicIds,
    maxVersion,
    rackId = '',
    checkCrcs = true,
    maxDecompressedBatchBytes,
    expansionTurn = null,
    sessionId = 0,
    sessionEpoch = -1,
    forgottenTopics = [],
    guard,
    [ON_WRITE]: onWrite,
  }) {
    this.throwIfRefused(guard)
    // Ids are what v13+ is keyed by, so a request without them cannot be sent above v12. A caller
    // may still ask for something lower.
    const cap =
      topicIds == null
        ? Math.min(FETCH_TOPIC_NAMES_MAX_VERSION, maxVersion === undefined ? Infinity : maxVersion)
        : maxVersion

    const fetch = this.lookupRequestWithMax(apiKeys.Fetch, requests.Fetch, cap)

    let consolidatedTopicPartitions = topics
    if (sessionEpoch <= 0) {
      // Shuffle topic-partitions to ensure fair response allocation across partitions (KIP-74)
      const flattenedTopicPartitions = topics.reduce((topicPartitions, { topic, partitions }) => {
        partitions.forEach((partition) => {
          topicPartitions.push({ topic, partition })
        })
        return topicPartitions
      }, [])

      const shuffledTopicPartitions = shuffle(flattenedTopicPartitions)

      // Consecutive partitions for the same topic can be combined into a single `topic` entry
      consolidatedTopicPartitions = shuffledTopicPartitions.reduce(
        (topicPartitions, { topic, partition }) => {
          const last = topicPartitions[topicPartitions.length - 1]

          if (last != null && last.topic === topic) {
            topicPartitions[topicPartitions.length - 1].partitions.push(partition)
          } else {
            topicPartitions.push({ topic, partitions: [partition] })
          }

          return topicPartitions
        },
        []
      )
    }

    const built = fetch({
      replicaId,
      sessionId,
      sessionEpoch,
      forgottenTopics,
      isolationLevel,
      maxWaitTime,
      minBytes,
      maxBytes,
      topics: consolidatedTopicPartitions,
      topicIds,
      rackId,
      checkCrcs,
      maxDecompressedBatchBytes,
      expansionTurn,
    })
    if (onWrite) built.onWrite = onWrite

    const response = await this[PRIVATE.SEND_REQUEST](built, guard)

    // `lookupRequest` returns a builder, so the negotiated version is only observable on the
    // request it built. Below v13 the response is already keyed by name and nothing is allocated.
    // A full answer is checked against what was sent; an incremental one carries only what
    // changed, and its session checks it. A session id that cannot answer a session request fails
    // it here, like a mismatched answer, so the caller's retry budget bounds a broker that repeats it.
    if (
      sessionEpoch >= 0 &&
      !response.errorCode &&
      !answersSession(response.sessionId, sessionId, sessionEpoch)
    ) {
      throw new KafkaJSError(
        `Fetch response carries session id ${response.sessionId}, which cannot answer session ${sessionId} at epoch ${sessionEpoch}`,
        { retriable: true }
      )
    }
    const full = sessionEpoch <= 0
    if (topicIds == null || built.request.apiVersion <= FETCH_TOPIC_NAMES_MAX_VERSION) {
      if (full) requireCoverage('Fetch', consolidatedTopicPartitions, response.responses, BY_NAME)
      return response
    }

    // The request's own mapping, never the metadata cache: a topic recreated between request and
    // response would make a cache lookup answer with the new incarnation's pairing.
    const topicNames = new Map()
    for (const [name, id] of topicIds) {
      topicNames.set(id, name)
    }

    for (const entry of response.responses) {
      const name = topicNames.get(entry.topicId)

      if (name === undefined) {
        entry.topicName = null
        continue
      }

      entry.topicName = name
      // Deleted rather than set to undefined: the returned shape is exactly
      // `{ topicName, partitions }` at every version, so the key must not survive at all.
      delete entry.topicId
    }

    if (full) requireCoverage('Fetch', consolidatedTopicPartitions, response.responses, BY_ID)
    return response
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId The group id
   * @param {number} request.groupGenerationId The generation of the group
   * @param {string} request.memberId The member id assigned by the group coordinator
   * @param {string} [request.groupInstanceId=null] Static membership id (KIP-345); identifies this
   *                                member across restarts. Requires Heartbeat v3+.
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   caller's operation; it never reaches the request
   * @returns {Promise}
   */
  async heartbeat({ groupId, groupGenerationId, memberId, groupInstanceId, guard }) {
    this.throwIfRefused(guard)
    const heartbeat = this.lookupRequest(apiKeys.Heartbeat, requests.Heartbeat)
    return await this[PRIVATE.SEND_REQUEST](
      heartbeat({ groupId, groupGenerationId, memberId, groupInstanceId }),
      guard
    )
  }

  /**
   * Sends ShareGroupHeartbeat at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async shareGroupHeartbeat(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(apiKeys.ShareGroupHeartbeat, requests.ShareGroupHeartbeat)
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * Sends ShareGroupDescribe at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async shareGroupDescribe(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(apiKeys.ShareGroupDescribe, requests.ShareGroupDescribe)
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * Sends ShareFetch at the negotiated released version through the guarded transport. The record
   * decoding options are bound to this request's response decoder and never reach the wire.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {boolean} [request.checkCrcs=true] Validate record batch checksums.
   * @param {number} [request.maxDecompressedBatchBytes] Decompression ceiling for one batch, in
   *   bytes, and for each decoded part of the answer across its compressed batches.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @param {() => void} [options.onWrite] Called once, synchronously, at the physical write, after
   *   the final guard.
   * @returns {Promise<object>} The decoded response, with acquired ranges, hints and endpoints intact.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async shareFetch(request, { guard, onWrite } = {}) {
    this.throwIfRefused(guard)
    const { checkCrcs = true, maxDecompressedBatchBytes, ...fields } = request
    const build = this.lookupRequest(apiKeys.ShareFetch, requests.ShareFetch)
    const built = build(fields)
    const response = built.response
    const decodeOptions = { checkCrcs, maxDecompressedBatchBytes }
    built.response = { ...response, decode: (bytes) => response.decode(bytes, decodeOptions) }
    if (onWrite) built.onWrite = onWrite
    return await this[PRIVATE.SEND_REQUEST](built, guard)
  }

  /**
   * Sends ShareAcknowledge at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async shareAcknowledge(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(apiKeys.ShareAcknowledge, requests.ShareAcknowledge)
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * Sends DescribeShareGroupOffsets at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async describeShareGroupOffsets(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(
      apiKeys.DescribeShareGroupOffsets,
      requests.DescribeShareGroupOffsets
    )
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * Sends AlterShareGroupOffsets at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async alterShareGroupOffsets(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(
      apiKeys.AlterShareGroupOffsets,
      requests.AlterShareGroupOffsets
    )
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * Sends DeleteShareGroupOffsets at the negotiated released version through the guarded transport.
   * Broker error codes, including 35, come back as data: nothing here retries or classifies them.
   * @public
   * @param {object} request Camel-case wire fields of the selected codec.
   * @param {object} [options] Private send context, never serialized.
   * @param {(frameLength?: number) => Error|null} [options.guard] The caller's pre-write refusal.
   * @returns {Promise<object>} The decoded response.
   * @throws {Error} The guard's refusal, an unsupported version, or an encoding or transport failure.
   */
  async deleteShareGroupOffsets(request, { guard } = {}) {
    this.throwIfRefused(guard)
    const build = this.lookupRequest(
      apiKeys.DeleteShareGroupOffsets,
      requests.DeleteShareGroupOffsets
    )
    return await this[PRIVATE.SEND_REQUEST](build(request), guard)
  }

  /**
   * One KIP-848 ConsumerGroupHeartbeat: the entire membership protocol for a consumer-protocol
   * member - join, keep-alive, assignment acknowledgement and leave are all this request, told
   * apart by `memberEpoch` and by which fields carry a value.
   *
   * Every optional field means "unchanged since the last heartbeat" when it is left out, so the
   * caller owns the send-if-changed decision and this method invents nothing.
   *
   * @public
   * @param {object} request
   * @param {string} request.groupId
   * @param {string} request.memberId generated by the consumer and kept for its lifetime (KIP-1082)
   * @param {number} request.memberEpoch 0 to join, -1 to leave, -2 for a static member rejoining
   * @param {string|null} [request.instanceId=null] static membership id (KIP-345)
   * @param {string|null} [request.rackId=null]
   * @param {number} [request.rebalanceTimeoutMs=-1]
   * @param {string[]|null} [request.subscribedTopicNames=null] `[]` means "no names", which is
   *   what a regex subscription sends; null means "unchanged"
   * @param {string|null} [request.subscribedTopicRegex=null] requires v1; `''` clears a regex
   * @param {string|null} [request.serverAssignor=null]
   * @param {{topicId: string, partitions: number[]}[]|null} [request.topicPartitions=null]
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   caller's operation; it never reaches the request. It must not depend on the frame length,
   *   which a frame built at its write does not have when the check runs
   * @param {() => object} [request.prepareAtWrite] private: returns the fields of this request as
   *   they are at the instant of its write, synchronously; the frame is then built from them, at
   *   the version negotiated now, instead of from the fields above
   * @param {() => void} [request.onSent] private: called synchronously right after `socket.write`
   *   accepts the built frame, never on pre-write or synchronous socket failure
   * @returns {Promise<object>} the decoded response, including a nullable `assignment`
   * @throws {KafkaJSNonRetriableError} when a regex is given and the broker only offers v0
   * @throws {KafkaJSServerDoesNotSupportApiKey} when the broker does not offer the API
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
   */
  async consumerGroupHeartbeat({
    groupId,
    memberId,
    memberEpoch,
    instanceId = null,
    rackId = null,
    rebalanceTimeoutMs = -1,
    subscribedTopicNames = null,
    subscribedTopicRegex = null,
    serverAssignor = null,
    topicPartitions = null,
    guard,
    prepareAtWrite,
    onSent,
  }) {
    this.throwIfRefused(guard)
    // Only a regex needs the version up front, and this method runs once per heartbeat interval:
    // `negotiatedVersion` walks the implemented-version list, so it stays out of the common path.
    // It answers null when the broker offers nothing usable; that case belongs to `lookupRequest`
    // below, which reports it as an unsupported API rather than as a regex problem.
    if (subscribedTopicRegex != null) {
      const version = this.negotiatedVersion(
        apiKeys.ConsumerGroupHeartbeat,
        requests.ConsumerGroupHeartbeat
      )

      if (version !== null && version < 1) {
        throw new KafkaJSNonRetriableError(
          `A regex subscription requires ConsumerGroupHeartbeat v1, and this broker offers v${version}`
        )
      }
    }

    const consumerGroupHeartbeat = this.lookupRequest(
      apiKeys.ConsumerGroupHeartbeat,
      requests.ConsumerGroupHeartbeat
    )

    const protocolRequest = consumerGroupHeartbeat({
      groupId,
      memberId,
      memberEpoch,
      instanceId,
      rackId,
      rebalanceTimeoutMs,
      subscribedTopicNames,
      subscribedTopicRegex,
      serverAssignor,
      topicPartitions,
    })
    return await this[PRIVATE.SEND_REQUEST](
      prepareAtWrite
        ? {
            ...protocolRequest,
            prepareAtWrite: () => consumerGroupHeartbeat(prepareAtWrite()).request,
            ...(onSent && { onSent }),
          }
        : protocolRequest,
      guard
    )
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId The unique group id
   * @param {import("../protocol/coordinatorTypes").CoordinatorType} request.coordinatorType The type of coordinator to find
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @param {() => (() => void)|void} [request[ON_WRITE]] private hook called once immediately before
   *   physical transmission; an optional returned commit callback runs after a successful
   *   synchronous socket write and in-flight registration
   * @param {*} [request[OWNER]] internal attempt or binding identity for pending revocation
   * @returns {Promise<{ coordinator: { nodeId: number, host: string, port: number } }>} an answer
   *   with an error code is thrown as that error before the node is looked at
   * @throws {import('../errors').KafkaJSError} retriable, when a v4 or later answer is for another
   *   key, or a success names a node id below 0, no host or a port outside 1-65535: a broker names
   *   no node only with an error. The cluster then asks the next broker.
   */
  async findGroupCoordinator({
    groupId,
    coordinatorType,
    guard,
    [ON_WRITE]: onWrite,
    [OWNER]: owner,
  }) {
    this.throwIfRefused(guard)
    const findCoordinator = this.lookupRequest(apiKeys.GroupCoordinator, requests.GroupCoordinator)
    const request = findCoordinator({ groupId, coordinatorType })
    if (onWrite) request.onWrite = onWrite
    if (owner != null) request.owner = owner
    const answer = await this[PRIVATE.SEND_REQUEST](request, guard)

    const { nodeId, host, port } = answer.coordinator
    if (
      !Number.isInteger(nodeId) ||
      nodeId < 0 ||
      typeof host !== 'string' ||
      host === '' ||
      !Number.isInteger(port) ||
      port < 1 ||
      port > 65535
    ) {
      throw new KafkaJSError(
        `FindCoordinator response names an unusable coordinator: node ${nodeId} at ${host}:${port}`,
        { retriable: true }
      )
    }

    return answer
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId The unique group id
   * @param {number} request.sessionTimeout The coordinator considers the consumer dead if it receives
   *                                no heartbeat after this timeout in ms
   * @param {number} request.rebalanceTimeout The maximum time that the coordinator will wait for each member
   *                                  to rejoin when rebalancing the group
   * @param {string} [request.memberId=""] The assigned consumer id or an empty string for a new consumer
   * @param {string} [request.groupInstanceId=null] Static membership id (KIP-345); identifies this member
   *                                across restarts so it keeps its partitions instead of rebalancing.
   *                                Requires JoinGroup v5+.
   * @param {string} [request.protocolType="consumer"] Unique name for class of protocols implemented by group
   * @param {Array} request.groupProtocols List of protocols that the member supports (assignment strategy)
   *                                [{ name: 'AssignerName', metadata: '{"version": 1, "topics": []}' }]
   * @returns {Promise}
   * @throws {KafkaJSProtocolError} INCONSISTENT_GROUP_PROTOCOL when the coordinator reports a
   *   protocol type (JoinGroup v7 and later) other than `protocolType`; a null report is accepted
   * @throws {KafkaJSError} retriable, type `MALFORMED_GROUP_ANSWER`, for a success no coordinator
   *   sends: no member id, a negative generation, a protocol not in `groupProtocols`, or a leader's
   *   member list with an id missing, repeated or without the leader (`assertJoinAnswer`)
   * @param {object} [options] private request scope
   * @param {() => Error|null} [options.guard] checked through both member-ID handshake sends
   * @param {(memberId: string) => void} [options.onMemberIdRequired] called synchronously with the
   *   id a MEMBER_ID_REQUIRED answer assigns, before the second send, so the caller keeps it
   *   whether or not that send succeeds
   * @param {(refusal: Error|null) => void} [options.onResponse] called only when an actual
   *   JoinGroup response frame is decoded or validated: with the refusal error for a malformed
   *   JoinGroup answer, or null for a valid response or JoinGroup protocol error
   * @param {() => Array} [options.selectGroupProtocols] private: returns, synchronously at each
   *   send's write, the protocols that send carries instead of `groupProtocols`; it must run no
   *   user code. The guard must then not depend on the frame length
   */
  async joinGroup(
    {
      groupId,
      sessionTimeout,
      rebalanceTimeout,
      memberId = '',
      groupInstanceId = null,
      protocolType = 'consumer',
      groupProtocols,
    },
    { guard, onMemberIdRequired, onResponse, selectGroupProtocols } = {}
  ) {
    this.throwIfRefused(guard)
    const joinGroup = this.lookupRequest(apiKeys.JoinGroup, requests.JoinGroup)
    const fields = (assignedMemberId, protocols) => ({
      groupId,
      sessionTimeout,
      rebalanceTimeout,
      memberId: assignedMemberId,
      groupInstanceId,
      protocolType,
      groupProtocols: protocols,
    })
    let offeredProtocols = groupProtocols
    const makeRequest = (assignedMemberId = memberId) => {
      offeredProtocols = groupProtocols
      const protocolRequest = joinGroup(fields(assignedMemberId, groupProtocols))
      const request = selectGroupProtocols
        ? {
            ...protocolRequest,
            prepareAtWrite: () => {
              const selected = selectGroupProtocols()
              const prepared = joinGroup(fields(assignedMemberId, selected)).request
              offeredProtocols = selected
              return prepared
            },
          }
        : protocolRequest
      const observed = onResponse
        ? {
            ...request,
            response: {
              ...request.response,
              decode: async (rawData) => {
                try {
                  return await request.response.decode(rawData)
                } catch (error) {
                  if (error instanceof KafkaJSProtocolError) onResponse(null)
                  throw error
                }
              },
              parse: async (data) => {
                try {
                  return await request.response.parse(data)
                } catch (error) {
                  if (error instanceof KafkaJSProtocolError) onResponse(null)
                  throw error
                }
              },
            },
          }
        : request
      return this[PRIVATE.SEND_REQUEST](observed, guard)
    }

    let response
    try {
      response = await makeRequest()
    } catch (error) {
      if (error.name !== 'KafkaJSMemberIdRequired') {
        throw error
      }

      onMemberIdRequired?.(error.memberId)
      response = await makeRequest(error.memberId)
    }

    try {
      assertSameProtocol(response.protocolType, protocolType)
      assertJoinAnswer(response, offeredProtocols)
    } catch (error) {
      onResponse?.(error)
      throw error
    }
    onResponse?.(null)
    return response
  }

  /**
   * Removes members from a group. Two forms:
   *
   * - one member, `{ groupId, memberId, groupInstanceId, reason }`, which throws the first
   *   member's error (the consumer's own leave relies on it), and
   * - several, `{ groupId, members: [{ memberId, groupInstanceId, reason }] }`, which resolves
   *   every member's own code and throws only for a top-level error. A static member can be named
   *   by its instance id alone, with `memberId: ''`.
   *
   * `reason` is sent from LeaveGroup v5 (KIP-800) and dropped below it; the coordinator only logs it.
   * @public
   * @param {object} request
   * @param {string} request.groupId
   * @param {string} [request.memberId]
   * @param {string} [request.groupInstanceId=null] Static membership id (KIP-345). A classic static
   *                                member sends no LeaveGroup on a normal shutdown (see
   *                                `Runner#stop`); this is reached for an explicit leave.
   * @param {string} [request.reason] why the member leaves
   * @param {{ memberId: string, groupInstanceId?: string|null, reason?: string|null }[]} [request.members]
   *   the batch form; when given, the single-member fields are ignored
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   caller's operation; it never reaches the request
   * @returns {Promise<{ throttleTime: number, clientSideThrottleTime: number, errorCode: number,
   *   members: { memberId: string, groupInstanceId: string|null, errorCode: number }[] }>} the
   *   decoded answer at v3 and later (v0 to v2 answer `{ throttleTime, errorCode }`)
   * @throws {KafkaJSProtocolError} the first member's error (single form), or any top-level error
   */
  async leaveGroup({
    groupId,
    memberId,
    groupInstanceId,
    reason,
    members,
    guard,
    [ADMIN_MUTATION]: ownership,
  }) {
    this.throwIfRefused(guard)
    const leaveGroup = this.lookupRequest(apiKeys.LeaveGroup, requests.LeaveGroup)
    return await this[PRIVATE.SEND_REQUEST](
      leaveGroup({ groupId, memberId, groupInstanceId, reason, members }, ownership),
      guard
    )
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId
   * @param {number} request.generationId
   * @param {string} request.memberId
   * @param {string} [request.groupInstanceId=null] Static membership id (KIP-345); identifies this
   *                                member across restarts. Requires SyncGroup v3+.
   * @param {object} request.groupAssignment
   * @param {string|null} [request.protocolType=null] The group's protocol type, `'consumer'`, as the
   *                                JoinGroup answer reports it. Sent from SyncGroup v5.
   * @param {string|null} [request.protocolName=null] The protocol name the JoinGroup selected. Sent
   *                                from SyncGroup v5.
   * @param {number} [request.sessionTimeout] Used to derive the SyncGroup request timeout
   * @param {number} [request.rebalanceTimeout] Used to derive the SyncGroup request timeout
   * @returns {Promise} The request goes out at v5 only when both `protocolType` and `protocolName`
   *   are given (a coordinator refuses a v5 request with either null); otherwise it is capped at v4.
   * @throws {KafkaJSProtocolError} INCONSISTENT_GROUP_PROTOCOL when the coordinator reports a
   *   protocol type or name other than the one sent; a null report is accepted
   * @param {object} [options] private request scope
   * @param {() => Error|null} [options.guard] checked through transmission of this assignment
   */
  async syncGroup(
    {
      groupId,
      generationId,
      memberId,
      groupInstanceId,
      groupAssignment,
      protocolType,
      protocolName,
      sessionTimeout,
      rebalanceTimeout,
    },
    { guard } = {}
  ) {
    this.throwIfRefused(guard)
    const syncGroup = this.lookupRequestWithMax(
      apiKeys.SyncGroup,
      requests.SyncGroup,
      protocolType != null && protocolName != null ? undefined : SYNC_GROUP_NO_PROTOCOL_MAX_VERSION
    )
    const response = await this[PRIVATE.SEND_REQUEST](
      syncGroup({
        groupId,
        generationId,
        memberId,
        groupInstanceId,
        groupAssignment,
        protocolType,
        protocolName,
        sessionTimeout,
        rebalanceTimeout,
      }),
      guard
    )

    assertSameProtocol(response.protocolType, protocolType)
    assertSameProtocol(response.protocolName, protocolName)
    return response
  }

  /**
   * @public
   * @param {object} request
   * @param {number} request.replicaId=-1 Broker id of the follower. For normal consumers, use -1
   * @param {number} request.isolationLevel=1 This setting controls the visibility of transactional records (default READ_COMMITTED, Kafka >0.11 only)
   * @param {TopicPartitionOffset[]} request.topics e.g:
   *
   * @typedef {Object} TopicPartitionOffset
   * @property {string} topic
   * @property {PartitionOffset[]} partitions
   *
   * @typedef {Object} PartitionOffset
   * @property {number} partition
   * @property {number} [timestamp=-1]
   *
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   consumer's preparation round; an error it returns rejects this one request before it is written
   *
   * @param {number} [request.minVersion=1] named specification capability floor
   * @param {number} [request.maxVersion=9] explicit opt-in ceiling; ordinary reads retain v9
   * @param {number} [request.timeout] remote-read broker timeout on v10+
   * @returns {Promise}
   * @throws {import('../errors').KafkaJSError} retriable, when the answer leaves out a requested
   *   partition, names a topic or partition that was not requested, names one twice, or gives an
   *   offset below -1 (-1 is a lookup that found no record). A partition error the broker reports
   *   is thrown as that error instead
   */
  async listOffsets({
    replicaId,
    isolationLevel,
    topics,
    guard,
    timeout,
    minVersion = 1,
    maxVersion = 9,
  }) {
    if (minVersion > 1)
      this.requireStorageVersion(
        apiKeys.ListOffsets,
        requests.ListOffsets,
        minVersion,
        maxVersion,
        { 7: 'maxTimestamp', 8: 'earliestLocal', 9: 'latestTiered', 11: 'earliestPendingUpload' }[
          minVersion
        ]
      )
    this.throwIfRefused(guard)
    const listOffsets = this.lookupRequestWithMax(
      apiKeys.ListOffsets,
      requests.ListOffsets,
      maxVersion
    )
    const result = await this[PRIVATE.SEND_REQUEST](
      listOffsets({ replicaId, isolationLevel, topics, timeout }),
      guard
    )

    // ListOffsets >= v1 will return a single `offset` rather than an array of `offsets` (ListOffsets V0).
    // Normalize to just return `offset`.
    for (const response of result.responses) {
      response.partitions = response.partitions.map(({ offsets, ...partitionData }) => {
        return offsets ? { ...partitionData, offset: offsets.pop() } : partitionData
      })
    }

    requireCoverage('ListOffsets', topics, result.responses)
    for (const { topic, partitions } of result.responses) {
      for (const { partition, offset } of partitions) {
        if (offset !== '-1' && offset[0] === '-') {
          throw new KafkaJSError(
            `ListOffsets response gives partition ${partition} of topic ${topic} the offset ${offset}, which is below -1`,
            { retriable: true }
          )
        }
      }
    }

    return result
  }

  /**
   * Asks the leader for the end offset of a leader epoch, so a consumer can tell whether its
   * position still exists on this leader after a leadership change (KIP-320).
   *
   * Per-partition error codes come back in the response rather than as a rejection: the caller
   * classifies them, because a retriable code means "ask again" and a non-retriable one means
   * "stop validating", and neither is an outcome this method can choose.
   *
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-320%3A+Allow+fetchers+to+detect+and+handle+log+truncation
   * @public
   * @param {object} request
   * @param {{topic: string, partitions: {partition: number, currentLeaderEpoch?: number, leaderEpoch: number}[]}[]} request.topics
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   consumer's preparation round; an error it returns rejects this one request before it is written
   * @returns {Promise<object>} `{ throttleTime, clientSideThrottleTime, topics: [{ topic,
   *   partitions: [{ errorCode, partition, leaderEpoch, endOffset }] }] }`; `endOffset` is a string
   */
  async offsetForLeaderEpoch({ topics, guard }) {
    this.throwIfRefused(guard)
    const offsetForLeaderEpoch = this.lookupRequest(
      apiKeys.OffsetForLeaderEpoch,
      requests.OffsetForLeaderEpoch
    )
    return await this[PRIVATE.SEND_REQUEST](offsetForLeaderEpoch({ topics }), guard)
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId
   * @param {number} request.groupGenerationId
   * @param {string} request.memberId
   * @param {string} [request.groupInstanceId=null] Static membership id (KIP-345); identifies this
   *                                member across restarts. Requires OffsetCommit v7+.
   * @param {number} [request.retentionTime=-1] -1 signals to the broker that its default configuration
   *                                    should be used.
   * @param {object} request.topics Topics to commit offsets, e.g:
   *                  [
   *                    {
   *                      topic: 'topic-name',
   *                      partitions: [
   *                        { partition: 0, offset: '11', leaderEpoch: 4 }
   *                      ]
   *                    }
   *                  ]
   *                  `leaderEpoch` is optional and requires OffsetCommit v6+: the leader epoch of
   *                  the record whose offset is being committed, or -1 (the default) when no
   *                  record backs the offset. Older versions ignore it.
   *                  Each entry may also carry `topicId`. When every entry does, the request is
   *                  negotiated up to v10 (stable from Kafka 4.2) and keyed by id; otherwise it
   *                  stays at v9 or below, keyed by name. The answer names its topics either way.
   * @param {object} [options] private, for the consumer's own commits
   * @param {(frameLength?: number) => Error|null} [options.guard] a pre-write check. It runs at entry, after the
   *   connection was acquired and connected, after the request was authenticated and encoded, and
   *   at the instant of transmission; an error it returns rejects this one request, which is then
   *   written nowhere, takes no in-flight slot and leaves the connection open.
   * @param {() => (() => void)|void} [options[ON_WRITE]] internal (`./privateOptions`): called once,
   *   immediately before the request is written to the socket, so a caller can tell a request
   *   refused before its write from one that may have reached the broker. A synchronous failure
   *   of the write after it counts as possibly written; an optional returned commit callback runs
   *   only after a successful synchronous write and in-flight registration
   * @param {(decoded: object) => void} [options[ON_DECODED]] internal (`./privateOptions`): called
   *   once with the decoded reply, before a caller refusal, the throttle or parse can end the
   *   request. A reply that does not cover the request never reaches it (see `@throws`)
   * @param {boolean} [options[UNCHECKED_ROWS]] internal (`./privateOptions`): the caller checks
   *   every row of the answer itself, so the reply is not held to the request
   * @returns {Promise}
   * @throws {import('../errors').KafkaJSError} retriable, when the answer leaves out a partition of
   *   the request, names one it did not carry, or names a partition more often than the request
   *   did. Raised in decode, before the decoded-reply hook, the throttle and parse, so nothing in
   *   such an answer is taken as committed
   */
  async offsetCommit(
    { groupId, groupGenerationId, memberId, groupInstanceId, retentionTime, topics },
    options = null
  ) {
    const guard = options?.guard
    this.throwIfRefused(guard)
    const topicIds = offsetsTopicIds(topics)
    const offsetCommit = this.lookupRequestWithMax(
      apiKeys.OffsetCommit,
      requests.OffsetCommit,
      topicIds === undefined ? OFFSETS_TOPIC_NAMES_MAX_VERSION : undefined
    )
    const protocolRequest = offsetCommit({
      groupId,
      groupGenerationId,
      memberId,
      groupInstanceId,
      retentionTime,
      topics,
      topicIds,
    })
    if (options?.[ON_WRITE]) protocolRequest.onWrite = options[ON_WRITE]
    if (options?.[ON_DECODED]) protocolRequest.onDecoded = options[ON_DECODED]
    if (!options?.[UNCHECKED_ROWS]) {
      const own = protocolRequest.response
      protocolRequest.response = {
        ...own,
        decode: async (rawData) => {
          const decoded = await own.decode(rawData)
          requireCoverage('OffsetCommit', topics, decoded.responses)
          return decoded
        },
      }
    }
    return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
  }

  /**
   * @public
   * @param {object} request
   * @param {string} request.groupId
   * @param {object} request.topics - If the topic array is null fetch offsets for all topics. e.g:
   *                  [
   *                    {
   *                      topic: 'topic-name',
   *                      partitions: [
   *                        { partition: 0 }
   *                      ]
   *                    }
   *                  ]
   *                  Each entry may also carry `topicId`. When every entry does, the request is
   *                  negotiated up to v10 (stable from Kafka 4.2) and keyed by id; otherwise, and
   *                  for a null or empty list, it stays at v9 or below, keyed by name.
   * @param {string|null} [request.memberId=null] the consumer-protocol member id; the coordinator
   *                  validates it together with the epoch from OffsetFetch v9 upward. A classic
   *                  member and an admin client pass nothing, which sends the field's own "no
   *                  membership" defaults; every version below 9 drops both fields.
   * @param {object[]} [request.groups] explicit multi-group name-based input
   * @param {boolean} [request.returnErrors=false] internal admin data-result mode
   * @param {number} [request.memberEpoch=-1] the consumer-protocol member epoch
   * @param {boolean} [request.requireStable=false] ask the coordinator to hold back the offset of a
   *   partition that has a transactional offset commit pending, answering it with the retriable
   *   UNSTABLE_OFFSET_COMMIT instead (KIP-447, v7+; dropped below v7). The consumer asks for it;
   *   the admin client keeps the default.
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   consumer's preparation round; an error it returns rejects this one request before it is written
   * @returns {Promise}
   * @throws {import('../errors').KafkaJSInvariantViolation} when the answer is for another group
   *   (v8 and up), or an answer to an all-topic read repeats a topic or partition
   * @throws {import('../errors').KafkaJSError} retriable, when an answer to a topic selection
   *   leaves out a requested partition, names a topic or partition that was not requested, or names
   *   one twice. A group or partition error the broker reports is thrown as that error instead.
   *   A `returnErrors` read keeps its own identity check and `groups` are checked by the decoder
   */
  async offsetFetch({
    groupId,
    topics,
    groups,
    returnErrors = false,
    memberId = null,
    memberEpoch = -1,
    requireStable = false,
    guard,
  }) {
    this.throwIfRefused(guard)
    const topicIds = groups === undefined ? offsetsTopicIds(topics) : undefined
    const offsetFetch = this.lookupRequestWithMax(
      apiKeys.OffsetFetch,
      requests.OffsetFetch,
      topicIds === undefined ? OFFSETS_TOPIC_NAMES_MAX_VERSION : undefined
    )
    const protocolRequest = offsetFetch({
      groupId,
      topics,
      groups,
      topicIds,
      memberId,
      memberEpoch,
      requireStable,
    })
    const { apiVersion } = protocolRequest.request
    if (
      (groups !== undefined && apiVersion < 8) ||
      (requireStable && apiVersion < 7) ||
      (topics == null && groups === undefined && apiVersion < 2)
    ) {
      const range = this.versionsFor(apiKeys.OffsetFetch)[apiKeys.OffsetFetch]
      throw new KafkaJSServerDoesNotSupportApiKey(
        `OffsetFetch client v1-v10; broker supports v${range.minVersion}-v${range.maxVersion}; groups require v8-v9 and stable reads require v7+; all-topic reads require v2+`,
        { apiKey: apiKeys.OffsetFetch, apiName: 'OffsetFetch' }
      )
    }
    if (groups === undefined) {
      const response = protocolRequest.response
      const allTopics = topics == null || (topics.length === 0 && apiVersion >= 6)
      protocolRequest.response = {
        ...response,
        /**
         * Refuses a foreign group's answer before ordinary protocol error parsing, and an answer
         * whose rows do not match the request after it, so a broker's own error is never replaced
         * by a coverage error.
         * @param {object} data decoded response retaining its single group identity
         * @returns {Promise<object>} the ordinary parsed response
         * @throws {KafkaJSInvariantViolation} when requested and returned identities differ, or
         *   an all-topic answer repeats a topic or partition
         * @throws {KafkaJSError} retriable, when an answer to a topic selection leaves out a
         *   requested partition, names one that was not requested, names one twice, or spreads a
         *   topic over more entries than the request had for it (a broker answers one entry per
         *   requested entry, so the offset reads, which keep one entry per topic, never lose one)
         * @throws {Error} for an ordinary matching-group protocol failure
         */
        parse: async (data) => {
          if (apiVersion >= 8 && !Encoder.isEchoOf(data.groupId, groupId)) {
            throw new KafkaJSInvariantViolation(
              `OffsetFetch requested group "${groupId}" but received group "${data.groupId}"`
            )
          }
          if (returnErrors) {
            validateTopics(
              { errorCode: data.errorCode ?? 0, topics: data.responses },
              topics?.length ? topics : null
            )
            return data
          }
          const parsed = await response.parse(data)
          if (allTopics) validateTopics({ errorCode: 0, topics: data.responses }, null)
          else requireCoverage('OffsetFetch', topics, data.responses, { topicEntries: 'asSent' })
          return parsed
        },
      }
    }
    return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
  }

  /** Deletes committed offsets through a group's coordinator, retaining all result codes.
   * @param {object} options groupId and topics with partition objects
   * @returns {Promise<object>} classic response and group/partition errors as data
   * @throws {Error} transport, deadline or unsupported broker range
   */
  async offsetDelete({ groupId, topics }) {
    const range = this.versionsFor(apiKeys.OffsetDelete)?.[apiKeys.OffsetDelete]
    if (!range || range.minVersion > 0 || range.maxVersion < 0) {
      const offered = range ? `v${range.minVersion}-v${range.maxVersion}` : 'absent'
      throw new KafkaJSServerDoesNotSupportApiKey(
        `OffsetDelete client implements v0-v0; broker supports ${offered}`,
        { apiKey: apiKeys.OffsetDelete, apiName: 'OffsetDelete' }
      )
    }
    const build = this.lookupRequest(apiKeys.OffsetDelete, requests.OffsetDelete)
    return this[PRIVATE.SEND_REQUEST](build({ groupId, topics }))
  }

  /**
   * Describes classic groups. A KIP-848 consumer-protocol group is not describable here at any
   * version: below v6 a broker reports it as `Dead`, and from v6 it answers `GROUP_ID_NOT_FOUND`
   * for a group of another type as it does for a missing one (KIP-1043) - which is what makes
   * such a group recognisable, so the caller can describe it through ConsumerGroupDescribe.
   *
   * From v6 a group that does not exist comes back as a row carrying `GROUP_ID_NOT_FOUND` rather
   * than as a `Dead` row with no error; every other group-level error still fails the whole call.
   *
   * @public
   * @param {object} request
   * @param {string[]} request.groupIds
   * @param {boolean} [request.includeAuthorizedOperations=false] requires v3+; ignored below it
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   caller's operation; it never reaches the request
   * @param {object} [options]
   * @param {boolean} [options[UNCHECKED_ROWS]] internal (`./privateOptions`): the caller reads every
   *   row itself, so no row's code fails the request. Each row is checked alone by this version's
   *   own rule instead, and a row that rule refuses comes back with the error it would have thrown
   *   as `error` (a copy of the row; the others are returned as decoded)
   * @returns {Promise<object>} the decoded response
   * @throws {KafkaJSProtocolError} without `UNCHECKED_ROWS`, on any group-level error code other
   *   than `GROUP_ID_NOT_FOUND` from v6, or any group-level error code below v6
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-1043%3A+Administration+of+groups
   */
  async describeGroups({ groupIds, includeAuthorizedOperations = false, guard }, options = null) {
    this.throwIfRefused(guard)
    const describeGroups = this.lookupRequest(apiKeys.DescribeGroups, requests.DescribeGroups)
    const protocolRequest = describeGroups({ groupIds, includeAuthorizedOperations })
    if (options?.[UNCHECKED_ROWS]) {
      protocolRequest.response = {
        ...protocolRequest.response,
        parse: readGroupDescriptionResults(protocolRequest.request.apiVersion, groupIds),
      }
    }
    return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
  }

  /**
   * Describes consumer-protocol (KIP-848) groups. The classic `describeGroups` cannot: below
   * DescribeGroups v6 a broker reports such a group as `Dead`.
   *
   * Group-level error codes are RETURNED, not thrown: `GROUP_ID_NOT_FOUND` here means "this is
   * not a consumer-protocol group" and is the caller's signal to ask `describeGroups` for that
   * id instead.
   *
   * @public
   * @param {object} request
   * @param {string[]} request.groupIds
   * @param {boolean} [request.includeAuthorizedOperations=false]
   * @param {(frameLength?: number) => Error|null} [request.guard] private pre-write check of the
   *   caller's operation; it never reaches the request
   * @returns {Promise<object>} the decoded response, one entry per requested group
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/admin/internals/DescribeConsumerGroupsHandler.java
   */
  async consumerGroupDescribe({ groupIds, includeAuthorizedOperations = false, guard }) {
    this.throwIfRefused(guard)
    const consumerGroupDescribe = this.lookupRequest(
      apiKeys.ConsumerGroupDescribe,
      requests.ConsumerGroupDescribe
    )
    return await this[PRIVATE.SEND_REQUEST](
      consumerGroupDescribe({ groupIds, includeAuthorizedOperations }),
      guard
    )
  }

  /**
   * @public
   * @param {object} request
   * @param {Array} request.topics e.g:
   *                 [
   *                   {
   *                     topic: 'topic-name',
   *                     numPartitions: 1,
   *                     replicationFactor: 1
   *                   }
   *                 ]
   * @param {boolean} [request.validateOnly=false] If this is true, the request will be validated, but the topic
   *                                       won't be created
   * @param {number} [request.timeout=5000] The time in ms to wait for a topic to be completely created
   *                                on the controller node
   * @returns {Promise}
   */
  async createTopics({ topics, validateOnly = false, timeout = 5000 }) {
    const createTopics = this.lookupRequest(apiKeys.CreateTopics, requests.CreateTopics)
    return await this[PRIVATE.SEND_REQUEST](createTopics({ topics, validateOnly, timeout }))
  }

  /**
   * @public
   * @param {object} request
   * @param {Array} request.topicPartitions e.g:
   *                 [
   *                   {
   *                     topic: 'topic-name',
   *                     count: 3,
   *                     assignments: []
   *                   }
   *                 ]
   * @param {boolean} [request.validateOnly=false] If this is true, the request will be validated, but the topic
   *                                       won't be created
   * @param {number} [request.timeout=5000] The time in ms to wait for a topic to be completely created
   *                                on the controller node
   * @returns {Promise<void>}
   */
  async createPartitions({ topicPartitions, validateOnly = false, timeout = 5000 }) {
    const createPartitions = this.lookupRequest(apiKeys.CreatePartitions, requests.CreatePartitions)
    return await this[PRIVATE.SEND_REQUEST](
      createPartitions({ topicPartitions, validateOnly, timeout })
    )
  }

  /**
   * @public
   * @param {object} request
   * @param {string[]} request.topics An array of topics to be deleted
   * @param {number} [request.timeout=5000] The time in ms to wait for a topic to be completely deleted on the
   *                                controller node.
   * @returns {Promise}
   */
  async deleteTopics({ topics, topicIds, timeout = 5000 }) {
    if (topicIds !== undefined)
      this.requireStorageVersion(
        apiKeys.DeleteTopics,
        requests.DeleteTopics,
        6,
        undefined,
        'topicIds'
      )
    const deleteTopics = this.lookupRequest(apiKeys.DeleteTopics, requests.DeleteTopics)
    return await this[PRIVATE.SEND_REQUEST](deleteTopics({ topics, topicIds, timeout }))
  }

  /**
   * @public
   * @param {object} request
   * @param {import("../../types").ResourceConfigQuery[]} request.resources
   *                                 [{
   *                                   type: RESOURCE_TYPES.TOPIC,
   *                                   name: 'topic-name',
   *                                   configNames: ['compression.type', 'retention.ms']
   *                                 }]
   * @param {boolean} [request.includeSynonyms=false]
   * @param {boolean} [request.includeDocumentation=false] ask for each entry's documentation; sent
   *                                 from DescribeConfigs v3, ignored by older versions
   * @returns {Promise}
   */
  async describeConfigs({ resources, includeSynonyms = false, includeDocumentation = false }) {
    const describeConfigs = this.lookupRequest(apiKeys.DescribeConfigs, requests.DescribeConfigs)
    return await this[PRIVATE.SEND_REQUEST](
      describeConfigs({ resources, includeSynonyms, includeDocumentation })
    )
  }

  /**
   * @public
   * @param {object} request
   * @param {import("../../types").IResourceConfig[]} request.resources
   *                                 [{
   *                                  type: RESOURCE_TYPES.TOPIC,
   *                                  name: 'topic-name',
   *                                  configEntries: [
   *                                    {
   *                                      name: 'cleanup.policy',
   *                                      value: 'compact'
   *                                    }
   *                                  ]
   *                                 }]
   * @param {boolean} [request.validateOnly=false]
   * @returns {Promise}
   */
  async alterConfigs({ resources, validateOnly = false }) {
    const alterConfigs = this.lookupRequest(apiKeys.AlterConfigs, requests.AlterConfigs)
    return await this[PRIVATE.SEND_REQUEST](alterConfigs({ resources, validateOnly }))
  }

  /**
   * Change individual config entries (KIP-339). Each entry names an operation, so the entries a
   * request leaves out stay as they are, unlike `alterConfigs`, which replaces the whole config.
   * The response carries one result per resource, and a failed resource is a result, not an error.
   * @public
   * @param {object} request
   * @param {{ type: number, name: string,
   *   configEntries: { name: string, operation: number, value?: string|null }[] }[]} request.resources
   *   `operation` is an `AlterConfigOpTypes` value; a DELETE ignores `value`
   * @param {boolean} [request.validateOnly=false]
   * @returns {Promise<{ throttleTime: number, clientSideThrottleTime: number, resources:
   *   { errorCode: number, errorMessage: string|null, resourceType: number,
   *   resourceName: string }[] }>}
   */
  async incrementalAlterConfigs({ resources, validateOnly = false }) {
    const incrementalAlterConfigs = this.lookupRequest(
      apiKeys.IncrementalAlterConfigs,
      requests.IncrementalAlterConfigs
    )
    return await this[PRIVATE.SEND_REQUEST](incrementalAlterConfigs({ resources, validateOnly }))
  }

  /** Sends DescribeProducers to this selected broker, retaining item codes.
   * @param {object} options wire fields @returns {Promise<object>} decoded fields
   * @throws {Error} capability, protocol, lifecycle or deadline failure
   */
  async describeProducers(options) {
    const build = this.transactionRequest(apiKeys.DescribeProducers, requests.DescribeProducers)
    return this[PRIVATE.SEND_REQUEST](build(options))
  }

  /** Sends DescribeTransactions to this selected broker, retaining item codes.
   * @param {object} options wire fields @returns {Promise<object>} decoded fields
   * @throws {Error} capability, protocol, lifecycle or deadline failure
   */
  async describeTransactions(options) {
    const build = this.transactionRequest(
      apiKeys.DescribeTransactions,
      requests.DescribeTransactions
    )
    return this[PRIVATE.SEND_REQUEST](build(options))
  }

  /** Sends WriteTxnMarkers to this selected broker, retaining item codes.
   * @param {object} options wire fields @returns {Promise<object>} decoded fields
   * @throws {Error} capability, protocol, lifecycle or deadline failure
   */
  async writeTxnMarkers(options) {
    const build = this.transactionRequest(apiKeys.WriteTxnMarkers, requests.WriteTxnMarkers)
    return this[PRIVATE.SEND_REQUEST](build(options))
  }

  /** Builds an admin transaction request with an explicit capability range diagnostic.
   * @param {number} apiKey protocol key @param {object} definition implemented family
   * @param {number} [required=0] minimum for requested filters
   * @param {string} [option] requested option that needs the minimum, named in the diagnostic
   * @returns {Function} negotiated builder @throws {KafkaJSServerDoesNotSupportApiKey} insufficient overlap
   */
  transactionRequest(apiKey, definition, required = 0, option) {
    const version = this.negotiatedVersion(apiKey, definition)
    if (version === null || version < required) {
      const offered = this.versionsFor(apiKey)?.[apiKey]
      const name = Object.keys(apiKeys).find((name) => apiKeys[name] === apiKey)
      throw new KafkaJSServerDoesNotSupportApiKey(
        `${name}${option ? ` option ${option}` : ''} needs v${required} or newer; client implements v${definition.versions[0]}-v${definition.versions.at(-1)}; broker offers ${offered ? `v${offered.minVersion ?? 0}-v${offered.maxVersion}` : 'no range'}`,
        { apiKey, apiName: name }
      )
    }
    return this.lookupRequest(apiKey, definition)
  }

  /** Lists this broker's transactions with version-gated filters.
   * @param {object} options wire filters @returns {Promise<object>} aggregate broker response
   * @throws {Error} unsupported meaningful filter, named with its version, protocol or deadline failure
   */
  async listTransactions(options) {
    const pattern = options.transactionalIdPattern
    const [required, option] =
      pattern !== null && pattern !== undefined && pattern !== ''
        ? [2, 'transactionalIdPattern']
        : options.durationFilter !== undefined && String(options.durationFilter) !== '-1'
          ? [1, 'durationFilter']
          : [0]
    const build = this.transactionRequest(
      apiKeys.ListTransactions,
      requests.ListTransactions,
      required,
      option
    )
    return this[PRIVATE.SEND_REQUEST](build(options))
  }

  /**
   * Selects a cluster API, refusing unavailable options before building or sending a request.
   * @param {number} apiKey API key
   * @param {object} definition API family with its implemented versions
   * @param {number} [required=0] minimum version needed by the requested option
   * @param {string} [option='operation'] option named in a capability refusal
   * @returns {Function} builder for the highest mutually supported version
   * @throws {KafkaJSServerDoesNotSupportApiKey} with both ranges when the option is unavailable
   * @throws {Error} original selection failure, without wrapping or replacing its cause
   */
  clusterRequest(apiKey, definition, required = 0, option = 'operation') {
    const version = this.negotiatedVersion(apiKey, definition)
    if (version === null || version < required) {
      const offered = this.versionsFor(apiKey)?.[apiKey]
      const apiName = Object.keys(apiKeys).find((n) => apiKeys[n] === apiKey)
      const implemented = definition.versions.map(Number)
      throw new KafkaJSServerDoesNotSupportApiKey(
        `${option} requires ${apiName} v${required}+; ` +
          `client implements v${Math.min(...implemented)}-v${Math.max(...implemented)}, ` +
          `broker supports ${offered ? `v${offered.minVersion ?? 0}-v${offered.maxVersion}` : 'no range'}`,
        { apiKey, apiName }
      )
    }
    return this.lookupRequest(apiKey, definition)
  }

  /** Sends leader elections with the exact preferred-v0 equivalence. @param {object} options selection @returns {Promise<object>} raw item rows @throws {Error} capability, protocol or deadline failure */
  async electLeaders({ electionType = 'preferred', topicPartitions = null }) {
    const build = this.clusterRequest(
      apiKeys.ElectLeaders,
      requests.ElectLeaders,
      electionType === 'unclean' ? 1 : 0,
      'electionType'
    )
    return this[PRIVATE.SEND_REQUEST](
      build({ electionType: electionType === 'unclean' ? 1 : 0, topicPartitions, timeoutMs: 60000 })
    )
  }

  /** Sends feature updates, retaining the v2 aggregate-success marker. @param {object} options updates @returns {Promise<object>} results null only for v2 @throws {Error} capability, protocol or deadline failure */
  async updateFeatures({ featureUpdates, validateOnly = false }) {
    const required = validateOnly || featureUpdates.some((f) => f.upgradeType !== 'upgrade') ? 1 : 0
    const build = this.clusterRequest(
      apiKeys.UpdateFeatures,
      requests.UpdateFeatures,
      required,
      'validateOnly or upgradeType'
    )
    const codes = { upgrade: 1, 'safe-downgrade': 2, 'unsafe-downgrade': 3 }
    const request = build({
      timeoutMs: 60000,
      validateOnly,
      featureUpdates: featureUpdates.map((f) => ({
        feature: f.feature,
        maxVersionLevel: f.maxVersionLevel,
        upgradeType: codes[f.upgradeType],
        allowDowngrade: false,
      })),
    })
    const response = await this[PRIVATE.SEND_REQUEST](request)
    return { ...response, results: request.request.apiVersion === 2 ? null : response.results }
  }

  /**
   * Asks this broker to unregister one controller (KIP-1312).
   * @param {{controllerId: number}} options the controller id, already validated by the caller
   * @returns {Promise<object>} the decoded response
   * @throws {KafkaJSServerDoesNotSupportApiKey} when this broker does not offer RPC 94
   * @throws {KafkaJSProtocolError} for a broker error code, with `brokerErrorMessage` set
   * @throws {Error} connection, protocol or deadline failure
   */
  async unregisterController({ controllerId }) {
    const build = this.clusterRequest(
      apiKeys.UnregisterController,
      requests.UnregisterController,
      0,
      'unregisterController'
    )
    return this[PRIVATE.SEND_REQUEST](build({ controllerId }))
  }

  /** Describes broker endpoints; fenced listing requires v2. @param {object} options flags @returns {Promise<object>} raw cluster body @throws {Error} capability, protocol or deadline failure */
  async describeCluster(options) {
    const build = this.clusterRequest(
      apiKeys.DescribeCluster,
      requests.DescribeCluster,
      options.includeFencedBrokers ? 2 : 0,
      'includeFencedBrokers'
    )
    return this[PRIVATE.SEND_REQUEST](build({ ...options, endpointType: 1 }))
  }

  /** Lists config resources; v0 permits only an absent filter or exactly CLIENT_METRICS. @param {object} options resourceTypes @returns {Promise<object>} resource identities @throws {Error} capability, protocol or deadline failure */
  async listConfigResources({ resourceTypes = [] }) {
    const required =
      resourceTypes.length && !(resourceTypes.length === 1 && resourceTypes[0] === 16) ? 1 : 0
    const build = this.clusterRequest(
      apiKeys.ListConfigResources,
      requests.ListConfigResources,
      required,
      'resourceTypes'
    )
    return this[PRIVATE.SEND_REQUEST](build({ resourceTypes }))
  }

  /**
   * Send an `InitProducerId` request to fetch a PID and bump the producer epoch.
   *
   * Request should be made to the transaction coordinator.
   * @public
   * @param {object} request
   * @param {number} request.transactionTimeout The time in ms to wait for before aborting idle transactions
   * @param {number} [request.transactionalId] The transactional id or null if the producer is not transactional
   * @param {string|number} [request.producerId=-1] the producer id held, on a KIP-360
   *   re-initialization; -1 on a first initialization. Sent from v3, dropped below it
   * @param {number} [request.producerEpoch=-1] the epoch held, on a re-initialization; -1 on a
   *   first initialization
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @returns {Promise}
   * @see https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=89068820
   */
  async initProducerId({
    transactionalId,
    transactionTimeout,
    producerId = -1,
    producerEpoch = -1,
    guard,
    [ADMIN_MUTATION]: ownership,
  }) {
    this.throwIfRefused(guard)
    const initProducerId = this.lookupRequest(apiKeys.InitProducerId, requests.InitProducerId)
    return await this[PRIVATE.SEND_REQUEST](
      initProducerId({ transactionalId, transactionTimeout, producerId, producerEpoch }, ownership),
      guard
    )
  }

  /**
   * Send an `AddPartitionsToTxn` request to mark a TopicPartition as participating in the transaction.
   *
   * Request should be made to the transaction coordinator.
   * @public
   * @param {object} request
   * @param {string} request.transactionalId The transactional id corresponding to the transaction.
   * @param {number} request.producerId Current producer id in use by the transactional id.
   * @param {number} request.producerEpoch Current epoch associated with the producer id.
   * @param {object[]} request.topics e.g:
   *                  [
   *                    {
   *                      topic: 'topic-name',
   *                      partitions: [ 0, 1]
   *                    }
   *                  ]
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @returns {Promise}
   */
  async addPartitionsToTxn({ transactionalId, producerId, producerEpoch, topics, guard }) {
    this.throwIfRefused(guard)
    const addPartitionsToTxn = this.lookupRequest(
      apiKeys.AddPartitionsToTxn,
      requests.AddPartitionsToTxn
    )
    return await this[PRIVATE.SEND_REQUEST](
      addPartitionsToTxn({
        transactionalId,
        producerId,
        producerEpoch,
        topics,
      }),
      guard
    )
  }

  /**
   * Send an `AddOffsetsToTxn` request.
   *
   * Request should be made to the transaction coordinator.
   * @public
   * @param {object} request
   * @param {string} request.transactionalId The transactional id corresponding to the transaction.
   * @param {number} request.producerId Current producer id in use by the transactional id.
   * @param {number} request.producerEpoch Current epoch associated with the producer id.
   * @param {string} request.groupId The unique group identifier (for the consumer group)
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @returns {Promise}
   */
  async addOffsetsToTxn({ transactionalId, producerId, producerEpoch, groupId, guard }) {
    this.throwIfRefused(guard)
    const addOffsetsToTxn = this.lookupRequest(apiKeys.AddOffsetsToTxn, requests.AddOffsetsToTxn)
    return await this[PRIVATE.SEND_REQUEST](
      addOffsetsToTxn({ transactionalId, producerId, producerEpoch, groupId }),
      guard
    )
  }

  /**
   * Send a `TxnOffsetCommit` request to persist the offsets in the `__consumer_offsets` topics.
   *
   * Request should be made to the consumer coordinator.
   * @public
   * @param {object} request
   * @param {string} request.transactionalId The transactional id corresponding to the transaction.
   * @param {string} request.groupId The unique group identifier (for the consumer group)
   * @param {number} request.producerId Current producer id in use by the transactional id.
   * @param {number} request.producerEpoch Current epoch associated with the producer id.
   * @param {OffsetCommitTopic[]} request.topics
   * @param {number} [request.generationId=-1] the consumer's generation - its member epoch under
   *   the consumer group protocol - so the group coordinator can fence a stale member (KIP-447,
   *   v3+); -1 commits without group fencing
   * @param {string} [request.memberId=''] the consumer's member id; '' commits without group fencing
   * @param {string|null} [request.groupInstanceId=null] the consumer's static instance id
   * @param {1|2} [request.transactionVersion=1] the transaction version in force for this
   *   transaction: 1 keeps the request at v4 or below; 2 allows v5, which also adds the offsets to
   *   the transaction (KIP-890), and v6 when every topic has an id
   * @param {Map<string, string>} [request.topicIds] private: topic name to topic id, for the
   *   topics that have one. Only when every topic in `topics` has a usable one (not missing, null
   *   or the all-zero id) is the request keyed by id (v6, KIP-1319); otherwise, and on a broker
   *   that offers v5 at most, it is keyed by name. The ids are read once, so the answer is
   *   bound to the topics this request named even if the cluster's metadata changes meanwhile;
   *   it is never given to a caller.
   * @param {{ keyedBy: 'id'|'name'|null }} [request.topicIdBinding] private: shared by every
   *   attempt of one `sendOffsets` call, and set by the first attempt built. After one keyed by
   *   name, every attempt is built keyed by name (v5 or below); after one keyed by id, an attempt
   *   that would be built keyed by name (a coordinator offering v5 at most) is refused before it
   *   is written
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   *
   * @typedef {Object} OffsetCommitTopic
   * @property {string} topic
   * @property {OffsetCommitTopicPartition[]} partitions
   *
   * @typedef {Object} OffsetCommitTopicPartition
   * @property {number} partition
   * @property {number} offset
   * @property {number} [leaderEpoch] the leader epoch of the consumed record, sent as the
   *   partition's `CommittedLeaderEpoch` (v2+); -1 when omitted
   * @property {string} [metadata]
   *
   * @returns {Promise}
   * @throws {KafkaJSTransactionAbortableError} `cause` a `KafkaJSCommitFailedError`
   *   (`stale-assignment`), when `topicIdBinding` refuses the attempt; nothing is written
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics
   */
  async txnOffsetCommit({
    transactionalId,
    groupId,
    producerId,
    producerEpoch,
    topics,
    generationId = -1,
    memberId = '',
    groupInstanceId = null,
    transactionVersion = 1,
    topicIds,
    topicIdBinding,
    guard,
  }) {
    this.throwIfRefused(guard)
    const idsOf =
      topicIdBinding?.keyedBy === 'name'
        ? undefined
        : usableTopicIds(
            topics.map(({ topic }) => topic),
            (name) => topicIds?.get(name)
          )
    const txnOffsetCommit = this.lookupRequestWithMax(
      apiKeys.TxnOffsetCommit,
      requests.TxnOffsetCommit,
      txnOffsetCommitCeiling(transactionVersion, idsOf)
    )
    const protocolRequest = txnOffsetCommit({
      transactionalId,
      groupId,
      producerId,
      producerEpoch,
      topics,
      generationId,
      memberId,
      groupInstanceId,
      topicIds: idsOf,
    })
    if (topicIdBinding) {
      const { apiVersion } = protocolRequest.request
      const keyedBy = apiVersion > TXN_OFFSET_COMMIT_TOPIC_NAMES_MAX_VERSION ? 'id' : 'name'
      if (topicIdBinding.keyedBy === 'id' && keyedBy === 'name') {
        throw new KafkaJSTransactionAbortableError(
          `TxnOffsetCommit would be retried at v${apiVersion}, keyed by topic name, after an attempt keyed by topic id; call abort() on the transaction and process the records again in a new one`,
          {
            cause: new KafkaJSCommitFailedError(
              'The group coordinator no longer takes transactional offsets keyed by topic id',
              { reason: 'stale-assignment' }
            ),
          }
        )
      }
      topicIdBinding.keyedBy = keyedBy
    }
    return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
  }

  /**
   * Send an `EndTxn` request to indicate transaction should be committed or aborted.
   *
   * Request should be made to the transaction coordinator.
   * @public
   * @param {object} request
   * @param {string} request.transactionalId The transactional id corresponding to the transaction.
   * @param {number} request.producerId Current producer id in use by the transactional id.
   * @param {number} request.producerEpoch Current epoch associated with the producer id.
   * @param {boolean} request.transactionResult The result of the transaction (false = ABORT, true = COMMIT)
   * @param {1|2} [request.transactionVersion=1] the transaction version in force for this
   *   transaction: 1 keeps the request at v4 or below; 2 allows v5, whose response carries the
   *   producer id and epoch the coordinator bumped to (KIP-890)
   * @param {(frameLength?: number) => Error|null} [request.guard] a producer's private pre-write
   *   check; it never reaches the request
   * @param {() => (() => void)|void} [request[ON_WRITE]] internal (`./privateOptions`): called once,
   *   immediately before the request is written to the socket; a throw rejects the request
   *   unwritten, and an optional returned commit callback runs after a successful synchronous
   *   write and in-flight registration
   * @returns {Promise}
   * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense
   */
  async endTxn({
    transactionalId,
    producerId,
    producerEpoch,
    transactionResult,
    transactionVersion = 1,
    guard,
    [ON_WRITE]: onWrite,
  }) {
    this.throwIfRefused(guard)
    const endTxn = this.lookupRequestWithMax(
      apiKeys.EndTxn,
      requests.EndTxn,
      transactionVersionCap(apiKeys.EndTxn, transactionVersion)
    )
    const protocolRequest = endTxn({
      transactionalId,
      producerId,
      producerEpoch,
      transactionResult,
    })
    if (onWrite) protocolRequest.onWrite = onWrite
    return await this[PRIVATE.SEND_REQUEST](protocolRequest, guard)
  }

  /**
   * Lists the groups this broker coordinates, optionally filtered by state and by type.
   *
   * Both filters are given in lower case (`'stable'`, `'consumer'`) and are mapped to the display
   * names the wire carries. What happens when the broker is too old to understand a filter is
   * Java's rule, verbatim, because the alternatives are all wrong in one direction or the other:
   *
   * - a state filter needs v4; below that it throws, since answering unfiltered would be a
   *   different question;
   * - a type filter needs v5, EXCEPT when it asks for exactly `classic`, or for `classic` and
   *   `consumer`, on a broker with no group types at all - there every group is classic, so
   *   dropping the filter yields the same set. Any other filter throws, `consumer` alone
   *   included: dropping that one would answer "all groups" to "consumer groups only".
   *
   * @public
   * @param {object} [filters]
   * @param {string[]} [filters.states=[]] lower-case group states
   * @param {string[]} [filters.types=[]] lower-case group types
   * @returns {Promise<object>} the decoded response; rows carry `groupState`/`groupType` as the
   *   broker's display strings, or `''` on a version that does not have them
   * @throws {KafkaJSServerDoesNotSupportApiKey} when a filter needs a version this broker does
   *   not offer and cannot be dropped without changing the answer
   * @throws {KafkaJSNonRetriableError} when a filter value is not one Kafka defines
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/requests/ListGroupsRequest.java
   */
  async listGroups({ states = [], types = [] } = {}) {
    const version = this.negotiatedVersion(apiKeys.ListGroups, requests.ListGroups)
    const stateFilters = states.map((state) => toDisplayName(GROUP_STATES, state, 'group state'))
    let typeFilters = types.map((type) => toDisplayName(GROUP_TYPES, type, 'group type'))

    // A null version means the broker advertises nothing usable for this API. That is
    // `lookupRequest`'s error to report, not a filter downgrade, so the two checks below are
    // skipped rather than misreporting "we need v4" for a broker that offers no ListGroups at all.
    if (version !== null && stateFilters.length > 0 && version < 4) {
      throw new KafkaJSServerDoesNotSupportApiKey(
        `The broker only supports ListGroups v${version}, but we need v4 or newer to request groups by states.`,
        { apiKey: apiKeys.ListGroups, apiName: 'ListGroups' }
      )
    }

    if (version !== null && typeFilters.length > 0 && version < 5) {
      if (isDroppableTypeFilter(typeFilters)) {
        typeFilters = []
      } else {
        throw new KafkaJSServerDoesNotSupportApiKey(
          `The broker only supports ListGroups v${version}, but we need v5 or newer to request groups by type. ` +
            `Requested group types: [${typeFilters.join(', ')}].`,
          { apiKey: apiKeys.ListGroups, apiName: 'ListGroups' }
        )
      }
    }

    const listGroups = this.lookupRequest(apiKeys.ListGroups, requests.ListGroups)
    return await this[PRIVATE.SEND_REQUEST](
      listGroups({ states: stateFilters, types: typeFilters })
    )
  }

  /**
   * Send request to delete groups, at the highest DeleteGroups version both sides offer.
   *
   * Each result carries `groupId` and `errorCode`, and `error` when the code is a failure. From v3
   * it also carries the broker's `errorMessage` (`null` when it sent none); older versions omit it.
   * @param {string[]} groupIds
   * @public
   * @returns {Promise<{ throttleTimeMs: number, clientSideThrottleTime?: number,
   *   results: { groupId: string, errorCode: number, errorMessage?: string|null, error?: Error }[] }>}
   */
  async deleteGroups(groupIds) {
    const deleteGroups = this.lookupRequest(apiKeys.DeleteGroups, requests.DeleteGroups)
    return await this[PRIVATE.SEND_REQUEST](deleteGroups(groupIds))
  }

  /**
   * Send request to delete records
   * @public
   * @param {object} request
   * @param {TopicPartitionRecords[]} request.topics
   *                          [
   *                            {
   *                              topic: 'my-topic-name',
   *                              partitions: [
   *                                { partition: 0, offset 2 },
   *                                { partition: 1, offset 4 },
   *                              ],
   *                            }
   *                          ]
   * @returns {Promise<Array>} example:
   *                          {
   *                            throttleTime: 0
   *                           [
   *                              {
   *                                topic: 'my-topic-name',
   *                                partitions: [
   *                                 { partition: 0, lowWatermark: '2n', errorCode: 0 },
   *                                 { partition: 1, lowWatermark: '4n', errorCode: 0 },
   *                               ],
   *                             },
   *                           ]
   *                          }
   *
   * @typedef {object} TopicPartitionRecords
   * @property {string} topic
   * @property {PartitionRecord[]} partitions
   *
   * @typedef {object} PartitionRecord
   * @property {number} partition
   * @property {number} offset
   */
  async deleteRecords({ topics }) {
    const deleteRecords = this.lookupRequest(apiKeys.DeleteRecords, requests.DeleteRecords)
    return await this[PRIVATE.SEND_REQUEST](deleteRecords({ topics }))
  }

  /**
   * @public
   * @param {object} request
   * @param {import("../../types").AclEntry[]} request.acl e.g:
   *                 [
   *                   {
   *                     resourceType: AclResourceTypes.TOPIC,
   *                     resourceName: 'topic-name',
   *                     resourcePatternType: ResourcePatternTypes.LITERAL,
   *                     principal: 'User:bob',
   *                     host: '*',
   *                     operation: AclOperationTypes.ALL,
   *                     permissionType: AclPermissionTypes.DENY,
   *                   }
   *                 ]
   * @returns {Promise<void>}
   */
  async createAcls({ acl }) {
    const createAcls = this.lookupRequest(apiKeys.CreateAcls, requests.CreateAcls)
    return await this[PRIVATE.SEND_REQUEST](createAcls({ creations: acl }))
  }

  /**
   * @public
   * @param {import("../../types").AclEntry} aclEntry
   * @returns {Promise<void>}
   */
  async describeAcls({
    resourceType,
    resourceName,
    resourcePatternType,
    principal,
    host,
    operation,
    permissionType,
  }) {
    const describeAcls = this.lookupRequest(apiKeys.DescribeAcls, requests.DescribeAcls)
    return await this[PRIVATE.SEND_REQUEST](
      describeAcls({
        resourceType,
        resourceName,
        resourcePatternType,
        principal,
        host,
        operation,
        permissionType,
      })
    )
  }

  /**
   * @public
   * @param {Object} request
   * @param {import("../../types").AclEntry[]} request.filters
   * @returns {Promise<void>}
   */
  async deleteAcls({ filters }) {
    const deleteAcls = this.lookupRequest(apiKeys.DeleteAcls, requests.DeleteAcls)
    return await this[PRIVATE.SEND_REQUEST](deleteAcls({ filters }))
  }

  /**
   * @public
   * @param {Object} request
   * @param {import("../../types").PartitionReassignment[]} request.topics
   * @param {number} [request.timeout]
   * @returns {Promise}
   */
  async alterPartitionReassignments({ topics, timeout, allowReplicationFactorChange = true }) {
    if (!allowReplicationFactorChange)
      this.requireStorageVersion(
        apiKeys.AlterPartitionReassignments,
        requests.AlterPartitionReassignments,
        1,
        undefined,
        'allowReplicationFactorChange=false'
      )
    const alterPartitionReassignments = this.lookupRequest(
      apiKeys.AlterPartitionReassignments,
      requests.AlterPartitionReassignments
    )
    return await this[PRIVATE.SEND_REQUEST](
      alterPartitionReassignments({ topics, timeout, allowReplicationFactorChange })
    )
  }

  /**
   * @public
   * @param {Object} request
   * @param {import("../../types").TopicPartitions[]} request.topics can be null
   * @param {number} [request.timeout]
   * @returns {Promise}
   */
  async listPartitionReassignments({ topics = null, timeout }) {
    const listPartitionReassignments = this.lookupRequest(
      apiKeys.ListPartitionReassignments,
      requests.ListPartitionReassignments
    )
    return await this[PRIVATE.SEND_REQUEST](listPartitionReassignments({ topics, timeout }))
  }

  /** Refuses storage options that the negotiated version cannot encode.
   * @param {number} apiKey protocol key
   * @param {object} definition versioned builders
   * @param {number} minimum option minimum
   * @param {number} [maximum] internal ceiling
   * @param {string} [option] unrepresentable option name
   * @returns {void}
   * @throws {KafkaJSServerDoesNotSupportApiKey} both client and broker ranges are reported
   */
  requireStorageVersion(apiKey, definition, minimum, maximum, option) {
    const v = this.negotiatedVersion(
      apiKey,
      definition,
      maximum === undefined ? undefined : { [apiKey]: maximum }
    )
    if (v !== null && v >= minimum) return
    const range = this.versionsFor(apiKey)?.[apiKey]
    const versions = definition.versions.map(Number)
    const apiName = Object.keys(apiKeys).find((name) => apiKeys[name] === apiKey)
    throw new KafkaJSServerDoesNotSupportApiKey(
      `${apiName} ${option ?? 'API'} requires v${minimum}; client implements v${Math.min(...versions)}-v${Math.max(...versions)}, broker supports ${range ? `v${range.minVersion}-v${range.maxVersion}` : 'absent'}`,
      { apiKey, apiName }
    )
  }

  /** Reads broker-local log directories; protocol errors remain data.
   * @param {object} options nullable topics filter
   * @returns {Promise<object>} decoded directory results
   * @throws {Error} capability, transport or malformed frame
   */
  async describeLogDirs(options) {
    this.requireStorageVersion(apiKeys.DescribeLogDirs, requests.DescribeLogDirs, 1)
    return this[PRIVATE.SEND_REQUEST](
      this.lookupRequest(apiKeys.DescribeLogDirs, requests.DescribeLogDirs)(options)
    )
  }

  /** Moves replica logs on this broker; per-replica errors remain data.
   * @param {object} options grouped directory selections
   * @returns {Promise<object>} decoded replica outcomes
   * @throws {Error} capability, transport or malformed frame
   */
  async alterReplicaLogDirs(options) {
    this.requireStorageVersion(apiKeys.AlterReplicaLogDirs, requests.AlterReplicaLogDirs, 1)
    return this[PRIVATE.SEND_REQUEST](
      this.lookupRequest(apiKeys.AlterReplicaLogDirs, requests.AlterReplicaLogDirs)(options)
    )
  }

  /**
   * Sends DescribeClientQuotas to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async describeClientQuotas(fields) {
    const build = this.lookupRequest(apiKeys.DescribeClientQuotas, requests.DescribeClientQuotas)
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends AlterClientQuotas to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async alterClientQuotas(fields) {
    const build = this.lookupRequest(apiKeys.AlterClientQuotas, requests.AlterClientQuotas)
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends DescribeUserScramCredentials to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async describeUserScramCredentials(fields) {
    const build = this.lookupRequest(
      apiKeys.DescribeUserScramCredentials,
      requests.DescribeUserScramCredentials
    )
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends AlterUserScramCredentials to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async alterUserScramCredentials(fields) {
    const build = this.lookupRequest(
      apiKeys.AlterUserScramCredentials,
      requests.AlterUserScramCredentials
    )
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends CreateDelegationToken to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async createDelegationToken(fields) {
    const version = this.negotiatedVersion(
      apiKeys.CreateDelegationToken,
      requests.CreateDelegationToken
    )
    if (fields.ownerPrincipalType != null && version !== null && version < 3) {
      throw new KafkaJSServerDoesNotSupportApiKey(
        `CreateDelegationToken owner requires v3; broker supports v${version}`,
        { apiKey: apiKeys.CreateDelegationToken, apiName: 'CreateDelegationToken' }
      )
    }
    const build = this.lookupRequest(apiKeys.CreateDelegationToken, requests.CreateDelegationToken)
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends RenewDelegationToken to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async renewDelegationToken(fields) {
    const build = this.lookupRequest(apiKeys.RenewDelegationToken, requests.RenewDelegationToken)
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends ExpireDelegationToken to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async expireDelegationToken(fields) {
    const build = this.lookupRequest(apiKeys.ExpireDelegationToken, requests.ExpireDelegationToken)
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends DescribeDelegationToken to this broker using its current negotiated capability.
   * @param {object} fields normalized wire inputs
   * @returns {Promise<object>} parsed response; item errors remain data
   * @throws {Error} unsupported capability, transport or top-level protocol error
   */
  async describeDelegationToken(fields) {
    const build = this.lookupRequest(
      apiKeys.DescribeDelegationToken,
      requests.DescribeDelegationToken
    )
    return this[PRIVATE.SEND_REQUEST](build(fields))
  }

  /**
   * Sends a subscription request on an already-ready dedicated socket. Never reconnects.
   * @param {object} payload UUID request fields
   * @param {{guard:Function,onWrite?:Function}} options captured private authority
   * @returns {Promise<object>} complete response or original numeric protocol failure
   * @throws {Error} obsolete authority, disconnected socket or unsupported version
   */
  getTelemetrySubscriptions(payload, options) {
    return this.sendTelemetry(
      apiKeys.GetTelemetrySubscriptions,
      requests.GetTelemetrySubscriptions,
      payload,
      options
    )
  }

  /**
   * Sends one bounded telemetry payload on the already-ready dedicated socket.
   * @param {object} payload validated subscription, terminating flag, codec and Metrics
   * @param {{guard:Function,onWrite?:Function}} options captured private authority and commit
   * @returns {Promise<object>} parsed response; no retry or foreground policy mutation
   * @throws {Error} authority, transport or numeric protocol refusal
   */
  pushTelemetry(payload, options) {
    return this.sendTelemetry(apiKeys.PushTelemetry, requests.PushTelemetry, payload, options)
  }

  /**
   * Captures pool and physical attempt before any await and refuses rather than reconnecting.
   * @param {number} apiKey telemetry key
   * @param {object} definition versioned protocol definition
   * @param {object} payload trusted request fields
   * @param {{guard:Function,onWrite?:Function}} options private request authority
   * @returns {Promise<object>} one physical request result
   * @throws {Error} stale pool/attempt, disconnected socket, unsupported key or response error
   */
  async sendTelemetry(apiKey, definition, payload, { guard, onWrite = null }) {
    const pool = this.connectionPool
    const connection = pool.pool[0]
    const attempt = connection.connectAttempt
    const establishedOnly = apiKey === 72 && payload.terminating === true
    const captured = () => {
      if (this.connectionPool !== pool || pool.retired || connection.connectAttempt !== attempt)
        return new KafkaJSConnectionClosedError('Telemetry connection was replaced', {
          host: pool.host,
          port: pool.port,
        })
      return guard()
    }
    this.throwIfRefused(captured)
    connection.failIfNotConnected(attempt)
    const build = this.lookupRequest(apiKey, definition)
    const protocol = build(payload)
    this.assertVersionSupportedAfterNegotiation(protocol)
    return connection.send({
      ...protocol,
      guard: captured,
      responseGuard: captured,
      onWrite,
      establishedOnly,
      logResponseError: false,
    })
  }

  /**
   * Refuses a pre-built request unwritten when the table its slot negotiated (or, before that
   * slot negotiates, `versions`) does not advertise the request's `{ apiKey, apiVersion }`.
   * @private
   * @param {{ request: { apiKey: number, apiVersion?: number } }} protocolRequest
   * @param {import("../../types").ApiVersions|null} [versions] the table to check against, when
   *   the caller already holds it
   * @returns {void}
   * @throws {KafkaJSError} retriable, so the caller can rebuild against the negotiated table
   */
  assertVersionSupportedAfterNegotiation(
    protocolRequest,
    versions = this.versionsFor(protocolRequest.request.apiKey)
  ) {
    const { apiKey, apiVersion } = protocolRequest.request
    if (typeof apiVersion !== 'number' || !versions) return
    const range = versions[apiKey]
    const minVersion = range?.minVersion == null ? 0 : range.minVersion
    if (
      !range ||
      range.maxVersion == null ||
      apiVersion < minVersion ||
      apiVersion > range.maxVersion
    ) {
      throw new KafkaJSError(
        `The negotiated API versions for ${this.connectionPool.brokerAddress} do not support API key ${apiKey} v${apiVersion}`,
        { retriable: true }
      )
    }
  }

  /**
   * Dispatches one built request over the pool.
   *
   * The request's slot must be ready first: when its socket is down, or was re-established since
   * that slot negotiated, that slot alone is set up (dial, ApiVersions on that socket, SASL) before
   * anything is written: by `connect({ apiKey })`, or by the coordinator's `ensureReady` for a
   * request scoped to a coordinator transport. The other slot is never opened for it.
   *
   * The connection is then acquired without dialling. A socket that closed or was re-dialled
   * between its setup and its acquisition is set up once more; if it is still not up and
   * negotiated after that second setup, the request is refused unwritten with a retriable
   * `KafkaJSConnectionClosedError` (the pool's other socket is left alone). So a request is never
   * written on a socket that did not negotiate.
   *
   * A request is built before it gets here, from its slot's table or, for a slot not negotiated on
   * this pool yet, from `versions`. Right before it is written, its version is checked against the
   * table of the socket it goes out on, whatever that table was built from: a version the socket
   * does not advertise is refused unwritten and retriable, so the caller's retrier builds it again
   * from the socket's own table. A version the socket does advertise is written as built.
   *
   * Only then is the generation captured and the request handed to the pool's established-send
   * path, which has no await or reconnect before Connection#send. `ApiVersions` *is* the
   * negotiation request, so it skips the slot setup (it would re-enter `connect()`'s non-reentrant
   * lock) and is acquired with a plain dial. Per request on a ready slot this costs one slot
   * lookup, two generation comparisons and two integer range comparisons, with no allocation.
   *
   * The request is bound to the pool it started on: every acquisition and the send go through that
   * one pool, and after each await the pool is checked to still be the broker's. If it was
   * replaced meanwhile, the request is refused before any write with a retriable
   * `KafkaJSConnectionClosedError`, so a connection of the old pool is never sent through the
   * new one, and its failure is attributed to the old pool.
   *
   * A failure notes on the error which broker sent the request and the pool generation it went out
   * on (`attachFailureSource`), so the code that drops a failed broker from a table can tell a
   * stale failure from a current one. When the failure is a connection closed under the request,
   * the pool's other connection is closed in the background (`retireSibling`), except for a share
   * heartbeat: its coordinator socket can reconnect without retiring a healthy data session.
   *
   * @private
   * @param {{ request: { apiKey: number } }} protocolRequest a built request, as produced by
   *                                          `lookup()`/`lookupRequestWithMax()`'s returned builder
   * @param {((frameLength?: number) => Error|null)|undefined} guard a pre-write check, see `offsetCommit`
   * @returns {Promise} the broker's parsed response for `protocolRequest`
   * @throws {Error} the error of the failed request, or the one the guard returned
   */
  async [PRIVATE.SEND_REQUEST](protocolRequest, guard) {
    const authority = currentRequestAuthority()
    const scopedAuthority = authority && authority.broker === this ? authority : null
    if (scopedAuthority?.guard) {
      const outerGuard = scopedAuthority.guard
      const innerGuard = guard
      const revalidate = scopedAuthority.revalidate
      guard = innerGuard
        ? (frameLength) =>
            evaluateGuard(outerGuard, frameLength) ||
            evaluateGuard(innerGuard, frameLength) ||
            (revalidate ? evaluateGuard(revalidate) : null)
        : outerGuard
    }
    const setupGuard = guard
    const deadline = currentDeadline()
    guard = withAdminGuard(guard, deadline ?? null)
    let latch
    if (deadline) {
      deadline.check()
      if (Object.hasOwn(protocolRequest, 'args')) {
        latch = currentMutation()?.latch(protocolRequest, this.nodeId)
        if (latch) protocolRequest = latch.request
      }
    }
    const pool = this.connectionPool
    let generation = pool.generation
    let unready = null
    try {
      const { apiKey } = protocolRequest.request
      let connection
      if (apiKey === apiKeys.ApiVersions) {
        connection = await (guard
          ? pool.getConnectionByRequest(protocolRequest, { guard })
          : pool.getConnectionByRequest(protocolRequest))
        this.throwIfReplaced(pool)
        currentDeadline()?.check()
      } else {
        const index = pool.connectionIndexFor(apiKey)
        const ensureReady = scopedAuthority?.ensureReady
        // A second pass only when the socket closed or was re-dialled between setup and acquisition.
        for (let pass = 0; ; pass += 1) {
          if (pass === 2) {
            throw (unready = new KafkaJSConnectionClosedError(
              'The connection closed again after it was set up for the request',
              { host: pool.host, port: pool.port }
            ))
          }
          if (!pool.pool[index].isConnected() || !this.slotNegotiated(pool, index)) {
            if (ensureReady) {
              this.throwIfRefused(guard)
              await ensureReady()
            } else {
              await this.connect(setupGuard ? { apiKey, guard: setupGuard } : { apiKey })
            }
            this.throwIfReplaced(pool)
            currentDeadline()?.check()
          }
          if (ensureReady) {
            connection = pool.pool[index]
            pool.throwIfRetired()
            pool.throwIfAuthenticationBlackedOut(connection)
          } else {
            connection = await pool.getConnectionByRequest(protocolRequest, NO_DIAL)
            this.throwIfReplaced(pool)
            currentDeadline()?.check()
          }
          if (connection.isConnected() && this.slotNegotiated(pool, index)) break
        }
        this.assertVersionSupportedAfterNegotiation(
          protocolRequest,
          this.slotTables[index].versions
        )
      }

      this.throwIfRefused(guard)
      generation = pool.generation
      const sendOptions =
        scopedAuthority?.owner != null || scopedAuthority?.onWrite || scopedAuthority?.revalidate
          ? {
              ...(guard ? { guard } : null),
              ...(scopedAuthority.owner != null ? { owner: scopedAuthority.owner } : null),
              ...(scopedAuthority.onWrite ? { onWrite: scopedAuthority.onWrite } : null),
              ...(scopedAuthority.revalidate ? { revalidate: scopedAuthority.revalidate } : null),
            }
          : null
      return checked(
        await pool.send(
          protocolRequest,
          connection,
          sendOptions || (guard ? { guard } : null),
          true
        )
      )
    } catch (e) {
      currentDeadline()?.check()
      attachFailureSource(e, { broker: this, generation })
      if (protocolRequest.request.apiKey !== apiKeys.ShareGroupHeartbeat && e !== unready)
        this.retireSibling(e, generation, pool)

      throw latch ? latch.failed(e) : e
    }
  }

  /**
   * Detaches and rejects every unwritten queued request owned by `owner` on this broker's
   * connection pool.
   * @public
   * @param {*} owner internal attempt or binding identity
   * @param {Error} error authoritative unwritten rejection reason
   * @returns {number} total number of pending requests detached and rejected
   */
  revokePending(owner, error) {
    return this.connectionPool.revokePending(owner, error)
  }

  /**
   * Refuses a request whose pool was replaced while it waited, before anything is written: the
   * connection it holds belongs to the old pool, which is not where the broker sends any more.
   * @private
   * @param {import("../network/connectionPool")} pool the pool the request started on
   * @throws {KafkaJSConnectionClosedError} (retriable) when `pool` is no longer the broker's pool;
   *   the caller's retrier sends the request again on the current one
   */
  throwIfReplaced(pool) {
    if (this.connectionPool !== pool) {
      throw new KafkaJSConnectionClosedError(
        "The broker's connection pool was replaced before the request was sent",
        { host: pool.host, port: pool.port }
      )
    }
  }

  /**
   * @private
   * @param {((frameLength?: number) => Error|null)|undefined} guard
   * @throws {Error} the error the guard returns
   */
  throwIfRefused(guard) {
    throwIfRefused(guard)
  }

  /**
   * After a request failed because its connection was closed under it, closes the other
   * connection of the pool gracefully, in the background: no new work, requests in flight finish
   * up to the pool's `drainTimeout`, then the socket closes. It acts only on the pool the request
   * was sent on, and only if no connection of that pool was established since (a reconnect that
   * already happened, or a pool that replaced it, is not touched), and nothing waits for it, so
   * the failing request is rejected at once and never waits behind a healthy long Fetch.
   * @private
   * @param {*} error what the request failed with, which need not be an Error
   * @param {number} generation the pool's generation when the request was sent
   * @param {import("../network/connectionPool")} [pool] the pool the request was sent on; the
   *   current one when omitted
   */
  retireSibling(error, generation, pool = this.connectionPool) {
    if (
      pool.poolSize === 1 ||
      describeThrown(error, 'name') !== 'KafkaJSConnectionClosedError' ||
      this.connectionPool !== pool ||
      pool.generation !== generation
    ) {
      return
    }

    this.closeInBackground(pool, 'Failed to close the sibling connection')
  }

  /**
   * Closes a pool without holding the caller back; a failed close is logged and never surfaces.
   * @private
   * @param {import("../network/connectionPool")} pool
   * @param {string} message what the log entry says when the close fails
   */
  closeInBackground(pool, message) {
    pool.destroy().catch((e) => {
      try {
        this.logger.error(message, { error: describeThrown(e), cause: e })
      } catch {}
    })
  }
}
