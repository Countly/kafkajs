const resultLookup = require('./resultLookup')
const { failureSourceOf } = require('../broker/failureSource')
const { OWNER, ON_WRITE, ON_QUEUED } = require('../broker/privateOptions')
const describeThrown = require('../network/describeThrown')
const createRetry = require('../retry')
const {
  KafkaJSError,
  KafkaJSNonRetriableError,
  KafkaJSApplicationRecoverableError,
  KafkaJSInvalidConfigurationError,
  KafkaJSMetadataNotLoaded,
  KafkaJSInvariantViolation,
  KafkaJSDeliveryTimeout,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSTransactionAbortableError,
  KafkaJSRecordTooLargeError,
  KafkaJSProducerClosedError,
} = require('../errors')
const { setDiagnosticMetadata } = require('../errorMetadata')
const { localTransactionStateFor } = require('./state/errorClassifier')
const PartitionOrder = require('./partitionOrder')
const { staleMetadata } = require('../protocol/error')
const { RETRIABLE_CATEGORIES } = require('../protocol/errorCategories')
const { CONNECTION_STATUS } = require('../network/connectionStatus')
const { isConnectionFailure } = require('../network/connectionFailure')
const { isArmed } = require('./eosManager/transactionStates')
const { surfaceInTransaction } = require('./eosManager')
const groupMessagesPerPartition = require('./groupMessagesPerPartition')
const Fifo = require('../utils/fifo')
const { Deadline, ExpiryTimer, MAX_DELAY } = require('./deadline')
const { Types: Compression, BUILT_IN } = require('../protocol/message/compression')
const { isBuiltIn } = require('./partitioners/builtIn')
const DeliveryCallbacks = require('./deliveryCallbacks')
const Accumulator = require('./state/accumulator')
const { RequestBudget, recordsBytes, ownedBuffer } = require('./state/recordSize')
const { captureEntries, OWNED_RECORDS } = require('../protocol/recordBatch/entries')
const { seeAnswers, answerOccurrence, unresolvedIndices } = require('./state/recordErrors')
const MetadataRequests = require('./metadataRequests')

const { keys } = Object
const { RETRY_METADATA_AGE, loadFailure } = MetadataRequests

// v11 is the retained ceiling for a request that carries no topic ids (safe for transaction
// version 1); v12 is still name-keyed, v13+ uses TopicId.
// @see clients/src/main/resources/common/message/ProduceRequest.json (Apache Kafka 4.4.0)
const PRODUCE_TOPIC_NAMES_MAX_VERSION = 11

const NO_PARTITION_METADATA = 'Producing to a partition without metadata'

/**
 * The error a send rejects with while the producer is not connected: the one `send()` raises up
 * front for that status.
 * @param {string} status a `CONNECTION_STATUS` value
 * @returns {KafkaJSError|null} null while connected
 */
const connectionStatusError = (status) => {
  switch (status) {
    case CONNECTION_STATUS.DISCONNECTING:
      return new KafkaJSNonRetriableError(
        `The producer is disconnecting; therefore, it can't safely accept messages anymore`
      )
    case CONNECTION_STATUS.DISCONNECTED:
      return new KafkaJSError('The producer is disconnected')
    default:
      return null
  }
}

/**
 * Whether a failed produce means the client's metadata may be stale: the next attempt then
 * refreshes it first.
 * @param {Error} e
 * @returns {boolean}
 */
const refreshesMetadata = (e) =>
  staleMetadata({ type: describeThrown(e, 'type') }) ||
  describeThrown(e, 'name') === 'KafkaJSMetadataNotLoaded' ||
  isConnectionFailure(e) ||
  describeThrown(e, 'name') === 'KafkaJSConnectionClosedError' ||
  (describeThrown(e, 'name') === 'KafkaJSProtocolError' &&
    describeThrown(e, 'retriable') === 'true')

/**
 * What the leader hints of a Produce answer are judged against.
 * @typedef {object} HintedRequest
 * @property {Map<string, string|null>} topicIds each topic's id when the request was handed to
 *   the broker, null when unknown
 * @property {import('../cluster/brokerPool').HintWrite|null} write captured at the physical write;
 *   null until then
 */

/**
 * Captures the topic ids of a request about to be handed to its broker, for its answer's hints.
 * @param {import("../../types").Cluster} cluster
 * @param {{ topic: string }[]} topicData the request's topics or batches; a topic may repeat
 * @returns {HintedRequest}
 */
const hintedRequestOf = (cluster, topicData) => {
  const topicIds = new Map()
  for (const { topic } of topicData) {
    if (!topicIds.has(topic)) topicIds.set(topic, cluster.topicId(topic) ?? null)
  }
  return { topicIds, write: null }
}

/**
 * The topic ids a request can be negotiated at v13 with (KIP-516).
 * @param {Map<string, string|null>} topicIds
 * @returns {Map<string, string>|undefined} the same map when every topic has an id
 */
const knownTopicIds = (topicIds) => {
  for (const topicId of topicIds.values()) {
    if (topicId === null) return undefined
  }
  return topicIds
}

/**
 * Publishes the KIP-951 leader hints a Produce answer's failing partitions carry, as one commit
 * judged against the attempt that carried the request (`HintedRequest`): its topic ids, keyed by
 * the name each answer row resolves to through that same request, and its write. Callers publish
 * before any batch of the answer settles, a batch whose delivery already ended included, so a batch
 * sent again routes by them. Best effort: a failure is logged and never changes how the batches
 * settle.
 * @param {import("../../types").Cluster} cluster
 * @param {import('../protocol/requests/produce/partitionResults').PartitionResult[]} results the answer
 * @param {HintedRequest} request
 * @param {import('./generation')} [fence] the producer lifecycle the request was sent under
 * @param {import('../../types').Logger} logger
 * @returns {void}
 */
const publishAnswerHints = (cluster, results, request, fence, logger) => {
  let hints = null
  let nodeEndpoints
  for (const { error } of results) {
    if (!error?.currentLeader) continue
    const { leaderId, leaderEpoch } = error.currentLeader
    ;(hints ??= []).push({ topic: error.topic, partition: error.partition, leaderId, leaderEpoch })
    nodeEndpoints = error.nodeEndpoints
  }
  if (hints === null) return
  try {
    cluster.publishLeaderHints(
      { hints, nodeEndpoints },
      { write: request.write, topicIds: request.topicIds, fence }
    )
  } catch (error) {
    logger.debug(`Best-effort leader hint publication failed: ${describeThrown(error)}`)
  }
}

/**
 * Whether a lookup failed because the metadata has no leader for the partition.
 * @param {Error} error
 * @returns {boolean}
 */
const lacksLeader = ({ name, type }) =>
  type === 'LEADER_NOT_AVAILABLE' || name === 'KafkaJSMetadataNotLoaded'

/**
 * The leaders of a topic's partitions: one cluster lookup answers for them all. That lookup
 * throws for the whole call when any partition has no leader, so after a throw each partition
 * is looked up on its own: the ones with a leader still route, and the others come back with
 * the error of their own lookup. A partition the cache does not hold answers without throwing;
 * it comes back with the error a send gives it when no lookup throws.
 * @param {import("../../types").Cluster} cluster
 * @param {string} topic
 * @param {(string|number)[]} partitions
 * @returns {{ leaders: { [nodeId: string]: number[] },
 *   failed: { partition: string|number, error: Error }[] }}
 */
const leadersOfPartitions = (cluster, topic, partitions) => {
  try {
    return { leaders: cluster.findLeaderForPartitions(topic, partitions), failed: [] }
  } catch {
    const leaders = {}
    const failed = []
    for (const partition of partitions) {
      try {
        const own = cluster.findLeaderForPartitions(topic, [partition])
        const nodeIds = keys(own)
        if (nodeIds.length === 0) {
          failed.push({ partition, error: new KafkaJSMetadataNotLoaded(NO_PARTITION_METADATA) })
        }
        for (const nodeId of nodeIds) {
          leaders[nodeId] = [...(leaders[nodeId] ?? []), ...own[nodeId]]
        }
      } catch (error) {
        failed.push({ partition, error })
      }
    }
    return { leaders, failed }
  }
}

/**
 * The topic data of one Produce request: the drained batches by topic, each partition carrying
 * the sequence its batch was numbered with, under `OWNED_RECORDS` the entries the producer took
 * its records over as, which the broker takes from there, and, given `codecOf`, the codec factory
 * that compresses that batch alone.
 * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
 * @param {Map<object, import('../protocol/recordBatch/entries').RecordEntries>} owned by batch
 * @param {(batch: object) => ?Function} [codecOf]
 * @returns {{ topic: string, partitions: { partition: number, firstSequence: number, messages: object[], compressionCodec?: ?Function }[] }[]}
 */
const topicDataOf = (batches, owned, codecOf) => {
  const topicData = []
  for (const batch of batches) {
    const { topic, partition, firstSequence, messages } = batch
    let entry = topicData.find((candidate) => candidate.topic === topic)
    if (entry === undefined) {
      entry = { topic, partitions: [] }
      topicData.push(entry)
    }
    const data = { partition, messages }
    if (firstSequence !== undefined) data.firstSequence = firstSequence
    Object.defineProperty(data, OWNED_RECORDS, { value: owned.get(batch), writable: true })
    if (codecOf) data.compressionCodec = codecOf(batch)
    entry.partitions.push(data)
  }
  return topicData
}

/**
 * Takes each batch's records over as owned entries for one request, the batches in order. A batch
 * whose records cannot be read any more (the store of a Buffer of one of its sends was transferred
 * after the send's call) is handed to `refuse` with the capture's error and left
 * out, so it fails alone and the batches it would have shared the request with are sent.
 * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
 * @param {(batch: import('./state/partitionSequencer').PartitionBatch, error: Error) => void} refuse
 * @returns {Map<import('./state/partitionSequencer').PartitionBatch, import('../protocol/recordBatch/entries').RecordEntries>}
 *   the batches that go into the request, with their entries
 */
const ownedRecords = (batches, refuse) => {
  const now = Date.now()
  const owned = new Map()
  for (const batch of batches) {
    let entries
    try {
      entries = captureEntries(batch.messages, { now })
    } catch (error) {
      refuse(batch, error)
      continue
    }
    owned.set(batch, entries)
  }
  return owned
}

/**
 * The `RecordMetadata` a successful partition result resolves to.
 * @param {import('../protocol/requests/produce/partitionResults').PartitionResult} result
 * @returns {object}
 */
const metadataOf = ({
  topicName,
  partition,
  errorCode,
  baseOffset,
  logAppendTime,
  logStartOffset,
}) => ({
  topicName,
  partition,
  errorCode,
  baseOffset,
  logAppendTime,
  logStartOffset,
})

/**
 * The `RecordMetadata` of a batch the broker already had (DUPLICATE_SEQUENCE_NUMBER): a success
 * with no valid offset or timestamp, as the Java producer reports it.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java
 * @param {{ topic: string, partition: number }} batch
 * @param {{ logStartOffset: string }} result the partition's result
 * @returns {object}
 */
const duplicateMetadataOf = ({ topic, partition }, result) => ({
  topicName: topic,
  partition,
  errorCode: 0,
  baseOffset: '-1',
  logAppendTime: '-1',
  logStartOffset: result.logStartOffset,
})

/** Sorts `RecordMetadata` by topic name, then partition. */
const byTopicThenPartition = (a, b) =>
  a.topicName < b.topicName ? -1 : a.topicName > b.topicName ? 1 : a.partition - b.partition

/**
 * Settles every caller of an unsettled batch with the same value. Its only callers read an answer
 * after checking, in the same synchronous turn, that the batch's delivery has not settled: after a
 * fault in the loop (see `DrainLoop#fault`) a batch on the wire is rejected before its answer
 * arrives, and the answer then settles nobody.
 * @param {import('./state/partitionSequencer').PartitionBatch} batch
 * @param {object} metadata
 * @returns {void}
 */
const resolveBatch = (batch, metadata) => {
  for (const settler of batch.settlers) {
    settler.resolve(metadata)
  }
}

/** Producer-owned settlement outcomes for local codec failures: error kept opaque. */
const LOCAL_CODEC_SETTLEMENT = Object.freeze({ written: false, opaque: true })
const WRITTEN_OPAQUE_CODEC_SETTLEMENT = Object.freeze({ written: true, opaque: true })
const codecSettlementFor = (delivery) =>
  delivery?.everWritten ? WRITTEN_OPAQUE_CODEC_SETTLEMENT : LOCAL_CODEC_SETTLEMENT

/**
 * Rejects one settler with the batch's error and, for its owner, detached failure data.
 * @param {{ reject: Function }} settler
 * @param {Error} error
 * @param {Map<object, object>|null} [projected]
 * @param {{ written: boolean, opaque?: boolean }} [settlement]
 * @returns {void}
 */
const rejectSettler = (settler, error, projected, settlement) => {
  const failure = projected?.get(settler)
  if (settlement !== undefined) settler.reject(error, failure, settlement)
  else if (failure === undefined) settler.reject(error)
  else settler.reject(error, failure)
}

/**
 * Settles every caller of a batch with `error`, once (its settled check). Only a settlement
 * given the answer occurrence it settles with can give each accumulator send its own error,
 * carrying the records that send owns (see `Accumulator.projectionsFor`); every other settler, and
 * every settler of any other settlement, gets `error` itself.
 * @param {import('./state/partitionSequencer').PartitionBatch} batch
 * @param {Error} error
 * @param {{ error: Error, token: object }|null} [occurrence=null]
 * @param {{ written: boolean, opaque?: boolean }} [settlement]
 * @returns {void}
 */
const rejectBatch = (batch, error, occurrence = null, settlement = undefined) => {
  if (deliveryOf(batch).settled) {
    return
  }
  const projected =
    occurrence === null ? null : Accumulator.projectionsFor(batch, error, occurrence)
  for (const settler of batch.settlers) {
    rejectSettler(settler, error, projected, settlement)
  }
}

/**
 * The occurrence of a partition's answer error matched to the batch it answers; each reported
 * index that names no record of that batch is logged once at warn level.
 * @param {Error} error
 * @param {{ topic: string, partition: number, messages: object[] }} batch an unsettled batch
 * @param {import("../../types").Logger} logger
 * @returns {{ error: Error, token: object }}
 */
const occurrenceOf = (error, batch, logger) => {
  const { topic, partition } = batch
  for (const batchIndex of unresolvedIndices(error, batch.messages.length)) {
    logger.warn(`A record error of ${topic} partition ${partition} names no record of its batch`, {
      topic,
      partition,
      batchIndex,
    })
  }
  return answerOccurrence(error, batch)
}

/** An internal, uncounted refusal of one request that has never been written. */
class ProduceAttemptRefused extends Error {}

/**
 * The refusal of an attempt not yet written because the producer turned fatal or the attempt's
 * transaction armed an error state. It carries the armed error, which the batches of the attempt
 * fail with: they are neither requeued nor retried.
 */
class ProduceAttemptArmed extends ProduceAttemptRefused {
  /** @param {Error} armed the error the producer or transaction was armed with */
  constructor(armed) {
    super('The producer or transaction armed an error before the Produce attempt was written')
    this.armed = armed
  }
}

/** The refusal of a request whose encoded frame is above `maxRequestSize`; nothing was written. */
class ProduceAttemptTooLarge extends ProduceAttemptRefused {
  /**
   * @param {number} frameLength the frame's bytes, its length prefix included
   * @param {number} limit `maxRequestSize`
   */
  constructor(frameLength, limit) {
    super(`A ${frameLength}-byte Produce request is above maxRequestSize (${limit} bytes)`)
    this.frameLength = frameLength
    this.limit = limit
  }
}

/** The refusal of a request whose partition has an earlier unwritten batch ahead of it. */
class ProduceAttemptOutOfOrder extends ProduceAttemptRefused {
  constructor() {
    super('An earlier unwritten batch on the same partition must write first')
  }
}

/**
 * Settles a revocable compression race slot once and clears all of its references so a
 * caller-rooted promise that never settles retains no batch, attempt or producer objects.
 * @param {{ resolve: ?Function, reject: ?Function, wrapError: ?Function,
 *   clearCancel: ?Function }} slot
 * @param {'resolve'|'reject'|'cancel'} kind
 * @param {*} value
 * @returns {void}
 */
const settleSlot = (slot, kind, value) => {
  const cb = kind === 'resolve' ? slot.resolve : slot.reject
  if (cb === null) return
  const wrapError = kind === 'reject' ? slot.wrapError : null
  const clear = slot.clearCancel
  slot.resolve = null
  slot.reject = null
  slot.wrapError = null
  slot.clearCancel = null
  clear()
  cb(wrapError ? wrapError(value) : value)
}

/**
 * Attaches settlement reactions to `pending` that close only over `slot`.
 * @param {Promise<*>} pending
 * @param {{ resolve: ?Function, reject: ?Function, wrapError: ?Function,
 *   clearCancel: ?Function }} slot
 * @returns {void}
 */
const attachSlot = (pending, slot) => {
  Promise.resolve(pending).then(
    (value) => settleSlot(slot, 'resolve', value),
    (error) => settleSlot(slot, 'reject', error)
  )
}

/**
 * The error a batch fails with when no request under `maxRequestSize` can carry it: one record,
 * or a batch whose earlier attempt was written and so keeps its records together.
 * @param {{ topic: string, partition: number, messages: object[] }} batch
 * @param {ProduceAttemptTooLarge} refusal
 * @returns {KafkaJSRecordTooLargeError}
 */
const tooLarge = ({ topic, partition, messages }, { frameLength, limit }) =>
  new KafkaJSRecordTooLargeError(
    `${topic} partition ${partition} needs a ${frameLength}-byte Produce request, above ` +
      `maxRequestSize (${limit} bytes)`,
    {
      reason: 'maxRequestSize',
      scope: messages.length === 1 ? 'record' : 'send',
      size: frameLength,
      limit,
      topic,
    }
  )

/** One immutable request membership and the right to transmit it once. */
class ProduceAttempt {
  /**
   * @param {Delivery[]} deliveries fixed constituent delivery objects
   * @param {() => string} getConnectionStatus producer connection status
   * @param {(delivery: Delivery) => void} expire settles a due delivery synchronously; the drain
   *   loop's also settles every other due delivery
   * @param {number} maxRequestSize cap checked at transmission
   * @param {import('./generation')} [generation] captured lifecycle; never recaptured
   * @param {() => (Error|null)} [getArmedError] the error the producer or this attempt's
   *   transaction was armed with, or null while neither is armed: nothing not yet written may then
   *   be written
   * @param {PartitionOrder} [partitionOrder] shared per-partition unwritten order gate
   */
  constructor(
    deliveries,
    getConnectionStatus,
    expire,
    maxRequestSize,
    generation,
    getArmedError = () => null,
    partitionOrder
  ) {
    this.deliveries = deliveries.slice()
    this.getConnectionStatus = getConnectionStatus
    this.expire = expire
    this.maxRequestSize = maxRequestSize
    this.generation = generation
    this.getArmedError = getArmedError
    this.partitionOrder = partitionOrder
    this.owner = {}
    this.transport = null
    this.written = false
    this.revoked = null
    // One per custom compressor still running: a request's partitions compress concurrently
    this.cancelCodecs = new Set()
    /** the batches the drain loop took back unwritten while this attempt carried them */
    this.withdrawn = new Set()
    for (const delivery of this.deliveries) delivery.currentAttempt = this
  }

  /**
   * Binds revocation to the transport that accepts this attempt's handoff (the broker's active
   * connection pool when present, so a later pool replacement on the same broker still revokes the
   * draining pool that queued the frame).
   * @param {object} broker
   * @returns {void}
   */
  bindTransport(broker) {
    const pool = broker?.connectionPool
    this.transport =
      typeof pool?.revokePending === 'function'
        ? pool
        : typeof broker?.revokePending === 'function'
          ? broker
          : null
  }

  /**
   * Revokes this attempt, wakes its encoder, and detaches any pending frame waiting in the
   * transport queue, even if an older attempt wrote.
   * @param {Error} [error]
   * @returns {void}
   */
  revoke(error) {
    if (this.written || this.revoked) return
    this.revoked = error ?? new ProduceAttemptRefused('The Produce attempt was revoked')
    for (const delivery of this.deliveries) this.partitionOrder?.withdraw(delivery.order, this)
    const transport = this.transport
    this.transport = null
    for (const cancel of [...this.cancelCodecs]) cancel(this.revoked)
    transport?.revokePending(this.owner, this.revoked)
  }

  /**
   * Ends this attempt once its request was answered or failed: one never written is revoked, which
   * lets go of a compressor still running, and its deliveries forget it. A delivery outlives its
   * attempts as long as its send has a batch left, and an attempt holds its records and every
   * delivery of its request, those of other sends included. Kept, each finished send would hold
   * the one before it for as long as the producer has a send in flight.
   * @returns {void}
   */
  end() {
    this.transport = null
    this.revoke()
    for (const delivery of this.deliveries) {
      if (delivery.currentAttempt === this) delivery.currentAttempt = null
    }
  }

  /**
   * Keeps a pending custom compressor from holding the request after revocation, and clears the
   * race slot on settlement so a caller-rooted promise retains no batch or producer references.
   * Several may be pending at once, one per partition; revocation cancels them all.
   * @param {() => Promise<Buffer>} compress the delivery callbacks' asynchronous compressor, which
   *   reports every failure of the caller's code by rejecting, never by throwing
   * @param {(error: *) => Error} wrapError wraps a compressor failure on the producer side of the race
   * @returns {Promise<Buffer>}
   */
  compress(compress, wrapError) {
    const refused = this.guard()
    if (refused) return Promise.reject(refused)
    return new Promise((resolve, reject) => {
      const slot = {
        resolve,
        reject,
        wrapError,
        clearCancel: () => {
          this.cancelCodecs.delete(cancel)
        },
      }
      const cancel = (error) => settleSlot(slot, 'cancel', error)
      this.cancelCodecs.add(cancel)
      attachSlot(compress(), slot)
    })
  }

  /**
   * The one decision whether this attempt may still be written, taken at every step before the
   * frame leaves: a revoked attempt, or one drained before the producer turned fatal or its
   * transaction armed an error, is refused unwritten (`ProduceAttemptArmed`, which says what to
   * fail with). At transmission a frame above `maxRequestSize` is refused, unwritten; a written
   * attempt ends the size subdivision (`child`) of the batches it carries.
   * @param {number} [frameLength] supplied only at transmission; includes the prefix and header
   * @returns {Error|null} refusal before any write, or null
   */
  guard = (frameLength) => {
    const armed = this.getArmedError()
    if (armed !== null) {
      const refusal = new ProduceAttemptArmed(armed)
      this.revoke(refusal)
      return refusal
    }
    const closed = this.revoked ?? this.generation?.guard()
    if (closed) return closed
    const statusError = connectionStatusError(this.getConnectionStatus())
    if (statusError) return statusError
    if (frameLength === undefined) return null
    const now = performance.now()
    for (const delivery of this.deliveries) {
      if (!delivery.settled && now >= delivery.deadline) this.expire(delivery)
    }
    if (this.revoked || this.deliveries.some((delivery) => delivery.settled)) {
      this.revoke()
      return new ProduceAttemptRefused('A delivery in this Produce attempt has settled')
    }
    if (frameLength > this.maxRequestSize) {
      this.revoke()
      return new ProduceAttemptTooLarge(frameLength, this.maxRequestSize)
    }
    if (this.partitionOrder?.hasBlocker(this.deliveries)) {
      this.revoke()
      return new ProduceAttemptOutOfOrder()
    }
    this.written = true
    this.transport = null
    for (const delivery of this.deliveries) {
      delivery.everWritten = true
      delivery.batch.child = null
      this.partitionOrder?.release(delivery.order)
    }
    return null
  }
}

/**
 * A custom codec factory or compressor failed while one batch of an unwritten request was being
 * encoded. It carries that batch and the caller's own error as `cause`, so the error is never read
 * as a broker answer, whatever its `code`: the batch fails alone with the caller's error, and the
 * other batches of the request go back unwritten, as for any private refusal.
 */
class CodecFailure extends ProduceAttemptRefused {
  /**
   * @param {object} batch the batch whose compression failed
   * @param {Error} cause what the caller's factory or compressor threw or rejected with, or the
   *   refusal of an unreadable Buffer its compressor returned
   */
  constructor(batch, cause) {
    super('A custom compression codec failed', { cause })
    this.batch = batch
  }
}

/**
 * Whether a local codec error carries a library-owned fatal classification recorded at
 * construction, without reading caller-controlled properties or interpreting broker codes.
 * @param {*} error
 * @returns {boolean}
 */
const isFatalCodecError = (error) => localTransactionStateFor(error) === 'FATAL_ERROR'

/**
 * Takes ownership of a compressor's Buffer result. Module-level so that, while the caller's
 * promise is pending, its continuation roots no batch, attempt or producer.
 * @param {Promise<*>} pending the caller's compressor result
 * @returns {Promise<*>} rejects with `KafkaJSInvalidConfigurationError` for an unreadable Buffer
 */
const ownedResult = async (pending) => {
  const result = await pending
  return Buffer.isBuffer(result) ? ownedBuffer(result) : result
}

/**
 * Guards a caller's codec factory for one batch of one attempt. The pinned factory keeps its
 * identity for batching and bounds; only the encoder gets this wrapper, which gives the caller's
 * factory and compressor their original receivers, refuses a revoked attempt, and turns what they
 * throw, or a compressed Buffer that is already detached or out of bounds, into that batch's
 * `CodecFailure` on the producer side of the revocation race.
 * @param {Function} codec the caller's pinned factory
 * @param {number} compression
 * @param {ProduceAttempt} attempt
 * @param {import('./deliveryCallbacks')} callbacks
 * @param {object} batch the batch this factory compresses
 * @returns {Function}
 */
const codecFor = (codec, compression, attempt, callbacks, batch) => {
  const wrapError = (error) => new CodecFailure(batch, error)
  return function guardedFactory() {
    const refused = attempt.guard()
    if (refused) throw refused
    let implementation
    try {
      implementation = callbacks.codec(codec, this)
    } catch (error) {
      throw wrapError(error)
    }
    return {
      compress: (...args) =>
        attempt.compress(() => ownedResult(implementation.compress(...args)), wrapError),
    }
  }
}

/**
 * The per-batch codec factories of one attempt (see `codecFor`), for a send that pinned a codec
 * the caller registered.
 * @param {?Function} codec the send's pinned factory
 * @param {number} compression
 * @param {ProduceAttempt} attempt
 * @param {import('./deliveryCallbacks')} [callbacks]
 * @returns {((batch: object) => Function)|undefined} undefined for no codec or a built-in one,
 *   which the request's own `compressionCodec` serves
 */
const batchCodecs = (codec, compression, attempt, callbacks) =>
  callbacks && codec && BUILT_IN[compression] !== codec
    ? (batch) => codecFor(codec, compression, attempt, callbacks, batch)
    : undefined

/**
 * One `sendPartitioned()` call: it settles once every batch it created has settled, resolving
 * with their `RecordMetadata` by topic, then partition, or rejecting with the first error any of
 * them failed with. The metadata of batches that succeeded is then discarded.
 */
class Send {
  #pending
  #error = null
  #metadata = []
  #onSettled
  #resolve
  #reject

  /**
   * @param {number} count the batches this send owns
   * @param {(send: Send) => void} onSettled called once, when the last batch has settled
   */
  constructor(count, onSettled) {
    this.promise = new Promise((resolve, reject) => {
      this.#resolve = resolve
      this.#reject = reject
    })
    this.#pending = count
    this.#onSettled = onSettled
    /** @type {Delivery[]} */
    this.deliveries = []
  }

  /**
   * One batch more, cut from one of its own.
   * @param {Delivery} delivery
   * @returns {void}
   */
  add(delivery) {
    this.#pending += 1
    this.deliveries.push(delivery)
  }

  /**
   * One batch delivered.
   * @param {object} metadata
   * @returns {void}
   */
  delivered(metadata) {
    this.#metadata.push(metadata)
    this.#settleOne()
  }

  /**
   * One batch failed.
   * @param {Error} error
   * @returns {void}
   */
  failed(error) {
    this.#error = this.#error || error
    this.#settleOne()
  }

  /** @returns {void} */
  #settleOne() {
    this.#pending -= 1
    if (this.#pending > 0) {
      return
    }

    this.#onSettled(this)
    if (this.#error !== null) {
      this.#reject(this.#error)
    } else {
      this.#resolve(this.#metadata.sort(byTopicThenPartition))
    }
  }
}

/** A delivery's failure record before anything failed. */
const NO_FAILURE = Object.freeze({ error: undefined, occurrence: null })

/**
 * The drain loop's own settler of one batch, and what the loop knows about it: whether it is
 * settled or on the wire, its deadline, its last failure and its last backoff. A batch is resolved
 * only by its request's answer and then retires (see the accumulator's `retire`); one rejected while
 * no request carries it retires at once, and one rejected on the wire when its request's answer or
 * failure arrives.
 */
class Delivery {
  /** @type {Readonly<{ error: Error|undefined, occurrence: object|null }>} */
  #failure = NO_FAILURE

  /**
   * @param {Send} send
   * @param {number} deadline when the batch's delivery timeout runs out; Infinity without one
   * @param {(delivery: Delivery) => void} detachDeadline removes this delivery's deadline ownership
   * @param {(entry: object|null) => void} releaseOrder releases this delivery's partition-order
   *   slot on terminal settlement
   */
  constructor(send, deadline, detachDeadline, releaseOrder) {
    this.send = send
    this.deadline = deadline
    this.detachDeadline = detachDeadline
    this.releaseOrder = releaseOrder
    this.order = null
    this.expiryPrevious = null
    this.expiryNext = null
    this.expiryLinked = false
    /** @type {import('./state/partitionSequencer').PartitionBatch} */
    this.batch = null
    this.settled = false
    this.dispatched = false
    this.everWritten = false
    this.expired = false
    this.currentAttempt = null
    /** @type {number|undefined} the last backoff, in ms */
    this.retryTime = undefined
    this.routingFailures = 0
    /**
     * @type {number|undefined} while this attempt waits for the leader of its partition:
     *   `MetadataRequests#ended` when its lookup failed
     */
    this.leaderAfter = undefined
  }

  /** @returns {Error|undefined} the error of the last failure, the cause of a delivery timeout */
  get lastError() {
    return this.#failure.error
  }

  /** @returns {Readonly<{ error: Error|undefined, occurrence: object|null }>} the last failure */
  get failure() {
    return this.#failure
  }

  /**
   * Replaces the last failure: its error and the answer occurrence it came with, together, so a
   * later failure never leaves an earlier answer's occurrence behind.
   * @param {Error|undefined} error
   * @param {{ error: Error, token: object }|null} [occurrence=null] only for a matched answer
   * @returns {void}
   */
  recordFailure(error, occurrence = null) {
    this.#failure = Object.freeze({ error, occurrence })
  }

  /**
   * Drops the drain copy's payload and retires its accumulator owner once the attempt ends.
   * @returns {void}
   */
  retire() {
    this.batch.messages = null
    this.batch.retire?.()
  }

  /**
   * Settles the batch for its send, once; a later call does nothing. The batch's other callers are
   * dropped when its deadline settles it, but this delivery stays in `batch.settlers`, so a loop
   * over them - `abortQueued` when a transaction arms - can reach it again.
   * @param {object} metadata
   * @returns {void}
   */
  resolve(metadata) {
    if (this.settled) return
    this.settled = true
    this.detachDeadline(this)
    this.releaseOrder(this.order)
    this.retire()
    this.send.delivered(metadata)
  }

  /**
   * Settles the batch for its send, once; a later call does nothing (see `resolve`). A repeat
   * would count the batch twice against its send and release a live delivery's deadline.
   * @param {Error} error
   * @returns {void}
   */
  reject(error) {
    if (this.settled) return
    this.settled = true
    this.detachDeadline(this)
    this.releaseOrder(this.order)
    if (!this.dispatched) {
      if (this.expired) this.batch.retire?.()
      else this.retire()
    }
    this.send.failed(error)
  }
}

/**
 * The loop's settler of a batch: the last one `sendPartitioned()` adds.
 * @param {import('./state/partitionSequencer').PartitionBatch} batch
 * @returns {Delivery}
 */
const deliveryOf = (batch) => batch.settlers[batch.settlers.length - 1]

/**
 * The most Produce requests the loop keeps outstanding to one broker - Java's
 * `max.in.flight.requests.per.connection` for an idempotent producer. Each request carries at most
 * one batch per partition, and the manager holds a partition's next batch until fewer than
 * `maxInFlightPerPartition` (1 by default) are unanswered.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java
 */
const MAX_REQUESTS_PER_BROKER = 5

/** @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java */
const OUT_OF_ORDER_SEQUENCE_NUMBER = 45

const RESOLVED = Promise.resolve()
const ignore = () => {}

/**
 * The idempotent send path: per-partition batches queued in the producer's `ProducerStateManager`
 * and drained to their leaders, a Produce request per broker and options triple, until every send
 * has settled.
 *
 * One loop serves every send of an eosManager. A pass drains each broker until the manager has
 * nothing left for it, or until the broker holds `MAX_REQUESTS_PER_BROKER` requests of this loop
 * without an answer - Java's `client.ready(node)` - so the batches of different partitions go out
 * pipelined while the rest wait in their partition's queue, unnumbered. Within one partition the
 * manager by default drains a new batch only once the one before it was answered, so no batch can
 * reach the broker ahead of an earlier one of its partition, whatever happens to a request on its
 * way. With `maxInFlightPerPartition` above 1 several are on their way at once: the write guard
 * refuses one whose earlier batch was not written yet, so when a batch never written loses its
 * sequence, none numbered after it was written either, and they are all taken back (`#withdraw`).
 * Requests reach each broker in the order they were drained. Each response settles its batches:
 * a success completes the batch, a failure goes to the manager, whose verdict re-queues the batch
 * with the retrier's backoff or rejects it. Between passes the loop sleeps until a response, a new
 * send, a manager event, or the earliest backoff or deadline of a partition's first queued batch.
 *
 * Each batch keeps its partition, records and sequence across re-sends; the partitioner never runs
 * again, and a failure fails only its own partition's batch. `retry.retries` bounds the re-sends
 * of one batch, and `deliveryTimeout` (or `retry.maxTotalTime`) the time from `send()` to the
 * batch's last answer.
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java
 */
class DrainLoop {
  #logger
  #cluster
  #eosManager
  #retries
  #backoff
  #deadlineMs
  #compressionLevels
  #getConnectionStatus
  #getFatalError
  #budget
  #generation
  #callbacks
  #partitionOrder
  /** @type {Set<Send>} */
  #sends = new Set()
  /** @type {Map<string, Map<number, Fifo<Delivery>>>} every partition's live batches, by enqueue order */
  #queues = new Map()
  /** @type {Map<string, number>} Produce requests sent to a broker and not yet answered */
  #outstanding = new Map()
  /** @type {Map<string, Promise<void>>} per broker with a hand-off not yet settled; an entry leaves when its last hand-off settles */
  #handoffs = new Map()
  #nextId = 0
  #running = false
  #dirty = false
  #refresh = false
  #metadata
  /** @type {Set<'leader'|'renew'>} the metadata requests a pass follows */
  #awaiting = new Set()
  #wakeAt = Infinity
  #wake = null
  #timer = null
  #watched = null
  #expiry
  #expiryHead = null
  #expiryTail = null
  /** @type {{ batch: object, error: Error, transmitted: boolean }[]} settled, state not yet applied */
  #expired = []

  /**
   * @param {object} options
   * @param {import("../../types").Logger} options.logger
   * @param {import("../../types").Cluster} options.cluster
   * @param {object} options.eosManager the facade whose `stateManager` the loop drains
   * @param {import("../../types").RetryOptions} options.retry the producer's merged retry options
   * @param {number} [options.deliveryTimeout] ms from `send()` to a batch's last answer
   * @param {{ gzip?: number, zstd?: number }} [options.compressionLevels] per-codec levels
   * @param {() => string} options.getConnectionStatus
   * @param {() => (Error|null)} options.getFatalError the producer's authority over whether it is
   *   fatal, whichever identity turned it so: a request drained for any identity is refused its
   *   write while it answers with an error
   * @param {RequestBudget} options.budget the request-size plan of each request it drains, and
   *   the `maxRequestSize` its frames are refused above
   * @param {import('./generation')} [options.generation] this loop's captured lifecycle
   * @param {import('./deliveryCallbacks')} [options.callbacks]
   * @param {PartitionOrder} options.partitionOrder shared per-partition unwritten order gate
   * @param {MetadataRequests} options.metadata the lifecycle's metadata requests
   */
  constructor({
    logger,
    cluster,
    eosManager,
    metadata,
    retry,
    deliveryTimeout,
    compressionLevels,
    getConnectionStatus,
    getFatalError,
    budget,
    generation,
    callbacks,
    partitionOrder,
  }) {
    this.#logger = logger
    this.#cluster = cluster
    this.#eosManager = eosManager
    this.#retries = retry.retries ?? createRetry.defaults.retries
    this.#backoff = createRetry.backoff(retry)
    this.#compressionLevels = compressionLevels
    this.#deadlineMs = deliveryTimeout ?? retry.maxTotalTime
    this.#getConnectionStatus = getConnectionStatus
    this.#getFatalError = getFatalError
    this.#budget = budget
    this.#generation = generation
    this.#callbacks = callbacks
    this.#partitionOrder = partitionOrder
    this.#metadata = metadata
    this.#expiry = new ExpiryTimer(this.#expireDue)
  }

  /**
   * Settles every retained child before applying any forced-close consequence.
   * Outstanding requests keep their ownership until their terminal callbacks.
   * @param {Error} [surfaced] what the callers reject with instead of the close error, which the
   *   state consequences still see
   * @returns {void}
   */
  forceClose(surfaced) {
    for (const partitions of this.#queues.values()) {
      for (const queue of partitions.values()) {
        for (const delivery of queue) {
          this.#expire(
            delivery,
            new KafkaJSProducerClosedError('The producer was closed', {
              outcome: delivery.everWritten ? 'unknown' : 'unsent',
            }),
            surfaced
          )
        }
      }
    }
    this.#settleDue(-Infinity)
    this.#kick()
  }

  /**
   * Revokes the dispatched requests not yet written when their transaction aborts, waking a custom
   * codec still compressing one, and settles their batches at once, as the abort settles its
   * queued ones (`abortQueued`): their callers reject with `error` and the transaction is not
   * armed, since the abort owns their outcome. The abort never waits for such a codec. A batch no
   * attempt wrote gives its sequences back; one an earlier attempt wrote has spent them. The
   * revoked attempt's own failure, when its encoder returns, only retires the batch and releases
   * its debit.
   * @param {Error} error
   * @returns {import('./state/partitionSequencer').PartitionBatch[]} the settled batches whose
   *   sequences an earlier attempt spent
   */
  abortUnwritten(error) {
    const { sequencer } = this.#eosManager.stateManager
    const spent = []
    for (const send of [...this.#sends]) {
      for (const delivery of [...send.deliveries]) {
        const attempt = delivery.currentAttempt
        if (!delivery.dispatched || delivery.settled || !attempt || attempt.written) continue
        attempt.revoke(
          new ProduceAttemptRefused(
            'The transaction was aborted before the Produce attempt was written'
          )
        )
        if (delivery.everWritten) {
          sequencer.fail(delivery.batch)
          spent.push(delivery.batch)
        } else {
          sequencer.rebase(delivery.batch)
        }
        rejectBatch(delivery.batch, error)
      }
    }
    return spent
  }

  /**
   * Queues one batch per entry and settles once all of them have. Every entry's `settlers` are
   * settled with its batch: resolved with the batch's `RecordMetadata`, or rejected with its error.
   * A transactional producer registers each partition with the transaction here, before anything
   * is drained.
   * @param {{ acks: number, timeout: number, compression: number, codec?: ?Function,
   *   batches: { topic: string, partition: number, messages: object[], settlers?: object[],
   *   createdAt?: number }[], transfer?: { register: () => boolean } }} request `codec` is the
   *   send's pinned codec factory, which every batch carries and every request built from it uses;
   *   `transfer` claims synchronous ownership of the outbox entry at registration
   * @returns {Promise<object[]>}
   */
  send({ acks, timeout, compression, codec, batches, transfer }) {
    const manager = this.#eosManager.stateManager
    const send = new Send(batches.length, this.#settled)
    if (transfer && !transfer.register()) {
      return RESOLVED
    }
    const now = performance.now()
    const queued = batches.map(
      ({
        topic,
        partition,
        messages,
        settlers = [],
        createdAt = now,
        heldBytes,
        debt,
        retire,
        ownership,
        wire = recordsBytes(messages),
      }) => {
        const queue = this.#queueOf(topic, Number(partition))
        const delivery = new Delivery(
          send,
          new Deadline(createdAt, this.#deadlineMs).dueAt,
          this.#detachDeadline,
          this.#releaseOrder
        )
        delivery.batch = {
          id: this.#nextId++,
          topic,
          partition: Number(partition),
          messages,
          recordCount: messages.length,
          acks,
          timeout,
          compression,
          codec,
          firstSequence: null,
          producerId: null,
          producerEpoch: null,
          attempt: 0,
          resent: false,
          settlers: [...settlers, delivery],
          backoffUntil: 0,
          createdAt,
          heldBytes,
          debt,
          retire,
          ownership,
          wire,
          child: null,
          sequenceReset: false,
        }
        delivery.order = this.#partitionOrder.enqueue(delivery)
        send.deliveries.push(delivery)
        queue.push(delivery)
        return delivery.batch
      }
    )

    this.#sends.add(send)
    manager.enqueue(queued)
    if (this.#eosManager.isTransactional()) {
      this.#register(manager, queued)
    }
    for (const delivery of send.deliveries) {
      if (delivery.settled) continue
      if (now >= delivery.deadline) this.#expire(delivery)
      else this.#attachDeadline(delivery)
    }
    this.#expireDue(now)
    return send.promise
  }

  /**
   * A partition's live batches, by enqueue order - which is the order its queue drains in.
   * @param {string} topic
   * @param {number} partition
   * @returns {Fifo<Delivery>}
   */
  #queueOf(topic, partition) {
    let partitions = this.#queues.get(topic)
    if (partitions === undefined) {
      partitions = new Map()
      this.#queues.set(topic, partitions)
    }

    let queue = partitions.get(partition)
    if (queue === undefined) {
      queue = new Fifo()
      partitions.set(partition, queue)
    }
    return queue
  }

  /**
   * Registers each partition with the transaction; under transaction version 1 the loop wakes
   * when the AddPartitionsToTxn carrying it settles. Nothing is registered once an error state is
   * armed: the enqueue that follows rejects the batches at once.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
   * @returns {void}
   */
  #register(manager, batches) {
    if (isArmed(manager.state())) {
      return
    }

    let watched = null
    for (const { topic, partition } of batches) {
      const added = manager.addPartitionToTransaction(topic, partition)
      if (added !== null && added !== watched) {
        watched = added
        added.then(this.#kick, this.#kick)
      }
    }
  }

  /** Releases a delivery's partition-order slot on settlement. */
  #releaseOrder = (entry) => this.#partitionOrder.release(entry)

  /** Forgets a send once its last batch has settled; the last one lets the loop end. */
  #settled = (send) => {
    this.#sends.delete(send)
    if (this.#sends.size === 0) {
      this.#expiry.clear()
      this.#queues.clear()
      this.#kick()
    }
  }

  /** Runs a pass soon: now if the loop is asleep, after the current one if it is running. */
  #kick = () => {
    this.#dirty = true
    if (this.#timer !== null) {
      clearTimeout(this.#timer)
      this.#timer = null
    }
    if (this.#wake !== null) {
      const wake = this.#wake
      this.#wake = null
      wake()
    }
    if (!this.#running) {
      this.#running = true
      Promise.resolve().then(this.#run)
    }
  }

  /**
   * Passes until no send is left, sleeping between passes. A pass that throws fails every live
   * send with its error, and the next send starts the loop again.
   * @returns {Promise<void>}
   */
  #run = async () => {
    try {
      while (this.#sends.size > 0) {
        if (!this.#dirty) {
          await this.#sleep()
        }
        this.#dirty = false
        await this.#pass()
      }
    } catch (error) {
      this.#fault(error)
    } finally {
      this.#running = false
    }
  }

  /**
   * Fails every live send with `error`, after a fault the loop's own code raised: a batch still
   * queued leaves its queue as `#abandon` describes; a batch on the wire is settled now and its
   * answer, when it comes, only updates the sequencer. A transactional producer is then unusable:
   * the fault came from the loop's own code - an error that is not this client's own is armed as
   * an invariant violation - and a batch it settled may still be on the wire.
   * @param {Error} error
   * @returns {void}
   */
  #fault = (error) => {
    this.#logger.error(`The idempotent send loop failed: ${error.message}`, { stack: error.stack })
    const manager = this.#eosManager.stateManager
    for (const send of [...this.#sends]) {
      for (const delivery of send.deliveries) {
        if (delivery.settled) {
          continue
        }
        if (delivery.dispatched) {
          rejectBatch(delivery.batch, error)
        } else {
          this.#abandon(manager, delivery, error)
        }
      }
    }
    this.#inTransaction(
      manager,
      error instanceof KafkaJSError ? error : new KafkaJSInvariantViolation(error)
    )
  }

  /**
   * Waits for a kick, or for the earliest backoff or deadline of a queued batch. A wake further
   * away than a timer can hold arrives early, and the next pass sleeps toward it again.
   * @returns {Promise<void>}
   */
  #sleep() {
    if (this.#wakeAt !== Infinity) {
      this.#timer = setTimeout(
        this.#kick,
        Math.min(MAX_DELAY, Math.max(0, this.#wakeAt - performance.now()))
      )
    }
    return new Promise((resolve) => {
      this.#wake = resolve
    })
  }

  /**
   * One pass. While the producer is not connected it rejects every queued batch with the error
   * `send()` raises for that status and does nothing else - checked again after the metadata
   * refresh it awaits, so a `disconnect()` begun meanwhile neither reconnects
   * the cluster nor sends anything new. Otherwise it settles the queued batches
   * whose deadline passed, then drains every broker that leads a partition whose first queued
   * batch is out of its backoff and needs no newer metadata (`#awaitsMetadata`), a request per
   * drain, until the manager has nothing left for it or
   * the broker holds `MAX_REQUESTS_PER_BROKER` requests. Arming an error state rejects the queued
   * batches itself, and the manager drains nothing while one is armed. When no producer id is
   * held after the drains - none yet, or a sequence reclaim gave it up at the epoch ceiling - it
   * starts acquiring one and passes again once that settles.
   * @returns {Promise<void>}
   */
  async #pass() {
    const manager = this.#eosManager.stateManager
    if (this.#generation?.closed) return
    this.#wakeAt = Infinity
    if (this.#abandonIfNotConnected(manager)) {
      return
    }

    if (this.#refresh) {
      this.#refresh = false
      await this.#metadata.request()
    }
    if (this.#abandonIfNotConnected(manager)) {
      return
    }

    const now = performance.now()
    this.#settleDue(now)
    /** @type {Map<string, Map<number, Delivery>>} the first queued batch of each ready partition */
    const ready = new Map()
    for (const [topic, partitions] of this.#queues) {
      this.#cluster.touchTargetTopic?.(topic)
      for (const [partition, queue] of partitions) {
        const head = this.#headOf(queue)
        if (queue.size === 0) {
          partitions.delete(partition)
          continue
        }
        if (head === undefined) {
          continue
        }

        this.#wakeAt = Math.min(this.#wakeAt, head.deadline)
        if (head.batch.backoffUntil > now) {
          this.#wakeAt = Math.min(this.#wakeAt, head.batch.backoffUntil)
          continue
        }
        if (head.leaderAfter !== undefined && this.#metadata.ended <= head.leaderAfter) {
          this.#passAfter('leader', head.leaderAfter)
          continue
        }
        if (this.#awaitsMetadata(head)) {
          this.#passAfter('renew')
          continue
        }
        if (!ready.has(topic)) {
          ready.set(topic, new Map())
        }
        ready.get(topic).set(partition, head)
      }
      if (partitions.size === 0) {
        this.#queues.delete(topic)
      }
    }

    const leaders = this.#leadersOf(manager, ready, now)
    const nodes = new Set()
    for (const topic of keys(leaders)) {
      for (const nodeId of keys(leaders[topic])) {
        nodes.add(nodeId)
      }
    }

    for (const nodeId of nodes) {
      const broker = { nodeId }
      while ((this.#outstanding.get(nodeId) ?? 0) < MAX_REQUESTS_PER_BROKER) {
        const drained = manager.drain(broker, leaders, this.#budget)
        if (drained.length === 0) {
          break
        }
        this.#dispatch(nodeId, drained)
      }
    }

    if (!manager.isInitialized()) {
      this.#watch(manager.ensureProducerId())
    }
  }

  /**
   * A partition's first queued batch: the batches it has settled are dropped from the front of its
   * queue, and the first one neither settled nor on the wire is returned. Expiry has already run.
   * @param {Fifo<Delivery>} queue
   * @returns {Delivery|undefined} undefined when every batch left is on the wire
   */
  #headOf(queue) {
    while (queue.size > 0 && queue.peek().settled) queue.shift()
    for (const delivery of queue) {
      if (!delivery.settled && !delivery.dispatched) return delivery
    }
    return undefined
  }

  /**
   * Whether a batch out of its backoff must wait for newer metadata before it is sent again. The
   * refresh its failure asked for ran before the backoff, and an election takes seconds: with
   * that answer the attempt would go to the broker that just failed, and could be the last one.
   * @param {Delivery} head
   * @returns {boolean}
   */
  #awaitsMetadata({ batch: { backoffUntil }, lastError }) {
    if (backoffUntil === 0 || lastError === undefined || !refreshesMetadata(lastError)) return false
    // A partition without a leader looks it up first.
    if (lacksLeader(lastError)) return false
    return this.#metadata.age() > performance.now() - backoffUntil + RETRY_METADATA_AGE
  }

  /**
   * Passes again once a metadata request has ended. The passes meanwhile go on for the other
   * partitions, and the pass after it asks for the batches that need another one. The two kinds
   * wait apart: a retry never waits for the pace of missing leaders.
   * @param {'leader'|'renew'} kind the `MetadataRequests` method
   * @param {number} [after] see `MetadataRequests#leader`
   * @returns {void}
   */
  #passAfter(kind, after) {
    if (this.#awaiting.has(kind)) return
    this.#awaiting.add(kind)
    this.#metadata[kind](after).then(() => {
      this.#awaiting.delete(kind)
      this.#kick()
    })
  }

  /**
   * Links a finite deadline into the owner's sorted delivery list; arrivals normally append.
   * @param {Delivery} delivery
   * @returns {void}
   */
  #attachDeadline(delivery) {
    if (delivery.deadline === Infinity) return
    let previous = this.#expiryTail
    while (previous && previous.deadline > delivery.deadline) previous = previous.expiryPrevious
    delivery.expiryPrevious = previous
    delivery.expiryNext = previous ? previous.expiryNext : this.#expiryHead
    if (delivery.expiryNext) delivery.expiryNext.expiryPrevious = delivery
    else this.#expiryTail = delivery
    if (previous) previous.expiryNext = delivery
    else this.#expiryHead = delivery
    delivery.expiryLinked = true
    this.#expiry.arm(this.#expiryHead.deadline)
  }

  /** Unlinks settlement in constant time and re-arms only when the head changes. @param {Delivery} delivery @returns {void} */
  #detachDeadline = (delivery) => {
    if (!delivery.expiryLinked) return
    const wasHead = this.#expiryHead === delivery
    if (delivery.expiryPrevious) delivery.expiryPrevious.expiryNext = delivery.expiryNext
    else this.#expiryHead = delivery.expiryNext
    if (delivery.expiryNext) delivery.expiryNext.expiryPrevious = delivery.expiryPrevious
    else this.#expiryTail = delivery.expiryPrevious
    delivery.expiryPrevious = delivery.expiryNext = null
    delivery.expiryLinked = false
    if (wasHead) {
      this.#expiry.clear()
      this.#expiry.arm(this.#expiryHead?.deadline ?? Infinity)
    }
  }

  /**
   * Settles all due deliveries even while the drain pass awaits work, and runs a pass. The owner
   * timer's callback, and the entry a send and the write-boundary guard take.
   * @param {number} now monotonic milliseconds
   * @returns {number} the next deadline, or Infinity
   */
  #expireDue = (now) => {
    this.#settleDue(now)
    this.#kick()
    return this.#expiryHead?.deadline ?? Infinity
  }

  /**
   * Settles every due delivery with its own `KafkaJSDeliveryTimeout`, then applies the state
   * consequences of all of them: the one path every synchronous expiry takes. Arming a transaction
   * rejects the other queued batches, so no consequence may run while a due delivery still waits
   * for its own timeout.
   * @param {number} now monotonic milliseconds
   * @returns {void}
   */
  #settleDue(now) {
    while (this.#expiryHead && now >= this.#expiryHead.deadline) this.#expire(this.#expiryHead)
    const manager = this.#eosManager.stateManager
    for (const { batch, error, transmitted } of this.#expired.splice(0)) {
      if (!transmitted) this.#withdraw(manager, manager.sequencer.restoreUnsentAfter(batch))
      manager.fail(batch, error, { transmitted })
      const delivery = deliveryOf(batch)
      if (!delivery.dispatched) delivery.retire()
    }
    this.#revokeArmed()
  }

  /**
   * Rejects every queued batch with `error`, the producer's connection status, as `#abandon`
   * describes. A transactional producer that dropped a batch so is then abort-only: the armed
   * error is a `KafkaJSTransactionAbortableError` with `error` as its cause, never `error` itself,
   * whose category could make the producer unusable for a mere `disconnect()`.
   * @param {import('./state')} manager
   * @param {Error} error
   * @returns {void}
   */
  #abandonQueued(manager, error) {
    let dropped = false
    for (const partitions of this.#queues.values()) {
      for (const queue of partitions.values()) {
        for (const delivery of queue) {
          if (!delivery.settled && !delivery.dispatched) {
            this.#abandon(manager, delivery, error)
            dropped = true
          }
        }
      }
    }

    if (dropped && this.#eosManager.isTransactional()) {
      manager.arm(
        new KafkaJSTransactionAbortableError(
          `A batch of the transaction was dropped (${error.message}); call abort() on it before starting another`,
          { cause: error }
        )
      )
      this.#revokeArmed()
    }
  }

  /**
   * The leader of every ready partition, from the cluster's metadata; see `#unrouted` for a
   * partition without one.
   * @param {import('./state')} manager
   * @param {Map<string, Map<number, Delivery>>} ready
   * @param {number} now
   * @returns {import('./state/partitionSequencer').LeaderMap} keyed by topic, without a
   *   prototype: a topic may be named `toString` or `__proto__`
   */
  #leadersOf(manager, ready, now) {
    const leaders = Object.create(null)
    for (const [topic, heads] of ready) {
      const { leaders: routed, failed } = leadersOfPartitions(this.#cluster, topic, [
        ...heads.keys(),
      ])
      for (const { partition, error } of failed) {
        this.#logger.debug(`No leader for ${topic} partition ${partition}: ${error.message}`)
      }

      leaders[topic] = routed
      const found = new Set()
      for (const nodeId of keys(routed)) {
        routed[nodeId].forEach((id) => found.add(Number(id)))
      }
      for (const [partition, head] of heads) {
        if (found.has(partition)) head.leaderAfter = undefined
        else this.#unrouted(manager, this.#queues.get(topic).get(partition), head, now)
      }
    }

    return leaders
  }

  /**
   * A ready partition with no leader. Its first batch waits for the next shared metadata request
   * and looks again; that wait is part of the attempt. When the newer metadata has no leader
   * either, the attempt has failed: the batch waits a backoff, and once it has done so
   * `retry.retries` times, every batch the partition has queued is rejected.
   * @param {import('./state')} manager
   * @param {Fifo<Delivery>} queue the partition's live batches
   * @param {Delivery} head its first queued batch
   * @param {number} now
   * @returns {void}
   */
  #unrouted(manager, queue, head, now) {
    const { batch } = head
    const error = new KafkaJSMetadataNotLoaded(
      `No leader for ${batch.topic} partition ${batch.partition}`
    )
    if (head.leaderAfter === undefined) {
      head.recordFailure(error)
      head.leaderAfter = this.#metadata.ended
      this.#passAfter('leader', head.leaderAfter)
      return
    }

    head.leaderAfter = undefined
    if (head.routingFailures >= this.#retries) {
      const exhausted = this.#inTransaction(
        manager,
        new KafkaJSNumberOfRetriesExceeded(error, {
          retryCount: head.routingFailures,
          retryTime: head.retryTime,
        })
      )
      for (const delivery of queue) {
        if (!delivery.settled && !delivery.dispatched) {
          this.#abandon(manager, delivery, exhausted)
        }
      }
      return
    }

    head.routingFailures += 1
    head.recordFailure(error)
    batch.backoffUntil = now + this.#nextRetryTime(head)
    this.#wakeAt = Math.min(this.#wakeAt, batch.backoffUntil)
  }

  /**
   * The armed error forbidding any unwritten attempt of this loop from writing: either the
   * producer's fatal error (across every identity) or this loop's own armed state (`FATAL_ERROR`
   * or a transaction's `ABORTABLE_ERROR`).
   * @returns {Error|null}
   */
  #getArmedError = () => this.#getFatalError() ?? this.#eosManager.stateManager.armedError()

  /**
   * Revokes every unwritten attempt still tracked by this loop once the producer or its
   * transaction is armed, so an attempt awaiting a custom codec or queued at a broker wakes and
   * retires with the armed error without writing.
   * @returns {void}
   */
  revokeArmed() {
    this.#revokeArmed()
  }

  /**
   * Revokes every unwritten attempt still tracked by this loop once the producer or its
   * transaction is armed, so an attempt awaiting a custom codec or queued at a broker wakes and
   * retires with the armed error without writing.
   * @returns {void}
   */
  #revokeArmed() {
    const armed = this.#getArmedError()
    if (armed === null) return
    const refusal = new ProduceAttemptArmed(armed)
    for (const partitions of this.#queues.values()) {
      for (const queue of partitions.values()) {
        for (const delivery of queue) {
          delivery.currentAttempt?.revoke(refusal)
        }
      }
    }
  }

  /**
   * Hands one drained set of batches to its broker - after the requests drained before it, so the
   * broker receives them in drain order - and settles them on the answer. Each batch's records are
   * taken over first; a batch whose records cannot be read any more fails alone, before it is
   * written (`#refuseUnwritten`). If that failure armed the producer or its transaction, every
   * remaining drained batch is also retired unwritten with the armed error; otherwise the request
   * carries the remaining batches.
   * @param {string} nodeId
   * @param {import('./state/partitionSequencer').PartitionBatch[]} drained
   * @returns {void}
   */
  #dispatch(nodeId, drained) {
    const manager = this.#eosManager.stateManager
    const owned = ownedRecords(drained, (batch, error) =>
      this.#refuseUnwritten(manager, batch, error)
    )
    const batches = [...owned.keys()]
    if (batches.length === 0) return
    const armed = this.#getArmedError()
    if (armed !== null) {
      for (const batch of batches) {
        this.#refuseUnwritten(manager, batch, armed)
      }
      return
    }
    const attempt = new ProduceAttempt(
      batches.map(deliveryOf),
      this.#getConnectionStatus,
      () => this.#expireDue(performance.now()),
      this.#budget.maxRequestSize,
      this.#generation,
      this.#getArmedError,
      this.#partitionOrder
    )
    for (const batch of batches) {
      deliveryOf(batch).dispatched = true
    }
    this.#outstanding.set(nodeId, (this.#outstanding.get(nodeId) ?? 0) + 1)

    const handed = (this.#handoffs.get(nodeId) ?? RESOLVED).then(() =>
      this.#handOff(nodeId, batches, attempt, owned)
    )
    const tail = handed.then(ignore, ignore)
    this.#handoffs.set(nodeId, tail)
    tail.then(() => {
      if (this.#handoffs.get(nodeId) === tail) this.#handoffs.delete(nodeId)
    })
    let written = null
    handed
      .then(({ answer, request }) => {
        written = request
        return answer
      })
      .then(
        (results) => {
          attempt.end()
          this.#answered(nodeId, batches, results, written)
        },
        (error) => {
          attempt.end()
          const own = batches.filter((batch) => !attempt.withdrawn.has(batch))
          this.#rejected(nodeId, own, error)
        }
      )
      .catch(this.#fault)
  }

  /**
   * Starts one Produce request, under the producer id and epoch the batches were numbered with and
   * the options triple they share.
   * @param {string} nodeId
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
   * @param {ProduceAttempt} attempt fixed request membership and transmission right
   * @param {Map<object, import('../protocol/recordBatch/entries').RecordEntries>} owned the
   *   batches' records, taken over
   * @returns {Promise<{ answer: Promise<import('../protocol/requests/produce/partitionResults').PartitionResult[]|undefined>, request: HintedRequest }>}
   *   once the request is handed to the broker; `answer` settles with its answer, and is wrapped so
   *   that waiting for the hand-off does not wait for the answer; `request` is what the answer's
   *   leader hints are judged against
   */
  async #handOff(nodeId, batches, attempt, owned) {
    const refusal = attempt.guard()
    if (refusal) throw refusal
    let broker
    try {
      broker = await this.#cluster.findBroker({
        nodeId,
        ...(this.#generation ? { fence: this.#generation } : {}),
      })
    } catch (error) {
      throw loadFailure(error)
    }
    const refused = attempt.guard()
    if (refused) throw refused
    const [{ acks, timeout, compression, codec, producerId, producerEpoch }] = batches
    const topicData = topicDataOf(
      batches,
      owned,
      batchCodecs(codec, compression, attempt, this.#callbacks)
    )
    // `#dispatch` holds the map until the answer: the request alone keeps the entries.
    owned.clear()
    const transactional = this.#eosManager.isTransactional()
    const request = hintedRequestOf(this.#cluster, topicData)

    attempt.bindTransport(broker)
    const answer = broker.produce({
      transactionalId: transactional ? this.#eosManager.getTransactionalId() : undefined,
      producerId,
      producerEpoch,
      acks,
      timeout,
      compression,
      compressionCodec: codec,
      compressionLevel:
        compression === Compression.GZIP
          ? this.#compressionLevels?.gzip
          : compression === Compression.ZSTD
            ? this.#compressionLevels?.zstd
            : undefined,
      topicData,
      topicIds: transactional ? undefined : knownTopicIds(request.topicIds),
      transactionVersion: this.#eosManager.stateManager.transactionVersion(),
      perPartitionResults: true,
      guard: attempt.guard,
      [OWNER]: attempt.owner,
      [ON_WRITE]: () => {
        request.write = this.#cluster.hintWrite()
      },
    })
    return { answer, request }
  }

  /**
   * A broker's request settled: one fewer outstanding, and the loop drains again.
   * @param {string} nodeId
   * @returns {void}
   */
  #answeredBy(nodeId) {
    const outstanding = this.#outstanding.get(nodeId) - 1
    if (outstanding === 0) {
      this.#outstanding.delete(nodeId)
    } else {
      this.#outstanding.set(nodeId, outstanding)
    }
    this.#kick()
  }

  /**
   * Settles each batch of a request from its partition's result. A partition the response does
   * not carry - or carries under a topic id the request did not ask for - failed retriably. At the
   * first failing result every partition error of the response is recorded (`seeAnswers`), before
   * any failing batch settles, so an error object the response reuses is never projected. The
   * response's leader hints are published first, together, so a batch sent again routes by them.
   * @param {string} nodeId
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
   * @param {import('../protocol/requests/produce/partitionResults').PartitionResult[]} answer
   *   anything else - an `acks: 0` request has no answer - carries no partition
   * @param {HintedRequest} request what the response's leader hints are judged against
   * @returns {void}
   */
  #answered(nodeId, batches, answer, request) {
    this.#answeredBy(nodeId)
    if (this.#generation?.closed) {
      for (const batch of batches) {
        const delivery = deliveryOf(batch)
        delivery.dispatched = false
        delivery.retire()
      }
      return
    }
    const manager = this.#eosManager.stateManager
    const results = Array.isArray(answer) ? answer : []
    publishAnswerHints(this.#cluster, results, request, this.#generation, this.#logger)
    const resultFor = resultLookup(results)
    for (const batch of batches) {
      deliveryOf(batch).dispatched = false
    }

    let seen = false
    batches.forEach((batch, index) => {
      const result = resultFor(index, batch)
      if (deliveryOf(batch).settled) {
        if (result?.error === null) manager.complete(batch, result)
        else if (result?.error?.code === 46) manager.complete(batch, { duplicate: true })
        if (result?.error) this.#sideChannels(result.error)
        if (!deliveryOf(batch).expired) manager.sequencer.fail(batch)
        deliveryOf(batch).retire()
        return
      }
      if (result === undefined) {
        this.#failed(
          manager,
          batch,
          new KafkaJSError(`No result for ${batch.topic} partition ${batch.partition}`)
        )
      } else if (result.error === null) {
        manager.complete(batch, result)
        resolveBatch(batch, metadataOf(result))
      } else {
        seen ||= seeAnswers(results)
        const occurrence = occurrenceOf(result.error, batch, this.#logger)
        this.#sideChannels(result.error)
        this.#failed(manager, batch, result.error, result, occurrence)
      }
    })
  }

  /**
   * Settles each batch of a request that failed as a whole. A request refused unwritten because the
   * producer turned fatal fails its batches with the armed error at once (`#refuseUnwritten`):
   * nothing is requeued, so no routing, backoff or deadline stands between them and that error. A
   * `CodecFailure` fails only its own batch, with the caller's error; the request's other batches
   * go back unwritten, as for any private refusal, and are sent again in their order.
   * @param {string} nodeId
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches the request's batches
   *   but those withdrawn from it meanwhile (`#withdraw`)
   * @param {Error} error
   * @returns {void}
   */
  #rejected(nodeId, batches, error) {
    this.#answeredBy(nodeId)
    if (this.#generation?.closed) {
      for (const batch of batches) {
        const delivery = deliveryOf(batch)
        delivery.dispatched = false
        delivery.retire()
      }
      return
    }
    const manager = this.#eosManager.stateManager
    for (const batch of batches) {
      deliveryOf(batch).dispatched = false
    }

    if (!(error instanceof ProduceAttemptRefused)) this.#sideChannels(error)
    const refused = []
    let codecFailed = null
    for (const batch of batches) {
      const delivery = deliveryOf(batch)
      if (delivery.settled) {
        if (!delivery.expired) manager.sequencer.fail(batch)
        delivery.retire()
        continue
      }
      if (error instanceof ProduceAttemptArmed) {
        this.#refuseUnwritten(manager, batch, error.armed)
      } else if (error instanceof CodecFailure && error.batch === batch) {
        codecFailed = batch
      } else if (error instanceof ProduceAttemptTooLarge) {
        refused.push(batch)
      } else if (error instanceof ProduceAttemptRefused) {
        const armed = this.#getArmedError()
        if (armed !== null) {
          this.#refuseUnwritten(manager, batch, armed)
        } else {
          manager.sequencer.requeue(batch, 0, { counted: false })
        }
      } else this.#failed(manager, batch, error)
    }
    if (refused.length > 0) this.#repartition(manager, refused, error)
    // Last, so that a transaction it arms also rejects the batches just put back in the queue.
    if (codecFailed !== null) this.#codecFailed(manager, codecFailed, error.cause)
  }

  /**
   * The live batches of a request the size guard refused, unwritten. Several batches become two
   * parts, in order, each retained until a request carrying it is written: a batch with a written
   * attempt in its history goes back with its records and sequences, any other unnumbered at the
   * head of its partition's queue. A batch refused alone fails when it has a written attempt in
   * its history, with no further write and its partition's sequence left unresolved (the earlier
   * attempt may have reached the broker), or when it is one record; one never written with several
   * records is cut in two. So N records make at most 2N - 1 size attempts.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches
   * @param {ProduceAttemptTooLarge} refusal
   * @returns {void}
   */
  #repartition(manager, batches, refusal) {
    if (batches.length > 1) {
      const parts = [{}, {}]
      const half = Math.floor(batches.length / 2)
      batches.forEach((batch, index) => {
        batch.child = parts[index < half ? 0 : 1]
        if (deliveryOf(batch).everWritten) manager.sequencer.requeue(batch, 0, { counted: false })
        else this.#withdraw(manager, manager.sequencer.restoreUnsent(batch))
      })
    } else if (!deliveryOf(batches[0]).everWritten && batches[0].messages.length > 1) {
      this.#cut(manager, batches[0])
    } else {
      this.#tooLarge(manager, batches[0], refusal)
    }
  }

  /**
   * Cuts a batch never written in two at its middle record: the batch keeps the second half and
   * its delivery, and a new batch with a delivery of its own, in the same send, takes the first
   * and goes ahead of it in its partition's queues. Each half is a part of its own, keeps the
   * batch's last error and no answer occurrence: an answer to the whole batch names no record of
   * a half.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @returns {void}
   */
  #cut(manager, batch) {
    this.#withdraw(manager, manager.sequencer.restoreUnsent(batch))
    const own = deliveryOf(batch)
    const [first, second] = Accumulator.cut(
      { ...batch, settlers: batch.settlers.slice(0, -1) },
      Math.floor(batch.messages.length / 2)
    )
    const delivery = new Delivery(own.send, own.deadline, this.#detachDeadline, this.#releaseOrder)
    delivery.recordFailure(own.lastError)
    own.recordFailure(own.lastError)
    delivery.retryTime = own.retryTime
    delivery.batch = { ...batch, ...first, id: this.#nextId++, child: {} }
    delivery.batch.settlers.push(delivery)
    delivery.order = this.#partitionOrder.insertBefore(delivery, own.order)
    Object.assign(batch, second, { child: {} })
    batch.settlers.push(own)
    own.send.add(delivery)

    const queue = this.#queueOf(batch.topic, batch.partition)
    let index = 0
    for (const queued of queue) {
      if (queued === own) break
      index += 1
    }
    queue.insertAt(index, delivery)
    manager.sequencer.restoreUnsent(delivery.batch)
    this.#attachDeadline(delivery)
  }

  /**
   * Fails a batch no request under `maxRequestSize` can carry (see `#refuseUnwritten`). The error
   * carries no `outcome`.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {ProduceAttemptTooLarge} refusal
   * @returns {void}
   */
  #tooLarge(manager, batch, refusal) {
    this.#refuseUnwritten(manager, batch, tooLarge(batch, refusal))
  }

  /**
   * Fails a batch for good before its current attempt is written. A batch never written gives its
   * sequences back, so the batches after it on its partition are numbered as if it had never been;
   * one with a written attempt leaves its partition's sequence unresolved before it leaves (the
   * earlier attempt may have reached the broker), its range never given back. Inside a transaction
   * the error arms the state its category calls for, and the batch's sends keep the error.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {Error} error
   * @returns {void}
   */
  #refuseUnwritten(manager, batch, error) {
    this.#failUnwritten(manager, batch)
    rejectBatch(batch, error)
    this.#inTransaction(manager, error)
  }

  /**
   * Fails a batch whose caller's codec failed while its request was encoded. Nothing of that
   * request was written, and the error is the caller's, not a broker answer: it is never
   * classified, whatever its `code`, and no property of the caller's error is read during
   * settlement. Outside a transaction the batch's sends reject with the caller's own error; inside
   * one, a fatal typed error preserves its fatal outcome (`KafkaJSApplicationRecoverableError`)
   * and any other error makes the transaction abort-only (`KafkaJSTransactionAbortableError`), in
   * both cases with a constant diagnostic and the caller's error attached as `cause` after
   * construction.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {Error} error what the caller's factory or compressor threw or rejected with
   * @returns {void}
   */
  #codecFailed(manager, batch, error) {
    this.#failUnwritten(manager, batch)
    if (!this.#eosManager.isTransactional()) {
      rejectBatch(batch, error, null, codecSettlementFor(deliveryOf(batch)))
      return
    }
    const surfaced = isFatalCodecError(error)
      ? new KafkaJSApplicationRecoverableError(
          'A custom compression codec failed with a fatal error inside a transaction'
        )
      : new KafkaJSTransactionAbortableError(
          'A custom compression codec failed inside a transaction, which can now only be aborted'
        )
    setDiagnosticMetadata(surfaced, { code: undefined })
    surfaced.cause = error
    manager.arm(surfaced)
    this.#revokeArmed()
    rejectBatch(batch, surfaced)
  }

  /**
   * Takes a batch refused before any write of its current attempt out of its partition's
   * sequence: an earlier written attempt leaves its range unresolved; a range never written is
   * given back.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @returns {void}
   */
  #failUnwritten(manager, batch) {
    if (deliveryOf(batch).everWritten) manager.sequencer.markUnresolved(batch)
    else if (batch.firstSequence !== null) {
      this.#withdraw(manager, manager.sequencer.restoreUnsentAfter(batch))
      manager.sequencer.rebase(batch)
    }
    manager.sequencer.fail(batch)
  }

  /**
   * Takes batches the sequencer put back unnumbered away from the requests carrying them, so no
   * frame with the sequences they gave back is written, and lets the next drain have them. Runs in
   * the turn that put them back. The requests' other batches go back as for any refusal, with
   * their sequences.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch[]} batches never written
   * @returns {void}
   */
  #withdraw(manager, batches) {
    for (const batch of batches) {
      const delivery = deliveryOf(batch)
      const attempt = delivery.currentAttempt
      if (attempt !== null) {
        attempt.withdrawn.add(batch)
        attempt.revoke()
      }
      delivery.dispatched = false
      if (delivery.settled) {
        manager.sequencer.fail(batch)
        delivery.retire()
      }
    }
  }

  /**
   * Withdraws the batches of a restarted partition never written: their requests carry the
   * sequences and the epoch from before the restart.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} restarted the batch whose failure
   *   restarted its partition
   * @returns {void}
   */
  #withdrawUnwritten(manager, restarted) {
    const queue = this.#queueOf(restarted.topic, restarted.partition)
    for (const { batch, settled, everWritten } of queue) {
      if (batch === restarted || settled || everWritten || batch.firstSequence === null) continue
      this.#withdraw(manager, [batch, ...manager.sequencer.restoreUnsent(batch)])
      return
    }
  }

  /**
   * Routing work a failure asks for before the next drain: a closed connection's broker is
   * dropped, and stale metadata is refreshed. Leader hints are published with their whole
   * response (`publishAnswerHints`). All best effort. Its callers run it only while the loop's
   * lifecycle is open, in the turn they check it.
   * @param {Error} e
   * @returns {void}
   */
  #sideChannels(e) {
    if (e.name === 'KafkaJSConnectionClosedError') {
      this.#cluster.removeBroker({ host: e.host, port: e.port, source: failureSourceOf(e) })
    }

    if (refreshesMetadata(e)) {
      if (this.#sends.size === 0) this.#metadata.request()
      else this.#refresh = true
    }
  }

  /**
   * A batch the broker did not accept: the manager decides, and the loop acts on its verdict. A
   * re-send waits out its backoff in its queue, where a pass expires it once its deadline passes:
   * the deadline bounds every re-send, and no other failure. Its callers pass only a batch whose
   * delivery has not settled, and the manager's verdict settles none: a caller that waits between
   * its settled check and this call would requeue a settled batch. A re-sent batch keeps the
   * answer's occurrence with its error, for a deadline that ends it; a batch that fails for good
   * passes it on only when it rejects with the answer itself. A batch out of sequence behind one of
   * its partition not settled yet is sent again once it is the first, without spending a re-send:
   * the earlier batch's failure caused its own.
   * @param {import('./state')} manager
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {Error} error
   * @param {import('../protocol/requests/produce/partitionResults').PartitionResult} [result]
   * @param {{ error: Error, token: object }|null} [occurrence=null] the occurrence of `result`
   * @returns {void}
   */
  #failed(manager, batch, error, result, occurrence = null) {
    const delivery = deliveryOf(batch)
    const verdict = manager.fail(batch, error, result)

    switch (verdict) {
      case 'COMPLETE_AS_DUPLICATE':
        manager.complete(batch, { duplicate: true })
        resolveBatch(batch, duplicateMetadataOf(batch, result))
        return
      case 'RETRY_IN_ORDER':
      case 'BUMP_EPOCH':
        delivery.recordFailure(error, occurrence)
        if (verdict === 'BUMP_EPOCH') this.#withdrawUnwritten(manager, batch)
        if (error.code === OUT_OF_ORDER_SEQUENCE_NUMBER && manager.sequencer.isBehind(batch)) {
          manager.sequencer.requeue(batch, 0, { counted: false })
        } else {
          manager.sequencer.requeue(batch, performance.now() + this.#nextRetryTime(delivery))
        }
        return
      default: {
        const delivered = this.#inTransaction(
          manager,
          this.#exhausted(batch, error, delivery) ?? error
        )
        this.#revokeArmed()
        rejectBatch(batch, delivered, delivered === error ? occurrence : null)
      }
    }
  }

  /**
   * The error a batch that failed for good rejects with. Inside a transaction it also arms the
   * state its category calls for, as the Java producer does for every failed batch: the
   * transaction is missing that batch's records. A retriable error that ran out of retries arms
   * - and surfaces as - `KafkaJSTransactionAbortableError`.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java
   * @param {import('./state')} manager
   * @param {Error} error a classified error
   * @returns {Error}
   */
  #inTransaction(manager, error) {
    if (!this.#eosManager.isTransactional()) {
      return error
    }

    const surfaced = surfaceInTransaction(error)
    manager.arm(surfaced)
    this.#revokeArmed()
    return surfaced
  }

  /**
   * Settles a batch whose deadline passed with `KafkaJSDeliveryTimeout` for each of its callers,
   * queued or on the wire. Its state consequence waits in `#expired` for `#settleDue`, and its
   * other callers are dropped so that arming a transaction cannot reject them a second time; the
   * delivery stays, and ignores that second call (see `Delivery#reject`). An attempt of the batch
   * that has not written is revoked; one on the wire keeps its request until its terminal callback.
   * A timeout around the delivery's last failure is given that failure's answer occurrence; a
   * forced close is not.
   * @param {Delivery} delivery
   * @param {KafkaJSProducerClosedError} [closedError] this child's forced outcome
   * @param {Error} [surfaced] what the callers reject with instead of `closedError`
   * @returns {void}
   */
  #expire(delivery, closedError, surfaced) {
    if (delivery.settled) return
    delivery.currentAttempt?.revoke()
    const { failure } = delivery
    const error = closedError || this.#timedOut(delivery.batch, failure.error)
    this.#expired.push({ batch: delivery.batch, error, transmitted: delivery.everWritten })
    delivery.expired = true
    rejectBatch(delivery.batch, surfaced ?? error, closedError ? null : failure.occurrence)
    delivery.batch.settlers = [delivery]
  }

  /**
   * Rejects a queued batch with `error`. It leaves its queue; one already sent leaves its
   * partition's sequence unresolved - the broker may hold it - so nothing new is numbered there
   * until the partition's batches in flight have settled and the gap, if any, is resolved.
   * @param {import('./state')} manager
   * @param {Delivery} delivery
   * @param {Error} error
   * @returns {void}
   */
  #abandon(manager, delivery, error) {
    const { batch } = delivery
    manager.sequencer.markUnresolved(batch)
    manager.sequencer.fail(batch)
    rejectBatch(batch, error)
  }

  /**
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {Error} [cause]
   * @returns {KafkaJSDeliveryTimeout}
   */
  #timedOut(batch, cause) {
    return new KafkaJSDeliveryTimeout(
      `Gave up on ${batch.topic} partition ${batch.partition} after ${batch.attempt + 1} attempts: ` +
        `its ${this.#deadlineMs} ms delivery deadline passed`,
      { cause, outcome: deliveryOf(batch).everWritten ? 'unknown' : 'unsent' }
    )
  }

  /**
   * The error a batch that ran out of `retry.retries` on a retriable error rejects with, as the
   * retrier rejects a call.
   * @param {import('./state/partitionSequencer').PartitionBatch} batch
   * @param {Error} error
   * @param {Delivery} delivery
   * @returns {KafkaJSNumberOfRetriesExceeded|undefined}
   */
  #exhausted(batch, error, delivery) {
    if (batch.attempt < this.#retries || !RETRIABLE_CATEGORIES.has(error.category)) {
      return undefined
    }

    return new KafkaJSNumberOfRetriesExceeded(error, {
      retryCount: batch.attempt,
      retryTime: delivery.retryTime,
    })
  }

  /**
   * The next backoff of a batch, on the retrier's schedule.
   * @param {Delivery} delivery
   * @returns {number}
   */
  #nextRetryTime(delivery) {
    delivery.retryTime =
      delivery.retryTime === undefined
        ? this.#backoff.initial()
        : this.#backoff.next(delivery.retryTime)
    return delivery.retryTime
  }

  /**
   * Wakes the loop when `promise` settles, once per promise.
   * @param {Promise<void>} promise
   * @returns {void}
   */
  #watch(promise) {
    if (promise !== this.#watched) {
      this.#watched = promise
      promise.then(this.#kick, this.#kick)
    }
  }

  /**
   * Whether the producer is connected; when it is not, rejects every queued batch with the error
   * `send()` raises for its status.
   * @param {import('./state')} manager
   * @returns {boolean} true when the producer is not connected
   */
  #abandonIfNotConnected(manager) {
    if (this.#generation?.closed) return true
    const statusError = connectionStatusError(this.#getConnectionStatus())
    if (statusError !== null) {
      this.#abandonQueued(manager, statusError)
    }
    return statusError !== null
  }
}

/**
 * The send path: `partition` assigns a send's records to partitions, and `sendPartitioned` sends
 * those batches. An idempotent producer's batches go through the drain loop above; every other
 * batch goes out in the per-broker requests of a non-idempotent producer, retried by `retrier`,
 * each batch settled and retried on its own partition's answer.
 *
 * @param {Object} options
 * @param {import("../../types").Logger} options.logger
 * @param {import("../../types").Cluster} options.cluster
 * @param {ReturnType<import("../../types").ICustomPartitioner>} options.partitioner
 * @param {import("./eosManager").EosManager} options.eosManager
 * @param {import("../retry").Retrier} options.retrier
 * @param {import("./idempotence")} [options.idempotence] read at every call; absent, every send
 *   is non-idempotent
 * @param {import("../../types").RetryOptions} [options.retry={}] the producer's merged retry
 *   options, for the idempotent path's per-batch budget and backoff
 * @param {number} [options.deliveryTimeout] ms from `send()` to each batch's last answer
 * @param {{ gzip?: number, zstd?: number }} [options.compressionLevels] validated producer
 *   snapshot, selected by codec on both send paths and retained for retries
 * @param {() => string} [options.getConnectionStatus] the producer's connection status
 * @param {() => (Error|null)} [options.getFatalError] the producer's authority over whether it is
 *   fatal, the same one its public calls refuse by: both send paths refuse every request not yet
 *   written once it answers with an error, whichever identity turned the producer fatal. Absent:
 *   the idempotent path reads its `eosManager`'s own state and the plain path is never fatal
 * @param {RequestBudget} [options.budget] the producer's request-size plan: both send paths keep
 *   each request within it, and refuse a frame above its `maxRequestSize` before writing it
 * @param {() => import('./generation')|undefined} [options.getGeneration] current lifecycle
 * @param {import('./deliveryCallbacks')} [options.callbacks] the producer's callback context: a
 *   custom partitioner always works on a frozen copy of each record, with a context of its own
 *   when absent; custom codecs are wrapped only when it is given
 * @returns {{ sendPartitioned: Function, partition: Function, forceClose: Function, inTransaction: Function }} the
 *   `inTransaction` of a send that settled before it reached the send path arms the transaction
 */
const createSendMessages = ({
  logger,
  cluster,
  partitioner,
  eosManager,
  retrier,
  idempotence,
  retry = {},
  deliveryTimeout,
  compressionLevels,
  getConnectionStatus,
  getFatalError,
  budget = new RequestBudget(),
  getGeneration = () => undefined,
  callbacks,
  partitionOrder = new PartitionOrder(),
}) => {
  const isIdempotent = () => idempotence !== undefined && idempotence.isEnabled()
  let loop = null
  let loopGeneration
  const plainForces = new Set()
  const customPartitioner = !isBuiltIn(partitioner)
  const route = customPartitioner
    ? (callbacks ?? new DeliveryCallbacks()).partitioner(partitioner)
    : partitioner

  /**
   * The error a transactional send whose records could not be assigned to partitions rejects
   * with: a client error arms the state its category calls for, as a failed batch does. Any other
   * error - a custom partitioner's own, say - leaves the transaction as it was, as the Java
   * producer's `doSend` arms only for an `ApiException`.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java
   * @param {Error} error
   * @returns {Error}
   */
  const inTransaction = (error) => {
    if (!eosManager.isTransactional() || !(error instanceof KafkaJSError)) {
      return error
    }

    const { stateManager } = eosManager
    stateManager.classify(error, 'produce')
    const surfaced = surfaceInTransaction(error)
    stateManager.arm(surfaced)
    loop?.revokeArmed()
    return surfaced
  }

  let metadata = null
  let metadataGeneration
  /**
   * @param {import('./generation')} [generation]
   * @returns {MetadataRequests} the metadata requests of that lifecycle, for all its sends
   */
  const sharedMetadata = (generation) => {
    if (metadata === null || metadataGeneration !== generation) {
      metadataGeneration = generation
      metadata = new MetadataRequests({
        cluster,
        logger,
        generation,
        isOpen: () =>
          !generation?.closed && connectionStatusError(getConnectionStatus?.()) === null,
      })
    }
    return metadata
  }

  /**
   * @param {import('./generation')} [fence]
   * @returns {Promise<void>}
   * @throws {Error} see `MetadataRequests.loadFailure`
   */
  const refreshIfNecessary = async (fence) => {
    try {
      await cluster.refreshMetadataIfNecessary({ fence, background: true })
    } catch (e) {
      throw loadFailure(e)
    }
  }

  /**
   * Gets the cluster ready for the next attempt after a failed produce, as the non-idempotent send
   * always has: a closed connection's broker is dropped, a disconnected cluster reconnects and
   * refreshes its metadata, and stale metadata is refreshed. Leader hints were published with
   * their whole answer (`publishAnswerHints`), before any of its batches settled.
   * @param {Error} e the attempt's error
   * @param {(error: Error) => void} bail the retrier's bail
   * @param {number} retryCount
   * @param {number} retryTime
   * @param {import('./generation')} [generation] the producer lifecycle the call began under:
   *   once it closes nothing is dropped, reconnected or refreshed
   * @returns {Promise<never>} rethrows `e` for the retrier, or bails with it when it is not
   *   retriable
   * @throws {Error} the lifecycle's close error
   */
  const recover = async (e, bail, retryCount, retryTime, generation) => {
    generation?.check()
    if (e.name === 'KafkaJSConnectionClosedError') {
      cluster.removeBroker({ host: e.host, port: e.port, source: failureSourceOf(e) })
    }

    if (!cluster.isConnected()) {
      logger.debug(`Cluster has disconnected, reconnecting: ${e.message}`, {
        retryCount,
        retryTime,
      })
      // Best effort: this puts the cluster back in a usable state before the retrier's next
      // attempt and must not replace `e`, which would lose its class and retry details.
      await sharedMetadata(generation).request()
      generation?.check()
      throw e
    }

    // This is necessary in case the metadata is stale and the number of partitions
    // for this topic has increased in the meantime
    if (refreshesMetadata(e)) {
      logger.error(`Failed to send messages: ${e.message}`, { retryCount, retryTime })
      const shared = sharedMetadata(generation)
      if (shared.age() > RETRY_METADATA_AGE) await shared.renew()
      generation?.check()
      throw e
    }

    logger.error(`${e.message}`, { retryCount, retryTime })
    if (e.retriable) throw e
    bail(e)
  }

  /**
   * The produce arguments of one non-idempotent request to `broker`, past its topic data.
   * Topic ids are decided per broker request, not per send(): a global rule would downgrade one
   * broker's request because a *different* broker's topic had an unknown id. They are the ids the
   * request's answer hints are judged against.
   * @param {HintedRequest} request the request's captured topic ids
   * @returns {object}
   */
  const plainRequestOf = ({ topicIds }) => {
    const isTransactional = eosManager.isTransactional()
    const known = isTransactional ? undefined : knownTopicIds(topicIds)

    return {
      transactionalId: isTransactional ? eosManager.getTransactionalId() : undefined,
      producerId: eosManager.getProducerId(),
      producerEpoch: eosManager.getProducerEpoch(),
      topicIds: known,
      maxVersion: known === undefined ? PRODUCE_TOPIC_NAMES_MAX_VERSION : undefined,
    }
  }

  /**
   * The retrier for a send's wait for its partitions. A finite remaining budget within one timer
   * interval becomes `maxTotalTime`; above it, `null` leaves the absolute deadline to the holder's
   * stepped expiry timer. A capped segment must not end the send early. With no deadline, the
   * producer's own retrier is used.
   * @param {{ deadline?: import('./deadline').Deadline }} send
   * @param {import('./generation')} [fence] the producer lifecycle the wait began under: its close
   *   ends the retries at once, with its close error
   * @returns {import('../retry').Retrier}
   * @throws {KafkaJSDeliveryTimeout} when no time is left: a retrier is never built for zero
   */
  const retrierOf = ({ deadline }, fence) => {
    if (deadline === undefined || deadline.dueAt === Infinity) {
      return fence ? createRetry({ ...retry, fence }) : retrier
    }

    const remaining = deadline.remaining()
    if (remaining === 0) {
      throw new KafkaJSDeliveryTimeout(
        `Gave up before the send reached a broker: its ${deadline.budgetMs} ms delivery deadline passed`,
        { outcome: 'unsent' }
      )
    }

    return createRetry({
      ...retry,
      maxTotalTime: remaining > MAX_DELAY ? null : Math.ceil(remaining),
      ...(fence ? { fence } : {}),
    })
  }

  /**
   * The records of a send that is still waiting.
   * @param {{ records: ?object[] }} send
   * @returns {{ topic: string, messages: object[] }[]}
   * @throws {Error} once the send has settled and dropped its records: whatever waits for it
   *   stops, and nothing is enqueued
   */
  const recordsOf = (send) => {
    if (send.records === null) {
      throw Object.assign(new Error('The send settled before its records were assigned'), {
        retriable: false,
      })
    }
    return send.records
  }

  /**
   * Assigns each record to a partition once, after making sure the topics' metadata is loaded:
   * the partitioner never runs again for these records. Metadata that names every target and is
   * only past `metadataMaxAge` is used as it is while it refreshes in the background. Retried
   * while the metadata cannot be loaded, within the send's delivery budget. The records are read
   * from `send` after each await: a send that settled meanwhile has none, and the wait ends without
   * enqueuing anything. A failure that arrives after the send settled is ignored: it refreshes no
   * metadata, is not retried and arms no transaction. Otherwise a transactional producer's failure
   * arms the transaction as `inTransaction` says, except a failure of the partitioner call itself:
   * it threw, whatever it threw, or returned something that is not a partition id (that is a
   * `KafkaJSInvalidConfigurationError`). Such a send rejects with that error, or with the retry
   * budget's or delivery deadline's error around a retriable one, refreshes no metadata and leaves
   * the transaction usable: none of its records was queued. The one exception is the refusal of a
   * record whose Buffer became unreadable after the call (`DeliveryCallbacks.unreadable`): the
   * send was accepted, so that refusal arms the transaction as `inTransaction` says, as at join
   * and at encode. The grouping marks the send `refused`
   * at that call, and each attempt clears the mark when it starts, so it covers only the backoff
   * after a partitioner failure: the accumulator reads it when the delivery deadline ends the
   * send, and a metadata failure or wait in a later attempt arms as before. A falsy value the
   * partitioner throws reaches the caller as `Error('Aborted')`; it arms nothing either. Only a
   * partitioner's `null` or `undefined` is bailed with here: the same value rejected by anything
   * else is read as it always was.
   * @param {{ records: ?object[], deadline?: import('./deadline').Deadline }|object[]} source a
   *   send waiting to be partitioned (see the accumulator's `PendingSend`), or a plain list of
   *   `{ topic, messages }` for a caller with no deadline
   * @param {import('./generation')} [fence] the producer lifecycle the caller captured before its
   *   first await; the current one when absent. Once it closes the retries stop and no metadata
   *   is asked for. A send that is pinned stays pinned until the retry callback itself returns,
   *   whether or not its caller was cancelled.
   * @returns {Promise<{ topic: string, partition: number, messages: object[] }[]>}
   */
  const partition = (source, fence = getGeneration()) => {
    const send = Array.isArray(source) ? { records: source } : source
    const attempt = async (bail) => {
      send.refused = false
      let loading = true
      try {
        fence?.check()
        await sharedMetadata(fence).load(recordsOf(send).map(({ topic }) => topic))
        fence?.check()
        recordsOf(send)
        loading = false
        await refreshIfNecessary(fence)
        fence?.check()

        const entries = []
        for (const { topic, messages } of recordsOf(send)) {
          const partitionMetadata = cluster.findTopicPartitionMetadata(topic)
          if (partitionMetadata.length === 0) {
            throw new KafkaJSMetadataNotLoaded('Producing to topic without metadata')
          }

          const grouped = groupMessagesPerPartition({
            topic,
            partitionMetadata: customPartitioner
              ? partitionMetadata.map(({ replicas, isr, offlineReplicas, ...partition }) => ({
                  ...partition,
                  replicas: replicas?.slice(),
                  isr: isr?.slice(),
                  offlineReplicas: offlineReplicas?.slice(),
                }))
              : partitionMetadata,
            messages,
            partitioner: route,
            send,
          })
          for (const id of keys(grouped)) {
            entries.push({ topic, partition: Number(id), messages: grouped[id] })
          }
        }
        return entries
      } catch (e) {
        if (send.settled) return bail(e)
        fence?.check()
        send.lastError = send.refused ? null : e
        // A failed load has just asked.
        if (!loading && !send.refused && refreshesMetadata(e)) {
          await sharedMetadata(fence).request()
        }
        if (send.settled) return bail(e)
        fence?.check()
        if (send.refused && e == null) return bail(e)
        if (e.retriable) throw e
        bail(e)
      }
    }
    const pinned =
      fence && send.pin
        ? (bail) => {
            send.pin()
            return attempt(bail).finally(() => send.unpin())
          }
        : attempt
    return retrierOf(
      send,
      fence
    )(pinned).catch((error) => {
      if (send.settled || fence?.closed) throw error
      // No batch carries its records yet.
      if (error instanceof KafkaJSDeliveryTimeout) error.outcome ??= 'unsent'
      if (DeliveryCallbacks.unreadable(error)) throw inTransaction(error)
      throw send.refused || error instanceof KafkaJSInvalidConfigurationError
        ? error
        : inTransaction(error)
    })
  }

  /**
   * Sends records already assigned to partitions, one batch per entry, and settles each entry's
   * `settlers` as its batch settles. Idempotent: through the drain loop. Otherwise: one
   * non-idempotent call over all entries, each settled and retried on its own partition's answer.
   * @param {object} request
   * @param {number} request.acks
   * @param {number} request.timeout
   * @param {number} request.compression the batch attribute bits
   * @param {?Function} [request.codec] the codec factory pinned at the call; absent, the registry's
   * @param {{ topic: string, partition: number, messages: object[], settlers?: object[],
   *   createdAt?: number }[]} request.batches `createdAt` starts the delivery deadline; now when
   *   absent
   * @returns {Promise<object[]>} the `RecordMetadata` of every batch
   * @throws {KafkaJSInvariantViolation} an idempotent send whose `acks` is not -1
   */
  const sendPartitioned = async ({ acks, timeout, compression, codec, batches, transfer }) =>
    isIdempotent()
      ? sendIdempotent({ acks, timeout, compression, codec, batches, transfer })
      : sendPartitionedPlain({ acks, timeout, compression, codec, batches, transfer })

  /**
   * The idempotent half of `sendPartitioned`: the batches go through the drain loop, created on
   * the first send.
   * @param {object} request see `sendPartitioned`
   * @returns {Promise<object[]>}
   * @throws {KafkaJSInvariantViolation} an `acks` other than -1
   */
  const sendIdempotent = async ({ acks, timeout, compression, codec, batches, transfer }) => {
    if (batches.length === 0) {
      transfer?.register()
      return []
    }

    if (acks !== -1) {
      if (transfer && !transfer.register()) {
        return []
      }
      batches.forEach((batch) => batch.retire?.())
      throw new KafkaJSInvariantViolation(`An idempotent send must use acks -1, not ${acks}`)
    }

    const generation = getGeneration()
    if (loop === null || loopGeneration !== generation) {
      loopGeneration = generation
      loop = new DrainLoop({
        logger,
        cluster,
        eosManager,
        retry,
        deliveryTimeout,
        compressionLevels,
        getConnectionStatus,
        getFatalError: getFatalError ?? (() => eosManager.stateManager.fatalError()),
        budget,
        generation,
        callbacks,
        partitionOrder,
        metadata: sharedMetadata(generation),
      })
    }
    return loop.send({ acks, timeout, compression, codec, batches, transfer })
  }

  /** ms from a send's start to its delivery deadline, the producer's */
  const deadlineMs = deliveryTimeout ?? retry.maxTotalTime

  /**
   * The leaders of a topic's partitions, once its metadata is loaded; see `leadersOfPartitions`.
   * @param {string} topic
   * @param {string[]} partitions
   * @returns {ReturnType<typeof leadersOfPartitions>}
   * @throws {KafkaJSMetadataNotLoaded} while the topic has no metadata
   */
  const leadersOf = (topic, partitions) => {
    if (cluster.findTopicPartitionMetadata(topic).length === 0) {
      logger.debug('Producing to topic without metadata', {
        topic,
        targetTopics: Array.from(cluster.targetTopics),
      })
      throw new KafkaJSMetadataNotLoaded('Producing to topic without metadata')
    }
    return leadersOfPartitions(cluster, topic, partitions)
  }

  /**
   * `sendPartitioned` without idempotence: the batches still unsettled go out in one request per
   * leader, retried by `retrier`, and each settles on its own partition's answer, as the Java
   * producer completes each partition's batch. A batch answered OK resolves at once and is never
   * sent again; one answered with an error that is not retriable rejects alone; one answered with a
   * retriable error, or whose whole request failed with one, goes out again on the next attempt,
   * within the call's retry budget. A request that fails as a whole, or a topic or broker that
   * cannot be looked up, leaves its own batches for the next attempt when the error is retriable
   * and rejects them otherwise; the other batches go out. Each attempt waits for every broker's
   * answer, so the slowest broker paces the retries. A batch whose delivery deadline, counted from
   * its own first send, has already passed rejects without being sent and the others go out; the
   * budget ends at the earliest deadline among those sent. Once the budget runs out, or the call
   * fails before any request, the batches still unsettled reject with the retrier's error.
   *
   * A partition's batches go out in order, one per request: the first one not settled, so a batch
   * that waits for a retry stays ahead of the later ones and one that failed for good lets the next
   * go. A batch of a later call goes out once every earlier batch on its partition is written or
   * took its place, unwritten, ahead of it in the same broker connection's write order, which a
   * connection takes before it encodes a request and pushes its frames in, so one partition keeps
   * up to `maxInFlightRequests` requests in flight. The write guard refuses a frame that would still
   * go ahead of an earlier batch. A batch that cannot go yet does not wait for the
   * answers of its attempt's requests: it goes in the same attempt once it may. A broker's batches
   * go out in as many requests as the plan of `maxRequestSize` needs, each within it; a request
   * refused at its write as too large is divided as the idempotent path divides one (see
   * `DrainLoop#repartition`), and the attempt costs no retry.
   *
   * Every await of the call (the metadata, the broker lookups, the requests, the recovery and the
   * side channels of a late error) can hold the batches it routes. So a batch that has settled
   * while no request carries it, or whose request has ended since, detaches at once (see the
   * accumulator's `detach`): it drops its records and gives back their shares, and whatever still
   * holds the batch holds no record. Its sends' shells and its debit stay charged until the call's
   * work has ended, when every batch of the call retires.
   * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java
   * @param {object} request see `sendPartitioned`
   * @returns {Promise<object[]>} the `RecordMetadata` of every batch, once all have settled;
   *   rejects with the first error a batch failed with
   */
  const sendPartitionedPlain = ({ acks, timeout, compression, codec, batches, transfer }) => {
    const generation = getGeneration()
    let pendingCallbacks = 0
    let workEnded = false
    const unsettled = new Set(batches)
    /** Every batch of the call in partition order: a cut batch's first half goes before it. */
    const order = [...batches]
    const metadata = []
    const deliveries = new Map()
    let failure = null
    let resolveDone, rejectDone
    const done = new Promise((resolve, reject) => {
      resolveDone = resolve
      rejectDone = reject
    })
    /** Settles the public promise once no delivery remains. @returns {void} */
    const finish = () => {
      if (unsettled.size !== 0) return
      timer.clear()
      if (failure !== null) rejectDone(failure)
      else resolveDone(metadata)
    }
    /** Retires every batch of the call, once nothing of the call holds them. @returns {void} */
    const retireAll = () => {
      if (!workEnded || pendingCallbacks !== 0) return
      for (const batch of deliveries.keys()) batch.retire?.()
    }
    /**
     * Settles one live batch exactly once and revokes its current unwritten attempt.
     * @param {object} batch
     * @param {object|undefined} value acknowledgement metadata
     * @param {Error} [error] a terminal failure
     * @param {Map<object, object>|null} [projected] each accumulator send's detached failure data
     *   (see `Accumulator.projectionsFor`), made from the answer `error` is before the batch
     *   detaches here; the send's own error is built from it when its append promise settles.
     *   Given only by the result loop's terminal answer
     * @param {{ written: boolean, opaque?: boolean }} [settlement] producer-owned settlement outcome
     * @returns {void}
     */
    const settle = (batch, value, error, projected, settlement) => {
      if (!unsettled.delete(batch)) return
      const delivery = deliveries.get(batch)
      delivery.settled = true
      delivery.currentAttempt?.revoke()
      partitionOrder.release(delivery.order)
      if (!delivery.carried) batch.detach?.()
      if (error !== undefined) failure = failure || error
      else if (value !== undefined) metadata.push(value)
      batch.settlers?.forEach((settler) =>
        error === undefined
          ? settler.resolve(value)
          : rejectSettler(settler, error, projected, settlement)
      )
      finish()
    }
    /** @param {object} delivery an unsettled due batch's state @returns {void} */
    const expire = (delivery) => {
      delivery.currentAttempt?.revoke()
      delivery.expired = true
      settle(
        delivery.batch,
        undefined,
        new KafkaJSDeliveryTimeout(
          delivery.everWritten
            ? `Gave up on ${delivery.batch.topic} partition ${delivery.batch.partition}: its delivery deadline passed`
            : `Gave up on ${delivery.batch.topic} partition ${delivery.batch.partition} before sending it: its ${deadlineMs} ms delivery deadline passed`,
          { cause: delivery.lastError, outcome: delivery.everWritten ? 'unknown' : 'unsent' }
        )
      )
    }
    const timer = new ExpiryTimer((now) => {
      let next = Infinity
      for (const batch of [...unsettled]) {
        const delivery = deliveries.get(batch)
        if (now >= delivery.deadline) expire(delivery)
        else next = Math.min(next, delivery.deadline)
      }
      return next
    })
    /**
     * Settles every live leaf, including children cut after hand-off.
     * @param {Error} [surfaced] what they reject with instead of the close error
     * @returns {void}
     */
    const force = (surfaced) => {
      for (const batch of order) {
        const delivery = deliveries.get(batch)
        settle(
          batch,
          undefined,
          surfaced ??
            new KafkaJSProducerClosedError('The producer was closed', {
              outcome: delivery.everWritten ? 'unknown' : 'unsent',
            })
        )
      }
    }
    if (transfer && !transfer.register()) {
      return RESOLVED
    }
    const now = performance.now()
    for (const batch of batches) {
      const delivery = {
        batch,
        deadline: new Deadline(batch.createdAt ?? now, deadlineMs).dueAt,
        settled: false,
        everWritten: false,
        expired: false,
        currentAttempt: null,
        carried: false,
        lastError: undefined,
        /** the last lookup found no leader; see `Delivery#leaderAfter` for the count */
        leaderless: false,
        leaderAfter: undefined,
        order: null,
        waitsForHead: false,
      }
      delivery.order = partitionOrder.enqueue(delivery)
      deliveries.set(batch, delivery)
    }
    plainForces.add(force)
    const forgetForce = () => plainForces.delete(force)
    const allSettled = done.then(forgetForce, forgetForce)
    for (const delivery of deliveries.values()) {
      if (now >= delivery.deadline) expire(delivery)
      else timer.arm(delivery.deadline)
    }

    /**
     * Routing side effects also apply to late errors; leader hints were published with their whole
     * answer. @param {Error} error @returns {Promise<void>}
     */
    const sideChannels = async (error) => {
      if (generation?.closed) return
      if (error.name === 'KafkaJSConnectionClosedError')
        cluster.removeBroker({ host: error.host, port: error.port, source: failureSourceOf(error) })
      if (refreshesMetadata(error)) await sharedMetadata(generation).request()
    }

    /**
     * The Produce request of `sent`, built in a frame of its own, so that once the request has
     * ended nothing of this call holds its topic data, which lists the batches' records.
     * @param {object[]} sent
     * @param {ProduceAttempt} attempt
     * @param {Map<object, import('../protocol/recordBatch/entries').RecordEntries>} owned the
     *   batches' records, taken over
     * @param {HintedRequest} hinted the request's topic ids; its write is captured at the
     *   physical write
     * @param {object} broker the broker the request goes to; marks its batches as holding their
     *   place in its connection's write order once the request takes one
     * @returns {object}
     */
    const requestOf = (sent, attempt, owned, hinted, broker) => {
      const topicData = topicDataOf(
        sent,
        owned,
        batchCodecs(codec, compression, attempt, callbacks)
      )
      return {
        ...plainRequestOf(hinted),
        acks,
        timeout,
        compression,
        compressionCodec: codec,
        compressionLevel:
          compression === Compression.GZIP
            ? compressionLevels?.gzip
            : compression === Compression.ZSTD
              ? compressionLevels?.zstd
              : undefined,
        topicData,
        perPartitionResults: true,
        guard: attempt.guard,
        [OWNER]: attempt.owner,
        [ON_WRITE]: () => {
          hinted.write = cluster.hintWrite()
        },
        [ON_QUEUED]: () => {
          if (attempt.revoked) return
          for (const delivery of attempt.deliveries)
            partitionOrder.queued(delivery.order, attempt, broker)
        },
      }
    }

    /**
     * Whether `batch` may go out now (to `broker` when given): it is the head of its partition's
     * unwritten order, or every batch ahead of it took its place, in order, in one connection's
     * write order (`broker`'s when given), so it can take the next place. O(1). After a refusal as
     * out of order it waits to be the head.
     * @param {object} batch
     * @param {object} [broker]
     * @returns {boolean}
     */
    const mayGo = (batch, broker) => {
      const { order, waitsForHead } = deliveries.get(batch)
      return waitsForHead ? partitionOrder.isHead(order) : partitionOrder.mayFollow(order, broker)
    }

    /**
     * `mayGo` for a batch whose broker is not known yet; a batch `deferred` behind batches in
     * another broker's write order waits to be the head.
     * @param {object} batch
     * @param {Set<object>} deferred
     * @returns {boolean}
     */
    const mayGoNow = (batch, deferred) =>
      deferred.has(batch) ? partitionOrder.isHead(deliveries.get(batch).order) : mayGo(batch)

    /**
     * The first batch of each of a topic's partitions that is not settled yet, in partition order.
     * @param {string} topic
     * @returns {object[]}
     */
    const headsOf = (topic) => {
      const heads = []
      const partitions = new Set()
      for (const batch of order) {
        const partition = Number(batch.partition)
        if (batch.topic === topic && unsettled.has(batch) && !partitions.has(partition)) {
          partitions.add(partition)
          heads.push(batch)
        }
      }
      return heads
    }

    /**
     * The requests one broker's batches go out in, in order: a part of a refused request alone,
     * every other batch together, each request within the plan of `maxRequestSize` and holding at
     * least one batch.
     * @param {object[]} owned
     * @returns {object[][]}
     */
    const requestsOf = (owned) => {
      const parts = new Map()
      for (const batch of owned) {
        const part = batch.child ?? null
        if (parts.has(part)) parts.get(part).push(batch)
        else parts.set(part, [batch])
      }
      const requests = []
      for (const members of parts.values()) {
        let request = []
        let planned = 0
        let topics = new Set()
        for (const batch of members) {
          const bytesOf = () =>
            budget.batchBytes(batch) +
            (topics.has(batch.topic) ? 0 : budget.topicBytes(batch.topic))
          if (request.length > 0 && planned + bytesOf() > budget.maxRequestBytes) {
            requests.push(request)
            request = []
            planned = 0
            topics = new Set()
          }
          planned += bytesOf()
          topics.add(batch.topic)
          request.push(batch)
        }
        requests.push(request)
      }
      return requests
    }

    /**
     * Cuts a batch never written in two at its middle record (see `Accumulator.cut`): the batch
     * keeps the second half, and the first goes before it with a delivery of its own.
     * @param {object} batch
     * @returns {void}
     */
    const cut = (batch) => {
      const [first, second] = Accumulator.cut(batch, Math.floor(batch.messages.length / 2))
      const head = { ...batch, ...first, child: {} }
      Object.assign(batch, second, { child: {} })
      order.splice(order.indexOf(batch), 0, head)
      unsettled.add(head)
      const existing = deliveries.get(batch)
      const headDelivery = {
        ...existing,
        batch: head,
        currentAttempt: null,
        carried: false,
      }
      headDelivery.order = partitionOrder.insertBefore(headDelivery, existing.order)
      deliveries.set(head, headDelivery)
    }

    /**
     * The live batches of a request refused at its write as too large, divided as
     * `DrainLoop#repartition` divides them: several become two parts; one refused alone fails when
     * it has a written attempt or is one record, and is cut otherwise.
     * @param {object[]} sent
     * @param {ProduceAttemptTooLarge} refusal
     * @returns {void}
     */
    const repartition = (sent, refusal) => {
      const live = sent.filter((candidate) => unsettled.has(candidate))
      if (live.length > 1) {
        const parts = [{}, {}]
        const half = Math.floor(live.length / 2)
        live.forEach((batch, index) => {
          batch.child = parts[index < half ? 0 : 1]
        })
      } else if (
        live.length === 1 &&
        !deliveries.get(live[0]).everWritten &&
        live[0].messages.length > 1
      ) {
        cut(live[0])
      } else if (live.length === 1) {
        settle(live[0], undefined, tooLarge(live[0], refusal))
      }
    }

    /**
     * Fails each live batch of an `acks: 0` request that was written, so the retriable `error` it
     * ended with resends only the unwritten ones: `acks: 0` delivers at most once, and the broker
     * may already have a written batch. The send rejects with `KafkaJSDeliveryTimeout`,
     * `outcome: 'unknown'`, `error` as `cause`.
     * @param {object[]} sent the request's batches
     * @param {Error} error what ended the request
     * @returns {void}
     */
    const settleWritten = (sent, error) => {
      for (const batch of sent) {
        const delivery = deliveries.get(batch)
        if (!unsettled.has(batch) || !delivery.everWritten) continue
        settle(
          batch,
          undefined,
          new KafkaJSDeliveryTimeout(
            `Gave up on ${batch.topic} partition ${batch.partition}: its acks 0 request was written and may have reached the broker, so it is not sent again`,
            { cause: error, outcome: 'unknown' }
          )
        )
      }
    }

    /**
     * Builds one request with fixed membership after filtering all prior awaits. Each batch's
     * records are taken over first; a batch whose records cannot be read any more fails alone,
     * unwritten, and the request carries the others. Every candidate is the head of its
     * partition's unwritten order or follows every batch ahead of it in this broker connection's
     * write order (`mayGo`). If one of those does not write first (revoked, failed, sent on
     * another connection, or overtaken in the request queue), the write guard refuses this one
     * unwritten as out of order, and its batches then wait to be the head.
     * With `acks: 0`, a batch whose request was written is never sent again: the broker may have
     * it (see `settleWritten`).
     * @param {object} broker the broker already looked up
     * @param {object[]} candidates batches proposed for this broker
     * @returns {Promise<Error|null>} a genuine retriable failure, a private refusal, or no failure
     */
    const produceTo = async (broker, candidates) => {
      let owned = ownedRecords(
        candidates.filter((batch) => unsettled.has(batch)),
        (batch, error) => settle(batch, undefined, error)
      )
      const sent = [...owned.keys()]
      if (sent.length === 0) return null
      const carried = sent.map((batch) => deliveries.get(batch))
      const attempt = new ProduceAttempt(
        carried,
        getConnectionStatus || (() => CONNECTION_STATUS.CONNECTED),
        expire,
        budget.maxRequestSize,
        generation,
        getFatalError,
        partitionOrder
      )
      /** The request ended: a batch that settled meanwhile detaches now. @returns {void} */
      const ended = () => {
        attempt.end()
        for (const delivery of carried) {
          delivery.carried = false
          partitionOrder.withdraw(delivery.order, attempt)
          if (delivery.settled) delivery.batch.detach?.()
        }
      }
      carried.forEach((delivery) => {
        delivery.carried = true
      })
      let results
      /** @type {HintedRequest} */
      let hinted
      try {
        hinted = hintedRequestOf(cluster, sent)
        attempt.bindTransport(broker)
        const answer = broker.produce(requestOf(sent, attempt, owned, hinted, broker))
        owned = null
        results = await answer
      } catch (error) {
        const refused = error instanceof ProduceAttemptRefused
        ended()
        if (generation?.closed) return null
        if (error instanceof ProduceAttemptArmed) {
          sent.forEach((batch) => settle(batch, undefined, error.armed))
          return null
        }
        if (error instanceof ProduceAttemptTooLarge) repartition(sent, error)
        if (error instanceof ProduceAttemptOutOfOrder)
          carried.forEach((delivery) => {
            delivery.waitsForHead = true
          })
        // Only the batch whose codec failed settles, with the caller's own error; the others go
        // out again in a request of their own.
        if (error instanceof CodecFailure) {
          settle(
            error.batch,
            undefined,
            error.cause,
            null,
            codecSettlementFor(deliveries.get(error.batch))
          )
        }
        if (refused) return error
        for (const delivery of carried) {
          delivery.lastError = error
          delivery.leaderless = false
        }
        if (acks === 0 && error.retriable) settleWritten(sent, error)
        if (sent.every((batch) => !unsettled.has(batch))) {
          await sideChannels(error)
          return null
        }
        if (error.retriable) return error
        sent.forEach((batch) => settle(batch, undefined, error))
        return null
      }
      ended()
      if (generation?.closed) return null
      if (acks === 0) {
        sent.forEach((batch) => settle(batch, undefined))
        return null
      }
      publishAnswerHints(cluster, results, hinted, generation, logger)
      const resultFor = resultLookup(results)
      let retriable = null
      let seen = false
      for (let index = 0; index < sent.length; index += 1) {
        const batch = sent[index]
        const result = resultFor(index, batch)
        const error =
          result === undefined
            ? new KafkaJSError(`No result for ${batch.topic} partition ${batch.partition}`)
            : result.error
        if (!unsettled.has(batch)) {
          if (error) await sideChannels(error)
          continue
        }
        if (error === null) settle(batch, metadataOf(result))
        else {
          const delivery = deliveries.get(batch)
          delivery.lastError = error
          delivery.leaderless = false
          if (error.retriable) retriable = retriable || error
          if (result !== undefined) {
            seen ||= seeAnswers(results)
            const occurrence = occurrenceOf(error, batch, logger)
            if (!error.retriable) {
              settle(batch, undefined, error, Accumulator.projectionsFor(batch, error, occurrence))
            }
          }
        }
      }
      return retriable
    }

    /**
     * Runs delivery retries; every continuation rechecks membership after its await.
     * Work may outlive the public settlement until the uncancellable request ends.
     * @returns {Promise<void>}
     */
    const work = async () => {
      let latest = -Infinity
      for (const batch of unsettled) latest = Math.max(latest, deliveries.get(batch).deadline)
      const remaining = latest - performance.now()
      if (remaining <= 0) {
        for (const batch of [...unsettled]) expire(deliveries.get(batch))
        return
      }
      // Past one timer interval no retrier can hold the budget: the owner timer and the write
      // guard enforce the absolute deadline, and a capped budget would end the delivery early.
      const handOffRetrier =
        remaining === Infinity
          ? generation
            ? createRetry({ ...retry, fence: generation })
            : retrier
          : createRetry({
              ...retry,
              maxTotalTime: remaining > MAX_DELAY ? null : Math.ceil(remaining),
              ...(generation ? { fence: generation } : {}),
            })
      try {
        let failedAt = -Infinity
        const recoverFrom = (...args) => {
          failedAt = performance.now()
          return recover(...args)
        }
        const run = async (bail, retryCount, retryTime) => {
          generation?.check()
          const shared = sharedMetadata(generation)
          // Every attempt waits for metadata of its own when a leader is missing.
          for (const batch of unsettled) deliveries.get(batch).leaderAfter = undefined
          // `recover` asked before the backoff (see `DrainLoop#awaitsMetadata`).
          const needsMetadata = ({ lastError, leaderless }) =>
            lastError !== undefined && !leaderless && refreshesMetadata(lastError)
          if (
            retryCount > 0 &&
            [...unsettled].some((batch) => needsMetadata(deliveries.get(batch)))
          ) {
            // A request that was on its way when the attempt failed is not enough.
            while (shared.isStale(failedAt)) {
              await shared.renew()
              generation?.check()
            }
          }
          while (unsettled.size > 0) {
            const topics = [...new Set([...unsettled].map(({ topic }) => topic))]
            generation?.check()
            await shared.load(topics)
            generation?.check()
            if (unsettled.size === 0) return
            let waiting
            let liveLeft = null
            let errors
            const requests = []
            try {
              await refreshIfNecessary(generation)
              generation?.check()
              if (unsettled.size === 0) return
              waiting = unsettled.size
              const left = []
              const perBroker = new Map()
              const attempted = new Set()
              const deferred = new Set()
              liveLeft = () =>
                left.filter(({ batches }) => batches.some((batch) => unsettled.has(batch)))
              const leave = (lost, error) => {
                const live = lost.filter((batch) => unsettled.has(batch))
                if (live.length === 0) return
                const leaderless = lacksLeader(error)
                let waits = false
                for (const batch of live) {
                  const delivery = deliveries.get(batch)
                  delivery.lastError = error
                  delivery.leaderless = leaderless
                  if (!leaderless) continue
                  delivery.leaderAfter ??= shared.ended
                  if (shared.ended <= delivery.leaderAfter) waits = true
                }
                if (error.retriable) left.push({ error, batches: live, leaderless, waits })
                else live.forEach((batch) => settle(batch, undefined, error))
              }
              /**
               * Looks up the brokers of one topic's `eligible` batches and adds each batch that may
               * go to its broker to `into`; one that must wait for a batch ahead of it on another
               * broker is deferred, and one whose lookup failed is left (`leave`).
               * @param {string} topic
               * @param {object[]} eligible
               * @param {Map<object, object[]>} into
               * @returns {Promise<object[]>} the batches it deferred
               */
              const route = async (topic, eligible, into) => {
                const behind = []
                eligible.forEach((batch) => attempted.add(batch))
                let lookup
                try {
                  lookup = leadersOf(
                    topic,
                    eligible.map(({ partition }) => partition)
                  )
                } catch (error) {
                  leave(eligible, error)
                  return behind
                }
                for (const { partition, error } of lookup.failed)
                  leave(
                    eligible.filter((batch) => Number(batch.partition) === Number(partition)),
                    error
                  )
                let answered = lookup.failed.length
                for (const nodeId of keys(lookup.leaders)) answered += lookup.leaders[nodeId].length
                if (answered < eligible.length) {
                  const known = new Set(
                    [
                      ...Object.values(lookup.leaders).flat(),
                      ...lookup.failed.map(({ partition }) => partition),
                    ].map(Number)
                  )
                  leave(
                    eligible.filter(({ partition }) => !known.has(Number(partition))),
                    new KafkaJSMetadataNotLoaded(NO_PARTITION_METADATA)
                  )
                }
                for (const nodeId of keys(lookup.leaders)) {
                  const candidates = eligible.filter((batch) =>
                    lookup.leaders[nodeId].some(
                      (partition) => Number(partition) === Number(batch.partition)
                    )
                  )
                  for (const batch of candidates) deliveries.get(batch).leaderAfter = undefined
                  let broker
                  try {
                    broker = await cluster.findBroker({
                      nodeId,
                      ...(generation ? { fence: generation } : {}),
                    })
                    generation?.check()
                  } catch (error) {
                    leave(candidates, loadFailure(error))
                    continue
                  }
                  const live = []
                  for (const batch of candidates) {
                    if (!unsettled.has(batch)) continue
                    if (mayGo(batch, broker)) live.push(batch)
                    else {
                      deferred.add(batch)
                      behind.push(batch)
                    }
                  }
                  if (live.length > 0) into.set(broker, [...(into.get(broker) || []), ...live])
                }
                return behind
              }
              /** Heads that could not go yet: they follow in this round once they may. */
              const held = []
              for (const topic of topics) {
                const own = headsOf(topic)
                if (own.length === 0) continue
                const eligible = []
                for (const batch of own) (mayGo(batch) ? eligible : held).push(batch)
                if (eligible.length > 0) await route(topic, eligible, perBroker)
              }
              if (perBroker.size === 0 && liveLeft().length === 0) {
                if (unsettled.size === 0) return
                const liveTopics = [...new Set([...unsettled].map(({ topic }) => topic))]
                const liveBlocked = []
                let liveEligible = 0
                let unattemptedEligible = false
                for (const topic of liveTopics) {
                  for (const batch of headsOf(topic)) {
                    if (mayGoNow(batch, deferred)) {
                      liveEligible += 1
                      if (!attempted.has(batch) || deferred.has(batch)) unattemptedEligible = true
                    } else {
                      liveBlocked.push(batch)
                    }
                  }
                }
                if (liveEligible === 0 && liveBlocked.length > 0) {
                  await Promise.race(
                    liveBlocked.map((batch) => partitionOrder.waitTurn(deliveries.get(batch).order))
                  )
                  continue
                }
                if (unattemptedEligible) continue
                throw new KafkaJSMetadataNotLoaded(NO_PARTITION_METADATA)
              }
              /** @param {Map<object, object[]>} byBroker @returns {void} */
              const dispatch = (byBroker) => {
                for (const [broker, owned] of byBroker) {
                  for (const request of requestsOf(owned)) {
                    const sent = produceTo(broker, request)
                    // Awaited after the follow loop, which may await lookups first.
                    sent.catch(() => {})
                    requests.push(sent)
                  }
                }
              }
              dispatch(perBroker)
              // While the round's requests are out, a held head goes as soon as the batches ahead
              // of it hold their place in a write order, not after this round's answers.
              let waiters = requests.length > 0 ? [...held, ...deferred] : []
              while (waiters.length > 0) {
                const ready = []
                const still = []
                for (const batch of waiters) {
                  if (!unsettled.has(batch)) continue
                  ;(mayGoNow(batch, deferred) ? ready : still).push(batch)
                }
                waiters = still
                if (ready.length > 0) {
                  const followers = new Map()
                  for (const topic of new Set(ready.map(({ topic }) => topic))) {
                    const own = ready.filter((batch) => batch.topic === topic)
                    waiters.push(...(await route(topic, own, followers)))
                  }
                  dispatch(followers)
                  continue
                }
                const turned = await Promise.race([
                  Promise.all(requests).then(
                    () => false,
                    () => false
                  ),
                  ...waiters.map((batch) =>
                    deliveries
                      .get(batch)
                      .order.wait()
                      .then(() => true)
                  ),
                ])
                generation?.check()
                if (!turned) break
              }
              errors = await Promise.all(requests)
            } catch (error) {
              // A request still out holds its batches, so the round, and their retirement, waits.
              if (requests.length > 0) await Promise.allSettled(requests)
              if (unsettled.size === 0) {
                await sideChannels(error)
                return
              }
              generation?.check()
              await recoverFrom(error, bail, retryCount, retryTime, generation)
              generation?.check()
              return
            }
            const nextLookupFailure = () =>
              liveLeft().find(
                ({ error, leaderless }) =>
                  !leaderless && error !== null && !(error instanceof ProduceAttemptRefused)
              )
            let lookupFailure = nextLookupFailure()
            while (lookupFailure !== undefined) {
              generation?.check()
              try {
                await recoverFrom(lookupFailure.error, bail, retryCount, retryTime, generation)
              } catch (recovered) {
                generation?.check()
                if (unsettled.size === 0) return
                if (lookupFailure.batches.some((batch) => unsettled.has(batch))) throw recovered
                lookupFailure = nextLookupFailure()
                continue
              }
              generation?.check()
              return
            }
            const genuine = errors.find(
              (error) => error !== null && !(error instanceof ProduceAttemptRefused)
            )
            if (genuine !== undefined) {
              if (unsettled.size === 0) {
                await sideChannels(genuine)
                return
              }
              generation?.check()
              await recoverFrom(genuine, bail, retryCount, retryTime, generation)
              generation?.check()
              return
            }
            if (errors.some((error) => error instanceof ProduceAttemptRefused)) continue
            if (unsettled.size < waiting) continue
            const leaderless = liveLeft()
            if (leaderless.length > 0) {
              generation?.check()
              if (leaderless.some(({ waits }) => waits)) {
                // Part of this attempt: it neither counts as a retry nor starts a backoff.
                const lacking = leaderless.flatMap(({ batches }) => batches)
                const after = Math.max(...lacking.map((b) => deliveries.get(b).leaderAfter))
                await Promise.race([shared.leader(after), allSettled])
                generation?.check()
                continue
              }
              const [{ error }] = leaderless
              logger.error(`Failed to send messages: ${error.message}`, { retryCount, retryTime })
              throw error
            }
            if (unsettled.size > 0) {
              generation?.check()
              await recoverFrom(
                new KafkaJSMetadataNotLoaded(NO_PARTITION_METADATA),
                bail,
                retryCount,
                retryTime,
                generation
              )
              generation?.check()
              return
            }
            return
          }
        }
        await handOffRetrier((...args) => {
          pendingCallbacks += 1
          return run(...args).finally(() => {
            pendingCallbacks -= 1
            retireAll()
          })
        })
      } catch (error) {
        if (generation?.closed) {
          force()
          return
        }
        for (const batch of [...unsettled]) {
          const delivery = deliveries.get(batch)
          settle(
            batch,
            undefined,
            error instanceof KafkaJSDeliveryTimeout
              ? new KafkaJSDeliveryTimeout(error.message, {
                  cause: error.cause,
                  outcome: delivery.everWritten ? 'unknown' : 'unsent',
                })
              : error
          )
        }
      } finally {
        timer.clear()
        for (const delivery of deliveries.values()) partitionOrder.release(delivery.order)
      }
    }
    if (unsettled.size > 0)
      work()
        .catch((error) => {
          for (const batch of [...unsettled]) settle(batch, undefined, error)
        })
        .finally(() => {
          workEnded = true
          retireAll()
        })
    else {
      finish()
      workEnded = true
      retireAll()
    }
    return done
  }

  /**
   * Forces current deliveries; a later lifecycle gets its own loop.
   * @param {Error} [surfaced] what the callers reject with instead of the close error
   * @returns {void}
   */
  const forceClose = (surfaced) => {
    loop?.forceClose(surfaced)
    for (const force of [...plainForces]) force(surfaced)
  }

  return {
    sendPartitioned,
    partition,
    inTransaction,
    forceClose,
    abortUnwritten: (error) => loop?.abortUnwritten(error) ?? [],
  }
}

createSendMessages.connectionStatusError = connectionStatusError

module.exports = createSendMessages
