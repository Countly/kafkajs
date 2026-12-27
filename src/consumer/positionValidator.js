const Long = require('../utils/long')

/**
 * The wire value for "unknown", used by an OffsetForLeaderEpoch response for both the end offset
 * of an epoch and the epoch itself, and by this class for a tracked epoch that is not known.
 */
const UNKNOWN_EPOCH = -1

/**
 * One state per assigned partition for KIP-320 position validation, and the outcome rules for a
 * reply to the OffsetForLeaderEpoch request that state produced.
 *
 * Pure: no I/O, no timers, no knowledge of brokers or offsets beyond the numbers it is handed.
 * The consumer group performs the requests, the seeks and the event emission; this class only
 * decides what should happen and remembers what is in flight.
 *
 * A partition moves between three states, keyed by `` `${topic}|${partition}` ``:
 *
 * - **unvalidated** — no entry, or an entry whose request was discarded. The next `request()`
 *   examines it.
 * - **awaiting** — a request is in flight; the position it was built from is captured so a reply
 *   that arrives after the position moved can be recognised and dropped. An awaiting partition is
 *   kept out of the fetch request by the caller, so it must never stay here without a request in
 *   flight: every exit is either performed by `complete()` (validated, discarded) or by the caller
 *   through `markValidated()`, `release()`, `revoke()`, `clear()` or `forgetTopic()`.
 * - **validated** — `validatedAgainst` holds the leader epoch the position was checked against.
 *   The partition is re-examined when the cached leader epoch differs from it, or once `revoke()`
 *   dropped the entry.
 *
 * A validated entry is also the admission of the data fetched under it: its `admitted` field is
 * true from the moment it is recorded until it is replaced or dropped, which every mutation here
 * does synchronously. The consumer group calls `revoke()` from the metadata cache's notification of
 * each change of the partition's leader or leader epoch, so a leader that moved away and back to
 * the same epoch ends the entry too. A holder of the entry answers "may this data still be used"
 * with one field read. `revision` advances each time an admitting entry stops admitting, so a
 * holder of many entries that saw them all admit at one revision knows they still do while the
 * revision is unchanged, without reading any of them.
 *
 * Every mutation is idempotent per key and last-writer-wins: fetchers run one per node and a
 * partition normally belongs to one of them per round, but that is best-effort rather than an
 * invariant, so no lock is taken and a duplicate reply is a no-op through the guards in
 * `complete()`.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-320%3A+Allow+fetchers+to+detect+and+handle+log+truncation
 */
module.exports = class PositionValidator {
  /**
   * @param {object} options
   * @param {import('../../types').Logger} options.logger
   */
  constructor({ logger }) {
    this.logger = logger.namespace('PositionValidator')
    this.entries = new Map()
    /** Reporting follows an unconfirmed position across replacement requests and leader changes. */
    this.waits = new Map()
    this.assignmentGeneration = 0
    /** @type {number} advances each time an admitting entry stops admitting */
    this.revision = 0
  }

  /**
   * Ends the admission of an entry that is being replaced or dropped, advancing `revision` when it
   * admitted.
   * @param {{admitted: boolean}} entry
   * @returns {void}
   */
  #end(entry) {
    if (!entry.admitted) return
    entry.admitted = false
    this.revision++
  }

  /**
   * Sets the entry of `key`; the entry it replaces stops admitting at once.
   * @param {string} key
   * @param {{validatedAgainst: number|undefined, admitted: boolean, pending: object|null}} next
   * @returns {void}
   */
  #put(key, next) {
    const previous = this.entries.get(key)
    if (previous !== undefined) this.#end(previous)
    this.entries.set(key, next)
  }

  /**
   * Removes the entry of `key`; it stops admitting at once.
   * @param {string} key
   * @returns {void}
   */
  #drop(key) {
    const previous = this.entries.get(key)
    if (previous === undefined) return
    this.#end(previous)
    this.entries.delete(key)
  }

  /**
   * Examines one assigned partition and, when its position needs checking, records the request
   * that is about to be made.
   *
   * The single entry point for both the "cached leader epoch changed" trigger and the transition
   * into `awaiting`: a partition whose `validatedAgainst` differs from `currentLeaderEpoch` — a
   * partition that was never validated counts as different — needs a request, unless either epoch
   * is unknown, in which case it is recorded as validated straight away.
   * That recording matters: without it the partition would be re-examined, and re-logged, on every
   * round.
   *
   * Anything other than `'unchanged'` means the leader epoch moved, which is the caller's signal to
   * clear the partition's preferred read replica. There is no separate "mark unvalidated" call.
   *
   * @param {string} topic
   * @param {number} partition
   * @param {object} position
   * @param {string} position.offset the offset this round is about to fetch
   * @param {number} position.trackedEpoch the leader epoch of the last consumed record, -1 when unknown
   * @param {number} position.currentLeaderEpoch the cached leader epoch, -1 when unknown
   * @returns {{ action: 'unchanged'|'awaiting'|'validated', generation: number }} the assignment
   *   generation observed here, which `complete()` has to be given back so that a reply from a
   *   previous assignment cannot be applied to this one
   */
  request(topic, partition, { offset, trackedEpoch, currentLeaderEpoch }) {
    const generation = this.assignmentGeneration
    const key = this.getKey(topic, partition)
    const entry = this.entries.get(key)

    if (entry && entry.validatedAgainst === currentLeaderEpoch) {
      return { action: 'unchanged', generation }
    }

    if (trackedEpoch === UNKNOWN_EPOCH || currentLeaderEpoch === UNKNOWN_EPOCH) {
      this.markValidated(topic, partition, currentLeaderEpoch)
      return { action: 'validated', generation }
    }

    let wait = this.waits.get(key)
    if (!wait || wait.offset !== offset || wait.trackedEpoch !== trackedEpoch) {
      wait = { topic, partition, offset, trackedEpoch }
      this.waits.set(key, wait)
    }
    this.#put(key, {
      validatedAgainst: undefined,
      admitted: false,
      pending: { offset, trackedEpoch, currentLeaderEpoch },
      wait,
    })

    return { action: 'awaiting', generation }
  }

  /**
   * Records the partition as validated against `currentLeaderEpoch` without a reply, and takes it
   * out of `awaiting`.
   *
   * This is the exit the caller uses when the leader cannot serve the API, and when a verdict's
   * effect was installed. A check that merely failed never uses it.
   *
   * Generation-guarded like `complete()`: an exit that belongs to a previous assignment writes
   * nothing, so a fetcher finishing its round after a rebalance cannot record another fetcher's
   * fresh entry as validated against the epoch it observed.
   *
   * @param {string} topic
   * @param {number} partition
   * @param {number} currentLeaderEpoch
   * @param {number} [generation] the generation `request()` returned for this partition; defaults
   *   to the current one, which is the caller that has no round to be stale against
   * @returns {boolean} whether it was recorded; `false` means the generation was stale and nothing
   *   was written, which is also the caller's signal to leave the partition's tracked epoch alone
   */
  markValidated(topic, partition, currentLeaderEpoch, generation = this.assignmentGeneration) {
    if (generation !== this.assignmentGeneration) {
      return false
    }

    const key = this.getKey(topic, partition)
    this.waits.delete(key)
    this.#put(key, {
      validatedAgainst: currentLeaderEpoch,
      admitted: true,
      pending: null,
    })

    return true
  }

  /**
   * Whether this partition's position has to be examined this round, without allocating anything
   * beyond the map key.
   *
   * The steady state of a fetch round is that nothing needs validating, and this is the check that
   * keeps that round free of the offset read, the position literal and `request()`'s return
   * object. `request()` remains the only path into `awaiting`.
   *
   * @param {string} topic
   * @param {number} partition
   * @param {number} currentLeaderEpoch the cached leader epoch
   * @returns {boolean} true when the partition is unvalidated or was validated against a different
   *   epoch; false when it is already validated against this epoch, or a request is in flight for
   *   it (whoever put it there owns its exit)
   */
  needsValidation(topic, partition, currentLeaderEpoch) {
    const entry = this.entries.get(this.getKey(topic, partition))

    if (!entry) {
      return true
    }

    return entry.pending ? false : entry.validatedAgainst !== currentLeaderEpoch
  }

  /**
   * Applies the reply to one partition of an OffsetForLeaderEpoch request.
   *
   * Four guards decide whether the reply is still relevant, and a reply that fails any of them is
   * `'discarded'`: the assignment generation is stale, the partition is no longer awaiting, the
   * position moved under the request, or a user seek has been queued for it meanwhile. A discard
   * returns the partition to *unvalidated* here, in this call — skipping the call instead would
   * leave it awaiting with no request in flight, and it would never be fetched again. The two kinds
   * of discard differ in what they write: a moved position or a queued seek returns *that* key to
   * unvalidated, while a stale generation or an absent key writes nothing at all, so a late reply
   * cannot resurrect an entry the new assignment may not own, nor undo the validation of a
   * partition the new assignment has since validated itself.
   *
   * `'retry'` is the answer to every error code. It is not an exit from `awaiting`: it says the
   * request should be reissued, and the partition is left in flight.
   * `'truncated'` and `'reset'` leave the partition awaiting too: the caller marks it validated in
   * the same step that installs the rewind, reset or halt, or releases it when that is refused, so
   * a verdict is never admissible before its effect.
   *
   * @param {string} topic
   * @param {number} partition
   * @param {object} currentPosition the `{ offset, trackedEpoch }` pair read *again now*, not the
   *   pair captured when the request was made — comparing the captured pair with itself would
   *   never detect a move
   * @param {string} currentPosition.offset
   * @param {number} currentPosition.trackedEpoch
   * @param {object} reply
   * @param {number} reply.errorCode the partition's error code, 0 when it succeeded
   * @param {string|number|import('../utils/long')} reply.endOffset the end offset of the tracked
   *   epoch, -1 when undefined; compared as a 64-bit value, never as a string, so the decoded form
   *   of the int64 cannot change the outcome
   * @param {number} reply.leaderEpoch the epoch the broker answered with, -1 when undefined
   * @param {boolean} reply.seekQueued whether a user seek is queued for this partition; the one
   *   guard the validator cannot evaluate itself
   * @param {number} reply.generation the generation `request()` returned for this partition
   * @returns {{ action: 'discarded'|'validated'|'truncated'|'reset'|'retry', divergingOffset: string|null, leaderEpoch: number }}
   *   `divergingOffset` is the offset to resume from on `'truncated'`, `null` otherwise
   */
  complete(
    topic,
    partition,
    currentPosition,
    { errorCode, endOffset, leaderEpoch, seekQueued, generation }
  ) {
    const key = this.getKey(topic, partition)
    const entry = this.entries.get(key)

    if (generation !== this.assignmentGeneration) {
      return this.discard(topic, partition, 'stale generation')
    }

    if (!entry || !entry.pending) {
      return this.discard(topic, partition, 'not awaiting')
    }

    const { pending } = entry
    const positionMoved =
      currentPosition.offset !== pending.offset ||
      currentPosition.trackedEpoch !== pending.trackedEpoch

    if (seekQueued || positionMoved) {
      this.waits.delete(key)
      entry.pending = null
      return this.discard(topic, partition, seekQueued ? 'seek queued' : 'position moved')
    }

    if (errorCode !== 0) {
      return { action: 'retry', divergingOffset: null, leaderEpoch: UNKNOWN_EPOCH }
    }

    const end = Long.fromValue(endOffset)

    if (end.equals(UNKNOWN_EPOCH) || Long.fromValue(leaderEpoch).equals(UNKNOWN_EPOCH)) {
      return { action: 'reset', divergingOffset: null, leaderEpoch: UNKNOWN_EPOCH }
    }

    if (end.lessThan(Long.fromValue(currentPosition.offset))) {
      return { action: 'truncated', divergingOffset: end.toString(), leaderEpoch }
    }

    this.markValidated(topic, partition, pending.currentLeaderEpoch)
    return { action: 'validated', divergingOffset: null, leaderEpoch }
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {object|undefined} the entry object `request()` just created or kept; its identity
   *   is what `release()` compares, so a replacement entry is never mistaken for it
   */
  entryOf(topic, partition) {
    return this.entries.get(this.getKey(topic, partition))
  }

  /**
   * Returns the given entries to unvalidated, by identity, so a held or abandoned reply is not
   * needed to remove orphan awaiting state. An entry that was validated, replaced or forgotten
   * since is a different object and is left alone: a late call cannot delete a replacement entry.
   * @param {{topic: string, partition: number, entry: object}[]} entries entries captured with
   *   `entryOf`
   * @returns {void}
   */
  release(entries) {
    for (const { topic, partition, entry } of entries) {
      const key = this.getKey(topic, partition)
      if (this.entries.get(key) === entry) this.#drop(key)
    }
  }

  /**
   * Drops the state of one partition whose cached leader or leader epoch changed, of every
   * partition of `topic` (no `partition`), or of every partition (no `topic`), so it is validated
   * again before it is fetched. Its admission ends at once. A request in flight for it is dropped
   * with it: its reply finds no entry of its own and applies nothing.
   * @param {string} [topic]
   * @param {number} [partition]
   * @returns {void}
   */
  revoke(topic, partition) {
    if (partition !== undefined) {
      this.#drop(this.getKey(topic, partition))
      return
    }
    const prefix = topic === undefined ? '' : `${topic}|`
    if (topic === undefined) this.waits.clear()
    for (const key of [...this.entries.keys()]) {
      if (key.startsWith(prefix)) this.#drop(key)
    }
  }

  /**
   * Whether `entry`, captured when its request was made, is still the partition's entry and still
   * awaiting that answer: not replaced, dropped, completed or discarded since. Only then may a
   * caller that got no usable answer record the partition as validated.
   * @param {string} topic
   * @param {number} partition
   * @param {object} entry the entry `entryOf` returned after `request()`
   * @returns {boolean}
   */
  isAwaitingWith(topic, partition, entry) {
    return this.entries.get(this.getKey(topic, partition)) === entry && entry.pending !== null
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {boolean} whether a request for this partition is in flight
   */
  isAwaiting(topic, partition) {
    const entry = this.entries.get(this.getKey(topic, partition))
    return Boolean(entry && entry.pending)
  }

  /**
   * Diagnostic accessor: nothing in the consumer reads it, and the decision it would support is
   * `needsValidation()`'s. It is kept because the state it reports is the class's whole contract
   * and is otherwise only observable through a request.
   *
   * @param {string} topic
   * @param {number} partition
   * @returns {number|undefined} the leader epoch the position was last validated against, or
   *   `undefined` for a partition that is unvalidated or awaiting a reply
   */
  validatedAgainst(topic, partition) {
    const entry = this.entries.get(this.getKey(topic, partition))
    return entry ? entry.validatedAgainst : undefined
  }

  /**
   * Drops the state of the given partitions of one topic, so they are validated again from
   * scratch. Used when a topic is recreated: what a partition was validated against belonged to
   * the previous incarnation.
   * @param {string} topic
   * @param {number[]} [partitions]
   * @returns {void}
   */
  forgetTopic(topic, partitions) {
    for (const partition of partitions || []) {
      const key = this.getKey(topic, partition)
      this.waits.delete(key)
      this.#drop(key)
    }
  }

  /**
   * Drops the state of partitions this member no longer holds, WITHOUT bumping the assignment
   * generation.
   *
   * A bump would strand every retained partition that has a validation in flight: `complete()`
   * discards on a generation mismatch and writes nothing, `needsValidation()` returns false while
   * a request is pending, and an awaiting partition is excluded from the fetch - so it would never
   * be fetched again. Deleting only the revoked keys gives the fence that is actually needed: a
   * late reply for a deleted entry hits the absent-key guard in `complete()` and is discarded.
   *
   * @param {Array<{topic: string, partitions: number[]}>} topicPartitions
   * @returns {void}
   */
  forgetPartitions(topicPartitions) {
    for (const { topic, partitions } of topicPartitions) {
      this.forgetTopic(topic, partitions)
    }
  }

  /**
   * Drops every partition and stamps the next assignment generation. Called when the group syncs:
   * a partition that was revoked and reassigned must not keep counting as validated against an
   * epoch it no longer holds, and a reply to a request the previous assignment made must no longer
   * be applied. Only the reporting deadlines of retained positions survive.
   * An eager join may already have cleared the old ownership before revocations are computed.
   * @param {Map<string, Set<number>>} [assigned] new assignment, omitted on a full clear
   * @returns {void}
   */
  clear(assigned) {
    for (const [key, { topic, partition }] of this.waits) {
      if (!assigned?.get(topic)?.has(partition)) this.waits.delete(key)
    }
    for (const entry of this.entries.values()) this.#end(entry)
    this.entries.clear()
    this.assignmentGeneration++
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {string}
   */
  getKey(topic, partition) {
    return `${topic}|${partition}`
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @param {string} reason
   * @returns {{ action: 'discarded', divergingOffset: null, leaderEpoch: number }}
   */
  discard(topic, partition, reason) {
    this.logger.debug('Discarding position validation reply', { topic, partition, reason })
    return { action: 'discarded', divergingOffset: null, leaderEpoch: UNKNOWN_EPOCH }
  }
}
