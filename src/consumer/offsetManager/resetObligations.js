/**
 * The resets a consumer owes the topics that were deleted and recreated while it was subscribed.
 *
 * Owned by the `Consumer` and shared by reference with every `ConsumerGroup` and `OffsetManager`
 * it builds, so an obligation survives a stop and the rebuilds a rebalance or a crash restart
 * causes. Only the partitions the consumer holds, and has read, when it notices the recreation owe
 * a reset, and an assignment without one of them ends its reset: another member may have committed
 * on the new topic since, so whoever gets it next starts from the group's committed offset. An
 * obligation is not consumed by reading it: a partition settles only when a confirmed
 * current-incarnation durable commit (an explicit or automatic commit, or a confirmed
 * transaction's offsets) is applied to it. A local resolution, a seek with auto-commit off, a
 * sentinel boundary, a failed ListOffsets or a dropped answer leave it owed.
 *
 * An entry leaves with its last owed partition. One stamped null, a discovered topic whose id is
 * not known yet, stays until the id is: it keeps the topic out of offset reads and Fetch. A user
 * disconnect, through `clear()`, ends every entry.
 *
 * The table is also the consumer's ownership record in the group's ledger: the topics it
 * subscribes to, the topics its live offset manager is assigned and the topics it owes a reset keep
 * the group's committed state; every change that gives a topic up asks the ledger to retire it.
 * The owner sets are snapshots, replaced as a whole.
 */
class ResetObligations {
  constructor() {
    /** @type {Map<string, {stamp: string|null, owed: Set<number>}>} */
    this.entries = new Map()
    this.detach = null
    /** @type {import('./offsetOperations')|null} the ledger this table is linked to */
    this.ledger = null
    /** @type {Set<string>} the consumer's subscribed names */
    this.subscribed = new Set()
    /** @type {Map<string, Set<number>>} the partitions of the consumer's live assignment */
    this.assigned = new Map()
    /** @type {Map<string, Set<number>>} those a Fetch has answered since they were assigned */
    this.read = new Map()
  }

  /**
   * Whether this consumer owns a topic of its group. Reads only.
   * @param {string} topic
   * @returns {boolean}
   */
  holds(topic) {
    return this.entries.has(topic) || this.subscribed.has(topic) || this.assigned.has(topic)
  }

  /**
   * Replaces the subscribed names and retires the topics that are owned no longer.
   * @param {Iterable<string>} topics copied, never retained
   * @returns {void}
   */
  claimSubscription(topics) {
    this.subscribed = new Set(topics)
    this.retireUnowned()
  }

  /**
   * Replaces the live assignment and ends the reset of every partition it no longer holds, unless
   * it is partial: the resets then wait for the next complete one. The offset manager asks for
   * retirement itself, once it has applied the assignment.
   * @param {Map<string, Set<number>>} assignment the partitions held by topic; copied, never retained
   * @param {boolean} [partial] an assignment that is not in force yet, or that leaves out a topic
   *   whose name is not known yet: it ends no reset
   * @returns {void}
   */
  claimAssignment(assignment, partial = false) {
    this.assigned = new Map(Array.from(assignment, ([topic, held]) => [topic, new Set(held)]))
    for (const table of partial ? [this.read] : [this.entries, this.read]) {
      for (const [topic, row] of table) {
        const partitions = row.owed ?? row
        for (const partition of partitions) {
          if (!this.assigned.get(topic)?.has(partition)) partitions.delete(partition)
        }
        if (partitions.size === 0 && row.stamp !== null) table.delete(topic)
      }
    }
  }

  /**
   * A Fetch answered this partition, so the consumer has read the topic's incarnation it knows.
   * @param {string} topic
   * @param {number} partition
   * @returns {void}
   */
  markRead(topic, partition) {
    const read = this.read.get(topic)
    if (read) read.add(partition)
    else this.read.set(topic, new Set([partition]))
  }

  /**
   * Ends assignment ownership when the run stopped and no manager is live, then retires. The
   * resets stay owed: only the next assignment tells whether the partitions went to another member.
   * @returns {void}
   */
  releaseAssignment() {
    this.assigned = new Map()
    this.read = new Map()
    this.retireUnowned()
  }

  /**
   * Asks the linked ledger to retire the topics nobody owns; an unlinked table asks nobody.
   * @returns {void}
   */
  retireUnowned() {
    this.ledger?.retireUnowned()
  }

  /**
   * A recreation was observed: the topic owes a reset, for its new incarnation, on the partitions
   * given. A newer recreation replaces the entry of an older one, and the partitions that still
   * owed the older reset owe the newer one.
   * @param {string} topic
   * @param {string|null} topicId the id of the new incarnation, null while it is not known
   * @param {Iterable<number>} [assigned] the partitions to reset; the live assignment by default
   * @returns {void}
   */
  owe(topic, topicId, assigned = this.assigned.get(topic) ?? []) {
    const owed = new Set([...assigned, ...(this.entries.get(topic)?.owed ?? [])])
    if (owed.size > 0 || topicId === null) this.entries.set(topic, { stamp: topicId, owed })
    else this.entries.delete(topic)
  }

  /**
   * @param {string} topic
   * @param {string} [cachedTopicId] the topic id the metadata cache holds now, undefined when unknown
   * @returns {string|undefined} the stamp of the owed reset. A cached id that is known and differs
   *   from the stamp disposes of the entry and returns undefined; an unknown id keeps it, because
   *   a cleared cache is not a recreation.
   */
  current(topic, cachedTopicId) {
    const entry = this.entries.get(topic)
    if (!entry) {
      return undefined
    }

    if (cachedTopicId !== undefined && cachedTopicId !== entry.stamp) {
      this.entries.delete(topic)
      this.retireUnowned()
      return undefined
    }

    return entry.stamp
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {boolean} whether this partition still owes the reset
   */
  isOwed(topic, partition) {
    return this.entries.get(topic)?.owed.has(partition) ?? false
  }

  /**
   * A confirmed durable commit settled this partition for the new incarnation. Ignored when both
   * the mutation's topic id and the stamp are known and differ.
   * @param {string} topic
   * @param {number} partition
   * @param {string} [topicId] the topic id the mutation was made under, when known
   * @returns {void}
   */
  discharge(topic, partition, topicId) {
    const entry = this.entries.get(topic)
    if (!entry || (topicId !== undefined && topicId !== entry.stamp)) {
      return
    }

    entry.owed.delete(partition)
    if (entry.owed.size > 0 || entry.stamp === null) return
    this.entries.delete(topic)
    this.retireUnowned()
  }

  /**
   * Drops the entries of every topic outside `topics`. A consumer whose subscription changes calls
   * it so debts stay bounded by the names it can still read; a name that returns owes anew.
   * @param {Set<string>} topics the names that keep their entries
   * @returns {void}
   */
  retain(topics) {
    let dropped = false
    for (const topic of this.entries.keys()) {
      if (!topics.has(topic)) dropped = this.entries.delete(topic)
    }
    if (dropped) this.retireUnowned()
  }

  /**
   * Links this table to a group's operation ledger, so a mutation applied by any participant can
   * discharge it. Linking to the same ledger again changes nothing; linking to another replaces
   * the link and lets the old ledger retire what this table owned there.
   * @param {import('./offsetOperations')} operations
   * @returns {void}
   */
  attachTo(operations) {
    if (this.ledger === operations) return
    const previous = this.ledger
    this.detach?.()
    this.detach = operations.attach(this)
    this.ledger = operations
    previous?.retireUnowned()
  }

  /**
   * Unlinks from the ledger and keeps every entry and owner set, for a consumer that rebuilds its
   * group after a crash: the next group it builds links the table again and the debt is still
   * owed. The ledger retires what only this table owned.
   * @returns {void}
   */
  unlink() {
    const previous = this.ledger
    this.detach?.()
    this.detach = null
    this.ledger = null
    previous?.retireUnowned()
  }

  /**
   * Drops every entry and owner set and unlinks from the ledger. Called when the user disconnects
   * the consumer, which ends its obligations; a later run starts with none.
   * @returns {void}
   */
  clear() {
    this.entries.clear()
    this.subscribed = new Set()
    this.assigned = new Map()
    this.read = new Map()
    this.unlink()
  }

  /**
   * @returns {number} the topics that owe a reset, for the resource probe and the tests
   */
  size() {
    return this.entries.size
  }
}

module.exports = ResetObligations
