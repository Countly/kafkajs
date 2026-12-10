const RESOLVED = Promise.resolve()

/**
 * Per-partition unwritten transmission order shared across both the idempotent and plain send
 * paths of a producer. Each batch enters in handoff order as a doubly-linked entry and holds its
 * place until its first attempt is written or it settles terminally, so a later plain handoff
 * (including after an implicit idempotent-to-plain downgrade) cannot write ahead of an earlier
 * unwritten batch on the same partition. Head release, middle expiry and split insertion are all
 * constant-time; unrelated partitions do not wait, and releasing the head wakes only the next
 * entry in that partition's queue.
 *
 * A connection gives each request a place in its write order when the request reaches it, before
 * encoding, and pushes the frames to its request queue in that order. So a batch whose earlier
 * entries all took places, unwritten, in one broker's write order before it may take the next place
 * (`mayFollow`) without waiting for their writes: that keeps several requests per partition in
 * flight, as `maxInFlightRequests` allows. Each place records whether it extends such an unbroken
 * chain, so the check looks one entry back only. The connection does not always write in push
 * order (a freed in-flight slot, the end of a throttle, a reconnect), and a chain mark can go
 * stale when an earlier entry withdraws; the write-time check (`hasBlocker`) stays the authority
 * and refuses unwritten any frame that would still write ahead of an earlier batch.
 */
class PartitionOrder {
  /** @type {Map<string, Map<number, { head: ?object, tail: ?object }>>} */
  #queues = new Map()

  /**
   * Appends a delivery to its partition's unwritten order queue.
   * @param {{ batch: { topic: string, partition: number|string } }} delivery
   * @returns {object} the entry installed on `delivery.order`
   */
  enqueue(delivery) {
    const partition = Number(delivery.batch.partition)
    const queue = this.#queueOf(delivery.batch.topic, partition)
    const entry = this.#makeEntry(delivery.batch.topic, partition, queue)
    this.#append(queue, entry)
    return entry
  }

  /**
   * Inserts `head`'s entry immediately ahead of `after` when a never-written batch is split in two.
   * @param {{ batch: { topic: string, partition: number|string } }} head
   * @param {object} after the existing entry of the second half
   * @returns {object}
   */
  insertBefore(head, after) {
    const partition = Number(head.batch.partition)
    const queue = this.#queueOf(head.batch.topic, partition)
    const entry = this.#makeEntry(head.batch.topic, partition, queue)
    if (after && !after.released && after.queue === queue) {
      const before = after.prev
      entry.prev = before
      entry.next = after
      after.prev = entry
      if (before !== null) before.next = entry
      else queue.head = entry
    } else {
      this.#append(queue, entry)
    }
    return entry
  }

  /**
   * Whether `entry` is at the head of its partition's unwritten queue (or already released).
   * @param {object|null|undefined} entry
   * @returns {boolean}
   */
  isHead(entry) {
    if (!entry || entry.released) return true
    return entry.prev === null
  }

  /**
   * Records that `attempt`'s request, which carries `entry`'s batch, holds its place in the write
   * order of `target`'s connection, and wakes the next entry, which may now follow it. The place is
   * `chained` when every earlier unwritten entry already held a chained place on `target`, so it
   * took its place behind all of them. O(1): it reads the previous entry only.
   * @param {object|null|undefined} entry
   * @param {object} attempt the request attempt that carries the batch
   * @param {object} target the broker whose connection took the request
   * @returns {void}
   */
  queued(entry, attempt, target) {
    if (!entry || entry.released) return
    const before = entry.prev?.queuedOn
    const chained = entry.prev === null || (before?.target === target && before.chained)
    entry.queuedOn = { attempt, target, chained }
    if (entry.next !== null) this.#wake(entry.next)
  }

  /**
   * Forgets `attempt`'s place for `entry`: the attempt ended or was revoked unwritten. A mark left
   * by another attempt is kept.
   * @param {object|null|undefined} entry
   * @param {object} attempt
   * @returns {void}
   */
  withdraw(entry, attempt) {
    if (entry?.queuedOn?.attempt === attempt) entry.queuedOn = null
  }

  /**
   * Whether `entry`'s batch may go out now: it is the head, or the previous entry holds a chained
   * place (see `queued`) in one broker's write order - `target`'s when given - so every earlier
   * unwritten entry took its place there first. O(1). A stale chain only leads to a refusal at the
   * write; a missing one only waits for the head.
   * @param {object|null|undefined} entry
   * @param {object} [target] the broker the batch would be sent to; any one broker when omitted
   * @returns {boolean}
   */
  mayFollow(entry, target) {
    if (this.isHead(entry)) return true
    const before = entry.prev.queuedOn
    return before !== null && before.chained && (target === undefined || before.target === target)
  }

  /**
   * Resolves once `entry` becomes the head of its partition's queue or is released, or the entry
   * just before it takes a place (see `queued`); the caller checks again what it may do.
   * @param {object|null|undefined} entry
   * @returns {Promise<void>}
   */
  waitTurn(entry) {
    if (this.isHead(entry)) return RESOLVED
    return entry.wait()
  }

  /**
   * Whether any delivery in `deliveries` has an earlier unreleased entry ahead of it on its
   * partition.
   * @param {object[]} deliveries
   * @returns {boolean}
   */
  hasBlocker(deliveries) {
    for (const delivery of deliveries) {
      if (!this.isHead(delivery.order)) return true
    }
    return false
  }

  /**
   * Releases a delivery's place (on first write or terminal settlement) in O(1) time and wakes the
   * next head when this entry was at the front of its partition's queue.
   * @param {object|null|undefined} entry
   * @returns {void}
   */
  release(entry) {
    if (!entry || entry.released) return
    entry.released = true
    const { queue, prev, next } = entry
    entry.queue = null
    entry.prev = null
    entry.next = null
    entry.queuedOn = null
    let nextHead = null
    if (prev !== null) prev.next = next
    else {
      queue.head = next
      nextHead = next
    }
    if (next !== null) next.prev = prev
    else queue.tail = prev
    if (queue.head === null) {
      const byPartition = this.#queues.get(entry.topic)
      byPartition?.delete(entry.partition)
      if (byPartition?.size === 0) this.#queues.delete(entry.topic)
    }
    this.#wake(entry)
    if (nextHead !== null) this.#wake(nextHead)
  }

  /**
   * @param {{ head: ?object, tail: ?object }} queue
   * @param {object} entry
   * @returns {void}
   */
  #append(queue, entry) {
    if (queue.tail === null) {
      queue.head = entry
      queue.tail = entry
    } else {
      entry.prev = queue.tail
      queue.tail.next = entry
      queue.tail = entry
    }
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {{ head: ?object, tail: ?object }}
   */
  #queueOf(topic, partition) {
    let byPartition = this.#queues.get(topic)
    if (byPartition === undefined) {
      byPartition = new Map()
      this.#queues.set(topic, byPartition)
    }
    let queue = byPartition.get(partition)
    if (queue === undefined) {
      queue = { head: null, tail: null }
      byPartition.set(partition, queue)
    }
    return queue
  }

  /**
   * Creates one unlinkable queue entry for `(topic, partition)`.
   *
   * Its `wait()` method returns a Promise that resolves once the entry becomes the head of its
   * partition's queue, is released, or the entry before it takes a place, whichever comes first.
   * It returns a shared resolved Promise immediately when already at the head or released,
   * allocates at most one pending Promise per wait cycle, and clears its resolver references when
   * woken.
   * @param {string} topic
   * @param {number} partition
   * @param {{ head: ?object, tail: ?object }} queue
   * @returns {object}
   */
  #makeEntry(topic, partition, queue) {
    return {
      topic,
      partition,
      queue,
      prev: null,
      next: null,
      released: false,
      /**
       * @type {{ attempt: object, target: object, chained: boolean }|null} the write order holding
       *   its request, and whether every earlier entry took its place there first
       */
      queuedOn: null,
      done: null,
      wake: null,
      /**
       * Waits until this entry becomes head, is released, or the entry before it takes a place.
       * @returns {Promise<void>}
       */
      wait() {
        if (this.released || this.prev === null) return RESOLVED
        if (this.done === null) {
          this.done = new Promise((resolve) => {
            this.wake = resolve
          })
        }
        return this.done
      },
    }
  }

  /**
   * Resolves and clears any pending waiter on `entry`.
   * @param {object} entry
   * @returns {void}
   */
  #wake(entry) {
    const { wake } = entry
    entry.done = null
    entry.wake = null
    wake?.()
  }
}

module.exports = PartitionOrder
