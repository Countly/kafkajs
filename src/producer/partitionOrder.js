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
 * A connection writes its queued frames first in, first out. So a batch whose earlier entries all
 * sit, unwritten, in one broker's write queue may be queued there behind them (`mayFollow`) without
 * waiting for their writes: that keeps several requests per partition in flight, as
 * `maxInFlightRequests` allows. While the earlier entries are still being handed to a connection
 * (`handed`), a later one may wait for them to be queued rather than for their answers
 * (`aheadHanded`). The write-time check (`hasBlocker`) stays the authority: a frame that would
 * still write ahead of an earlier batch is refused unwritten.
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
   * Records that `attempt`'s frame, which carries `entry`'s batch, is held in `target`'s write
   * queue behind earlier frames, and wakes the later entries that may now follow it.
   * @param {object|null|undefined} entry
   * @param {object} attempt the request attempt that carries the batch
   * @param {object} target the broker whose connection queued the frame
   * @returns {void}
   */
  queued(entry, attempt, target) {
    if (!entry || entry.released) return
    entry.queuedOn = { attempt, target }
    this.#wakeFollowers(entry.next)
  }

  /**
   * Records that `attempt` is handing `entry`'s batch to a connection: its frame is on its way to
   * a write queue, or already there.
   * @param {object|null|undefined} entry
   * @param {object} attempt
   * @returns {void}
   */
  handed(entry, attempt) {
    if (entry && !entry.released) entry.handedBy = attempt
  }

  /**
   * Forgets `attempt`'s hand-off and queued frame for `entry`: the attempt ended or was revoked
   * unwritten. Marks left by another attempt are kept.
   * @param {object|null|undefined} entry
   * @param {object} attempt
   * @returns {void}
   */
  withdraw(entry, attempt) {
    if (!entry || (entry.handedBy !== attempt && entry.queuedOn?.attempt !== attempt)) return
    if (entry.handedBy === attempt) entry.handedBy = null
    if (entry.queuedOn?.attempt === attempt) entry.queuedOn = null
    for (let later = entry.next; later !== null; later = later.next) this.#wake(later)
  }

  /**
   * Whether every earlier unwritten entry of `entry`'s partition is being handed to a connection,
   * so `entry` may soon follow them (`mayFollow`) without waiting for their answers.
   * @param {object|null|undefined} entry
   * @returns {boolean}
   */
  aheadHanded(entry) {
    if (this.isHead(entry)) return false
    for (let prev = entry.prev; prev !== null; prev = prev.prev) {
      if (prev.handedBy === null) return false
    }
    return true
  }

  /**
   * Whether `entry`'s batch may go out now: it is the head, or every earlier unwritten entry of
   * its partition is held in a write queue - `target`'s when given, so the connection writes them
   * first.
   * @param {object|null|undefined} entry
   * @param {object} [target] the broker the batch would be sent to; any broker when omitted
   * @returns {boolean}
   */
  mayFollow(entry, target) {
    if (this.isHead(entry)) return true
    for (let prev = entry.prev; prev !== null; prev = prev.prev) {
      if (prev.queuedOn === null) return false
      if (target !== undefined && prev.queuedOn.target !== target) return false
    }
    return true
  }

  /**
   * Resolves once `entry` becomes the head of its partition's queue or is released, once it may
   * follow the entries ahead of it (`mayFollow`), or once an attempt ahead of it ends unwritten
   * (`withdraw`); the caller checks again what it may do.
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
    entry.handedBy = null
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
    this.#wakeFollowers(next)
  }

  /**
   * Wakes the entries from `from` on that may now follow (`mayFollow`), up to the first one whose
   * frame is not queued: no entry behind it can follow before it does.
   * @param {object|null} from
   * @returns {void}
   */
  #wakeFollowers(from) {
    for (let entry = from; entry !== null; entry = entry.next) {
      if (this.mayFollow(entry)) this.#wake(entry)
      if (entry.queuedOn === null) break
    }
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
   * Its `wait()` method returns a Promise that resolves once the entry either becomes the head of
   * its partition's queue, is released, or an earlier entry is queued (whichever comes first). It
   * returns a shared resolved
   * Promise immediately when already at the head or released, allocates at most one pending Promise
   * per wait cycle, and clears its resolver references when woken.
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
      /** @type {{ attempt: object, target: object }|null} the write queue holding its frame */
      queuedOn: null,
      /** @type {object|null} the attempt handing its batch to a connection */
      handedBy: null,
      done: null,
      wake: null,
      /**
       * Waits until this entry becomes head or is released.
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
