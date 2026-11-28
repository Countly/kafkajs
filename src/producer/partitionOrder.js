const RESOLVED = Promise.resolve()

/**
 * Per-partition unwritten transmission order shared across both the idempotent and plain send
 * paths of a producer. Each batch enters in handoff order as a doubly-linked entry and holds its
 * place until its first attempt is written or it settles terminally, so a later plain handoff
 * (including after an implicit idempotent-to-plain downgrade) cannot write ahead of an earlier
 * unwritten batch on the same partition. Head release, middle expiry and split insertion are all
 * constant-time; unrelated partitions do not wait, and releasing the head wakes only the next
 * entry in that partition's queue.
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
   * Resolves once `entry` becomes the head of its partition's queue or is released.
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
    let nextHead = null
    if (queue !== null) {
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
   * Its `wait()` method returns a Promise that resolves once the entry either becomes the head of
   * its partition's queue or is released (whichever comes first). It returns a shared resolved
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
