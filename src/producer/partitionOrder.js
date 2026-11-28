const RESOLVED = Promise.resolve()

/**
 * Per-partition unwritten transmission order shared across both the idempotent and plain send
 * paths of a producer. Each batch enters in handoff order and holds its place until its first
 * attempt is written or it settles terminally, so a later plain handoff (including after an
 * implicit idempotent-to-plain downgrade) cannot write ahead of an earlier unwritten batch on the
 * same partition. Unrelated partitions do not wait, and releasing the head wakes only the next
 * entry in that partition's queue.
 */
class PartitionOrder {
  /** @type {Map<string, Map<number, object[]>>} */
  #queues = new Map()

  /**
   * Appends a delivery to its partition's unwritten order queue.
   * @param {{ batch: { topic: string, partition: number|string } }} delivery
   * @returns {object} the entry installed on `delivery.order`
   */
  enqueue(delivery) {
    const partition = Number(delivery.batch.partition)
    const entry = this.#makeEntry(delivery.batch.topic, partition)
    this.#queueOf(delivery.batch.topic, partition).push(entry)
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
    const entry = this.#makeEntry(head.batch.topic, partition)
    const queue = this.#queueOf(head.batch.topic, partition)
    const index = queue.indexOf(after)
    if (index >= 0) queue.splice(index, 0, entry)
    else queue.push(entry)
    return entry
  }

  /**
   * Whether `entry` is at the head of its partition's unwritten queue (or already released).
   * @param {object|null|undefined} entry
   * @returns {boolean}
   */
  isHead(entry) {
    if (!entry || entry.released) return true
    const queue = this.#queues.get(entry.topic)?.get(entry.partition)
    return !queue || queue.length === 0 || queue[0] === entry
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
   * The unwritten heads blocking any delivery in `deliveries`, or an empty array when every
   * delivery is at the head of its partition (or has already released its place).
   * @param {object[]} deliveries
   * @returns {object[]}
   */
  blockersOf(deliveries) {
    const blockers = []
    for (const delivery of deliveries) {
      const entry = delivery.order
      if (!entry || entry.released) continue
      const queue = this.#queues.get(entry.topic)?.get(entry.partition)
      if (queue && queue.length > 0 && queue[0] !== entry && !blockers.includes(queue[0])) {
        blockers.push(queue[0])
      }
    }
    return blockers
  }

  /**
   * Releases a delivery's place (on first write or terminal settlement) and wakes the next head
   * when this entry was at the front of its partition's queue.
   * @param {object|null|undefined} entry
   * @returns {void}
   */
  release(entry) {
    if (!entry || entry.released) return
    entry.released = true
    const byPartition = this.#queues.get(entry.topic)
    const queue = byPartition?.get(entry.partition)
    let nextHead = null
    if (queue) {
      const index = queue.indexOf(entry)
      if (index >= 0) queue.splice(index, 1)
      if (queue.length === 0) {
        byPartition.delete(entry.partition)
        if (byPartition.size === 0) this.#queues.delete(entry.topic)
      } else if (index === 0) {
        nextHead = queue[0]
      }
    }
    this.#wake(entry)
    if (nextHead !== null) this.#wake(nextHead)
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {object[]}
   */
  #queueOf(topic, partition) {
    let byPartition = this.#queues.get(topic)
    if (byPartition === undefined) {
      byPartition = new Map()
      this.#queues.set(topic, byPartition)
    }
    let queue = byPartition.get(partition)
    if (queue === undefined) {
      queue = []
      byPartition.set(partition, queue)
    }
    return queue
  }

  /**
   * @param {string} topic
   * @param {number} partition
   * @returns {object}
   */
  #makeEntry(topic, partition) {
    return {
      topic,
      partition,
      released: false,
      done: null,
      wake: null,
      wait() {
        if (this.released) return RESOLVED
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
