/** How long a topic's partitioner state lives without a keyless record, in ms. */
const IDLE_MS = 300000
/** How many topics may hold state before creating one first sweeps the idle ones. */
const SWEEP_AT = 64

/**
 * A partitioner's per-topic state, dropped once a topic has been idle for longer than `IDLE_MS`.
 * Creating an entry sweeps when the map has doubled since the last sweep (at least `SWEEP_AT`),
 * so a burst of new topics costs O(1) amortized per topic and the map holds at most
 * `max(SWEEP_AT, 2 × the entries the last sweep kept)`.
 * @template {{ usedAt: number }} T
 */
class IdleTopics {
  constructor() {
    /** @type {Map<string, T>} */
    this.entries = new Map()
    this.sweepAt = SWEEP_AT
  }

  /**
   * @param {string} topic
   * @returns {T|undefined}
   */
  get(topic) {
    return this.entries.get(topic)
  }

  /**
   * Adds a topic's entry, first sweeping the idle ones when the map has reached `sweepAt`.
   * @param {string} topic
   * @param {T} entry its `usedAt` is the caller's to keep current
   * @param {number} now `Date.now()`
   * @returns {T} `entry`
   */
  add(topic, entry, now) {
    if (this.entries.size >= this.sweepAt) {
      for (const [name, { usedAt }] of this.entries) {
        if (now - usedAt > IDLE_MS) this.entries.delete(name)
      }
      this.sweepAt = Math.max(SWEEP_AT, 2 * this.entries.size)
    }
    this.entries.set(topic, entry)
    return entry
  }
}

module.exports = IdleTopics
