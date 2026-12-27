/** How long a topic's partitioner state lives without a keyless record, in ms. */
const IDLE_MS = 300000
/** How many topics may hold state before creating one first sweeps the idle ones. */
const SWEEP_AT = 64

/**
 * A partitioner's per-topic state, dropped once a topic has been idle for longer than `IDLE_MS`.
 * Creating an entry while at least `SWEEP_AT` are held sweeps the idle ones when the map has
 * doubled since the last sweep, or when more than `IDLE_MS` has passed since it. A burst of new
 * topics so costs O(1) amortized per topic, the map holds at most
 * `max(SWEEP_AT, 2 × the entries the last sweep kept)`, and what a burst leaves is dropped at the
 * first new topic more than `IDLE_MS` after the last sweep.
 * @template {{ usedAt: number }} T
 */
class IdleTopics {
  /** Starts empty; the first sweep runs when the `SWEEP_AT`-th entry is held. */
  constructor() {
    /** @type {Map<string, T>} */
    this.entries = new Map()
    /** The size at which creating an entry sweeps, whatever the time. */
    this.sweepAt = SWEEP_AT
    /** When the last sweep ran, in `performance.now()` ms. */
    this.sweptAt = 0
  }

  /**
   * @param {string} topic
   * @returns {T|undefined}
   */
  get(topic) {
    return this.entries.get(topic)
  }

  /**
   * Adds a topic's entry, first sweeping the idle ones when the map has reached `sweepAt`, or
   * holds at least `SWEEP_AT` and the last sweep is more than `IDLE_MS` old.
   * @param {string} topic
   * @param {T} entry its `usedAt` is the caller's to keep current
   * @param {number} now `performance.now()`
   * @returns {T} `entry`
   */
  add(topic, entry, now) {
    const size = this.entries.size
    if (size >= this.sweepAt || (size >= SWEEP_AT && now - this.sweptAt > IDLE_MS)) {
      for (const [name, { usedAt }] of this.entries) {
        if (now - usedAt > IDLE_MS) this.entries.delete(name)
      }
      this.sweepAt = Math.max(SWEEP_AT, 2 * this.entries.size)
      this.sweptAt = now
    }
    this.entries.set(topic, entry)
    return entry
  }
}

module.exports = IdleTopics
