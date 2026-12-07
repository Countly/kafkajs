const REAL = Symbol.for('kafkajs:test:real-originals')
const GUARD = Symbol.for('kafkajs:test:harness-guard')
const CLOCK_PATCH = Symbol.for('kafkajs:test:telemetry-clock')

const TIMER_NAMES = [
  'setTimeout',
  'clearTimeout',
  'setInterval',
  'clearInterval',
  'setImmediate',
  'clearImmediate',
  'queueMicrotask',
]

/** @returns {Array<[object, string]>} every global the test harness or fake timers may replace */
const defaultSlots = () => [
  [Date, 'now'],
  [process, 'hrtime'],
  [process.hrtime, 'bigint'],
  [globalThis.performance, 'now'],
  ...TIMER_NAMES.map((name) => [globalThis, name]),
]

/**
 * Keeps one worker's global clocks and timers from outliving the test that replaced them. The real
 * values are remembered on their owners, because `process.hrtime` and `performance` are shared by
 * every spec file of a Jest worker: a guard created after a leak still restores the real ones.
 */
class HarnessGuard {
  /**
   * @param {Array<[object, string]>} [slots] owner and property pairs to guard
   * @returns {HarnessGuard} a guard with no tracked work
   */
  constructor(slots = defaultSlots()) {
    this.live = new Set()
    this.slots = slots.map(([owner, key]) => HarnessGuard.remember(owner, key))
  }

  /**
   * @param {object} owner object holding the property @param {string} key property name
   * @returns {{owner: object, key: string, real: {own?: PropertyDescriptor, value: *}}} the slot,
   *   with the real value taken at the first sighting only
   */
  static remember(owner, key) {
    if (!Object.hasOwn(owner, REAL)) {
      Object.defineProperty(owner, REAL, { value: new Map(), configurable: true })
    }
    const reals = owner[REAL]
    if (!reals.has(key)) {
      reals.set(key, { own: Object.getOwnPropertyDescriptor(owner, key), value: owner[key] })
    }
    return { owner, key, real: reals.get(key) }
  }

  /**
   * @param {{dispose: function(number): Promise<void>}} work a round that must be disposed once its
   *   test is over
   * @returns {void}
   */
  track(work) {
    this.live.add(work)
  }

  /** @param {object} work work that disposed itself @returns {void} */
  release(work) {
    this.live.delete(work)
  }

  /**
   * Puts the real value back on every slot that differs. Safe to repeat.
   * @param {boolean} [harnessOnly=false] restore only clocks installed by the telemetry harness, so
   *   spies and fake timers owned by the running spec stay in place
   * @returns {void}
   */
  restoreGlobals(harnessOnly = false) {
    for (const { owner, key, real } of this.slots) {
      const current = owner[key]
      if (current === real.value) continue
      if (harnessOnly && !current?.[CLOCK_PATCH]) continue
      if (real.own) Object.defineProperty(owner, key, real.own)
      else delete owner[key]
    }
  }

  /**
   * Disposes tracked work its test left behind. A failure is dropped: the test that owned the work
   * has already ended and the caller still has to restore the globals.
   * @param {number} [timeout=10000] real cleanup budget per item in milliseconds
   * @returns {Promise<void>}
   */
  async disposeLive(timeout = 10000) {
    for (const work of [...this.live]) {
      this.live.delete(work)
      try {
        await work.dispose(timeout)
      } catch {
        // best effort; the globals are restored next
      }
    }
  }

  /** @returns {Promise<void>} cleans up after one test, however it ended */
  async afterTest() {
    await this.disposeLive()
    this.restoreGlobals(true)
  }

  /** @returns {Promise<void>} cleans up after one spec file, restoring every guarded global */
  async afterFile() {
    await this.disposeLive()
    this.restoreGlobals()
  }
}

/** @returns {HarnessGuard} the guard of the current Jest file, created on first use */
const harnessGuard = () => (globalThis[GUARD] ??= new HarnessGuard())

module.exports = { CLOCK_PATCH, HarnessGuard, harnessGuard }
