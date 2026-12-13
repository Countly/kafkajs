const { KafkaJSError } = require('../errors')
const { MAX_DELAY } = require('../producer/deadline')
const handlerContext = require('./handlerContext')
const { consumerStoppingError } = require('./rebalanceErrorContract')

/**
 * How a join window ended for the calls it held: `applied` when the round reached its SyncGroup
 * assignment, otherwise the round's failure when it had one.
 * @typedef {{ applied: boolean, error?: Error|null }} JoinWindowEnd
 */

/**
 * Where a coordinator request of the membership comes from, which decides what the window does
 * with it (`JoinWindow#admit`):
 * - `round`: the round's own requests (JoinGroup, SyncGroup, LeaveGroup) and a rebalance
 *   listener's, which runs inside the round after its SyncGroup: always sent;
 * - `beat`: a heartbeat, the timer's or a handler's, which share one request: always sent; one
 *   admitted before the round's JoinGroup is drained only until it is written (`CoordinatorLookup`),
 *   so none is written after that JoinGroup and waits behind it on the coordinator's connection;
 * - `user`: `commitOffsets()`, `commitOffsetsIfNecessary()` and `committed()`: refused until the
 *   round knows its assignment; the caller waits for that (`whenReleased`);
 * - `loop`: the fetch loop's own work and `position()`: a seek's or reset's commit, an offset
 *   resolution; refused until the round has applied its assignment, and never waited for here;
 * - `auto`: an automatic commit: refused as `loop`, and owes the window's one flush.
 * @typedef {'round'|'beat'|'user'|'loop'|'auto'} RequestOrigin
 */

/** The answer of a wait the window did not need: nothing was held. */
const UNHELD = Object.freeze({ applied: true })

/**
 * Refuses, unwritten, a coordinator request the join window does not admit (`JoinWindow#admit`).
 */
class JoinWindowDeferral extends KafkaJSError {
  constructor() {
    super('Deferred until the rebalance round has applied its assignment', { retriable: false })
    this.name = 'JoinWindowDeferral'
  }
}

/**
 * A refusal check a held call registers: called with the revoked `topic|partition` keys once the
 * round knows them; an error it returns rejects the call at once.
 * @callback HeldRefusal
 * @param {Set<string>} revoked
 * @returns {Error|null}
 */

/**
 * Moves a commit sent under the old ownership to the ownership the round renews; called with the
 * revoked `topic|partition` keys and the ownership identity the round renewed from, at the renewal.
 * @callback Adoption
 * @param {Set<string>} revoked
 * @param {number} [from] undefined when no round renewed since the last `begin`
 * @returns {void}
 */

/**
 * @typedef {object} Waiter
 * @property {'release'|'end'} until
 * @property {HeldRefusal} [refuse]
 * @property {string} [own] the calling handler's batch `topic|partition`; `end` waits only
 * @property {(end: JoinWindowEnd) => void} resolve
 * @property {(error: Error) => void} reject
 */

/**
 * The classic cooperative join window: from the JoinGroup a round sends until the round has
 * applied the SyncGroup assignment it received, the group's generation is moving, so no request
 * but the round's own goes to the coordinator. This is the Java client's `generationIfStable()`
 * rule and franz-go's `noCommitDuringJoinAndSync` lock. It is the one owner of that state:
 *
 * ```
 *   idle ──begin──▶ open ──release──▶ released ──end──▶ idle
 *          (drain)   JoinGroup sent    assignment known    applied, refused, failed or lost
 * ```
 *
 * Every coordinator request of the membership passes `admit` with its origin (`RequestOrigin`).
 * `begin` waits (`drain`) for the requests admitted before it, so none is written after the round's
 * JoinGroup. Inside the window nothing waits but user calls, on the one wait list (`wait`), and
 * every wait ends at the latest on the round's end, a stop, or the revoke its refusal names:
 * `release` comes before the round waits for any handler or listener, and an `end` wait from a
 * handler whose own partition the round revokes is refused instead of waiting, so a handler that
 * waits here can never be what the round waits for.
 *
 * One caller-side check is left outside the gate: the handler's `heartbeat()` skips while the
 * window is active (`Runner#heartbeat`). It shares one request with the timer's beat, which keeps
 * the membership alive through the round, so the gate cannot refuse the one and not the other.
 *
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 * @see https://github.com/twmb/franz-go/blob/master/pkg/kgo/consumer_group.go
 */
class JoinWindow {
  /**
   * @param {object} [options]
   * @param {number} [options.drainTimeout=30000] how long `begin`'s drain waits at most
   * @param {() => Promise<void>} [options.flush] commits what the skipped automatic commits left
   *   resolved; never rejects
   * @param {object|null} [options.runIdentity] the run whose handlers `wait` refuses when the round
   *   revokes their partition; the handler store is process-wide, so another consumer's is not
   */
  constructor({ drainTimeout = 30000, flush = async () => {}, runIdentity = null } = {}) {
    this.drainTimeout = drainTimeout
    this.flush = flush
    this.runIdentity = runIdentity
    /** @type {'idle'|'open'|'released'} */
    this.phase = 'idle'
    /** @type {Set<Waiter>} in call order */
    this.waiters = new Set()
    /** @type {Adoption[]} */
    this.adoptions = []
    /** Whether the round has renewed its ownership. */
    this.isRenewed = false
    /** @type {number|undefined} the ownership identity the last renewal since `begin` replaced */
    this.renewedFrom = undefined
    /** @type {Set<string>} the `topic|partition` keys the round revokes */
    this.revoked = new Set()
    /** Whether an automatic commit was skipped, so the window owes one flush when applied. */
    this.owed = false
    /**
     * The `topic|partition` keys whose out-of-range reset waits for the end; their partitions are
     * gated meanwhile, and the next Fetch after the end sees the out-of-range answer again.
     * @type {Set<string>}
     */
    this.resets = new Set()
    /** @type {Error|null} set by `stop`: every wait is refused with it until `resume` */
    this.stopError = null
    /** Requests admitted and not settled yet, which `begin`'s drain waits for. */
    this.inFlight = 0
    /** @type {Set<() => void>} */
    this.drains = new Set()
  }

  /** @returns {boolean} whether a round is between its JoinGroup and the end of its apply */
  get active() {
    return this.phase !== 'idle'
  }

  /**
   * @param {RequestOrigin} origin
   * @returns {boolean} whether a request of that origin may be sent now
   */
  admits(origin) {
    if (this.phase === 'idle' || origin === 'round' || origin === 'beat') return true
    return origin === 'user' && this.phase === 'released'
  }

  /**
   * The gate every coordinator request of the membership passes before anything is written.
   * @param {RequestOrigin} [origin='loop']
   * @returns {(() => void)|null} ends the request's admission once it settled; null for the round's
   *   own, which nothing waits for
   * @throws {JoinWindowDeferral} when the window does not admit it
   */
  admit(origin = 'loop') {
    if (origin === 'round') return null
    if (!this.admits(origin)) {
      if (origin === 'auto') this.owed = true
      throw new JoinWindowDeferral()
    }
    this.inFlight += 1
    let settled = false
    return () => {
      if (settled) return
      settled = true
      this.inFlight -= 1
      if (this.inFlight === 0) this.settleDrains()
    }
  }

  /**
   * Opens the window: the round is about to send its JoinGroup, once `drain` resolves.
   * @returns {void}
   */
  begin() {
    this.phase = 'open'
    this.isRenewed = false
    this.renewedFrom = undefined
    this.revoked = new Set()
  }

  /**
   * Waits until no admitted request is in flight, at most `drainTimeout`: one admitted before
   * `begin` is written before the round's JoinGroup. Such a request waits only for the coordinator,
   * never for the round.
   * @returns {Promise<void>} never rejects
   */
  drain() {
    if (this.inFlight === 0) return Promise.resolve()
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer)
        this.drains.delete(done)
        resolve()
      }
      const timer = setTimeout(done, Math.min(this.drainTimeout, MAX_DELAY))
      this.drains.add(done)
    })
  }

  /**
   * The one wait of the window. Resolves with how the wait ended: on `release` for a `release`
   * waiter, and on `end` for any; at once when nothing holds it. Rejects with the `refuse` error
   * once the round revokes what the caller cannot keep, with the stop error when it would wait, or
   * with `fence`'s. An `end` wait from a handler of this run whose own batch partition the round
   * revokes is refused, with `CONSUMER_STOPPING` unless `refuse` names an error: the round waits for
   * that handler before it ends. A `release` wait is not: the release comes before that handler wait.
   * @param {object} [options]
   * @param {'release'|'end'} [options.until='release']
   * @param {HeldRefusal} [options.refuse]
   * @param {{ register: (cancel: (error: Error) => void) => () => void }} [options.fence] the
   *   caller's lifetime
   * @returns {Promise<JoinWindowEnd>}
   */
  wait({ until = 'release', refuse, fence } = {}) {
    const batch = handlerContext.current()
    const own =
      until === 'end' && this.runIdentity && batch?.runIdentity === this.runIdentity
        ? `${batch.topic}|${batch.partition}`
        : undefined
    const refusal = this.refusalOf(refuse, own)
    if (refusal) return Promise.reject(refusal)
    if (!this.holds(until)) return Promise.resolve(UNHELD)
    if (this.stopError) return Promise.reject(this.stopError)
    return new Promise((resolve, reject) => {
      let unlink = () => {}
      const settle = (action) => (value) => {
        unlink()
        this.waiters.delete(waiter)
        action(value)
      }
      /** @type {Waiter} */
      const waiter = { until, refuse, own, resolve: settle(resolve), reject: settle(reject) }
      this.waiters.add(waiter)
      if (fence) unlink = fence.register(waiter.reject)
    })
  }

  /**
   * Runs a user request once the round knows its assignment: waits while the window is open, and
   * again when a window opened before the request was written (`JoinWindowDeferral`).
   * @template T
   * @param {(end: JoinWindowEnd) => Promise<T>} send called with how the wait ended
   * @param {{ refuse?: HeldRefusal, fence?: { register: (cancel: (error: Error) => void) => () => void } }} [options]
   *   as for `wait`
   * @returns {Promise<T>}
   */
  async whenReleased(send, { refuse, fence } = {}) {
    for (;;) {
      const end = await this.wait({ until: 'release', refuse, fence })
      try {
        return await send(end)
      } catch (error) {
        if (!(error instanceof JoinWindowDeferral)) throw error
      }
    }
  }

  /**
   * Lets the calls held until the release go, in call order: the round knows its assignment and
   * what it revokes. A held call whose refusal names a revoked partition is rejected instead.
   * @param {Array<{ topic: string, partitions: number[] }>} revoked
   * @returns {void}
   */
  release(revoked) {
    if (this.phase !== 'open') return
    for (const { topic, partitions } of revoked) {
      for (const partition of partitions) this.revoked.add(`${topic}|${partition}`)
    }
    this.phase = 'released'
    for (const waiter of [...this.waiters]) {
      const refusal = this.refusalOf(waiter.refuse, waiter.own)
      if (refusal) waiter.reject(refusal)
      else if (waiter.until === 'release') waiter.resolve(UNHELD)
    }
  }

  /**
   * Has `adoption` run when the round renews its ownership, or at once when it already did or no
   * round is open.
   * @param {Adoption} adoption
   * @returns {void}
   */
  adopt(adoption) {
    if (this.active && !this.isRenewed) this.adoptions.push(adoption)
    else adoption(this.revoked, this.renewedFrom)
  }

  /**
   * Runs the adoptions: the round has just renewed its ownership.
   * @param {number} from the ownership identity the renewal replaced
   * @returns {void}
   */
  renewed(from) {
    if (!this.active) return
    this.isRenewed = true
    this.renewedFrom = from
    const { adoptions } = this
    this.adoptions = []
    for (const adoption of adoptions) adoption(this.revoked, from)
  }

  /**
   * Defers one partition's out-of-range reset to after the window, while it is open.
   * @param {string} key `topic|partition`
   * @returns {boolean} whether it was deferred: false once the window has closed
   */
  deferReset(key) {
    if (this.active) this.resets.add(key)
    return this.active
  }

  /**
   * Closes the window: ends every wait with `end`, drops the deferred resets and, when the round
   * applied, runs the owed flush. A no-op once closed.
   * @param {JoinWindowEnd} end
   * @returns {Promise<void>|null} the owed flush; null when nothing is owed
   */
  end(end) {
    if (!this.active) return null
    this.phase = 'idle'
    for (const waiter of [...this.waiters]) waiter.resolve(end)
    this.adoptions = []
    this.resets.clear()
    this.settleDrains()
    const { owed } = this
    this.owed = false
    return end.applied && owed ? this.flush() : null
  }

  /**
   * Refuses every held call, and any later wait, with `error`: the consumer is stopping, so nothing
   * waits for the round. The window itself stays open until the round ends.
   * @param {Error} error
   * @returns {void}
   */
  stop(error) {
    this.stopError = error
    for (const waiter of [...this.waiters]) waiter.reject(error)
  }

  /**
   * Lets waits hold again: a new run has started.
   * @returns {void}
   */
  resume() {
    this.stopError = null
  }

  /**
   * @private
   * @param {'release'|'end'} until
   * @returns {boolean} whether a wait for `until` has to wait now
   */
  holds(until) {
    return this.phase === 'open' || (until === 'end' && this.phase === 'released')
  }

  /**
   * @private
   * @param {HeldRefusal} [refuse]
   * @param {string} [own] the calling handler's batch `topic|partition`
   * @returns {Error|null} what `refuse` returns, or throws, for the revoked keys known so far;
   *   else `CONSUMER_STOPPING` when they hold `own`
   */
  refusalOf(refuse, own) {
    if (this.revoked.size === 0 || this.phase === 'idle') return null
    try {
      const refusal = refuse?.(this.revoked)
      if (refusal) return refusal
    } catch (error) {
      return error
    }
    return own !== undefined && this.revoked.has(own) ? consumerStoppingError() : null
  }

  /**
   * @private
   * @returns {void}
   */
  settleDrains() {
    for (const done of [...this.drains]) done()
  }
}

module.exports = JoinWindow
module.exports.JoinWindowDeferral = JoinWindowDeferral
