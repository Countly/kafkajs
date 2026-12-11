const { KafkaJSError } = require('../errors')

/**
 * How a join window ended for the commits it held: `applied` when the round reached its SyncGroup
 * assignment, otherwise the round's failure when it had one.
 * @typedef {{ applied: boolean, error?: Error|null }} JoinWindowEnd
 */

/**
 * Refuses, unwritten, the commit of a seek or offset reset that would be written while a join
 * window is open; the caller puts the seek or reset back until the window has closed.
 */
class JoinWindowDeferral extends KafkaJSError {
  constructor() {
    super('Deferred until the rebalance round has applied its assignment', { retriable: false })
    this.name = 'JoinWindowDeferral'
  }
}

/**
 * A refusal check a held commit registers: called once the round knows what it revokes, with the
 * revoked `topic|partition` keys; an error it returns rejects the held commit at once.
 * @callback HeldRefusal
 * @param {Set<string>} revoked
 * @returns {Error|null}
 */

/**
 * Moves a commit sent under the old ownership to the ownership the round renews; called with the
 * revoked `topic|partition` keys at the renewal.
 * @callback Adoption
 * @param {Set<string>} revoked
 * @returns {void}
 */

/**
 * The classic cooperative join window: from the JoinGroup a round sends until the SyncGroup
 * assignment it receives is known, the group's generation is moving, so no commit is sent. This
 * is the Java client's `generationIfStable()` rule and franz-go's `noCommitDuringJoinAndSync` lock.
 *
 * Other commits wait (`wait`) until the round knows its assignment (`release`), which is before
 * the round waits for any handler or calls any rebalance listener: user code there may itself wait
 * for a commit the window held. A held commit's refusal check runs at that moment too, so a commit
 * that names a revoked partition is rejected rather than sent. A commit let go before the round
 * renews its ownership is moved to the renewed one (`adopt`, `renewed`).
 *
 * Automatic commits are skipped (their offsets stay resolved) until the round has applied its
 * assignment (`end`), which then runs the one flush they owe. A seek or an out-of-range reset waits
 * for `end` too, its partition gated (`JoinWindowDeferral`).
 *
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 * @see https://github.com/twmb/franz-go/blob/master/pkg/kgo/consumer_group.go
 */
class JoinWindow {
  constructor() {
    /** Whether a round is between its JoinGroup and its applied assignment. */
    this.active = false
    /** Whether other commits still wait: the round does not know its assignment yet. */
    this.holding = false
    /** Whether the round has renewed its ownership. */
    this.isRenewed = false
    /** @type {Array<{ resolve: Function, reject: Function, refuse?: HeldRefusal }>} */
    this.waiters = []
    /** @type {Adoption[]} */
    this.adoptions = []
    /** @type {Set<string>} the `topic|partition` keys the round revokes */
    this.revoked = new Set()
    /** @type {(() => Promise<void>)|null} the flush owed by a skipped automatic commit */
    this.flush = null
    /**
     * The `topic|partition` keys whose out-of-range reset waits for `end`; their partitions are
     * gated meanwhile, and the next Fetch after `end` sees the out-of-range answer again.
     * @type {Set<string>}
     */
    this.resets = new Set()
    /** @type {Error|null} set by `stop`: every wait is refused with it until `resume` */
    this.stopError = null
  }

  /**
   * Refuses every held commit and read, and any later one, with `error`: the consumer is stopping,
   * so nothing waits for the round.
   * @param {Error} error
   * @returns {void}
   */
  stop(error) {
    this.stopError = error
    const { waiters } = this
    this.waiters = []
    for (const { reject } of waiters) reject(error)
  }

  /**
   * Lets waits hold again: a new run has started.
   * @returns {void}
   */
  resume() {
    this.stopError = null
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
   * Opens the window: the round is about to send its JoinGroup.
   * @returns {void}
   */
  begin() {
    this.active = true
    this.holding = true
    this.isRenewed = false
    this.revoked = new Set()
  }

  /**
   * Records a skipped automatic commit; the first one of a window keeps `flush`.
   * @param {() => Promise<void>} flush commits what the skipped commits left resolved; never rejects
   * @returns {void}
   */
  skip(flush) {
    this.flush ??= flush
  }

  /**
   * Waits for the round to know its assignment.
   * @param {HeldRefusal} [refuse] the held commit's refusal check
   * @returns {Promise<JoinWindowEnd>} resolves on `release` or `end`; rejects with `refuse`'s
   *   error when the round revokes a partition the commit cannot keep, or with the `stop` error
   */
  wait(refuse) {
    if (this.stopError) return Promise.reject(this.stopError)
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject, refuse })
    })
  }

  /**
   * Tells the held commits what the round revokes, rejecting those that cannot keep it.
   * @param {Array<{ topic: string, partitions: number[] }>} revoked
   * @returns {void}
   */
  revoke(revoked) {
    if (!this.active) return
    for (const { topic, partitions } of revoked) {
      for (const partition of partitions) this.revoked.add(`${topic}|${partition}`)
    }
    if (this.revoked.size === 0) return
    this.waiters = this.waiters.filter(({ reject, refuse }) => {
      let refusal = null
      try {
        refusal = refuse?.(this.revoked) ?? null
      } catch (error) {
        refusal = error
      }
      if (refusal) reject(refusal)
      return !refusal
    })
  }

  /**
   * Lets the held commits go, in call order: the round knows its assignment.
   * @param {JoinWindowEnd} end
   * @returns {void}
   */
  release(end) {
    if (!this.holding) return
    this.holding = false
    const { waiters } = this
    this.waiters = []
    for (const { resolve } of waiters) resolve(end)
  }

  /**
   * Has `adoption` run when the round renews its ownership, or at once when it already did or no
   * round is open.
   * @param {Adoption} adoption
   * @returns {void}
   */
  adopt(adoption) {
    if (this.active && !this.isRenewed) this.adoptions.push(adoption)
    else adoption(this.revoked)
  }

  /**
   * Runs the adoptions: the round has just renewed its ownership.
   * @returns {void}
   */
  renewed() {
    if (!this.active) return
    this.isRenewed = true
    const { adoptions } = this
    this.adoptions = []
    for (const adoption of adoptions) adoption(this.revoked)
  }

  /**
   * Closes the window: lets anything still held go, drops the deferred resets and, when the round
   * applied, runs the owed flush. A no-op once closed.
   * @param {JoinWindowEnd} end
   * @returns {Promise<void>|null} the owed flush; null when nothing is owed
   */
  end(end) {
    if (!this.active) return null
    this.release(end)
    this.active = false
    this.adoptions = []
    this.resets.clear()
    const { flush } = this
    this.flush = null
    return end.applied && flush ? flush() : null
  }
}

module.exports = JoinWindow
module.exports.JoinWindowDeferral = JoinWindowDeferral
