/**
 * How a join window ended: `applied` when the round installed its SyncGroup assignment, otherwise
 * the round's failure when it had one.
 * @typedef {{ applied: boolean, error?: Error|null }} JoinWindowEnd
 */

/**
 * A refusal check a held commit registers: called once the round knows what it revokes, with the
 * revoked `topic|partition` keys; an error it returns rejects the held commit at once.
 * @callback HeldRefusal
 * @param {Set<string>} revoked
 * @returns {Error|null}
 */

/**
 * The classic cooperative join window: from the JoinGroup a round sends until the SyncGroup
 * assignment it receives is applied, the group's generation is moving, so no commit is sent. This
 * is the Java client's `generationIfStable()` rule and franz-go's `noCommitDuringJoinAndSync` lock.
 *
 * An automatic commit inside the window is skipped (its offsets stay resolved) and owes one flush,
 * run once the round applies. Any other commit waits for the window to end. Everything held is let
 * go in call order, the flush at the place of the first skipped commit. A held commit's refusal
 * check runs when the round reveals the partitions it revokes, before the round releases them, so
 * a handler of a revoked partition is answered before the round waits for that handler.
 *
 * @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
 * @see https://github.com/twmb/franz-go/blob/master/pkg/kgo/consumer_group.go
 */
class JoinWindow {
  constructor() {
    /** Whether a round is between its JoinGroup and its applied assignment. */
    this.active = false
    /** @type {Array<{ resolve: Function, reject: Function, refuse?: HeldRefusal }>} */
    this.waiters = []
    /** @type {Promise<void>|null} the flush owed by a skipped automatic commit */
    this.flush = null
  }

  /**
   * Opens the window: the round is about to send its JoinGroup.
   * @returns {void}
   */
  begin() {
    this.active = true
  }

  /**
   * Records a skipped automatic commit. The first one of a window queues `flush`, which runs only
   * if the round applies.
   * @param {() => Promise<void>} flush commits what the skipped commits left resolved; never rejects
   * @returns {void}
   */
  skip(flush) {
    this.flush ??= this.wait().then(({ applied }) => (applied ? flush() : undefined))
  }

  /**
   * Waits for the window to end.
   * @param {HeldRefusal} [refuse] the held commit's refusal check
   * @returns {Promise<JoinWindowEnd>} resolves at the end of the window; rejects with `refuse`'s
   *   error when the round revokes a partition the commit cannot keep
   */
  wait(refuse) {
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject, refuse })
    })
  }

  /**
   * Tells the held commits what the round revokes.
   * @param {Array<{ topic: string, partitions: number[] }>} revoked
   * @returns {void}
   */
  revoke(revoked) {
    if (!this.active || revoked.length === 0) return
    const keys = new Set()
    for (const { topic, partitions } of revoked) {
      for (const partition of partitions) keys.add(`${topic}|${partition}`)
    }
    this.waiters = this.waiters.filter(({ reject, refuse }) => {
      let refusal = null
      try {
        refusal = refuse?.(keys) ?? null
      } catch (error) {
        refusal = error
      }
      if (refusal) reject(refusal)
      return !refusal
    })
  }

  /**
   * Closes the window and lets everything held go, in call order. A no-op once closed.
   * @param {JoinWindowEnd} end
   * @returns {Promise<void>|null} the owed flush, settled once it has run; null when nothing was
   *   skipped
   */
  end(end) {
    if (!this.active) return null
    this.active = false
    const { waiters, flush } = this
    this.waiters = []
    this.flush = null
    for (const { resolve } of waiters) resolve(end)
    return flush
  }
}

module.exports = JoinWindow
