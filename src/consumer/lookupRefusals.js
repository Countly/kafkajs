/** How long after its last ERROR line a repeated refusal of one membership is logged again. */
const REPEAT_LOG_MS = 60000

/**
 * @typedef {object} MembershipIdentity
 * @property {unknown} revision the membership revision of the group protocol
 * @property {unknown} generation the classic generation; undefined under the consumer protocol
 * @property {unknown} token the ownership identity
 */

/**
 * @param {MembershipIdentity} a
 * @param {MembershipIdentity} b
 * @returns {boolean} whether both name the same membership
 */
const sameMembership = (a, b) =>
  a.revision === b.revision && a.generation === b.generation && a.token === b.token

/**
 * One run's coordinator lookups a broker refused on the heartbeat path: the first one not yet
 * reported, held for the fetch loop, and the rate limit of their ERROR log. One refused exchange
 * rejects every caller that shares it with one error object, so the object identifies the exchange.
 */
class LookupRefusals {
  /**
   * @param {object} [options]
   * @param {() => number} [options.now] monotonic clock in milliseconds
   */
  constructor({ now = () => performance.now() } = {}) {
    this.now = now
    /** @type {{ error: Error, identity: MembershipIdentity }|null} */
    this.pending = null
    /** @type {{ identity: MembershipIdentity, loggedAt: number }|null} */
    this.episode = null
    this.seen = new WeakSet()
  }

  /**
   * @param {Error} error a refused exchange's rejection
   * @returns {boolean} whether no caller of that exchange was seen before
   */
  see(error) {
    if (this.seen.has(error)) return false
    this.seen.add(error)
    return true
  }

  /**
   * Holds `error` for the fetch loop unless an earlier refusal is still held.
   * @param {Error} error
   * @param {MembershipIdentity} identity the membership it was refused for
   * @returns {void}
   */
  hold(error, identity) {
    this.pending ??= { error, identity }
  }

  /**
   * Takes the held refusal, once. One held for another membership is dropped.
   * @param {MembershipIdentity|null} identity the membership the loop serves now; null when the
   *   run no longer serves one, which drops the held refusal
   * @returns {Error|null}
   */
  claim(identity) {
    const { pending } = this
    this.pending = null
    return pending && identity && sameMembership(pending.identity, identity) ? pending.error : null
  }

  /**
   * Decides whether a refusal is logged at ERROR: the first of a membership's episode, then the
   * first at least {@link REPEAT_LOG_MS} after the last one logged.
   * @param {MembershipIdentity} identity
   * @returns {boolean}
   */
  logs(identity) {
    const now = this.now()
    const { episode } = this
    if (
      episode &&
      sameMembership(episode.identity, identity) &&
      now - episode.loggedAt < REPEAT_LOG_MS
    )
      return false
    this.episode = { identity, loggedAt: now }
    return true
  }

  /**
   * Ends the held refusal and the log episode: a heartbeat of the live membership was accepted,
   * or the run stopped. A refusal already claimed is not affected.
   * @returns {void}
   */
  clear() {
    this.pending = null
    this.episode = null
  }
}

module.exports = { LookupRefusals, REPEAT_LOG_MS, sameMembership }
