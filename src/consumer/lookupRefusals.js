/** How long after its last ERROR line a repeated refusal of one membership is logged again. */
const REPEAT_LOG_MS = 60000

/**
 * The membership a heartbeat exchange was sent under, taken before its coordinator lookup.
 * @typedef {object} MembershipIdentity
 * @property {unknown} revision the membership revision of the group protocol
 * @property {unknown} generation the classic generation, or the consumer protocol's member epoch
 * @property {unknown} token the ownership identity
 */

/**
 * @param {{ membershipRevision: unknown, generationId: unknown,
 *   ownership?: { token: () => unknown } | null }} membership a group protocol
 * @returns {MembershipIdentity} the membership it holds now
 */
const exchangeAuthority = (membership) => ({
  revision: membership.membershipRevision,
  generation: membership.generationId,
  token: membership.ownership?.token(),
})

/**
 * @param {MembershipIdentity} a
 * @param {MembershipIdentity} b
 * @returns {boolean} whether both name the same membership
 */
const sameMembership = (a, b) =>
  a.revision === b.revision && a.generation === b.generation && a.token === b.token

/**
 * One run's coordinator lookups a broker refused on the heartbeat path: the first one not yet
 * reported for the membership it was refused for, held for the fetch loop, and the rate limit of
 * their ERROR log. Each refused exchange is recorded once, by the exchange itself.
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
  }

  /**
   * Holds `error` for the fetch loop. The first refusal of a membership is kept; one held for
   * another membership is replaced.
   * @param {Error} error
   * @param {MembershipIdentity} identity the membership it was refused for
   * @returns {void}
   */
  hold(error, identity) {
    if (this.pending && sameMembership(this.pending.identity, identity)) return
    this.pending = { error, identity }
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
   * A heartbeat of `identity` was answered and applied: its held refusal and log episode end.
   * @param {MembershipIdentity} identity the membership the accepted heartbeat was sent under
   * @returns {void}
   */
  accept(identity) {
    if (this.pending && sameMembership(this.pending.identity, identity)) this.pending = null
    if (this.episode && sameMembership(this.episode.identity, identity)) this.episode = null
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

  /** The run stopped: drops the held refusal and the log episode. @returns {void} */
  clear() {
    this.pending = null
    this.episode = null
  }
}

module.exports = { LookupRefusals, REPEAT_LOG_MS, exchangeAuthority, sameMembership }
