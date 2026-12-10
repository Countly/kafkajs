const { AsyncLocalStorage } = require('node:async_hooks')

/**
 * Option keys of `Broker` requests meant only for this package's own modules. The symbols are not
 * exported from the package entry point, so a caller cannot name them and no string-keyed option
 * reaches them. They are not a capability: code handed a broker (a custom partition assigner, for
 * one) can still answer a symbol-keyed read of the options it passes, for example from a Proxy,
 * and so run its own callback where the internal one would run. Nothing relies on them for
 * isolation; they keep internal options apart from the public ones.
 */
/**
 * The cells a decoded OffsetCommit reply accepted, indexed once: the topics and partitions it names
 * with error code 0 and no row with another code. A cell the reply does not name is not accepted,
 * including a v10 answer for a topic id the request did not carry (decoded with a null `topic`).
 * A partition the request repeated and the broker answered with a failed row is not accepted,
 * whichever row comes first and whichever topic entry holds it: the answer does not say which of
 * the repeated offsets the broker kept.
 * @param {{ responses: { topic: string|null, partitions: { partition: number, errorCode: number }[] }[] }} decoded
 * @returns {Map<string|null, Set<number>>} accepted partitions by topic
 */
const acceptedIndex = (decoded) => {
  const index = new Map()
  let failed
  for (const { topic, partitions } of decoded.responses) {
    let accepted = index.get(topic)
    if (!accepted) index.set(topic, (accepted = new Set()))
    for (const { partition, errorCode } of partitions) {
      if (errorCode === 0) {
        accepted.add(partition)
        continue
      }
      failed ??= new Map()
      let refused = failed.get(topic)
      if (!refused) failed.set(topic, (refused = new Set()))
      refused.add(partition)
    }
  }
  if (failed) {
    for (const [topic, refused] of failed) {
      for (const partition of refused) index.get(topic).delete(partition)
    }
  }
  return index
}

const requestAuthority = new AsyncLocalStorage()

/**
 * Runs `fn` with a private request authority (guard, owner identity, onWrite hook, and/or
 * transport-owned readiness hook) scoped to a specific `Broker` instance so internal coordinator
 * sends compose authority automatically across any Broker RPC method without leaking to unrelated
 * brokers.
 * @template T
 * @param {{
 *   broker: object,
 *   guard?: ((frameLength?: number) => Error|null)|null,
 *   revalidate?: (() => Error|null)|null,
 *   owner?: *|Array<*>|null,
 *   onWrite?: (() => (() => void)|void)|null,
 *   ensureReady?: (() => Promise<void>)|null
 * }} authority
 * @param {() => T} fn
 * @returns {T}
 */
const withRequestAuthority = (authority, fn) => requestAuthority.run(authority, fn)

/**
 * @returns {{
 *   broker: object,
 *   guard?: ((frameLength?: number) => Error|null)|null,
 *   revalidate?: (() => Error|null)|null,
 *   owner?: *|Array<*>|null,
 *   onWrite?: (() => (() => void)|void)|null,
 *   ensureReady?: (() => Promise<void>)|null
 * }|null}
 */
const currentRequestAuthority = () => requestAuthority.getStore() ?? null

module.exports = {
  /** Admin ownership of InitProducerId and LeaveGroup. */
  ADMIN_MUTATION: Symbol('adminMutation'),
  /**
   * `offsetCommit`, `endTxn`, and `findGroupCoordinator`: called once immediately before the
   * request is written to the socket; an optional returned commit callback runs after a successful
   * synchronous write and in-flight registration.
   */
  ON_WRITE: Symbol('onWrite'),
  /**
   * `produce`: called once, synchronously, when the encoded frame is held in the connection's
   * write queue behind earlier frames; not called for a frame written at once or refused first.
   */
  ON_QUEUED: Symbol('onQueued'),
  /** Internal request owner identity (or array of identities) for pending queue revocation. */
  OWNER: Symbol('owner'),
  /**
   * `offsetCommit`: called once with the decoded reply, before a caller refusal, the throttle or
   * parse can end the request, so what the broker accepted is seen even when the caller is not
   * answered. Read it with `acceptedIndex`.
   */
  ON_DECODED: Symbol('onDecoded'),
  /**
   * `offsetCommit`: the caller reads every row of the answer itself, so the broker does not refuse
   * an answer whose rows do not match the request (a partition left out, repeated or added).
   * `describeGroups`: returns outcomes for the ids the request asked. A row the version's own
   * rule refuses carries that failure as `error` for the caller to handle.
   */
  UNCHECKED_ROWS: Symbol('uncheckedRows'),
  acceptedIndex,
  withRequestAuthority,
  currentRequestAuthority,
}
