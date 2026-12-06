const Generation = require('../producer/generation')
const { MAX_DELAY } = require('../producer/deadline')
const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const { KafkaJSConnectionError } = require('../errors')

/**
 * Adapts a caller fence (`Generation`, `ConsumerOperation`, or an optional `AbortSignal`) into a
 * `Generation`-compatible wait fence plus a synchronous cleanup function. Cancelling the returned
 * fence rejects only that waiter without releasing the owning membership lease.
 * @param {import('../producer/generation')|import('./groupProtocol/interface').ConsumerOperation|null|undefined} fence
 * @param {AbortSignal|null|undefined} signal
 * @returns {{ fence: Generation|null, guard: (() => Error|null)|null, cleanup: () => void }}
 */
const adaptWaiterFence = (fence, signal) => {
  if (!fence && !signal) {
    return { fence: null, guard: null, cleanup: () => {} }
  }

  if (fence instanceof Generation && !signal) {
    return { fence, guard: fence.guard, cleanup: () => {} }
  }

  const adapted = new Generation()
  const cleanups = []

  const abortError = () =>
    signal?.reason instanceof Error
      ? signal.reason
      : new KafkaJSConnectionError('Coordinator lookup waiter was aborted')

  if (fence) {
    const refusal = fence.guard?.()
    if (refusal) {
      adapted.close(refusal)
      return { fence: adapted, guard: adapted.guard, cleanup: () => {} }
    }
    if (typeof fence.register === 'function') {
      cleanups.push(fence.register((error) => adapted.close(error)))
    }
  }

  if (signal) {
    if (signal.aborted) {
      adapted.close(abortError())
    } else {
      const onAbort = () => adapted.close(abortError())
      signal.addEventListener('abort', onAbort, { once: true })
      cleanups.push(() => signal.removeEventListener('abort', onAbort))
    }
  }

  const guard = () => adapted.guard() || fence?.guard?.() || (signal?.aborted ? abortError() : null)

  return {
    fence: adapted,
    guard,
    cleanup: () => {
      for (const fn of cleanups) {
        try {
          fn()
        } catch {}
      }
    },
  }
}

/**
 * @param {(() => Error|null)|null|undefined} first
 * @param {(() => Error|null)|null|undefined} second
 * @returns {(() => Error|null)|null}
 */
const composeGuards = (first, second) => {
  if (!first) return second || null
  if (!second) return first
  return () => first() || second()
}

/**
 * Owns the group coordinator lease for one membership lifecycle; the cluster's coordinator
 * registry shares one lookup among the lease's concurrent callers. The heartbeat, joins, syncs,
 * leaves, and offset operations all borrow guarded coordinator operations from this owner rather
 * than caching unfenced raw transports.
 *
 * Cancelling or aborting an individual waiter rejects only that waiter without releasing the
 * membership's lease or disturbing other waiters or authorized final work (`LeaveGroup`, final
 * offset commits). The lease is released only when the membership ends (`release()` / `retire()`).
 */
class CoordinatorLookup {
  /** @type {object|null} the active CoordinatorLease */
  #lease = null
  /** @type {boolean} once released, this membership owner can never open a fresh lease */
  #released = false
  /** @type {Error|null} reason recorded when this membership owner was released */
  #releaseError = null
  /**
   * Lease-backed resolve/send calls whose caller still waits for them. A closed waiter fence
   * rejects its caller at once, in the registry, so such a call leaves this count promptly.
   * @type {number}
   */
  #inFlight = 0
  /** @type {Set<{ resolve: (pending: number) => void, timer: NodeJS.Timeout|null }>} */
  #drainWaiters = new Set()
  /** @type {Generation} waiter fence of the `untilStop` callers, closed by `releaseUnfenced` */
  #unfenced = new Generation()
  #cluster
  #groupId

  /**
   * @param {object} options
   * @param {import('../../types').Cluster} options.cluster
   * @param {string} options.groupId
   */
  constructor({ cluster, groupId }) {
    this.#cluster = cluster
    this.#groupId = groupId
  }

  /** @returns {boolean} whether this membership owner has been terminally released */
  get released() {
    return this.#released
  }

  /** @returns {boolean} whether lease-backed calls admitted before release remain in flight */
  get hasInFlight() {
    return this.#inFlight > 0
  }

  /** @returns {object|null} the currently active lease, if any */
  get lease() {
    return !this.#released && this.#lease?.active ? this.#lease : null
  }

  /** @returns {object|null} the currently active coordinator binding on this membership's lease */
  get currentBinding() {
    return this.#released ? null : (this.#lease?.binding ?? null)
  }

  /**
   * Lazily acquires this membership's group coordinator lease when none is active.
   * Refuses once this membership owner has been released.
   * @returns {object} active `CoordinatorLease`
   */
  ensureLease() {
    if (this.#released) {
      throw this.#releaseError
    }
    if (!this.#lease || !this.#lease.active) {
      this.#lease = this.#cluster.acquireCoordinatorLease({
        coordinatorType: COORDINATOR_TYPES.GROUP,
        key: this.#groupId,
      })
    }
    return this.#lease
  }

  /**
   * Resolves a validated, connected coordinator binding under this membership's lease.
   * Cancelling `fence` or `signal` rejects only this waiter and leaves the membership's lease
   * and any other waiters untouched.
   * @param {object} [options]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')|import('./groupProtocol/interface').ConsumerOperation} [options.fence]
   * @param {() => Error|null} [options.guard]
   * @param {AbortSignal} [options.signal]
   * @param {boolean} [options.untilStop=false] without `fence`, waits only until the stop
   *   (`releaseUnfenced`); otherwise a call without a fence waits until it settles
   * @param {number} [options.maxRetryTime] caps the backoff of a discovery this call starts or
   *   joins
   * @returns {Promise<object>} active `CoordinatorBinding`
   */
  async resolve({ force = false, fence, guard, signal, untilStop = false, maxRetryTime } = {}) {
    const adapted = adaptWaiterFence(fence ?? (untilStop ? this.#unfenced : null), signal)
    const composedGuard = composeGuards(adapted.guard, guard)
    let admitted = false
    try {
      const refusal = composedGuard?.()
      if (refusal) throw refusal
      const lease = this.ensureLease()
      this.#inFlight += 1
      admitted = true
      return await this.#cluster.resolveCoordinator(lease, {
        force,
        fence: adapted.fence,
        guard: composedGuard,
        ...(maxRetryTime != null && { maxRetryTime }),
      })
    } finally {
      adapted.cleanup()
      if (admitted) this.#finishInFlight()
    }
  }

  /**
   * Executes one guarded coordinator RPC against this membership's lease.
   * @template T
   * @param {(broker: import('../broker'), binding: object) => Promise<T>} work
   * @param {object} [options]
   * @param {object|null} [options.binding=null]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')|import('./groupProtocol/interface').ConsumerOperation} [options.fence]
   * @param {(frameLength?: number) => Error|null} [options.guard]
   * @param {(() => (() => void)|void)|null} [options.onWrite=null]
   * @param {AbortSignal} [options.signal]
   * @param {boolean} [options.untilStop=false] without `fence`, the stop (`releaseUnfenced`)
   *   refuses the call until its request is written: the heartbeat. A written request is still
   *   answered and waited for, as in 2.2.4, within the request timeout. Otherwise a call without a
   *   fence waits until it settles
   * @param {boolean} [options.observesReply=false] the work reads its reply even after its fence
   *   closed (an `ON_DECODED` observer), so the caller waits for it as without a fence
   * @returns {Promise<T>}
   */
  async send(
    work,
    {
      binding = null,
      force = false,
      fence,
      guard = null,
      onWrite = null,
      signal,
      untilStop = false,
      observesReply = false,
    } = {}
  ) {
    const adapted = adaptWaiterFence(fence ?? (untilStop ? this.#unfenced : null), signal)
    const composedGuard = composeGuards(adapted.guard, guard)
    let admitted = false
    try {
      const refusal = composedGuard?.()
      if (refusal) throw refusal
      const lease = this.ensureLease()
      this.#inFlight += 1
      admitted = true
      return await this.#cluster.sendToCoordinator(lease, work, {
        binding,
        force,
        fence: adapted.fence,
        guard: composedGuard,
        onWrite,
        ...((observesReply || (untilStop && !fence)) && { observesReply: true }),
      })
    } finally {
      adapted.cleanup()
      if (admitted) this.#finishInFlight()
    }
  }

  /**
   * Invalidates `binding` only if it still matches this membership's active lease and current
   * slot binding. A stale failure from an earlier binding cannot invalidate a newer rebound
   * binding.
   * @param {object|null|undefined} binding
   * @param {Error} [error]
   * @returns {boolean} whether the binding was invalidated
   */
  invalidate(binding, error) {
    if (!this.#lease?.active || !binding) return false
    return this.#cluster.invalidateCoordinatorBinding(this.#lease, binding, error)
  }

  /**
   * Releases this membership's group coordinator lease terminally and idempotently. Called after
   * authorized final work (`LeaveGroup`, final offset commits), restart, replacement, or teardown.
   * Once released, this owner will never open a fresh lease. When `immediate` is false and
   * already-admitted calls are still in flight (such as an outside commit admitted before a
   * graceful stop), the physical lease is released as soon as the last in-flight call settles.
   * @param {Error|null} [error=null]
   * @param {{ immediate?: boolean }} [options]
   * @returns {void}
   */
  release(error = null, { immediate = false } = {}) {
    if (!this.#released) {
      this.#released = true
      this.#releaseError =
        error ||
        new KafkaJSConnectionError(`Coordinator lease for group "${this.#groupId}" was released`)
    }
    if (!immediate && this.#inFlight > 0) {
      return
    }
    const lease = this.#lease
    this.#lease = null
    lease?.release()
    this.#settleDrains()
  }

  /**
   * Waits for the calls in flight whose caller still waits for them, such as a commit admitted
   * before a graceful stop, or a heartbeat already written. A call whose waiter fence has closed
   * (a retired round's JoinGroup or SyncGroup, a heartbeat `releaseUnfenced` refused before its
   * write) has already rejected its caller and is not waited for: closing its transport rejects
   * its request. Resolves at once when no such call is
   * in flight or the lease is already released.
   * @param {number} [timeout=Infinity] ms to wait at most
   * @returns {Promise<number>} how many waited-for calls were still in flight when the wait ended:
   *   0 once they settled, more when `timeout` passed first
   */
  drain(timeout = Infinity) {
    if (!this.#lease || this.#inFlight === 0) {
      return Promise.resolve(0)
    }
    return new Promise((resolve) => {
      const waiter = { resolve, timer: null }
      if (timeout !== Infinity) {
        waiter.timer = setTimeout(
          () => {
            this.#drainWaiters.delete(waiter)
            resolve(this.#inFlight)
          },
          Math.min(timeout, MAX_DELAY)
        )
      }
      this.#drainWaiters.add(waiter)
    })
  }

  /**
   * @private
   * @returns {void}
   */
  #finishInFlight() {
    this.#inFlight -= 1
    if (this.#inFlight === 0 && this.#released) {
      const lease = this.#lease
      this.#lease = null
      lease?.release()
    }
    this.#settleDrains()
  }

  /**
   * Resolves every drain once no waited-for call remains or the lease is gone.
   * @private
   * @returns {void}
   */
  #settleDrains() {
    if (this.#drainWaiters.size === 0) return
    if (this.#lease && this.#inFlight > 0) return
    const waiters = [...this.#drainWaiters]
    this.#drainWaiters.clear()
    for (const { resolve, timer } of waiters) {
      clearTimeout(timer)
      resolve(0)
    }
  }

  /**
   * Fails the `untilStop` waiters and releases this membership's lease at once, for a forced
   * close. A graceful stop uses `releaseUnfenced` and releases the lease only after authorized
   * final work finishes.
   * @param {Error} error why the membership can no longer wait for the coordinator
   * @returns {void}
   */
  retire(error) {
    this.releaseUnfenced(error)
    this.release(error, { immediate: true })
  }

  /**
   * Fails the callers that wait only until the stop (`untilStop`: the heartbeat and its
   * discovery) whose request is not written yet; a written heartbeat is still answered. Leaves
   * every other caller and the membership's lease intact, so commits, the KIP-848 leave heartbeat
   * and `LeaveGroup` finish. A later `untilStop` caller waits on a fresh scope.
   * @param {Error} error why those callers stop waiting
   * @returns {void}
   */
  releaseUnfenced(error) {
    const released = this.#unfenced
    this.#unfenced = new Generation()
    released.close(error)
  }
}

/**
 * Whether `cluster` exposes the coordinator lease API. Kept only for the admin coordinator route,
 * the last caller with a fallback for doubles without it.
 * @param {object|null|undefined} cluster
 * @returns {boolean}
 */
CoordinatorLookup.hasLeaseApi = (cluster) =>
  typeof cluster?.acquireCoordinatorLease === 'function' &&
  typeof cluster?.resolveCoordinator === 'function' &&
  typeof cluster?.sendToCoordinator === 'function'
CoordinatorLookup.adaptWaiterFence = adaptWaiterFence

module.exports = CoordinatorLookup
