const Generation = require('../producer/generation')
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
   * Lease-backed resolve/send calls in flight, one record each, with the waiter fence of its
   * caller; a call whose fence has closed has no caller left.
   * @type {Set<{ fence: Generation, unregister: () => void }>}
   */
  #calls = new Set()
  /** @type {Set<{ resolve: (pending: number) => void, timer: NodeJS.Timeout|null }>} */
  #drainWaiters = new Set()
  /** @type {Generation} waiter fence for the callers that bring no fence of their own */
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
    return this.#calls.size > 0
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
   * @param {number} [options.maxRetryTime] caps the backoff of a discovery this call starts or
   *   joins
   * @returns {Promise<object>} active `CoordinatorBinding`
   */
  async resolve({ force = false, fence, guard, signal, maxRetryTime } = {}) {
    const baseFence = fence ?? this.#unfenced
    const adapted = adaptWaiterFence(baseFence, signal)
    const composedGuard = composeGuards(adapted.guard, guard)
    let call = null
    try {
      const refusal = composedGuard?.()
      if (refusal) throw refusal
      const lease = this.ensureLease()
      call = this.#admit(adapted.fence)
      return await this.#cluster.resolveCoordinator(lease, {
        force,
        fence: adapted.fence,
        guard: composedGuard,
        ...(maxRetryTime != null && { maxRetryTime }),
      })
    } finally {
      adapted.cleanup()
      if (call) this.#finishInFlight(call)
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
   * @returns {Promise<T>}
   */
  async send(
    work,
    { binding = null, force = false, fence, guard = null, onWrite = null, signal } = {}
  ) {
    const baseFence = fence ?? this.#unfenced
    const adapted = adaptWaiterFence(baseFence, signal)
    const composedGuard = composeGuards(adapted.guard, guard)
    let call = null
    try {
      const refusal = composedGuard?.()
      if (refusal) throw refusal
      const lease = this.ensureLease()
      call = this.#admit(adapted.fence)
      return await this.#cluster.sendToCoordinator(lease, work, {
        binding,
        force,
        fence: adapted.fence,
        guard: composedGuard,
        onWrite,
      })
    } finally {
      adapted.cleanup()
      if (call) this.#finishInFlight(call)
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
    if (!immediate && this.#calls.size > 0) {
      return
    }
    const lease = this.#lease
    this.#lease = null
    lease?.release()
    this.#settleDrains()
  }

  /**
   * Waits for the calls in flight whose caller still waits for them, such as a commit admitted
   * before a graceful stop. A call whose waiter fence has closed (a retired round's JoinGroup or
   * SyncGroup, a heartbeat after `releaseUnfenced`) is not waited for: closing the transport
   * rejects it. Resolves at once when no such call is in flight or the lease is already released.
   * @param {number} [timeout=Infinity] ms to wait at most
   * @returns {Promise<number>} how many waited-for calls were still in flight when the wait ended:
   *   0 once they settled, more when `timeout` passed first
   */
  drain(timeout = Infinity) {
    if (!this.#lease || this.#awaitedCount() === 0) {
      return Promise.resolve(0)
    }
    return new Promise((resolve) => {
      const waiter = { resolve, timer: null }
      if (timeout !== Infinity) {
        waiter.timer = setTimeout(
          () => {
            this.#drainWaiters.delete(waiter)
            resolve(this.#awaitedCount())
          },
          Math.min(timeout, 2147483647)
        )
      }
      this.#drainWaiters.add(waiter)
    })
  }

  /**
   * Records a call admitted on the lease; its fence closing may end a drain.
   * @private
   * @param {Generation} fence the call's waiter fence
   * @returns {{ fence: Generation, unregister: () => void }}
   */
  #admit(fence) {
    const call = { fence, unregister: () => {} }
    this.#calls.add(call)
    call.unregister = fence.register(() => this.#settleDrains())
    return call
  }

  /**
   * @private
   * @param {{ fence: Generation, unregister: () => void }} call
   * @returns {void}
   */
  #finishInFlight(call) {
    call.unregister()
    this.#calls.delete(call)
    if (this.#calls.size === 0 && this.#released) {
      const lease = this.#lease
      this.#lease = null
      lease?.release()
    }
    this.#settleDrains()
  }

  /**
   * @private
   * @returns {number} the calls in flight whose waiter fence is still open
   */
  #awaitedCount() {
    let count = 0
    for (const { fence } of this.#calls) if (!fence.closed) count += 1
    return count
  }

  /**
   * Resolves every drain once no waited-for call remains or the lease is gone.
   * @private
   * @returns {void}
   */
  #settleDrains() {
    if (this.#drainWaiters.size === 0) return
    if (this.#lease && this.#awaitedCount() > 0) return
    const waiters = [...this.#drainWaiters]
    this.#drainWaiters.clear()
    for (const { resolve, timer } of waiters) {
      clearTimeout(timer)
      resolve(0)
    }
  }

  /**
   * Fails the unfenced waiters and releases this membership's lease at once, for a forced close.
   * A graceful stop uses `releaseUnfenced` and releases the lease only after authorized final work
   * finishes.
   * @param {Error} error why the membership can no longer wait for the coordinator
   * @returns {void}
   */
  retire(error) {
    this.releaseUnfenced(error)
    this.release(error, { immediate: true })
  }

  /**
   * Fails the callers that brought no fence of their own (the heartbeat), leaving fenced callers
   * and the membership's lease intact so authorized final commits and `LeaveGroup` can finish.
   * A later unfenced caller can still wait on a fresh scope.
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
