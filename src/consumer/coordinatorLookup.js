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
 * A fence that closes as soon as `bound` or `other` closes.
 * @param {Generation} bound
 * @param {Generation|null} other
 * @returns {{ fence: Generation, unlink: () => void }}
 */
const eitherFence = (bound, other) => {
  if (!other || other === bound) return { fence: bound, unlink: () => {} }
  const either = new Generation()
  const close = (error) => either.close(error)
  const unlinks = [bound.register(close), other.register(close)]
  return { fence: either, unlink: () => unlinks.forEach((unlink) => unlink()) }
}

/**
 * One `send` call the stop refuses or bounds.
 * @typedef {object} StopBound
 * @property {Generation} fence closing it ends the caller's wait
 * @property {boolean} untilStop the stop refuses the call while its request is unwritten
 * @property {boolean} written its request is on the wire
 * @property {boolean} abandoned the bound gave up on its answer
 * @property {NodeJS.Timeout|null} timer the bound's timer
 */

/**
 * Wraps `onWrite` so `call.written` turns true once the request is on the wire.
 * @param {StopBound} call
 * @param {(() => (() => void)|void)|null} onWrite
 * @returns {() => () => void}
 */
const markWritten = (call, onWrite) => () => {
  const afterWrite = onWrite?.()
  return () => {
    call.written = true
    if (typeof afterWrite === 'function') afterWrite()
  }
}

/**
 * Wraps `onWrite` so a heartbeat's join window admission ends once it is on the wire: the round's
 * JoinGroup then follows it on the connection, and no answer of it is waited for.
 * @param {(() => (() => void)|void)|null} onWrite
 * @param {() => void} leave ends the admission; idempotent
 * @returns {() => () => void}
 */
const leaveOnWrite = (onWrite, leave) => () => {
  const afterWrite = onWrite?.()
  return () => {
    leave()
    if (typeof afterWrite === 'function') afterWrite()
  }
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
 *
 * The stop (`releaseUnfenced`) refuses a heartbeat (`untilStop`) whose request is not written yet.
 * When the connections do not enforce the request timeout (`enforceRequestTimeout: false`), it
 * also bounds every other `send` caller's wait: at most `requestTimeout` from the later of the
 * stop and the call's admission, as the request timeout would have.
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
  /** @type {Generation} waiter fence of the `untilStop` lookups, closed by `releaseUnfenced` */
  #unfenced = new Generation()
  /** @type {Set<StopBound>} the admitted `send` calls not settled yet */
  #calls = new Set()
  /** @type {Error|null} the first stop's error, once `releaseUnfenced` ran */
  #stopError = null
  /** @type {number} calls whose answer the stop's bound gave up on */
  #abandoned = 0
  #cluster
  #groupId
  /** @type {import('./joinWindow')|null} */
  #gate

  /**
   * @param {object} options
   * @param {import('../../types').Cluster} options.cluster
   * @param {string} options.groupId
   * @param {import('./joinWindow')|null} [options.gate] admits each `send` by its origin
   */
  constructor({ cluster, groupId, gate = null }) {
    this.#cluster = cluster
    this.#groupId = groupId
    this.#gate = gate
  }

  /** @returns {boolean} whether this membership owner has been terminally released */
  get released() {
    return this.#released
  }

  /** @returns {boolean} whether lease-backed calls admitted before release remain in flight */
  get hasInFlight() {
    return this.#inFlight > 0
  }

  /**
   * @returns {boolean} whether a call is in flight or one the stop's bound gave up on is not
   *   settled yet, so a disconnect may still owe the warning about it
   */
  get hasUnanswered() {
    return this.#inFlight > 0 || this.#abandoned > 0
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
   * The current binding only while it can carry a request now: active, on a transport that is not
   * retired, with an open connection, the test the registry uses to keep a binding. A lookup
   * publishes its binding before the connection opens, and one the stop cut short may never open
   * it, so a published binding alone does not mean the coordinator is reachable.
   * @returns {object|null} the connected coordinator binding, or null
   */
  get connectedBinding() {
    const binding = this.currentBinding
    return binding?.active && !binding.transport.retired && binding.transport.broker.isConnected()
      ? binding
      : null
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
   * @param {import('./joinWindow').RequestOrigin} [options.origin='loop'] what the gate admits it as
   * @returns {Promise<T>}
   * @throws {Error} the work's failure, the caller's refusal, the gate's `JoinWindowDeferral`, the
   *   stop's error for a heartbeat the stop refused or gave up on, or a `KafkaJSConnectionError` for
   *   another call it gave up on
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
      origin = 'loop',
    } = {}
  ) {
    /** @type {StopBound} */
    const call = {
      fence: new Generation(),
      untilStop: untilStop && !fence,
      written: false,
      abandoned: false,
      timer: null,
    }
    const adapted = adaptWaiterFence(fence ?? (call.untilStop ? call.fence : null), signal)
    const waiter = eitherFence(call.fence, adapted.fence)
    const composedGuard = composeGuards(adapted.guard, guard)
    let admitted = false
    let leave = null
    let written = onWrite
    try {
      const refusal = composedGuard?.()
      if (refusal) throw refusal
      leave = this.#gate?.admit(origin) ?? null
      if (origin === 'beat' && leave) written = leaveOnWrite(onWrite, leave)
      const lease = this.ensureLease()
      this.#inFlight += 1
      admitted = true
      this.#calls.add(call)
      if (this.#stopError) this.#arm(call)
      return await this.#cluster.sendToCoordinator(lease, work, {
        binding,
        force,
        fence: waiter.fence,
        guard: composedGuard,
        onWrite: call.untilStop ? markWritten(call, written) : written,
        // A call that reads its reply after its own fence closed still ends at the stop's bound.
        replyFence: observesReply ? call.fence : waiter.fence,
      })
    } finally {
      clearTimeout(call.timer)
      this.#calls.delete(call)
      waiter.unlink()
      adapted.cleanup()
      leave?.()
      if (admitted && !call.abandoned) this.#finishInFlight()
    }
  }

  /**
   * Starts the stop's bound of `call` once, when the connections do not enforce the request
   * timeout: after `requestTimeout` the caller stops waiting and the call stops counting, as
   * abandoned.
   * @private
   * @param {StopBound} call
   * @returns {void}
   */
  #arm(call) {
    const bound = this.#cluster.unenforcedRequestTimeout
    if (bound == null || call.timer || call.fence.closed) return
    call.timer = setTimeout(
      () => {
        call.abandoned = true
        this.#abandoned += 1
        call.fence.close(
          call.untilStop
            ? this.#stopError
            : new KafkaJSConnectionError(
                `No coordinator answer for group "${this.#groupId}" within ${bound} ms of the stop`
              )
        )
        this.#finishInFlight()
      },
      Math.min(bound, MAX_DELAY)
    )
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
   * write, a call the stop's bound gave up on) has already rejected its caller and is not waited
   * for: closing its transport rejects its request. Resolves at once when no such call is in
   * flight or the lease is already released.
   * @param {number} [timeout=Infinity] ms to wait at most
   * @returns {Promise<number>} how many calls are left unanswered: those the stop's bound gave up
   *   on, plus the waited-for calls still in flight when `timeout` passed first
   */
  drain(timeout = Infinity) {
    if (!this.#lease || this.#inFlight === 0) {
      return Promise.resolve(this.#abandoned)
    }
    return new Promise((resolve) => {
      const waiter = { resolve, timer: null }
      if (timeout !== Infinity) {
        waiter.timer = setTimeout(
          () => {
            this.#drainWaiters.delete(waiter)
            resolve(this.#inFlight + this.#abandoned)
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
      resolve(this.#abandoned)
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
   * The stop. Fails the callers that wait only until the stop (`untilStop`: the heartbeat and its
   * discovery) whose request is not written yet; a written heartbeat is still answered. Leaves
   * every other caller and the membership's lease intact, so commits, the KIP-848 leave heartbeat
   * and `LeaveGroup` finish. A later `untilStop` caller waits on a fresh scope. When the
   * connections do not enforce the request timeout, each `send` call it does not refuse, in flight
   * or admitted later, waits at most `requestTimeout` from the first stop or from its admission,
   * then counts as abandoned: a heartbeat rejects with the first stop's error, another call with a
   * `KafkaJSConnectionError`.
   * @param {Error} error why those callers stop waiting
   * @returns {void}
   */
  releaseUnfenced(error) {
    this.#stopError ??= error
    for (const call of this.#calls) {
      if (call.untilStop && !call.written) call.fence.close(error)
      else this.#arm(call)
    }
    const released = this.#unfenced
    this.#unfenced = new Generation()
    released.close(error)
  }
}

CoordinatorLookup.adaptWaiterFence = adaptWaiterFence

module.exports = CoordinatorLookup
