const Broker = require('../broker')
const createRetry = require('../retry')
const { ON_WRITE, OWNER, withRequestAuthority } = require('../broker/privateOptions')
const { checked, sharedSetup, waitOf, withDiscoveryScope } = require('../admin/deadline')
const {
  isIllegalSaslState,
  isRetriableSetupFailure,
  illegalSaslStateFailure,
} = require('../network/connectionFailure')
const { evaluateGuard, normalizeGuardThrown, throwIfRefused } = require('../network/evaluateGuard')
const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const { MAX_DELAY } = require('../producer/deadline')
const LookupFailures = require('./lookupFailures')
const {
  KafkaJSError,
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSRequestTimeoutError,
  spentLookup,
} = require('../errors')

/** Bound retained coordinator sockets even as groups move or advertised addresses change. */
const MAX_IDLE_TRANSPORTS = 32

const ABORTED = Symbol('private:CoordinatorRegistry:aborted')

/**
 * Maps a protocol coordinator type to its isolated physical transport role space.
 * @param {number} coordinatorType
 * @returns {string}
 */
const roleSpaceOf = (coordinatorType) => {
  if (coordinatorType === COORDINATOR_TYPES.GROUP) return 'group'
  if (coordinatorType === COORDINATOR_TYPES.TRANSACTION) return 'transaction'
  return String(coordinatorType)
}

/**
 * Validates that a FindCoordinator answer names a usable destination.
 * @param {object|null|undefined} coordinator
 * @returns {boolean}
 */
const isValidCoordinator = (coordinator) =>
  coordinator != null &&
  Number.isInteger(coordinator.nodeId) &&
  coordinator.nodeId >= 0 &&
  typeof coordinator.host === 'string' &&
  coordinator.host !== '' &&
  Number.isInteger(coordinator.port) &&
  coordinator.port >= 1 &&
  coordinator.port <= 65535

/**
 * @param {((frameLength?: number) => Error|null)|null|undefined} first
 * @param {((frameLength?: number) => Error|null)|null|undefined} second
 * @returns {((frameLength?: number) => Error|null)|null}
 */
const composeGuards = (first, second) => {
  if (!first) return second || null
  if (!second) return first
  return (frameLength) => evaluateGuard(first, frameLength) || evaluateGuard(second, frameLength)
}

/**
 * Adapts a producer `Generation` fence into a pre-write guard function.
 * @param {import('../producer/generation')|null|undefined} fence
 * @returns {(() => Error|null)|null}
 */
const fenceGuardOf = (fence) => {
  if (!fence) return null
  if (typeof fence.guard === 'function') {
    return () => fence.guard()
  }
  return () => {
    if (!fence.closed) return null
    try {
      fence.check()
      return null
    } catch (error) {
      return normalizeGuardThrown(error)
    }
  }
}

/**
 * Cancels all registered waiters on a lease or binding with `error`.
 * @param {Set<(error: Error) => void>} waiters
 * @param {Error} error
 * @returns {void}
 */
const cancelWaiters = (waiters, error) => {
  if (!waiters || waiters.size === 0) return
  const callbacks = [...waiters]
  waiters.clear()
  for (const cancel of callbacks) {
    try {
      cancel(error)
    } catch {}
  }
}

/**
 * Builds a stable security-context discriminator for physical coordinator transport keys.
 * @param {{ ssl?: object|boolean|null, sasl?: object|null }} options
 * @returns {string}
 */
const securityContextKeyOf = ({ ssl = null, sasl = null } = {}) =>
  JSON.stringify([Boolean(ssl), sasl?.mechanism ?? null])

/**
 * Returns whether a discovery attempt is still eligible to coalesce onto.
 * @param {object|null|undefined} candidate
 * @returns {boolean}
 */
const isEligibleAttempt = (candidate) =>
  Boolean(candidate && !candidate.settled && !candidate.cancelled && !candidate.supersededBy)

/**
 * Extracts a transport failure (`KafkaJSConnectionError` or `KafkaJSRequestTimeoutError`) thrown
 * directly or wrapped as the `cause` of `KafkaJSNumberOfRetriesExceeded`.
 * @param {unknown} error
 * @returns {Error|null}
 */
const unwrapSeedTransportCause = (error) => {
  if (error instanceof KafkaJSConnectionError || error instanceof KafkaJSRequestTimeoutError) {
    return error
  }
  if (error instanceof KafkaJSNumberOfRetriesExceeded) {
    const cause = error.cause
    if (cause instanceof KafkaJSConnectionError || cause instanceof KafkaJSRequestTimeoutError) {
      return cause
    }
  }
  return null
}

/**
 * Owns dedicated width-1 coordinator transports keyed by
 * `(roleSpace, nodeId, host, port, securityContext)` and logical coordinator slots keyed by
 * `(coordinatorType, key)`.
 *
 * Slots exist only while at least one lease is active; a successful offset fetch may keep a healthy
 * transport open for the next lease. Shared discovery and shared transport setup belong to
 * the slot and transport respectively, while individual callers are fenced independently by
 * their own lease, binding, producer generation fence, guard, and deadline. Forced discovery
 * becomes authoritative after physical `FindCoordinator` transmission commits to the socket and
 * in-flight table, revoking any queued superseded discovery probe without interleaving queue
 * observers before `socket.write`. Binding changes revoke only pending requests owned by the
 * superseded binding so independent keys sharing the same physical transport continue undisturbed.
 */
module.exports = class CoordinatorRegistry {
  /**
   * @param {object} options
   * @param {import('./index')} options.cluster
   * @param {import('../../types').Logger} options.logger
   * @param {object|boolean|null} [options.ssl=null]
   * @param {object|null} [options.sasl=null]
   * @param {number} [options.drainTimeout]
   */
  constructor({ cluster, logger, ssl = null, sasl = null, drainTimeout }) {
    this.cluster = cluster
    this.rootLogger = logger
    this.logger = logger.namespace('CoordinatorRegistry')
    this.securityContextKey = securityContextKeyOf({ ssl, sasl })
    this.drainTimeout = drainTimeout

    /** Monotonic cluster lifecycle; incremented on disconnect and rebootstrap. */
    this.lifecycle = 1
    this.nextBindingId = 0
    this.nextAttemptId = 0

    /** @type {Map<string, object>} `(coordinatorType:key)` -> CoordinatorSlot */
    this.slots = new Map()
    /** @type {Map<string, object>} `(roleSpace, nodeId, host, port, security)` -> CoordinatorTransport */
    this.transports = new Map()
    this.idleTransports = new Set()
    /** @type {Map<object, Promise<void>>} draining transports awaited by disconnect() */
    this.draining = new Map()
  }

  /**
   * Acquires a lease on `(coordinatorType, key)`. Multiple callers may hold leases on the same
   * slot; releasing the last lease deletes the slot by identity, cancels unwritten discovery
   * attempts, and drops the slot's transport reference.
   * @param {object} params
   * @param {number} [params.coordinatorType=0]
   * @param {string} params.key group id or transactional id
   * @returns {object} lease handle with idempotent `release()` and live `binding` getter
   */
  acquireLease({ coordinatorType = COORDINATOR_TYPES.GROUP, key }) {
    if (typeof key !== 'string' || key.length === 0) {
      throw new KafkaJSNonRetriableError('Coordinator lease requires a non-empty key')
    }

    const slotKey = `${coordinatorType}:${key}`
    let slot = this.slots.get(slotKey)
    if (!slot) {
      slot = {
        slotKey,
        coordinatorType,
        roleSpace: roleSpaceOf(coordinatorType),
        key,
        lifecycle: this.lifecycle,
        leases: new Set(),
        binding: null,
        pendingAttempt: null,
        writtenAttempt: null,
        activeAttempts: new Set(),
        closed: false,
      }
      this.slots.set(slotKey, slot)
    }

    const registry = this
    const lease = {
      slot,
      lifecycle: slot.lifecycle,
      coordinatorType,
      key,
      active: true,
      /** Whether a rebootstrap ended the lease: its owner may acquire a new one. */
      reset: false,
      waiters: new Set(),
      get binding() {
        if (
          !this.active ||
          this.lifecycle !== registry.lifecycle ||
          slot.closed ||
          registry.slots.get(slot.slotKey) !== slot
        ) {
          return null
        }
        return slot.binding
      },
      release(options) {
        registry.releaseLease(lease, options)
      },
    }
    slot.leases.add(lease)
    return lease
  }

  /**
   * Releases one lease idempotently. When the last lease on a slot is released, deletes the slot
   * by identity, revokes unwritten discovery probes, and detaches its binding. When other leases
   * remain active on the slot, only waiters on this released lease are cancelled.
   * @param {object} lease
   * @returns {void}
   */
  releaseLease(lease, { keepIdle = false } = {}) {
    if (!lease || !lease.active) return
    lease.active = false
    const { slot } = lease
    slot.leases.delete(lease)
    const reason = new KafkaJSConnectionError(
      `Coordinator lease for ${slot.roleSpace} "${slot.key}" was released`
    )
    if (slot.leases.size === 0) {
      this.closeSlot(slot, reason, { keepIdle })
    }
    cancelWaiters(lease.waiters, reason)
  }

  /**
   * Invalidates `binding` only when it still matches the active lifecycle, lease, slot, and
   * current slot binding. Revokes only pending requests owned by `binding` and retires the
   * physical transport only if no other binding references it.
   * @param {object} lease
   * @param {object|null|undefined} binding
   * @param {Error} [error]
   * @returns {boolean} whether the binding was invalidated
   */
  invalidateBinding(lease, binding, error) {
    if (!lease || !lease.active || !binding) return false
    return this.invalidateSlotBinding(lease.slot, binding, error)
  }

  /**
   * Slot-scoped binding invalidation used both by `invalidateBinding` and by shared discovery
   * cleanup after a failed transport setup (independent of whether the initiating lease is still
   * active).
   * @private
   */
  invalidateSlotBinding(slot, binding, error) {
    if (
      !slot ||
      !binding ||
      binding.lifecycle !== this.lifecycle ||
      slot.closed ||
      this.slots.get(slot.slotKey) !== slot ||
      slot.binding !== binding
    ) {
      return false
    }

    slot.binding = null
    this.detachBinding(
      binding,
      error ||
        new KafkaJSConnectionError(
          `Coordinator binding for ${slot.roleSpace} "${slot.key}" was invalidated`,
          { broker: `${binding.host}:${binding.port}` }
        )
    )
    return true
  }

  /**
   * Returns the current binding of `(coordinatorType, key)` without creating a slot or a lease.
   * @param {object} params
   * @param {number} [params.coordinatorType=0]
   * @param {string} params.key
   * @returns {object|null} the active binding of the current lifecycle, or null
   */
  currentBinding({ coordinatorType = COORDINATOR_TYPES.GROUP, key }) {
    const binding = this.slots.get(`${coordinatorType}:${key}`)?.binding
    if (!binding || !binding.active || binding.lifecycle !== this.lifecycle) return null
    return binding
  }

  /**
   * Resolves a validated, connected coordinator binding for `lease`. Coalesces same-key lookups
   * when `force` is false; when `force` is true, starts a fresh shared discovery attempt that
   * becomes current once its physical `FindCoordinator` frame commits to the socket.
   *
   * A kept binding whose connection dropped is not reconnected on its own: the lookup discovers
   * again, so a coordinator that moved while disconnected is found instead of failing the caller,
   * and an answer naming the same destination keeps the binding. Discovery makes at most one
   * transport setup try; a setup failure rejects unchanged so the caller's own retry policy
   * decides when to try again.
   * @param {object} lease
   * @param {object} [options]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')} [options.fence]
   * @param {() => Error|null} [options.guard]
   * @param {number} [options.maxRetryTime] caps the discovery backoff of the attempt this call
   *   starts or joins: a joined attempt's later waits, and a wait already running, end no later
   *   than this many milliseconds after they began
   * @returns {Promise<object>} active `CoordinatorBinding`
   */
  async resolve(lease, { force = false, fence, guard, maxRetryTime } = {}) {
    const callerGuard = composeGuards(fenceGuardOf(fence), guard)
    this.assertLeaseActive(lease, { fence, guard: callerGuard })
    const { slot } = lease

    if (!force) {
      const existing = slot.binding
      if (
        existing &&
        existing.active &&
        !existing.transport.retired &&
        existing.transport.broker.isConnected()
      ) {
        return existing
      }

      const inflight = isEligibleAttempt(slot.writtenAttempt)
        ? slot.writtenAttempt
        : isEligibleAttempt(slot.pendingAttempt)
          ? slot.pendingAttempt
          : null
      if (inflight) {
        this.capBackoff(inflight, maxRetryTime)
        return await this.waitForAttempt(inflight, {
          lease,
          fence,
          guard: callerGuard,
        })
      }
    }

    const attempt = {
      id: ++this.nextAttemptId,
      lifecycle: slot.lifecycle,
      slot,
      coordinatorType: slot.coordinatorType,
      key: slot.key,
      written: false,
      cancelled: false,
      settled: false,
      waiters: 0,
      supersededBy: null,
      activeProbe: null,
      delayCancelers: new Set(),
      backoffCap: maxRetryTime ?? Infinity,
      runningDelays: new Set(),
      retrier: this.discoveryRetrier(maxRetryTime),
      promise: null,
    }

    slot.activeAttempts.add(attempt)
    if (!isEligibleAttempt(slot.writtenAttempt) && !isEligibleAttempt(slot.pendingAttempt)) {
      slot.pendingAttempt = attempt
    }
    attempt.promise = sharedSetup(() => this.runDiscoveryAttempt(attempt))
    attempt.promise.catch(() => {})

    return await this.waitForAttempt(attempt, {
      lease,
      fence,
      guard: callerGuard,
    })
  }

  /**
   * Executes one guarded coordinator RPC on `lease`'s bound width-1 transport, attaching the
   * binding identity as the queue `owner` and composing the binding guard, producer fence, and
   * caller guard across setup, auth, encode, and final wire write.
   * @template T
   * @param {object} lease
   * @param {(broker: Broker, binding: object) => Promise<T>} work
   * @param {object} [options]
   * @param {object} [options.binding] explicit pre-resolved binding to fence against
   * @param {(frameLength?: number) => Error|null} [options.guard]
   * @param {(() => (() => void)|void)|null} [options.onWrite]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')} [options.fence] the caller's waiter fence: its
   *   close rejects the caller at once, and while the work runs (`holdCall`) unless `replyFence`
   *   is given
   * @param {import('../producer/generation')|null} [options.replyFence=fence] the fence whose close
   *   rejects the caller while the work runs (`holdCall`). A work that still reads its reply after
   *   `fence` closed (an `ON_DECODED` observer) passes one that does not close with it, or `null`
   *   to wait for the reply as without a fence
   * @returns {Promise<T>}
   */
  async send(
    lease,
    work,
    { binding = null, guard = null, onWrite = null, force = false, fence, replyFence = fence } = {}
  ) {
    const fenceGuard = fenceGuardOf(fence)
    const callerGuard = composeGuards(fenceGuard, guard)
    this.assertLeaseActive(lease, { fence, guard: callerGuard })
    const activeBinding = binding || (await this.resolve(lease, { force, fence, guard }))
    const ownershipCheck = composeGuards(this.bindingGuard(lease, activeBinding), fenceGuard)
    const composedGuard = guard
      ? (frameLength) =>
          evaluateGuard(ownershipCheck) ||
          evaluateGuard(guard, frameLength) ||
          evaluateGuard(ownershipCheck)
      : ownershipCheck
    throwIfRefused(composedGuard)

    const { transport } = activeBinding
    const connectBinding = binding
      ? () => this.ensureTransportConnected(transport)
      : () => this.ensureBindingConnected(lease.slot, activeBinding)
    const ensureReady = () =>
      this.waitForShared(connectBinding(), {
        lease,
        binding: activeBinding,
        fence,
        guard: composedGuard,
      })

    await ensureReady()
    throwIfRefused(composedGuard)

    const sent = withRequestAuthority(
      {
        broker: transport.broker,
        guard: composedGuard,
        revalidate: ownershipCheck,
        owner: activeBinding,
        onWrite,
        ensureReady,
      },
      () => work(transport.broker, activeBinding)
    )
    return await this.holdCall(transport, sent, replyFence)
  }

  /**
   * Executes one batched coordinator RPC covering multiple `{ lease, binding }` entries that
   * share the same physical transport. Captures all individual binding identities as the queue
   * `owner` array so revoking any one key detaches the unwritten batch before it writes.
   * @template T
   * @param {Array<{ lease: object, binding: object }>} entries
   * @param {(broker: Broker, entries: ReadonlyArray<Readonly<{ lease: object, binding: object }>>) => Promise<T>} work
   * @param {object} [options]
   * @param {(frameLength?: number) => Error|null} [options.guard]
   * @param {(() => (() => void)|void)|null} [options.onWrite]
   * @param {import('../producer/generation')} [options.fence]
   * @returns {Promise<T>}
   */
  async sendBatch(entries, work, { guard = null, onWrite = null, fence } = {}) {
    if (!Array.isArray(entries) || entries.length === 0) {
      throw new KafkaJSNonRetriableError('Coordinator batch send requires at least one entry')
    }

    const snapshot = Object.freeze(
      entries.map((entry) =>
        Object.freeze({ ...entry, lease: entry?.lease, binding: entry?.binding })
      )
    )

    const transport = snapshot[0].binding?.transport
    if (!transport) {
      throw new KafkaJSConnectionError('Coordinator batch entry has no transport')
    }
    for (const entry of snapshot) {
      if (!entry.binding || entry.binding.transport !== transport) {
        throw new KafkaJSNonRetriableError(
          'Coordinator batch entries must share the same physical transport'
        )
      }
    }

    const fenceGuard = fenceGuardOf(fence)
    const guards = snapshot.map(({ lease, binding }) => this.bindingGuard(lease, binding))
    const ownershipCheck = () => {
      for (const check of guards) {
        const refusal = check()
        if (refusal) return refusal
      }
      return evaluateGuard(fenceGuard)
    }
    const batchGuard = guard
      ? (frameLength) =>
          evaluateGuard(ownershipCheck) ||
          evaluateGuard(guard, frameLength) ||
          evaluateGuard(ownershipCheck)
      : ownershipCheck

    throwIfRefused(batchGuard)

    const ensureReady = () =>
      this.waitForShared(this.ensureTransportConnected(transport), {
        entries: snapshot,
        fence,
        guard: batchGuard,
      })

    await ensureReady()
    throwIfRefused(batchGuard)

    const owners = snapshot.map(({ binding }) => binding)
    const sent = withRequestAuthority(
      {
        broker: transport.broker,
        guard: batchGuard,
        revalidate: ownershipCheck,
        owner: owners,
        onWrite,
        ensureReady,
      },
      () => work(transport.broker, snapshot)
    )
    return await this.holdCall(transport, sent, fence)
  }

  /**
   * Gives a call's caller its answer and counts the call as one `transport` must wait for at its
   * close (`untilIdle`) until the work settles. A closed fence has already rejected its caller: it
   * rejects the caller at once with its error, as `waitForShared` does, and the call stops
   * counting, so closing the transport rejects its request. A call without a fence counts until
   * it settles.
   * @private
   * @template T
   * @param {object} transport the transport the work writes on
   * @param {Promise<T>|T} sent the started work
   * @param {import('../producer/generation')|null|undefined} fence the caller's waiter fence
   * @returns {Promise<T>}
   */
  holdCall(transport, sent, fence) {
    const call = {}
    transport.calls.add(call)
    const leave = () => this.endCall(transport, call)
    const unregister = fence ? fence.register(leave) : null
    const settle = () => {
      unregister?.()
      leave()
    }
    const work = Promise.resolve(sent)
    work.then(settle, settle)
    return fence ? fence.wait(work) : work
  }

  /**
   * Stops counting `call` on `transport`; the last one ends the transport's close wait.
   * @private
   * @param {object} transport
   * @param {object} call a record from `holdCall` or `acquireDirect`
   * @returns {void}
   */
  endCall(transport, call) {
    if (transport.calls.delete(call) && transport.calls.size === 0) transport.idleWait?.done()
  }

  /**
   * Resets all slots and retires all coordinator transports on rebootstrap, advancing the
   * lifecycle first so late discovery or setup callbacks from the old lifecycle are inert.
   * Drains are reserved before any synchronous revocation observer runs and remain tracked so
   * `disconnect()` awaits them.
   * @param {object} [options]
   * @returns {void}
   */
  reset(options) {
    this.lifecycle += 1
    const reason = new KafkaJSConnectionError('Cluster coordinator registry was reset')
    const slots = [...this.slots.values()]
    this.slots.clear()

    const transports = [...this.transports.values()]
    this.transports.clear()
    this.idleTransports.clear()

    const reservations = transports.map((transport) => this.reserveDrain(transport))
    try {
      for (const slot of slots) {
        for (const lease of slot.leases) lease.reset = true
        this.closeSlot(slot, reason, { deferRetire: true })
      }
      for (const transport of transports) {
        this.retireTransport(transport, options)
      }
    } finally {
      for (const complete of reservations) {
        complete(Promise.resolve())
      }
    }
  }

  /**
   * Disconnects and drains every live and already-draining coordinator transport, waiting for
   * all drains to settle under `options.drainTimeout`. Reserves teardown for the full detached
   * set before publishing synchronous revocations so nested disconnects cannot hide a transport
   * from a shorter outer bound. Each physical transport is retired at most once, and overlapping
   * drains preserve the shortest bound without swallowing prior close failures.
   * @param {object} [options]
   * @param {number} [options.drainTimeout]
   * @returns {Promise<void>}
   */
  async disconnect(options) {
    this.lifecycle += 1
    const reason = new KafkaJSConnectionError('Cluster disconnected')
    const alreadyDraining = [...this.draining.keys()]

    const slots = [...this.slots.values()]
    this.slots.clear()

    const liveTransports = [...this.transports.values()]
    this.transports.clear()
    this.idleTransports.clear()

    const targetTransports = new Set([...alreadyDraining, ...liveTransports])
    const reservations = liveTransports.map((transport) => this.reserveDrain(transport))
    const settlements = []
    const requestedTimeout =
      typeof options?.drainTimeout === 'number' ? options.drainTimeout : undefined

    try {
      for (const slot of slots) {
        this.closeSlot(slot, reason, { deferRetire: true })
      }

      for (const transport of targetTransports) {
        if (!transport.retired) {
          this.retireTransport(transport, options)
        } else if (
          requestedTimeout !== undefined &&
          requestedTimeout < transport.activeDrainTimeout
        ) {
          transport.activeDrainTimeout = requestedTimeout
          transport.idleWait?.shorten(requestedTimeout)
        }
      }
    } finally {
      for (const complete of reservations) {
        complete(Promise.resolve())
      }
    }

    const allTransports = new Set([...targetTransports, ...this.draining.keys()])
    await Promise.all([...allTransports].map((transport) => this.draining.get(transport)))
    for (const transport of allTransports) {
      if (transport.drainPromise) {
        settlements.push(transport.drainPromise)
      }
    }
    const settled = await Promise.allSettled(settlements)
    const failure = settled.find(({ status }) => status === 'rejected')
    if (failure) throw failure.reason
    for (const transport of allTransports) {
      if (transport.drainFailure) {
        throw transport.drainFailure.reason
      }
    }
  }

  /**
   * Runs outer retry loop for one shared slot discovery attempt: raw `FindCoordinator`
   * discovery, answer validation, physical binding publication, and width-1 coordinator
   * transport setup. Runs outside any individual caller's deadline, fence, or lease authority.
   * @private
   */
  async runDiscoveryAttempt(attempt) {
    const { slot } = attempt
    const isSlotAlive = () =>
      this.lifecycle === attempt.lifecycle && !slot.closed && this.slots.get(slot.slotKey) === slot

    const attemptGuard = () => {
      if (attempt.cancelled || !isSlotAlive()) {
        return new KafkaJSConnectionError(
          `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was cancelled`
        )
      }
      if (attempt.supersededBy) {
        return new KafkaJSConnectionError(
          `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was superseded`
        )
      }
      return null
    }

    const createOnPhysicalWrite = (probe) => () => {
      const refusal = attemptGuard()
      if (refusal) throw refusal

      // Return post-write commit so ownership promotion and pending revocation run synchronously
      // only AFTER socket.write succeeds and the request is registered in `inflight`.
      return () => {
        probe.written = true
        attempt.written = true
        slot.writtenAttempt = attempt
        slot.pendingAttempt = null

        const toRevoke = []
        const delayCancelers = []
        for (const other of slot.activeAttempts) {
          if (other === attempt || other.settled || other.cancelled) continue
          this.supersedeAttempt(other, attempt)
          if (other.delayCancelers && other.delayCancelers.size > 0) {
            delayCancelers.push(other.delayCancelers)
          }
          const otherProbe = other.activeProbe
          if (otherProbe && !otherProbe.written && otherProbe.broker) {
            toRevoke.push({ broker: otherProbe.broker, owner: otherProbe })
          }
        }

        if (delayCancelers.length > 0 || toRevoke.length > 0) {
          const reason = new KafkaJSConnectionError(
            `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was superseded`
          )
          for (const cancelers of delayCancelers) {
            cancelWaiters(cancelers, reason)
          }
          for (const { broker, owner } of toRevoke) {
            broker.revokePending(owner, reason)
          }
        }
      }
    }

    const attemptScope = {
      guard: attemptGuard,
      own: (cleanup) => {
        const refusal = attemptGuard()
        if (refusal) {
          cleanup(refusal)
          return () => {}
        }
        attempt.delayCancelers.add(cleanup)
        return () => attempt.delayCancelers.delete(cleanup)
      },
      wait: (run) => run(),
      delay: (ms) =>
        new Promise((resolve, reject) => {
          const refusal = attemptGuard()
          if (refusal) {
            reject(refusal)
            return
          }
          let settled = false
          let duration = Math.min(ms, attempt.backoffCap)
          const startedAt = performance.now()
          const finish = () => {
            settled = true
            clearTimeout(timer)
            attempt.delayCancelers.delete(cancel)
            attempt.runningDelays.delete(shorten)
          }
          const cancel = (error) => {
            if (settled) return
            finish()
            reject(error)
          }
          const fire = () => {
            if (settled) return
            finish()
            resolve()
          }
          const shorten = (cap) => {
            if (settled || cap >= duration) return
            duration = cap
            clearTimeout(timer)
            timer = setTimeout(fire, Math.max(0, startedAt + cap - performance.now()))
          }
          let timer = setTimeout(fire, duration)
          attempt.delayCancelers.add(cancel)
          attempt.runningDelays.add(shorten)
        }),
    }

    // What the attempt forwards with `bail` (a coordinator setup failure, a refusal) is someone
    // else's error: only what its own retrier spent ends the lookup.
    let forwarded
    try {
      return await attempt.retrier(async (bailWith, retryCount, retryTime) => {
        const bail = (error) => {
          forwarded = error
          return bailWith(error)
        }
        if (attempt.supersededBy) {
          return await this.followWinner(attempt)
        }
        const entryRefusal = attemptGuard()
        if (entryRefusal) return bail(entryRefusal)

        try {
          const { coordinator, probe } = await this.discoverMetadata(attempt, {
            attemptGuard,
            createOnPhysicalWrite,
            attemptScope,
          })

          if (attempt.supersededBy) {
            return await this.followWinner(attempt)
          }

          if (!isValidCoordinator(coordinator)) {
            throw new KafkaJSError(
              `FindCoordinator response names an unusable coordinator: node ${coordinator?.nodeId} at ${coordinator?.host}:${coordinator?.port}`,
              { retriable: true }
            )
          }

          if (!this.canPublish(attempt, probe)) {
            if (attempt.supersededBy) {
              return await this.followWinner(attempt)
            }
            return bail(
              new KafkaJSConnectionError(
                `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was cancelled`
              )
            )
          }

          const binding = this.publishBinding(slot, coordinator)
          try {
            await this.ensureTransportConnected(binding.transport)
          } catch (setupError) {
            this.invalidateSlotBinding(slot, binding, setupError)
            if (attempt.supersededBy) {
              return await this.followWinner(attempt)
            }
            // One setup try per caller attempt: the caller's retry policy owns the next one.
            return bail(setupError)
          }

          if (attempt.supersededBy) {
            return await this.followWinner(attempt)
          }
          if (!this.canPublish(attempt, probe) || slot.binding !== binding || !binding.active) {
            return bail(
              new KafkaJSConnectionError(
                `Coordinator binding for ${slot.roleSpace} "${slot.key}" was replaced during setup`
              )
            )
          }

          return binding
        } catch (error) {
          if (attempt.supersededBy) {
            return await this.followWinner(attempt)
          }

          if (attempt.cancelled || !isSlotAlive()) {
            return bail(error)
          }

          if (
            error?.name === 'KafkaJSBrokerNotFound' ||
            error?.type === 'GROUP_COORDINATOR_NOT_AVAILABLE'
          ) {
            this.logger.debug(`${error?.message}, refreshing metadata and trying again...`, {
              groupId: slot.key,
              coordinatorType: slot.coordinatorType,
              retryCount,
              retryTime,
            })
            await withDiscoveryScope(attemptScope, () => this.cluster.refreshMetadataBestEffort())
            if (attempt.supersededBy) {
              return await this.followWinner(attempt)
            }
            const recoveryRefusal = attemptGuard()
            if (recoveryRefusal) {
              return bail(recoveryRefusal)
            }
            if (error?.type === 'GROUP_COORDINATOR_NOT_AVAILABLE') {
              this.logger.debug('Group coordinator not available, retrying...', {
                groupId: slot.key,
                retryCount,
                retryTime,
              })
            }
            throw error
          }

          if (isRetriableSetupFailure(error) || LookupFailures.isTransientEnd(error)) throw error

          return bail(error)
        }
      }, attemptScope)
    } catch (error) {
      if (attempt.supersededBy) {
        return await this.followWinner(attempt)
      }
      throw error === forwarded ? error : spentLookup(error)
    } finally {
      cancelWaiters(
        attempt.delayCancelers,
        new KafkaJSConnectionError(
          `Coordinator discovery for ${slot.roleSpace} "${slot.key}" settled`
        )
      )
      attempt.settled = true
      attempt.activeProbe = null
      slot.activeAttempts.delete(attempt)
      if (slot.pendingAttempt === attempt) {
        slot.pendingAttempt = null
      }
      if (slot.writtenAttempt === attempt) {
        slot.writtenAttempt = null
      }
    }
  }

  /**
   * One `FindCoordinator` pass over the peers, preserving peer order, seed-only fallback and
   * refusal/lastError attribution. Each peer is asked once; the attempt's retrier owns every
   * retry. Tracks owner and write state per physical probe so a probe stays revocable even after
   * an earlier probe in the same attempt wrote and failed.
   *
   * A peer's failure, and a dial that failed before any peer was asked (a rejected login, say), are
   * counted by `LookupFailures`, which ends a pass no peer answered: a transient failure goes to
   * the attempt's retrier (2.2.4 also retried a refused connection; the Java client retries
   * COORDINATOR_NOT_AVAILABLE after a backoff), a permanent one ends the lookup as `refused`. A
   * dial whose connection retrier gave up on a transient failure ends the lookup at once with the
   * lookup's own copy of that budget (`unavailable` or `deadline`), spending no other budget. The
   * attempt marks what its retrier spends (`spentLookup`), so every caller reads the outcome
   * rather than the codes the errors copy.
   * @private
   */
  async discoverMetadata(attempt, { attemptGuard, createOnPhysicalWrite, attemptScope = null }) {
    const { slot } = attempt
    const { key: groupId, coordinatorType } = slot
    const failures = new LookupFailures({ ownsBudgets: true })

    const findCoordinator = async ({ nodeId, broker }) => {
      if (attempt.supersededBy || attempt.cancelled) {
        return ABORTED
      }
      const scopeRefusal = attemptScope?.guard()
      if (scopeRefusal) throw scopeRefusal

      const probe = { attempt, broker, written: false }
      attempt.activeProbe = probe
      try {
        let brokerMetadata
        try {
          brokerMetadata = await broker.findGroupCoordinator({
            groupId,
            coordinatorType,
            guard: attemptGuard,
            [ON_WRITE]: createOnPhysicalWrite(probe),
            [OWNER]: probe,
          })
        } finally {
          if (attempt.activeProbe === probe) {
            attempt.activeProbe = null
          }
        }

        if (attempt.supersededBy || attempt.cancelled) {
          return ABORTED
        }
        this.logger.debug('Found group coordinator', {
          broker: brokerMetadata.host,
          nodeId: brokerMetadata.coordinator?.nodeId,
        })
        return { ...brokerMetadata, probe }
      } catch (error) {
        if (attempt.supersededBy || attempt.cancelled) {
          return ABORTED
        }
        this.logger.debug('Tried to find group coordinator', {
          nodeId,
          groupId,
          error,
        })
        throw failures.record(error, nodeId)
      }
    }

    const dialFailed = (error) => {
      if (attempt.supersededBy || attempt.cancelled || evaluateGuard(attemptGuard)) throw error
      failures.recordDial(error)
      return null
    }

    throwIfRefused(attemptGuard)

    let brokerMetadata
    if (this.cluster.brokerPool.getNodeIds().length > 0) {
      brokerMetadata = await this.cluster.brokerPool
        .withBroker(findCoordinator, {
          guard: attemptGuard,
          ...(attemptScope ? { preDialCancel: (fn) => attemptScope.own(fn) } : null),
        })
        .catch(dialFailed)
    } else {
      throwIfRefused(attemptGuard)
      let broker
      try {
        broker = await this.cluster.brokerPool.findConnectedBroker({
          guard: attemptGuard,
          retryScope: attemptScope,
        })
      } catch (error) {
        const guardRefusal = evaluateGuard(attemptGuard)
        if (guardRefusal) throw guardRefusal
        const transportCause = unwrapSeedTransportCause(error)
        if (transportCause) {
          const message = `FindCoordinator failed on the seed broker: ${transportCause.message}`
          throw new KafkaJSBrokerNotFound(message, { cause: transportCause })
        }
        failures.recordDial(error)
        failures.end()
      }
      throwIfRefused(attemptGuard)
      brokerMetadata = await findCoordinator({
        nodeId: broker.nodeId,
        broker,
      }).catch((error) => {
        if (attempt.supersededBy || attempt.cancelled || evaluateGuard(attemptGuard)) throw error
        const transportCause = unwrapSeedTransportCause(error)
        if (transportCause) {
          const message = `FindCoordinator failed on the seed broker: ${transportCause.message}`
          throw new KafkaJSBrokerNotFound(message, { cause: transportCause })
        }
        return null
      })
    }

    if (brokerMetadata === ABORTED || attempt.supersededBy || attempt.cancelled) {
      throw (
        evaluateGuard(attemptGuard) ||
        new KafkaJSConnectionError(
          `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was superseded`
        )
      )
    }

    if (brokerMetadata) {
      return brokerMetadata
    }
    failures.end()
  }

  /**
   * Follows a supersession chain to the winning discovery attempt on the same slot.
   * @private
   */
  async followWinner(attempt) {
    const resolveTerminalWinner = () => {
      let current = attempt.supersededBy
      while (current && current.supersededBy) {
        current = current.supersededBy
      }
      return current
    }

    for (;;) {
      const winner = resolveTerminalWinner()
      if (!winner || !winner.promise) {
        throw new KafkaJSConnectionError(
          `Coordinator discovery for ${attempt.slot.roleSpace} "${attempt.slot.key}" was superseded`
        )
      }
      try {
        const result = await winner.promise
        const nextWinner = resolveTerminalWinner()
        if (nextWinner && nextWinner !== winner) {
          continue
        }
        return result
      } catch (error) {
        const nextWinner = resolveTerminalWinner()
        if (nextWinner && nextWinner !== winner) {
          continue
        }
        throw error
      }
    }
  }

  /**
   * @private
   */
  canPublish(attempt, probe) {
    return (
      this.lifecycle === attempt.lifecycle &&
      attempt.written &&
      Boolean(probe && probe.attempt === attempt && probe.written === true) &&
      !attempt.cancelled &&
      !attempt.supersededBy &&
      !attempt.slot.closed &&
      this.slots.get(attempt.slot.slotKey) === attempt.slot &&
      attempt.slot.writtenAttempt === attempt
    )
  }

  /**
   * Publishes a validated coordinator binding onto `slot`, reusing an existing physical transport
   * for the same `(roleSpace, nodeId, host, port, securityContext)` and revoking only pending
   * requests of the superseded binding.
   * @private
   */
  publishBinding(slot, { nodeId, host, port }) {
    const existing = slot.binding
    if (
      existing &&
      existing.active &&
      !existing.transport.retired &&
      existing.nodeId === nodeId &&
      existing.host === host &&
      existing.port === port
    ) {
      return existing
    }

    const transport = this.acquireTransport({
      roleSpace: slot.roleSpace,
      nodeId,
      host,
      port,
    })

    const binding = {
      id: ++this.nextBindingId,
      lifecycle: this.lifecycle,
      slot,
      coordinatorType: slot.coordinatorType,
      key: slot.key,
      nodeId,
      host,
      port,
      transport,
      active: true,
      waiters: new Set(),
    }

    transport.refs.add(binding)
    slot.binding = binding

    if (existing) {
      this.detachBinding(
        existing,
        new KafkaJSConnectionError(
          `Coordinator for ${slot.roleSpace} "${slot.key}" moved to ${host}:${port}`,
          { broker: `${existing.host}:${existing.port}` }
        )
      )
    }

    return binding
  }

  /**
   * The retrier of one discovery attempt: the client's retry policy, with its backoff capped at
   * `maxRetryTime` when the starting caller paces its own retries (the consumer-protocol
   * heartbeat, as Java caps FindCoordinator retries at `retry.backoff.max.ms`). A capped retrier
   * is built directly, not through the admin `retrierOf`, so it ignores any admin deadline scope:
   * admin callers must not pass `maxRetryTime`.
   * @private
   * @param {number} [maxRetryTime]
   * @returns {Function} retrier
   */
  discoveryRetrier(maxRetryTime) {
    if (maxRetryTime == null) return this.cluster.retryFor()
    const options = this.cluster.retryOptions
    const configured = options.maxRetryTime ?? createRetry.defaults.maxRetryTime
    const cap = Math.min(configured, maxRetryTime)
    return createRetry({
      ...options,
      maxRetryTime: cap,
      initialRetryTime: Math.min(
        options.initialRetryTime ?? createRetry.defaults.initialRetryTime,
        cap
      ),
    })
  }

  /**
   * Tightens the backoff of a running discovery attempt for a joining caller that paces its own
   * retries: later waits are capped at `maxRetryTime`, and a running wait ends no later than
   * `maxRetryTime` after it began. A looser or absent cap changes nothing.
   * @private
   * @param {object} attempt
   * @param {number} [maxRetryTime]
   * @returns {void}
   */
  capBackoff(attempt, maxRetryTime) {
    if (maxRetryTime == null || maxRetryTime >= attempt.backoffCap) return
    attempt.backoffCap = maxRetryTime
    for (const shorten of attempt.runningDelays) shorten(maxRetryTime)
  }

  /**
   * Leases an ordinary-role transport addressed to one broker, for direct calls of a public
   * coordinator Broker whose destination has no matching ordinary table entry. Overlapping calls
   * to one destination share it; the last release retires it, and releasing twice counts once.
   * Never published into ordinary membership, and revoked with the lifecycle on disconnect or
   * rebootstrap. Each lease is one call its caller waits for, so a close of the transport waits
   * for it until it is released (`untilIdle`).
   * @param {{ nodeId: number, host: string, port: number }} destination
   * @returns {{ broker: Broker, ready: () => Promise<void>, release: () => void }}
   */
  acquireDirect({ nodeId, host, port }) {
    const transport = this.acquireTransport({ roleSpace: 'direct', nodeId, host, port })
    const ref = {}
    transport.refs.add(ref)
    transport.calls.add(ref)
    return {
      broker: transport.broker,
      ready: () => this.ensureTransportConnected(transport),
      release: () => {
        this.endCall(transport, ref)
        transport.refs.delete(ref)
        if (transport.refs.size === 0) this.retireTransport(transport)
      },
    }
  }

  /**
   * Synchronously acquires or creates a physical transport for
   * `(roleSpace, nodeId, host, port, securityContext)`: width-1 coordinator role for coordinator
   * role spaces, width-2 ordinary role for the `direct` space.
   * @private
   */
  acquireTransport({ roleSpace, nodeId, host, port }) {
    const key = JSON.stringify([roleSpace, nodeId, host, port, this.securityContextKey])
    const existing = this.transports.get(key)
    if (existing && !existing.retired && existing.lifecycle === this.lifecycle) {
      this.idleTransports.delete(existing)
      return existing
    }

    const direct = roleSpace === 'direct'
    const brokerPool = this.cluster.brokerPool
    const pool = this.cluster.connectionPoolBuilder.buildAddressed({
      host,
      port,
      role: direct ? 'ordinary' : 'coordinator',
      poolSize: direct ? 2 : 1,
      authenticationTimeout: brokerPool.authenticationTimeout,
    })
    pool.setupStates = brokerPool.ensureSetupStates(pool.setupPolicy)

    const broker = new Broker({
      connectionPool: pool,
      logger: this.rootLogger,
      nodeId,
      authenticationTimeout: brokerPool.authenticationTimeout,
      allowAutoTopicCreation: this.cluster.allowAutoTopicCreation,
      metadataRecoveryStrategy: 'none',
      metadataClusterCheck: false,
      metadataIdentity: null,
      onApiVersionsFailure: null,
      onReady: null,
    })

    const transport = {
      key,
      lifecycle: this.lifecycle,
      roleSpace,
      nodeId,
      host,
      port,
      securityContextKey: this.securityContextKey,
      pool,
      broker,
      refs: new Set(),
      /** @type {Set<object>} calls a caller still waits for (`holdCall`, `acquireDirect`) */
      calls: new Set(),
      /** @type {{ done: () => void, shorten: (bound: number) => void }|null} its close's wait */
      idleWait: null,
      retired: false,
      connectPromise: null,
      drainPromise: null,
      drainFailure: null,
      activeDrainTimeout: Infinity,
    }
    this.transports.set(key, transport)
    return transport
  }

  /**
   * Ensures `binding`'s physical transport is connected and invalidates that exact binding at the
   * slot boundary if shared transport setup itself fails (never disturbing a newer binding
   * installed concurrently and never invalidating on caller-side cancellation).
   * @private
   */
  ensureBindingConnected(slot, binding) {
    const connectPromise = this.ensureTransportConnected(binding.transport).catch((error) => {
      this.invalidateSlotBinding(slot, binding, error)
      throw error
    })
    connectPromise.catch(() => {})
    return connectPromise
  }

  /**
   * Connects a coordinator transport lazily with coalescing at the physical transport level
   * (outside any individual caller's lease, binding, fence, guard, or deadline). A setup the
   * broker refused with ILLEGAL_SASL_STATE drops the connection and rejects with a retriable
   * error, as an ordinary broker's setup does, so the next setup opens a fresh socket.
   * @private
   * @param {object} transport
   * @returns {Promise<void>}
   */
  ensureTransportConnected(transport) {
    if (transport.retired || transport.lifecycle !== this.lifecycle) {
      return Promise.reject(
        new KafkaJSConnectionError('Coordinator transport was retired', {
          broker: `${transport.host}:${transport.port}`,
        })
      )
    }

    if (transport.broker.isConnected()) {
      return Promise.resolve()
    }

    if (transport.connectPromise) {
      return transport.connectPromise
    }

    const connectPromise = sharedSetup(async () => {
      try {
        await transport.broker.connect({ guard: this.transportGuard(transport) })
        if (transport.retired || transport.lifecycle !== this.lifecycle) {
          throw new KafkaJSConnectionError('Coordinator transport was retired', {
            broker: `${transport.host}:${transport.port}`,
          })
        }
      } catch (error) {
        if (!isIllegalSaslState(error)) throw error
        try {
          await transport.broker.disconnect()
        } catch (closeError) {
          this.logger.debug('Dropping a coordinator connection after ILLEGAL_SASL_STATE failed', {
            broker: `${transport.host}:${transport.port}`,
            error: closeError?.message ?? String(closeError),
          })
        }
        throw illegalSaslStateFailure(error)
      } finally {
        if (transport.connectPromise === connectPromise) {
          transport.connectPromise = null
        }
      }
    })
    connectPromise.catch(() => {})
    transport.connectPromise = connectPromise
    return connectPromise
  }

  /**
   * Waits for a shared discovery attempt while tracking its active waiters across supersession
   * chains so that a winning attempt stays alive while any direct or inherited caller remains, and
   * is cancelled promptly once every caller across the chain has left.
   * @private
   */
  async waitForAttempt(attempt, options) {
    this.updateAttemptWaiters(attempt, 1)
    try {
      return await this.waitForShared(attempt.promise, options)
    } finally {
      this.updateAttemptWaiters(attempt, -1)
    }
  }

  /**
   * Links or retargets `other` as superseded by `winner` and moves `other`'s live waiter count
   * onto the winning chain immediately so cancelling `winner`'s own direct callers cannot cancel
   * `winner` while `other` still has live callers, including when an intermediate winner already
   * settled before `winner` wrote.
   * @private
   */
  supersedeAttempt(other, winner) {
    if (!other || !winner || other === winner) return
    let tail = other
    while (tail.supersededBy) {
      tail = tail.supersededBy
    }
    if (tail === winner) return

    const previous = other.supersededBy
    if (previous && other.waiters > 0) {
      this.updateAttemptWaiters(previous, -other.waiters, { cancelOnZero: false })
    }
    other.supersededBy = winner
    if (other.waiters > 0) {
      this.updateAttemptWaiters(winner, other.waiters)
    }
  }

  /**
   * Applies a waiter count delta along `attempt`'s supersession chain up to the current root
   * attempt, cancelling the root if its effective waiter count drops to zero before it settles.
   * @private
   */
  updateAttemptWaiters(attempt, delta, { cancelOnZero = true } = {}) {
    if (!attempt || delta === 0) return
    let current = attempt
    while (current) {
      current.waiters += delta
      if (current.supersededBy) {
        current = current.supersededBy
      } else {
        if (cancelOnZero && current.waiters === 0 && !current.settled) {
          this.cancelAttempt(
            current,
            new KafkaJSConnectionError(
              `Coordinator discovery for ${current.slot.roleSpace} "${current.slot.key}" was abandoned`
            )
          )
        }
        break
      }
    }
  }

  /**
   * Cancels an abandoned discovery attempt: marks it cancelled, clears its slot pointers, cancels
   * any pending retry backoff or setup timers, and revokes any unwritten probe.
   * @private
   */
  cancelAttempt(attempt, reason) {
    if (attempt.cancelled || attempt.settled) return
    attempt.cancelled = true
    const { slot } = attempt
    if (slot.pendingAttempt === attempt) slot.pendingAttempt = null
    if (slot.writtenAttempt === attempt) slot.writtenAttempt = null
    if (attempt.delayCancelers && attempt.delayCancelers.size > 0) {
      cancelWaiters(attempt.delayCancelers, reason)
    }
    const probe = attempt.activeProbe
    if (probe && !probe.written && probe.broker) {
      probe.broker.revokePending(probe, reason)
    }
  }

  /**
   * Waits for a shared discovery or transport-setup promise under an individual caller's own
   * lease, binding, producer fence, guard, and deadline so caller cancellation never aborts or
   * poisons the shared work for coalesced peers.
   * @private
   */
  async waitForShared(
    promise,
    { lease = null, binding = null, entries = null, fence = null, guard = null } = {}
  ) {
    const checkCaller = () => {
      if (lease) {
        this.assertLeaseActive(lease, { fence, guard })
      } else {
        fence?.check()
        checked(null)
        throwIfRefused(guard)
      }
      if (binding) {
        throwIfRefused(this.bindingGuard(lease, binding))
      }
    }

    checkCaller()

    const waiterSets = []
    if (lease?.waiters) waiterSets.push(lease.waiters)
    if (binding?.waiters) waiterSets.push(binding.waiters)
    if (entries) {
      for (const entry of entries) {
        if (entry.lease?.waiters) waiterSets.push(entry.lease.waiters)
        if (entry.binding?.waiters) waiterSets.push(entry.binding.waiters)
      }
    }

    let cleanup = () => {}
    const awaitWithLocalCancel = () => {
      if (waiterSets.length === 0) {
        return promise
      }
      return new Promise((resolve, reject) => {
        let done = false
        const onCancel = (error) => {
          if (done) return
          done = true
          cleanup()
          reject(error)
        }
        cleanup = () => {
          for (const set of waiterSets) {
            set.delete(onCancel)
          }
        }
        for (const set of waiterSets) {
          set.add(onCancel)
        }
        Promise.resolve(promise).then(
          (value) => {
            if (done) return
            done = true
            cleanup()
            resolve(value)
          },
          (error) => {
            if (done) return
            done = true
            cleanup()
            reject(error)
          }
        )
      })
    }

    const fenced = () => (fence ? fence.wait(awaitWithLocalCancel()) : awaitWithLocalCancel())
    let value
    try {
      value = await waitOf(fenced)
    } finally {
      cleanup()
    }
    checkCaller()
    return value
  }

  /**
   * Closes a slot by identity, revoking all unwritten discovery probes and detaching its binding.
   * @private
   */
  closeSlot(slot, reason, retireOptions) {
    if (slot.closed) return
    slot.closed = true
    if (this.slots.get(slot.slotKey) === slot) {
      this.slots.delete(slot.slotKey)
    }

    const toRevoke = []
    const delayCancelers = []
    for (const attempt of slot.activeAttempts) {
      attempt.cancelled = true
      if (attempt.delayCancelers && attempt.delayCancelers.size > 0) {
        delayCancelers.push(attempt.delayCancelers)
      }
      const probe = attempt.activeProbe
      if (probe && !probe.written && probe.broker) {
        toRevoke.push({ broker: probe.broker, owner: probe })
      }
    }
    slot.pendingAttempt = null
    slot.writtenAttempt = null

    const leases = [...slot.leases]
    slot.leases.clear()
    for (const lease of leases) {
      lease.active = false
    }

    const binding = slot.binding
    slot.binding = null
    if (binding) {
      this.detachBinding(binding, reason, retireOptions)
    }

    for (const cancelers of delayCancelers) {
      cancelWaiters(cancelers, reason)
    }

    for (const { broker, owner } of toRevoke) {
      broker.revokePending(owner, reason)
    }

    for (const lease of leases) {
      cancelWaiters(lease.waiters, reason)
    }
  }

  /**
   * Detaches one binding: marks it inactive, cancels waiters on it, revokes only its pending
   * requests on its physical transport, drops its transport reference, and retires the transport
   * when its last reference is released unless a successful offset poll keeps it for reuse.
   * @private
   */
  detachBinding(binding, error, retireOptions) {
    if (!binding.active) return
    binding.active = false
    cancelWaiters(binding.waiters, error)
    const { transport } = binding
    transport.broker.revokePending(binding, error)
    transport.refs.delete(binding)
    if (transport.refs.size === 0 && !retireOptions?.deferRetire) {
      if (retireOptions?.keepIdle && !transport.retired && transport.broker.isConnected()) {
        this.idleTransports.add(transport)
        if (this.idleTransports.size > MAX_IDLE_TRANSPORTS) {
          this.retireTransport(this.idleTransports.values().next().value)
        }
        return
      }
      this.retireTransport(transport, retireOptions)
    }
  }

  /**
   * Retires an unreferenced physical transport once and closes it in the background while
   * reserving its drain record BEFORE removing it from the live map or starting `broker.retire`,
   * so any synchronous reentrant `disconnect()` triggered by a drain log sink sees and awaits it.
   * The close waits only for the calls a caller still waits for (`untilIdle`), for at most
   * `options.drainTimeout` (the registry's own when omitted), then closes the connection at once:
   * a request nobody waits for any more, such as a JoinGroup of a retired round, rejects then.
   * @private
   * @param {object} transport
   * @param {{ drainTimeout?: number }} [options] the broker retire options
   * @returns {void}
   */
  retireTransport(transport, options) {
    this.idleTransports.delete(transport)
    if (transport.retired) {
      if (this.transports.get(transport.key) === transport) {
        this.transports.delete(transport.key)
      }
      return
    }
    transport.retired = true
    const complete = this.reserveDrain(transport)
    if (this.transports.get(transport.key) === transport) {
      this.transports.delete(transport.key)
    }

    const requested = options?.drainTimeout
    const bound = typeof requested === 'number' ? requested : (this.drainTimeout ?? Infinity)
    transport.activeDrainTimeout = Math.min(transport.activeDrainTimeout, bound)
    const retire = () => transport.broker.retire({ ...options, drainTimeout: 0 })
    const drain =
      transport.calls.size === 0 || bound <= 0
        ? (async () => retire())()
        : this.untilIdle(transport, bound).then(retire)
    transport.drainPromise = drain
    complete(drain)
    drain
      .catch((error) => {
        transport.drainFailure ??= { reason: error }
        try {
          this.logger.warn('Closing a retired coordinator transport failed', {
            broker: `${transport.host}:${transport.port}`,
            error: error?.message ?? String(error),
          })
        } catch {}
      })
      .catch(() => {})
  }

  /**
   * Waits until no call a caller still waits for is left on `transport`, for at most `bound` ms
   * from now. A later, shorter bound (a `disconnect()` with a smaller `drainTimeout`) counts from
   * the moment it is given, not from the start of the wait, and ends the wait sooner only when it
   * ends before the deadline already set. The one timer is cleared whichever way the wait ends.
   * @private
   * @param {object} transport
   * @param {number} bound ms, Infinity for no bound
   * @returns {Promise<void>} never rejects
   */
  untilIdle(transport, bound) {
    return new Promise((resolve) => {
      let deadline = Infinity
      let timer = null
      const done = () => {
        clearTimeout(timer)
        transport.idleWait = null
        resolve()
      }
      const shorten = (cap) => {
        const now = performance.now()
        deadline = Math.min(deadline, now + cap)
        if (deadline === Infinity) return
        clearTimeout(timer)
        const left = deadline - now
        if (left <= 0) return done()
        timer = setTimeout(done, Math.min(left, MAX_DELAY))
      }
      const wait = { done, shorten }
      transport.idleWait = wait
      shorten(bound)
      try {
        this.logger.debug('Waiting for coordinator requests a caller still waits for', {
          broker: `${transport.host}:${transport.port}`,
          pending: transport.calls.size,
          timeout: bound,
        })
      } catch {}
    })
  }

  /**
   * Records a drain in `this.draining` before teardown starts so synchronous reentrant
   * `disconnect()` callbacks always observe and await it.
   * @private
   */
  reserveDrain(transport) {
    let complete
    this.trackDrain(
      transport,
      new Promise((resolve) => {
        complete = resolve
      })
    )
    return (drain) => {
      complete(drain)
      return drain
    }
  }

  /**
   * @private
   */
  trackDrain(transport, drain) {
    const all = Promise.allSettled([this.draining.get(transport), drain]).then(() => {
      if (this.draining.get(transport) === all) {
        this.draining.delete(transport)
      }
    })
    this.draining.set(transport, all)
  }

  /**
   * @private
   */
  transportGuard(transport) {
    return () => {
      if (transport.retired || transport.lifecycle !== this.lifecycle) {
        return new KafkaJSConnectionError('Coordinator transport was retired', {
          broker: `${transport.host}:${transport.port}`,
        })
      }
      return null
    }
  }

  /**
   * @private
   */
  bindingGuard(lease, binding) {
    return () => {
      const { slot } = lease
      if (
        !lease.active ||
        !binding.active ||
        binding.lifecycle !== this.lifecycle ||
        slot.closed ||
        this.slots.get(slot.slotKey) !== slot ||
        slot.binding !== binding ||
        binding.transport.retired
      ) {
        return new KafkaJSConnectionError(
          `Coordinator binding for ${slot.roleSpace} "${slot.key}" is no longer current`,
          { broker: `${binding.host}:${binding.port}` }
        )
      }
      return null
    }
  }

  /**
   * @private
   */
  assertLeaseActive(lease, { fence, guard } = {}) {
    fence?.check()
    checked(null)
    throwIfRefused(guard)
    if (
      !lease ||
      !lease.active ||
      lease.lifecycle !== this.lifecycle ||
      lease.slot.closed ||
      this.slots.get(lease.slot.slotKey) !== lease.slot
    ) {
      throw new KafkaJSConnectionError('Coordinator lease is no longer active')
    }
  }
}
