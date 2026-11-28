const Broker = require('../broker')
const { ON_WRITE, OWNER, withRequestAuthority } = require('../broker/privateOptions')
const { checked } = require('../admin/deadline')
const { isConnectionFailure } = require('../network/connectionFailure')
const COORDINATOR_TYPES = require('../protocol/coordinatorTypes')
const {
  KafkaJSError,
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
  KafkaJSProtocolError,
  KafkaJSRequestTimeoutError,
} = require('../errors')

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
  return (frameLength) => first(frameLength) || second(frameLength)
}

/**
 * @param {import('../producer/generation')|undefined} fence
 * @returns {[{ fence: import('../producer/generation') }]|[]}
 */
const fenceArgs = (fence) => (fence ? [{ fence }] : [])

/**
 * Builds a stable security-context discriminator for physical coordinator transport keys.
 * @param {{ ssl?: object|boolean|null, sasl?: object|null }} options
 * @returns {string}
 */
const securityContextKeyOf = ({ ssl = null, sasl = null } = {}) =>
  JSON.stringify([Boolean(ssl), sasl?.mechanism ?? null])

/**
 * Owns dedicated width-1 coordinator transports keyed by
 * `(roleSpace, nodeId, host, port, securityContext)` and logical coordinator slots keyed by
 * `(coordinatorType, key)`.
 *
 * Slots exist only while at least one lease is active; physical transports exist only while at
 * least one slot binding references them. Forced discovery becomes authoritative at physical
 * `FindCoordinator` write (`onWrite`), revoking any queued superseded discovery probe before it
 * writes. Binding changes revoke only pending requests owned by the superseded binding so
 * independent keys sharing the same physical transport continue undisturbed.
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
        currentAttempt: null,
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
      release() {
        registry.releaseLease(lease)
      },
    }
    slot.leases.add(lease)
    return lease
  }

  /**
   * Releases one lease idempotently. When the last lease on a slot is released, deletes the slot
   * by identity, revokes unwritten discovery probes, and detaches its binding.
   * @param {object} lease
   * @returns {void}
   */
  releaseLease(lease) {
    if (!lease || !lease.active) return
    lease.active = false
    const { slot } = lease
    slot.leases.delete(lease)
    if (slot.leases.size === 0) {
      this.closeSlot(
        slot,
        new KafkaJSConnectionError(
          `Coordinator lease for ${slot.roleSpace} "${slot.key}" was released`
        )
      )
    }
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
    const { slot } = lease
    if (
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
   * Resolves a validated, connected coordinator binding for `lease`. Coalesces same-key lookups
   * when `force` is false; when `force` is true, starts a fresh discovery attempt that becomes
   * current at physical `FindCoordinator` write (`onWrite`).
   * @param {object} lease
   * @param {object} [options]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')} [options.fence]
   * @param {() => Error|null} [options.guard]
   * @returns {Promise<object>} active `CoordinatorBinding`
   */
  async resolve(lease, { force = false, fence, guard } = {}) {
    this.assertLeaseActive(lease, { fence, guard })
    const { slot } = lease

    if (!force) {
      const existing = slot.binding
      if (existing && existing.active && !existing.transport.retired) {
        if (existing.transport.broker.isConnected()) {
          return existing
        }
        await this.ensureTransportConnected(existing.transport, {
          guard: composeGuards(this.bindingGuard(lease, existing), guard),
        })
        this.assertLeaseActive(lease, { fence, guard })
        if (slot.binding === existing && existing.active && !existing.transport.retired) {
          return existing
        }
      }

      const inflight = slot.currentAttempt
      if (inflight && !inflight.settled && !inflight.cancelled) {
        const result = await inflight.promise
        this.assertLeaseActive(lease, { fence, guard })
        return result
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
      supersededBy: null,
      activeBroker: null,
      promise: null,
    }

    slot.activeAttempts.add(attempt)
    slot.currentAttempt = attempt
    attempt.promise = this.runDiscoveryAttempt(attempt, { lease, fence, guard })
    attempt.promise.catch(() => {})

    const result = await attempt.promise
    this.assertLeaseActive(lease, { fence, guard })
    return result
  }

  /**
   * Executes one guarded coordinator RPC on `lease`'s bound width-1 transport, attaching the
   * binding identity as the queue `owner` and composing the binding guard across connect, auth,
   * encode, and final wire write.
   * @template T
   * @param {object} lease
   * @param {(broker: Broker, binding: object) => Promise<T>} work
   * @param {object} [options]
   * @param {object} [options.binding] explicit pre-resolved binding to fence against
   * @param {(frameLength?: number) => Error|null} [options.guard]
   * @param {() => void} [options.onWrite]
   * @param {boolean} [options.force=false]
   * @param {import('../producer/generation')} [options.fence]
   * @returns {Promise<T>}
   */
  async send(
    lease,
    work,
    { binding = null, guard = null, onWrite = null, force = false, fence } = {}
  ) {
    this.assertLeaseActive(lease, { fence, guard })
    const activeBinding = binding || (await this.resolve(lease, { force, fence, guard }))
    const composedGuard = composeGuards(this.bindingGuard(lease, activeBinding), guard)
    const refusal = composedGuard()
    if (refusal) throw refusal

    const { transport } = activeBinding
    await this.ensureTransportConnected(transport, { guard: composedGuard })
    const afterConnect = composedGuard()
    if (afterConnect) throw afterConnect

    return await withRequestAuthority(
      {
        broker: transport.broker,
        guard: composedGuard,
        owner: activeBinding,
        onWrite,
      },
      () => work(transport.broker, activeBinding)
    )
  }

  /**
   * Executes one batched coordinator RPC covering multiple `{ lease, binding }` entries that
   * share the same physical transport. Captures all individual binding identities as the queue
   * `owner` array so revoking any one key detaches the unwritten batch before it writes.
   * @template T
   * @param {Array<{ lease: object, binding: object }>} entries
   * @param {(broker: Broker, entries: Array<{ lease: object, binding: object }>) => Promise<T>} work
   * @param {object} [options]
   * @param {(frameLength?: number) => Error|null} [options.guard]
   * @param {() => void} [options.onWrite]
   * @returns {Promise<T>}
   */
  async sendBatch(entries, work, { guard = null, onWrite = null } = {}) {
    if (!Array.isArray(entries) || entries.length === 0) {
      throw new KafkaJSNonRetriableError('Coordinator batch send requires at least one entry')
    }

    const transport = entries[0].binding?.transport
    if (!transport) {
      throw new KafkaJSConnectionError('Coordinator batch entry has no transport')
    }
    for (const entry of entries) {
      if (!entry.binding || entry.binding.transport !== transport) {
        throw new KafkaJSNonRetriableError(
          'Coordinator batch entries must share the same physical transport'
        )
      }
    }

    const guards = entries.map(({ lease, binding }) => this.bindingGuard(lease, binding))
    const batchGuard = (frameLength) => {
      for (const check of guards) {
        const refusal = check()
        if (refusal) return refusal
      }
      return guard ? guard(frameLength) : null
    }

    const initialRefusal = batchGuard()
    if (initialRefusal) throw initialRefusal

    await this.ensureTransportConnected(transport, { guard: batchGuard })
    const afterConnect = batchGuard()
    if (afterConnect) throw afterConnect

    const owners = entries.map(({ binding }) => binding)
    return await withRequestAuthority(
      {
        broker: transport.broker,
        guard: batchGuard,
        owner: owners,
        onWrite,
      },
      () => work(transport.broker, entries)
    )
  }

  /**
   * Resets all slots and retires all coordinator transports on rebootstrap, advancing the
   * lifecycle first so late discovery or setup callbacks from the old lifecycle are inert.
   * Drains run in the background and remain tracked so `disconnect()` awaits them.
   * @param {object} [options]
   * @returns {void}
   */
  reset(options) {
    this.lifecycle += 1
    const reason = new KafkaJSConnectionError('Cluster coordinator registry was reset')
    const slots = [...this.slots.values()]
    this.slots.clear()
    for (const slot of slots) {
      this.closeSlot(slot, reason)
    }

    const transports = [...this.transports.values()]
    this.transports.clear()
    for (const transport of transports) {
      this.retireTransport(transport, options)
    }
  }

  /**
   * Disconnects and drains every live and already-draining coordinator transport, waiting for
   * all drains to settle under `options.drainTimeout`.
   * @param {object} [options]
   * @param {number} [options.drainTimeout]
   * @returns {Promise<void>}
   */
  async disconnect(options) {
    this.lifecycle += 1
    const reason = new KafkaJSConnectionError('Cluster disconnected')
    const slots = [...this.slots.values()]
    this.slots.clear()
    for (const slot of slots) {
      this.closeSlot(slot, reason)
    }

    const transports = new Set([...this.transports.values(), ...this.draining.keys()])
    this.transports.clear()

    const args = options ? [options] : []
    const drains = [...transports].map((transport) => {
      transport.retired = true
      const drain = (async () => transport.broker.retire(...args))()
      this.trackDrain(transport, drain)
      return drain
    })

    await Promise.all([...transports].map((transport) => this.draining.get(transport)))
    const failure = (await Promise.allSettled(drains)).find(({ status }) => status === 'rejected')
    if (failure) throw failure.reason
  }

  /**
   * Runs outer retry loop for one discovery attempt: raw `FindCoordinator` discovery, answer
   * validation, physical binding publication, and width-1 coordinator transport setup.
   * @private
   */
  async runDiscoveryAttempt(attempt, { lease, fence, guard }) {
    const { slot } = attempt
    const isSlotAlive = () =>
      this.lifecycle === attempt.lifecycle && !slot.closed && this.slots.get(slot.slotKey) === slot

    const attemptGuard = () => {
      const callerRefusal = guard?.()
      if (callerRefusal) return callerRefusal
      if (fence?.closed) {
        try {
          fence.check()
        } catch (error) {
          return error
        }
      }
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

    const onPhysicalWrite = () => {
      const refusal = attemptGuard()
      if (refusal) throw refusal
      attempt.written = true
      slot.writtenAttempt = attempt
      slot.currentAttempt = attempt
      for (const other of slot.activeAttempts) {
        if (other === attempt || other.settled) continue
        other.supersededBy = attempt
        if (!other.written && other.activeBroker) {
          other.activeBroker.revokePending(
            other,
            new KafkaJSConnectionError(
              `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was superseded`
            )
          )
        }
      }
    }

    try {
      return await this.cluster.retryFor(fence)(async (bail, retryCount, retryTime) => {
        if (attempt.supersededBy) {
          return await this.followWinner(attempt)
        }
        const entryRefusal = attemptGuard()
        if (entryRefusal) return bail(entryRefusal)

        try {
          const { coordinator } = await this.discoverMetadata(attempt, {
            fence,
            attemptGuard,
            onPhysicalWrite,
          })

          if (attempt.supersededBy) {
            return await this.followWinner(attempt)
          }

          fence?.check()
          checked(null)

          if (!isValidCoordinator(coordinator)) {
            throw new KafkaJSError(
              `FindCoordinator response names an unusable coordinator: node ${coordinator?.nodeId} at ${coordinator?.host}:${coordinator?.port}`,
              { retriable: true }
            )
          }

          if (!attempt.written) {
            onPhysicalWrite()
          }

          if (!this.canPublish(attempt)) {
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
          const setupGuard = composeGuards(this.bindingGuard(lease, binding), attemptGuard)
          try {
            await this.ensureTransportConnected(binding.transport, { guard: setupGuard })
          } catch (setupError) {
            if (attempt.supersededBy) {
              return await this.followWinner(attempt)
            }
            if (this.canPublish(attempt)) {
              this.invalidateBinding(lease, binding, setupError)
            }
            throw setupError
          }

          if (attempt.supersededBy) {
            return await this.followWinner(attempt)
          }
          if (!this.canPublish(attempt) || slot.binding !== binding || !binding.active) {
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

          fence?.check()
          checked(null)

          if (attempt.cancelled || !isSlotAlive()) {
            return bail(error)
          }

          if (
            error.name === 'KafkaJSBrokerNotFound' ||
            error.type === 'GROUP_COORDINATOR_NOT_AVAILABLE'
          ) {
            this.logger.debug(`${error.message}, refreshing metadata and trying again...`, {
              groupId: slot.key,
              coordinatorType: slot.coordinatorType,
              retryCount,
              retryTime,
            })
            await this.cluster.refreshMetadataBestEffort(fence)
            if (attempt.supersededBy) {
              return await this.followWinner(attempt)
            }
            throw error
          }

          if (
            error.name !== 'KafkaJSGroupCoordinatorNotFound' &&
            (error.code === 'ECONNREFUSED' || error.retriable === true)
          ) {
            throw error
          }

          return bail(error)
        }
      })
    } finally {
      attempt.settled = true
      attempt.activeBroker = null
      slot.activeAttempts.delete(attempt)
      if (slot.currentAttempt === attempt) {
        slot.currentAttempt = null
      }
    }
  }

  /**
   * Raw `FindCoordinator` peer probe preserving peer order, seed-only fallback, refusal/lastError
   * attribution, and inner `GROUP_COORDINATOR_NOT_AVAILABLE` retry semantics.
   * @private
   */
  async discoverMetadata(attempt, { fence, attemptGuard, onPhysicalWrite }) {
    const { slot } = attempt
    const { key: groupId, coordinatorType } = slot
    let lastError
    let refusal

    const findCoordinator = async ({ nodeId, broker }) => {
      if (attempt.supersededBy || attempt.cancelled) {
        return ABORTED
      }
      return await this.cluster.retryFor(fence)(async (bail, retryCount, retryTime) => {
        try {
          if (attempt.supersededBy || attempt.cancelled) {
            return ABORTED
          }
          fence?.check()
          checked(null)

          attempt.activeBroker = broker
          let brokerMetadata
          try {
            brokerMetadata = await broker.findGroupCoordinator({
              groupId,
              coordinatorType,
              guard: attemptGuard,
              [ON_WRITE]: onPhysicalWrite,
              [OWNER]: attempt,
            })
          } finally {
            if (attempt.activeBroker === broker) {
              attempt.activeBroker = null
            }
          }

          if (attempt.supersededBy || attempt.cancelled) {
            return ABORTED
          }
          fence?.check()
          checked(null)
          this.logger.debug('Found group coordinator', {
            broker: brokerMetadata.host,
            nodeId: brokerMetadata.coordinator?.nodeId,
          })
          return brokerMetadata
        } catch (error) {
          if (attempt.supersededBy || attempt.cancelled) {
            return ABORTED
          }
          fence?.check()
          checked(null)
          this.logger.debug('Tried to find group coordinator', {
            nodeId,
            groupId,
            error,
          })
          lastError = error
          if (
            refusal === undefined &&
            error instanceof KafkaJSProtocolError &&
            error.retriable === false
          ) {
            refusal = error
          }

          if (error.type === 'GROUP_COORDINATOR_NOT_AVAILABLE') {
            this.logger.debug('Group coordinator not available, retrying...', {
              nodeId,
              retryCount,
              retryTime,
            })
            throw error
          }

          return bail(error)
        }
      })
    }

    let brokerMetadata
    if (this.cluster.brokerPool.getNodeIds().length > 0) {
      brokerMetadata = await this.cluster.brokerPool
        .withBroker(findCoordinator, ...fenceArgs(fence))
        .catch((error) => {
          if (attempt.supersededBy || attempt.cancelled) throw error
          if (refusal === undefined || !isConnectionFailure(error)) throw error
          return null
        })
    } else {
      const broker = await this.cluster.brokerPool.findConnectedBroker(...fenceArgs(fence))
      brokerMetadata = await findCoordinator({
        nodeId: broker.nodeId,
        broker,
      }).catch((error) => {
        if (attempt.supersededBy || attempt.cancelled) throw error
        fence?.check()
        checked(null)
        if (
          error instanceof KafkaJSConnectionError ||
          error instanceof KafkaJSRequestTimeoutError
        ) {
          const message = `FindCoordinator failed on the seed broker: ${error.message}`
          throw new KafkaJSBrokerNotFound(message, { cause: error })
        }
        return null
      })
    }

    if (brokerMetadata === ABORTED || attempt.supersededBy || attempt.cancelled) {
      throw (
        attemptGuard() ||
        new KafkaJSConnectionError(
          `Coordinator discovery for ${slot.roleSpace} "${slot.key}" was superseded`
        )
      )
    }

    if (brokerMetadata) {
      return brokerMetadata
    }

    const notFound = new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
      cause: refusal,
    })
    notFound.lastError = lastError
    throw notFound
  }

  /**
   * Follows a supersession chain to the winning discovery attempt on the same slot.
   * @private
   */
  async followWinner(attempt) {
    let winner = attempt.supersededBy
    while (winner && winner.supersededBy) {
      winner = winner.supersededBy
    }
    if (!winner || !winner.promise) {
      throw new KafkaJSConnectionError(
        `Coordinator discovery for ${attempt.slot.roleSpace} "${attempt.slot.key}" was superseded`
      )
    }
    return await winner.promise
  }

  /**
   * @private
   */
  canPublish(attempt) {
    return (
      this.lifecycle === attempt.lifecycle &&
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
   * Synchronously acquires or creates a width-1 coordinator physical transport for
   * `(roleSpace, nodeId, host, port, securityContext)`.
   * @private
   */
  acquireTransport({ roleSpace, nodeId, host, port }) {
    const key = JSON.stringify([roleSpace, nodeId, host, port, this.securityContextKey])
    const existing = this.transports.get(key)
    if (existing && !existing.retired && existing.lifecycle === this.lifecycle) {
      return existing
    }

    const brokerPool = this.cluster.brokerPool
    const pool = this.cluster.connectionPoolBuilder.buildAddressed({
      host,
      port,
      role: 'coordinator',
      poolSize: 1,
      authenticationBlackout: brokerPool.authenticationBlackout,
      authenticationTimeout: brokerPool.authenticationTimeout,
    })
    const setupStates = brokerPool.ensureSetupStates(pool.setupPolicy)
    pool.setupStates = setupStates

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
      retired: false,
    }
    this.transports.set(key, transport)
    return transport
  }

  /**
   * Connects a coordinator transport lazily with coalescing through `Broker#connect`.
   * @private
   */
  async ensureTransportConnected(transport, { guard } = {}) {
    const refusal = guard?.()
    if (refusal) throw refusal
    if (transport.retired || transport.lifecycle !== this.lifecycle) {
      throw new KafkaJSConnectionError('Coordinator transport was retired', {
        broker: `${transport.host}:${transport.port}`,
      })
    }

    if (transport.broker.isConnected()) {
      return
    }

    await transport.broker.connect(guard ? { guard } : {})

    const after = guard?.()
    if (after) throw after
    if (transport.retired || transport.lifecycle !== this.lifecycle) {
      throw new KafkaJSConnectionError('Coordinator transport was retired', {
        broker: `${transport.host}:${transport.port}`,
      })
    }
  }

  /**
   * Closes a slot by identity, revoking all unwritten discovery probes and detaching its binding.
   * @private
   */
  closeSlot(slot, reason) {
    if (slot.closed) return
    slot.closed = true
    if (this.slots.get(slot.slotKey) === slot) {
      this.slots.delete(slot.slotKey)
    }

    for (const attempt of slot.activeAttempts) {
      attempt.cancelled = true
      if (!attempt.written && attempt.activeBroker) {
        attempt.activeBroker.revokePending(attempt, reason)
      }
    }
    slot.currentAttempt = null

    const binding = slot.binding
    slot.binding = null
    if (binding) {
      this.detachBinding(binding, reason)
    }
  }

  /**
   * Detaches one binding: marks it inactive, revokes only its pending requests on its physical
   * transport, drops its transport reference, and retires the transport when its last reference
   * is released.
   * @private
   */
  detachBinding(binding, error) {
    if (!binding.active) return
    binding.active = false
    const { transport } = binding
    transport.broker.revokePending(binding, error)
    transport.refs.delete(binding)
    if (transport.refs.size === 0) {
      this.retireTransport(transport)
    }
  }

  /**
   * Retires an unreferenced physical transport and drains it in the background while tracking the
   * drain promise for `disconnect()`.
   * @private
   */
  retireTransport(transport, options) {
    if (this.transports.get(transport.key) === transport) {
      this.transports.delete(transport.key)
    }
    if (transport.retired) return
    transport.retired = true

    const drainOptions = options ?? { drainTimeout: this.drainTimeout }
    const drain = (async () => transport.broker.retire(drainOptions))()
    this.trackDrain(transport, drain)
    drain
      .catch((error) => {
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
    const refusal = guard?.()
    if (refusal) throw refusal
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
