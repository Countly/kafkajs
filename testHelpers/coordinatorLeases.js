const Generation = require('../src/producer/generation')
const { KafkaJSConnectionError, KafkaJSNonRetriableError } = require('../src/errors')

/**
 * Gives a fake cluster the coordinator lease API a real `Cluster` has - `acquireCoordinatorLease`,
 * `resolveCoordinator`, `sendToCoordinator`, `sendCoordinatorBatch` and
 * `invalidateCoordinatorBinding` - with the registry's binding semantics over the cluster's own
 * brokers:
 *
 * - leases of one coordinator type and key share a slot; releasing the last one drops the slot
 *   and its binding, and a released lease refuses every later call
 * - `resolveCoordinator` keeps the slot's binding while it is not invalidated and its broker is
 *   not retired and is connected (a broker without `isConnected` counts as connected, and is given
 *   one answering true, so product code that reads the binding's connection sees it too); otherwise,
 *   or with `force`, it runs one discovery, shared by concurrent unforced callers: a call of the
 *   spec's scripted `cluster.findGroupCoordinator({ groupId, coordinatorType, fence })`, whose
 *   broker becomes the binding's, except that a discovery naming the broker the slot's binding
 *   already uses keeps that binding, as the registry does for the same destination
 * - one transport per broker object, so keys whose discoveries name the same broker share it and
 *   can be batched, as keys on one physical destination do; a binding is `active` while it is its
 *   slot's
 * - only the slot's current discovery publishes a binding: one that a forced discovery replaced
 *   follows the replacement's answer when it settles, as the registry does
 * - a discovery has its own `fence`, passed to `findGroupCoordinator`: it closes only when the
 *   last caller waiting on the discovery has left, so one caller's closed fence ends that caller's
 *   wait and never fails the callers that joined it
 * - `sendToCoordinator` checks the caller's `fence` and `guard` before the work, and writes only
 *   while the binding it was given is still the slot's, otherwise rejecting with the retriable
 *   `KafkaJSConnectionError` the registry's guard raises; a `Generation` reply fence (`replyFence`,
 *   by default the `fence`) that closes while the work runs rejects the caller at once with its
 *   error, as the registry does
 * - `sendCoordinatorBatch` refuses an empty batch, and entries on different transports, with the
 *   registry's `KafkaJSNonRetriableError`, an entry without a binding with its
 *   `KafkaJSConnectionError`, then checks and writes as `sendToCoordinator` does for every entry,
 *   with the `fence` as the reply fence
 * - `invalidateCoordinatorBinding` forgets a binding only while it is still the slot's
 *
 * Connections are not modelled: a binding's transport is its broker, and a request counts as
 * written when its work starts: `onWrite` and the commit it returns run just before the work.
 * A double without `onPartitionRouted`, which a `ConsumerGroup` requires, gets one that never
 * publishes: it has no metadata cache, so no partition's routing ever changes.
 * A double without `isConnected` gets one that answers true, so no lookup first connects a broker.
 * @param {object} cluster a fake cluster with `findGroupCoordinator`
 * @returns {object} `cluster`, with the lease API added
 */
const withCoordinatorLeases = (cluster) => {
  if (cluster.onPartitionRouted === undefined) {
    // Non-enumerable, so equality assertions on the double do not see it.
    Object.defineProperty(cluster, 'onPartitionRouted', {
      value: () => () => {},
      writable: true,
      configurable: true,
    })
  }
  if (cluster.isConnected === undefined) {
    Object.defineProperty(cluster, 'isConnected', {
      value: () => true,
      writable: true,
      configurable: true,
    })
  }
  const slots = new Map()
  const transports = new WeakMap()

  const newTransport = (broker) => ({
    broker,
    get retired() {
      return Boolean(broker?.retired)
    },
  })

  const transportOf = (broker) => {
    if (broker === null || typeof broker !== 'object') return newTransport(broker)
    let transport = transports.get(broker)
    if (!transport) transports.set(broker, (transport = newTransport(broker)))
    if (typeof broker.isConnected !== 'function' && Object.isExtensible(broker)) {
      // Non-enumerable, so equality assertions on the double do not see it.
      Object.defineProperty(broker, 'isConnected', {
        value: () => true,
        configurable: true,
        writable: true,
      })
    }
    return transport
  }

  const assertActive = (lease, fence, guard) => {
    fence?.check?.()
    const refusal = fence?.guard?.() || guard?.()
    if (refusal) throw refusal
    if (!lease?.active) throw new KafkaJSConnectionError('Coordinator lease is no longer active')
  }

  const usable = (binding) => {
    const { broker } = binding.transport
    if (broker?.retired) return false
    return typeof broker?.isConnected !== 'function' || broker.isConnected()
  }

  /**
   * Starts one discovery on `slot`, under a fence of its own.
   * @param {object} slot the slot to discover for
   * @returns {{ scope: Generation, waiters: number, settled: boolean, promise: Promise<object> }}
   *   the discovery; `promise` settles with the slot's binding
   */
  const discover = (slot) => {
    const discovery = { scope: new Generation(), waiters: 0, settled: false, promise: null }
    discovery.promise = (async () => {
      const broker = await cluster.findGroupCoordinator({
        groupId: slot.key,
        coordinatorType: slot.coordinatorType,
        fence: discovery.scope,
      })
      if (slot.discovery !== discovery) {
        if (slot.discovery) return slot.discovery.promise
        if (slot.binding) return slot.binding
        throw new KafkaJSConnectionError('Coordinator discovery was superseded')
      }
      const transport = transportOf(broker)
      const { binding: existing } = slot
      if (!slot.closed && existing?.transport === transport && !broker?.retired) {
        return existing
      }
      const binding = {
        slot,
        transport,
        get active() {
          return !slot.closed && slot.binding === binding
        },
      }
      if (!slot.closed) slot.binding = binding
      return binding
    })().finally(() => {
      discovery.settled = true
      if (slot.discovery === discovery) slot.discovery = null
    })
    return discovery
  }

  /**
   * Waits for `discovery` as one of its callers. The discovery's fence closes when the last caller
   * has left before it settled; a caller whose own `fence` closed fails with that fence's error.
   * @param {object} discovery a discovery from `discover`
   * @param {Generation} [fence] the caller's fence
   * @returns {Promise<object>} the slot's binding
   */
  const joinDiscovery = async (discovery, fence) => {
    discovery.waiters += 1
    let left = false
    const leave = () => {
      if (left) return
      left = true
      discovery.waiters -= 1
      if (discovery.waiters === 0 && !discovery.settled) {
        discovery.scope.close(
          fence?.error ?? new KafkaJSConnectionError('Coordinator discovery was abandoned')
        )
      }
    }
    let unregister
    const cancelled = new Promise((resolve, reject) => {
      unregister = fence?.register?.(reject)
    })
    try {
      return await Promise.race([discovery.promise, cancelled])
    } catch (error) {
      fence?.check?.()
      throw error
    } finally {
      unregister?.()
      leave()
    }
  }

  const refuseMoved = (entries) => {
    const moved = entries.find(({ lease, binding }) => lease.slot.binding !== binding)
    if (moved) {
      throw new KafkaJSConnectionError(
        `Coordinator binding for "${moved.lease.slot.key}" is no longer current`
      )
    }
  }

  const write = (work, onWrite, replyFence) => {
    const afterWrite = onWrite?.()
    if (typeof afterWrite === 'function') afterWrite()
    const sent = work()
    return replyFence instanceof Generation ? replyFence.wait(sent) : sent
  }

  cluster.acquireCoordinatorLease = ({ coordinatorType = 0, key }) => {
    const slotKey = `${coordinatorType}:${key}`
    let slot = slots.get(slotKey)
    if (!slot) {
      slot = { slotKey, coordinatorType, key, leases: new Set(), binding: null, discovery: null }
      slots.set(slotKey, slot)
    }
    const lease = {
      slot,
      active: true,
      get binding() {
        return this.active ? slot.binding : null
      },
      release() {
        if (!lease.active) return
        lease.active = false
        slot.leases.delete(lease)
        if (slot.leases.size === 0) {
          slot.closed = true
          slot.binding = null
          slots.delete(slotKey)
        }
      },
    }
    slot.leases.add(lease)
    return lease
  }

  cluster.resolveCoordinator = async (lease, { force = false, fence, guard } = {}) => {
    assertActive(lease, fence, guard)
    const { slot } = lease
    if (!force && slot.binding && usable(slot.binding)) return slot.binding
    if (force || !slot.discovery) slot.discovery = discover(slot)
    const binding = await joinDiscovery(slot.discovery, fence)
    assertActive(lease, fence, guard)
    return binding
  }

  cluster.sendToCoordinator = async (
    lease,
    work,
    { binding, force, fence, guard, onWrite = null, replyFence = fence } = {}
  ) => {
    assertActive(lease, fence, guard)
    const target = binding || (await cluster.resolveCoordinator(lease, { force, fence, guard }))
    refuseMoved([{ lease, binding: target }])
    assertActive(lease, fence, guard)
    return write(() => work(target.transport.broker, target), onWrite, replyFence)
  }

  cluster.sendCoordinatorBatch = async (entries, work, { fence, guard, onWrite = null } = {}) => {
    if (!Array.isArray(entries) || entries.length === 0) {
      throw new KafkaJSNonRetriableError('Coordinator batch send requires at least one entry')
    }
    const transport = entries[0].binding?.transport
    if (!transport) throw new KafkaJSConnectionError('Coordinator batch entry has no transport')
    if (entries.some(({ binding }) => binding?.transport !== transport)) {
      throw new KafkaJSNonRetriableError(
        'Coordinator batch entries must share the same physical transport'
      )
    }
    for (const { lease } of entries) assertActive(lease, fence, guard)
    refuseMoved(entries)
    return write(() => work(transport.broker, entries), onWrite, fence)
  }

  cluster.invalidateCoordinatorBinding = (lease, binding) => {
    if (!lease?.active || !binding || lease.slot.binding !== binding) return false
    lease.slot.binding = null
    return true
  }

  /**
   * Test control, never called by product code: forgets every slot's binding, as losing every
   * coordinator connection would, so each lease's next use runs a discovery.
   * @returns {void}
   */
  cluster.dropCoordinatorBindings = () => {
    for (const slot of slots.values()) slot.binding = null
  }

  return cluster
}

/**
 * `withCoordinatorLeases` over a fake cluster whose every group coordinator discovery finds
 * `coordinator`.
 * @param {object} cluster a fake cluster, without `findGroupCoordinator`
 * @param {object} coordinator the broker each discovery returns
 * @returns {object} `cluster`, with `findGroupCoordinator` and the lease API added
 */
const withGroupCoordinator = (cluster, coordinator) => {
  cluster.findGroupCoordinator = async () => coordinator
  return withCoordinatorLeases(cluster)
}

module.exports = { withCoordinatorLeases, withGroupCoordinator }
