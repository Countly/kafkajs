const { KafkaJSConnectionError } = require('../src/errors')

/**
 * Gives a fake cluster the coordinator lease API a real `Cluster` has - `acquireCoordinatorLease`,
 * `resolveCoordinator`, `sendToCoordinator` and `invalidateCoordinatorBinding` - with the
 * registry's binding semantics over the cluster's own brokers:
 *
 * - leases of one coordinator type and key share a slot; releasing the last one drops the slot
 *   and its binding, and a released lease refuses every later call
 * - `resolveCoordinator` keeps the slot's binding while it is not invalidated and its broker is
 *   not retired and is connected (a broker without `isConnected` counts as connected); otherwise,
 *   or with `force`,
 *   it runs one discovery, shared by concurrent unforced callers: a call of the spec's scripted
 *   `cluster.findGroupCoordinator({ groupId, coordinatorType, fence? })`, whose broker becomes
 *   the binding's
 * - `sendToCoordinator` checks the caller's `fence` and `guard` before the work, and writes only
 *   while the binding it was given is still the slot's, otherwise rejecting with the retriable
 *   `KafkaJSConnectionError` the registry's guard raises
 * - `invalidateCoordinatorBinding` forgets a binding only while it is still the slot's
 *
 * Connections are not modelled: a binding's transport is its broker, and `onWrite` is not called.
 * @param {object} cluster a fake cluster with `findGroupCoordinator`
 * @returns {object} `cluster`, with the lease API added
 */
const withCoordinatorLeases = (cluster) => {
  const slots = new Map()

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

  const discover = async (slot, fence) => {
    const broker = await cluster.findGroupCoordinator({
      groupId: slot.key,
      coordinatorType: slot.coordinatorType,
      ...(fence ? { fence } : {}),
    })
    const binding = { slot, transport: { broker } }
    if (!slot.closed) slot.binding = binding
    return binding
  }

  cluster.acquireCoordinatorLease = ({ coordinatorType = 0, key }) => {
    const slotKey = `${coordinatorType}:${key}`
    let slot = slots.get(slotKey)
    if (!slot) {
      slot = { slotKey, coordinatorType, key, leases: new Set(), binding: null, pending: null }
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
    let pending
    if (force || !slot.pending) {
      pending = discover(slot, fence).finally(() => {
        if (slot.pending === pending) slot.pending = null
      })
      slot.pending = pending
    } else {
      pending = slot.pending
    }
    const binding = await pending
    assertActive(lease, fence, guard)
    return binding
  }

  cluster.sendToCoordinator = async (lease, work, { binding, force, fence, guard } = {}) => {
    assertActive(lease, fence, guard)
    const target = binding || (await cluster.resolveCoordinator(lease, { force, fence, guard }))
    if (lease.slot.binding !== target) {
      throw new KafkaJSConnectionError(
        `Coordinator binding for "${lease.slot.key}" is no longer current`
      )
    }
    assertActive(lease, fence, guard)
    return work(target.transport.broker, target)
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
