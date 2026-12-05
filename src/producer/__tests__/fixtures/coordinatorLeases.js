const { KafkaJSConnectionError } = require('../../../errors')

/**
 * Gives a fake cluster the coordinator lease API a real `Cluster` has - `acquireCoordinatorLease`,
 * `resolveCoordinator`, `sendToCoordinator` and `invalidateCoordinatorBinding` - with the
 * registry's binding semantics over the cluster's own brokers:
 *
 * - leases of one coordinator type and key share a slot; releasing the last one drops the slot
 *   and its binding, and a released lease refuses every later call
 * - `resolveCoordinator` keeps the slot's binding until it is invalidated; without one it runs
 *   one discovery, shared by concurrent callers: a call of the spec's scripted
 *   `cluster.findGroupCoordinator({ groupId, coordinatorType, fence? })`, whose broker becomes
 *   the binding's
 * - `sendToCoordinator` writes only while the binding it was given is still the slot's, and
 *   otherwise rejects with the retriable `KafkaJSConnectionError` the registry's guard raises
 * - `invalidateCoordinatorBinding` forgets a binding only while it is still the slot's
 *
 * Connections are not modelled: a binding's transport is its broker.
 * @param {object} cluster a fake cluster with `findGroupCoordinator`
 * @returns {object} `cluster`, with the lease API added
 */
const withCoordinatorLeases = (cluster) => {
  const slots = new Map()

  const assertActive = (lease, fence) => {
    fence?.check()
    if (!lease?.active) throw new KafkaJSConnectionError('Coordinator lease is no longer active')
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

  cluster.resolveCoordinator = async (lease, { fence } = {}) => {
    assertActive(lease, fence)
    const { slot } = lease
    if (slot.binding) return slot.binding
    if (!slot.pending) {
      slot.pending = discover(slot, fence).finally(() => {
        slot.pending = null
      })
    }
    const binding = await slot.pending
    assertActive(lease, fence)
    return binding
  }

  cluster.sendToCoordinator = async (lease, work, { binding, fence } = {}) => {
    assertActive(lease, fence)
    const target = binding || (await cluster.resolveCoordinator(lease, { fence }))
    if (lease.slot.binding !== target) {
      throw new KafkaJSConnectionError(
        `Coordinator binding for "${lease.slot.key}" is no longer current`
      )
    }
    return work(target.transport.broker, target)
  }

  cluster.invalidateCoordinatorBinding = (lease, binding) => {
    if (!lease?.active || !binding || lease.slot.binding !== binding) return false
    lease.slot.binding = null
    return true
  }

  /**
   * Test control, never called by the producer: forgets every slot's binding, as losing every
   * coordinator connection would, so each lease's next use runs a discovery.
   * @returns {void}
   */
  cluster.dropCoordinatorBindings = () => {
    for (const slot of slots.values()) slot.binding = null
  }

  return cluster
}

module.exports = { withCoordinatorLeases }
