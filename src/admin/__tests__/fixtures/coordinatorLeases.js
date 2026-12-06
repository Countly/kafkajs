const { KafkaJSConnectionError } = require('../../../errors')

/**
 * Gives a fake admin cluster the coordinator lease API a real `Cluster` has -
 * `acquireCoordinatorLease`, `resolveCoordinator`, `sendToCoordinator`, `sendCoordinatorBatch` and
 * `invalidateCoordinatorBinding` - with the registry's binding semantics over the spec's own
 * coordinator brokers:
 *
 * - leases of one coordinator type and key share a slot; releasing the last one drops the slot
 *   and its binding, and a released lease refuses every later call
 * - `resolveCoordinator` keeps the slot's binding until it is invalidated or `force` asks for a
 *   new discovery; a discovery, shared by concurrent unforced callers, is one call of the spec's
 *   scripted `cluster.findGroupCoordinator({ groupId, coordinatorType?, fence? })` (the type only
 *   for transactions, as the admin client always asked it), whose broker becomes the binding's;
 *   a discovery naming the broker the current binding already uses keeps that binding, as the
 *   registry does for the same destination
 * - one transport per coordinator broker object, so keys whose discoveries name the same broker
 *   share a request, as keys on one physical destination do
 * - a binding is `active` while it is its slot's; `sendToCoordinator` and `sendCoordinatorBatch`
 *   write only while every binding they were given is active, and otherwise reject with the
 *   retriable `KafkaJSConnectionError` the registry's guard raises
 * - `invalidateCoordinatorBinding` forgets a binding only while it is still the slot's
 *
 * Connections are not modelled.
 * @param {object} cluster a fake cluster with `findGroupCoordinator`
 * @returns {object} `cluster`, with the lease API added
 */
const withCoordinatorLeases = (cluster) => {
  const slots = new Map()
  const transports = new WeakMap()

  const transportOf = (broker) => {
    let transport = transports.get(broker)
    if (!transport) transports.set(broker, (transport = { broker }))
    return transport
  }

  const assertActive = (lease, fence) => {
    fence?.check()
    if (!lease?.active) throw new KafkaJSConnectionError('Coordinator lease is no longer active')
  }

  const discover = async (slot, fence) => {
    const broker = await cluster.findGroupCoordinator({
      groupId: slot.key,
      ...(slot.coordinatorType !== 0 && { coordinatorType: slot.coordinatorType }),
      ...(fence && { fence }),
    })
    const transport = transportOf(broker)
    if (!slot.closed && slot.binding?.transport === transport) return slot.binding
    const binding = {
      slot,
      transport,
      get active() {
        return !slot.closed && slot.binding === binding
      },
    }
    if (!slot.closed) slot.binding = binding
    return binding
  }

  const refuseMoved = (entries) => {
    const moved = entries.find(({ binding }) => !binding.active)
    if (moved) {
      throw new KafkaJSConnectionError(
        `Coordinator binding for "${moved.lease.slot.key}" is no longer current`
      )
    }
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

  cluster.resolveCoordinator = async (lease, { force = false, fence } = {}) => {
    assertActive(lease, fence)
    const { slot } = lease
    let binding
    if (force) {
      binding = await discover(slot, fence)
    } else {
      if (slot.binding) return slot.binding
      if (!slot.pending) {
        slot.pending = discover(slot, fence).finally(() => {
          slot.pending = null
        })
      }
      binding = await slot.pending
    }
    assertActive(lease, fence)
    return binding
  }

  cluster.sendToCoordinator = async (lease, work, { binding, fence } = {}) => {
    assertActive(lease, fence)
    const target = binding || (await cluster.resolveCoordinator(lease, { fence }))
    refuseMoved([{ lease, binding: target }])
    return work(target.transport.broker, target)
  }

  cluster.sendCoordinatorBatch = async (entries, work, { fence } = {}) => {
    for (const { lease } of entries) assertActive(lease, fence)
    refuseMoved(entries)
    return work(entries[0].binding.transport.broker, entries)
  }

  cluster.invalidateCoordinatorBinding = (lease, binding) => {
    if (!lease?.active || !binding || lease.slot.binding !== binding) return false
    lease.slot.binding = null
    return true
  }

  return cluster
}

module.exports = { withCoordinatorLeases }
