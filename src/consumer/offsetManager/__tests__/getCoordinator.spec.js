const { createErrorFromCode } = require('../../../protocol/error')
const Generation = require('../../../producer/generation')
const { createPatternGroup } = require('../../__tests__/fixtures/patternGroup')

/** @returns {{promise: Promise<void>, resolve: Function}} an explicitly released boundary */
const gate = () => {
  let resolve
  const promise = new Promise((done) => (resolve = done))
  return { promise, resolve }
}

/** Says which came first: the gate the test waits at, or the commit settling without reaching it. */
const reached = (arrival, settlement) =>
  Promise.race([arrival.then(() => 'arrived'), settlement.then(() => 'settled')])

describe.each(['classic', 'consumer'])(
  'Consumer > OffsetManager > coordinator publication > %s',
  (groupProtocol) => {
    const offsets = { topics: [{ topic: 'orders-a', partitions: [{ partition: 0, offset: '7' }] }] }

    /**
     * Builds the real membership-to-offset-manager lease sharing through an assignment.
     * @returns {Promise<object>} the group, cluster and manager, before any commit discovery
     */
    const assigned = async () => {
      const harness = createPatternGroup({
        declarations: ['orders-a'],
        catalog: { 'orders-a': 'AAAAAAAAAAAAAAAAAAAAAg' },
        group: { groupProtocol },
      })
      await harness.refresh()
      await harness.round()
      const { group, cluster } = harness
      await group.coordinatorLookup.resolve()
      const manager = group.offsetManager
      manager.committedOffsets()['orders-a'][0] = '1'
      return { group, cluster, manager }
    }

    it.each(['ownership replacement', 'caller fence'])(
      'looks up no coordinator when %s overtakes the recovery metadata refresh',
      async (reason) => {
        const { group, cluster, manager } = await assigned()
        const original = createErrorFromCode(16)
        group.coordinator.offsetCommit.mockRejectedValue(original)
        const arrived = gate()
        const refresh = gate()
        cluster.refreshMetadata.mockImplementation(async () => {
          arrived.resolve()
          await refresh.promise
        })
        const fence = new Generation()
        const pending = manager.commitOffsets(offsets, { fence }).catch((error) => error)
        // A commit that settles before the refresh fails here instead of hanging.
        expect(await reached(arrived.promise, pending)).toBe('arrived')
        const lookups = cluster.findGroupCoordinator.mock.calls.length
        expect(group.coordinatorLookup.currentBinding).toBeNull()
        if (reason === 'ownership replacement') group.ownership.renew()
        else fence.close(new Error('commit caller retired'))
        refresh.resolve()

        expect(await pending).toBe(original)
        expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(lookups)
        expect(group.coordinatorLookup.currentBinding).toBeNull()
        expect(manager.committedOffsets()['orders-a'][0]).toBe('1')
      }
    )

    it.each(['initial', 'recovery'])(
      'publishes no coordinator when the originating commit guard refuses the %s lookup',
      async (stage) => {
        const { group, cluster, manager } = await assigned()
        const known = group.coordinator
        const original = createErrorFromCode(16)
        if (stage === 'recovery') known.offsetCommit.mockRejectedValue(original)
        else cluster.dropCoordinatorBindings()
        const arrived = gate()
        const lookup = gate()
        const obsolete = { nodeId: 'obsolete', isConnected: () => true }
        const prior = cluster.findGroupCoordinator.mock.calls.length
        cluster.findGroupCoordinator.mockImplementation(async () => {
          arrived.resolve()
          await lookup.promise
          return obsolete
        })
        let refusal = null
        const pending = manager.commitOffsets(offsets, { guard: () => refusal }).catch((e) => e)
        // A commit that settles before the lookup fails here instead of hanging.
        expect(await reached(arrived.promise, pending)).toBe('arrived')
        refusal = new Error('commit caller retired')
        lookup.resolve()

        expect(await pending).toBe(stage === 'initial' ? refusal : original)
        expect(group.coordinator).toBe(known)
        expect(manager.committedOffsets()['orders-a'][0]).toBe('1')
        expect(cluster.findGroupCoordinator).toHaveBeenCalledTimes(prior + 1)
      }
    )
  }
)
