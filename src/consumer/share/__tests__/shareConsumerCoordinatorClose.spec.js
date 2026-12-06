const { ShareRun } = require('../shareRun')
const { createErrorFromCode } = require('../shareErrorContract')
const { KafkaJSNonRetriableError, KafkaJSPartialMessageError } = require('../../../errors')
const {
  A,
  ShareClock,
  acquire,
  deferred,
  fetchAnswer,
  flush,
  shareClient,
  until,
} = require('../../../../testHelpers/shareHarness')

describe('share disconnect after coordinator transport recovery', () => {
  let h
  let clock
  let run
  let handler
  let warning
  const handled = []

  afterEach(async () => {
    handler?.resolve()
    await Promise.allSettled(handled.splice(0))
    await h?.close()
    clock?.restore()
    jest.restoreAllMocks()
    h = clock = run = handler = warning = undefined
  })

  /**
   * @param {object} frame A recorded request.
   * @returns {object} The scripted socket carrying that frame.
   */
  const socketOf = ({ node, generation }) => h.cluster.socketOf(node, generation)

  /** @returns {object[]} Actual epoch -1 heartbeat writes. */
  const leaves = () => h.frames(76).filter(({ fields }) => fields.memberEpoch === -1)

  /**
   * @param {string} groupId The group whose heartbeat it is.
   * @returns {object} A joining ShareGroupHeartbeat of another key on the same client.
   */
  const otherBeat = (groupId) => ({
    groupId,
    memberId: `${groupId}-member`,
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['topic-a'],
  })

  /**
   * Starts an established session, then holds its next fetch on the wire. Only the recovery
   * acquisition's handler blocks, so disconnect can capture that recovered session's final.
   * @param {number} [dataNode=0] The data leader; the coordinator is always node 0.
   * @param {boolean} [holdFirst=false] Hold the initial handler instead of a later fetch.
   * @param {number} [nodes=dataNode+1] Broker count, including unused discovery targets.
   * @returns {Promise<object>} The held fetch and the original membership and transport identities.
   */
  const begin = async (dataNode = 0, holdFirst = false, nodes = dataNode + 1) => {
    clock = new ShareClock().install()
    const start = ShareRun.prototype.start
    jest.spyOn(ShareRun.prototype, 'start').mockImplementation(function () {
      run = this
      return start.call(this)
    })
    h = shareClient({
      nodes,
      interval: 600000,
      kafka: { requestTimeout: 1000, enforceRequestTimeout: false },
      topics: { 'topic-a': { topicId: A, partitions: [{ leader: dataNode, epoch: 1 }] } },
    })
    const fetch = h.hold({
      api: 'ShareFetch',
      node: dataNode,
      match: ({ fields }) => fields.shareSessionEpoch > 0,
    })
    h.script('ShareFetch', [fetchAnswer([acquire(0, 0, ['first'])])])
    handler = deferred()
    await h.consumer.subscribe({ topics: ['topic-a'] })
    await h.consumer.run({
      eachMessage: ({ message }) => {
        const pending = holdFirst || message.offset === '1' ? handler.promise : Promise.resolve()
        handled.push(pending)
        return pending
      },
    })
    await until(
      () => (holdFirst ? handled.length === 1 : fetch.call !== null),
      'the established session'
    )
    expect(run.membership.memberEpoch).toBeGreaterThan(0)
    expect(run.nodes.get(dataNode).session.epoch).toBeGreaterThan(0)
    await run.heartbeat()
    expect(run.coordinator.current()).toBe(true)
    warning = jest.spyOn(run.options.logger, 'warn')
    return {
      fetch,
      dataNode,
      binding: run.coordinator,
      token: run.membership.token,
      memberId: run.membership.memberId,
      memberEpoch: run.membership.memberEpoch,
    }
  }

  /**
   * Closes the in-flight data socket and lets the ordinary Broker retire its sibling and the
   * actual ShareRun recover. The coordinator binding has its own socket, so neither the loss nor
   * the recovery touches it and no heartbeat refreshes it.
   * @param {object} original Identities returned by `begin`.
   * @returns {Promise<void>} Resolves with the recovered acquisition's handler still blocked.
   */
  const recover = async (original) => {
    const { fetch, dataNode, binding, token, memberId, memberEpoch } = original
    h.script('ShareFetch', [fetchAnswer([acquire(0, 1, ['recovered'])])])
    const coordinatorSocket = binding.connection.socket
    socketOf(fetch.call).destroy()
    await flush()
    expect(coordinatorSocket.destroyed).toBe(false)
    for (let step = 0; step < 20 && handled.length < 2; step++) await clock.advance(50)
    expect(handled).toHaveLength(2)
    expect(run.nodes.get(dataNode).session.epoch).toBeGreaterThan(0)
    expect(run.membership.token).toBe(token)
    expect(run.membership.memberId).toBe(memberId)
    expect(run.membership.memberEpoch).toBe(memberEpoch)
    expect(h.frames(76)).toHaveLength(2)
    expect(binding.current()).toBe(true)
    expect(binding.connection.socket).toBe(coordinatorSocket)
    expect(binding.broker.connectionPool).toBe(binding.pool)
    expect(binding.pool.pool[0].isConnected()).toBe(true)
  }

  /**
   * Spies on the run's lease owner. When the run releases its lease, it records whether the
   * coordinator binding was already invalidated and whether the lease was still held, so the
   * close's own invalidation is told apart from the release that follows it.
   * @param {object} binding The run's coordinator binding.
   * @returns {{invalidate: object, released: Array<{active: boolean, held: boolean, invalidations: number}>}}
   *   The invalidation spy and one record per release.
   */
  const watchLease = (binding) => {
    const lookup = run.coordinatorLookup
    const release = lookup.release
    const invalidate = jest.spyOn(lookup, 'invalidate')
    const released = []
    jest.spyOn(lookup, 'release').mockImplementation(function (...args) {
      released.push({
        active: binding.active,
        held: lookup.lease !== null,
        invalidations: invalidate.mock.calls.length,
      })
      return release.apply(this, args)
    })
    return { invalidate, released }
  }

  /**
   * Ends the run with a dirty close and waits for its cleanup, leaving the client open so the
   * cluster's registry shows exactly what the run's own close did: a crash by a code 69 answer, a
   * disconnect by closing the run's episode with sockets.
   * @param {'crash'|'disconnect'} kind How the run stops.
   * @returns {Promise<object[]>} The crash events the stop published.
   */
  const stopDirty = async (kind) => {
    const crashes = []
    if (kind === 'crash') {
      h.consumer.on(h.consumer.events.CRASH, (event) => crashes.push(event.payload))
      h.script('ShareGroupHeartbeat', [{ errorCode: 69 }])
      await expect(run.heartbeat()).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
      await until(() => run.finished && crashes.length === 1, 'the crash verdict')
    } else {
      handler.resolve()
      await run.beginClose('disconnect', 400, performance.now()).done
    }
    await flush()
    return crashes
  }

  test.each(['crash', 'disconnect'])(
    'Dirty share stop releases G, H sends on the existing socket, and the ordinary share session survives (%s)',
    async (kind) => {
      const original = await begin(0, true)
      const { cluster } = run.options
      const registry = cluster.coordinatorRegistry
      const other = cluster.acquireCoordinatorLease({ key: 'other' })
      const otherBinding = await cluster.resolveCoordinator(other)
      const shared = original.binding.binding.transport
      expect(otherBinding.transport).toBe(shared)
      const coordinatorSocket = original.binding.connection.socket
      const [lookup] = h.frames(10)
      const ordinarySocket = socketOf(lookup)
      expect(ordinarySocket).not.toBe(coordinatorSocket)
      const { invalidate, released } = watchLease(original.binding.binding)

      const crashes = await stopDirty(kind)

      expect(crashes).toEqual(kind === 'crash' ? [expect.objectContaining({ restart: false })] : [])
      expect(invalidate).toHaveBeenCalledTimes(1)
      expect(invalidate).toHaveBeenCalledWith(original.binding.binding, expect.any(Error))
      expect(invalidate.mock.results[0].value).toBe(true)
      expect(released).toEqual([{ active: false, held: true, invalidations: 1 }])
      if (kind === 'disconnect') {
        expect(leaves()).toHaveLength(1)
        expect(socketOf(leaves()[0])).toBe(coordinatorSocket)
      }
      expect(original.binding.binding.active).toBe(false)
      expect(run.coordinatorLookup.lease).toBeNull()
      expect([...registry.slots.keys()]).toEqual(['0:other'])
      expect(registry.transports.size).toBe(1)
      expect(registry.transports.values().next().value).toBe(shared)
      expect(shared.retired).toBe(false)
      expect(otherBinding.active).toBe(true)
      expect(coordinatorSocket.destroyed).toBe(false)
      expect(ordinarySocket.destroyed).toBe(false)

      const answer = await cluster.sendToCoordinator(other, (broker) =>
        broker.shareGroupHeartbeat(otherBeat('other'))
      )
      expect(answer.errorCode).toBe(0)
      const sent = h.frames(76).at(-1)
      expect(sent.fields).toMatchObject({ groupId: 'other', memberEpoch: 0 })
      expect(socketOf(sent)).toBe(coordinatorSocket)

      await cluster.refreshMetadata()
      const metadataSocket = socketOf(h.frames(3).at(-1))
      expect(metadataSocket).not.toBe(coordinatorSocket)
      expect(metadataSocket.destroyed).toBe(false)
      expect(ordinarySocket.destroyed).toBe(false)

      other.release()
      expect(registry.slots.size).toBe(0)
      expect(registry.transports.size).toBe(0)
    }
  )

  test('Dirty share stop with no other owner retires the coordinator transport and destroys its socket', async () => {
    const original = await begin(0, true)
    const registry = run.options.cluster.coordinatorRegistry
    const transport = original.binding.binding.transport
    const coordinatorSocket = original.binding.connection.socket
    const { invalidate, released } = watchLease(original.binding.binding)

    await stopDirty('disconnect')

    expect(invalidate).toHaveBeenCalledTimes(1)
    expect(released).toEqual([{ active: false, held: true, invalidations: 1 }])
    expect(leaves()).toHaveLength(1)
    expect(socketOf(leaves()[0])).toBe(coordinatorSocket)
    expect(transport.retired).toBe(true)
    expect(registry.slots.size).toBe(0)
    expect(registry.transports.size).toBe(0)
    await until(() => coordinatorSocket.destroyed, 'the retired coordinator socket')
  })

  test('A heartbeat held on the old coordinator cannot invalidate the moved binding, and two moved heartbeats keep the membership', async () => {
    const original = await begin(1, true, 2)
    const { cluster } = run.options
    const oldBinding = original.binding.binding
    const lookups = h.frames(10).length
    const old = h.hold({
      api: 'ShareGroupHeartbeat',
      match: ({ fields }) => fields.memberEpoch > 0,
    })
    const held = run.heartbeat().catch((error) => error)
    await until(() => old.call !== null, 'the written old heartbeat')
    expect(old.call.node).toBe(0)

    h.cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: 1,
        host: 'node1',
        port: 9092,
        errorCode: 0,
        errorMessage: null,
      })),
    }))
    const moved = await cluster.resolveCoordinator(run.coordinatorLookup.lease, { force: true })
    expect(moved).not.toBe(oldBinding)
    expect(moved.nodeId).toBe(1)
    expect(oldBinding.active).toBe(false)
    expect(run.coordinatorLookup.currentBinding).toBe(moved)

    old.release({
      errorCode: 16,
      errorMessage: null,
      memberId: original.memberId,
      memberEpoch: original.memberEpoch,
      heartbeatIntervalMs: 0,
      assignment: null,
    })
    const stale = await held
    expect(stale).toHaveProperty('code', 16)
    const oldFrame = h.frames(76).find(({ order }) => order === old.call.order)
    expect(oldFrame.answeredOrder).toBeGreaterThan(oldFrame.order)
    expect(run.coordinatorLookup.currentBinding).toBe(moved)
    expect(moved.active).toBe(true)
    expect(oldBinding.transport.retired).toBe(true)

    await clock.advance(200)
    await run.heartbeat()
    await run.heartbeat()

    const beats = h.frames(76).filter(({ order }) => order > old.call.order)
    expect(beats.map(({ node }) => node)).toEqual([1, 1])
    expect(beats.map(({ fields }) => [fields.memberId, fields.memberEpoch])).toEqual([
      [original.memberId, original.memberEpoch],
      [original.memberId, original.memberEpoch],
    ])
    expect(beats.every(({ answeredOrder, order }) => answeredOrder > order)).toBe(true)
    expect(h.frames(10)).toHaveLength(lookups + 1)
    expect(run.membership.token).toBe(original.token)
    expect(run.membership.memberEpoch).toBe(original.memberEpoch)
    expect(run.coordinator.binding).toBe(moved)
    expect(run.coordinator.current()).toBe(true)
    expect(run.nodes.get(1).session.epoch).toBeGreaterThan(0)
  })

  test('Code 16 on the current coordinator rediscovers it once and sends two heartbeats on the new node under the same membership', async () => {
    const original = await begin(1, true, 2)
    const oldBinding = original.binding.binding
    const oldSocket = original.binding.connection.socket
    const sessionEpoch = run.nodes.get(1).session.epoch
    const lookups = h.frames(10).length
    const invalidate = jest.spyOn(run.coordinatorLookup, 'invalidate')
    h.cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: 1,
        host: 'node1',
        port: 9092,
        errorCode: 0,
        errorMessage: null,
      })),
    }))

    h.script('ShareGroupHeartbeat', [{ errorCode: 16 }])
    await expect(run.heartbeat()).rejects.toHaveProperty('code', 16)
    const refused = h.frames(76).at(-1)
    expect(refused.node).toBe(0)
    expect(invalidate).toHaveBeenCalledTimes(1)
    expect(invalidate).toHaveBeenCalledWith(oldBinding, expect.objectContaining({ code: 16 }))
    expect(invalidate.mock.results[0].value).toBe(true)
    expect(oldBinding.active).toBe(false)
    expect(oldBinding.transport.retired).toBe(true)
    expect(h.frames(10)).toHaveLength(lookups)
    await until(() => oldSocket.destroyed, 'the retired old coordinator socket')

    await clock.advance(200)
    await run.heartbeat()
    await run.heartbeat()

    const beats = h.frames(76).filter(({ order }) => order > refused.order)
    expect(beats.map(({ node }) => node)).toEqual([1, 1])
    expect(beats.map(({ fields }) => [fields.memberId, fields.memberEpoch])).toEqual([
      [original.memberId, original.memberEpoch],
      [original.memberId, original.memberEpoch],
    ])
    expect(beats.every(({ answeredOrder, order }) => answeredOrder > order)).toBe(true)
    expect(h.frames(10)).toHaveLength(lookups + 1)
    expect(invalidate).toHaveBeenCalledTimes(1)
    const moved = run.coordinator.binding
    expect(moved).not.toBe(oldBinding)
    expect(moved.nodeId).toBe(1)
    expect(moved.active).toBe(true)
    expect(run.coordinatorLookup.currentBinding).toBe(moved)
    expect(run.coordinator.current()).toBe(true)
    expect(run.membership.token).toBe(original.token)
    expect(run.membership.memberEpoch).toBe(original.memberEpoch)
    expect(run.nodes.get(1).session.epoch).toBe(sessionEpoch)
  })

  test.each([0, 1])(
    'writes and answers one leave after the data socket on node %p is lost',
    async (dataNode) => {
      const original = await begin(dataNode)
      await recover(original)
      const socket = original.binding.pool.pool[0].socket
      const leave = h.hold({
        api: 'ShareGroupHeartbeat',
        match: ({ fields }) => fields.memberEpoch === -1,
      })
      handler.resolve()
      let disconnected = false
      const closing = h.consumer.disconnect({ timeout: 400 }).then(() => {
        disconnected = true
      })
      await flush()
      expect(leaves()).toHaveLength(1)
      expect(disconnected).toBe(false)
      expect(socketOf(leaves()[0])).toBe(socket)
      expect(leaves()[0].fields).toMatchObject({
        groupId: 'group',
        memberId: original.memberId,
        memberEpoch: -1,
      })
      const [final] = h.frames(79)
      expect(final.fields.shareSessionEpoch).toBe(-1)
      expect(final.answeredOrder).toBeLessThan(leaves()[0].order)
      leave.release({
        errorCode: 0,
        memberId: original.memberId,
        memberEpoch: -1,
        heartbeatIntervalMs: 0,
        assignment: null,
      })
      await closing
      expect(leaves()[0].answeredOrder).toBeGreaterThan(leaves()[0].order)
      expect(leaves()).toHaveLength(1)
      expect(h.frames(76)).toHaveLength(3)
      expect(disconnected).toBe(true)
    }
  )

  test('keeps the coordinator binding when only the healthy data slot reconnects', async () => {
    const original = await begin(0, true)
    const { binding } = original
    const socket = binding.connection.socket
    const data = run.nodes.get(0).loop.broker.connectionPool.pool[1]
    await data.disconnect({ drainTimeout: 0 })
    await data.connect()
    expect(binding.current()).toBe(true)
    handler.resolve()
    await h.consumer.disconnect({ timeout: 400 })
    expect(leaves()).toHaveLength(1)
    expect(socketOf(leaves()[0])).toBe(socket)
    expect(leaves()[0].answeredOrder).toBeGreaterThan(leaves()[0].order)
    expect(socket.destroyed).toBe(true)
  })

  test('recaptures a coordinator socket reconnected before the close and sends the leave on it', async () => {
    const original = await begin(0, true)
    const { binding } = original
    const stale = binding.connection.socket
    const connection = binding.pool.pool[0]
    await connection.disconnect({ drainTimeout: 0 })
    await connection.connect()
    expect(binding.current()).toBe(false)
    expect(connection.socket).not.toBe(stale)
    const socket = connection.socket

    handler.resolve()
    await h.consumer.disconnect({ timeout: 400 })

    expect(leaves()).toHaveLength(1)
    expect(socketOf(leaves()[0])).toBe(socket)
    expect(leaves()[0].answeredOrder).toBeGreaterThan(leaves()[0].order)
    expect(warning).not.toHaveBeenCalledWith('Share leave skipped', expect.anything())
  })

  test('sends a membership frame without options and records its answer as current', async () => {
    const original = await begin(0, true)

    const response = await run.facade.shareGroupHeartbeat({
      groupId: 'group',
      memberId: original.memberId,
      memberEpoch: original.memberEpoch,
      rackId: null,
      subscribedTopicNames: null,
    })

    expect(response.errorCode).toBe(0)
    expect(run.tap).toMatchObject({ epoch: original.memberEpoch, current: true })
    expect(run.tap.response).toBe(response)
    const sent = h.frames(76).at(-1)
    expect(sent.fields).toMatchObject({
      memberId: original.memberId,
      memberEpoch: original.memberEpoch,
    })
    expect(sent.answeredOrder).toBeGreaterThan(sent.order)
    expect(run.coordinator.current()).toBe(true)
  })

  test("exposes the coordinator broker's cached ApiVersions on the coordinator the membership holds", async () => {
    await begin(0, true)

    expect(run.membership.coordinator).toBe(run.facade)
    const [advertised] = h.cluster.apiVersionsTable().filter(({ apiKey }) => apiKey === 76)
    expect(run.facade.versions).toBe(run.facade.broker.versions)
    expect(run.facade.versions[76]).toMatchObject({
      minVersion: advertised.minVersion,
      maxVersion: advertised.maxVersion,
    })
  })

  test('reports an expired disconnect without leaving the recovered membership', async () => {
    const original = await begin()
    await recover(original)
    await h.consumer.disconnect({
      get timeout() {
        clock.skew(400)
        return 400
      },
    })
    expect(leaves()).toHaveLength(0)
    expect(h.frames(79)).toHaveLength(0)
    expect(warning).toHaveBeenCalledWith(
      'Share leave skipped',
      expect.objectContaining({ reason: 'close-deadline' })
    )
    expect(run.coordinatorLookup.released).toBe(true)
    expect(original.binding.binding.active).toBe(false)
  })

  test.each([25, 110])(
    'reports a fenced membership after error %p without leaving',
    async (code) => {
      const original = await begin()
      await recover(original)
      h.script('ShareGroupHeartbeat', [{ errorCode: code }])
      await expect(run.heartbeat()).rejects.toHaveProperty('code', code)
      await h.consumer.disconnect({ timeout: 400 })
      expect(leaves()).toHaveLength(0)
      expect(warning).toHaveBeenCalledWith(
        'Share leave skipped',
        expect.objectContaining({ reason: 'fenced' })
      )
    }
  )

  test('reports an unknown coordinator without adopting another membership', async () => {
    const original = await begin()
    await recover(original)
    h.script('ShareGroupHeartbeat', [{ errorCode: 16 }])
    await expect(run.heartbeat()).rejects.toHaveProperty('code', 16)
    expect(run.membership.token).toBe(original.token)
    handler.resolve()
    await h.consumer.disconnect({ timeout: 400 })
    expect(leaves()).toHaveLength(0)
    expect(h.frames(76)).toHaveLength(3)
    expect(warning).toHaveBeenCalledWith(
      'Share leave skipped',
      expect.objectContaining({ reason: 'coordinator-unknown' })
    )
  })

  test('sends one leave on the accepted coordinator when disconnect finds the heartbeat backing off after a refused assignment', async () => {
    const original = await begin(0, true)
    h.script('ShareGroupHeartbeat', [
      ({ memberId }) => ({
        errorCode: 0,
        errorMessage: null,
        memberId,
        memberEpoch: original.memberEpoch,
        heartbeatIntervalMs: 600000,
        assignment: { topicPartitions: [{ topicId: A, partitions: [0, 0] }] },
      }),
    ])
    await expect(run.heartbeat()).rejects.toBeInstanceOf(KafkaJSPartialMessageError)
    expect(run.membership.backoff.pending(performance.now())).toBe(true)
    expect(run.membership.token).toBe(original.token)
    const lookups = h.frames(10).length
    const socket = original.binding.connection.socket
    handler.resolve()
    await h.consumer.disconnect({ timeout: 400 })
    expect(leaves()).toHaveLength(1)
    expect(leaves()[0].fields).toMatchObject({
      groupId: 'group',
      memberId: original.memberId,
      memberEpoch: -1,
    })
    expect(socketOf(leaves()[0])).toBe(socket)
    expect(leaves()[0].answeredOrder).toBeGreaterThan(leaves()[0].order)
    expect(h.frames(10)).toHaveLength(lookups)
    expect(warning).not.toHaveBeenCalledWith('Share leave skipped', expect.anything())
  })

  test('retires a held coordinator lookup before an omitted leave finishes its final', async () => {
    const original = await begin(1, true, 3)
    h.script('ShareGroupHeartbeat', [{ errorCode: 16 }])
    await expect(run.heartbeat()).rejects.toHaveProperty('code', 16)
    await clock.advance(50)
    const lookup = h.hold({ api: 'FindCoordinator' })
    let heartbeatDone = false
    const heartbeat = run.heartbeat().finally(() => {
      heartbeatDone = true
    })
    await until(() => lookup.call !== null, 'the ordinary coordinator lookup')
    const final = h.hold({ api: 'ShareAcknowledge' })
    handler.resolve()
    let disconnected = false
    const closing = h.consumer.disconnect({ timeout: 400 }).then(() => {
      disconnected = true
    })
    await until(() => final.call !== null, 'the captured final')
    const membership = run.membership.snapshot()
    const facade = run.facade
    const sockets = h.cluster.sockets().length
    const frames = h.frames(76).length
    const publish = jest.spyOn(run.runner, 'emit')
    lookup.release({
      coordinators: [
        { key: 'group', nodeId: 2, host: 'node2', port: 9092, errorCode: 0, errorMessage: null },
      ],
    })
    await until(() => heartbeatDone, 'the retired heartbeat completion')
    await heartbeat
    await flush()
    expect(disconnected).toBe(false)
    expect(final.call.answeredOrder).toBeUndefined()
    expect(h.frames(76)).toHaveLength(frames)
    expect(h.cluster.sockets()).toHaveLength(sockets)
    expect(run.facade).toBe(facade)
    expect(run.coordinator).toBe(original.binding)
    expect(run.membership.snapshot()).toEqual(membership)
    expect(publish).not.toHaveBeenCalled()
    expect(warning).toHaveBeenCalledWith(
      'Share leave skipped',
      expect.objectContaining({ reason: 'coordinator-unknown', outcome: 'not-sent' })
    )
    final.release()
    await until(() => disconnected, 'the disconnect after the captured final')
    await closing
    expect(leaves()).toHaveLength(0)
  })

  test('discards an ordinary heartbeat answer held over a coordinator-unknown close', async () => {
    const original = await begin(1, true)
    const ordinary = h.hold({
      api: 'ShareGroupHeartbeat',
      match: ({ fields }) => fields.memberEpoch > 0,
    })
    let heartbeatDone = false
    const heartbeat = run.heartbeat().finally(() => {
      heartbeatDone = true
    })
    await until(() => ordinary.call !== null, 'the written ordinary heartbeat')
    run.membership.onMembershipError(createErrorFromCode(16), original.token)
    expect(run.membership.coordinator).toBeNull()
    const final = h.hold({ api: 'ShareAcknowledge' })
    handler.resolve()
    let disconnected = false
    const closing = h.consumer.disconnect({ timeout: 400 }).then(() => {
      disconnected = true
    })
    await until(() => final.call !== null, 'the captured final')
    const membership = run.membership.snapshot()
    const sockets = h.cluster.sockets().length
    const frames = h.frames(76).length
    const publish = jest.spyOn(run.runner, 'emit')
    ordinary.release({
      errorCode: 0,
      memberId: original.memberId,
      memberEpoch: original.memberEpoch + 1,
      heartbeatIntervalMs: 600000,
      assignment: { topicPartitions: [] },
    })
    await until(() => heartbeatDone, 'the retired heartbeat answer')
    await heartbeat
    expect(final.call.answeredOrder).toBeUndefined()
    expect(h.frames(76)).toHaveLength(frames)
    expect(h.cluster.sockets()).toHaveLength(sockets)
    expect(run.coordinator).toBe(original.binding)
    expect(run.membership.snapshot()).toEqual(membership)
    expect(publish).not.toHaveBeenCalled()
    final.release()
    await until(() => disconnected, 'the disconnect after the captured final')
    await closing
    expect(leaves()).toHaveLength(0)
  })

  test('rejoins after a poll close omits leave for an unknown coordinator', async () => {
    const original = await begin(1, true)
    run.membership.onMembershipError(createErrorFromCode(16), original.token)
    clock.skew(run.options.maxPollInterval + 1)
    let recovered = false
    const recovery = run.onPollExpired().then(() => {
      recovered = true
    })
    await until(() => run.closing === null, 'the poll close completion')
    expect(run.membership.state).toBe('STALE')
    expect(leaves()).toHaveLength(0)
    expect(recovered).toBe(false)
    handler.resolve()
    await until(() => recovered, 'the drained poll recovery')
    await recovery
    await clock.advance(0)
    await until(() => run.membership.memberEpoch > 0, 'the fresh join')
    expect(run.membership.memberId).toBe(original.memberId)
    expect(run.membership.token).not.toBe(original.token)
    expect(h.frames(76).map(({ fields }) => fields.memberEpoch)).toEqual([0, 1, 0])
  })

  test('refuses a coordinator replacement after the close boundary and reports the omission', async () => {
    const original = await begin()
    await recover(original)
    const final = h.hold({ api: 'ShareAcknowledge' })
    handler.resolve()
    const closing = h.consumer.disconnect({ timeout: 400 })
    await until(() => final.call !== null, 'the captured final')
    const connection = original.binding.pool.pool[0]
    await connection.disconnect({ drainTimeout: 0 })
    await connection.connect()
    final.release()
    await closing
    expect(leaves()).toHaveLength(0)
    expect(warning).toHaveBeenCalledWith(
      'Share leave skipped',
      expect.objectContaining({ reason: 'coordinator-stale' })
    )
  })

  test.each(['deadline', 'late response', 'coordinator replacement'])(
    'reports a written leave with a held response as unknown after %s',
    async (refusal) => {
      const original = await begin(1, true)
      const leave = h.hold({
        api: 'ShareGroupHeartbeat',
        match: ({ fields }) => fields.memberEpoch === -1,
      })
      handler.resolve()
      let disconnected = false
      const closing = h.consumer.disconnect({ timeout: 400 }).then(() => {
        disconnected = true
      })
      await until(() => leave.call !== null, 'the written leave')
      expect(disconnected).toBe(false)
      expect(warning).not.toHaveBeenCalledWith('Share leave skipped', expect.anything())
      if (refusal === 'deadline') {
        await clock.advance(400)
        expect(disconnected).toBe(true)
      } else if (refusal === 'late response') clock.skew(400)
      else {
        await original.binding.connection.disconnect({ drainTimeout: 0 })
        await expect(original.binding.connection.connect()).rejects.toMatchObject({
          name: 'KafkaJSConnectionError',
        })
        expect(original.binding.binding.active).toBe(false)
        expect(original.binding.binding.transport.retired).toBe(true)
      }
      leave.release({
        errorCode: 0,
        memberId: original.memberId,
        memberEpoch: -1,
        heartbeatIntervalMs: 0,
        assignment: null,
      })
      await until(() => disconnected, 'the bounded disconnect completion')
      await closing
      await flush()
      expect(leaves()).toHaveLength(1)
      expect(warning).not.toHaveBeenCalledWith('Share leave skipped', expect.anything())
      expect(
        warning.mock.calls.filter(([message]) => message === 'Share leave outcome unknown')
      ).toEqual([
        [
          'Share leave outcome unknown',
          expect.objectContaining({
            reason: refusal === 'coordinator replacement' ? 'coordinator-stale' : 'close-deadline',
            outcome: 'sent-unknown',
          }),
        ],
      ])
      expect(run.coordinatorLookup.released).toBe(true)
      expect(original.binding.binding.active).toBe(false)
    }
  )
})
