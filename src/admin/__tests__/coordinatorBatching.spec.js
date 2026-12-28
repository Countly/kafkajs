let mockPeerOrder = (items) => items
jest.mock('../../utils/shuffle', () => (items) => mockPeerOrder(items))

const createAdmin = require('../index')
const Broker = require('../../broker')
const Cluster = require('../../cluster')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSDeleteGroupsError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSTimeout,
  KafkaJSUnknownOutcomeError,
} = require('../../errors')
const { AdminDeadline } = require('../deadline')
const CoordinatorRoutes = require('../coordinatorRoutes')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const expected = require('../../../testHelpers/wire/expected')
const { newLogger } = require('testHelpers')

const HOST = '127.0.0.1'
const G = 'group-G'
const H = 'group-H'
const TG = 'txn-G'
const TH = 'txn-H'
const NOT_COORDINATOR = 16
const GROUP_AUTHORIZATION_FAILED = 30

const fastRetry = { retries: 3, initialRetryTime: 1, maxRetryTime: 1, factor: 0, multiplier: 1 }
const noRetry = { retries: 0, initialRetryTime: 1, maxRetryTime: 1, factor: 0, multiplier: 1 }

/**
 * Node 1 is the ordinary broker and listens on 9092; it also has listeners on 9093 and 9094
 * (scripted as nodes 11 and 12, which Metadata never names). Node 2 is a second ordinary broker.
 */
const NODES = [
  { id: 1, host: HOST, port: 9092 },
  { id: 2, host: HOST, port: 9095 },
  { id: 11, host: HOST, port: 9093 },
  { id: 12, host: HOST, port: 9094 },
]
const PORT_OF = new Map(NODES.map(({ id, port }) => [id, port]))

/** The groups of an OffsetFetch request; the wire reader returns a lone group's fields flat. */
const offsetFetchGroups = (fields) => fields.groups ?? [fields]

/** The keys each request names, by API. */
const KEYS_OF = {
  FindCoordinator: (fields) => fields.coordinatorKeys,
  OffsetFetch: (fields) => offsetFetchGroups(fields).map(({ groupId }) => groupId),
  ShareGroupDescribe: (fields) => fields.groupIds,
  DeleteGroups: (fields) => fields,
  DescribeTransactions: (fields) => fields.transactionalIds,
  LeaveGroup: (fields) => [fields.groupId],
}

/** Accepts every member a LeaveGroup names. */
const leaveAnswer = ({ members }) => ({
  members: members.map(({ memberId, groupInstanceId }) => ({
    memberId,
    groupInstanceId,
    errorCode: 0,
  })),
})

const consumerGroupRow = (groupId, errorCode) => ({
  errorCode,
  errorMessage: null,
  groupId,
  groupState: 'Stable',
  groupEpoch: 7,
  assignmentEpoch: 7,
  assignorName: 'uniform',
  members: [],
  authorizedOperations: -2147483648,
})

const transactionRow = (transactionalId, errorCode, port) => ({
  transactionalId,
  errorCode,
  state: 'Ongoing',
  timeoutMs: port,
  startTimeMs: '1',
  producerId: '7',
  producerEpoch: 1,
  topics: [],
})

/**
 * A real admin over a real cluster and scripted sockets.
 * `coordinator(key, record)` answers FindCoordinator with `{ nodeId, port, errorCode? }`;
 * `codeOf(api, key, port)` gives each answered key's error code (default 0). Every answer row
 * carries the answering listener's port, so a result shows which transport served its key.
 * ConsumerGroupDescribe has no wire pair, so the real Broker method is spied and `asked` records
 * `[port, ...groupIds]` per call.
 * @returns {object} fixture
 */
const fixture = ({
  coordinator = () => ({ nodeId: 1, port: 9092 }),
  codeOf = () => 0,
  listed = [1],
  profile = 'destructiveAdmin',
  retry = fastRetry,
  clusterRetry = retry,
  connectionTimeout = 1000,
  sasl = null,
} = {}) => {
  const schedule = new Schedule()
  const scripted = new ScriptedCluster({
    schedule,
    nodes: NODES,
    profile,
    advertise: { ShareGroupDescribe: [1, 1], DescribeTransactions: [0, 0] },
  })
  const portOf = (record) => PORT_OF.get(record.node)
  scripted
    .answer('Metadata', () => ({
      brokers: listed.map((id) => ({ nodeId: id, host: HOST, port: PORT_OF.get(id), rack: null })),
      controllerId: listed[0],
      topics: [],
    }))
    .answer('FindCoordinator', ({ coordinatorKeys: [key] }, record) => {
      const { nodeId, port, errorCode = 0 } = coordinator(key, record)
      return {
        throttleTime: 0,
        coordinators: [{ key, nodeId, host: HOST, port, errorCode, errorMessage: null }],
      }
    })
    .answer('OffsetFetch', (fields, record) => ({
      groups: offsetFetchGroups(fields).map(({ groupId }) => ({
        groupId,
        errorCode: codeOf('OffsetFetch', groupId, portOf(record)),
        topics: [
          {
            topic: 't',
            partitions: [
              {
                partition: 0,
                offset: String(portOf(record)),
                leaderEpoch: 3,
                metadata: null,
                errorCode: 0,
              },
            ],
          },
        ],
      })),
    }))
    .answer('ShareGroupDescribe', ({ groupIds }, record) => ({
      throttleTime: 0,
      groups: groupIds.map((groupId) => ({
        ...expected.shareGroupDescribeV1.response.groups[0],
        groupId,
        errorCode: codeOf('ShareGroupDescribe', groupId, portOf(record)),
      })),
    }))
    .answer('DeleteGroups', (names, record) => ({
      throttleTime: 0,
      results: names.map((groupId) => ({
        groupId,
        errorCode: codeOf('DeleteGroups', groupId, portOf(record)),
        errorMessage: null,
      })),
    }))
    .answer('DescribeTransactions', ({ transactionalIds }, record) => ({
      throttleTime: 0,
      transactions: transactionalIds.map((id) =>
        transactionRow(id, codeOf('DescribeTransactions', id, portOf(record)), portOf(record))
      ),
    }))

  const asked = []
  jest.spyOn(Broker.prototype, 'consumerGroupDescribe').mockImplementation(async function ({
    groupIds,
  }) {
    const { port } = this.connectionPool
    asked.push([port, ...groupIds])
    return {
      groups: groupIds.map((id) => consumerGroupRow(id, codeOf('ConsumerGroupDescribe', id, port))),
    }
  })

  const cluster = new Cluster({
    brokers: [`${HOST}:${PORT_OF.get(listed[0])}`],
    clientId: 'coordinator-batching-test',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout,
    authenticationTimeout: 5000,
    requestTimeout: 5000,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    isolationLevel: 0,
    retry: clusterRetry,
    sasl,
    ssl: null,
  })
  const admin = createAdmin({ logger: newLogger(), retry, cluster })

  /** @returns {Array<Array<number|string>>} `[port, ...keys]` per request of `api`, in order */
  const sent = (api) =>
    api === 'ConsumerGroupDescribe'
      ? asked.slice()
      : scripted
          .requests()
          .filter((request) => request.api === api)
          .map(({ node, fields }) => [PORT_OF.get(node), ...KEYS_OF[api](fields)])
  /** @returns {number} Metadata requests written so far */
  const metadataCount = () => scripted.requests().filter(({ api }) => api === 'Metadata').length
  /** @returns {{ slots: number, transports: number }} live coordinator slots and transports */
  const live = () => ({
    slots: cluster.coordinatorRegistry.slots.size,
    transports: cluster.coordinatorRegistry.transports.size,
  })

  return { admin, cluster, schedule, scripted, sent, metadataCount, live }
}

/** @returns {Promise<{ value?: *, error?: Error }>} the settled outcome, never a rejection */
const settle = (promise) =>
  promise.then(
    (value) => ({ value }),
    (error) => ({ error })
  )

/** Connects the admin, runs `body` and always disconnects and checks the scripted cluster. */
const run = async (f, body) => {
  try {
    await f.admin.connect()
    return await body()
  } finally {
    await f.admin.disconnect()
    f.scripted.assertClean()
  }
}

/** @returns {Error[]} `error` and every `cause` below it */
const chain = (error) => {
  const errors = []
  for (let current = error; current && !errors.includes(current); current = current.cause) {
    errors.push(current)
  }
  return errors
}

/** @returns {Error|undefined} the call's rejection, or else the first row error of its result */
const failureOf = ({ error, value }, rowsOf) =>
  error ?? rowsOf(value).find((row) => row.error)?.error

/** Moves `key`'s coordinator through a second, short-lived lease, as a concurrent owner would. */
const forceMove = async (cluster, coordinatorType, key) => {
  const lease = cluster.acquireCoordinatorLease({ coordinatorType, key })
  try {
    await cluster.resolveCoordinator(lease, { force: true })
  } finally {
    lease.release()
  }
}

const offsetGroups = (ids) =>
  ids.map((groupId) => ({ groupId, topics: [{ topic: 't', partitions: [0] }] }))

const FAMILIES = [
  {
    name: 'describeGroups',
    api: 'ConsumerGroupDescribe',
    type: COORDINATOR_TYPES.GROUP,
    keys: [G, H],
    call: (admin, ids) => admin.describeGroups(ids),
    rows: (result) => result.groups,
    id: (row) => row.groupId,
    ownMetadata: 0,
  },
  {
    name: 'fetchOffsetsForGroups',
    api: 'OffsetFetch',
    type: COORDINATOR_TYPES.GROUP,
    keys: [G, H],
    call: (admin, ids) => admin.fetchOffsetsForGroups({ groups: offsetGroups(ids) }),
    rows: (result) => result,
    id: (row) => row.groupId,
    ownMetadata: 0,
  },
  {
    name: 'describeShareGroups',
    api: 'ShareGroupDescribe',
    type: COORDINATOR_TYPES.GROUP,
    keys: [G, H],
    call: (admin, ids) => admin.describeShareGroups(ids),
    rows: (result) => result.groups,
    id: (row) => row.groupId,
    ownMetadata: 0,
  },
  {
    name: 'deleteGroups',
    api: 'DeleteGroups',
    type: COORDINATOR_TYPES.GROUP,
    keys: [G, H],
    call: (admin, ids) => admin.deleteGroups(ids),
    rows: (result) => result,
    id: (row) => row.groupId,
    // deleteGroups refreshes Metadata at the start of each of its two attempts.
    ownMetadata: 2,
  },
  {
    name: 'describeTransactions',
    api: 'DescribeTransactions',
    type: COORDINATOR_TYPES.TRANSACTION,
    keys: [TG, TH],
    call: (admin, ids) => admin.describeTransactions({ transactionalIds: ids }),
    rows: (result) => result,
    id: (row) => row.transactionalId,
    ownMetadata: 0,
  },
]

describe('Admin > coordinator batching', () => {
  afterEach(() => {
    mockPeerOrder = (items) => items
    jest.restoreAllMocks()
  })

  test('same-ID/different-port admin results reach their own keys', async () => {
    const f = fixture({
      coordinator: (key) => ({ nodeId: 1, port: key.endsWith('G') ? 9093 : 9094 }),
    })
    await run(f, async () => {
      const offsets = await f.admin.fetchOffsetsForGroups({ groups: offsetGroups([G, H]) })
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
      const transactions = await f.admin.describeTransactions({ transactionalIds: [TG, TH] })
      expect(f.live()).toEqual({ slots: 0, transports: 0 })

      expect(f.sent('OffsetFetch').sort()).toEqual([
        [9093, G],
        [9094, H],
      ])
      expect(f.sent('DescribeTransactions').sort()).toEqual([
        [9093, TG],
        [9094, TH],
      ])
      expect(offsets.map((row) => [row.groupId, row.topics[0].partitions[0].offset])).toEqual([
        [G, '9093'],
        [H, '9094'],
      ])
      expect(transactions.map((row) => [row.transactionalId, row.timeoutMs])).toEqual([
        [TG, 9093],
        [TH, 9094],
      ])
    })
  })

  // The first peer answers NOT_COORDINATOR, the next names the coordinator: one discovery frame
  // per peer, no Metadata, and the request reaches the named coordinator.
  test.each([
    [
      'fetchOffsetsForGroups',
      (admin) => admin.fetchOffsetsForGroups({ groups: offsetGroups([G]) }),
      G,
      'OffsetFetch',
    ],
    [
      'describeTransactions',
      (admin) => admin.describeTransactions({ transactionalIds: [TG] }),
      TG,
      'DescribeTransactions',
    ],
  ])(
    'group/txn peer fallback reaches the named coordinator without Metadata: %s',
    async (_name, call, key, api) => {
      mockPeerOrder = (items) => items.slice().sort()
      const f = fixture({
        listed: [1, 2],
        retry: noRetry,
        coordinator: (_key, { node }) =>
          node === 1
            ? { nodeId: -1, port: -1, errorCode: NOT_COORDINATOR }
            : { nodeId: 2, port: 9095 },
      })
      await run(f, async () => {
        await f.cluster.refreshMetadata()
        const metadata = f.metadataCount()
        const outcome = await settle(call(f.admin))
        expect(outcome.error).toBeUndefined()
        expect(f.sent('FindCoordinator')).toEqual([
          [9092, key],
          [9095, key],
        ])
        expect(f.sent(api)).toEqual([[9095, key]])
        expect(f.metadataCount()).toBe(metadata)
        expect(f.live()).toEqual({ slots: 0, transports: 0 })
      })
    }
  )

  test.each([FAMILIES[0], FAMILIES[4]])(
    'seed-only discovery whose seed connection fails writes one recovery Metadata and keeps the exhausted cause: $name',
    async (family) => {
      const f = fixture({ retry: noRetry })
      await run(f, async () => {
        const before = f.scripted.requests().length
        const held = f.schedule.hold({ api: 'FindCoordinator', node: 1 })
        const pending = settle(family.call(f.admin, [family.keys[0]]))
        await held.arrived()
        held.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
        const outcome = await pending

        expect(
          f.scripted
            .requests()
            .slice(before)
            .filter(({ api }) => api === 'FindCoordinator' || api === 'Metadata')
            .map(({ api }) => api)
        ).toEqual(['FindCoordinator', 'Metadata'])
        const causes = chain(failureOf(outcome, family.rows))
        expect(causes.some((error) => error instanceof KafkaJSNumberOfRetriesExceeded)).toBe(true)
        const notFound = causes.find((error) => error instanceof KafkaJSBrokerNotFound)
        expect(notFound).toBeDefined()
        expect(notFound.cause).toBeInstanceOf(KafkaJSConnectionError)
        expect(f.live()).toEqual({ slots: 0, transports: 0 })
      })
    }
  )

  // The coordinator is node 1 on the ordinary broker's own endpoint. Its dedicated connection is
  // refused, never connects, or fails its SASL handshake; the connected ordinary broker keeps its
  // socket and serves the next Metadata on it.
  test.each(['refusal', 'timeout', 'auth'])(
    'a coordinator setup %s spares the ordinary connection to the same broker',
    async (blackout) => {
      const state = { blackout: false }
      const f = fixture({
        retry: noRetry,
        profile: blackout === 'auth' ? 'sasl' : 'destructiveAdmin',
        connectionTimeout: blackout === 'timeout' ? 50 : 1000,
        sasl: blackout === 'auth' ? { mechanism: 'plain', username: 'u', password: 'p' } : null,
      })
      f.scripted.answer('SaslHandshake', () =>
        state.blackout ? { errorCode: 34, enabledMechanisms: [] } : {}
      )
      const check = async () => {
        await f.cluster.refreshMetadata()
        const ordinary = await f.cluster.findBroker({ nodeId: 1 })
        const generations = new Set(f.scripted.requests().map(({ generation }) => generation))
        if (blackout === 'refusal') f.scripted.down(1)
        if (blackout === 'timeout') f.scripted.blackhole(1)
        state.blackout = true

        const pending = settle(f.admin.fetchOffsetsForGroups({ groups: offsetGroups([G]) }))
        if (blackout === 'timeout') {
          const finished = jest.fn()
          pending.then(finished)
          for (let turn = 0; turn < 50 && !f.scripted.heldDialsTo(1); turn++) {
            await new Promise(setImmediate)
          }
          expect(f.scripted.heldDialsTo(1)).toBe(1)
          await jest.advanceTimersByTimeAsync(49)
          expect(finished).not.toHaveBeenCalled()
          expect(f.scripted.heldDialsTo(1)).toBe(1)
          await jest.advanceTimersByTimeAsync(1)
          expect(f.scripted.heldDialsTo(1)).toBe(0)
        }
        const outcome = await pending
        const causes = chain(failureOf(outcome, (rows) => rows))
        if (blackout === 'timeout') {
          expect(causes.find((error) => error instanceof KafkaJSConnectionError)).toMatchObject({
            phase: 'TCP/TLS',
            timeout: 50,
          })
        }
        if (blackout === 'auth') {
          // The handshake's own answer, as the broker sent it.
          expect(
            causes.some((error) => error.code === 34 && error.type === 'ILLEGAL_SASL_STATE')
          ).toBe(true)
        } else {
          expect(causes.some((error) => error instanceof KafkaJSConnectionError)).toBe(true)
        }
        expect(f.sent('OffsetFetch')).toEqual([])
        expect(f.live()).toEqual({ slots: 0, transports: 0 })

        expect(ordinary.isConnected()).toBe(true)
        const before = f.scripted.requests().length
        await f.cluster.refreshMetadata()
        const metadata = f.scripted
          .requests()
          .slice(before)
          .filter(({ api }) => api === 'Metadata')
        expect(metadata).toHaveLength(1)
        expect(generations.has(metadata[0].generation)).toBe(true)
      }
      if (blackout !== 'timeout') return run(f, check)

      // Scripted dials and replies use real turns. Only the held dial spends fake time.
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      try {
        await run(f, check)
      } finally {
        jest.useRealTimers()
      }
    }
  )

  test.each(FAMILIES)(
    'G changes binding after grouping while H remains on original transport: $name',
    async ({ api, type, keys, call, rows, id, name, ownMetadata }) => {
      const [g, h] = keys
      const state = { moved: false }
      const f = fixture({
        coordinator: (key) => ({ nodeId: 1, port: key === g && state.moved ? 9093 : 9092 }),
      })

      if (name === 'describeGroups') {
        // Releases both first lookups together, so the two ids are grouped into one batch.
        const resolve = Cluster.prototype.resolveCoordinator
        const initial = []
        let pairReady
        const pair = new Promise((ready) => (pairReady = ready))
        jest.spyOn(Cluster.prototype, 'resolveCoordinator').mockImplementation(function (...args) {
          const found = resolve.apply(this, args)
          if (initial.length >= 2) return found
          const index = initial.push(found) - 1
          if (initial.length === 2) pairReady(Promise.all(initial))
          return pair.then((bindings) => bindings[index])
        })
      }

      const grouped = []
      let original
      const sendBatch = Cluster.prototype.sendCoordinatorBatch
      jest
        .spyOn(Cluster.prototype, 'sendCoordinatorBatch')
        .mockImplementation(async function (entries, work, options) {
          grouped.push(entries.map(({ binding }) => [binding.key, binding.port]).sort())
          if (!state.moved) {
            original = entries.find(({ binding }) => binding.key === h).binding.transport
            state.moved = true
            await forceMove(this, type, g)
          }
          return sendBatch.call(this, entries, work, options)
        })
      const singles = []
      const sendOne = Cluster.prototype.sendToCoordinator
      jest
        .spyOn(Cluster.prototype, 'sendToCoordinator')
        .mockImplementation(function (lease, work, options) {
          const { key, port, transport } = options.binding
          singles.push({ key, port, transport })
          return sendOne.call(this, lease, work, options)
        })

      const outcome = await run(f, async () => {
        const metadata = f.metadataCount()
        const settled = await settle(call(f.admin, keys))
        expect(f.live()).toEqual({ slots: 0, transports: 0 })
        // The moved key's next lookup takes its current binding: no Metadata beyond the call's own.
        expect(f.metadataCount() - metadata).toBe(ownMetadata)
        return settled
      })

      expect(outcome.error).toBeUndefined()
      expect(grouped[0]).toEqual([
        [g, 9092],
        [h, 9092],
      ])
      // The grouped request was refused before its frame: no request ever carried both keys.
      expect(f.sent(api).sort()).toEqual([
        [9092, h],
        [9093, g],
      ])
      expect(singles.filter(({ key }) => key === g).map(({ port }) => port)).toEqual([9093])
      const hSends = singles.filter(({ key }) => key === h)
      expect(hSends).toHaveLength(1)
      expect(hSends[0].transport).toBe(original)
      expect(rows(outcome.value).map(id).sort()).toEqual([g, h])
      if (name === 'deleteGroups') {
        // G: first lookup and the other owner's rediscovery; H keeps its lease through the retry.
        const lookups = (key) => f.sent('FindCoordinator').filter(([, asked]) => asked === key)
        expect(lookups(g)).toHaveLength(2)
        expect(lookups(h)).toHaveLength(1)
      }
    }
  )

  test('a single-key lookup follows its own NOT_COORDINATOR to the new listener without Metadata', async () => {
    const state = { moved: false }
    const f = fixture({
      coordinator: () => ({ nodeId: 1, port: state.moved ? 9093 : 9092 }),
      codeOf: (_api, _key, port) => {
        if (port !== 9092) return 0
        state.moved = true
        return NOT_COORDINATOR
      },
    })
    await run(f, async () => {
      const metadata = f.metadataCount()
      const result = await f.admin.describeTransactions({ transactionalIds: [TG] })
      expect(result.map((row) => [row.transactionalId, row.errorCode, row.timeoutMs])).toEqual([
        [TG, 0, 9093],
      ])
      expect(f.sent('FindCoordinator')).toEqual([
        [9092, TG],
        [9092, TG],
      ])
      expect(f.sent('DescribeTransactions')).toEqual([
        [9092, TG],
        [9093, TG],
      ])
      expect(f.metadataCount()).toBe(metadata)
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  describe('a removal whose coordinator moves just before its single-key send', () => {
    /** Moves G's coordinator to 9093 before the first single-key send, as a concurrent owner would. */
    const moveBeforeFirstSend = (state) => {
      const sendOne = Cluster.prototype.sendToCoordinator
      jest.spyOn(Cluster.prototype, 'sendToCoordinator').mockImplementation(async function (
        ...args
      ) {
        if (!state.moved) {
          state.moved = true
          await forceMove(this, COORDINATOR_TYPES.GROUP, G)
        }
        return sendOne.apply(this, args)
      })
    }
    const remove = (admin) =>
      admin.removeMembersFromConsumerGroup({ groupId: G, members: [{ groupInstanceId: 'i-1' }] })

    test('is refused unwritten and sent once, to the new listener, without Metadata', async () => {
      const state = { moved: false }
      const f = fixture({ coordinator: () => ({ nodeId: 1, port: state.moved ? 9093 : 9092 }) })
      f.scripted.answer('LeaveGroup', leaveAnswer)
      moveBeforeFirstSend(state)
      await run(f, async () => {
        const metadata = f.metadataCount()
        const result = await remove(f.admin)
        expect(result.map((row) => [row.groupInstanceId, row.errorCode])).toEqual([['i-1', 0]])
        expect(f.sent('LeaveGroup')).toEqual([[9093, G]])
        expect(f.metadataCount()).toBe(metadata)
        expect(f.live()).toEqual({ slots: 0, transports: 0 })
      })
    })

    test('with no retry left rejects with the registry refusal, never a NOT_COORDINATOR the broker did not send', async () => {
      const state = { moved: false }
      const f = fixture({
        retry: noRetry,
        coordinator: () => ({ nodeId: 1, port: state.moved ? 9093 : 9092 }),
      })
      f.scripted.answer('LeaveGroup', leaveAnswer)
      moveBeforeFirstSend(state)
      await run(f, async () => {
        const outcome = await settle(remove(f.admin))
        const causes = chain(outcome.error)
        expect(
          causes.some(
            (error) =>
              error instanceof KafkaJSConnectionError && /is no longer current/.test(error.message)
          )
        ).toBe(true)
        expect(causes.some((error) => error.code === NOT_COORDINATOR)).toBe(false)
        expect(f.sent('LeaveGroup')).toEqual([])
        expect(f.live()).toEqual({ slots: 0, transports: 0 })
      })
    })
  })

  test('a partial success keeps each coordinator answer on its own group and releases every lease', async () => {
    const f = fixture({
      listed: [1, 2],
      coordinator: (key) => (key === G ? { nodeId: 1, port: 9092 } : { nodeId: 2, port: 9095 }),
      codeOf: (_api, key) => (key === H ? GROUP_AUTHORIZATION_FAILED : 0),
    })
    await run(f, async () => {
      const result = await f.admin.fetchOffsetsForGroups({ groups: offsetGroups([G, H]) })
      expect(result.map((row) => [row.groupId, row.errorCode])).toEqual([
        [G, 0],
        [H, GROUP_AUTHORIZATION_FAILED],
      ])
      expect(result[0].topics[0].partitions[0].offset).toBe('9092')
      expect(f.sent('OffsetFetch').sort()).toEqual([
        [9092, G],
        [9095, H],
      ])
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('a final DeleteGroups row error ends the call without resending any group', async () => {
    const f = fixture({
      listed: [1, 2],
      coordinator: (key) => (key === G ? { nodeId: 1, port: 9092 } : { nodeId: 2, port: 9095 }),
      codeOf: (_api, key) => (key === H ? GROUP_AUTHORIZATION_FAILED : 0),
    })
    await run(f, async () => {
      const outcome = await settle(f.admin.deleteGroups([G, H]))
      expect(outcome.error).toBeInstanceOf(KafkaJSDeleteGroupsError)
      expect(outcome.error.groups.map(({ groupId }) => groupId)).toEqual([H])
      expect(f.sent('DeleteGroups').sort()).toEqual([
        [9092, G],
        [9095, H],
      ])
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('a written DeleteGroups whose coordinator moves before the reply is an unknown outcome and is never resent', async () => {
    const state = { moved: false }
    const f = fixture({ coordinator: () => ({ nodeId: 1, port: state.moved ? 9093 : 9092 }) })
    await run(f, async () => {
      const held = f.schedule.hold({ api: 'DeleteGroups', node: 1 })
      const pending = settle(f.admin.deleteGroups([G]))
      await held.arrived()
      state.moved = true
      await forceMove(f.cluster, COORDINATOR_TYPES.GROUP, G)
      held.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
      const outcome = await pending

      expect(outcome.error).toBeInstanceOf(KafkaJSUnknownOutcomeError)
      expect(f.sent('DeleteGroups')).toEqual([[9092, G]])
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('a BrokerNotFound raised by a dispatch on a connected coordinator makes the next attempt discover it again', async () => {
    const f = fixture()
    Broker.prototype.consumerGroupDescribe.mockImplementationOnce(async () => {
      throw new KafkaJSBrokerNotFound('Broker 1 not found in the cached metadata')
    })
    await run(f, async () => {
      const result = await f.admin.describeGroups([G])
      expect(result.groups.map(({ groupId }) => groupId)).toEqual([G])
      expect(f.sent('FindCoordinator')).toEqual([
        [9092, G],
        [9092, G],
      ])
      expect(f.sent('ConsumerGroupDescribe')).toEqual([[9092, G]])
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('an expired fenceProducers releases its coordinator leases as its deadline stops, before the call settles', async () => {
    const f = fixture()
    let stopping = false
    const stop = AdminDeadline.prototype.stop
    jest.spyOn(AdminDeadline.prototype, 'stop').mockImplementation(function (...args) {
      stopping = true
      try {
        return stop.apply(this, args)
      } finally {
        stopping = false
      }
    })
    const releasedWhileStopping = []
    const releaseAll = CoordinatorRoutes.prototype.releaseAll
    jest.spyOn(CoordinatorRoutes.prototype, 'releaseAll').mockImplementation(function () {
      releasedWhileStopping.push(stopping)
      return releaseAll.call(this)
    })
    await run(f, async () => {
      const held = f.schedule.hold({ api: 'InitProducerId', node: 1 })
      const pending = settle(f.admin.fenceProducers({ transactionalIds: [TG], apiTimeout: 500 }))
      await Promise.race([held.arrived(), pending])
      const outcome = await pending
      held.fail(new Error('late transport refusal'))

      expect(outcome.error).toBeInstanceOf(KafkaJSTimeout)
      expect(releasedWhileStopping[0]).toBe(true)
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('reuses an open coordinator transport across sequential fetchOffsets calls and closes it on disconnect', async () => {
    const f = fixture()
    await run(f, async () => {
      await f.admin.fetchOffsets({ groupId: G })
      const socketsAfterFirst = f.scripted.sockets().length
      expect(f.live()).toEqual({ slots: 0, transports: 1 })

      await f.admin.fetchOffsets({ groupId: H })
      await f.admin.fetchOffsets({ groupId: G })

      expect(f.scripted.sockets().length).toBe(socketsAfterFirst)
      expect(f.live()).toEqual({ slots: 0, transports: 1 })
      expect(f.sent('OffsetFetch')).toEqual([
        [9092, G],
        [9092, H],
        [9092, G],
      ])
    })
    expect(f.live()).toEqual({ slots: 0, transports: 0 })
  })

  test('bounds idle transports when the coordinator changes and clears them on reset', async () => {
    let nodeId = 0
    const f = fixture({ coordinator: () => ({ nodeId: ++nodeId, port: 9092 }) })
    await run(f, async () => {
      for (let i = 0; i < 33; i++) await f.admin.fetchOffsets({ groupId: G })
      expect(f.live()).toEqual({ slots: 0, transports: 32 })
      f.cluster.coordinatorRegistry.reset()
      expect(f.live()).toEqual({ slots: 0, transports: 0 })
    })
  })

  test('retires a broken coordinator transport on failure instead of keeping it idle', async () => {
    const f = fixture({ retry: noRetry })
    await run(f, async () => {
      await f.admin.fetchOffsets({ groupId: G })
      expect(f.live()).toEqual({ slots: 0, transports: 1 })
      const socketsAfterFirst = f.scripted.sockets().length

      const held = f.schedule.hold({ api: 'OffsetFetch', node: 1 })
      const failing = settle(f.admin.fetchOffsets({ groupId: H }))
      await held.arrived()
      held.fail(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }))
      const outcome = await failing

      expect(outcome.error).toBeInstanceOf(KafkaJSConnectionError)
      expect(f.live()).toEqual({ slots: 0, transports: 0 })

      await f.admin.fetchOffsets({ groupId: H })
      expect(f.scripted.sockets().length).toBeGreaterThan(socketsAfterFirst)
      expect(f.live()).toEqual({ slots: 0, transports: 1 })
    })
    expect(f.live()).toEqual({ slots: 0, transports: 0 })
  })
})
