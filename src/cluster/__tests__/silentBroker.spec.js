// Every pass starts with the first broker of the table, so the silent one is never missed by luck.
jest.mock('../../utils/shuffle', () => (list) => list)

const Cluster = require('../index')
const { KafkaJSRequestTimeoutError } = require('../../errors')
const { ScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { Schedule } = require('../../../testHelpers/schedule')
const { newLogger } = require('testHelpers')

// The first node is the coordinator of every group.
const nodes = [1, 2, 3].map((id) => ({ id, host: '127.0.0.1', port: 9090 + id }))
const SILENT = 1

describe('Cluster > a coordinator that stops answering while its connections stay open', () => {
  let schedule, scripted, cluster, asked

  beforeEach(async () => {
    schedule = new Schedule()
    scripted = new ScriptedCluster({ schedule, nodes })
    cluster = new Cluster({
      brokers: [`${nodes[0].host}:${nodes[0].port}`],
      clientId: 'silent-broker-test',
      socketFactory: scripted.socketFactory,
      logger: newLogger(),
      connectionTimeout: 30000,
      requestTimeout: 30000,
      enforceRequestTimeout: true,
      metadataMaxAge: 300000,
      retry: { retries: 0 },
    })
    await cluster.connect()
    await cluster.refreshMetadata()
    for (const { id } of nodes) await cluster.findBroker({ nodeId: String(id) })
    const coordinator = await cluster.findGroupCoordinator({ groupId: 'group' })

    const held = schedule.hold({ node: SILENT, api: 'Heartbeat' })
    const heartbeat = coordinator.heartbeat({
      groupId: 'group',
      groupGenerationId: 1,
      memberId: 'member',
    })
    await held.arrived()
    // Only the held request times out soon: the others may be slow on a busy machine.
    const [{ broker }] = cluster.coordinatorRegistry.transports.values()
    for (const { requestQueue } of broker.connectionPool.pool) {
      for (const request of requestQueue.inflight.values()) request.requestTimeout = 0
    }
    await expect(heartbeat).rejects.toBeInstanceOf(KafkaJSRequestTimeoutError)
    scripted.answer('FindCoordinator', ({ coordinatorKeys }) => ({
      coordinators: coordinatorKeys.map((key) => ({
        key,
        nodeId: nodes[1].id,
        host: nodes[1].host,
        port: nodes[1].port,
        errorCode: 0,
        errorMessage: null,
      })),
    }))
    asked = scripted.requests().length
  })

  afterEach(() => cluster.disconnect({ drainTimeout: 0 }))

  const nodesAsked = (api) =>
    scripted
      .requests()
      .slice(asked)
      .filter((request) => request.api === api)
      .map(({ node }) => node)

  test('is not asked for a coordinator or for metadata while another broker answers', async () => {
    await cluster.findGroupCoordinator({ groupId: 'another-group' })
    await cluster.refreshMetadata()

    expect(nodesAsked('FindCoordinator')).toEqual([2])
    expect(nodesAsked('Metadata')).toEqual([2])
  })

  test('is asked again once it has answered', async () => {
    const broker = await cluster.findBroker({ nodeId: String(SILENT) })
    await broker.metadata([])

    await cluster.findGroupCoordinator({ groupId: 'another-group' })

    expect(nodesAsked('FindCoordinator')).toEqual([SILENT])
  })

  test('is asked again after 30 s, even when no request went to it since', async () => {
    const states = cluster.brokerPool.setupStates
    const later = states.now() + 30000
    jest.spyOn(states, 'now').mockReturnValue(later)

    await cluster.findGroupCoordinator({ groupId: 'another-group' })

    expect(nodesAsked('FindCoordinator')).toEqual([SILENT])
  })
})
