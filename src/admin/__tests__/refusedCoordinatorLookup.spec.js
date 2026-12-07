const { Kafka } = require('../../../index')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { KafkaJSGroupCoordinatorNotFound } = require('../../errors')

const GROUP_AUTHORIZATION_FAILED = 30
const TRANSACTIONAL_ID_AUTHORIZATION_FAILED = 53
const NODE = { id: 0, host: 'node0', port: 9092 }
const retry = { retries: 1, initialRetryTime: 1, maxRetryTime: 1, factor: 0 }

/**
 * A real admin over a one-node scripted cluster whose FindCoordinator refuses the keys `refuses`
 * accepts with `code` and answers the others with the node.
 * @param {number} code the FindCoordinator error code
 * @param {(key: string) => boolean} [refuses] which keys are refused, every key by default
 * @returns {{ cluster: object, admin: object, kafka: object }}
 */
const refusingCluster = (code, refuses = () => true) => {
  const cluster = createScriptedCluster({
    nodes: [NODE],
    profile: 'transactions',
    advertise: { DescribeGroups: [6, 6], ConsumerGroupDescribe: [1, 1] },
  })
  cluster.answer('Metadata', () => ({
    brokers: [{ nodeId: NODE.id, host: NODE.host, port: NODE.port, rack: null }],
    controllerId: NODE.id,
    topics: [],
  }))
  cluster.answer('FindCoordinator', ({ coordinatorKeys }) => ({
    coordinators: coordinatorKeys.map((key) =>
      refuses(key)
        ? { key, nodeId: -1, host: '', port: -1, errorCode: code, errorMessage: null }
        : {
            key,
            nodeId: NODE.id,
            host: NODE.host,
            port: NODE.port,
            errorCode: 0,
            errorMessage: null,
          }
    ),
  }))
  const kafka = new Kafka(cluster.kafkaOptions({ retry, logLevel: 0 }))
  return { cluster, kafka, admin: kafka.admin({ retry }) }
}

/**
 * Runs `work` on a connected admin and returns what it resolved or rejected with.
 * @param {{ cluster: object, admin: object }} fixture
 * @param {(admin: object) => Promise<any>} work
 * @returns {Promise<{ value?: any, error?: Error }>}
 */
const run = async ({ cluster, admin }, work) => {
  try {
    await admin.connect()
    return await work(admin).then(
      (value) => ({ value }),
      (error) => ({ error })
    )
  } finally {
    await admin.disconnect()
    cluster.assertClean()
  }
}

describe('Admin > a coordinator lookup the broker refuses', () => {
  test('describeGroups rejects with KafkaJSGroupCoordinatorNotFound, as 2.2.4 did, with GROUP_AUTHORIZATION_FAILED as its cause', async () => {
    const fixture = refusingCluster(GROUP_AUTHORIZATION_FAILED)

    const { error } = await run(fixture, (admin) =>
      admin.describeGroups(['g'], { includeAuthorizedOperations: true })
    )

    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error).toMatchObject({
      name: 'KafkaJSGroupCoordinatorNotFound',
      retriable: false,
      cause: { code: GROUP_AUTHORIZATION_FAILED, type: 'GROUP_AUTHORIZATION_FAILED' },
    })
    const apis = fixture.cluster.requests().map(({ api }) => api)
    expect(apis).toContain('FindCoordinator')
    expect(apis).not.toContain('ConsumerGroupDescribe')
    expect(apis).not.toContain('DescribeGroups')
  })

  test('describeGroups with several ids rejects the whole call when one id lookup is refused, as 2.2.4 did', async () => {
    const fixture = refusingCluster(GROUP_AUTHORIZATION_FAILED, (key) => key === 'refused')

    const { value, error } = await run(fixture, (admin) =>
      admin.describeGroups(['described', 'refused'])
    )

    expect(value).toBeUndefined()
    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toMatchObject({ code: GROUP_AUTHORIZATION_FAILED })
  })

  test('consumer.describeGroup rejects with KafkaJSGroupCoordinatorNotFound, not a KafkaJSNonRetriableError wrapper', async () => {
    const { cluster, kafka } = refusingCluster(GROUP_AUTHORIZATION_FAILED)
    const consumer = kafka.consumer({ groupId: 'g', retry })

    let error
    try {
      await consumer.connect()
      await consumer.describeGroup().catch((e) => {
        error = e
      })
    } finally {
      await consumer.disconnect()
      cluster.assertClean()
    }

    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error).toMatchObject({
      name: 'KafkaJSGroupCoordinatorNotFound',
      cause: { code: GROUP_AUTHORIZATION_FAILED, type: 'GROUP_AUTHORIZATION_FAILED' },
    })
    const apis = cluster.requests().map(({ api }) => api)
    expect(apis).toContain('FindCoordinator')
    expect(apis).not.toContain('DescribeGroups')
  })

  test('describeTransactions reports KafkaJSGroupCoordinatorNotFound carrying TRANSACTIONAL_ID_AUTHORIZATION_FAILED on the id row', async () => {
    const fixture = refusingCluster(TRANSACTIONAL_ID_AUTHORIZATION_FAILED)

    const { value, error } = await run(fixture, (admin) =>
      admin.describeTransactions({ transactionalIds: ['tx'] })
    )

    expect(error).toBeUndefined()
    expect(value).toHaveLength(1)
    expect(value[0]).toMatchObject({ transactionalId: 'tx', errorCode: -1 })
    expect(value[0].error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(value[0].error.cause).toMatchObject({
      code: TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
      type: 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED',
    })
    const apis = fixture.cluster.requests().map(({ api }) => api)
    expect(apis).toContain('FindCoordinator')
    expect(apis).not.toContain('DescribeTransactions')
  })
})
