jest.mock('../../utils/shuffle', () => (brokers) => brokers)

const Cluster = require('../index')
const {
  KafkaJSBrokerNotFound,
  KafkaJSConnectionError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSLockTimeout,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSRequestTimeoutError,
  KafkaJSSASLAuthenticationError,
  LOOKUP_OUTCOMES,
  lookupOutcomeOf,
} = require('../../errors')
const Generation = require('../../producer/generation')
const { createErrorFromCode } = require('../../protocol/error')
const COORDINATOR_TYPES = require('../../protocol/coordinatorTypes')
const { newLogger, connectionOpts } = require('testHelpers')

const TRANSACTIONAL_ID_AUTHORIZATION_FAILED = 53
const NOT_COORDINATOR = 16
const COORDINATOR_NOT_AVAILABLE = 15

/**
 * A real `Cluster` whose broker pool holds stub brokers, one per behaviour: `'down'` fails to
 * connect, a number answers FindCoordinator with that error code, `'lost'` and `'timed out'` fail
 * the request with a connection error or a request timeout, `'login rejected'` fails it with a
 * SASL authentication error, `'lock timed out'` fails it with a broker lock timeout, `'login rejected
 * on dial'` fails the connect with a SASL authentication error, and `'ok'` names itself as the
 * coordinator. With `seedOnly`, the pool holds no broker table and the first behaviour is the seed.
 * @param {Array<string|number>} behaviours
 * @param {{ seedOnly?: boolean }} [options]
 * @returns {{ cluster: Cluster, thrown: Error[], outcomes: string[], requests: object[] }} the
 *   cluster, the errors the brokers' FindCoordinator answers threw, broker outcomes in observed
 *   order, and the requests the brokers received
 */
const createCluster = (behaviours, { seedOnly = false } = {}) => {
  const cluster = new Cluster({ ...connectionOpts(), logger: newLogger(), retry: { retries: 0 } })
  const pool = cluster.brokerPool
  const thrown = []
  const outcomes = []
  const requests = []
  const brokers = behaviours.map((behaviour, index) => {
    const nodeId = index + 1
    return {
      nodeId,
      behaviour,
      isConnected: () => false,
      connectionPool: { host: `kafka${nodeId}`, port: 9092, rack: null },
      findGroupCoordinator: async (request) => {
        requests.push(request)
        if (behaviour === 'login rejected') {
          outcomes.push(`broker ${nodeId} ${behaviour}`)
          throw new KafkaJSSASLAuthenticationError('SASL authentication failed')
        }
        if (behaviour === 'lock timed out') {
          outcomes.push(`broker ${nodeId} ${behaviour}`)
          throw new KafkaJSLockTimeout('Timeout while acquiring lock (1 waiting locks)')
        }
        if (behaviour === 'lost' || behaviour === 'timed out') {
          outcomes.push(`broker ${nodeId} ${behaviour}`)
          throw behaviour === 'lost'
            ? new KafkaJSConnectionError('Connection closed')
            : new KafkaJSRequestTimeoutError('Request timed out')
        }
        if (behaviour === 'ok') {
          outcomes.push(`broker ${nodeId} answered with the coordinator`)
          return {
            host: `kafka${nodeId}`,
            coordinator: { nodeId, host: `kafka${nodeId}`, port: 9092 },
          }
        }
        const error = createErrorFromCode(behaviour)
        outcomes.push(`broker ${nodeId} answered ${error.code}`)
        thrown.push(error)
        throw error
      },
    }
  })

  pool.connectBroker = async (broker) => {
    if (broker.behaviour === 'down') {
      outcomes.push(`broker ${broker.nodeId} failed to connect`)
      throw new KafkaJSConnectionError(
        `Connection error: connect ECONNREFUSED kafka${broker.nodeId}`
      )
    }
    if (broker.behaviour === 'login rejected on dial') {
      outcomes.push(`broker ${broker.nodeId} rejected the login on dial`)
      throw new KafkaJSSASLAuthenticationError('SASL authentication failed')
    }
  }
  if (seedOnly) {
    pool.brokers = {}
    pool.findConnectedBroker = async () => brokers[0]
  } else {
    pool.brokers = Object.fromEntries(brokers.map((broker) => [String(broker.nodeId), broker]))
  }
  return { cluster, thrown, outcomes, requests }
}

/**
 * @param {Cluster} cluster
 * @returns {Promise<unknown>} what the lookup resolved with, or the error it rejected with
 */
const lookUp = (cluster) =>
  cluster
    .findGroupCoordinatorMetadata({
      groupId: 'txn-a',
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
    })
    .catch((error) => error)

describe('Cluster > a coordinator lookup refused by a broker', () => {
  test('a refusal from every broker is the cause of the not-found error', async () => {
    for (const { behaviours, seedOnly } of [
      {
        behaviours: [TRANSACTIONAL_ID_AUTHORIZATION_FAILED, TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
      },
      { behaviours: [TRANSACTIONAL_ID_AUTHORIZATION_FAILED], seedOnly: true },
    ]) {
      const { cluster, thrown } = createCluster(behaviours, { seedOnly })

      const error = await lookUp(cluster)

      expect(thrown).toHaveLength(behaviours.length)
      expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
      expect(error.cause).toBe(thrown[0])
      expect(error.cause).toMatchObject({ type: 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED', code: 53 })
      expect(error.lastError).toBe(thrown[thrown.length - 1])
    }
  })

  test("a refusal followed by another broker's connection failure still throws not-found with the refusal as cause", async () => {
    const { cluster, thrown, outcomes } = createCluster([
      TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
      'down',
    ])

    const error = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 answered 53', 'broker 2 failed to connect'])
    expect(thrown).toHaveLength(1)
    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toBe(thrown[0])
  })

  test("a refusal followed by another broker's answer returns that coordinator", async () => {
    const { cluster, outcomes } = createCluster([TRANSACTIONAL_ID_AUTHORIZATION_FAILED, 'ok'])

    const found = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 answered 53', 'broker 2 answered with the coordinator'])
    expect(found).toEqual({
      host: 'kafka2',
      coordinator: { nodeId: 2, host: 'kafka2', port: 9092 },
    })
  })

  test.each([
    ['lost', KafkaJSConnectionError],
    ['timed out', KafkaJSRequestTimeoutError],
  ])(
    'a seed broker that %s on FindCoordinator before any Metadata is a broker-not-found error naming the failure',
    async (behaviour, ErrorClass) => {
      const { cluster, outcomes } = createCluster([behaviour], { seedOnly: true })

      const error = await lookUp(cluster)

      expect(outcomes).toEqual([`broker 1 ${behaviour}`])
      expect(error).toBeInstanceOf(KafkaJSBrokerNotFound)
      expect(error.message).toMatch(/^FindCoordinator failed on the seed broker: /)
      expect(error.cause).toBeInstanceOf(ErrorClass)
    }
  )

  test('a lookup under a producer lifecycle hands its guard to the broker request, and one without sends none', async () => {
    const fenced = createCluster(['ok'])
    const fence = new Generation()
    await fenced.cluster.findGroupCoordinatorMetadata({
      groupId: 'txn-a',
      coordinatorType: COORDINATOR_TYPES.TRANSACTION,
      fence,
    })

    const unfenced = createCluster(['ok'])
    await lookUp(unfenced.cluster)

    expect(fenced.requests).toHaveLength(1)
    expect(fenced.requests[0].guard).toBe(fence.guard)
    expect(unfenced.requests).toHaveLength(1)
    expect(unfenced.requests[0]).not.toHaveProperty('guard')
  })

  test('only retriable failures end the lookup with the last of them, retriable, instead of not-found', async () => {
    const answered = createCluster([NOT_COORDINATOR, NOT_COORDINATOR])
    const lastAnswer = await lookUp(answered.cluster)

    expect(lastAnswer).toBe(answered.thrown[1])
    expect(lastAnswer.retriable).toBe(true)

    const unreachable = createCluster([NOT_COORDINATOR, 'down'])
    const connectionError = await lookUp(unreachable.cluster)

    expect(connectionError).toBeInstanceOf(KafkaJSConnectionError)
  })
})

describe('Cluster > a coordinator lookup whose request a cached broker lost', () => {
  test.each([
    ['lost', KafkaJSConnectionError],
    ['timed out', KafkaJSRequestTimeoutError],
  ])(
    'a cached broker that %s on FindCoordinator ends the lookup with that retriable error, as one that failed to connect does',
    async (behaviour, ErrorClass) => {
      const { cluster, outcomes } = createCluster([NOT_COORDINATOR, behaviour])

      const error = await lookUp(cluster)

      expect(outcomes).toEqual(['broker 1 answered 16', `broker 2 ${behaviour}`])
      expect(error).toBeInstanceOf(ErrorClass)
      expect(error).not.toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
      expect(error.retriable).toBe(true)
    }
  )

  test("a refusal still ends the lookup as not-found when another broker's request was lost", async () => {
    const { cluster, thrown, outcomes } = createCluster([
      TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
      'lost',
    ])

    const error = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 answered 53', 'broker 2 lost'])
    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toBe(thrown[0])
  })

  test("a rejected login still ends the lookup as not-found when another broker's request was lost", async () => {
    const { cluster, outcomes } = createCluster(['login rejected', 'lost'])

    const error = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 login rejected', 'broker 2 lost'])
    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(error.lastError).toBeInstanceOf(KafkaJSConnectionError)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
  })

  test('a rejected login still ends the lookup as not-found when another broker fails to connect', async () => {
    const { cluster, outcomes } = createCluster(['login rejected', 'down'])

    const error = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 login rejected', 'broker 2 failed to connect'])
    expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
    expect(error.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
  })

  test.each([
    [
      ['login rejected', 'lost'],
      ['broker 1 login rejected', 'broker 2 lost'],
    ],
    [
      ['login rejected', 'down'],
      ['broker 1 login rejected', 'broker 2 failed to connect'],
    ],
  ])(
    'through the coordinator registry, a rejected login among %j ends the lookup as refused with the login as its cause',
    async (behaviours, expected) => {
      const { cluster, outcomes } = createCluster(behaviours)

      const error = await cluster
        .findGroupCoordinator({ groupId: 'group-a', coordinatorType: COORDINATOR_TYPES.GROUP })
        .catch((e) => e)

      expect(outcomes).toEqual(expected)
      expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
      expect(error.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
      expect(cluster.coordinatorRegistry.slots.size).toBe(0)
    }
  )

  test('through the coordinator registry, a lookup that only lost connections ends as unavailable, not refused', async () => {
    const { cluster } = createCluster(['lost', 'down'])

    const error = await cluster
      .findGroupCoordinator({ groupId: 'group-b', coordinatorType: COORDINATOR_TYPES.GROUP })
      .catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(error.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.UNAVAILABLE)
  })

  test('a COORDINATOR_NOT_AVAILABLE answer from every broker ends the lookup with that retriable answer', async () => {
    const { cluster, thrown } = createCluster([
      COORDINATOR_NOT_AVAILABLE,
      COORDINATOR_NOT_AVAILABLE,
    ])

    const error = await lookUp(cluster)

    expect(error).toBe(thrown[1])
    expect(error).toMatchObject({ type: 'GROUP_COORDINATOR_NOT_AVAILABLE', retriable: true })
  })
})

describe('Cluster > a coordinator lookup that met a broker lock timeout or a login rejected on dial', () => {
  const viaRegistry = (cluster) =>
    cluster
      .findGroupCoordinator({ groupId: 'group-c', coordinatorType: COORDINATOR_TYPES.GROUP })
      .catch((error) => error)

  test('a broker lock that timed out ends the lookup as a retriable connection error over it, not a refusal', async () => {
    const { cluster, outcomes } = createCluster(['lock timed out'])

    const error = await lookUp(cluster)

    expect(outcomes).toEqual(['broker 1 lock timed out'])
    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(error.retriable).toBe(true)
    expect(error.cause).toBeInstanceOf(KafkaJSLockTimeout)
    expect(lookupOutcomeOf(error)).toBeNull()
  })

  test('through the coordinator registry, a broker lock that timed out ends the lookup as unavailable, not refused', async () => {
    const { cluster } = createCluster(['lock timed out'])

    const error = await viaRegistry(cluster)

    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(error.cause).toBeInstanceOf(KafkaJSConnectionError)
    expect(error.cause.cause).toBeInstanceOf(KafkaJSLockTimeout)
    expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.UNAVAILABLE)
  })

  test.each([[['lock timed out', 'login rejected']], [['login rejected', 'lock timed out']]])(
    'a rejected login among %j ends the lookup as refused with the login as its cause, on both lookup paths',
    async (behaviours) => {
      const twin = await lookUp(createCluster(behaviours).cluster)
      const registered = createCluster(behaviours)
      const viaSlot = await viaRegistry(registered.cluster)

      for (const error of [twin, viaSlot]) {
        expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
        expect(error.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
        expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
      }
      expect(registered.cluster.coordinatorRegistry.slots.size).toBe(0)
    }
  )

  test('a login rejected while dialing the broker ends the lookup as refused with the login as its cause, on both lookup paths', async () => {
    const twin = createCluster(['login rejected on dial'])
    const registered = createCluster(['login rejected on dial'])

    const errors = [await lookUp(twin.cluster), await viaRegistry(registered.cluster)]

    expect(twin.outcomes).toEqual(['broker 1 rejected the login on dial'])
    expect(registered.outcomes).toEqual(['broker 1 rejected the login on dial'])
    for (const error of errors) {
      expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
      expect(error.cause).toBeInstanceOf(KafkaJSSASLAuthenticationError)
      expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
    }
  })

  test.each([
    [['down', TRANSACTIONAL_ID_AUTHORIZATION_FAILED]],
    [[TRANSACTIONAL_ID_AUTHORIZATION_FAILED, 'down']],
  ])(
    'among %j, the refusal is both the cause and the last error: a failed dial is no FindCoordinator failure, on both lookup paths',
    async (behaviours) => {
      const twin = createCluster(behaviours)
      const registered = createCluster(behaviours)

      const errors = [await lookUp(twin.cluster), await viaRegistry(registered.cluster)]

      for (const [error, { thrown }] of [
        [errors[0], twin],
        [errors[1], registered],
      ]) {
        expect(error).toBeInstanceOf(KafkaJSGroupCoordinatorNotFound)
        expect(error.cause).toBe(thrown[0])
        expect(error.lastError).toBe(thrown[0])
        expect(lookupOutcomeOf(error)).toBe(LOOKUP_OUTCOMES.REFUSED)
      }
    }
  )
})
