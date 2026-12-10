const { withCoordinatorLeases } = require('../coordinatorLeases')
const { KafkaJSConnectionError, KafkaJSNonRetriableError } = require('../../src/errors')

/** @returns {{ promise: Promise<object>, resolve: (broker: object) => void }} */
const deferred = () => {
  let resolve
  const promise = new Promise((done) => {
    resolve = done
  })
  return { promise, resolve }
}

/**
 * @returns {object} a fixture cluster whose discoveries answer when the test resolves them, in the
 *   order they started, and one lease on the group `g`
 */
const build = () => {
  const answers = []
  const cluster = withCoordinatorLeases({
    findGroupCoordinator: jest.fn(() => {
      const answer = deferred()
      answers.push(answer)
      return answer.promise
    }),
  })
  return { cluster, answers, lease: cluster.acquireCoordinatorLease({ key: 'g' }) }
}

const brokerA = { name: 'A' }
const brokerB = { name: 'B' }

describe('withCoordinatorLeases', () => {
  describe('a discovery that a forced discovery replaced', () => {
    test('follows the replacement when it answers after the replacement settled', async () => {
      const { cluster, answers, lease } = build()
      const replaced = cluster.resolveCoordinator(lease)
      const forced = cluster.resolveCoordinator(lease, { force: true })
      expect(answers).toHaveLength(2)

      answers[1].resolve(brokerB)
      const winner = await forced
      answers[0].resolve(brokerA)
      const late = await replaced

      expect(winner.transport.broker).toBe(brokerB)
      expect(late).toBe(winner)
      expect(lease.binding).toBe(winner)
    })

    test('follows the replacement when it answers before the replacement settled', async () => {
      const { cluster, answers, lease } = build()
      const replaced = cluster.resolveCoordinator(lease)
      const forced = cluster.resolveCoordinator(lease, { force: true })

      answers[0].resolve(brokerA)
      answers[1].resolve(brokerB)
      const [late, winner] = await Promise.all([replaced, forced])

      expect(winner.transport.broker).toBe(brokerB)
      expect(late).toBe(winner)
      expect(lease.binding).toBe(winner)
    })
  })

  describe('sendCoordinatorBatch', () => {
    test('refuses an empty batch with a non-retriable error and runs no work', async () => {
      const { cluster } = build()
      const work = jest.fn()

      const error = await cluster.sendCoordinatorBatch([], work).catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error.message).toBe('Coordinator batch send requires at least one entry')
      expect(work).not.toHaveBeenCalled()
    })

    test('refuses an entry without a binding with a connection error and runs no work', async () => {
      const { cluster, lease } = build()
      const work = jest.fn()

      const error = await cluster.sendCoordinatorBatch([{ lease }], work).catch((e) => e)

      expect(error).toBeInstanceOf(KafkaJSConnectionError)
      expect(error.message).toBe('Coordinator batch entry has no transport')
      expect(work).not.toHaveBeenCalled()
    })
  })
})
