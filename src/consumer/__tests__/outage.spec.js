const Outage = require('../outage')
const { FetchOutage } = Outage
const { isConnectionLoss } = require('../../network/connectionFailure')
const {
  KafkaJSConnectionError,
  KafkaJSConnectionClosedError,
  KafkaJSRequestTimeoutError,
  KafkaJSInvalidFrameError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSError,
  KafkaJSDeliveryTimeout,
  KafkaJSGroupCoordinatorNotFound,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
  nonRetriableOver,
} = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')

const refused = () =>
  new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', { code: 'ECONNREFUSED' })
const exhausted = (cause) =>
  new KafkaJSNumberOfRetriesExceeded(cause, { retryCount: 5, retryTime: 100 })

describe('Network > isConnectionLoss', () => {
  it.each([
    ['a refused connection', refused()],
    ['a reset connection', new KafkaJSConnectionError('read ECONNRESET', { code: 'ECONNRESET' })],
    ['a closed connection', new KafkaJSConnectionClosedError('Closed connection', {})],
    ['a timed-out request', new KafkaJSRequestTimeoutError('Request Fetch timed out')],
    ['a retrier that gave up on a refused connection', exhausted(refused())],
  ])('is true for %s', (_name, error) => {
    expect(isConnectionLoss(error)).toBe(true)
  })

  it.each([
    ['an invalid frame', new KafkaJSInvalidFrameError('Unreadable response frame', {})],
    ['a retrier that gave up on something else', exhausted(new KafkaJSError('boom'))],
    ['a broker error', createErrorFromCode(27)],
    ['a plain error', new Error('ECONNRESET')],
    ['a thrown string', 'KafkaJSConnectionError'],
    ['nothing', undefined],
    [
      'a retrier whose cause cannot be read',
      Object.defineProperty({ name: 'KafkaJSNumberOfRetriesExceeded' }, 'cause', {
        get() {
          throw new Error('hostile')
        },
      }),
    ],
    [
      'an error whose name cannot be read',
      Object.defineProperty({}, 'name', {
        get() {
          throw new Error('hostile')
        },
      }),
    ],
  ])('is false for %s', (_name, error) => {
    expect(isConnectionLoss(error)).toBe(false)
  })
})

describe('Consumer > Outage', () => {
  it('rides out a lost connection and a moved or unavailable coordinator', () => {
    for (const error of [refused(), createErrorFromCode(15), createErrorFromCode(16)]) {
      expect(new Outage(1000).absorbs(error, 0)).toBe(true)
    }
  })

  it('rides out a coordinator that is still loading the group', () => {
    expect(new Outage(1000).absorbs(createErrorFromCode(14), 0)).toBe(true)
  })

  it('does not ride out any other error, and starts no outage for one', () => {
    const outage = new Outage(1000)

    for (const error of [createErrorFromCode(27), new Error('handler'), null, undefined]) {
      expect(outage.absorbs(error, 0)).toBe(false)
    }
    expect(outage.absorbs(refused(), 5000)).toBe(true)
    expect(outage.absorbs(refused(), 5999)).toBe(true)
    expect(outage.absorbs(refused(), 6000)).toBe(false)
  })

  it('stops riding once the outage has lasted the limit, counted from its first error', () => {
    const outage = new Outage(1000)

    expect(outage.absorbs(refused(), 100)).toBe(true)
    expect(outage.absorbs(refused(), 1099)).toBe(true)
    expect(outage.absorbs(refused(), 1100)).toBe(false)
    expect(outage.absorbs(refused(), 1101)).toBe(false)
  })

  it('keeps its deadline through slow attempts: only a success ends an outage', () => {
    const outage = new Outage(1000)

    expect(outage.absorbs(refused(), 0)).toBe(true)
    expect(outage.absorbs(refused(), 1000)).toBe(false)
    expect(outage.absorbs(refused(), 2000)).toBe(false)
    expect(outage.absorbs(refused(), 3000)).toBe(false)
  })

  it('starts a new outage after the path succeeds', () => {
    const outage = new Outage(1000)

    expect(outage.absorbs(refused(), 0)).toBe(true)
    expect(outage.absorbs(refused(), 500)).toBe(true)
    outage.end()
    expect(outage.absorbs(refused(), 900)).toBe(true)
    expect(outage.absorbs(refused(), 1800)).toBe(true)
    expect(outage.absorbs(refused(), 1900)).toBe(false)
  })
})

describe('Consumer > FetchOutage', () => {
  it('reads the monotonic clock when no time is passed and keeps one clock per broker', () => {
    const outage = new FetchOutage(Infinity)

    expect(outage.absorbs(refused(), undefined, 7)).toBe(true)
    expect(outage.absorbs(refused(), undefined, 7)).toBe(true)
    expect(outage.nodes.size).toBe(1)
    outage.end(7)
    expect(outage.nodes.size).toBe(0)
  })

  it('does not create a clock for an error it cannot ride out', () => {
    const outage = new FetchOutage(1000)

    expect(outage.absorbs(new Error('other'), 0, 7)).toBe(false)
    expect(outage.nodes.size).toBe(0)
  })

  it('keeps the deadline of one broker apart from another', () => {
    const outage = new FetchOutage(1000)

    expect(outage.absorbs(refused(), 0, 1)).toBe(true)
    expect(outage.absorbs(refused(), 900, 2)).toBe(true)
    expect(outage.absorbs(refused(), 1000, 1)).toBe(false)
    expect(outage.absorbs(refused(), 1000, 2)).toBe(true)
  })

  it('passes its options to every broker clock', () => {
    const timedOut = new KafkaJSDeliveryTimeout('Gave up', { cause: refused() })

    expect(new FetchOutage(1000).absorbs(timedOut, 0, 1)).toBe(false)
    expect(new FetchOutage(1000, { ignoresDeadline: true }).absorbs(timedOut, 0, 1)).toBe(true)
  })
})

describe('Consumer > Outage and a coordinator lookup that ended', () => {
  const { ridable } = Outage
  const spentOn = (cause) =>
    new KafkaJSNumberOfRetriesExceeded(cause, { retryCount: 2, retryTime: 1 })

  it('does not ride a lookup that retry.maxTotalTime ended on a path that keeps the deadline, whatever code it copied', () => {
    const timedOut = markLookupOutcome(
      new KafkaJSDeliveryTimeout('Gave up after 2 attempts', { cause: createErrorFromCode(15) }),
      LOOKUP_OUTCOMES.DEADLINE
    )

    expect(timedOut.code).toBe(15)
    expect(new Outage(10000).absorbs(timedOut, 0)).toBe(false)
    expect(new Outage(10000).absorbs(nonRetriableOver(timedOut), 0)).toBe(false)
    expect(new Outage(10000, { ignoresDeadline: true }).absorbs(timedOut, 0)).toBe(true)
    expect(
      new Outage(10000, { ignoresDeadline: true }).absorbs(nonRetriableOver(timedOut), 0)
    ).toBe(true)
  })

  it('rides a lookup that spent its retries on transient failures, also once flattened', () => {
    const exhausted = markLookupOutcome(
      spentOn(createErrorFromCode(15)),
      LOOKUP_OUTCOMES.UNAVAILABLE
    )

    expect(new Outage(10000).absorbs(exhausted, 0)).toBe(true)
    expect(new Outage(10000).absorbs(nonRetriableOver(exhausted), 0)).toBe(true)
  })

  it('never rides a lookup a permanent failure decided, whatever its last error was', () => {
    const notFound = new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
      cause: createErrorFromCode(30),
    })
    notFound.lastError = refused()
    const decided = markLookupOutcome(notFound, LOOKUP_OUTCOMES.REFUSED)

    expect(ridable(decided, true)).toBe(false)
    expect(new Outage(10000, { ignoresDeadline: true }).absorbs(decided, 0)).toBe(false)
  })

  it('judges any other error that gave up at the deadline by its cause only on a path that ignores the deadline', () => {
    const timedOut = new KafkaJSDeliveryTimeout('Gave up', { cause: createErrorFromCode(16) })
    const unrelated = new KafkaJSDeliveryTimeout('Gave up', { cause: new Error('other') })

    expect(ridable(timedOut)).toBe(false)
    expect(ridable(timedOut, true)).toBe(true)
    expect(ridable(unrelated, true)).toBe(false)
  })
})
