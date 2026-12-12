const errors = require('./errors')
const {
  isRebalancing,
  isStaleCoordinator,
  isLostMember,
  isRevoked,
  isFencedInstance,
  isUnknownMemberId,
  isFatalMembership,
  CONSUMER_PROTOCOL_UNSUPPORTED,
  KafkaJSError,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSProtocolError,
  KafkaJSRefreshRetriableError,
  KafkaJSTransactionAbortableError,
  KafkaJSApplicationRecoverableError,
  KafkaJSInvalidConfigurationError,
  KafkaJSDeliveryTimeout,
  KafkaJSProducerClosedError,
  KafkaJSNoOffsetError,
  KafkaJSAggregateError,
  KafkaJSFetcherRebalanceError,
  KafkaJSConnectionError,
  KafkaJSInvalidFrameError,
  KafkaJSCorruptRecordError,
  KafkaJSCommitFailedError,
  KafkaJSBufferExhaustedError,
  KafkaJSRecordTooLargeError,
  KafkaJSTopicRecreatedError,
  isPollIntervalExceeded,
} = errors
const createRetry = require('./retry')
const { createErrorFromCode, errorCodes } = require('./protocol/error')
const { classify, transactionStateFor } = require('./producer/state/errorClassifier')
const packageEntry = require('../index')

describe('isRebalancing', () => {
  it.each(['REBALANCE_IN_PROGRESS', 'NOT_COORDINATOR_FOR_GROUP', 'ILLEGAL_GENERATION'])(
    'returns true for %s',
    (type) => expect(isRebalancing({ type })).toBe(true)
  )

  it('returns true for the coordinator-loading error (code 14)', () => {
    expect(isRebalancing({ type: 'GROUP_LOAD_IN_PROGRESS', code: 14 })).toBe(true)
  })

  it.each(['UNKNOWN_MEMBER_ID', 'NETWORK_EXCEPTION', 'BROKER_NOT_AVAILABLE'])(
    'returns false for %s',
    (type) => expect(isRebalancing({ type })).toBe(false)
  )

  it('returns false when the error has no type', () => {
    expect(isRebalancing({})).toBe(false)
  })
})

describe('isStaleCoordinator', () => {
  it.each([15, 16])('returns true for code %i regardless of the type string', (code) => {
    expect(isStaleCoordinator({ code })).toBe(true)
  })

  it('returns false for other codes', () => {
    expect(isStaleCoordinator({ code: 14 })).toBe(false)
    expect(isStaleCoordinator({})).toBe(false)
  })
})

describe('isLostMember', () => {
  it.each([22, 25, 82])('returns true for code %i (member is LOST)', (code) => {
    expect(isLostMember({ code })).toBe(true)
  })

  it.each([27, 16, 14])('returns false for code %i (member is not lost)', (code) => {
    expect(isLostMember({ code })).toBe(false)
  })

  it('returns false when the error has no code', () => {
    expect(isLostMember({})).toBe(false)
  })
})

describe('isRevoked', () => {
  it.each([27, 16, 14])(
    'returns true for code %i (rebalance-class, member still valid)',
    (code) => {
      expect(isRevoked(createErrorFromCode(code))).toBe(true)
    }
  )

  it.each([22, 25, 82])('returns false for code %i (member is lost, not revoked)', (code) => {
    expect(isRevoked(createErrorFromCode(code))).toBe(false)
  })

  it('returns true for a type-only REBALANCE_IN_PROGRESS error with no code', () => {
    expect(isRevoked({ type: 'REBALANCE_IN_PROGRESS' })).toBe(true)
  })

  it('returns false when the error has no code or type', () => {
    expect(isRevoked({})).toBe(false)
  })
})

describe('isFencedInstance', () => {
  it('returns true for code 82', () => {
    expect(isFencedInstance({ code: 82 })).toBe(true)
  })

  it('returns false for other codes', () => {
    expect(isFencedInstance({ code: 22 })).toBe(false)
    expect(isFencedInstance({})).toBe(false)
  })
})

describe('isUnknownMemberId', () => {
  it('returns true for code 25', () => {
    expect(isUnknownMemberId({ code: 25 })).toBe(true)
  })

  it('returns false for other codes', () => {
    expect(isUnknownMemberId({ code: 22 })).toBe(false)
    expect(isUnknownMemberId({})).toBe(false)
  })
})

describe('error wrapping preserves the protocol type', () => {
  const protocolError = new KafkaJSProtocolError({
    type: 'REBALANCE_IN_PROGRESS',
    code: 27,
    retriable: false,
    message: 'The group is rebalancing, so a rejoin is needed',
  })

  it('KafkaJSError keeps type and code when wrapping a protocol error', () => {
    const wrapped = new KafkaJSError(protocolError)
    expect(wrapped.type).toEqual('REBALANCE_IN_PROGRESS')
    expect(wrapped.code).toEqual(27)
  })

  it('KafkaJSError does not invent a type when wrapping a string or a plain Error', () => {
    expect(new KafkaJSError('boom')).not.toHaveProperty('type')
    expect(new KafkaJSError(new Error('boom'))).not.toHaveProperty('type')
  })

  it('KafkaJSNumberOfRetriesExceeded keeps the original type and code', () => {
    const exceeded = new KafkaJSNumberOfRetriesExceeded(protocolError, {
      retryCount: 5,
      retryTime: 100,
    })
    expect(exceeded.type).toEqual('REBALANCE_IN_PROGRESS')
    expect(exceeded.code).toEqual(27)
    expect(exceeded.cause).toBe(protocolError)
  })

  it('KafkaJSNumberOfRetriesExceeded names itself in its stack header', () => {
    const exceeded = new KafkaJSNumberOfRetriesExceeded(protocolError, {
      retryCount: 1,
      retryTime: 153,
    })
    expect(exceeded.stack.split('\n')[0]).toBe('KafkaJSNumberOfRetriesExceeded')
    expect(exceeded.cause).toBe(protocolError)
  })

  it('KafkaJSNumberOfRetriesExceeded digs through a chain of wrappers', () => {
    const exceeded = new KafkaJSNumberOfRetriesExceeded(new KafkaJSError(protocolError), {
      retryCount: 5,
      retryTime: 100,
    })
    expect(exceeded.type).toEqual('REBALANCE_IN_PROGRESS')
  })

  it('KafkaJSNumberOfRetriesExceeded stops at a cause chain that loops, reading each link once', () => {
    const first = new Error('the handler failed')
    const second = new Error('the store refused it')
    first.cause = second
    let reads = 0
    // A second read means the scan went round the loop; throwing ends it instead of spinning.
    Object.defineProperty(second, 'cause', {
      get() {
        reads += 1
        if (reads > 1) throw new Error('the cause of the second link was read again')
        return first
      },
    })

    const exceeded = new KafkaJSNumberOfRetriesExceeded(first, { retryCount: 0, retryTime: 300 })

    expect(reads).toBe(1)
    expect(exceeded).not.toHaveProperty('type')
    expect(exceeded).not.toHaveProperty('code')
    expect(exceeded.cause).toBe(first)
    expect(exceeded.retryCount).toBe(0)
    expect(exceeded.retryTime).toBe(300)
  })

  it('KafkaJSNumberOfRetriesExceeded finds the typed link of a cause chain that loops', () => {
    const untyped = new Error('the fetch round failed')
    const typed = Object.assign(new Error('the group is rebalancing'), {
      type: 'REBALANCE_IN_PROGRESS',
      code: 27,
    })
    untyped.cause = typed
    typed.cause = untyped

    const exceeded = new KafkaJSNumberOfRetriesExceeded(untyped, { retryCount: 2, retryTime: 100 })

    expect(exceeded.type).toBe('REBALANCE_IN_PROGRESS')
    expect(exceeded.code).toBe(27)
    expect(exceeded.cause).toBe(untyped)
  })

  it('KafkaJSNonRetriableError keeps type and code for a fenced static member (code 82)', () => {
    const fencedError = new KafkaJSProtocolError({
      type: 'FENCED_INSTANCE_ID',
      code: 82,
      retriable: false,
      message: 'The broker rejected this static consumer',
    })

    const wrapped = new KafkaJSNonRetriableError(fencedError)
    expect(wrapped.type).toEqual('FENCED_INSTANCE_ID')
    expect(wrapped.code).toEqual(82)
  })
})

describe('membership predicates', () => {
  it('treats a fenced member epoch as a lost membership', () => {
    expect(isLostMember(createErrorFromCode(110))).toBe(true)
    // 110 is only ever raised for a group the coordinator runs under the consumer protocol, so
    // widening the predicate cannot change what a classic member does.
    expect(isLostMember(createErrorFromCode(22))).toBe(true)
    expect(isLostMember(createErrorFromCode(25))).toBe(true)
    expect(isLostMember(createErrorFromCode(82))).toBe(true)
    expect(isLostMember(createErrorFromCode(113))).toBe(false)
  })

  it('names the membership errors a member must never rejoin after', () => {
    for (const code of [81, 111, 112, 128]) {
      expect(isFatalMembership(createErrorFromCode(code))).toBe(true)
    }

    for (const code of [14, 15, 16, 22, 25, 27, 30, 35, 42, 82, 110, 113]) {
      expect(isFatalMembership(createErrorFromCode(code))).toBe(false)
    }

    expect(isFatalMembership({ type: CONSUMER_PROTOCOL_UNSUPPORTED })).toBe(true)
    expect(isFatalMembership({})).toBe(false)
  })
})

describe('the shipped error table, for the codes the membership depends on', () => {
  it('keeps a stale member epoch non-retriable', () => {
    // Flipping this would feed every generic retrier a request that re-sends the same stale
    // epoch, and would auto-restart the consumer through the crash handler's retriable check.
    expect(errorCodes.find(({ code }) => code === 113).retriable).toBe(false)
  })

  test.each([[81], [82], [110], [111], [112], [113], [128], [29], [30], [42], [69]])(
    'code %i is present and non-retriable',
    (code) => {
      const entry = errorCodes.find((row) => row.code === code)
      expect(entry).toBeDefined()
      expect(entry.retriable).toBe(false)
    }
  )
})

const CATEGORIES = [
  'retriable',
  'refreshRetriable',
  'abortable',
  'applicationRecoverable',
  'invalidConfiguration',
]
const RETRIABLE_CATEGORIES = ['retriable', 'refreshRetriable']
const CATEGORY_CLASS_NAMES = [
  'KafkaJSRefreshRetriableError',
  'KafkaJSTransactionAbortableError',
  'KafkaJSApplicationRecoverableError',
  'KafkaJSInvalidConfigurationError',
  'KafkaJSDeliveryTimeout',
]

describe('the five category classes', () => {
  test.each([
    [
      'KafkaJSRefreshRetriableError',
      KafkaJSRefreshRetriableError,
      KafkaJSError,
      true,
      'refreshRetriable',
    ],
    [
      'KafkaJSTransactionAbortableError',
      KafkaJSTransactionAbortableError,
      KafkaJSNonRetriableError,
      false,
      'abortable',
    ],
    [
      'KafkaJSApplicationRecoverableError',
      KafkaJSApplicationRecoverableError,
      KafkaJSNonRetriableError,
      false,
      'applicationRecoverable',
    ],
    [
      'KafkaJSInvalidConfigurationError',
      KafkaJSInvalidConfigurationError,
      KafkaJSNonRetriableError,
      false,
      'invalidConfiguration',
    ],
    [
      'KafkaJSDeliveryTimeout',
      KafkaJSDeliveryTimeout,
      KafkaJSNonRetriableError,
      false,
      'abortable',
    ],
  ])('%s', (name, ErrorClass, Parent, retriable, category) => {
    const cause = new KafkaJSError('the error underneath')
    const error = new ErrorClass('the message', { cause })

    expect(error).toBeInstanceOf(Parent)
    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error).toMatchObject({ name, message: 'the message', retriable, category })
    expect(error.cause).toBe(cause)
  })

  test('a delivery timeout is abortable, whatever error it gave up on', () => {
    const error = new KafkaJSDeliveryTimeout('Delivery timed out after 120000 ms', {
      cause: new KafkaJSError('NOT_LEADER_FOR_PARTITION, still retrying'),
    })

    expect(error.category).toEqual('abortable')
    expect(error.retriable).toBe(false)
  })

  test('each is exported from the package entry as the same class', () => {
    for (const name of CATEGORY_CLASS_NAMES) {
      expect(typeof errors[name]).toEqual('function')
      expect(packageEntry[name]).toBe(errors[name])
    }
  })

  test('error.retriable === true holds for the two retriable categories and for none of the others', () => {
    const byCategory = {
      retriable: new KafkaJSError('a'),
      refreshRetriable: new KafkaJSRefreshRetriableError('b'),
      abortable: new KafkaJSTransactionAbortableError('c'),
      applicationRecoverable: new KafkaJSApplicationRecoverableError('d'),
      invalidConfiguration: new KafkaJSInvalidConfigurationError('e'),
    }

    for (const [category, error] of Object.entries(byCategory)) {
      expect(error.category).toEqual(category)
      expect(error.retriable === true).toBe(RETRIABLE_CATEGORIES.includes(category))
    }
  })
})

describe('every error class this package exports carries an own, enumerable category', () => {
  // Constructor arguments for the classes that need more than a message.
  const ARGUMENTS = {
    KafkaJSShareAcknowledgementError: () => [
      'not confirmed',
      { reason: 'session-lost', topic: 'topic', partition: 0, ranges: [] },
    ],
    KafkaJSShareGroupsNotSupportedError: () => [
      'unsupported',
      { apiKey: 78, apiName: 'ShareFetch', reason: 'api-version-range' },
    ],
    KafkaJSOffsetOutOfRange: () => [createErrorFromCode(1), { topic: 'topic', partition: 0 }],
    KafkaJSMemberIdRequired: () => [createErrorFromCode(79), { memberId: 'member' }],
    KafkaJSNumberOfRetriesExceeded: () => [
      createErrorFromCode(7),
      { retryCount: 5, retryTime: 100 },
    ],
    KafkaJSDeleteTopicRecordsError: () => [{ partitions: [] }],
    KafkaJSProducerClosedError: () => ['closed', { outcome: 'unsent' }],
    KafkaJSTelemetryError: () => ['closed', { reason: 'closed' }],
    KafkaJSNoOffsetError: () => ['no offset', { topic: 't', partition: 0, reason: 'no-offset' }],
    KafkaJSAggregateError: () => ['two topics failed', []],
    KafkaJSRebalanceListenerError: () => [
      'callback failed',
      { hook: 'onPartitionsRevoked', reason: 'threw', cause: new Error('boom') },
    ],
  }
  const CLASSES = Object.entries(errors).filter(
    ([, value]) => typeof value === 'function' && value.prototype instanceof Error
  )

  test('the list includes the five category classes', () => {
    const names = CLASSES.map(([name]) => name)
    expect(names).toEqual(expect.arrayContaining(CATEGORY_CLASS_NAMES))
  })

  test.each(CLASSES)('%s', (name, ErrorClass) => {
    const error = new ErrorClass(...(ARGUMENTS[name] ? ARGUMENTS[name]() : ['boom']))

    expect(Object.keys(error)).toContain('category')
    expect(CATEGORIES).toContain(error.category)
    expect(RETRIABLE_CATEGORIES.includes(error.category)).toBe(error.retriable === true)
    expect(JSON.parse(JSON.stringify(error)).category).toEqual(error.category)
  })

  test('the two errors outside the KafkaJSError tree carry it too, and the fetcher signal keeps its name', () => {
    const rebalance = new KafkaJSFetcherRebalanceError()

    expect(new KafkaJSAggregateError('two topics failed', []).category).toEqual(
      'applicationRecoverable'
    )
    expect(rebalance.category).toEqual('applicationRecoverable')
    expect(rebalance.name).toEqual('Error')
  })
})

describe('a protocol error rebuilt from another one', () => {
  test('keeps the category a producer request refined, not the one its code has everywhere', () => {
    const rejected = createErrorFromCode(87)

    expect(rejected.category).toEqual('applicationRecoverable')
    classify(rejected, 'produce', { transactional: true })
    expect(rejected.category).toEqual('invalidConfiguration')

    expect(new KafkaJSProtocolError(rejected).category).toEqual('invalidConfiguration')
  })

  test('takes the category the flag it is built with implies, whatever the row said', () => {
    const row = { type: 'CLUSTER_AUTHORIZATION_FAILED', code: 31, retriable: false, message: 'm' }

    expect(new KafkaJSProtocolError(row).category).toEqual('invalidConfiguration')

    const forced = new KafkaJSProtocolError(row, { retriable: true })

    expect(forced.retriable).toBe(true)
    expect(forced.category).toEqual('retriable')
  })
})

describe('a wrap keeps the wrapped error category when it keeps its retriable flag', () => {
  test('a non-retriable wrap of a non-retriable error keeps its category', () => {
    expect(
      new KafkaJSNonRetriableError(new KafkaJSInvalidConfigurationError('fix the ACL')).category
    ).toEqual('invalidConfiguration')
    expect(
      new KafkaJSNonRetriableError(new KafkaJSTransactionAbortableError('abort it')).category
    ).toEqual('abortable')
  })

  test('a wrap that changes the retriable flag takes the category its own flag implies', () => {
    const exceeded = new KafkaJSNumberOfRetriesExceeded(new KafkaJSRefreshRetriableError('moved'), {
      retryCount: 5,
      retryTime: 100,
    })

    expect(exceeded.retriable).toBe(false)
    expect(exceeded.category).toEqual('applicationRecoverable')
    expect(new KafkaJSError(new KafkaJSInvalidConfigurationError('x')).category).toEqual(
      'retriable'
    )
  })

  test('a message wrapped around a cause keeps the cause category on the same terms', () => {
    const fixTheAcl = new KafkaJSInvalidConfigurationError('fix the ACL')

    expect(
      new KafkaJSNonRetriableError('Could not initialize the producer', { cause: fixTheAcl })
        .category
    ).toEqual('invalidConfiguration')
    expect(
      new KafkaJSNonRetriableError('Could not initialize the producer', {
        cause: new KafkaJSRefreshRetriableError('moved'),
      }).category
    ).toEqual('applicationRecoverable')
    expect(
      new KafkaJSNonRetriableError(new KafkaJSTransactionAbortableError('abort it'), {
        cause: fixTheAcl,
      }).category
    ).toEqual('abortable')
  })

  test('without a wrapped category the retriable flag decides', () => {
    expect(new KafkaJSError('boom').category).toEqual('retriable')
    expect(new KafkaJSError('boom', { retriable: false }).category).toEqual(
      'applicationRecoverable'
    )
    expect(new KafkaJSNonRetriableError(new Error('plain')).category).toEqual(
      'applicationRecoverable'
    )
  })

  test('a protocol error keeps every code its table row gave it', () => {
    for (const row of errorCodes) {
      expect(createErrorFromCode(row.code)).toMatchObject({
        type: row.type,
        code: row.code,
        retriable: row.retriable,
      })
      expect(createErrorFromCode(row.code)).toBeInstanceOf(KafkaJSProtocolError)
    }
  })
})

describe('KafkaJSAggregateError derives retriable and category from its children', () => {
  const refresh = () => new KafkaJSRefreshRetriableError('moved')
  const retriable = () => new KafkaJSError('timed out')
  const terminal = () => new KafkaJSNonRetriableError('exists')

  const inner = (children) => new KafkaJSAggregateError('inner', children)

  // A literal hole is rejected by eslint and prettier, so the sparse lists are built by assignment.
  const onlyHoles = new Array(2)
  const holeAmongRetriable = new Array(3)
  holeAmongRetriable[0] = retriable()
  holeAmongRetriable[2] = retriable()

  test.each([
    ['no children', [], false, 'applicationRecoverable'],
    ['no list', undefined, false, 'applicationRecoverable'],
    ['a null list', null, false, 'applicationRecoverable'],
    ['a list that is not an array', 'plain text', false, 'applicationRecoverable'],
    [
      'an array-like list of retriable children',
      { length: 1, 0: retriable() },
      false,
      'applicationRecoverable',
    ],
    ['a list made only of holes', onlyHoles, false, 'applicationRecoverable'],
    ['a hole among retriable children', holeAmongRetriable, false, 'applicationRecoverable'],
    ['a null child', [null], false, 'applicationRecoverable'],
    [
      'a child whose retriable is truthy but not true',
      [{ retriable: 1 }],
      false,
      'applicationRecoverable',
    ],
    ['an undefined child', [undefined], false, 'applicationRecoverable'],
    ['a null child among retriable ones', [retriable(), null], false, 'applicationRecoverable'],
    ['one string child', ['plain text'], false, 'applicationRecoverable'],
    ['a plain Error child', [new Error('plain')], false, 'applicationRecoverable'],
    ['every child refreshRetriable', [refresh(), refresh()], true, 'refreshRetriable'],
    ['every child retriable', [retriable(), retriable()], true, 'retriable'],
    ['retriable and refreshRetriable children', [retriable(), refresh()], true, 'retriable'],
    [
      'one terminal child among retriable ones',
      [retriable(), terminal()],
      false,
      'applicationRecoverable',
    ],
    ['only terminal children', [terminal()], false, 'applicationRecoverable'],
    ['a retriable nested aggregate', [inner([retriable()]), refresh()], true, 'retriable'],
    [
      'a nested aggregate whose children are all refreshRetriable',
      [inner([refresh()]), refresh()],
      true,
      'refreshRetriable',
    ],
    ['an empty nested aggregate', [inner([]), retriable()], false, 'applicationRecoverable'],
    [
      'a nested aggregate with a terminal child',
      [inner([terminal()]), retriable()],
      false,
      'applicationRecoverable',
    ],
  ])('%s', (_name, children, retriableValue, category) => {
    const error = new KafkaJSAggregateError('two topics failed', children)

    expect(error.retriable).toBe(retriableValue)
    expect(error.category).toEqual(category)
    expect(error.errors).toBe(children)
    expect(JSON.parse(JSON.stringify(error))).toMatchObject({
      retriable: retriableValue,
      category,
    })
  })

  test('a huge sparse list is read without being copied, so construction never throws', () => {
    const huge = new Array(2e8)
    let error

    expect(() => {
      error = new KafkaJSAggregateError('x', huge)
    }).not.toThrow()
    expect(error.retriable).toBe(false)
    expect(error.category).toEqual('applicationRecoverable')
  })

  test('a custom retrier sees a retriable flag it can act on', () => {
    expect(new KafkaJSAggregateError('x', [retriable()]).retriable).toBe(true)
    expect(new KafkaJSAggregateError('x', [terminal()]).retriable).toBe(false)
  })
})

describe('a retrier around a KafkaJSAggregateError', () => {
  const retrier = () => createRetry({ retries: 3, initialRetryTime: 1, maxRetryTime: 1 })

  test('stops after one attempt when a child is not retriable, whatever the others are', async () => {
    const attempt = jest.fn(async () => {
      throw new KafkaJSAggregateError('two topics failed', [
        new KafkaJSError('timed out'),
        new KafkaJSNonRetriableError('already exists'),
      ])
    })

    const error = await retrier()(attempt).catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.cause).toBeInstanceOf(KafkaJSAggregateError)
    expect(attempt).toHaveBeenCalledTimes(1)
  })

  test('retries an aggregate whose children are all retriable, until the budget is spent', async () => {
    const attempt = jest.fn(async () => {
      throw new KafkaJSAggregateError('two topics failed', [
        new KafkaJSError('timed out'),
        new KafkaJSRefreshRetriableError('moved'),
      ])
    })

    const error = await retrier()(attempt).catch((e) => e)

    expect(error).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(attempt).toHaveBeenCalledTimes(4)
  })
})

describe('KafkaJSInvalidFrameError', () => {
  test('is a retriable connection error that names the rule the frame broke', () => {
    const cause = new Error('socket data listener')
    const error = new KafkaJSInvalidFrameError('frame of -5 bytes', {
      broker: 'localhost:9092',
      size: -5,
      reason: 'negative',
      cause,
    })

    expect(error).toBeInstanceOf(KafkaJSConnectionError)
    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error).toMatchObject({
      name: 'KafkaJSInvalidFrameError',
      message: 'frame of -5 bytes',
      broker: 'localhost:9092',
      size: -5,
      reason: 'negative',
      retriable: true,
      category: 'retriable',
    })
    expect(error.cause).toBe(cause)
  })

  test('has a null size and no cause unless given them', () => {
    const error = new KafkaJSInvalidFrameError('cut short', { reason: 'unreadable' })

    expect(error.size).toBeNull()
    expect(error.cause).toBeUndefined()
  })
})

describe('KafkaJSInvariantViolation', () => {
  test('names a string with a lone surrogate in its message and its help link', () => {
    const error = new errors.KafkaJSInvariantViolation('requested group "team-\uD800"')

    expect(error.name).toBe('KafkaJSInvariantViolation')
    expect(error.message).toBe(
      'Invariant violated: requested group "team-\uD800". This is likely a bug and should be reported.'
    )
    expect(error.helpUrl).toContain('team-%EF%BF%BD%22')
  })

  test('puts an ordinary string in its help link as it is', () => {
    const error = new errors.KafkaJSInvariantViolation('requested group "grüppe"')

    expect(error.helpUrl).toContain('gr%C3%BCppe%22')
  })
})

describe('KafkaJSCorruptRecordError', () => {
  test('is non-retriable and carries the rule the batch broke and where it starts', () => {
    const cause = new Error('while decoding')
    const error = new KafkaJSCorruptRecordError('batch length 5 is below the minimum', {
      reason: 'length',
      offset: '1234567890123',
      cause,
    })

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSCorruptRecordError',
      reason: 'length',
      offset: '1234567890123',
      retriable: false,
      category: 'applicationRecoverable',
    })
    expect(error.cause).toBe(cause)
  })

  test('offset is optional', () => {
    expect(new KafkaJSCorruptRecordError('bad magic', { reason: 'magic' }).offset).toBeUndefined()
  })

  test.each(['checksum', 'decompressed-size', 'decompression'])('takes the reason %s', (reason) => {
    expect(new KafkaJSCorruptRecordError('x', { reason }).reason).toBe(reason)
  })

  test('carries the offset after the batch, the codec and the bound when it has them', () => {
    const error = new KafkaJSCorruptRecordError('x', {
      reason: 'decompressed-size',
      offset: '10',
      nextOffset: '15',
      codec: 'lz4',
      limit: 4194304,
    })

    expect(error).toMatchObject({ offset: '10', nextOffset: '15', codec: 'lz4', limit: 4194304 })
  })

  test('has no nextOffset, codec or limit property when it has none, not even an undefined one', () => {
    const error = new KafkaJSCorruptRecordError('x', { reason: 'checksum', offset: '10' })

    for (const key of ['nextOffset', 'codec', 'limit']) {
      expect(Object.keys(error)).not.toContain(key)
    }
  })
})

describe('KafkaJSTopicRecreatedError', () => {
  const OLD_ID = '01020304-0506-0708-090a-0b0c0d0e0f10'
  const NEW_ID = '11121314-1516-1718-191a-1b1c1d1e1f20'

  test('is a non-retriable error with its fields', () => {
    const cause = new Error('seen in a metadata answer')
    const error = new KafkaJSTopicRecreatedError('topic orders was recreated', {
      topic: 'orders',
      previousTopicId: OLD_ID,
      topicId: NEW_ID,
      groupId: 'billing',
      cause,
    })

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSTopicRecreatedError',
      message: 'topic orders was recreated',
      retriable: false,
      topic: 'orders',
      previousTopicId: OLD_ID,
      topicId: NEW_ID,
      groupId: 'billing',
    })
    expect(error.cause).toBe(cause)
    // A consumer without a group (manual assignment) has none.
    const manual = new KafkaJSTopicRecreatedError('x', {
      topic: 'orders',
      previousTopicId: OLD_ID,
      topicId: NEW_ID,
    })
    expect(manual.groupId).toBeNull()
  })

  test('it is exported from the CommonJS and ESM entry points', () => {
    const { execFileSync } = require('child_process')
    const path = require('path')
    const { pathToFileURL } = require('url')

    expect(typeof packageEntry.KafkaJSTopicRecreatedError).toBe('function')
    expect(packageEntry.KafkaJSTopicRecreatedError).toBe(KafkaJSTopicRecreatedError)

    // One process loads both entry points, so the comparison is of the class objects themselves.
    const esm = pathToFileURL(path.join(__dirname, '..', 'index.mjs')).href
    const cjs = path.join(__dirname, '..', 'index.js')
    const script = [
      `import * as entry from ${JSON.stringify(esm)}`,
      `import { createRequire } from 'node:module'`,
      `const Cjs = createRequire(${JSON.stringify(cjs)})(${JSON.stringify(cjs)}).KafkaJSTopicRecreatedError`,
      `const Esm = entry.KafkaJSTopicRecreatedError`,
      `console.log(JSON.stringify({ isClass: typeof Esm === 'function', same: Esm === Cjs }))`,
    ].join('\n')
    const output = execFileSync(process.execPath, ['--input-type=module', '-e', script], {
      encoding: 'utf8',
    })

    expect(JSON.parse(output)).toEqual({ isClass: true, same: true })
  })
})

describe('KafkaJSCommitFailedError', () => {
  const brokerLoss = () =>
    Object.assign(createErrorFromCode(25), { helpUrl: 'https://example.test/unknown-member' })

  test('is non-retriable and applicationRecoverable, and keeps the loss as its cause', () => {
    const cause = brokerLoss()
    const error = new KafkaJSCommitFailedError('commit refused', {
      reason: 'membership-lost',
      cause,
    })

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSCommitFailedError',
      reason: 'membership-lost',
      retriable: false,
      category: 'applicationRecoverable',
    })
    expect(error.cause).toBe(cause)
  })

  test('stays applicationRecoverable when the loss it wraps carries another category', () => {
    const cause = Object.assign(new KafkaJSNonRetriableError('fenced'), { category: 'abortable' })

    const error = new KafkaJSCommitFailedError('commit refused', {
      reason: 'membership-lost',
      cause,
    })

    expect(cause.category).toEqual('abortable')
    expect(error.category).toEqual('applicationRecoverable')
  })

  test('copies type, code and helpUrl from a loss the broker reported', () => {
    const error = new KafkaJSCommitFailedError('commit refused', {
      reason: 'membership-lost',
      cause: brokerLoss(),
    })

    expect(error).toMatchObject({
      type: 'UNKNOWN_MEMBER_ID',
      code: 25,
      helpUrl: 'https://example.test/unknown-member',
    })
  })

  test('a synthetic loss carries no code, and a poll-interval loss keeps its existing type', () => {
    const synthetic = new KafkaJSCommitFailedError('commit refused', {
      reason: 'membership-lost',
      cause: new KafkaJSError('left the group'),
    })
    const pollExpiry = new KafkaJSCommitFailedError('commit refused', {
      reason: 'poll-interval-exceeded',
      cause: new KafkaJSError({
        message: 'poll interval exceeded',
        type: 'POLL_INTERVAL_EXCEEDED',
      }),
    })

    expect(synthetic.code).toBeUndefined()
    expect(synthetic.type).toBeUndefined()
    expect(pollExpiry.type).toEqual('POLL_INTERVAL_EXCEEDED')
    expect(pollExpiry.code).toBeUndefined()
    expect(isPollIntervalExceeded(pollExpiry)).toBe(true)
  })

  test('a stale handler has the type STALE_ASSIGNMENT and no code', () => {
    const error = new KafkaJSCommitFailedError('commit refused', {
      reason: 'stale-assignment',
      cause: new KafkaJSError('the assignment was replaced'),
    })

    expect(error.type).toEqual('STALE_ASSIGNMENT')
    expect(error.code).toBeUndefined()
    expect(isLostMember(error)).toBe(false)
  })

  test('a stale handler copies neither the code nor the helpUrl of a coded cause', () => {
    const error = new KafkaJSCommitFailedError('commit refused', {
      reason: 'stale-assignment',
      cause: brokerLoss(),
    })

    expect(error.type).toEqual('STALE_ASSIGNMENT')
    expect(error.code).toBeUndefined()
    expect(error.helpUrl).toBeUndefined()
    expect(isLostMember(error)).toBe(false)
  })

  test('a stale handler has no code or helpUrl even when it is built from a coded error', () => {
    const error = new KafkaJSCommitFailedError(brokerLoss(), {
      reason: 'stale-assignment',
      cause: brokerLoss(),
    })

    expect(error.type).toEqual('STALE_ASSIGNMENT')
    expect(error.code).toBeUndefined()
    expect(error.helpUrl).toBeUndefined()
  })

  test('the error it is built from keeps its own type, code and helpUrl over the cause', () => {
    const source = Object.assign(createErrorFromCode(82), {
      helpUrl: 'https://example.test/fenced-instance',
    })

    const error = new KafkaJSCommitFailedError(source, {
      reason: 'membership-lost',
      cause: brokerLoss(),
    })

    expect(error).toMatchObject({
      type: 'FENCED_INSTANCE_ID',
      code: 82,
      helpUrl: 'https://example.test/fenced-instance',
    })
  })

  test('isLostMember is unchanged: it is false for code 69 and for a synthetic loss', () => {
    const code69 = createErrorFromCode(69)

    expect(code69.code).toEqual(69)
    expect(isLostMember(code69)).toBe(false)
    expect(isLostMember({ code: 110 })).toBe(true)
    expect(
      isLostMember(
        new KafkaJSCommitFailedError('commit refused', {
          reason: 'membership-lost',
          cause: new KafkaJSError('left the group'),
        })
      )
    ).toBe(false)
  })
})

describe('the new error classes are exported from the package entry', () => {
  test.each(['KafkaJSInvalidFrameError', 'KafkaJSCorruptRecordError', 'KafkaJSCommitFailedError'])(
    '%s',
    (name) => {
      expect(typeof errors[name]).toEqual('function')
      expect(packageEntry[name]).toBe(errors[name])
    }
  )
})

describe('delivery transmission evidence', () => {
  test('keeps cause fields and independent outcomes on distinct timeout instances', () => {
    const cause = new KafkaJSProtocolError({
      type: 'NOT_LEADER_OR_FOLLOWER',
      code: 6,
      message: 'leader moved',
      retriable: true,
    })
    const unsent = new KafkaJSDeliveryTimeout('deadline', { cause, outcome: 'unsent' })
    const unknown = new KafkaJSDeliveryTimeout('deadline', { cause, outcome: 'unknown' })
    expect(unsent).toMatchObject({ type: 'NOT_LEADER_OR_FOLLOWER', code: 6, outcome: 'unsent' })
    expect(unknown).toMatchObject({ type: 'NOT_LEADER_OR_FOLLOWER', code: 6, outcome: 'unknown' })
    expect(unsent).not.toBe(unknown)
    expect(cause).not.toHaveProperty('outcome')
    expect(new KafkaJSDeliveryTimeout('retry budget')).not.toHaveProperty('outcome')
    expect(new KafkaJSConnectionError('connection')).not.toHaveProperty('outcome')
    expect(new KafkaJSInvalidConfigurationError('configuration')).not.toHaveProperty('outcome')
    expect(
      new KafkaJSNumberOfRetriesExceeded(cause, { retryCount: 1, retryTime: 1 })
    ).not.toHaveProperty('outcome')
  })

  test('contains a cause whose diagnostic field access throws', () => {
    const cause = new Error('failure')
    Object.defineProperty(cause, 'code', {
      get() {
        throw new Error('diagnostic access')
      },
    })
    expect(
      () => new KafkaJSDeliveryTimeout('deadline', { cause, outcome: 'unknown' })
    ).not.toThrow()
  })
})

describe('the errors of a send the producer buffer refuses', () => {
  test('KafkaJSBufferExhaustedError is retriable and names its reason and the buffer that refused it', () => {
    const cause = new Error('cause')
    const error = new KafkaJSBufferExhaustedError('no room', {
      reason: 'timeout',
      requested: 600,
      available: 10,
      capacity: 1024,
      waitedMs: 60000,
      cause,
    })

    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error).not.toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSBufferExhaustedError',
      message: 'no room',
      retriable: true,
      category: 'retriable',
      reason: 'timeout',
      requested: 600,
      available: 10,
      capacity: 1024,
      waitedMs: 60000,
    })
    expect(error.cause).toBe(cause)
  })

  test("KafkaJSRecordTooLargeError is non-retriable, with MESSAGE_TOO_LARGE's type, code and Produce category", () => {
    const error = new KafkaJSRecordTooLargeError('never fits', {
      reason: 'bufferMemory',
      scope: 'record',
      size: 2048,
      limit: 1024,
      topic: 'topic-a',
    })

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSRecordTooLargeError',
      retriable: false,
      type: 'MESSAGE_TOO_LARGE',
      code: 10,
      category: 'invalidConfiguration',
      reason: 'bufferMemory',
      scope: 'record',
      size: 2048,
      limit: 1024,
      topic: 'topic-a',
    })
    expect(
      new KafkaJSRecordTooLargeError('x', {
        reason: 'bufferMemory',
        scope: 'send',
        size: 2,
        limit: 1,
      })
    ).not.toHaveProperty('topic')
  })

  test('inside a transaction each leaves it abortable, never fatal, after the classifier saw it', () => {
    const exhausted = new KafkaJSBufferExhaustedError('x', { reason: 'queue-full' })
    const tooLarge = new KafkaJSRecordTooLargeError('x', { reason: 'bufferMemory', scope: 'send' })
    classify(exhausted, 'produce', { transactional: true })
    classify(tooLarge, 'produce', { transactional: true })

    expect(transactionStateFor(exhausted)).toEqual('ABORTABLE_ERROR')
    expect(transactionStateFor(tooLarge)).toEqual('ABORTABLE_ERROR')
  })

  test.each(['KafkaJSBufferExhaustedError', 'KafkaJSRecordTooLargeError'])(
    '%s is exported from the package entry as the same class',
    (name) => {
      expect(packageEntry[name]).toBe(errors[name])
    }
  )
})

describe('KafkaJSProducerClosedError', () => {
  test.each(['unsent', 'unknown'])(
    'carries the %s outcome, its cause and the abortable category',
    (outcome) => {
      const cause = new KafkaJSError('the error underneath')
      const error = new KafkaJSProducerClosedError('closed', { outcome, cause })

      expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(error).toMatchObject({
        name: 'KafkaJSProducerClosedError',
        message: 'closed',
        outcome,
        category: 'abortable',
        retriable: false,
      })
      expect(error.cause).toBe(cause)
      expect(errors.isKafkaJSError(error)).toBe(true)
    }
  )

  test.each([[undefined], [{}], [{ outcome: 'sent' }], [{ outcome: null }]])(
    'is refused without a valid outcome: %p',
    (options) => {
      expect(() => new KafkaJSProducerClosedError('closed', options)).toThrow(TypeError)
    }
  )

  test('is exported from the package entry as the same class', () => {
    expect(packageEntry.KafkaJSProducerClosedError).toBe(KafkaJSProducerClosedError)
  })
})

describe('KafkaJSNoOffsetError', () => {
  test.each(['no-offset', 'offset-out-of-range'])('carries the %s reason', (reason) => {
    const error = new KafkaJSNoOffsetError('no starting position', {
      topic: 't',
      partition: 3,
      reason,
    })

    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error).toMatchObject({
      name: 'KafkaJSNoOffsetError',
      message: 'no starting position',
      topic: 't',
      partition: 3,
      reason,
      retriable: false,
    })
  })

  test('is exported from the package entry as the same class', () => {
    expect(packageEntry.KafkaJSNoOffsetError).toBe(KafkaJSNoOffsetError)
  })
})

describe('rebalance listener failure identity', () => {
  it('retains the original Error cause and exact thrown value', () => {
    expect(errors.KafkaJSRebalanceListenerError).toBeDefined()
    const cause = new Error('external offset store')
    const error = new errors.KafkaJSRebalanceListenerError('callback failed', {
      hook: 'onPartitionsRevoked',
      reason: 'threw',
      cause,
      thrownValue: cause,
    })
    expect(error).toBeInstanceOf(errors.KafkaJSNonRetriableError)
    expect(error.name).toBe('KafkaJSRebalanceListenerError')
    expect(error.cause).toBe(cause)
    expect(error.thrownValue).toBe(cause)
    expect(error.retriable).toBe(false)
  })

  it('is exported from the package entry as the same class', () => {
    expect(errors.KafkaJSRebalanceListenerError).toBeDefined()
    expect(packageEntry.KafkaJSRebalanceListenerError).toBe(errors.KafkaJSRebalanceListenerError)
  })
})

test('create-topic detail does not replace the protocol message', () => {
  const { KafkaJSCreateTopicError } = require('./errors')
  const source = require('./protocol/error').createErrorFromCode(36)
  const error = new KafkaJSCreateTopicError(source, 't', 'broker detail')
  expect(error.message).toBe(source.message)
  expect(error.errorMessage).toBe('broker detail')
  expect(new KafkaJSCreateTopicError(source, 't').errorMessage).toBeNull()
})

test('KafkaJSServerDoesNotSupportApiKey keeps cause', () => {
  const cause = createErrorFromCode(35)
  const error = new errors.KafkaJSServerDoesNotSupportApiKey(cause, {
    apiKey: 76,
    apiName: 'ShareGroupHeartbeat',
    cause,
  })

  expect(error.cause).toBe(cause)
  expect(error).toMatchObject({
    name: 'KafkaJSServerDoesNotSupportApiKey',
    type: 'UNSUPPORTED_VERSION',
    code: 35,
    apiKey: 76,
    apiName: 'ShareGroupHeartbeat',
    retriable: false,
    category: cause.category,
    message: cause.message,
  })
  expect(new errors.KafkaJSServerDoesNotSupportApiKey('refused', { apiKey: 1 }).cause).toBe(
    undefined
  )
})

describe('share capability errors', () => {
  test.each(['api-not-advertised', 'api-version-range', 'feature-disabled', 'refused-by-broker'])(
    'preserves the unsupported API contract for %s',
    (reason) => {
      const error = new errors.KafkaJSShareGroupsNotSupportedError(
        'ShareFetch client [2,2], broker [1,1]',
        { apiKey: 78, apiName: 'ShareFetch', reason, shareVersion: 0 }
      )

      expect(error).toBeInstanceOf(errors.KafkaJSServerDoesNotSupportApiKey)
      expect(error).toBeInstanceOf(errors.KafkaJSNonRetriableError)
      expect(error).toMatchObject({
        name: 'KafkaJSShareGroupsNotSupportedError',
        reason,
        apiKey: 78,
        apiName: 'ShareFetch',
        shareVersion: 0,
        retriable: false,
      })
      expect(error.message).toContain('client [2,2], broker [1,1]')
      expect(packageEntry.KafkaJSShareGroupsNotSupportedError).toBe(
        errors.KafkaJSShareGroupsNotSupportedError
      )
    }
  )

  test('KafkaJSShareGroupsNotSupportedError keeps cause, apiKey, apiName, reason and shareVersion', () => {
    const cause = createErrorFromCode(35)
    const error = new errors.KafkaJSShareGroupsNotSupportedError(cause, {
      apiKey: 78,
      apiName: 'ShareFetch',
      reason: 'refused-by-broker',
      shareVersion: 1,
      cause,
    })

    expect(error.cause).toBe(cause)
    expect(error).toBeInstanceOf(errors.KafkaJSServerDoesNotSupportApiKey)
    expect(error).toMatchObject({
      name: 'KafkaJSShareGroupsNotSupportedError',
      type: 'UNSUPPORTED_VERSION',
      code: 35,
      apiKey: 78,
      apiName: 'ShareFetch',
      reason: 'refused-by-broker',
      shareVersion: 1,
      retriable: false,
      category: cause.category,
    })
  })

  test('KafkaJSShareGroupsNotSupportedError keeps copies of the broker and client ranges', () => {
    const brokerRange = [1, 1]
    const clientRange = [2, 2]
    const error = new errors.KafkaJSShareGroupsNotSupportedError('unsupported', {
      apiKey: 78,
      apiName: 'ShareFetch',
      reason: 'api-version-range',
      brokerRange,
      clientRange,
    })

    expect(error.brokerRange).toEqual([1, 1])
    expect(error.clientRange).toEqual([2, 2])
    brokerRange[0] = 9
    clientRange[1] = 9
    expect(error.brokerRange).toEqual([1, 1])
    expect(error.clientRange).toEqual([2, 2])
  })

  test('KafkaJSShareGroupsNotSupportedError defaults both ranges to null when none are given', () => {
    const error = new errors.KafkaJSShareGroupsNotSupportedError('unsupported', {
      apiKey: 76,
      apiName: 'ShareGroupHeartbeat',
      reason: 'refused-by-broker',
    })

    expect(error.brokerRange).toBeNull()
    expect(error.clientRange).toBeNull()
  })

  test('retains null when no feature level was reported', () => {
    expect(
      new errors.KafkaJSShareGroupsNotSupportedError('unsupported', {
        apiKey: 76,
        apiName: 'ShareGroupHeartbeat',
        reason: 'api-not-advertised',
      }).shareVersion
    ).toBeNull()
  })
})

describe('compact share acknowledgement errors', () => {
  test.each([
    'unacknowledged',
    'session-lost',
    'membership-lost',
    'not-sent',
    'rejected-by-broker',
  ])('preserves exact compact failure metadata for %s', (reason) => {
    const cause = createErrorFromCode(121)
    const ranges = [{ firstOffset: '9007199254740993', lastOffset: '9223372036854775807' }]
    const error = new errors.KafkaJSShareAcknowledgementError('not confirmed', {
      reason,
      topic: '__proto__',
      partition: 1,
      ranges,
      cause,
    })
    expect(error).toBeInstanceOf(KafkaJSError)
    expect(error).not.toBeInstanceOf(KafkaJSProtocolError)
    expect(error).toMatchObject({
      name: 'KafkaJSShareAcknowledgementError',
      reason,
      retriable: false,
      topic: '__proto__',
      partition: 1,
      ranges,
    })
    expect(error.cause).toBe(cause)
    expect(error.category).toBe(cause.category)
    expect(Object.prototype.propertyIsEnumerable.call(error, 'category')).toBe(true)
    expect(error.ranges).not.toBe(ranges)
    expect(error.ranges[0]).not.toBe(ranges[0])
    expect(packageEntry.KafkaJSShareAcknowledgementError).toBe(
      errors.KafkaJSShareAcknowledgementError
    )
    expect(JSON.stringify(error).length).toBeLessThan(1000)
  })
  test('copies Error diagnostics and compact ranges without enumerating the interval', () => {
    const source = new Error('lost response')
    const ranges = [{ firstOffset: '0', lastOffset: '999999' }]
    const error = new errors.KafkaJSShareAcknowledgementError(source, {
      reason: 'session-lost',
      topic: 'topic',
      partition: 0,
      ranges,
    })
    ranges[0].firstOffset = '1'
    expect(error.message).toBe('lost response')
    expect(error.ranges).toEqual([{ firstOffset: '0', lastOffset: '999999' }])
    expect(error.retriable).toBe(false)
    expect(error.category).toBe('applicationRecoverable')
  })
})

describe('observational telemetry errors', () => {
  test('retains root class identity and a readonly observational reason', () => {
    const { KafkaJSTelemetryError, KafkaJSNonRetriableError } = require('./errors')
    const cause = new Error('local failure')
    const error = new KafkaJSTelemetryError('Client telemetry stopped', {
      reason: 'stopped',
      apiKey: 72,
      cause,
    })
    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.retriable).toBe(false)
    expect(error.category).toBe('applicationRecoverable')
    expect(error.reason).toBe('stopped')
    expect(error.apiKey).toBe(72)
    expect(error.cause).toBe(cause)
    expect(Object.getOwnPropertyDescriptor(error, 'reason').writable).toBe(false)
    expect(require('../index').KafkaJSTelemetryError).toBe(KafkaJSTelemetryError)
    expect(error).not.toHaveProperty('outcome')
    expect(error).not.toHaveProperty('abortable')
  })

  test.each([KafkaJSTransactionAbortableError, KafkaJSInvalidConfigurationError])(
    'does not inherit the category of %p from its message or cause',
    (ErrorClass) => {
      const source = new ErrorClass('local failure')
      const { KafkaJSTelemetryError } = errors
      const wrapped = [
        new KafkaJSTelemetryError(source, { reason: 'stopped' }),
        new KafkaJSTelemetryError('Client telemetry stopped', { reason: 'stopped', cause: source }),
      ]
      for (const error of wrapped) {
        expect(error.retriable).toBe(false)
        expect(error.category).toBe('applicationRecoverable')
        expect(Object.keys(error)).toContain('category')
        expect(JSON.parse(JSON.stringify(error)).category).toBe('applicationRecoverable')
      }
      expect(wrapped[1].cause).toBe(source)
    }
  )

  test('the apiKey is optional and a missing options object is refused', () => {
    const { KafkaJSTelemetryError } = require('./errors')
    const error = new KafkaJSTelemetryError('Client telemetry closed', { reason: 'closed' })
    expect(error).not.toHaveProperty('apiKey')
    expect(error.name).toBe('KafkaJSTelemetryError')
    expect(() => new KafkaJSTelemetryError('x')).toThrow(TypeError)
  })
})

test('KafkaJSUnknownOutcomeError carries outcome, requests and cause and is not retriable', () => {
  const { KafkaJSUnknownOutcomeError, KafkaJSConnectionError } = require('./errors')
  const cause = new KafkaJSConnectionError('Connection closed')
  const requests = [
    { api: 'DeleteRecords', apiVersion: 2, nodeId: 1, items: [{ topic: 't', partition: 0 }] },
  ]
  const error = new KafkaJSUnknownOutcomeError('lost', { requests, cause })

  expect(error).toBeInstanceOf(errors.KafkaJSNonRetriableError)
  expect(error).toMatchObject({
    name: 'KafkaJSUnknownOutcomeError',
    message: 'lost',
    outcome: 'unknown',
    retriable: false,
    category: 'applicationRecoverable',
  })
  expect(error.requests).toBe(requests)
  expect(error.cause).toBe(cause)
  expect(new KafkaJSUnknownOutcomeError('lost').requests).toEqual([])
  expect(packageEntry.KafkaJSUnknownOutcomeError).toBe(KafkaJSUnknownOutcomeError)
})

test('an error built from an object whose message is not a string reads that message as text', () => {
  expect(new KafkaJSError({ message: 42 }).message).toBe('42')
})

test('an error built from an object whose message cannot be read still gets a fixed message', () => {
  const unreadable = {
    get message() {
      throw new Error('getter refused')
    },
  }
  expect(new KafkaJSError(unreadable).message).toBe('<unreadable thrown value>')
})

describe('coordinator lookup outcomes', () => {
  const {
    LOOKUP_OUTCOMES,
    markLookupOutcome,
    lookupOutcomeOf,
    spentLookup,
    nonRetriableOver,
    KafkaJSGroupCoordinatorNotFound,
  } = errors
  const spentOn = (cause) =>
    new KafkaJSNumberOfRetriesExceeded(cause, { retryCount: 2, retryTime: 1 })

  test('an outcome is kept by identity: a wrapper that copies the code of a marked lookup does not carry it', () => {
    const exhausted = markLookupOutcome(
      spentOn(createErrorFromCode(15)),
      LOOKUP_OUTCOMES.UNAVAILABLE
    )
    const copy = new KafkaJSError(exhausted)

    expect(exhausted.code).toBe(15)
    expect(copy.code).toBe(15)
    expect(lookupOutcomeOf(exhausted)).toBe('unavailable')
    expect(lookupOutcomeOf(copy)).toBeNull()
    expect(lookupOutcomeOf(new KafkaJSError('wrapped', { cause: exhausted }))).toBe('unavailable')
  })

  test('isStaleCoordinator is false for a lookup that ended, whatever code it copied, and true for an answer', () => {
    const answer = createErrorFromCode(15)
    const exhausted = markLookupOutcome(spentOn(answer), LOOKUP_OUTCOMES.UNAVAILABLE)
    const timedOut = markLookupOutcome(
      new KafkaJSDeliveryTimeout('Gave up', { cause: createErrorFromCode(16) }),
      LOOKUP_OUTCOMES.DEADLINE
    )

    expect(isStaleCoordinator(answer)).toBe(true)
    expect(isStaleCoordinator(exhausted)).toBe(false)
    expect(isStaleCoordinator(timedOut)).toBe(false)
  })

  test('spentLookup marks a spent budget unavailable and a deadline as such, and leaves everything else as it is', () => {
    const exhausted = spentOn(createErrorFromCode(15))
    const timedOut = new KafkaJSDeliveryTimeout('Gave up', { cause: createErrorFromCode(15) })
    const refused = markLookupOutcome(
      new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator'),
      LOOKUP_OUTCOMES.REFUSED
    )
    const closed = new KafkaJSConnectionError('The cluster disconnected')

    expect(lookupOutcomeOf(spentLookup(exhausted))).toBe('unavailable')
    expect(lookupOutcomeOf(spentLookup(timedOut))).toBe('deadline')
    expect(lookupOutcomeOf(spentLookup(refused))).toBe('refused')
    expect(spentLookup(closed)).toBe(closed)
    expect(lookupOutcomeOf(closed)).toBeNull()
  })

  test('nonRetriableOver keeps the outcome of what it flattens, and the retrier passes it on', async () => {
    const exhausted = markLookupOutcome(
      spentOn(createErrorFromCode(15)),
      LOOKUP_OUTCOMES.UNAVAILABLE
    )
    const plain = spentOn(createErrorFromCode(15))

    const flattened = nonRetriableOver(exhausted)
    expect(flattened).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(flattened.cause).toBe(exhausted.cause)
    expect(lookupOutcomeOf(flattened)).toBe('unavailable')
    expect(lookupOutcomeOf(nonRetriableOver(plain))).toBeNull()

    const retried = await createRetry({ retries: 3, initialRetryTime: 1, maxRetryTime: 1 })(
      async () => {
        throw exhausted
      }
    ).catch((e) => e)
    expect(retried).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(lookupOutcomeOf(retried)).toBe('unavailable')
    expect(isStaleCoordinator(retried)).toBe(false)
  })

  test('nonRetriableOver keeps a rejected value that is no Error whole as its cause, and follows the cause of an Error', () => {
    const inner = new Error('inner')
    const values = [
      Object.assign(Object.create(null), { retriable: false, cause: 'inner' }),
      { retriable: false, cause: inner },
      'refused',
      null,
    ]
    for (const value of values) {
      const flattened = nonRetriableOver(value)
      expect(flattened).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(flattened.cause).toBe(value)
    }
    expect(nonRetriableOver(new KafkaJSError('outer', { cause: inner })).cause).toBe(inner)
  })

  test('isRetriableSetupFailure takes a raw refused connection and never a lookup that ended, whatever code it copied', () => {
    const { isRetriableSetupFailure } = require('./network/connectionFailure')
    const raw = { code: 'ECONNREFUSED' }
    const refusedConnection = () =>
      new KafkaJSConnectionError('Connection error: connect ECONNREFUSED', {
        code: 'ECONNREFUSED',
      })
    const exhausted = markLookupOutcome(spentOn(refusedConnection()), LOOKUP_OUTCOMES.UNAVAILABLE)
    const timedOut = markLookupOutcome(
      new KafkaJSDeliveryTimeout('Gave up', { cause: refusedConnection() }),
      LOOKUP_OUTCOMES.DEADLINE
    )

    expect(isRetriableSetupFailure(raw)).toBe(true)
    expect(isRetriableSetupFailure(refusedConnection())).toBe(true)
    expect(exhausted.code).toBe('ECONNREFUSED')
    expect(timedOut.code).toBe('ECONNREFUSED')
    expect(isRetriableSetupFailure(exhausted)).toBe(false)
    expect(isRetriableSetupFailure(timedOut)).toBe(false)
    expect(isRetriableSetupFailure(nonRetriableOver(exhausted))).toBe(false)
    expect(isRetriableSetupFailure({ code: 'ECONNREFUSED', retriable: false })).toBe(false)
  })

  test('reading an outcome runs no accessor or proxy trap, ends on a throwing or cyclic chain and reads at most 32 links', () => {
    const getter = jest.fn(() => {
      throw new Error('cause getter refused')
    })
    const accessor = Object.defineProperty(new KafkaJSError('accessor'), 'cause', {
      get: getter,
      configurable: true,
    })
    const throwingSecond = new KafkaJSNonRetriableError('outer', { cause: accessor })
    const first = new KafkaJSError('first')
    const second = new KafkaJSError('second', { cause: first })
    first.cause = second
    const trap = jest.fn()
    const proxy = new Proxy(new KafkaJSError('proxy'), {
      getOwnPropertyDescriptor: trap,
      get: trap,
    })
    const hidden = markLookupOutcome(spentOn(createErrorFromCode(15)), LOOKUP_OUTCOMES.UNAVAILABLE)
    let deep = hidden
    for (let depth = 0; depth < 40; depth++) deep = new KafkaJSError('wrap', { cause: deep })

    for (const error of [accessor, throwingSecond, first, proxy, deep]) {
      expect(lookupOutcomeOf(error)).toBeNull()
    }
    expect(getter).not.toHaveBeenCalled()
    expect(trap).not.toHaveBeenCalled()
    expect(lookupOutcomeOf(new KafkaJSError('near', { cause: hidden }))).toBe('unavailable')
  })

  test.each([
    ['plain', (options) => createRetry(options)],
    ['fenced', (options) => createRetry({ ...options, fence: { register: () => () => {} } })],
  ])(
    'the %s retrier settles on a non-retriable error whose second cause cannot be read',
    async (_kind, retrier) => {
      const unreadable = Object.defineProperty(new KafkaJSError('second'), 'cause', {
        get() {
          throw new Error('cause getter refused')
        },
        configurable: true,
      })
      const failure = new KafkaJSNonRetriableError('first', { cause: unreadable })
      const pending = retrier({ retries: 2, initialRetryTime: 1, maxRetryTime: 1 })(async () => {
        throw failure
      })

      const outcome = await Promise.race([
        pending.then(
          () => 'resolved',
          (error) => error
        ),
        new Promise((resolve) => setTimeout(resolve, 200, 'pending')),
      ])

      expect(outcome).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(outcome.cause).toBe(unreadable)
      expect(lookupOutcomeOf(outcome)).toBeNull()
    }
  )

  test('the outcome helpers stay off the public entry point', () => {
    for (const name of [
      'LOOKUP_OUTCOMES',
      'markLookupOutcome',
      'endedLookupOf',
      'lookupOutcomeOf',
      'spentLookup',
      'spentBudgetOf',
      'nonRetriableOver',
    ]) {
      expect(packageEntry).not.toHaveProperty(name)
    }
  })
})
