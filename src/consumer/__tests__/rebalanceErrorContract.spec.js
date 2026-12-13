const {
  rebalanceAction,
  rebalanceReason,
  resolveRebalanceAction,
  pollIntervalExceededError,
  stampOffsetCommit,
  stampHeartbeat,
  stampHeartbeatFatal,
  isHeartbeatFatal,
  isConsumerProtocolFatal,
  isDeletedGroupCommit,
  stampGeneration,
  sentGeneration,
  stampOwnership,
  sentOwnership,
  stampMembership,
  sentMembership,
  isStaleMembershipVerdict,
  obsoleteOwnership,
  learnOwnershipLoss,
  isOffsetCommitError,
  ownCoordinatorOutage,
  hasObsoleteAttributedOwnership,
  isObsoleteLoopError,
  handlerRebalanceDisposition,
  REBALANCE_PATHS,
} = require('../rebalanceErrorContract')
const Runner = require('../runner')
const RebalanceCoordinator = require('../rebalanceCoordinator')
const Outage = require('../outage')
const GroupOwnership = require('../groupOwnership')
const {
  KafkaJSError,
  KafkaJSCommitFailedError,
  KafkaJSNonRetriableError,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSDeliveryTimeout,
} = require('../../errors')
const {
  isRebalancing,
  isLostMember,
  isRevoked,
  isFencedInstance,
  isUnknownMemberId,
  isStaleCoordinator,
  isPollIntervalExceeded,
  KafkaJSGroupCoordinatorNotFound,
  LOOKUP_OUTCOMES,
  markLookupOutcome,
} = require('../../errors')
const { createErrorFromCode, errorCodes } = require('../../protocol/error')

describe('Consumer > rebalance error contract and a coordinator lookup that ended', () => {
  const refusedLookup = () =>
    markLookupOutcome(
      new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
        cause: createErrorFromCode(30),
      }),
      LOOKUP_OUTCOMES.REFUSED
    )
  const spentLookup = () =>
    markLookupOutcome(
      new KafkaJSNumberOfRetriesExceeded(createErrorFromCode(16), { retryCount: 2, retryTime: 1 }),
      LOOKUP_OUTCOMES.UNAVAILABLE
    )

  test('a FindCoordinator GROUP_AUTHORIZATION_FAILED behind a refused lookup is no group answer: nothing is attributed and nothing is fatal', () => {
    const error = refusedLookup()
    const wrapped = new KafkaJSNonRetriableError(error, { cause: error })

    for (const path of Object.values(REBALANCE_PATHS)) {
      expect(resolveRebalanceAction(error, path, { kind: 'consumer' })).toBeNull()
      expect(resolveRebalanceAction(wrapped, path, { kind: 'consumer' })).toBeNull()
    }
    expect(isConsumerProtocolFatal(error)).toBe(false)
    expect(isConsumerProtocolFatal(wrapped)).toBe(false)
    expect(isConsumerProtocolFatal(createErrorFromCode(30))).toBe(true)
  })

  test('a lookup that spent its retries on NOT_COORDINATOR answers is no rebalance, whatever type it copied', () => {
    const error = spentLookup()

    expect(error.type).toBe('NOT_COORDINATOR_FOR_GROUP')
    expect(rebalanceReason(error, { kind: 'classic' })).toBeNull()
    expect(resolveRebalanceAction(error, REBALANCE_PATHS.HEARTBEAT)).toBeNull()
  })
})

const PATHS = Object.values(REBALANCE_PATHS)

describe('Consumer > rebalance error contract', () => {
  describe('path x predicate', () => {
    const ROWS = [
      [22, 'lost', false, false],
      [25, 'lost', false, true],
      [82, 'lost', true, false],
      [27, 'revoked', false, false],
      [14, null, false, false],
      [16, 'retry-coordinator', false, false],
      [15, 'retry-coordinator', false, false],
    ]

    test.each(ROWS)(
      'code %i is %s (fatal=%p, clearsMemberId=%p) on every path',
      (code, action, fatal, clearsMemberId) => {
        for (const path of PATHS) {
          expect(rebalanceAction(createErrorFromCode(code), path)).toEqual({
            action,
            fatal,
            clearsMemberId,
          })
        }
      }
    )

    it('classifies the internal poll-interval error as lost, clearing the member id', () => {
      const error = pollIntervalExceededError({ elapsedMs: 9000, maxPollInterval: 8000 })

      for (const path of PATHS) {
        expect(rebalanceAction(error, path)).toEqual({
          action: 'lost',
          fatal: false,
          clearsMemberId: true,
        })
      }
    })

    it('returns no action for an error that is not rebalance-shaped', () => {
      expect(rebalanceAction(createErrorFromCode(87), REBALANCE_PATHS.FETCH)).toEqual({
        action: null,
        fatal: false,
        clearsMemberId: false,
      })
      expect(rebalanceAction({}, REBALANCE_PATHS.HEARTBEAT).action).toBeNull()
    })

    it('throws for an unknown path, so a typo is not silently classified', () => {
      expect(() => rebalanceAction(createErrorFromCode(27), 'produce')).toThrow('produce')
    })

    it('never sees MEMBER_ID_REQUIRED, which the broker retries itself', () => {
      // Recorded as a control rather than a behaviour: Broker#joinGroup retries with the member id
      // the error carried, so code 79 does not reach this contract.
      expect(rebalanceAction(createErrorFromCode(79), REBALANCE_PATHS.MEMBERSHIP).action).toBeNull()
    })
  })

  // Apache Kafka's OffsetMetadataManager.validateOffsetCommit answers GROUP_ID_NOT_FOUND
  // (69) at OffsetCommit v9+ where v8 answered ILLEGAL_GENERATION (22). A member must not tell
  // those two apart, and nothing else about 69 may change.
  describe('a vanished group answering an OffsetCommit', () => {
    const committed = (code) => stampOffsetCommit(createErrorFromCode(code))

    it.each([['classic'], ['consumer']])(
      'takes the ILLEGAL_GENERATION verdict under %s',
      (kind) => {
        const asIllegalGeneration = rebalanceAction(
          createErrorFromCode(22),
          REBALANCE_PATHS.FETCH,
          {
            kind,
          }
        )

        for (const path of PATHS) {
          expect(rebalanceAction(committed(69), path, { kind })).toEqual(asIllegalGeneration)
        }

        expect(rebalanceReason(committed(69), { kind })).toEqual(
          rebalanceReason(createErrorFromCode(22), { kind })
        )
      }
    )

    it('keeps the member id, which a vanished group does not invalidate', () => {
      expect(rebalanceAction(committed(69), REBALANCE_PATHS.OFFSET_COMMIT)).toEqual({
        action: 'lost',
        fatal: false,
        clearsMemberId: false,
      })
    })

    it('leaves an unstamped 69 alone, on every path and under both protocols', () => {
      for (const kind of ['classic', 'consumer']) {
        for (const path of PATHS) {
          expect(rebalanceAction(createErrorFromCode(69), path, { kind }).action).toBeNull()
        }

        expect(rebalanceReason(createErrorFromCode(69), { kind })).toBeNull()
      }

      expect(isDeletedGroupCommit(createErrorFromCode(69))).toBe(false)
    })

    it('leaves every other stamped code alone', () => {
      expect(isDeletedGroupCommit(committed(22))).toBe(false)
      expect(rebalanceAction(committed(27), REBALANCE_PATHS.FETCH)).toEqual(
        rebalanceAction(createErrorFromCode(27), REBALANCE_PATHS.FETCH)
      )
    })

    it('does not make 69 retriable, so admin reads still fail at once', () => {
      // `admin.fetchOffsets` and the describe router both read this flag; the stamp is a
      // classification input for the consumer, not a change to the error table.
      expect(createErrorFromCode(69).retriable).toBe(false)
      expect(committed(69).retriable).toBe(false)
    })
  })

  describe('truth-table equality with the shipped predicates', () => {
    const SHAPES = [
      ...errorCodes.map(({ code }) => createErrorFromCode(code)),
      { type: 'REBALANCE_IN_PROGRESS' },
      { type: 'NOT_COORDINATOR_FOR_GROUP' },
      { type: 'ILLEGAL_GENERATION' },
      {},
    ]

    it('derives every action from the predicates rather than a second code list', () => {
      for (const error of SHAPES) {
        const { action, fatal, clearsMemberId } = rebalanceAction(error, REBALANCE_PATHS.MEMBERSHIP)

        const expected = isPollIntervalExceeded(error)
          ? 'lost'
          : isLostMember(error)
            ? 'lost'
            : isStaleCoordinator(error)
              ? 'retry-coordinator'
              : isRevoked(error) && error.code !== 14
                ? 'revoked'
                : null

        expect(action).toEqual(expected)
        expect(fatal).toEqual(isFencedInstance(error))
        expect(clearsMemberId).toEqual(
          isPollIntervalExceeded(error) || (isLostMember(error) && isUnknownMemberId(error))
        )
      }
    })

    it('keeps isRebalancing matching on the type string for three of its four cases', () => {
      expect(isRebalancing({ type: 'REBALANCE_IN_PROGRESS' })).toBe(true)
      expect(isRebalancing({ type: 'NOT_COORDINATOR_FOR_GROUP' })).toBe(true)
      expect(isRebalancing({ type: 'ILLEGAL_GENERATION' })).toBe(true)
      expect(isRebalancing({})).toBe(false)
    })
  })

  describe('rebalanceReason is total', () => {
    const REASONS = [
      [createErrorFromCode(22), 'lost'],
      [createErrorFromCode(25), 'lost'],
      [createErrorFromCode(82), 'lost'],
      [createErrorFromCode(27), 'rebalance-in-progress'],
      [{ type: 'REBALANCE_IN_PROGRESS' }, 'rebalance-in-progress'],
      [createErrorFromCode(14), 'coordinator-changed'],
      [createErrorFromCode(16), 'coordinator-changed'],
      [{ type: 'NOT_COORDINATOR_FOR_GROUP' }, 'coordinator-changed'],
    ]

    test.each(REASONS)('%p reads %s', (error, reason) => {
      expect(rebalanceReason(error)).toEqual(reason)
    })

    it('reads the internal poll error as poll-interval-exceeded', () => {
      expect(
        rebalanceReason(pollIntervalExceededError({ elapsedMs: 1, maxPollInterval: 1 }))
      ).toEqual('poll-interval-exceeded')
    })

    it('reads a type-only ILLEGAL_GENERATION as coordinator-changed, as the shipped code does', () => {
      // Kept, not fixed: isLostMember is code-only, so this shape has always taken the revoked
      // branch. Changing it here would change behaviour no decision asked to change.
      expect(rebalanceReason({ type: 'ILLEGAL_GENERATION' })).toEqual('coordinator-changed')
      expect(isLostMember({ type: 'ILLEGAL_GENERATION' })).toBe(false)
    })

    it('returns null for an error that is not a rebalance at all', () => {
      expect(rebalanceReason(createErrorFromCode(87))).toBeNull()
    })

    it('reads code 15 as coordinator-changed, while its ACTION stays retry-coordinator', () => {
      // `isStaleCoordinator` matches 15 and 16; `isRebalancing` matches only 16 of the two. The
      // reason map is deliberately wider than the action map: a 15 that reaches a round (through
      // the membership path) still reports why it rejoined, while a 15 on the heartbeat path
      // raises no verdict at all, so `rebalanceReason` is never consulted for it.
      expect(rebalanceReason(createErrorFromCode(15))).toEqual('coordinator-changed')
      expect(rebalanceAction(createErrorFromCode(15), REBALANCE_PATHS.HEARTBEAT).action).toEqual(
        'retry-coordinator'
      )
    })
  })

  describe('the internal poll-interval error', () => {
    it('is retriable false, carries its numbers, and is not exported from the package', () => {
      const error = pollIntervalExceededError({ elapsedMs: 9000, maxPollInterval: 8000 })

      expect(error.type).toEqual('POLL_INTERVAL_EXCEEDED')
      expect(error.retriable).toBe(false)
      expect(error.elapsedMs).toEqual(9000)
      expect(error.maxPollInterval).toEqual(8000)
      expect(isPollIntervalExceeded(error)).toBe(true)
      expect(isPollIntervalExceeded(createErrorFromCode(27))).toBe(false)

      const publicApi = require('../../../index')
      expect(Object.keys(publicApi)).not.toContain('KafkaJSPollIntervalExceeded')
      // And the predicate itself stays internal, like the six beside it.
      expect(Object.keys(publicApi)).not.toContain('isPollIntervalExceeded')
    })
  })

  describe('the membership protocol changes three rows and one reason', () => {
    const CONSUMER = { kind: 'consumer' }

    const ROWS = [
      [
        14,
        { action: null, fatal: false, clearsMemberId: false },
        { action: null, fatal: false, clearsMemberId: false },
      ],
      [
        15,
        { action: 'retry-coordinator', fatal: false, clearsMemberId: false },
        { action: 'retry-coordinator', fatal: false, clearsMemberId: false },
      ],
      [
        16,
        { action: 'retry-coordinator', fatal: false, clearsMemberId: false },
        { action: 'retry-coordinator', fatal: false, clearsMemberId: false },
      ],
      [
        25,
        { action: 'lost', fatal: false, clearsMemberId: true },
        { action: 'lost', fatal: false, clearsMemberId: false },
      ],
      [
        110,
        { action: 'lost', fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: false, clearsMemberId: false },
      ],
      [
        82,
        { action: 'lost', fatal: true, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        81,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        111,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        112,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        128,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        42,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        30,
        { action: null, fatal: false, clearsMemberId: false },
        { action: 'lost', fatal: true, clearsMemberId: false },
      ],
      [
        113,
        { action: null, fatal: false, clearsMemberId: false },
        { action: null, fatal: false, clearsMemberId: false },
      ],
    ]

    test.each(ROWS)(
      'code %i classifies as %p classically and %p under the consumer protocol',
      (code, classic, consumer) => {
        for (const path of PATHS) {
          expect(rebalanceAction(createErrorFromCode(code), path)).toEqual(classic)
          expect(rebalanceAction(createErrorFromCode(code), path, { kind: 'classic' })).toEqual(
            classic
          )
          expect(rebalanceAction(createErrorFromCode(code), path, CONSUMER)).toEqual(consumer)
        }
      }
    )

    it('never asks the consumer protocol to clear a member id', () => {
      // The member id is generated once per membership and survives every fencing, so no row may
      // answer `true` here - 25, which does clear it classically, included.
      for (const [code] of ROWS) {
        for (const path of PATHS) {
          expect(rebalanceAction(createErrorFromCode(code), path, CONSUMER).clearsMemberId).toBe(
            false
          )
        }
      }
    })

    const REASONS = [
      [25, 'lost', 'fenced'],
      [110, 'lost', 'fenced'],
      [82, 'lost', 'lost'],
      [22, 'lost', 'lost'],
      [112, null, 'lost'],
      [27, 'rebalance-in-progress', 'rebalance-in-progress'],
      [16, 'coordinator-changed', 'coordinator-changed'],
    ]

    test.each(REASONS)(
      'code %i reads %p classically and %p under the consumer protocol',
      (code, classic, consumer) => {
        expect(rebalanceReason(createErrorFromCode(code))).toEqual(classic)
        expect(rebalanceReason(createErrorFromCode(code), { kind: 'classic' })).toEqual(classic)
        expect(rebalanceReason(createErrorFromCode(code), { kind: 'consumer' })).toEqual(consumer)
      }
    )

    it('never derives assignment-changed from an error; the caller supplies it', () => {
      const { errorCodes } = require('../../protocol/error')

      for (const { code } of errorCodes) {
        expect(rebalanceReason(createErrorFromCode(code), { kind: 'consumer' })).not.toEqual(
          'assignment-changed'
        )
      }
    })

    it('keeps the reason map total under the consumer protocol', () => {
      for (const { code } of require('../../protocol/error').errorCodes) {
        const error = createErrorFromCode(code)
        const { action } = rebalanceAction(error, REBALANCE_PATHS.HEARTBEAT, { kind: 'consumer' })

        if (action === 'lost' || action === 'revoked') {
          expect(rebalanceReason(error, { kind: 'consumer' })).not.toBeNull()
        }
      }
    })
  })

  describe('the consumer-protocol fatal set', () => {
    const { isFatalMembership } = require('../../errors')

    test.each([[81], [111], [112], [128], [82], [42], [30]])(
      'code %i is fatal to the membership',
      (code) => {
        expect(isConsumerProtocolFatal(createErrorFromCode(code))).toBe(true)
      }
    )

    test.each([[14], [15], [16], [25], [110], [113], [27], [22]])('code %i is not', (code) => {
      expect(isConsumerProtocolFatal(createErrorFromCode(code))).toBe(false)
    })

    it('keeps 30 and 42 out of the exported predicate, so the classic path is untouched', () => {
      expect(isFatalMembership(createErrorFromCode(30))).toBe(false)
      expect(isFatalMembership(createErrorFromCode(42))).toBe(false)
      expect(isFatalMembership(createErrorFromCode(35))).toBe(false)
    })
  })

  describe('the internal errors the membership and the join paths carry', () => {
    const {
      assignmentChangedError,
      consumerStoppingError,
      joinDeadlineError,
      unsupportedConsumerProtocolError,
    } = require('../rebalanceErrorContract')
    const { isFatalMembership } = require('../../errors')

    it('are shaped so the verdict path does what each one needs', () => {
      expect(assignmentChangedError()).toMatchObject({
        type: 'ASSIGNMENT_CHANGED',
        retriable: false,
      })
      expect(consumerStoppingError()).toMatchObject({ type: 'CONSUMER_STOPPING', retriable: false })
      expect(joinDeadlineError({ rebalanceTimeoutMs: 1000 })).toMatchObject({
        type: 'JOIN_DEADLINE_EXCEEDED',
        retriable: true,
      })
      expect(joinDeadlineError({ rebalanceTimeoutMs: 1000 }).message).toContain('1000')
    })

    it('classify as nothing, so none of them can raise a rebalance on its own', () => {
      for (const error of [
        assignmentChangedError(),
        consumerStoppingError(),
        joinDeadlineError({ rebalanceTimeoutMs: 1 }),
      ]) {
        expect(
          rebalanceAction(error, REBALANCE_PATHS.HEARTBEAT, { kind: 'consumer' }).action
        ).toBeNull()
        expect(rebalanceReason(error, { kind: 'consumer' })).toBeNull()
      }
    })

    it('makes the unsupported-protocol error fatal, and says what to set instead', () => {
      const error = unsupportedConsumerProtocolError(createErrorFromCode(35))

      expect(error.message).toEqual(
        "The cluster does not support the new CONSUMER group protocol. Set groupProtocol: 'classic' on the consumer until the cluster is upgraded."
      )
      expect(isFatalMembership(error)).toBe(true)
      expect(error.retriable).toBe(false)
      expect(rebalanceAction(error, REBALANCE_PATHS.HEARTBEAT, { kind: 'consumer' })).toEqual({
        action: 'lost',
        fatal: true,
        clearsMemberId: false,
      })
    })

    it('is not a public export, and neither is the new predicate', () => {
      const publicApi = require('../../../index')

      expect(Object.keys(publicApi)).not.toContain('isFatalMembership')
      expect(Object.keys(publicApi)).not.toContain('CONSUMER_PROTOCOL_UNSUPPORTED')
    })
  })

  describe('stamps on an error a retrier wrapped', () => {
    const stamped = () => {
      const error = createErrorFromCode(22)
      stampGeneration(error, 7)
      stampOwnership(error, 3)
      stampMembership(error, 2)
      return error
    }

    test.each([
      ['non-retriable', (e) => new KafkaJSNonRetriableError(e, { cause: e })],
      ['retries exceeded', (e) => new KafkaJSNumberOfRetriesExceeded(e, { cause: e })],
      [
        'wrapped twice',
        (e) => {
          const inner = new KafkaJSNonRetriableError(e, { cause: e })
          return new KafkaJSNonRetriableError(inner, { cause: inner })
        },
      ],
    ])('a %s wrapper reads the stamps of the error it wraps', (_, wrap) => {
      const wrapper = wrap(stamped())

      expect(sentGeneration(wrapper)).toBe(7)
      expect(sentOwnership(wrapper)).toBe(3)
      expect(sentMembership(wrapper)).toBe(2)
    })

    it('an unstamped error and its causes read as unstamped', () => {
      const wrapper = new KafkaJSNonRetriableError(new Error('x'), { cause: new Error('y') })

      expect(sentGeneration(wrapper)).toBeUndefined()
      expect(sentOwnership(wrapper)).toBeUndefined()
      expect(sentMembership(undefined)).toBeUndefined()
      expect(sentGeneration('text')).toBeUndefined()
    })

    it('a wrapper of an old generation is stale, as the error it wraps is', () => {
      const error = stamped()
      const wrapper = new KafkaJSNonRetriableError(error, { cause: error })

      expect(isStaleMembershipVerdict({ kind: 'lost', error: wrapper }, 'classic', 8)).toBe(true)
      expect(isStaleMembershipVerdict({ kind: 'lost', error: wrapper }, 'classic', 7)).toBe(false)
    })

    it('a wrapper from a replaced membership is obsolete', () => {
      const ownership = new GroupOwnership()
      const error = stampOwnership(createErrorFromCode(22), ownership.token())
      const wrapper = new KafkaJSNonRetriableError(error, { cause: error })
      ownership.renew()

      expect(obsoleteOwnership(ownership, wrapper)).toBe(true)
    })

    it('stops following a cause chain that never ends', () => {
      const loop = new Error('loop')
      loop.cause = loop

      expect(sentGeneration(loop)).toBeUndefined()
    })
  })

  describe('the commit origin through wrappers', () => {
    const committed = (code) => stampOffsetCommit(createErrorFromCode(code))
    const wrapped = (raw) => new KafkaJSNonRetriableError(raw, { cause: raw })

    it.each([['classic'], ['consumer']])('keeps a wrapped code 69 a loss under %s', (kind) => {
      const raw = committed(69)

      expect(rebalanceAction(wrapped(raw), REBALANCE_PATHS.FETCH, { kind }).action).toBe('lost')
    })

    /**
     * Classifies a wrapped commit answer a handler rethrew, for a consumer holding `ownership`.
     * @returns {string|undefined} the request class the runner gives the wrapper
     */
    const handlerClass = (code, stampedBy, ownership) => {
      const raw = stampOffsetCommit(createErrorFromCode(code), stampedBy)
      const wrapper = wrapped(raw)
      const requestClasses = new WeakMap([
        [raw, 'handler'],
        [wrapper, 'handler'],
      ])
      return Runner.prototype.requestClassOf.call(
        { requestClasses, consumerGroup: { ownership } },
        wrapper
      )
    }

    it.each([[14], [16]])('keeps a wrapped handler code %i on the commit outage path', (code) => {
      const ownership = new GroupOwnership()

      expect(handlerClass(code, ownership, ownership)).toBe('commit')
    })

    it.each([[14], [16]])(
      'keeps a wrapped handler code %i of another consumer’s commit a handler failure',
      (code) => {
        expect(handlerClass(code, new GroupOwnership(), new GroupOwnership())).toBeUndefined()
        expect(handlerClass(code, undefined, new GroupOwnership())).toBeUndefined()
      }
    )

    it('keeps the origin through a delivery timeout', () => {
      const raw = committed(69)

      expect(isOffsetCommitError(new KafkaJSDeliveryTimeout(raw, { cause: raw }))).toBe(true)
    })

    it('does not invent an origin for an unstamped wrapper (control)', () => {
      const raw = createErrorFromCode(69)

      expect(isOffsetCommitError(wrapped(raw))).toBe(false)
      expect(rebalanceAction(wrapped(raw), REBALANCE_PATHS.FETCH).action).toBeNull()
    })

    it('rejects a foreign code 16 whose cause is an own non-outage commit error', () => {
      const ownership = new GroupOwnership()
      const savedDenial = stampOffsetCommit(createErrorFromCode(29), ownership)
      const mixed = new KafkaJSError(createErrorFromCode(16), { cause: savedDenial })
      const requestClasses = new WeakMap([[mixed, 'handler']])

      expect(ownCoordinatorOutage(mixed, ownership)).toBeNull()
      expect(
        Runner.prototype.requestClassOf.call(
          { requestClasses, consumerGroup: { ownership } },
          mixed
        )
      ).toBeUndefined()
    })

    it('keeps an own commit outage wrapped once and twice by plain Errors, returning the matched request error', () => {
      const ownership = new GroupOwnership()
      const raw = stampOffsetCommit(createErrorFromCode(16), ownership)
      const once = new Error('layer 1', { cause: raw })
      const twice = new Error('layer 2', { cause: once })
      const requestClasses = new WeakMap([
        [once, 'handler'],
        [twice, 'handler'],
      ])

      expect(ownCoordinatorOutage(once, ownership)).toEqual({ requestClass: 'commit', error: raw })
      expect(ownCoordinatorOutage(twice, ownership)).toEqual({ requestClass: 'commit', error: raw })
      expect(
        Runner.prototype.requestClassOf.call({ requestClasses, consumerGroup: { ownership } }, once)
      ).toBe('commit')
      expect(
        Runner.prototype.requestClassOf.call(
          { requestClasses, consumerGroup: { ownership } },
          twice
        )
      ).toBe('commit')
    })

    it('preserves an independent outer status over an own outage cause and treats AggregateError without cause as independent', () => {
      const ownership = new GroupOwnership()
      const ownOutage = stampOffsetCommit(createErrorFromCode(16), ownership)
      const independentOuter = new KafkaJSError(createErrorFromCode(29), { cause: ownOutage })
      const aggregate = new AggregateError([createErrorFromCode(16), ownOutage], 'both failed')

      expect(ownCoordinatorOutage(independentOuter, ownership)).toBeNull()
      expect(ownCoordinatorOutage(aggregate, ownership)).toBeNull()
    })

    it('marks obsolete membership answers and commit refusals moot while preserving independent commit errors', () => {
      const ownership = new GroupOwnership()
      const oldToken = ownership.token()
      const denial = stampOwnership(stampOffsetCommit(createErrorFromCode(29), ownership), oldToken)
      const refusal = stampOwnership(
        new KafkaJSCommitFailedError('membership lost', { reason: 'lost' }),
        oldToken
      )
      const staleGen = stampOwnership(
        stampOffsetCommit(createErrorFromCode(22), ownership),
        oldToken
      )
      ownership.renew()
      const group = { ownership, kind: 'classic', generationId: 2 }

      expect(isObsoleteLoopError(denial, group)).toBe(false)
      expect(isObsoleteLoopError(refusal, group)).toBe(true)
      expect(isObsoleteLoopError(staleGen, group)).toBe(true)
    })

    it('breaks outage attribution when an intervening layer carries a conflicting status code even if outer and innermost codes match', () => {
      const ownership = new GroupOwnership()
      const own16 = stampOffsetCommit(createErrorFromCode(16), ownership)
      const middle29 = new KafkaJSError(createErrorFromCode(29), { cause: own16 })
      const outer16 = new KafkaJSError(createErrorFromCode(16), { cause: middle29 })
      const ownHeartbeat16 = stampHeartbeat(createErrorFromCode(16), ownership)
      const wrappedHeartbeat = new Error('heartbeat wrapper', { cause: ownHeartbeat16 })

      expect(ownCoordinatorOutage(outer16, ownership)).toBeNull()
      expect(ownCoordinatorOutage(wrappedHeartbeat, ownership)).toEqual({
        requestClass: 'heartbeat',
        error: ownHeartbeat16,
      })
    })

    it('breaks membership and stale-answer attribution across conflicting coded layers while keeping transparent and status-preserving wrappers', () => {
      const ownership = new GroupOwnership()
      const group = { ownership, kind: 'consumer', generationId: 2 }
      const raw113 = stampGeneration(stampOffsetCommit(createErrorFromCode(113), ownership), 1)
      const saved113 = stampGeneration(
        stampOffsetCommit(
          new KafkaJSError(
            { message: 'stale epoch', type: raw113.type, code: raw113.code },
            { retriable: false, cause: raw113 }
          )
        ),
        1
      )
      const foreign42 = new KafkaJSError(createErrorFromCode(42), {
        retriable: false,
        cause: saved113,
      })
      const slotError = createErrorFromCode(22)
      const pollError = pollIntervalExceededError(100, 200)

      expect(handlerRebalanceDisposition(foreign42, null, group)).toBeNull()
      expect(
        handlerRebalanceDisposition(new Error('plain wrap', { cause: saved113 }), null, group)
      ).toBe('stale')
      expect(
        handlerRebalanceDisposition(
          new KafkaJSError(createErrorFromCode(42), { cause: slotError }),
          { error: slotError },
          group
        )
      ).toBeNull()
      expect(
        handlerRebalanceDisposition(
          new Error('plain wrap', { cause: slotError }),
          { error: slotError },
          group
        )
      ).toBe('fold')
      expect(
        handlerRebalanceDisposition(
          new KafkaJSNonRetriableError(slotError, { cause: slotError }),
          { error: slotError },
          group
        )
      ).toBe('fold')
      expect(
        handlerRebalanceDisposition(
          new KafkaJSError(createErrorFromCode(42), { cause: pollError }),
          { error: pollError },
          group
        )
      ).toBeNull()
      expect(
        handlerRebalanceDisposition(
          new Error('plain wrap', { cause: pollError }),
          { error: pollError },
          group
        )
      ).toBe('fold')
    })

    it('breaks obsolete loop-error and ownership attribution across conflicting status codes while rejecting stale requests behind transparent or same-code wrappers', () => {
      const ownership = new GroupOwnership()
      const oldToken = ownership.token()
      const obsoleteOwn14 = stampOwnership(
        stampOffsetCommit(createErrorFromCode(14), ownership),
        oldToken
      )
      const obsoleteRefusal = stampOwnership(
        new KafkaJSCommitFailedError('membership lost', { reason: 'lost' }),
        oldToken
      )
      const obsoleteDenial29 = stampOwnership(
        stampOffsetCommit(createErrorFromCode(29), ownership),
        oldToken
      )
      ownership.renew()

      const classicGroup = { ownership, kind: 'classic', generationId: 2 }
      const consumerGroup = { ownership, kind: 'consumer', generationId: 2 }
      const obsoleteEpoch113 = stampGeneration(
        stampOffsetCommit(createErrorFromCode(113), ownership),
        1
      )

      const eligibleClassic = (error) =>
        Runner.prototype.isEligibleRoundLoopError.call({ consumerGroup: classicGroup }, error)
      const eligibleConsumer = (error) =>
        Runner.prototype.isEligibleRoundLoopError.call({ consumerGroup }, error)

      // Counterexample 1: unstamped outer 14 -> 29 -> obsolete stamped own commit 14.
      const middle29Over14 = new KafkaJSError(createErrorFromCode(29), { cause: obsoleteOwn14 })
      const outer14Over29 = new KafkaJSError(createErrorFromCode(14), { cause: middle29Over14 })
      expect(hasObsoleteAttributedOwnership(outer14Over29, ownership)).toBe(false)
      expect(isObsoleteLoopError(outer14Over29, classicGroup)).toBe(false)
      expect(eligibleClassic(outer14Over29)).toBe(true)

      // Counterexample 2: foreign outer 113 -> 29 -> obsolete stamped own commit 113.
      const middle29Over113 = new KafkaJSError(createErrorFromCode(29), {
        cause: obsoleteEpoch113,
      })
      const foreignOuter113 = new KafkaJSError(createErrorFromCode(113), {
        cause: middle29Over113,
      })
      expect(hasObsoleteAttributedOwnership(foreignOuter113, ownership)).toBe(false)
      expect(isObsoleteLoopError(foreignOuter113, consumerGroup)).toBe(false)
      expect(eligibleConsumer(foreignOuter113)).toBe(true)

      // Counterexample 3: independent outer 29 -> obsolete stamped 14 (and obsolete refusal).
      const outer29Over14 = new KafkaJSError(createErrorFromCode(29), { cause: obsoleteOwn14 })
      const outer29OverRefusal = new KafkaJSError(createErrorFromCode(29), {
        cause: obsoleteRefusal,
      })
      expect(hasObsoleteAttributedOwnership(outer29Over14, ownership)).toBe(false)
      expect(isObsoleteLoopError(outer29Over14, classicGroup)).toBe(false)
      expect(eligibleClassic(outer29Over14)).toBe(true)
      expect(hasObsoleteAttributedOwnership(outer29OverRefusal, ownership)).toBe(false)
      expect(isObsoleteLoopError(outer29OverRefusal, classicGroup)).toBe(false)
      expect(eligibleClassic(outer29OverRefusal)).toBe(true)

      // Positive controls: transparent and same-code wrappers around genuinely stale requests.
      const transparent14 = new Error('loading wrapper', { cause: obsoleteOwn14 })
      const sameCode14 = new KafkaJSNonRetriableError(obsoleteOwn14, { cause: obsoleteOwn14 })
      expect(hasObsoleteAttributedOwnership(transparent14, ownership)).toBe(true)
      expect(isObsoleteLoopError(transparent14, classicGroup)).toBe(true)
      expect(eligibleClassic(transparent14)).toBe(false)
      expect(hasObsoleteAttributedOwnership(sameCode14, ownership)).toBe(true)
      expect(isObsoleteLoopError(sameCode14, classicGroup)).toBe(true)
      expect(eligibleClassic(sameCode14)).toBe(false)

      const transparent113 = new Error('epoch wrapper', { cause: obsoleteEpoch113 })
      const sameCode113 = new KafkaJSNonRetriableError(obsoleteEpoch113, {
        cause: obsoleteEpoch113,
      })
      expect(isObsoleteLoopError(transparent113, consumerGroup)).toBe(true)
      expect(eligibleConsumer(transparent113)).toBe(false)
      expect(isObsoleteLoopError(sameCode113, consumerGroup)).toBe(true)
      expect(eligibleConsumer(sameCode113)).toBe(false)

      const transparentRefusal = new Error('refusal wrapper', { cause: obsoleteRefusal })
      expect(hasObsoleteAttributedOwnership(transparentRefusal, ownership)).toBe(true)
      expect(isObsoleteLoopError(transparentRefusal, classicGroup)).toBe(true)
      expect(eligibleClassic(transparentRefusal)).toBe(false)

      const sameCodeDenial29 = new KafkaJSNonRetriableError(obsoleteDenial29, {
        cause: obsoleteDenial29,
      })
      expect(hasObsoleteAttributedOwnership(sameCodeDenial29, ownership)).toBe(true)
      expect(isObsoleteLoopError(sameCodeDenial29, classicGroup)).toBe(false)
      expect(eligibleClassic(sameCodeDenial29)).toBe(false)
    })

    it('keeps independent coded chains out of classification, ownership loss, and outage dispatch while attributing compatible own-request wrappers', () => {
      const makeRunnerStub = (ownership, requestClasses = new WeakMap()) => ({
        requestClasses,
        fetchNodes: new WeakMap(),
        consumerGroup: { ownership, kind: 'classic', groupId: 'g', memberId: 'm' },
        ridesOutages: () => true,
        outages: {
          commit: new Outage(30000),
          heartbeat: new Outage(30000),
        },
        backoff: { initial: () => 100 },
        logger: { warn: jest.fn() },
      })

      // 1. Independent outer 69 -> 29 -> current own commit 14 must not borrow commit origin.
      const ownership69 = new GroupOwnership()
      const currentCommit14 = stampOwnership(
        stampOffsetCommit(createErrorFromCode(14), ownership69),
        ownership69.token()
      )
      const outer69 = new KafkaJSError(createErrorFromCode(69), {
        cause: new KafkaJSError(createErrorFromCode(29), { cause: currentCommit14 }),
      })
      const runner69 = makeRunnerStub(ownership69)
      expect(isDeletedGroupCommit(outer69)).toBe(false)
      expect(rebalanceAction(outer69, REBALANCE_PATHS.FETCH, { kind: 'classic' }).action).toBeNull()
      expect(
        rebalanceAction(outer69, REBALANCE_PATHS.FETCH, { kind: 'consumer' }).action
      ).toBeNull()
      expect(learnOwnershipLoss(ownership69, outer69, REBALANCE_PATHS.FETCH, 'classic')).toBe(false)
      expect(ownership69.refused()).toBe(false)
      expect(
        RebalanceCoordinator.prototype.classify.call(
          { consumerGroup: { ownership: ownership69, kind: 'classic' } },
          outer69,
          REBALANCE_PATHS.FETCH
        )
      ).toBeNull()
      expect(ownership69.refused()).toBe(false)
      expect(Runner.prototype.requestClassOf.call(runner69, outer69)).toBeUndefined()
      expect(Runner.prototype.rideOutage.call(runner69, outer69)).toBeUndefined()
      expect(runner69.outages.commit.since).toBeNull()

      // 2. Genuine outer membership status 22 over an obsolete inner token with a conflicting code
      //    must not have its classification suppressed.
      const ownership22 = new GroupOwnership()
      const oldToken22 = ownership22.token()
      const obsoleteInner14 = stampOwnership(
        stampOffsetCommit(createErrorFromCode(14), ownership22),
        oldToken22
      )
      ownership22.renew()
      const outer22Over29 = new KafkaJSError(createErrorFromCode(22), {
        cause: new KafkaJSError(createErrorFromCode(29), { cause: obsoleteInner14 }),
      })
      expect(obsoleteOwnership(ownership22, outer22Over29)).toBe(false)
      expect(
        RebalanceCoordinator.prototype.classify.call(
          { consumerGroup: { ownership: ownership22, kind: 'classic' } },
          outer22Over29,
          REBALANCE_PATHS.FETCH
        )
      ).toEqual({
        kind: 'lost',
        reason: 'lost',
        error: outer22Over29,
        fatal: false,
        heartbeatFatal: false,
        sentOwnership: null,
        sentGeneration: null,
        sentMembership: null,
      })
      expect(ownership22.refused()).toBe(true)

      // 3. Unmarked worker error 14 -> 29 -> obsolete own commit 14 must not enter commit outage.
      const ownership14 = new GroupOwnership()
      const oldToken14 = ownership14.token()
      const obsoleteOwn14 = stampOwnership(
        stampOffsetCommit(createErrorFromCode(14), ownership14),
        oldToken14
      )
      ownership14.renew()
      const outer14Over29 = new KafkaJSError(createErrorFromCode(14), {
        cause: new KafkaJSError(createErrorFromCode(29), { cause: obsoleteOwn14 }),
      })
      const runner14 = makeRunnerStub(ownership14)
      expect(isOffsetCommitError(outer14Over29)).toBe(false)
      expect(Runner.prototype.requestClassOf.call(runner14, outer14Over29)).toBeUndefined()
      expect(Runner.prototype.rideOutage.call(runner14, outer14Over29)).toBeUndefined()
      expect(runner14.outages.commit.since).toBeNull()

      // 4. Compatible own-request controls (transparent and same-code wrappers) still attribute
      //    through classify, learnOwnershipLoss, rebalanceAction, and resolveOutageTarget.
      for (const wrap of [
        (raw) => new Error('transparent wrap', { cause: raw }),
        (raw) => new KafkaJSNonRetriableError(raw, { cause: raw }),
      ]) {
        const own69Ownership = new GroupOwnership()
        const raw69 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(69), own69Ownership),
          own69Ownership.token()
        )
        const wrapped69 = wrap(raw69)
        expect(isDeletedGroupCommit(wrapped69)).toBe(true)
        expect(rebalanceAction(wrapped69, REBALANCE_PATHS.FETCH, { kind: 'classic' }).action).toBe(
          'lost'
        )
        const verdict69 = RebalanceCoordinator.prototype.classify.call(
          { consumerGroup: { ownership: own69Ownership, kind: 'classic' } },
          wrapped69,
          REBALANCE_PATHS.FETCH
        )
        expect(verdict69).toMatchObject({ kind: 'lost', reason: 'lost' })
        expect(own69Ownership.refused()).toBe(true)

        const ownOutageOwnership = new GroupOwnership()
        const raw14 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(14), ownOutageOwnership),
          ownOutageOwnership.token()
        )
        const wrapped14 = wrap(raw14)
        const commitRunner = makeRunnerStub(ownOutageOwnership)
        expect(isOffsetCommitError(wrapped14)).toBe(true)
        expect(Runner.prototype.requestClassOf.call(commitRunner, wrapped14)).toBe('commit')
        expect(Runner.prototype.rideOutage.call(commitRunner, wrapped14)).toBe(100)
        expect(commitRunner.outages.commit.since).not.toBeNull()

        const rawHeartbeat16 = stampOwnership(
          stampHeartbeat(createErrorFromCode(16), ownOutageOwnership),
          ownOutageOwnership.token()
        )
        const wrappedHeartbeat16 = wrap(rawHeartbeat16)
        const hbRunner = makeRunnerStub(
          ownOutageOwnership,
          new WeakMap([[rawHeartbeat16, 'heartbeat']])
        )
        expect(Runner.prototype.requestClassOf.call(hbRunner, wrappedHeartbeat16)).toBe('heartbeat')
        expect(Runner.prototype.rideOutage.call(hbRunner, wrappedHeartbeat16)).toBe(100)
        expect(hbRunner.outages.heartbeat.since).not.toBeNull()
      }
    })

    it('enforces one shared cause-chain depth boundary across commit-loss, heartbeat-fatal, and ownership attribution', () => {
      const wrapTransparent = (inner, count) => {
        let current = inner
        for (let i = 0; i < count; i++) {
          current = new Error(`transparent wrapper ${i + 1}`, { cause: current })
        }
        return current
      }
      const wrapUnstamped69 = (inner) => new KafkaJSError(createErrorFromCode(69), { cause: inner })

      // 1. Stale same-code commit chain with stamped request PAST the depth boundary:
      //    7 transparent wrappers (depths 0..6) -> unstamped code 69 (depth 7) -> obsolete own
      //    OffsetCommit code 69 with both stamps (depth 8).
      for (const kind of ['classic', 'consumer']) {
        const ownership = new GroupOwnership()
        const oldToken = ownership.token()
        const staleCommit69 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(69), ownership),
          oldToken
        )
        ownership.renew()
        const pastBoundary = wrapTransparent(wrapUnstamped69(staleCommit69), 7)

        expect(isDeletedGroupCommit(pastBoundary)).toBe(false)
        expect(obsoleteOwnership(ownership, pastBoundary)).toBe(false)
        expect(hasObsoleteAttributedOwnership(pastBoundary, ownership)).toBe(false)
        expect(isObsoleteLoopError(pastBoundary, { ownership, kind, generationId: 2 })).toBe(false)
        expect(rebalanceAction(pastBoundary, REBALANCE_PATHS.FETCH, { kind })).toEqual({
          action: null,
          fatal: false,
          clearsMemberId: false,
        })
        expect(rebalanceReason(pastBoundary, { kind })).toBeNull()
        expect(learnOwnershipLoss(ownership, pastBoundary, REBALANCE_PATHS.FETCH, kind)).toBe(false)
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership, kind } },
            pastBoundary,
            REBALANCE_PATHS.FETCH
          )
        ).toBeNull()
        expect(ownership.refused()).toBe(false)
      }

      // 2. Same stale same-code commit chain with the stamped request WITHIN the depth boundary
      //    (6 transparent wrappers at depths 0..5 -> unstamped code 69 at depth 6 -> obsolete own
      //    OffsetCommit code 69 at depth 7).
      for (const kind of ['classic', 'consumer']) {
        const ownership = new GroupOwnership()
        const oldToken = ownership.token()
        const staleCommit69 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(69), ownership),
          oldToken
        )
        ownership.renew()
        const withinBoundary = wrapTransparent(wrapUnstamped69(staleCommit69), 6)

        expect(isDeletedGroupCommit(withinBoundary)).toBe(true)
        expect(obsoleteOwnership(ownership, withinBoundary)).toBe(true)
        expect(hasObsoleteAttributedOwnership(withinBoundary, ownership)).toBe(true)
        expect(isObsoleteLoopError(withinBoundary, { ownership, kind, generationId: 2 })).toBe(true)
        expect(rebalanceAction(withinBoundary, REBALANCE_PATHS.FETCH, { kind })).toEqual({
          action: 'lost',
          fatal: false,
          clearsMemberId: false,
        })
        expect(rebalanceReason(withinBoundary, { kind })).toBe('lost')
        expect(learnOwnershipLoss(ownership, withinBoundary, REBALANCE_PATHS.FETCH, kind)).toBe(
          false
        )
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership, kind } },
            withinBoundary,
            REBALANCE_PATHS.FETCH
          )
        ).toBeNull()
        expect(ownership.refused()).toBe(false)
      }

      // 3. Current compatible control: current own OffsetCommit code 69 within the depth boundary
      //    (depth 7) classifies as lost and learns ownership loss on its current token.
      for (const kind of ['classic', 'consumer']) {
        const classifyOwnership = new GroupOwnership()
        const currentCommit69 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(69), classifyOwnership),
          classifyOwnership.token()
        )
        const withinBoundary = wrapTransparent(wrapUnstamped69(currentCommit69), 6)

        expect(isDeletedGroupCommit(withinBoundary)).toBe(true)
        expect(obsoleteOwnership(classifyOwnership, withinBoundary)).toBe(false)
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership: classifyOwnership, kind } },
            withinBoundary,
            REBALANCE_PATHS.FETCH
          )
        ).toEqual({
          kind: 'lost',
          reason: 'lost',
          error: currentCommit69,
          fatal: false,
          heartbeatFatal: false,
          sentOwnership: classifyOwnership.token(),
          sentGeneration: null,
          sentMembership: null,
        })
        expect(classifyOwnership.refused()).toBe(true)

        const directOwnership = new GroupOwnership()
        const directCurrent69 = stampOwnership(
          stampOffsetCommit(createErrorFromCode(69), directOwnership),
          directOwnership.token()
        )
        const directWithin = wrapTransparent(wrapUnstamped69(directCurrent69), 6)
        expect(learnOwnershipLoss(directOwnership, directWithin, REBALANCE_PATHS.FETCH, kind)).toBe(
          true
        )
        expect(directOwnership.refused()).toBe(true)
      }

      // 4. Heartbeat-fatal marker obeys the exact same single depth boundary.
      {
        const pastOwnership = new GroupOwnership()
        const oldToken = pastOwnership.token()
        const staleHeartbeatFatal = stampHeartbeatFatal(
          stampOwnership(createErrorFromCode(69), oldToken)
        )
        pastOwnership.renew()
        const pastBoundary = wrapTransparent(wrapUnstamped69(staleHeartbeatFatal), 7)

        expect(isHeartbeatFatal(pastBoundary)).toBe(false)
        expect(isConsumerProtocolFatal(pastBoundary)).toBe(false)
        expect(obsoleteOwnership(pastOwnership, pastBoundary)).toBe(false)
        expect(
          rebalanceAction(pastBoundary, REBALANCE_PATHS.HEARTBEAT, { kind: 'consumer' })
        ).toEqual({
          action: null,
          fatal: false,
          clearsMemberId: false,
        })
        expect(rebalanceReason(pastBoundary, { kind: 'consumer' })).toBeNull()
        expect(
          learnOwnershipLoss(pastOwnership, pastBoundary, REBALANCE_PATHS.HEARTBEAT, 'consumer')
        ).toBe(false)
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership: pastOwnership, kind: 'consumer' } },
            pastBoundary,
            REBALANCE_PATHS.HEARTBEAT
          )
        ).toBeNull()
        expect(pastOwnership.refused()).toBe(false)

        const staleWithinOwnership = new GroupOwnership()
        const staleWithinToken = staleWithinOwnership.token()
        const staleWithinFatal = stampHeartbeatFatal(
          stampOwnership(createErrorFromCode(69), staleWithinToken)
        )
        staleWithinOwnership.renew()
        const staleWithin = wrapTransparent(wrapUnstamped69(staleWithinFatal), 6)

        expect(isHeartbeatFatal(staleWithin)).toBe(true)
        expect(isConsumerProtocolFatal(staleWithin)).toBe(true)
        expect(obsoleteOwnership(staleWithinOwnership, staleWithin)).toBe(true)
        expect(
          rebalanceAction(staleWithin, REBALANCE_PATHS.HEARTBEAT, { kind: 'consumer' })
        ).toEqual({
          action: 'lost',
          fatal: true,
          clearsMemberId: false,
        })
        expect(rebalanceReason(staleWithin, { kind: 'consumer' })).toBe('lost')
        expect(
          learnOwnershipLoss(
            staleWithinOwnership,
            staleWithin,
            REBALANCE_PATHS.HEARTBEAT,
            'consumer'
          )
        ).toBe(false)
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership: staleWithinOwnership, kind: 'consumer' } },
            staleWithin,
            REBALANCE_PATHS.HEARTBEAT
          )
        ).toBeNull()
        expect(staleWithinOwnership.refused()).toBe(false)

        const currentOwnership = new GroupOwnership()
        const currentFatal = stampHeartbeatFatal(
          stampOwnership(createErrorFromCode(69), currentOwnership.token())
        )
        const currentWithin = wrapTransparent(wrapUnstamped69(currentFatal), 6)

        expect(isHeartbeatFatal(currentWithin)).toBe(true)
        expect(isConsumerProtocolFatal(currentWithin)).toBe(true)
        expect(obsoleteOwnership(currentOwnership, currentWithin)).toBe(false)
        expect(
          RebalanceCoordinator.prototype.classify.call(
            { consumerGroup: { ownership: currentOwnership, kind: 'consumer' } },
            currentWithin,
            REBALANCE_PATHS.HEARTBEAT
          )
        ).toEqual({
          kind: 'lost',
          reason: 'lost',
          error: currentFatal,
          fatal: true,
          heartbeatFatal: true,
          sentOwnership: currentOwnership.token(),
          sentGeneration: null,
          sentMembership: null,
        })
        expect(currentOwnership.refused()).toBe(true)
      }
    })

    it('gives heartbeat-fatal precedence over commit-origin on a single consumer-protocol code 69 layer', () => {
      const ownership = new GroupOwnership()
      const dualStamped = stampOwnership(
        stampHeartbeatFatal(stampOffsetCommit(createErrorFromCode(69), ownership)),
        ownership.token()
      )

      expect(
        rebalanceAction(dualStamped, REBALANCE_PATHS.OFFSET_COMMIT, { kind: 'consumer' })
      ).toEqual({
        action: 'lost',
        fatal: true,
        clearsMemberId: false,
      })
      expect(
        RebalanceCoordinator.prototype.classify.call(
          { consumerGroup: { ownership, kind: 'consumer' } },
          dualStamped,
          REBALANCE_PATHS.OFFSET_COMMIT
        )
      ).toEqual({
        kind: 'lost',
        reason: 'lost',
        error: dualStamped,
        fatal: true,
        heartbeatFatal: true,
        sentOwnership: ownership.token(),
        sentGeneration: null,
        sentMembership: null,
      })

      const classicOwnership = new GroupOwnership()
      const classicDual = stampOwnership(
        stampHeartbeatFatal(stampOffsetCommit(createErrorFromCode(69), classicOwnership)),
        classicOwnership.token()
      )
      expect(
        rebalanceAction(classicDual, REBALANCE_PATHS.OFFSET_COMMIT, { kind: 'classic' })
      ).toEqual({
        action: 'lost',
        fatal: false,
        clearsMemberId: false,
      })
    })

    it('handles nullish, primitive, circular, and direct AggregateError.cause inputs without throwing', () => {
      const ownership = new GroupOwnership()
      const group = { ownership, kind: 'consumer', generationId: 1 }

      for (const value of [null, undefined, 'boom', 42, true]) {
        expect(rebalanceAction(value, REBALANCE_PATHS.FETCH, { kind: 'consumer' })).toEqual({
          action: null,
          fatal: false,
          clearsMemberId: false,
        })
        expect(rebalanceReason(value, { kind: 'consumer' })).toBeNull()
        expect(ownCoordinatorOutage(value, ownership)).toBeNull()
        expect(handlerRebalanceDisposition(value, null, group)).toBeNull()
        expect(isDeletedGroupCommit(value)).toBe(false)
        expect(isHeartbeatFatal(value)).toBe(false)
        expect(isConsumerProtocolFatal(value)).toBe(false)
        expect(obsoleteOwnership(ownership, value)).toBe(false)
      }

      const first = new Error('cycle-a')
      const second = new Error('cycle-b', { cause: first })
      first.cause = second
      expect(rebalanceAction(first, REBALANCE_PATHS.FETCH, { kind: 'consumer' })).toEqual({
        action: null,
        fatal: false,
        clearsMemberId: false,
      })
      expect(ownCoordinatorOutage(first, ownership)).toBeNull()
      expect(handlerRebalanceDisposition(first, null, group)).toBeNull()
      expect(isConsumerProtocolFatal(first)).toBe(false)

      const ownOutage = stampOffsetCommit(createErrorFromCode(16), ownership)
      const unrelated = createErrorFromCode(29)
      const aggregateWithCause = new AggregateError([unrelated], 'with direct cause', {
        cause: ownOutage,
      })
      expect(ownCoordinatorOutage(aggregateWithCause, ownership)).toEqual({
        requestClass: 'commit',
        error: ownOutage,
      })
    })
  })

  describe('membership protocols and verdicts at their boundaries', () => {
    it('upgrades a revoked consumer-protocol answer to a fatal loss when an inner layer ended the membership', () => {
      const fatalInner = stampHeartbeatFatal(createErrorFromCode(27))
      const error = new KafkaJSError(createErrorFromCode(27), { cause: fatalInner })
      const path = REBALANCE_PATHS.HEARTBEAT

      expect(resolveRebalanceAction(error, path, { kind: 'consumer' })).toMatchObject({
        action: 'lost',
        fatal: true,
        clearsMemberId: false,
        reason: 'lost',
        heartbeatFatal: true,
      })
      expect(rebalanceAction(error, path)).toEqual({
        action: 'revoked',
        fatal: false,
        clearsMemberId: false,
      })
    })

    it('treats a manual group as independent of its own stamped commit answer', () => {
      const ownership = new GroupOwnership()
      const commitAnswer = stampOffsetCommit(createErrorFromCode(22), ownership)
      const disposition = (kind) =>
        handlerRebalanceDisposition(commitAnswer, null, { ownership, kind })

      expect(disposition('manual')).toBeNull()
      expect(disposition('classic')).toEqual({
        error: commitAnswer,
        path: REBALANCE_PATHS.OFFSET_COMMIT,
      })
    })

    it('keeps a consumer-protocol stale-epoch commit answer when there is no epoch to compare', () => {
      const ownership = new GroupOwnership()
      const staleEpoch = () => stampOffsetCommit(createErrorFromCode(113), ownership)
      const noEpoch = { ownership, kind: 'consumer', generationId: null }
      const current = stampOwnership(staleEpoch(), ownership.token())
      const sentEpoch1 = stampGeneration(staleEpoch(), 1)

      expect(isObsoleteLoopError(staleEpoch(), noEpoch)).toBe(false)
      expect(isObsoleteLoopError(current, noEpoch)).toBe(false)
      expect(isObsoleteLoopError(sentEpoch1, noEpoch)).toBe(false)
      expect(isObsoleteLoopError(sentEpoch1, { ...noEpoch, generationId: 2 })).toBe(true)
    })

    it('stops at a current stale-epoch layer instead of walking on to an obsolete one beneath it', () => {
      const ownership = new GroupOwnership()
      const inner = stampOwnership(
        stampOffsetCommit(createErrorFromCode(113), ownership),
        ownership.token()
      )
      ownership.renew()
      const outer = stampOwnership(
        stampOffsetCommit(createErrorFromCode(113), ownership),
        ownership.token()
      )
      outer.cause = inner
      const group = { ownership, kind: 'consumer', generationId: null }

      expect(isObsoleteLoopError(inner, group)).toBe(true)
      expect(isObsoleteLoopError(outer, group)).toBe(false)
    })

    describe('learning an ownership loss from a bounded verdict', () => {
      const lostFrom = (token) => {
        const error = stampOwnership(createErrorFromCode(22), token)
        return { error, verdict: { kind: 'lost', error, sentOwnership: token } }
      }
      const learn = (ownership, error, verdict) =>
        learnOwnershipLoss(ownership, error, REBALANCE_PATHS.FETCH, 'classic', verdict)

      it('learns the loss of the current membership', () => {
        const ownership = new GroupOwnership()
        const { error, verdict } = lostFrom(ownership.token())

        expect(learn(ownership, error, verdict)).toBe(true)
        expect(ownership.refused()).toBe(true)
      })

      it('learns nothing from a verdict that is not a loss', () => {
        const ownership = new GroupOwnership()
        const { error } = lostFrom(ownership.token())

        expect(learn(ownership, error, { kind: 'revoked', error })).toBe(false)
        expect(ownership.refused()).toBe(false)
      })

      it('learns nothing from the loss of a membership that was already replaced', () => {
        const ownership = new GroupOwnership()
        const { error, verdict } = lostFrom(ownership.token())
        ownership.renew()

        expect(learn(ownership, error, verdict)).toBe(false)
        expect(ownership.refused()).toBe(false)
      })
    })
  })
})
