const Runner = require('../runner')
const ConsumerGroup = require('../consumerGroup')
const GroupOwnership = require('../groupOwnership')
const Batch = require('../batch')
const createWorker = require('../worker')
const createWorkerQueue = require('../workerQueue')
const {
  events: { START_BATCH_PROCESS, END_BATCH_PROCESS },
} = require('../instrumentationEvents')
const Decoder = require('../../protocol/decoder')
const decodeMessages = require('../../protocol/requests/fetch/v4/decodeMessages')
const {
  batch: batchBytes,
  record: recordBytes,
} = require('../../protocol/requests/fetch/__tests__/fixtures/recordBatchBytes')
const InstrumentationEventEmitter = require('../../instrumentation/emitter')
const { newLogger, secureRandom, waitFor } = require('testHelpers')
const { withCoordinatorLeases } = require('../../../testHelpers/coordinatorLeases')
const sleep = require('../../utils/sleep')
const {
  KafkaJSError,
  KafkaJSProtocolError,
  KafkaJSNotImplemented,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSDeliveryTimeout,
  KafkaJSCommitFailedError,
  KafkaJSGroupCoordinatorNotFound,
  KafkaJSNonRetriableError,
  LOOKUP_OUTCOMES,
  lookupOutcomeOf,
  markLookupOutcome,
} = require('../../errors')
const { createErrorFromCode } = require('../../protocol/error')
const { stampOffsetCommit, stampMembership } = require('../rebalanceErrorContract')
const { ConsumerOperation } = require('../groupProtocol/interface')

const UNKNOWN = -1
const REBALANCE_IN_PROGRESS = 27
const rebalancingError = () => new KafkaJSProtocolError(createErrorFromCode(REBALANCE_IN_PROGRESS))

describe('Consumer > Runner', () => {
  let runner,
    consumerGroup,
    onCrash,
    eachBatch,
    topicName,
    partition,
    emptyBatch,
    instrumentationEmitter

  const createTestRunner = (partial) => {
    return new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter,
      logger: newLogger(),
      eachBatch,
      concurrency: 1,
      heartbeatInterval: 3000,
      maxPollInterval: 300000,
      ...partial,
    })
  }

  beforeEach(() => {
    topicName = `topic-${secureRandom()}`
    partition = 0

    emptyBatch = new Batch(topicName, 0, {
      partition,
      highWatermark: 5,
      messages: [],
    })

    eachBatch = jest.fn()
    onCrash = jest.fn()
    consumerGroup = {
      groupId: 'test-group',
      memberId: 'test-member',
      generationId: 1,
      leaderId: 'test-member',
      groupInstanceId: null,
      groupMembership: {},
      forgetMemberId() {
        this.memberId = null
      },
      assignmentEpoch: 0,
      attach: jest.fn(),
      rebalanceProtocol: jest.fn(() => 'eager'),
      applyRebalanceResult: jest.fn(async () => ({ assignment: [], added: [], revoked: [] })),
      discardUncommittedOffsets: jest.fn(),
      clearStaleAssignmentPending: jest.fn(),
      forgetOwnedPartitions: jest.fn(),
      clearAssignerState: jest.fn(),
      resetGenerationLocally: jest.fn(),
      hasSeekOffset: () => false,
      isAssigned: () => true,
      leave: jest.fn(async () => {}),
      getNodeIds: jest.fn(() => [1, 2, 3]),
      connect: jest.fn(),
      join: jest.fn(),
      sync: jest.fn(),
      joinAndSync: jest.fn(async () => ({ assignment: {} })),
      fetch: jest.fn(async () => [emptyBatch]),
      resolveOffset: jest.fn(),
      commitOffsets: jest.fn(),
      commitOffsetsIfNecessary: jest.fn(),
      uncommittedOffsets: jest.fn(),
      heartbeat: jest.fn(),
      assigned: jest.fn(() => []),
      isLeader: jest.fn(() => true),
      isPaused: jest.fn().mockReturnValue(false),
      kind: 'classic',
      ownership: new GroupOwnership(),
      heartbeatInterval: jest.fn(() => 3000),
      onStopRequested: jest.fn(),
      // The Fetch-session seams of stop and forced retirement; the real group always has both.
      closeFetchSessions: jest.fn(async () => {}),
      retireFetchSessions: jest.fn(),
      retireCoordinatorLookup: jest.fn(),
      startIdleWait: jest.fn(() => ({})),
      beginRebalanceRound: jest.fn(() => ({
        withholdSeq: consumerGroup.ownership.withholdSeq,
        guard: () => null,
        wait: (work) => work(),
        retire: jest.fn(),
      })),
      onMembershipError: jest.fn(),
      leaveForPollExpiry: jest.fn(async () => {}),
      needsReconciliation: jest.fn(() => false),
      resolvedOffsetAt: jest.fn(() => undefined),
      // The real group's acquisitions by partition key; these batches carry none of their own.
      acquired: new Map(),
    }
    instrumentationEmitter = new InstrumentationEventEmitter()

    runner = createTestRunner()
  })

  afterEach(async () => {
    if (!runner) {
      return
    }

    // Several cases set `running` directly to simulate a stopped consumer. Production only ever
    // clears it inside `stop()` or the crash path, both of which cancel the heartbeat chain, so
    // the flag is restored here and the runner is torn down through its own `stop()`.
    runner.running = true
    await runner.stop()
  })

  describe('a heartbeat whose coordinator lookup a broker refused', () => {
    const REFUSAL_LOG = 'A broker refused the coordinator lookup of a group heartbeat'
    const REFUSED_BY = {
      name: 'KafkaJSProtocolError',
      type: 'GROUP_AUTHORIZATION_FAILED',
      code: '30',
    }

    /** @param {string} [outcome] @returns {Error} a lookup that ended with that outcome over code 30 */
    const endedLookup = (outcome = LOOKUP_OUTCOMES.REFUSED) =>
      markLookupOutcome(
        new KafkaJSGroupCoordinatorNotFound('Failed to find group coordinator', {
          cause: new KafkaJSProtocolError(createErrorFromCode(30)),
        }),
        outcome
      )

    /** @returns {string[]} the messages logged at error level */
    const errorLines = (spy) => spy.mock.calls.map(([message]) => message)

    /** @returns {number} how many refusal lines `spy` logged */
    const refusalLines = (spy) => errorLines(spy).filter((line) => line === REFUSAL_LOG).length

    /**
     * Records `refused` as its exchange does, inside itself.
     * @param {Error} [refused]
     * @param {object} [authority] the membership it was sent under; the run's current one by default
     * @param {boolean} [joinFailed]
     * @returns {Error} `refused`
     */
    const refuse = (refused = endedLookup(), authority = null, joinFailed = false) => {
      runner.noteLookupRefusal(refused, authority ?? runner.membershipIdentity(), joinFailed)
      return refused
    }

    /**
     * Makes the next group heartbeat one refused exchange: it tells the run, then rejects with it.
     * @returns {Error} the refusal
     */
    const refuseNextExchange = (refused = endedLookup(), authority = null, joinFailed = false) => {
      consumerGroup.heartbeat.mockImplementationOnce(async ({ onRefused }) => {
        onRefused(refused, authority ?? runner.membershipIdentity(), joinFailed)
        throw refused
      })
      return refused
    }

    /** Asserts `failure` is the run's failure over `refused`. */
    const expectFailureOver = (failure, refused) => {
      expect(failure).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(failure).toBe(runner.lookupFailure)
      expect(failure.cause).toBe(refused.cause)
      expect(lookupOutcomeOf(failure)).toBe(LOOKUP_OUTCOMES.REFUSED)
      expect(runner.requestClassOf(failure)).toBe('heartbeat')
    }

    /** Gives the shared group double what the current runner reads for a refusal. */
    const wireGroup = () => {
      consumerGroup.idleWait = { wake: jest.fn(), interrupt: jest.fn(), resume: jest.fn() }
      consumerGroup.groupMembership = {
        membershipRevision: 1,
        generationId: 1,
        ownership: consumerGroup.ownership,
      }
      jest.spyOn(runner.rebalanceCoordinator, 'classify').mockReturnValue(null)
    }

    const batchOf = (partitionId, ...offsets) =>
      new Batch(topicName, String(offsets[0] ?? 0), {
        partition: partitionId,
        highWatermark: 100,
        messages: offsets.map((offset) => ({ offset: String(offset), key: 'k', value: 'v' })),
      })

    beforeEach(() => {
      wireGroup()
      runner.running = true
    })

    it.each(['classic', 'consumer'])(
      'a %s exchange records it once at error with its refusal and interrupts idle waits; the next loop heartbeat ends the run with it, sending nothing',
      async (kind) => {
        consumerGroup.kind = kind
        const error = jest.spyOn(runner.logger, 'error')

        const refused = refuse()
        runner.onHeartbeatError(refused)

        expect(error.mock.calls).toEqual([
          [
            REFUSAL_LOG,
            {
              groupId: 'test-group',
              memberId: 'test-member',
              membershipProtocol: kind,
              operation: 'heartbeat',
              refusedBy: REFUSED_BY,
            },
          ],
        ])
        expect(consumerGroup.idleWait.interrupt).toHaveBeenCalledTimes(1)
        await expect(runner.heartbeat(true)).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
        expectFailureOver(runner.lookupFailure, refused)
        expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      }
    )

    it('the handler heartbeat callback rejects on the refused exchange, and catching it does not consume the report', async () => {
      const refused = refuseNextExchange()

      await expect(runner.heartbeat()).rejects.toBe(refused)
      await expect(runner.heartbeat(true)).rejects.toBeInstanceOf(KafkaJSNonRetriableError)

      expectFailureOver(runner.lookupFailure, refused)
      expect(consumerGroup.heartbeat).toHaveBeenCalledTimes(1)
    })

    it.each(['loop', 'timer'])(
      'one exchange shared by the loop and the timer is logged once and ends the run once, the %s resuming first',
      async (first) => {
        const error = jest.spyOn(runner.logger, 'error')
        const refused = refuseNextExchange()

        const loop = runner.heartbeat(true)
        if (first === 'timer') runner.onHeartbeatError(refused)
        await expect(loop).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
        const failure = runner.lookupFailure
        if (first === 'loop') runner.onHeartbeatError(refused)

        expect(refusalLines(error)).toBe(1)
        expectFailureOver(failure, refused)
        expect(runner.lookupRefusals.pending).toBeNull()
        await expect(runner.heartbeat(true)).rejects.toBe(failure)
      }
    )

    it('a heartbeat of that membership applied before the loop admits work cancels it and its log episode; an ignored answer and a call that sends nothing do not', async () => {
      const authority = runner.membershipIdentity()
      refuse()

      runner.heartbeatAccepted(authority, false)
      consumerGroup.heartbeatIdle = () => true
      await expect(runner.heartbeat()).resolves.toBeUndefined()
      expect(runner.lookupRefusals.pending).not.toBeNull()
      expect(consumerGroup.idleWait.resume).not.toHaveBeenCalled()

      runner.heartbeatAccepted(authority, true)

      expect(runner.lookupRefusals.pending).toBeNull()
      expect(runner.lookupRefusals.episode).toBeNull()
      expect(consumerGroup.idleWait.resume).toHaveBeenCalledTimes(1)
      await expect(runner.heartbeat(true)).resolves.toBeUndefined()
      expect(runner.lookupFailure).toBeNull()
    })

    it('an answer applied after the loop claimed the refusal retracts nothing', () => {
      const authority = runner.membershipIdentity()
      const refused = refuse()
      expect(() => runner.admitWork()).toThrow(KafkaJSNonRetriableError)

      runner.heartbeatAccepted(authority, true)

      expect(() => runner.admitWork()).toThrow(KafkaJSNonRetriableError)
      expectFailureOver(runner.lookupFailure, refused)
    })

    it('a refusal A, an ownership renewal, then a refusal B under the same member id and generation: B replaces A and is claimed exactly once', () => {
      const error = jest.spyOn(runner.logger, 'error')
      refuse()
      consumerGroup.ownership.renew()
      const b = refuse()

      expect(refusalLines(error)).toBe(2)
      expect(() => runner.admitWork()).toThrow(KafkaJSNonRetriableError)
      const failure = runner.lookupFailure
      expectFailureOver(failure, b)
      expect(runner.lookupRefusals.pending).toBeNull()
      expect(() => runner.admitWork()).toThrow(KafkaJSNonRetriableError)
      expect(runner.lookupFailure).toBe(failure)
    })

    it('a refusal held for a membership replaced before the loop admits work is dropped, and idle waits sleep again', async () => {
      refuse()
      consumerGroup.groupMembership.membershipRevision = 2

      await expect(runner.heartbeat(true)).resolves.toBeUndefined()

      expect(runner.lookupFailure).toBeNull()
      expect(consumerGroup.idleWait.resume).toHaveBeenCalledTimes(1)
    })

    it.each([
      ['revision', 'revision'],
      ['generation or member epoch', 'generation'],
      ['ownership', 'token'],
    ])(
      'a refusal of an exchange sent under another %s is neither held nor logged, and the loop heartbeat that met it ends nothing',
      async (_, field) => {
        const error = jest.spyOn(runner.logger, 'error')
        refuseNextExchange(endedLookup(), { ...runner.membershipIdentity(), [field]: 'earlier' })

        await expect(runner.heartbeat(true)).resolves.toBeUndefined()

        expect(errorLines(error)).not.toContain(REFUSAL_LOG)
        expect(runner.lookupRefusals.pending).toBeNull()
        expect(runner.lookupFailure).toBeNull()
      }
    )

    it('a refusal a waiting join already failed with is logged once and not held, and the loop heartbeat that met it ends nothing', async () => {
      const error = jest.spyOn(runner.logger, 'error')
      const refused = refuseNextExchange(endedLookup(), null, true)

      await expect(runner.heartbeat(true)).resolves.toBeUndefined()
      runner.onHeartbeatError(refused)

      expect(refusalLines(error)).toBe(1)
      expect(runner.lookupRefusals.pending).toBeNull()
      expect(consumerGroup.idleWait.interrupt).not.toHaveBeenCalled()
      expect(runner.lookupFailure).toBeNull()
    })

    it('a stop drops the held refusal, and a refusal reported to the stopped run is neither held nor logged', () => {
      refuse()
      runner.latchStop()
      expect(runner.lookupRefusals.pending).toBeNull()

      const error = jest.spyOn(runner.logger, 'error')
      refuse()

      expect(runner.lookupRefusals.pending).toBeNull()
      expect(errorLines(error)).not.toContain(REFUSAL_LOG)
    })

    it('a refusal reported late to a stopped run reaches neither it nor the run that replaced it', () => {
      const stopped = runner
      const authority = stopped.membershipIdentity()
      stopped.latchStop()
      runner = createTestRunner()
      wireGroup()
      runner.running = true

      stopped.noteLookupRefusal(endedLookup(), authority, false)

      expect(stopped.lookupRefusals.pending).toBeNull()
      expect(runner.lookupRefusals.pending).toBeNull()
      expect(() => runner.admitWork()).not.toThrow()
    })

    it('a claimed refusal refuses every later Fetch, a fetcher retry included, and every later batch, before anything is sent or handed over', async () => {
      const refused = refuse()

      await expect(runner.fetch(1)).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
      const failure = runner.lookupFailure
      expectFailureOver(failure, refused)
      await expect(runner.fetch(1)).rejects.toBe(failure)
      await expect(runner.handleBatch(batchOf(0, 5))).rejects.toBe(failure)

      expect(consumerGroup.fetch).not.toHaveBeenCalled()
      expect(eachBatch).not.toHaveBeenCalled()
    })

    it('a spent lookup is logged at debug and ends nothing', async () => {
      const debug = jest.spyOn(runner.logger, 'debug')

      runner.onHeartbeatError(endedLookup(LOOKUP_OUTCOMES.UNAVAILABLE))

      expect(debug).toHaveBeenCalledWith(
        'Background heartbeat failed without a rebalance verdict',
        expect.objectContaining({ name: 'KafkaJSGroupCoordinatorNotFound' })
      )
      await expect(runner.heartbeat(true)).resolves.toBeUndefined()
      expect(runner.lookupFailure).toBeNull()
    })

    it('a non-retriable handler failure over a refused lookup keeps its outcome when it is charged', () => {
      const refused = runner.markOwnRequest(endedLookup(), 'handler')

      const result = runner.accountHandlerFailures(
        [
          {
            topic: topicName,
            partition: 0,
            acquireClock: 0,
            first: '5',
            last: '5',
            error: refused,
          },
        ],
        null
      )

      expect(result.error).toBeInstanceOf(KafkaJSNonRetriableError)
      expect(result.error.cause).toBe(refused.cause)
      expect(lookupOutcomeOf(result.error)).toBe(LOOKUP_OUTCOMES.REFUSED)
    })

    describe('while the fetch loop runs', () => {
      /**
       * Starts a runner whose `eachMessage` records `partition:offset` and holds offset 0 until
       * `release`.
       * @returns {Promise<{ handled: string[], release: () => void }>}
       */
      const startHeld = async (partial = {}) => {
        let release
        const held = new Promise((resolve) => (release = resolve))
        const handled = []
        const eachMessage = jest.fn(async ({ partition: id, message }) => {
          handled.push(`${id}:${message.offset}`)
          if (message.offset === '0') await held
        })
        runner = createTestRunner({ eachBatch: undefined, eachMessage, ...partial })
        runner.scheduleFetchManager = jest.fn()
        wireGroup()
        await runner.start()
        return { handled, release }
      }

      /** The queue and workers the fetch manager gives a runner, over its real `handleBatch`. */
      const queueWith = (workerCount) =>
        createWorkerQueue({
          workers: Array.from({ length: workerCount }, (_, workerId) =>
            createWorker({ handler: (batch) => runner.handleBatch(batch), workerId })
          ),
        })

      const turnsUntil = async (condition) => {
        for (let turns = 0; turns < 500 && !condition(); turns++) {
          await new Promise(setImmediate)
        }
        if (!condition()) throw new Error('the schedule never reached its hold point')
      }

      it.each([1, 2])(
        'with %i worker(s), a refusal recorded while handlers run lets them finish and admits no later message or batch',
        async (workers) => {
          const { handled, release } = await startHeld()
          const queue = queueWith(workers)
          const pushed = queue.push(batchOf(0, 0, 1), batchOf(1, 0, 1)).catch((error) => error)
          await turnsUntil(() => handled.length === workers)

          const refused = refuse()
          release()

          expectFailureOver(await pushed, refused)
          expect(handled).toEqual(workers === 1 ? ['0:0'] : ['0:0', '1:0'])
        }
      )

      it('with auto-commit off, a refusal recorded during the loop heartbeat after a message admits no later message', async () => {
        const { handled } = await startHeld({ autoCommit: false })
        let refused
        // The loop's own heartbeat after the message; another exchange records the refusal meanwhile.
        consumerGroup.heartbeatIdle = jest.fn(() => {
          refused ??= refuse()
          return true
        })

        const failure = await runner.handleBatch(batchOf(0, 5, 6)).catch((error) => error)

        expectFailureOver(failure, refused)
        expect(handled).toEqual(['0:5'])
        expect(consumerGroup.commitOffsetsIfNecessary).not.toHaveBeenCalled()
      })

      it('a refusal recorded while the automatic commit after a message is held admits no later message', async () => {
        const { handled } = await startHeld()
        let releaseCommit
        consumerGroup.commitOffsetsIfNecessary.mockImplementationOnce(
          () => new Promise((resolve) => (releaseCommit = resolve))
        )
        const handling = runner.handleBatch(batchOf(0, 5, 6)).catch((error) => error)
        await turnsUntil(() => releaseCommit !== undefined)

        const refused = refuse()
        releaseCommit()

        expectFailureOver(await handling, refused)
        expect(handled).toEqual(['0:5'])
      })
    })

    describe('through the fetch loop to its crash', () => {
      it("outranks a sibling Fetch's own failure of the same round and is reported through one crash", async () => {
        const refused = endedLookup()
        const sibling = new KafkaJSError('a sibling Fetch failed', { retriable: true })
        // A runner that has not started: the shared one is marked running, which start() skips.
        runner = createTestRunner()
        wireGroup()
        let first = true
        consumerGroup.fetch.mockImplementation(async () => {
          if (!first) return []
          first = false
          refuse(refused)
          throw sibling
        })

        await runner.start()
        // The run settles only once its crash was reported: no later crash can follow.
        await waitFor(() => onCrash.mock.calls.length > 0 && !runner.running)

        expect(runner.consuming).toBe(false)
        expect(onCrash).toHaveBeenCalledTimes(1)
        expectFailureOver(onCrash.mock.calls[0][0], refused)
      })

      it('a refusal recorded while the round waits out its handler retry backoff ends that wait and crashes at once, not after the backoff', async () => {
        jest.useFakeTimers()
        try {
          runner.fetchManager = { start: jest.fn(async () => {}), stop: jest.fn(async () => {}) }
          jest
            .spyOn(runner, 'accountHandlerFailures')
            .mockReturnValueOnce({ error: undefined, delay: 30000, outage: undefined })
          runner.scheduleFetchManager()
          for (let turn = 0; turn < 50 && !runner.cancelHandlerBackoff; turn++) {
            await jest.advanceTimersByTimeAsync(1)
          }
          expect(runner.cancelHandlerBackoff).not.toBeNull()

          const refused = refuse()
          await jest.advanceTimersByTimeAsync(100)

          expect(runner.cancelHandlerBackoff).toBeNull()
          expect(onCrash).toHaveBeenCalledTimes(1)
          expectFailureOver(onCrash.mock.calls[0][0], refused)
        } finally {
          jest.useRealTimers()
        }
      })

      it('a handler that lets its refused heartbeat() reject ends the run through one crash with the refusal', async () => {
        const eachMessage = jest.fn(async ({ heartbeat }) => heartbeat())
        runner = createTestRunner({ eachBatch: undefined, eachMessage })
        wireGroup()
        consumerGroup.getNodeIds.mockReturnValue([1])
        consumerGroup.fetch
          .mockImplementationOnce(async () => [batchOf(0, 5)])
          .mockImplementation(async () => [])
        const refused = refuseNextExchange()

        await runner.start()
        await waitFor(() => onCrash.mock.calls.length > 0 && !runner.running)

        expect(runner.consuming).toBe(false)
        expect(eachMessage).toHaveBeenCalledTimes(1)
        expect(onCrash).toHaveBeenCalledTimes(1)
        expectFailureOver(onCrash.mock.calls[0][0], refused)
      })
    })
  })

  describe('heartbeat after stop', () => {
    it.each(['classic', 'consumer'])(
      'skips the ordinary %s heartbeat once stop is latched',
      async (kind) => {
        consumerGroup.kind = kind
        runner.running = true
        runner.latchStop()

        await expect(runner.heartbeat()).resolves.toBeUndefined()

        expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      }
    )

    it.each(['classic', 'consumer'])(
      'still rejects the %s heartbeat with the retirement reason',
      async (kind) => {
        consumerGroup.kind = kind
        runner.running = true
        const reason = new Error('the run was retired')
        runner.retire(reason)

        await expect(runner.heartbeat()).rejects.toBe(reason)

        expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      }
    )
  })

  describe('a heartbeat the group reports idle', () => {
    it('ends the heartbeat outage without calling the group heartbeat', async () => {
      consumerGroup.heartbeatIdle = jest.fn(() => true)
      runner.running = true
      runner.outages.heartbeat.since = 5

      await expect(runner.heartbeat()).resolves.toBeUndefined()

      expect(consumerGroup.heartbeatIdle).toHaveBeenCalledTimes(1)
      expect(consumerGroup.heartbeatIdle).toHaveBeenCalledWith(3000)
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      expect(runner.outages.heartbeat.since).toBeNull()
    })

    it('still calls the group heartbeat, with the same interval, and rejects with its error when the group reports it not idle', async () => {
      const failure = new Error('the joined heartbeat failed')
      consumerGroup.heartbeatIdle = jest.fn(() => false)
      consumerGroup.heartbeat.mockRejectedValueOnce(failure)
      runner.running = true
      runner.outages.heartbeat.since = 5

      await expect(runner.heartbeat()).rejects.toBe(failure)

      expect(consumerGroup.heartbeat).toHaveBeenCalledTimes(1)
      expect(consumerGroup.heartbeat).toHaveBeenCalledWith(
        expect.objectContaining({ interval: 3000 })
      )
      expect(runner.outages.heartbeat.since).toBe(5)
    })

    it('rejects with the retirement reason before asking the group whether it is idle', async () => {
      consumerGroup.heartbeatIdle = jest.fn(() => true)
      runner.running = true
      runner.outages.heartbeat.since = 5
      const reason = new Error('the run was retired')
      runner.retire(reason)

      await expect(runner.heartbeat()).rejects.toBe(reason)

      expect(consumerGroup.heartbeatIdle).not.toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      expect(runner.outages.heartbeat.since).toBe(5)
    })

    it('does nothing once stop is latched, before asking the group whether it is idle', async () => {
      consumerGroup.heartbeatIdle = jest.fn(() => true)
      runner.running = true
      runner.outages.heartbeat.since = 5
      runner.latchStop()

      await expect(runner.heartbeat()).resolves.toBeUndefined()

      expect(consumerGroup.heartbeatIdle).not.toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
      expect(runner.outages.heartbeat.since).toBe(5)
    })
  })

  describe('pause from "eachMessage" while no heartbeat is due', () => {
    const twoMessages = () =>
      new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [
          { offset: '4', key: '1', value: '2' },
          { offset: '5', key: '3', value: '4' },
        ],
      })

    /** Runs one two-message batch through `eachMessage` and returns the offsets it was handed. */
    const deliveredOffsets = async (eachMessage) => {
      runner = createTestRunner({ eachBatch: undefined, eachMessage })
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(twoMessages())
      return eachMessage.mock.calls.map(([{ message }]) => message.offset)
    }

    beforeEach(() => {
      const paused = new Set()
      consumerGroup.heartbeatIdle = jest.fn(() => true)
      consumerGroup.pause = jest.fn((topicPartitions) => {
        for (const { topic, partitions } of topicPartitions) {
          for (const p of partitions) paused.add(`${topic}|${p}`)
        }
      })
      consumerGroup.isPaused = jest.fn((topic, p) => paused.has(`${topic}|${p}`))
    })

    it('delivers both messages when the handler does not pause', async () => {
      const offsets = await deliveredOffsets(jest.fn(async () => {}))

      expect(offsets).toEqual(['4', '5'])
      expect(consumerGroup.heartbeatIdle).toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
    })

    it('stops before the second message when the handler pauses synchronously', async () => {
      const offsets = await deliveredOffsets(
        jest.fn(async ({ pause }) => {
          pause()
        })
      )

      expect(offsets).toEqual(['4'])
      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.heartbeatIdle).toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
    })

    it('stops before the second message when the handler pauses after an awaited operation', async () => {
      const offsets = await deliveredOffsets(
        jest.fn(async ({ pause }) => {
          await new Promise((resolve) => setImmediate(resolve))
          pause()
        })
      )

      expect(offsets).toEqual(['4'])
      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.heartbeatIdle).toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
    })
  })

  describe('when the group is rebalancing before the new consumer has joined', () => {
    it('recovers from rebalance in progress and re-join the group', async () => {
      consumerGroup.sync
        .mockImplementationOnce(() => {
          throw rebalancingError()
        })
        .mockImplementationOnce(() => {
          throw rebalancingError()
        })
        .mockImplementationOnce(() => true)

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      expect(runner.scheduleFetchManager).toHaveBeenCalled()
      expect(onCrash).not.toHaveBeenCalled()
    })
  })

  it('should "commit" offsets during fetch', async () => {
    const batch = new Batch(topicName, 0, {
      partition,
      highWatermark: 5,
      messages: [{ offset: 4, key: '1', value: '2' }],
    })

    runner.scheduleFetchManager = jest.fn()
    await runner.start()
    await runner.handleBatch(batch) // Manually fetch for test
    expect(eachBatch).toHaveBeenCalled()
    expect(consumerGroup.commitOffsets).toHaveBeenCalled()
    expect(onCrash).not.toHaveBeenCalled()
  })

  describe('"eachBatch" callback', () => {
    it('allows providing offsets to "commitOffsetIfNecessary"', async () => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batch) // Manually fetch for test

      expect(eachBatch).toHaveBeenCalledWith(
        expect.objectContaining({
          commitOffsetsIfNecessary: expect.any(Function),
        })
      )

      const { commitOffsetsIfNecessary } = eachBatch.mock.calls[0][0] // Access the callback

      // Clear state
      consumerGroup.commitOffsetsIfNecessary.mockClear()
      consumerGroup.commitOffsets.mockClear()

      // No offsets provided
      await commitOffsetsIfNecessary()
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(0)

      // Clear state
      consumerGroup.commitOffsetsIfNecessary.mockClear()
      consumerGroup.commitOffsets.mockClear()

      // Provide offsets
      const offsets = {
        topics: [{ topic: topicName, partitions: [{ offset: '1', partition: 0 }] }],
      }

      await commitOffsetsIfNecessary(offsets)
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(0)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledWith(offsets, {
        guard: expect.any(Function),
        refuseHeld: expect.any(Function),
      })
    })

    it('pauses the partition of the batch through "pause", and resumes it through what it returns', async () => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })
      consumerGroup.pause = jest.fn()
      consumerGroup.resume = jest.fn()
      let resume
      eachBatch.mockImplementation(async ({ pause }) => {
        resume = pause()
      })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batch)

      const entry = [{ topic: topicName, partitions: [partition] }]
      expect(consumerGroup.pause).toHaveBeenCalledWith(entry)
      expect(consumerGroup.resume).not.toHaveBeenCalled()

      resume()
      expect(consumerGroup.resume).toHaveBeenCalledWith(entry)
    })
  })

  describe('when eachBatchAutoResolve is set to false', () => {
    beforeEach(() => {
      runner = createTestRunner({ eachBatchAutoResolve: false })
      runner.scheduleFetchManager = jest.fn()
    })

    it('does not call resolveOffset with the last offset', async () => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })

      await runner.start()
      await runner.handleBatch(batch)
      expect(onCrash).not.toHaveBeenCalled()
      expect(consumerGroup.resolveOffset).not.toHaveBeenCalled()
    })
  })

  describe('when autoCommit is set to false', () => {
    let eachBatchCallUncommittedOffsets

    beforeEach(() => {
      eachBatchCallUncommittedOffsets = jest.fn(async ({ uncommittedOffsets }) => {
        uncommittedOffsets()
      })

      runner = createTestRunner({ autoCommit: false, eachBatch: eachBatchCallUncommittedOffsets })
      runner.scheduleFetchManager = jest.fn(() => runner.consume())
    })

    it('should not commit offsets during fetch', async () => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batch) // Manually fetch for test

      expect(consumerGroup.commitOffsets).not.toHaveBeenCalled()
      expect(consumerGroup.commitOffsetsIfNecessary).not.toHaveBeenCalled()
      expect(eachBatchCallUncommittedOffsets).toHaveBeenCalled()
      expect(consumerGroup.uncommittedOffsets).toHaveBeenCalled()

      expect(onCrash).not.toHaveBeenCalled()
    })
  })

  it('calls onCrash for any other errors', async () => {
    const unknownError = new KafkaJSProtocolError(createErrorFromCode(UNKNOWN))
    consumerGroup.joinAndSync
      .mockImplementationOnce(() => {
        throw unknownError
      })
      .mockImplementationOnce(() => true)

    runner.scheduleFetchManager = jest.fn()
    await runner.start()

    await waitFor(() => onCrash.mock.calls.length > 0)

    expect(runner.scheduleFetchManager).not.toHaveBeenCalled()
    expect(onCrash).toHaveBeenCalledWith(unknownError)
  })

  it('crashes on KafkaJSNotImplemented errors', async () => {
    const notImplementedError = new KafkaJSNotImplemented('not implemented')
    consumerGroup.fetch.mockImplementationOnce(() => Promise.reject(notImplementedError))

    await runner.start()

    await waitFor(() => onCrash.mock.calls.length > 0)
    expect(onCrash).toHaveBeenCalledWith(notImplementedError)
  })

  it('crashes once the retries are spent when every Fetch round is refused with a retriable error', async () => {
    runner = createTestRunner({ retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 } })
    const refusal = new KafkaJSError(
      'Fetch response carries session id 43, which cannot answer session 42 at epoch 1',
      { retriable: true }
    )
    consumerGroup.fetch.mockImplementation(() => Promise.reject(refusal))

    await runner.start()

    await waitFor(() => onCrash.mock.calls.length > 0)
    expect(onCrash.mock.calls[0][0]).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
    expect(onCrash.mock.calls[0][0]).toMatchObject({ message: refusal.message, cause: refusal })
  })

  it('retries a fetch loop failure in place after the client retry.maxTotalTime has passed', async () => {
    runner = createTestRunner({ retry: { maxTotalTime: 1, retries: 3, initialRetryTime: 5 } })
    runner.running = true

    let attempts = 0
    runner.fetchManager = {
      start: jest.fn(async () => {
        attempts += 1
        if (attempts === 1) {
          await sleep(10)
          throw new Error('fetch loop failed')
        }
        runner.running = false
      }),
      stop: jest.fn(async () => {}),
    }

    runner.scheduleFetchManager()
    await waitFor(() => !runner.consuming)

    expect(runner.fetchManager.start).toHaveBeenCalledTimes(2)
    expect(onCrash).not.toHaveBeenCalled()
  })

  describe('commitOffsets', () => {
    let offsets

    beforeEach(async () => {
      offsets = { topics: [{ topic: topicName, partitions: [{ offset: '1', partition }] }] }

      consumerGroup.joinAndSync.mockClear()
      consumerGroup.commitOffsetsIfNecessary.mockClear()
      consumerGroup.commitOffsets.mockClear()
    })

    it('does not retry a commit the group reports as not implemented', async () => {
      const error = new KafkaJSNotImplemented('not implemented')
      consumerGroup.commitOffsets.mockRejectedValue(error)
      await runner.start()
      await expect(runner.commitOffsets(offsets)).rejects.toBe(error)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1)
    })

    it('should commit offsets while running', async () => {
      await runner.start()
      await runner.commitOffsets(offsets)

      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(0)
      expect(consumerGroup.commitOffsets.mock.calls.length).toBeGreaterThanOrEqual(1)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledWith(offsets, {
        claim: { token: expect.any(Number), release: expect.any(Function) },
        guard: expect.any(Function),
        refuseHeld: expect.any(Function),
      })
    })

    it('gives up with KafkaJSDeliveryTimeout once the client retry.maxTotalTime has passed', async () => {
      const error = new Error('commit failed')
      runner = createTestRunner({ retry: { maxTotalTime: 1, retries: 3, initialRetryTime: 5 } })
      runner.running = true
      consumerGroup.commitOffsets.mockImplementation(async () => {
        await sleep(10)
        throw error
      })

      const rejection = await runner.commitOffsets(offsets).catch((e) => e)

      expect(rejection).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(rejection.cause).toBe(error)
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1)
    })

    it('should throw when group is rebalancing', async () => {
      const error = rebalancingError()
      consumerGroup.commitOffsets.mockImplementationOnce(() => {
        throw error
      })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()

      consumerGroup.joinAndSync.mockClear()

      await expect(runner.commitOffsets(offsets)).rejects.toThrow(error.message)
    })

    it('correctly catch exceptions in parallel "eachBatch" processing', async () => {
      runner = createTestRunner({
        eachBatchAutoResolve: false,
        eachBatch: async () => {
          throw new Error('Error while processing batches in parallel')
        },
        concurrency: 10,
        retry: { retries: 0 },
      })

      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })

      const longRunningRequest = () =>
        new Promise((resolve) => {
          setTimeout(() => resolve([]), 100)
        })

      consumerGroup.fetch
        .mockImplementationOnce(longRunningRequest)
        .mockImplementationOnce(async () => [batch])

      await runner.start()

      await waitFor(() => onCrash.mock.calls.length > 0)
      await expect(onCrash).toHaveBeenCalledWith(expect.any(KafkaJSNumberOfRetriesExceeded))
    })

    it('correctly catch exceptions in parallel "heartbeat" processing', async () => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [{ offset: 4, key: '1', value: '2' }],
      })

      const longRunningRequest = () =>
        new Promise((resolve) => {
          setTimeout(() => resolve([]), 100)
        })

      const error = new Error('Error while processing heartbeats in parallel')
      consumerGroup.heartbeat = async () => {
        throw error
      }

      consumerGroup.fetch
        .mockImplementation(longRunningRequest)
        .mockImplementationOnce(async () => [batch])

      await runner.start()

      await waitFor(() => onCrash.mock.calls.length > 0)
      expect(onCrash).toHaveBeenCalledWith(error)
    })

    it('should ignore request errors from fetch on stopped consumer', async () => {
      const rejectedRequest = () =>
        new Promise((resolve, reject) => {
          setTimeout(() => reject(new Error('Failed or manually rejected request')), 10)
        })

      consumerGroup.fetch
        .mockImplementationOnce(rejectedRequest)
        .mockImplementationOnce(async () => {
          await sleep(10)
          return []
        })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      runner.running = false

      await runner.fetch()
    })
  })
  describe('batch debug logging', () => {
    const batchOf = (messages) => new Batch(topicName, 0, { partition, highWatermark: 5, messages })

    beforeEach(async () => {
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
    })

    it('records how a batch with messages was handled', async () => {
      jest.spyOn(runner.logger, 'debugEnabled').mockReturnValue(true)
      const debug = jest.spyOn(runner.logger, 'debug')

      await runner.handleBatch(batchOf([{ offset: 4, key: '1', value: '2' }]))

      expect(debug).toHaveBeenCalledWith('Batch', {
        topic: topicName,
        partition,
        fetchedOffset: 0,
        rawMessages: 1,
        withinOffset: 1,
        messages: 1,
        firstOffset: 4,
        lastOffset: 4,
        branch: 'processed',
      })
    })

    it('distinguishes an empty batch from one emptied by filtering', async () => {
      jest.spyOn(runner.logger, 'debugEnabled').mockReturnValue(true)
      const debug = jest.spyOn(runner.logger, 'debug')

      await runner.handleBatch(batchOf([]))
      await runner.handleBatch(batchOf([{ offset: 4, isControlRecord: true }]))

      expect(debug).toHaveBeenCalledWith(
        'Batch',
        expect.objectContaining({ rawMessages: 0, messages: 0, branch: 'empty' })
      )
      expect(debug).toHaveBeenCalledWith(
        'Batch',
        expect.objectContaining({
          rawMessages: 1,
          withinOffset: 1,
          messages: 0,
          branch: 'empty-due-to-filtering',
        })
      )
    })

    it('does not build the payload at the default level', async () => {
      jest.spyOn(runner.logger, 'debugEnabled').mockReturnValue(false)
      const debug = jest.spyOn(runner.logger, 'debug')

      await runner.handleBatch(batchOf([{ offset: 4, key: '1', value: '2' }]))

      expect(debug).not.toHaveBeenCalledWith('Batch', expect.anything())
    })
  })

  describe('when the assignment is dropped while the handler runs', () => {
    const batchWithEpoch = (assignmentEpoch) => {
      const batch = new Batch(topicName, 0, {
        partition,
        highWatermark: 5,
        messages: [
          { offset: 4, key: '1', value: '2' },
          { offset: 5, key: '3', value: '4' },
        ],
      })
      batch.assignmentEpoch = assignmentEpoch
      return batch
    }

    it('does not commit for a batch whose epoch moved on while "eachBatch" ran', async () => {
      eachBatch.mockImplementation(async () => {
        consumerGroup.assignmentEpoch += 1
      })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batchWithEpoch(0))

      expect(eachBatch).toHaveBeenCalled()
      expect(consumerGroup.commitOffsets).not.toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
    })

    it('commits for a batch whose epoch is still current', async () => {
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batchWithEpoch(0))

      expect(eachBatch).toHaveBeenCalled()
      expect(consumerGroup.commitOffsets).toHaveBeenCalled()
    })

    it('refuses the per-batch commit when the epoch moves while it is in flight', async () => {
      let refusal = null
      consumerGroup.commitOffsets.mockImplementation(async (offsets, { guard }) => {
        consumerGroup.assignmentEpoch += 1
        refusal = guard()
      })
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batchWithEpoch(0))

      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1)
      expect(consumerGroup.commitOffsets.mock.calls[0][1].auto).toBe(true)
      expect(refusal).toBeInstanceOf(KafkaJSCommitFailedError)
      expect(refusal.message).toBe('The handler outlived its assignment')
    })

    it('fences the per-batch commit by the membership once its ownership is lost', async () => {
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batchWithEpoch(0))
      const lost = new Error('the membership was lost')
      consumerGroup.ownership = { token: () => 7, refusal: (token) => (token === 7 ? lost : null) }

      try {
        expect(consumerGroup.commitOffsets.mock.calls[0][1].guard()).toBe(lost)
      } finally {
        delete consumerGroup.ownership
      }
    })

    it('stops "eachMessage" after the message it was inside, resolving only that offset', async () => {
      const eachMessage = jest.fn(async () => {
        consumerGroup.assignmentEpoch += 1
      })
      runner = createTestRunner({ eachBatch: undefined, eachMessage })

      runner.scheduleFetchManager = jest.fn()
      await runner.start()
      await runner.handleBatch(batchWithEpoch(0))

      expect(eachMessage).toHaveBeenCalledTimes(1)
      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.commitOffsetsIfNecessary).not.toHaveBeenCalled()
      expect(consumerGroup.commitOffsets).not.toHaveBeenCalled()
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled()
    })
  })

  describe('stop', () => {
    it('stops the fetch manager before waiting for a background rebalance round', async () => {
      const calls = []
      runner.fetchManager = {
        start: jest.fn(async () => {}),
        stop: jest.fn(async () => {
          calls.push('fetchManager.stop')
        }),
      }
      runner.rebalanceCoordinator = {
        clearVerdict: jest.fn(),
        notifyStopRequested: jest.fn(),
        idle: jest.fn(async () => {
          calls.push('rebalanceCoordinator.idle')
          // The round is only reachable if a fetch issued in this window returns instead of
          // spinning the loop it belongs to.
          await expect(runner.fetch(1)).resolves.toEqual([])
        }),
      }

      runner.running = true
      await runner.stop()

      expect(calls).toEqual(['fetchManager.stop', 'rebalanceCoordinator.idle'])
      expect(consumerGroup.leave).toHaveBeenCalled()

      runner = null
    })
  })

  describe('Fetch sessions', () => {
    it('closes them after the fetchers stopped, within the stop scope, before the leave', async () => {
      const calls = []
      const runner = createTestRunner()
      runner.fetchManager = {
        start: jest.fn(async () => {}),
        stop: jest.fn(async () => calls.push('fetchManager.stop')),
      }
      consumerGroup.closeFetchSessions = jest.fn(async () => calls.push('closeFetchSessions'))
      consumerGroup.leave = jest.fn(async () => calls.push('leave'))
      const operation = new ConsumerOperation({ deadlineAt: performance.now() + 60000 })
      runner.running = true

      await runner.stop(undefined, operation)
      operation.finish()

      expect(calls).toEqual(['fetchManager.stop', 'closeFetchSessions', 'leave'])
      const [scope] = consumerGroup.closeFetchSessions.mock.calls[0]
      expect(scope).toEqual({ deadlineAt: operation.deadlineAt, guard: runner.stopScope.guard })
    })

    it('passes no finite deadline when the stop has none, and still closes', async () => {
      const runner = createTestRunner()
      runner.running = true

      await runner.stop()

      const [scope] = consumerGroup.closeFetchSessions.mock.calls[0]
      expect(scope.deadlineAt).toBe(Infinity)
    })

    it('starts no close while a fetcher still holds the stop, and still ends the stop', async () => {
      const runner = createTestRunner()
      runner.fetchManager = { start: jest.fn(), stop: jest.fn(() => new Promise(() => {})) }
      const operation = new ConsumerOperation({ deadlineAt: performance.now() + 20 })
      runner.running = true

      await runner.stop(undefined, operation)
      operation.finish()

      expect(consumerGroup.closeFetchSessions).not.toHaveBeenCalled()
      expect(consumerGroup.leave).not.toHaveBeenCalled()
    })

    it('retires them locally and sends nothing when a forced close retires the run', () => {
      const runner = createTestRunner()
      runner.running = true

      runner.retire(new Error('forced'))
      runner.retire(new Error('again'))

      expect(consumerGroup.retireFetchSessions).toHaveBeenCalledTimes(1)
      expect(consumerGroup.retireCoordinatorLookup.mock.calls).toEqual([[new Error('forced')]])
      expect(consumerGroup.closeFetchSessions).not.toHaveBeenCalled()
    })
  })

  describe('Consumer > Runner > the consumer group protocol', () => {
    const asConsumerProtocol = () => {
      consumerGroup.kind = 'consumer'
      consumerGroup.rebalanceProtocol = jest.fn(() => 'cooperative')
      consumerGroup.heartbeatInterval = jest.fn(() => 500)
    }

    it('tells the membership to stop before it cancels the heartbeat chain', async () => {
      asConsumerProtocol()
      const order = []
      consumerGroup.onStopRequested = jest.fn(() => order.push('onStopRequested'))
      const runner = createTestRunner()
      runner.running = true
      jest
        .spyOn(runner.heartbeatManager, 'stop')
        .mockImplementation(() => order.push('managerStop'))

      await runner.stop()

      expect(order).toEqual(['onStopRequested', 'managerStop'])
    })

    // The reconciliation chain `stop()` awaits can still reach `requestTick()` through an
    // acknowledgement or a coordinator move. Before the shutdown latch that armed a fresh chain,
    // so heartbeats kept going out after LeaveGroup and the timer held the process open.
    it('leaves no armed heartbeat chain, whatever asks for one after stop()', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true

      await runner.stop()

      expect(runner.heartbeatManager.isRunning()).toBe(false)

      runner.heartbeatManager.requestTick()
      runner.heartbeatManager.ensureStarted()
      runner.heartbeatManager.requestTick()

      expect(runner.heartbeatManager.isRunning()).toBe(false)
      expect(runner.heartbeatManager.handle).toBeNull()
    })

    it('leaves the group on stop for a static consumer-protocol member', async () => {
      asConsumerProtocol()
      consumerGroup.groupInstanceId = 'instance-1'
      const runner = createTestRunner()
      runner.running = true

      await runner.stop()

      expect(consumerGroup.leave).toHaveBeenCalledTimes(1)
      expect(consumerGroup.memberId).toEqual('test-member')
    })

    it('keeps the classic static rule: no leave, member id cleared', async () => {
      consumerGroup.groupInstanceId = 'instance-1'
      const runner = createTestRunner()
      runner.running = true

      await runner.stop()

      expect(consumerGroup.leave).not.toHaveBeenCalled()
      expect(consumerGroup.memberId).toBeNull()
    })

    it.each(['classic', 'consumer'])('handles heartbeat authorization under %s', async (kind) => {
      consumerGroup.kind = kind
      runner.running = true
      const error = new KafkaJSProtocolError(createErrorFromCode(29))
      consumerGroup.heartbeat.mockRejectedValue(error)
      if (kind === 'consumer') await expect(runner.heartbeat()).resolves.toBeUndefined()
      else await expect(runner.heartbeat()).rejects.toBe(error)
      expect(consumerGroup.onMembershipError).not.toHaveBeenCalled()
      expect(onCrash).not.toHaveBeenCalled()
    })

    it('heartbeats at the membership interval', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true

      await runner.heartbeat()

      expect(consumerGroup.heartbeat).toHaveBeenCalledWith({
        interval: 500,
        guard: expect.any(Function),
        onAccepted: expect.any(Function),
        onRefused: expect.any(Function),
      })
    })

    it('routes every LOST verdict into the membership state machine, before the round', async () => {
      asConsumerProtocol()
      const order = []
      consumerGroup.onMembershipError = jest.fn(() => order.push('onMembershipError'))
      const runner = createTestRunner()
      runner.running = true
      jest
        .spyOn(runner.rebalanceCoordinator, 'runRound')
        .mockImplementation(async () => order.push('runRound'))

      const fenced = new KafkaJSProtocolError(createErrorFromCode(110))
      await runner.handleRebalanceError({ kind: 'lost', reason: 'fenced', error: fenced })

      expect(consumerGroup.onMembershipError).toHaveBeenCalledWith(fenced)
      expect(order).toEqual(['onMembershipError', 'runRound'])
    })

    it('does not route a REVOKED verdict into the state machine', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true
      jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      await runner.handleRebalanceError({
        kind: 'revoked',
        reason: 'assignment-changed',
        error: new Error('assignment changed'),
      })

      expect(consumerGroup.onMembershipError).not.toHaveBeenCalled()
    })

    // The member epoch must survive until rebalance() step 0 consumes the verdict: zeroing it here
    // would make the fenced member skip step 0 and stall silently.
    it('does not reset the generation locally on a lost verdict', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true
      jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      await runner.handleRebalanceError({
        kind: 'lost',
        reason: 'fenced',
        error: new KafkaJSProtocolError(createErrorFromCode(110)),
      })

      expect(consumerGroup.resetGenerationLocally).not.toHaveBeenCalled()
      expect(consumerGroup.discardUncommittedOffsets).toHaveBeenCalledTimes(1)
    })

    // The cooperative branch is reached because rebalanceProtocol() answers COOPERATIVE, which is
    // what keeps every KIP-848 round incremental rather than stop-the-world.
    it('never quiesces the world for a consumer-protocol revocation', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true
      const fetchManagerStop = jest.spyOn(runner.fetchManager, 'stop')
      jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      await runner.handleRebalanceError({
        kind: 'revoked',
        reason: 'assignment-changed',
        error: new Error('assignment changed'),
      })

      expect(fetchManagerStop).not.toHaveBeenCalled()
      expect(runner.quiescing).toBe(false)
    })

    it('abandons and rethrows a fatal membership error without a round', async () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      runner.running = true
      const abandon = jest.spyOn(runner.rebalanceCoordinator, 'abandon')
      const runRound = jest.spyOn(runner.rebalanceCoordinator, 'runRound')

      const fatal = new KafkaJSProtocolError(createErrorFromCode(112))
      await expect(
        runner.handleRebalanceError({ kind: 'lost', reason: 'fenced', error: fatal })
      ).rejects.toMatchObject({ code: 112 })

      expect(abandon).toHaveBeenCalledWith('lost')
      expect(runRound).not.toHaveBeenCalled()
    })

    // The fatal-membership rule is CONSUMER-ONLY: a classic consumer's handling of the same codes
    // is unchanged, so it rejoins rather than dying.
    it('leaves a classic member on the rejoin path for the same code', async () => {
      const runner = createTestRunner()
      runner.running = true
      const abandon = jest.spyOn(runner.rebalanceCoordinator, 'abandon')
      const runRound = jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      await runner.handleRebalanceError({
        kind: 'lost',
        reason: 'lost',
        error: new KafkaJSProtocolError(createErrorFromCode(81)),
      })

      expect(abandon).not.toHaveBeenCalled()
      expect(runRound).toHaveBeenCalledWith('lost', 'lost')
    })

    it('keeps the member id across a consumer-protocol stop, and clears it for a classic one', async () => {
      asConsumerProtocol()
      const consumerRunner = createTestRunner()
      consumerRunner.running = true

      await consumerRunner.stop()
      expect(consumerGroup.memberId).toEqual('test-member')

      consumerGroup.kind = 'classic'
      consumerGroup.memberId = 'test-member'
      consumerGroup.groupInstanceId = 'instance-1'
      const classicRunner = createTestRunner()
      classicRunner.running = true

      await classicRunner.stop()
      expect(consumerGroup.memberId).toBeNull()
    })

    it('fetches with the node id alone, exactly as it always has', async () => {
      const runner = createTestRunner()
      runner.running = true

      await runner.fetch(1)

      expect(consumerGroup.fetch).toHaveBeenCalledWith(1)
    })

    // At OffsetCommit v9 the broker answers a deleted group with GROUP_ID_NOT_FOUND (69)
    // where v8 answered ILLEGAL_GENERATION (22). A classic consumer must rejoin either way.
    it('rejoins on a commit answered 69, exactly as it does on a 22', async () => {
      const runner = createTestRunner()
      runner.running = true
      const runRound = jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      const verdictFor = (code) =>
        runner.toVerdict(stampOffsetCommit(new KafkaJSProtocolError(createErrorFromCode(code))))

      expect(verdictFor(69)).toMatchObject({ kind: 'lost', reason: 'lost' })
      expect(verdictFor(69).kind).toEqual(verdictFor(22).kind)
      expect(verdictFor(69).reason).toEqual(verdictFor(22).reason)

      await runner.handleRebalanceError(verdictFor(69))

      expect(runRound).toHaveBeenCalledWith('lost', 'lost')
      expect(consumerGroup.discardUncommittedOffsets).toHaveBeenCalled()
      // The member id is still this member's; only the group is gone.
      expect(consumerGroup.memberId).toEqual('test-member')
    })

    it('still crashes on an unstamped 69, which no commit produced', async () => {
      const runner = createTestRunner()
      runner.running = true
      const error = new KafkaJSProtocolError(createErrorFromCode(69))

      expect(runner.toVerdict(error)).toMatchObject({ kind: null, reason: null })
      await expect(runner.handleRebalanceError(error)).rejects.toMatchObject({ code: 69 })
    })

    // The two places the runner clears the member id are here and in `stop()`; a classic member
    // needs a fresh one only when the coordinator did not recognise the old one.
    it('asks for a fresh member id only for an unrecognized one', async () => {
      const runner = createTestRunner()
      runner.running = true
      jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()

      await runner.handleRebalanceError({
        kind: 'lost',
        reason: 'lost',
        error: new KafkaJSProtocolError(createErrorFromCode(22)),
      })

      expect(consumerGroup.memberId).toEqual('test-member')

      await runner.handleRebalanceError({
        kind: 'lost',
        reason: 'lost',
        error: new KafkaJSProtocolError(createErrorFromCode(25)),
      })

      expect(consumerGroup.memberId).toBeNull()
    })

    it('forgets the member id on behalf of the membership the answer was sent under', async () => {
      expect(typeof stampMembership).toBe('function')
      const runner = createTestRunner()
      runner.running = true
      jest.spyOn(runner.rebalanceCoordinator, 'runRound').mockResolvedValue()
      const forget = jest.spyOn(consumerGroup, 'forgetMemberId')
      const answered = stampMembership(new KafkaJSProtocolError(createErrorFromCode(25)), 7)

      await runner.handleRebalanceError({ kind: 'lost', reason: 'lost', error: answered })

      expect(forget).toHaveBeenCalledWith(7)
    })

    it('classifies a bare fetch-path error with the membership kind', () => {
      asConsumerProtocol()
      const runner = createTestRunner()
      const fenced = new KafkaJSProtocolError(createErrorFromCode(110))

      expect(runner.toVerdict(fenced)).toMatchObject({ kind: 'lost', reason: 'fenced' })
    })
  })

  describe('Consumer > Runner > the prefetch knob', () => {
    it('stores maxPrefetchBatches without wiring it to anything', () => {
      const runner = createTestRunner({ maxPrefetchBatches: 1 })

      expect(runner.maxPrefetchBatches).toEqual(1)
      expect(runner.isFullyResolved).toBeUndefined()
      expect(runner.isPrefetchStale).toBeUndefined()
    })

    // The lambda the fetch manager is handed, not `Runner#fetch`: the manager destructures a fixed
    // option set, so anything the runner adds here would be dropped without a signal.
    it('hands the fetch manager only the options it destructures', () => {
      let mockManagerOptions

      jest.isolateModules(() => {
        jest.doMock('../fetchManager', () => (options) => {
          mockManagerOptions = options
          return { start: jest.fn(async () => {}), stop: jest.fn(async () => {}) }
        })

        const IsolatedRunner = require('../runner')
        const isolated = new IsolatedRunner({
          consumerGroup,
          onCrash,
          instrumentationEmitter,
          logger: newLogger(),
          eachBatch,
          concurrency: 1,
          heartbeatInterval: 3000,
          maxPollInterval: 300000,
          maxPrefetchBatches: 1,
        })
        isolated.running = true
      })

      expect(Object.keys(mockManagerOptions).sort()).toEqual([
        'concurrency',
        'fetch',
        'getNodeIds',
        'handler',
        'logger',
        'onPartitionRelease',
        'onRetire',
        'retryDelay',
      ])
    })
  })

  describe('close, quiescence and crash edges', () => {
    const roundOf = (guard = () => null, wait = (work) => work()) => ({
      guard,
      wait,
      retire: jest.fn(),
      roundDeadlineAt: performance.now() + 1000,
    })

    it('counts a handler batch down by its ownership key and wakes every waiter', () => {
      const check = jest.fn()
      runner.hookHandlers = new Map([
        ['t|0', 2],
        ['owned', 1],
      ])
      runner.hookWaiters = new Set([check])
      runner.endHookBatch({ topic: 't', partition: 0 })
      expect(runner.hookHandlers.get('t|0')).toBe(1)
      runner.endHookBatch({ topic: 't', partition: 0 })
      runner.endHookBatch({ ownershipKey: 'owned' })
      expect([...runner.hookHandlers.keys()]).toEqual([])
      expect(check).toHaveBeenCalledTimes(3)
      runner.hookHandlers = undefined
      runner.hookWaiters = undefined
      expect(() => runner.endHookBatch({ topic: 't', partition: 0 })).not.toThrow()
    })

    it('wakes the quiescence waiters when the run is retired', () => {
      const check = jest.fn()
      runner.hookWaiters = new Set([check])
      runner.retire(new Error('forced close'))
      expect(check).toHaveBeenCalledTimes(1)
      expect(consumerGroup.retireFetchSessions).toHaveBeenCalledTimes(1)
    })

    it('stops the fetch manager so no fetcher spins after a forced close', () => {
      const runner = createTestRunner()
      runner.fetchManager = { start: jest.fn(), stop: jest.fn(() => Promise.resolve()) }
      runner.running = true

      runner.retire(new Error('forced close'))
      runner.retire(new Error('again'))

      expect(runner.fetchManager.stop).toHaveBeenCalledTimes(1)
    })

    it('returns the retirement reason as the commit refusal of a retired run', () => {
      const reason = new Error('forced close')
      runner.retirement = reason
      expect(runner.commitRefusal()).toBe(reason)
    })

    it('does not start a run that is already running', async () => {
      runner.running = true
      await runner.start()
      expect(consumerGroup.startIdleWait).not.toHaveBeenCalled()
    })

    it('logs a crash handler that fails and still shuts the heartbeat down', async () => {
      consumerGroup.connect.mockRejectedValue(new Error('connect failed'))
      onCrash.mockRejectedValue(new Error('crash handler failed'))
      const error = jest.spyOn(runner.logger, 'error')
      await expect(runner.start()).resolves.toBeUndefined()
      expect(error).toHaveBeenCalledWith(
        'Crash handler failed',
        expect.objectContaining({ error: 'crash handler failed', cause: 'connect failed' })
      )
    })

    it('crashes a manual run whose local apply fails for another reason', async () => {
      consumerGroup.kind = 'manual'
      consumerGroup.applyManualAssignment = jest.fn().mockRejectedValue(new Error('apply failed'))
      await runner.start()
      expect(onCrash).toHaveBeenCalledWith(expect.objectContaining({ message: 'apply failed' }))
    })

    it('removes the stop waiter of a consumer that finishes, and of a close that is retired', async () => {
      runner.consuming = true
      const done = runner.waitForConsumer()
      runner.emit('consuming-stop')
      await done

      let retire
      const operation = { register: jest.fn((callback) => (retire = callback)) }
      runner.waitForConsumer(operation)
      const before = runner.listenerCount('consuming-stop')
      retire()
      expect(runner.listenerCount('consuming-stop')).toBe(before - 1)
      expect(operation.register).toHaveBeenCalledTimes(1)
      runner.consuming = false
    })

    it('refuses a quiescence wait whose round was already retired', async () => {
      const refusal = new Error('round retired')
      const busy = jest.fn(() => true)
      await expect(
        runner.awaitQuiescence(busy, {
          deadlineAt: performance.now() + 1000,
          identity: { round: roundOf(() => refusal) },
        })
      ).rejects.toBe(refusal)
      expect(busy).not.toHaveBeenCalled()
    })

    it('rejects a quiescence wait when the round is retired while it waits', async () => {
      const refusal = new Error('round retired')
      let calls = 0
      const round = roundOf(() => (++calls > 1 ? refusal : null))
      await expect(
        runner.awaitQuiescence(() => true, {
          deadlineAt: performance.now() + 1000,
          identity: { round },
        })
      ).rejects.toBe(refusal)
      expect(runner.hookWaiters.size).toBe(0)
    })

    it('refuses a quiescence that completes in a round retired meanwhile', async () => {
      const refusal = new Error('round retired')
      let retired = false
      let busy = true
      const round = roundOf(
        () => (retired ? refusal : null),
        async (work) => {
          const pending = work()
          busy = false
          for (const check of runner.hookWaiters) check()
          await pending
          retired = true
        }
      )
      await expect(
        runner.awaitQuiescence(() => busy, {
          deadlineAt: performance.now() + 1000,
          identity: { round },
        })
      ).rejects.toBe(refusal)
    })

    it('rethrows the wait failure of a round that holds no refusal', async () => {
      const failure = new Error('wait failed')
      const round = roundOf(
        () => null,
        async () => {
          throw failure
        }
      )
      await expect(
        runner.awaitQuiescence(() => true, {
          deadlineAt: performance.now() + 1000,
          identity: { round },
        })
      ).rejects.toBe(failure)
    })

    it('expires a quiescence once even when the round reports its own join deadline later', async () => {
      jest.useFakeTimers()
      let now = 0
      jest.spyOn(performance, 'now').mockImplementation(() => now)
      try {
        const lose = jest.fn()
        consumerGroup.ownership = { lose }
        const deadlineError = Object.assign(new Error('join deadline'), {
          type: 'JOIN_DEADLINE_EXCEEDED',
        })
        let release
        const released = new Promise((resolve) => (release = resolve))
        let roundFailed = false
        const round = roundOf(
          () => null,
          async (work) => {
            work().catch(() => {})
            await released
            roundFailed = true
            throw deadlineError
          }
        )
        const outcome = runner
          .awaitQuiescence(() => true, { deadlineAt: 20, identity: { round, membership: 3 } })
          .catch((error) => error)
        now = 20
        await jest.advanceTimersByTimeAsync(20)
        expect(lose).toHaveBeenCalledTimes(1)
        expect(roundFailed).toBe(false)
        release()
        expect(await outcome).toMatchObject({ reason: 'timeout' })
        expect(roundFailed).toBe(true)
        expect(lose).toHaveBeenCalledTimes(1)
        expect(round.retire).toHaveBeenCalledTimes(1)
      } finally {
        jest.restoreAllMocks()
        jest.useRealTimers()
      }
    })

    it('settles on an early timer callback once the handlers are no longer busy', async () => {
      jest.useFakeTimers()
      jest.spyOn(performance, 'now').mockImplementation(() => 0)
      try {
        let busy = true
        const baseline = jest.getTimerCount()
        let outcome = 'pending'
        const done = runner
          .awaitQuiescence(() => busy, {
            deadlineAt: 20,
            identity: { round: roundOf() },
          })
          .then(
            () => (outcome = 'resolved'),
            (error) => (outcome = error)
          )
        busy = false
        await jest.advanceTimersByTimeAsync(20)
        expect(outcome).toBe('resolved')
        await done
        expect(runner.hookWaiters.size).toBe(0)
        expect(jest.getTimerCount()).toBe(baseline)
      } finally {
        jest.restoreAllMocks()
        jest.useRealTimers()
      }
    })

    it('quiesces the run once the fetch manager has stopped', async () => {
      runner.fetchManager = { stop: jest.fn(async () => {}) }
      runner.inFlightHandlers = 0
      await runner.quiesceRun({
        deadlineAt: performance.now() + 1000,
        identity: { round: roundOf(), membership: 1 },
      })
      expect(runner.fetchManager.stop).toHaveBeenCalledTimes(1)
    })

    it('rejoins after an eager preparation whose final commit failed', async () => {
      jest.spyOn(runner, 'quiesceRun').mockResolvedValue()
      runner.autoCommitOffsets = jest.fn().mockRejectedValue(new Error('commit failed'))
      const warn = jest.spyOn(runner.logger, 'warn')
      expect(await runner.prepareEagerRound(roundOf())).toBe(false)
      expect(warn).toHaveBeenCalledWith('Pre-rebalance offset commit failed; rejoining anyway', {
        error: 'commit failed',
      })
      expect(runner.admissionQuiescing).toBe(true)
    })

    it('stops an eager preparation whose round was retired during the commit', async () => {
      jest.spyOn(runner, 'quiesceRun').mockResolvedValue()
      runner.autoCommitOffsets = jest.fn().mockRejectedValue(new Error('commit failed'))
      const refusal = new Error('round retired')
      await expect(runner.prepareEagerRound(roundOf(() => refusal))).rejects.toBe(refusal)
    })

    it('runs the close callback without an operation and retires its round afterwards', async () => {
      let round
      consumerGroup.ownership = undefined
      consumerGroup.rebalanceTimeout = 1000
      consumerGroup.rebalanceHooks = { retire: jest.fn() }
      consumerGroup.hookIdentity = jest.fn(() => ({}))
      consumerGroup.takeListenerFailure = jest.fn(() => null)
      consumerGroup.invokeHook = jest.fn(async (hookRound) => {
        round = hookRound
        await hookRound.wait(async () => {})
      })
      await runner.invokeCloseHook({ previous: [{ topic: 't', partitions: [0] }] })
      expect(consumerGroup.invokeHook).toHaveBeenCalledWith(
        expect.any(Object),
        'onPartitionsRevoked',
        [{ topic: 't', partitions: [0] }],
        {}
      )
      expect(round.guard()).toMatchObject({ type: 'CONSUMER_STOPPING' })
      expect(consumerGroup.rebalanceHooks.retire).toHaveBeenCalledTimes(1)
    })
  })

  describe('a queued batch of a paused partition', () => {
    let paused, handled, gate

    const batchOf = (partitionId, offsets, fetchedOffset = offsets[0]) =>
      new Batch(topicName, fetchedOffset, {
        partition: partitionId,
        highWatermark: 100,
        messages: offsets.map((offset) => ({ offset: String(offset), key: 'k', value: 'v' })),
      })

    const pauseOf = (...partitions) => consumerGroup.pause([{ topic: topicName, partitions }])

    /** A handler that records what it is given and holds partitions 0 and 2 until `gate` opens. */
    const recordingHandler = () =>
      jest.fn(async ({ partition: partitionId, message, batch }) => {
        const id = partitionId ?? batch.partition
        handled.push({ partition: id, offset: message?.offset })
        if (id !== 1) await gate.promise
      })

    const start = async (partial) => {
      runner = createTestRunner(partial)
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
    }

    /** The queue and workers the fetch manager gives a runner, over its real `handleBatch`. */
    const queueWith = (workerCount) =>
      createWorkerQueue({
        workers: Array.from({ length: workerCount }, (_, workerId) =>
          createWorker({ handler: (batch) => runner.handleBatch(batch), workerId })
        ),
      })

    const until = async (condition) => {
      for (let turns = 0; turns < 500 && !condition(); turns++) {
        await new Promise(setImmediate)
      }
      if (!condition()) throw new Error('the schedule never reached its hold point')
    }

    const resolvedOf = (partitionId) =>
      consumerGroup.resolveOffset.mock.calls
        .map(([resolved]) => resolved)
        .filter((resolved) => resolved.partition === partitionId)
        .map(({ offset }) => offset)

    beforeEach(() => {
      paused = new Set()
      handled = []
      let open
      gate = { promise: new Promise((resolve) => (open = resolve)), open: () => open() }
      consumerGroup.pause = jest.fn((topicPartitions) => {
        for (const { topic, partitions } of topicPartitions) {
          for (const p of partitions) paused.add(`${topic}|${p}`)
        }
      })
      consumerGroup.resume = jest.fn((topicPartitions) => {
        for (const { topic, partitions } of topicPartitions) {
          for (const p of partitions) paused.delete(`${topic}|${p}`)
        }
      })
      consumerGroup.isPaused = jest.fn((topic, p) => paused.has(`${topic}|${p}`))
      consumerGroup.heartbeatIdle = jest.fn(() => true)
    })

    it.each([
      ['eachMessage', (handler) => ({ eachBatch: undefined, eachMessage: handler })],
      ['eachBatch', (handler) => ({ eachBatch: handler })],
    ])(
      "pause p1 while p0's handler runs: p1's queued batch reaches no handler and resolves nothing with %s",
      async (_name, handlers) => {
        await start(handlers(recordingHandler()))
        const done = queueWith(1).push(batchOf(0, [4, 5]), batchOf(1, [4, 5]))
        await until(() => handled.length === 1)

        pauseOf(1)
        gate.open()
        await done

        expect(handled.filter(({ partition: id }) => id === 1)).toEqual([])
        expect(resolvedOf(1)).toEqual([])
      }
    )

    it('after resume, a replacement batch handed to the worker for p1 is delivered once, in order, and the queued batch delivered nothing', async () => {
      await start({ eachBatch: undefined, eachMessage: recordingHandler() })
      const queue = queueWith(1)
      const first = queue.push(batchOf(0, [4, 5]), batchOf(1, [4, 5]))
      await until(() => handled.length === 1)
      pauseOf(1)
      gate.open()
      await first
      expect(handled.filter(({ partition: id }) => id === 1)).toEqual([])
      expect(resolvedOf(1)).toEqual([])

      consumerGroup.resume([{ topic: topicName, partitions: [1] }])
      await queue.push(batchOf(1, [4, 5]))

      const delivered = handled.filter(({ partition: id }) => id === 1).map(({ offset }) => offset)
      expect(delivered).toEqual(['4', '5'])
      expect(resolvedOf(1)).toEqual(['4', '5'])
    })

    it('concurrency 2 with two other partitions blocked keeps p1 queued, and a pause keeps it from a handler', async () => {
      await start({ eachBatch: undefined, eachMessage: recordingHandler() })
      const done = queueWith(2).push(batchOf(0, [4]), batchOf(2, [4]), batchOf(1, [4, 5]))
      await until(() => handled.length === 2)

      pauseOf(1)
      gate.open()
      await done

      expect(handled.map(({ partition: id }) => id).sort()).toEqual([0, 2])
      expect(resolvedOf(1)).toEqual([])
    })

    describe('a start_batch_process listener that pauses the partition', () => {
      /** Pauses the partition of the first batch that starts, and records the events in order. */
      const pauseOnStart = () => {
        const events = []
        instrumentationEmitter.addListener(START_BATCH_PROCESS, ({ payload }) => {
          events.push('start')
          if (events.length === 1) pauseOf(payload.partition)
        })
        instrumentationEmitter.addListener(END_BATCH_PROCESS, () => events.push('end'))
        return events
      }

      it('keeps the batch from the handler, and end_batch_process still fires', async () => {
        const eachMessage = jest.fn()
        await start({ eachBatch: undefined, eachMessage })
        const events = pauseOnStart()

        await runner.handleBatch(batchOf(1, [4, 5]))

        expect(eachMessage).not.toHaveBeenCalled()
        expect(resolvedOf(1)).toEqual([])
        expect(events).toEqual(['start', 'end'])
      })

      it('resolves nothing for a control-only batch while paused, and moves past the record after resume', async () => {
        await start()
        const control = () =>
          new Batch(topicName, '5', {
            partition: 1,
            highWatermark: 100,
            messages: [{ offset: '5', isControlRecord: true }],
          })

        const events = pauseOnStart()
        await runner.handleBatch(control())
        expect(resolvedOf(1)).toEqual([])
        expect(events).toEqual(['start', 'end'])

        consumerGroup.resume([{ topic: topicName, partitions: [1] }])
        await runner.handleBatch(control())
        expect(resolvedOf(1)).toEqual(['5'])
        expect(events).toEqual(['start', 'end', 'start', 'end'])
      })

      it('resolves nothing for a batch whose records are all below the fetch offset', async () => {
        await start()
        const events = pauseOnStart()
        const compacted = () =>
          new Batch(topicName, '10', {
            partition: 1,
            highWatermark: 100,
            messages: [{ offset: '3', key: 'k', value: 'v' }],
          })

        await runner.handleBatch(compacted())
        expect(resolvedOf(1)).toEqual([])
        expect(events).toEqual(['start', 'end'])

        consumerGroup.resume([{ topic: topicName, partitions: [1] }])
        await runner.handleBatch(compacted())
        expect(resolvedOf(1)).toEqual(['10'])
        expect(events).toEqual(['start', 'end', 'start', 'end'])
      })
    })

    it('does not stop a handler that already runs: eachMessage stops after the current message', async () => {
      await start({ eachBatch: undefined, eachMessage: recordingHandler() })
      const done = queueWith(1).push(batchOf(0, [4, 5]))
      await until(() => handled.length === 1)

      pauseOf(0)
      gate.open()
      await done

      expect(handled.map(({ offset }) => offset)).toEqual(['4'])
      expect(resolvedOf(0)).toEqual(['4'])
    })

    it('admits and delivers the batch as today for a group double without isPaused', async () => {
      delete consumerGroup.isPaused
      const handler = jest.fn()
      await start({ eachBatch: handler })

      await runner.handleBatch(batchOf(1, [4, 5]))

      expect(handler).toHaveBeenCalledTimes(1)
      expect(resolvedOf(1)).toEqual(['5'])
    })

    describe('a batch whose fetch admission lapsed', () => {
      /** A batch fetched under `admission`, the position validation entry of its partition. */
      const admittedBatchOf = (admission, partitionId, offsets) =>
        new Batch(
          topicName,
          offsets[0],
          {
            partition: partitionId,
            highWatermark: 100,
            messages: offsets.map((offset) => ({ offset: String(offset), key: 'k', value: 'v' })),
          },
          admission
        )

      it.each([
        ['eachMessage', (handler) => ({ eachBatch: undefined, eachMessage: handler })],
        ['eachBatch', (handler) => ({ eachBatch: handler })],
      ])(
        "%s: p1's admission lapses while p0's handler runs, so p1's queued batch reaches no handler and resolves nothing",
        async (_name, handlers) => {
          await start(handlers(recordingHandler()))
          const admission = { validatedAgainst: 5, admitted: true }
          const done = queueWith(1).push(
            admittedBatchOf({ validatedAgainst: 5, admitted: true }, 0, [4, 5]),
            admittedBatchOf(admission, 1, [4, 5])
          )
          await until(() => handled.length === 1)

          admission.admitted = false
          gate.open()
          await done

          expect(handled.filter(({ partition: id }) => id === 1)).toEqual([])
          expect(resolvedOf(1)).toEqual([])
          expect(handled.some(({ partition: id }) => id === 0)).toBe(true)
        }
      )

      it.each([
        ['a batch with records', [4, 5]],
        ['a batch whose records are all below the fetch offset', [3]],
      ])(
        '%s: a start_batch_process listener that ends the admission keeps it from the handler, nothing is resolved and end_batch_process still fires',
        async (_name, offsets) => {
          const eachMessage = jest.fn()
          await start({ eachBatch: undefined, eachMessage })
          const admission = { validatedAgainst: 5, admitted: true }
          const events = []
          instrumentationEmitter.addListener(START_BATCH_PROCESS, () => {
            events.push('start')
            admission.admitted = false
          })
          instrumentationEmitter.addListener(END_BATCH_PROCESS, () => events.push('end'))
          const batch = new Batch(
            topicName,
            '4',
            {
              partition: 1,
              highWatermark: 100,
              messages: offsets.map((offset) => ({ offset: String(offset), key: 'k', value: 'v' })),
            },
            admission
          )

          await runner.handleBatch(batch)

          expect(eachMessage).not.toHaveBeenCalled()
          expect(resolvedOf(1)).toEqual([])
          expect(events).toEqual(['start', 'end'])
        }
      )

      it('eachMessage stops after the message during which the admission lapsed', async () => {
        const admission = { validatedAgainst: 5, admitted: true }
        const eachMessage = jest.fn(async ({ message }) => {
          handled.push({ partition: 0, offset: message.offset })
          if (message.offset === '4') admission.admitted = false
        })
        await start({ eachBatch: undefined, eachMessage })

        await runner.handleBatch(admittedBatchOf(admission, 0, [4, 5, 6]))

        expect(handled.map(({ offset }) => offset)).toEqual(['4'])
        expect(resolvedOf(0)).toEqual(['4'])
      })

      it('a batch whose admission still holds is delivered in full', async () => {
        const eachMessage = jest.fn(async ({ message }) => {
          handled.push({ partition: 0, offset: message.offset })
        })
        await start({ eachBatch: undefined, eachMessage })

        await runner.handleBatch(
          admittedBatchOf({ validatedAgainst: 5, admitted: true }, 0, [4, 5])
        )

        expect(handled.map(({ offset }) => offset)).toEqual(['4', '5'])
        expect(resolvedOf(0)).toEqual(['4', '5'])
      })
    })
  })

  describe('a compacted batch that decoding left without records to deliver', () => {
    const EPOCH = 5

    /** A Batch built from what the Fetch decoder returns for these record batches. */
    const decoded = async (fetchedOffset, ...batches) => {
      const body = Buffer.concat(batches)
      const size = Buffer.alloc(4)
      size.writeInt32BE(body.length)
      const partitionData = await decodeMessages(new Decoder(Buffer.concat([size, body])))
      return new Batch(topicName, fetchedOffset, {
        partition,
        highWatermark: '500',
        ...partitionData,
      })
    }
    const emptyCompacted = () =>
      batchBytes({ baseOffset: 0n, partitionLeaderEpoch: EPOCH, lastOffsetDelta: 99 })

    const start = async (partial) => {
      runner = createTestRunner(partial)
      runner.scheduleFetchManager = jest.fn()
      await runner.start()
    }

    it('moves the position to the end of an empty batch, with its epoch, and delivers the later record', async () => {
      await start()

      await runner.handleBatch(await decoded(0, emptyCompacted()))

      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.resolveOffset).toHaveBeenCalledWith({
        topic: topicName,
        partition,
        offset: '99',
        leaderEpoch: EPOCH,
      })
      expect(eachBatch).not.toHaveBeenCalled()

      const later = batchBytes({
        baseOffset: 100n,
        partitionLeaderEpoch: EPOCH,
        records: [recordBytes({ key: 'k', value: 'v' })],
      })
      await runner.handleBatch(await decoded(100, later))

      expect(eachBatch).toHaveBeenCalledTimes(1)
      expect(eachBatch.mock.calls[0][0].batch.messages.map(({ offset }) => offset)).toEqual(['100'])
    })

    it('reaches the end of a batch whose only retained record is behind the fetch offset in one step', async () => {
      await start()
      const compacted = batchBytes({
        baseOffset: 0n,
        partitionLeaderEpoch: EPOCH,
        lastOffsetDelta: 99,
        records: [recordBytes({ offsetDelta: 1 })],
      })

      await runner.handleBatch(await decoded(2, compacted))

      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.resolveOffset).toHaveBeenCalledWith({
        topic: topicName,
        partition,
        offset: '99',
        leaderEpoch: EPOCH,
      })
    })

    it.each([
      ['eachMessage', { eachBatch: undefined, eachMessage: jest.fn() }],
      ['eachBatch', { eachBatch: jest.fn() }],
      ['eachBatch with auto-resolve off', { eachBatch: jest.fn(), eachBatchAutoResolve: false }],
    ])('is resolved without calling %s', async (_name, handlers) => {
      await start(handlers)

      await runner.handleBatch(await decoded(0, emptyCompacted()))

      expect(consumerGroup.resolveOffset).toHaveBeenCalledWith(
        expect.objectContaining({ offset: '99', leaderEpoch: EPOCH })
      )
      expect(handlers.eachMessage || handlers.eachBatch).not.toHaveBeenCalled()
    })

    it.each([
      ['string', '100'],
      ['number', 100],
      ['bigint', 100n],
      ['zero-padded string', '00100'],
    ])(
      'keeps the leader epoch of a record resolved mid-batch by a %s offset',
      async (_type, offset) => {
        await start({
          eachBatch: async ({ resolveOffset }) => resolveOffset(offset),
          eachBatchAutoResolve: false,
        })
        const retained = batchBytes({
          baseOffset: 100n,
          partitionLeaderEpoch: EPOCH,
          lastOffsetDelta: 1,
          records: [recordBytes({ key: 'k', value: 'v' }), recordBytes({ offsetDelta: 1 })],
        })

        await runner.handleBatch(await decoded(100, retained))

        expect(consumerGroup.resolveOffset.mock.calls).toEqual([
          [{ topic: topicName, partition, offset, leaderEpoch: EPOCH }],
        ])
      }
    )

    it('leaves a handler that resolves explicitly with its own resolution', async () => {
      const handler = jest.fn(async ({ resolveOffset }) => resolveOffset('100'))
      await start({ eachBatch: handler, eachBatchAutoResolve: false })
      const retained = batchBytes({
        baseOffset: 100n,
        partitionLeaderEpoch: EPOCH,
        lastOffsetDelta: 99,
        records: [recordBytes({ key: 'k', value: 'v' })],
      })

      await runner.handleBatch(await decoded(100, retained))

      expect(handler).toHaveBeenCalledTimes(1)
      expect(consumerGroup.resolveOffset).toHaveBeenCalledTimes(1)
      expect(consumerGroup.resolveOffset).toHaveBeenCalledWith(
        expect.objectContaining({ offset: '100', leaderEpoch: EPOCH })
      )
    })
  })

  describe('run lifecycle edges', () => {
    const FETCH_STOP_FAILED = 'Error while stopping the fetch manager after a refused assignment'

    /** Lets every queued promise callback and the event-loop turn after them run. */
    const flush = async () => {
      for (let turn = 0; turn < 5; turn += 1) {
        await new Promise((resolve) => setImmediate(resolve))
      }
    }

    beforeEach(() => {
      consumerGroup.idleWait = { wake: jest.fn() }
    })

    it('an expired refusal does nothing once the run has stopped', () => {
      const stop = jest.spyOn(runner.fetchManager, 'stop')
      runner.running = false

      runner.expireRefusal(new Error('refused'))

      expect(stop).not.toHaveBeenCalled()
      expect(consumerGroup.idleWait.wake).not.toHaveBeenCalled()
    })

    it('an expired refusal with no round in flight logs a fetch manager that fails to stop', async () => {
      runner.running = true
      consumerGroup.roundContext = null
      jest.spyOn(runner.fetchManager, 'stop').mockRejectedValueOnce(new Error('stop failed'))
      const debug = jest.spyOn(runner.logger, 'debug')

      runner.expireRefusal(new Error('refused'))
      await flush()

      expect(debug).toHaveBeenCalledWith(FETCH_STOP_FAILED, { error: expect.anything() })
      expect(consumerGroup.idleWait.wake).toHaveBeenCalledTimes(1)
    })

    it('a refusal stop claimed twice reports one crash and logs a crash handler and fetch manager that fail', async () => {
      runner.running = true
      jest.spyOn(runner.fetchManager, 'stop').mockRejectedValueOnce(new Error('stop failed'))
      onCrash.mockRejectedValueOnce(new Error('crash handler failed'))
      const debug = jest.spyOn(runner.logger, 'debug')
      const error = jest.spyOn(runner.logger, 'error')
      const refused = new Error('refused')

      runner.claimRefusalStop(refused)
      runner.claimRefusalStop(new Error('claimed again'))
      await flush()

      expect(onCrash).toHaveBeenCalledTimes(1)
      expect(onCrash).toHaveBeenCalledWith(refused, { forced: true })
      expect(runner.fetchManager.stop).toHaveBeenCalledTimes(1)
      expect(debug).toHaveBeenCalledWith(FETCH_STOP_FAILED, { error: expect.anything() })
      expect(error).toHaveBeenCalledWith(
        'Crash handler failed',
        expect.objectContaining({ cause: 'refused' })
      )
      expect(runner.running).toBe(false)
    })

    it('a refusal stop whose error has no message logs the error itself as the crash cause', async () => {
      runner.running = true
      onCrash.mockRejectedValueOnce(new Error('crash handler failed'))
      const error = jest.spyOn(runner.logger, 'error')
      const refused = new Error()

      runner.claimRefusalStop(refused)
      await flush()

      expect(error).toHaveBeenCalledWith(
        'Crash handler failed',
        expect.objectContaining({ cause: refused })
      )
    })

    it('a heartbeat failure with no verdict is logged as classic with the thrown value itself', () => {
      consumerGroup.kind = undefined
      jest.spyOn(runner.rebalanceCoordinator, 'classify').mockReturnValueOnce(null)
      const debug = jest.spyOn(runner.logger, 'debug')
      const thrown = { type: 'OPAQUE', name: 'OpaqueFailure' }

      runner.onHeartbeatError(thrown)
      consumerGroup.kind = 'classic'

      expect(debug).toHaveBeenCalledWith(
        'Background heartbeat failed without a rebalance verdict',
        expect.objectContaining({
          membershipProtocol: 'classic',
          error: thrown,
          type: 'OPAQUE',
          name: 'OpaqueFailure',
        })
      )
    })

    it('a forced fatal claim logs a crash handler that fails', async () => {
      runner.fatal = { error: new Error('fenced'), timer: null, claimed: false }
      onCrash.mockRejectedValueOnce(new Error('crash handler failed'))
      const error = jest.spyOn(runner.logger, 'error')

      runner.claimFatal()
      await flush()

      expect(onCrash).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'KafkaJSNonRetriableError' }),
        { forced: true, loss: null }
      )
      expect(error).toHaveBeenCalledWith(
        'Crash handler failed',
        expect.objectContaining({ cause: 'fenced' })
      )
    })

    it('a start whose connect fails with no message logs that failure itself when the crash handler fails', async () => {
      const failure = new Error()
      consumerGroup.connect.mockRejectedValueOnce(failure)
      onCrash.mockRejectedValueOnce(new Error('crash handler failed'))
      const error = jest.spyOn(runner.logger, 'error')

      await runner.start()

      expect(onCrash).toHaveBeenCalledWith(failure)
      expect(error).toHaveBeenCalledWith(
        'Crash handler failed',
        expect.objectContaining({ cause: failure })
      )
      expect(runner.running).toBe(false)
    })

    it('a stop ignores the background round failing with the refusal the run ended on', async () => {
      runner.running = true
      runner.refusal.end(new Error('refused'))
      const idle = jest
        .spyOn(runner.rebalanceCoordinator, 'idle')
        .mockRejectedValueOnce(runner.refusal.error)
      const error = jest.spyOn(runner.logger, 'error')

      await runner.stop()

      expect(idle).toHaveBeenCalledTimes(1)
      expect(error).not.toHaveBeenCalledWith(
        'Error while stopping the consumer group',
        expect.anything()
      )
    })

    it('a stop logs the background round failing with any other error', async () => {
      runner.running = true
      runner.refusal.end(new Error('refused'))
      jest
        .spyOn(runner.rebalanceCoordinator, 'idle')
        .mockRejectedValueOnce(new Error('round failed'))
      const error = jest.spyOn(runner.logger, 'error')

      await runner.stop()

      expect(error).toHaveBeenCalledWith('Error while stopping the consumer group', {
        groupId: 'test-group',
        memberId: 'test-member',
        error: expect.anything(),
      })
    })

    it('a fetch loop scheduled after the run’s refusal ended reports that error without fetching', async () => {
      const refused = new Error('refused')
      runner.running = true
      runner.refusal.end(refused)
      const start = jest.spyOn(runner.fetchManager, 'start')

      runner.scheduleFetchManager()
      await flush()

      expect(onCrash).toHaveBeenCalledWith(refused)
      expect(start).not.toHaveBeenCalled()
      expect(runner.consuming).toBe(false)
    })
  })
})

describe('Consumer > Runner > heartbeat through a real group membership', () => {
  const INTERVAL = 3000
  let now, wire, group, runner

  /**
   * A real `ConsumerGroup` and runner over a coordinator double whose heartbeat answers with
   * `answer()`. A classic member is joined, its interval just restarted.
   */
  const build = ({ groupProtocol = 'classic', answer = async () => {} } = {}) => {
    wire = {
      nodeId: 0,
      isConnected: () => true,
      heartbeat: jest.fn(answer),
      consumerGroupHeartbeat: jest.fn(async () => {
        throw new Error('no consumer-protocol heartbeat is expected on the wire')
      }),
    }
    group = new ConsumerGroup({
      retry: { retries: 1, initialRetryTime: 1, maxRetryTime: 2 },
      cluster: withCoordinatorLeases({
        connect: jest.fn(async () => {}),
        refreshMetadata: jest.fn(async () => {}),
        refreshMetadataIfNecessary: jest.fn(async () => {}),
        committedOffsets: () => ({}),
        topicName: () => undefined,
        topicId: () => undefined,
        findTopicPartitionMetadata: () => [],
        findGroupCoordinator: jest.fn(async () => wire),
        addMultipleTargetTopics: jest.fn(async () => {}),
      }),
      groupId: 'heartbeat-group',
      groupProtocol,
      topics: ['topic-a'],
      topicConfigurations: { 'topic-a': {} },
      logger: newLogger(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      assigners: [],
      sessionTimeout: 10000,
      rebalanceTimeout: 60000,
      heartbeatInterval: INTERVAL,
      maxBytesPerPartition: 1048576,
      minBytes: 1,
      maxBytes: 1048576,
      maxWaitTimeInMs: 1000,
      autoCommit: true,
      autoCommitInterval: null,
      autoCommitThreshold: null,
      isolationLevel: 0,
      rackId: '',
      checkCrcs: true,
      metadataMaxAge: 300000,
    })
    group.coordinator = wire
    if (groupProtocol === 'classic') {
      group.memberId = 'member-1'
      group.generationId = 1
      group.lastRequest = now
    }
    runner = new Runner({
      consumerGroup: group,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: newLogger(),
      concurrency: 1,
      heartbeatInterval: INTERVAL,
      maxPollInterval: 300000,
      autoCommit: true,
      onCrash: jest.fn(),
      eachMessage: async () => {},
    })
    runner.running = true
  }

  /** A heartbeat answer held until the test fails it, and a signal that it reached the wire. */
  const heldAnswer = () => {
    const held = {}
    held.written = new Promise((resolve) => (held.onWire = resolve))
    held.answer = () =>
      new Promise((_resolve, reject) => {
        held.fail = reject
        held.onWire()
      })
    return held
  }

  /** @returns {Promise<unknown>} the call's rejection reason, or 'resolved' */
  const outcome = (call) =>
    call.then(
      () => 'resolved',
      (e) => e
    )

  beforeEach(() => {
    now = 1_000_000
    jest.spyOn(performance, 'now').mockImplementation(() => now)
  })

  afterEach(() => jest.restoreAllMocks())

  it('sends the classic heartbeat exactly at the deadline, and ends the heartbeat outage on the calls before it', async () => {
    build()
    runner.outages.heartbeat.since = 5

    now += INTERVAL - 1
    await expect(runner.heartbeat()).resolves.toBeUndefined()
    expect(wire.heartbeat).not.toHaveBeenCalled()
    expect(runner.outages.heartbeat.since).toBeNull()

    now += 1
    await expect(runner.heartbeat()).resolves.toBeUndefined()
    expect(wire.heartbeat).toHaveBeenCalledTimes(1)
    expect(wire.heartbeat).toHaveBeenCalledWith(
      expect.objectContaining({
        groupId: 'heartbeat-group',
        memberId: 'member-1',
        groupGenerationId: 1,
      })
    )
    expect(group.lastRequest).toBe(now)

    await runner.heartbeat()
    expect(wire.heartbeat).toHaveBeenCalledTimes(1)
  })

  it('joins a classic heartbeat in flight, even once the interval reads not due, and its rejection reaches both callers', async () => {
    const held = heldAnswer()
    build({ answer: held.answer })
    const failure = new Error('the heartbeat connection broke')

    now += INTERVAL
    const first = runner.heartbeat()
    await held.written
    // Nothing else restarts the interval in production; this isolates the in-flight check.
    group.lastRequest = now
    const second = runner.heartbeat()
    const firstOutcome = outcome(first)
    const secondOutcome = outcome(second)
    held.fail(failure)

    expect(await firstOutcome).toBe(failure)
    expect(await secondOutcome).toBe(failure)
    expect(wire.heartbeat).toHaveBeenCalledTimes(1)
  })

  it('sends one classic heartbeat for two calls in one turn that straddle the deadline, and a third caller joins it and sees its rejection', async () => {
    const held = heldAnswer()
    build({ answer: held.answer })
    const failure = new Error('the heartbeat connection broke')

    now += INTERVAL - 1
    const before = runner.heartbeat()
    now += 1
    const due = runner.heartbeat()
    await held.written
    const joined = runner.heartbeat()
    const dueOutcome = outcome(due)
    const joinedOutcome = outcome(joined)
    held.fail(failure)

    await expect(before).resolves.toBeUndefined()
    expect(await dueOutcome).toBe(failure)
    expect(await joinedOutcome).toBe(failure)
    expect(wire.heartbeat).toHaveBeenCalledTimes(1)
  })

  it('makes the group heartbeat call on a consumer-protocol heartbeat only when its probe is not idle', async () => {
    build({ groupProtocol: 'consumer' })
    const membershipHeartbeat = jest
      .spyOn(group.groupMembership, 'heartbeat')
      .mockResolvedValue(undefined)
    const idle = jest.spyOn(group.groupMembership, 'heartbeatIdle')
    const interval = group.heartbeatInterval()

    idle.mockReturnValue(false)
    await runner.heartbeat()
    idle.mockReturnValue(true)
    await runner.heartbeat()

    expect(idle).toHaveBeenCalledWith(interval)
    expect(membershipHeartbeat).toHaveBeenCalledTimes(1)
    expect(membershipHeartbeat).toHaveBeenCalledWith(expect.objectContaining({ interval }))
  })
})
