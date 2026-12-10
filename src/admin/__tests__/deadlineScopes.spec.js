const createAdmin = require('..')
const { createLogger, LEVELS } = require('../../loggers')
const { createErrorFromCode } = require('../../protocol/error')
const { KafkaJSTimeout, KafkaJSNumberOfRetriesExceeded } = require('../../errors')
const {
  AdminDeadline,
  runWithDeadline,
  currentDeadline,
  retrierOf,
  waitForOf,
  waitOf,
  withConsumerOperation,
  withDiscoveryScope,
  wrapAdmin,
} = require('../deadline')

const held = () => {
  let resolve
  const promise = new Promise((yes) => {
    resolve = yes
  })
  return { promise, resolve }
}
const flush = async () => {
  for (let n = 0; n < 30; n++) await Promise.resolve()
}
const observe = (promise) => {
  const result = { settled: false }
  promise.then(
    (value) => Object.assign(result, { settled: true, value }),
    (error) => Object.assign(result, { settled: true, error })
  )
  return result
}
const thrown = (fn) => {
  try {
    fn()
  } catch (error) {
    return error
  }
  throw new Error('expected the call to throw')
}
const lifecycleOf = () => ({ guard: () => null, register: () => () => {} })
const operationOf = (overrides = {}) => ({
  guard: jest.fn(() => null),
  check: jest.fn(),
  wait: jest.fn((work) => Promise.resolve(work())),
  register: jest.fn(() => () => {}),
  sleep: jest.fn(() => Promise.resolve()),
  retry: jest.fn((action) => action()),
  ...overrides,
})

describe('admin invocation scopes', () => {
  afterEach(() => {
    jest.useRealTimers()
    jest.restoreAllMocks()
  })

  describe('AdminDeadline', () => {
    test('a closed lifecycle refuses the invocation with its own error and clears the timer', () => {
      jest.useFakeTimers()
      const closed = new Error('admin closed')
      const deadline = new AdminDeadline('listTopics', 1000, { guard: () => closed })
      expect(jest.getTimerCount()).toBe(1)

      expect(deadline.expired).toBe(true)

      expect(deadline.refusal()).toBe(closed)
      expect(thrown(() => deadline.check())).toBe(closed)
      expect(jest.getTimerCount()).toBe(0)
    })

    test('run executes local cleanup with the invocation as the current scope', () => {
      jest.useFakeTimers()
      const deadline = new AdminDeadline('listTopics', 1000, { guard: () => null })

      expect(currentDeadline()).toBeUndefined()
      expect(deadline.run(() => currentDeadline())).toBe(deadline)
      expect(currentDeadline()).toBeUndefined()

      deadline.stop(new Error('test over'))
    })
  })

  describe('the write history of one call', () => {
    const { currentMutation } = require('../deadline')
    const { DeleteGroups } = require('../../protocol/requests/apiKeys')
    const { KafkaJSUnknownOutcomeError } = require('../../errors')
    const request = (groupId) => ({
      request: { apiKey: DeleteGroups, apiName: 'DeleteGroups', apiVersion: 3 },
      args: [groupId],
    })

    test('a request repeated after one that was never answered fails with that one unknown outcome', async () => {
      jest.useFakeTimers()
      await runWithDeadline('deleteGroups', 100, () => {
        currentMutation().latch(request('first'), 0).request.onWrite()

        const again = () => currentMutation().latch(request('first'), 0).request.onWrite()
        const error = thrown(again)

        expect(error).toBeInstanceOf(KafkaJSUnknownOutcomeError)
        expect(error.message).toBe('deleteGroups: no usable answer to a written request')
        expect(error.requests).toHaveLength(1)
        expect(error.requests[0]).toMatchObject({ api: 'DeleteGroups', nodeId: 0 })
        expect(thrown(again)).toBe(error)
      })
    })

    test('a write that comes after its public call completed is refused while the outer call lives', async () => {
      jest.useFakeTimers()
      let late
      await runWithDeadline('outer', 100, async () => {
        await runWithDeadline(
          'inner',
          100,
          () => {
            late = currentMutation().latch(request('first'), 0)
          },
          null,
          undefined,
          true
        )

        expect(() => late.request.onWrite()).toThrow('inner: admin call completed')
      })
    })
  })

  describe('retrierOf', () => {
    test('inside an invocation it retries a retriable failure under that invocation', async () => {
      const options = { retries: 2, initialRetryTime: 1, maxRetryTime: 1, factor: 0, multiplier: 1 }
      const failure = Object.assign(new Error('transient'), { retriable: true })
      const action = jest.fn().mockRejectedValueOnce(failure).mockResolvedValueOnce('done')

      const result = await runWithDeadline('probe', 1000, () => retrierOf(options)(action))

      expect(result).toBe('done')
      expect(action).toHaveBeenCalledTimes(2)
    })
  })

  describe('runWithDeadline', () => {
    test('a nested invocation inherits the outer deadline instead of starting its own', async () => {
      const seen = []

      const result = await runWithDeadline('outer', 1000, async () => {
        seen.push(currentDeadline())
        return runWithDeadline('inner', 1, async () => {
          seen.push(currentDeadline())
          return 'inner result'
        })
      })

      expect(result).toBe('inner result')
      expect(seen[0].method).toBe('outer')
      expect(seen[1]).toBe(seen[0])
    })

    test('a nested invocation inherits only under the same lifecycle', async () => {
      const first = lifecycleOf()
      const second = lifecycleOf()
      const seen = []

      await runWithDeadline(
        'outer',
        1000,
        async () => {
          seen.push(currentDeadline())
          await runWithDeadline('same', 1000, async () => seen.push(currentDeadline()), first)
          await runWithDeadline('other', 1000, async () => seen.push(currentDeadline()), second)
        },
        first
      )

      expect(seen[1]).toBe(seen[0])
      expect(seen[2]).not.toBe(seen[0])
      expect(seen[2].method).toBe('other')
    })
  })

  describe('withConsumerOperation', () => {
    test('routes the scope sleep and counted retry to the consumer operation', async () => {
      const operation = operationOf()
      const options = { retries: 3 }
      const action = jest.fn().mockResolvedValue('retried')

      const result = await withConsumerOperation(operation, async () => {
        await currentDeadline().delay(25)
        return retrierOf(options)(action)
      })

      expect(operation.sleep).toHaveBeenCalledWith(25)
      expect(operation.retry).toHaveBeenCalledWith(action, options)
      expect(result).toBe('retried')
    })
  })

  describe('waitForOf', () => {
    test('without an invocation it polls with the plain waiter', async () => {
      const predicate = jest.fn(async (totalWait) => totalWait >= 2 && 'ready')

      await expect(waitForOf(predicate, { delay: 1 })).resolves.toBe('ready')

      expect(predicate.mock.calls).toEqual([[1], [2]])
    })

    test('rejects with the failure the consumer operation raises while arming', async () => {
      const failure = new Error('consumer stopped')
      const operation = operationOf({
        check: jest.fn(() => {
          throw failure
        }),
      })
      const predicate = jest.fn()

      const error = await withConsumerOperation(operation, () =>
        waitForOf(predicate, { delay: 1 })
      ).then(
        () => null,
        (reason) => reason
      )

      expect(error).toBe(failure)
      expect(predicate).not.toHaveBeenCalled()
    })

    test('rejects with the timeout message without polling when the first poll is due only at maxWait', async () => {
      jest.useFakeTimers()
      const predicate = jest.fn()
      const result = observe(
        runWithDeadline('poll', 1000, () =>
          waitForOf(predicate, { delay: 5, maxWait: 5, timeoutMessage: 'poll not due' })
        )
      )

      await jest.advanceTimersByTimeAsync(5)
      await flush()

      expect(result.settled).toBe(true)
      expect(result.error).toBeInstanceOf(KafkaJSTimeout)
      expect(result.error.message).toBe('poll not due')
      expect(predicate).not.toHaveBeenCalled()
    })

    test('does not poll again when a predicate settles after the cap has rejected', async () => {
      jest.useFakeTimers()
      const pending = held()
      const gate = held()
      const predicate = jest.fn(() => pending.promise)
      let outcome
      const run = runWithDeadline('poll', 1000, async () => {
        outcome = await waitForOf(predicate, {
          delay: 1,
          maxWait: 5,
          timeoutMessage: 'poll gave up',
        }).then(
          () => null,
          (error) => error
        )
        await gate.promise
      })

      await jest.advanceTimersByTimeAsync(5)
      await flush()
      expect(outcome).toBeInstanceOf(KafkaJSTimeout)
      expect(outcome.message).toBe('poll gave up')
      pending.resolve(false)
      await jest.advanceTimersByTimeAsync(10)

      expect(predicate).toHaveBeenCalledTimes(1)
      gate.resolve()
      await run
    })
  })

  describe('withDiscoveryScope', () => {
    /**
     * Builds an owner scope whose refusal can be switched on by the test.
     * @returns {{ scope: object, refuse: (error: Error) => void }} scope and its refusal switch
     */
    const ownerOf = () => {
      let refusal = null
      return {
        scope: { guard: () => refusal, own: () => () => {}, delay: () => Promise.resolve() },
        refuse: (error) => {
          refusal = error
        },
      }
    }

    test('a failure of the work with no refusal rejects with that same error', async () => {
      const failure = new Error('work failed')
      const { scope } = ownerOf()

      const result = withDiscoveryScope(scope, () => waitOf(() => Promise.reject(failure)))

      await expect(result).rejects.toBe(failure)
    })

    const RETRY = { retries: 2, initialRetryTime: 1, maxRetryTime: 1, factor: 0, multiplier: 1 }
    const transient = () => Object.assign(new Error('transient'), { retriable: true })

    test('a refusal that exists before the wait starts rejects with it and never starts the work', async () => {
      const closed = new Error('owner cancelled')
      const { scope, refuse } = ownerOf()
      const work = jest.fn()
      refuse(closed)

      await expect(withDiscoveryScope(scope, () => waitOf(work))).rejects.toBe(closed)

      expect(work).not.toHaveBeenCalled()
    })

    test('a cancellation that arrives while the wait registers rejects with it and never starts the work', async () => {
      const cancelled = new Error('cancelled while registering')
      const unregister = jest.fn()
      const scope = {
        guard: () => null,
        own: (cleanup) => {
          cleanup(cancelled)
          return unregister
        },
        delay: () => Promise.resolve(),
      }
      const work = jest.fn()

      await expect(withDiscoveryScope(scope, () => waitOf(work))).rejects.toBe(cancelled)

      expect(work).not.toHaveBeenCalled()
      expect(unregister).toHaveBeenCalledTimes(1)
    })

    test('a cleanup registered after the owner refused runs at once with that refusal', () => {
      const closed = new Error('owner cancelled')
      const { scope, refuse } = ownerOf()
      const cleanup = jest.fn()

      const unregister = withDiscoveryScope(scope, () => {
        refuse(closed)
        return currentDeadline().own(cleanup)
      })

      expect(cleanup).toHaveBeenCalledTimes(1)
      expect(cleanup).toHaveBeenCalledWith(closed)
      expect(unregister()).toBeUndefined()
    })

    test('a delay is the owner delay', async () => {
      const delay = jest.fn(() => Promise.resolve('waited'))
      const scope = { guard: () => null, own: () => () => {}, delay }

      const result = withDiscoveryScope(scope, () => currentDeadline().delay(25))

      await expect(result).resolves.toBe('waited')
      expect(delay).toHaveBeenCalledWith(25)
    })

    test('a retried action waits by the owner delay between attempts and returns its result', async () => {
      const delay = jest.fn(() => Promise.resolve())
      const scope = { guard: () => null, own: () => () => {}, delay }
      const action = jest.fn().mockRejectedValueOnce(transient()).mockResolvedValueOnce('done')

      const result = withDiscoveryScope(scope, () => retrierOf(RETRY)(action))

      await expect(result).resolves.toBe('done')
      expect(action).toHaveBeenCalledTimes(2)
      expect(delay).toHaveBeenCalledTimes(1)
      expect(delay).toHaveBeenCalledWith(1)
    })

    test('a retried action stops once the owner refuses and rejects with the refusal', async () => {
      const closed = new Error('owner cancelled')
      const { scope, refuse } = ownerOf()
      const action = jest.fn(async () => {
        refuse(closed)
        throw transient()
      })

      const result = withDiscoveryScope(scope, () => retrierOf(RETRY)(action))

      await expect(result).rejects.toBe(closed)
      expect(action).toHaveBeenCalledTimes(1)
    })

    test('a refusal that arrives before the work fails rejects with the refusal instead', async () => {
      const closed = new Error('owner cancelled')
      const { scope, refuse } = ownerOf()

      const result = withDiscoveryScope(scope, () =>
        waitOf(() => {
          refuse(closed)
          return Promise.reject(new Error('work failed'))
        })
      )

      await expect(result).rejects.toBe(closed)
    })
  })

  describe('wrapAdmin', () => {
    test('refuses a surface that lacks a declared operation', () => {
      expect(() => wrapAdmin({}, { listTopics: 0 }, 1000)).toThrow(
        'Missing admin operation listTopics'
      )
    })

    test('without a lifecycle it runs each call under its own budget', async () => {
      const methods = wrapAdmin(
        { probe: async () => currentDeadline().timeoutMs },
        { probe: 0 },
        1000
      )

      await expect(methods.probe({ apiTimeout: 250 })).resolves.toBe(250)
      await expect(methods.probe()).resolves.toBe(1000)
    })
  })

  describe('a public call made from a log sink', () => {
    beforeEach(() => jest.useFakeTimers())

    const loggerOf = (sink) => createLogger({ level: LEVELS.DEBUG, logCreator: () => sink })

    test('owns its own deadline and settles after the call that logged', async () => {
      const gate = held()
      let child
      const logger = loggerOf(() => {
        child = observe(admin.child())
      })
      const admin = wrapAdmin(
        {
          parent: async () => {
            logger.warn('started a call')
            throw new Error('parent failed')
          },
          child: async () => {
            await gate.promise
            return 'child done'
          },
        },
        { parent: 0, child: 0 },
        1000
      )

      await expect(admin.parent()).rejects.toThrow('parent failed')
      await flush()
      expect(child.settled).toBe(false)

      gate.resolve()
      await flush()

      expect(child).toMatchObject({ settled: true, value: 'child done' })
    })

    test('keeps its own budget and method name', async () => {
      const parentGate = held()
      const childGate = held()
      let child
      const logger = loggerOf(() => {
        child = observe(admin.child({ apiTimeout: 50 }))
      })
      const admin = wrapAdmin(
        {
          parent: async () => {
            logger.warn('started a call')
            await parentGate.promise
          },
          child: async () => childGate.promise,
        },
        { parent: 0, child: 0 },
        1000
      )
      const parent = admin.parent()

      await jest.advanceTimersByTimeAsync(51)
      await flush()

      expect(child.settled).toBe(true)
      expect(child.error).toBeInstanceOf(KafkaJSTimeout)
      expect(child.error.message).toContain('child did not complete within 50 ms')

      parentGate.resolve()
      childGate.resolve()
      await parent
    })

    test('createPartitions answered NOT_CONTROLLER logs a retry whose listTopics resolves after createPartitions rejected', async () => {
      const metadata = held()
      let listed
      const logger = loggerOf(({ log }) => {
        if (log.message === 'Could not create topics') listed = observe(admin.listTopics())
      })
      const broker = {
        createPartitions: jest.fn(async () => {
          throw createErrorFromCode(41)
        }),
      }
      const admin = createAdmin({
        logger,
        retry: { retries: 0 },
        cluster: {
          refreshMetadata: jest.fn(async () => {}),
          findControllerBroker: jest.fn(async () => broker),
          metadata: jest.fn(() => metadata.promise),
        },
      })

      await expect(
        admin.createPartitions({ topicPartitions: [{ topic: 't', count: 2 }] })
      ).rejects.toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
      await flush()
      expect(listed.settled).toBe(false)

      metadata.resolve({ topicMetadata: [{ topic: 't' }] })
      await flush()

      expect(listed).toMatchObject({ settled: true, value: ['t'] })
    })

    test('a sink that enters a consumer operation inline still starts an admin call that owns its deadline', async () => {
      const metadata = held()
      const seen = []
      let listed
      const logger = loggerOf(async ({ log }) => {
        if (log.message !== 'Could not create topics') return
        seen.push(currentDeadline())
        withConsumerOperation(operationOf(), () => {})
        seen.push(currentDeadline())
        listed = observe(admin.listTopics())
        await Promise.resolve()
        seen.push(currentDeadline())
      })
      const broker = {
        createPartitions: jest.fn(async () => {
          throw createErrorFromCode(41)
        }),
      }
      const admin = createAdmin({
        logger,
        retry: { retries: 0 },
        cluster: {
          refreshMetadata: jest.fn(async () => {}),
          findControllerBroker: jest.fn(async () => broker),
          metadata: jest.fn(() => metadata.promise),
        },
      })

      await expect(
        admin.createPartitions({ topicPartitions: [{ topic: 't', count: 2 }] })
      ).rejects.toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
      await flush()
      expect(seen).toEqual([undefined, undefined, undefined])
      expect(listed.settled).toBe(false)

      metadata.resolve({ topicMetadata: [{ topic: 't' }] })
      await flush()

      expect(listed).toMatchObject({ settled: true, value: ['t'] })
    })
  })
})
