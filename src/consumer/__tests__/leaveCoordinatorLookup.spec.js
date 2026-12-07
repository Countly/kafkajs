const { createLogger } = require('../../loggers')
const { advanceUntil, settled, start, teardown, forget } = require('./fixtures/scriptedConsumer')

const UNSENT = 'Leaving without a heartbeat: no coordinator was found before the close'

beforeEach(() => jest.useFakeTimers())
afterEach(async () => {
  await teardown()
  jest.useRealTimers()
  jest.restoreAllMocks()
})

/** @returns {{ logger: object, lines: Array<{ label: string, message: string }> }} */
const lineLogger = () => {
  const lines = []
  const logger = createLogger({
    logCreator:
      () =>
      ({ label, log }) =>
        lines.push({ label, message: log.message }),
  })
  return { logger, lines }
}

/** @returns {number[]} the member epochs of the leave heartbeats written */
const leaveEpochs = (run) =>
  run.log.filter(({ kind, epoch }) => kind === 'heartbeat' && epoch < 0).map(({ epoch }) => epoch)

/**
 * Starts an established consumer-protocol member and watches its stop's leave. With `drop`, the
 * coordinator binding is dropped as the leave begins, after the stop's commit, so only the leave can
 * look it up; `lookup` then answers every discovery.
 * @param {{ config?: object, drop?: boolean, lookup?: () => Promise<object> }} [options]
 * @returns {Promise<object>} the run, when the leave began, and the lookups and warnings since
 */
const startWatched = async ({ config, drop = true, lookup } = {}) => {
  const { logger, lines } = lineLogger()
  const run = await start({ logger, config })
  const membership = run.group.groupMembership
  const send = membership.sendLeaveHeartbeat.bind(membership)
  let leaveAt = null
  let resolves = null
  let linesAtLeave = Infinity
  jest.spyOn(membership, 'sendLeaveHeartbeat').mockImplementation((...args) => {
    leaveAt = Date.now()
    linesAtLeave = lines.length
    if (lookup) run.cluster.findGroupCoordinator.mockImplementation(lookup)
    if (drop) run.cluster.dropCoordinatorBindings()
    run.cluster.findGroupCoordinator.mockClear()
    resolves = jest.spyOn(membership.coordinatorLookup, 'resolve')
    return send(...args)
  })
  return {
    run,
    membership,
    leaveAt: () => leaveAt,
    lookups: () => resolves?.mock.calls.length ?? 0,
    warnings: () => lines.slice(linesAtLeave).filter(({ label }) => label === 'WARN'),
  }
}

describe('Consumer > a consumer-protocol stop whose leave has no coordinator', () => {
  it.each([
    ['a dynamic member, at epoch -1', {}, -1],
    ['a static member, at epoch -2', { groupInstanceId: 'static-member' }, -2],
  ])('looks the coordinator up once and writes the leave of %s', async (_, config, epoch) => {
    const { run, lookups, warnings } = await startWatched({ config })

    const stopping = settled(run.consumer.stop())
    await advanceUntil(() => stopping.done)

    expect(stopping).toMatchObject({ done: true, value: undefined })
    expect(lookups()).toBe(1)
    expect(run.cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(leaveEpochs(run)).toEqual([epoch])
    expect(warnings()).toEqual([])
  })

  it('ends the close at its deadline with one warning, no leave and nothing left behind when the lookup never answers', async () => {
    const { run, membership, leaveAt, warnings } = await startWatched({
      lookup: () => new Promise(() => {}),
    })
    const begun = Date.now()

    const closing = settled(run.consumer.disconnect({ timeout: 2000 }))
    await jest.advanceTimersByTimeAsync(1990)

    expect(leaveAt()).not.toBeNull()
    expect(closing.done).toBe(false)

    await advanceUntil(() => closing.done, 200)
    forget()
    await jest.advanceTimersByTimeAsync(100)

    expect(closing).toMatchObject({ done: true, value: undefined })
    expect(Date.now() - begun).toBeLessThanOrEqual(2200)
    expect(run.cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(leaveEpochs(run)).toEqual([])
    expect(warnings()).toEqual([{ label: 'WARN', message: UNSENT }])
    expect(membership.coordinatorLookup.lease).toBeNull()
    expect(jest.getTimerCount()).toBe(0)
  })

  it('ends a stop without a close deadline at the request timeout, with one warning and no leave', async () => {
    const { run, leaveAt, warnings } = await startWatched({
      config: { requestTimeout: 1000 },
      lookup: () => new Promise(() => {}),
    })

    const stopping = settled(run.consumer.stop())
    await advanceUntil(() => leaveAt() !== null)
    const from = leaveAt()
    await advanceUntil(() => stopping.done, 1500)

    expect(stopping).toMatchObject({ done: true, value: undefined })
    expect(Date.now() - from).toBeGreaterThanOrEqual(1000)
    expect(Date.now() - from).toBeLessThan(1100)
    expect(run.cluster.findGroupCoordinator).toHaveBeenCalledTimes(1)
    expect(leaveEpochs(run)).toEqual([])
    expect(warnings()).toEqual([{ label: 'WARN', message: UNSENT }])
  })

  it('does no lookup when the coordinator binding is still held', async () => {
    const { run, lookups, warnings } = await startWatched({ drop: false })

    const stopping = settled(run.consumer.stop())
    await advanceUntil(() => stopping.done)

    expect(stopping).toMatchObject({ done: true, value: undefined })
    expect(lookups()).toBe(0)
    expect(run.cluster.findGroupCoordinator).not.toHaveBeenCalled()
    expect(leaveEpochs(run)).toEqual([-1])
    expect(warnings()).toEqual([])
  })
})
