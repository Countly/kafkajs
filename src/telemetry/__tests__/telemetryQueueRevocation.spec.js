const Cluster = require('../../cluster')
const ClientTelemetry = require('../client')
const TelemetryMetrics = require('../metrics')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')
const { newLogger } = require('testHelpers')

/** @returns {Promise<void>} one event-loop turn */
const turn = () => new Promise((resolve) => setImmediate(resolve))

/**
 * @param {() => boolean} condition what the scripted cluster is expected to reach
 * @returns {Promise<void>} resolves once it holds, and fails the test when it never does
 */
const until = async (condition) => {
  for (let attempt = 0; attempt < 100 && !condition(); attempt++) await turn()
  expect(condition()).toBe(true)
}

/** @returns {{ clock: object, timers: object[] }} a manual clock that records every timer */
const fakeClock = () => {
  const timers = []
  const clock = {
    time: 0,
    now: () => clock.time,
    random: () => 0.5,
    setTimeout: (fn, delay) => {
      const timer = { fn, delay, cleared: false }
      timers.push(timer)
      return timer
    },
    clearTimeout: (timer) => {
      if (timer) timer.cleared = true
    },
  }
  return { clock, timers }
}

/**
 * Runs the client's armed schedule timer (not its 30 second watchdog) at its due time.
 * @param {{ clock: object, timers: object[] }} manual
 * @returns {void}
 */
const fire = ({ clock, timers }) => {
  const timer = timers.find(({ cleared, fired, delay }) => !cleared && !fired && delay !== 30000)
  timer.fired = true
  clock.time += timer.delay
  timer.fn()
}

const TELEMETRY_APIS = ['GetTelemetrySubscriptions', 'PushTelemetry']

describe('Telemetry leaves an endpoint Metadata withdrew', () => {
  test("a Get held on the old endpoint of a moved broker is abandoned, its socket closes, its late failure is ignored, and the next Get goes to the broker's new endpoint", async () => {
    const scripted = createScriptedCluster({
      profile: 'telemetry',
      nodes: [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9092 },
        { id: 11, host: 'node1', port: 9192 },
      ],
    })
    let node1Port = 9092
    scripted.answer('Metadata', () => ({
      brokers: [
        { nodeId: 0, host: 'node0', port: 9092, rack: null },
        { nodeId: 1, host: 'node1', port: node1Port, rack: null },
      ],
      controllerId: 0,
      topics: [],
      errorCode: 0,
    }))
    const cluster = new Cluster({
      logger: newLogger(),
      brokers: ['node0:9092'],
      socketFactory: scripted.socketFactory,
      clientId: 'telemetry-move',
      connectionTimeout: 1000,
      requestTimeout: 1000,
      enforceRequestTimeout: false,
      retry: { retries: 0 },
      allowAutoTopicCreation: false,
      maxInFlightRequests: 5,
    })
    const manual = fakeClock()
    const client = new ClientTelemetry({
      kind: 'producer',
      metrics: new TelemetryMetrics({ kind: 'producer' }),
      transport: cluster.createTelemetryTransport(manual.clock),
      clock: manual.clock,
      config: { enableMetricsPush: true },
    })
    const built = jest.spyOn(cluster.connectionPoolBuilder, 'buildTelemetry')
    try {
      await cluster.connect()
      await cluster.brokerPool.refreshMetadata([])
      const oldBroker = cluster.brokerPool.brokers[1]
      await oldBroker.connect()

      const hold = scripted.holdReply({ api: 'GetTelemetrySubscriptions' })
      client.resume()
      fire(manual)
      const getRecord = await hold.executed()
      expect(getRecord.node).toBe(1)
      expect(client.candidate).toMatchObject({ nodeId: 1, host: 'node1', port: 9092 })

      node1Port = 9192
      await cluster.brokerPool.refreshMetadata([])
      for (let attempt = 0; attempt < 10; attempt++) await turn()

      expect(oldBroker.retired).toBe(true)
      expect(client.candidate).toBeNull()
      expect(client.handle).toBeNull()
      expect(client.running).toBeNull()
      expect(scripted.socketOf(1, getRecord.generation).destroyed).toBe(true)
      expect(getRecord.answeredOrder).toBeUndefined()
      expect(client.failures).toBe(0)
      expect(client.state).not.toBe('BACKOFF')

      await cluster.brokerPool.brokers[1].connect()
      fire(manual)
      await until(() => scripted.tally('GetTelemetrySubscriptions') === 2)

      const telemetry = scripted
        .requests()
        .filter(({ api }) => TELEMETRY_APIS.includes(api))
        .map(({ api, node }) => [api, node])
      expect(telemetry).toEqual([
        ['GetTelemetrySubscriptions', 1],
        ['GetTelemetrySubscriptions', 11],
      ])
      expect(built).toHaveBeenCalledTimes(2)
      expect(built.mock.calls[1][0]).toMatchObject({ nodeId: 1, host: 'node1', port: 9192 })
    } finally {
      scripted.cancelReplyHolds()
      client.suspend()
      await cluster.disconnect()
    }
  })
})
