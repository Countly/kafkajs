const { matchWireRequests } = require('../telemetryJoin')

const wireRequest = (requestKey, socketId, correlation, apiKey = 18) => ({
  requestKey,
  socketId,
  node: '1',
  correlation,
  apiKey,
  apiVersion: 5,
  clientId: 'client',
})

const event = (correlationId, observedAt, apiKey = 18) => ({
  node: '1',
  correlationId,
  apiKey,
  apiVersion: 5,
  clientId: 'client',
  observedAt,
})

const join = (wire, connects, events) =>
  matchWireRequests({ wire, connects, events, nodeOf: (e) => e.node })

describe('matchWireRequests', () => {
  test('tells a retired bootstrap socket from the node socket that restarts at correlation 0', () => {
    const wire = [wireRequest('boot', 1, 0), wireRequest('node', 4, 0)]
    const connects = [
      { socketId: 1, at: 10 },
      { socketId: 4, at: 50 },
    ]
    const events = [event(0, 20), event(0, 60)]

    const sameIdentity = (e) => wire.filter((w) => w.correlation === e.correlationId)
    expect(sameIdentity(events[0])).toHaveLength(2)
    expect(join(wire, connects, events).map((w) => w.requestKey)).toEqual(['boot', 'node'])
  })

  test('joins a reconnect to the node that restarted its correlation ids', () => {
    const wire = [
      wireRequest('first', 2, 0),
      wireRequest('second', 7, 0),
      wireRequest('later', 7, 1),
    ]
    const connects = [
      { socketId: 2, at: 10 },
      { socketId: 7, at: 100 },
    ]
    const events = [event(0, 20), event(0, 120), event(1, 130)]

    expect(join(wire, connects, events).map((w) => w.requestKey)).toEqual([
      'first',
      'second',
      'later',
    ])
  })

  test('never joins an event to a socket that connected after it was observed', () => {
    const wire = [wireRequest('late', 4, 0)]
    expect(() => join(wire, [{ socketId: 4, at: 50 }], [event(0, 20)])).toThrow('matches 0')
  })

  test('refuses an event that two connected sockets could both own', () => {
    const wire = [wireRequest('a', 1, 0), wireRequest('b', 2, 0)]
    const connects = [
      { socketId: 1, at: 10 },
      { socketId: 2, at: 12 },
    ]
    expect(() => join(wire, connects, [event(0, 20)])).toThrow('matches 2')
  })

  test('claims each wire request once', () => {
    const wire = [wireRequest('only', 1, 0)]
    expect(() => join(wire, [{ socketId: 1, at: 10 }], [event(0, 20), event(0, 30)])).toThrow(
      'matches 0'
    )
  })
})
