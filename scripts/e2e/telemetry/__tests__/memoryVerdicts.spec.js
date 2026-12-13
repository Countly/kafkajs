const fs = require('fs')
const { ordinaryOwnership } = require('../semantics')
const { readBrokerCapture } = require('../../../../testHelpers/brokerCapture')
const { verifyScenario } = require('../evidence')
const {
  buildShutdownModel,
  writeShutdownArchive,
} = require('../../../../testHelpers/segmentArchiveFixture')
const { bounded, delay, liveRun } = require('../../../../src/producer/__tests__/fixtures/bounded')

const SHARE_IDENTITY = { owner: 'share', clientId: 'share' }

// A refused connection owns only its first, closed, successfully negotiated bootstrap socket.
const refusal = () => ({
  status: 'rejected',
  name: 'KafkaJSShareGroupsNotSupportedError',
  reason: 'api-version-range',
  apiKey: 78,
  shareVersion: 0,
})
const refusedWire = () => ({
  owner: 'share',
  sockets: [{ id: 1, node: '1', kind: 'undecided', closedAt: 5 }],
  records: [
    { type: 'connect', socketId: 1, node: '1', at: 1 },
    {
      type: 'request',
      owner: 'share',
      socketId: 1,
      node: '1',
      clientId: 'share',
      apiKey: 18,
      apiVersion: 5,
      writeAt: 2,
      response: { errorCode: 35, responseAt: 3, ranges: { 18: [0, 4] } },
    },
    {
      type: 'request',
      owner: 'share',
      socketId: 1,
      node: '1',
      clientId: 'share',
      apiKey: 18,
      apiVersion: 4,
      writeAt: 3.5,
      response: { errorCode: 0, responseAt: 4, ranges: { 18: [0, 4], 78: [1, 1] } },
    },
  ],
})

describe('memory-gates refused bootstrap ownership', () => {
  test('accepts only the proven refused first bootstrap after fallback and close', () => {
    expect(ordinaryOwnership(refusedWire(), { ...SHARE_IDENTITY, refusal: refusal() })).toEqual([
      '1:refused-bootstrap',
    ])
  })
  test('requires the absent advertised capability for the 4.0.2 refusal', () => {
    const t = refusedWire()
    const outcome = { ...refusal(), reason: 'api-not-advertised', apiKey: 76 }
    expect(ordinaryOwnership(t, { ...SHARE_IDENTITY, refusal: outcome })).toEqual([
      '1:refused-bootstrap',
    ])
    t.records[2].response.ranges[76] = [0, 0]
    expect(() => ordinaryOwnership(t, { ...SHARE_IDENTITY, refusal: outcome })).toThrow()
  })
  test.each(['4.0.2', '4.1.2'])(
    'preserves the captured %s capability refusal after fallback',
    (line) => {
      const outcome =
        line === '4.0.2' ? { ...refusal(), reason: 'api-not-advertised', apiKey: 76 } : refusal()
      expect(
        ordinaryOwnership(connectedWire(line), { ...SHARE_IDENTITY, refusal: outcome })
      ).toEqual(['1:refused-bootstrap'])
    }
  )
  test.each([
    ['an extra setup socket', (t) => t.sockets.push({ id: 2, node: '1', kind: 'normal' })],
    [
      'a telemetry socket',
      (t) => {
        t.sockets[0].kind = 'telemetry'
      },
    ],
    [
      'an unclosed socket',
      (t) => {
        delete t.sockets[0].closedAt
      },
    ],
    [
      'a failed fallback',
      (t) => {
        t.records[2].response.errorCode = 35
      },
    ],
    [
      'a compatible capability',
      (t) => {
        t.records[2].response.ranges[78] = [0, 1]
      },
    ],
    [
      'a different first physical connect',
      (t) => {
        t.records[0].socketId = 2
      },
    ],
    [
      'extra setup traffic',
      (t) => {
        t.records.push({ ...t.records[2] })
      },
    ],
  ])('rejects %s', (_name, change) => {
    const wire = refusedWire()
    change(wire)
    expect(() => ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: refusal() })).toThrow()
  })
})

/**
 * Replays a connect-only share bootstrap using the committed broker ranges. Older brokers reject
 * ApiVersions v5 before accepting v4; 4.4.0 answers the first request successfully.
 * @param {string} line captured broker version
 * @returns {object} closed physical socket and its negotiation records
 */
const connectedWire = (line = '4.4.0') => {
  const wire = refusedWire()
  wire.owner = 'share'
  const ranges = readBrokerCapture(line).apiRanges
  wire.records[2].response.ranges = ranges
  if (ranges[18][1] >= 5) {
    wire.records.splice(1, 1)
    wire.records[1].apiVersion = 5
  }
  return wire
}

describe('memory-gates connected share bootstrap ownership', () => {
  const outcome = { status: 'connected' }
  test.each(['4.2.2', '4.3.1', '4.3.2', '4.4.0'])(
    'owns only the closed connect-only bootstrap with captured %s negotiation',
    (line) => {
      const wire = connectedWire(line)
      expect(ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: outcome })).toEqual([
        '1:bootstrap',
      ])
      expect(wire.sockets[0].kind).toBe('undecided')
      expect(wire.sockets[0].foregroundBootstrap).not.toBe(true)
    }
  )
  test.each([
    [22, 14100.435606, 14100.955878, 14101.786546, 14105.161956],
    [26, 14957.455607, 14958.025168, 14959.099669, 14962.658055],
  ])(
    'replays the recorded Node %s quiet socket without relabelling it',
    (_node, at, write, response, close) => {
      const wire = connectedWire()
      wire.records[0].at = at
      wire.records[1].writeAt = write
      wire.records[1].response.responseAt = response
      wire.sockets[0].closedAt = close
      expect(wire.records.map((r) => [r.type, r.apiKey, r.apiVersion])).toEqual([
        ['connect', undefined, undefined],
        ['request', 18, 5],
      ])
      expect(ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: outcome })).toEqual([
        '1:bootstrap',
      ])
      expect(wire.sockets[0].kind).toBe('undecided')
    }
  )
  test.each([
    ['extra socket', (t) => t.sockets.push({ id: 2, node: '1', kind: 'undecided' })],
    [
      'telemetry socket',
      (t) => {
        t.sockets[0].kind = 'telemetry'
      },
    ],
    [
      'unclosed socket',
      (t) => {
        delete t.sockets[0].closedAt
      },
    ],
    [
      'failed negotiation',
      (t) => {
        t.records[1].response.errorCode = 35
      },
    ],
    [
      'unanswered negotiation',
      (t) => {
        delete t.records[1].response
      },
    ],
    [
      'different connect',
      (t) => {
        t.records[0].socketId = 2
      },
    ],
    [
      'different request node',
      (t) => {
        t.records[1].node = '2'
      },
    ],
    [
      'request before connect',
      (t) => {
        t.records[1].writeAt = 0
      },
    ],
    [
      'response before write',
      (t) => {
        t.records[1].response.responseAt = 0
      },
    ],
    [
      'close before response',
      (t) => {
        t.sockets[0].closedAt = 0
      },
    ],
    [
      'unadvertised negotiation version',
      (t) => {
        t.records[1].response.ranges[18] = [0, 4]
      },
    ],
    [
      'missing share API',
      (t) => {
        delete t.records[1].response.ranges[78]
      },
    ],
    [
      'advertised GetTelemetrySubscriptions',
      (t) => {
        t.records[1].response.ranges[71] = [0, 0]
      },
    ],
    [
      'advertised PushTelemetry',
      (t) => {
        t.records[1].response.ranges[72] = [0, 0]
      },
    ],
    [
      'extra GetTelemetrySubscriptions',
      (t) => {
        t.records.push({ ...t.records[1], apiKey: 71 })
      },
    ],
    [
      'extra successful negotiation',
      (t) => {
        t.records.push({ ...t.records[1] })
      },
    ],
  ])('rejects %s as connected bootstrap proof', (_name, mutate) => {
    const wire = connectedWire()
    mutate(wire)
    expect(() => ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: outcome })).toThrow()
  })
  test('requires the public connected outcome for a quiet bootstrap', () => {
    expect(() => ordinaryOwnership(connectedWire(), SHARE_IDENTITY)).toThrow(
      'Unowned or additional quiet socket'
    )
  })
  test('requires one client and ordered fallback after a version refusal', () => {
    const wire = connectedWire('4.3.1')
    wire.records[1].clientId = 'other'
    expect(() => ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: outcome })).toThrow()
    wire.records[1].clientId = 'share'
    wire.records[1].response.responseAt = 4
    expect(() => ordinaryOwnership(wire, { ...SHARE_IDENTITY, refusal: outcome })).toThrow()
  })
})

describe('memory-gates bootstrap identity', () => {
  test.each([
    ['4.3.1', 'transcript owner'],
    ['4.3.1', 'request owner'],
    ['4.3.1', 'every request client id'],
    ['4.3.1', 'entire identity'],
    ['4.4.0', 'transcript owner'],
    ['4.4.0', 'request owner'],
    ['4.4.0', 'every request client id'],
    ['4.4.0', 'entire identity'],
  ])('rejects captured %s bootstrap with a replaced %s', (line, replacement) => {
    const wire = connectedWire(line)
    const options = { ...SHARE_IDENTITY, refusal: { status: 'connected' } }
    expect(ordinaryOwnership(wire, options)).toEqual(['1:bootstrap'])
    if (['transcript owner', 'entire identity'].includes(replacement)) wire.owner = 'producer'
    for (const request of wire.records.filter((r) => r.type === 'request')) {
      if (['request owner', 'entire identity'].includes(replacement)) request.owner = 'producer'
      if (['every request client id', 'entire identity'].includes(replacement))
        request.clientId = 'foreign'
    }
    expect(() => ordinaryOwnership(wire, options)).toThrow()
  })
  test.each(['owner', 'clientId'])('requires the caller to supply the expected %s', (field) => {
    const wire = connectedWire()
    const options = { ...SHARE_IDENTITY, refusal: { status: 'connected' } }
    delete options[field]
    expect(() => ordinaryOwnership(wire, options)).toThrow()
  })
})

describe('memory-gates setup-only socket ownership', () => {
  const request = (socketId, apiKey, at, ranges = { 1: [0, 17], 3: [0, 13], 78: [0, 2] }) => ({
    type: 'request',
    owner: 'share',
    socketId,
    apiKey,
    clientId: 'share',
    writeAt: at,
    response: apiKey === 18 ? { errorCode: 0, responseAt: at + 1, ranges } : { responseAt: at + 1 },
  })
  // Sockets as [id, kind, ...apiKeys]; every socket opens on node 2 after bootstrap socket 1.
  const wire = (...sockets) => ({
    owner: 'share',
    sockets: [
      { id: 1, node: '1', kind: 'normal', foregroundBootstrap: true },
      ...sockets.map(([id, kind]) => ({ id, node: '2', kind })),
    ],
    records: sockets.flatMap(([id, , ...keys]) =>
      keys.map((key, i) => request(id, key, id * 10 + i * 2))
    ),
  })
  const data = (id, key = 78) => [id, 'normal', 18, key]
  const quiet = (id) => [id, 'undecided', 18]

  test.each([
    ['a socket that only negotiated, beside an answered fetch', wire(quiet(2), data(3))],
    [
      'a quiet socket beside a working slot 0 and its fetch socket',
      wire(quiet(2), [3, 'normal', 18, 3], data(4)),
    ],
    [
      'a quiet socket between two pools, one with a working slot 0',
      wire(data(3, 1), quiet(4), [5, 'normal', 18, 10], data(6, 1)),
    ],
    [
      'a quiet socket opened before a fetch socket that redialled alone',
      wire(data(3), quiet(4), data(5)),
    ],
  ])('rejects %s', (_, transcript) => {
    expect(() => ordinaryOwnership(transcript, SHARE_IDENTITY)).toThrow(
      'Unowned or additional quiet socket'
    )
  })
  test('rejects a telemetry socket that only negotiated with a broker without telemetry', () => {
    const transcript = wire(data(2, 1))
    transcript.sockets.push({ id: 3, node: '2', kind: 'undecided' })
    transcript.records.push(request(3, 18, 40, { 1: [0, 17] }))
    expect(() => ordinaryOwnership(transcript, SHARE_IDENTITY)).toThrow(
      'Unowned or additional quiet socket'
    )
  })
  test('owns a node by its one data socket', () => {
    expect(ordinaryOwnership(wire(data(2)), SHARE_IDENTITY)).toEqual(['1:bootstrap', '2:ordinary'])
  })
  test('owns a fetch socket that redialled alone and negotiated on its new socket', () => {
    expect(ordinaryOwnership(wire(data(2, 1), data(3, 1)), SHARE_IDENTITY)).toEqual([
      '1:bootstrap',
      '2:ordinary',
    ])
  })
})

describe('D142 shutdown archive verdicts', () => {
  let archive
  afterEach(() => {
    if (archive) fs.rmSync(archive.directory, { recursive: true, force: true })
  })
  test.each([
    [
      'pending identity',
      (m) => {
        m.results.resources.final.identities.pending = [99]
      },
      'Owned resources survive the quiet window',
    ],
    [
      'listener registration',
      (m) => {
        m.results.resources.final.registrations.process.events.exit.push(99)
      },
      'Listener registrations differ',
    ],
    [
      'owned timer',
      (m) => {
        m.segments.get('producer-ep-0').transcript.cleanup.timers = 1
      },
      'timers',
    ],
    [
      'observer listener',
      (m) => {
        m.segments.get('producer-ep-0').transcript.cleanup.attached = 1
      },
      'attached',
    ],
    [
      'unclosed socket',
      (m) => {
        delete m.segments.get('producer-ep-0').transcript.sockets[0].closedAt
      },
      'A segment socket never closed',
    ],
  ])(
    'keeps a bad %s ledger functional but fails the required memory verdict',
    (_name, mutate, message) => {
      const { verifyMemoryScenario } = require('../memoryVerdicts')
      const model = buildShutdownModel()
      mutate(model)
      archive = writeShutdownArchive(model)
      expect(() => verifyScenario(archive.record, archive.directory)).not.toThrow()
      expect(() => verifyMemoryScenario(archive.record, archive.directory)).toThrow(message)
    }
  )
})

describe('configured share oracle envelope', () => {
  beforeEach(() => {
    jest.useFakeTimers()
    liveRun.reset()
  })
  afterEach(() => {
    jest.useRealTimers()
    liveRun.reset()
  })
  const run = (options) =>
    require('../shareEnvelope').runShareEnvelope({
      signal: new AbortController().signal,
      remainingMs: 30000,
      bounded,
      taint: (e) => liveRun.taint(e),
      ...options,
    })
  test('fits cold recovery and assignment, the full 3000 ms observation and cleanup', async () => {
    const events = []
    const start = Date.now()
    const result = run({
      work: async (scope) => {
        for (const [name, ms] of [
          ['fault recovery', 8500],
          ['assignment', 8000],
          ['verifier startup', 5000],
          ['observation', 3000],
          ['raw oracle', 1000],
        ]) {
          await delay(scope, ms)
          events.push([name, Date.now() - start])
        }
        return 'oracle passed'
      },
      cleanup: async (scope) => {
        await delay(scope, 1900)
        events.push(['cleanup', Date.now() - start])
      },
    })
    await jest.advanceTimersByTimeAsync(29400)
    await expect(result).resolves.toBe('oracle passed')
    expect(events).toEqual([
      ['fault recovery', 8500],
      ['assignment', 16500],
      ['verifier startup', 21500],
      ['observation', 24500],
      ['raw oracle', 25500],
      ['cleanup', 27400],
    ])
  })
  test('rejects over-budget work and still joins local cleanup', async () => {
    let cleaned = false
    const result = run({
      work: (scope) => delay(scope, 29000),
      cleanup: async (scope) => {
        await delay(scope, 1900)
        cleaned = true
      },
    })
    await Promise.all([
      expect(result).rejects.toThrow('28000 ms'),
      jest.advanceTimersByTimeAsync(30000),
    ])
    expect(cleaned).toBe(true)
  })
  test('refuses admission below the full envelope before doing work', async () => {
    let started = false
    await expect(
      run({
        remainingMs: 29999,
        work: () => {
          started = true
        },
        cleanup: async () => {},
      })
    ).rejects.toThrow('remaining budget')
    expect(started).toBe(false)
  })
  test('fails and taints an over-budget cleanup', async () => {
    const result = run({ work: async () => 'ok', cleanup: (scope) => delay(scope, 2100) })
    await Promise.all([
      expect(result).rejects.toThrow('2000 ms'),
      jest.advanceTimersByTimeAsync(2500),
    ])
    expect(liveRun.tainted).toBe(true)
  })
})
