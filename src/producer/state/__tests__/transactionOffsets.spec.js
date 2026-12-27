const TransactionOffsets = require('../transactionOffsets')
const OffsetOperations = require('../../../consumer/offsetManager/offsetOperations')
const ResetObligations = require('../../../consumer/offsetManager/resetObligations')

const topics = (offset, partition = 0, topic = 'topic') => [
  { topic, partitions: [{ partition, offset, leaderEpoch: 7, metadata: 'saved' }] },
]
const build = () => {
  const logger = { error: jest.fn() }
  const offsets = new TransactionOffsets(logger)
  const ledger = new OffsetOperations()
  const cluster = { markOffsetAsCommitted: jest.fn() }
  const call = (value, group = 'group') => offsets.snapshot(ledger, group, value)
  return { offsets, ledger, cluster, logger, call }
}

describe('Transactional offset staging', () => {
  test('a raw cell conversion failure leaves the ledger untouched', () => {
    const ledger = new OffsetOperations()
    const error = new Error('cannot convert partition')
    const partition = {
      valueOf() {
        throw error
      },
    }
    expect(() =>
      ledger.begin(
        [
          { topic: 'topic', partition: 0 },
          { topic: 'topic', partition },
        ],
        { mutation: true }
      )
    ).toThrow(error)
    expect(ledger.openTickets).toBe(0)
    expect(ledger.clock).toBe(0)
    expect(ledger.intent).toBe(0)
    expect(ledger.size()).toBe(0)
  })

  test('wire fields are immutable copies and the fence precedes an applied mutation', () => {
    const { offsets, ledger, cluster, call } = build()
    const input = topics('9')
    const snapshot = call(input)
    input[0].topic = 'changed'
    input[0].partitions[0].offset = '99'
    input[0].partitions[0].metadata = 'changed'
    input[0].partitions.push({ partition: 1, offset: '55' })
    expect(snapshot.topics).toEqual(topics('9'))
    expect(Object.isFrozen(snapshot.topics[0].partitions[0])).toBe(true)
    ledger.touchTopic('topic')
    offsets.stage(snapshot)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted).not.toHaveBeenCalled()
    expect(ledger.size()).toBe(0)
  })

  test.each([
    ['9', '2'],
    ['2', '9'],
  ])('the last call wins for %s then %s', (first, last) => {
    const { offsets, ledger, cluster, call } = build()
    offsets.stage(call(topics(first)))
    offsets.stage(call(topics(last)))
    expect(offsets.snapshots.size).toBe(1)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted).toHaveBeenCalledTimes(1)
    expect(cluster.markOffsetAsCommitted).toHaveBeenCalledWith(
      { groupId: 'group', topic: 'topic', partition: 0, offset: last },
      expect.objectContaining({ mutation: true })
    )
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted).toHaveBeenCalledTimes(1)
    expect(ledger.size()).toBe(0)
  })

  test('overlap retains only unreplaced cells, across groups and topics', () => {
    const { offsets, ledger, cluster, call } = build()
    const a = call([
      {
        topic: 'topic',
        partitions: [
          { partition: 0, offset: '8' },
          { partition: 1, offset: '7' },
        ],
      },
    ])
    offsets.stage(a)
    offsets.stage(call(topics('2')))
    offsets.stage(call(topics('3', 0, 'other')))
    offsets.stage(call(topics('4'), 'other-group'))
    expect(offsets.snapshots.size).toBe(4)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted.mock.calls.map(([value]) => value)).toEqual([
      { groupId: 'group', topic: 'topic', partition: 0, offset: '2' },
      { groupId: 'group', topic: 'topic', partition: 1, offset: '7' },
      { groupId: 'group', topic: 'other', partition: 0, offset: '3' },
      { groupId: 'other-group', topic: 'topic', partition: 0, offset: '4' },
    ])
    expect(ledger.size()).toBe(0)
  })

  test.each([[[]], [[{ topic: 'topic', partitions: [] }]]])(
    'empty topics acquire no fence for %j',
    (input) => {
      const { offsets, ledger, cluster, call } = build()
      const begin = jest.spyOn(ledger, 'begin')
      offsets.stage(call(input))
      offsets.release()
      expect(begin).not.toHaveBeenCalled()
      expect(ledger.size()).toBe(0)
      offsets.publish(cluster)
      expect(cluster.markOffsetAsCommitted).not.toHaveBeenCalled()
    }
  )

  test('a newer applied mutation suppresses only its own cell', () => {
    const { offsets, ledger, cluster, call } = build()
    offsets.stage(
      call([
        {
          topic: 'topic',
          partitions: [
            { partition: 0, offset: '8' },
            { partition: 1, offset: '7' },
          ],
        },
      ])
    )
    const mutation = ledger.begin([{ topic: 'topic', partition: 0 }], { mutation: true })
    ledger.apply(mutation, 'topic', 0)
    ledger.end(mutation)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted.mock.calls).toEqual([
      [
        { groupId: 'group', topic: 'topic', partition: 1, offset: '7' },
        expect.objectContaining({ mutation: true }),
      ],
    ])
    expect(ledger.size()).toBe(0)
  })

  test('successful publication settles every attached consumer obligation', () => {
    const { offsets, ledger, cluster, call } = build()
    const tables = [new ResetObligations(), new ResetObligations()]
    for (const table of tables) {
      table.claimAssignment(new Map([['topic', new Set([0])]]))
      table.owe('topic', 'incarnation')
      table.attachTo(ledger)
      expect(table.isOwed('topic', 0)).toBe(true)
    }
    offsets.stage(call(topics('2')))
    offsets.publish(cluster)
    for (const table of tables) {
      expect(table.isOwed('topic', 0)).toBe(false)
      table.clear()
    }
    expect(ledger.size()).toBe(0)
  })

  test('release ends staged and outstanding fences and permanently forfeits late acceptance', () => {
    const { offsets, ledger, cluster, call } = build()
    offsets.stage(call(topics('2')))
    const waiting = call(topics('9', 1))
    offsets.release()
    offsets.release()
    offsets.stage(waiting)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted).not.toHaveBeenCalled()
    expect(offsets.snapshots.size).toBe(0)
    expect(ledger.size()).toBe(0)
  })

  test('a failed call ends only its own fence', () => {
    const { offsets, ledger, cluster, call } = build()
    offsets.stage(call(topics('2')))
    const failed = call(topics('9', 1))
    offsets.abandon(failed)
    offsets.abandon(failed)
    offsets.publish(cluster)
    expect(cluster.markOffsetAsCommitted.mock.calls).toEqual([
      [
        { groupId: 'group', topic: 'topic', partition: 0, offset: '2' },
        expect.objectContaining({ mutation: true }),
      ],
    ])
    expect(ledger.size()).toBe(0)
  })

  test('a retried call owns the chain until it settles, and rejection frees the next slot', async () => {
    const { offsets, call } = build()
    let release
    const held = new Promise((resolve) => {
      release = resolve
    })
    const order = []
    const first = offsets.enqueue(call(topics('2')), async () => {
      order.push('a')
      await held
      order.push('retry')
      throw new Error('call failed')
    })
    const rejection = first.catch((error) => error)
    const second = offsets.enqueue(call(topics('9')), async () => {
      order.push('b')
    })
    await Promise.resolve()
    expect(order).toEqual(['a'])
    release()
    expect(await rejection).toHaveProperty('message', 'call failed')
    await second
    expect(order).toEqual(['a', 'retry', 'b'])
    offsets.release()
  })

  test.each([false, true])(
    'publication failure is contained, including throwing logger=%s',
    (throws) => {
      const { offsets, ledger, cluster, logger, call } = build()
      offsets.stage(call(topics('2')))
      offsets.stage(call(topics('7', 1)))
      cluster.markOffsetAsCommitted.mockImplementationOnce(() => {
        throw new Error('cache failure')
      })
      if (throws)
        logger.error.mockImplementation(() => {
          throw new Error('observer failure')
        })
      expect(() => offsets.publish(cluster)).not.toThrow()
      expect(logger.error).toHaveBeenCalledWith(
        'Committed transaction offset cache publication failed',
        { error: 'cache failure' }
      )
      expect(cluster.markOffsetAsCommitted).toHaveBeenCalledTimes(2)
      expect(ledger.size()).toBe(0)
    }
  )
})

describe('Transactional offset input dependencies', () => {
  const acquisition = () => ({
    acquiredAt: 1,
    changedAt: 1,
    recreatedAt: 0,
    soughtAt: 0,
    retired: false,
  })

  test('each acquisition keeps its earliest batch, whatever the offsets staged later', () => {
    const { offsets, call } = build()
    const cell = acquisition()
    offsets.enlist(cell, 5)
    offsets.enlist(cell, 3)
    offsets.enlist(cell, 9)
    offsets.stage(call(topics('1')))
    offsets.stage(call(topics('2')))
    expect([...offsets.inputs]).toEqual([[cell, 3]])

    cell.soughtAt = 4
    expect(offsets.supersededInput()).toEqual({ acquisition: cell, acquireClock: 3 })
    offsets.release()
  })

  test('a retired or recreated acquisition supersedes its input; another acquisition is unaffected', () => {
    const { offsets } = build()
    const retired = acquisition()
    const recreated = acquisition()
    const healthy = acquisition()
    offsets.enlist(healthy, 2)
    expect(offsets.supersededInput()).toBeNull()

    offsets.enlist(retired, 2)
    retired.retired = true
    expect(offsets.supersededInput()).toEqual({ acquisition: retired, acquireClock: 2 })

    offsets.sealInputs()
    offsets.enlist(recreated, 2)
    recreated.recreatedAt = 3
    expect(offsets.supersededInput()).toEqual({ acquisition: recreated, acquireClock: 2 })
  })

  test('sealing and release drop every input; a new transaction starts with none', () => {
    const { offsets } = build()
    expect(offsets.inputs).toBeNull()
    expect(offsets.supersededInput()).toBeNull()

    const cell = acquisition()
    offsets.enlist(cell, 1)
    cell.soughtAt = 2
    offsets.sealInputs()
    expect(offsets.inputs).toBeNull()
    expect(offsets.supersededInput()).toBeNull()

    offsets.enlist(cell, 1)
    offsets.release()
    expect(offsets.inputs).toBeNull()
    expect(offsets.supersededInput()).toBeNull()
  })
})

describe('Transactional offset copy of malformed input', () => {
  test.each([
    ['null', null],
    ['an object', { topic: 'topic', partitions: [] }],
    ['a string', 'topic'],
  ])('refuses topics given as %s, before reading anything', (_, value) => {
    expect(() => TransactionOffsets.copy(value)).toThrow(
      new TypeError('Offset topics must be an array')
    )
  })

  test.each([
    ['missing', undefined],
    ['an object', { partition: 0, offset: '1' }],
    ['null', null],
  ])('refuses the partitions of a topic given as %s', (_, partitions) => {
    expect(() => TransactionOffsets.copy([{ topic: 'topic', partitions }])).toThrow(
      new TypeError('Offset partitions must be an array')
    )
  })
})
