const PartitionOrder = require('./partitionOrder')

const delivery = (partition = 0, topic = 'topic-a') => ({ batch: { topic, partition } })

describe('Producer > PartitionOrder', () => {
  let order

  beforeEach(() => {
    order = new PartitionOrder()
  })

  test('the first entry of a partition is its head and later ones queue behind it', () => {
    const first = order.enqueue(delivery(0))
    const second = order.enqueue(delivery('0'))

    expect(order.isHead(first)).toBe(true)
    expect(order.isHead(second)).toBe(false)
    expect(order.hasBlocker([{ order: first }, { order: second }])).toBe(true)
    expect(order.hasBlocker([{ order: first }])).toBe(false)
  })

  test('an entry of another partition or topic, a missing entry and a released one are heads', () => {
    const first = order.enqueue(delivery(0))
    const second = order.enqueue(delivery(0))
    const otherPartition = order.enqueue(delivery(1))
    const otherTopic = order.enqueue(delivery(0, 'topic-b'))
    order.release(second)

    expect(order.isHead(otherPartition)).toBe(true)
    expect(order.isHead(otherTopic)).toBe(true)
    expect(order.isHead(second)).toBe(true)
    expect(order.isHead(null)).toBe(true)
    expect(order.isHead(undefined)).toBe(true)
    expect(order.hasBlocker([{ order: first }, { order: null }])).toBe(false)
  })

  test('waitTurn resolves at once for a head and after the head is released for the rest', async () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    let woke = false

    await order.waitTurn(first)
    const waiting = order.waitTurn(second).then(() => {
      woke = true
    })
    await Promise.resolve()
    expect(woke).toBe(false)

    order.release(first)
    await waiting
    expect(woke).toBe(true)
    expect(order.isHead(second)).toBe(true)
  })

  test('waiting twice on one entry shares one pending promise, and a release also wakes it', async () => {
    order.enqueue(delivery())
    const second = order.enqueue(delivery())

    const pending = second.wait()
    expect(second.wait()).toBe(pending)

    order.release(second)
    await pending
    expect(second.wait()).toBe(second.wait())
  })

  test('releasing a middle entry keeps the others in order and releasing the last frees the queue', async () => {
    const first = order.enqueue(delivery())
    const middle = order.enqueue(delivery())
    const last = order.enqueue(delivery())
    const emptiedQueue = first.queue

    order.release(middle)
    expect(order.isHead(last)).toBe(false)
    order.release(first)
    expect(order.isHead(last)).toBe(true)
    order.release(last)

    const fresh = order.enqueue(delivery())
    expect(fresh.queue).not.toBe(emptiedQueue)
    expect(order.isHead(fresh)).toBe(true)
    const behind = order.enqueue(delivery())
    expect(order.isHead(behind)).toBe(false)
  })

  test('releasing an entry twice, or nothing, changes nothing', () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())

    order.release(null)
    order.release(first)
    order.release(first)

    expect(order.isHead(second)).toBe(true)
  })

  test('insertBefore puts the first half of a split ahead of the second half', () => {
    const earlier = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const half = order.insertBefore(delivery(), second)

    expect(order.isHead(earlier)).toBe(true)
    expect(order.isHead(half)).toBe(false)
    order.release(earlier)
    expect(order.isHead(half)).toBe(true)
    expect(order.isHead(second)).toBe(false)
    order.release(half)
    expect(order.isHead(second)).toBe(true)
  })

  test('insertBefore ahead of the head becomes the head', () => {
    const second = order.enqueue(delivery())
    const half = order.insertBefore(delivery(), second)

    expect(order.isHead(half)).toBe(true)
    expect(order.isHead(second)).toBe(false)
  })

  test.each([
    ['is missing', () => undefined],
    [
      'was released',
      (o) => {
        const gone = o.enqueue(delivery())
        o.release(gone)
        return gone
      },
    ],
    ['belongs to another partition', (o) => o.enqueue(delivery(1))],
  ])('insertBefore appends the first half when the second half %s', (_, makeAfter) => {
    const earlier = order.enqueue(delivery())
    const half = order.insertBefore(delivery(), makeAfter(order))

    expect(order.isHead(earlier)).toBe(true)
    expect(order.isHead(half)).toBe(false)
    order.release(earlier)
    expect(order.isHead(half)).toBe(true)
  })

  test('mayFollow lets an entry follow earlier entries queued on the same target only', () => {
    const brokerA = {}
    const brokerB = {}
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())

    expect(order.mayFollow(first, brokerA)).toBe(true)
    expect(order.mayFollow(second)).toBe(false)

    order.queued(first, {}, brokerA)
    expect(order.mayFollow(second)).toBe(true)
    expect(order.mayFollow(second, brokerA)).toBe(true)
    expect(order.mayFollow(second, brokerB)).toBe(false)
    expect(order.mayFollow(third, brokerA)).toBe(false)
    expect(order.hasBlocker([{ order: second }])).toBe(true)

    // second took a place on another broker, so the chain behind first is broken there.
    order.queued(second, {}, brokerB)
    expect(order.mayFollow(third)).toBe(false)
    expect(order.mayFollow(third, brokerA)).toBe(false)
    expect(order.mayFollow(third, brokerB)).toBe(false)

    order.release(first)
    order.queued(second, {}, brokerB)
    expect(order.mayFollow(third)).toBe(true)
    expect(order.mayFollow(third, brokerB)).toBe(true)
  })

  test('mayFollow reads one entry back however long the chain ahead of it is', () => {
    const size = 1000
    const entries = Array.from({ length: size }, () => order.enqueue(delivery()))
    let reads = 0
    for (const entry of entries) {
      let mark = entry.queuedOn
      Object.defineProperty(entry, 'queuedOn', {
        get() {
          reads += 1
          return mark
        },
        set(value) {
          mark = value
        },
      })
    }

    for (const entry of entries) {
      expect(order.mayFollow(entry, 'broker')).toBe(true)
      order.queued(entry, {}, 'broker')
    }

    // A walk over every queued entry ahead would read about size² / 2 = 500000 marks.
    expect(reads).toBeLessThanOrEqual(2 * size)
    reads = 0
    expect(order.mayFollow(entries[size - 1], 'broker')).toBe(true)
    expect(reads).toBe(1)
  })

  test('a place taken before an earlier entry took its own does not chain', () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())
    const fourth = order.enqueue(delivery())

    order.queued(first, {}, 'broker')
    order.queued(third, {}, 'broker')
    order.queued(second, {}, 'broker')

    // third's frame went ahead of second's, so a batch behind third would be refused at its write.
    expect(order.mayFollow(third, 'broker')).toBe(true)
    expect(order.mayFollow(fourth, 'broker')).toBe(false)
    order.release(first)
    order.release(second)
    expect(order.mayFollow(fourth, 'broker')).toBe(false)
    order.release(third)
    expect(order.mayFollow(fourth, 'broker')).toBe(true)
  })

  test('withdraw forgets only its own attempt, and release clears the mark', () => {
    const attempt = {}
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())

    order.queued(first, attempt, 'broker')
    order.withdraw(first, {})
    expect(order.mayFollow(second, 'broker')).toBe(true)
    order.withdraw(first, attempt)
    expect(order.mayFollow(second, 'broker')).toBe(false)

    order.queued(first, attempt, 'broker')
    order.release(first)
    expect(first.queuedOn).toBe(null)
    order.queued(first, attempt, 'broker')
    expect(first.queuedOn).toBe(null)
  })

  test('queued wakes only the next entry', async () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())
    const woke = []
    order.waitTurn(second).then(() => woke.push('second'))
    order.waitTurn(third).then(() => woke.push('third'))

    order.queued(first, {}, 'broker')
    await Promise.resolve()
    expect(woke).toEqual(['second'])
    expect(order.mayFollow(second, 'broker')).toBe(true)
    expect(order.mayFollow(third, 'broker')).toBe(false)

    order.queued(second, {}, 'broker')
    await Promise.resolve()
    expect(woke).toEqual(['second', 'third'])
    expect(order.mayFollow(third, 'broker')).toBe(true)
  })
})
