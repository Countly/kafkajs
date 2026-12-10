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

    order.queued(second, {}, brokerB)
    expect(order.mayFollow(third)).toBe(true)
    expect(order.mayFollow(third, brokerA)).toBe(false)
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

  test('queued wakes only the later entries that may now follow', async () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())
    const fourth = order.enqueue(delivery())
    const woke = []
    order.waitTurn(third).then(() => woke.push('third'))
    order.waitTurn(fourth).then(() => woke.push('fourth'))

    order.queued(first, {}, 'broker')
    order.queued(third, {}, 'broker')
    await Promise.resolve()
    expect(woke).toEqual([])

    order.queued(second, {}, 'broker')
    await Promise.resolve()
    expect(woke).toEqual(['third', 'fourth'])
    expect(order.mayFollow(fourth, 'broker')).toBe(true)
  })

  test('releasing a queued head wakes the queued entries behind it and the one they lead to', async () => {
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())
    const fourth = order.enqueue(delivery())
    const woke = []
    order.waitTurn(third).then(() => woke.push('third'))
    order.waitTurn(fourth).then(() => woke.push('fourth'))
    order.queued(second, {}, 'broker')
    await Promise.resolve()
    expect(woke).toEqual([])

    order.release(first)
    await Promise.resolve()
    expect(woke).toEqual(['third'])
    expect(order.mayFollow(fourth)).toBe(false)
  })

  test('aheadHanded holds while every earlier entry is handed, and withdraw wakes the later ones', async () => {
    const attempt = {}
    const first = order.enqueue(delivery())
    const second = order.enqueue(delivery())
    const third = order.enqueue(delivery())

    expect(order.aheadHanded(first)).toBe(false)
    expect(order.aheadHanded(third)).toBe(false)
    order.handed(first, attempt)
    expect(order.aheadHanded(second)).toBe(true)
    expect(order.aheadHanded(third)).toBe(false)
    order.handed(second, {})
    expect(order.aheadHanded(third)).toBe(true)

    let woke = false
    order.waitTurn(third).then(() => {
      woke = true
    })
    order.withdraw(first, {})
    await Promise.resolve()
    expect(woke).toBe(false)
    expect(order.aheadHanded(third)).toBe(true)

    order.withdraw(first, attempt)
    await Promise.resolve()
    expect(woke).toBe(true)
    expect(order.aheadHanded(third)).toBe(false)

    order.handed(first, attempt)
    order.release(first)
    expect(first.handedBy).toBe(null)
  })
})
