jest.mock('./randomBytes', () =>
  jest.fn((size) => {
    const bytes = Buffer.alloc(size)
    bytes.writeUInt32BE(0, 0)
    return bytes
  })
)

const randomBytes = require('./randomBytes')
const createPartitioner = require('./index')

const partitionMetadata = [0, 1, 2].map((partitionId) => ({ partitionId, leader: partitionId }))

describe('Producer > Partitioner > Legacy > round-robin counters', () => {
  let partitioner

  /** @param {string} topic @returns {number} the partition of a keyless record */
  const keyless = (topic) => partitioner({ topic, partitionMetadata, message: { value: 'v' } })

  beforeEach(() => {
    jest.useFakeTimers({ now: 0 })
    randomBytes.mockClear()
    partitioner = createPartitioner()
  })

  afterEach(() => jest.useRealTimers())

  test('records with a partition or a key create no counter', () => {
    for (let i = 0; i < 1000; i += 1) {
      const message = i % 2 ? { partition: 1, value: 'v' } : { key: `key-${i}`, value: 'v' }
      partitioner({ topic: `topic-${i}`, partitionMetadata, message })
    }

    expect(randomBytes).not.toHaveBeenCalled()
  })

  test('a topic with no keyless record for five minutes loses its counter once 64 topics hold one', () => {
    for (let i = 0; i < 64; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(300001)
    keyless('topic-64')
    expect(randomBytes).toHaveBeenCalledTimes(65)

    keyless('topic-0')

    expect(randomBytes).toHaveBeenCalledTimes(66)
  })

  test('a topic used within five minutes keeps its rotation', () => {
    for (let i = 0; i < 64; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(200000)
    expect(keyless('topic-0')).toBe(2)
    jest.advanceTimersByTime(100001)
    keyless('topic-64')

    expect([keyless('topic-0'), keyless('topic-0')]).toEqual([0, 1])
    expect(randomBytes).toHaveBeenCalledTimes(65)
  })

  test('fewer than 64 topics with a counter are never swept, however long idle', () => {
    for (let i = 0; i < 63; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(300001)
    keyless('topic-63')

    keyless('topic-0')

    expect(randomBytes).toHaveBeenCalledTimes(64)
  })

  test('a counter idle for exactly 300000 ms is kept by a sweep', () => {
    for (let i = 0; i < 64; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(300000)
    keyless('topic-64')

    expect(keyless('topic-0')).toBe(2)
    expect(randomBytes).toHaveBeenCalledTimes(65)
  })

  test('after a burst, the first new topic more than five minutes after the last sweep drops the idle counters', () => {
    // the sweeps at topic-64 and topic-128 keep the whole burst; the next by size waits for 256
    for (let i = 0; i < 200; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(200000)
    for (let i = 0; i < 5; i += 1) keyless(`topic-${i}`)
    jest.advanceTimersByTime(100001)
    keyless('fresh')
    expect(randomBytes).toHaveBeenCalledTimes(201)

    keyless('topic-100')

    expect(randomBytes).toHaveBeenCalledTimes(202)
    expect(keyless('topic-0')).toBe(0)
    expect(randomBytes).toHaveBeenCalledTimes(202)
  })
})
