const { detachBytes } = require('./detachBytes')

describe('Protocol > RecordBatch > detachBytes', () => {
  const answer = Buffer.alloc(4 * 1024 * 1024, 7)

  test('copies a small slice out of a large answer, keeping its bytes', () => {
    const slice = answer.subarray(100, 110)
    const detached = detachBytes(slice)
    expect(detached.buffer).not.toBe(answer.buffer)
    expect(detached.buffer.byteLength).toBeLessThan(answer.length)
    expect(detached).toEqual(slice)
  })

  test('copies an empty slice, which would otherwise still hold the answer', () => {
    expect(detachBytes(answer.subarray(5, 5)).buffer).not.toBe(answer.buffer)
  })

  test('keeps null, a value above half a pool slab and a slice of a small or pooled answer', () => {
    const small = Buffer.alloc(2 * Buffer.poolSize)
    expect(detachBytes(null)).toBeNull()
    expect(detachBytes(answer.subarray(1))).toEqual(answer.subarray(1))
    expect(detachBytes(answer.subarray(1)).buffer).toBe(answer.buffer)
    const large = (Buffer.poolSize >>> 1) + 1
    expect(detachBytes(answer.subarray(0, large)).buffer).toBe(answer.buffer)
    expect(detachBytes(small.subarray(0, 10)).buffer).toBe(small.buffer)
    const pooled = Buffer.from('a pooled answer')
    expect(detachBytes(pooled.subarray(2, 8)).buffer).toBe(pooled.buffer)
  })
})
