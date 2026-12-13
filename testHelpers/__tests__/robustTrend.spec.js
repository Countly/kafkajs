const { median, theilSen } = require('../robustTrend')

describe('median', () => {
  test('is the middle value of an odd count and the mean of the two middle values of an even one', () => {
    expect(median([7])).toBe(7)
    expect(median([5, 1, 3])).toBe(3)
    expect(median([4, 1, 3, 2])).toBe(2.5)
    expect(median([-2, 10, -2])).toBe(-2)
  })

  test('sorts numerically and leaves its input in order', () => {
    const values = [10, 9, 100, 2]
    expect(median(values)).toBe(9.5)
    expect(values).toEqual([10, 9, 100, 2])
  })

  test('refuses no values', () => {
    expect(() => median([])).toThrow('a median needs at least one value')
  })
})

describe('theilSen', () => {
  const line = (slope, intercept, n) =>
    Array.from({ length: n }, (_, x) => [x, intercept + slope * x])

  test('is the exact slope of points on a line, rising, flat or falling', () => {
    expect(theilSen(line(65536, 30e6, 40))).toBe(65536)
    expect(theilSen(line(0, 30e6, 40))).toBe(0)
    expect(theilSen(line(-512, 30e6, 40))).toBe(-512)
  })

  test('ignores outliers that a least-squares fit would follow', () => {
    const points = line(0, 30e6, 40)
    for (const x of [3, 11, 19, 27, 39]) points[x][1] += 45000
    expect(theilSen(points)).toBe(0)
    const steps = line(1000, 30e6, 40)
    steps[39][1] += 10e6
    expect(theilSen(steps)).toBe(1000)
  })

  test('skips pairs with the same x and refuses points that never differ in x', () => {
    expect(
      theilSen([
        [0, 0],
        [0, 1e9],
        [1, 10],
        [2, 20],
      ])
    ).toBe(10)
    expect(() => theilSen([])).toThrow('a slope needs at least two different x')
    expect(() =>
      theilSen([
        [4, 1],
        [4, 2],
      ])
    ).toThrow('a slope needs at least two different x')
  })
})
