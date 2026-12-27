const resultLookup = require('./resultLookup')

test('reordered results are indexed only once, including missing partitions', () => {
  const results = [2, 1, 0].map((partition) => ({ topicName: 't', partition }))
  const iterator = jest.spyOn(results, Symbol.iterator)
  const lookup = resultLookup(results)
  expect(lookup(0, { topic: 't', partition: 0 })).toBe(results[2])
  expect(lookup(2, { topic: 't', partition: 2 })).toBe(results[0])
  expect(lookup(3, { topic: 'other', partition: 2 })).toBeUndefined()
  expect(iterator).toHaveBeenCalledTimes(1)
})
