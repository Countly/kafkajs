const AssignerOffers = require('./assignerOffers')

describe('Consumer > groupProtocol > AssignerOffers', () => {
  test('keeps an offer whose name is not a string out of the lookup, for the request writer to refuse', () => {
    const named = { name: 'range' }
    const unnamed = { name: 7 }
    const offers = new AssignerOffers(
      [named, unnamed],
      [{ name: 'range' }, { name: 7, metadata: Buffer.alloc(0) }]
    )
    expect(offers.rows).toHaveLength(2)
    expect(offers.assignerFor('range')).toBe(named)
    expect(offers.assignerFor(7)).toBeUndefined()
    expect(offers.assignerFor('7')).toBeUndefined()
  })
})
