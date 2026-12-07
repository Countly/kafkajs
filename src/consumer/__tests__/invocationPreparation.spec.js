const { InvocationPreparation } = require('../fetchPreparation')

describe('Consumer > InvocationPreparation check', () => {
  const build = (guard) =>
    new InvocationPreparation({
      manager: {},
      fence: {},
      ownershipToken: 1,
      assignmentEpoch: 2,
      guard,
    })

  test('returns while the guard reports no refusal', () => {
    expect(build(() => null).check()).toBeUndefined()
  })

  test('throws the refusal the guard reports', () => {
    const refusal = new Error('refused')

    expect(() => build(() => refusal).check()).toThrow(refusal)
  })
})
