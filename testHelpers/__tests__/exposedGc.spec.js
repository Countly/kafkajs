const vm = require('node:vm')
const { exposedGc } = require('../exposedGc')

describe('testHelpers > exposedGc', () => {
  test('returns a full collection and leaves no gc global to contexts made afterwards', () => {
    const gc = exposedGc()

    expect(typeof gc).toBe('function')
    expect(() => gc()).not.toThrow()
    expect(vm.runInNewContext('typeof gc')).toBe('undefined')
  })
})
