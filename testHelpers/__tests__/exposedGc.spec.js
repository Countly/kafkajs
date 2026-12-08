const vm = require('node:vm')

const startedExposed = vm.runInNewContext('typeof gc') === 'function'
const { exposedGc } = require('../exposedGc')

const turn = () => new Promise((resolve) => setImmediate(resolve))

describe('testHelpers > exposedGc', () => {
  test('returns a function that collects an object nothing refers to', async () => {
    const gc = exposedGc()
    let ref
    ;(() => {
      ref = new WeakRef({ payload: new Array(1024).fill(1) })
    })()
    await turn()

    gc()

    expect(typeof gc).toBe('function')
    expect(ref.deref()).toBeUndefined()
  })

  test('hands no gc global to contexts made afterwards when the process did not start exposed, and leaves one alone when it did', () => {
    exposedGc()
    exposedGc()

    expect(vm.runInNewContext('typeof gc')).toBe(startedExposed ? 'function' : 'undefined')
  })
})
