const { AsyncLocalStorage } = require('node:async_hooks')
const AsyncStorageTracker = require('../asyncStorageTracker')

const CURRENT = Symbol.for('kafkajs.test.asyncStorageTracker')

describe('AsyncStorageTracker', () => {
  test('disables every instance that ran while installed and restores the methods', () => {
    const { run, enterWith } = AsyncLocalStorage.prototype
    const ran = new AsyncLocalStorage()
    const entered = new AsyncLocalStorage()
    const idle = new AsyncLocalStorage()
    const disables = [ran, entered, idle].map((storage) => jest.spyOn(storage, 'disable'))
    const tracker = new AsyncStorageTracker()

    tracker.install()
    try {
      expect(ran.run('store', () => ran.getStore())).toBe('store')
      entered.enterWith('entered')
      expect(entered.getStore()).toBe('entered')
    } finally {
      tracker.close()
    }

    expect(disables.map((disable) => disable.mock.calls.length)).toEqual([1, 1, 0])
    expect(AsyncLocalStorage.prototype.run).toBe(run)
    expect(AsyncLocalStorage.prototype.enterWith).toBe(enterWith)
  })

  test('forFile closes the previous file tracker and records for the new file', () => {
    const fileTracker = AsyncLocalStorage[CURRENT]
    const previous = { close: jest.fn() }
    const storage = new AsyncLocalStorage()
    const disable = jest.spyOn(storage, 'disable')
    AsyncLocalStorage[CURRENT] = previous
    let tracker
    try {
      tracker = AsyncStorageTracker.forFile()
      expect(previous.close).toHaveBeenCalledTimes(1)
      expect(AsyncLocalStorage[CURRENT]).toBe(tracker)
      storage.run('store', () => {})
    } finally {
      tracker?.close()
      AsyncLocalStorage[CURRENT] = fileTracker
    }
    expect(disable).toHaveBeenCalledTimes(1)
  })

  test('the setup file installs a tracker for this file', () => {
    expect(AsyncLocalStorage[CURRENT]).toBeInstanceOf(AsyncStorageTracker)
  })
})
