const { AsyncLocalStorage } = require('node:async_hooks')

const METHODS = ['run', 'enterWith']
const CURRENT = Symbol.for('kafkajs.test.asyncStorageTracker')

/**
 * Records the AsyncLocalStorage instances that run while it is installed and disables them on close.
 *
 * On Node 22 every instance that has run stays in a process-wide list until `disable()`, and every
 * new promise walks that list. Jest reuses a worker for many files and reloads modules for each
 * one, so without this the list grows with every file a worker runs.
 */
class AsyncStorageTracker {
  /** @type {Set<AsyncLocalStorage>} */
  #storages = new Set()
  /** @type {Map<string, Function>} */
  #previous = new Map()

  /** Wraps `run` and `enterWith` on the shared prototype so each call records its instance. */
  install() {
    const proto = AsyncLocalStorage.prototype
    const storages = this.#storages
    for (const name of METHODS) {
      const previous = proto[name]
      this.#previous.set(name, previous)
      proto[name] = function (...args) {
        storages.add(this)
        return Reflect.apply(previous, this, args)
      }
    }
  }

  /** Restores the wrapped methods and disables every recorded instance. */
  close() {
    for (const [name, previous] of this.#previous) AsyncLocalStorage.prototype[name] = previous
    this.#previous.clear()
    for (const storage of this.#storages) storage.disable()
    this.#storages.clear()
  }

  /**
   * Closes the previous test file's tracker and installs one for the current file.
   * The previous file closes here, not in an `afterAll` of the setup file, because Jest runs
   * those before a spec's own `afterAll` cleanup, which may still use its storages.
   * @returns {AsyncStorageTracker}
   */
  static forFile() {
    AsyncLocalStorage[CURRENT]?.close()
    const tracker = new AsyncStorageTracker()
    tracker.install()
    AsyncLocalStorage[CURRENT] = tracker
    return tracker
  }
}

module.exports = AsyncStorageTracker
