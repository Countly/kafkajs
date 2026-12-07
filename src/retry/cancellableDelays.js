/**
 * Backoff sleeps that one owner can cancel together, so a retry loop ends with its owner instead
 * of sleeping out its last delay.
 */
class CancellableDelays {
  /**
   * @param {object} [options]
   * @param {boolean} [options.unref=false] whether a sleeping timer may let the process exit
   */
  constructor({ unref = false } = {}) {
    this.unref = unref
    /** @type {Set<{ timer: ReturnType<typeof setTimeout>, reject: (error: Error) => void }>} */
    this.naps = new Set()
  }

  /**
   * @param {number} ms how long to sleep
   * @returns {Promise<void>} resolves after `ms`; rejects with the error given to `cancel`
   */
  delay(ms) {
    return new Promise((resolve, reject) => {
      const nap = { reject, timer: null }
      nap.timer = setTimeout(() => {
        this.naps.delete(nap)
        resolve()
      }, ms)
      if (this.unref) nap.timer.unref?.()
      this.naps.add(nap)
    })
  }

  /**
   * Stops every sleeping delay at once.
   * @param {Error} error what each pending `delay` rejects with
   * @returns {void}
   */
  cancel(error) {
    for (const nap of this.naps) {
      clearTimeout(nap.timer)
      nap.reject(error)
    }
    this.naps.clear()
  }
}

module.exports = CancellableDelays
