const sleep = require('./sleep')
const { KafkaJSTimeout } = require('../errors')

module.exports = (
  fn,
  {
    delay = 50,
    maxWait = 10000,
    timeoutMessage = 'Timeout',
    ignoreTimeout = false,
    immediate = false,
  } = {}
) => {
  let timeoutId
  let totalWait = 0
  let fulfilled = false

  const checkCondition = async (resolve, reject, atOnce = false) => {
    if (!atOnce) totalWait += delay
    if (fulfilled) {
      return
    }

    if (!atOnce) await sleep(delay)

    try {
      const result = await fn(totalWait)
      if (result) {
        fulfilled = true
        clearTimeout(timeoutId)
        return resolve(result)
      }

      checkCondition(resolve, reject)
    } catch (e) {
      fulfilled = true
      clearTimeout(timeoutId)
      reject(e)
    }
  }

  return new Promise((resolve, reject) => {
    checkCondition(resolve, reject, immediate)

    if (ignoreTimeout || fulfilled) {
      return
    }

    timeoutId = setTimeout(() => {
      if (!fulfilled) {
        fulfilled = true
        return reject(new KafkaJSTimeout(timeoutMessage))
      }
    }, maxWait)
  })
}
