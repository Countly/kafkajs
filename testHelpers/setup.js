// Defaults for a bare `npx jest ...` run (previously set by the package.json script wrappers).
process.env.NODE_ENV ||= 'test'
process.env.KAFKA_VERSION ||= '4.4.0'
process.env.KAFKAJS_DEBUG_PROTOCOL_BUFFERS ||= '1'

jest.setTimeout(90000)

const retries = process.env.TEST_RETRIES != null ? parseInt(process.env.TEST_RETRIES, 10) : 0
jest.retryTimes(retries)

require('./socketOwners').installSocketOwners(expect.getState)
const { harnessGuard } = require('./harnessGuard')

require('./asyncStorageTracker').forFile()

require('jest-extended/all')

// Restore any clock a spec file that ended abnormally left on the shared worker, then guard this
// file's own tests: abandoned rounds are disposed and harness clocks restored whatever happened.
harnessGuard().restoreGlobals()
afterEach(() => harnessGuard().afterTest())
afterAll(() => harnessGuard().afterFile())

// Close the connections `createTopic` keeps open to watch topic propagation across all brokers.
afterAll(async () => {
  await require('./index').disconnectPropagationBrokers()
})

expect.extend({
  optional(v, value) {
    const pass = typeof v === 'undefined' || v === value
    return {
      pass,
      message: () => `Expected ${value} to ${pass ? 'not ' : ''}be undefined or ${value}`,
    }
  },
  toBeTypeOrNull(received, argument) {
    if (received === null)
      return {
        message: () => `Ok`,
        pass: true,
      }
    if (expect(received).toEqual(expect.any(argument))) {
      return {
        message: () => `Ok`,
        pass: true,
      }
    } else {
      return {
        message: () => `expected ${received} to be ${argument} type or null`,
        pass: false,
      }
    }
  },
})

const fs = require('fs')
const path = require('path')

// Protocol files are imported on demand depending on the APIs supported by Kafka,
// but this behavior doesn't help Jest. Therefore, all files are eagerly imported
// when running tests
fs.globSync('src/protocol/requests/**/v*/@(request|response).js')
  .map((file) => path.resolve(file))
  .map(require)
