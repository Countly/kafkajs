// Jest supplies its default Node environment, pinned with the runner in package-lock.json.
// eslint-disable-next-line n/no-extraneous-require
const { TestEnvironment } = require('jest-environment-node')
const { closeFileSockets } = require('./socketOwners')

/**
 * Jest's Node environment, plus the end-of-file socket check. Jest workers run many spec files in
 * one process, so a client socket one file leaves open would otherwise be counted by the resource
 * checks of every later file in that worker. The check runs only when socket owners are tracked.
 */
class SpecEnvironment extends TestEnvironment {
  /**
   * @param {object} config Jest's project and global configuration
   * @param {{ testPath: string }} context the spec file's context
   */
  constructor(config, context) {
    super(config, context)
    this.testPath = context.testPath
  }

  /**
   * On `run_finish`, after every hook of the file has run, closes the client sockets the file left
   * open and fails the file with their owners.
   * @param {{ name: string }} event a Jest circus event
   * @param {{ unhandledErrors: Array }} state the circus state; an unhandled error fails the file
   * @returns {void}
   */
  handleTestEvent(event, state) {
    if (event.name !== 'run_finish') return
    try {
      closeFileSockets(this.testPath)
    } catch (error) {
      state.unhandledErrors.push(error)
    }
  }
}

module.exports = SpecEnvironment
