const { _load } = require('module')

// Jest substitutes a per-file process object, even for require('process').
const workerProcess = _load('process')
const registryKey = Symbol.for('kafkajs.test.socketOwners')

/**
 * Opts this Jest file into one process-wide client-connect registry; disabled runs patch nothing.
 * @param {() => { testPath?: string, currentTestName?: string }} getState Current Jest state.
 * @returns {void}
 */
const installSocketOwners = (getState) => {
  if (process.env.KAFKAJS_SOCKET_OWNERS !== '1') return
  if (!workerProcess[registryKey]) {
    // The native loader keeps the hook, class and containers outside Jest's file realms.
    const SocketOwners = _load(require.resolve('./socketOwnerRegistry'))
    workerProcess[registryKey] = new SocketOwners()
  }
  workerProcess[registryKey].enterFile(getState)
}

/**
 * Reads failure-only diagnostics from the worker registry without installing any hooks.
 * @returns {string} Worker/socket lines, or an empty string when tracking is inactive.
 */
const describeSocketOwners = () => workerProcess[registryKey]?.describe() ?? ''

/**
 * Destroys the client sockets a finished file left open and fails that file with their owners.
 * Without this, a later file of the same worker inherits them and its resource checks never settle.
 * @param {string} file Jest test path of the file that is ending.
 * @returns {void}
 * @throws {Error} naming each socket, its test and connect stack, when any was still open
 */
const closeFileSockets = (file) => {
  const left = workerProcess[registryKey]?.closeLeftovers(file) ?? []
  if (left.length > 0) throw new Error(`Client sockets left open by this file\n${left.join('\n')}`)
}

module.exports = { installSocketOwners, describeSocketOwners, closeFileSockets }
