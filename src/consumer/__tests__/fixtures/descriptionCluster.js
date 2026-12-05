const { newLogger } = require('testHelpers')
const Broker = require('../../../broker')
const Cluster = require('../../../cluster')
const { createScriptedCluster } = require('../../../../testHelpers/scriptedCluster')
const { pause } = require('./closeRig')

const NODE = { id: 0, host: '127.0.0.1', port: 9092 }

/**
 * A real cluster over one scripted node that coordinates every group. Metadata, coordinator
 * discovery, the coordinator lease and its connection are real and on the wire; the two group
 * description calls on the coordinator's Broker answer from `coordinator`, since
 * ConsumerGroupDescribe has no scripted wire pair. The scripted sockets deliver through
 * `queueMicrotask` and `process.nextTick`, which must stay real under fake timers.
 * @param {{ consumerGroupDescribe: Function, describeGroups: Function }} coordinator the answers
 * @param {object} [options]
 * @param {number} [options.lookupMs=0] how long the first coordinator lookup waits before it starts
 * @returns {{ cluster: Cluster, lookups: jest.SpyInstance, sends: jest.SpyInstance,
 *   findCoordinatorFrames: () => number, close: () => Promise<void> }} the cluster, spies on its
 *   coordinator lookups and sends, the FindCoordinator frames written so far, and a teardown that
 *   disconnects, restores the spies and checks the scripted cluster
 */
const descriptionCluster = (coordinator, { lookupMs = 0 } = {}) => {
  const scripted = createScriptedCluster({ nodes: [NODE] })
  const cluster = new Cluster({
    brokers: [`${NODE.host}:${NODE.port}`],
    clientId: 'description-cluster',
    socketFactory: scripted.socketFactory,
    logger: newLogger(),
    connectionTimeout: 120000,
    authenticationTimeout: 5000,
    requestTimeout: 5000,
    enforceRequestTimeout: false,
    metadataMaxAge: 300000,
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
    isolationLevel: 0,
    retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 1 },
    sasl: null,
    ssl: null,
  })
  const spies = [
    jest
      .spyOn(Broker.prototype, 'consumerGroupDescribe')
      .mockImplementation((...args) => coordinator.consumerGroupDescribe(...args)),
    jest
      .spyOn(Broker.prototype, 'describeGroups')
      .mockImplementation((...args) => coordinator.describeGroups(...args)),
  ]
  const resolve = cluster.resolveCoordinator.bind(cluster)
  let waited = lookupMs === 0
  const lookups = jest.spyOn(cluster, 'resolveCoordinator').mockImplementation(async (...args) => {
    if (!waited) {
      waited = true
      await pause(lookupMs)
    }
    return resolve(...args)
  })
  const sends = jest.spyOn(cluster, 'sendToCoordinator')
  const findCoordinatorFrames = () =>
    scripted.requests().filter(({ api }) => api === 'FindCoordinator').length
  const close = async () => {
    try {
      await cluster.disconnect()
    } finally {
      for (const spy of spies) spy.mockRestore()
      scripted.assertClean()
    }
  }
  return { cluster, lookups, sends, findCoordinatorFrames, close }
}

module.exports = descriptionCluster
