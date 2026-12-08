'use strict'

/**
 * Pairs each observed REQUEST event with the one captured wire request it describes.
 *
 * Every connection restarts correlation ids at 0, so two sockets to one node (the discovery-only
 * bootstrap and the node's own socket, or a reconnect) can carry the same identity. An event is
 * observed only after its request completed a round trip, so it can only belong to a socket that
 * connected before it was observed. Events are claimed in observed order and each wire request is
 * claimed once; an event that fits no request or more than one is an error, never a guess.
 *
 * @param {object} options join inputs
 * @param {object[]} options.wire completed wire requests: `requestKey`, `socketId`, `node`,
 *   `correlation`, `apiKey`, `apiVersion`, `clientId`
 * @param {object[]} options.connects socket connects: `socketId` and `at` on the events' clock
 * @param {object[]} options.events REQUEST payloads in observed order, each with `observedAt`
 * @param {function(object):string} options.nodeOf maps an event to its node
 * @returns {object[]} the wire request claimed by each event, in event order
 * @throws {Error} when an event matches no unclaimed request or more than one
 */
const matchWireRequests = ({ wire, connects, events, nodeOf }) => {
  const connectedAt = new Map(connects.map((c) => [c.socketId, c.at]))
  const claimed = new Set()
  return events.map((event) => {
    const node = nodeOf(event)
    const found = wire.filter(
      (w) =>
        !claimed.has(w.requestKey) &&
        connectedAt.get(w.socketId) <= event.observedAt &&
        w.node === node &&
        w.correlation === event.correlationId &&
        w.apiKey === event.apiKey &&
        w.apiVersion === event.apiVersion &&
        w.clientId === event.clientId
    )
    if (found.length !== 1)
      throw new Error(
        `Event api ${event.apiKey} v${event.apiVersion} corr ${event.correlationId} on node ${node} matches ${found.length} wire requests`
      )
    claimed.add(found[0].requestKey)
    return found[0]
  })
}

module.exports = { matchWireRequests }
