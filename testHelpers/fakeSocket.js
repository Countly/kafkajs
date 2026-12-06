const { EventEmitter } = require('events')
const Encoder = require('../src/protocol/encoder')
const Decoder = require('../src/protocol/decoder')
const { requestHeaderVersion, REQUEST_HEADER_V2 } = require('../src/protocol/headers')

/**
 * A socket that records everything written and lets a test push response frames back. It matches
 * the surface `src/network/socket.js` and `Connection` use: an EventEmitter with write/end/unref/
 * destroy, built by a factory that calls onConnect.
 *
 * Every socket remembers the endpoint the product dialled (`socket.endpoint`) and what was written
 * to it (`socket.writes`), so a scenario of several nodes can tell them apart; `state.writes` is
 * every socket's writes in one list, `state.sockets` every socket ever built, oldest first, and
 * `state.socket` the newest (null in bounded mode once it has closed). `destroy()` behaves as `net.Socket#destroy` does, minus the kernel: it
 * marks the socket `destroyed` at once and emits `error` (when given one) and `close` a microtask
 * later, once; a socket destroyed before it connected never calls `onConnect`. A write after that
 * is still recorded, so a test can see it.
 *
 * Scalar counters are kept in both modes: `state.issued`, `state.closed`, `state.writeCount`,
 * `state.writeBytes`, `state.writesAfterClose` and the per-endpoint `state.issuedByEndpoint`.
 * `state.connecting` counts sockets whose `onConnect` is still queued.
 *
 * With `bounded`, the factory keeps no history of completed objects: `state.sockets` holds only
 * sockets whose close has not been emitted, `state.writes` and `socket.writes` stay empty, and a
 * socket is dropped once its queued `error` and `close` callbacks have run. Only the counters
 * survive, so an issued number is never reused. Building a socket past `maxLiveSockets` live ones
 * reports an overflow and throws instead of growing.
 * @param {object} [options]
 * @param {{ maxLiveSockets?: number, onClosed?: (socket: EventEmitter) => void,
 *   onOverflow?: (error: Error) => void }|null} [options.bounded] opt-in bounded capture
 * @returns {{ factory: Function, state: { writes: Buffer[], socket: EventEmitter,
 *   sockets: EventEmitter[], issued: number, closed: number, writeCount: number,
 *   writeBytes: number, writesAfterClose: number, issuedByEndpoint: Map<string, number>,
 *   bounded: boolean } }}
 */
const createFakeSocketFactory = ({ bounded = null } = {}) => {
  const state = {
    writes: [],
    socket: null,
    sockets: [],
    issued: 0,
    closed: 0,
    writeCount: 0,
    writeBytes: 0,
    writesAfterClose: 0,
    issuedByEndpoint: new Map(),
    connecting: 0,
    bounded: bounded !== null,
  }
  const maxLive = bounded?.maxLiveSockets ?? 16

  /**
   * Drops a closed socket from the live list once its callbacks have run.
   * @param {EventEmitter} socket the socket whose close was just emitted
   * @returns {void}
   */
  const settle = (socket) => {
    state.closed += 1
    if (bounded) {
      const at = state.sockets.indexOf(socket)
      if (at !== -1) state.sockets.splice(at, 1)
      if (state.socket === socket) state.socket = null
      bounded.onClosed?.(socket)
    }
  }

  const factory = ({ host, port, onConnect }) => {
    if (bounded && state.sockets.length >= maxLive) {
      const error = new Error(`Fake socket capture overflow: more than ${maxLive} live sockets`)
      bounded.onOverflow?.(error)
      throw error
    }
    const socket = new EventEmitter()
    const destroyCallbacks = new Set()
    let connecting = null
    socket.endpoint = { host, port }
    socket.destroyed = false
    socket.writes = []
    socket.write = (buffer) => {
      state.writeCount += 1
      if (socket.destroyed) state.writesAfterClose += 1
      if (bounded) {
        state.writeBytes += buffer.length
      } else {
        const written = Buffer.from(buffer)
        state.writeBytes += written.length
        socket.writes.push(written)
        state.writes.push(written)
      }
      return true
    }
    socket.end = () => {}
    socket.unref = () => {}
    /**
     * Emits a single data chunk on a live socket.
     * @param {Buffer} chunk
     * @returns {boolean} whether the socket is still live after dispatch
     */
    socket.deliver = (chunk) => {
      if (socket.destroyed) return false
      socket.emit('data', chunk)
      return !socket.destroyed
    }
    /**
     * Registers synchronous cleanup for a live socket.
     * @param {() => void} callback
     * @returns {void}
     */
    socket.onDestroy = (callback) => {
      if (!socket.destroyed) destroyCallbacks.add(callback)
    }
    socket.destroy = (error) => {
      if (!socket.destroyed) {
        socket.destroyed = true
        if (connecting) {
          clearImmediate(connecting)
          connecting = null
          state.connecting -= 1
        }
        for (const callback of destroyCallbacks) callback()
        destroyCallbacks.clear()
        queueMicrotask(() => {
          if (error) {
            socket.emit('error', error)
          }
          socket.emit('close', Boolean(error))
          settle(socket)
        })
      }

      return socket
    }
    const key = `${host}:${port}`
    state.issued += 1
    state.issuedByEndpoint.set(key, (state.issuedByEndpoint.get(key) ?? 0) + 1)
    state.socket = socket
    state.sockets.push(socket)
    // Held only until it runs: an Immediate keeps the async context it was created in.
    state.connecting += 1
    connecting = setImmediate(() => {
      connecting = null
      state.connecting -= 1
      onConnect()
    })
    return socket
  }

  return { factory, state }
}

/**
 * @param {{ sockets: Array<{ destroyed: boolean }>, issued?: number, closed?: number }} state a
 *   fake socket factory's state; a bounded one carries its own issued and closed counters
 * @returns {{ created: number, destroyed: number }} how many sockets the product has opened, and
 *   how many of them it has destroyed
 */
const socketCounts = ({ sockets, issued, closed, bounded }) =>
  bounded
    ? {
        created: issued,
        destroyed: closed + sockets.filter((socket) => socket.destroyed).length,
      }
    : {
        created: sockets.length,
        destroyed: sockets.filter((socket) => socket.destroyed).length,
      }

/**
 * Frames a response the way a broker does: size, correlation id, optional header tag buffer,
 * then the body.
 * @param {number} correlationId
 * @param {0|1} headerVersion 0 = classic, 1 = flexible (ApiVersions is always 0)
 * @param {Buffer} body
 * @param {{ tag: number, value: Buffer }[]} [headerTags] tagged fields to put in a flexible
 *        response header; omit for the empty section every real broker sends today
 * @returns {Buffer} the complete response frame
 */
const encodeResponseFrame = (correlationId, headerVersion, body, headerTags) => {
  const header = new Encoder().writeInt32(correlationId)
  if (headerVersion === 1) {
    header.writeTaggedFields(headerTags)
  }

  const framed = new Encoder().writeEncoder(header).writeBuffer(body)
  return new Encoder().writeInt32(framed.size()).writeEncoder(framed).buffer
}

/**
 * Emits a complete broker response frame.
 * @param {{ socket: EventEmitter }} state
 * @param {number} correlationId
 * @param {0|1} headerVersion
 * @param {Buffer} body
 * @param {{ tag: number, value: Buffer }[]} [headerTags]
 * @returns {void}
 */
const respondWithFrame = (state, correlationId, headerVersion, body, headerTags) => {
  state.socket.emit('data', encodeResponseFrame(correlationId, headerVersion, body, headerTags))
}

/**
 * Reads the request header off a recorded write.
 *
 * `byteLength` is where the header ends and the codec's own body begins, which is what a
 * byte-for-byte frame comparison needs: the correlation id and the client id live in the header
 * and move with call order. The header length is version-dependent — a flexible request header
 * carries a tagged-field buffer after the client id, a classic one does not.
 * @see https://kafka.apache.org/43/design/protocol
 * @param {Buffer} frame
 * @returns {{ apiKey: number, apiVersion: number, correlationId: number, clientId: string,
 *   byteLength: number }}
 */
const readRequestHeader = (frame) => {
  const decoder = new Decoder(frame)
  decoder.readInt32()
  const apiKey = decoder.readInt16()
  const apiVersion = decoder.readInt16()
  const correlationId = decoder.readInt32()
  const clientId = decoder.readString()

  if (requestHeaderVersion(apiKey, apiVersion) === REQUEST_HEADER_V2) {
    decoder.readTaggedFields()
  }

  return { apiKey, apiVersion, correlationId, clientId, byteLength: decoder.offset }
}

module.exports = {
  createFakeSocketFactory,
  socketCounts,
  encodeResponseFrame,
  respondWithFrame,
  readRequestHeader,
}
