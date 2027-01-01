const Encoder = require('./encoder')
const { requestHeaderVersion, REQUEST_HEADER_V2 } = require('./headers')

const INT32_SIZE = 4

/**
 * The bytes before a request's body: a 4-byte size, left 0 until it is known, then the header.
 * @param {number} correlationId
 * @param {string} clientId
 * @param {number} apiKey
 * @param {number} apiVersion
 * @returns {Buffer}
 */
const headerOf = (correlationId, clientId, apiKey, apiVersion) => {
  const header = new Encoder(INT32_SIZE + 64)
    .writeInt32(0)
    .writeInt16(apiKey)
    .writeInt16(apiVersion)
    .writeInt32(correlationId)
    .writeString(clientId)

  if (requestHeaderVersion(apiKey, apiVersion) === REQUEST_HEADER_V2) {
    header.writeTaggedFields()
  }

  return header.buffer
}

/**
 * Frames one encoded body: a 4-byte size, the request header, then the body.
 * @param {number} correlationId
 * @param {string} clientId
 * @param {number} apiKey
 * @param {number} apiVersion
 * @param {Encoder} payload
 * @returns {Encoder} the complete, size-prefixed frame
 */
const frame = (correlationId, clientId, apiKey, apiVersion, payload) => {
  const headerBytes = headerOf(correlationId, clientId, apiKey, apiVersion)

  if (payload == null || !Buffer.isBuffer(payload.buf)) {
    throw new Error('value should be an instance of Encoder')
  }

  // One exact-size buffer, every byte of it written below, and a single copy of the body.
  const body = payload.buffer
  const buffer = Buffer.allocUnsafe(headerBytes.length + body.length)
  headerBytes.copy(buffer, 0)
  body.copy(buffer, headerBytes.length)
  buffer.writeInt32BE(buffer.length - INT32_SIZE, 0)

  return Encoder.wrap(buffer)
}

/**
 * Frames one request: a 4-byte size, the request header, then the codec's body.
 *
 * Header v1 is `api_key api_version correlation_id client_id`; header v2 appends an (always
 * empty, from this client) tagged-field buffer. `client_id` is a classic INT16-prefixed
 * NULLABLE_STRING in both — RequestHeader.json pins that field to the old-style prefix so an
 * older broker can parse the header of any ApiVersionsRequest.
 * @see https://kafka.apache.org/43/design/protocol
 *
 * @param {object} options
 * @param {number} options.correlationId
 * @param {string} options.clientId
 * @param {{ apiKey: number, apiVersion: number, encode: () => Promise<Encoder>,
 *   encodeFramed?: (header: Buffer) => Encoder|Promise<Encoder> }} options.request a codec with
 *   `encodeFramed` writes the header it is given and its body into one buffer, so the body is not
 *   copied again; `encode` is then not called
 * @returns {Promise<Encoder>} the complete, size-prefixed frame
 */
module.exports = async ({
  correlationId,
  clientId,
  request: { apiKey, apiVersion, encode, encodeFramed },
}) => {
  if (encodeFramed === undefined) {
    return frame(correlationId, clientId, apiKey, apiVersion, await encode())
  }

  const framed = await encodeFramed(headerOf(correlationId, clientId, apiKey, apiVersion))
  framed.buf.writeInt32BE(framed.size() - INT32_SIZE, 0)
  return framed
}

/**
 * Frames one request synchronously, for a frame built at the instant of its write. Only a codec
 * that encodes its body synchronously (`encodeSync`) can be framed this way.
 * @param {object} options
 * @param {number} options.correlationId
 * @param {string} options.clientId
 * @param {{ apiKey: number, apiVersion: number, encodeSync: () => Encoder }} options.request
 * @returns {Encoder} the complete, size-prefixed frame
 */
module.exports.frameSync = ({
  correlationId,
  clientId,
  request: { apiKey, apiVersion, encodeSync },
}) => frame(correlationId, clientId, apiKey, apiVersion, encodeSync())
