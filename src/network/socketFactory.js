const KEEP_ALIVE_DELAY = 60000 // in ms

/**
 * A copy of TLS option values that a later change, even in place, cannot reach: arrays, plain
 * objects (a `pfx` entry) and bytes are copied; other values are kept as they are.
 * @param {*} value
 * @returns {*}
 */
const copyOf = (value) => {
  if (ArrayBuffer.isView(value)) {
    return Buffer.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength)) // a copy
  }
  if (Array.isArray(value)) return value.map(copyOf)
  if (
    value !== null &&
    typeof value === 'object' &&
    Object.getPrototypeOf(value) === Object.prototype
  ) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, copyOf(entry)]))
  }
  return value
}

/**
 * Whether `value` still equals the copy `copyOf` made of it.
 * @param {*} copy
 * @param {*} value
 * @returns {boolean}
 */
const sameAs = (copy, value) => {
  if (ArrayBuffer.isView(value)) {
    return (
      Buffer.isBuffer(copy) &&
      copy.equals(new Uint8Array(value.buffer, value.byteOffset, value.byteLength))
    )
  }
  if (Array.isArray(value)) {
    return (
      Array.isArray(copy) &&
      copy.length === value.length &&
      value.every((entry, i) => sameAs(copy[i], entry))
    )
  }
  if (
    value !== null &&
    typeof value === 'object' &&
    Object.getPrototypeOf(value) === Object.prototype
  ) {
    if (copy === null || typeof copy !== 'object' || Array.isArray(copy) || Buffer.isBuffer(copy))
      return false
    const keys = Object.keys(value)
    return (
      keys.length === Object.keys(copy).length &&
      keys.every(
        (key) => Object.prototype.hasOwnProperty.call(copy, key) && sameAs(copy[key], value[key])
      )
    )
  }
  return copy === value
}

/**
 * @returns {import("../../types").ISocketFactory}
 */
module.exports = () => {
  const net = require('net')
  const tls = require('tls')

  // `tls.connect` builds a new SecureContext (parsing every key, cert and CA) per connection unless
  // it is given one. Reuse the last one while the `ssl` options are unchanged: the cache keeps a
  // copy of them, so a cert or CA replaced in place (`ssl.ca[0] = pem`) is seen, as is a change of
  // the default CAs (`tls.setDefaultCACertificates`) or ciphers that a context was built from.
  const defaultCAs = () =>
    // eslint-disable-next-line n/no-unsupported-features/node-builtins -- feature detected: Node >= 22.15
    typeof tls.getCACertificates === 'function' ? tls.getCACertificates('default') : null
  let cached = null
  const secureContextFor = (ssl) => {
    const options = typeof ssl === 'object' ? ssl : {}
    if (options.secureContext) return options.secureContext

    const unchanged =
      cached !== null &&
      cached.ciphers === tls.DEFAULT_CIPHERS &&
      cached.defaultCAs === defaultCAs() &&
      sameAs(cached.options, options)
    if (!unchanged) {
      // `tls.connect` defaults `ciphers` the same way before it creates a context itself
      const ciphers = tls.DEFAULT_CIPHERS
      const secureContext = tls.createSecureContext({ ciphers, ...options })
      cached = { ciphers, defaultCAs: defaultCAs(), options: copyOf(options), secureContext }
    }
    return cached.secureContext
  }

  return ({ host, port, ssl, onConnect }) => {
    const socket = ssl
      ? tls.connect(
          Object.assign({ host, port }, !net.isIP(host) ? { servername: host } : {}, ssl, {
            secureContext: secureContextFor(ssl),
          }),
          onConnect
        )
      : net.connect({ host, port }, onConnect)

    socket.setKeepAlive(true, KEEP_ALIVE_DELAY)
    // Requests are written whole: do not hold small ones back waiting for an ACK (Nagle).
    socket.setNoDelay(true)

    return socket
  }
}
