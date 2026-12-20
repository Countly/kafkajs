const KEEP_ALIVE_DELAY = 60000 // in ms

/**
 * @returns {import("../../types").ISocketFactory}
 */
module.exports = () => {
  const net = require('net')
  const tls = require('tls')

  // `tls.connect` builds a new SecureContext (parsing every key, cert and CA) per connection unless
  // it is given one. Reuse the last one while the `ssl` options are unchanged, key for key.
  let cached = null
  const secureContextFor = (ssl) => {
    const options = typeof ssl === 'object' ? ssl : {}
    if (options.secureContext) return options.secureContext

    const keys = Object.keys(options)
    const unchanged =
      cached !== null &&
      cached.ssl === ssl &&
      cached.ciphers === tls.DEFAULT_CIPHERS &&
      cached.keys.length === keys.length &&
      keys.every((key, i) => key === cached.keys[i] && options[key] === cached.values[i])
    if (!unchanged) {
      // `tls.connect` defaults `ciphers` the same way before it creates a context itself
      const ciphers = tls.DEFAULT_CIPHERS
      const secureContext = tls.createSecureContext({ ciphers, ...options })
      cached = { ssl, ciphers, keys, values: keys.map((key) => options[key]), secureContext }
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
