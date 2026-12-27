const net = require('net')
const tls = require('tls')
const socketFactory = require('./socketFactory')

describe('Network > socketFactory', () => {
  const fakeSocket = () => ({ setKeepAlive: jest.fn(), setNoDelay: jest.fn() })
  let connect

  beforeEach(() => {
    connect = jest.spyOn(tls, 'connect').mockImplementation(() => fakeSocket())
    jest.spyOn(net, 'connect').mockImplementation(() => fakeSocket())
    jest.spyOn(tls, 'createSecureContext')
  })

  afterEach(() => jest.restoreAllMocks())

  it('turns Nagle off on plain and TLS sockets', () => {
    const factory = socketFactory()
    expect(factory({ host: 'broker', port: 9092 }).setNoDelay).toHaveBeenCalledWith(true)
    expect(factory({ host: 'broker', port: 9093, ssl: true }).setNoDelay).toHaveBeenCalledWith(true)
  })

  it('reuses one secure context until an ssl option changes', () => {
    const factory = socketFactory()
    const ssl = { rejectUnauthorized: false }
    factory({ host: 'a', port: 9093, ssl })
    factory({ host: 'b', port: 9093, ssl })
    const [first, second] = connect.mock.calls.map(([options]) => options.secureContext)
    expect(first).toBeDefined()
    expect(second).toBe(first)
    expect(tls.createSecureContext).toHaveBeenCalledTimes(1)
    expect(connect.mock.calls[1][0]).toMatchObject({ host: 'b', servername: 'b' })

    ssl.minVersion = 'TLSv1.3' // e.g. a rotated cert: the next connection must use it
    factory({ host: 'a', port: 9093, ssl })
    expect(connect.mock.calls[2][0].secureContext).not.toBe(first)
    expect(tls.createSecureContext).toHaveBeenLastCalledWith(
      expect.objectContaining({ minVersion: 'TLSv1.3' })
    )
  })

  it('builds a new secure context when a CA or key is replaced in place', () => {
    tls.createSecureContext.mockImplementation(() => ({})) // the PEMs here are placeholders
    const factory = socketFactory()
    const ssl = { ca: ['first'], key: Buffer.from('key-1') }
    const contextOf = () => factory({ host: 'a', port: 9093, ssl }) && connect.mock.lastCall[0]
    const first = contextOf().secureContext
    expect(contextOf().secureContext).toBe(first)

    ssl.ca[0] = 'rotated'
    const second = contextOf().secureContext
    expect(second).not.toBe(first)
    expect(tls.createSecureContext).toHaveBeenLastCalledWith(
      expect.objectContaining({ ca: ['rotated'] })
    )

    ssl.key.write('key-2')
    expect(contextOf().secureContext).not.toBe(second)
  })

  it.each([
    ['bytes', Buffer.from('first')],
    ['a string', 'first'],
    ['null', null],
    ['an array', []],
  ])('builds a new secure context when a pfx entry held as %s becomes an object', (_, entry) => {
    tls.createSecureContext.mockImplementation(() => ({})) // the pfx here is a placeholder
    const factory = socketFactory()
    const ssl = { pfx: [entry] }
    factory({ host: 'a', port: 9093, ssl })
    ssl.pfx[0] = { buf: 'rotated' }
    factory({ host: 'a', port: 9093, ssl })

    expect(tls.createSecureContext).toHaveBeenCalledTimes(2)
    expect(tls.createSecureContext).toHaveBeenLastCalledWith(
      expect.objectContaining({ pfx: [{ buf: 'rotated' }] })
    )
  })

  // eslint-disable-next-line n/no-unsupported-features/node-builtins -- feature detection, not a call
  const settable = typeof tls.setDefaultCACertificates === 'function'
  ;(settable ? it : it.skip)('builds a new secure context when the default CAs change', () => {
    // eslint-disable-next-line n/no-unsupported-features/node-builtins -- guarded by `settable`
    const original = tls.getCACertificates('default')
    const factory = socketFactory()
    try {
      factory({ host: 'a', port: 9093, ssl: true })
      factory({ host: 'a', port: 9093, ssl: true })
      expect(tls.createSecureContext).toHaveBeenCalledTimes(1)
      // eslint-disable-next-line n/no-unsupported-features/node-builtins -- guarded by `settable`
      tls.setDefaultCACertificates(original.slice(0, 1))
      factory({ host: 'a', port: 9093, ssl: true })
      expect(tls.createSecureContext).toHaveBeenCalledTimes(2)
    } finally {
      // eslint-disable-next-line n/no-unsupported-features/node-builtins -- guarded by `settable`
      tls.setDefaultCACertificates(original)
    }
  })

  it('passes a caller-supplied secure context through', () => {
    const secureContext = tls.createSecureContext()
    socketFactory()({ host: 'a', port: 9093, ssl: { secureContext } })
    expect(connect.mock.calls[0][0].secureContext).toBe(secureContext)
  })
})
