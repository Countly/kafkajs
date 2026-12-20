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

  it('passes a caller-supplied secure context through', () => {
    const secureContext = tls.createSecureContext()
    socketFactory()({ host: 'a', port: 9093, ssl: { secureContext } })
    expect(connect.mock.calls[0][0].secureContext).toBe(secureContext)
  })
})
