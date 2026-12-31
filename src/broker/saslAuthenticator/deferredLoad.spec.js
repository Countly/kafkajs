const Connection = require('../../network/connection')
const { KafkaJSNonRetriableError } = require('../../errors')
const { connectionOpts, newLogger } = require('testHelpers')

const versions = {
  17: { minVersion: 1, maxVersion: 1 },
  36: { minVersion: 2, maxVersion: 2 },
}
const missing = () => Object.assign(new Error('Cannot find module'), { code: 'MODULE_NOT_FOUND' })

const login = () => {
  const SASLAuthenticator = require('./index')
  const connection = {
    sasl: { mechanism: 'plain', username: 'user', password: 'secret' },
    host: 'localhost',
    port: 9092,
    send: jest.fn().mockResolvedValue({ enabledMechanisms: ['PLAIN'] }),
  }
  return new SASLAuthenticator(connection, newLogger(), versions).authenticate()
}

describe('Broker > SASLAuthenticator > deferred loading', () => {
  afterEach(() => {
    jest.dontMock('./plain')
    jest.dontMock('./index')
  })

  it('does not retry a missing provider module', async () => {
    const cause = missing()
    jest.doMock('./plain', () => {
      throw cause
    })
    const error = await login().catch((e) => e)
    expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
    expect(error.cause).toBe(cause)
  })

  it('rethrows any other load failure unchanged and loads again on the next login', async () => {
    const failure = Object.assign(new Error('too many open files'), { code: 'EMFILE' })
    const authenticate = jest.fn().mockResolvedValue()
    let loads = 0
    jest.doMock('./plain', () => {
      if (++loads === 1) throw failure
      return () => () => ({ authenticate })
    })
    await expect(login()).rejects.toBe(failure)
    await login()
    expect(authenticate).toHaveBeenCalledTimes(1)
  })

  it('fails the connection login without a retry when the authenticator module is missing', async () => {
    jest.doMock('./index', () => {
      throw missing()
    })
    const connection = new Connection(
      connectionOpts({
        logger: newLogger(),
        sasl: { mechanism: 'plain', username: 'user', password: 'secret' },
      })
    )
    await expect(connection.authenticate()).rejects.toBeInstanceOf(KafkaJSNonRetriableError)
    expect(connection.authEpisode).toBeNull()
  })
})
