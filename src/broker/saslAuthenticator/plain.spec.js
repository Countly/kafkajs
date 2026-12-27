const { newLogger } = require('testHelpers')
const plainAuthenticatorProvider = require('./plain')

describe('Broker > SASL Authenticator > PLAIN', () => {
  it('throws KafkaJSSASLAuthenticationError for invalid username', async () => {
    const plain = plainAuthenticatorProvider({})({ host: '', port: 0, logger: newLogger() })
    await expect(plain.authenticate()).rejects.toThrow('Invalid username or password')
  })

  it('throws KafkaJSSASLAuthenticationError for invalid password', async () => {
    const plain = plainAuthenticatorProvider({ username: '<username>' })({
      host: '',
      port: 0,
      logger: newLogger(),
    })
    await expect(plain.authenticate()).rejects.toThrow('Invalid username or password')
  })

  it.each([
    ['authorizationIdentity', { authorizationIdentity: 'a\u0000b' }],
    ['username', { username: 'admin\u0000other' }],
    ['password', { password: 'secret\u0000other' }],
  ])('refuses a NUL in the %s before sending anything', async (_, field) => {
    const saslAuthenticate = jest.fn()
    const plain = plainAuthenticatorProvider({ username: 'user', password: 'pass', ...field })({
      host: '',
      port: 0,
      logger: newLogger(),
      saslAuthenticate,
    })
    await expect(plain.authenticate()).rejects.toThrow(
      'SASL Plain: authorizationIdentity, username and password must not contain a NUL character'
    )
    expect(saslAuthenticate).not.toHaveBeenCalled()
  })
})
