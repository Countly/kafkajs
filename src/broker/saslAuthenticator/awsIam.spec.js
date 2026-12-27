const { newLogger } = require('testHelpers')
const awsIAMAuthenticatorProvider = require('./awsIam')
const { response } = require('../../protocol/sasl/awsIam')

describe('Broker > SASL Authenticator > AWS-IAM', () => {
  it('throws KafkaJSSASLAuthenticationError for missing authorizationIdentity', async () => {
    const awsIam = awsIAMAuthenticatorProvider({})({ host: '', port: 0, logger: newLogger() })
    await expect(awsIam.authenticate()).rejects.toThrow(
      'SASL AWS-IAM: Missing authorizationIdentity'
    )
  })

  it('throws KafkaJSSASLAuthenticationError for invalid accessKeyId', async () => {
    const awsIam = awsIAMAuthenticatorProvider({
      authorizationIdentity: '<authorizationIdentity>',
      secretAccessKey: '<secretAccessKey>',
    })({ host: '', port: 0, logger: newLogger() })
    await expect(awsIam.authenticate()).rejects.toThrow('SASL AWS-IAM: Missing accessKeyId')
  })

  it('throws KafkaJSSASLAuthenticationError for invalid secretAccessKey', async () => {
    const awsIam = awsIAMAuthenticatorProvider({
      authorizationIdentity: '<authorizationIdentity>',
      accessKeyId: '<accessKeyId>',
    })({ host: '', port: 0, logger: newLogger() })
    await expect(awsIam.authenticate()).rejects.toThrow('SASL AWS-IAM: Missing secretAccessKey')
  })

  it.each(['authorizationIdentity', 'accessKeyId', 'secretAccessKey', 'sessionToken'])(
    'refuses a NUL in the %s before sending anything',
    async (field) => {
      const sasl = {
        authorizationIdentity: 'id',
        accessKeyId: 'key',
        secretAccessKey: 'secret',
        sessionToken: 'token',
      }
      sasl[field] += '\u0000other'
      const saslAuthenticate = jest.fn()
      const awsIam = awsIAMAuthenticatorProvider(sasl)({
        host: '',
        port: 0,
        logger: newLogger(),
        saslAuthenticate,
      })
      await expect(awsIam.authenticate()).rejects.toThrow('must not contain a NUL character')
      expect(saslAuthenticate).not.toHaveBeenCalled()
    }
  )

  it('sends the credentials with an empty session token when none is configured and logs the success', async () => {
    const sasl = {
      authorizationIdentity: '<authorizationIdentity>',
      accessKeyId: '<accessKeyId>',
      secretAccessKey: '<secretAccessKey>',
    }
    const logger = { debug: jest.fn(), error: jest.fn() }
    const saslAuthenticate = jest.fn().mockResolvedValue(undefined)
    const awsIam = awsIAMAuthenticatorProvider(sasl)({
      host: 'broker',
      port: 9096,
      logger,
      saslAuthenticate,
    })

    await expect(awsIam.authenticate()).resolves.toBeUndefined()

    expect(sasl).not.toHaveProperty('sessionToken')
    expect(saslAuthenticate).toHaveBeenCalledTimes(1)
    const sent = await saslAuthenticate.mock.calls[0][0].request.encode()
    expect(sent.toString()).toMatch(/<authorizationIdentity>\0<accessKeyId>\0<secretAccessKey>\0$/)
    expect(saslAuthenticate.mock.calls[0][0].response).toBe(response)
    expect(logger.debug).toHaveBeenLastCalledWith('SASL AWS-IAM authentication successful', {
      broker: 'broker:9096',
    })
    expect(logger.error).not.toHaveBeenCalled()
  })
})
