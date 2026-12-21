const { request, response } = require('../../protocol/sasl/awsIam')
const { KafkaJSSASLAuthenticationError } = require('../../errors')
const { failureDetail } = require('./failure')

const awsIAMAuthenticatorProvider =
  (sasl) =>
  ({ host, port, logger, saslAuthenticate, passesThrough = () => false }) => {
    return {
      authenticate: async () => {
        if (!sasl.authorizationIdentity) {
          throw new KafkaJSSASLAuthenticationError('SASL AWS-IAM: Missing authorizationIdentity')
        }
        if (!sasl.accessKeyId) {
          throw new KafkaJSSASLAuthenticationError('SASL AWS-IAM: Missing accessKeyId')
        }
        if (!sasl.secretAccessKey) {
          throw new KafkaJSSASLAuthenticationError('SASL AWS-IAM: Missing secretAccessKey')
        }
        if (!sasl.sessionToken) {
          sasl.sessionToken = ''
        }
        const { authorizationIdentity, accessKeyId, secretAccessKey, sessionToken } = sasl
        const fields = [authorizationIdentity, accessKeyId, secretAccessKey, sessionToken]
        if (fields.some((field) => `${field}`.includes('\u0000'))) {
          throw new KafkaJSSASLAuthenticationError(
            'SASL AWS-IAM: authorizationIdentity, accessKeyId, secretAccessKey and sessionToken must not contain a NUL character'
          )
        }

        const broker = `${host}:${port}`

        try {
          logger.debug('Authenticate with SASL AWS-IAM', { broker })
          await saslAuthenticate({ request: request(sasl), response })
          logger.debug('SASL AWS-IAM authentication successful', { broker })
        } catch (e) {
          if (passesThrough(e)) throw e
          const error = new KafkaJSSASLAuthenticationError(
            `SASL AWS-IAM authentication failed: ${failureDetail(e)}`
          )
          logger.error(error.message, { broker })
          throw error
        }
      },
    }
  }

module.exports = awsIAMAuthenticatorProvider
