const { request, response } = require('../../protocol/sasl/plain')
const { KafkaJSSASLAuthenticationError } = require('../../errors')
const { failureDetail } = require('./failure')

const plainAuthenticatorProvider =
  (sasl) =>
  ({ host, port, logger, saslAuthenticate, passesThrough = () => false }) => {
    return {
      authenticate: async () => {
        if (sasl.username == null || sasl.password == null) {
          throw new KafkaJSSASLAuthenticationError('SASL Plain: Invalid username or password')
        }
        if (
          [sasl.authorizationIdentity, sasl.username, sasl.password].some(
            (field) => field != null && `${field}`.includes('\u0000')
          )
        ) {
          throw new KafkaJSSASLAuthenticationError(
            'SASL Plain: authorizationIdentity, username and password must not contain a NUL character'
          )
        }

        const broker = `${host}:${port}`

        try {
          logger.debug('Authenticate with SASL PLAIN', { broker })
          await saslAuthenticate({ request: request(sasl), response })
          logger.debug('SASL PLAIN authentication successful', { broker })
        } catch (e) {
          if (passesThrough(e)) throw e
          const error = new KafkaJSSASLAuthenticationError(
            `SASL PLAIN authentication failed: ${failureDetail(e)}`
          )
          logger.error(error.message, { broker })
          throw error
        }
      },
    }
  }

module.exports = plainAuthenticatorProvider
