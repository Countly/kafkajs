const { KafkaJSSASLAuthenticationError } = require('../../../errors')

/**
 * The key and value grammar of the Java client's `OAuthBearerClientInitialResponse`
 * (`EXTENSION_KEY_PATTERN` and `EXTENSION_VALUE_PATTERN`, unchanged from Kafka 4.0 to 4.4).
 */
const KEY = /^[A-Za-z]+$/
const VALUE = /^[\x21-\x7E \t\r\n]+$/

/** The one key the token itself uses, which no extension may take. */
const RESERVED_KEY = 'auth'

/** The longest key a message names, so a hostile key cannot flood a log. */
const NAMED_KEY_LIMIT = 64

/**
 * Copies a token's own enumerable string-keyed extensions. Inherited and symbol keys are left out.
 * This runs the supplier's property accessors and Proxy traps, so call it inside the failure
 * funnel that treats anything it throws as a provider failure.
 * @param {*} extensions the token's `extensions`, usually an object of strings
 * @returns {Array<[string, *]>} the key and value of each own enumerable entry
 */
const readExtensions = (extensions) =>
  extensions == null ? [] : Object.keys(extensions).map((key) => [key, extensions[key]])

/**
 * Checks the extensions against the Java client's rules before anything is sent: the reserved key
 * `auth` is refused, every key must match `[A-Za-z]+` and every value must be a string matching
 * `[\x21-\x7E \t\r\n]+`. A refusal names the key, quoted and shortened, and never the value.
 * @param {Array<[string, *]>} entries the output of {@link readExtensions}
 * @returns {Object<string, string>} the extensions as a plain object
 * @throws {KafkaJSSASLAuthenticationError} naming the first key that breaks a rule
 */
const validateExtensions = (entries) => {
  for (const [key, value] of entries) {
    const named = JSON.stringify(key.slice(0, NAMED_KEY_LIMIT))
    if (key === RESERVED_KEY) {
      throw new KafkaJSSASLAuthenticationError(`SASL OAUTHBEARER: extension ${named} is reserved`)
    }
    if (!KEY.test(key)) {
      throw new KafkaJSSASLAuthenticationError(
        `SASL OAUTHBEARER: extension key ${named} is invalid`
      )
    }
    if (typeof value !== 'string' || !VALUE.test(value)) {
      throw new KafkaJSSASLAuthenticationError(
        `SASL OAUTHBEARER: the value of extension ${named} is invalid`
      )
    }
  }
  return Object.fromEntries(entries)
}

module.exports = { readExtensions, validateExtensions }
