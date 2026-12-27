/**
 * Puts the unreleased share consumer on the Kafka client as `shareConsumer()`, for the specs and
 * tools of this repository. The published package does not offer it: `scripts/packageSmoke.test.mjs`
 * checks that.
 */
const Kafka = require('../src')
const { SHARE_CONSUMER } = require('../src/consumer/share')

Kafka.prototype.shareConsumer = Kafka.prototype[SHARE_CONSUMER]
