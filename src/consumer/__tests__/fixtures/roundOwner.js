const ConsumerGroup = require('../../consumerGroup')
const GroupOwnership = require('../../groupOwnership')

/**
 * Builds a partial `ConsumerGroup` prototype fixture that still carries the construction
 * invariant (`ownership: new GroupOwnership()`) required by `beginRebalanceRound` and
 * `applyRebalanceResult`.
 * @param {object} [fields] properties laid onto the prototype instance
 * @returns {ConsumerGroup}
 */
const createRoundOwner = (fields = {}) =>
  Object.assign(Object.create(ConsumerGroup.prototype), {
    ownership: new GroupOwnership(),
    ...fields,
  })

module.exports = { createRoundOwner }
