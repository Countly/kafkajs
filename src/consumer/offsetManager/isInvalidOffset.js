const Long = require('../../utils/long')

module.exports = (offset) => offset == null || offset === '' || Long.fromValue(offset).isNegative()
