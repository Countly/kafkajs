const detachBytes = require('../../detachBytes')

/**
 * @param {import('../../../decoder')} decoder positioned at one header
 * @returns {{ key: string, value: Buffer|null }} the header; the value is copied out of a much
 *   larger answer (`detachBytes`), so a kept header does not pin it
 */
module.exports = (decoder) => ({
  key: decoder.readVarIntString(),
  value: detachBytes(decoder.readVarIntBytes()),
})
