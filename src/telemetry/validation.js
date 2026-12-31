const { KafkaJSInvalidConfigurationError } = require('../errors')

const INT64_MAX = (1n << 63n) - 1n
const MAX_TIMER = 2147483647
const RESOURCE_KEYS = [
  'client_rack',
  'group_id',
  'group_instance_id',
  'group_member_id',
  'transactional_id',
]
const RESERVED = new Set([
  ...RESOURCE_KEYS,
  'client_instance_id',
  'client_id',
  'client_software_name',
  'client_software_version',
  'client_source_address',
  'client_source_port',
  'principal',
  'node_id',
])

/**
 * Rejects explicit configuration without retaining an application's thrown value.
 * @returns {KafkaJSInvalidConfigurationError} fixed sanitized diagnostic
 */
const invalid = () => new KafkaJSInvalidConfigurationError('Invalid telemetry metric configuration')

/** @param {unknown} value explicit input @returns {boolean} non-array record test */
const record = (value) => value !== null && typeof value === 'object' && !Array.isArray(value)

/**
 * Copies the explicit call's own properties once; inherited properties are ignored.
 * @param {object} value application record
 * @returns {object} prototype-free data, never retained from the caller
 * @throws {Error} converted by the explicit validation boundary
 */
const own = (value) => {
  if (!record(value)) throw invalid()
  const copy = Object.create(null)
  for (const key of Object.keys(value)) copy[key] = value[key]
  return copy
}

/**
 * Snapshots canonical name and attributes inside the explicit synchronous call only.
 * @param {object} value descriptor or identity
 * @param {boolean} full whether type, unit and value must also be copied
 * @returns {object} immutable validated metadata and exact value
 * @throws {KafkaJSInvalidConfigurationError} invalid input, including a throwing accessor
 */
const descriptor = (value, full) => {
  try {
    if (!record(value) || !Object.hasOwn(value, 'name')) throw invalid()
    const name = value.name
    const attributes = Object.hasOwn(value, 'attributes') ? value.attributes : undefined
    if (
      typeof name !== 'string' ||
      !/^[A-Za-z][A-Za-z0-9_.]{0,199}$/.test(name) ||
      !name.includes('.') ||
      name.startsWith('org.apache.kafka.')
    )
      throw invalid()
    const data = attributes === undefined ? Object.create(null) : own(attributes)
    const keys = Object.keys(data).sort()
    if (keys.length > 8) throw invalid()
    let bytes = Buffer.byteLength(name)
    const pairs = keys.map((key) => {
      const value = data[key]
      if (
        !/^[A-Za-z_][A-Za-z0-9_]{0,62}$/.test(key) ||
        RESERVED.has(key) ||
        typeof value !== 'string' ||
        Buffer.byteLength(value) > 256
      )
        throw invalid()
      bytes += Buffer.byteLength(key) + Buffer.byteLength(value)
      return Object.freeze({ key, value })
    })
    const result = { name, attributes: Object.freeze(pairs), key: JSON.stringify([name, pairs]) }
    if (!full) return result
    const unit = Object.hasOwn(value, 'unit') ? value.unit : undefined
    const type = Object.hasOwn(value, 'type') ? value.type : undefined
    const number = Object.hasOwn(value, 'value') ? value.value : undefined
    const normalizedUnit = unit === undefined ? '1' : unit
    if (typeof normalizedUnit !== 'string' || !/^[\x20-\x7e]{1,16}$/.test(normalizedUnit))
      throw invalid()
    if (
      type === 'gauge'
        ? typeof number !== 'number' || !Number.isFinite(number)
        : type !== 'sum' || typeof number !== 'bigint' || number < 0n || number > INT64_MAX
    )
      throw invalid()
    bytes += Buffer.byteLength(normalizedUnit)
    if (bytes > 4096) throw invalid()
    return { ...result, unit: normalizedUnit, type, value: number, bytes }
  } catch {
    throw invalid()
  }
}

/**
 * Validates the public getter options once, reading the timeout property a single time.
 * @param {{timeout?:number}|undefined} options caller options; omitted or empty selects 60000
 * @returns {number} integer milliseconds from 0 to 2147483647
 * @throws {KafkaJSInvalidConfigurationError} fixed text for any invalid shape, including a throwing accessor
 */
const waitTimeout = (options) => {
  try {
    if (options === undefined) return 60000
    if (options === null || typeof options !== 'object' || Array.isArray(options)) throw Error()
    const value = options.timeout
    const timeout = value === undefined ? 60000 : value
    if (!Number.isInteger(timeout) || timeout < 0 || timeout > MAX_TIMER) throw Error()
    return timeout
  } catch {
    throw new KafkaJSInvalidConfigurationError('Invalid telemetry timeout')
  }
}

module.exports = {
  INT64_MAX,
  MAX_TIMER,
  RESOURCE_KEYS,
  descriptor,
  invalid,
  record,
  waitTimeout,
}
