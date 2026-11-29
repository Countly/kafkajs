/** What `toPrimitive` returns for an object that no conversion method turns into a primitive. */
const NO_PRIMITIVE = Symbol('no primitive')

/**
 * @param {*} value
 * @returns {boolean} whether `value` is an object or a function
 */
const isObject = (value) =>
  value !== null && (typeof value === 'object' || typeof value === 'function')

/**
 * The language's `ToPrimitive` of an object: `Symbol.toPrimitive` with the hint, else `valueOf`
 * then `toString` for `'number'` and the reverse for `'string'`. Each method is invoked with the
 * language's own call operation, never through a `call` property the value could define or
 * shadow. Whatever the caller's getters and methods throw propagates unchanged; where the
 * language itself would throw, because no method gives a primitive, it returns `NO_PRIMITIVE`.
 * @param {object} object
 * @param {'number'|'string'} hint
 * @returns {*} a primitive, or `NO_PRIMITIVE`
 */
const toPrimitive = (object, hint) => {
  const exotic = object[Symbol.toPrimitive]
  if (exotic !== undefined && exotic !== null) {
    if (typeof exotic !== 'function') return NO_PRIMITIVE
    const result = Reflect.apply(exotic, object, [hint])
    return isObject(result) ? NO_PRIMITIVE : result
  }
  for (const name of hint === 'string' ? ['toString', 'valueOf'] : ['valueOf', 'toString']) {
    const method = object[name]
    if (typeof method === 'function') {
      const result = Reflect.apply(method, object, [])
      if (!isObject(result)) return result
    }
  }
  return NO_PRIMITIVE
}

module.exports = { toPrimitive, isObject, NO_PRIMITIVE }
