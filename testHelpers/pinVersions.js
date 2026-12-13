/**
 * Records `versions` as negotiated on every slot of a test broker's pool at the slot's current
 * generation, as an ApiVersions exchange on each socket would, so the test answers none. A slot
 * whose socket is (re)established afterwards negotiates for real before its next request.
 * @param {import('../src/broker')} broker a broker whose pool has `pool`, `generationAt` and
 *   `connectionIndexFor` (a real pool, or a fake given them by `setupPool`)
 * @param {import('../types').ApiVersions} versions the pinned table
 * @returns {void}
 */
module.exports = (broker, versions) => {
  const pool = broker.connectionPool
  for (let index = 0; index < pool.pool.length; index += 1) {
    broker.recordSlotVersions(index, pool.generationAt(index), versions)
  }
}
