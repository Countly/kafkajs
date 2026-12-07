/**
 * The ordinary broker table of one client: for every broker id the latest Metadata image names, a
 * handle (a `Broker` on a connection pool whose address never changes) and the broker's rack.
 *
 * Only Metadata, and the leader hint path, write here. A broker whose address an image repeats
 * keeps its handle, so callers holding it keep a live broker; a new rack is recorded without a new
 * connection. A broker that appears or moves gets a fresh handle, built without connecting. The
 * endpoint revision advances only when a broker is added, removed or moves address, never for a
 * rack alone. The caller retires every handle this table detaches.
 */
class OrdinaryTopology {
  constructor() {
    /** @type {Record<string, import('../broker')>} handles by node id */
    this.brokers = {}
    /** @type {Map<string, string|null>} the Metadata rack of each broker in `brokers` */
    this.racks = new Map()
    /** Advances when membership or an address changes. */
    this.revision = 0
  }

  /**
   * Publishes one complete broker image, synchronously. Of two rows with one id the first wins. An
   * image that names no broker changes nothing: a broker still starting can answer one, and the
   * Java client ignores it too.
   * @param {Array<{ nodeId: number, host: string, port: number, rack?: string|null }>} rows
   * @param {(endpoint: { nodeId: number, host: string, port: number }) => import('../broker')} create
   *   builds an unconnected handle for a new or moved broker
   * @returns {import('../broker')[]} the handles the image replaced or left out
   */
  publish(rows, create) {
    if (rows.length === 0) return []
    const named = new Set()
    const detached = []
    for (const row of rows) {
      const id = String(row.nodeId)
      if (named.has(id)) continue
      named.add(id)
      const replaced = this.place(row, create)
      if (replaced) detached.push(replaced)
    }
    for (const id of Object.keys(this.brokers)) {
      if (named.has(id)) continue
      detached.push(this.brokers[id])
      delete this.brokers[id]
      this.racks.delete(id)
      this.revision += 1
    }
    return detached
  }

  /**
   * Records one broker's endpoint and rack. The handle stays when the address is the same.
   * @param {{ nodeId: number, host: string, port: number, rack?: string|null }} endpoint
   * @param {(endpoint: { nodeId: number, host: string, port: number }) => import('../broker')} create
   * @returns {import('../broker')|null} the handle a move replaced, for the caller to retire
   */
  place({ nodeId, host, port, rack }, create) {
    const id = String(nodeId)
    const current = this.brokers[id]
    this.racks.set(id, rack ?? null)
    if (current && current.connectionPool.host === host && current.connectionPool.port === port) {
      return null
    }
    this.brokers[id] = create({ nodeId, host, port })
    this.revision += 1
    return current ?? null
  }

  /**
   * Drops a handle from the table, under whatever id holds it.
   * @param {import('../broker')} broker
   * @returns {void}
   */
  remove(broker) {
    for (const id of Object.keys(this.brokers)) {
      if (this.brokers[id] !== broker) continue
      delete this.brokers[id]
      this.racks.delete(id)
      this.revision += 1
    }
  }

  /**
   * @param {number|string} nodeId
   * @returns {string|undefined} the broker's Metadata rack; undefined for no rack or no such broker
   */
  rackOf(nodeId) {
    const id = String(nodeId)
    return id in this.brokers ? (this.racks.get(id) ?? undefined) : undefined
  }

  /**
   * Empties the table, for a disconnect or a rebootstrap.
   * @returns {import('../broker')[]} the handles it held, for the caller to retire
   */
  clear() {
    const detached = Object.values(this.brokers)
    this.brokers = {}
    this.racks.clear()
    if (detached.length > 0) this.revision += 1
    return detached
  }
}

module.exports = OrdinaryTopology
