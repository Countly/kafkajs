/**
 * The ordinary broker table of one client: for every broker id the latest Metadata image names, a
 * handle (a `Broker` on a connection pool whose address never changes) and the broker's rack.
 *
 * Only Metadata, and the leader hint path, write here. A broker whose address an image repeats
 * keeps its handle, so callers holding it keep a live broker; a new rack is recorded without a new
 * connection. A broker that appears or moves gets a fresh handle, built without connecting. The
 * endpoint revision advances only when a broker is added, removed or moves address, never for a
 * rack alone. The caller retires every handle this table detaches.
 *
 * A leader hint that adds or moves a broker stamps it with the revision it made. A Metadata image
 * written before that stamp is stale where it disagrees with the hinted address; `conflicts` tells
 * the publisher, which then discards the image instead of rolling the hint back. The next image
 * that names the broker, or leaves it out, clears its stamp.
 *
 * A broker a hint added, and no image has named since, is hint-only. The hint publisher retires
 * it once no cached partition is led by it; the next image names it or drops it.
 */
class OrdinaryTopology {
  constructor() {
    /** @type {Record<string, import('../broker')>} handles by node id */
    this.brokers = {}
    /** @type {Map<string, string|null>} the Metadata rack of each broker in `brokers` */
    this.racks = new Map()
    /** Advances when membership or an address changes. */
    this.revision = 0
    /** @type {Map<string, number>} the revision a hint gave each broker whose address it set */
    this.hinted = new Map()
    /** @type {Set<string>} ids a hint added that no image has named since */
    this.hintOnly = new Set()
  }

  /**
   * The one rule for an image that names an id twice: the first row wins. Everything derived from
   * an image's rows reads them through here.
   * @param {Array<{ nodeId: number }>} rows
   * @returns {Array<object>} the first row of every id, in image order
   */
  static distinct(rows) {
    const seen = new Set()
    return rows.filter(({ nodeId }) => {
      const id = String(nodeId)
      if (seen.has(id)) return false
      seen.add(id)
      return true
    })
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
    for (const row of OrdinaryTopology.distinct(rows)) {
      named.add(String(row.nodeId))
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
    this.hinted.clear()
    this.hintOnly.clear()
    return detached
  }

  /**
   * Records the endpoint a leader hint named, as `place` does, and stamps the broker when the hint
   * added or moved it. A broker the hint added is hint-only until an image names it.
   * @param {{ nodeId: number, host: string, port: number, rack?: string|null }} endpoint
   * @param {(endpoint: { nodeId: number, host: string, port: number }) => import('../broker')} create
   * @returns {{ changed: boolean, replaced: import('../broker')|null }} whether the handle changed,
   *   and the handle a move replaced, for the caller to retire
   */
  hint(endpoint, create) {
    const before = this.brokers[endpoint.nodeId]
    const replaced = this.place(endpoint, create)
    const changed = this.brokers[endpoint.nodeId] !== before
    if (changed) this.hinted.set(String(endpoint.nodeId), this.revision)
    if (changed && before === undefined) this.hintOnly.add(String(endpoint.nodeId))
    return { changed, replaced }
  }

  /**
   * @param {{ nodeId: number|string, host: string, port: number }} endpoint
   * @returns {boolean} whether the broker's handle is at exactly this address
   */
  holds({ nodeId, host, port }) {
    const current = this.brokers[nodeId]
    return !!current && current.connectionPool.host === host && current.connectionPool.port === port
  }

  /**
   * Whether an image written at `writtenAt` disagrees with a hint published after its write: it
   * leaves out, or names at another address, a broker such a hint added or moved. An image that
   * names no broker never conflicts, as it never changes the table.
   * @param {Array<{ nodeId: number, host: string, port: number }>} rows the image's brokers
   * @param {number} writtenAt the revision when its request was written
   * @returns {boolean}
   */
  conflicts(rows, writtenAt) {
    if (rows.length === 0) return false
    for (const [id, stamp] of this.hinted) {
      if (stamp <= writtenAt) continue
      const row = rows.find(({ nodeId }) => String(nodeId) === id)
      const { host, port } = this.brokers[id].connectionPool
      if (!row || row.host !== host || row.port !== port) return true
    }
    return false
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
    if (this.holds({ nodeId: id, host, port })) return null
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
      this.hinted.delete(id)
      this.hintOnly.delete(id)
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
   * Installs a ready-made table as the current membership, as an image would: the racks of the
   * earlier table are dropped and the revision advances. For a caller that already owns the
   * handles (a test double of the pool); the caller retires what the table replaced.
   * @param {Record<string, import('../broker')>} table handles by node id
   * @returns {void}
   */
  adopt(table) {
    this.brokers = table
    this.racks.clear()
    this.hinted.clear()
    this.hintOnly.clear()
    this.revision += 1
  }

  /**
   * Empties the table, for a disconnect or a rebootstrap.
   * @returns {import('../broker')[]} the handles it held, for the caller to retire
   */
  clear() {
    const detached = Object.values(this.brokers)
    this.brokers = {}
    this.racks.clear()
    this.hinted.clear()
    this.hintOnly.clear()
    if (detached.length > 0) this.revision += 1
    return detached
  }
}

module.exports = OrdinaryTopology
