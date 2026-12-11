'use strict'

/**
 * The core checker of a final-soak artifact: seven rows a person can review line by line.
 *
 *   K1 no lost record      K2 no lost delivery     K3 same-owner duplicates   K4 commits
 *   K5 heap                K6 resources            K7 exit and completeness
 *
 * Each row is PASS, FAIL or INCONCLUSIVE with the numbers behind it; the overall verdict is
 * ACCEPTED only when all seven PASS in an acceptance run. A smoke or a rehearsal is diagnostic and
 * at best NOT ACCEPTED; K5 judges a rehearsal's hourly boundaries by the acceptance rule, while a smoke
 * has one boundary and leaves K5 INCONCLUSIVE. Every other contract row is printed as NOT JUDGED with the CI lane that covers it.
 *
 * Six record-count floors (confirmed committed and aborted transactions, visible records per
 * producing kind, visible main ids per group, visible transaction ids per group, distinct main
 * offsets per measured process) are judged against the matrix values scaled to the run's measured
 * length (`finalSoakFloors.js`): K7 fails a missed traffic floor and K5 cannot pass a missed
 * offset-volume floor.
 *
 * Inputs (the runbook's artifact directory): `config.json`, `header.json`, `supervisor.json`,
 * `outer-exit.json`, the archived matrix and `stream.ndjson` (read once, line by line, never held),
 * and the ground truth that Apache's own tools write in the broker container before finalize, under
 * `apache/`: `<main|transactions>.dump` (`kafka-console-consumer.sh`, read_committed, partition 0,
 * lines `Partition:<p>\tOffset:<o>\t<key>\t<value>`) and `groups/<group>.describe`
 * (`kafka-consumer-groups.sh --describe`), each with `.stderr` and `.end` (`exit=<n> lines=<n>`). A
 * missing, truncated, unparseable or unbound ground-truth file makes its rows INCONCLUSIVE. K5
 * reads `heap/summary.json` (`scripts/soak/heapSummary.js`, written after the run) and re-derives
 * the totals of every snapshot whose number it judges from the snapshot file itself.
 *
 * Memory: about 87 bytes of typed arrays per offered-id slot (`matrix.traffic.maxOffers`, about
 * 174 MB at 2 million; pages are touched only as ids arrive): the full 32-byte payload digest,
 * offsets, the producing kind, and one 4-byte ownership-interval serial per judged group, plus one
 * byte per offset for each of the four processes whose distinct offsets the volume floor counts
 * (allocated when a process's counting interval opens). Then one id string and Map
 * entry per offered id; one entry per open ownership interval, per transaction, per id an open
 * interval shares with an overlapping one, per record held for its offer and per acknowledged
 * aborted member's offset, each capped at the same capacity; open membership waves and printed
 * outages capped by the matrix schedule; a fixed sample grid per process. Any cap that is reached
 * is a reported problem that leaves K1 to K6 INCONCLUSIVE. Side files are read whole only below a
 * size cap; a heap snapshot (at most 1 GiB) is read and parsed one at a time, at about five
 * times its file size.
 */
const crypto = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')
const schema = require('../soak/finalSoakSchema')
const heapSummary = require('../soak/heapSummary')
const { readSnapshot } = require('../e2e/telemetry/retained/heapDiff')
const {
  OffsetVolume,
  measuredProcessesOf,
  producerKindsOf,
  scaledFloors,
} = require('./finalSoakFloors')

const CHECKOUT = path.resolve(__dirname, '../..')
const REVIEWED_MATRIX = path.join(CHECKOUT, 'scripts/soak/finalSoakMatrix.json')
const ARCHIVED_MATRIX = 'archive/scripts/soak/finalSoakMatrix.json'
const ROLES = ['main', 'transactions']
const EXAMPLES = 3
const LIST_CAP = 20
const MAX_LINE = 1 << 20
const MAX_SMALL_FILE = 1 << 20
const MAX_JSON = 16 << 20
const MAX_SNAPSHOT = 1 << 30
/** @param {string|Buffer} data @returns {string} its sha256 in hex */
const sha = (data) => crypto.createHash('sha256').update(data).digest('hex')
/** The `entered` value of an id a group entered outside every ownership interval; serials start above it. */
const OUTSIDE = 1
const ACK = { none: 0, acknowledged: 1, unknown: 2, rejected: 3, contradicted: 4 }
const ROW_NAMES = {
  K1: 'no lost record',
  K2: 'no lost delivery',
  K3: 'same-owner duplicates',
  K4: 'commits',
  K5: 'heap',
  K6: 'resources',
  K7: 'exit and completeness',
}

/** Contract rows this checker does not judge, each with the existing CI lane that covers it in short runs. */
const NOT_JUDGED = Object.freeze([
  { name: 'share lock lifecycle and authority replay', lane: 'share-soak' },
  { name: 'ownership tables', lane: 'consumer-churn' },
  { name: 'latency denominators', lane: 'consumer-churn' },
  { name: 'cooperative round counts', lane: 'consumer-churn' },
  { name: 'restart leave mode and stop mode', lane: 'consumer-churn' },
  { name: 'receipts identity', lane: 'share-soak' },
  { name: 'companions and prior checkpoints', lane: 'telemetry' },
  { name: 'recreate and regex topic contents', lane: 'consumer-churn' },
])

const NOT_JUDGED_ROWS = NOT_JUDGED.map((item) => ({ ...item, verdict: 'NOT JUDGED' }))

/** @param {string[]} list @param {string} text appends unless the list holds `LIST_CAP` items @returns {void} */
const capped = (list, text) => {
  if (list.length < LIST_CAP) list.push(text)
}

/** @param {object} f a `{ count, examples }` finding @returns {string} its first examples */
const first = (f) => ` (first ${f?.examples.join('; ')})`

/** One row's findings: a failure makes it FAIL, else a gap (missing proof) makes it INCONCLUSIVE. */
class Row {
  /** @param {string} id `K1`..`K7` */
  constructor(id) {
    Object.assign(this, { id, name: ROW_NAMES[id], fails: [], gaps: [], numbers: {} })
  }

  /** @param {string} reason a violation @returns {void} */
  fail(reason) {
    this.fails.push(reason)
  }

  /** @param {string} reason missing or insufficient evidence @returns {void} */
  gap(reason) {
    this.gaps.push(reason)
  }

  /** @returns {{ id: string, name: string, verdict: string, reasons: string[], numbers: object }} */
  done() {
    const verdict = this.fails.length ? 'FAIL' : this.gaps.length ? 'INCONCLUSIVE' : 'PASS'
    const { id, name, numbers } = this
    return { id, name, verdict, reasons: [...this.fails, ...this.gaps].slice(0, 30), numbers }
  }
}

/** @param {object} matrix @param {string} mode @returns {object} the sampling plan of the mode */
function planOf(matrix, mode) {
  const { schedule, sampling } = matrix
  const smoke = mode === 'smoke'
  const requestedMs = matrix.acceptance.modes[mode].requestedMs.value
  const quietAt = smoke ? schedule.smoke.quietAtMs : schedule.quietAtMs
  return {
    requestedMs,
    periodMs: sampling.periodMs.value,
    jitterMs: sampling.jitterMs.value,
    slots: requestedMs / sampling.periodMs.value + 1,
    hours: smoke ? 1 : requestedMs / schedule.hourMs,
    hourMs: smoke ? requestedMs : schedule.hourMs,
    readings: sampling.quietReadings.value,
    quietAt,
    quietDeadline: quietAt[0] + schedule.quietDeadlineMs - schedule.quietAtMs[0],
  }
}

/**
 * The run-scoped groups that read a standing topic: the subject of each recipient kind, plus the
 * seed's control client on the main topic.
 * @param {object} matrix @param {object} config @param {string} role `main` or `transactions`
 * @returns {{ group: string, share: boolean }[]}
 */
function recipientsOf(matrix, config, role) {
  const entry = matrix.topology.topics.find((t) => t.role === role)
  const clients = entry.recipients.map((kind) =>
    config.clients.find((c) => c.clientKind === kind && c.purpose === 'subject')
  )
  if (entry.seed) clients.push(config.clients.find((c) => c.purpose === 'control'))
  return clients.map((c) => ({
    group: c.group,
    share: matrix.clientKinds[c.clientKind].role === 'share',
  }))
}

/**
 * Everything the rows need from the record stream, reduced as records arrive. Offered ids of the
 * two standing topics get an index; acknowledgement, entry and sample facts live in typed arrays
 * or small per-process tables, so the journal never holds the stream.
 *
 * Ownership (K3): for each group, client instance run and partition an interval opens when the
 * instance applies an assignment that acquires the partition (an `acquire` boundary with a new
 * acquisition) and closes when it revokes or loses it (`revoke-end`, `lost`). A handler entry
 * belongs to the open interval with the batch's acquisition; outside one it is an unowned entry.
 * Each interval has a serial; per group and offered id the journal keeps the serial of the interval
 * that last entered the id (`OUTSIDE` for an entry outside every interval), so a same-owner repeat is
 * the same id entered twice by one interval, whatever the offsets in between. When another interval
 * re-enters an id an open interval entered, the open one keeps that id in `shadowed` until it closes.
 */
class Journal {
  /**
   * @param {{ matrix: object, config: object, mode: string, capacity?: number }} options
   *   `capacity` caps offered ids, open ownership intervals and transactions; the matrix's
   *   `traffic.maxOffers` by default
   */
  constructor({ matrix, config, mode, capacity = matrix.traffic.maxOffers.value }) {
    this.plan = planOf(matrix, mode)
    this.capacity = capacity
    this.problems = []
    this.findings = {}
    this.topics = new Map(ROLES.map((role, n) => [config.topics?.[role], n]))
    if (this.topics.has(undefined)) this.problem('config.topics does not name the topics')
    this.clients = new Map(config.clients.map((c) => [c.slot, c]))
    this.groupIndex = new Map()
    this.recipients = ROLES.map((role) =>
      recipientsOf(matrix, config, role).map(({ group, share }) => {
        if (!this.groupIndex.has(group))
          this.groupIndex.set(group, { index: this.groupIndex.size, share })
        return { group, share, index: this.groupIndex.get(group).index }
      })
    )
    this.entered = [...this.groupIndex.keys()].map(() => new Uint32Array(capacity))
    this.ids = new Map()
    this.names = []
    this.topic = new Uint8Array(capacity)
    this.producerKinds = producerKindsOf(matrix, ROLES)
    this.producer = new Uint8Array(capacity)
    this.volume = new OffsetVolume({
      slots: measuredProcessesOf(matrix, config),
      capacity,
      readings: this.plan.readings,
      first: boundaryOf(0),
      last: boundaryOf(this.plan.hours - 1),
    })
    this.ack = new Uint8Array(capacity)
    this.offset = new Float64Array(capacity).fill(NaN)
    this.digests = Buffer.alloc(capacity * 32)
    this.enteredAt = new Float64Array(capacity).fill(NaN)
    this.txOf = []
    this.txs = new Map()
    this.owners = new Map()
    this.serials = OUTSIDE
    this.shadowed = new Map()
    this.shadowedCount = 0
    this.held = new Map()
    this.heldCount = 0
    this.idsFull = false
    Object.assign(this, { repeatsAfterChange: 0, shareRepeats: 0, redundantAcquires: 0 })
    const collectors = config.processes.filter((p) => p.role === 'collector')
    this.supervisor = collectors.length === 1 ? collectors[0].slot : null
    this.trafficEnd = null
    this.outerExits = []
    /** @returns {{ paused: number, held: number }} empty key counts of one wave event */
    const keys = () => ({ paused: 0, held: 0 })
    this.info = {
      outages: [],
      outagesNotShown: 0,
      waves: { transfer: 0, return: 0, unobserved: 0, keys: { transfer: keys(), return: keys() } },
      incompleteWaves: [],
      shareOutcomes: null,
    }
    this.openWaves = new Map()
    const churn = matrix.schedule.executions.find((e) => e.shape === 'membership-churn')
    this.waveCap = churn.waves * 2 * Object.keys(matrix.clientKinds).length
    this.outageCap = 2 * matrix.schedule.totals.outages
    this.incidents = new Map()
    this.procs = new Map(config.processes.map(({ slot }) => [slot, this.newProcess()]))
  }

  /** @param {string} text a problem that leaves K1 to K6 untrusted @returns {void} */
  problem(text) {
    capped(this.problems, text)
  }

  /** @param {string} kind @param {string} text counts one finding of the kind @returns {void} */
  note(kind, text) {
    const f = (this.findings[kind] ??= { count: 0, examples: [] })
    if (f.count++ < EXAMPLES) f.examples.push(text)
  }

  /** @returns {object} the empty facts of one process */
  newProcess() {
    return {
      started: false,
      exit: null,
      baseline: null,
      final: null,
      others: { first: Infinity, last: -Infinity },
      periodic: new Float64Array(this.plan.slots).fill(NaN),
      quiet: new Map(),
      repeats: 0,
    }
  }

  /** @param {object} r one parsed, schema-valid record @returns {void} */
  add(r) {
    if (r.kind === 'identity') this.identity(r)
    else if (r.kind === 'boundary') this.boundary(r)
    else if (r.kind === 'sample') this.sample(r)
    else if (r.kind === 'process') this.process(r)
    else if (r.kind === 'shape') this.shape(r)
    else if (r.kind === 'broker-state' && r.event !== 'isr') this.outage(r)
    else if (r.kind === 'wave') this.wave(r)
    else if (r.kind === 'wave-key') this.waveKey(r)
    else if (r.kind === 'diagnostic') {
      const kind =
        /^(missing-source|partial handler-enter|problem:|expected skip:)/.exec(r.message)?.[1] ??
        (/^probe send \S+ settled after/.test(r.message) ? 'late' : null)
      if (kind)
        this.incidents.set(kind, {
          count: (this.incidents.get(kind)?.count ?? 0) + 1,
          first: this.incidents.get(kind)?.first ?? r.message,
        })
    }
  }

  /**
   * Keeps a broker's down or ready instant for the report, up to two per scheduled outage of a run
   * (`schedule.totals.outages`); beyond that it only counts them.
   * @param {object} r a `broker-state` record other than `isr` @returns {void}
   */
  outage(r) {
    const { node, event, at, downMs = null, processAt = null } = r
    if (this.info.outages.length < this.outageCap)
      this.info.outages.push({ node, event, at, downMs, processAt })
    else this.info.outagesNotShown++
  }

  /**
   * Keeps the latest end of a `traffic` shape executed as `traffic` that the supervisor (the
   * config's one collector process) emitted: it writes one after the final drain. Other shapes and
   * sources are no candidates.
   * @param {object} r a `shape` record @returns {void}
   */
  shape(r) {
    if (r.execution !== 'traffic' || r.phase !== 'end' || r.shape !== 'traffic') return
    if (r.source === this.supervisor) this.trafficEnd = Math.max(this.trafficEnd ?? r.at, r.at)
  }

  /**
   * A membership wave's transfer or return. It counts its paused keys; until that many `wave-key`
   * records cite it, it stays open, and `finish` lists it as incomplete. At most `waveCap` waves stay
   * open: every client kind running every wave of one membership execution at once, transfer and
   * return each. A wave beyond that is not kept, and the journal reports a problem.
   * @param {object} r a `wave` record @returns {void}
   */
  wave(r) {
    this.info.waves[r.event]++
    if (!r.observed) this.info.waves.unobserved++
    if (!(r.paused > 0)) return
    if (this.openWaves.size < this.waveCap)
      this.openWaves.set(r.recordId, { event: r.event, paused: r.paused, seen: 0 })
    else this.problem(`more than ${this.waveCap} membership waves wait for their wave-key records`)
  }

  /**
   * One paused key of an open wave: counted as paused for the wave's event, and as held when the
   * wave's member held it. A key citing no open wave is left to the stream validator.
   * @param {object} r a `wave-key` record @returns {void}
   */
  waveKey(r) {
    const wave = this.openWaves.get(r.cause)
    if (!wave) return
    const keys = this.info.waves.keys[wave.event]
    keys.paused++
    if (r.held) keys.held++
    if (++wave.seen === wave.paused) this.openWaves.delete(r.cause)
  }

  /** @param {object} r an identity record @returns {void} */
  identity(r) {
    if (r.stage === 'offered') this.offered(r)
    else if (r.stage === 'transaction') this.decided(r)
    else if (r.stage === 'ack' || r.stage === 'handler-enter') this.byId(r)
    else if (r.stage === 'share-outcome') this.shareOutcome(r)
  }

  /**
   * Counts, for information only, each share acknowledgement outcome with a reason (a null reason
   * is a confirmed accept) by reason, and keeps its offset range, at most `capacity` ranges; beyond
   * them the distinct offsets are not counted.
   * @param {object} r a `share-outcome` identity record @returns {void}
   */
  shareOutcome(r) {
    const s = (this.info.shareOutcomes ??= { reasons: new Map(), ranges: [], uncounted: 0 })
    if (r.reason === null) return
    s.reasons.set(r.reason, (s.reasons.get(r.reason) ?? 0) + 1)
    if (s.ranges.length < this.capacity)
      s.ranges.push({ key: `${r.key.topic}|${r.key.partition}`, from: +r.from, to: +r.to })
    else s.uncounted++
  }

  /**
   * An `ack` or `handler-enter` of a standing topic, reduced to the fields the rows read. Processes
   * write the journal concurrently, so a record about an id can precede the id's `offered` record
   * in the stream: it is held until the offer arrives and judged then; `finish` names those whose
   * id was never offered. The ownership of an entry is judged on arrival, because only the order
   * within its own process (the stream keeps it) relates it to that process's boundaries.
   * @param {object} r @returns {void}
   */
  byId(r) {
    if (!this.topics.has(r.key.topic)) return
    if (r.stage === 'handler-enter' && !this.groupIndex.has(r.group)) return
    if (r.stage === 'handler-enter' && this.topics.get(r.key.topic) === ROLES.indexOf('main'))
      this.volume.enter(r.source, r.offset)
    const fact = {
      stage: r.stage,
      id: r.id,
      offset: r.offset,
      outcome: r.outcome,
      group: r.group,
      key: r.key,
      digest: r.payloadSha256,
      run: r.authority?.run ?? 'no authority',
      ...(r.stage === 'handler-enter' ? this.ownership(r) : {}),
    }
    const i = this.ids.get(r.id)
    if (i !== undefined) return this.resolve(i, fact)
    if (this.idsFull) return
    if (this.heldCount >= this.capacity)
      return this.problem(`more than ${this.capacity} records wait for an id not yet offered`)
    this.heldCount++
    if (this.held.has(r.id)) this.held.get(r.id).push(fact)
    else this.held.set(r.id, [fact])
  }

  /**
   * @param {number} i @param {object} fact from `byId`
   * @param {Set<string>} [batch] the intervals that entered id `i` among the held records resolved
   *   with this one (see `entry`)
   * @returns {void}
   */
  resolve(i, fact, batch) {
    if (fact.stage === 'ack') this.acknowledge(i, fact)
    else this.entry(i, fact, batch)
  }

  /**
   * Ends the stream: every record still held refers to an id never offered on a standing topic. A
   * send result for one is a journal problem; a handler entry for one is a delivery of a record the
   * journal never offered. A wave still open is listed as incomplete information.
   * @returns {void}
   */
  finish() {
    for (const [id, w] of this.openWaves)
      capped(this.info.incompleteWaves, `${id} has ${w.seen} of ${w.paused} wave-key records`)
    this.openWaves.clear()
    for (const facts of this.held.values())
      for (const f of facts)
        if (f.stage === 'ack') this.problem(`${f.id} is acknowledged but was never offered`)
        else this.note('neverOffered', `${f.id} in ${f.group}`)
    this.held.clear()
    this.heldCount = 0
  }

  /**
   * @param {string} id
   * @returns {{ id: string, outcome: ?string, members: number[] }|null} the transaction, or null
   *   beyond the capacity
   */
  transaction(id) {
    if (!this.txs.has(id) && this.txs.size >= this.capacity) {
      this.problem(`more than ${this.capacity} transactions`)
      return null
    }
    if (!this.txs.has(id)) this.txs.set(id, { id, outcome: null, members: [] })
    return this.txs.get(id)
  }

  /**
   * A transaction's confirmed outcome. A second record for one transaction contradicts the first:
   * the outcome becomes `contradicted`, which K1 never treats as committed or aborted.
   * @param {object} r a `transaction` record @returns {void}
   */
  decided(r) {
    const t = this.transaction(r.transaction)
    if (t && t.outcome !== null) {
      this.note('contradiction', `transaction ${r.transaction} recorded twice`)
      t.outcome = 'contradicted'
    } else if (t) t.outcome = r.outcome
  }

  /** @param {object} r an `offered` record @returns {void} */
  offered(r) {
    const topic = this.topics.get(r.key.topic)
    if (topic === undefined) return
    if (r.key.partition !== 0) this.problem(`${r.id} is on partition ${r.key.partition}`)
    if (this.ids.has(r.id)) return this.problem(`${r.id} is offered twice`)
    const i = this.names.length
    if (i >= this.capacity) {
      this.idsFull = true
      return this.problem(`more than ${this.capacity} offered ids`)
    }
    this.names.push(r.id)
    this.ids.set(r.id, i)
    this.topic[i] = topic
    this.producer[i] =
      this.producerKinds.indexOf(this.clients.get(r.client.split('.')[0])?.clientKind) + 1
    this.digests.write(r.payloadSha256, i * 32, 32, 'hex')
    if (r.transaction !== null) {
      this.txOf[i] = this.transaction(r.transaction)
      this.txOf[i]?.members.push(i)
    }
    const waiting = this.held.get(r.id)
    if (!waiting) return
    this.held.delete(r.id)
    this.heldCount -= waiting.length
    const batch = new Set()
    waiting.forEach((fact) => this.resolve(i, fact, batch))
  }

  /**
   * An id's send result. A second result for one id contradicts the first: the id becomes
   * `contradicted`, never acknowledged. Offset `-1` (a retried send the broker deduplicated
   * without its position) leaves the offset unknown.
   * @param {number} i the id's index @param {object} r an `ack` fact from `byId` @returns {void}
   */
  acknowledge(i, r) {
    if (this.ack[i] !== ACK.none) {
      this.note('contradiction', `${r.id} has a second send result`)
      this.ack[i] = ACK.contradicted
      return
    }
    this.ack[i] = ACK[r.outcome]
    if (r.offset === null || r.offset.startsWith('-')) return
    if (Number.isSafeInteger(Number(r.offset))) this.offset[i] = Number(r.offset)
    else this.problem(`${r.id} has an offset beyond 2^53`)
  }

  /**
   * Whether a record's client, run and authority belong to the process that emitted it: the
   * client's config slot runs in that process and group, and the authority names the same client
   * and one of its runs.
   * @param {object} r a `boundary` or `handler-enter` record @param {object} authority
   * @returns {boolean}
   */
  attributed(r, authority) {
    const slot = this.clients.get(r.client.split('.')[0])
    return (
      slot?.process === r.source &&
      slot.group === r.group &&
      authority.client === r.client &&
      authority.run.startsWith(`${r.client}.`)
    )
  }

  /** @returns {string} the ownership interval key: group, client run and partition */
  static ownerKey(group, { run }, key) {
    return `${group}|${run}|${key.topic}|${key.partition}`
  }

  /**
   * Opens or closes an ownership interval. An `acquire` with the acquisition already open is only
   * counted; one with a new acquisition replaces the interval (a re-acquisition without a revoke).
   * @param {object} r a `boundary` record @returns {void}
   */
  boundary(r) {
    if (!this.topics.has(r.key.topic)) return
    if (!this.attributed(r, r.authority) || r.run !== r.authority.run)
      return this.note('misattributed', `boundary ${r.recordId ?? r.cause} of ${r.client}`)
    const k = Journal.ownerKey(r.group, r.authority, r.key)
    const owner = this.owners.get(k)
    if (r.event === 'revoke-end' || r.event === 'lost') this.close(k)
    if (r.event !== 'acquire') return
    if (owner?.acquiredAt === r.authority.acquiredAt) this.redundantAcquires++
    else if (!owner && this.owners.size >= this.capacity)
      this.problem(`more than ${this.capacity} open ownership intervals`)
    else {
      if (owner) this.close(k)
      this.owners.set(k, { acquiredAt: r.authority.acquiredAt, serial: ++this.serials })
    }
  }

  /** @param {string} k an ownership key; closes its interval and drops what it shadowed @returns {void} */
  close(k) {
    const serial = this.owners.get(k)?.serial
    this.shadowedCount -= this.shadowed.get(serial)?.size ?? 0
    this.shadowed.delete(serial)
    this.owners.delete(k)
  }

  /**
   * The ownership of a handler entry, judged when it arrives: in an ordinary group the entry must
   * lie in an open ownership interval of its client run, whose serial it takes.
   * @param {object} r a `handler-enter` record
   * @returns {{ owned: 'share'|'misattributed'|'unowned'|'owned', serial: number }}
   */
  ownership(r) {
    /** @param {string} owned the finding @returns {object} it, outside every interval */
    const outside = (owned) => ({ owned, serial: OUTSIDE })
    if (this.groupIndex.get(r.group).share) return outside('share')
    if (r.authority === null || !this.attributed(r, r.authority)) return outside('misattributed')
    const owner = this.owners.get(Journal.ownerKey(r.group, r.authority, r.key))
    if (owner?.acquiredAt !== r.authority.acquiredAt) return outside('unowned')
    return { owned: 'owned', serial: owner.serial }
  }

  /**
   * Records that an open interval entered id `i` before another interval of its group re-entered
   * it, so a later repeat by the open interval is still found; bounded by the capacity.
   * @param {number} serial @param {number} i @returns {void}
   */
  shadow(serial, i) {
    if (![...this.owners.values()].some((o) => o.serial === serial)) return
    if (this.shadowedCount >= this.capacity)
      return this.problem(`more than ${this.capacity} ids re-entered by overlapping intervals`)
    const set = this.shadowed.get(serial) ?? new Set()
    this.shadowed.set(serial, set)
    if (!set.has(i)) this.shadowedCount++
    set.add(i)
  }

  /**
   * A handler entry, matched to its offered record by topic, partition and full payload digest, and to
   * one offset across every group; then its ownership finding is counted. The same id entered
   * twice by one interval is a same-owner repeat; a repeat in another interval, by another run or
   * in the share group is only counted.
   *
   * Which intervals entered an id is kept exactly for as long as an entry of that interval for the
   * id can still arrive. An interval owns an entry only while it is open (`ownership` judges on
   * arrival), so once the id is offered a closed interval can enter it no more: an open interval's
   * entries are kept in `entered` and `shadowed` until it closes. Before the offer, entries wait in
   * `held` and all resolve together when it arrives, possibly after their intervals closed; for
   * that one resolution `batch` keeps every interval among them, bounded by the held records.
   * @param {number} i the id's index @param {object} e a `handler-enter` fact from `byId`
   * @param {Set<string>} [batch] `group|serial` of each interval that entered the id earlier in the
   *   same resolution of held records
   * @returns {void}
   */
  entry(i, e, batch) {
    const group = this.groupIndex.get(e.group)
    const where = `${e.id} in ${e.group}`
    if (this.topics.get(e.key.topic) !== this.topic[i] || e.key.partition !== 0)
      return this.note('wrongRecord', `${where} on ${e.key.topic}|${e.key.partition}`)
    if (e.digest !== this.digests.toString('hex', i * 32, i * 32 + 32))
      return this.note('wrongRecord', `${where} with another payload`)
    const offset = Number(e.offset)
    if (Number.isNaN(this.enteredAt[i])) this.enteredAt[i] = offset
    else if (this.enteredAt[i] !== offset)
      return this.note('wrongRecord', `${where} at ${offset}, elsewhere at ${this.enteredAt[i]}`)
    const slot = this.entered[group.index]
    const before = slot[i]
    if (e.owned !== 'owned') {
      if (before === 0) slot[i] = OUTSIDE
      if (e.owned === 'share') this.shareRepeats += before === 0 ? 0 : 1
      else this.note(e.owned, `${where} by ${e.run}`)
      return
    }
    const own = `${group.index}|${e.serial}`
    if (before === e.serial || this.shadowed.get(e.serial)?.has(i) || batch?.has(own))
      this.note('sameOwner', `${where} by ${e.run}`)
    else if (before !== 0) this.repeatsAfterChange++
    if (before > OUTSIDE && before !== e.serial) this.shadow(before, i)
    slot[i] = e.serial
    batch?.add(own)
  }

  /**
   * A process start or exit. The exits the outer observer witnessed (source `outer`) are listed:
   * it witnesses only the supervisor's.
   * @param {object} r a `process` record @returns {void}
   */
  process(r) {
    if (r.event === 'exit' && r.source === 'outer') capped(this.outerExits, r.process)
    const p = this.procs.get(r.process)
    if (!p) return
    if (r.event === 'start') p.started = true
    else if (p.exit) p.repeats++
    else p.exit = { code: r.code, signal: r.signal }
  }

  /** @param {object} r a `sample` record @returns {void} */
  sample(r) {
    const p = this.procs.get(r.process)
    if (!p) return
    if (r.role === 'baseline' || r.role === 'final') {
      if (p[r.role]) p.repeats++
      const counts = new Map(r.activeResources.map((x) => [x.type, x.count]))
      p[r.role] = { counts, admittedAt: r.admittedAt, completedAt: r.completedAt }
      return
    }
    p.others.first = Math.min(p.others.first, r.admittedAt)
    p.others.last = Math.max(p.others.last, r.completedAt)
    if (r.role === 'periodic') {
      // a slot outside the grid reads undefined, not NaN, so it counts as taken
      if (!Number.isNaN(p.periodic[r.slot])) p.repeats++
      else p.periodic[r.slot] = r.admittedAt
    } else if (r.role === 'quiet') {
      const h = /^h(\d\d)$/.exec(r.boundary)?.[1]
      if (!(Number(h) < this.plan.hours && r.reading < this.plan.readings)) {
        p.repeats++
        return
      }
      const b = p.quiet.get(r.boundary) ?? new Map()
      p.quiet.set(r.boundary, b)
      if (b.has(r.reading)) p.repeats++
      b.set(r.reading, {
        heapUsed: r.heapUsed,
        admittedAt: r.admittedAt,
        completedAt: r.completedAt,
      })
      this.volume.quiet(r.process, r.boundary, r.reading)
    }
  }
}

/**
 * Reads a file line by line without holding it, hashing the bytes as they pass.
 * @param {string} file @param {(line: string, n: number) => void} onLine
 * @returns {Promise<{ bytes: number, sha256: string, lines: number, unterminated: boolean }>}
 * @throws {Error} when the file cannot be read or holds a line longer than `MAX_LINE`
 */
async function eachLine(file, onLine) {
  const hash = crypto.createHash('sha256')
  let [tail, lines, bytes] = ['', 0, 0]
  for await (const chunk of fs.createReadStream(file, {
    encoding: 'utf8',
    highWaterMark: 1 << 20,
  })) {
    hash.update(chunk)
    bytes += Buffer.byteLength(chunk)
    const parts = (tail + chunk).split('\n')
    tail = parts.pop()
    for (const line of [tail, ...parts])
      if (line.length > MAX_LINE) throw new Error(`a line is longer than ${MAX_LINE} characters`)
    for (const line of parts) onLine(line, ++lines)
  }
  return { bytes, sha256: hash.digest('hex'), lines, unterminated: tail !== '' }
}

/** @param {Map<string, object>} manifest @param {string} file @param {{ bytes: number, sha256: string }} got @param {string[]} problems @returns {void} */
function checkBound(manifest, file, got, problems) {
  const entry = manifest.get(file)
  if (!entry) problems.push(`${file}: the header manifest does not bind it`)
  else if (entry.bytes !== got.bytes || entry.sha256 !== got.sha256)
    problems.push(`${file}: differs from the header manifest`)
}

/**
 * Reads a file whole, but only when it is at most `cap` bytes.
 * @param {string} file @param {number} cap @returns {Buffer}
 * @throws {Error} `larger than <cap> bytes`, or the file system's error
 */
function readCapped(file, cap) {
  if (fs.statSync(file).size > cap) throw new Error(`larger than ${cap} bytes`)
  return fs.readFileSync(file)
}

/**
 * Reads one small ground-truth file whole (at most `MAX_SMALL_FILE` bytes) and checks it against
 * the header manifest.
 * @param {object} ctx `{ dir, manifest }` @param {string} name file below `apache/`
 * @param {string[]} problems receives every problem @param {string} [missing] the text for a missing file
 * @returns {string|null} the text, or null when it is missing or too large
 */
function readBound({ dir, manifest }, name, problems, missing = 'file is missing') {
  const file = path.join(dir, 'apache', name)
  let text
  try {
    text = readCapped(file, MAX_SMALL_FILE).toString('utf8')
  } catch (e) {
    problems.push(`apache/${name}: ${/^larger/.test(e.message) ? e.message : missing}`)
    return null
  }
  const got = { bytes: Buffer.byteLength(text), sha256: sha(text) }
  checkBound(manifest, `apache/${name}`, got, problems)
  return text
}

/**
 * Reads a step's end marker (`exit=<status> lines=<n>`), which must report a zero exit status.
 * @param {object} ctx @param {string} name the step's main file @param {string[]} problems
 * @returns {number|null} the line count the step reports, or null
 */
function readEnd(ctx, name, problems) {
  const cut = 'no end marker: the step was cut off or never ran'
  const text = readBound(ctx, `${name}.end`, problems, cut)
  const m = text === null ? null : /^exit=(-?\d+) lines=(\d+)\n$/.exec(text)
  if (text !== null && !m) problems.push(`apache/${name}.end: unparseable end marker`)
  if (m && m[1] !== '0') problems.push(`apache/${name}: the tool exit status was ${m[1]}`)
  return m ? Number(m[2]) : null
}

/**
 * Streams a topic dump and compares every record with what the journal says was offered and, when
 * a group entered it, with the offset the entries name.
 * @param {object} ctx `{ dir, manifest, journal, config, matrix, dumped, claims }`, `claims` from
 *   `abortedClaims`
 * @param {string} role `main` or `transactions`
 * @returns {Promise<object>} problems (the file cannot be trusted), counts, findings, and the
 *   dumped offsets an acknowledged aborted member claims (`claimedDumped`, capped)
 */
async function readDump(ctx, role) {
  const { dir, journal, config, matrix, dumped } = ctx
  const name = `${role}.dump`
  const out = {
    problems: [],
    count: 0,
    maxOffset: -1,
    lastTx: null,
    claimedDumped: [],
    findings: {},
  }
  /** Counts one finding of a kind on this dump, as `Journal#note` does. */
  const note = Journal.prototype.note.bind(out)
  const end = readEnd(ctx, name, out.problems)
  const stderr = readBound(ctx, `${name}.stderr`, out.problems)
  const topic = ROLES.indexOf(role)
  const width = matrix.traffic.valueBytes.value
  const read = await eachLine(path.join(dir, 'apache', name), (line, n) => {
    const m = /^Partition:0\tOffset:(\d{1,15})\t([^\t]*)\t([^\t]*)$/.exec(line)
    if (!m) return capped(out.problems, `apache/${name}: unparseable line ${n}`)
    const [offset, id, value] = [Number(m[1]), m[2], m[3]]
    if (offset <= out.maxOffset)
      capped(out.problems, `apache/${name}: offsets are not increasing at line ${n}`)
    out.count++
    out.maxOffset = Math.max(out.maxOffset, offset)
    if (ctx.claims[topic].at.has(offset)) capped(out.claimedDumped, offset)
    const i = journal.ids.get(id)
    out.lastTx = (i !== undefined && journal.txOf[i]) || null
    if (i === undefined || journal.topic[i] !== topic)
      return note('foreign', `${id} at offset ${offset}`)
    if (dumped[i]) return note('duplicate', id)
    dumped[i] = 1
    const t = journal.txOf[i]
    if (t?.outcome === 'aborted') note('abortedPresent', id)
    if (
      journal.ack[i] === ACK.acknowledged &&
      journal.offset[i] !== offset &&
      !Number.isNaN(journal.offset[i])
    )
      note('wrongOffset', `${id} acknowledged at ${journal.offset[i]}, found at ${offset}`)
    if (value !== `${config.runId}|${id}|${t?.id ?? ''}|`.padEnd(width, '.')) note('differs', id)
    if (!Number.isNaN(journal.enteredAt[i]) && journal.enteredAt[i] !== offset)
      journal.note(
        'wrongRecord',
        `${id} entered at ${journal.enteredAt[i]}, in the log at ${offset}`
      )
  }).catch((e) => ({ error: e.message }))
  if (read.error) {
    out.problems.push(`apache/${name}: ${read.error}`)
    return out
  }
  checkBound(ctx.manifest, `apache/${name}`, read, out.problems)
  if (read.unterminated) out.problems.push(`apache/${name}: the last line has no newline`)
  if (end !== null && end !== read.lines)
    out.problems.push(
      `apache/${name}: has ${read.lines} lines but its end marker counted ${end} lines`
    )
  const counted = [...(stderr ?? '').matchAll(/^Processed a total of (\d+) messages$/gm)]
  if (stderr !== null && (counted.length !== 1 || Number(counted[0][1]) !== read.lines))
    out.problems.push(
      `apache/${name}.stderr: Processed a total of line does not report ${read.lines}`
    )
  return out
}

/**
 * Parses one group's describe output as Kafka prints it: a nine-column header, then one row per
 * partition (LAG = LOG-END-OFFSET − CURRENT-OFFSET, or `-` when either is `-`), and for a member
 * without an assignment one row whose topic, partition, offsets and lag are all `-` (skipped).
 * @param {object} ctx `{ dir, manifest }` @param {string} group
 * @returns {{ problems: string[], rows: { topic: string, partition: number, current: ?number, logEnd: ?number }[] }}
 */
function readDescribe(ctx, group) {
  const name = `groups/${group}.describe`
  const out = { problems: [], rows: [] }
  if (!/^[A-Za-z0-9._-]+$/.test(group)) {
    out.problems.push(`${name}: unsafe group id`)
    return out
  }
  const end = readEnd(ctx, name, out.problems)
  const text = readBound(ctx, name, out.problems)
  if (text === null) return out
  const lines = text.split('\n')
  if (end !== null && end !== lines.length - (text.endsWith('\n') ? 1 : 0))
    out.problems.push(`apache/${name}: has other than the ${end} lines its end marker counted`)
  const body = lines.filter((l) => l.trim() !== '')
  const header =
    /^GROUP\s+TOPIC\s+PARTITION\s+CURRENT-OFFSET\s+LOG-END-OFFSET\s+LAG\s+CONSUMER-ID\s+HOST\s+CLIENT-ID$/
  if (!header.test(body[0]?.trim() ?? '')) {
    out.problems.push(`apache/${name}: no describe header row`)
    return out
  }
  /** @param {string} v a column @returns {number|null} its number, null for `-` */
  const num = (v) => (v === '-' ? null : Number(v))
  for (const line of body.slice(1)) {
    const c = line.trim().split(/\s+/)
    /** @param {string} why records one malformed row @returns {void} */
    const bad = (why) => capped(out.problems, `apache/${name}: ${why} "${line.slice(0, 60)}"`)
    if (c.length < 9 || c[0] !== group) bad('unparseable line')
    else if (c.slice(1, 6).every((v) => v === '-')) continue
    else if (!/^\d{1,9}$/.test(c[2]) || !c.slice(3, 5).every((v) => /^(\d{1,15}|-)$/.test(v)))
      bad('unparseable line')
    else {
      const row = { topic: c[1], partition: Number(c[2]), current: num(c[3]), logEnd: num(c[4]) }
      const lag =
        row.current === null || row.logEnd === null ? '-' : String(row.logEnd - row.current)
      if (c[5] !== lag) bad(`LAG is not ${lag}`)
      else if (out.rows.some((x) => x.topic === row.topic && x.partition === row.partition))
        bad('a second row for one partition')
      else out.rows.push(row)
    }
  }
  return out
}

/**
 * Per standing topic, the offsets the acknowledged members of aborted transactions claim: the
 * broker placed each at its acknowledged offset, invisible to a read-committed reader. Two members
 * acknowledged at one offset cannot both be there.
 * @param {Journal} journal
 * @returns {{ at: Map<number, number>, twice: number[] }[]} per topic (`ROLES` order), offset to
 *   the member's index and every offset a second member claimed
 */
function abortedClaims(journal) {
  const claims = ROLES.map(() => ({ at: new Map(), twice: [] }))
  for (const t of journal.txs.values()) {
    if (t.outcome !== 'aborted') continue
    for (const i of t.members) {
      const [o, { at, twice }] = [journal.offset[i], claims[journal.topic[i]]]
      if (journal.ack[i] !== ACK.acknowledged || Number.isNaN(o)) continue
      if (at.has(o)) twice.push(o)
      else at.set(o, i)
    }
  }
  return claims
}

/**
 * Whether the journal explains every offset after the transactions dump's last record, up to the
 * log end, by exactly one fact the log must hold there: an acknowledged aborted member at its own
 * offset, and one control marker for each transaction whose marker must follow the last dumped
 * record (the last dumped record's own transaction, and each transaction with a member placed
 * there), on a free offset after that transaction's last record. Each marker is matched to its own
 * offset; the facts must fill the tail exactly. A retried marker, an aborted member whose offset is
 * unknown, or a visible record the dump was cut off before is no such fact, so the dump stays
 * unproved. The driver ends the log in a visible closing record, which leaves no tail.
 * @param {Journal} journal @param {object} dump `readDump`'s result @param {number} end the log end
 * @param {Map<number, number>} claims the transactions topic's `abortedClaims` offsets
 * @returns {string|false} why the tail is not explained, or false
 */
function unexplainedTail(journal, dump, end, claims) {
  const after = new Map()
  if (/^(committed|aborted)$/.test(dump.lastTx?.outcome)) after.set(dump.lastTx, dump.maxOffset)
  let members = 0
  for (const [o, i] of claims) {
    if (!(o > dump.maxOffset && o < end)) continue
    members++
    after.set(journal.txOf[i], Math.max(after.get(journal.txOf[i]) ?? -1, o))
  }
  const count = end - 1 - dump.maxOffset
  if (count !== members + after.size)
    return `${count} offsets follow the last dumped record but the journal places ${members + after.size} invisible records there`
  const free = []
  for (let o = dump.maxOffset + 1; o < end; o++) if (!claims.has(o)) free.push(o)
  const last = [...after.values()].sort((a, b) => a - b)
  return (
    last.some((o, k) => free[k] <= o) &&
    'a control marker the journal places after the last dumped record has no free offset after its transaction’s last record'
  )
}

/**
 * Whether a dump holds every visible record of its partition below the log end Apache's describe
 * reports, and why not. Every offset below the end is one fact: a dumped record, an acknowledged
 * aborted member at its offset (no two on one offset, none on a dumped offset or at or beyond the
 * end), or a control marker. The main partition holds only visible records, so its dump must hold
 * exactly the end's count. On the transactions partition there is at least one marker per decided
 * transaction with an acknowledged member. The console consumer reads in offset order and can only
 * be cut off, so the dump is complete up to its last record, which must not precede an
 * acknowledged visible record; the offsets after it must be explained one to one
 * (`unexplainedTail`).
 * @param {Journal} journal @param {object} dump `readDump`'s result @param {number} end
 * @param {number} n 0 for main, 1 for transactions @param {number} lastVisible the highest
 *   acknowledged offset of a visible transactions record
 * @param {{ at: Map<number, number>, twice: number[] }} claims the topic's `abortedClaims`
 * @returns {string|false} the reason it is not proved complete, or false
 */
function incomplete(journal, dump, end, n, lastVisible, claims) {
  if (dump.maxOffset >= end) return `offset ${dump.maxOffset} lies at or beyond the log end`
  if (claims.twice.length > 0)
    return `two acknowledged aborted records claim offset ${claims.twice[0]}`
  if (dump.claimedDumped.length > 0)
    return `an acknowledged aborted record claims offset ${dump.claimedDumped[0]}, where the dump holds a visible record`
  const beyond = [...claims.at.keys()].find((o) => o >= end)
  if (beyond !== undefined)
    return `an acknowledged aborted record claims offset ${beyond}, at or beyond the log end`
  if (n === 0) return dump.count !== end && `${dump.count} records dumped`
  if (dump.maxOffset < lastVisible) return `a visible record was acknowledged at ${lastVisible}`
  let markers = 0
  for (const t of journal.txs.values())
    if (/^(committed|aborted)$/.test(t.outcome))
      markers += t.members.some((i) => journal.ack[i] === ACK.acknowledged) ? 1 : 0
  const least = claims.at.size + markers
  if (end - dump.count < least)
    return `${dump.count} records dumped but at least ${least} offsets are invisible`
  return unexplainedTail(journal, dump, end, claims.at)
}

/**
 * K1: every acknowledged id, and every non-rejected member of a committed transaction, is in the
 * read-committed dump once at its acknowledged offset (anywhere when the offset is unknown),
 * aborted members never, and each dump is proved complete up to Apache's log end (`incomplete`).
 * Unknown results, contradictions and unproved completeness are INCONCLUSIVE, never PASS.
 * @param {Row} k1 @param {object} ctx `{ journal, dumps, ends, dumped, claims }`
 * @returns {boolean} whether the dumps are usable and proved complete
 */
function judgeLog(k1, { journal, dumps, ends, dumped, claims }) {
  const problems = dumps.flatMap((d) => d.problems)
  problems.forEach((p) => k1.gap(p))
  if (problems.length > 0) return false
  for (const [kind, text] of [
    ['foreign', 'dump records the journal never offered'],
    ['duplicate', 'ids present more than once in the dump'],
    ['abortedPresent', 'ids of aborted transactions present in the dump'],
    ['wrongOffset', 'ids found at an offset other than the acknowledged one'],
    ['differs', 'dump records whose bytes differ from what was offered'],
  ]) {
    const found = dumps.map((d) => d.findings[kind]).filter(Boolean)
    const total = found.reduce((n, f) => n + f.count, 0)
    if (total > 0) k1.fail(`${total} ${text}${first(found[0])}`)
  }
  const contradiction = journal.findings.contradiction
  if (contradiction)
    k1.gap(
      `${contradiction.count} ids or transactions have contradictory terminal records, so the journal cannot say which is true${first(contradiction)}`
    )
  const absent = { hard: [], soft: [] }
  const uncertain = []
  let lastVisible = -1
  for (let i = 0; i < journal.names.length; i++) {
    const [t, ack, at] = [journal.txOf[i], journal.ack[i], journal.offset[i]]
    const visible = t ? t.outcome === 'committed' && ack !== ACK.rejected : ack === ACK.acknowledged
    if (journal.topic[i] === 1 && visible && at > lastVisible) lastVisible = at
    if (dumped[i] || t?.outcome === 'aborted' || ack === ACK.rejected) continue
    if (t ? t.outcome === 'committed' : ack === ACK.acknowledged) {
      const [d, end] = [dumps[journal.topic[i]], ends[journal.topic[i]]]
      absent[at < d.maxOffset || (end !== null && at >= end) ? 'hard' : 'soft'].push(
        journal.names[i]
      )
    } else if (!t) uncertain.push(journal.names[i])
  }
  const complete = dumps.every((d, n) => {
    if (ends[n] === null) {
      k1.gap(`no describe row gives the ${ROLES[n]} log end`)
      return false
    }
    const why = incomplete(journal, d, ends[n], n, lastVisible, claims[n])
    if (why)
      k1.gap(
        `the ${ROLES[n]} dump stops at offset ${d.maxOffset} and the log ends at ${ends[n]}: ${why}, so it is not proved complete`
      )
    return !why
  })
  /** @param {string[]} ids @returns {string} the count phrase of absent ids */
  const list = (ids) => `${ids.length} acknowledged or committed ids absent from the dump`
  /** @param {string[]} ids @returns {string} the first few ids */
  const some = (ids) => ` (first ${ids.slice(0, EXAMPLES).join(', ')})`
  if (absent.hard.length > 0) k1.fail(`${list(absent.hard)} inside the log${some(absent.hard)}`)
  const text = `${list(absent.soft)}${some(absent.soft)}`
  if (absent.soft.length > 0 && complete) k1.fail(text)
  else if (absent.soft.length > 0) k1.gap(text)
  if (uncertain.length > 0)
    k1.gap(`${uncertain.length} unknown-result sends absent from the log${some(uncertain)}`)
  const open = [...journal.txs.values()].filter(
    (t) => t.members.length > 0 && !/^(committed|aborted)$/.test(t.outcome)
  )
  if (open.length > 0)
    k1.gap(
      `${open.length} transactions have an unknown, missing or contradicted outcome (first ${open[0].id})`
    )
  Object.assign(k1.numbers, {
    offeredIds: journal.names.length,
    dumpedMain: dumps[0].count,
    dumpedTransactions: dumps[1].count,
    logEndMain: ends[0],
    logEndTransactions: ends[1],
    unknownSendsAbsent: uncertain.length,
  })
  return complete
}

/**
 * K2: every handler entry names an offered id and matches its record exactly (topic, partition, full
 * payload digest, one offset that is the log's). When the dump is proved complete, every visible
 * record entered a handler in every recipient group of its topic, and no judged group entered a
 * record a read-committed reader cannot see or a record of a topic the group does not read.
 * @param {Row} k2 @param {Journal} journal @param {Uint8Array} dumped @param {boolean} complete
 * @returns {void}
 */
function judgeDelivery(k2, journal, dumped, complete) {
  const wrong = journal.findings.wrongRecord
  if (wrong) k2.fail(`${wrong.count} handler entries do not match their record${first(wrong)}`)
  const phantom = journal.findings.neverOffered
  if (phantom) k2.fail(`${phantom.count} handler entries name an id never offered${first(phantom)}`)
  if (!complete) return
  const groups = [...journal.groupIndex.keys()]
  const reads = journal.recipients.map((rs) => new Set(rs.map((r) => r.index)))
  const [missing, foreign] = [new Map(), new Map()]
  const invisible = { count: 0, examples: [] }
  /** @param {Map} map @param {number} g @param {number} i counts record i for group g */
  const count = (map, g, i) => {
    const m = map.get(groups[g]) ?? { count: 0, first: journal.names[i] }
    map.set(groups[g], { ...m, count: m.count + 1 })
  }
  let visible = 0
  for (let i = 0; i < journal.names.length; i++) {
    const recipient = reads[journal.topic[i]]
    if (dumped[i]) visible++
    for (let g = 0; g < groups.length; g++) {
      const entered = journal.entered[g][i]
      if (!dumped[i] && entered && invisible.count++ < EXAMPLES)
        invisible.examples.push(`${journal.names[i]} in ${groups[g]}`)
      else if (dumped[i] && !recipient.has(g) && entered) count(foreign, g, i)
      else if (dumped[i] && recipient.has(g) && !entered) count(missing, g, i)
    }
  }
  for (const [group, m] of missing)
    k2.fail(`${group} never entered a handler for ${m.count} visible records (first ${m.first})`)
  for (const [group, m] of foreign)
    k2.fail(`${group} entered ${m.count} records of a topic it does not read (first ${m.first})`)
  if (invisible.count > 0)
    k2.fail(
      `${invisible.count} records not visible to a read-committed reader entered a handler${first(invisible)}`
    )
  Object.assign(k2.numbers, { visibleRecords: visible, groupsJudged: groups.length })
}

/**
 * Fails a row once for the groups whose count is below the floor, counting them and naming the first.
 * @param {Row} row @param {{ group: string }[]} groups @param {number[]} counts one per group
 * @param {?number} floor null when the mode does not judge it @param {string} what the counted ids
 * @returns {void}
 */
function shortGroups(row, groups, counts, floor, what) {
  const first = counts.findIndex((c) => c < floor)
  if (first < 0) return
  const short = counts.filter((c) => c < floor).length
  row.fail(
    `${short} of ${groups.length} groups entered fewer than ${floor} ${what} for this run length (first ${groups[first].group} with ${counts[first]})`
  )
}

/**
 * The record-count floors, each scaled to the run's measured length (`scaledFloors`), with the
 * counts behind them printed on K7.
 *
 * K7 fails a run with fewer confirmed committed or aborted transactions than their floors, a
 * producing kind with fewer visible records than its floor, a group that entered fewer visible
 * main ids (every group of the main topic, the share group by its handler entries: the share
 * broker's acceptance of each record is the share lock lifecycle row, not judged here) or fewer
 * visible transaction ids than its floor. The last three need the visible log, so they are judged
 * only when it is complete (K1 then names what is missing). K5 cannot pass when a
 * measured process entered fewer distinct main offsets than the volume floor between its first and
 * its last quiet triplet: too little traffic cannot show that heap stays bounded. A floor of zero
 * asks for nothing and is not judged.
 * @param {{ K5: Row, K7: Row }} rows
 * @param {{ journal: Journal, matrix: object, header: object, mode: string, dumped: Uint8Array,
 *   complete: boolean }} ctx `dumped` marks the ids a read-committed reader sees
 * @returns {void}
 */
function judgeFloors({ K5, K7 }, { journal, matrix, header, mode, dumped, complete }) {
  const runMs = header.window.runEndAt - header.window.runStartAt
  const floors = scaledFloors(matrix, mode, runMs)
  const numbers = { runMs, floors }
  K7.numbers.floors = numbers
  const outcomes = { committed: 0, aborted: 0 }
  for (const t of journal.txs.values())
    if (Object.hasOwn(outcomes, t.outcome)) outcomes[t.outcome]++
  numbers.confirmedCommits = outcomes.committed
  numbers.confirmedAborts = outcomes.aborted
  if (outcomes.committed < floors.confirmedCommits)
    K7.fail(
      `${outcomes.committed} confirmed committed transactions, below the floor of ${floors.confirmedCommits} for this run length`
    )
  if (outcomes.aborted < floors.confirmedAborts)
    K7.fail(
      `${outcomes.aborted} confirmed aborted transactions, below the floor of ${floors.confirmedAborts} for this run length`
    )
  if (!complete) numbers.skipped = 'the visible log is not complete (see K1)'
  else {
    const [main, txn] = [ROLES.indexOf('main'), ROLES.indexOf('transactions')]
    const kinds = journal.producerKinds
    const mainGroups = journal.recipients[main]
    const txnGroups = journal.recipients[txn].filter((r) => !r.share)
    const [byKind, byMain, byTxn] = [kinds, mainGroups, txnGroups].map((l) => l.map(() => 0))
    for (let i = 0; i < journal.names.length; i++) {
      if (!dumped[i]) continue
      if (journal.producer[i] > 0) byKind[journal.producer[i] - 1]++
      const [groups, counts] = journal.topic[i] === main ? [mainGroups, byMain] : [txnGroups, byTxn]
      groups.forEach((g, n) => {
        if (journal.entered[g.index][i]) counts[n]++
      })
    }
    numbers.visiblePerProducerKind = Object.fromEntries(kinds.map((k, n) => [k, byKind[n]]))
    numbers.mainPerGroup = Object.fromEntries(mainGroups.map((g, n) => [g.group, byMain[n]]))
    numbers.transactionsPerGroup = Object.fromEntries(txnGroups.map((g, n) => [g.group, byTxn[n]]))
    kinds.forEach((kind, n) => {
      if (byKind[n] < floors.visiblePerProducerKind)
        K7.fail(
          `${kind} has ${byKind[n]} visible records, below its floor of ${floors.visiblePerProducerKind} for this run length`
        )
    })
    shortGroups(K7, mainGroups, byMain, floors.mainPerGroup, 'visible main ids')
    shortGroups(K7, txnGroups, byTxn, floors.transactionsPerGroup, 'visible transaction ids')
  }
  if (!(floors.distinctOffsets > 0)) return
  const counts = journal.volume.counts()
  numbers.distinctOffsets = Object.fromEntries(counts)
  for (const [slot, count] of counts) {
    if (count === null)
      K5.gap(`${slot} has no interval between its first and last quiet triplet to count offsets in`)
    else if (count < floors.distinctOffsets)
      K5.gap(
        `${slot} entered ${count} distinct main offsets between its first and last quiet triplet, below its floor of ${floors.distinctOffsets} for this run length`
      )
  }
}

/**
 * K3: a repeat within one ownership interval of one client run, an entry outside every ownership
 * interval of its run, and an entry or boundary attributed to another client, run or process fail;
 * every other repeat is counted and printed, not judged.
 * @param {Row} row @param {Journal} journal @returns {void}
 */
function judgeDuplicates(row, journal) {
  const { sameOwner, unowned, misattributed } = journal.findings
  if (sameOwner)
    row.fail(
      `${sameOwner.count} same-owner repeats within one ownership interval${first(sameOwner)}`
    )
  if (unowned)
    row.fail(`${unowned.count} entries outside an ownership interval of their run${first(unowned)}`)
  if (misattributed)
    row.fail(
      `${misattributed.count} entries or boundaries attributed to another client, run or process${first(misattributed)}`
    )
  const { repeatsAfterChange, shareRepeats, redundantAcquires } = journal
  Object.assign(row.numbers, {
    sameOwnerRepeats: sameOwner?.count ?? 0,
    repeatsAfterChange,
    shareRepeats,
    redundantAcquires,
  })
}

/**
 * K4: the final committed offset of every committing group equals the log end, both read from the
 * describe output of Apache's own tool, never from the client.
 * @param {Row} row @param {object} ctx `{ journal, describes, config }`
 * @returns {(number|null)[]} the log end the describes agree on, per topic
 */
function judgeCommits(row, { journal, describes, config }) {
  const ends = [new Set(), new Set()]
  const groups = new Set()
  ROLES.forEach((role, n) => {
    for (const { group } of journal.recipients[n].filter((r) => !r.share)) {
      groups.add(group)
      const d = describes.get(group)
      if (d.problems.length > 0) continue
      const r = d.rows.find((x) => x.topic === config.topics[role] && x.partition === 0)
      if (!r) row.fail(`${group} has no row for ${role}: it committed nothing`)
      else if (r.current === null) row.fail(`${group} never committed on ${role}`)
      else if (r.logEnd === null) row.gap(`${group} has no log end for ${role}`)
      else {
        ends[n].add(r.logEnd)
        if (r.current !== r.logEnd)
          row.fail(`${group} committed ${r.current} on ${role} but the log ends at ${r.logEnd}`)
      }
    }
  })
  for (const group of groups) describes.get(group).problems.forEach((p) => row.gap(p))
  const agreed = ends.map((set, n) => {
    if (set.size > 1)
      row.gap(`the describes disagree about the ${ROLES[n]} log end: ${[...set].join(', ')}`)
    return set.size === 1 ? [...set][0] : null
  })
  Object.assign(row.numbers, {
    groupsJudged: groups.size,
    logEndMain: agreed[0],
    logEndTransactions: agreed[1],
  })
  return agreed
}

/** @param {number[]} values @returns {number} the middle value; the upper middle of an even count */
const upperMedian = (values) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]

/** @param {number} n boundaries @returns {number} how many boundaries each endpoint median takes */
const edgeOf = (n) => Math.max(1, Math.min(3, Math.floor(n / 2)))

/**
 * The hours between the endpoint medians of the 24-boundary run the heap-endpoint bound was set
 * for (h01 to h22).
 */
const ENDPOINT_REFERENCE_SPAN = 21

/**
 * The acceptance endpoint ceiling: the matrix bound scaled to the hours between this run's
 * endpoint medians, so a shorter run rejects the same steady growth per hour (12 boundaries:
 * floor(2,097,152 x 9 / 21) = 898,779 bytes). Never above the bound. Smoke and rehearsal keep
 * the bound as absolute bytes.
 * @param {number} bound the matrix endpoint bound @param {object} plan @param {string} mode
 * @returns {number}
 */
function endpointCeiling(bound, plan, mode) {
  if (mode !== 'acceptance') return bound
  const span = plan.hours - edgeOf(plan.hours)
  return Math.min(bound, Math.floor((bound * span) / ENDPOINT_REFERENCE_SPAN))
}

/**
 * The heap screen over one value per boundary, in boundary order: the endpoint compares the
 * medians of the last and first three boundaries (one each below six) and the slope is the
 * least-squares fit of the bytes over the minutes (NaN without time spread).
 * @param {{ bytes: number, minutes: number }[]} points one per boundary
 * @returns {{ endpoint: number, slope: number }}
 */
function heapScreen(points) {
  const Y = points.map((p) => p.bytes)
  const X = points.map((p) => p.minutes)
  const n = Y.length
  const edge = edgeOf(n)
  const endpoint = upperMedian(Y.slice(n - edge)) - upperMedian(Y.slice(0, edge))
  const mean = (v) => v.reduce((s, x) => s + x, 0) / v.length
  const [mx, my] = [mean(X), mean(Y)]
  const den = X.reduce((s, x) => s + (x - mx) ** 2, 0)
  const slope =
    Math.max(...X) > Math.min(...X)
      ? X.reduce((s, x, i) => s + (x - mx) * (Y[i] - my), 0) / den
      : NaN
  return { endpoint, slope }
}

/** @param {{ endpoint: number, slope: number }} r @returns {object} the screen as printed */
const screenNumbers = (r) => ({ endpoint: r.endpoint, slopePerMinute: Math.round(r.slope) })

/** @param {number} h @returns {string} the boundary label of hour `h` */
const boundaryOf = (h) => `h${String(h).padStart(2, '0')}`

/**
 * The whole-process `heapUsed` screen of one process on its quiet triplets, printed for the
 * reader and never a verdict: Y is the median of a boundary's readings, X their median completion
 * time. A boundary counts only when all its readings were admitted inside its hour's quiet window
 * and completed within that hour.
 * @param {object} ctx `{ journal, plan, header }` @param {string} slot
 * @returns {object} the screen, or `{ reason }` when fewer than two boundaries count
 */
function readingScreen({ journal, plan, header }, slot) {
  const points = []
  for (let h = 0; h < plan.hours; h++) {
    const readings = journal.procs.get(slot).quiet.get(boundaryOf(h))
    if (!readings || readings.size < plan.readings) continue
    const H = header.window.runStartAt + h * plan.hourMs
    const inside = [...readings].every(
      ([n, r]) =>
        r.admittedAt >= H + plan.quietAt[n] &&
        r.admittedAt <= H + plan.quietDeadline &&
        r.completedAt <= H + plan.hourMs
    )
    const values = [...readings.values()]
    if (inside)
      points.push({
        bytes: upperMedian(values.map((r) => r.heapUsed)),
        minutes: upperMedian(values.map((r) => r.completedAt)) / 60000,
      })
  }
  if (points.length < 2) return { reason: `${points.length} quiet boundaries inside their window` }
  return screenNumbers(heapScreen(points))
}

/**
 * Reads `heap/summary.json` (at most `MAX_JSON` bytes) and checks it against the header manifest.
 * When it is missing, the reason finalize recorded in `heapSummary.SUMMARY_ERROR_FILE`, if any, is
 * named with it.
 * @param {object} ctx `{ dir, manifest }` @param {string[]} problems receives every problem
 * @returns {Map<string, object>} its records by `<slot> <boundary>`, empty when it is unusable
 */
function readHeapSummary({ dir, manifest }, problems) {
  const records = new Map()
  let bytes
  try {
    bytes = readCapped(path.join(dir, heapSummary.SUMMARY_FILE), MAX_JSON)
  } catch (e) {
    let why = e.code === 'ENOENT' ? 'missing' : e.message
    try {
      const error = readCapped(path.join(dir, heapSummary.SUMMARY_ERROR_FILE), 1024)
      checkBound(
        manifest,
        heapSummary.SUMMARY_ERROR_FILE,
        { bytes: error.length, sha256: sha(error) },
        problems
      )
      why += `; finalize could not summarise the heap snapshots: ${error.toString('utf8').trim()}`
    } catch {}
    problems.push(`${heapSummary.SUMMARY_FILE}: ${why}`)
    return records
  }
  checkBound(
    manifest,
    heapSummary.SUMMARY_FILE,
    { bytes: bytes.length, sha256: sha(bytes) },
    problems
  )
  let summary = null
  try {
    summary = JSON.parse(bytes)
  } catch {}
  if (summary?.excludedType !== heapSummary.EXCLUDED_TYPE || !Array.isArray(summary.records))
    problems.push(
      `${heapSummary.SUMMARY_FILE}: not a summary that excludes only node type ${heapSummary.EXCLUDED_TYPE}`
    )
  else
    for (const r of summary.records) {
      const key = `${r?.slot} ${r?.boundary}`
      if (records.has(key)) problems.push(`${heapSummary.SUMMARY_FILE}: ${key} is summarised twice`)
      records.set(key, r)
    }
  return records
}

/**
 * Re-derives a snapshot's totals from the file itself, bound by the header manifest. The caller
 * has bound the record's file to its slot and boundary.
 * @param {object} ctx `{ dir, manifest }` @param {object} record its summary record
 * @returns {string|null} why the file does not confirm the record, or null when it does
 */
function snapshotProblem({ dir, manifest }, record) {
  const file = path.join(dir, record.file)
  const problems = []
  try {
    const bytes = readCapped(file, MAX_SNAPSHOT)
    checkBound(manifest, record.file, { bytes: bytes.length, sha256: sha(bytes) }, problems)
    if (sha(bytes) !== record.sha256 || bytes.length !== record.snapshotBytes)
      problems.push(`${record.file} is not the snapshot summarised`)
    const totals = heapSummary.totalsOf(readSnapshot(file))
    for (const key of ['nodes', 'totalBytes', 'judgedBytes', 'excludedBytes'])
      if (totals[key] !== record[key])
        problems.push(`${record.file} has ${key} ${totals[key]}, its summary ${record[key]}`)
  } catch (e) {
    problems.push(`${record.file} cannot be read: ${e.message}`)
  }
  return problems[0] ?? null
}

/**
 * The judged-heap series of one process: one summary record per hour whose snapshot was written
 * without error inside the hour's quiet window (from its last quiet reading's time to the hour's
 * end) and agrees with the supervisor's receipt: the receipt names the process's own file of that
 * boundary, and the record names that file with the size the worker recorded. Every such snapshot
 * file is re-read and must confirm its record, so no judged number rests on the summary alone; one
 * that does not leaves the process without numbers.
 * @param {object} ctx `{ dir, manifest, plan, header }` @param {string} slot
 * @param {Map<string, object>} records the summary records @param {Map<string, object>} receipts
 *   the supervisor's receipts by `<slot> <boundary>`
 * @returns {{ points: { bytes: number, minutes: number }[], gaps: string[] }}
 */
function snapshotSeries(ctx, slot, records, receipts) {
  const { plan, header } = ctx
  const points = []
  const usable = []
  const gaps = []
  for (let h = 0; h < plan.hours; h++) {
    const label = boundaryOf(h)
    const r = records.get(`${slot} ${label}`)
    const receipt = receipts.get(`${slot} ${label}`)
    const H = header.window.runStartAt + h * plan.hourMs
    let why = null
    if (!r) why = 'has no heap snapshot summary'
    else if (
      !receipt ||
      receipt.at !== r.at ||
      receipt.file !== heapSummary.snapshotFile(slot, label) ||
      r.file !== receipt.file ||
      (receipt.error !== null && receipt.error !== r.error) ||
      (r.error === null && r.snapshotBytes !== receipt.bytes)
    )
      why = 'has a heap snapshot summary that disagrees with the supervisor receipt'
    else if (r.error !== null) why = `has no usable heap snapshot: ${r.error}`
    else if (!Number.isSafeInteger(r.judgedBytes) || !Number.isFinite(r.at))
      why = 'has a heap snapshot summary without judged bytes or time'
    else if (r.at < H + plan.quietAt[plan.readings - 1] || r.at > H + plan.hourMs)
      why = `heap snapshot at ${r.at} lies outside the hour's quiet window`
    if (why) gaps.push(`${slot} ${label} ${why}`)
    else {
      usable.push(r)
      points.push({ bytes: r.judgedBytes, minutes: r.at / 60000 })
    }
  }
  if (points.length < Math.max(plan.hours, 2))
    gaps.push(
      `${slot} has ${points.length} of ${plan.hours} usable heap snapshots (at least 2 needed)`
    )
  if (points.length >= 2)
    for (const r of usable) {
      const why = snapshotProblem(ctx, r)
      if (why) {
        gaps.push(`${slot} ${r.boundary} snapshot does not confirm its summary: ${why}`)
        points.length = 0
      }
    }
  return { points, gaps }
}

/**
 * K5: the judged heap of each unseeded subject process, one heap snapshot per hourly quiet
 * boundary: every live byte but V8 code (`heapSummary.EXCLUDED_TYPE`), whoever owns it. The
 * endpoint and slope of `heapScreen` must stay within the matrix bounds, the endpoint as scaled by
 * `endpointCeiling`. A boundary without a
 * usable snapshot leaves the process INCONCLUSIVE, never PASS, and fewer than two usable
 * boundaries cannot be screened. The seed's snapshots, judged the same way, are the positive
 * control: unless its endpoint exceeds the seed's breach bound the row cannot PASS, and the seed
 * never fails it. The harness-only snapshot processes (reader, decoder) and every subject's
 * whole-process `heapUsed` screen are returned as information, never a verdict.
 * @param {Row} row @param {object} ctx `{ dir, manifest, journal, matrix, config, plan, header,
 *   supervisor, mode }`
 * @returns {{ heapUsed: object, comparison: object, control: object, controlBound: number }} the
 *   information lines
 */
function judgeHeap(row, ctx) {
  const { matrix, config, supervisor, plan, mode } = ctx
  const limits = {
    endpoint: endpointCeiling(matrix.bounds['heap-endpoint'].value, plan, mode),
    bound: matrix.bounds['heap-endpoint'].value,
    slope: matrix.bounds['heap-slope'].value,
  }
  const problems = []
  const records = readHeapSummary(ctx, problems)
  problems.forEach((p) => row.gap(p))
  const receipts = new Map(
    (Array.isArray(supervisor?.heapSnapshots) ? supervisor.heapSnapshots : []).map((r) => [
      `${r.slot} ${r.boundary}`,
      r,
    ])
  )
  const controlBound = matrix.controls['interning-seeded'].breachBytes.value
  const info = { heapUsed: {}, comparison: {}, control: {}, controlBound }
  const subjects = config.processes.filter((p) => p.role === 'subject').map((p) => p.slot)
  for (const slot of subjects) {
    info.heapUsed[slot] = readingScreen(ctx, slot)
    const { points, gaps } = snapshotSeries(ctx, slot, records, receipts)
    gaps.forEach((g) => row.gap(g))
    if (points.length < 2) continue
    const r = heapScreen(points)
    row.numbers[slot] = screenNumbers(r)
    // A series with a missing boundary spans unknown hours: only the unscaled bound holds for it.
    const endpoint = points.length === plan.hours ? limits.endpoint : limits.bound
    if (!(r.endpoint <= endpoint))
      row.fail(`${slot} judged heap endpoint ${r.endpoint} bytes exceeds ${endpoint}`)
    if (!(r.slope <= limits.slope))
      row.fail(`${slot} judged heap slope ${Math.round(r.slope)} B/min exceeds ${limits.slope}`)
  }
  const seeds = config.processes.filter((p) => p.role === 'seed').map((p) => p.slot)
  for (const slot of seeds) {
    const { points, gaps } = snapshotSeries(ctx, slot, records, receipts)
    const control = points.length >= 2 ? screenNumbers(heapScreen(points)) : { reason: gaps[0] }
    info.control[slot] = control
    if (!(control.endpoint > controlBound))
      row.gap(
        `seed ${slot} does not show its leak: ${control.reason ?? `judged heap endpoint ${control.endpoint} bytes is not above ${controlBound}`}`
      )
  }
  const others = (config.heapSnapshots ?? []).filter(
    (s) => !subjects.includes(s) && !seeds.includes(s)
  )
  for (const slot of others) {
    const { points, gaps } = snapshotSeries(ctx, slot, records, receipts)
    info.comparison[slot] =
      points.length >= 2 ? screenNumbers(heapScreen(points)) : { reason: gaps[0] }
  }
  return info
}

/**
 * Why the process that supervised the run is not attributable, from facts the header cannot assert
 * alone: the supervisor is the config's one collector process (the driver runs its schedule there
 * and emits every `shape` record from it), the header must name it, and the outer observer must
 * have witnessed its exit and no other.
 * @param {Journal} journal @param {object} header
 * @returns {string[]} the disagreements, empty when the supervisor is attributable
 */
function supervisorProblems(journal, header) {
  const sup = journal.supervisor
  if (sup === null) return ['the config does not name exactly one collector process']
  const problems = []
  const named = header.exit.supervisorProcess
  if (named !== sup)
    problems.push(
      `the header names ${named} as the supervisor, but the config's collector is ${sup}`
    )
  const outer = journal.outerExits
  if (outer.length !== 1 || outer[0] !== sup)
    problems.push(
      `the outer observer witnessed the exit of ${outer.join(', ') || 'no process'}, not of the config's collector ${sup}`
    )
  return problems
}

/**
 * K6: every process's final resource counts are at or below its baseline; a type the baseline never
 * had counts against zero, so an unknown type fails. The baseline must precede every other sample
 * of its process and the final follow every other sample and the end of traffic. The end of traffic
 * is the supervisor's latest `traffic` shape end, written after the final drain, and must lie
 * between the run's end and the supervisor's observed end; without an attributable supervisor
 * (`supervisorProblems`) there is none.
 * @param {Row} row @param {{ journal: Journal, config: object, header: object }} ctx @returns {void}
 */
function judgeResources(row, { journal, config, header }) {
  let above = 0
  const attributable = supervisorProblems(journal, header).length === 0
  const end = attributable ? journal.trafficEnd : null
  const { runEndAt, observedEndAt } = header.window
  if (!attributable)
    row.gap('the supervisor is not attributable (see K7), so no end of traffic is trusted')
  else if (end === null)
    row.gap('the journal records no end of traffic (the final drain) from the supervisor')
  else if (end < runEndAt || end > observedEndAt)
    row.gap(
      `the end of traffic at ${end} lies outside the run end ${runEndAt} to the observed end ${observedEndAt}`
    )
  for (const { slot } of config.processes) {
    const { baseline, final, others } = journal.procs.get(slot)
    if (!baseline || !final) {
      row.gap(`${slot} has no ${baseline ? 'final' : 'baseline'} sample`)
      continue
    }
    if (baseline.completedAt > others.first)
      row.gap(`${slot} baseline was completed after its first other sample`)
    if (final.admittedAt < Math.max(others.last, end ?? Infinity))
      row.gap(`${slot} final sample was not taken last and after the end of traffic`)
    for (const [type, count] of final.counts) {
      if (count <= (baseline.counts.get(type) ?? 0)) continue
      above++
      row.fail(
        `${slot} final ${type} ${count} exceeds its baseline ${baseline.counts.get(type) ?? 0}`
      )
    }
  }
  Object.assign(row.numbers, { trafficEnd: end, typesAboveBaseline: above })
}

/**
 * K7: parent-observed exits (code 0, no signal) and an attributable supervisor
 * (`supervisorProblems`), a run as long as its mode requires, a complete sample grid admitted
 * inside each slot's window, a clean supervisor receipt and a valid, digest-matching stream.
 * @param {Row} row @param {object} ctx `{ journal, config, header, supervisor, plan, problems, mode }` @returns {void}
 */
function judgeCompleteness(row, { journal, config, header, supervisor, plan, problems, mode }) {
  problems.slice(0, 10).forEach((p) => row.fail(`invalid evidence: ${p}`))
  if (problems.length > 10) row.fail(`${problems.length - 10} more invalid-evidence problems`)
  const w = header.window
  if (w.requestedMs !== plan.requestedMs)
    row.fail(`the run requested ${w.requestedMs} ms but ${mode} needs ${plan.requestedMs} ms`)
  if (w.runEndAt - w.runStartAt !== w.requestedMs)
    row.fail('the run window is not the requested time')
  if (header.exit.code !== 0 || header.exit.signal !== null)
    row.fail(`the supervisor exited with code ${header.exit.code} and signal ${header.exit.signal}`)
  supervisorProblems(journal, header).forEach((p) => row.fail(p))
  for (const { slot } of config.processes) {
    const p = journal.procs.get(slot)
    if (!p.started) row.fail(`${slot} has no start record`)
    if (!p.exit) row.fail(`${slot} has no parent-observed exit`)
    else if (p.exit.code !== 0 || p.exit.signal !== null)
      row.fail(`${slot} exited with code ${p.exit.code} and signal ${p.exit.signal}`)
    for (const role of ['baseline', 'final'])
      if (!p[role]) row.fail(`${slot} has no ${role} sample`)
    if (p.repeats > 0)
      row.fail(`${slot} has ${p.repeats} repeated or out-of-range samples or exits`)
    const missing = []
    for (let k = 0; k < plan.slots; k++) {
      const due = w.runStartAt + k * plan.periodMs
      if (Number.isNaN(p.periodic[k])) missing.push(k)
      else if (p.periodic[k] < due - plan.jitterMs)
        row.fail(`${slot} slot ${k} was admitted early at ${p.periodic[k]}`)
      else if (p.periodic[k] > due + plan.jitterMs)
        row.fail(`${slot} slot ${k} was admitted late at ${p.periodic[k]}`)
    }
    if (missing.length > 0)
      row.fail(`${slot} misses periodic slot ${missing[0]} (${missing.length} missing)`)
  }
  if (supervisor === null) row.gap('supervisor.json is missing or unreadable')
  else {
    const s = supervisor
    if (s.aborted) row.fail(`the supervisor aborted the run: ${s.aborted}`)
    if (s.incomplete) row.fail(`the supervisor reports an incomplete run: ${s.incomplete}`)
    if (s.problems?.length > 0)
      row.fail(`the driver reports ${s.problems.length} problems: ${s.problems[0]}`)
    if (s.forced?.length > 0) row.fail(`the supervisor forced ${s.forced.join(', ')} to end`)
    if (s.failures?.length > 0)
      row.fail(`the collector recorded ${s.failures.length} failures: ${s.failures[0]}`)
    if (s.steps?.error > 0 || s.steps?.aborted > 0)
      row.fail(`${s.steps.error} steps failed, ${s.steps.aborted} aborted`)
    for (const f of ['runId', 'mode', 'treeSha'])
      if (s[f] !== header[f]) row.fail(`supervisor.json ${f} differs from the header`)
    if (mode === 'acceptance' && s.diagnostic) row.fail('the run is marked diagnostic')
    row.numbers.lateSteps = s.steps?.late ?? null
  }
  const { incidents } = journal
  for (const kind of ['problem:', 'missing-source'])
    if (incidents.has(kind))
      row[kind === 'problem:' ? 'fail' : 'gap'](
        `${incidents.get(kind).count} ${kind} diagnostics (first: ${incidents.get(kind).first})`
      )
}

/**
 * What the journal shows but no row judges: broker outages (down and ready instants, configured
 * down time, container stop or start instant; two per scheduled outage, with a count of any more), membership wave transfers and returns with the
 * paused and held keys their `wave-key` records name, waves missing some of their `wave-key`
 * records (the stream validator fails those too), probe sends that settled after their step,
 * drain commits skipped as expected, and share acknowledgement outcomes with a reason (only when
 * the stream has `share-outcome` records).
 * @param {Journal} journal @returns {object}
 */
function informationOf(journal) {
  const count = (kind) => journal.incidents.get(kind)?.count ?? 0
  return {
    shareOutcomes: shareOutcomesOf(journal.info.shareOutcomes),
    outages: journal.info.outages,
    outagesNotShown: journal.info.outagesNotShown,
    waves: journal.info.waves,
    incompleteWaves: journal.info.incompleteWaves,
    lateProbeSends: count('late'),
    expectedSkips: count('expected skip:'),
  }
}

/**
 * The unresolved share acknowledgement outcomes: their count by reason and the distinct offsets
 * their ranges cover (null when more ranges arrived than were kept).
 * @param {{ reasons: Map<string, number>, ranges: object[], uncounted: number }|null} s the
 *   journal's tally, null when the stream has no `share-outcome` record
 * @returns {{ unresolved: number, byReason: [string, number][], distinctOffsets: ?number }|null}
 */
function shareOutcomesOf(s) {
  if (s === null) return null
  const byReason = [...s.reasons].sort(([a], [b]) => a.localeCompare(b))
  const unresolved = byReason.reduce((n, [, c]) => n + c, 0)
  const ranges = s.ranges.sort((a, b) => a.key.localeCompare(b.key) || a.from - b.from)
  let [distinct, key, reach] = [0, null, -1]
  for (const r of ranges) {
    if (r.key !== key) [key, reach] = [r.key, -1]
    distinct += Math.max(0, r.to - Math.max(r.from, reach + 1) + 1)
    reach = Math.max(reach, r.to)
  }
  return { unresolved, byReason, distinctOffsets: s.uncounted > 0 ? null : distinct }
}

/**
 * Judges K1 to K7 from the parsed artifact and the ground-truth files below `dir/apache`.
 * @param {object} input
 * @param {string} input.dir the artifact directory
 * @param {object} input.matrix @param {object} input.config @param {string} input.mode
 * @param {object} input.header parsed header @param {object|null} input.supervisor parsed receipt, or null
 * @param {Journal} input.journal the reduced stream
 * @param {string[]} input.problems validation problems of the matrix, config, header and stream
 * @returns {Promise<object>} the report: rows, NOT JUDGED items and the overall verdict
 */
async function judge({ dir, matrix, config, mode, header, supervisor, journal, problems = [] }) {
  journal.finish()
  const plan = planOf(matrix, mode)
  const rows = Object.fromEntries(Object.keys(ROW_NAMES).map((id) => [id, new Row(id)]))
  const manifest = new Map(header.files.map((f) => [f.file, f]))
  const ctx = { dir, manifest, journal, config, matrix, plan, header, supervisor, mode, problems }
  judgeCompleteness(rows.K7, ctx)
  const untrusted = problems.length > 0 ? 'the stream is not valid (see K7)' : journal.problems[0]
  const describes = new Map()
  for (const { group } of journal.recipients.flat().filter((r) => !r.share))
    describes.set(group, readDescribe(ctx, group))
  const ends = judgeCommits(rows.K4, { ...ctx, describes })
  if (untrusted) for (const id of ['K1', 'K2', 'K3', 'K5', 'K6']) rows[id].gap(untrusted)
  else {
    ctx.dumped = new Uint8Array(journal.capacity)
    ctx.claims = abortedClaims(journal)
    const dumps = [await readDump(ctx, 'main'), await readDump(ctx, 'transactions')]
    const complete = judgeLog(rows.K1, { ...ctx, dumps, ends })
    judgeDelivery(rows.K2, journal, ctx.dumped, complete)
    if (!complete) rows.K2.gap(`delivery cannot be judged: ${rows.K1.gaps[0]}`)
    judgeDuplicates(rows.K3, journal)
    const partial = journal.incidents.get('partial handler-enter')
    if (partial)
      for (const id of ['K2', 'K3'])
        rows[id].gap(
          `${partial.count} handler calls were journaled only in part (first: ${partial.first.slice(0, 120)})`
        )
    ctx.heap = judgeHeap(rows.K5, ctx)
    judgeFloors(rows, { journal, matrix, header, mode, dumped: ctx.dumped, complete })
    judgeResources(rows.K6, ctx)
  }
  const done = Object.values(rows).map((r) => r.done())
  /** @param {string} verdict @returns {boolean} whether any row has it */
  const has = (verdict) => done.some((r) => r.verdict === verdict)
  return {
    runId: header.runId,
    mode,
    treeSha: header.treeSha,
    rows: done,
    notJudged: NOT_JUDGED_ROWS,
    information: { ...informationOf(journal), heap: ctx.heap ?? null },
    aborted: supervisor?.aborted || null,
    overall: has('FAIL')
      ? 'REJECTED'
      : has('INCONCLUSIVE') || mode !== 'acceptance'
        ? 'NOT ACCEPTED'
        : 'ACCEPTED',
  }
}

/**
 * Reads one JSON side file of the artifact whole, at most `MAX_JSON` bytes.
 * @param {string} dir @param {string} file @param {string[]} problems receives a size or read
 *   problem; a missing file is left to the caller
 * @returns {{ bytes: Buffer, json: object|null }|null} its bytes and parsed value (null when not
 *   JSON), or null when it is missing or cannot be read
 */
function readSide(dir, file, problems) {
  let bytes
  try {
    bytes = readCapped(path.join(dir, file), MAX_JSON)
  } catch (e) {
    if (e.code !== 'ENOENT') problems.push(`${file}: ${e.message}`)
    return null
  }
  try {
    return { bytes, json: JSON.parse(bytes) }
  } catch {
    return { bytes, json: null }
  }
}

/**
 * Reads and validates an artifact directory, streams its journal once and judges it. An artifact
 * whose inputs cannot be read fails K7 and leaves every other row INCONCLUSIVE.
 * @param {string} dir the artifact directory
 * @param {{ matrixFile?: string }} [options] `matrixFile` is the reviewed matrix the artifact's
 *   archived copy must equal; the checkout's own matrix by default
 * @returns {Promise<object>} the report
 */
async function checkArtifact(dir, { matrixFile = REVIEWED_MATRIX } = {}) {
  const reviewed = fs.readFileSync(matrixFile)
  const matrix = JSON.parse(reviewed)
  const problems = [...schema.validateMatrix(matrix)]
  const side = Object.fromEntries(
    ['header.json', 'config.json', 'supervisor.json', 'outer-exit.json'].map((file) => [
      file,
      readSide(dir, file, problems),
    ])
  )
  const [header, config] = [side['header.json']?.json, side['config.json']?.json]
  let archived = null
  try {
    archived = readCapped(path.join(dir, ARCHIVED_MATRIX), MAX_JSON)
  } catch {}
  if (!archived?.equals(reviewed))
    problems.push(
      `the archived matrix is missing or differs from the matrix of the checkout this checker runs from (${CHECKOUT})`
    )
  if (header && config)
    problems.push(
      ...schema.validateConfig(config, matrix),
      ...schema.validateHeader(header, matrix)
    )
  else problems.push('header.json or config.json is missing or not JSON')
  if (fs.existsSync(path.join(dir, 'manifest.partial.json')))
    problems.push('the artifact is partial: the run left no supervisor receipt')
  if (!header || !config || problems.length > 0) {
    const rows = Object.keys(ROW_NAMES).map((id) => {
      const row = new Row(id)
      if (id === 'K7') problems.forEach((p) => row.fail(`invalid evidence: ${p}`))
      else row.gap('the artifact inputs are not valid (see K7)')
      return row.done()
    })
    const mode = header?.mode ?? 'acceptance'
    return {
      runId: null,
      mode,
      treeSha: null,
      rows,
      notJudged: NOT_JUDGED_ROWS,
      overall: 'REJECTED',
    }
  }
  const manifest = new Map(header.files.map((f) => [f.file, f]))
  for (const file of ['config.json', 'supervisor.json', 'outer-exit.json']) {
    const bytes = side[file]?.bytes
    if (bytes) checkBound(manifest, file, { bytes: bytes.length, sha256: sha(bytes) }, problems)
  }
  const outer = side['outer-exit.json']?.json
  if (outer?.status !== header.exit.code || outer?.observedAt !== header.exit.observedAt)
    problems.push('outer-exit.json is missing or disagrees with the header exit')
  const journal = new Journal({ matrix, config, mode: header.mode })
  const validator = new schema.StreamValidator({ matrix, config, header })
  const read = await eachLine(path.join(dir, header.stream.file), (line, n) => {
    validator.push(line)
    try {
      journal.add(JSON.parse(line))
    } catch (e) {
      capped(problems, `line ${n}: the record could not be read: ${e.message}`)
    }
  }).catch((e) => ({ error: e.message }))
  if (read.error) problems.push(`the stream file cannot be read: ${read.error}`)
  else if (read.unterminated) problems.push('the stream file ends without a newline')
  problems.push(...validator.finish())
  const supervisor = side['supervisor.json']?.json ?? null
  return judge({ dir, matrix, config, mode: header.mode, header, supervisor, journal, problems })
}

/** @param {object} report @returns {string} the printable report */
function formatReport(report) {
  const diagnostic =
    report.mode === 'acceptance'
      ? ''
      : ` (${report.mode} runs are diagnostic and are never ACCEPTED)`
  const aborted = report.aborted ? `; the workload aborted: ${report.aborted}` : ''
  const lines = [
    `CORE VERDICT: ${report.overall}${diagnostic}${aborted}`,
    `run ${report.runId ?? '-'}  mode ${report.mode}  tree ${(report.treeSha ?? '-').slice(0, 12)}`,
    'This is a core checker verdict on K1 to K7 only; the items under NOT JUDGED are not judged here.',
    '',
  ]
  for (const r of report.rows) {
    lines.push(`${r.id}  ${r.name.padEnd(24)} ${r.verdict}`)
    for (const [key, value] of Object.entries(r.numbers))
      lines.push(`      ${key}: ${JSON.stringify(value)}`)
    for (const reason of r.reasons) lines.push(`      - ${reason}`)
  }
  lines.push('', 'NOT JUDGED (outside this checker; each line names the CI job that covers it):')
  for (const item of report.notJudged)
    lines.push(`  NOT JUDGED  ${item.name}  (lane: ${item.lane})`)
  const info = report.information
  if (info) {
    lines.push('', 'NOT JUDGED information (printed for the reader, never a verdict):')
    for (const o of info.outages)
      lines.push(
        `  broker ${o.node} ${o.event} at ${o.at} (configured down ${o.downMs ?? '-'} ms, container at ${o.processAt ?? '-'})`
      )
    if (info.outagesNotShown > 0)
      lines.push(`  ${info.outagesNotShown} more broker down or ready records not shown`)
    const w = info.waves
    /** @param {string} event `transfer` or `return` @returns {string} its paused and held key counts */
    const keys = (event) =>
      `${w.keys[event].paused} paused keys, ${w.keys[event].held} held by the member`
    lines.push(
      `  wave transfers ${w.transfer} (${keys('transfer')}), returns ${w.return} (${keys('return')}), not observed ${w.unobserved}`
    )
    for (const wave of info.incompleteWaves) lines.push(`  incomplete wave: ${wave}`)
    lines.push(`  probe sends settled after their step: ${info.lateProbeSends}`)
    lines.push(`  drain commits skipped as expected: ${info.expectedSkips}`)
    /** @param {object} s a screen or `{ reason }` @returns {string} it as printed */
    const screen = (s) =>
      s.reason ?? `endpoint ${s.endpoint} bytes, slope ${s.slopePerMinute} B/min`
    for (const [slot, s] of Object.entries(info.heap?.heapUsed ?? {}))
      lines.push(`  whole-process heapUsed ${slot}: ${screen(s)}`)
    for (const [slot, s] of Object.entries(info.heap?.comparison ?? {}))
      lines.push(`  judged heap of harness-only ${slot}: ${screen(s)}`)
    for (const [slot, s] of Object.entries(info.heap?.control ?? {}))
      lines.push(
        `  seed control ${slot} (judged heap, must exceed ${info.heap.controlBound} bytes): ${screen(s)}`
      )
    const share = info.shareOutcomes
    if (share) {
      const reasons = share.byReason.map(([reason, n]) => `${reason} ${n}`).join(', ') || 'none'
      const offsets = share.distinctOffsets ?? 'uncounted (too many ranges)'
      lines.push(
        `  unresolved share acknowledgements: ${share.unresolved} (${reasons}) covering ${offsets} distinct offsets`
      )
    }
  }
  return lines.join('\n')
}

/**
 * Command line: `node finalSoakCore.js <artifact dir>`; prints the report.
 * @param {string[]} argv @param {(line: string) => void} [out]
 * @param {{ matrixFile?: string }} [options] passed to `checkArtifact`
 * @returns {Promise<number>} 0 for ACCEPTED, 1 for any other verdict, 2 for a usage error
 */
async function main(argv, out = console.log, options = {}) {
  if (argv.length !== 1) {
    out('usage: node scripts/evidence/finalSoakCore.js <artifact dir>')
    return 2
  }
  const report = await checkArtifact(argv[0], options)
  out(formatReport(report))
  return report.overall === 'ACCEPTED' ? 0 : 1
}

if (require.main === module) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code
  })
}

module.exports = {
  Journal,
  NOT_JUDGED,
  checkArtifact,
  formatReport,
  heapScreen,
  endpointCeiling,
  judge,
  judgeHeap,
  main,
}
