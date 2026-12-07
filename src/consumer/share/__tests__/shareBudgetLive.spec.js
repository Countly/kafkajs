const { CompressionTypes } = require('../../../../index')
const { ShareFetchLoop } = require('../shareFetchLoop')
const {
  ShareKafka44Fixture,
  acknowledgeTypesByOffset,
  readShareRequest,
} = require('../../../../testHelpers/shareKafka44')
const shareFetchWire = require('../../../../testHelpers/wire/shareFetchV2')
const {
  NEVER,
  bounded,
  caseTimeout,
  delay,
  liveCase,
  liveRun,
  pollUntil,
} = require('../../../producer/__tests__/fixtures/bounded')

// Gated: it needs the share cluster with share.version finalized at 2, as its check prepares it.
const enabled = process.env.SHARE_BUDGET_E2E === '1' ? describe : describe.skip

const HOOK_MS = 10000
const CASE_MS = 240000
const POLL_MS = 90000
const SETTLE_MS = 3000
const BUDGET = 65536
const BATCHES = 48
const PER_BATCH = 4
const VALUE_BYTES = 4096
const RECORDS = BATCHES * PER_BATCH
const DELIVERY_LIMIT = 2
const STOP_AFTER = 40
const ACCEPT = 1
const RELEASE = 2

/**
 * @param {string[]} offsets Decimal offsets.
 * @returns {string[]} The same offsets in numeric order.
 */
const numeric = (offsets) => [...offsets].sort((a, b) => Number(a) - Number(b))

/**
 * @param {Array<{firstOffset: string, lastOffset: string}>} ranges Offset ranges.
 * @returns {string[]} Every offset the ranges cover, in range order.
 */
const offsetsOf = (ranges) =>
  ranges.flatMap(({ firstOffset, lastOffset }) =>
    Array.from({ length: Number(lastOffset) - Number(firstOffset) + 1 }, (_, n) =>
      String(Number(firstOffset) + n)
    )
  )

/**
 * Twelve budgets of gzip batches in one partition, read by a member whose share decode budget is
 * 64 KiB, under a group delivery-count limit of 2. The member stops while an answer still has an
 * undecoded rest; a second member then reads what is left. Every record reaches a handler exactly
 * once, the wire carries no release except the stopped member's final, every released record comes
 * back with delivery count 2, no offset is acquired twice by the first member, and the decoded
 * records the fetch loops retain never exceed one budget, across answers too: before each later
 * part is decoded and before each fetch that carries the previous answer's acknowledgements is
 * written, the first record of every earlier part of that loop has been garbage collected.
 * @param {AbortSignal} scope the case scope
 * @returns {Promise<void>}
 * @throws {Error} When the process runs without `--expose-gc`.
 */
const runCase = async (scope) => {
  if (typeof globalThis.gc !== 'function')
    throw new Error('The retention proof collects garbage: run node with --expose-gc')
  const f = new ShareKafka44Fixture('share-budget', { evidence: 'share-budget' })
  await f.run(async () => {
    const loops = new Set()
    const tracked = new Map()
    let parts = 0
    let collected = 0
    let uncollected = 0
    let fetchesChecked = 0
    let fetchCollected = 0
    let fetchUncollected = 0
    const { send, decodePart, register } = ShareFetchLoop.prototype
    /**
     * @param {object} loop A fetch loop.
     * @returns {Promise<{alive: number, gone: number}>} How many tracked first records of that
     *   loop were collected after a full collection. A WeakRef target stays alive until its job
     *   ends, so the check waits for a later turn first.
     */
    const survey = async (loop) => {
      await new Promise((resolve) => setImmediate(resolve))
      globalThis.gc()
      globalThis.gc()
      let alive = 0
      let gone = 0
      for (const ref of tracked.get(loop) ?? []) {
        if (ref.deref() === undefined) gone += 1
        else alive += 1
      }
      return { alive, gone }
    }
    // Plain wrappers, not jest spies: a spy keeps every result, and the promise `send` returns
    // resolves to the decoded answer, whose first part's records it would then hold for good.
    ShareFetchLoop.prototype.register = function (...args) {
      const row = register.apply(this, args)
      const [first] = row.walk.deliver.records
      if (first) {
        if (!tracked.has(this)) tracked.set(this, [])
        tracked.get(this).push(new WeakRef(first))
      }
      return row
    }
    ShareFetchLoop.prototype.send = async function (exchange) {
      loops.add(this)
      this.decode.maxDecompressedBatchBytes = BUDGET
      // The next answer is decoded after this request is written, while the acknowledgements of
      // the last part of the previous answer may still be unsettled: its records must be gone.
      if (exchange.kind === 'fetch' && tracked.has(this)) {
        const { alive, gone } = await survey(this)
        fetchesChecked += 1
        fetchCollected += gone
        fetchUncollected += alive
      }
      return send.call(this, exchange)
    }
    ShareFetchLoop.prototype.decodePart = async function () {
      parts += 1
      const { alive, gone } = await survey(this)
      collected += gone
      uncollected += alive
      return decodePart.call(this)
    }
    f.stack.add('restore the share decode budget', () => {
      Object.assign(ShareFetchLoop.prototype, { send, decodePart, register })
      loops.clear()
      tracked.clear()
    })
    let maxRetained = 0
    /** @returns {void} Raises `maxRetained` to the record value bytes the fetch loops hold now. */
    const retain = () => {
      let bytes = 0
      for (const loop of loops)
        for (const rows of loop.cohorts.values())
          for (const row of rows)
            for (const record of row.walk.deliver.records) bytes += record.value?.length ?? 0
      maxRetained = Math.max(maxRetained, bytes)
    }

    await f.open(scope)
    const topic = await f.topic(scope)
    const {
      topics: [metadata],
    } = await bounded(scope, 10000, () => f.admin.fetchTopicMetadata({ topics: [topic] }))
    const group = await f.group(scope, topic, {
      'share.auto.offset.reset': 'earliest',
      'share.delivery.count.limit': DELIVERY_LIMIT,
    })
    const producer = await f.producer(scope)
    for (let b = 0; b < BATCHES; b++) {
      await bounded(scope, 15000, () =>
        producer.send({
          topic,
          acks: -1,
          compression: CompressionTypes.GZIP,
          messages: Array.from({ length: PER_BATCH }, (_, n) => ({
            key: `${f.nonce}-${b * PER_BATCH + n}`,
            value: Buffer.alloc(VALUE_BYTES, 'a'),
          })),
        })
      )
    }

    const first = []
    const second = []
    let one = null
    let stopping = null
    let cutAtStop = false
    one = await f.member(scope, 'member', { groupId: group, maxRecords: 500 }, [topic], {
      eachMessage: async ({ message }) => {
        first.push({ offset: message.offset, deliveryCount: message.deliveryCount })
        retain()
        if (stopping || !one || first.length < STOP_AFTER) return
        cutAtStop = [...loops].some((loop) => loop.remainder !== null)
        if (cutAtStop) stopping = one.consumer.stop()
      },
    })
    await pollUntil(scope, POLL_MS, () => stopping !== null, { label: 'The stop mid-answer' })
    await bounded(scope, 30000, () => stopping)
    const stoppedAfter = first.length

    const two = await f.member(scope, 'second', { groupId: group, maxRecords: 500 }, [topic], {
      eachMessage: async ({ message }) => {
        second.push({ offset: message.offset, deliveryCount: message.deliveryCount })
        retain()
      },
    })
    await pollUntil(scope, POLL_MS, () => first.length + second.length >= RECORDS, {
      label: 'Every record',
    })
    await delay(scope, SETTLE_MS)

    const exchanges = f.tap.exchanges.filter(({ apiKey }) => apiKey === 78 || apiKey === 79)
    /**
     * @param {string} label A member label.
     * @param {boolean} final Whether to read its final (epoch -1) or its ordinary requests.
     * @returns {object[]} Its decoded share requests of that kind, oldest first.
     */
    const requestsOf = (label, final) =>
      exchanges
        .filter((entry) => entry.label === label)
        .map((entry) => readShareRequest(entry))
        .filter((request) => (request.shareSessionEpoch === -1) === final)
    /**
     * @param {string} label A member label.
     * @param {boolean} final Whether to read its final or its ordinary requests.
     * @returns {Map<string, number[]>} The acknowledge types it sent, by offset.
     */
    const typesOf = (label, final) =>
      acknowledgeTypesByOffset(requestsOf(label, final), metadata.topicId, 0)
    const acquiredByFirst = offsetsOf(
      exchanges
        .filter((entry) => entry.label === 'member' && entry.apiKey === 78 && entry.response)
        .flatMap((entry) => shareFetchWire.readResponse(entry.response).responses)
        .filter((row) => row.topicId === metadata.topicId)
        .flatMap((row) => row.partitions.flatMap((p) => p.acquiredRecords))
    )
    const finalTypes = typesOf('member', true)
    const released = numeric(
      [...finalTypes].filter(([, types]) => types.includes(RELEASE)).map(([offset]) => offset)
    )
    const ordinaryTypes = [...typesOf('member', false), ...typesOf('second', false)].flatMap(
      ([, types]) => types
    )

    f.row('observations', {
      proof: {
        topicId: metadata.topicId,
        budget: BUDGET,
        batches: BATCHES,
        records: RECORDS,
        parts,
        collected,
        uncollected,
        fetchesChecked,
        fetchCollected,
        fetchUncollected,
        maxRetained,
        stoppedAfter,
        first,
        second,
        released,
        crashes: [...one.crashes, ...two.crashes].map(({ message }) => message),
      },
      wire: f.wireSnapshot(),
    })

    const all = Array.from({ length: RECORDS }, (_, n) => String(n))
    expect(cutAtStop).toBe(true)
    expect(parts).toBeGreaterThan(0)
    expect(collected).toBeGreaterThan(0)
    expect(uncollected).toBe(0)
    expect(fetchesChecked).toBeGreaterThan(0)
    expect(fetchCollected).toBeGreaterThan(0)
    expect(fetchUncollected).toBe(0)
    expect(numeric([...first, ...second].map(({ offset }) => offset))).toEqual(all)
    expect(first.map(({ deliveryCount }) => deliveryCount)).toEqual(first.map(() => 1))
    expect(new Set(acquiredByFirst).size).toBe(acquiredByFirst.length)
    expect(ordinaryTypes.filter((type) => type !== ACCEPT)).toEqual([])
    expect(released.length).toBeGreaterThan(0)
    expect(
      numeric(second.filter(({ deliveryCount }) => deliveryCount === 2).map(({ offset }) => offset))
    ).toEqual(released)
    expect(
      second.filter(({ deliveryCount }) => deliveryCount !== 1 && deliveryCount !== 2)
    ).toEqual([])
    expect(
      [...finalTypes].filter(
        ([, types]) => !types.every((type) => type === ACCEPT || type === RELEASE)
      )
    ).toEqual([])
    expect(maxRetained).toBeGreaterThanOrEqual(VALUE_BYTES)
    expect(maxRetained).toBeLessThanOrEqual(BUDGET)
    expect([...one.crashes, ...two.crashes]).toEqual([])
  })
}

enabled('Share consumer > an answer above the decompression budget (live)', () => {
  beforeAll(
    () =>
      bounded(NEVER, HOOK_MS - 2000, () => {
        liveRun.assertClean()
      }),
    HOOK_MS
  )

  afterEach(() => {
    if (!liveRun.takeAdmission()) return
    liveRun.assertClean()
  })

  it(
    'hands every record to a handler once, releases nothing for the budget, and leaves a stopped answer rest to the next member',
    liveCase(CASE_MS, (scope) => runCase(scope)),
    caseTimeout(CASE_MS)
  )
})
