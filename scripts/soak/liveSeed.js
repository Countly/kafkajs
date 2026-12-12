'use strict'

/**
 * The seeds of the long-window telemetry lane. Each worker retains fresh, touched buffers through
 * the product's own `Kafka` class: the `seeded` arm at twice the slope limit on every sample, the
 * positive control of the long-window slope bound, and the `warmup-seed` arm during the warm-up
 * only. A seeded run is never acceptance evidence: the churn archive verifier refuses any row that
 * carries a seed.
 */

/** The seed's switch, mode, rate factor over the slope limit, retention root and fill byte. */
const LIVE_SEED = Object.freeze({
  env: 'TELEMETRY_SEED',
  mode: 'slope2x',
  factor: 2,
  root: Symbol.for('telemetry.seed.root'),
  fill: 0x5a,
})

/**
 * The warm-up-only seed of the long-window lane: 128 KiB retained after each of the first twelve
 * samples (the 60 s to 390 s readings), 1.5 MiB in all, and nothing once the window opens. It is the
 * positive control of the first-use bound: 1.375 MiB of it lands between the 90 s and 450 s
 * first-use readings. Like every seed, it is never acceptance evidence.
 */
const WARMUP_SEED = Object.freeze({ mode: 'warmup1p5mib', intervals: 12, bytesPerInterval: 131072 })

const MINUTE_MS = 60000

/** Retains the seeded buffers of one worker through a root the product keeps alive. */
class LiveSeed {
  /**
   * @param {string|undefined} mode the value of `TELEMETRY_SEED`; empty means no seed
   * @param {{root: object, limits: {slopeBytesPerMinute: number, sampleMs: number}}} options the
   *   product object that holds the buffers, and the `TELEMETRY` limits the rate derives from
   * @returns {LiveSeed|null} the seed, or null when none is requested
   * @throws {Error} for a mode other than `slope2x` or the long-window `warmup1p5mib`
   */
  static of(mode, { root, limits } = {}) {
    if (!mode) return null
    if (mode === WARMUP_SEED.mode) return new WarmupLiveSeed(root)
    if (mode !== LIVE_SEED.mode) throw new Error(`Unknown telemetry seed mode ${mode}`)
    return new LiveSeed(root, limits)
  }

  /**
   * @param {object} root the product object that holds the buffers
   * @param {{slopeBytesPerMinute: number, sampleMs: number}} limits the slope limit and sample interval
   */
  constructor(root, { slopeBytesPerMinute, sampleMs }) {
    this.root = root
    this.rateBytesPerMinute = slopeBytesPerMinute * LIVE_SEED.factor
    this.bytesPerInterval = Math.round((this.rateBytesPerMinute * sampleMs) / MINUTE_MS)
    this.intervals = 0
  }

  /** @returns {void} retains one fresh buffer, filled so every page is touched, for one interval */
  retain() {
    this.root[LIVE_SEED.root] ??= []
    this.root[LIVE_SEED.root].push(Buffer.alloc(this.bytesPerInterval, LIVE_SEED.fill))
    this.intervals += 1
  }

  /**
   * @returns {{mode: string, rateBytesPerMinute: number, bytesPerInterval: number, intervals: number,
   *   buffers: number, bytes: number}} what was asked for and what the root actually holds
   */
  summary() {
    const held = this.root[LIVE_SEED.root] ?? []
    return {
      mode: LIVE_SEED.mode,
      rateBytesPerMinute: this.rateBytesPerMinute,
      bytesPerInterval: this.bytesPerInterval,
      intervals: this.intervals,
      buffers: held.length,
      bytes: held.reduce((sum, buffer) => sum + buffer.length, 0),
    }
  }

  /** @returns {void} drops every retained buffer from the root */
  release() {
    delete this.root[LIVE_SEED.root]
  }
}

/** The warm-up-only seed: it retains for the first `WARMUP_SEED.intervals` samples and then counts on. */
class WarmupLiveSeed extends LiveSeed {
  /** @param {object} root the product object that holds the buffers */
  constructor(root) {
    super(root, { slopeBytesPerMinute: 0, sampleMs: 0 })
    this.bytesPerInterval = WARMUP_SEED.bytesPerInterval
  }

  /** @returns {void} retains one buffer while the warm-up lasts; later samples only advance the count */
  retain() {
    if (this.intervals < WARMUP_SEED.intervals) super.retain()
    else this.intervals += 1
  }

  /** @returns {object} the base summary under the warm-up mode */
  summary() {
    return { ...super.summary(), mode: WARMUP_SEED.mode }
  }
}

/**
 * Checks that a worker's seed retained exactly what its mode asks for, one call per arm: no seed
 * for an unseeded run; for `slope2x`, one buffer of twice the slope limit per sample interval on
 * every sample; for the warm-up seed, one fixed buffer on each of its first samples only.
 * @param {object|null} seed the worker's `LiveSeed#summary()`, or null
 * @param {{mode?:string, samples:number, limits:{slopeBytesPerMinute:number, sampleMs:number}}}
 *   expected the arm's seed mode (none when unseeded), the worker's sample count and the
 *   `TELEMETRY` limits the worker derived its rate from
 * @returns {string[]} what is off, empty when the storage is exact
 */
const seedViolations = (seed, { mode, samples, limits }) => {
  if (!mode)
    return seed === null || seed === undefined ? [] : ['an unseeded worker retained a seed']
  if (seed?.mode !== mode) return [`seed mode ${seed?.mode} is not ${mode}`]
  const warmup = mode === WARMUP_SEED.mode
  const bytesPerInterval = warmup
    ? WARMUP_SEED.bytesPerInterval
    : Math.round((limits.slopeBytesPerMinute * LIVE_SEED.factor * limits.sampleMs) / MINUTE_MS)
  const buffers = warmup ? Math.min(samples, WARMUP_SEED.intervals) : samples
  const violations = []
  if (!Number.isInteger(samples) || samples < 1) violations.push('no samples to seed')
  if (seed.bytesPerInterval !== bytesPerInterval)
    violations.push(`seed bytes per interval ${seed.bytesPerInterval} are not ${bytesPerInterval}`)
  if (seed.intervals !== samples || seed.buffers !== buffers)
    violations.push(
      `seed kept ${seed.buffers} buffers over ${seed.intervals} intervals, not ${buffers} over ${samples} samples`
    )
  if (seed.bytes !== buffers * bytesPerInterval)
    violations.push(`seed retained ${seed.bytes} bytes, not ${buffers * bytesPerInterval}`)
  return violations
}

module.exports = {
  LIVE_SEED,
  WARMUP_SEED,
  LiveSeed,
  seedViolations,
}
