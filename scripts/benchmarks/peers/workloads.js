const MIB = 1024 * 1024

/**
 * What each workload sends and how its records are handled.
 *
 * `window` workloads keep that many unhandled records in every partition, so the consumer always
 * has a backlog and its rate is the result. `paced` ones send at the `--rate` the caller gives, the
 * same for every client, so they compare CPU, memory, latency and lag, never throughput.
 *
 * `handler` is `read` (touch the offset and length of each record), `parse` (`JSON.parse` of each
 * value) or `sink` (`read`, then wait 5 ms per call as for a bulk write).
 */
module.exports = {
  'small-records': {
    valueBytes: [256],
    handler: 'read',
    concurrency: 1,
    window: 262144,
    warmupSeconds: 30,
    measureSeconds: 120,
    retentionBytes: 256 * MIB,
  },
  'parse-json': {
    valueBytes: [1024],
    handler: 'parse',
    concurrency: 12,
    window: 65536,
    warmupSeconds: 30,
    measureSeconds: 120,
    retentionBytes: 256 * MIB,
  },
  'bulk-sink': {
    valueBytes: [1024],
    handler: 'sink',
    concurrency: 12,
    window: 65536,
    warmupSeconds: 30,
    measureSeconds: 120,
    retentionBytes: 256 * MIB,
  },
  'large-records': {
    valueBytes: [102400],
    handler: 'read',
    concurrency: 6,
    window: 640,
    warmupSeconds: 30,
    measureSeconds: 120,
    retentionBytes: 256 * MIB,
  },
  'paced-json': {
    valueBytes: [1024],
    handler: 'parse',
    concurrency: 12,
    paced: true,
    warmupSeconds: 20,
    measureSeconds: 600,
    retentionBytes: 256 * MIB,
  },
  'paced-soak': {
    valueBytes: [256, 1024, 4096, 10240],
    handler: 'sink',
    concurrency: 12,
    paced: true,
    warmupSeconds: 30,
    measureSeconds: 3600,
    retentionBytes: 384 * MIB,
  },
}
