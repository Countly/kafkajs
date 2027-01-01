/** Consumer settings every client gets, so each fetches, heartbeats and commits alike. */
module.exports = {
  CLIENT_ID: 'peer-benchmark',
  MAX_WAIT_MS: 100,
  MIN_BYTES: 1,
  MAX_BYTES_PER_PARTITION: 1024 * 1024,
  MAX_BYTES: 10 * 1024 * 1024,
  SESSION_TIMEOUT_MS: 30000,
  HEARTBEAT_INTERVAL_MS: 3000,
  MAX_POLL_INTERVAL_MS: 300000,
  COMMIT_INTERVAL_MS: 5000,
}
