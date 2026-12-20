# Changelog

## Unreleased

- **The OTel instrumentation now requires `@opentelemetry/api` 1.10.x and Node.js 22.15 or later.** It updates `@opentelemetry/instrumentation` to 0.303.0, which supports only that API minor version and Node.js release. Applications on an older API or Node.js version must upgrade them before they update the instrumentation.
- Producer sends reject invalid message, topic and header array lengths with a non-retriable error. Captured records ignore later prototype changes, preserve header holes and use buffer lengths after record conversions.

### Security hardening

- OAuth token and private key files larger than 1 MiB are rejected. Reading a FIFO, directory or other non-regular file fails as a retriable error instead of blocking. Cached OAuth tokens are kept for at most 24 hours, and a token the broker rejects is dropped from the cache so the next attempt fetches a new one.
- SASL authentication responses larger than 64 KiB are rejected. The protocol decoder limits the total element count of all arrays in a response in proportion to the frame size, and any single array to one million elements.
- A broker throttle time is capped at 60 seconds. Each connection holds at most 10,000 pending requests or 128 MiB of pending request bytes; a request over either limit fails with `KafkaJSNonRetriableError`.
- Produce responses whose partitions arrive in a different order are matched to their requests with one lookup index instead of a scan per partition.
- The Docker Compose files for the test clusters publish broker ports on 127.0.0.1 only. The Kafka source archive used to build consumer group state fixtures is checked against a pinned SHA-256 digest before it is extracted.

## 3.0.0-rc.0 — 2026-12-19

This first release candidate of `@countly/kafkajs` builds on kafkajs 2.2.4. The alpha tags are internal.
See [Pre-releases](docs/PreReleases.md) for the GitHub package and the [migration guide](docs/MigrationGuide-3-0-0.md) for the full upgrade checklist and [known issues](docs/MigrationGuide-3-0-0.md#known-issues).

### Installation and compatibility

- **Requires Node.js 22+ and Apache Kafka 4.0+ (KRaft).** The client negotiates API versions with each broker and supports Kafka 4.4, including cluster and node identity checks by default.
- Change imports to `@countly/kafkajs`. CommonJS and ESM have dedicated entry points. The package exports map blocks deep imports into `src/`. The client identifies itself to brokers as `countly-kafkajs`.
- TypeScript declarations cover the new APIs, events and errors. Review [type changes](docs/MigrationGuide-3-0-0.md#typescript) when upgrading custom assigners, partitioners and mocks.
- The package license is now `(MIT AND Apache-2.0)` to account for code ported from Apache Kafka.

### Producing and delivery

- **Producers are idempotent by default.** Use `acks: -1`, at least one retry and at most five in-flight requests. Disabling retries or allowing more than five in-flight requests disables implicit idempotence and fails configuration when idempotence is required. Transactional producers always require it.
- Sends can share a batch and retry independently by partition. Keyless records use sticky, adaptive partitioning by default. Review [partitioning and result ordering](docs/MigrationGuide-3-0-0.md#producer) if you depend on the old distribution or metadata order.
- The defaults are 120 seconds for `deliveryTimeout`, 32 MiB for `bufferMemory`, 60 seconds for `maxBlockMs` and 1 MiB for `maxRequestSize`. The delivery deadline includes batching, producer initialization and retries. Buffer pressure can reject sends with `KafkaJSBufferExhaustedError`.
- Check the `outcome` on delivery timeouts and producer closure. An `unknown` outcome means the broker may have received the record. A written `acks: 0` request that times out or loses its connection is never resent. An unwritten request can still retry.
- [Producers](docs/Producing.md) support `flush({ timeout })`, bounded disconnect, rack-aware routing and configurable gzip and Zstandard levels. Snappy is built in. LZ4 requires the optional `lz4-napi` dependency and Zstandard requires support in `node:zlib`. Custom codec registrations take precedence.

### Transactions

- [Transactions](docs/Transactions.md) support transaction version 2 and distinguish abortable, fatal and pending outcomes. Commit and abort wait for outstanding sends and offset updates. If a commit is pending, retry `commit()` on the same transaction. Aborting could conflict with a commit that already succeeded.
- Pass `consumer.groupMetadata()` as `consumerGroupMetadata` to `sendOffsets()` so the broker can fence stale group members. On capable brokers, offset commits use known topic IDs. The shared offset cache updates only after a confirmed commit.
- The producer keeps its transaction coordinator and the coordinators for the 32 most recently used `sendOffsets` groups. Dedicated connections use the host and port returned by FindCoordinator. Groups on the same coordinator share a connection. Moving one coordinator leaves the others intact.
- **A dropped cached connection triggers fresh discovery before the next request, without spending a producer retry on reconnecting to the old address.** FindCoordinator uses the client's discovery retries. Once it finds an address, setup gets one attempt. A retriable setup failure returns to the producer's retry policy, and the next attempt starts with a fresh lookup. A connection error, request timeout, `NOT_COORDINATOR` or `COORDINATOR_NOT_AVAILABLE` during a request also invalidates that coordinator.

### Consumer groups and offsets

- Classic groups with round-robin assignment remain the default. [Consumers](docs/Consuming.md) can opt into the broker-managed consumer protocol (`groupProtocol: 'consumer'`), broker-side regex subscriptions, static membership, manual assignment, rebalance listeners and per-subscription offset reset policies.
- Classic groups gain range, sticky and cooperative sticky assignment. Follow the [two-stage cooperative rollout](docs/MigrationGuide-3-0-0.md#consumer). Retained partitions can keep delivering during a cooperative rebalance. Automatic commits defer until the new assignment applies, and explicit commits can wait for SyncGroup. Stale commits fail with `KafkaJSCommitFailedError`.
- Background heartbeats cannot extend the processing deadline. The default `maxPollInterval` and rebalance timeout are five minutes. A slow handler can lose its partitions. Review `disconnect({ leaveGroup })` when using static membership.
- `consumer.seek()` accepts safe-integer numbers, bigints, objects with a bigint `value`, and decimal integer strings. Valid offsets are 0 through 9223372036854775807 plus the sentinels `-1` and `-2`. Invalid inputs throw `KafkaJSNonRetriableError` before changing state. Use strings or bigints above `Number.MAX_SAFE_INTEGER`.
- Fetches check CRC32C by default, bound decompression and track leader epochs and topic IDs. A leader change can trigger a position check for log truncation. Recreating a topic resets its offsets. A partition error no longer discards successful partitions in the same fetch. Fetch sessions and prefetch are configurable.

### Share groups

- Share groups require Kafka 4.2+ with share groups enabled. [`kafka.shareConsumer()`](docs/ShareConsumer.md) supports message and batch handlers, implicit or explicit acknowledgements, lock renewal and delivery counts. Accept, release or reject individual records. In implicit mode, a successful return accepts undecided records and a thrown error releases them.
- Share consumers filter assignments to subscribed topics and enforce `record_limit` before delivery. The per-node decompression budget (`maxDecompressedBatchBytes`) defaults to 64 MiB.
- Large responses decode in parts. Records whose locks expire before decoding are skipped for redelivery. Admin APIs describe share groups and list, alter or delete their offsets.

### Connections and authentication

- Connections open on demand and negotiate their own API versions. A single setup deadline covers TCP, TLS, ApiVersions and SASL. The default initial connection timeout is 10 seconds. Idle connections close after nine minutes by default.
- Reconnect backoff and authentication failures are tracked per address. Discovery can return to the bootstrap list when all known brokers are unreachable. Use bracketed IPv6 addresses and review [DNS, timeout and recovery settings](docs/Configuration.md).
- Socket writes wait for drain under backpressure. A request timeout closes the connection and fails queued and in-flight work. Malformed or oversized responses close the connection. The default `maxResponseSize` is 100 MiB.
- Authentication adds OAuth bearer token helpers and optional GSSAPI through the `kerberos` peer. SCRAM validates server parameters more strictly. An unsupported SASL mechanism now raises `KafkaJSSASLAuthenticationError`.

### Administration

- [Admin APIs](docs/Admin.md) add incremental configuration changes, replica and log directory management, quotas, SCRAM credentials, leader elections, feature updates, transaction inspection, producer fencing and controller removal on Kafka 4.4+.
- List and describe classic and consumer groups, remove members, delete offsets and fetch offsets across groups. Topic metadata can use DescribeTopicPartitions. Configure `apiTimeout` per client or call and bound shutdown with `disconnect({ timeout })`.
- Multi-item operations validate response coverage and preserve settled results across retries. For example, `deleteGroups()` retries only groups still loading on the coordinator. Review [admin response and error changes](docs/MigrationGuide-3-0-0.md#admin) before upgrading.

### Errors and observability

- `retry.maxTotalTime` bounds retries by elapsed time. Exhausted coordinator discovery can surface `KafkaJSNumberOfRetriesExceeded` or `KafkaJSDeliveryTimeout`. Inspect the cause for the original failure. See [errors and events](docs/MigrationGuide-3-0-0.md#errors-and-events).
- [Instrumentation events](docs/InstrumentationEvents.md) are also available through Node.js diagnostics channels. New signals cover producer initialization, authentication failures, rebootstrap, topic recreation, log truncation and halted partitions. The companion [OpenTelemetry instrumentation](otel/README.md) targets this fork.
- [Client telemetry](docs/ClientTelemetry.md) adds numeric snapshots and opt-in broker metrics push with `enableMetricsPush: true`. Push uses a dedicated connection, follows broker subscriptions and waits for pending metadata discovery before choosing a broker.
