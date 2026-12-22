# Changelog

## Unreleased

### Bug fixes

- A producer send that is retried after a lost connection or a leader change now uses metadata requested after its wait. Before, it used metadata from before the wait, so with a limited number of retries the last attempt could still go to a broker that was down although a new leader was already elected.
- A producer that keeps sending to partitions without a leader, for example of a topic with one replica on a broker that is down, now asks the brokers for metadata at most about once a second, however many such partitions and sends there are. This fixes a [known issue of 3.0.0](docs/MigrationGuide-3-0-0.md#known-issues): the number grew with your sends, up to one request for each send. A send whose leader is back is found by the next request, and waiting for it uses up none of its retries. A leader that moved and a lost connection are still looked up at once.
- `producer.disconnect()` no longer leaves a connection open. This fixes a [known issue of 3.0.0](docs/MigrationGuide-3-0-0.md#known-issues): a send that had failed at its delivery deadline could still have work left, for example while its broker was not reachable, and this work could open a new connection while `disconnect()` closed the others. The connection then stayed open until the broker closed it, and a process that waits for its connections to close did not exit.

### Changes

- If you set only `retry.retries` on `new Kafka()` or `producer()`, the waits between the retries of a send are now those of 2.2.4: they start at 300 ms and grow up to 30 seconds. In 3.0.0 they started at 100 ms and stopped growing at 1 second, so 8 retries were over after about 5.5 seconds, before Kafka may have chosen a new leader for a failed broker. They now last about 68 seconds, unless the [delivery deadline](docs/Producing.md#delivery-timeout) ends the send first. 5 retries last about 9 seconds, which is still too short for many broker failures. The safe choice is to leave `retries` unset: a send is then retried until its delivery deadline. An `initialRetryTime` or `maxRetryTime` that you set still applies, and a producer without `retries` is unchanged.

## 3.0.0 — 2026-12-22

This is the first stable release of `@countly/kafkajs`, for Apache Kafka 4.0–4.4 and Node.js 22 and later. The client code is the same as in 3.0.0-rc.1 except for the removal and the bug fixes below. If you come from KafkaJS 2.2.4, start with the [migration guide](docs/MigrationGuide-3-0-0.md) and its [known issues](docs/MigrationGuide-3-0-0.md#known-issues); the 3.0.0-rc.0 and 3.0.0-rc.1 sections below list the changes in full.

### Removed since 3.0.0-rc.1

- **The share consumer is not in 3.0.0.** `kafka.shareConsumer()`, its types and `KafkaJSShareAcknowledgementError` were in the release candidates 3.0.0-rc.0 and 3.0.0-rc.1. We took them out because the share consumer could lose records: with a slow handler, for example, the broker could archive records that no handler ever saw. It is planned for 3.1, with the fixes. Do not use the share consumer of the release candidates for data that you must not lose. `kafka.consumer()` does not have this problem. The admin calls for share groups stay and are stable: `describeShareGroups`, `listShareGroupOffsets`, `alterShareGroupOffsets` and `deleteShareGroupOffsets`.

### Check before you upgrade from kafkajs 2.2.4

- If you set `retry.retries` on `new Kafka()` or `producer()` without `retry.maxRetryTime`, a send gives up much sooner than in 2.2.4. A producer now waits at most 1 second between the retries of a send, where 2.2.4 waited up to 30 seconds: 8 retries end after about 5.5 seconds, before Kafka may have chosen a new leader for a failed broker. Remove `retries`, so that the delivery deadline (120 seconds by default) decides, or also set `maxRetryTime`. See [Rolling out and rolling back](docs/MigrationGuide-3-0-0.md#rolling-out-and-rolling-back).

### Known issues

After an unclean leader election, the consumer normally detects that records it already consumed were replaced. It then moves the partition to a new position, or halts it under `offsetReset: 'none'`, and emits `LOG_TRUNCATION`. In these cases it can instead skip valid replacement records without that event. A fix is planned for 3.0.1.

- **`eachBatch` with an offset not written exactly like `message.offset`.** This happens when `resolveOffset` gets a number, a bigint or a string such as `"006"`, and the handler stops or throws partway through the batch, or the leader changes while the handler is running. Workaround: call `resolveOffset(message.offset)`.
- **A position check that fails.** When the partition's leader changes, the client asks the new leader whether its position is still valid. If the check fails, the client fetches from its current position without it. One failure is enough if the client cannot connect to the new leader, or if the answer leaves the partition out or has an unexpected error code. The check is asked again, at most twice, if its connection closes, if it times out, or if the answer asks for a retry, such as after another leader change. The client has no workaround.
- **Other partitions after an unexpected error code.** After such a code for one partition, the consumer stops checking all its partitions until its next full assignment. It logs `Positions cannot be validated, continuing without validation`. Restart the consumer to turn the checks on again.
- **A handler that moves the position while a check fails.** This happens when a running handler resolves an offset during the check. The client has no workaround.

Keep `unclean.leader.election.enable=false`, Kafka's default, and do not force an unclean election by hand (for example, `kafka-leader-election` with `--election-type unclean`). The setting does not stop a forced election. The migration guide lists the other [known issues](docs/MigrationGuide-3-0-0.md#known-issues).

**A recreated topic and a broker that lags behind.** After a subscribed topic was deleted and created again, a broker that has not caught up can still answer a metadata request with the old topic id. The consumer then sees another recreation and resets the partitions it holds again: with `fromBeginning: false` it can skip records it has not read yet, with `true` it can read records again. A fix is planned for 3.0.1. Workaround: stop the group's consumers before you delete the topic, and start them again once every broker shows the new one.

An admin client that calls only `describeGroups()` or `fetchOffsets({ groupId })` does not recover when every broker address it knows is gone, for example after all brokers were replaced with new addresses. These calls fail until you call `disconnect()` and `connect()`, or a method that names a topic. kafkajs 2.2.4 behaves the same. A fix is planned for 3.0.1.

A producer that keeps sending to a topic that does not exist asks the brokers for metadata far more often than in kafkajs 2.2.4, when automatic topic creation is off. At one send per second it reaches about 220 requests per second after two minutes, where 2.2.4 makes about 6. Create the topic first, or stop sending to it when a send fails with `UNKNOWN_TOPIC_OR_PARTITION` as its `cause`. A fix is planned for 3.0.1.

When a send has failed with its delivery timeout because brokers were unreachable or slow, `producer.disconnect()` can leave one connection open. It resolves normally and no record is lost, but a process that waits for its connections to close then does not exit until the broker closes the connection. Call `process.exit()` after `disconnect()` to avoid this. A fix is planned for 3.0.1.

While partitions have no leader, for example of a topic with one replica on a broker that is down, a producer that keeps sending to them asks the brokers for metadata often. At first it asks about once a second for each such partition. After the first [delivery deadline](docs/Producing.md#delivery-timeout), 120 seconds by default, the number grows with your sends. At 50 sends per second we then measured about 60 requests per second with one such partition and about 190 with 50 of them for a producer with `idempotent: false`. The default idempotent producer made about 1 with one such partition and 20 to 56 with 50. kafkajs 2.2.4 makes fewer than 1 after a burst in the first 20 seconds. No record is lost, and sends to other partitions go on. 3.0.1 will limit these requests.

### Bug fixes

- After a topic was deleted and created again, a consumer no longer ignores the offsets that other members of its group committed on the new topic. Before, each member marked every partition of the topic for a reset, also the partitions of other members. A member that later took over such a partition skipped the records waiting there (`fromBeginning: false`) or read the partition again (`true`). Now a member resets only the partitions it holds, and has already read from, when it notices the recreation. Any other partition starts from the group's committed offset.
- **Changed with this fix:** a topic matched by a client-side `RegExp` that disappears and comes back recreated also starts from the group's committed offset, because no member holds its partitions in between. It was always reset before. See [Topic recreation](docs/Consuming.md#topic-recreation) for the case where Kafka still holds an offset of the old topic.
- A producer keeps sending while one of its topics has a partition without a leader, such as a topic with one replica on a broker that is down. Before, that one partition made every metadata refresh of the producer fail. The producer then did not follow a leader that moved in its other topics, and after about 5 minutes it could send to none of its topics until the partition had a leader again. A new producer could not send to the healthy partitions of such a topic either. kafkajs 2.2.4 has the same problem. Now only the sends to the partition without a leader wait. **Visible change:** a producer's first send to a partition without a leader waits for the [delivery deadline](docs/Producing.md#delivery-timeout) (120 seconds by default) and then rejects with `KafkaJSDeliveryTimeout`. Before, it failed after about 16 to 24 seconds.
- A broker that stops answering while its connections stay open is no longer chosen again and again for metadata while other brokers answer. The client counted such a broker as connected because of its idle fetch connection. A consumer whose only connected broker was the silent one could then fetch nothing for minutes, also after a new leader was elected. The client now looks for a broker whose request connection is up. When there is none, it tries the known brokers in turn. One that does not answer costs one connection attempt per pass, and its fetch connection stays open. The fix covers consumers, producers and the admin client. Calls that try every broker in turn, such as `admin.fetchTopicMetadata`, still do so and can still wait for a silent broker. With topic names, that call can first refresh the metadata, and that refresh has the fix.
- The client no longer writes to your `sasl` object. Before, and in kafkajs 2.2.4, it stored its login provider there, so a copy made after the first login, such as `{ ...sasl, username, password }`, logged in with the credentials of the first. A copy now logs in with its own mechanism and credentials. The built-in providers read your original object once, at the start of every login. A password that you change inside it is used at the next login, also by the telemetry connection, and a change while a login is running no longer mixes old and new values in that login. An AWS-IAM login no longer adds an empty `sessionToken` to the object. A frozen `sasl` object now works, and an own `authenticationProvider` is called as before.
- `admin.listTopics()`, `describeCluster()` and `fetchTopicMetadata()` without topics recover when every broker address the client knows is gone, for example after all brokers were replaced with new addresses. The client then reads your configured `brokers` list again, as it already did for calls that name a topic, unless `metadataRecoveryStrategy` is `'none'`. In the release candidates these calls kept failing until a reconnect or a call that names a topic.
- `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch` commits the offsets again, as in kafkajs 2.2.4. In the release candidates it committed nothing and gave no error, so with `autoCommit: false` the consumer read the same records again after a restart.
- `consumer.pause()` and `consumer.resume()` no longer throw in a timer that a message handler started before the consumer restarted or stopped. After a restart, the call applies to the new run, as in kafkajs 2.2.4; the release candidates threw `CONSUMER_STOPPING`. After `stop()` or `disconnect()`, it does nothing; before, and in kafkajs 2.2.4, it threw.
- A producer that always has several sends in flight no longer keeps its finished sends and their records in memory. Memory grew until the producer was idle for a moment.

### Installation

- The package installs from npm with `npm install @countly/kafkajs`. The OpenTelemetry instrumentation is a separate package, `@countly/opentelemetry-instrumentation-kafkajs`.

### Documentation

- The README, Getting Started, Pre-releases and OpenTelemetry pages give npm install steps instead of the release candidate archive.
- The [proxy example](docs/Configuration.md#proxy-support) verifies the broker's certificate and closes its tunnel with the connection. If your `socketFactory` is based on the earlier example, which is also in the kafkajs 2.x documentation, replace it with the new one. The earlier example did not verify the certificate, so also replace the passwords, tokens and keys that your clients logged in with through it: they may have been exposed.
- No maximum scale was tested for this release. The [producing guide](docs/Producing.md#high-throughput) no longer refers to one.

### Tests and tooling

- Two tests cover the decode budget charge of record headers and the new secure context built when a TLS option entry is replaced.
- The final soak retries a cleanup deletion whose outcome is unknown and logs the cause of each failure. Mutation runs have a memory bound that counts child processes. The exit gate judges each check by its newest attempt after a rerun and fails when the decoder combine job fails.

### Credits

- This release builds on work by kafkajs contributors. Pull requests #1779, #1695, #1738, #1576 and #1558 of [tulios/kafkajs](https://github.com/tulios/kafkajs/pulls) are adopted directly. From #1594, static membership uses the part that passes `groupInstanceId` from the consumer to the group requests. The request queue fix is informed by #1755, #1768, #1667 and #1572. Thank you to their authors.

## 3.0.0-rc.1 — 2026-12-20

This release candidate adds security limits, performance work and OpenTelemetry fixes on top of 3.0.0-rc.0. The main package's production dependencies are unchanged.

- **The OTel instrumentation now requires `@opentelemetry/api` 1.10.x and Node.js 22.15 or later.** It updates `@opentelemetry/instrumentation` to 0.303.0, which supports only that API minor version and Node.js release. Applications on an older API or Node.js version must upgrade them before they update the instrumentation.

### Security hardening

- The Fetch answer budget (`maxDecompressedBatchBytes`) gets a second budget of the same size for decoded records and headers, charged at 512 bytes per record and 256 bytes per header. Every batch is charged, compressed or not, including legacy messages and the inner messages of legacy wrappers. A classic consumer leaves a batch that does not fit for a later fetch, so answers with many tiny records or headers may take more fetches, and a record batch left for its records is not decompressed in that answer. A share consumer keeps the rest of the answer acquired as raw record bytes and decodes the same answer in parts, each with a fresh budget, once the handlers of the previous part return; it does not fetch those records again. A legacy message whose key or value runs past its declared size is reported as corrupt with reason `length`.
- OAuth token and private key files larger than 1 MiB are rejected. Reading a FIFO, directory or other non-regular file fails as a retriable error instead of blocking. Cached OAuth tokens are kept for at most 24 hours, and a token the broker rejects is dropped from the cache so the next attempt fetches a new one.
- SASL authentication responses larger than 64 KiB are rejected. The protocol decoder limits the total element count of all arrays in a response in proportion to the frame size, and any single array to one million elements. SCRAM derives the salted password once per authentication.
- SASL PLAIN and AWS-IAM refuse credentials that contain a NUL character, and OAUTHBEARER refuses an `authorizationIdentity` that contains the SOH (0x01) character, with `KafkaJSSASLAuthenticationError` before credentials are sent. Those characters separate the fields of the mechanism message, so one field could otherwise override the others.
- The OTel instrumentation ignores a trace propagation header longer than 16 KiB when it reads a consumed message's trace context, so a producer cannot make each message parse an arbitrarily large `baggage` or `tracestate` header.
- A broker throttle time is capped at 60 seconds. Each connection holds at most 10,000 pending requests or 128 MiB of pending request bytes; a request over either limit fails with `KafkaJSNonRetriableError`.
- Produce responses whose partitions arrive in a different order are matched to their requests with one lookup index instead of a scan per partition.
- The Docker Compose files for the test clusters publish broker ports on 127.0.0.1 only. The Kafka source archive used to build consumer group state fixtures is checked against a pinned SHA-256 digest before it is extracted.

### Performance

- Produce requests copy each record batch twice instead of five times, without zero-filling and with unchanged wire bytes. Varints encode in place and decode faster. A request's partitions compress concurrently, at most four at a time, and the first error in topic and partition order is raised as soon as everything before it has succeeded. Sockets turn off Nagle's algorithm. TLS connections reuse one secure context while the `ssl` options are unchanged.
- gzip and Zstandard payloads up to 4 KiB compress on the calling thread. Zstandard levels above 9 always use the threadpool. Synchronous decompression stops at 64 KiB of output and falls back to the threadpool.
- Idle heartbeats and commits that are not due skip promise turns in `eachMessage`. Fetch routes are reused while their inputs are unchanged, and stale or empty routes are dropped. Topic offset lookups in the cluster and admin client use maps instead of scans.
- Queued share acknowledgement flushes of one acquisition coalesce into one ShareAcknowledge request, so lock renewals no longer wait behind one flush per record. The acknowledgement ledger and share fetch loop do less offset parsing and `BigInt` conversion. The client telemetry encoder measures each message once.

### OpenTelemetry instrumentation

- `disable()` also stops producers and consumers created while the instrumentation was enabled: they pass calls straight to the client until `enable()`. A transaction span open at `disable()` still ends at its `commit()` or `abort()`, and only once.
- Message headers are left alone when the propagator injects nothing. The empty-carrier check allocates nothing, and metric attributes are shared within one operation.

### Bug fixes

- Producer sends reject invalid message, topic and header array lengths with a non-retriable error. Captured records ignore later prototype changes, preserve header holes and use buffer lengths after record conversions.
- `consumer()` and `shareConsumer()` use the client-level `retry.retries` when they set none of their own; before, and in kafkajs 2.2.4, a consumer without a `retry` option reset it to 5. This also changes how often a failing handler is called before the consumer crashes. Retries settle on unusual rejection values. Queued share lock renewals keep their eligibility after the handler decides.

### Documentation and TypeScript

- Examples in the Admin, Consuming, Producing, FAQ, introduction and 2.0 migration docs are corrected, and `types/index.d.ts` matches them. `KafkaJSMemberIdRequired`, `KafkaJSCreateTopicError` and `KafkaJSAlterPartitionReassignmentsError` accept a protocol error, an `Error` or a string, so existing callers still compile.

### Tests, benchmarks and tooling

- Pull requests from forks run on GitHub-hosted runners. Soak teardown failures fail the run. Benchmark medians of an even count use the mean of the two middle values, and the A/A control voids a session when either arm's spread is too wide. Telemetry benchmarks bound their setup and sample memory. Network emulation cleanup removes only what it added.
- Development dependencies: ESLint 10.17 with `@eslint/js` 10.0.1, Jest 30.5.2, Prettier 3.10.3, mockdate 3.0.5, and OpenTelemetry test SDKs 3.2.0 with `contrib-test-utils` 0.74.0. GitHub Actions use `actions/cache` 6 and `actions/download-artifact` 8.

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
- Fetches check CRC32C by default, bound decompression and track leader epochs and topic IDs. A leader change can trigger a position check for log truncation. Recreating a topic resets its offsets. A partition error no longer discards successful partitions in the same fetch. Fetch sessions are opt-in with `fetchSessions: true`. `maxPrefetchBatches` is reserved and has no effect in this release.

### Share groups

- The share consumer described here is not in 3.0.0; see [Removed since 3.0.0-rc.1](#removed-since-300-rc1).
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
