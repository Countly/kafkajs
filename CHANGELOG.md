# Changelog

## 3.2.0 — 2027-01-01

### Added

- `kafka.producer({ maxInFlightPerPartition })` lets an idempotent producer have up to 5 batches of one partition unacknowledged at once, still written once and in order. It accepts an integer from 1 to 5. The default is 1, which sends as before. A value above 1 asks for idempotence as `idempotent: true` does, needs `maxInFlightRequests` between that value and 5 (not `null`), and throws with `idempotent: false` or a `transactionalId`. It raises the throughput of a busy partition and uses more memory: see [the producing guide](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Producing.md#partition-throughput).

### Performance

Results against 3.1.1 and tuning advice are in the [performance guide](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md). The new [benchmarks](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md) compare 3.2.0 with other Node.js clients, and [`scripts/benchmarks/peers/`](https://github.com/Countly/kafkajs/tree/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/scripts/benchmarks/peers) lets you run a similar comparison.

- An uncompressed Produce request of version 11 to 13 is written into one buffer of its exact size, so its record batches are no longer copied into the request. In an isolated test of this change against 3.1.1, with 50 records of 10 KiB per send and version 13 on Node.js 26.15.1, the producer used about 19% less CPU per record.
- The consumer decodes the records of a batch in place, without a buffer view and a decoder for each record. In an isolated test of this change against 3.1.1, of decoding only, with the JavaScript checksum on Node.js 26.15.1, it used 8% to 19% less CPU per record. This is not the gain of a whole consumer, which the performance guide has. For both isolated tests, we inferred which commit ran because the results did not record it.
- On Node.js 26.14 and later, the CRC32C checksum of record batches uses the built-in `zlib.crc32c`. Earlier versions keep the JavaScript implementation.
- The client telemetry and SASL modules load on first use, so a client that uses neither does not load them at startup.
- Reading 1 KiB records on Node.js 26.15.1 used less resident memory than 3.1.1 with the default settings, and about 4% more with `--max-semi-space-size=16`. Memory use depends on the Node.js version and the size of V8's young generation. See [Memory](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md#memory) in the performance guide.

## 3.1.1 — 2026-12-30

This release changes documentation only. The client code is the same as in 3.1.0.

### Fixed

- The [share consumer guide](docs/ShareConsumer.md) no longer calls 3.1.0 a candidate. It now explains how to enable share groups on the brokers, and the README lists the share consumer with the other features.
- The type documentation of the share consumer's `stop()` and `disconnect()` now says that you can await them inside a handler, as 3.1.0 allows.
- The README and the [migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md) now give the retry waits that 3.1.0 uses when you set `retry.retries`: from 300 ms up to 5 seconds.
- The [known issues](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues) in the migration guide now say which of them 3.1.0 fixed.

## 3.1.0 — 2026-12-29

### Added

- `kafka.shareConsumer({ groupId })` is available on Kafka 4.2+ with share groups enabled. See the [share consumer guide](docs/ShareConsumer.md) for handler acknowledgements, renewal and shutdown.
- After npm publication, the release workflow publishes a GitHub Release with the matching changelog, tarball checksums and comparison link. Dispatches need an authorized owner to create the protected version tag if GitHub blocks the workflow.
- `.github/workflows/release.yml` now supports `workflow_dispatch` on `master` alongside pushed `v*` tags, so future npm releases can be triggered directly from GitHub Actions without local git tag scripts.
- `consumer.commitOffsets()` now accepts an optional `leaderEpoch` (integer from `-1` to `2147483647`, or `null` for `-1`) on each entry and forwards it on the wire so log-truncation validation still works after a restart.

### Fixed

- Awaiting `stop()`, `disconnect()` or `unsubscribe()` inside `eachMessage` or `eachBatch` (and `stop()` or `disconnect()` inside a share consumer handler) now resolves once the stop is accepted instead of hanging. Cleanup finishes after the handler returns; do not call `process.exit()` right after `await consumer.disconnect()` inside a handler if the last record must be committed first.
- A consumer no longer keeps sending Fetch requests without a pause to a partition's new leader while a handler is still processing a batch fetched from the old leader; the busy partition is omitted from fetches until the handler returns, then fetched immediately.
- A consumer assigned a partition that its broker has not created yet now waits 150 ms before refreshing metadata and rejoining instead of rejoining in a tight loop.
- Partition inputs given as whole-number strings (such as `'0'` from `uncommittedOffsets()`) are now normalized to numbers in `consumer.commitOffsets()`, `eachBatch`'s `commitOffsetsIfNecessary(offsets)`, `consumer.pause()` and `consumer.resume()`, and non-whole values such as `''`, `null`, `false`, `-1` or fractions are rejected with `KafkaJSNonRetriableError`.
- The share consumer now refreshes metadata when assigned partitions have no known leader, so it reads newly added partitions without a restart.
- A returning partition waits for the previous session on its broker to close. This prevents a late close from ending the replacement session and causing duplicate deliveries.
- Producer sends with an explicit `retry.retries` now start with a 300 ms retry delay and cap it at 5000 ms, giving brokers more time to elect a leader. Explicit delays still take precedence.
- A failed metadata load no longer spends a retry of a waiting send whose topics are already loaded.
- Failed SASL authentication closes the affected socket, including when a custom provider throws a connection error.
- Error classification now lives on each error in a private field. A burst of errors no longer leaves a large classification table behind.

### Performance

- The protocol encoder reuses the 16 bytes of each UUID string across clients and requests, including topic IDs in Produce and Fetch. It caches up to 4,096 distinct strings. The next new valid UUID string clears the entire cache and becomes its first entry. A separate shared buffer holds the 16 zero bytes for a null UUID.
- `admin.fetchTopicMetadata()` sends its first request immediately. It keeps the previous 50 ms wait for reads within 50 ms of creating topics or adding partitions on the same admin client.
- Repeated `admin.fetchOffsets()` calls reuse healthy coordinator connections across groups on the same broker. An admin client keeps at most 32 idle coordinator connections.
- Loading KafkaJS uses fewer V8 object transitions by deferring client implementations until their factories run.

## 3.0.1 — 2026-12-27

### Fixed

- **After an unclean leader election, the consumer no longer skips valid replacement records** in the three cases listed as a known issue of 3.0.0. A partition is now read only once its new leader has confirmed the consumer's position. A check that fails is repeated until it succeeds, for that partition only: the other partitions are read meanwhile, and one unexpected error code no longer ends the checks of all partitions. `resolveOffset` in `eachBatch` now accepts an offset in any spelling, such as `"006"` or a number.
- **A batch is no longer delivered twice when its leader moves** while a handler works on it and the client then waits for new metadata. The group's committed offset no longer goes back because of it either.
- **The consumer keeps its position in a recreated topic when a broker briefly reports the old topic id.** It no longer resets the partition again or commits a reset offset just because the new id returns. A record the handler was processing when the id changed can still be delivered again.
- **A consumer follows a moved leader while another of its partitions has no leader,** for example a topic with one replica on a broker that is down. Its other partitions keep moving. If the client reloads the broker list during a pending fetch, the consumer keeps looking for the missing leader while metadata is unavailable. A warning names the partitions that are not read, after 5 seconds and then once a minute. `subscribe()` still fails when a topic it adds has a partition without a leader.
- **A member that joins an eager group no longer crashes once** when the handler of another member runs longer than the rebalance timeout. It now waits up to 5 seconds longer than that timeout for the group's answer, so a join that gets no answer at all is also reported 5 seconds later.
- **A consumer no longer crashes with `No broker available`** when it begins to fetch while the client has lost all brokers and starts again from your `brokers` list. It loads the brokers again and reads on.
- **A consumer reads a broker that came back as soon as it knows about it.** Before, it first waited for a running fetch of another broker, up to `maxWaitTimeInMs`. While a partition has no leader, it also looks for one during such a fetch.
- **A consumer now tries a silent broker last when looking for a new group coordinator.** This lasts for 30 seconds after a request times out or until the broker answers, whichever comes first. After 30 seconds the consumer can try the same silent broker first again. This was a known issue of 3.0.0.
- **An admin client that calls only `describeGroups()` or `fetchOffsets({ groupId })` recovers after all brokers were replaced with new addresses.** The other admin calls that look up a coordinator do too. This was a known issue of 3.0.0, and KafkaJS 2.2.4 does not recover either.
- `connect()` of a producer or a consumer ends when you call `disconnect()` while the `brokers` function has not answered. It stayed pending for as long as the function did not answer. For an admin client only `disconnect({ timeout })` ends it, as in 3.0.0. A plain `admin.disconnect()` still waits for the function.
- After a lost connection or a leader change, the producer now checks the age of its metadata at the end of the retry wait. It asks again if the last refresh ended more than 100 ms earlier. After a short wait, such as 50 ms, it can still reuse that refresh and retry the old leader.
- A producer that keeps sending to partitions without a leader, for example of a topic with one replica on a broker that is down, now shares metadata requests across those partitions and sends. It asks at once, then waits 100 ms, 200 ms, 400 ms and so on, up to a second between requests while connected. This fixes a [known issue of 3.0.0](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues): retries of such sends kept asking for metadata without this shared pause. A send whose leader is back is found by the next request, and waiting for it uses up none of its retries. A leader that moved and a lost connection are still looked up at once.
- With `idempotent: false`, sends that fail shortly after each other, for example when the brokers are back after an outage, now share their metadata requests. In 3.0.0 they did not share them.
- While no broker can be reached, a send is now retried until its own [delivery deadline](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#delivery-timeout), or until its own `retry.retries` run out. In 3.0.0 many sends failed much earlier, with `KafkaJSNumberOfRetriesExceeded` after about 9 seconds or `KafkaJSLockTimeout` after 30 seconds, because loading the topic's metadata again used the retries of the client, and because sends to different topics waited for each other. When the deadline passes, the send rejects with `KafkaJSDeliveryTimeout`, with the last error as its `cause`.
- When a broker dies behind a proxy or load balancer that still accepts connections, a producer that was connected only to that broker now finds the new leaders. Before, a send failed with `KafkaJSNumberOfRetriesExceeded` once the retries of the client were used up, and the producer kept trying the dead broker until it was back.
- A send made late in a long outage no longer fails together with one made at its start. The first and last send in a batch can start at most `linger` plus five seconds apart. For delivery budgets below 50 seconds, the allowance above `linger` is 10% of the budget, rounded down to whole milliseconds. Because a batch ends at the deadline of its oldest send, a send can still end up to that much before its own deadline.
- A producer that keeps sending to a topic that does not exist now shares metadata requests for that topic. The producer waits 100 ms after the first failed load and doubles the pause after each further failure, up to a second. This fixes a [known issue of 3.0.0](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues): with automatic topic creation off, retries of such sends kept asking for metadata without this pause.
- `producer.disconnect()` no longer leaves a connection open. This fixes a [known issue of 3.0.0](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues): a send that had failed at its delivery deadline could still have work left, for example while its broker was not reachable, and this work could open a new connection while `disconnect()` closed the others. The connection then stayed open until the broker closed it, and a process that waits for its connections to close did not exit.
- **A change of the system clock no longer affects running clients.** Heartbeats, send deadlines, request timeouts and the age of metadata are now measured on a clock that only moves forward. In 3.0.0 a clock set back stopped a consumer's heartbeats, and a clock set forward could end a send early. This was a known issue of 3.0.0. OAuth token expiry still follows the system clock, because the token itself does.
  - *Your own tests:* fake timers must now also replace `performance`. Otherwise advancing the test time no longer ends a send and hardly sends heartbeats. Jest does this by default. In Vitest 2, add `'performance'` to `fakeTimers.toFake`.
  - *Suspended machines:* on Linux this clock does not count the time a machine is suspended. After it wakes up, queued sends may go out late if their delivery deadline has not passed and a broker is available.

### Added

- The consumer event [`POSITION_CHECK_DELAYED`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/InstrumentationEvents.md#consumer) and a warning say when a partition is not read because its position is still unconfirmed: after 5 seconds, then once a minute. A change of leader or a rebalance keeps the original deadline for a partition the consumer retains at the same position. A partition that leaves and comes back gets a fresh 5 seconds. *What to do:* if you see it, check the broker it names.

## 3.0.0 — 2026-12-24

This is the first stable release of `@countly/kafkajs`, a fork of KafkaJS 2.2.4 for current Kafka and Node.js versions.

- **Requirements:** Node.js 22 or later, npm 10 or later, and Apache Kafka 4.0 or later. The supported Kafka versions are 4.0–4.4.
- **Install:** `npm install @countly/kafkajs`
- **From KafkaJS 2.2.4:** read the [breaking changes](#from-kafkajs-224) below, then the [migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md) for every detail. You can [replace instances one at a time and go back the same way](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#rolling-out-and-rolling-back).
- **From a release candidate:** read [what changed since the release candidates](#from-a-release-candidate) and the [fixes since 3.0.0-rc.1](#fixed-since-300-rc1).
- **Known issues:** read the [list](#known-issues) before you upgrade. Most entries have a workaround.

No maximum scale was tested for this release.

### Breaking changes

#### From KafkaJS 2.2.4

**Installation and connections**

- The package is now `@countly/kafkajs`. *What to do:* replace the dependency and change every `require('kafkajs')` and `import … from 'kafkajs'`.
- Node.js 22 and npm 10 are the oldest supported versions; 2.2.4 ran on Node.js 14. *What to do:* upgrade Node.js first.
- Kafka 4.0 is the oldest supported version, so clusters that use ZooKeeper do not work. *What to do:* upgrade the brokers before the clients.
- Files under `src/` can no longer be imported. *What to do:* use the public API instead of paths such as `kafkajs/src/…`.
- Every address in `brokers` is checked, and an IPv6 address needs brackets. *What to do:* write `'[::1]:9092'`, and give every address a port.
- A connection attempt now has 10 seconds at first and up to 30 seconds after failures, and this includes TLS and the login. In 2.2.4 it was 1 second. *What to do:* set `connectionTimeout: 1000` if you need to fail as fast as before.
- `connectionTimeout`, `authenticationTimeout`, `sessionTimeout` and `heartbeatInterval` must be whole numbers in range, or the client throws. *What to do:* pass integers, not `0`, `null`, fractions or text. The first two still accept a number written as text.
- `maxInFlightRequests` is 5 by default; it was unlimited. A connection also holds at most 10,000 waiting requests or 128 MiB of them, and refuses more. *What to do:* limit how many admin calls you start at once. See the [request queue limit](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#limited-request-queue).
- A request that times out now closes its connection, so other requests on it can fail with `KafkaJSConnectionClosedError`. *What to do:* handle that error like a timeout; both can be retried.
- A custom `socketFactory` must return a socket that has `destroy()` and emits `drain` after `write()` returned `false`. *What to do:* check sockets that are not a plain `net.Socket` or `tls.TLSSocket`.

**Producer and transactions**

- Producers are [idempotent](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#idempotence) by default, so on some clusters `connect()` fails with an authorization error. *What to do:* grant the principal `IDEMPOTENT_WRITE` on the cluster or `WRITE` on a topic, or set `idempotent: false`.
- `acks` 0 or 1, `retries: 0`, or `maxInFlightRequests` above 5 or `null` turns idempotence off and logs a warning. *What to do:* remove these settings if you want idempotence, or set `idempotent: false` to make the choice explicit.
- If you set `retry.retries` without `retry.maxRetryTime`, a send gives up much sooner: 8 retries end after about 5.5 seconds, before Kafka may have chosen a new leader. *What to do:* remove `retries`, or also set `maxRetryTime`.
- Without `retry.retries`, a send is retried until its [delivery deadline](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#delivery-timeout), 120 seconds by default, and then rejects with `KafkaJSDeliveryTimeout`. *What to do:* handle this error. If its `outcome` is not `'unsent'`, the records may have been written.
- A producer holds at most 32 MiB of unsent records. When it is full, a send waits up to 60 seconds and then rejects with `KafkaJSBufferExhaustedError`. *What to do:* slow down and try again, or raise [`bufferMemory`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#memory).
- Records without a key stay on one partition for about 16 KiB before they move to the next. *What to do:* use `createPartitioner: Partitioners.DefaultPartitioner` to spread them as before. Records with a key go to the same partitions as before.
- `send()` and `sendBatch()` return their results sorted by topic and partition. *What to do:* match results by `topicName` and `partition`, not by position.
- A send larger than 1 MiB is split into several requests, and each partition succeeds or fails by itself, so a rejected send may have written some of its records. *What to do:* set [`maxRequestSize`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#request-size) to the broker's `message.max.bytes`, and expect duplicates if you send again.
- Sends made at the same time can share a batch and then succeed or fail together. *What to do:* if a topic's `max.message.bytes` is below 1 MiB, set `maxRequestSize` to that value or lower.
- Invalid input now rejects the send: an `acks` value Kafka does not know, a negative timestamp, or a partition that is not a valid number. 2.2.4 dropped records with an invalid partition without an error. *What to do:* correct the input or the custom partitioner.
- `producer.disconnect()` sends what is still waiting and aborts an open transaction. *What to do:* call `commit()` first, and use `disconnect({ timeout })` to limit the wait.
- A failed or refused send inside a transaction ends that transaction. *What to do:* call `abort()` and start a new one. If the error is `KafkaJSApplicationRecoverableError`, create a new producer. See [Transactions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Transactions.md).

**Consumer**

- A handler that works on one batch for longer than `maxPollInterval`, 5 minutes by default, loses its partitions, and the records are delivered again. Calling `heartbeat()` does not prevent this. *What to do:* raise [`maxPollInterval`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#options), or fetch smaller batches with `maxBytesPerPartition`.
- The rebalance timeout is 5 minutes by default; it was 60 seconds. *What to do:* set `rebalanceTimeout: 60000` while 2.2.4 members are in the group.
- The session timeout is 45 seconds by default; it was 30. *What to do:* set `sessionTimeout: 30000` if a crashed member must be replaced as fast as before.
- A consumer now uses the client's `retry.retries`, which also decides how often a failing handler is called before the consumer crashes. *What to do:* set `retry` on the consumer if it needs another value.
- After `stop()`, `disconnect()` or a crash, the handlers of the old run can no longer commit or seek: these calls fail with `CONSUMER_STOPPING`. *What to do:* restart the consumer, and create timers that commit or seek, outside the handlers.
- `commitOffsets()` rejects when it could not commit. After a lost membership the error is `KafkaJSCommitFailedError`. *What to do:* await commits before `stop()`, and do not repeat a commit after this error: the records are delivered again.
- A corrupt batch stops its partition and emits `PARTITION_HALTED`; the other partitions go on. The checksum test behind it [adds work for every batch](#known-issues). *What to do:* listen for the event and [seek past the batch](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#halted-partitions). `checkCrcs: false` turns the test off.
- When a topic is deleted and created again, the consumer starts it from `fromBeginning` and not from the old offsets. *What to do:* do not rely on offsets that survive a recreation. See [Topic recreation](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#topic-recreation).
- A deleted topic no longer crashes the consumer. *What to do:* listen for `TOPIC_METADATA_STATUS` if you used the crash to notice it.
- `subscribe()` to a missing topic, with automatic topic creation off, rejects after about 7 seconds with `KafkaJSNumberOfRetriesExceeded`. *What to do:* check `error.type`, which is still `UNKNOWN_TOPIC_OR_PARTITION`.
- A topic named next to a `RegExp` in one `subscribe()` call is no longer created. *What to do:* create it first.
- `restartOnFailure` is now asked about every crash, except when a member was fenced or lost its membership for good. *What to do:* check that yours returns what you want for errors that cannot be retried.
- `groupInstanceId` now has an effect: such a member keeps its partitions after `disconnect()` until the session timeout. *What to do:* remove the option if you had set it, or read [Static membership](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#static-membership).
- Seeks and commits refuse an offset that is not a whole number, such as `NaN`; 2.2.4 used 0 for it. `seek()` also refuses a partition such as `'0'`, which 2.2.4 ignored. *What to do:* pass offsets as you received them, and partitions as numbers.
- What a custom partition assigner returns is checked, and invalid entries fail with a `TypeError`. *What to do:* return an array with an entry for every member, also for one without partitions. See [Custom partition assigner](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#custom-partition-assigner).

**Admin client**

- Calls after `disconnect()` reject; 2.2.4 connected again by itself. *What to do:* call `connect()` first.
- Each call ends after 60 seconds with `KafkaJSTimeout`. *What to do:* raise [`apiTimeout`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#call-deadlines) for long calls.
- A change that was sent and got no usable answer is not sent again; the call rejects with `KafkaJSUnknownOutcomeError`. *What to do:* look at the current state before you repeat the call. See [Unanswered mutations](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#unanswered-mutations).
- `deleteTopicRecords()` and `alterPartitionReassignments()` refuse the whole call when one entry is invalid or listed twice. *What to do:* correct the input.
- `describeGroups()` reports a missing group with `errorCode: 69`; it was `0`. *What to do:* check for `state === 'Dead'`, which works with both versions.
- `fetchTopicMetadata()` without topics no longer waits until every partition has a leader. *What to do:* name the topics if you want to wait.

**Errors, types and OpenTelemetry**

- Some failures have a new error class, usually a subclass of the old one or with the old error as `cause`. *What to do:* check `error.type` or `error.cause` as well as the class. See [Errors and events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#errors-and-events).
- Some TypeScript declarations are stricter and can stop your code from compiling. *What to do:* see [TypeScript](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#typescript).
- `@opentelemetry/instrumentation-kafkajs` does not work with this package. *What to do:* use [`@countly/opentelemetry-instrumentation-kafkajs`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/otel/README.md), which needs Node.js 22.15 or later and `@opentelemetry/api` 1.10.x. Span and metric names are the same. The cluster id is not recorded, and the message key only with `captureMessageKey: true`.

#### From a release candidate

- **The share consumer is not in 3.0.0.** `kafka.shareConsumer()`, its types and `KafkaJSShareAcknowledgementError` are gone, because it could lose records: with a slow handler, for example, the broker could archive records that no handler ever saw. It is planned for 3.1, with the fixes. *What to do:* move the work to `kafka.consumer()`, which does not have this problem, or wait for 3.1. Do not use the share consumer of the release candidates for data that you must not lose. The [admin calls for share groups](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#describe-share-groups) stay.
- The package installs from npm. *What to do:* replace the archive or Git dependency with `npm install @countly/kafkajs@3.0.0`, and commit the new lockfile.
- In the release candidates, `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch` committed nothing and gave no error. *What to do:* if you use it with `autoCommit: false`, look at the group's offsets with `admin.fetchOffsets()` first. The first start of 3.0.0 reads again from the last offset that was really committed.
- The first send to a partition without a leader now waits for the delivery deadline, 120 seconds by default; it failed after about 16 to 24 seconds. *What to do:* set a lower `deliveryTimeout` if that is too long.
- A topic matched by a `RegExp` that disappears and comes back starts from the group's committed offset; it was always reset. *What to do:* see [Topic recreation](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#topic-recreation) for when Kafka can still hold an old offset.
- Some event fields are now declared as `null` or `undefined`, as they always could be at run time. *What to do:* search the [TypeScript part of the guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#typescript) for "If you used an earlier 3.0.0 prerelease".
- If you come from 3.0.0-rc.0, also read the changes in [3.0.0-rc.1](#300-rc1--2026-12-20).

### New

This and the next two sections compare 3.0.0 with KafkaJS 2.2.4, unless they say otherwise.

- Support for Kafka 4.0–4.4, with topic IDs, leader hints and the newer transaction protocol where the broker offers them. See [Kafka compatibility](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/KafkaCompatibility.md).
- **Producer:** [batching](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#accumulator) with `linger` and `batchSize`, `flush()`, and `disconnect({ timeout })`.
- **Producer:** built-in Snappy, Zstandard (Node.js 22.15 or later, 23.8 or later on 23.x) and LZ4 (with the optional package `lz4-napi`), and [compression levels](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#compression) for gzip and Zstandard. A codec that you register yourself still wins.
- **Producer:** [rack-aware partitioning](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#rack-aware-partitioning).
- **Transactions:** pass `consumer.groupMetadata()` to `sendOffsets()`, so that the broker can refuse offsets from a member that has left the group.
- **Consumer:** the broker-managed [group protocol](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#group-protocols) with `groupProtocol: 'consumer'`, and subscriptions by a regular expression that the broker evaluates.
- **Consumer:** [range, sticky and cooperative sticky assignment](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#partition-assigners). Changing a running group to cooperative needs [two deployments](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#cooperative-rebalancing).
- **Consumer:** [static membership](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#static-membership), [manual assignment](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#manual-assignment) with `assign()`, and [rebalance listeners](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#rebalance-listeners) that are awaited.
- **Consumer:** [`offsetReset`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#from-beginning) per topic: earliest, latest, none, or a duration such as the last day.
- **Consumer:** `assignment()`, `subscription()`, `position()`, `committed()`, `unsubscribe()` and `enforceRebalance()`. See [the consumer's getters](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#consumer-getters).
- **Consumer:** optional [fetch sessions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#fetch-sessions) with `fetchSessions: true`, which make fetch requests smaller.
- **Consumer:** detection of records that were replaced after an unclean leader election, with the event `LOG_TRUNCATION`. The [known issues](#known-issues) list where it can miss them.
- **Admin:** [incremental configuration changes](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#incremental-alter-configs), log directories, quotas, SCRAM users, delegation tokens, leader elections, cluster features, and controller removal on Kafka 4.4 or later.
- **Admin:** inspect and abort transactions, fence producers, remove group members, delete committed offsets, read the offsets of several groups at once, and manage [share group offsets](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#describe-share-groups).
- **Login:** [OAuth helpers](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/OAuth.md) that fetch and renew tokens, and [Kerberos (GSSAPI)](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#gssapi-kerberos) with the optional package `kerberos`.
- **Connections:** when all known brokers are gone, the client [starts again from your `brokers` list](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#metadata-recovery).
- **Retries:** `retry.maxTotalTime` limits the retries of a call by time. See [Default retry](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#default-retry) for the calls that use it.
- **Observability:** more [events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/InstrumentationEvents.md), such as `AUTHENTICATION_FAILURE`, `PARTITION_HALTED` and `TOPIC_RECREATED`, which are also available as Node.js diagnostics channels.
- **Observability:** optional [client telemetry](docs/ClientTelemetry.md) that sends client metrics to the broker with `enableMetricsPush: true`.
- **Observability:** an [OpenTelemetry instrumentation](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/otel/README.md) as a separate package.
- `import` has its own entry point, so every export can be imported by name.

### Changed

- The client reports itself to brokers as `countly-kafkajs` with its version.
- Connections open when they are needed and close after 9 minutes without use. `connectionsMaxIdle: 0` keeps them open.
- Records without a key go less often to partitions whose batches are waiting, for example on a slow broker.
- Consumer heartbeats run on a timer. A handler that blocks the event loop still stops them.
- Before a consumer rejoins its group in a rebalance, it waits until its running handlers have returned. Cooperative rebalancing does not need this wait.
- Automatic commits send the leader epoch, which the truncation check needs after a restart.
- The warning about the default partitioner is gone, and `KAFKAJS_NO_PARTITIONER_WARNING` has no effect.
- All messages of one `send()` share the overhead of the call. Awaiting one message per `send()` pays it for every message and keeps sends from overlapping. See [the cost of one `send()` call](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md#send-cost).
- The license is `(MIT AND Apache-2.0)`, because parts are ported from Apache Kafka.

### Fixed

#### Fixed since KafkaJS 2.2.4

- An idempotent producer with several sends to one partition at the same time no longer loses or repeats acknowledged records after a lost answer.
- A producer no longer grows without limit when it sends faster than the brokers accept.
- Sends started together to one partition are written in the order of the calls.
- An error on one partition no longer discards the records of the other partitions in the same fetch, and no longer makes the consumer rejoin its group.
- A broker outage shorter than the session timeout no longer crashes a consumer of the classic protocol, and a moved group coordinator no longer causes a rebalance.
- One unreachable broker, or a broker that joins or leaves, no longer stops fetching from the others.
- `resume()` and `seek()` take effect at once, also when all partitions were paused.
- Pausing single partitions of a paused topic no longer resumes its other partitions.
- A seek or commit made while the consumer looks up its first offsets is no longer overwritten.
- `roundRobin` gives a partition only to a member that subscribed to its topic. Before, some partitions could stay unread.
- A `read_committed` consumer no longer receives aborted records when their producer also wrote a record with a key of four zero bytes.
- A `RegExp` subscription, `listTopics()` and `describeCluster()` no longer fail because a partition of another topic has no leader.
- `createTopics()` with `waitForLeaders` no longer fails while the new topic spreads through the cluster.
- `setOffsets()` and `resetOffsets()` reject when the offsets were not stored; before, they could resolve.
- An OAuth token that the broker refuses now fails `connect()`; before, the next request failed.
- A log function that throws no longer breaks the client.

#### Fixed since 3.0.0-rc.1

- After a topic was deleted and created again, a consumer no longer ignores the offsets that other members of its group committed on the new topic. Before, it could skip or repeat records.
- `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch` commits again, as in KafkaJS 2.2.4.
- `consumer.pause()` and `consumer.resume()` no longer throw in a timer that a handler started before the consumer restarted or stopped.
- A producer keeps sending while one of its topics has a partition without a leader. Before, and in KafkaJS 2.2.4, it could stop sending to all its topics after about 5 minutes.
- A producer that always has several sends in flight no longer keeps finished sends and their records in memory.
- A broker that stops answering while its connections stay open is no longer chosen again and again for metadata. Before, a consumer could fetch nothing for minutes.
- The client no longer writes to your `sasl` object. Before, and in KafkaJS 2.2.4, a copy of it with another user name logged in with the credentials of the first.
- `listTopics()`, `describeCluster()` and `fetchTopicMetadata()` without topics work again after all brokers were replaced with new addresses.

### Security

- **Replace the old proxy example.** If your `socketFactory` is based on the proxy example of KafkaJS 2.x or of the release candidates, it does not verify the broker's certificate. *What to do:* use the [new example](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#proxy-support), and replace the passwords, tokens and keys that your clients logged in with through the old one: they may have been exposed.
- Limits protect a client from a faulty or hostile broker or record: on [response size](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#max-response-size), [decompressed data](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#decompression-bound), the number of elements in a response, login answers and broker throttle times.
- SCRAM logins check the server's nonce, iteration count and signature more strictly.
- Login errors, logs and events no longer contain text that the broker or the token server sent during a login.
- User names, passwords and OAuth values that contain the separator characters of their login message are refused before anything is sent.
- OAuth token and key files must be regular files of at most 1 MiB, and a token that the broker refuses is not used again.
- The OpenTelemetry instrumentation ignores trace headers above 16 KiB and does not record message keys unless you ask for them.

### Known issues

The [migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues) has the details for each.

#### Fix planned for 3.0.1

- **After an unclean leader election, the consumer can skip valid replacement records without a `LOG_TRUNCATION` event.** This happens when the position check at the new leader fails, when an earlier check got an unexpected error code, or when `resolveOffset` in `eachBatch` gets an offset that is not written exactly like `message.offset`. *Workaround:* call `resolveOffset(message.offset)`, keep `unclean.leader.election.enable=false`, which is Kafka's default, and do not force an unclean election by hand. Restart the consumer if it logs `Positions cannot be validated, continuing without validation`. A check that fails has no workaround in the client.
- **A recreated topic can be reset twice** when a broker that lags behind still answers with the old topic. The consumer can then skip or repeat records of that topic. *Workaround:* stop the group's consumers before you delete the topic, and start them again once every broker shows the new one.
- **A batch can be delivered twice when a leader moves** while a handler works on it, most often when another subscribed partition has no leader, for example a topic with one replica on a broker that is down. A commit can then move the group's committed offset back. It is rare, and no record is skipped. KafkaJS 2.2.4 can also repeat batches. *Workaround:* let the handler accept a repeated record. More replicas for topics with one replica, or a consumer in a group of its own for them, make it rarer.
- **A consumer does not follow a moved leader while another of its partitions has no leader,** for example a topic with one replica on a broker that is down. With the classic protocol the other partitions also stop after a while. No record is lost, and reading goes on when the broker is back. *Workaround:* give topics with one replica more replicas, or a consumer in a group of its own.
- **A producer that keeps sending to a topic that does not exist keeps asking for its metadata** while the sends are retried, when automatic topic creation is off. Sends to other topics can also time out. *Workaround:* create the topic first, and stop sending when a send fails with `UNKNOWN_TOPIC_OR_PARTITION` as its `cause`.
- **A producer that keeps sending to partitions without a leader keeps asking for metadata** while the sends are retried. No record is lost, and sends to other partitions go on. *Workaround:* give such topics more than one replica.
- **`producer.disconnect()` can leave one connection open** when a send has failed with its delivery timeout because brokers were unreachable or slow. No record is lost, but the process may not exit by itself. *Workaround:* call `process.exit()` after `disconnect()`.
- **A consumer that joins a group can crash once and restart** when the handler of another member runs longer than the rebalance timeout. This happens with eager rebalancing, which is the default. *Workaround:* none is needed, unless your `restartOnFailure` returns `false`: then start the consumer again.
- **After a burst of errors, the table in which the client classifies them can stay large.** It does not keep the errors themselves in memory. *Workaround:* limit how many sends are unsettled at once, so that fewer can fail together.
- **An admin client that calls only `describeGroups()` or `fetchOffsets({ groupId })` does not recover after all brokers were replaced with new addresses.** KafkaJS 2.2.4 does the same. *Workaround:* call `disconnect()` and `connect()`.
- **After a broker stops answering, a consumer can wait for it twice.** The search for the new group coordinator can ask the same silent broker again, which costs one more `requestTimeout` (30 seconds by default). No record is lost. *Workaround:* a lower `requestTimeout` shortens each wait.
- **A consumer of a very new topic can rejoin its group many times,** until the broker has created every partition. No record is lost or repeated. *Workaround:* none is needed. Starting the consumer a few seconds after the topic is created avoids it.
- **`consumer.pause()` and `consumer.resume()` ignore a partition given as text,** such as `partitions: ['0']`. There is no error, and nothing is paused or resumed. KafkaJS 2.2.4 does the same. *Workaround:* pass numbers, for example `Number(partition)`.

#### Other known issues

- **A handler that awaits `stop()`, `disconnect()` or `unsubscribe()` never finishes.** A fix is planned for 3.1. *Workaround:* call them [without `await`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#stop-in-handler) and return.
- **The truncation check does not cover offsets that you commit with `consumer.commitOffsets()`** after a restart, because they carry no leader epoch. *Workaround:* use automatic commits, or `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch`.
- **A change of the system clock affects running clients.** Set back, it stops a consumer's heartbeats until the clock has caught up; set forward, it can end a send early. *Workaround:* let your time service correct the clock gradually, and restart consumers after the clock was set back.
- **`alterConfigs()` can put configuration values, passwords included, into an error text** when an entry has a name or a value that is not a string, or the resource has an unknown type or no name. `incrementalAlterConfigs()` does so for such a resource. *Workaround:* check your input first, and do not log the message of this error.
- **`deleteTopics({ topics })` deletes whatever topic has that name when the broker handles the call,** also one that was just created again. *Workaround:* use `deleteTopics({ topicIds })`.
- **An offset that was already on its way when a topic was recreated can be stored for the new topic.** *Workaround:* stop everything that commits for the group before you recreate a topic, and check the offsets before you start again.
- **An admin client keeps asking for every topic whose offsets it has read.** If another client deletes such a topic, later calls fail with `UNKNOWN_TOPIC_OR_PARTITION`, as in KafkaJS 2.2.4. *Workaround:* create a new admin client.
- **`fetchTopicOffsets()` calls that run in parallel can fail with a `TypeError`** when one reads a topic for the first time, as in KafkaJS 2.2.4. *Workaround:* read each topic once, awaited, before you read in parallel.
- **After the client started again from your `brokers` list, a late answer can still send a request to the old cluster** if that cluster is reachable. *Workaround:* shut the old cluster down first, or restart the clients after you replaced it.
- **Admin calls that ask every broker in turn, such as `fetchTopicMetadata()`, can wait for a broker that stopped answering.** *Workaround:* set a lower [`apiTimeout`](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md#call-deadlines) for them, and repeat the call.
- **Checking checksums adds work to reading.** The consumer now checks every batch for damage, which KafkaJS 2.2.4 never did. The check covers the encoded bytes of a record batch from its attributes field onward, so the work grows with them, and it can reduce throughput. *Workaround:* compress in the producer, which can reduce the bytes to check if your data compresses well. `checkCrcs: false` turns the check off, but a damaged record can then reach your handler without an error, as in KafkaJS 2.2.4.
- **A consumer can stop with `No broker available` when all brokers are gone, and then restarts by itself.** It happens while the client starts again from your `brokers` list. No record is lost, but records after the last commit can be delivered again. KafkaJS 2.2.4 can also report this error if fetching starts with an empty broker list. *Workaround:* none is needed, unless your `restartOnFailure` returns `false`: then start the consumer again.
- **A consumer sends very many fetch requests while a handler is still busy with a partition whose leader has moved.** It ends when the handler returns. No record is lost, and KafkaJS 2.2.4 does the same. *Workaround:* keep handlers short, or [pause the partition](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#pause-resume) during long work.
- **A custom login (`authenticationProvider`) that throws an error can leave its connection open.** The next login attempt uses it again, so such connections do not add up. *Workaround:* call `disconnect()` on the client when its login has failed.
- **Awaiting one message per `send()` pays the overhead of a call for every message** and keeps sends from overlapping. *Workaround:* pass several messages to one `send()`, or keep a limited number of sends in flight.

### Credits

- This release builds on work by KafkaJS contributors. Pull requests #1779, #1695, #1738, #1576 and #1558 of [tulios/kafkajs](https://github.com/tulios/kafkajs/pulls) are adopted directly. From #1594, static membership uses the part that passes `groupInstanceId` from the consumer to the group requests. The request queue fix is informed by #1755, #1768, #1667 and #1572. Thank you to their authors.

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
See [Pre-releases](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/PreReleases.md) for the GitHub package and the [migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md) for the full upgrade checklist and [known issues](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues).

### Installation and compatibility

- **Requires Node.js 22+ and Apache Kafka 4.0+ (KRaft).** The client negotiates API versions with each broker and supports Kafka 4.4, including cluster and node identity checks by default.
- Change imports to `@countly/kafkajs`. CommonJS and ESM have dedicated entry points. The package exports map blocks deep imports into `src/`. The client identifies itself to brokers as `countly-kafkajs`.
- TypeScript declarations cover the new APIs, events and errors. Review [type changes](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#typescript) when upgrading custom assigners, partitioners and mocks.
- The package license is now `(MIT AND Apache-2.0)` to account for code ported from Apache Kafka.

### Producing and delivery

- **Producers are idempotent by default.** Use `acks: -1`, at least one retry and at most five in-flight requests. Disabling retries or allowing more than five in-flight requests disables implicit idempotence and fails configuration when idempotence is required. Transactional producers always require it.
- Sends can share a batch and retry independently by partition. Keyless records use sticky, adaptive partitioning by default. Review [partitioning and result ordering](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#producer) if you depend on the old distribution or metadata order.
- The defaults are 120 seconds for `deliveryTimeout`, 32 MiB for `bufferMemory`, 60 seconds for `maxBlockMs` and 1 MiB for `maxRequestSize`. The delivery deadline includes batching, producer initialization and retries. Buffer pressure can reject sends with `KafkaJSBufferExhaustedError`.
- Check the `outcome` on delivery timeouts and producer closure. An `unknown` outcome means the broker may have received the record. A written `acks: 0` request that times out or loses its connection is never resent. An unwritten request can still retry.
- [Producers](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md) support `flush({ timeout })`, bounded disconnect, rack-aware routing and configurable gzip and Zstandard levels. Snappy is built in. LZ4 requires the optional `lz4-napi` dependency and Zstandard requires support in `node:zlib`. Custom codec registrations take precedence.

### Transactions

- [Transactions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Transactions.md) support transaction version 2 and distinguish abortable, fatal and pending outcomes. Commit and abort wait for outstanding sends and offset updates. If a commit is pending, retry `commit()` on the same transaction. Aborting could conflict with a commit that already succeeded.
- Pass `consumer.groupMetadata()` as `consumerGroupMetadata` to `sendOffsets()` so the broker can fence stale group members. On capable brokers, offset commits use known topic IDs. The shared offset cache updates only after a confirmed commit.
- The producer keeps its transaction coordinator and the coordinators for the 32 most recently used `sendOffsets` groups. Dedicated connections use the host and port returned by FindCoordinator. Groups on the same coordinator share a connection. Moving one coordinator leaves the others intact.
- **A dropped cached connection triggers fresh discovery before the next request, without spending a producer retry on reconnecting to the old address.** FindCoordinator uses the client's discovery retries. Once it finds an address, setup gets one attempt. A retriable setup failure returns to the producer's retry policy, and the next attempt starts with a fresh lookup. A connection error, request timeout, `NOT_COORDINATOR` or `COORDINATOR_NOT_AVAILABLE` during a request also invalidates that coordinator.

### Consumer groups and offsets

- Classic groups with round-robin assignment remain the default. [Consumers](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md) can opt into the broker-managed consumer protocol (`groupProtocol: 'consumer'`), broker-side regex subscriptions, static membership, manual assignment, rebalance listeners and per-subscription offset reset policies.
- Classic groups gain range, sticky and cooperative sticky assignment. Follow the [two-stage cooperative rollout](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#consumer). Retained partitions can keep delivering during a cooperative rebalance. Automatic commits defer until the new assignment applies, and explicit commits can wait for SyncGroup. Stale commits fail with `KafkaJSCommitFailedError`.
- Background heartbeats cannot extend the processing deadline. The default `maxPollInterval` and rebalance timeout are five minutes. A slow handler can lose its partitions. Review `disconnect({ leaveGroup })` when using static membership.
- `consumer.seek()` accepts safe-integer numbers, bigints, objects with a bigint `value`, and decimal integer strings. Valid offsets are 0 through 9223372036854775807 plus the sentinels `-1` and `-2`. Invalid inputs throw `KafkaJSNonRetriableError` before changing state. Use strings or bigints above `Number.MAX_SAFE_INTEGER`.
- Fetches check CRC32C by default, bound decompression and track leader epochs and topic IDs. A leader change can trigger a position check for log truncation. Recreating a topic resets its offsets. A partition error no longer discards successful partitions in the same fetch. Fetch sessions are opt-in with `fetchSessions: true`. `maxPrefetchBatches` is reserved and has no effect in this release.

### Share groups

- The share consumer described here is not in 3.0.0; see [From a release candidate](#from-a-release-candidate).
- Share groups require Kafka 4.2+ with share groups enabled. [`kafka.shareConsumer()`](docs/ShareConsumer.md) supports message and batch handlers, implicit or explicit acknowledgements, lock renewal and delivery counts. Accept, release or reject individual records. In implicit mode, a successful return accepts undecided records and a thrown error releases them.
- Share consumers filter assignments to subscribed topics and enforce `record_limit` before delivery. The per-node decompression budget (`maxDecompressedBatchBytes`) defaults to 64 MiB.
- Large responses decode in parts. Records whose locks expire before decoding are skipped for redelivery. Admin APIs describe share groups and list, alter or delete their offsets.

### Connections and authentication

- Connections open on demand and negotiate their own API versions. A single setup deadline covers TCP, TLS, ApiVersions and SASL. The default initial connection timeout is 10 seconds. Idle connections close after nine minutes by default.
- Reconnect backoff and authentication failures are tracked per address. Discovery can return to the bootstrap list when all known brokers are unreachable. Use bracketed IPv6 addresses and review [DNS, timeout and recovery settings](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md).
- Socket writes wait for drain under backpressure. A request timeout closes the connection and fails queued and in-flight work. Malformed or oversized responses close the connection. The default `maxResponseSize` is 100 MiB.
- Authentication adds OAuth bearer token helpers and optional GSSAPI through the `kerberos` peer. SCRAM validates server parameters more strictly. An unsupported SASL mechanism now raises `KafkaJSSASLAuthenticationError`.

### Administration

- [Admin APIs](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md) add incremental configuration changes, replica and log directory management, quotas, SCRAM credentials, leader elections, feature updates, transaction inspection, producer fencing and controller removal on Kafka 4.4+.
- List and describe classic and consumer groups, remove members, delete offsets and fetch offsets across groups. Topic metadata can use DescribeTopicPartitions. Configure `apiTimeout` per client or call and bound shutdown with `disconnect({ timeout })`.
- Multi-item operations validate response coverage and preserve settled results across retries. For example, `deleteGroups()` retries only groups still loading on the coordinator. Review [admin response and error changes](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#admin) before upgrading.

### Errors and observability

- `retry.maxTotalTime` bounds retries by elapsed time. Exhausted coordinator discovery can surface `KafkaJSNumberOfRetriesExceeded` or `KafkaJSDeliveryTimeout`. Inspect the cause for the original failure. See [errors and events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#errors-and-events).
- [Instrumentation events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/InstrumentationEvents.md) are also available through Node.js diagnostics channels. New signals cover producer initialization, authentication failures, rebootstrap, topic recreation, log truncation and halted partitions. The companion [OpenTelemetry instrumentation](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/otel/README.md) targets this fork.
- [Client telemetry](docs/ClientTelemetry.md) adds numeric snapshots and opt-in broker metrics push with `enableMetricsPush: true`. Push uses a dedicated connection, follows broker subscriptions and waits for pending metadata discovery before choosing a broker.
