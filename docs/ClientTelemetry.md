---
id: client-telemetry
title: Client Telemetry
---

## Protocol codecs

GetTelemetrySubscriptions (71) and PushTelemetry (72) implement flexible version 0,
including request header version 2 and response header version 1. Their structured
request and response vectors record independent bytes and literal fields.

Runtime use requires both telemetry APIs and a working broker exporter. A broker
version number alone does not establish telemetry support. The options and methods below enable the subscription loop and numeric registration API.
See [Testing](Testing.md#telemetry-wire-evidence) for the broker-free wire checks.

## Numeric metric model

Producer, ordinary consumer, admin and ShareConsumer each expose the methods below
and own independent numeric state; ShareConsumer uses the consumer names.

| Name | Type | Unit | Measurement |
|---|---|---|---|
| `org.apache.kafka.producer.connection.creation.total` | monotonic Sum | `1` | Successful normal physical socket establishments; no attributes. |
| `org.apache.kafka.producer.node.request.latency.avg` | Gauge | `ms` | Mean completed-response RTT since the previous written sample; node_id. |
| `org.apache.kafka.producer.node.request.latency.max` | Gauge | `ms` | Maximum over the same window; node_id. |
| `org.apache.kafka.consumer.connection.creation.total` | monotonic Sum | `1` | Successful normal physical socket establishments; no attributes. |
| `org.apache.kafka.consumer.node.request.latency.avg` | Gauge | `ms` | Mean completed-response RTT since the previous written sample; node_id. |
| `org.apache.kafka.consumer.node.request.latency.max` | Gauge | `ms` | Maximum over the same window; node_id. |
| `org.apache.kafka.admin.connection.creation.total` | monotonic Sum | `1` | Successful normal physical socket establishments; no attributes. |
| `org.apache.kafka.admin.node.request.latency.avg` | Gauge | `ms` | Mean completed-response RTT since the previous written sample; node_id. |
| `org.apache.kafka.admin.node.request.latency.max` | Gauge | `ms` | Maximum over the same window; node_id. |

The six producer and consumer templates are the required standard set. The three
admin names are explicit extensions. Node IDs are decimal broker IDs; unknown nodes
omit the latency points. No endpoint, topic, record, header, correlation ID or secret
is a metric label. A collector retains at most 64 current node slots (129 built-in
series) and 128 custom series, for 257 series in total. Node overflow retires a slot;
late responses cannot relabel a retired slot. A logical connect that reuses a socket
adds no connection. Dedicated telemetry traffic is excluded from observation.

A singleton `['*']` selects all metric names. `['']` also matches all names by prefix.
Other lists are case-sensitive literal prefixes: a star inside a mixed list has no
wildcard meaning. An empty selection pauses RTT collection while retaining normal
physical connection totals and registered descriptions.

DELTA Sum values cover the interval since the last actual included write. The first
sample may cover metric origin. CUMULATIVE Sum values retain the lifetime total.
Changing from cumulative to delta starts at the accepted subscription boundary;
changing back uses the original cumulative total. An omitted or unsent point does
not advance its baseline. A written point advances before the broker response;
response loss or rejection does not replay it. Latency snapshots swap windows so
later observations survive, and abandonment merges unsent windows back. Observed
zero gauges remain visible; a latency gauge without a sample is omitted.

Sum values are nonnegative BigInts through 9223372036854775807; timestamps use exact
unsigned 64-bit nanoseconds. Gauges use finite Numbers. No absolute nanosecond time
or Sum passes through Number. Resource attributes are limited to applicable nonempty
client_rack, group_id, group_instance_id, group_member_id and transactional_id.
ShareConsumer omits group_instance_id; admin omits group and transaction fields.
Strings over 512 UTF-8 bytes are omitted intact and counted as dropped attributes.
Client identity and software context supplied by the broker are not duplicated.

### Numeric snapshot registration

Registration stores an explicit value; it invokes no callback, Promise or OTel SDK.
A custom name is case-preserved ASCII, contains a dot and matches
`^[A-Za-z][A-Za-z0-9_.]{0,199}$`; `org.apache.kafka.` is reserved. A Gauge accepts a
finite Number, including negative, fractional and zero values. A Sum accepts a
nonnegative monotonic BigInt. Re-registering the same name and sorted string
attributes updates one series. Decreasing a Sum or changing a name's type/unit is
invalid until all series of that name are unregistered. Unregister before resetting
a Sum. A new registration after removal gets a fresh metric lifetime even when its
value and clock equal the old registration.

The default unit is `1`; explicit units contain 1–16 printable ASCII bytes. A custom
identity has at most eight own enumerable string attributes with 1–63 byte identifier
keys and 0–256 UTF-8 byte values. Identity/resource names are reserved, including
node_id, principal, client_id, client_instance_id and broker software/source names.
Metadata is copied during the synchronous validated call, at most 4096 bytes per
descriptor and 512 KiB total; invalid input leaves storage unchanged. Throwing getters
produce a fixed configuration error, and sampling never reads them again. At the
128-series limit an existing identity can update; a new identity is refused.
Unregistration of an absent valid identity is a no-op. Unregistration invalidates an
unsent snapshot; an already written sample cannot be retracted. Descriptions survive
explicit disconnect/reconnect while transient snapshots and latency windows clear.

All four returned client kinds expose numeric registration methods. Existing
instrumentation and the optional OTel package remain available for application
metrics; no callback equivalence or SDK bridge is claimed here.

### Optional standard templates excluded in this release

Each template below has its own release disposition. Required connection and latency
templates remain implemented.

| Standard metric suffix after `org.apache.kafka.` | Disposition and reason |
|---|---|
| `producer.connection.creation.rate` | excluded in this release: cumulative connection total lets the receiver calculate rate; a JS sampled rate would add a window convention. |
| `consumer.connection.creation.rate` | excluded in this release: cumulative connection total lets the receiver calculate rate; a JS sampled rate would add a window convention. |
| `producer.produce.throttle.time.avg` | excluded in this release: existing REQUEST payload has no throttle duration (`src/network/requestQueue/socketRequest.js:128–140`); no producer-response expansion for this optional metric. |
| `producer.produce.throttle.time.max` | excluded in this release: the same missing throttle measurement cannot honestly supply a maximum. |
| `producer.record.queue.time.avg` | excluded in this release: pending request duration is not record accumulator residence (`src/network/requestQueue/socketRequest.js:88–90`); no false equivalent. |
| `producer.record.queue.time.max` | excluded in this release: request pending time likewise cannot supply maximum record accumulator residence. |
| `consumer.poll.idle.ratio.avg` | excluded in this release: push callbacks have no Java application `poll()` boundary; callback gaps measure a different property. |
| `consumer.coordinator.commit.latency.avg` | excluded in this release: network RTT is not the full coordinator commit measurement; ordinary-consumer lifecycle owns cadence and hooks. |
| `consumer.coordinator.commit.latency.max` | excluded in this release: network RTT likewise does not establish maximum coordinator commit latency. |
| `consumer.coordinator.assigned.partitions` | excluded in this release: a new metric lifetime across classic/consumer/manual/share modes is unspecified; existing assignment surfaces remain available on the existing consumer APIs. |
| `consumer.coordinator.rebalance.latency.avg` | excluded in this release: ordinary GROUP_JOIN duration is not the share assignment/acknowledgement lifecycle. |
| `consumer.coordinator.rebalance.latency.max` | excluded in this release: ordinary GROUP_JOIN does not establish a common maximum for those lifecycles. |
| `consumer.coordinator.rebalance.latency.total` | excluded in this release: ordinary GROUP_JOIN does not establish a common lifetime total for those lifecycles. |
| `consumer.fetch.manager.fetch.latency.avg` | excluded in this release: full fetch handling/decode latency differs from request RTT; required per-node RTT already diagnoses transport latency. |
| `consumer.fetch.manager.fetch.latency.max` | excluded in this release: request RTT likewise is not maximum full fetch handling/decode latency. |

## OTLP payload bounds and compression

The internal writer emits only OTLP MetricsData numeric Gauge and Sum messages.
It has no runtime protobuf or OTel SDK dependency. A zero-valued point remains a
point; a selection with no points produces a zero-byte blob. Sum values remain exact
signed 64-bit integers; timestamps are unsigned 64-bit nanoseconds. Neither passes
through a JavaScript Number. Point order is deterministic and equal-name aggregates
share one Metric. Oversize resource values are omitted intact, with the resource
dropped-attribute count retained.

The default and hard local raw-body bound is 1048576 bytes (1 MiB). Both raw protobuf
and transmitted Metrics bytes must fit the smaller positive local, broker and
temporary size-penalty limits. Whole points are retained in this priority: connection
Sum, average/maximum pairs in numeric node order, then canonical custom identities.
Fitting never splits a point, an attribute or a node pair, and never creates another
push within the interval. A tiny cap may omit every point and send a zero-byte blob.
The RPC framing is separate from the broker's Metrics-byte bound.

Above 1000 raw bytes, available built-in ZSTD or GZIP is selected in broker preference
order. At 1000 bytes or below the payload uses NONE. Unknown, duplicate, Snappy and
LZ4 entries do not invoke custom codecs. NONE is always available. A failed built-in
is suppressed for the current transport; a new transport resets that suppression.
Compression that exceeds the transmitted limit falls back to the already fitting
raw body. Producer compression registrations are unchanged.

Encoding and fitting do not advance metric baselines. Only included identities at
an authorized socket write advance them; response loss or rejection does not replay
already written data. Omitted or unsent points retain their unsent baseline. Metrics
are best effort and a rejected written sample can therefore be absent from a later
delta. Omission counts are local diagnostics, with at most one sanitized warning per
subscription revision. The options below configure these bounds on each returned client.

## Subscription transport and recovery

The subscription engine uses one dedicated broker socket per enabled client. It
inherits TLS, SASL and the socket factory, authenticates separately, and keeps its
queue, throttling and failure state separate from foreground operations. It sends no
request on any application connection. It picks from the current connected broker
advertisements, or, while only the bootstrap connection is up, from that connection's
address and negotiated versions; it requires version 0 of both telemetry APIs, then
negotiates again on the dedicated socket and completes a successful Get. While no broker
is known and a Metadata request of the client is unanswered, it does not use the
bootstrap address: it waits for the answer, which names the brokers it opens on instead,
and a request that ends without naming one lets it use the bootstrap address. It stays on
that broker until the dedicated socket fails or Metadata moves or drops that broker;
a dedicated socket to the bootstrap address is left on the first Metadata answer that
lists brokers, after a request already under way on it finishes (an open completes, a
written Get or push takes its answer, nothing new is written). The client instance ID and
subscription are kept across a move: a Get,
or a push not yet written, runs again at once on a current broker, and a push already
written is followed by the next one after the push interval. When no listed broker is
connected, telemetry stays idle until the application connects one. While it holds a
subscription and has no socket, telemetry opens its dedicated socket to a listed broker
as soon as the application connects one, while it is idle between successful requests.
It sends nothing on that socket until its next request is due, and its push schedule
does not change. After a failed request it waits for its backoff instead. If that open
fails, telemetry keeps running and its next scheduled request opens a socket as usual;
a broker that lacks the telemetry APIs is not tried again while Metadata lists it.
A missing exporter leaves telemetry dormant. A successful Get with no matching
CLIENT_METRICS resource keeps its UUID and polls without sending Push requests.
Telemetry remains opt-in through the public factory options below.

Each accepted Get replaces filters, codecs, cap, interval and temporality together.
The first Get uses a zero UUID until a current successful response assigns one; all
later Gets retain that ID. Subscription IDs are opaque signed integers. An empty
requested list polls; a nonempty list with no matching points sends a zero-byte
Metrics blob using no compression. A single `*` selects all; mixed lists are literal
case-sensitive prefixes, including an empty prefix.

The first Push waits 0.5 to 1.5 intervals. Subsequent Pushes and empty polls wait
from completion and respect the broker throttle. Nonpositive intervals use 300000 ms;
positive intervals below 100 ms are clamped to 100 ms for local resource safety.
Large delays use stepped timers, and a delayed callback never causes catch-up Pushes.
Each setup, serialization and RPC attempt has a 30000 ms local cap. The dedicated
queue enforces a 5000 ms response timeout and one in-flight request even when
foreground request-timeout enforcement is disabled. Response frames are limited to
65536 bytes or the configured smaller frame limit. Metadata is bounded before
array allocation: 128 codecs, 256 prefixes, 256 UTF-8 bytes per prefix, and 16384
aggregate prefix bytes.

| Result | Isolated next action |
|---|---|
| Success | Install a complete Get replacement or schedule the next normal Push. |
| 117 or 76 from Push | One immediate Get subject to throttle; repeated recovery before a successful Push backs off. A rejected codec stays suppressed if the refreshed list repeats it. |
| 117 or 76 from Get | Back off without recursive Get. |
| 118 | Halve the effective payload budget to at least one byte; wait interval and throttle, then Get. A larger refreshed cap cannot clear the penalty before a successful Push. |
| 89 | Wait at least interval and throttle, then Get. |
| 35 | Refuse this endpoint advertisement revision; switch only to an already-known eligible candidate after backoff, otherwise become dormant. |
| Retriable transport or local deadline | Retire only the dedicated socket and back off from 1000 ms exponentially, with 0.8–1.2 jitter and a final 30000 ms cap, then Get with the retained UUID. |
| 42, 87, unknown code, malformed success or non-retriable authentication failure | Stop this object's telemetry and leave foreground operation outcomes unchanged. |

A public reconnect after a terminating attempt keeps the accepted UUID and uses a
new socket. Its stream remains provisional until a successful normal Push. If that
provisional Push receives 42, one corrective retirement, backoff, nonzero-ID Get
and additional normal Push is permitted. The allowance is consumed before this
work; successful Gets and codec refreshes cannot refill it. A second 42 stops
telemetry. Established streams have no such exception. Closing a provisional
stream skips another terminating Push.

Metric baselines advance only at the authorized socket-write boundary, for the
complete points actually included. A later rejection or lost response does not
rewind a written sample. Unsent work preserves eligible sums and windows. Omitted
points are counted locally, with one fixed warning per subscription revision.
Diagnostics contain fixed text and never expose raw broker messages, metric
values, credentials, payloads or application causes.

Authentication uses one persistent client-owned shell for the entire mechanism,
including built-in OAuth token retrieval and custom providers. Retiring a socket
cancels its local wait but does not free the shell until the underlying work
settles. A later ordinary request captures its own authority for renewal, including
all internal SASL writes and readiness publication. It cannot inherit an expired
opening request or adopt a newer request midway through authentication.

The terminating Push itself never dials or starts authentication,
and close starts no connection. An open that telemetry began before close
may still finish, within the close budget, and carry the final; this is best
effort. If it does not finish in time, no final is sent and the socket is closed.
If authentication is due at preparation or becomes due while the final waits in
the queue, the final is abandoned and only its captured transport is retired.
An already-authenticated final can write once within the original close budget.

## Configuration and public methods

Broker client metrics (KIP-714) are available with `enableMetricsPush: true`; the default remains false. Kafka-wide defaults can be overridden on producer, consumer, admin and share consumer.

| Option | Kafka default | Per-client override | Validation |
|---|---|---|---|
| `enableMetricsPush` | `false` | Explicit `true` or `false` wins; omitted/undefined inherits. | Boolean only; null and coercible values reject. |
| `telemetryMaxBytes` | `1048576` | Explicit byte limit wins; omitted/undefined inherits. | Integer 1..1048576, even when telemetry is disabled. |

Both options are copied and validated at construction/factory entry. Invalid values or throwing option accessors produce `KafkaJSInvalidConfigurationError` before core or telemetry objects are constructed. Changing the original options later cannot enable traffic or change the limits. `telemetryMaxBytes` is independent of consumer fetch limits and response/decompression caps.

Enabling broker telemetry can open one additional broker connection per client and send GetTelemetrySubscriptions/PushTelemetry traffic. Unsupported brokers quietly leave foreground operations usable.

Budget for that dedicated connection's TLS/SASL authentication and interval requests. A missing exporter differs from a valid empty subscription: the latter keeps polling without pushes. Explicit false disables the additional connection and all telemetry collection.

```js
const { Kafka, KafkaJSTelemetryError } = require('@countly/kafkajs')
const kafka = new Kafka({
  brokers: ['localhost:9092'],
  enableMetricsPush: true,
  telemetryMaxBytes: 1048576,
})
const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'orders', enableMetricsPush: false })
const admin = kafka.admin({ enableMetricsPush: true, telemetryMaxBytes: 4096 })
const share = kafka.shareConsumer({ groupId: 'workers', enableMetricsPush: true })
await producer.connect()
try {
  const id = await producer.clientInstanceId({ timeout: 60000 })
  console.log(id)
} catch (error) {
  if (!(error instanceof KafkaJSTelemetryError)) throw error
  console.log(error.reason)
}
```

Each client exposes an asynchronous stable `clientInstanceId({ timeout })`; disabled/unsupported/closed/unavailable calls reject with `KafkaJSTelemetryError`.

The getter is available on producer, consumer, admin and share consumer, and is absent from the Kafka factory and transaction handles. It returns a lowercase canonical UUID belonging to that returned object. Siblings have independent IDs even with the same client ID, group or transaction ID. It never enables telemetry, connects, starts a stopped loop or resets a lifecycle.

Omitted options or timeout use 60000 ms. Timeout is an integer 0..2147483647; 0 is cached-only. Invalid options, including null, arrays, signal strings and throwing accessors, return a rejected Promise with `KafkaJSInvalidConfigurationError`; the call never throws synchronously. Validation precedes state checks. After validation: disabled wins; then a cached ID resolves even while closed, suspended or stopped; otherwise closed rejects `closed`, suspended or not foreground connected rejects `not-connected`, established unsupported rejects `unsupported`, and a fatally stopped telemetry stream rejects `stopped`. Eligible uncached callers wait independently and can reject `timeout`; a 65th concurrent waiter rejects `limit`. There are at most 64 waiters and one earliest-deadline timer. Expiry detaches only that caller and does not cancel the shared Get.

`KafkaJSTelemetryError` extends `KafkaJSNonRetriableError`. Its readonly `reason` is one of `disabled`, `not-connected`, `closed`, `unsupported`, `timeout`, `stopped` or `limit`; `apiKey` is optional. It does not indicate a producer-fatal or abortable transaction. Retrying a getter after a timeout is allowed. Only the error class is a runtime export; import types and the error from the root entry point. CommonJS, ESM named/default imports and the supported package alias use the same error constructor within their module instance. Internal telemetry modules have no exported deep paths.

### Registration on returned clients

Applications may register/unregister finite numeric Gauge and monotonic BigInt Sum snapshots for broker subscriptions.

```js
producer.registerMetricForSubscription({ name: 'com.example.queue.depth', type: 'gauge', value: 3 })
producer.registerMetricForSubscription({ name: 'com.example.processed.total', type: 'sum', value: 5n })
producer.registerMetricForSubscription({ name: 'com.example.processed.total', type: 'sum', value: 8n })
producer.unregisterMetricFromSubscription({ name: 'com.example.queue.depth' })
```

The methods are synchronous and return void. They work on all four kinds. Registering while disabled throws telemetry `disabled`; unregistering an absent valid identity remains a no-op while disabled. Enabled registration stores bounded values before connect, after disconnect and while stopped; it opens no socket, restarts no machine, and survives explicit reconnect. Invalid descriptors throw `KafkaJSInvalidConfigurationError` before mutation. No callback or OTel SDK is sampled. Use existing instrumentation or optional OTel instead if you do not want to register broker metrics.

Telemetry buffers, metric identities, labels and timers have fixed bounds; `telemetryMaxBytes` may lower the 1 MiB default. Small limits may omit metrics or send an empty blob.

At most 64 node slots and 128 custom series are retained. The 65th ID waiter's refusal is independent of those series limits. Both raw and transmitted bytes respect the smaller local/broker maximum. Custom overflow explicitly rejects; there is no unbounded setting. Lost or rejected written samples may be absent from subsequent deltas. Intervals below 100 ms clamp locally to 100 ms. Lower `telemetryMaxBytes` or disable telemetry to reduce resource/traffic costs; existing response and decompression limits are unchanged.

### Resource disclosure and lifecycle

Telemetry includes only applicable rack/group/static-member/current-member/transaction identity attributes, library scope/version and per-node metric labels.

The whitelist is `client_rack`, `group_id`, `group_instance_id`, `group_member_id`, `transactional_id`. Consumer without a group omits all group fields; ShareConsumer has no ordinary static-member field; admin omits group and transaction fields. Current membership comes from the lifecycle owner, with issued revision checks. Values over 512 UTF-8 bytes are omitted intact and increase `dropped_attributes_count`. Scope name is `countly-kafkajs`, with the package version. Node IDs label the destination broker's RTT, separately from broker exporter context. Credentials, records, headers, arbitrary options, environment and principal are never collected. Treat group/transaction identities as information disclosed to the configured receiver. Disable telemetry to opt out of the standard attributes; no per-attribute opt-out is added.

Disconnect sends a best-effort terminating telemetry push on an active connected subscription, for at most 1000 ms within the existing close budget; timeout0 sends no final. The push uses telemetry's own socket when it is open, or when an open that began before close finishes within that budget. A client that closes while no listed broker is connected, before its first successful Get, or while telemetry's socket cannot finish opening in time, sends no final.

Telemetry cleanup starts concurrently with core draining, under the first valid inherited close deadline. It never reserves or subtracts core drain time or changes the original close result/error. Existing close overloads, signal callbacks and natural/unbounded core behavior remain as documented for each client; no new disconnect timeout option is introduced. Use `disconnect({ timeout: 0 })` only on a client whose inherited close supports it, or disable telemetry, to omit the final.

A final never starts a connection, an authentication, a Get or a retry. Public reconnect retains UUID and registrations and uses nonzero-ID Get; the first successful normal Push establishes the reopened stream. Only its first provisional Push 42 permits one corrective retirement/backoff/Get/additional normal Push. Get cannot replenish this allowance; a second 42 or other fatal result stops only telemetry. No UUID rotation, terminating resend or foreground reconnect is authorized. A provisional close skips another final.

Internal consumer/share crash cleanup suspends telemetry without a final. Expired uncached waiters reject `timeout`, remaining pending waiters reject `not-connected`, and none transfer to a replacement lifecycle. Ordinary transport retry preserves waiter deadlines. `stop()` alone keeps connected telemetry active. Seek, rejoin, topic recreation and reassignment retain the UUID. Existing instrumentation events and diagnostics channels keep their names and payloads; broker telemetry is distinct from the optional OTel integration.

## Broker reporter fixture

The test reporter implements Kafka's MetricsReporter and ClientTelemetryExporterProvider and independently decodes OTLP v1.9.0. Its pinned source, build provenance, jar and toolchain identities are recorded in `scripts/e2e/telemetry/fixtures/manifest.json`; the six retained reporter and Java client jars are committed as checksum-pinned test fixtures and verified offline before startup. CI never rebuilds these jars; source building remains historical provenance. The fixture and jars stay out of the npm tarball. The single configured compose file installs the matching jar on every broker with a 4096-byte telemetry cap. Host clients follow Metadata to the published plaintext endpoints on ports 19092, 19095 and 19098; the test socket selects IPv4 for those loopback listeners. This is fixture setup, with no change to the library socket defaults.

Create the test subscription through the public CLIENT_METRICS configuration-resource APIs with `metrics=org.apache.kafka.`, `interval.ms=1000` and an anchored match for the test client IDs. The four public client kinds must produce distinct stable instance IDs and independently decoded accepted pushes. The exporter must report push-interval context 1000. A successful handshake with no matching resource is different from a broker without the exporter; a zero-byte payload is proved on the wire because it need not reach the exporter.

The test-only export reader joins all three broker sinks by UUID and a separate sequence cursor for each node. The observer matches full independently decoded Push data to the sink hash, node and successful response. A truncated detail record cannot prove every value. Bounded sink overflow and missing or mismatched evidence fail the fixture. Helper admins disable telemetry, and cleanup verifies resource deletion, natural client and child close and removal of the project resources. The fixture and observer add no client runtime dependency or behavior when telemetry is disabled. See the fixture README and Testing guide for exact tooling and cleanup requirements.

Ephemeral CI uses a unique project with empty container/network/volume preflight, bounded steps and `down -v --remove-orphans`, followed by removal proof and an uploaded ownership receipt. Both configured and base lanes verify stamped evidence before teardown; mounted reporter verification belongs only to the configured lane. Full decoded JSON and raw/transmitted bytes are archived by relative path, size and digest with the exact normal request arithmetic and cleanup ledger. The reporter lane selects two top-level cases; the base lane selects its single no-plugin case.

## Lifecycle and observation checks

Telemetry work belongs to the connection episode that created it. Disconnect invalidates ordinary telemetry work immediately. An eligible captured close may send one final push on its already connected telemetry socket, within the original remaining close budget and the telemetry limit of 1000 ms. A zero close budget sends no final push. This best-effort attempt has no delivery guarantee and does not reconnect or retry.

An explicit reconnect keeps the accepted client instance ID and uses fresh local authority. A successful subscription response alone does not establish a reopened stream; the normal push must succeed. Telemetry observers, encoders, codecs and loggers do not change foreground results, rejections or handler invocation counts. The lifecycle checks include late callbacks and repeated identity values. Application rebalance-hook failures retain their documented behavior.

## Performance evidence

Telemetry is opt-in through `enableMetricsPush`. Benchmark evidence compares disabled observation with the accepted previous snapshot and enabled observation with the same candidate's disabled arm. Serialization uses production-validated descriptors and the configured byte cap. Reports contain actual encoded byte lengths, complete point identities and any omissions; the configured cap is not an expected payload size.

The public producer, consumer, admin and share-consumer clients deliver telemetry; see the lifecycle checks above. Its CPU, latency and throughput overhead is reported by the benchmark report, not gated; its memory bounds are gated (see [Resource bounds and natural shutdown](#resource-bounds-and-natural-shutdown)): `.github/workflows/bench.yml` runs the telemetry request, payload and delivery rows, and no threshold fails a build or a release on those numbers.

The benchmark suite uses separate request, serialization and delivery workloads. It keeps message counts separate from batch callbacks and actual delivery-gap samples. Noise controls, full identity checks and same-path overhead controls must pass before a measured comparison is valid. The driver spec checks correctness without asserting elapsed-time limits. See the Testing guide for session evidence and CI execution. No measured tuning recommendation follows from a broker-free test pass.

## Configured checks and Java interoperability

Telemetry remains disabled unless enableMetricsPush is true. The configured
reporter fixture exercises subscription replacement, literal prefix selection,
empty polling, custom numeric snapshots and bounded compressed payloads.
An empty matching subscription and a broker without an exporter are different
conditions. A nonmatching prefix can send a zero-byte Push with no export row;
an empty requested list polls without Push. Wire evidence distinguishes them.

| Designated fixture | Evidence required |
|---|---|
| Configured Kafka 4.4.0 and 4.2.2 | Accepted JS wire requests, complete independent decoding and matching reporter exports |
| Base Kafka 4.4.0, 4.2.2, 4.1.2 and 4.0.2 without exporter | Actual missing telemetry advertisements and no extra telemetry traffic or connection; supported foreground operations remain usable |
| Java client 4.3.1 producer, consumer and admin | Distinct stable instance IDs, four-metric exports, producer/consumer finals and the pinned admin checkpoint/close/cessation proof |

These are fixture-specific checks, not a claim that an older broker version can
never support telemetry. Unsupported ShareConsumer connections retain their own
capability error. Tests of telemetry do not require unsupported share success.
The designated lines, the 4.0.2 floor and Node 22, 24 and 26 are judged by the
CI lanes. Only retained CI receipts establish an observed result; readiness or
a listed scenario is not a passing result.

Java producer and consumer each require at least two complete accepted normal exports and exactly one complete UUID-specific terminating export within their close episode. Java admin requires at least two complete accepted normal exports, including a fresh normal export collected after a successful public admin operation at its explicit pre-close checkpoint. The parent must independently validate that export before allowing admin close. Admin then calls public `close(Duration.ofSeconds(3))`, returns, exits naturally within the existing 10000 ms close-to-exit bound with drained pipes, and passes the fixed all-node drain/quiescence observation. Report every observed admin final, permitting zero or one; validate its complete payload and lifecycle if present. The admin exception is qualified by the pinned Java client identity and shutdown sources. Every Java role still exports exactly its connection counter and the three unchanged custom controls in four ResourceMetrics. All KafkaJS final/timeout/reopen requirements remain unchanged.

Pinned Java 4.3.1 admin closes its metrics reporter before awaiting network shutdown, so public close supplies no guaranteed terminating push. The parent requires completed listTopics work, a strictly fresh four-metric export, one UUID/checkpoint/row-hash-bound close acknowledgement, natural exit and fixed 2000 ms drain plus 2000 ms quiet capture across all nodes. Optional finals are fully validated; exporter time is separate from collection time. Version-2 evidence replays the raw checkpoint, public close and cessation facts and validates the pinned jar/source identity. The Java `admin.client` counter and KafkaJS `admin` counter retain their respective double/empty-unit and integer/unit-1 encodings. Old evidence cannot pass this amended gate retroactively. CI still owes the corrected four-metric Java admin export and the complete same-candidate proof.

Java and JS
need not emit identical values, windows, scopes or timestamps. JS payloads use
captured successful responses plus a full independent decode and sink join;
the narrow Java comparison uses complete independent broker exports and the
broker's validation-before-export acceptance path. No Java response capture or
compressed size is inferred from an export.

Foreground checks compare the durable log, raw committed next offsets and
handler invocations independently. Share checks use broker acknowledgements:
the accepted prefix remains terminal and the released remainder follows its
existing redelivery rules. Telemetry loss does not grant extra ordinary handler
replay. Immediate public reconnect retains the object's UUID and requires new
accepted normal pushes; a successful subscription Get alone is insufficient.
Full repeated-close resource and soak acceptance is a separate check.

## Resource bounds and natural shutdown

Telemetry retains the registered numeric descriptors, lifetime counters and assigned client instance UUID across an explicit disconnect/reconnect. That bounded intentional state is the baseline for resource measurements. Transient snapshots, request waiters, queues, timers, sockets and observers must be released; a retained registration is not a leaked transient. Unregister explicit metrics when that retained state is no longer needed.

One native compression or authentication supplier operation can still be outstanding after its transport closes. The client keeps one occupied shell and suspends new telemetry work until the original operation settles, while foreground operations and the cached instance ID remain usable. Repeated close/reopen attempts cannot queue another job or retain a new payload on every cycle. Late results cannot install into a replacement lifecycle.

The telemetry resource screen uses `node --expose-gc scripts/soak/soak.js --profile telemetry` (`soak:telemetry`). It runs the four client kinds with a 1000 ms subscription interval, 60 seconds of warm-up, 300 seconds of measurement and at most 120 seconds of cleanup inside a 540-second case. It is a development command against the configured telemetry fixture, which CI prepares under its isolated ownership contract. Each target client has its own worker process and memory evidence; a four-client average cannot conceal one client's growth.

Post-GC heap plus external memory is measured against the same retained descriptor/UUID baseline. The five-minute verdict keeps active incremental retention at most 8 MiB; the five-minute verdict does not judge closed growth. Growth across lifecycles after close is judged by the data trend of the resources gate. The long-window lane judges slope at most 64 KiB/min and its endpoint at most 1 MiB above baseline. Resource counts and exact identities, normal pushes after immediate public reconnect, record and handler identities, and natural child exit within 10 seconds are separate required observations. Timeouts and forced exit do not count as clean shutdown.

Resource bounds are checked three ways: structurally on the collector and payload builder, publicly through one returned client per kind (timers, queues, listeners, sockets, independent id waiters, a held native job and a held authentication supplier across 100 public close and reconnect cycles, with the second pool connection never opened), and by single-client memory arms. An arm measures telemetry as an increment over a telemetry-disabled control of the same kind in the same process: the RSS peak may be at most 64 MiB above the control and the external-memory peak at most 64 MiB above it, the control and setup may peak at most 96 MiB and the whole arm at most 160 MiB (the kernel's high water of the process, never a subtraction of historic maxima). Active heap plus external stay within 8 MiB above the enabled client's disconnected baseline. In schema 10, data is the used size of V8's object spaces plus external memory, and retention after the measured pass is judged as a trend: the same client runs 40 more lifecycles, each followed by three stable reads, and the Theil–Sen slope of the per-lifecycle medians must stay within the recorded trend ceiling while bytecode and script source stay within 1 KiB of the first point. The two-point control and closed data figures are reported and never judged. One measured warm-up lifecycle of the same kind, arm and catalogue closes and releases before M, with its earlier matched position recorded as M0; first use M − M0 ≤ 1 MiB in data. Raw retained and engine readings remain recorded and are recomputed by the validator. RSS, external, peak and active limits are unchanged. Every active reading and collection checkpoint faces the 8 MiB ceiling; unsettled active readings are recorded as facts. Control, matched, warm-up and closed readings still require settlement. Memory children use eager compilation and `--min-semi-space-size=1 --max-semi-space-size=1`.

The live churn share consumer has a setup allowance of 96 MiB plus its declared journal bytes (23,192,560), recorded and recomputed; the 64 MiB increase and 160 MiB peak limits are unchanged. Its journals pack raw digests and int64 offsets losslessly. Live control stability and active retention continue to judge heap plus external; slope and endpoint acceptance belong to the long-window lane. The live worker records V8 code bytes and raw, code and data slopes in shadow only, pending the calibration controls and an explicit acceptance decision. The acceptance values, seeded controls and legacy contamination-positive control are described in `docs/Testing.md` and `docs/TelemetryJournals.md`.

Admission of an independent id waiter first reclaims waiters whose own deadline has passed, and a selection that exceeds 256 prefixes, 16384 bytes, 256 bytes per prefix or 128 codec entries is refused before either selection array is built. Measured numbers are produced by the CI resource job, not stated here.

The five-minute churn case holds each client kind through the same 35 ordered subscription transitions and 11 telemetry socket retirements on one returned object. Subscription batches run only after all four public lifecycles have closed and before any next GetTelemetrySubscriptions handshake. Five public close/reopen cycles (seven segments including setup and initial) batch all transitions without racing an active Push; the segment cap stays 16. The first gap at 70 s ends on a custom selection for decoded wire proof, the middle gaps at 135, 195 and 255 s sit halfway between settled samples, and the final gap at 350 s applies the empty selection after all retirements. All settled samples remain judged; retirement slots and stage bounds are unchanged. Every recovery and every reopen with a nonempty selection proves a current accepted Push; an empty selection proves its Get without a Push. Intermediate selections in each batch have ordered set/readback evidence; the next handshake confirms the final selection. The readback is from one broker and brokers apply config changes independently, so a reopened client's first Get may still answer a superseded value of the batch; the evidence then accepts exactly one 117 on that segment's first Push, followed at once by a Get that answers the final selection under a new ID (the client behaves as the Java client does), and reports the count. The in-lifecycle 117 → Get → filtered Push recovery remains covered by `src/telemetry/__tests__/subscriptionLive.spec.js`. The frozen long-window schedule, identity and readings are unchanged. Its acceptance method, the declared proof selection and the resident-size measurement against a telemetry-disabled control are described in `docs/Testing.md`; measured numbers are produced by the CI lane, not stated here.

These are acceptance limits and evidence requirements, not measured results from a unit test. Actual results must name the tested commit and tree that produced them and its verified resource and churn artifacts. Missing or noisy measurements remain unverified. The short telemetry screen does not discharge the final 12-hour idle/churn obligation.
