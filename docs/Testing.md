---
id: testing
title: Testing
---

We rely on a suite of largely integration tests, using `jest` as a test runner, alongside a smaller set of broker-free unit tests.

## Unit tests

`npm run test:unit` runs the tests that don't need a running Kafka cluster (protocol encoding/decoding, utilities, retry logic, partitioners, assigners, loggers, instrumentation). Use this for fast, iterative feedback while working on broker-free code.

A new spec needs no registration: `test:unit` and `test:coverage:unit` run every spec Jest finds unless a list in `scripts/ci/testLanes.json` names it, through the Jest filter `scripts/ci/laneFilter.js`. Add a spec that needs a running broker to `brokerOnly`; the integration groups (`test:group:*`) run all of `src/`, so they still run it. `heavy` holds the specs `test:unit:heavy` runs on their own, `workflowOnly` a spec a workflow step runs, and `unitOnly` and `coverageOnly` the few specs only one of the two unit lanes runs. Keep each list sorted, without repeats. `scripts/ci/__tests__/testLanes.spec.js` fails when a spec runs in no lane, or when a list names a missing file, repeats one or is out of order. Paths given after `--` narrow the lane, for example `npm run test:unit -- src/protocol`.

To rerun one soak unit shard, use `npm run test:unit:soak -- --shard=1/3` (or `2/3`, `3/3`). Its Jest sequencer keeps the single spec in each job, and its Node environment assigns cases round-robin before hooks run; ordinary Jest file sharding would leave two jobs empty. The local `test:unit`, `test:coverage:unit` and full `test:coverage` commands still include the whole spec, with their existing coverage settings and thresholds. Two slow tooling specs, `scripts/soak/__tests__/finalSoakRehearsal.spec.js` (about 3.5 minutes, sixteen worker processes on a sped-up clock) and `scripts/soak/__tests__/originalSharePriming.spec.js` (up to 19 minutes), are left out of `test:unit` and run one at a time with `npm run test:unit:heavy`; the frozen coverage run leaves out the rehearsal, whose worker processes are not instrumented, and keeps the priming spec, which runs the client in its own process.

Transaction administration has brokerless routing, capability, partial-result, validation and fake-socket coverage in `transactionDiagnostics.spec.js` and `abortFence.spec.js`. The four transaction codec families and seven wire pairs are checked against independent Apache Java vectors before registration. Live open-transaction, administrative abort visibility and producer-fencing evidence is owned by the admin-ledger live arm; the brokerless cases alone do not establish those outcomes.

The protocol inventory tests pin the released share-group message sources, API names, flexible headers and recorded broker ranges. Source inventory alone does not establish runtime share-group support.

The share-group codec tests compare requests and responses with independently generated Apache Kafka 4.4.0 message vectors. They cover compact fields, nested tagged fields, exact integer domains, nullable topics and malformed envelopes. Regenerate the message vectors with `KAFKA_CLIENTS_VERSION=4.4.0 scripts/protocol/javaVectors/runAssignors.sh messages` using a JDK 17 or newer.

Share broker tests use in-process sockets to verify request routing, connection generations, pre-write guards and capability refusals. The ShareGroupHeartbeat v1, ShareFetch v2 and ShareAcknowledge v2 wire pairs are compared in both directions with the independent Java vectors, and the capability check is judged against the committed broker captures of every recorded line. The broker-free `shareConnectionPool` suite is separate from the broker integration suite; admin request frames and public connection refusal tests have separate acceptance cases.

Share membership tests use scripted sockets for heartbeat fields, membership errors, assignments and guarded topic-ID discovery. Fake-clock scheduling tests reuse HeartbeatManager and the shared heartbeat backoff, and track the oldest active handler call across nodes. A GROUP_ID_NOT_FOUND answer ends a current membership but completes a leave, and a late answer from a retired membership is discarded. Ordinary consumer backoff cases stay unchanged; public share shutdown, restart and parallel-handler integration have separate acceptance cases.

Share record-walk tests check exact acquired ranges, control-record gaps and compact release of the undecoded remainder after every decode halt. Ledger and lock tests check compact acknowledgement encoding, local wire validation, single-use outcomes and pre-write lock deadlines. Fixed property seeds cover boundary offsets and overlapping, adjacent and gapped ranges. The internal walk benchmark checks independent identities and work-skipping controls; timing and memory acceptance require a quiet host. Public share-session, renewal and range-event behavior has separate integration acceptance.

Share session and node-loop tests check serialized request epochs, piggybacked acknowledgements and the first eligible forgotten-partition frame. Scripted socket cases check renewal and flush ordering, independent fetch and acknowledgement errors, leader hints and empty-round pacing. Per-node record limits and cleanup have separate assertions. Public shutdown and session fault matrices provide the later integration acceptance.

Share consumer tests check factory validation, first-join readiness, implicit and explicit handler decisions, handler-driven renewal and fresh subscription/assignment snapshots. Scripted socket cases hold ordinary and captured-final work at connect, encode, queue and response boundaries. Actual-clock deadlines, parallel-handler poll expiry, crash/restart supervision and listener failures have separate assertions. Compact range results stay compact through real acknowledgement bytes, events and errors. The guide and tarball guard check group-level isolation and inclusion of the public share guide. Broker regressions and throughput measurements belong to the share live scenarios and the benchmark report.

Share-consumer API comparisons cover handler delivery, automatic acknowledgement sending, compact homogeneous settlement events and offset-reset method composition. Separate boundary cases cover the absence of a callable synchronous flush, retained subscription after stop and the stopped subscription-replacement sequence. A synthetic DeleteGroups v3 case checks Admin-to-Broker plumbing and success/error mapping for a share group id at the codec level. Documentation checks preserve the isolation recipe, exact offsets and the boundary between share events and OpenTelemetry spans.

The share fault matrices run without a broker in `shareMembershipFaults.spec.js`, `shareSessionFaults.spec.js` and `shareAckFaults.spec.js`. Their literal fault, phase and expected-outcome tables drive the public share consumer through the scripted cluster. Each case checks record identities, current and captured closing authority, replacement progress, compact acknowledgement outcomes and resource cleanup. These seam cases supplement the real-cluster session and shutdown scenarios; an unanswered mutation is never reported as broker-accepted.

Share live scenarios verify exact append identities, broker share-partition positions and handler delivery multiplicities independently. Delivery, acknowledgement types and isolation use the base fixture; short locks and membership use the share fixture; session limits use three distinct one-member groups on one common leader. Shutdown reads back a 15000 ms lock before joining, checks captured final results and a fresh timeout-zero call, then exits naturally with resource counts at baseline. Each scenario records stamped JSONL, verifies it before teardown and deletes its groups, topics and dynamic group configs even after failure. The `test:group:share-*` integration scripts run their files with `--runInBand`; the separate `e2e-share` Exit gate check below uses at most two Jest workers. Legacy describeGroups outcomes on share ids are captured per supported broker line and replayed against a stubbed broker; use describeShareGroups for share membership.

The `e2e-share` Exit check uses `docker-compose.share.yml` with Kafka 4.4.0 and the gate's pinned Java clients. Before Jest, `SHARE_KAFKA44_SETUP=1` upgrades `share.version` to 2 and checks the finalized level; an upgrade, describe or level failure stops the check. The share fixture permits the reused session scenarios' 3000 ms record locks and supplies the heartbeat/session settings required by interop. The check enables `SHARE_KAFKA44_E2E`, `SHARE_SESSION_E2E`, `SHARE_INTEROP_E2E` and `SHARE_ACK_E2E`, uses at most two Jest workers, and has a provisional 45-minute cap pending CI timings. Required scenarios have no allowed skips.

The five Kafka 4.4 share scenarios and four DLQ scenarios each have a 150000 ms body budget and 40000 ms cleanup budget. They archive original wire bodies, handler observations, scenario assertions and fixture cleanup in stamped `share-kafka44` and `share-dlq-kafka44` JSONL evidence. The gate verifies these alongside `share-session`, `share-interop` and `share-ack` against the checked-out commit, Node and observed broker version. DLQ tests check the exact destination header set, original-header exclusion, both copy settings and reject/release-limit routing. They retain the exact one-record assertion after a 3000 ms quiet interval; a reproducible duplicate is a failed acceptance result until that requirement is changed.

Share-consumer soak checks thirty scored join/leave cycles, ten session resets, membership churn and independent log, broker-position and handler identities. The short/full scored profiles use 32/64-second slots and 960/1920 seconds of profile work. Inclusive child budgets and watchdogs are 2040/3000 seconds, including a separate 1020000-ms priming allocation. Both scored profiles retain all 30 cycles, 10 resets, 1800 identities, a 5000 ms assigned active observation in every cycle and a separate 5000 ms final observation. They require natural exit within 10000 ms of completed scored cleanup, final resource counts and no retained delivered entries or compact acknowledgement ranges.

Before scored setup, execute exactly one fixed short-shaped priming pass in the same child process and module realm: thirty cycles, ten resets, 31 distinct assigned verifiers and a separate corpus, topic, group and clients. Complete strict joined priming cleanup and its boundary before admitting scored setup. Priming has a separate 1020000-ms allocation and contributes nothing to scored cycles, identities, verifiers or heap fits. The original owner, parent and CI lifecycle clocks start before their respective work, include priming and are never restarted. Priming is finite; no repeat-until-stable behavior is permitted. All original scored workload, baseline, observation, heap, resource, configuration, terminal and cleanup requirements remain binding. Historical failures remain failed.

Fit post-warm-up heap samples separately inside each scored phase. Independently compare the three disconnected phase-end heaps using their original monotonic observation times, with an additional 98304-byte/minute slope limit. Keep the existing quiet-heap endpoint, resource, source-validity and minimum-sample checks. Do not fit active samples from different phases as one working set.

Share-soak acceptance belongs to the `Memory gates` workflow (`.github/workflows/memory-gates.yml`), which must pass before 3.0.0. It runs on manual dispatch, and on pull requests only for the exact head and base branch pair its `select` job checks (the base is `master`). Release evidence is a full dispatch on the candidate commit with no `only` selection and three replicates, as box 7 of the [release gate](../RELEASING.md#release-gate) requires; a partial selection fails the verdicts. Isolated short/full Kafka 4.3.1/Node 24 base clusters use fixed natural-exit parents with 35/51-minute steps and 55/71-minute original lifecycle limits. Independent validation runs before teardown and again from the sealed artifact; both producer and replay matrices must pass the aggregate verdict. All existing workload, heap, resource, cleanup and priming assertions remain required. Fresh complete CI receipts remain owed; these jobs and controls do not establish a passing memory screen.

The `Memory gates` workflow also runs the single-client public and collector memory arms (`resource memory for`) with stamped artifact validation on Node 22, 24 and 26; the Node 24 retained-ownership diagnostic with its broker-free controls, sixteen serial children and offline analysis; and the entire `telemetry-soak` churn lane on Kafka 4.3.1 and 4.2.2 for each Node 22, 24 and 26, using `docker-compose.telemetry.yml`. The churn lane includes its ordinary/share functional oracles, normal pushes, close-and-reopen proofs and per-worker memory verdicts. Each job retains its own checkout, setup, evidence and upload; the churn job preserves verified fixtures, decoder preparation, evidence verification and owned teardown. All jobs run on manual dispatch or on a pull request whose head and base match the workflow's `select` job, and must pass in a full candidate dispatch before the 3.0.0 release. The whole churn lane is required before 3.0.0 and does not run on other pull requests; the other functional telemetry lanes and non-memory resource schedules are required there. CI's manual `lanes` input selects comma-separated integration groups (for example, `share-base,admin`), including every broker/Node variant of each group; empty input, pushes and pull requests retain the full matrix.

The fixed short child also writes `--json --outputFile=.tmp/e2e/share-soak-jest.json`; its only test must pass with no skipped cases. CI uses `node scripts/ci/naturalExit.js soak` and `node scripts/ci/naturalExit.js soak-full`. The `test:e2e:share-soak` package script and the serialized `schedule.lifecycleMs` set no CI timeout and supply no acceptance evidence. See [share soak tooling](ShareSoakTooling.md) for original lifecycle admission, fixed budgets, archived primitives, source/platform authentication and the required checks.

Benchmark controls count batch callbacks separately from messages and compare complete record identities. The [benchmark report](#benchmark-report) reports the share, record-walk and ordinary-regression benchmark rows; it gates nothing.

### Telemetry verification checklist

- Check independent telemetry request/response vectors and strict wire fixtures.
- Verify bounded numeric Gauge and monotonic BigInt Sum collection and internal snapshot registration.
- Verify normal physical connections and completed-request observations independently.
- Telemetry payloads over 1000 bytes use mutually supported built-in ZSTD/GZIP in broker order; NONE is always available. Producer codec registrations are unchanged.
- Check independently generated and decoded OTLP metric vectors.
- Use the pinned broker metrics reporter fixture to verify OTLP export and push intervals independently.
- Run deterministic lifecycle, shutdown and observer-failure schedules for client telemetry.
- Measure telemetry observation, bounded serialization and end-to-end overhead with independent work and identity controls.
- Verify client telemetry updates, custom metrics, payload limits, Java interoperability, unsupported brokers and unchanged foreground outcomes.
- Verify bounded telemetry resources, repeated reopen and natural shutdown under subscription and connection churn.
- Check the parent-coordinated, segmented run with `resourceArtifact.js`.

### Telemetry wire evidence

The telemetry v0 codecs have independent request and response vectors under each
protocol directory's `fixtures/java/`. The development Java generator uses a pinned,
verified Kafka 4.4.0 client jar. Codec tests compare encoded requests to those bytes
and decoded responses to literal fields. Two strict wire pairs read the same request
vectors and build the same response vectors; the telemetry profile adds only those
two versions to the default scripted profile. Finite controls reject null Metrics,
trailing bytes, truncated fields, missing pairs and unadvertised versions. These
checks need no broker. Seeded response-corpus controls are separate from these
deterministic tests and retain their independent source vectors.

### Numeric telemetry evidence

Broker-free collector tests cover metric names, selectors, resource whitelists,
physical-attempt identity, node retirement, frozen gauge windows, exact BigInt sums,
uint64 timestamps and bounded numeric registration on four collector kinds. A fake
socket test follows real Connection preparation, queueing and response completion;
its held encoder proves an old node slot cannot be relabeled. Public client methods,
configured broker export and performance gates have separate integration owners.

### Independent OTLP evidence

The telemetry numeric-subset vectors pin OpenTelemetry proto v1.9.0, protoc 25.5,
protobuf-java 3.25.5 and the independent generated-bindings digest. The separate
GenerateTelemetryVectors.java uses constant inputs and generated Java builders;
it never calls the JavaScript writer. Compare its exact bytes with the retained
fixtures, then decode candidate bodies through the same independent bindings.
See scripts/protocol/javaVectors/README.md for the offline classpath and commands.
No tool or dependency is downloaded by these commands or by a client at runtime.
Java regeneration is a required acceptance check; a hand-computed candidate vector
or a JavaScript round trip does not replace it.

Broker-free tests cover zero oneofs, non-ASCII nested lengths, signed integer and
unsigned timestamp domains, whole-point fitting, paired node gauges, both byte caps,
broker-ordered built-ins and retired native completions. Configured exporter and
Java GZIP/ZSTD decode remain separate integration checks. A missing independent
toolchain is an unrun check, never an equivalent pass.

### Telemetry subscription transport checks

Broker-free capability, subscription and error specs exercise atomic replacement,
UUID retention, pacing, local caps, finite recovery and provisional reconnect. The
broker request spec drives actual Connection queues with independent version-0
wire pairs; the transport spec negotiates the actual private socket. Captured
authority reaches setup, authentication, encoding, queue dispatch, socket write and
response installation. Public lifecycle release schedules and configured receiver
evidence are separate checks.

Capability inspection runs at subscription scheduling boundaries. Extra nullable
guard and transmission-callback checks on the ordinary request path must be
measured with the actual Connection prepare/queue/fulfill driver, interleaved
previous and candidate arms, recorded host load, and the fixed A/A controls.

### Public telemetry factories and types

The broker-free telemetry factory, instance-ID and options specs use the unit/coverage telemetry wildcard. They cover independent instances, root/client overrides, default-off traffic, registration storage, getter validation/deadlines/suspension and inherited close budgets. The TypeScript legacy, Node16 and package-export/alias checks preserve constructor and trailing disconnect tuples and signal callbacks. A valid TS2578 unused-expect-error control must fail compilation. All four returned kinds, including actual ShareConsumer declarations, are required before accepting this surface. Live exporter and natural-exit proofs have separate owners; a construction witness is not a live result.

### Broker telemetry fixture and export checks

The configured broker telemetry fixture is one self-contained `docker-compose.telemetry.yml`, selected for startup, readiness, inspection, verification and teardown. Outside CI it uses project `kafkajs`; each ephemeral CI runner uses an explicit unique `COMPOSE_PROJECT_NAME`. The six retained reporter and Java client jars (Kafka 4.4.0, 4.3.1 and 4.2.2, one of each kind per line) are committed as checksum-pinned test fixtures. `scripts/e2e/telemetry/run.sh verify` checks them offline against the manifest before startup. CI never rebuilds them; `build.sh` records historical provenance, and `fetch.sh` separately prepares checksum-pinned decoder dependencies. The npm tarball excludes the fixture and jars. Host endpoints are `localhost:19092`, `localhost:19095` and `localhost:19098`, with IPv4 loopback publication. Tests validate Metadata host and port before dialing and record the actual JS socket address. TLS/SASL host listeners are not published by this fixture.

The reporter queue is bounded to 128 entries, each broker sink to 2 MiB and each JSON detail record to 4096 bytes. Overflow, parse failure, missing accepted exports, a stub or an observer limit breach fails the fixture. A cursor belongs to each broker independently. Full metric validation uses the pinned independent Java decoder on captured Push bytes and matches the decompressed hash, UUID and broker node to the sink and successful response; capped JSON detail alone is insufficient. Exporter push-interval context must equal the configured 1000 ms. Empty selection, a successful zero-byte Push and a broker without an exporter have separate controls.

The reporter case connects actual producer, consumer, admin and ShareConsumer factories, subscribes to `org.apache.kafka.` through the public CLIENT_METRICS APIs and requires two independently decoded accepted normal pushes per instance in 15 seconds after full readiness. It checks distinct stable UUIDs, applicable resources and metric names, with normal connection and RTT identities recorded separately. Auxiliary admins disable telemetry. Records, commits and handlers are not used by this case.

The `telemetry-reporter` CI lane runs two top-level tests, `reporter export` and `reporter no-resource control`, in one exact file with an anchored two-title selector. The `telemetry-base` lane runs the single `reporter no-plugin control` title. CI invokes these Jest group scripts directly after owned startup and full warm-up. The nine `test:e2e:telemetry-*` package scripts instead run an external cluster guard script directly, profile `tv2`, with one literal file and exact title; the scripts themselves check only the two npm inputs `P9_CLUSTER_GUARD` (the guard script's path) and `KAFKA_VERSION`. The configured groups also need the configured fixture: `COMPOSE_FILE=docker-compose.telemetry.yml` must be selected for the run, and the package scripts do not set it. No telemetry script uses a forced exit. Shutdown and soak select open-handle detection; soak requires its separately prepared fixture.

CI ownership uses `scripts/e2e/telemetry/ci.js`: a unique project, empty container/network/volume preflight, bounded startup/test/verification/cleanup, then `down -v --remove-orphans` and proof that all three resource kinds are gone. Development CI has nine distinct Node 24 rows, all on Kafka 4.4.0: the seven configured groups (`telemetry-reporter`, `telemetry-prefix`, `telemetry-custom`, `telemetry-payload`, `telemetry-java`, `telemetry-outcomes`, `telemetry-shutdown`), `telemetry-base` and `telemetry-unsupported`. Configured telemetry lanes check mounted reporter jars against the pinned manifest; base lanes verify broker identity without requiring a reporter jar. The required functional exit catalogue has 72 rows: for each Node 22/24/26, all seven configured groups on 4.4.0/4.2.2, both base groups (`telemetry-base` and `telemetry-unsupported`) on 4.4.0/4.2.2/4.1.2/4.0.2, and the base `telemetry-outcomes` group on 4.4.0/4.1.2. A separate `resources` job in the telemetry workflow runs the functional non-memory bounded-resource schedules once per Node line and is not one of these rows. The memory arms, retained-ownership diagnostic and six full-matrix churn rows run in `Memory gates`. The entire churn lane, including its ordinary/share functional oracles, normal pushes, close-and-reopen proofs and per-worker memory verdicts, is required before 3.0.0 and runs on a pull request only when its head and base match the `Memory gates` workflow's `select` job. Ready pull requests also run the full exit workflow on updates; drafts receive development coverage. Capable ShareConsumers perform ordinary handler and broker-confirmed acknowledgement work under both options; older lines retain exact share capability refusals and N/A acknowledgement dimensions. All physical sockets require ordinary-work ownership, including setup-only connections.

Each client has an ordinary REQUEST listener joined to its independent socket transcript. A bounded public `describeConfigs` call installs admin topology before the RTT control. Foreground bootstrap connections count in the Sum, but requests made without a known-node slot cannot invent gauges. Every applicable descriptor/node identity and metric window is audited. One successful decode consumes a sink row once and later assertions reuse it. Immutable per-case archives retain transmitted/decompressed bytes, full independent decoded JSON, load proofs, identities, request arithmetic and natural observer cleanup. The stamped JSONL references relative paths, sizes and SHA-256 digests; `evidence.js` verifies the manifest and exact scenario catalogue before teardown, and the final cleanup manifest links those stamps to the removal receipt.

Delete the test's CLIENT_METRICS resource and verify absence, disconnect every created client, close observer children and sockets naturally, verify the stamped evidence while brokers remain up, then let the owner remove its project resources. Keep failures and cleanup diagnostics. See `scripts/e2e/telemetry/README.md` for the committed artifact identities, the offline verifier and decoder inputs and the bounded sink contract.

#### Close and reopen (`telemetry-shutdown`)

The case runs the producer, classic consumer, admin and share consumer concurrently, twenty rounds each on one returned object, inside one 118000 ms case: 98000 ms of work and 20000 ms of cleanup inside the 120000 ms test timeout. Each round selects the next observer segment before the public close, calls the same object's public connect in the close's own continuation with no checkpoint, read or await in between, and then requires a Get with the cached UUID and an accepted nonterminating, nonempty Push on the replacement socket, written strictly after that Get's response. The closing segment must hold exactly one accepted final inside its close window and no Get, connect or authentication after the close began. Four zero-timeout arms, one per kind, must write no final and no telemetry request after the close began, and one admin arm blackholes only its captured telemetry socket while foreground metadata work succeeds beside a close with a finite budget below 1000 ms.

Broker logs are set to TRACE once and read once per round for all four kinds in contiguous windows; the old connection's registered-cache removal must appear exactly once and no not-found line may follow. The archive keeps at most two undischarged segments per kind, seals each closed segment after its sockets closed, joins every accepted Push to its successful Get, transmitted bytes, decompressed hash, full independent decode and a sink row that no other Push consumed, and requires the event-loop resource counts of the start after a one second quiet window. A run that cannot finish twenty rounds in the bound fails; no count or time is relaxed. Live execution happens only in CI. The cleanup manifest lists each segment index with its digest, format and segment count.

### Telemetry lifecycle and outcome schedules

The client telemetry checks use public producer, consumer, admin and share-consumer factories with deterministic gates on setup, authentication, encoding, queue dispatch, socket writes and results. They compare request bytes and captured identities together, including repeated subscription IDs and delayed timer delivery. Shutdown checks distinguish ordinary work from the captured final push and test the original close budget.

Observer, serialization, compression and logging failures are checked against the original foreground result or rejection and invocation count. Awaited rebalance hooks keep their documented control-flow behavior. These broker-free schedules complement the configured telemetry, delivery and cleanup tests; they do not prove broker export or native resource bounds.

The mandatory meter/span/context/getter/logger containment matrix runs in `otel/test/failureContainment.test.js` through `npm run test:otel` and the CI `otel` job. The runner installs the packed root candidate and optional dependencies before executing the matrix; a missing or nonidentical candidate fails the lane. The plain unit lane runs the remaining telemetry schedules without requiring an OTel installation.

### Telemetry benchmark evidence

Telemetry CPU, latency and throughput overhead is reported by the benchmark report, not gated; its memory bounds are gated (see [Resource bounds and natural shutdown](ClientTelemetry.md#resource-bounds-and-natural-shutdown)). `.github/workflows/bench.yml` runs the `telemetrySession-*` rows of `scripts/benchmarks/manifest.json` for the public clients, and no threshold fails a build or a release on them.

The telemetry benchmark driver checks observation, bounded serialization and public producer-to-consumer delivery. Its broker-free spec validates schedules, actual work, complete identities, legal metric descriptors, payload bytes and evidence schemas. These correctness tests contain no performance timing assertions.

The report's telemetry rows compare the accepted previous snapshot and candidate with identical driver bytes. Sessions retain every declared observation, rotate arms through every position and add an independent A/A reference. One session warmup per arm is discarded separately from each workload's warmup. CPU or throughput noise above 3%, or p99 noise above 5%, makes the session void. Failed and void evidence remains available.

Request denominators count completed correlated pairs. Payloads use one legal point or 128 validated custom series plus 129 built-ins and report actual raw and transmitted bytes. Delivery counts actual message entries or the sum of batch message lengths, separately from callbacks and observed gaps. Durable-log identities, handler identities and raw broker commits are independent checks. Same-path observer, serializer and handler controls must detect overhead. A unit-test pass does not establish a performance result or baseline.

Request and payload workers run directly, for example `npm run bench:telemetry -- --mode requests --control 0 --telemetry off` and `npm run bench:telemetry -- --mode payload --control 0 --points 257 --temporality delta --codec zstd --attributes poor`. `--control` is `0` for the measured arm or `1` for the positive control, which adds a known delay on the observed path (a requests control needs `--telemetry active`). The choices are required: requests need `--telemetry` `off`, `empty` or `active`; payload needs all four of `--points` `1` or `257`, `--temporality` `delta` or `cumulative`, `--codec` `none`, `gzip` or `zstd`, and `--attributes` `compressible` or `poor`. The fixed counts are the full-acceptance values and can be left out. A delivery worker needs a session manifest with a fixture, so `--mode delivery` alone fails; delivery runs as a session, whose only argument is one absolute manifest path (with `SESSION_MANIFEST` set to that path, `npm run bench:telemetry -- --session "$SESSION_MANIFEST"`), or as the benchmark report's `telemetrySession-*` delivery rows through `scripts/benchmarks/adapters/telemetrySession.js`. Delivery sessions require a dedicated, prepared telemetry Compose project and a fresh reporter sink. The supervisor stops and restarts the project, and archives and clears the sink, before each observation, so never point it at a project other work uses. The adapter requires `COMPOSE_FILE=docker-compose.telemetry.yml`, `COMPOSE_PROJECT_NAME`, a supported `KAFKA_VERSION`, `TELEMETRY_EVIDENCE_DIR` (the empty reporter sink), `TELEMETRY_JAVA_CACHE` (the verified decoder cache) and `TELEMETRY_DECODER_ARCHIVE` (the archive `scripts/e2e/telemetry/prepareDecoder.js` wrote, with its verified receipt beside it); see the [telemetry fixture README](../scripts/e2e/telemetry/README.md). The driver restarts the existing project but never creates one. A worker timeout, partial session, missing codec prerequisite or incorrect artifact cannot produce a passing benchmark result. Retain the manifest, source and driver hashes, all worker artifacts, noise verdict and cleanup evidence with each result.

### Telemetry scenario evidence

Each telemetry scenario runs in its own CI lane, `npm run test:group:telemetry-prefix`,
`-custom`, `-payload`, `-unsupported`, `-java`, `-outcomes` or `-shutdown`, which
selects one exact file and one top-level title. Every lane owns one selected
Compose file and a unique project under the isolated ownership contract; no raw
broker wrapper or second cleanup authority is used. Filtered sibling titles may
be pending, but the selected title must pass exactly once. Java and shutdown
children must exit naturally; watchdog termination is failure.

Capture zero-byte Push on the wire, prefix replacement through its actual
subscription error/Get cycle, later write-fenced snapshots after unregistration,
and both raw and transmitted payload sizes. The 4096-byte fixture also uses an
independent 4097-byte raw control with its own UUID to verify size refusal.
Strict seam recovery receipts remain labelled separately from live responses.

Java producer and consumer each require at least two complete accepted normal exports and exactly one complete UUID-specific terminating export within their close episode. Java admin requires at least two complete accepted normal exports, including a fresh normal export collected after a successful public admin operation at its explicit pre-close checkpoint. The parent must independently validate that export before allowing admin close. Admin then calls public `close(Duration.ofSeconds(3))`, returns, exits naturally within the existing 10000 ms close-to-exit bound with drained pipes, and passes the fixed all-node drain/quiescence observation. Report every observed admin final, permitting zero or one; validate its complete payload and lifecycle if present. The admin exception is qualified by the pinned Java client identity and shutdown sources. Every Java role still exports exactly its connection counter and the three unchanged custom controls in four ResourceMetrics. All KafkaJS final/timeout/reopen requirements remain unchanged.

The pinned 4.3.1 admin reporter closes before network shutdown can guarantee a final. The completed listTopics/closeReady checkpoint must precede every proving point's collection time; exporter receive time is insufficient. One bounded acknowledgement binds checkpoint ID, UUID and the archived reporter row hash. Raw closeReleased/closing/closed markers, monotonic close-call duration, real child-close and drained pipes are replayed. The parent retains the subscription through 2000 ms drain and 2000 ms quiet, with timed reads and hashed prefixes from all three nodes; late collection, activity in quiet or incomplete capture fails. Optional admin finals retain full payload/lifecycle checks, while producer/consumer finals remain mandatory. Java evidence version 2 validates the actual pinned client/source identities before deriving the admin policy; old evidence and a bare optional-final flag fail. The corrected `org.apache.kafka.admin.client.connection.creation.total` plus three controls must still be observed live in exactly four ResourceMetrics. The configured interval, selected 150000 ms Jest budget, supervisors, output and archive caps remain unchanged. Offline client-check and broker-free sender/selection controls cannot replace live receipts. Keep the earlier failed archive intact and run both the selected assertion path and same-candidate archive verifier in the next CI attempt.

Foreground evidence has three independent dimensions: durable record identities,
raw broker commits or share acknowledgements, and actual handler entries. Stable
telemetry-only faults permit no extra ordinary delivery. Socket faults select
the captured telemetry transport, never every connection to a broker endpoint.
Immediate public reconnect runs before any wait for broker cache retirement;
new normal pushes and independent broker disconnect/cache evidence are required.

Any expiry, abort or cleanup failure taints the spec run and prevents later
cases from passing. The lane verifies the stamped evidence while the brokers are
up, then removes only its recorded project resources and proves their absence.
Keep the existing share shutdown case and its own fixture, lock and
acknowledgement contract. The ordinary telemetry quiet-path floor case belongs
in the existing broker floor file after the earlier cases.

Other broker lines, the 4.0.2 floor and Node 22, 24 and 26 are judged by the CI
lanes; benchmarks are reported, not judged. Twenty-cycle resource, short-soak and
the program's long-run evidence retain their separate owners.

## Integration tests

Most of the test suite talks to a real Kafka cluster. `npm test` runs `npm run lint`, `npm run compat:check` and `npm run protocol:check`, boots the cluster, runs everything, and tears the cluster down again — it's a convenient local shortcut, but it is not what CI runs.

CI (`.github/workflows/ci.yml`) plans its integration matrix and runs eight kinds of test job. `lint` runs `npm run lint`, `npm run compat:check` and `npm run test:types`; `unit` runs `npm run test:unit` excluding `scripts/soak/__tests__/soak.spec.js` on Node 22, 24 and 26; `unit-soak` runs `npm run test:unit:soak` for that spec on the same Node versions in three independent case shards with a fifteen-minute job timeout; `unit-heavy` runs `npm run test:unit:heavy` (the two slow tooling specs, one at a time) on the same Node versions with a fifty-minute job timeout; `pack` packs both packages once, runs the tarball guards and install smokes on them and prints both integrities; `otel` runs `npm run test:otel` on Node 24; and `integration` starts a cluster per matrix row and calls `./scripts/testWithKafka.sh "npm run test:group:<name> -- --ci --maxWorkers=4"` directly, for the six groups (`broker`, `admin`, `producer`, `consumer`, `others`, `oauthbearer`) on Node 24 and for `broker` and `others` on Node 22 and 26, all against Kafka 4.4.0. Three share lanes run on Node 24 against Kafka 4.4.0: `share-base` on the base cluster (also the share capability, bounce and diagnostics-channel arms), `share` on `docker-compose.share.yml` (also the Java interop arms, which need a JDK and use the 4.4.0 Java client), and `share-limit` on `docker-compose.share-limit.yml`; they run their specs serially (no `--maxWorkers`), and each uploads its `.tmp/e2e` evidence as a workflow artifact. CI stamps share evidence with the checked-out commit, verifies only this run's JSONL against the observed broker before teardown, and runs shutdown separately without `--forceExit`, enforcing its 120000 ms process and 10000 ms post-cleanup exit bounds (the short share soak's bound starts at the `case-settled` row its spec writes after its last assertion, so it times only teardown and process exit). The eighth job, `telemetry`, verifies retained jars offline and calls the shared telemetry workflow with the nine functional development rows and the non-memory `resources` job listed above. The existing exit workflow supplies the 72 required functional rows under its non-draft, master and manual-dispatch condition. The entire `telemetry-soak` churn lane runs in `Memory gates`, including its ordinary/share functional oracles, normal pushes, close-and-reopen proofs and per-worker memory verdicts; it is required before 3.0.0 and runs on a pull request only when its head and base match that workflow's `select` job. Each selected scenario verifies its complete transcript, raw payloads, independent decoder receipts and oracle sidecars before teardown, then uploads its ownership/removal receipt. Every accepted nonempty Push is decoded; only exact request-level close or fault cancellations excuse unanswered exchanges. Required owners, Java roles, ordinary arms and fault modes are fixed independently of the archive. The close-and-reopen archive is versioned and segmented (`segmented-1`): each public-client lifecycle is one sealed observer segment, and the catalogue is fixed by the schedule before any result is read: 21 lifecycles for each of the four kinds, one segment for each of the four zero-timeout arms and one for the admin blackhole arm, 89 in all. Every segment is packed into exactly two files, its complete transcript and a payload/proof bundle, and the observer, sink and archive bounds (64 sockets, 4096 records and 2 MiB per observer, 2 MiB per sink, 512 files and 16 MiB per archive) are unchanged; overflow fails and never omits evidence. A final archive without this format cannot satisfy the lane. Every JS export in the seven-client Java interoperability scenario must retain its common counter, every custom lifecycle window has exact metric/resource/point counts, and share evidence joins created-topic metadata, raw acquisitions, handlers and settlements by topic and offset. Configured share recovery requires a successful API 71 Get followed strictly by a nonempty, nonterminating accepted API 72 Push with its complete decode/sink join. Share acquisition ranges and lock origins require fetch-partition success; broker settlements require acknowledgement success, including capable base-fixture share work. Archive negative controls retain positive baselines, refreshed hashes and specific intended diagnostics. A listed strict seam is inventory until the same-candidate unit job supplies its execution receipt. `.github/workflows/weekly.yml` runs the six groups against Kafka 4.0.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 every Monday and on demand, each Kafka line but 4.1.2 on two of Node 22, 24 and 26, Kafka 4.4.0 on all three and Kafka 4.1.2 on Node 24 only; its matrix leaves out Node 26 with 4.0.2, Nodes 22 and 26 with 4.1.2, Node 22 with 4.2.2 and Node 24 with 4.3.2, which makes ten Kafka-by-Node cells and 60 jobs. Like `ci.yml`, it runs with a read-only repository token (`contents: read`). It has no Kafka version input, so every run is a full run. Its separate `audit` job runs `scripts/ci/audit.sh`, which fails on any high or critical advisory in the production dependencies of the root package and of `otel/`; it does not join the matrix. The `endpoint-ownership` job runs the listener-move checks on `docker-compose.endpoint-move.yml` for ten Kafka and Node pairs. With both, a run has 71 jobs.

Share functional scenarios run in the CI workflow's `share-base`, `share` and `share-limit` integration rows. A merge requires both the CI workflow and the Exit gate to be green for the same commit; a green Exit gate alone does not establish share functional coverage. CI's manual `lanes` input selects comma-separated integration groups (for example, `share-base,admin`), including every broker/Node variant of each group; empty input, pushes and pull requests retain the full matrix.

For development, it's usually more convenient to boot the cluster yourself and keep the tests running in watch mode. After starting the cluster as described in [Development Environment](DevelopmentEnvironment.md), run:

```sh
npx jest --watch
```

`jest`'s interactive mode lets you select which tests to run. `NODE_ENV`, `KAFKA_VERSION` (default `4.4.0`) and `KAFKAJS_DEBUG_PROTOCOL_BUFFERS` all have defaults set in `testHelpers/setup.js`, so a bare `npx jest` works with no environment variables.

Alternatively, `npm run test:kafka -- '<command>'` (a thin wrapper over `./scripts/testWithKafka.sh`) starts the cluster if it isn't already running, waits for it, creates SCRAM credentials, runs `<command>`, and tears the cluster down afterwards:

```sh
npm run test:kafka -- "npx jest"
```

Set `DO_NOT_STOP=1` to leave the cluster running after the command finishes.

By default the suite targets `KAFKA_VERSION=4.4.0`; override it to test against a different broker version:

```sh
KAFKA_VERSION=4.1.2 npm run test:kafka -- "npx jest"
```

There are also narrower scripts per area — `npm run test:group:broker`, `npm run test:group:admin`, `npm run test:group:producer`, `npm run test:group:consumer`, `npm run test:group:others`, `npm run test:group:oauthbearer` — each run through `test:kafka` the same way, e.g. `npm run test:kafka -- "npm run test:group:broker"`. The OAUTHBEARER group needs the OAUTHBEARER-enabled compose file:

```sh
COMPOSE_FILE=docker-compose.oauthbearer.yml npm run test:kafka -- "npm run test:group:oauthbearer"
```

### Broker versions

Kafka 4.4.0 is the default test broker: every `docker-compose*.yml` file, `scripts/dockerComposeUp.sh`, `testHelpers/setup.js`, the CI integration matrix and the Exit gate start it unless `KAFKA_VERSION` names another line. Other lines are tested on purpose. The weekly workflow runs the six groups on Kafka 4.0.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0, and the Exit gate runs its `floor-*` checks on 4.0.2 and an old-broker control on 4.3.2 for each of the four focused 4.4.0 checks (see Live scenarios).

One fixture stays on Kafka 4.3.1: the `kafka-clients` jar that four Exit checks use as their Java oracle (`e2e-compression`, `e2e-java-interop`, `e2e-java-transaction-interop` and `e2e-leader-union`). Each sets `javaClientsVersion` to `4.3.1` in `scripts/ci/gate.json` and runs against a 4.4.0 broker, so the reference answers keep coming from the client that produced them while the broker moves. `e2e-share` sets none and uses the 4.4.0 Java client.

A test that cannot pass on Kafka 4.0.2 is skipped only for an individually identified missing broker feature, with the broker capture that shows the feature is absent. A product bug found on 4.0.2 is fixed and never skipped.

### Topics in tests

Create a spec's topics with `createTopic` from `testHelpers`. On KRaft the controller commits a new topic before every broker knows about it, so `createTopic` calls `admin.createTopics({ waitForLeaders: true })`, then waits (up to 30 seconds) until every broker serves metadata for the topic with a leader for each partition. It makes up to ten attempts, and repeats the whole attempt while a broker still answers `UNKNOWN_TOPIC_OR_PARTITION` or `LEADER_NOT_AVAILABLE`.

That repeat hides a race: on a freshly started cluster the broker that `admin.createTopics({ waitForLeaders: true })` asks for the new topic's leaders can answer `UNKNOWN_TOPIC_OR_PARTITION` for a moment, and the client's own wait now keeps waiting through it (within `timeout`). A spec that creates its topics with `createTopic` cannot show whether that wait works. To exercise it on a cold cluster, call `admin.createTopics` directly, as `src/admin/__tests__/createTopicsColdLive.spec.js` does (`npm run test:e2e:create-topics-cold`).

### Live scenarios

A scenario that needs a cluster in a particular state, or a long time, is a separate spec gated by an environment variable: it skips itself without the variable, so the groups above only skip it, and it has an `npm run test:e2e:<name>` script that starts the cluster through `test:kafka` and sets the variable, for example `npm run test:e2e:create-topics-cold`. Most scenarios write what they observed to `.tmp/e2e/<name>.jsonl` (through `writeEvidence` in `testHelpers`), which Git ignores. `npm run probe:api-versions` prints, as one JSON line, the version range the broker at `localhost:9092` offers for each API the admin and group codecs use (`KAFKA_VERSION` selects another supported cluster).

Live scenarios start in one of three ways, and the text below names which one applies:

- **Exit gate check.** The workflow `.github/workflows/gate.yml` builds a matrix from the checks in `scripts/ci/gate.json`, and each matrix entry runs in its own job, on Node 26 and with `DO_NOT_STOP=1`. An entry is usually one check (for example `e2e-delivery-timeout`); the `decoder-count-performance` check expands into three entries, one per partition. A pull request compares the decoder rows with its own base, the first parent of the tested merge commit, and a dispatch with the base its branch's open pull request merges into; a push leaves them to `.github/workflows/decoder-drift.yml`, which compares every push to `master` and the integration branch with the fixed release baseline (`decoderReleaseBaseline` in `gate.json`, or a 40-hex `baseline` dispatch input) with the same partitions and statistics. The array rows judge steady decoding only: each process first times ten startup rounds (600 decodes), which the record keeps and the report and the job summary show, and only the five rounds after them are judged, so a slowdown that ends within startup fails no row. Hosted runners differ in noise, so a partition whose first round is not clean (a row over a limit or not validly measured) is measured in two more complete rounds on the same runner, and a row fails when it is not clean in at least two of the three; an error or a timeout fails at once, and the record and the job summary show every round. A red drift run blocks the release, never a pull request; every comparison record and log names its role (`pr` or `release-drift`) and both commits. Its command is a Jest run of the listed specs (`jest`), an npm script (`jestScript`) or another shell command (`command`). A cluster check (`kind: cluster`) runs that command through `scripts/testWithKafka.sh`, which starts the Compose file the check names (`docker-compose.yml` by default) on the check's `kafkaVersion`, or on Kafka 4.4.0 when it has none, when its labelled-broker probe finds no running broker; after the command, the workflow collects the Compose logs and removes the cluster with its volumes. A host check runs the command with `bash` and has no cluster. For a check with a nonempty evidence list, once the run step was attempted, whether or not the command passed, this run's stamped evidence is verified against the checked-out tree and the observed broker before teardown; a check with no evidence files has no evidence step. The named live scenarios run their configured command without an external guard. This is the acceptance run.
- **Development wrapper.** A package script built on `test:kafka` (`scripts/testWithKafka.sh`, such as the commands in the table below) probes for a running container with the labels `custom.project=kafkajs` and `custom.service=kafka1`, starts the cluster of `COMPOSE_FILE` (`docker-compose.yml` by default) when it finds none, then runs the configured command. The probe only finds such a broker; it does not select or verify a Compose project. With `DO_NOT_STOP` unset or empty, the wrapper runs `docker compose down` on the selected project after the command or on a trapped error; if the selected Compose project is the project of a fixture that was already running, this brings that fixture down, even one other work uses. Set `DO_NOT_STOP=1` to suppress the wrapper's normal and error-trap teardown. If startup is needed, the startup helper can still remove the selected project between failed attempts. It is for development and is not acceptance.
- **External guard alias.** The GSSAPI, TLS, admin, floor, telemetry, DeleteGroups v3, TxnOffsetCommit v6, API identity and producer-rack package scripts run `node "$P9_CLUSTER_GUARD" …`; the share aliases run `node "$KAFKAJS_LIVE_GUARD" …`. The guard is an executable JavaScript program supplied separately; it is not part of this repository.

Separately, a spec that stops, pauses or resumes a broker through `testHelpers/liveControl.js` (for example the not-enough-replicas scenario) follows one rule: with `P9_CLUSTER_GUARD` and `P9_CLUSTER_MANIFEST` both set, the action goes through that guard and manifest; with neither set, through `docker compose`; with only one set, it is refused. Specs that act on brokers in other ways state their own rule.

Producer delivery, compression and consumer fault scenarios have dedicated gated commands:

| Command | Scenario |
|---|---|
| `test:e2e:delivery-timeout` | An applied Produce with a lost answer ends at the delivery deadline. |
| `test:e2e:oversized-record` | Client request limits, ordered splitting, broker topic limits and valid acknowledgement configurations. |
| `test:e2e:ack-lost` | Lost Produce, Fetch and OffsetCommit answers with separate replay oracles. |
| `test:e2e:topic-lifecycle-produce` | Delete, grow and recreate topics while producing. |
| `test:e2e:not-enough-replicas` | One follower down with minimum in-sync replicas of three or two. |
| `test:e2e:compression` | JavaScript and Java interoperability for each installed built-in codec, plus authentic librdkafka Snappy replay. |
| `test:e2e:decompression-bound` | A compressed batch above the configured output bound halts one partition and permits explicit recovery. |
| `npm run test:e2e:bounded-close` | Captured consumer close, coordinator blackhole, handler and hook detachment, and the actual broker commit versus the local timeout; each case has a 90000 ms budget, with a 3000 ms disconnect deadline plus a 2000 ms teardown allowance, a 5000 ms request timeout and a 10000 ms session timeout for classic only. |
| `npm run test:e2e:auto-commit` | Opportunity-driven cadence: 600 records over 30 seconds with an interval of 5000 ms and at most 8 commit frames in the quiet window, then a graceful broker-confirmed prefix versus a declared connection-loss replay; each case has a 90000 ms budget. |
| `npm run test:e2e:group-faults` | `GROUP_FAULTS_E2E=1`: a duplicate static instance fences exactly one member without rebalancing its peers, a static member returns within its session, and short and long coordinator outages of the group's actual coordinator, one broker at a time with the stop-issued time starting attribution; each arm has a 300000 ms budget, runs alone, and acceptance runs use the Exit gate check `e2e-group-faults`. |
| `npm run test:e2e:fetch-semantics` | `FETCH_SEMANTICS_E2E=1`: read_committed and read_uncommitted groups over open and aborted transactions and control records, a compacted variant, and an oversized first record that is delivered once and committed past; the visibility arms have a 120000 ms budget, the oversized record 90000 ms, and acceptance runs use the Exit gate check `e2e-fetch-semantics`. |
| `npm run test:e2e:fetch-routing` | Healthy partitions progress while a sibling has no leader, hinted and unhinted leader moves meet the idle and busy bounds, and a killed active controller costs no record while each returned broker is read within one long poll, or within 60 s when a second broker was lost with it; each case has a 120000 ms budget, the last one 300000 ms. The eligible follower wire routing is proved by the rack-aware scenario's next-Fetch arm. |
| `npm run test:e2e:fetch-sessions` | `FETCH_SESSIONS_E2E=1`: forced-on Fetch-session correctness on the racks compose, a 2001-partition limit probe before large-assignment conclusions, 20-partition delivery in every assignment mode, pause, seek, final-partition forgetting, leader move, recreation, bounce and socket-fault cases, and a sparse eligible-follower case with either assignment flag; each case has a 120000 ms budget. |
| `npm run test:e2e:fetch-sessions-capacity` | `FETCH_SESSIONS_CAPACITY_E2E=1`: the eight-slot compose variant, more than eight independently assigned consumers, observed fallback, rejection or eviction, and a same-group oracle control; each case has a 180000 ms budget. |
| `npm run soak:consumer-churn` | Four measured consumer phases with independent durability, offset, delivery and resource checks; the Exit gate check `consumer-churn` runs the same profile for acceptance. |

Routing evidence delimits stable membership and reads actual committed offsets. A complete Fetch response with a cut trailing record batch is covered by the unit Fetch-round suite: complete preceding batches remain deliverable without a partition halt. This differs from a truncated network frame and from a complete corrupt record batch.

Each physical spec runs alone. Every row of the table has an Exit gate check of the same name with the `e2e-` prefix (for example `e2e-ack-lost`; the soak's check is `consumer-churn`). Each of these checks is a cluster check that lists evidence: its command runs through `scripts/testWithKafka.sh`, which starts the cluster, the workflow verifies this run's stamped evidence while the cluster of the observed broker version is still running, then collects the Compose logs and removes the cluster with its volumes. Physical log records, broker committed offsets and handler deliveries are separate observations. Throughput and latency numbers come from the report-only [benchmark report](#benchmark-report) (`.github/workflows/bench.yml`), which gates nothing.

Each command records its broker, Node, wire versions, configuration, tested tree (`KAFKAJS_TREE`) and lane in stamped JSONL evidence. Physical log contents, committed offsets and handler deliveries are separate checks. The transaction-restart scenario also verifies that a forced close with an unknown commit never publishes staged offsets locally, while the broker's commit may already have applied. Each spec's admission probe must pass before final disconnect. When a scenario runs through the external guard instead, the guard validates Compose ownership and cached images, refuses image pulls and retains logs before removal.

Both Fetch-session scenarios run as the Exit gate checks `e2e-fetch-sessions` and `e2e-fetch-sessions-capacity`, which verify evidence while the brokers are alive and before teardown. Session correctness is required even when the default stays false. Timed default selection and hot-path costs come from the benchmark report, which gates nothing; a default changes only on those numbers.

The authentic librdkafka Snappy capture is in `src/protocol/fixtures/librdkafka/`: one batch of five records that `kcat` 1.7.1 (librdkafka 2.8.0) wrote to a throwaway Apache Kafka 4.3.1 broker, byte for byte as the broker stored it. `snappy-record-batch.json` is its manifest (producer, provenance, digests, framing, the raw records and the expected public records), `snappy-record-data.bin` is the uncompressed record section that snappy-java 1.1.10.7 produced from the batch's body, and `corpus.txt`, `kafka-dump-log.txt` and `kcat-consume.jsonl` are the original corpus and the reference decoders' output. The body is raw Snappy, not xerial framing. `src/protocol/message/compression/librdkafkaSnappy.spec.js` needs no broker: it checks the digests and the raw framing, compares the records a strict local parser reads from the acquired record section with the manifest, decompresses the stored body with the built-in codec and compares it byte for byte with that section, and holds the Fetch decoder and a public consumer over a scripted Fetch to the manifest's expected public records. It never recompresses the body. The live replay in `test:e2e:compression` sends the captured body unchanged and checks what a broker stores and serves; this validator says nothing about that. JavaScript or Java generated data is not a substitute for the capture, and `src/protocol/message/compression/fixtures/librdkafkaCapture.js` refuses to run without it.

`npm run test:e2e:exactly-once-chaos` checks committed transactional-copy output against 20,000 input records over six partitions, including connection replacement and clean and hard rolling broker restarts. Aborted physical records are counted separately. `npm run test:e2e:txn-epoch-overflow` exercises 32,768 committed transactions on a broker with transaction version 2. `npm run test:e2e:txn-id-expiry` uses `docker-compose.txn-expiry.yml`; it checks the configured broker expiry values before committing, idling and resuming the same transactional id. The transactional arm of `npm run test:e2e:idempotent-pipelining` checks a single Produce request in flight.

The awaited-listener scenario is `src/consumer/__tests__/rebalanceListenerLive.spec.js` (`REBALANCE_LISTENER_E2E=1`, `npm run test:e2e:rebalance-listener`, evidence `rebalance-listener.jsonl`). It checks eager, cooperative and consumer-protocol groups with two members, six partitions and 600 records, each arm under a 90000 ms case budget. It proves hook return before first delivery and compares each successful eligible final commit with that episode's saved position using a broker read before release. Its acceptance run is the Exit gate check `e2e-rebalance-listener` on Kafka 4.4.0 and Node 26; the package script is a development wrapper, not acceptance. Benchmarks are reported, not gated.

The coordinator scenarios keep static replacement separate from short-outage membership windows. The unit Fetch chunking suite splits independent response frames through the real connection and broker path and retains any failing seed. Classic subscription versions zero and two, valid empty assignments and scarce partitions have independent Java bytes and fields. Live evidence keeps broker commits separate from log and handler delivery.

Connection setup is covered by deterministic fake-socket cases for dial, ApiVersions, whole-SASL expiry, cancellation, node-state retention and late work. `blackhole(id)` holds future scripted dials until the client budget expires; `up(id)` restores only future dials. The connection-setup live scenario checks the declared attempt windows, reset after recovery and acknowledged record identity on the configured broker.

`src/network/__tests__/connectionSetupLive.spec.js` (selected by `CONNECT_SETUP_E2E=1`) checks growing setup budgets, a reset after ready and the explicit flat legacy timeout; it has no package script and no Exit gate check, so run it with Jest against a running cluster. `src/network/__tests__/idleReapingLive.spec.js` (`IDLE_REAP_E2E=1`, Exit gate check `e2e-idle-reap`) checks producer close/reopen, raw durable records, committed offsets and stable consumer delivery, plus a held long poll. That check runs Jest with `--forceExit`, so it does not observe natural exit. The idle soak (`node --expose-gc scripts/soak/soak.js --profile idle`, no package script or CI job) uses a separately counted producer with `connectionsMaxIdle: 5000` and the production-default metadata age. Each cycle has three sends and two 6000 ms idle waits. Both idle readings require zero open sockets, no live socket identities and no queued requests before explicit disconnect. Every reopened socket must have a fresh creation ID, with at most one live socket per current advertised or bootstrap endpoint. A metadata refresh may open an additional healthy endpoint. The stamped cycle includes warmup, warmIdle, before, idle and reopened, with live identities and the current endpoint inventory. Its polling member is counted separately. The soak does not call `process.exit`, so a handle left behind keeps it from ending: it is the arm that observes natural exit. A skipped arm, shortened soak or missing stamped evidence is not acceptance.

The GSSAPI scenario uses `docker-compose.kerberos.yml` with the KDC fixture, realm `KAFKAJS.TEST`, service `kafka/localhost@KAFKAJS.TEST`, a separate one-minute nonrenewed ticket cache and a 15000ms reauthentication setting. Its acceptance run is the Exit gate check `e2e-gssapi`, which builds the KDC image, pulls the Kafka image and installs the Kerberos client binding before it starts the fixture. The `test:e2e:gssapi` alias calls the external guard named by `P9_CLUSTER_GUARD` instead, after the fixture and exact optional peer are prepared. It proves service selection, no-layer negotiation, observed ticket expiry, renewed reconnect, same-socket reauthentication and a produce/consume round trip against raw log, commit and handler oracles. With GSSAPI_E2E unset the spec skips; that is never a passing gate. With it set, a missing peer, wrong version, unreadable keytab or unbootable KDC fails or blocks the gate. Under the external guard, an uncached image also blocks the run, because the guard never pulls images. The Kerberos broker logs `org.apache.kafka.common.security` and the network `Selector` at DEBUG, because the broker reports a failed GSSAPI exchange below INFO. The packed smoke separately proves import and PLAIN work with the addon absent and that GSSAPI then reports the actionable typed error. Native platform coverage is recorded by CI.

`test:e2e:tls-negative` runs `src/network/__tests__/tlsNegativeLive.spec.js` on `docker-compose.tls-required.yml`: the base cluster plus a listener on 9193–9195 that requires a client certificate. The client certificate is issued at run time from the tracked test CA by `scripts/generateKafkaCertificates.sh --client <dir>` into an ignored directory, and removed afterwards; no private key is committed. A client-certificate request completes first. Then the one-way listener refuses an untrusted CA and a wrong server name, the required listener refuses a client without a certificate, a plaintext client on 9093 and 9193 reaches the frame-cap diagnostic (the bytes each listener sent are recorded), and a TLS client on 9092 keeps its connection error and logs one warning. Its acceptance run is the Exit gate check `e2e-tls-negative`; the package alias calls the external guard named by `P9_CLUSTER_GUARD`. `src/network/__tests__/tlsNegative.spec.js` covers the same outcomes against local servers without a broker.

Admin lifecycle and ledger checks run without a broker. The admin live scenarios are the Exit gate checks `e2e-admin-ledger`, `e2e-admin-lifecycle`, `e2e-admin-quota`, `e2e-admin-tokens`, `e2e-admin-logdirs` and `e2e-admin-tiered`, which run against the Compose cluster `COMPOSE_FILE` selects. Their package aliases call the external guard named by `P9_CLUSTER_GUARD`. Inside a running scenario, the admin fixture (`src/admin/__tests__/fixtures/liveAdmin.js`) acts on brokers through the guard and its manifest when `P9_CLUSTER_GUARD` and `P9_CLUSTER_MANIFEST` are both set, and through Compose when neither is; setting only one of the two is refused. A skipped scenario or missing fixture is not acceptance. Each run records the actual broker version, negotiated API versions, tested tree, settings, oracle observations and cleanup result before teardown. The Exit gate runs them on Kafka 4.4.0 and Node 26. Raw receipts, such as the broker byte counter of the quota scenario, go to `LIVE_WORK` when it is set and to `.tmp/e2e` otherwise.

| Script | Fixture | Evidence |
|---|---|---|
| test:e2e:admin-ledger | ordinary cluster and separate ACL companion | admin-ledger.jsonl |
| test:e2e:admin-logdirs | two formatted log directories | admin-logdirs.jsonl |
| test:e2e:admin-tokens | per-run delegation-token key and SASL | admin-tokens.jsonl |
| test:e2e:admin-lifecycle | ordinary cluster and held transport | admin-lifecycle.jsonl |
| test:e2e:admin-quota | ordinary SASL cluster and broker byte counter | quota-throttle.jsonl |
| test:e2e:admin-tiered | pinned remote-storage plugin | tiered-offsets.jsonl |

The tiered scenario requires a real upload, local eviction and retained-record read. Plain-topic sentinels cannot replace it. Quota acceptance requires the fixed matched control, quota and recovery windows and an independent broker byte receipt. Run credentials are generated and removed per invocation; diagnostic evidence contains no credential material.

The exit gate (`.github/workflows/gate.yml`, with its checks in `scripts/ci/gate.json`) runs each live arm as its own job on a fresh runner. A job passes only when Jest reports every title listed for it as passed and none as skipped, so a spec that skips itself fails the job. A check may set `kafkaVersion` (`major.minor.patch`) to run against another broker release; the workflow passes it to Compose as `KAFKA_VERSION`, and without it the gate's default release applies.

| Check | Compose file | Flag | What the job prepares |
|---|---|---|---|
| e2e-gssapi | `docker-compose.kerberos.yml` | `GSSAPI_E2E` | the KDC image built from `testHelpers/kerberos/Dockerfile` onto a pinned Ubuntu base, the exact optional `kerberos` peer, and a fixture directory |
| e2e-tls-negative | `docker-compose.tls-required.yml` | `TLS_NEGATIVE_E2E` | the tracked TLS fixtures; the spec issues its client certificate |
| e2e-oauth-helpers | `docker-compose.oauthbearer.yml` | `OAUTH_HELPERS_E2E` | nothing |
| e2e-idle-reap | `docker-compose.yml` | `IDLE_REAP_E2E` | nothing |
| e2e-admin-ledger | `docker-compose.yml` | `ADMIN_LEDGER_E2E` | nothing |
| e2e-admin-lifecycle | `docker-compose.yml` | `ADMIN_LIFECYCLE_E2E` | nothing |
| e2e-admin-quota | `docker-compose.yml` | `ADMIN_QUOTA_E2E` | nothing; the brokers expose JMX on a container-local port through the image's own launcher, so `kafka-*.sh` tools run with `docker exec` are not affected |
| e2e-admin-tokens | `docker-compose.tokens.yml` | `ADMIN_TOKENS_E2E` | a per-run delegation-token key, masked in the job log |
| e2e-admin-logdirs | `docker-compose.logdirs.yml` | `ADMIN_LOGDIRS_E2E` | nothing; the brokers format both directories |
| e2e-admin-tiered | `docker-compose.tiered.yml` | `ADMIN_TIERED_E2E` | the Kafka 4.4.0 storage test jar from Maven Central, checked against its SHA-256, and a remote-tier directory shared by the brokers |

DeleteGroups v3: `npm run test:e2e:delete-groups-v3` runs on the default Kafka 4.4.0; `KAFKA_VERSION=4.3.2 npm run test:e2e:delete-groups-v3` is the old-version control, the Exit check `e2e-delete-groups-v3-kafka-4-3`. The scenario deletes a stopped group that holds a committed offset and checks the result, the group's absence and its missing commit, then refuses a missing group and a group with a member under their own ids; at v3 each result carries `errorMessage`, at v2 it does not. This command runs through the cluster guard script named by `P9_CLUSTER_GUARD` and requires observed-version evidence.

Transactional topic IDs: `npm run test:e2e:txn-offset-commit-v6` runs on the default Kafka 4.4.0; `KAFKA_VERSION=4.3.2 npm run test:e2e:txn-offset-commit-v6` is the old-version control for v5, the Exit check `e2e-txn-offset-commit-v6-kafka-4-3`. The scenario records raw committed next offsets and separate physical and committed-visible record sets: a transaction writes records and commits the group's next offset with them, the raw offset stays at its baseline while the offsets are staged and while the commit is held, an aborted transaction's larger offset never lands, and a topic whose id the cache does not hold keeps the whole request at v5. The version is read from the wire and from the table the broker advertised. This command runs through the cluster guard script named by `P9_CLUSTER_GUARD` and requires observed-version evidence.

Broker identity: `npm run test:e2e:api-identity` runs on the default Kafka 4.4.0; `KAFKA_VERSION=4.3.2 npm run test:e2e:api-identity` is the old-version control, the Exit check `e2e-api-identity-kafka-4-3`. The scenario reads the ApiVersions requests off the wire: a bootstrap broker is named no identity and a known node is named its cluster id and node id. The misroute arm sends a node's connection to another broker: a 4.4 broker answers `REBOOTSTRAP_REQUIRED`, the client recovers once and the next public operation succeeds, while a broker below 4.4 completes the negotiation at v4 and does not notice. This command runs through the cluster guard script named by `P9_CLUSTER_GUARD` and requires observed-version evidence.

The development-only Java share member uses the existing Java launcher and its cached Maven
jars. Run `timeout 600 scripts/e2e/javaConsumer/run.sh --role share-member --probe` to compile
and eagerly load its share classes without contacting a broker. The role uses explicit ACCEPT
decisions and reports exact decimal-string offsets with optional delivery counts. Its
`--halt-after N` arm halts after flushing the Nth record, before acknowledging it or committing
that poll, with no close or shutdown hook. See the [Java member instructions](../scripts/e2e/javaConsumer/README.md)
for the argument, output and exit contracts. Broker-free launcher tests use tool doubles;
Java compilation and a successful probe are prerequisites, and do not certify interoperability.

Share-group scenarios run on `docker-compose.share.yml` (a broker minimum share-record lock of 1000 ms, share sessions of 6000 ms and heartbeats of 1000 ms) or on `docker-compose.share-limit.yml` (the same, plus at most 2 share sessions per broker and at most 2 members per share group), selected with `COMPOSE_FILE`; the base cluster refuses a group lock below 15000 ms. Neither variant sets a dead-letter queue (`errors.deadletterqueue.*`), and a tooling test fails if one does. Before its first member joins, a scenario sets its group configs with `setShareGroupConfigs` from `testHelpers/shareFixtures.js`, which resolves only once `describeConfigs` reads every value back as a group config, and gives each topic a fresh name that contains the scenario's name. `scripts/protocol/brokerFeatures.json` records the finalized `share.version` of each broker line, captured on 2026-10-18 from default clusters: 1 on 4.2.2 and 4.3.1, 0 on 4.1.2 (supported, not finalized) and no key on 4.0.2 (not supported). A broker line is added by probing that broker, never written by hand. Against a running fixture, the probe flags `--all --record=scripts/protocol/brokerRanges.json --record-features=scripts/protocol/brokerFeatures.json` record both tables again; the `probe:api-versions` package script forwards one flag only, so it cannot record both.

Independent broker captures live in `scripts/protocol/captures/<version>/`: `apiVersions.json` (the numeric API ranges and the feature envelope the capture reader checks) and the three raw outputs it was projected from, `broker-api-versions.txt`, `kafka-features-describe.txt` and `wire-apiversions-v4.jsonl`. A line is captured by the `Kafka broker captures` workflow (dispatch it with the full SHA to capture with): one job and one fresh Compose cluster per version, `kafka-broker-api-versions.sh` and `kafka-features.sh describe` run inside `kafka1`, and `node scripts/protocol/wireFeatures.js localhost 9092` (Node built-ins only, no client code) run from the runner against the same cluster, the three taken back to back with no change in between. A Kafka 4.4.0 cluster has `share.version` upgraded to 2 before the first capture; the capture records that state and a 4.3.2 cluster is recorded as it is. The job also records the client tables with the probe and dry-runs the import, so a changed tool output format fails the job. The artifact is imported with `node scripts/protocol/importCaptureArtifacts.js --artifact <dir> --version <version> --tables <dir>/client-tables`, which checks every digest, the broker version and commit read off the broker's own startup lines, the agreement of the two tools with the wire line, and the client tables against the capture; a disagreement or a missing required field stops the import. Tables and captures are never written by hand.

Kafka 4.4 codec verification: the ApiVersions v5, TxnOffsetCommit v6 and DeleteGroups v3 codecs are compared with the Apache 4.4.0 vectors in both directions by their own request and response specs, and `src/protocol/requests/kafka44Verification.spec.js` adds the cases those vectors do not carry (the v5 request frame and its response header, response topic ids in another order than the request, and the null, empty and custom per-group messages). The four 4.4 live checks `e2e-api-identity`, `e2e-txn-offset-commit-v6`, `e2e-delete-groups-v3` and `e2e-rack-aware-producer` are retained unchanged: each asserts the version it observed on the wire, not that a request succeeded.

### Scenario lanes

A scenario that holds with no fault injected runs on two lanes from one file: `describe.each(lanes())` from `testHelpers` gives it `fake` (the unit lane, in process) or `docker` (under `npm run test:kafka`, which exports `KAFKAJS_LANE=docker`), and `KAFKAJS_SCENARIO_LANES=fake,docker` asks for both. A scenario that injects a fault (a held answer, a dropped frame) runs on the fake lane unless the fault can be injected on a live cluster too.

`Gate`, `Schedule` and `interleavings` in `testHelpers` hold a call until a test releases it and list the orders in which several held calls can be released (every order up to six calls, a seeded sample above): that is how a spec puts two operations in a chosen order. `createResourceProbe` reports listeners, sockets, queue depth, ledger and obligation sizes, event-loop resources and the settled heap, for specs that compare what a client holds before it is built and after it is torn down.

### Evidence stamps

`writeEvidence` stamps every line with `at`, `brokerVersion` (the version the running broker reports through `docker compose exec`, checked against `KAFKA_VERSION`: a mismatch refuses the line), `wireVersions` (the version each API was sent at, when the scenario states them), `node`, `config` (the client options; the value of any option named like a credential, such as a password, secret, token, key, certificate or AWS access key id, is replaced by `[redacted]`), `tree` (`KAFKAJS_TREE`, `unfrozen` when unset) and `lane`. The stamps always come from the run: a record cannot claim another one, and a `toJSON` on the record is ignored. A unit spec supplies them with `useEvidenceRun({ … })` instead of Docker. `node scripts/evidence/verify.js --broker <version> <files>`, run from a clean checkout while the cluster that produced the files is still up, recomputes the checked-out commit itself and exits 0 only when every line carries every stamp and its `tree`, `node` and `brokerVersion` equal the verified values on the docker lane.

Consumer churn and broker bounce use separate fresh run identities and evidence archives. Their acceptance runs are the Exit gate checks `consumer-churn` and `e2e-broker-bounce` on Kafka 4.4.0 and Node 26; each checks the observed broker version and tested tree, verifies evidence while the brokers are still available, collects the Compose logs and then removes the cluster. A timeout, missing control or failed cleanup is a failed run. Numerical performance comparisons come from the benchmark report.

### Benchmark report

`.github/workflows/bench.yml` is dispatched by hand and gates nothing. It starts one Compose cluster on Kafka 4.4.0, installs the packed fork and `kafkajs` 2.2.4 into separate prefixes and runs `scripts/benchmarks/report.js` over the entries of `scripts/benchmarks/manifest.json`: the benchmarks that run alone, without a live guard, on that cluster. Each arm runs three times. The report gives the median and the minimum to maximum of every metric and, where both arms measure it through the public API, the ratio of the fork to 2.2.4. A benchmark that crashes, exits nonzero or prints an unusable metric becomes an `error` row with its reason, and the report is uploaded either way as the `bench-report` artifact (`bench-report.md` and `bench-report.json`). There is no threshold: a person reads the numbers before a release.

The workflow's optional `rows` input (comma-separated manifest names, passed to `report.js --only`) runs just those rows; every other row is listed as `not selected`, and an unknown name stops the report. Empty runs every row except those marked `namedOnly` in the manifest, which run only when named.

The `compare-*` rows run the same workload through the public API of the fork and of `kafkajs` 2.2.4 (`scripts/benchmarks/clientCompare.js`). Each row runs five times per arm whatever `--runs` says, and the arms take turns (fork, 2.2.4, fork, …), so drift on the runner reaches both alike. A produce run sends for 30 s after a 5 s warm-up that is not measured; a consume run produces its corpus untimed and does not measure its first tenth. The corpus is laid out the same on both arms, whatever the settings: each arm's own client writes it (loading the other package would break the arms' isolation), not idempotent, with no linger and a one-byte batch size, in sends of 500 records where record `i` goes to partition `i % partitions`, so each send leaves one batch per partition and neither package's partitioner or batching defaults shape what the consumers read; each arm's notes give the layout. One batch per partition per send holds only while a send of 500 records fits one request, which is true for every manifest row. Before measuring, a run checks that each partition holds exactly the records the layout puts there, so a retried or lost send fails the run; the order of the batches inside a partition is not checked. Each consume corpus is read several times, each partition sought back to its first offset after its last record, so that a run measures at least 35 s: a 200-byte corpus (10,000,000 records) is read four times, enough for a client reading 1,000,000 records per second, and the 1 KiB corpus (4,000,000 records, as much as the runner's disk holds comfortably) five times, enough for twice the fork's fastest 1 KiB rate. Each run creates its topic with `waitForLeaders: false` and waits for the leaders itself: both packages wait by default, and kafkajs 2.2.4's wait gives up when a KRaft broker does not know the topic yet. An arm with a run under 30 s of measured work is `inconclusive`. Beside the table, each arm shows the median, minimum, maximum and spread ((max − min) / median) of every metric; the table's ratio is the fork's median over 2.2.4's. The rows cover 200-byte and 1 KiB records, LZ4 (the fork's built-in codec; for 2.2.4, which has none, the benchmark registers an `lz4-napi` frame codec of the same package), 3 and 12 partitions, and produce latency. Thirteen more produce rows cover how a client holds each record. They run only when a dispatch names them (`namedOnly` in the manifest; an empty `rows` input leaves them out, and the report says so), because with the rows below the compare rows would no longer fit the `bench` job's limit together. Each reports messages per second, the ratio and CPU per message. `compare-produce-throughput-100k` sends 100 KiB values, 8 records per send; `-1m` values of 1,000,000 bytes, one record per send; `-15k` and `-17k` values of 15 KiB and 17 KiB, 32 records per send, either side of 16 KiB; `-12p-keyed` 200-byte records over 12 partitions, record `n` of the measured window keyed with `n` written in seven digits so every key is as long as every other and both arms give the same record number the same key (`-12p` has no keys, so a send rarely reaches every partition); `-string-200` and `-string-1k` string values instead of Buffers; `-100k-gzip` 100 KiB values, 8 per send, compressed with gzip, the codec both packages ship in `node:zlib`; `-100k-lz4` the same values compressed with LZ4 (the fork's built-in codec; for 2.2.4 the registered `lz4-napi` frame codec); `-coalesced` rounds of 100 one-record sends issued without awaiting any and then all awaited, on one partition with the default linger (2.2.4 sends each call as its own request); `-fanout-100p` 500 keyed 50-byte records per send over 100 partitions; `-custom` a plain partitioner that places record `n` of the measured window in partition `n % 12` on both arms (its count starts again at 0 when the window starts, so the routing does not depend on what the warm-up sent; the arm's notes report the partitioner in force as the custom one and every other producer setting as the package's defaults, and the other rows use each package's own default partitioner); and `-headers` 20 string headers on every record. Eight more named-only rows isolate what the fork's defaults hide. `-12p-keyed-idempotent-off`, `-fanout-100p-idempotent-off` and `-custom-idempotent-off` are the rows `-12p-keyed`, `-fanout-100p` and `-custom` with `--fork-idempotent false` added to the command and nothing else changed. Each send in them is awaited before the next is issued, so they show the overall effect of turning idempotence off on one send that spreads its records over many partitions, with no later send contending with it. `-custom-concurrent` and `-custom-concurrent-idempotent-off` are the `-custom` row with `--concurrency 4` (four loops, each awaiting its own send of 500 records, so up to four send promises overlap; with 12 partitions and the custom partitioner every send reaches all of them) and the second with `--fork-idempotent false`. 500 records over 12 partitions put at most 42 records, 8,400 value bytes, on a partition, under the producer's 16,384-byte `batchSize`; two adjacent sends put at least 16,600, over it, so a manifest test pins that overlapping sends cannot share one batch of a partition. With overlapping loops there is no round, so these rows report `messagesPerProduceRequest` (the messages of the window divided by the Produce requests completed in it, an aggregate that cannot tell partitions or sends apart) in place of the per-round counts. The concurrent pair measures the whole effect of idempotence under four outstanding sends: producer identity and sequencing, queueing, batching and the per-partition hold together. It does not isolate the hold, and the gap between the awaited pair and the concurrent pair is not the hold's cost, since concurrency can change the rest of the idempotent path too; no row here observes a due batch held behind an unsettled batch of its partition. Compare fork with fork. The 2.2.4 arm of each row has different defaults; its median and its leader counts are a reference for drift between the blocks of a dispatch. Select the twins in one dispatch: they then share a runner and a cluster, but the report runs the rows as separate blocks, one after the other, alternating fork and 2.2.4 inside each block (five runs per arm and one diagnostic run), each on its own topics. Compare the fork medians and their ranges across the twin blocks and use the repeated 2.2.4 median to see drift; a large directional effect (the linger pair) is readable from one dispatch, a small one is not: pair the configurations on one runner and cluster, alternate their order, repeat the dispatch at least three times and report the spread across the paired differences. `-custom-linger0` and `-custom-linger5` are the `-custom` row with `--fork-linger 0` and `--fork-linger 5` added and nothing else changed. One awaited send of 500 records leaves at most 42 records, 8,400 value bytes, in each of 12 batches, far under `batchSize`, and no later send joins them, so with a linger above 0 every round waits the whole linger for records that never come: the pair shows what that wait costs the rate (the 2.2.4 arm ignores the flag, and its two runs are the drift reference). `-single-send` sends one record at a time to one partition, so every round must complete exactly one Produce request on both packages; the report requires a median of 1 and a maximum of 1 (a median of 1 with an occasional extra request in a round is an error row), so a dispatch of it calibrates the request event for that one shape. It does not show that the counts of other shapes are attributed completely. The flags `--batch`, `--unawaited` (whose round issues every send in one tick and waits for all of them to settle, on failure too, before closing the probe or disconnecting), `--concurrency` (1 to 64; a failed send stops every loop from starting another and the run waits for the sends already started), `--keys index`, `--headers`, `--partitioner` and `--value-type` of `clientCompare.js` shape the rows, and each arm's notes show the ones in force; `--fork-linger N` (0 to 2147483647) and `--fork-idempotent true|false` pass only the explicit `linger` (0 by default) or `idempotent` (true by default) option to the fork's producer (they cannot go with `--settings same`), kafkajs 2.2.4 ignores them, each arm's notes show the explicit overrides it applied or ignored (for large `--fork-linger` values where `linger + requestTimeout` exceeds the fork's 120,000 ms default delivery deadline — above 90,000 ms at the default 30,000 ms `requestTimeout`; both manifest linger twins are below that point — the fork raises its effective delivery deadline to `linger + requestTimeout`), and the report makes every row of an arm an error row (with no numbers in the main table or detail table, keeping the rejected runs in the raw evidence) when one of its runs, the extra one included, did not report exactly the overrides its row's command names (applied on the fork, ignored on 2.2.4); `--probe on` (never part of a row's command) adds the call-time, memory, collection and Produce-request measurements. A send must fit one request and one batch: the fork's sticky placement can put all of a send's records in one partition, so the records per send times the record size stays under the 1 MiB that the producer's `maxRequestSize` and the topic's `max.message.bytes` allow by default (a manifest test checks it for every produce row against the fork's own request budget at the default 1 MiB limit, with records at their real encoded size and, for any way a send's records can split over the partitions it can reach, a batch header and partition framing for each of them and the fork's built-in codec bound of the split; this models the fork's producer, so the LZ4 frame codec that the benchmark registers for 2.2.4 is not bounded by it), which is why the 1 MiB row uses 1,000,000 bytes. The corpus of a row with large values holds at most 64 MiB of distinct values (1,024 values at most). A run with none of the shape flags and a time window sends the first values of the corpus on every send, as the produce rows always did, so the figures of the five older produce rows stay comparable over time; every other run walks the corpus, starting again at the first record when its measured window starts, so both arms walk the same deterministic sequence of records from the start of the window whatever their warm-up managed; how many records and rounds each arm sends before the window ends is its own, so the two sequences match only as far as the shorter one goes. The first send carries the keys and headers of the row too. Each run creates a fresh topic on the one cluster; nothing makes the two arms' topics place their partition leaders on the same brokers, so each arm's notes list the partitions each broker led at the start of every run, a snapshot taken while the topic is set up, before the warm-up, that names no partition's leader and records no change during the window (a different placement moves both the rate and the requests per round). The rates are closed-loop throughput: a send is offered only after a completion, so slow replies suppress later offers, and the rows say nothing about a fixed arrival rate, backlog or latency tails. `-coalesced` offers the calls together; it does not check that they leave as fewer requests. A produce-throughput row measures messages per second, CPU per message and the window in its five runs, which add no clock read, timer or observer of their own (the timed window reads its clock once per round, as it always did), so what the other figures cost never reaches those two. The other figures come from one extra run per arm, after the five, with `--probe on`, reported without a gate and outside the medians of the five (the row says `runs` 1 for them): `sendCallMicrosP50` and `sendCallMicrosP99` (the time from calling `send()` to its return of a promise, with the request already built and the reply not awaited), `peakRssBytes` and `peakArrayBuffers` (the largest of the readings taken every 100 ms inside the window and of two endpoint readings, taken immediately before the window opens and immediately after it ends, outside the rate's two marks) and the garbage collections of any kind that started in the window, each counted by its start with its whole pause, as a count and a total pause per 10,000 messages, and the Produce requests each round (one awaited round of sends) completed, as the median and the largest count of a round (`produceRequestsPerRoundP50` and `produceRequestsPerRoundMax`, counted from the producer's `request` instrumentation event, which both packages emit; the event names no partitions, so the partition batches those requests carried are not counted; a round, or with `--concurrency` the whole window, that completed no Produce request fails the extra run, since the event then did not reach the probe in time or named another API, and the report treats a count of zero as an error row, never as a measurement; counts alone cannot show a partial loss of request events); the window is the one the rate is measured over: the extra run takes the window's two marks from the performance clock, the clock the collection entries are on, computes its rate and its time window from those same two readings and gives them to the collection recorder, which registers its observer before the window opens (the five timed runs keep the monotonic clock). The extra run reads the monotonic clock twice per `send()` call, and the memory timer, the collection observer and the request listener run in it; neither arm gets a different treatment, and nothing here shows what they cost in the extra run, so compare its figures between the arms and not with another row's. A consume row also reports CPU time per message, the JavaScript thread's share of it (`mainThreadCpuMicrosPerMessage`, from `process.threadCpuUsage`; each run says whether its Node has it, an arm leaves the row out with a note only when every run says no, and a run that has it but does not report it is an error), the major garbage collections that started in the measured window (`fullGcCount`, by the entries' start time, counted after the window once late entries have arrived), event-loop delay percentiles, Fetch requests with bytes and messages per Fetch (from the `consumer.network.request` event; they are estimates over the delivery window, because a Fetch whose response carries the first measured records can fall before the window starts), the Fetch version and the consumer settings in force. The packages' defaults differ (the fork checks CRCs, has a smaller in-flight limit and a longer session timeout), so `compare-consume-throughput-same` and `compare-consume-throughput-1k-same` give both arms one explicit configuration, 2.2.4's defaults without CRC checking: a gap that stays there is code, not defaults. The producer defaults differ too, so `compare-produce-latency-same` and `compare-produce-throughput-same` run both arms with one explicit producer configuration, 2.2.4's behaviour set on the fork's options; the default rows show what a user gets without settings:

| producer setting | fork default | 2.2.4 default | `-same` rows |
| --- | --- | --- | --- |
| `idempotent` | `true` | `false` | `false` |
| `maxInFlightRequests` | 5 | unbounded (`null`) | `null` |
| `retry.retries` | 2147483647, bounded by `deliveryTimeout` (120 s) | 5 | 5 |
| `linger` | 0 | none: every `send()` is its own request | 0 |
| `batchSize` | 16384 bytes per partition batch | none: a `send()` is one batch per partition | 1048576 (a 500-record send stays one batch per partition) |
| partitioner (keyless records) | `UniformStickyPartitioner`, adaptive | `DefaultPartitioner` (round robin) | `DefaultPartitioner` |
| `acks`, compression | -1, none | -1, none | the row's |

**Comparing producer CPU costs.** The latency rows report process CPU time per awaited send
(`cpuMicrosPerSend`) and main-thread CPU time per send (`mainThreadCpuMicrosPerSend`).
The throughput rows report main-thread CPU time per message (`mainThreadCpuMicrosPerMessage`).
The measurements exclude warm-up. On Node versions without `process.threadCpuUsage`, the
report explains why main-thread measurements are unavailable.

Select these rows by name in the benchmark workflow. They do not affect the CI verdict.

| Row | Workload | Measurement |
|---|---|---|
| `paired-produce-cpu` | Await each single-message send | Main-thread CPU per send |
| `paired-produce-cpu-planted` | Run the base build with `--busy-micros-per-send 5` to add 5 µs of work per send | Sensitivity of the per-send comparison |
| `paired-produce-throughput-cpu` | Send batches of 500 keyed Buffer records with two headers each | Main-thread CPU per message |

Each round runs the build from `base_ref` (the integration branch by default) twice,
as `fork@base` and `fork@base-aa`, and runs the candidate once. The candidate is the
workflow branch (`fork`) or the modified base workload (`fork@base-planted`) for the
planted control. If the base build cannot be packed, the paired rows report errors
and other rows still run.

Each comparison uses 13 rounds regardless of `--runs`. The report excludes the first
round from the verdict. In the next 12 rounds each of the six possible orders occurs
twice. This balances each build's position in the schedule. Performance can still
drift during the run.

For each measured round, the control difference `a` is the second base arm's value
(`fork@base-aa`) minus the first arm's value (`fork@base`), regardless of run order.
The candidate difference `d` is the candidate value minus the mean of the two base
values. The report uses the mean of the two middle values for an even number of observations.

A change is shown only if all 12 measured rounds complete, the relevant measurements
and window checks are valid, at least 11 differences have the sign of the median
`d`, and `abs(median(d))` exceeds `median(abs(a))`. The table also reports the
largest absolute control difference. Other metrics provide context. A result of
`not shown` leaves the size and direction of a possible change unresolved.
The planted control tests sensitivity for single sends only.

`compare-produce-throughput-same`, `compare-consume-throughput-same`, `compare-consume-throughput-1k` and `compare-consume-throughput-1k-same` also take a CPU profile per arm (`node --cpu-prof`) in one extra run after the five, which is not in the medians; the profiles are in the `bench-ordinary` artifact under `bench-raw/<row>/<arm>-cpu-profile/`. With both arms, the compare rows that run without being named are currently planned at about 215 minutes of the `bench` job's 300-minute limit, and the twenty-one named-only rows at about 155 more (together about 370, which with the job's setup would not fit); these are planning figures from the cost model, with the diagnostic runs counted, and not a measurement of setup time. The plan comes from the cost model in `scripts/benchmarks/adapters/clientCompare.js` (`plannedSeconds`, with its per-run overhead and per-record and per-byte costs), fitted to an earlier run of the `bench` job on a GitHub-hosted runner with Kafka 4.4.0 and Node 24, the job's settings. That earlier run took 92 minutes for the compare rows it had then; the previous model, with a 15-second overhead per run and corpus rates taken from a 200,000-record run, had planned those rows at 206 minutes.

The `stickyBalance-healthy` and `stickyBalance-slow-broker` rows compare round robin, uniform sticky and adaptive sticky partitioning, each with an A/A copy of its reference: 24 rounds on a healthy cluster (A/A limit 3 % of p99), and 9 with one broker's answers delayed 300 ms after the warm-up (A/A limit 10 %). The slow-broker row offers 120 000 sends in 6 s and drains until every send settles, at most 130 s. Every offered send ends delivered, rejected or unsettled. `rejected` counts every rejection; `refused` is the part of it that the full buffer refused (`KafkaJSBufferExhaustedError`, never partitioned), so other rejections are `rejected` minus `refused`. Whatever a row's status, its details show a table of each arm's delivered, rejected, refused and unsettled sends; on an invalid row these are observed counts, not validated measurements. A run is valid only when the partitioner ran once per send the buffer admitted, nothing is left unsettled, and both the slow broker and the others answered Produce requests. The `partitioner calls = admitted records` control reads that send accounting run by run on its own, so a run that is invalid only for its timing, such as an offer tick more than 50 ms late, fails `every observation valid` and not the accounting control.

### Mutation report

`.github/workflows/mutants.yml` is dispatched by hand (Actions, Mutants, Run workflow) and gates nothing by itself: it applies no threshold and fails no build. Before a release the owner reads the candidate's report (see the release checklist). It asks whether the tests notice a deliberate bug. It breaks the code on purpose, one small change at a time, and checks that a named spec then fails.

Each change is a mutant, and each runs in a disposable copy of the tree. Two kinds run together. The fixed, hand-written inventory in `scripts/mutants/inventory.json` holds committed patches and inline edits, and its live records. The generated mutants come from `scripts/mutants/generate.js`, which applies a small set of operators (a skipped function body, a changed boundary, a negated condition, a removed call, a flipped constant) to the declared risk areas; the dispatch samples them for each area from a seed. The areas are transactions, offsets, group timing, share, protocol, cluster bootstrap and admin deadlines, and the paths every record passes through: the producer send path (`producer-send`), `src/network/` (`network`), the consumer fetch loop (`fetch-loop`), the codecs and the record-batch compression path (`compression`), and `aged-metadata`, which mutates only the cluster and broker-pool methods that serve a send from aged metadata, refresh it in the background and fence a refresh begun before a disconnect (an area marked `methodsOnly` mutates only the methods its witness rules name). Every witness spec runs in the broker-free unit lane. Nominated witness specs judge every mutant. For a generated one with a rule for its method in `generate.js`, they are the specs that rule lists, in their listed order, with the default spec of its target appended when the list does not name it; with a rule for its whole file, the specs that rule lists, which replace the default; otherwise the default spec alone. For a hand-written one, the spec its record names. Each witness runs on its own copy of the tree with its own control, in order, and the first valid kill decides. The runner first checks that a witness passes on the untouched copy, then that it fails, through its own test body, on the mutated one. Each run, with every process it starts, may hold at most 3 GiB of resident memory; a mutant that passes that bound is stopped and counts as killed, since its control passed under the same bound. The verdict is `killed`, `survived`, `invalid` (the evidence cannot decide), `stale` (the patch no longer applies), `not-run` or `excluded` (an inventory exclusion, listed with its reason). Live mutants run in their own job on a Compose cluster and only with guard evidence for the tree under test; without it they are `invalid` or `not-run`.

The workflow inputs are `ref` (the branch, tag or SHA to test), `shards` (16 by default), `time-cap-minutes` (40 by default; after it a shard starts no new mutant and no further witness of a running one; a mutant cut between two witnesses is `not-run`), `areas`, `per-area` (generated mutants sampled for each area, 40 by default, or `all`) and `seed`. The `report` job writes `mutation-report.md`, which it also shows in the job summary, and `mutation-report.json`, and uploads both with the selection and every ledger as the `mutation-report` artifact. Survivors are listed with the highest risk first.

A surviving mutant means at least one of its nominated witnesses still passed on the mutated copy and none produced a valid kill; another may have been `invalid`, and the record's reason lists each witness's verdict. It does not mean that no test in the suite would fail: another spec may catch it, and the generated sample covers only part of the code. Read a survivor as a question about its witnesses, not as proof of a gap, and a report with no survivors as proof of nothing about the rest of the suite. Only the records a run reached are judged; sampled-out, stale, invalid, excluded and not-run records are listed, never counted as killed.

### Soak and benchmark drivers

`npm run soak:first-run` is the 15-minute screen: 5 minutes each of an idle member, member churn and a broker outage (`--profile idle|member-churn|regex-topic-churn|outage|first-run` picks another, `--phase-seconds <n>` shortens each phase for a smoke run). Under `node --expose-gc` it reads listeners, sockets, request queues, operation ledgers, event-loop resources and the post-collection heap every 30 s into `.tmp/e2e/soak.jsonl`, and exits non-zero when a bound breaks: the readings that must be zero at the end of each phase and after disconnect, and the heap's growth (2 MiB, the first three samples after a 3-minute warm-up against the last three) and slope (256 KiB a minute). It is a short-run screen, not proof of bounded memory.

`npm run soak:producer-churn` is a 15-minute screen with five minutes each of steady production, rolling broker outages and buffer pressure. It uses one six-partition topic, an idempotent producer and a raw reader. Every acknowledged record must be read back once; a record with an unknown send outcome may be absent or present once. It records latency, pressure and recovery controls as well as listeners, sockets, queues, admission and retained heap in `.tmp/e2e/producer-churn.jsonl`. The heap is judged phase by phase, because the buffer-pressure phase holds a full buffer by design: inside each phase, after a 60-second warm-up, the median of its last three post-collection samples may exceed the median of its first three by at most 2 MiB and its slope may be at most 256 KiB a minute, from at least six samples; and what is retained at each later phase end and after the disconnect may exceed the first phase end's reading by at most 1,757 KiB, nearly all of it code that is compiled only once an outage happens. A shortened `--phase-seconds` run checks the driver only. The screen exits naturally and does not prove bounded long-run memory. The broker-bounce scenario is also rerun at release gates with its own durability, delivery and ownership checks.

`soak:consumer-churn` runs member churn, regex-topic churn, pause/resume with topic recreation, and a mostly idle 1,000-partition assignment. All four measured phases last five minutes, following one initial three-minute warm-up before the first phase. Guarded acceptance has a 2,200-second overall budget, including cluster startup, child setup, all measured phases, transitions, checks, evidence verification and cleanup. Consumers disable automatic commits and explicitly commit only processed positions for the current ownership and topic incarnation. The profile reads every acknowledged log record back with a separate reader consumer, in a group of its own that commits nothing, before it deletes the topic; it checks actual broker offsets and records handler deliveries with declared replay boundaries. A shortened driver smoke run (`--phase-seconds`) is not acceptance evidence.

The profile records actual handler-entry gap samples, rates, listener/socket/queue/active-resource baselines and matched post-GC heap observations. Its short-run heap screen allows at most 2 MiB median endpoint growth and 256 KiB per minute slope after warm-up. It does not prove bounded memory over a long run. The separate broker-bounce scenario retains its own log, broker-offset, delivery and rebalance evidence.

`npm run bench:frame-decode` times the response-frame loop of a `Connection` over a fake socket (`--shape 64b|64k|1m|coalesced|byte-chunks`); `scripts/benchmarks/consumeThroughput.js` reports the gap between consecutive handler entries and the retained heap (`--max-bytes-per-partition`, `--autocommit-threshold`, `--otel 1`, `--intern-offsets 1`). `scripts/benchmarks/session.js` can run either as an arm: it interleaves the arms, adds an A/A control and voids a session whose control differs from its reference by more than 3 %. Each script has an untimed `--control 1` mode that counts the calls a timed run must have made (`RequestQueue#fulfillRequest`; `OffsetOperations#begin` after the first delivered batch) and prints a pass or fail line; the consume script refuses it on a tree without the ledger.

Consume measurements keep delivered records, delivered batches, handler entries and actual delivery-gap samples separate. One `eachBatch` entry may deliver many records: messages per second uses the sum of actual batch lengths, while batch gaps come only from consecutive batch entries. `--control 1` runs finite counted controls through the same handler wiring before evaluating the existing live offset-ledger control; `--control 0` retains timed warm-up and measurement. Keep the numeric value on either option.

Throughput stops at drain before graceful teardown. Report `deliveredMessages`, `deliveredBatches`, `handlerEntries`, `gapSamples` and `deliveredBytes` with each sample. A batch arm needs at least 1000 actual batch gaps with `--max-bytes-per-partition 32768`; a message arm needs at least 200000 actual message gaps, which requires at least 200001 handler entries. Smaller samples are inconclusive for the tail gate. Compare identical driver bytes and counters on both trees, keep separate identical-configuration A/A controls, and retain the declared throughput, p99 and memory limits. Listener acceptance additionally requires independently counted assigned and revoked hook invocations; teardown is outside the timed interval.

The pause/resume scenario uses maxWaitTimeInMs 5000, requires resumed delivery in less than 1000 ms, and checks that paused partitions remain paused through an ordinary rebalance; each case has a 60000 ms budget. `npm run test:e2e:pause-resume` is a development wrapper through `test:kafka`: acceptance runs the scenario as the Exit gate check `e2e-pause-resume` on Kafka 4.4.0 and Node 26, never through this package row. Performance numbers come from the benchmark report. Offline retention controls inspect real registry and ledger instances; temporary consumer disposal alone is not registry-release evidence.

The leader-union scenario runs classic roundRobin and range with unequal subscriptions and Java in both seats, each of those cases with a 120000 ms budget. A further case loses the first follow-up JoinGroup responses of a joining member and checks that it keeps the member id the broker assigned, with a 90000 ms budget. It records union snapshot completion, topic creation during the first round, first completion, subscriber detection (the follower's own stale-assignment rebalance; the leader keeps the default metadata age so that only the subscriber can start the later round) and subsequent assignment. The late-topic row is written even when the case fails, with each member's Metadata calls and answers since the creation, its join, rebalance (with reason) and crash events, and the topic-creation time. Deliveries are compared as (topic, partition, value); the Java-seat rows are assignment-only, because the Java group member prints its assignments and neither prints nor commits records. wireVersions comes from the JavaScript members' REQUEST events; tree comes from KAFKAJS_TREE. The JDK and cached pinned Java dependencies are required. `npm run test:e2e:leader-union` is a development wrapper through `test:kafka`: acceptance runs the scenario as the Exit gate check `e2e-leader-union`, never through this package row.

`npm run test:e2e:consumer-protocol-states` runs the Reconciling and Assigning capture arms, each with a 120000 ms budget, and a separate case for a named topic created after subscription, whose delivery must complete within 30000 ms of the topic's creation inside a whole-case budget of 120000 ms. Gate arrival alone is not a state capture: Describe must remain serviceable and expose the required committed epoch and assignment window, and missing evidence blocks acceptance. The package row is a development wrapper through `test:kafka` with the state fixture's compose file: acceptance runs the scenario as the Exit gate check `e2e-consumer-protocol-states` on Kafka 4.4.0 and Node 26, never through this package row, and verifies this run's stamped evidence before teardown.

`npm run test:e2e:offset-reset` enables OFFSET_RESET_E2E for offsetResetLive.spec.js. The reset cases use explicit record timestamps, three partitions, autoCommit false and a separate explicit-commit broker-truth arm. Each of the four cases has a 90000 ms budget under the shared live-case harness (a 92000 ms Jest timeout); a timeout, abort or failed cleanup taints the run, and every later case in the file refuses to start. The same fault-free none/duration cases also run through the scripted lane. The package script is a development wrapper through `test:kafka`; acceptance is the Exit gate check `e2e-offset-reset` on Kafka 4.4.0 and Node 26, whose job owns startup, evidence verification and teardown.

`npm run test:e2e:rack-aware` runs a 150000 ms arm that matches the replication factor 2 Java vector for range assignment with the flag off and on, a separate 150000 ms arm that sends the next Fetch to an in-rack follower with either flag, and a third 150000 ms arm of no-op controls for missing, disjoint and uniform racks. Rack-aware assignment and follower fetching are separate features: assignment alignment alone does not prove the next Fetch went to a follower. The package row is a development wrapper through `test:kafka` with `docker-compose.racks.yml`: acceptance runs the scenario as the Exit gate check `e2e-rack-aware` on Kafka 4.4.0 and Node 26, never through this package row, and verifies this run's stamped evidence before teardown.

Producer racks: `npm run test:e2e:rack-aware-producer` runs on the default Kafka 4.4.0; `KAFKA_VERSION=4.3.2 npm run test:e2e:rack-aware-producer` is the old-version control, the Exit check `e2e-rack-aware-producer-kafka-4-3`. Both use the racks fixture (`docker-compose.racks.yml`). The scenario creates a topic of six partitions led two to a rack, reads the racks and leaders from Metadata before and after each case, and fails if they are not the ones asked for. A producer with `rackAware: true` and a `rackId` sends keyless records only to the partitions led in its rack (the default partitioner to one of them, `DefaultPartitioner` alternating over exactly them), falls back to every partition for a rack no leader is in, and spreads over every partition with a `rackId` alone or `rackAware: false`; explicit-partition and keyed records keep their partitions, and a custom partitioner keeps its own choice of a partition outside the rack. After each case the topic is read from the partition leaders, with no consumer group, and holds exactly the acknowledged records at their acknowledged offsets. The whole file has a 180000 ms budget. The consumer's `test:e2e:rack-aware` is a separate script and flag. These commands run through the cluster guard script named by `P9_CLUSTER_GUARD` and require observed-version evidence.

`npm run test:e2e:topic-recreated` enables TOPIC_RECREATED_E2E for topicRecreatedLive.spec.js. Its fourteen cases each have a 120000 ms budget. Four check that a deleted and recreated topic fires TOPIC_RECREATED and resumes from fromBeginning, ignores a stale committed offset inside the recreated range, resets the position when the partition count is unchanged, and resets again after stop and run when the recreation came before the first confirmed commit. Ten check that a partition taken over from a member in another `Kafka` instance continues at the offset that member committed on the recreated topic. The package row is a development wrapper through `test:kafka`: acceptance runs the scenario as the Exit gate check `e2e-topic-recreated` on Kafka 4.4.0 and Node 26, never through this package row, and verifies this run's stamped evidence (`topic-recreated.jsonl`) before teardown.

`npm run test:e2e:regex-discovery` enables REGEX_DISCOVERY_E2E for regexDiscoveryLive.spec.js. The isolated regex discovery scenario checks a topic created after subscription, removal without automatic recreation, and a fresh incarnation's offsets under classic cooperative and consumer protocols. It uses `metadataMaxAge: 5000` and explicit commits of processed current-incarnation records with automatic commits disabled. Raw-log, delivery and broker-commit evidence is keyed by topic incarnation and verified before a topic is deleted. Each protocol arm runs under a 180000 ms case budget. Its discovery bound is measured with unblocked handlers; metadata age is eligibility at processing opportunities, not a wall-clock guarantee. The package script is a development wrapper through `test:kafka`; acceptance runs as the Exit gate check `e2e-regex-discovery`, never through this package row.

`npm run test:e2e:direct-consumer` selects the gated `directConsumerLive.spec.js` scenarios for manual assignment with and without a group. The scenarios check actual per-API traffic, confirmed offsets and handler delivery. Each scenario has a 90000 ms budget. They are skipped without DIRECT_CONSUMER_E2E=1. The package script starts a cluster through the `test:kafka` wrapper for development; acceptance runs use the Exit gate check `e2e-direct-consumer` on Kafka 4.4.0 and Node 26.

`scripts/benchmarks/fetchRound.js --partitions 1000 --control` checks required lookup, request and batch work on deterministic stubs without a broker, including each node's share of the partitions. It exposes grouping, lookup, request-building and response intervals. Run timed allocation samples on every client tree with `node --expose-gc --max-semi-space-size=512 --min-semi-space-size=512 scripts/benchmarks/fetchRound.js --partitions 1000`. The adapter uses the same settings at 100, 1,000 and 5,000 partitions. Any observed collection invalidates that window.

For the 1,000-partition throughput benchmark, `consumePartitioned.js` assigns records in round-robin order during setup. With the default 200,000 records, each partition gets 200. The coverage check verifies that the broker and consumer saw data on every partition for every client version. The separate sizing benchmarks continue to use `consumeThroughput.js` directly.

`scripts/benchmarks/fetchSessions.js --control` is a socket-free readiness check. It parses real Fetch request headers and bodies, verifies a 334/333/333 partition cycle over three brokers, compares request and response bytes against an independent raw transcript, distinguishes delivered records from callbacks and actual batch-entry gaps, and requires the double-GC retained-memory sensitivity control. It uses `--expose-gc`; no live cluster is needed. Timed S1/S2/L1/L2/L3 arms use only the public consumer API and socketFactory with clientId `fs-gate`. A separate process produces the corpus. Raw socket evidence is spooled outside retained V8 arrays and replayed after timing and heap snapshots; teardown is outside the measured interval. The benchmark report runs the fixed workloads and controls and gates nothing; these offline checks do not select a session default.

Fetch-round CPU and allocation measurements are reported by the benchmark report using the same driver on both comparison trees. They retain isolated site intervals, three-node whole-round work counters, interleaved samples, independent identical-configuration noise controls and observed no-GC allocation windows. An optional optimization is retained only with its declared site gain and whole-round bounds. Missing or inconclusive evidence is recorded and does not establish a gain.

Consumer measurements count delivered records, batch callbacks and actual handler-entry gaps separately. Listener controls observe the initial assigned callback and the graceful revoked callback; teardown is outside the throughput interval. Fetch-session measurements correlate request and response bytes on every connection and use consumer-process CPU over the same delivery window. Idle measurements use bytes per second. Identical-tree, identical-configuration repetitions check noise separately from the previous-release comparison. A noisy session, insufficient gap samples, a failed work control or a collection inside an allocation window cannot establish a passing result. Large-assignment memory observations keep the consumer alive through the final collections and verify data on every assigned partition.

`scripts/benchmarks/connectSetup.js` measures 2000 actual setup episodes per arm against an in-process server. Each episode establishes a distinct socket and negotiates ApiVersions; timing ends at ready, and cleanup completes outside the measured interval before the next episode. Run the same bytes on the previous and new trees with an interleaved A/A control. `--control 1` adds one measured millisecond per setup; it must exceed the declared 3% limit. Resource checks require zero remaining timers and sockets. A noisy or void session is not a pass.

`src/network/__tests__/idleReaping.spec.js` checks exact expiry, preparation and pending/in-flight exclusion, stale timer and encoder generations, authentication and socket cleanup on a deterministic seam. `scripts/benchmarks/requestQueueStamp.js` measures 2000000 completed pairs through Connection preparation, queue and fulfillment; the fixed interleaved previous/new/A-A session and ten-clock positive control are described in the benchmark plan. A unit smoke checks the driver, not its timing gate.

### Telemetry resource and churn evidence

Run `node --expose-gc scripts/soak/soak.js --profile telemetry` (`soak:telemetry`) against the configured telemetry fixture; the `Memory gates` workflow runs it as the `telemetry-soak` lane under the isolated ownership contract. The existing producer-churn and consumer profiles keep their own schedules and limits. Shortening telemetry with `--phase-seconds` is refused so a smoke run cannot be mistaken for resource acceptance.

The shutdown file selects `close and reopen` separately from `telemetry churn`, both with open-handle detection and natural exit. Close/reopen checks one established final or no final at timeout zero, blackholes only the telemetry socket and caps telemetry cleanup at the smaller of 1000 ms and the inherited remaining deadline, plus 100 ms scheduling allowance. The next public action is reconnect on the same object; successful normal pushes and the independently asserted old-connection broker-cache event are both required.

The telemetry lanes retain functional wire/decode health, exact cancellation accounting, all 21 shutdown lifecycles per kind, UUID/cache/final-Push semantics, corpus and raw-offset oracles, capability refusals, and explicit absence of API 71/72 requests in negative controls. The `telemetry-verdicts` job in `.github/workflows/memory-gates.yml` reruns outcomes, unsupported and shutdown with the full Node/broker matrix and requires resource acceptance from the same archived transcripts and lifecycle/resource ledgers. Its verdicts cover ordinary/refused-bootstrap socket ownership, enabled/disabled ownership equivalence, observer listeners/sockets/timers, decoder occupancy, undischarged identities and exact quiet-window equality. These verdicts block the 3.0.0 release, not an ordinary merge. Operational cleanup failures still fail functional lanes. The configured outcomes share oracle has 28000 ms of work and a 30000 ms full envelope, including its 2000 ms local cleanup reserve and full 3000 ms verifier observation; its enclosing case is 188000 ms (158000 ms work, 30000 ms cleanup), within the unchanged 270 s shell bound.

Churn runs a 60-second warm-up and 300-second measurement with at least 10 settled samples, then cleanup within 120 seconds and total 540 seconds. It preserves 35 ordered subscription set/readbacks, batched only between public lifecycles, and retires telemetry every 30 seconds. Five public close/reopen boundaries batch all 35 transitions; no scheduled subscription update runs while any worker is active. Four one-client workers prevent memory averaging. Measure heapUsed plus external after two collections; arrayBuffers is already included in external. The telemetry-disabled control compares two single readings, so each of them collects a third time in the same tick: a connected consumer can handle a fetch response from every broker just before the reading, and what that leaves behind is not retained. Compare the same descriptor/UUID population, check exact timer/handle/listener/socket identities and record RSS/native peak separately. Independent durable-record, broker-commit or share-delivery, and handler-invocation identities remain separate oracles.

The single-client memory and native arms of `src/telemetry/__tests__/resources.spec.js` need a quiet host: the `Memory gates` workflow selects those arms alone in its own `resources` job with `TELEMETRY_RESOURCES_QUIET=1`, and the shared unit lane skips those arms.

Retain all memory inputs, stamped sidecar hashes, worker disconnect receipts, close events and stdout/stderr. Every child must close naturally with code zero and no signal, unexpected stderr or unhandled rejection, within 10 seconds of its explicit-disconnect receipt. A watchdog, missing resource source, missing client kind, changed baseline or failed restoration fails the run.

Resource gates need a quiet host. In CI they are the `Memory gates` jobs `resources` (broker-free, Node 22, 24 and 26) and `telemetry-soak` (Kafka 4.3.1 and 4.2.2 on each of Node 22, 24 and 26, on `docker-compose.telemetry.yml`). A short telemetry pass never closes the final 12-hour idle/churn gate, which is a separate run (see the [final soak runbook](FinalSoakRunbook.md)).

### Telemetry resource measurements

The `resources` job in `.github/workflows/memory-gates.yml` selects the single-client memory arms
of `src/telemetry/__tests__/resources.spec.js` with `--testNamePattern 'resource memory for'`
alone on one idle runner per Node 22, 24 and 26 (`--runInBand --detectOpenHandles`, no forced exit,
`TELEMETRY_RESOURCES_QUIET=1`). The separate `resources` job in `.github/workflows/telemetry.yml`
keeps every functional bounded-resource schedule in the PR path with
`--testNamePattern '^(?!.*resource memory for)'`. The variable only selects the quiet arms; it does not
prove a quiet host, so every arm records its own host context at five points (before and after the child,
and inside it before the control, at the control-to-enabled boundary and at the end) and a noisy host is
inconclusive.

Each memory arm runs in its own `node --expose-gc` child, one per kind, with no Jest, coverage or
inspector inside it, and is recorded as `resources-<arm>-<kind>.json` under
`TELEMETRY_RESOURCES_ARTIFACT_DIR`. The parent issues each child's identity, run and tree and records the
process it spawned; the child declares them with its Node, V8, platform and architecture, and the verdict
binds those declarations to the producing process and to the record's stamp (tree from `KAFKAJS_TREE`,
Node, platform and run). The parent reads the child's output incrementally against a fixed catalogue: at
most one explicit disconnect receipt, from the public arm only, then exactly one readings message. A
malformed, foreign, duplicate, late or unterminated line, output past 64 KiB, or a receipt for another kind,
child or client instance id is a recorded failure. The record carries the exit facts (code, signal, timeout,
stdout and stderr bytes, the output verdict, the receipt and when the parent saw it, time to close after it,
or after the readings where no receipt is owed) and every reading the verdict is computed from. The file is
written before any assertion, and the job uploads the directory even when a step fails.

| Arm | What it measures |
|---|---|
| `single client resource memory for <kind>` | An actual public producer, consumer, admin or share consumer. The child takes its startup memory before importing anything, loads every module either mode needs, then runs a **telemetry-disabled control** of the same kind in the same process (the same scripted wire and the same fixed foreground operations, three per public open), releases it, and only then builds the enabled client: 128 maximum-size custom descriptors registered through the public API, the assigned client instance id, a matched disconnected reading, real GZIP and, where supported, ZSTD pushes, one retired native completion per codec with a public close and an immediate same-object reopen, and a final public close. Each reopen's connect and the final close's disconnect receipt run in the public disconnect's own resolution continuation, and the observed order (the resolution, that call, then the continuation's first yield) is recorded for replay. The registered descriptors are journaled from the public calls that succeeded. At every retained checkpoint the client must still refuse a 129th descriptor, and every journaled descriptor is registered again: the fingerprint covers only those the client updated in place, so a descriptor swapped for another of the same size leaves it one short. The child must close by itself within 10 s of the receipt. |
| `collector only resource memory for <kind>` | Supplementary only. The strict 64-node, 257-point collector and one persistent payload builder with a current and a retired native build for each codec, judged against its own same-kind disabled control in its own child. It reaches sizes a one-node public client cannot and never stands in for the public arm. |

Telemetry memory is judged as an increment over the disabled control, never as an absolute number. The
control is read twice (C0 after its first public open and C1 after its last, both connected and idle) after a
real collection, a 100 ms pause, a second collection and the callbacks of both. C0 and C1 may take up to
twelve collection rounds to settle within 16 KiB; every other reading keeps six, and an unsettled control
reading stays inconclusive. Let B be the lower of the two
RSS readings and Eref the lower of the two external readings. The absolute peak is the kernel's nonresetting
high water of the child, `/proc/self/status` `VmHWM`, read before the first import and at every phase
boundary through cleanup; the raw `maxRSS` is recorded beside it and never substituted for it or subtracted.
P is the largest of those high-water readings, of every recorded current reading (each native submission
and settlement included) and of the sampled peak; the external peak is taken the same way.

| Gate | Limit |
|---|---|
| Control stability: C1 against C0 | RSS within 2 MiB |
| Setup and control peak (through the control's release) above the job's runtime floor | at most the Node's allowance: 41 MiB on Node 22, 48 MiB on Node 24, 50 MiB on Node 26 |
| Telemetry RSS peak above the control, P minus B | at most 64 MiB |
| Whole-arm absolute peak P | at most 160 MiB |
| External memory peak above the control | at most 64 MiB (`arrayBuffers` is inside external and is never added again) |
| Heap plus external above the matched disconnected baseline | at most 8 MiB while active |
| First use | first use M − M0 ≤ 1 MiB in data |
| Data trend over 40 lifecycles after the measured pass | Theil–Sen slope at most `LIMITS.trendSlope` bytes per lifecycle |

Each resource job runs one runtime floor child (`runtimeFloorChild.js`): the same flags, the same
memory probe and the control's settled readings, but no package. Every arm's record carries it. The
setup gate judges the increment: the arm's setup peak minus the floor's own peak through the same
phase. The floor moves with the runtime (Node patch, snapshot, allocator, runner image) and the arm
moves with it, so the increment is what the package and the control add. A missing or unusable floor
(another Node or flags, no peak source, a missing mark, an unclean exit) makes the arm inconclusive.

The allowance (`SETUP_INCREMENT` in `resourceArtifact.js`) comes from data: per Node, the largest
increment of every judged arm (unseeded and seeded) over 30 GitHub resource jobs, plus 5 MiB, rounded up
to a whole MiB. 5 MiB is twice the widest increment range of one kind on any Node, rounded up. The
largest increment differs by about 9 MB between Node 22 and Node 24/26, so the allowance is per Node.
The entries were measured on Node 22.23.5, 24.22.3 and 26.13.1. A Node without an entry has no
allowance, so its arms are inconclusive until it is measured the same way. Measure again (at least 30
jobs) after a Node minor or V8 change, or when a job lands within 1 MiB of its entry.

The matched baseline is a separate reading: the enabled client disconnected with its registered descriptors,
its UUID and its counters retained. It is not the control. Data is the used size of V8's object spaces
plus external memory (`testHelpers/heapSpaces.js` classifies every space; an unknown space or a space sum
off `heapUsed` makes a reading invalid). Raw retained bytes and the engine readings remain recorded, and
the validator recomputes data from them; RSS, external, peak and active-retention gates keep their
original quantities, limits and settle protocol.

Retention after M is judged as a trend, not by two settled readings. After the measured pass the same
client (the collector arm: the same collector catalogue) runs 40 more lifecycles, and after each one
the child takes a trend point: a collection, 100 ms, a collection, two turns, then three stable reads,
each in the same tick as its own full collection. A point is the median data of its three reads; the
gate is the Theil–Sen slope of the 40 points, the median of every pairwise slope, so neither one torn
read nor a few outlying points move it. Bytecode and external script source may not rise more than
1 KiB above the first point, and engine spaces (compiled code) not more than 2 MiB. The two-point
figures (C1 − C0 data, closed − M data) stay in the summary, reported and never judged: one full
collection can keep or free 16–45 KB of old space that the next one frees or keeps, so a single pair of
readings cannot tell that from a leak.

The trend has a resolution, not zero tolerance. The ceiling, `LIMITS.trendSlope`, is 7,168 bytes per
lifecycle, so a leak of under about 7 KB per lifecycle (about 280 KB over the 40 lifecycles) passes: a
listener or small closure kept per reconnect, or a map entry per broker connection, can stay under it.
Unseeded slopes reach about 1.8 KB, so nothing much below 2–3 KB per lifecycle can be told from noise
anyway. A PASS means "under about 7 KB per lifecycle", not "no leak": at 1 KB per reconnect and one
reconnect every 10 s, a client would grow about 8.6 MB a day. Rate-based leaks of that size are for the
long-window and soak lanes, which judge memory over time with real brokers. One retained step in the
middle of the trend also moves the slope, by about the step divided by 36, so a single step of about
258 KB fails it.

Before the matched baseline M, one measured warm-up lifecycle runs the same kind, arm and catalogue,
then closes and releases it. M0 records the old matched position before that lifecycle; the first-use
bound measures M minus M0. CI on Node 22/24/26 runs product-root seeds that leak at every close
after warm-up (and also during warm-up for one of them): a 131,072-byte Buffer, an object graph with a
64 KiB Buffer, a 300 KB array, fresh source compiled per close, and young objects kept just before each
trend point's reads; each must fail the trend or, for fresh source, the bytecode guard. A warm-up-only
seed of 1 MiB + 1 must fail the first-use bound, and pure tier-up must pass; it builds two sets of
functions after the control's release and before the warm-up, so their compilation stays out of the
setup peak and their bytecode exists before any gated reading. One set turns hot in the measured pass,
the other at the close after trend point 20, so the trend's data and code gates judge more than
256 KiB of real tier-up growth between two of their points. Code-accounting controls
distinguish compilation from retained arrays, and every unseeded arm across those Node lines must pass.
A static sweep checks production source for dynamic code generation.

Native work is journaled from the production codec calls (weak-issued job, input and result identities, byte lengths,
distinct backing stores counted once, a reading at each submission and settlement, readings every 20 ms
while work is pending, and per pending window its first and last reading time, reading count and peaks) and
at most one job may be occupied at a time. Each window must span its job from submission to settlement, the
next phase mark must cover each native reading, and the sampled peak must cover each window. An unstable or inflated control, a
setup above the runtime floor by more than the Node's allowance (or a Node without one, or no usable
floor), a missing exposed collection function, a missing or incoherent peak source, collections
that were not observed or a noisy host make the result inconclusive and are never rescued by subtraction. A
broken fact (a control that performed telemetry, a wrong phase, a replaced collection function, a decreasing
peak, a missing codec, a failed exit) or an observed violation fails, and a failure outranks an
inconclusive measurement. After the public close no target handle may remain and no unknown handle may
appear, by async resource role and trigger ancestry.

`node scripts/e2e/telemetry/resourceArtifact.js <directory> --tree <hash> --node <version>` re-judges the
directory by recomputing every difference and ceiling from the recorded readings: one stamped artifact per
arm and kind, the current schema version only (an older or aggregate-only record is rejected), a child that
ran on the stamped Node, a child identity on every artifact and none shared by two, the fixed phase and
foreground catalogues, and the gates above. A missing, malformed, foreign or noisy artifact fails or is inconclusive and
the job fails.

The hundred-cycle schedules (`holds the native result through public cycles ...`, `holds the auth supplier
through public cycles ...`) keep one returned client per kind through 100 public close and immediate
connect attempts while one native job or one authentication supplier is held. They run on an opt-in bounded
capture mode of the lifecycle and scripted-wire helpers: per-object patches live in a live-owner table and are
restored when their owner completes, closed fake sockets are dropped with their callbacks while issued
counters keep their numbers, completed requests are kept as counts, and a live bound that is exceeded is a
recorded failure. After every reconnect one ordinary action of the kind completes through the real client (a
producer send, a consumer message, an admin metadata request, a share record with its acknowledgement) with
its original receiver, arguments and outcome; a share record counts only once the broker has answered its
Accept and the client has confirmed it. Each cycle calls connect in the public disconnect's own resolution
continuation and reaches its checkpoint through an observed settlement (the replacement's Get answered, or
for the supplier its setup attempted and refused behind the held call). It journals a fixed-shape scalar row:
the witnessed reconnect order, weak-issued owner identities by role, the dedicated socket's emitter and raw
listener identities, the pending telemetry timers by owning role, and the populations of every capture root.
The held shell must be the same objects in all 100 cycles, its native input being the payload's own buffer;
owners that live across cycles (a sample, an operation, a queued request) must repeat the first cycle's,
which has none, since every checkpoint is reached with no telemetry operation running; owners each lifecycle
replaces must be as many and all issued after the previous cycle; the only pending timer is the scheduler's,
issued in the cycle; and the second connection of every dedicated pool is counted and must never have been
opened. `bounded capture controls` run both families for every kind and late outcome and require a specific
diagnostic for a substituted owner of the same count, a stale or unowned timer, a reconnect deferred by one
await, a share acknowledgement the broker rejects, a completed owner left in the restore table, a held late
outcome released early, a write to a closed socket, a live bound that is exceeded and an issued number that
falls. The native family, whose checkpoints hold one dedicated socket, also requires one for a retired
socket, emitter or listener and for a duplicated listener; the supplier family's checkpoints hold no socket.
Every kind, the admin client included, bounds its close with a public `disconnect({ timeout })`: for each, a
held final that crosses its close deadline while the close timer is withheld writes no byte and records no
final, and the reopened client still completes a Get and a Push. Disabled clients, from the root option and
from a client override, do the same ordinary work and open nothing.

### Telemetry churn (`telemetry churn`)

The `telemetry-soak` lane runs the same `main('telemetry')` owner the CLI runs, in one prepared run:
60 s of warm-up, 300 s of measurement, at most 48 s of setup and at most 120 s of cleanup counted from
the common end-of-measurement boundary, 538 000 ms inclusive inside the 540 000 ms case. A verdict is
stamped only after the last cleanup step.

One parent supervises four one-client worker processes (producer, consumer, admin, share consumer). The
parent owns the fixed tick catalogue. The original 35 selections still alternate `com.example.`, empty,
and `org.apache.kafka.` in order, but run as disconnected batches: transition 1–7 at 70 s, 8–12 at
135 s, 13–18 at 195 s, 19–24 at 255 s and 25–35 at 350 s.
The three middle gaps sit halfway between the unchanged 30 s settled-sample slots. All settled samples
remain judged, including the 60 s and 359 s samples near the unchanged first and last gaps.

| Gap after epoch | Ordered transitions | Retirement before / after |
| --- | --- | --- |
| 70 s | 1–7 | 60 / 90 s |
| 135 s | 8–12 | 120 / 150 s |
| 195 s | 13–18 | 180 / 210 s |
| 255 s | 19–24 | 240 / 270 s |
| 350 s | 25–35 | 330 s / none before measurement ends at 360 s |

These are release slots after the epoch, subject to the existing stage deadlines. A batch first pauses
and drains admission and closes all four public clients. Only after every disconnected fence arrives
does the parent apply every set and successful readback in order. It then releases all reconnects;
connect remains the next public client action. No next lifecycle or handshake can precede those
readbacks. A tick more than 5 s late fails and is never caught up. The 11 telemetry retirements retain
their 30 s slots, now separate from every batch; each proves its own recovery Push. Each confirmation
still joins all set/readbacks, reconnects and owed Push proofs under the unchanged 10 s stage bound.
The middle gaps have 15 s until the next retirement; the last retains 10 s until measurement ends.
Confirmations remain serialized with subsequent actions; stage deadlines and the measurement-boundary
evidence check are unchanged.

There are five public close/reopen cycles, restoring the original cycle count. The first gap at 70 s
ends on a custom selection for decoded wire proof; the last at 350 s applies the empty selection after
the final retirement at 330 s, so every retirement still owes a recovery Push. The table now contains
35 measured subscription transitions, 10 measured retirements and five measured reopens; the first
retirement remains in warm-up. Giving each transition its own lifecycle would exceed the unchanged
16-segment cap. Batching preserves the transition count and values, but intermediate selections have
set/readback proof rather than an
active Get/Push stream. Each batch's final Get carries and returns the same instance ID, the exact
requested prefix list and a 1000 ms interval. A nonempty reopened lifecycle owes an accepted normal
Push after its replacement Get on that socket. An empty selection keeps the resource and polls
without a Push; it is never deleted into the 300 000 ms fallback. Error 42 remains the only permitted
churn stream error, with one exception. The parent reads each change back from one broker, and every
broker applies config changes on its own (Kafka 4.3.1 even updates the cache that answers the
readback before the telemetry manager), so a reopened client's first Get can still meet a broker
that answers a value set earlier in the same batch. Kafka then rejects the first Push with 117, and
the client gets the new subscription at once, as the Java client does. The verifier accepts that one
117 per reopened segment only when the segment's first three telemetry requests are that Get, the
Push under its ID, and the recovery Get, all for the same instance with signed 32-bit subscription IDs.
The Push and recovery Get must share a socket and node. If the first Get used another broker,
its telemetry socket must have closed after the reply and before the new socket connected. The Get must be written after the worker's release and at most 2 s after the
parent's readback of the batch's final selection, measured on the parent's clock: the worker's write
time plus the largest worker-to-parent clock offset the stage receipts, fences and epoch stamps
allow. It must set the configured 1000 ms interval and answer a nonempty value set earlier in the
batch, not the final one. The recovery Get is written after the 117 and within that interval,
answers the final selection under a new ID and is the Get the confirmation proved; the 117 Push is
never the proof. Kafka keeps the time of the rejected Push, so the next Push may get 89; that one 89
is accepted only as the refresh throttle the stream rules already define, right after the recovery
Get. The 117 and that 89 are the only rejected Pushes kept out of the one-correction (error 42)
budget of the lifecycle check. The verifier prints the count of accepted refreshes, each with the
largest possible delay after the readback. Every other 117 fails and names the failed condition. The in-lifecycle
117 → Get → filtered Push path remains covered by `src/telemetry/__tests__/subscriptionLive.spec.js`.
The frozen long-window method keeps its original subscription schedule, identity and readings; only
the five-minute lane uses these disconnected batches.

Every public lifecycle of a worker is one sealed observer segment (seven per kind: setup, initial and
five reopens), written as a transcript file and a payload/proof bundle. Every accepted Push keeps its
bytes, response, node, subscription and sink join. The Pushes that are decoded in full are selected by
a rule over the transcript alone: the first accepted Push of every telemetry socket, the first accepted
Push governed by each custom-prefix Get, and the accepted final of every segment; the last segment's
final is decoded by the parent after the worker has exited. A close owes exactly one final, written
inside it and answered with error 0, when the selection in force as it begins is nonempty, and none
when it is empty. The parent decodes the selected Pushes with the pinned Java reporter, keeps the real
receipts and reduces them to the hash, broker line and identity a replay joins; the worker's memory
never includes a decoder, and each decoder child's own peak memory is reported separately from its
`/proc` status, or explicitly as unavailable.

A telemetry retirement faults exactly the captured telemetry socket, right after the next telemetry
request is written, so exactly one exchange is cut off and joined to its declaration, while ordinary
work on core sockets still succeeds. Admission is paused, in-flight work finished and commits confirmed
before every public close, and resumed after the reconnect.

The ordinary corpora are three finite sets of 10 000 uniquely keyed 200 byte records, offered only in
the measurement, one batch per fixed slot. The producer's offers and resolutions, the raw log, the
handler entries, the processed ends and the raw broker committed offsets (`resolveOffsets: false`) are
separate ledgers. The share consumer uses its own corpus and the accepted-prefix and rest-release
behaviour: every offset is accepted exactly once at the broker and publicly, a release is the only
reason for a second delivery, no accepted record is delivered again, and at each public close the
handled prefix is accepted and the rest released.

Five-minute workers use exactly
`--expose-gc --min-semi-space-size=1 --max-semi-space-size=1`; the live-flags journal controls
use the same flags for comparability. Resource children keep their eager-compilation flags and run
`--single-threaded` on every Node, which keeps resident size in step with the heap; their data trend
does not need it. Long-window workers use
`--expose-gc --no-flush-bytecode --single-threaded`. Each such process checks its own flags and
takes no reading without them.

Memory is judged per worker against its own telemetry-disabled control of the same kind in the same
process. In this five-minute lane the control first runs its catalogue and idle window once before C0:
10 s for both consumers to exercise heartbeats, 2 s for producer and admin, with early timers
topped up against the monotonic clock. This precedes both control readings; the validator still
requires at least 2 s, complete fulfilled outcomes and completion before C0. The RSS and retained
drift limits stay 2 MiB and 256 KiB. The long-window lane keeps its frozen control without this warm-up.
The telemetry-attributable resident-size peak is at most 64 MiB above the control, the control
and setup peak at most 96 MiB for producer, consumer and admin. The share consumer's live setup
allowance is 96 MiB plus its declared journal bytes: 100,663,296 + 23,193,584 = 123,856,880 bytes.
Its packed journals preserve raw digests and exact int64 offsets losslessly. All journal storage,
including the 4,096-byte engine code journal, is allocated and touched before the disabled control.
The allocation and setup allowance are recorded and recomputed by the validator. The whole worker
stays at most 160 MiB, and the external-memory peak at most
64 MiB above the control. The peak source is the kernel's lifetime high-water mark of the executable
image (`/proc/self/status`), read before any application module is loaded and at every phase boundary;
the raw `maxRSS` is recorded beside it and never subtracted. A control whose resident size grows by more than
2 MiB (a larger decrease is recorded as a fact) or whose retained heap drifts by more than 256 KiB, a setup above its allowance, a missing collection or peak
capability, or a noisy host (free memory below 256 MiB, memory pressure above 5) makes the
measurement inconclusive, with the facts retained; a broken or contradicted fact fails. The one-minute
load is recorded and required but never judged: it is mostly the job's own brokers and workers starting,
and CPU starvation is judged directly, because a skipped sample time or a missed workload tick fails.
The resource verifier treats load the same way.
This five-minute lane judges at most 8 MiB active above the matched disconnected
baseline and at least ten post-collection readings spanning at least 270 s inside a measurement of at
least 300 s, each recorded with its real admission and completion time. The slope (at most 64 KiB per
minute) and last minus first (at most 1 MiB) are judged by the long-window lane, and memory after close
by the broker-free resource arms; the five-minute lane no longer judges a closed ceiling. These live retained gates still
judge heap plus external; the schema 10 data trend and measured warm-up above apply to the broker-free
resource arms. Every live reading records V8 code bytes in shadow only, with raw, code and data slopes;
the live acceptance quantities remain unchanged pending the controls and an explicit decision.

The legacy unseeded arm is a contamination-positive control: fixed unseeded must pass, fixed and
legacy seeded must show both slope and endpoint violations, and legacy consumer/share unseeded must
show the slope violation (also the endpoint violation whenever its measured value exceeds the limit).
Producer legacy unseeded is judged by paired slope and endpoint ordering above fixed on the same Node;
admin legacy is recorded only. The separate live-flags control uses the live worker's exact flags and
two-collection probe, fixed seeded/unseeded for all four kinds on Node 22/24/26. Its unseeded result
is recorded only and its seed must show both violations. Legacy evidence is retained.

The positive control of the live slope bound is the long-window `seeded` arm: each of its producer,
consumer, admin and share consumer workers retains twice the slope limit on every sample, and the
long-window verdict requires its data slope to reach 96 KiB/min. The long-window driver also checks
that each worker's seed retained exactly what its arm asks for (no seed when unseeded, one buffer per
sample for `seeded`, the first twelve samples only for `warmup-seed`) and that every worker exits
naturally within 10 s of its explicit-disconnect receipt. There is no five-minute seeded control: over
five minutes a single bytecode-flush or heap step is as large as the whole seed, so its slope could
not tell the seed from noise, and the five-minute verdict judges no slope. The live check that a seed
adds no stray five-minute violation went with it. See
[Telemetry churn journal storage](TelemetryJournals.md) for capacities, roles and the CI job split.

The evidence verifier recomputes everything from the archive instead of trusting a boolean: the fixed
segment catalogue, every proof, boundary, retirement and transition, the declared proof selection, the
decoder receipts, the ordinary and share oracles from their archived identities, the four resource
verdicts, the natural exits and the budgets from their raw stamps. Cancellation allowances come from
the scheduled retirements, each worker's driver source must match the run's own
`scripts/soak/telemetryChurn.js` and `scripts/soak/soak.js`, and each native journal must cover every
compressed Push. It also requires the pinned image, reporter and compose identities of the configured
fixture. Each child must close by itself within 10 s of its one explicit-disconnect receipt with
drained pipes and no unexpected output; a child still running after that bound is killed and joined
within a bound, and its row stays failed.

### Chaos, broker bounces and the 4.0 floor

`testHelpers/chaosSocket.js` wraps a `socketFactory` so a test can disturb a connection at the application level: kill it after a lifetime, blackhole it (both directions swallowed, nothing closed), delay either direction, drop the next response frames or the next requests of one API (read from the request header, across partial reads), or deliver some bytes and then close. Pass `createChaosSocketFactory(inner)` as a client's `socketFactory`, or set `KAFKAJS_TEST_CHAOS=1` to route the helpers' shared factory through it, unarmed; `factory.arm({ port }, apply)` arms the sockets of one endpoint, including those a reconnect opens later. It is not a proxy and proves nothing about kernel-level resets, keepalive or a real network partition. `npm run test:e2e:request-timeout-close` is its live scenario.

`testHelpers/leaderElection.js` pauses, stops, kills and restarts the compose brokers one at a time (`BrokerBouncer`): it refuses a step while any broker is down or does not answer, and every step restores its broker in a `finally` and waits until it answers again and, after a restart, until every partition's replicas are back in sync. `testHelpers/rawLog.js` reads a topic's log straight from the partition leaders (`readLog`), and `committedRecords` gives what a `read_committed` consumer would receive. `npm run test:e2e:broker-bounce` keeps an idempotent producer and two groups running through every kind of outage and judges the log, the deliveries, the rebalances and the committed positions from observed state; it takes 6 to 10 minutes, so run it as the only cluster user. `npm run test:e2e:send-offsets-visibility` drops a transaction coordinator's EndTxn request or its answer to show when transactional offsets become visible to the same client and to a fresh read.

`npm run test:floor` runs the core cases against the oldest supported broker line, `KAFKA_VERSION=4.0.2`: version negotiation against the ranges recorded in `scripts/protocol/brokerRanges.json`, admin, idempotent and transactional produce, the classic eager and cooperative groups and the consumer protocol, with every exclusion stated by capability in the spec's header.

### Broker floor variants

| Script | Compose fixture | Required capability proof |
|---|---|---|
| `test:floor` | base | Core, codecs, consumer and admin paths, connection budgets and exact unsupported-option diagnostics |
| `test:floor:oauth` | OAuth validator | All helper forms, refresh and file rotation |
| `test:floor:gssapi` | KDC | Initial authentication, observed ticket expiry, reconnect and re-authentication |
| `test:floor:tokens` | Tokens enabled | Token lifecycle, plaintext refusal and secret-free diagnostics |
| `test:floor:conditional` | Racks | ApiVersions, TxnOffsetCommit and DeleteGroups keep the versions the floor offers, and the producer's rack preference falls back and keeps a custom partitioner's choice |

Kafka 4.0.2 floor executions belong to CI. They are the Exit gate checks `floor-core`, `floor-oauth`, `floor-gssapi`, `floor-tokens` and `floor-conditional`, each on its own fresh cluster with Kafka 4.0.2 set in the check, the actual broker version stamped and evidence verified before teardown. The `test:floor*` aliases call the external guard named by `P9_CLUSTER_GUARD`. A run on another broker line supplies no floor result. A missing or unbootable image blocks acceptance. The final candidate repeats the complete base and variant family; an earlier floor receipt does not certify a later candidate. A skipped suite supplies no acceptance.

### Skipped tests

Some tests are intentionally skipped against certain broker versions or environments. The reasons are tracked in `QUARANTINE.md` at the repository root — check there before assuming a skip is accidental.

A test that fails and then passes on a rerun of the same commit is flaky. Fix it, or quarantine it with an entry in `QUARANTINE.md`, before the next merge to `master`. A release needs `QUARANTINE.md` to list no quarantined test, or a recorded acceptance of each one that remains. No tool enforces this; it is a review rule.

### Coverage gate

The Exit gate's `coverage-frozen` check runs the whole suite with coverage on its own cluster. `scripts/ci/coverageRatchet.js` decides it, not Jest's exit code alone: it passes when every test passed and Jest met the `coverageThreshold` floors in `jest.config.js`.

| Event | Checks selected by the Exit gate |
| --- | --- |
| Ready pull request | All checks, including `coverage-frozen` and full telemetry |
| Push to `master` | All checks except `decoder-count-performance` |
| Draft pull request that changes `src/`, `jest.config.js`, `testHelpers/` or a `*.spec.js` file | `coverage-frozen` alone |
| Draft pull request that changes none of them | Nothing |
| Push to the integration branch | `coverage-frozen` and `e2e-consumer-protocol-states` |
| Manual dispatch with check IDs in `only` | The named checks and full telemetry |
| Manual dispatch with `only` empty | All checks, except that the gate skips `decoder-count-performance` on tags, on `master` and the integration branch, and on branches without an open pull request |

On pushes to `master` and the integration branch, `decoder-drift.yml` compares decoder performance with the release baseline in a separate workflow.

Its evidence artifact, `gate-evidence-coverage-frozen`, is kept for 90 days and holds `coverage/coverage-ratchet.json`: the measured commit, whether its tests passed, the per-file counts and the verdict. Each commit pushed to the integration branch runs in its own concurrency group, so a later push never cancels a base measurement; a push to `master` still cancels the run of an older push.

**Temporary ratchet.** The fallback is disabled. `.github/workflows/gate.yml` leaves `COVERAGE_RATCHET_UNTIL_GREEN` unset. Missing any coverage floor fails the check even if coverage improved against the base commit.

The former fallback required every test to pass, no increase in uncovered statements, branches, functions or lines against the base, and no uncovered new or edited `src/` line in `coverage/lcov.info`. It compared counts for each file and each threshold key (`global` and each path key) using the current `jest.config.js` for both runs. A file under a path key counted there and was excluded from `global`.

The comparison used the merge base with the pull request's base branch (also for a dispatch on a branch with an open pull request), or the parent commit on the base branch itself. Only the newest push or dispatch run on the base branch for that commit with passing tests qualified. A missing base measurement, a glob threshold key or an unreadable `src/` diff header failed the comparison. A single extra uncovered item could fail it even when broker timing alone changed which branches the live suite exercised.

`scripts/release/verify.js` rejects a tagged `gate.yml` that sets the switch. The push run for the tagged commit must show that the coverage thresholds passed (see `RELEASING.md`, rule 12).

## Linting and types

- `npm run lint` runs ESLint over the whole tree; files listed in `.gitignore` are skipped (Prettier additionally honours `.prettierignore`), so there is no `git ls-files` shell-out.
- `npm run test:types` type-checks the TypeScript definitions in `types/`.

## Packaging smoke test

`npm run test:pack` packs the library with `npm pack`, fails if the tarball holds a spec file, a fixture, a type-test file or anything from `otel/`, installs the tarball into a throwaway directory, and runs an ESM/CJS interop smoke test plus a Node 16-module-resolution types check against it. This is the closest local equivalent to what a real consumer installing the package would get.

## OpenTelemetry package

Use Node.js 22.15.0 or later for the OpenTelemetry tests and package smoke checks. The test SDKs and the published instrumentation require this version.

`otel/` is a separate package, the OpenTelemetry instrumentation for this library, with its own `package.json`, lockfile and dependencies. `npm run test:otel` packs the library, installs the tarball into `otel/` the way a consumer would, and runs that package's own tests. It needs the npm registry and is not part of `npm test`.

## Logging

Logs are usually disabled during test runs. To enable logging, override the log level with the environment variable `KAFKAJS_LOG_LEVEL`.

In order to avoid overloading the terminal with huge logs, we filter any buffers that would otherwise be printed from the protocol debug logs. If you need to see the actual buffer values in your logs, override this with the environment variable `KAFKAJS_DEBUG_PROTOCOL_BUFFERS`:

```sh
KAFKAJS_LOG_LEVEL=debug npx jest --watch
```

Because the `Fetch` and `ShareFetch` response logs can be extremely large and hold record data, we always filter their decoded data and, when a response fails to decode, its raw bytes, unless the `KAFKAJS_DEBUG_EXTENDED_PROTOCOL_BUFFERS` environment variable is *also* set. To see the full `Fetch` and `ShareFetch` response values, run with both flags set:

```sh
KAFKAJS_LOG_LEVEL=debug KAFKAJS_DEBUG_PROTOCOL_BUFFERS=1 KAFKAJS_DEBUG_EXTENDED_PROTOCOL_BUFFERS=1 npx jest --watch
```

Setting both flags writes record keys, values and headers to the log, so keep such logs out of shared systems. The first time a connection is built with both flags set, the library logs one `WARN` entry that names both variables and says so. It is attempted once per loaded copy of the library, and it appears only if that connection's logger shows `WARN`. The responses to `DescribeConfigs`, `CreateTopics`, `AlterConfigs` and `IncrementalAlterConfigs` carry config values, which can be passwords, so their decoded data and raw bytes are never logged, whatever the flags. Application-chosen opaque fields are not filtered: the metadata of a committed offset, the metadata and assignments of group members (including the leader's assignment line) and the `COMMIT_OFFSETS` event's metadata stay visible at the debug level, as in kafkajs 2.2.4.

## Helpers

[`testHelpers/index.js`](../testHelpers/index.js) provides several helpers for connecting to your cluster and asserting upon its state. Tests are typically co-located with the code that they are testing. See [`src/consumer/__tests__/consumeMessages.spec.js`](../src/consumer/__tests__/consumeMessages.spec.js) for an example that makes use of the helpers to implement an integration test.

The scripted-cluster fixtures check consumer errors and Fetch-session fields against independent wire templates. Their request readers consume every forgotten-topic entry and reject trailing bytes. A successful scripted scenario checks assertClean() before teardown completes; deliberately malformed requests assert the precise refusal instead.

Consumer evidence includes independent Java subscription v0/v2, valid empty, scarce-partition, rack-aware range and Fetch session/forgotten-topic vectors. `scripts/protocol/javaVectors/runAssignors.sh assignors <output-dir>` and `scripts/protocol/javaVectors/runAssignors.sh messages <output-dir>` regenerate them with the pinned Kafka client jar. Preserve the recorded inputs, byte vectors and provenance together; compare a second unchanged generation byte for byte. These tools require a working JDK and classpath. A failed Java probe is a failed prerequisite.

The Java group helper accepts one topic or a comma-separated list in its existing topic argument. `scripts/e2e/javaConsumer/run.sh --probe` checks its prerequisites, and `--probe-topics t-a,t-b` checks the nonjoining topic parser. Actual mixed-client assignment and delivery still require the live interop scenarios.

`docker-compose.racks.yml` supplies distinct broker racks and the rack-aware replica selector. `docker-compose.fetch-sessions.yml` separately sets the incremental Fetch cache to eight slots. The source-pinned image fixture under `testHelpers/consumerGroupStates/` can defer target assignment without waiting on the coordinator executor. Its arrival event alone is not a state capture: a test must independently read the committed group and assignment epochs through a successful Describe, observe the required state, then release the matching nonce and prove convergence. Both Assigning and a separately held live revocation window for Reconciling must be captured on every supported lane; a missing window fails that gate.

`scripts/benchmarks/subscriptionResolve.js --control` checks five patterns against 10000 metadata topics, including 1000 internal topics, and requires exactly the 9000 external matches and their configurations. Timed evaluation and the consumer regression measurements run in CI under the declared performance procedure; a work-control pass does not establish a timing result.

## Countly canary (manual until 3.0.0)

The canary runs the unit tests of the Countly platform's Kafka plugin against the packed library. It is manual and not part of CI. Never run it in the Countly checkout you work in: it swaps a dependency and rewrites several of its files (the patch files and, in step 7, `observability/otel.js`). Use a separate checkout of Countly (a worktree or a copy) derived from its `main` branch, called `$COUNTLY_COPY` below. A worktree has no `node_modules`: run `npm ci` at its root first (a plain copy of a working checkout already has them).

1. In this repository, run `PACK_DIR=$(mktemp -d) npm run test:pack`. It packs the library, checks the tarball and prints its path (`tarball: <directory>/countly-kafkajs-<version>.tgz`); the file stays in that directory.
2. In `$COUNTLY_COPY/plugins/kafka`, install the tarball under the name `kafkajs`: `npm install "kafkajs@file:<absolute path of the tarball>"`. Countly requires `kafkajs`, and a plain `npm install <tarball>` adds a second copy named `@countly/kafkajs` and leaves 2.2.4 in place, so the run would test 2.2.4. Do not commit the change to the manifest or the lockfile.
3. Prove which package loads. From `$COUNTLY_COPY/plugins/kafka`, run `node -p "require('kafkajs/package.json').name + ' ' + require('kafkajs/package.json').version"`. It must print `@countly/kafkajs` and the tarball's version, for example `@countly/kafkajs 3.0.0-rc.0`. If it prints `kafkajs 2.2.4`, stop: Countly lists `kafkajs` at its root and in `plugins/kafka`, and an install in the wrong place silently tests 2.2.4.
4. In `$COUNTLY_COPY/plugins/kafka`, stand in for Countly's deep-path patches (the paths in this step are relative to that directory). `api/lib/kafkaRequestQueueFix.js` and `api/lib/kafkaSyncGroupTimeoutFix.js` require files under `kafkajs/src/`, which the `exports` map of this package does not expose, so against it they throw `ERR_PACKAGE_PATH_NOT_EXPORTED` and cannot load; they patch behaviour this library implements itself. Countly's `api/lib/kafkaClient.js` still calls `kafkaRequestQueueFix.isPatched()` and throws when it is false, so a stand-in keeps the export names. Replace `api/lib/kafkaRequestQueueFix.js` with `module.exports = { isPatched: () => true, restore: () => {} }`. Replace any other patch file your copy still has, such as `api/lib/kafkaSyncGroupTimeoutFix.js`, with a module that exports the same names as the real file (read them from it first), each a function that does nothing, or answers true for a check named `isPatched`.
5. From the root of `$COUNTLY_COPY`, run the plugin's unit tests without `plugins/kafka/tests/unit/kafkaClientTimeouts.unit.js`, which belongs to the patches (these are the options of Countly's own `test:unit` script, narrowed to the plugin):

   ```sh
   NODE_PATH=./node_modules/ npx mocha --preserve-symlinks --preserve-symlinks-main \
     $(ls plugins/kafka/tests/unit/*.unit.js | grep -v kafkaClientTimeouts) \
     --reporter spec --timeout 50000 --exit
   ```

6. Run the same fixture twice from identical copies derived from the same Countly `main` snapshot: first with the tarball of the previous comparison release (the previous alpha or rc, whichever the release test log names as the comparator) and then with the candidate tarball. Record that baseline's exact version and integrity in the release test log. Repeat steps 2–5 for each arm, keeping the same stand-ins, excluded timeout test, environment and dependencies. In step 5 replace `--reporter spec` with `--reporter json --reporter-option output=previous.json` (or `output=current.json`), so nothing a test prints to stdout can corrupt the report; keep `NODE_PATH=./node_modules/`, `--preserve-symlinks`, `--preserve-symlinks-main`, `--timeout 50000` and `--exit`. Keep both Mocha exit statuses and reports even if known fixture failures make Mocha exit nonzero. From this repository run `node scripts/canary/compare.js previous.json current.json`: exit 0 means identical full test titles and statuses, exit 1 prints the removed and added identity/status pairs, and exit 2 means invalid input. Matching aggregate counts are insufficient. Retain the package-version proofs and identity diff in the release test log. Delete the disposable copies after the instrumentation proof when required.
7. To canary the instrumentation as well, pack it with `npm pack --pack-destination <directory>` in `otel/`, install that tarball at the root of `$COUNTLY_COPY`, and in `observability/otel.js` require `@countly/opentelemetry-instrumentation-kafkajs` instead of `@opentelemetry/instrumentation-kafkajs`. The step 5 tests never load that file, so load it yourself from the root of `$COUNTLY_COPY`. Countly's `otel.js` imports its instrumentations at module top level, so a missing module (`Cannot find module`) makes this command exit nonzero before initialization; it is not a caught initialization failure line. With telemetry on, a caught initialization failure can leave the exit status at 0, so require exit 0 as well as the success line: `OTEL_ENABLED=true node -e "require('./observability/otel.js')"` must print exactly one `[OTEL] ✅ OpenTelemetry initialized successfully!` line and neither a `[OTEL] ❌ Failed to initialize OpenTelemetry:` line nor an `[OTEL] retryWithBackoff exhausted:` line. Without `OTEL_ENABLED=true` it skips initialization but still imports the instrumentation modules. The instrumentation hooks the library under either name, `@countly/kafkajs` or `kafkajs` as step 2 installs it, so Countly's spans would come from it; this step shows only that the package loads, since no test of step 5 produces a span.

When instrumentation or package hooks change, step 7 is required in addition to both unit-canary arms. Exit 0 from the load command alone is insufficient: assert the initialized line and absence of a failure line, then run the same isolated application's configured Kafka send path with topic `canary-spans` and wait for its exporter to emit a `send canary-spans` span. Assert that the destination is `canary-spans`, that exactly the intended message was acknowledged and that the observed span belongs to this send (use a unique message key or trace id). A load-only check never proves span creation. Record the exact environment-specific send/export command and assertions in the release test log; this repository has no command that sends through Countly's bootstrapped application. The broker-dependent send proof needs a running Kafka cluster.
