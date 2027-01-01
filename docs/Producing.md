---
id: producing
title: Producing Messages
---

To publish messages to Kafka you have to create a producer. Simply call the `producer` function of the client to create it:

```javascript
const producer = kafka.producer()
```

or with options

```javascript
const producer = kafka.producer({
    allowAutoTopicCreation: false,
    transactionTimeout: 30000
})
```

## Options

| option                 | description                                                                                                                                                                                  | default              |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------- |
| createPartitioner      | Take a look at [Custom Partitioner](#custom-partitioner) for more information                                                                                                                | `UniformStickyPartitioner`               |
| retry                  | Take a look at [Producer Retry](#retry) for more information                                                                                                                                 | see [Producer Retry](#retry)               |
| metadataMaxAge         | The period of time in milliseconds after which we force a refresh of metadata even if we haven't seen any partition leadership changes to proactively discover any new brokers or partitions. When the cached metadata names every topic the producer targets, a send does not wait for this refresh: it runs in the background | `300000` - 5 minutes |
| allowAutoTopicCreation | Allow topic creation when querying metadata for non-existent topics                                                                                                                          | `true`               |
| transactionTimeout | The maximum amount of time in ms that the transaction coordinator will wait for a transaction status update from the producer before proactively aborting the ongoing transaction. If this value is larger than the `transaction.max.timeout.ms` setting in the __broker__, the request will fail with an `INVALID_TRANSACTION_TIMEOUT` error (code 50) | `60000`                            |
| idempotent         | Write every message exactly once per partition, in order, even when the client retries a request (KIP-679). On unless `false` is passed: the producer allocates a producer id at `connect()` and needs `acks` -1 on every send, at most 5 requests in flight per connection and `retry.retries` of at least 1. A setting that conflicts turns idempotence off with one warning, or throws when `idempotent: true`, a `transactionalId` or a `maxInFlightPerPartition` above 1 asked for it — see [Idempotence](#idempotence). If `retry.retries` is set below `5` a warning is logged that EoS guarantees may be invalidated. | `true`                            |
| transactionalId | The id that makes the producer transactional and idempotent. See [Transactions](Transactions.md) | - |
| maxInFlightRequests | Max number of requests in progress per broker connection; `null` means no limit. Above 5, or `null`, is more than an idempotent producer allows — see [Idempotence](#idempotence). | `5` |
| maxInFlightPerPartition | Batches of one partition an idempotent producer may have unacknowledged at once: an integer from 1 to 5. Above 1 it asks for idempotence as `idempotent: true` does, needs `maxInFlightRequests` between that value and 5 (not `null`), and throws with `idempotent: false` or a `transactionalId`. See [Batches in flight per partition](#partition-throughput) | `1` |
| linger | ms a batch of one partition waits in the [accumulator](#accumulator) for records from further sends before it goes out; `0` sends it at once. An integer from 0 to 2147483647 | `0` |
| batchSize | Bytes of message keys and values at which a batch of the [accumulator](#accumulator) goes out without waiting for `linger`. An integer of at least 1 | `16384` |
| compressionLevels | Optional `{ gzip, zstd }` levels. Gzip: -1 or 1–9; zstd: -131072–22. LZ4 and Snappy levels are rejected. | codec defaults |
| deliveryTimeout | Bound, in ms, on the waiting and the retries of one `send()`/`sendBatch()`. Past it the send rejects with `KafkaJSDeliveryTimeout`, its `cause` the last error; running out of `retry.retries` first still rejects with `KafkaJSNumberOfRetriesExceeded`. A queued or on-wire send settles at its delivery deadline, even while the operation it awaits has not returned. A late answer does not settle it again. An explicit value is an integer of at least `linger + requestTimeout` - 30000 with both defaults - and at most 2147483647. On every producer the bound runs from the moment the send is made, so it includes waiting for `linger` and, on an idempotent producer, for the producer id, as in the Java client. | `120000`, or your `retry.maxTotalTime`, or `linger + requestTimeout` when that is larger |
| bufferMemory | Bytes the producer's sends may hold at once, its own and its transactions' together, charged as [Memory](#memory) describes. A charge, not a limit on the process's memory. An integer from 1 to `Number.MAX_SAFE_INTEGER` | `33554432` (32 MiB) |
| maxBlockMs | How long, in ms, a send waits for room in `bufferMemory` before it rejects with `KafkaJSBufferExhaustedError`, and never past its delivery deadline. An integer from 0 to 2147483647; 0 rejects a send that does not fit at once. See [Memory](#memory) | `60000` |
| maxRequestSize | The largest Produce request, in bytes, counting its whole frame after compression. A record that no request can carry rejects with `KafkaJSRecordTooLargeError`; a send larger than one request is split at record boundaries. An integer from the smallest request this producer's `clientId` and `transactionalId` allow (named in the error) to 2147483647. See [Request size](#request-size) | `1048576` (1 MiB) |
| metadataMaxIdle | Milliseconds an idle topic with no pending work is retained. An integer from 5000 to 2147483647; the next send reloads forgotten metadata. | `300000` |
| rackId | The rack the producer runs in, the `broker.rack` value of the brokers near it (KIP-1123). A string; it changes nothing unless `rackAware` is `true`. See [Rack-aware partitioning](#rack-aware-partitioning) | `''` |
| rackAware | Prefer the partitions whose leader is in `rackId` for records without a key, in the built-in partitioners. A boolean; `true` with an empty `rackId` is invalid. See [Rack-aware partitioning](#rack-aware-partitioning) | `false` |
| enableMetricsPush, telemetryMaxBytes | See [Broker client telemetry](#broker-client-telemetry) | the client's values |

A background metadata refresh (see `metadataMaxAge`) that is still unanswered stops the next one from starting. Each of its attempts ends at `requestTimeout` and the attempts are bounded by `retry`, so with the defaults a broker that stops answering delays the next refresh by roughly those attempts and their backoff (the timeout counts from the moment a request is written). With `enforceRequestTimeout: false` there is no bound: new partitions of a known topic are then noticed only when a send error forces a refresh. If that refresh is answered after a newer one was installed, for example after a send error forced a refresh through another broker, the older answer replaces the newer metadata; the next send error or periodic refresh corrects it.

## <a name="idempotence"></a> Idempotence

A producer is idempotent unless it is created with `idempotent: false`: it allocates a producer id when it connects and numbers every batch it sends, so the client's own retry of a request can never write a record twice or out of order. A send that rejects with `KafkaJSDeliveryTimeout` and `outcome: 'unknown'` (the usual case with the default settings), or with `KafkaJSNumberOfRetriesExceeded`, has an unknown outcome, and a new `send()` of the same records may write them again: deduplicate in the application, or use a [transaction](Transactions.md) where that matters. Three settings must leave room for that. When one does not, a producer that did not ask for idempotence turns it off for the rest of its life and logs one warning naming the setting and both remedies; a producer created with `idempotent: true`, a `transactionalId` or a `maxInFlightPerPartition` above 1 refuses instead.

| Setting | Idempotence needs | Idempotence not asked for | `idempotent: true`, a `transactionalId` or `maxInFlightPerPartition` above 1 |
| --- | --- | --- | --- |
| `acks` on a send | `-1`, the default | the send goes out non-idempotent, with one warning | the send rejects with `KafkaJSInvalidConfigurationError` |
| `maxInFlightRequests` | 5 or less; the default is 5 | one warning at `kafka.producer()` | `kafka.producer()` throws `KafkaJSInvalidConfigurationError` |
| `retry.retries` | 1 or more; delivery defaults to 2147483647 retries, bounded by the delivery deadline | one warning at `kafka.producer()` | `kafka.producer()` throws `KafkaJSInvalidConfigurationError` |

`producer.isIdempotent()` reports `false` once idempotence is off. The retry budget is the same with or without idempotence. The principal an idempotent producer connects as needs the `IDEMPOTENT_WRITE` ACL on the cluster, or `WRITE` on any topic (Kafka 2.8 and later); without either, `connect()` fails with an error naming both remedies, and a later `send()` tries again.

Idempotence costs a little when each send is awaited before the next is made, at the default `linger` of 0: such a send takes about 2 % longer, about 30 µs on a 1.5 ms round trip, than the same producer with `idempotent: false` (measured on three brokers). `idempotent: false` removes that cost and gives up the protection against duplicates and reordering when a request is retried.

### <a name="delivery-timeout"></a> Delivery timeout

`deliveryTimeout` bounds the waiting and the retries of one `send()` or `sendBatch()` (KIP-91). A queued or on-wire send settles at its delivery deadline, even while the operation it awaits has not returned. A late answer does not settle it again. It defaults to 120000 ms (the Java client's `delivery.timeout.ms`). Without a `deliveryTimeout`, your `retry.maxTotalTime` is the deadline and is not held to the next rule; with neither, the default is raised to `linger + requestTimeout` when that is larger, with one warning. An explicit `deliveryTimeout` must be at least `linger + requestTimeout` (30000 ms with both defaults), so that one request can complete after the accumulator's wait, and at most 2147483647, the longest delay a Node.js timer takes; a raised default may be larger.

`KafkaJSDeliveryTimeout.outcome` is `'unsent'` only when no attempt carrying the records could have been written; otherwise it is `'unknown'`. An earlier written attempt keeps the result unknown even if a later answer was retriable. A send rejects with `outcome: 'unsent'` only when every batch carrying its records failed unsent: when its error says `'unsent'` but another of its batches was acknowledged or may have been written, it rejects with a new error of the same class, `outcome: 'unknown'`, whose `cause` is that batch's error. Its absence says nothing about delivery: retry exhaustion, connection errors and broker answers do not carry this annotation. A timeout copies the last cause's `type` and `code` when present. With `acks: 0` a batch whose request was written and then failed with a retriable error is not sent again, since the broker may have it: its send rejects at once with `KafkaJSDeliveryTimeout`, `outcome: 'unknown'`, that error as `cause`. Resending an unknown delivery may duplicate records.

The deadline also covers the first metadata load of a topic: a send whose load has not finished by then rejects with `KafkaJSDeliveryTimeout`, `outcome: 'unsent'`. The same holds when the client has to load the topic again, for example after no broker could be reached for a while. A load that fails because no broker can be reached is tried again until the deadline, or until your `retry.retries` run out, like any other failure of the send; all sends that wait for the same topics share these loads, at most about one a second. The load can still fail before the deadline for its own reason, for example a topic that does not exist. A partition without a leader does not hold up the load: sends to the other partitions of the topic go on, and only a send to that partition waits, until the deadline.

With `enforceRequestTimeout: false`, an outstanding request can retain its records until its answer or connection failure even though the send has already rejected. The deadline fences later work; it does not cancel the socket request.

```javascript
const producer = kafka.producer({ deliveryTimeout: 120000 })
```

### <a name="accumulator"></a> Accumulator

Every producer gathers the records of several sends to one topic-partition into one batch and sends them together - so a busy partition sends fewer, larger requests. Records join their partitions' batches in the order the send calls were made, per topic, on that producer (or in that transaction): a send takes its place when it is called, and once its partitions are known it waits until every earlier send to any of the same topics has joined its batches or failed, also while the earlier one waits for buffer room (`maxBlockMs`), for metadata, or retries a failed metadata load. So on an idempotent producer each partition receives its records in call order. Sends to other topics never wait for it, and a send that fails or reaches its delivery deadline while it waits lets the later ones go. A later send therefore waits at most until the earlier send's delivery deadline: 120000 ms by default, and as long as the `deliveryTimeout` or `retry.maxTotalTime` you set (leaving both unset or `null` keeps the default). It works the same with or without idempotence, and inside transactions. `linger` (default 0 ms) and `batchSize` (default 16384 bytes) are the Java client's settings (`linger.ms`, `batch.size`); `batchSize` keeps the Java client's default, while `linger` defaults to 0 where the Java client's is 5 ms (see [Latency](#accumulator-latency)).

```javascript
const producer = kafka.producer({ linger: 10, batchSize: 65536 })
```

- A batch goes out `linger` ms after its first records arrived, or as soon as its keys and values reach `batchSize` bytes. Records that would take it past `batchSize` start the next batch, and the records of one send for one partition are cut only where one request could not carry them (see [Request size](#request-size)): a send larger than `batchSize` goes out on its own. The batches one send fills, and batches of different partitions that are due at the same moment, go out together, so they can share a request: one `send()` or `sendBatch()` usually makes one request per broker. When a batch's `linger` timer fires, every other batch that is due by then leaves with it, however late its timer fired. So does every waiting batch for the same broker with the same `acks`, `timeout` and `compression`, even before its own `linger` has run out, so sends made a millisecond apart to partitions of one broker reach it in one request. Only a firing `linger` timer pulls batches that are not yet due: a batch that fills `batchSize` leaves with the batches already due, `linger: 0` sends in the same tick, and a flush hands every batch on. The Java client readies a broker on more triggers (a full batch, a flush, a transaction that is completing). Both clients stop a request at the request-size limit, 1 MiB by default (`maxRequestSize` here, `max.request.size` in Java), so a broker's waiting batches can need several requests. `linger` is when a batch becomes due, not a bound on when `send()` settles: retries, the wait for the producer id or for metadata, and, on an idempotent producer, the batch in flight before it all come on top. A batch held behind its partition's batch in flight stays held, and a batch whose partition has no known leader leaves on its own timer. Its records that join a batch an earlier send began leave with that batch, so one call can reach a broker in two requests.
- <a name="accumulator-latency"></a>**Latency.** `send()` returns one promise, so the producer cannot tell a send that is awaited before the next from one that is not. The default `linger` of 0 therefore sends a lone send's batch as soon as it forms, with no timer: an awaited send takes one round trip. A `linger` above 0 makes a lone send wait up to that long for records that may never come. Pass one only when many independent callers send to the same partitions and you want fewer, larger requests at the price of up to `linger` ms more latency per send.
- **`linger: 0`** (the default) sends a batch as soon as it forms, with no timer: the sends made in the same tick still go out together, and on an idempotent producer the sends that queue behind a partition's batch in flight still merge into one batch. No setting sends every `send()` as its own request.
- **Request size.** A request carries at most one batch for each partition its broker leads, and at most `maxRequestSize` bytes: see [Request size](#request-size).
- Every batch settles on its own partition's answer, with or without idempotence, as in the Java client: written, it resolves at once and is never sent again; refused with an error that is not retriable, it rejects alone; refused with a retriable one, it alone goes out again, within the retry budget. Without idempotence the batches that went out together share one `retry.retries` budget: a topic or broker that cannot be looked up holds back only its own batches, and each attempt waits for every broker's answer, so the slowest broker paces the retries - by at most `requestTimeout` per attempt. Records are assigned to partitions once, within the send's delivery deadline, before they are sent.
- An idempotent producer keeps one batch of a partition in flight at a time by default (`maxInFlightPerPartition`). While it waits for that batch's answer, the partition's next batch stays open past its `linger` and keeps gathering records, up to `batchSize`, and goes out when the answer arrives, so a busy partition sends batches as large as its round trip allows rather than many small ones queued behind each other. What that means for throughput: [Running at high throughput](#high-throughput).
- A send whose `acks`, `timeout` or `compression` differs from the batch waiting for its partition sends that batch first and starts a new one. A send with `acks` 0 or 1 that turns idempotence off sends every waiting batch first, while they still carry the producer id.
- A send resolves once every batch carrying its records has been acknowledged, with one `RecordMetadata` per partition, sorted by topic and then partition, whose `baseOffset` is the offset of its own first record there, and rejects with the error of the first batch that failed - the sends that share a batch succeed or fail together - or, when that error says `outcome: 'unsent'` but some of its records may have been written, with a new error of the same class, `outcome: 'unknown'`, that error as `cause`. The first and last send in a batch can start at most `linger` plus five seconds apart. For delivery budgets below 50 seconds, the allowance above `linger` is 10% of the budget, rounded down to whole milliseconds. The budget comes from `deliveryTimeout`, or from `retry.maxTotalTime` when `deliveryTimeout` is unset. `deliveryTimeout` counts from the moment the batch's first send was made, so the bound includes waiting for `linger` and, on an idempotent producer, for the producer id, as in the Java client.
- A record whose key, value, header values or timestamp cannot be encoded fails its own send at once with `KafkaJSInvalidConfigurationError`, before it joins a batch: a key, value or header value must be a string, a `Buffer` or `null` (header values: not `null`), and a timestamp must be an integer from `0` to 2^63 - 1, the largest int64 - a number, a numeric string, a `Date`, a `BigInt` or a `Long`. The exact value is checked as it arrives, so a negative one, as Java also refuses, and one above the range, which used to wrap into another timestamp, fail the send. A timestamp of numeric `0` or `0n`, or none, means the send time, as in 2.2.4; the string `'0'`, `new Date(0)` and a `Long` of 0 are the epoch itself.
- The records of a send are read once, when `send()` or `sendBatch()` is called: the producer keeps its own copy of each record, of its headers and header-value arrays, and of a `Date` or `Long` timestamp (as its exact decimal string), and validates, charges, partitions and encodes that copy. Changing a record, its headers or its timestamp afterwards changes neither what is sent nor what is charged, and an accessor is read once. A custom partitioner gets a frozen shallow copy with the record's own fields, so it can only choose the partition. Assigning to that copy never changes what is sent; in strict mode it throws a `TypeError`, which rejects the send. The bytes of a `Buffer` are not copied, as in 2.2.4: changing them still changes what is sent. The exceptions are a `Buffer` over a resizable `ArrayBuffer` or a growable `SharedArrayBuffer`, which is copied so that it is sent with its bytes at the call whatever happens to its store later, and a small view of a large backing store, which is copied - on Node.js 24.18 and 26.3 and later that includes a `Buffer` under 4 KiB from Node's shared pool (see [Memory](#memory)).
- A transaction's `commit()` and `abort()` send its waiting batches at once. `abort()` rejects the queued batches and waits for requests already in progress before aborting.
- `producer.flush({ timeout })` immediately sends accumulated records and waits for every send made before the call to settle, including sends made through transaction objects. A failed send keeps its own error; it does not reject `flush()`. Later sends are not included. A call timeout rejects `KafkaJSTimeout` and leaves sends running. Omit `timeout` to wait without a separate call limit. A zero timeout resolves if no earlier send is unsettled, otherwise it rejects at once after starting the flush.
- `producer.disconnect({ timeout })` refuses new sends, delivers earlier sends and aborts an open or abortable transaction. It joins a commit already in progress; a pending unknown commit is sent once more only if time remains. At the timeout it stops local work and closes connections. Never-written sends reject with `KafkaJSProducerClosedError` and `outcome: 'unsent'`; any previous transmission of any of a send's records makes the outcome `'unknown'`. An unknown commit stays pending and is never aborted by close. A zero timeout starts no new initialization, commit or abort. Without a timeout, close waits naturally and may be unbounded when `enforceRequestTimeout` is false. Concurrent closes share the first call's timeout; a completed close sends nothing on later calls until an explicit `connect()` begins a new lifecycle.

Both call timeouts must be integers from 0 to 2147483647. An invalid options object returns a rejected Promise with `KafkaJSInvalidConfigurationError` before anything changes. `flush()` rejects a non-object argument; `disconnect()` ignores it so it can be used as a signal handler. A send racing shutdown is refused with the existing disconnecting or disconnected error. After reconnect, ordinary sends work; an unresolved transaction still needs an explicit `commit()` resolution or a replacement producer.

### <a name="memory"></a> Memory

`bufferMemory` (default 33554432 bytes, 32 MiB) bounds what the producer holds for the sends it has accepted and not finished, its own and its transactions' together, as the Java client's `buffer.memory` does; `maxBlockMs` (default 60000 ms, the Java client's `max.block.ms`) bounds how long a send waits for room in it.

```javascript
const producer = kafka.producer({ bufferMemory: 67108864, maxBlockMs: 10000 })
```

- **The charge.** Each record is charged its wire size - the Java client's upper bound: 21 bytes plus its key, value and headers with their lengths, a null or absent key or value counting 1 byte - plus 64 bytes, and 16 for each header (an array value is one header per element). Each send is charged a further 1536 bytes, and the part of every backing store its `Buffer`s keep alive beyond the bytes they show: a store several of its `Buffer`s share is counted once, and a store other sends also use is counted by each of them. Each batch is charged 1024 bytes when it forms. The charge is taken when `send()` or `sendBatch()` is called, before anything is awaited.
- **Admission.** A send that fits while no send is waiting is admitted at once. Otherwise sends wait in the order they were made: a small send waits behind a large one. A send waits at most `maxBlockMs`, and never past its delivery deadline: it then rejects with the retriable `KafkaJSBufferExhaustedError` (`reason: 'timeout'`), or with `KafkaJSDeliveryTimeout` (`outcome: 'unsent'`) when the deadline comes first. With `maxBlockMs: 0` a send that does not fit rejects at once. A send that would take the sends already waiting past `bufferMemory` rejects at once with `KafkaJSBufferExhaustedError` (`reason: 'queue-full'`). A record, or a whole send, that can never fit rejects at once with `KafkaJSRecordTooLargeError` (`reason: 'bufferMemory'`, `scope: 'record'` or `'send'`), which is not retriable and carries the `type` and `code` of the broker's `MESSAGE_TOO_LARGE`. Nothing of a refused send is queued; inside a transaction a refusal leaves the transaction able only to abort (see [Transactions](Transactions.md)), while the send rejects with its own error. A send with no record is charged nothing. On a producer that is not idempotent, the requests waiting on one broker connection are also limited to 10,000 and to 128 MiB, whatever `bufferMemory` is; a send past that rejects at once with a non-retriable `KafkaJSNonRetriableError`.
- **What one `send()` keeps alive.** Before it is admitted, a call makes the producer's own copy of every record in it: the record objects, their headers and header-value arrays, and the Buffers that are small views over a large backing store or views over a resizable or growable store, which are copied together into one new store of their total length (all other `Buffer` bytes stay yours and are shared, see below). That copy is kept for as long as the send is unsettled, including while it waits for room, so a call holds all of its records at once and its peak memory is about its total message size, whatever `bufferMemory` is left. A call larger than `bufferMemory` is refused (`KafkaJSRecordTooLargeError`, `scope: 'send'`), but only after its copy was made. Split a very large send into several calls of a moderate size and await them, rather than making one call with every message.
- **What is bounded**, with C the value of `bufferMemory`, in three parts: the sends admitted are charged at most C; the sends waiting for room, which keep their records, at most another C; and the batches' charges, 1024 bytes for each batch alive, come on top, taken without waiting, because an admitted send already holds its records. The total charge is therefore at most `2C + 1024 × floor(C / 88)`, about 13.6 C, when every batch holds a single empty record, and about 3 C for records of 1 KiB or more; the records held at once are at most `floor(2C / 88)`. There is no separate option for a count of records.
- **When room comes back.** A batch's share comes back when its request is answered or fails for good: not on a retry, and, for a batch that expired while its request was on its way, only when that request is answered or its connection fails (with `enforceRequestTimeout: false`, as long as the request lasts). A send's own 1536 bytes and its `Buffer`s' bytes come back after the last batch carrying its records and the last wait on it. `acks: 0` gives a batch's share back when the connection has taken its request. A broker that stops reading holds that request, and its share, until the socket has room again; after `requestTimeout` the send fails once and is not sent again, because the request may already have reached the broker. On a producer that is not idempotent, a batch that expired while no request carried it drops its records and gives their share back at once, and its own 1024 bytes come back when the send's routing and retries for it have ended (a broker lookup or a metadata refresh still under way).
- **Sequence state.** An idempotent producer keeps a small entry for each partition it writes to, with the sequence the broker expects next. It checks these entries after as many new ones as it held at its last check (at least 10000), and every 300 s while it holds more than 10000. When a check finds partitions with nothing queued or in flight and no batch numbered for more than 300 s, the producer bumps its epoch locally and forgets them; every other partition restarts at sequence 0 under the new epoch, one with batches in flight once they settle. A check that finds nothing to forget changes nothing. So this state follows the partitions in recent use, not every partition ever written. A transactional producer resets it at every commit or abort under transaction version 2. Under version 1 it re-initializes its producer id at `transaction()` start under the same rule, retried like any owed epoch bump; if that still fails, the `transaction()` call rejects and the next one tries again.
- **A charge, not a limit on memory.** The bound counts what the producer holds for its sends, not the process's memory (RSS): encoded requests, socket buffers, decompressed fetches, your own copies and the heap's slack are outside it. A `Buffer` keeps its whole backing store alive, so the store is charged. A view of a store larger than 16 KiB and than 16 times the view is copied when `send()` is called, and only the copy is charged. All such views of one send are copied together, after every record of the send has been read, into one store of their total length. Only the send's records hold that store: keeping any copied `Buffer` - a record you keep from the send (in a custom partitioner, or from a delivery error), or the `Buffer` passed again in another send - keeps the whole store alive, and a later send that carries it is charged the whole store if the `Buffer` is kept as it is (one that meets the copy rule again is simply copied again). The store can be freed before the send's charge comes back when the records still held have no copied field. A send that cannot fit in `bufferMemory` is still refused, but when it has copied `Buffer`s the error can name a different record, or report a different size, than a copy per `Buffer` would. Copied views include small pooled `Buffer`s - those `Buffer.from()` or `Buffer.allocUnsafe()` cut from Node's shared pool - where the pool is 64 KiB (Node.js 24.18 and 26.3 and later): such a `Buffer` under 4 KiB is copied, so changing its bytes after the call does not change what is sent. With an 8 KiB pool (Node.js 22) it is not copied, and every send it is in is charged the pool's 8 KiB.

### <a name="request-size"></a> Request size

`maxRequestSize` (default 1048576 bytes, 1 MiB, the Java client's `max.request.size`) bounds every Produce request the producer writes, counted on the encoded frame: its length prefix, its header and fields, each batch's header and each batch's records after compression.

```javascript
const producer = kafka.producer({ maxRequestSize: 4194304 })
```

- **A record that can never fit** - its size, as the Java client sizes it (21 bytes plus its key, value and headers with their lengths), is above what one request carries once the request's framing and the worst case of the send's codec are counted - rejects its `send()` at once with `KafkaJSRecordTooLargeError` (`reason: 'maxRequestSize'`, `scope: 'record'`), before anything of the send is charged, queued or written. The error is not retriable and carries the `type` (`MESSAGE_TOO_LARGE`) and `code` (10) of the broker's own error.
- **A send larger than one request is split** at record boundaries, per partition: no record is ever cut. Its admission (see [Memory](#memory)) is whole, its delivery is per chunk, in order: a chunk waiting for a retry stays ahead of the later ones, and one that failed for good lets the next one go. The send settles once every chunk has; it resolves with one `RecordMetadata` per partition, whose `baseOffset` is that of the send's first record there, whatever order the answers came in, or rejects with the first error a chunk failed with - unless that error says `outcome: 'unsent'` while another chunk was written, when it rejects with a new error of the same class, `outcome: 'unknown'`, that error as `cause`. **A rejected split send may have written some of its records**: resending it whole can duplicate those. With `acks: 0` it resolves `[]`, as any send does. A send that fits one request is unchanged.
- **The plan and the limit.** Requests are planned on the records' sizes before compression, plus the worst case of each built-in codec (about 0.03 % for gzip, 0.4 % for zstd, 0.01 % for LZ4 and 3 % for Snappy), so a compressible send is split sooner than its compressed size would need. Every frame is compared with `maxRequestSize` just before it is written; one above it - only possible with a codec you registered yourself, whose worst case the client does not know - is not written, and its batches, none of which was ever sent, go out in smaller requests. A batch already sent once is never divided again: if its retry would exceed the limit it fails with `KafkaJSRecordTooLargeError` without another write, and that error does **not** show that the earlier attempt was unsent.
- **The broker's limits.** Raise `maxRequestSize` only as far as the brokers' `message.max.bytes` and `socket.request.max.bytes` allow. A record under `maxRequestSize` but over a topic's `max.message.bytes` is refused by the broker with `MESSAGE_TOO_LARGE` for its partition: the send rejects with that `KafkaJSProtocolError`, a broker answer, which has the same `type` and `code` as the client's `KafkaJSRecordTooLargeError`. A batch of small records from several sends that is over that limit as a whole is refused the same way, and every send in it rejects: the client does not split it. If a topic's `max.message.bytes` is below 1 MiB, set `maxRequestSize` to that limit or lower. With `acks: 0` such a record or batch is dropped without an error.

## <a name="high-throughput"></a> Running at high throughput

Two limits decide how fast one producer can write: [the batches in flight per partition](#partition-throughput), one by default, and [the fixed cost of each `send()` call](#send-cost). No maximum scale was tested for this release. Measure your own workload.

### <a name="partition-throughput"></a> Batches in flight per partition

An idempotent producer (the default) and a transactional producer keep one batch of each partition unacknowledged at a time by default; an idempotent producer that is not transactional can raise the limit with `maxInFlightPerPartition` (below). With the default limit of 1, while that batch waits for its answer, the partition's next batch keeps gathering records past its `linger`, up to `batchSize`, and goes out when the answer arrives (see [Accumulator](#accumulator)). So a busy partition carries one batch per round trip, and its throughput is what fits in one batch, divided by the round trip. With records of 200 bytes of key and value, a batch of the default `batchSize` (16384 bytes) holds 81 records; with a 5 ms round trip that partition can take at most 81 records every 5 ms, about 16 000 records per second, whatever the number of concurrent sends to it. The round trip includes the broker's own write and replication time for `acks: -1`.

With a higher `maxInFlightPerPartition`, full batches of a partition no longer wait for each other's answers, up to that limit. A batch that is not full still waits, and gathers records, while an earlier batch of its partition is unanswered. So the option helps when sends overlap and fill batches, not when the application waits for each `send()` before the next.

What raises it:

- **`batchSize`** (default 16384 bytes) is the main lever: the records per round trip grow with it. It counts keys and values before compression. Larger batches mean larger requests and more of `bufferMemory` held per partition, so raise `bufferMemory` with it. A single `send()` whose records for one partition exceed `batchSize` forms one batch of its own, up to what one request carries (`maxRequestSize`, see [Request size](#request-size)), so passing arrays also fills batches.
- **`linger`** (default 0) does not raise the limit of a partition that already has a batch in flight, because that partition's next batch, unless it is full and `maxInFlightPerPartition` leaves room for it, waits for the answer anyway. A value above 0 fills batches on partitions that are not busy, so the producer makes fewer, larger requests, at the price of up to `linger` ms more latency per send.
- **Compression** (per send, none by default, see [Compression](#compression)) does not put more records into a batch, because `batchSize` counts bytes before compression. It makes each request smaller, which helps when network bandwidth rather than the round trip is the limit, at the price of CPU on the producer and the consumers.
- **More partitions.** Batches of different partitions are sent at the same time, up to 5 requests per broker connection (`maxInFlightRequests`). More partitions add throughput. With the default `maxInFlightPerPartition` of 1, more concurrent sends to one partition do not, because they join the same queue of batches.
- **`maxInFlightPerPartition`** (default 1, at most 5) lets an idempotent producer that is not transactional have that many batches of one partition unacknowledged, still written once and in order. The partition's first batch, and its first after a new producer epoch, is acknowledged alone before others follow, and while a batch is sent again nothing new goes out behind it. The process uses more memory under load: in one test on Node.js 24, with 10 KiB records to one partition, a limit of 5 used about 70 to 80 MiB more resident memory than a limit of 1, and gave most of it back when idle. Measure it with your own workload before you raise the limit. Every such batch takes one of the connection's `maxInFlightRequests`, so a few busy partitions can fill them.
- **`idempotent: false`** removes the limit: batches of one partition may then be in flight together. It also removes the guarantee: a retried batch can then be written twice, or after a later batch of its partition.

When a partition receives more than it can send, its records wait in the producer and the buffer fills. What the producer holds stays bounded by a charge derived from `bufferMemory`, as [Memory](#memory) describes; it does not grow with the backlog. A send that does not fit waits up to `maxBlockMs` (default 60000 ms) and then rejects with the retriable `KafkaJSBufferExhaustedError`, `reason: 'timeout'`; a send that would take the sends already waiting past `bufferMemory` rejects at once with `KafkaJSBufferExhaustedError`, `reason: 'queue-full'`. Nothing of a refused send is queued, so the application can back off and send it again.

### <a name="send-cost"></a> The cost of one `send()` call

Each `send()` or `sendBatch()` call has a fixed cost (promises, a delivery deadline, the buffer charge of 1536 bytes, the partition and metadata steps) that is large compared with the cost of one more record in the same call. In a measurement without encoding, compression or a network, a send of one record cost about six times the CPU per record of a send of 100 records. For high rates, pass an array of messages per call, or use `sendBatch()` for several topics.

A caller that awaits each single `send()` before making the next takes one round trip per send at the default `linger` of 0. With a `linger` above 0 it would wait for `linger` every time, because a lone send's batch goes out only when its `linger` runs out: at 5 ms such a loop makes fewer than 200 sends per second, however fast the brokers are. To send faster, collect records and send them as one array, or make sends without awaiting each one and await them together.

## Producing messages

The method `send` is used to publish messages to the Kafka cluster.

```javascript
const producer = kafka.producer()

await producer.connect()
await producer.send({
    topic: 'topic-name',
    messages: [
        { key: 'key1', value: 'hello world' },
        { key: 'key2', value: 'hey hey!' }
    ],
})
```

Example with a defined partition:

```javascript
const producer = kafka.producer()

await producer.connect()
await producer.send({
    topic: 'topic-name',
    messages: [
        { key: 'key1', value: 'hello world', partition: 0 },
        { key: 'key2', value: 'hey hey!', partition: 1 }
    ],
})
```

The method `send` has the following signature:

```javascript
await producer.send({
    topic: <String>,
    messages: <Message[]>,
    acks: <Number>,
    timeout: <Number>,
    compression: <CompressionTypes>,
})
```

| property           | description                                                                                                                                                                                                                                                                                                                                | default                            |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------- |
| topic              | topic name                                                                                                                                                                                                                                                                                                                                 |                              |
| messages           | An array of objects. See [Message structure](#message-structure) for more details. Example: <br> `[{ key: 'my-key', value: 'my-value'}]`                                                                                                                                                                                                                                          |                              |
| acks               | Control the number of required acks. <br> __-1__ = all insync replicas must acknowledge _(default)_ <br> __0__ = no acknowledgments <br> __1__ = only waits for the leader to acknowledge                                                                                                                                                         | `-1` all insync replicas must acknowledge |
| timeout            | The time to await a response in ms                                                                                                                                                                                                                                                                                                         | `30000`                            |
| compression        | Compression codec                                                                                                                                                                                                                                                                                                                          | `CompressionTypes.None`            |

Each of `acks`, `timeout` and `compression` is read once when `send()` or `sendBatch()` is called and converted before anything is queued; a retry or a split send never reads or converts it again. An object is converted as the language converts it: `acks` and `timeout` once, `compression` twice (the number hint gives the batch header bits, the string hint gives the registry key), and the registry is looked up at that key and, only when the key is not the text of the header bits, once more at the text of the bits. A send that 2.2.4 completed with a valid wire value keeps that value, except for the alias described below (`acks: '1'` is 1, `timeout: '1000'` is 1000, `timeout: null` is 0). `acks` must be an exact zero or give -1 or 1 after truncation toward zero, so `0.5` is refused: it gives 0 only for the number 0 or text that is a zero literal (`'0'`, `' 0 '`, `'0x0'`), and such a send resolves once its request is written. An `acks` that converts to -1 (`'-1'`, `new Number(-1)`, `-1.5`) counts as -1 for idempotence: it neither switches off the default idempotence nor is refused on a producer created with `idempotent: true` (kafkajs 2.2.4 compared it with `!== -1` and refused it there). `timeout` must lie between -2147483648 and 2147483647; omitted, the broker default of 30000 ms is sent. `compression` is none when omitted or `0`, and also when the header bits of its number conversion are 0 and its key is `'0'` with no callable codec registered under `'0'`: the text `'0'`, or an object that gives 8 with the number hint and `'0'` with the string hint. Otherwise it must name a registered codec whose batch header bits are 1 to 4, and the codec registered under the key must be the same function as the codec of those bits (`CompressionCodecs[9] = CompressionCodecs[1]` makes `compression: 9` gzip; the key may also be a symbol an object converts to); an alias registered as a different function is refused, even one that writes the same format. A built-in LZ4 or ZSTD codec this platform cannot run is refused at the call with `KafkaJSNotImplemented`. Anything else rejects the send at the call with `KafkaJSInvalidConfigurationError`. A getter or conversion method of your own that throws rejects the send with that very error, before anything is queued. The selected factory is pinned at the call, and that send's batches are compressed, grouped and sized with it even if `CompressionCodecs` changes afterwards; its factory is called with `CompressionCodecs` as `this`, as a lookup in the registry calls it.

Records, send options and transaction offsets are captured when you call `send()`, `sendBatch()` or `transaction.sendOffsets()`. The producer reads each input field once and then checks eligibility. If reading an input throws, the call rejects before it reserves buffer memory, opens an offset ticket or writes a request. Only an admitted send can downgrade implicit idempotence. Option classification comes before topic, record and connection checks.

A custom partitioner receives a frozen shallow copy of the record and its headers. Use these inputs to return a partition number. Built-in partitioners use the captured record directly without a per-record copy. During capture, each `Buffer` gets a private library-owned view over its shared backing bytes so late property changes cannot affect the producer, and small views that would otherwise retain a large backing store, or whose store is resizable or growable, are copied into one store per send; leave Buffer bytes alone until the send settles.

Custom partitioners and compression codecs cannot call the producer or any of its transactions while they run. Calls such as `send()`, `sendBatch()`, `sendOffsets()`, `commit()`, `abort()`, `flush()` and `disconnect()` reject with a non-retriable error. Built-in codec objects are frozen. Register a replacement with `CompressionCodecs[type] = factory`. Patching other library objects and using Proxy traps to change the order of input reads are unsupported.

A delivery deadline releases the producer's resources for an unwritten attempt even if its custom compressor is still pending. External abort and forced disconnect also revoke unwritten attempts; `abort()` rejects such a send at once with the error it gives its queued batches and never waits for the compressor, also when the transaction is already abort-only. A custom codec that throws or rejects fails only the batch it was compressing: a native `Error` retains its exact identity when a nontransactional send selects that codec error as its rejection, while any non-Error value (including a Proxy) is normalized into a new `Error` with the original value as `cause` (an earlier sibling error can remain the send's rejection, and inside a transaction the send surfaces a producer-owned wrapper — `KafkaJSTransactionAbortableError` when abort-only, or a fatal typed error such as `KafkaJSApplicationRecoverableError` — whose `cause` carries the codec failure, while arming the transaction rejects the remaining queued batches of that transaction); outside a transaction, the other batches of its request are sent again in partition order, and the error is never read as a broker answer, whatever its `code`. A transaction's send that has not reached a request yet, still waiting for buffer memory or for its partitions, is delivered before `abort()` ends the transaction, as before. A compressor that resolves after revocation cannot write the request.


### Message structure

Messages have the following properties:

| Property  | Description                                                                                                                                                                                                             | Default      |
| ----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------|
| key       | Used for partitioning. See [Key](#message-key)                                                                                                                                                                          |              |
| value     | Your message content. The value can be a Buffer, a string or null. The value will always be encoded as bytes when sent to Kafka. When consumed, the consumer will need to interpret the value according to your schema. |              |
| partition | Which partition to send the message to. See [Key](#message-key) for details on how the partition is decided if this property is omitted.                                                                                |              |
| timestamp | The timestamp of when the message was created. See [Timestamp](#message-timestamp) for details.                                                                                                                         | `Date.now()` |
| headers   | Metadata to associate with your message. See [Headers](#message-headers).                                                                                                                                               |              |

#### <a name="message-key"></a>Key

The message `key` is used to decide which partition the message will be sent to. This is important to ensure that messages relating to the same aggregate are processed in order. For example, if you use an `orderId` as the key, you can ensure that all messages regarding that order will be processed in order.

By default, the producer is configured to distribute the messages with the following logic:

- If a partition is specified in the message, use it
- If no partition is specified but a key is present choose a partition based on a hash (murmur2) of the key
- If no partition or key is present, use one partition of the topic until about `batchSize` bytes have gone to it, then pick one at random again (see [Default Partitioners](#default-partitioners))

#### <a name="message-timestamp"></a>Timestamp

Each message has a timestamp in the form of a UTC timestamp with millisecond precision as a string. If no timestamp was provided, the producer uses the time at which it writes the record's batch into a request. That can be later than the `send()` call by `linger` and any time spent waiting or retrying: pass a `timestamp` when the time of the call matters. When the message is consumed, the broker may override this timestamp depending on the topic configuration:

* If the topic is configured to use CreateTime, the timestamp from the producer's message will be used.
* If the topic is configured to use LogAppendTime, the timestamp will be overwritten by the broker with the broker local time when it appends the message to its log.

#### <a name="message-headers"></a>Headers

Kafka v0.11 introduces record headers, which allows your messages to carry extra metadata. To send headers with your message, include the key `headers` with the values. Example:

```javascript
await producer.send({
    topic: 'topic-name',
    messages: [{
        key: 'key1',
        value: 'hello world',
        headers: {
            'correlation-id': '2bfb68bb-893a-423b-a7fa-7b568cad5b67',
            'system-id': 'my-system',
        }
    }]
})
```

A header value is a string, a `Buffer`, or an array of strings and `Buffer`s.

## Producing to multiple topics

To produce to multiple topics at the same time, use `sendBatch`. This can be useful, for example, when migrating between two topics.

```javascript
const topicMessages = [
  {
    topic: 'topic-a',
    messages: [{ key: 'key', value: 'hello topic-a' }],
  },
  {
    topic: 'topic-b',
    messages: [{ key: 'key', value: 'hello topic-b' }],
  },
  {
    topic: 'topic-c',
    messages: [
      {
        key: 'key',
        value: 'hello topic-c',
        headers: {
          'correlation-id': '2bfb68bb-893a-423b-a7fa-7b568cad5b67',
        },
      }
    ],
  }
]
await producer.sendBatch({ topicMessages })
```

`sendBatch` has the same signature as `send`, except `topic` and `messages` are replaced with `topicMessages`:

```javascript
await producer.sendBatch({
    topicMessages: <TopicMessages[]>,
    acks: <Number>,
    timeout: <Number>,
    compression: <CompressionTypes>,
})
```

| property      | description                                                                                                |
| ------------- | ---------------------------------------------------------------------------------------------------------- |
| topicMessages | An array of objects with `topic` and `messages`.<br>`messages` is an array of the same type as for `send`. |

## <a name="custom-partitioner"></a> Custom partitioner

It's possible to assign a custom partitioner to the producer. A partitioner is a function which returns another function responsible for the partition selection, something like this:

```javascript
const MyPartitioner = () => {
    return ({ topic, partitionMetadata, message }) => {
        // select a partition based on some logic
        // return the partition number
        return 0
    }
}
```

`partitionMetadata` is an array of partitions with the following structure:

`{ partitionId: <NodeId>, leader: <NodeId> }`

Example:

```javascript
[
    { partitionId: 1, leader: 1 },
    { partitionId: 2, leader: 2 },
    { partitionId: 0, leader: 0 }
]
```

The partition a partitioner returns must be an integer from 0 to 2147483647, as a number or as its canonical decimal string (`'12'`, not `'012'`). Anything else (a `Symbol`, `NaN`, a fraction, a negative number, a larger number, `undefined`, an object) rejects the whole `send()` with `KafkaJSInvalidConfigurationError` before any of its records is queued; inside a transaction the transaction stays usable. A partitioner that throws fails the same way: only that `send()` rejects, nothing of it is written, inside a transaction the transaction stays usable whatever was thrown, and the producer sends again. What the `send()` rejects with depends on what was thrown:

- A truthy thrown value whose `retriable` property is absent or falsy (an `Error`, a `KafkaJSNonRetriableError` or a subclass, a string, an object): that value itself, at once.
- A value whose `retriable` property is truthy (any other `KafkaJSError`, such as a `KafkaJSConnectionError`): the producer's retry rules apply to it, and the partitioner is called again after the retry backoff, with no metadata refresh. A `TypeError`, `RangeError`, `ReferenceError` or `SyntaxError` is never retried: it rejects at once, wrapped in a `KafkaJSNonRetriableError`. When the retries run out, `KafkaJSNumberOfRetriesExceeded`, whose `cause` is the thrown error (or that error's own `cause`, when it has one). When the next retry would start after the delivery deadline, `KafkaJSDeliveryTimeout` whose `cause` is the thrown error. When the deadline passes while the send waits for that retry, `KafkaJSDeliveryTimeout` with `outcome: 'unsent'` and no `cause`.
- A falsy value (`null`, `undefined`, `0`, `''`, `false`): an `Error` whose message is `'Aborted'`, not the value itself.

A later failure of a retry that does not come from the partitioner is handled as it is for any send, not as a partitioner failure. Inside a transaction, metadata that cannot be loaded before the retries run out, or a delivery deadline that passes while the retry waits for metadata, makes the transaction abort-only. A valid partition above the number of partitions the producer knows waits for a metadata refresh, as before. Only the returned value is checked: a partitioner may ignore a record's own `partition`.

To use your custom partitioner, use the option `createPartitioner` when creating the producer.

```javascript
kafka.producer({ createPartitioner: MyPartitioner })
```

### Default Partitioners

KafkaJS ships with 3 partitioners: `DefaultPartitioner`, `UniformStickyPartitioner` and `LegacyPartitioner`.

| Partitioner | Keyed records | Records without a key | Choose it when |
|---|---|---|---|
| `UniformStickyPartitioner()` (the default) | the same as `DefaultPartitioner` | one partition per topic until `stickyBytes` have gone to it, then a new one picked at random, weighted by queue depth by default (it may be the same partition again) | most records have no key and you want fewer, larger batches per partition (see below) |
| `DefaultPartitioner` | `murmur2(key)`, as the Java client | round-robin over the partitions that have a leader | you need Java-compatible keyed placement and an even spread of every keyless record |
| `LegacyPartitioner` | the hash KafkaJS used before v2.0.0 | round-robin | you need the partitioning of KafkaJS before v2.0.0 |

When `createPartitioner` is omitted the producer uses the uniform sticky partitioner, sticking for its `batchSize` bytes and weighing queues (KIP-794, the Java client's built-in behaviour). Keyed records and records with an explicit `partition` go exactly where `DefaultPartitioner` sends them; only records without a key are placed differently. To keep the placement of earlier versions, record by record, pass `createPartitioner: Partitioners.DefaultPartitioner` (or its alias `JavaCompatiblePartitioner`). `LegacyPartitioner` is not the way back: it hashes keys differently.

The `DefaultPartitioner` should be compatible with the default partitioner that ships with the Java Kafka client. This can be important to meet the [co-partitioning requirement](https://docs.confluent.io/current/ksql/docs/developer-guide/partition-data.html#co-partitioning-requirements) when joining multiple topics.

Each built-in partitioner keeps state only for the topics it has placed a record without a key for: the round-robin counter of `DefaultPartitioner` and `LegacyPartitioner`, the sticky partition of `UniformStickyPartitioner` (with `ignoreKeys: true`, keyed records count as records without a key). A topic's state is dropped once it has had no record without a key for more than 300000 ms. The check runs when another topic's state is made while 64 or more are held, either because the number held has doubled since the last check or because more than 300000 ms have passed since it; with fewer than 64 held, nothing is dropped. A topic whose state was dropped starts again as a new topic does: `DefaultPartitioner` and `LegacyPartitioner` restart its round robin at a new random partition, so a topic that gets a record without a key less often than every 300000 ms is spread at random rather than in strict rotation.

> 🚨 **Important**  🚨
> 
> **The `LegacyPartitioner` was the default until v2.0.0. If you are upgrading from a version
older and want to retain the previous partitioning behavior, use the `LegacyPartitioner`
by importing it and providing it to the Producer constructor:**
> 
> ```javascript
> const { Partitioners } = require('@countly/kafkajs')
> kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner })
> ```

#### Uniform sticky partitioner

`UniformStickyPartitioner` is the uniform sticky partitioner of KIP-794, and the producer's
default, with `stickyBytes` the producer's `batchSize` and `adaptive: true`. To choose its options, unlike the other two
you call it: pass `Partitioners.UniformStickyPartitioner()` for its own defaults, or call it with
options:

```javascript
const { Partitioners } = require('@countly/kafkajs')
kafka.producer({ createPartitioner: Partitioners.UniformStickyPartitioner({ stickyBytes: 16384 }) })
```

| Option | Description | Default |
|---|---|---|
| stickyBytes | Bytes assigned to one partition before the next record without a key picks another; each record counts its wire size - 21 bytes plus its key, value and headers with their lengths, a string in its UTF-8 bytes, as a `Buffer` of the same text - so records with no bytes move on too | `16384` |
| ignoreKeys | Partition keyed records by the sticky rule too, instead of by key | `false` |
| adaptive | Pick the next partition weighted by the batches waiting for each one (KIP-794's adaptive partitioning), so partitions of a slow broker get fewer records. A boolean | `false` (`true` for the producer's default) |

A record without a key goes to its topic's sticky partition until `stickyBytes` have been assigned
to it; the record that reaches the threshold still goes there, and the next one
goes to a partition picked at random among those with a leader (among all of them when none has a
leader — the pick can land on the same partition again): uniformly with `adaptive: false`, weighted
by queue depth with `adaptive: true`, the producer's default (see below). The stickiness carries across
`send()` calls: the keyless records of one `send()` with many messages fill a few batches instead
of one record per partition, and records from separate `send()` calls share a batch in the
[accumulator](#accumulator). A
record with an explicit `partition` goes there. Keyed records keep
`DefaultPartitioner`'s mapping, so topics co-partitioned with Java producers stay co-partitioned —
unless you pass `ignoreKeys: true`.

A sticky partition that lost its leader is left at the next record without a key while another
partition has one, and a topic's state is dropped once it has had no record without a key for
more than 300000 ms, as described under [Default Partitioners](#default-partitioners).

With `adaptive: true` each pick weighs the partitions that have a leader by the batches waiting for
them: a partition is picked with probability proportional to the deepest queue plus one, less its
own, as the Java client's `partitioner.adaptive.partitioning.enable` does; equal queues pick
uniformly. The producer's default partitioner weighs; for the previous non-adaptive sticky
behavior, pass
`createPartitioner: Partitioners.UniformStickyPartitioner({ stickyBytes: 16384, adaptive: false })`
with your `batchSize` as `stickyBytes` (16384 is the default `batchSize`). Keyed records and records with an explicit `partition`
are placed the same either way. `partitioner.availability.timeout.ms` is not implemented.

In one measured workload (Kafka 4.4.0, Node 24), a healthy cluster showed no measurable difference
between the two. With one broker answering 300 ms slow and 120 000 keyless records offered,
the producer without weighting delivered 67 % and `send()` rejected 33 % once the 32 MiB buffer
filled; with weighting every record was delivered, with a p99 latency of 5.2 s instead of 45.6 s.
Under a slow broker the weighting deliberately spreads keyless records unevenly: in that workload
the busiest partition received about 9.7 times as many records as the least busy. These numbers
describe that workload, not a guarantee: weighting reduces pressure on the buffer, and a full
buffer still refuses sends.

### <a name="rack-aware-partitioning"></a> Rack-aware partitioning

`rackId` is a string (default `''`); `rackAware` is a boolean (default `false`). Set a nonempty `rackId` and `rackAware: true` to prefer available partitions whose leader is in that rack for unkeyed built-in partitioning. If none match, selection falls back to the ordinary candidates. Explicit partitions and keyed hashing retain their existing mapping. Custom partitioners receive the same three input keys and unfiltered metadata and retain full selection authority; rack preference does not apply to them. `rackAware: true` with an empty `rackId` is invalid.

```javascript
const producer = kafka.producer({ rackId: 'rack-a', rackAware: true })
```

- **Opt-in.** Without `rackAware: true` the producer behaves exactly as without these options; a `rackId` alone changes nothing. A `rackId` that is not a string, a `rackAware` that is not a boolean, and `rackAware: true` with an empty `rackId` make `kafka.producer()` throw `KafkaJSInvalidConfigurationError` before anything connects.
- **Which partitioners.** `UniformStickyPartitioner` (the default, also with `adaptive` or `ignoreKeys`), `DefaultPartitioner` with its alias `JavaCompatiblePartitioner`, and `LegacyPartitioner`. A record without a key goes among the partitions that have a leader in the producer's rack; a sticky partition outside that set is left at the next record, and an adaptive pick weighs only that set.
- **Fallback.** When no partition with a leader is in the rack, or the racks of the leaders are not known, the choice is the same as without the option: among every partition with a leader, or among all partitions when none has one. A rack is the one a broker reports in its metadata (`broker.rack`); a broker that reports none matches no `rackId`.
- **Unchanged.** A record with a `partition` goes there, and a keyed record goes where the partitioner you chose already sends it (`DefaultPartitioner`'s hash is the Java client's; `LegacyPartitioner` keeps its own): neither reads a rack. With `UniformStickyPartitioner({ ignoreKeys: true })` a keyed record is a record without a key.

## <a name="retry"></a> Retry

The option `retry` can be used to customize the configuration for the producer.

Take a look at [Retry](Configuration.md#default-retry) for more information.

The retries of a send run until its [delivery deadline](#delivery-timeout) unless you set `retry.retries`. This includes a send to a partition that has no leader, for example because its only replica is on a broker that is down. Sends to other partitions and topics do not wait for it. Partitions without a leader share a metadata request. The producer asks immediately, then doubles the wait from 100 ms up to a second while connected. A send with a short `deliveryTimeout` can time out before the next request finds its leader. In detail: the producer retries a retriable answer, backing off from 100 ms up to 1000 ms with the retrier's jitter, for as long as the deadline lasts, and then rejects with `KafkaJSDeliveryTimeout` whose `cause` is the last error. An explicit `retry.retries`, `retry.maxTotalTime`, `retry.initialRetryTime` or `retry.maxRetryTime` is honoured, each key on its own, and `retry.retries` ends a send with `KafkaJSNumberOfRetriesExceeded` as before. With an explicit `retry.retries`, the default waits start at 300 ms and grow to 5000 ms, giving Kafka more time to elect a new leader. The cap applies to the wait between attempts, not the time a request takes. When a send has to load the metadata of its topic, one attempt includes the client's own retries around that load, so with `retry.retries` set and no broker reachable a send takes longer to fail than its waits alone. The requests of a transaction (InitProducerId at connect and at a transaction's start, `commit`, `abort`, `sendOffsets`) and the producer id and partition registrations use the `retry` options you gave; a key you did not set keeps the general default (5 retries, 300 ms up to 30 seconds), not the send defaults above.

## Broker client telemetry

Producer config inherits Kafka's `enableMetricsPush: false` and `telemetryMaxBytes: 1048576`; explicit client values override them. The returned producer has `clientInstanceId({ timeout: 60000 })`, `registerMetricForSubscription(metric)` and `unregisterMetricFromSubscription(identity)`. Transaction handles have no telemetry API. Connect before requesting an uncached ID; timeout0 is cached-only. Enabled reconnect retains the UUID and numeric registrations.

```js
const producer = kafka.producer({ enableMetricsPush: true, telemetryMaxBytes: 4096 })
await producer.connect()
const id = await producer.clientInstanceId({ timeout: 60000 })
producer.registerMetricForSubscription({ name: 'com.example.produced.total', type: 'sum', value: 1n })
producer.unregisterMetricFromSubscription({ name: 'com.example.produced.total' })
await producer.disconnect({ timeout: 0 })
```

The inherited close overloads and signal callback remain unchanged. A final telemetry push joins core draining concurrently, for at most min(1000 ms, original remaining budget); `disconnect({ timeout: 0 })` sends none. It cannot change send/transaction outcomes or producer fatal state. Telemetry discloses an applicable transactional_id to the configured receiver. Disable it with explicit false. See [Client Telemetry](ClientTelemetry.md) for the readonly observational error reasons, complete disclosure, bounds/losses and corrective-reopen conditions.

## <a name="compression"></a> Compression

GZIP, Snappy, LZ4 and ZSTD are built in — no configuration is needed to consume their compressed messages. LZ4 needs the optional `lz4-napi` dependency, and ZSTD needs support in `node:zlib`. A codec you register under `CompressionCodecs` always takes priority over a built-in one.

Set optional producer levels with `kafka.producer({ compressionLevels: { gzip: 9, zstd: 7 } })`. Gzip accepts -1 (the zlib default) or 1–9; zstd accepts -131072–22. Values must be integers. Omitting a key retains the codec default. An `lz4` level is rejected because `lz4-napi` exposes no compression level; Snappy has no level. Direct broker callers may set `broker.produce({ ...request, compressionLevel: 9 })` for the selected codec.

A kafkajs 2.2.4 consumer can read only uncompressed and GZIP records, unless you registered a codec in it. At the first Snappy, LZ4 or ZSTD record it stops with `KafkaJSNotImplemented` and does not restart. Before you set one of these codecs on a producer, upgrade every consumer of the topic, or register the codec in the 2.2.4 consumers and test it. The producer does not compress unless you set `compression`.

### <a name="compression-gzip"></a> GZIP

```javascript
const { CompressionTypes } = require('@countly/kafkajs')

async () => {
  await producer.send({
    topic: 'topic-name',
    compression: CompressionTypes.GZIP,
    messages: [
        { key: 'key1', value: 'hello world' },
        { key: 'key2', value: 'hey hey!' }
    ],
  })
}
```

The consumers know how to decompress GZIP, so no further work is necessary.

### <a name="compression-snappy"></a> Snappy

Snappy is built in for both producing and consuming. It writes Kafka's xerial framing with independent 32 KiB blocks and reads both xerial streams and raw blocks. No native Snappy dependency is required.

Remove the `kafkajs-snappy` registration to use the built-in codec, or keep it: yours wins. The built-in codec runs on the main thread, yielding to the event loop after 256 KiB of work or 4,096 blocks and tokens. Reference throughput is about 100 MiB/s to decode and 40 MiB/s to encode; measure your payload and host.

### <a name="compression-lz4"></a> LZ4

LZ4 (the Kafka frame format, KIP-57) is built in, backed by the optional native dependency `lz4-napi`:

```sh
npm install lz4-napi
```

```javascript
const { CompressionTypes } = require('@countly/kafkajs')

async () => {
  await producer.send({
    topic: 'topic-name',
    compression: CompressionTypes.LZ4,
    messages: [{ key: 'key1', value: 'hello world' }],
  })
}
```

Without `lz4-napi` installed, requesting `CompressionTypes.LZ4` throws `KafkaJSNotImplemented` naming the missing package. To use a different LZ4 implementation instead, register your own codec under `CompressionCodecs[CompressionTypes.LZ4]` (see [Other](#compression-other)) — it always wins over the built-in one.

### <a name="compression-zstd"></a> ZSTD

Zstandard (KIP-110) is built in via `node:zlib`'s `zstdCompress`/`zstdDecompress`, available on Node ≥ 22.15 / ≥ 23.8:

```javascript
const { CompressionTypes } = require('@countly/kafkajs')

async () => {
  await producer.send({
    topic: 'topic-name',
    compression: CompressionTypes.ZSTD,
    messages: [{ key: 'key1', value: 'hello world' }],
  })
}
```

No dependency and no setup needed on a Node version that has zstd in `zlib`. On an older Node, requesting `CompressionTypes.ZSTD` throws `KafkaJSNotImplemented` naming the required Node version. ZSTD on the wire needs a broker that accepts Produce ≥ v7 / Fetch ≥ v10; an older negotiated version surfaces `UNSUPPORTED_COMPRESSION_TYPE` instead.

### <a name="compression-other"></a> Other

Any other codec can be easily implemented using existing libraries.

A codec is an object with two `async` functions: `compress` and `decompress`. Import the libraries and define the codec object:

```javascript
const MyCustomSnappyCodec = {
    async compress(encoder) {
        return someCompressFunction(encoder.buffer)
    },

    async decompress(buffer) {
        return someDecompressFunction(buffer)
    }
}
```

`decompress` also receives the decompression bound of the consumer that reads the batch, as `decompress(buffer, { maxOutputLength })`: the most bytes one record batch may decompress to. It is at most the consumer's `maxDecompressedBatchBytes` (1 GiB by default) and can be lower: one Fetch answer shares that value as a single budget, so a batch late in an answer gets only what the earlier batches left. Return at most that many bytes, or throw. A longer result is rejected afterwards. A thrown error under a lowered bound, a `RangeError` included, does not halt anything: the batch is put off to a later fetch and decoded there under the full bound. Under the full bound a thrown error ends the batch as a corrupt one (`KafkaJSCorruptRecordError`, reason `decompressed-size` or `decompression`) instead of reaching the retrier as an unrecoverable error. The bound is a request, not a guarantee: a codec that ignores the argument, as codecs written before it existed do, has already allocated its whole output when the result is checked, so it keeps working but is not protected.

Now that we have the codec object, we can wrap it in a function and add it to the implementation:

```javascript
const { CompressionTypes, CompressionCodecs } = require('@countly/kafkajs')
CompressionCodecs[CompressionTypes.Snappy] = () => MyCustomSnappyCodec
```

Register the codec before the sends that use it: each send looks the codec up once, when it is called, and keeps it for its retries, so replacing it later changes later sends only. `send()` never calls the factory itself; it is called when a batch is compressed.

The new codec can now be used with the `send` method, example:

```javascript
await producer.send({
    topic: 'topic-name',
    compression: CompressionTypes.Snappy,
    messages: [
        { key: 'key1', value: 'hello world' },
        { key: 'key2', value: 'hey hey!' }
    ],
})
```
