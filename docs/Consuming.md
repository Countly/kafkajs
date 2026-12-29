---
id: consuming
title: Consuming Messages
---

Consumer groups allow a group of machines or processes to coordinate access to a list of topics, distributing the load among the consumers. When a consumer fails the load is automatically distributed to other members of the group. Consumer groups __must have__ unique group ids within the cluster, from a kafka broker perspective.

Creating the consumer:

```javascript
const consumer = kafka.consumer({ groupId: 'my-group' })
```

Subscribing to some topics:

```javascript
await consumer.connect()

await consumer.subscribe({ topics: ['topic-A'] })

// You can subscribe to multiple topics at once
await consumer.subscribe({ topics: ['topic-B', 'topic-C'] })

// It's possible to start from the beginning of the topic
await consumer.subscribe({ topics: ['topic-D'], fromBeginning: true })
```

Alternatively, you can subscribe to any topic that matches a regular expression:

```javascript
await consumer.connect()
await consumer.subscribe({ topics: [/topic-(eu|us)-.*/i] })
```

Client-side `RegExp` subscriptions are re-evaluated at metadata refresh opportunities. Topics created later can join and deleted matches leave after the corresponding subscription revision applies. Matching uses cloned expressions without `g` and `y`; other flags and partial matching are preserved, and the caller's expression is unchanged. Topics flagged internal by the broker are excluded from patterns; an explicit literal name can still subscribe to one. The last matching subscription call supplies the topic's reset policy.

The regular expression is matched against the metadata of every topic, which a partition without a leader does not fail: `subscribe()` resolves while a topic the expression does not match has a partition without a leader. The topics it does match are then asked for by name, and a partition of theirs without a leader is retried within the `retry` budget, after which `subscribe()` rejects.

KafkaJS offers you two ways to process your data: `eachMessage` and `eachBatch`

## <a name="each-message"></a> eachMessage

The `eachMessage` handler provides a convenient and easy to use API, feeding your function one message at a time. It is implemented on top of `eachBatch`, and it will automatically commit your offsets and heartbeat at the configured interval for you. If you are just looking to get started with Kafka consumers this a good place to start.

```javascript
await consumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
        console.log({
            key: message.key?.toString(),
            value: message.value?.toString(),
            headers: message.headers,
        })
    },
})
```

Yielding asynchronous work is kept alive by the background heartbeat while it waits, up to `maxPollInterval`. Increasing `sessionTimeout` or manually calling `heartbeat()` does not extend that processing deadline. An event-loop-blocking handler prevents background heartbeats and the poll guard from running, and can lose membership after `sessionTimeout`. The poll guard is global across all partitions: another partition making progress can refresh it, so it is not a separate deadline for each concurrently running handler.
The `pause` function is a convenience for `consumer.pause({ topic, partitions: [partition] })`. It will pause the current topic-partition and returns a function that allows you to resume consuming later.

### <a name="retaining-messages"></a> Retaining messages

A message's `key`, `value` and header values are `Buffer` views into the memory of the Fetch response, or of the decompressed batch, they were decoded from, for record batches and legacy message sets alike. A message kept after its handler returns keeps that whole response or batch in memory. To keep only the message, copy what you keep:

```javascript
const copy = (bytes) => (bytes === null ? null : Buffer.from(bytes))

const kept = {
    key: copy(message.key),
    value: copy(message.value),
    headers:
        message.headers &&
        Object.fromEntries(
            Object.entries(message.headers).map(([name, header]) => [
                name,
                Array.isArray(header) ? header.map(copy) : copy(header),
            ])
        ),
}
```

An empty `Buffer` copies to an empty `Buffer`, a header sent more than once is an array of values, and a message from a legacy message set has no `headers`.

## <a name="each-batch"></a> eachBatch

Some use cases require dealing with batches directly. This handler will feed your function batches and provide some utility functions to give your code more flexibility: `resolveOffset`, `heartbeat`, `commitOffsetsIfNecessary`, `uncommittedOffsets`, `isRunning`, `isStale`, and `pause`. All resolved offsets will be automatically committed after the function is executed.

> Note: Be aware that using `eachBatch` directly is considered a more advanced use case as compared to using `eachMessage`, since you will have to understand how session timeouts and heartbeats are connected.

```javascript
await consumer.run({
    eachBatchAutoResolve: true,
    eachBatch: async ({
        batch,
        resolveOffset,
        heartbeat,
        commitOffsetsIfNecessary,
        uncommittedOffsets,
        isRunning,
        isStale,
        pause,
    }) => {
        for (let message of batch.messages) {
            console.log({
                topic: batch.topic,
                partition: batch.partition,
                highWatermark: batch.highWatermark,
                message: {
                    offset: message.offset,
                    key: message.key?.toString(),
                    value: message.value?.toString(),
                    headers: message.headers,
                }
            })

            resolveOffset(message.offset)
            await heartbeat()
        }
    },
})
```

* `eachBatchAutoResolve` (default `true`) resolves the last offset locally when `eachBatch` returns successfully. KafkaJS commits resolved offsets automatically only when `autoCommit` is enabled and the configured interval or threshold allows it.
* `batch.highWatermark` is the last committed offset within the topic partition. It can be useful for calculating lag.
* `resolveOffset()` is used to mark a message in the batch as processed. On a handler error, the consumer attempts to commit resolved progress only while membership and the batch remain usable; a failed progress commit does not replace the handler's own error.
* `heartbeat(): Promise<void>` can be used to send heartbeat to the broker according to the set `heartbeatInterval` value in consumer [configuration](#options), which means if you invoke `heartbeat()` sooner than `heartbeatInterval` it will be ignored.
* commitOffsetsIfNecessary(offsets?): Promise<void> checks automatic commit eligibility at that call. Without explicit offsets, configured interval or threshold conditions apply. Batch completion also performs the applicable automatic check when autoCommit is enabled. See [autoCommit](#auto-commit) for the opportunity and idle-time behavior; explicit offsets retain the existing commit rules.
* `uncommittedOffsets()` returns all offsets by topic-partition which have not yet been committed.
* `isRunning()` returns true if consumer is in running state, else it returns false.
* `isStale()` returns whether the messages in the batch have been rendered stale through some other operation and should be discarded. For example, when calling [`consumer.seek`](#seek) the messages in the batch should be discarded, as they are not at the offset we seeked to. It is true while a seek of this partition is queued, and it stays true for a batch fetched before a seek of its partition for the rest of that batch's life; losing the partition or a topic recreation without a seek does not make it true. It never stops work already handed off: the consumer fences that work itself. From the moment `seek` is called, a batch fetched before it can no longer resolve an offset (`resolveOffset`, `eachBatchAutoResolve`, or the automatic resolution after each `eachMessage` call) or commit one (`commitOffsetsIfNecessary` with or without offsets, and `consumer.commitOffsets` called from its handler or from work that handler started, also after the handler returned). The forms that take offsets reject with `KafkaJSCommitFailedError` (reason `stale-assignment`, which here does not mean the group rebalanced); the others commit nothing. Whether a batch is handed to a handler is decided just before the handler is called, after the `consumer.start_batch_process` listeners ran, so a seek made by such a listener keeps that batch from the handler (the batch still gets its `consumer.end_batch_process` event). A handler already running is not stopped by a seek: it can still perform its own side effects, but its progress can no longer resolve or commit. While a seek of the partition is queued or its commit is in flight, the partition is not fetched or validated, its committed offset is not looked up, and no automatic or final commit sends it; the progress resolved before the seek is kept until the seek takes effect. Only one seek commit of a partition is in flight at a time per group and Kafka instance: a newer seek waits until the older seek's commit request was answered, timed out or closed with its connection. A seek is attempted once, as in kafkajs 2.2.4. When its commit fails (refused before it is written, rejected by the broker, or written with no answer), nothing moves: the partition keeps its position, its cached committed offset, a pending boundary seek and a halt, nothing is looked up because of the failure, and one warning is logged. The error rejects a `position()` call that was applying the seek; on the fetch loop it is handled like any fetch error. If the broker stored a seek whose answer was lost, this consumer keeps its previous position and a later assignment can start from the stored offset. A seek whose commit the broker accepted is applied, even when the call or fetch round applying it is refused afterwards: the sought offset becomes the partition's position and its cached committed offset at once, and nothing is read back from the broker (when a deliberate commit of the partition that began after the seek was recorded first, that commit's offset is the position instead). A seek still queued when the consumer stops keeps its partition out of the final commit. Losing the partition, an eager rebalance that rebuilds the offsets, or the end of the run also ends the authority of a batch fetched before it. A commit already written before the seek can still apply on the broker and is never sent again. An out-of-range answer or a log-truncation answer to a request made before the seek does not move, reset or halt the partition. Commits made outside any handler are deliberate and not fenced: a `consumer.commitOffsets` of the same partition running alongside a seek can leave the broker's committed offset different from the position until the next commit, so do not overlap them when that matters. A seek fences a transaction's offsets from such a batch the same way (see [Seeking while a transaction is open](Transactions.md#seeking)).
* `pause()` can be used to pause the consumer for the current topic-partition. All offsets resolved up to that point will be committed (subject to `eachBatchAutoResolve` and [autoCommit](#auto-commit)). Throw an error to pause in the middle of the batch without resolving the current offset. Alternatively, disable `eachBatchAutoResolve`. The returned function can be used to resume processing of the topic-partition. See [Pause & Resume](#pause-resume) for more information about this feature.

### Example

```javascript
consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
        for (let message of batch.messages) {
            if (!isRunning() || isStale()) break
            await processMessage(message)
            resolveOffset(message.offset)
            await heartbeat()
        }
    }
})
```

In the example above, if the consumer is shutting down in the middle of the batch, the remaining messages won't be resolved and therefore not committed. This way, you can quickly shut down the consumer without losing/skipping any messages. If the batch goes stale for some other reason (like calling `consumer.seek`), `isStale()` turns true and stays true for that batch, which can then neither resolve nor commit an offset.

## <a name="concurrent-processing"></a> Partition-aware concurrency

By default, [`eachMessage`](Consuming.md#each-message) is invoked sequentially for each message in each partition. In order to concurrently process several messages per once, you can increase the `partitionsConsumedConcurrently` option:

```javascript
consumer.run({
    partitionsConsumedConcurrently: 3, // Default: 1
    eachMessage: async ({ topic, partition, message }) => {
        // This will be called up to 3 times concurrently
    },
})
```

Messages in the same partition are still guaranteed to be processed in order, but messages from multiple partitions can be processed at the same time. If `eachMessage` consists of asynchronous work, such as network requests or other I/O, this can improve performance. If `eachMessage` is entirely synchronous, this will make no difference.

The same thing applies if you are using [`eachBatch`](Consuming.md#each-batch). Given `partitionsConsumedConcurrently > 1`, you will be able to process multiple batches concurrently.

A guideline for setting `partitionsConsumedConcurrently` would be that it should not be larger than the number of partitions consumed. Depending on whether or not your workload is CPU bound, it may also not benefit you to set it to a higher number than the number of logical CPU cores. A recommendation is to start with a low number and measure if increasing leads to higher throughput.

## <a name="auto-commit"></a> autoCommit

Resolved offsets are committed at processing/check opportunities. With neither autoCommitInterval nor autoCommitThreshold set, successful data batches retain per-batch automatic commits. With either knob set, a batch-end check commits when the interval has elapsed or the threshold has been reached; either condition is sufficient when both are set. There is no background commit timer. A below-interval batch followed by idle time does not commit solely because the interval later elapses; a later processing/check opportunity can commit it.

autoCommitInterval is the elapsed interval in milliseconds checked at an opportunity. autoCommitThreshold is the resolved-offset threshold checked at an opportunity. Both default to null. autoCommit:false disables automatic commits, including the final automatic attempt; explicit commits remain available. One write is not covered, as in kafkajs 2.2.4: when the position of a partition is out of range, for example after a seek past the end of the log or to records that retention deleted, and its reset policy is `earliest` or `latest`, a consumer with a `groupId` replaces the group's committed offset for that partition with a reset marker (`-2` for earliest, `-1` for latest), even if the committed offset was still valid. Unless you commit again, the next restart or rebalance starts the partition from that policy: with `latest` it skips every record from the old committed offset to the end of the log. Use `offsetReset: 'none'` to halt the partition and keep the committed offset. Fewer actual broker commits can increase redelivery after a crash. Graceful stop, disconnect and unsubscribe of a group member attempt eligible final progress even when the interval or threshold is not due, subject to ownership, halt bounds and any close deadline.

```javascript
consumer.run({
  autoCommitInterval: 5000,
  // ...
})
```

```javascript
consumer.run({
  autoCommitThreshold: 100,
  // ...
})
```

`autoCommit`: Advanced option to disable auto committing altogether. Instead, you can [manually commit offsets](#manual-commits). Default: `true`

## <a name="membership-errors"></a> Membership errors during rebalance

When the group coordinator rejects a heartbeat or a fetch, the consumer tells apart two kinds of error and reacts differently:

| Error | Code | Meaning | Consumer action |
|---|--:|---|---|
| `ILLEGAL_GENERATION` | 22 | member is **LOST** | discard uncommitted offsets, never autocommit, rejoin (the member id is kept — the generation is stale, not the member id) |
| `UNKNOWN_MEMBER_ID` | 25 | member is **LOST** | same, plus reset the member id |
| `FENCED_INSTANCE_ID` | 82 | member is **LOST** (fenced by a duplicate static member) | same, and do not rejoin |
| `REBALANCE_IN_PROGRESS` | 27 | partitions are being **REVOKED** | a final commit is allowed before rejoining |
| `NOT_COORDINATOR_FOR_GROUP` | 16 | the coordinator moved | look the coordinator up again and keep the membership: no rejoin, as for `COORDINATOR_NOT_AVAILABLE` (15) |
| `GROUP_LOAD_IN_PROGRESS` | 14 | the coordinator is still loading the group | retry the request: no rejoin, as for 15 and 16 |

A LOST member's generation, member id, or static instance id has already been invalidated by the coordinator, so any offsets committed under it would be rejected forever — that used to surface as a repeating "Specified group generation id is not valid" error. A REVOKED member is still a valid part of the group, so committing its already-resolved offsets before rejoining is safe — this covers every rebalance-class error above and beyond it, not just 27. On the fetch path, a LOST or REVOKED error emits the same public `REBALANCING` instrumentation event before the consumer rejoins. A `consumer.commitOffsets()` call answered with `REBALANCE_IN_PROGRESS` still rejects with that error, and it also asks the group to rejoin, as the same answer to a heartbeat does.

Under `groupProtocol: 'consumer'`, a current heartbeat answered with `GROUP_ID_NOT_FOUND` (69) while the member is still in the group, or with any error code the heartbeat does not otherwise handle (an unrecognised code included), ends the membership for good, as in the Java client. The consumer stops admitting new work, and after cleanup it consults `retry.restartOnFailure` once and emits `CRASH` with `restart: false`, whatever the callback returns. The same answer to the first join ends the run without retrying the join. `GROUP_ID_NOT_FOUND` answering an OffsetCommit still means the group was deleted, and the consumer rejoins.

After a fatal heartbeat answer under `groupProtocol: 'consumer'` (the codes above, or another fatal membership error such as `GROUP_AUTHORIZATION_FAILED` (30)), the consumer waits for a running `eachMessage` or `eachBatch` handler for at most one `maxPollInterval` from the answer's receipt, or until a shorter `disconnect({ timeout })` deadline. If the handler is still running then, the crash is forced: the consumer retires the run, delivers the loss once to `onPartitionsLost` (or, without it, to `onPartitionsRevoked`) without waiting for the handler, disconnects, and emits `CRASH` with `restart: false`. A crash forced this way never restarts, whatever `restartOnFailure` returns. The callback runs under the rebalance timeout, as every rebalance callback does; a `disconnect()` or `stop()` called from inside it returns at once, and a callback that throws is logged and does not suppress `CRASH`. The handler itself is not stopped: its promise can still be pending after `CRASH`, and still running when a later `run()` hands the same partition to a new handler. From the retirement on, that old handler can no longer act on the group, and nothing it does is sent: `resolveOffset()` and `commitOffsetsIfNecessary()` without offsets do nothing, and `heartbeat()` and commits with offsets fail with `CONSUMER_STOPPING`. `run()` does not wait for that handler; if two handlers must never process one partition at the same time, wait for the old one yourself before you call `run()` again.

A handler that exceeds `maxPollInterval` (see [Options](#options)) can lose its membership. The deadline resets on each batch handed to a handler and each empty fetch round. Every fetcher must be stalled for the guard to fire. In practice this is usually a single-broker assignment with `partitionsConsumedConcurrently: 1`. The consumer logs a warning, emits `POLL_INTERVAL_EXCEEDED` and starts giving up its partitions. If the handler fails before the leave finishes and queues the loss, normal handler error processing can start before the rejoin.

A stop waits for running handlers with no limit, as in kafkajs 2.2.4. When that wait has lasted longer than `maxPollInterval`, the consumer logs one warning and emits [`HANDLER_WAIT_EXCEEDED`](InstrumentationEvents.md#consumer) once per wait, then keeps waiting. A handler that never returns holds the stop open, unless a close deadline cuts it.

A rebalance never interrupts a handler, but the group does not wait for it without a limit, so another member can process the same records while the handler still runs:

* **Eager (the default).** This member rejoins only after its handlers return. The coordinator waits for it for at most `maxPollInterval`, then gives its partitions to other members, as in kafkajs 2.2.4 after its `rebalanceTimeout`. The consumer reports `POLL_INTERVAL_EXCEEDED`, not `HANDLER_WAIT_EXCEEDED`, and rejoins when the handlers have returned.
* **Cooperative, or `groupProtocol: 'consumer'`, without an `onPartitionsRevoked` callback.** A revoked partition is released at once, however short the handler is. Progress the handler has resolved so far is committed first when `autoCommit` is on; the record it is working on is delivered again to the new owner.
* **Cooperative, or `groupProtocol: 'consumer'`, with an [`onPartitionsRevoked`](#rebalance-listeners) callback.** The release waits for the handlers of the revoked partitions, until the rebalance deadline (`maxPollInterval` by default). If a handler is still running then, other members take over this member's partitions. When its handlers have returned, the consumer stops with `KafkaJSRebalanceListenerError` (reason `timeout`) and emits `CRASH` with `restart: false`: it does not start again unless [`retry.restartOnFailure`](Configuration.md#restartonfailure) returns `true`.

In all three cases, what the old handler resolves or commits after the partition was given up is not stored. Give long handlers their own timeout, below `maxPollInterval`.

<a name="stop-in-handler"></a>**Awaiting `stop()`, `disconnect()` or `unsubscribe()` inside `eachMessage` or `eachBatch` resolves once the stop is accepted.** Because the shutdown waits for running handlers to return before running the final commit, leaving the group and closing connections, awaiting it from the handler itself no longer deadlocks. The consumer stops delivering new records right away and finishes cleanup after the handler returns:

```javascript
eachMessage: async ({ message }) => {
  await handle(message)
  if (isLast(message)) {
    await consumer.disconnect()
  }
}
```

To close the connection, call `disconnect()` directly. Calling `stop()` first retires the handler, so a subsequent `disconnect()` in that handler rejects with `CONSUMER_STOPPING` and leaves the consumer connected.

With `autoCommit` on, the finished record is committed after the handler returns, before the consumer stops; if that commit fails, the record is delivered again. A dynamic member leaves the group, while a [static member](#static-membership) keeps its place until its session expires. Commit your own offsets before the call if you use manual commits. **Migration note:** because `await consumer.disconnect()` inside a handler resolves before the final commit and group leave complete, an application that calls `process.exit()` immediately after it inside the handler could process its last record again. Wait for the `consumer.events.DISCONNECT` event (or call `disconnect()` outside the handler) before exiting the process.

When `eachMessage` or `eachBatch` fails with a recoverable loss or eager `REBALANCE_IN_PROGRESS` already queued, the consumer finishes recovering its assignment before processing independent handler errors. It holds them while retrying the join. A terminal membership failure takes precedence, and stopping ends the run.

A failure with `retriable: false`, `TypeError`, `RangeError`, `ReferenceError` or `SyntaxError` produces `KafkaJSNonRetriableError`. If several handlers fail concurrently, a non-retriable failure takes precedence over retriable failures. Each partition spends its own `retry.retries` budget. Fetching waits for a shared backoff that cannot shrink across consecutive failed rounds, even when the same round also ends on a counted Fetch or commit error, and that resets only after a round without a handler failure. Exhaustion produces `KafkaJSNumberOfRetriesExceeded`. Both errors go through the usual crash cleanup and `restartOnFailure` policy. A `NOT_COORDINATOR` (16) answer that the handler rethrows from its own commit or `heartbeat()` call, or a `COORDINATOR_LOAD_IN_PROGRESS` (14) answer from its own commit, is not a handler failure: as before, the consumer rides it out as a coordinator outage, under the classic protocol for up to the session timeout and under the consumer protocol until its membership is fenced, lost or stopped, then counts it against the consumer's own `retry.retries`. The request stamp and outage code must sit on the same error object: transparent and status-preserving wrappers around an own outage keep the treatment (and keep the thrown wrapper if the outage ends in a crash), while an outer or intervening error with a conflicting status code, an `AggregateError` without a direct `cause`, or the same code from another Kafka client (even chained with an unrelated own commit error as `cause`) is an ordinary handler failure that spends the partition's budget, also when a rebalance is queued.

When a handler fails retriably and the consumer's own Fetch or commit also fails in the same round, a counted retriable loop error waits for the handler backoff and then for the consumer's Fetch retry delay, a ridden outage shares the handler wait, and the selected current terminal loop error (such as a sibling's current automatic commit refused with `TOPIC_AUTHORIZATION_FAILED`) throws after the handler wait and survives a recoverable rejoin; candidates whose ownership becomes obsolete during drain are invalidated so a later current sibling failure can take their place, and after a rejoin only membership-dependent answers and authority refusals are dropped. A fatal membership answer that arrives during the backoff wins over all of them. A failure of a batch whose position was replaced (seek, reset, recreation) or whose partition was given up has no budget left to charge: it is judged on a fresh budget and stores nothing, so it ends the run at once when it is non-retriable or `retry.retries` is 0, and otherwise backs off the consumer.

Replaying an earlier offset, progressing on a sibling partition, pausing, and rejoining with the same partition all preserve spent retries. Accepted offset resolution at or beyond the failed offset clears them, including manual `eachBatch` resolution. A later delivery that starts beyond the failed offset has a fresh budget. Losing the partition, seeking, resetting its offset after an out-of-range response or log truncation, and topic recreation also clear the budget.

If the handler propagates the queued verdict's cause, a current authority refusal associated with the recovery, or a membership failure from its own consumer operation, that error belongs to the recovery. Transparent and status-preserving wrappers retain their origin; an outer or intervening error with a conflicting status code breaks attribution. The consumer drops a rethrown commit refusal for a replaced membership, including `STALE_MEMBER_EPOCH` once its epoch is obsolete. An explicit refusal for the current epoch keeps its ordinary error handling. Independent errors such as `TOPIC_AUTHORIZATION_FAILED` still count as handler failures if rethrown, including after a background rejoin.

On the **cooperative** path, `heartbeat()` resolves on `REBALANCE_IN_PROGRESS` and the rejoin runs in the background while your handler keeps the partitions it is not losing. On the default eager path the callback still throws.

Classic JoinGroup and SyncGroup refusals recover differently. A JoinGroup answer no Kafka coordinator sends (no member id, negative generation, an unoffered protocol, or a broken leader member list) is refused before changing membership, logged at warn as `Refused a group answer this member cannot use`, and retried through the join retries; if a later attempt gets no JoinGroup answer (for example, a connection loss or coordinator lookup failure), the previous refusal is retained across outage continuations, and a join that exhausts retries, `retry.maxTotalTime`, or the original round deadline while its last received JoinGroup answer was refused fails with a non-retriable `KafkaJSPartialMessageError` (`restart: false` under the default policy). An assignment a classic member cannot use — bytes relayed from a custom or older group leader that are null, cut short, or carry a row without a topic name, a null partition list or a negative partition — is never installed and is not retried in the join. The member releases what it held at once before any verification exchange (a cooperative member reports it with `PARTITIONS_LOST` and its lost callback, fences its prior handlers and commits nothing more for it), stays in the group holding no partitions, keeps heartbeating, and logs the error `Refused an assignment this member cannot use; it holds no partitions` with `groupId`, `memberId`, `generationId`, `error` and `waitMs`. It then sends one same-generation SyncGroup that uploads nothing as an opportunity for a stable group to return stored bytes without a rebalance (if that check gets no answer or hits the original round deadline, the member stays holding nothing in the same refusal wait without resetting or restarting it), and after that joins only the rebalances the coordinator starts; each refused generation logs the error again. A usable assignment ends the wait. The wait lasts at most `min(maxPollInterval, 5 minutes)` from the first refused assignment; rebalances, new generations and connection errors do not reset it, `retry` does not change it, and the poll deadline is not checked while the member holds nothing. When it passes, terminal cleanup runs without waiting for any retired pre-refusal cooperative handler that has not returned (its operations remain fenced): the member makes one best-effort `LeaveGroup` attempt — including static members by default, with their `groupInstanceId` (nothing is sent without a member id or a usable coordinator route, a failed leave is logged, and if the leave cannot be sent or fails the coordinator may retain the member's slot until session expiry) — and the run ends with a non-retriable `KafkaJSPartialMessageError` naming the group, the member, the wait and the last refusal: `CRASH` says `restart: false` unless `retry.restartOnFailure` returns true (a forced expiry while an old handler is still pending never restarts), and a restarted run waits again from its own first refusal. `stop()` or `disconnect()` during the wait ends the run with no crash. While a member waits, its share of the partitions is consumed by no one; fix the assigner that writes the bytes, or call `disconnect()` to hand the share over sooner. A group leader on this client checks what its own assigner wrote with the same reader before it sends SyncGroup, and stops before SyncGroup with a non-retriable `KafkaJSNonRetriableError` of type `INVALID_ASSIGNER_OUTPUT` naming the assigner (or `TypeError` with `type: 'INVALID_ASSIGNER_OUTPUT'` for a null topic with partitions), making one best-effort `LeaveGroup` attempt.

Not every fetch-path error is a rebalance signal, though: a corrupt record batch — a CRC32C mismatch (`checkCrcs`), a malformed compressed body, a batch that decompresses past `maxDecompressedBatchBytes`, an impossible record count, or more headers than the header ceiling (see [Options](#options) and [Decompression bound](#decompression-bound)) — is not a rebalance and does not crash the consumer. It halts only its own partition; the other partitions keep delivering.

## <a name="decompression-bound"></a> Decompression bound

`maxDecompressedBatchBytes` is the most one record batch may decompress to, in bytes, for every codec (GZIP, Snappy, LZ4 and ZSTD). The default is 1073741824 (1 GiB); it is an integer from 1 to 2147483647. The same value also sets a ceiling of `max(1, floor(maxDecompressedBatchBytes / 512))` records per batch, checked before any record is allocated, so a batch can stay under the byte limit and still be refused for its record count. Raising the option raises both.

It also sets a header ceiling of `max(1, floor(maxDecompressedBatchBytes / 256))` record headers per batch (4194304 at the default), counted across all records of the batch. A record whose headers would take the batch past it is refused with reason `count` before any of its headers is decoded. The ceiling limits how many headers a batch decodes, not the heap they take: key sizes, the temporary allocations of a decode and concurrent fetches still add to it. A valid batch that carries more headers than the ceiling is refused the same way, which is most likely with a small `maxDecompressedBatchBytes`; raising the option raises the header ceiling too.

A batch that breaks the bound, a compressed body that is malformed, an impossible record count, too many headers and a CRC32C mismatch all halt the partition the same way: the records before the batch are delivered, `consumer.partition_halted` fires with the `reason` (`decompressed-size`, `decompression`, `count` or `checksum`), the `codec` of a compressed batch, the `limit` in force (bytes; for a `count`, records over the record ceiling or headers over the header ceiling) and, when the batch boundary could be validated, the `nextOffset` after it, and the partition is not fetched again. To skip the batch, call `consumer.seek` for the partition with the event's `nextOffset` or any later offset. A `checksum` halt carries no `nextOffset`, so you choose the offset. A rebalance that revokes the partition, or a restart, clears the halt; a restart halts again at the same batch. Offsets the client derives itself never cross the batch, while an offset you commit yourself keeps its ordinary meaning.

The same value is also the budget of one whole Fetch answer: across all partitions of the answer, its compressed batches together decompress to at most `maxDecompressedBatchBytes`, plus one full-size turn (below). Each compressed batch may decompress only to what the answer has left. A batch that does not fit is left for a later fetch, like a batch cut at the end of the answer: the records before it are delivered, nothing is skipped, the partition does not halt, and its next fetch starts at that batch. The partition then waits in a queue, oldest first; the next Fetch to its broker gives the oldest waiting partition it asks for a full-size turn, where its first compressed batch may use the whole `maxDecompressedBatchBytes` whatever the answer has left; an uncompressed batch of that partition uses the turn instead when its records or headers do not fit the record budget below. So a waiting partition is delivered within as many rounds as there are partitions waiting ahead of it, and on its turn a batch larger than `maxDecompressedBatchBytes` halts with reason `decompressed-size`, as above, instead of waiting forever. A partition late in a large answer can therefore be delivered a few rounds later. Uncompressed batches use none of the decompression budget, since their bytes are already inside the answer. Decoded records and headers have a second budget of the same size, which every batch uses, compressed or not: 512 bytes per record and 256 bytes per header (the measures of the record and header ceilings). A batch whose records or headers do not fit what the answer has left of it is left for a later fetch in the same way, so many small batches cannot decode to far more records or headers than the budget pays for. A record batch's count is checked before its body is decompressed, so such a batch is never decompressed in that answer; an old-format compressed message's count is known only once decompressed, and its decompressed bytes stay charged when it is left for later. The first batch an answer charges to this budget, and the batch that uses a waiting partition's turn, are bounded only by the per-batch record ceiling and, separately, the per-batch header ceiling; past either one it halts with reason `count`. The share consumer bounds its decoded parts separately (see [Share consumer](ShareConsumer.md)).

The bound is a limit on the decompressed bytes of one answer, not on the memory of the process. The working memory of a codec, such as the window of a ZSTD frame, is not counted, and there is no option to limit it. Each concurrent fetch may hold about twice the bound (the answer's budget and one full-size turn), and there is one fetch per broker with assigned partitions, so size the option against `maxBytes`, the number of brokers and the heap: a batch under the byte limit still costs heap for each decoded record, on top of its bytes: about 250 bytes without key and value, 460 with a key and a value, and 100 more for each header. So a full 1 GiB batch of small records takes several GiB. Lower it to what your largest legitimate batch needs. LZ4 is checked before the native decoder is called, gzip and ZSTD while they decompress, Snappy before its output is allocated, and a codec you register yourself after it has run (see [Compression](Producing.md#compression-other)).

For a classic member (the default `groupProtocol`), a lost connection is not a rebalance signal either. When a broker refuses or resets a connection, the connection closes, or a request on it times out, the consumer retries its own request after `retry.initialRetryTime` without spending `retry.retries`; so it does when the group coordinator moved (`NOT_COORDINATOR`), is unavailable, or is still loading the group (`GROUP_LOAD_IN_PROGRESS`). This covers the join, and the Fetch, heartbeat and automatic commit requests of the fetch loop, and the consumer looks the coordinator and the partition leaders up again. It keeps its membership and partitions, and fires no `consumer.crash`, until one kind of request has failed for `sessionTimeout` since its first failure with no success: the time the coordinator keeps a classic member it does not hear from. A longer outage crashes as before, and `restartOnFailure` decides; while some leader still answers, a lost connection to another leader is retried until its partitions move, as the Java client does. An error thrown by your own handler, a lost connection included, counts against `retry.retries` as before. There is one exception for a classic member: if `eachBatch` propagates an OffsetCommit `COORDINATOR_LOAD_IN_PROGRESS` (14) from `commitOffsetsIfNecessary`, it is retried as a commit outage until `sessionTimeout`, without spending `retry.retries`. The same goes for a `NOT_COORDINATOR` (16) that a handler propagates from its `heartbeat()` or `commitOffsetsIfNecessary()` callback: it is ridden out like the request that raised it, until `sessionTimeout`, without spending `retry.retries`. A member with `groupProtocol: 'consumer'` keeps counted retries for its join. Its fetch loop's Fetch, heartbeat and automatic commit requests ride the same failures without spending `retry.retries` and with no time limit (see [Choosing a server-side assignor](#choosing-a-server-side-assignor)). In the fetch loop, both kinds of member ride out, within those limits, a coordinator lookup that no broker can answer because they refuse or lose its connection or answer `COORDINATOR_NOT_AVAILABLE`, as while a one-broker cluster restarts, also when `retry.maxTotalTime` ends the lookup first; a lookup a broker refuses with an error answer, such as `GROUP_AUTHORIZATION_FAILED`, or whose login a broker rejects, still crashes the consumer when one of those fetch-loop requests made it. A connection that gave up while it was being set up, after its own retries on a lost connection, counts as a lost connection here, not as a refusal. A classic join's own retries never look the coordinator up again once a lookup has ended, whatever code the lookup's error carries; how it ended decides the rest. A lookup that spent its retries is ridden out like any join outage: the join looks the coordinator up again after a backoff until `sessionTimeout` has passed since the first failure, as the Java client keeps looking up the coordinator while it joins. A lookup that reached `retry.maxTotalTime` or was refused crashes the consumer at once with its error. A heartbeat whose own coordinator lookup a broker refused (a group authorization failure, or a login rejected while the lookup connects) is reported the same way under both group protocols, whichever of the background timer, the fetch loop or your handler's `heartbeat()` met it. The member keeps its membership and partitions, and the heartbeat backs off as before. The refusal is logged at once at error level (`A broker refused the coordinator lookup of a group heartbeat`, with `groupId`, `memberId`, `membershipProtocol`, `operation` and the refusal's `name`, `type` and `code` as `refusedBy`), then at most once a minute while it repeats for the same membership. If the refusal is still unresolved when the fetch loop next admits work (before its next Fetch, a fetcher's own retry included, before the next batch or handler call, or at its own next heartbeat, also when no record arrives), the run ends: no Fetch, batch or handler call starts after that point, handlers already running finish, and `consumer.crash` carries the lookup's error. `retry.restartOnFailure` sees it once: by default the consumer does not restart, so fix the ACL and run it again, or return `true` to start a new run, unless the consumer is stopped before the callback settles. A handler that catches the rejection of its `heartbeat()` does not stop that report, and a running handler delays it. A heartbeat of the same membership that the coordinator answers, and the member takes, before then cancels it; an answer the member ignores (an older member epoch, for example) does not. A new membership or a stop drops it. A consumer-protocol member that is still joining fails that join with the refusal at once instead of waiting for its join deadline. The Java client reports such a lookup error from `poll()` and keeps the member; this client has no `poll()` to throw from, so the crash is the report, and a restarted run can deliver uncommitted records again. A heartbeat the coordinator itself answers `GROUP_AUTHORIZATION_FAILED` ends a consumer-protocol membership as fatal, as in the Java client, and never restarts.

## <a name="manual-commits"></a> Manual committing

When disabling [`autoCommit`](#auto-commit) you can still manually commit message offsets, in a couple of different ways:

- Use the public consumer.commitOffsets method for an explicit commit. The no-offset automatic check does not commit when autoCommit is false; supplying explicit offsets through an existing supported handler commit call retains its explicit-offset and ownership rules.
- By [sending message offsets in a transaction](Transactions.md#offsets).
- By using the `commitOffsets` method of the consumer (see below).

The `consumer.commitOffsets` is the lowest-level option and will ignore all other auto commit settings, but in doing so allows the committed offset to be set to any offset and committing various offsets at once. This can be useful, for example, for building a processing reset tool. It can only be called after `consumer.run`, that is, after the promise `run()` returned has resolved. Committing offsets does not change what message we'll consume next once we've started consuming, but instead is only used to determine **from which place to start**. To immediately change from what offset you're consuming messages, you'll want to [seek](#seek), instead.

```javascript
await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
        // Process the message somehow
    },
})

await consumer.commitOffsets([
  { topic: 'topic-A', partition: 0, offset: '1' },
  { topic: 'topic-A', partition: 1, offset: '3', leaderEpoch: 4 },
  { topic: 'topic-B', partition: 0, offset: '2' },
])
```

Each entry may include an optional `leaderEpoch` (an integer from `-1` to `2147483647`, or `null` for `-1`) so the broker stores the committed leader epoch and log-truncation validation still works after a restart. Passing a `partition` as a whole-number decimal string (such as `'0'`, as `uncommittedOffsets()` returns) is normalized to a number; non-whole values such as `''`, `null`, `false`, `-1` or fractions are rejected with `KafkaJSNonRetriableError`.

A consumer cannot commit after it has learned that its membership was lost. `consumer.commitOffsets()` and `eachBatch`'s explicit `commitOffsetsIfNecessary(offsets)` reject with `KafkaJSCommitFailedError`. Its `reason` is `membership-lost`, `poll-interval-exceeded`, or `stale-assignment`. A broker-reported loss keeps its original `type`, `code` and `cause`; synthetic poll expiry has type `POLL_INTERVAL_EXCEEDED` and no broker code, while a stale assignment has type `STALE_ASSIGNMENT` and no broker code. Test the error class and `reason` to recognize every refusal: `isLostMember` continues to match only broker codes 22, 25, 82 and 110.

A commit called from a handler keeps that handler's batch identity across asynchronous work. Rejoining, or revoking and reacquiring the same partition, does not make an old handler's commit valid. A partition retained through a cooperative round can continue its work. Under `groupProtocol: 'consumer'` the same holds for resolving: an offset a handler resolves, including through a `resolveOffset` it saved and calls later, is recorded only while that partition is still owned as it was when the handler started, with no loss learned since. A partition kept through an ordinary assignment update keeps its progress. A call from a context that never ran inside a handler, such as a queue created at startup, has no handler batch and is checked against membership alone. Automatic commits are skipped while ownership is lost. A handler's own error is preserved when its catch cannot commit progress.

A commit transmitted before the loss was learned cannot be recalled. It may have been applied before the member left or rejected by the coordinator; the client cannot tell which. Its late completion does not update the client's cache or last-commit time or start another retry. An automatic commit carries processed offsets; an explicit commit carries the caller's offsets, so this guarantee makes no claim about application progress. Let the consumer rejoin and reprocess from the coordinator's committed offsets. Transactional `sendOffsets` and the admin offset APIs are separate contracts: `sendOffsets` carries the supplied consumer group metadata when given, while admin `setOffsets` and `resetOffsets` act on a group id.

Note that you don't *have* to store consumed offsets in Kafka, but instead store it in a storage mechanism of your own choosing. That's an especially useful approach when the results of consuming a message are written to a datastore that allows atomically writing the consumed offset with it, like for example a SQL database. When possible it can make the consumption fully atomic and give "exactly once" semantics that are stronger than the default "at-least once" semantics you get with Kafka's offset commit functionality.

The usual usage pattern for offsets stored outside of Kafka is as follows:

- Run the consumer with `autoCommit` disabled.
- Store a message's `offset + 1` in the store together with the results of processing. `1` is added to prevent that same message from being consumed again.
- Use the externally stored offset on restart to [seek](#seek) the consumer to it.

## <a name="from-beginning"></a> fromBeginning

The consumer group will use the latest committed offset when starting to fetch messages. If the offset is invalid or not defined, `fromBeginning` defines the behavior of the consumer group. This can be configured when subscribing to a topic:

```javascript
await consumer.subscribe({ topics: ['test-topic'], fromBeginning: true })
await consumer.subscribe({ topics: ['other-topic'], fromBeginning: false })
```

When `fromBeginning` is `true`, the group will use the earliest offset. If set to `false`, it will use the latest offset. The default is `false`.

An automatic commit does not store that latest offset until the group has read a record from the partition. Until then, a restart, or a rebalance that gives the partition to another member or restarts its position, looks up the latest offset again, and records written in between are skipped. kafkajs 2.2.4 does the same; the Java client commits the position when `enable.auto.commit` is on. If you cannot miss those records, use `fromBeginning: true`, or store a starting offset with `admin.setOffsets` before the first run.

Any negative stored offset counts as no committed offset, as in the Java client: `-1` and `-2` (what `admin.resetOffsets` writes) and any other negative value a client stored. The consumer starts the partition from the offset the reset policy gives, or halts it under `offsetReset: 'none'`, and `consumer.committed()` reports `offset: null` for it; `admin.fetchOffsets()` reports the stored value. A value below `-2` is not one any reset writes, so when the consumer resolves the partition's position from it, it also logs a warning naming the group, topic, partition, stored value and reset policy. Under `latest` this skips the records before the end of the log; to resume elsewhere, set the offset with `admin.setOffsets` or `admin.resetOffsets`, or subscribe with `offsetReset: 'none'` to halt the partition instead.

`subscribe` also accepts `offsetReset: 'earliest' | 'latest' | 'none' | 'by_duration:<ISO-8601 duration>'`, per topic. The last successful subscription naming a topic wins. Earliest and latest match fromBeginning true and false. When fromBeginning is explicit, only its matching earliest/latest policy is accepted. None halts a partition with no committed offset, an out-of-range offset after the existing leader retry, or a log truncation, whether or not the divergence point is known (see below); it emits one partition_halted event and error log for the episode. Other partitions continue. Seek supplies an explicit position; revocation, recreation or restart clears the episode, and restart halts again when no usable position exists.

Durations use unsigned days and time components, such as P1DT2H or PT10M. Signs, weeks, years and months are rejected. At least one component is required; zero is allowed. Up to nine fractional-second digits are accepted and sub-millisecond precision is truncated after exact safe-range validation. The client computes max(0, now minus duration) whenever resolution runs. If no record exists at or after that timestamp, it uses the log end with one latest lookup. This differs from Java's awaiting-until-a-later-record behavior. With autoCommit false, duration resets and later seeks do not automatically commit; explicit commits use actual decimal offsets.

If the partition's leader changes and the new leader's log diverges from what this consumer had already consumed — the tail of the old leader's log was never replicated — the consumer detects it before its next fetch; the [exceptions](#log-truncation-exceptions) are listed below. It reads the partition only once the new leader has answered for its position. While that answer is missing, the partition waits, the other partitions go on, and the consumer keeps asking: a wait of more than 5 seconds logs a warning and emits [`POSITION_CHECK_DELAYED`](InstrumentationEvents.md#consumer), and again once a minute. Under offsetReset none the partition halts at its position, whether or not the divergence point is known, as the Java client raises `LogTruncationException`: the `consumer.partition_halted` event has reason `'offset-out-of-range'` and its `KafkaJSNoOffsetError` carries `offset`, the position, and `divergingOffset`, the first offset known to diverge (`null` when unknown); seek the partition, to `divergingOffset` when it is not `null` or elsewhere, to resume it. Under any other policy the consumer repositions the partition in memory. When the divergence point is known, the partition moves to the first offset known to diverge, with the leader epoch the new leader answered, and resumes from there. When the divergence point is unknown, earliest, latest and by_duration drop the position, and the next fetch round resolves a new one by the policy, ignoring the committed offset. The check itself writes no offset commit, with or without autoCommit: the new position reaches the group with the next automatic commit or your own commit, as after a seek, and without a group it lives only in memory. A default commit compares offsets, not epochs: after a rewind to the offset that is already committed it sends nothing, and the committed epoch stays as it was. A position from a reset is sent by a default commit only once a record after it has been consumed. If the consumer stops or crashes before that commit, the next assignment starts from the last committed offset, checks it again and repeats the rewind or reset, so records after that offset can be delivered again. The consumer logs a warning and emits [`LOG_TRUNCATION`](InstrumentationEvents.md#consumer) once the rewind, reset or halt is in place; nothing is changed or emitted for an answer that a seek, a reset, a leader change or a revoke of the partition made obsolete, and the next round checks again. From that moment a batch fetched before it is treated as after a seek: it is not handed to a handler, `eachMessage` stops before its next message, its offsets are not resolved or committed, and `isStale()` is true. A listener of the event already sees the new position, and a seek it makes replaces it. A paused partition can be repositioned this way and stays paused — pausing is your intent, not offset state.

<a name="log-truncation-exceptions"></a>In these cases the consumer can miss the divergence after an unclean leader election. It then skips valid replacement records and emits no `LOG_TRUNCATION`. Version 3.0.0 has [three more](MigrationGuide-3-0-0.md#known-issues):

* The position has no leader epoch, as after `consumer.commitOffsets()` without a `leaderEpoch` and a restart, or after a `seek`. The consumer then has nothing to check until it has consumed a record.
* The leader does not support the request. The consumer then fetches from that broker without the check.

Keep `unclean.leader.election.enable=false`, [Kafka's default](https://kafka.apache.org/43/configuration/topic-configs/), and do not force an unclean election by hand (for example, `kafka-leader-election` with `--election-type unclean`). The setting does not stop a forced election.

## <a name="topic-recreation"></a> Topic recreation

If a subscribed topic is deleted and recreated, the new topic is a different entity from the broker's point of view even though it has the same name — it gets a new topic id and starts back at offset 0. A committed offset from the old topic is meaningless against it, and because cleanup of the internal `__consumer_offsets` topic is asynchronous, that stale offset can still be there — and can still look like a perfectly valid offset into the new topic's log.

When the consumer notices a subscribed topic has come back under a new id, it resets the offsets of that topic's partitions it holds and has already read from, and keeps owing the reset until a confirmed commit for the new topic settles it or its next assignment leaves the partition out: it ignores the coordinator's committed offset for them and resolves the next offset from the configured boundary instead, per that subscription's [`fromBeginning`](#from-beginning) setting. This happens automatically and needs no configuration, for every kind of selection: literal names, a client-side `RegExp`, the names a broker-side `regex` was assigned, and a manual assignment, whose topic ids are the ones `assign()` validated, so a topic deleted and recreated before the first `run()` read it is still seen as recreated. A pause belongs to one topic incarnation. A recreated topic starts unpaused; pause it again after consumer.cluster.topic_recreated if needed. Ordinary rebalances preserve pause state.

The reset stays owed for a partition until an offset for the new topic is durably committed for it and that commit is confirmed against the new incarnation: the reset's own resolution while [`autoCommit`](#auto-commit) is on, a [`seek`](#seek) while `autoCommit` is on, an explicit [`commitOffsets`](#manual-commits), or the offsets of a confirmed transaction, the last three also when another client of the same `Kafka` instance makes them. Resolving or seeking locally does not settle it: a resolution or a seek with `autoCommit` off, a sentinel seek (`'-2'` or `'-1'`) boundary and a `by_duration` position that was not committed leave it owed, and so do a `ListOffsets` request that fails, a commit that fails, is stale or is unconfirmed, an answer that predates the recreation and the consumer's automatic restart after a crash. While a partition owes the reset, a `stop()` followed by `run()`, a crash restart or an assignment rebuild resolves it again from the configured boundary, even over a position you set locally with a seek; to keep a position across such a rebuild, commit it. `consumer.disconnect()` drops the debt. Once a confirmed commit settles a partition, the reset no longer applies to it, so a later seek or commit for the new topic is never undone by it. A seek issued *before* the consumer noticed the recreation is dropped, since its target offset belonged to the topic's previous incarnation. Each member resets those partitions when it notices the recreation, unless another consumer of the group in the same `Kafka` instance settled the partition first.

A partition the member gets later, or holds but has not read from yet, starts from the group's committed offset, because another member may already have committed on the new topic. The same holds for a topic matched by a client-side `RegExp` that disappeared and came back: no member held its partitions in between. A member learns that a partition moved only from its next assignment: one that stopped, crashed or lost its membership before its first commit on the new topic, and then gets the same partition back, resets it even when another member committed on it in the meantime. Kafka deletes the old topic's offsets when the topic is deleted. If that deletion failed, or a commit made for the old topic reached the coordinator only afterwards, such a partition can start at an old offset. With the consumer group protocol on Kafka 4.2 and later the consumer asks for the offsets by topic id, and the broker leaves out an offset stored under the old id. The classic protocol and Kafka 4.0 and 4.1 use the topic name and cannot make that distinction.

Offset operations on a partition are ordered by when they began, not by when their answers arrive. Of two seeks, two commits, or a commit and a transaction's offsets, the one that began later wins, even when its offset is lower and whichever answer arrives first; the older one's late answer changes nothing in this client. A resolution of committed offsets fills only a partition that is still unresolved and that no seek, commit or reset touched since it began. A revoke, an assignment rebuild and a recreation fence every operation of their partitions that began before them. A commit already sent cannot be recalled: when a newer operation wins, the coordinator may still have stored the older commit.

The clients created from one `Kafka` instance share, for each consumer group, the cache of committed offsets and the record of these operations; two `Kafka` instances share neither. A transaction's offsets reach that cache only after the transaction's commit is confirmed, once, and a newer seek, reset, commit or recreation of a partition fences them there (see [Sending Offsets](Transactions.md#offsets)). A group's shared entries are released when its last consumer, producer and open operation are done.

The Java client (Apache Kafka 4.3.1) resets only a partition's last-seen leader epoch when a topic's id changes. This client is stricter on purpose: it resets the offsets of the topic's partitions it holds and has read from, and keeps that debt, across a stop/run cycle, a crash restart and an assignment rebuild, until an offset for the new topic is durably committed and confirmed or its next assignment leaves the partition out. On those partitions it never resumes from the old topic's committed offset in the new topic. With `autoCommit` off, commit a position with `commitOffsets` (or the reset stays owed and a rebuild resolves it again).

## <a name="deleted-topics"></a> Deleted subscribed topics

When a metadata refresh answers `UNKNOWN_TOPIC_OR_PARTITION` (code 3) for a topic the consumer already subscribed to or assigned, the consumer keeps running. The other topics' metadata is installed and they keep being fetched, the missing topic gets no fetches, and it stays subscribed: the consumer asks for it again at its next fetch round once a second has passed since the miss (or [`metadataMaxAge`](#options), when that is shorter; neither is a deadline by which a refresh completes), so a topic created again under the same name is picked up with no restart and goes through [topic recreation](#topic-recreation). This holds for literal subscriptions under both group protocols, for a manual assignment and for the names a broker-side `regex` subscription was assigned. Under `groupProtocol: 'consumer'` it also holds for a topic the coordinator assigns that a lookup by name does not know yet when the consumer first adds it (deleted in between, or a literal subscribed before its topic existed): the assigned topics the lookup accepts are applied and fetched at once, and only the unknown one stays pending. A pending topic was never acquired: it is left out of what the member acknowledges, of the Fetch and of `PARTITIONS_ASSIGNED`, and it is asked for again only while the coordinator still assigns it. A client-side `RegExp` subscription asks for all topics, so a deleted match simply leaves it, as before. Earlier versions failed the whole refresh, which crashed the consumer and restarted it until the topic came back.

The consumer reports each change once: a warning `Subscribed topic unavailable; continuing healthy topics and retrying metadata` and a [`TOPIC_METADATA_STATUS`](InstrumentationEvents.md#consumer) event with `status: 'unavailable'` when the topic goes missing, and an info log and the same event with `status: 'available'` when a refresh answers it again. `available` means the metadata is back, not that records or an assignment arrived. A refresh that still finds the topic missing reports nothing new. The state is kept only for topics the consumer still subscribes to: unsubscribing, or a subscription that no longer names the topic, drops it without an event. On a literal subscription or a manual assignment, treat a topic that stays unavailable as a missing input and alert on the `unavailable` event. Under a broker-side `regex` the coordinator can stop assigning a deleted match before a refresh reports it, or without any report; a pending topic it stops assigning leaves with no event and, since it was never acquired, no revocation, and loss of interest never emits a synthetic `available`.

Some cases are not covered:

- `subscribe()` and `assign()` still check their topics: a topic missing when it is first subscribed fails that call as before (or, under `groupProtocol: 'consumer'`, is picked up once it exists and is assigned, even when it is unknown again at that first add). A topic is only treated this way once a metadata answer has accepted it: if the check of `subscribe()` failed for another reason, a later `UNKNOWN_TOPIC_OR_PARTITION` for that topic still stops the run.
- `INVALID_TOPIC_EXCEPTION` (17) and `TOPIC_AUTHORIZATION_FAILED` (29) in a metadata refresh still stop the run: `CRASH` with `restart: false` unless `retry.restartOnFailure` decides otherwise. Restoring the ACL does not restart a stopped run. Either code wins over a code 3 in the same answer, whatever the wire order. Under `groupProtocol: 'consumer'` it also stops the run when it answers the lookup of an assigned topic id.
- For a literal subscription or a manual assignment, `allowAutoTopicCreation` (default `true`) also applies to these lookups by name: a broker that allows creation can recreate a deleted topic the consumer still asks for. Set `allowAutoTopicCreation: false` on the consumer so it never recreates a topic an operator deleted. A broker-side `regex` consumer never sets the creation bit (see [`allowAutoTopicCreation`](#options)), so a deleted match stays deleted.
- A broker can answer code 3 for a topic the client may not describe, so an unavailable topic can be a missing ACL rather than a deleted topic.
- Losing the Read ACL while keeping Describe leaves the metadata healthy; the Fetch answers that partition with `TOPIC_AUTHORIZATION_FAILED`, which stops the run in the same way. This rule does not change that path.
- A name a broker-side `regex` subscription was assigned and a refresh accepted stays a metadata target while that subscription lasts, deleted ones included; a name still pending registration stops being one when the coordinator stops assigning it.

## <a name="topic-metadata"></a> Topic metadata

The consumer routes fetches and offset requests from the metadata it caches for the topics it uses. When a broker's answer to a produce or fetch request names a new leader for a partition (a leader hint, KIP-951), only that partition's `leader` and `leaderEpoch` are updated in place. The other fields of the cached partition, `replicas`, `isr` and `offlineReplicas`, stay as the last metadata response said and may lag until the next metadata refresh. Produce and fetch routing read `leader` and `leaderEpoch`; the only other field it reads is `offlineReplicas`, when a consumer with `rackId` chooses between a preferred read replica and the leader. A read that needs the current replica set, such as `admin.fetchTopicMetadata()`, asks a broker directly and returns that answer as it is, without writing it into the cache.

## <a name="options"></a> Options

```javascript
kafka.consumer({
  groupId: <String>,
  partitionAssigners: <Array>,
  sessionTimeout: <Number>,
  maxPollInterval: <Number>,
  heartbeatInterval: <Number>,
  metadataMaxAge: <Number>,
  allowAutoTopicCreation: <Boolean>,
  maxBytesPerPartition: <Number>,
  minBytes: <Number>,
  maxBytes: <Number>,
  maxWaitTimeInMs: <Number>,
  checkCrcs: <Boolean>,
  maxDecompressedBatchBytes: <Number>,
  retry: <Object>,
  maxInFlightRequests: <Number>,
  readUncommitted: <Boolean>,
  fetchSessions: <Boolean>,
  rackId: <String>,
  rackAwareAssignment: <Boolean>,
  groupInstanceId: <String>,
  groupProtocol: <String>,
  groupRemoteAssignor: <String>,
  maxPrefetchBatches: <Number>,
  enableMetricsPush: <Boolean>,
  telemetryMaxBytes: <Number>
})
```

| option                 | description                                                                                                                                                                                                                                                                                                                                        | default                           |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- |
| groupId | The consumer group to join. Required, except for a consumer that only uses a [manual assignment](#manual-assignment). | none |
| partitionAssigners     | List of partition assigners                                                                                                                                                                                                                                                                                                                        | `[PartitionAssigners.roundRobin]` |
| sessionTimeout | Classic failure-detection timeout in milliseconds. Integer from 1 to 2147483647; heartbeatInterval must be lower. The broker also enforces its configured group.min.session.timeout.ms and group.max.session.timeout.ms. Rejected bounds produce an actionable non-retriable error. Under groupProtocol: 'consumer', the broker controls the session and this option cannot be set. | `45000` |
| maxPollInterval        | The maximum time, in milliseconds, between two batches handed to your `eachMessage`/`eachBatch` handlers, and the rebalance timeout sent to the coordinator. It is the Java client's `max.poll.interval.ms`. An integer from 1 to 2147483647; any other value throws when the consumer is created. The deadline is global progress across partitions, checked on heartbeat opportunities, not a separate deadline per handler: a batch handed off on another partition, or a fetch round that comes back empty, refreshes it. When it passes, the consumer gives up its partitions and rejoins the group; see [Membership errors during rebalance](#membership-errors) | `300000` (5 minutes)              |
| rebalanceTimeout       | **Deprecated — use `maxPollInterval`.** The maximum time that the coordinator will wait for each member to rejoin when rebalancing the group. Still sent on the wire when it is the only one of the two you set, and setting it logs a deprecation warning once per consumer you create. It never becomes your handler deadline: that stays at `max(rebalanceTimeout, 300000)`, so an existing 20 s or 60 s rebalance timeout cannot turn into a 20 s or 60 s handler deadline. If you set both, `maxPollInterval` wins | `300000` (5 minutes, from `maxPollInterval`) |
| heartbeatInterval | Classic heartbeat interval in milliseconds. Positive integer lower than sessionTimeout. A value above a third of the session logs a warning. Under groupProtocol: 'consumer', the coordinator supplies the interval and this option cannot be set. | `3000` |
| metadataMaxAge         | The period of time in milliseconds after which we force a refresh of metadata even if we haven't seen any partition leadership changes to proactively discover any new brokers or partitions                                                                                                                                                       | `300000` (5 minutes)              |
| allowAutoTopicCreation | Allow topic creation for literal-only metadata requests; consumers with a client-side RegExp or a broker-side regex suppress it, including for mixed literal names                                                                                                                                                                                                                                                                                | `true`                            |
| maxBytesPerPartition   | The maximum amount of data per-partition the server will return. This size must be at least as large as the maximum message size the server allows or else it is possible for the producer to send messages larger than the consumer can fetch. If that happens, the consumer can get stuck trying to fetch a large message on a certain partition | `1048576` (1MB)                   |
| minBytes               | Minimum amount of data the server should return for a fetch request, otherwise wait up to `maxWaitTimeInMs` for more data to accumulate.                                                                                                                                                                                                           | `1`                               |
| maxBytes | Fetch response target in bytes, not a heap ceiling. An oversize first batch, decompression and concurrent per-broker fetches can exceed it. | `10485760` (10 MiB) |
| maxPrefetchBatches     | Accepted with a value of `0` or `1`, and **inert in this release**: the fetch loop behaves identically at either value. Reserved for a later release, which may use it to let a fetcher keep one fetch on the wire while the previous response is still being handled. Any other value is rejected when you create the consumer. See [Prefetching](#prefetching) | `0` |
| maxWaitTimeInMs        | The maximum amount of time in milliseconds the server will block before answering the fetch request if there isn’t sufficient data to immediately satisfy the requirement given by `minBytes`                                                                                                                                                      | `5000`                            |
| fetchSessions | Enable incremental Fetch sessions (KIP-227); `false` keeps full requests. The consumer falls back to full requests when the broker cannot allocate a session. | `false` |
| checkCrcs              | Verify the checksum of every record batch received (CRC32C) and of every message of an old-format message set, magic 0 or 1 (CRC-32; a compressed message is checked before it is decompressed, then each message inside it). Default `true` (Java's `check.crcs`). A mismatch halts the partition like any corrupt batch (see [Decompression bound](#decompression-bound)): the records before the batch or message are delivered, `consumer.partition_halted` fires with reason `checksum` and no `nextOffset`, the other partitions keep delivering, and the partition is not fetched again until `consumer.seek`. A compressed old-format message is all or nothing: one bad inner message withholds the whole of it. Set to `false` to skip the check and restore the pre-3.0 behaviour, where a corrupt batch or message was delivered to the application as if it were valid; sizes, decompression bounds and record ceilings are still enforced. | `true` |
| maxDecompressedBatchBytes | The most one record batch may decompress to, in bytes, for every codec; also sets a ceiling of `max(1, floor(bytes / 512))` records per batch or per compressed old-format message and one of `max(1, floor(bytes / 256))` record headers per batch. An integer from 1 to 2147483647. A batch past either halts the partition. Not a limit on the memory of the process: see [Decompression bound](#decompression-bound) | `1073741824` _(1 GiB)_ |
| retry                  | See [retry](Configuration.md#default-retry) for more information                                                                                                                                                                                                                                                                                           | `{ retries: 5 }`                 |
| readUncommitted | Configures transactional isolation. The default false selects read_committed and filters aborted transactional records. Set true for read_uncommitted. Committed reads alone do not provide end-to-end exactly-once processing. | `false` |
| maxInFlightRequests | Maximum requests in progress per connection. `null` means unbounded; `0` is rejected. | `5` |
| rackId                 | Configure the "rack" in which the consumer resides to enable [follower fetching](#follower-fetching)                 | `''` _(fetch from the leader always)_ |
| `rackAwareAssignment` | Match replica racks in the local `range` assigner, within range quotas. Other local assigners ignore it; consumer-protocol assignment is server-side. Requires a boolean. | `false` |
| groupInstanceId        | Static membership id (KIP-345). See [Static membership](#static-membership)                                          | `null` _(dynamic membership)_ |
| groupProtocol          | The group membership protocol: `'classic'` or `'consumer'` (KIP-848, Kafka 4.0+). See [Consumer group protocols](#group-protocols) | `'classic'` |
| groupRemoteAssignor    | The server-side assignor to ask the coordinator for, under `groupProtocol: 'consumer'` only. `null` lets the coordinator pick its first configured assignor | `null` _(coordinator's choice)_ |
| enableMetricsPush | Send this client's metrics to a broker that asks for them. Overrides the value given to `new Kafka()`. See [Client Telemetry](ClientTelemetry.md) | `false` |
| telemetryMaxBytes | The most one metrics push may hold, in bytes. An integer from 1 to 1048576. Overrides the value given to `new Kafka()` | `1048576` (1 MiB) |

`allowAutoTopicCreation` defaults to `true` for literal-only consumers. A consumer with a client-side `RegExp` refreshes all topics, suppresses automatic creation on every naming route, and does not auto-create a literal subscribed beside the pattern. This keeps a deleted matched topic absent. A consumer with a broker-side `regex` still asks for its assigned names by name, but never with the creation bit, so a deleted match stays absent there too. The existing `metadataMaxAge` controls refresh eligibility at processing opportunities; blocked handlers can delay discovery. A narrower pattern reduces matching and assignment work, not the size of the all-topics metadata response. Applied configuration, pause and seek state retire only after the matching revision applies. Initial discovery uses ordinary committed offsets; a later addition without known incarnation continuity starts from its reset policy, including a name first discovered later.

As in kafkajs 2.2.4, once a consumer's cached metadata is older than `metadataMaxAge`, its fetch loop waits for the metadata refresh before the next fetch. A broker that stops answering while its connection stays open can therefore pause all fetches of that consumer until the Metadata request times out (`requestTimeout`, 30 s by default). For the next 30 seconds the client asks the brokers that still answer first. Only when none of them can be reached does it reconnect to the silent broker and wait for that attempt to time out. Opening the connection counts against `connectionTimeout`; once it is open, a shorter `requestTimeout` ends the attempt earlier. With `enforceRequestTimeout: false` the Metadata request itself has no time limit, but the consumer still stops waiting for it 200 ms after `requestTimeout`. The client then does not notice that the broker is silent, so a later attempt can ask the same broker and wait again.

The classic session default is 45 seconds. A member that stops heartbeating can therefore be detected up to 15 seconds later than with the previous 30-second default, and a static member can restart within the longer session window. Set `sessionTimeout: 30000` to keep the previous value. `sessionTimeout` and `heartbeatInterval` reject non-integers, zero, negative values, NaN, Infinity and strings; the session also rejects values above 2147483647. `maxPollInterval` and its deprecated rebalanceTimeout alias retain their existing semantics. Under `groupProtocol: 'consumer'`, session and heartbeat settings remain broker-controlled, and explicitly supplying either classic option is rejected.

The kept Fetch wait is `maxWaitTimeInMs: 5000`, and the kept response target is `maxBytes: 10485760`. These values are configuration defaults, not memory measurements. See [memory with large assignments](#large-assignment-memory) for what was measured.

### <a name="large-assignment-memory"></a> Memory with large assignments

`maxBytes` remains 10485760 (10 MiB). It is a response target, not a heap ceiling. An oversized first batch, decompression and concurrent Fetch requests to brokers can exceed it. In a benchmark of 3.0.0-rc.1 (1000 partitions, 200,000 uncompressed messages of 200 bytes, three brokers), peak resident memory was about 445 MB with a target of 10 MiB and 467 MB with 50 MiB. The heap still held after the run was about 72 MB and 145 MB. The whole topic was only about 40 MB, so this does not show the peak for a larger backlog. Size the heap for concurrent responses, decompressed batches and application-held records, and measure the application's actual workload before raising the response target.

## <a name="static-membership"></a> Static membership

By default, a consumer is a **dynamic member** of its group: every time it disconnects (even briefly, e.g. a deploy), it leaves the group and the broker immediately rebalances the remaining members. Setting `groupInstanceId` makes the consumer a **static member** (KIP-345) instead — it keeps its identity and assigned partitions across a restart, as long as it reconnects within `sessionTimeout`.

```javascript
const consumer = kafka.consumer({ groupId: 'my-group', groupInstanceId: 'my-group-consumer-1' })
```

`groupInstanceId` must be unique within the group — think of it as a stable identifier for one deployed instance (one per pod/host), not a value shared across replicas.

Static membership changes two behaviors:

- **`consumer.disconnect()` does not send LeaveGroup.** A static member keeps its slot in the group; the broker only reassigns its partitions once `sessionTimeout` elapses without a heartbeat. This means a rolling restart no longer triggers a rebalance for every replica, at the cost of the group holding those partitions idle until `sessionTimeout` elapses — unless the new instance rejoins under the same `groupInstanceId` first, which takes over immediately (see below). To make a static member leave at once anyway, pass `{ leaveGroup: true }` to `disconnect()` (see [Leaving the group on disconnect](#leaving-the-group)); to bound the delay otherwise, lower `sessionTimeout` for that consumer, or stop passing `groupInstanceId`.
- **A duplicate `groupInstanceId` fences the *existing* member, not the new one.** If a second consumer connects with a `groupInstanceId` already held by a live member, the broker immediately admits the new joiner — rebinding it to the existing assignment, no rebalance — and fences the *incumbent* on its next heartbeat with `FENCED_INSTANCE_ID` (error code 82). In practice: a restarted instance takes over right away, and it is the **old process** that crashes. That old consumer does **not** restart (`CRASH` event payload has `restart: false`, regardless of any `retry.restartOnFailure` callback) — restarting would immediately re-fence into the same loop, since another live member already holds that `groupInstanceId`. This is the expected, healthy path during a rolling restart that briefly runs two instances under the same id; outside of that, it means two processes were misconfigured with the same `groupInstanceId` and one of them needs a different one.

Requires the broker to support JoinGroup v5 / SyncGroup v3 / Heartbeat v3 / LeaveGroup v3 (Kafka 2.4+); this fork's floor is Kafka 4.0+, so this is always available. If a broker somehow negotiates an older JoinGroup version, a one-time warning is logged and static membership is silently inactive (the consumer behaves as a dynamic member).

## <a name="leaving-the-group"></a> Leaving the group on disconnect

By default `consumer.disconnect()` decides for itself how the member leaves its group: a dynamic member leaves; a static member (`groupInstanceId`) keeps its slot, by sending nothing under `'classic'` and the leave-for-now heartbeat (epoch -2) under `'consumer'`. Pass `leaveGroup` to override that for one disconnect (KIP-1092):

```javascript
await consumer.disconnect({ leaveGroup: true }) // hand the partitions over now, even a static member
await consumer.disconnect({ leaveGroup: false }) // do not tell the group, even a dynamic member
```

| `leaveGroup`      | `'classic'`, dynamic | `'classic'`, static                                          | `'consumer'`, dynamic | `'consumer'`, static                                 |
| ----------------- | -------------------- | ------------------------------------------------------------ | --------------------- | ---------------------------------------------------- |
| not set (default) | LeaveGroup           | nothing is sent                                              | leaves (epoch -1)     | leaves for now (epoch -2), the member keeps its slot |
| `true`            | LeaveGroup           | **LeaveGroup**, with the member id and the `groupInstanceId` | leaves (epoch -1)     | **leaves for good (epoch -1)**, the slot is released |
| `false`           | **nothing is sent**  | nothing is sent                                              | **nothing is sent**   | leaves for now (epoch -2), the member keeps its slot |

- **`true` hands the partitions over at once.** The coordinator rebalances as soon as it learns the member is gone. A static member that leaves this way gives up its slot: a restart under the same `groupInstanceId` joins as a new member, so the group rebalances again.
- **`false` is the consequence to know about.** A member that does not tell the group it is leaving is still a member: the group keeps assigning it its partitions, and nobody consumes them, until its session expires (`sessionTimeout` under the classic protocol, the broker's `group.consumer.session.timeout.ms` under the consumer protocol), and the group then rebalances. It suits a member that is about to come back as the same member, which is what a static member is; for a dynamic member it only moves the rebalance to the end of the session. For a static member `false` is what the default already does.
- Graceful stopping waits for eligible running work and the required close callbacks, then attempts eligible final automatic progress before leaving. Classic consumers now have this final attempt; consumer-protocol leave retains its existing one. leaveGroup controls the membership leave, independently of an eligible offset commit. Ownership loss, disabled automatic commits, no group identity, halt bounds or an exhausted timeout can suppress the attempt. A [manual assignment](#manual-assignment) makes no final attempt: when you set `autoCommitInterval` or `autoCommitThreshold`, commit with `commitOffsets` before you stop, or the records since the last commit are delivered again. Under the consumer protocol the consumer still commits what it owns and emits `PARTITIONS_REVOKED`, whatever `leaveGroup` says.
- Stop ends the handlers' API authority at once, before it waits for them. A handler's explicit `commitOffsets()` that is still waiting at that point (for example for the group coordinator) may reject with `CONSUMER_STOPPING`, and there is no promise that it completes. Offsets committed earlier stay committed. A commit made by an authorized close hook may still complete. A commit from outside the handlers that started before the stop may still complete; if it fails after the stop began, it rejects with `CONSUMER_STOPPING`, or with `KafkaJSCommitFailedError` when the membership was lost. The `CONSUMER_STOPPING` carries the failure as its `cause` when one was raised; after a forced close (`disconnect({ timeout: 0 })`), an expired close deadline or an expired `retry.maxTotalTime` it has no `cause`. Either way the commit may already have reached the broker: read the committed offsets before you treat it as not sent. The same holds when the run crashed instead: the crashed run is stopping, and a restart does not retry that commit. A commit that starts after the stop began sends nothing and rejects with `CONSUMER_STOPPING`. A commit that starts while `run()` or a restart after a crash has not finished starting sends nothing and rejects with `KafkaJSNonRetriableError`. `commitOffsets()` never resolves for offsets it did not send; an empty offsets list commits nothing and resolves. If a commit must finish, drain your work and await the commit before you call stop or disconnect.
- Under the consumer protocol, a stop whose member has lost its group coordinator looks it up once before it sends the leave heartbeat. This holds for the cleanup before a crash restart too, which can wait up to `requestTimeout` for the lookup before the consumer restarts. The lookup, with the retries of its FindCoordinator request, ends at the `disconnect({ timeout })` deadline and never later than `requestTimeout` after it starts; when no coordinator is found by then, one warning is logged, nothing is sent and the member is removed when its session expires. When one is found, the leave is written after every commit from outside the handlers that the stop had already accepted and that shared the lookup has settled, so the coordinator does not refuse such a commit as from an unknown member; if that same bound runs out first, the leave is written then. A stop whose coordinator is still known makes no lookup. A classic stop sends no LeaveGroup without a known coordinator.
- After stop is requested, a handler's `heartbeat()` callback resolves without sending; if it needs heartbeats to keep its membership while draining, finish the handler before calling stop or disconnect.
- The first concurrent disconnect controls the entire close, including timeout and leaveGroup. A later call does not renew or shorten it. stop takes no timeout option. After a completed stop there is no membership left for a later disconnect to leave again. A consumer that crashes and restarts always uses the default, except that a classic run ended by group answers it cannot use (see [Membership errors during rebalance](#membership-errors)) leaves the group in its crash cleanup, a static member too.
- A nonobject disconnect argument is ignored, preserving signal-handler compatibility. An object with an invalid timeout rejects with KafkaJSInvalidConfigurationError (invalidConfiguration); invalid leaveGroup retains KafkaJSNonRetriableError. Both reject before stopping. timeout is an integer from 0 to 2147483647 milliseconds; omission keeps natural waiting and zero starts no final commit or leave. `disconnect(true)` does not mean "leave", and `process.on('SIGTERM', consumer.disconnect)` still works.

await consumer.disconnect({timeout:3000,leaveGroup:true}) bounds cleanup for the run captured at entry. At the boundary, client-owned timers, waits and queued unsent work are retired, and old continuations cannot change a replacement run. Application promises are detached if still pending. Operational cleanup of a valid call resolves; invalid options reject before state changes. A commit already transmitted before the boundary can still apply remotely, so read broker offsets before deciding its outcome.

`connect()` or `run()` called while an earlier `disconnect()` or a crashed run's cleanup is still running waits for that close or cleanup to finish, so a late close never disconnects the new connection. A `disconnect({ timeout })` ends that wait at its deadline. A crash cleanup has no deadline of its own: it ends when the crashed run's stop has waited for a handler still running and its brokers have disconnected, and, for a crash forced by a fatal heartbeat deadline, when its loss callback has ended or been retired at the rebalance timeout. A `run()` that waited for a crash cleanup then starts the run, also when `CRASH` reported `restart: false`, and supersedes a pending automatic restart. A `disconnect()` asked during the wait makes the waiting call reject with `CONSUMER_STOPPING`. Calls made from a handler or rebalance callback of the run being closed do not wait, and a `CRASH` listener or `restartOnFailure` runs after the cleanup has finished.

A `disconnect()` made while a crashed run is being cleaned up resolves after that cleanup: the run's stop, its broker disconnects, its `DISCONNECT` event and, for a crash forced by a fatal heartbeat answer's deadline, its loss callback (see [Awaited rebalance listeners](#rebalance-listeners)). It does not wait for `restartOnFailure` or for `CRASH`, and a `disconnect({ timeout })` still ends at its deadline. A crash can also leave a handler running; see [Membership errors during rebalance](#membership-errors).

A classic static member that leaves with `true` sends its member id and its `groupInstanceId`, so the coordinator checks the pair and answers `FENCED_INSTANCE_ID` for a member id that is no longer the instance's current one instead of removing someone else's membership. The Java client sends the member id alone.

## <a name="pause-resume"></a> Pause & Resume

In order to pause and resume consuming from one or more topics, the `Consumer` provides the methods `pause` and `resume`. It also provides the `paused` method to get the list of all paused topics. Note that pausing a topic means that it won't be fetched in the next cycle and subsequent messages within the current batch won't be passed to an `eachMessage` handler. The consumer checks for a pause after each `eachMessage` call settles: a handler that needs the next message to wait must call `pause()` before its returned promise settles, either directly or after an operation it awaits. Work the handler starts but does not await is not ordered against the delivery of the next message. A batch that was already fetched for a partition that is paused before its handler starts (or by a `consumer.start_batch_process` listener) is not delivered, to `eachMessage` or `eachBatch`; after `resume` the consumer continues from the partition's position.

Pausing partitions of a topic that is paused as a whole keeps the whole topic paused; only `resume` of the topic clears it. A pause for a topic outside the subscription is retained until the next subscription lifecycle point. paused() lists only assigned partitions. Pause state survives ordinary eager, cooperative and consumer-protocol rebalances, and is retired when the topic leaves the subscription, the run ends or the topic is recreated. Calling `resume` with a topic that is not paused is also a no-op.

> Note: Calling `resume` or `pause` while the consumer is not running will throw an error. The exception is work that a message handler started, such as the timer in the example below: if the consumer has stopped by then, the call does nothing. If the consumer has restarted, the call applies to the new run, which starts with nothing paused.

resume(), seek(), an applied assignment or routing change, a topic reset and stop wake idle fetchers immediately. maxWaitTimeInMs still defaults to 5000 and continues to bound broker long polling; waking an idle fetcher does not cancel an in-flight Fetch. Admin offset operations release idle local group state after their last overlapping operation, while other holders and pending ledger work continue to protect shared state. A routing change that arrives while a fetcher is preparing its positions is picked up by one retry in the same round; during continuous routing churn a round prepares at most twice, and an idle round whose routing changed returns to the fetch loop instead of sleeping.

Example: A situation where this could be useful is when an external dependency used by the consumer is under too much load. Here we want to `pause` consumption from a topic when this happens, and after a predefined interval we `resume` again:

```javascript
await consumer.connect()
await consumer.subscribe({ topics: ['jobs'] })

await consumer.run({ eachMessage: async ({ topic, message }) => {
    try {
        await sendToDependency(message)
    } catch (e) {
        if (e instanceof TooManyRequestsError) {
            consumer.pause([{ topic }])
            setTimeout(() => consumer.resume([{ topic }]), e.retryAfter * 1000)
        }

        throw e
    }
}})
```

For finer-grained control, specific partitions of topics can also be paused, rather than the whole topic. The ability to pause and resume on a per-partition basis, means it can be used to isolate the consuming (and processing) of messages.

Example: in combination with [consuming messages per partition concurrently](#concurrent-processing), it can prevent having to stop processing all partitions because of a slow process in one of the other partitions.

```javascript
consumer.run({
    partitionsConsumedConcurrently: 3, // Default: 1
    eachMessage: async ({ topic, partition, message }) => {
      // This will be called up to 3 times concurrently
        try {
            await sendToDependency(message)
        } catch (e) {
            if (e instanceof TooManyRequestsError) {
                consumer.pause([{ topic, partitions: [partition] }])
                // Other partitions will keep fetching and processing, until if / when
                // they also get throttled
                setTimeout(() => {
                    consumer.resume([{ topic, partitions: [partition] }])
                    // Other partitions that are paused will continue to be paused
                }, e.retryAfter * 1000)
            }

            throw e
        }
    },
})
```

As a convenience, the `eachMessage` callback provides a `pause` function to pause the specific topic-partition of the message currently being processed.

```javascript
await consumer.connect()
await consumer.subscribe({ topics: ['jobs'] })

await consumer.run({ eachMessage: async ({ topic, message, pause }) => {
    try {
        await sendToDependency(message)
    } catch (e) {
        if (e instanceof TooManyRequestsError) {
            const resumeThisPartition = pause()
            // Other partitions that are paused will continue to be paused
            setTimeout(resumeThisPartition, e.retryAfter * 1000)
        }

        throw e
    }
}})
```

It's possible to access the list of paused topic partitions using the `paused` method.

```javascript
const pausedTopicPartitions = consumer.paused()

for (const topicPartitions of pausedTopicPartitions) {
  const { topic, partitions } = topicPartitions
  console.log({ topic, partitions })
}
```

## <a name="manual-assignment"></a> Manual assignment

Use `await consumer.assign([{ topic, partitions }], options?)` before `run()` to select partitions yourself. A later call replaces the earlier selection. Topics must be nonempty strings and partition lists must be nonempty, contain unique integers from 0 to 2147483647, and exist in refreshed metadata. An invalid replacement leaves the earlier selection usable. Call `stop()` before replacing a running assignment. `assign([])` rejects; use `await consumer.unsubscribe()` to clear it.

Manual assignment sends no group membership requests and starts no heartbeat or poll-membership timer. With a `groupId`, offset reads and commits use simple-consumer identity: generation -1, empty member ID and no instance ID. A broker refusal is returned without joining a group. Other members using that group may cause a simple offset commit to be refused. A lost fetch or commit connection takes the ordinary crash path: `retry.restartOnFailure` decides the restart, and the default restarts on a retriable error.

A consumer that only assigns partitions may omit `groupId`:

```js
const consumer = kafka.consumer({})
await consumer.connect()
await consumer.assign([{ topic: 'events', partitions: [0] }], { offsetReset: 'earliest' })
consumer.seek({ topic: 'events', partition: 0, offset: '12' })
await consumer.run({ eachMessage: async ({ message }) => processEvent(message) })
```

Without a group, automatic commits default to false and explicit `autoCommit: true` rejects. No coordinator, OffsetFetch or OffsetCommit is used, and local offsets are private to this consumer. `subscribe`, `commitOffsets`, `committed`, `describeGroup`, `groupMetadata`, a rebalance listener and `enforceRebalance` require a group and reject with `Consumer groupId must be a non-empty string.` Only omitted or undefined group IDs enable this mode; null, empty and non-string IDs reject at construction.

Subscription and manual assignment are exclusive until `await consumer.unsubscribe()`. Unsubscribe stops a running consumer, clears subscription and manual selection, and keeps its connection. You may then choose either mode again. Stop alone preserves the chosen mode. A manual seek queued before run applies once at the first start and is not replayed after a crash restart. The assignment options use the same `fromBeginning` and `offsetReset` rules as subscribe, including conflicts between explicitly supplied forms.

## <a name="consumer-getters"></a> Assignment, subscription and offsets

`consumer.assignment()` returns a sorted copy of the acquired topic-partitions. It is empty before the first assignment and after stop; a manual consumer acquires its selected partitions when run starts. `consumer.subscription()` returns a sorted copy of subscribed topic names, including current client-regex matches, before or during run and after stop. It is empty for a manual consumer. A broker-regex expression is not a topic name. Changing either returned array does not change the consumer.

`await consumer.position({ topic, partition })` applies pending seek/reset work and returns the next processing or fetch position as a decimal string. It requires a currently acquired partition. A resolved handler offset advances this position by one; a sparse or control offset need not identify a deliverable record. A seek moves position within the same acquisition; a revoke/reacquire, stop, rebuild or topic recreation retires an in-flight position read. While a seek of the partition is queued or its commit is in flight, `position()` waits for it (no timer; its own deadline still applies), and a halt of the partition is reported only once no seek is pending, so a queued seek that repairs it is waited for. Called from a rebalance listener while the consumer stops, it applies and waits for no seek and returns the position as it stands.

`await consumer.committed([{ topic, partition }])` reads stable committed offsets from the broker for this group, including unassigned partitions. It returns `{ topic, partition, offset, metadata }` rows; offset is a decimal string or null when no offset was committed, and metadata is null whenever offset is null; otherwise it preserves the stored string (including the empty string) or null. An empty array returns an empty array without a request. This observation is independent of local position and does not move it. OffsetFetch v8/v9 responses naming another group are refused with `KafkaJSInvariantViolation` naming the requested and returned groups.

If retry.maxTotalTime is set, commitOffsets, committed, position and describeGroup use one deadline captured at public entry. It covers coordinator lookup, connect/authentication, encoding, queueing, response, retry and seek/reset resolution for that call. Expiry raises KafkaJSDeliveryTimeout and refuses late local effects and unsent writes. Unset retains the prior waiting behavior. position remains the next applicable processing/fetch position; committed is a live RequireStable group read. An API timeout does not establish whether an already-transmitted commit applied at the broker.

## <a name="rebalance-listeners"></a> Awaited rebalance listeners

Pass optional `onPartitionsRevoked`, `onPartitionsAssigned` and `onPartitionsLost` functions in `consumer.run({ rebalanceListener })`. Each receives `{ groupId, memberId, generationId, partitions }` and may return a promise. The listener belongs to the run: crash restart retains it; stop followed by run may replace it. A manual consumer rejects listeners.

On an ordinary eager round, revoked runs before joining, including the initial empty assignment. On cooperative and consumer-protocol rounds, admission stops only for revoked partitions; when a revoked callback is registered, their running handlers finish before the eligible final commit and revoked callback. Retained partitions continue. Assignment is visible inside assigned, while added partitions remain held from Fetch and handler admission until that callback completes. Assigned runs for every applied round, including an empty delta. Internal holds are separate from `paused()` and do not invalidate valid running handlers.

Loss fences immediately, without waiting for handlers or committing: from then on the old handlers can no longer resolve or commit. The lost callback runs once for a nonempty lost set (under `groupProtocol: 'consumer'`, a second fence during the recovery repeats it, see [Limitations](#limitations)). Usually it comes after the handlers that are still running have returned, so it cannot be used to abort them. In three cases it is called while they may still run: a cooperative member refuses an invalid assignment; under `groupProtocol: 'consumer'`, the member is fenced while a rebalance is already in progress; and, under the same protocol, a fatal heartbeat answer forces a crash. So do not release something in it that a running handler still uses. If lost is absent, revoked receives that loss instead. Supply an explicit lost callback to avoid running normal offset-saving logic after loss. A stable close calls revoked before its eligible final commit and leave; a lost or in-progress round uses lost. Close logs callback failures and continues cleanup.

Callbacks share the remaining rebalance deadline; each callback does not receive a new timeout. An ordinary exception records the first `KafkaJSRebalanceListenerError`, completes only the still-live transitions, then reaches CRASH and `restartOnFailure` without retrying the callback. Error throws retain the original cause; other throws retain their exact `thrownValue` and an Error cause. Expiry terminates and fences the round rather than publishing an assignment, and then reaches CRASH and `restartOnFailure` too: without that callback the consumer stops for good. Waiting for the handlers of revoked partitions spends the same deadline. External user side effects cannot be cancelled.

Within assigned, await `committed()` to read broker offsets and metadata, then use `seek()` and await `position()` to load an external starting offset before delivery. Within revoked, `position()` reads quiescent next progress. Position is not proof of a durable broker commit. Hook seeks and local resolution do not settle a recreation reset; only the confirmed current-incarnation durable commit does.

Client calls from a settled, expired or retired callback are refused. Valid callbacks can request stop, disconnect or unsubscribe without waiting on their own round; the returned promise settles on the next microtask and does not wait for cleanup completion; an outside caller of the same API waits for the whole shared close. Calling run or subscribe from a hook is rejected. User promises that continue later keep their original authority and cannot mutate a replacement run.

Under `groupProtocol: 'consumer'`, when a fatal heartbeat answer's deadline forces the crash, the loss callback is called without waiting for the old handler, and the crash cleanup waits for that callback: `CRASH` and every `disconnect()` that joins the cleanup come after it settles, or after it is retired, at the rebalance timeout or at an earlier deadline of the first `disconnect({ timeout })`. A `run()` or `connect()` made while that cleanup runs, after a `disconnect()` or with none, starts only once the callback has ended or been retired. A retired callback's own promise may still be pending, and its code may still resume, but its client calls are refused and cannot reach the replacement run. The close waits for this cleanup, not for `restartOnFailure` or the `CRASH` listeners.

`await consumer.enforceRebalance(reason?)` requests a classic revoked rejoin and resolves when accepted. The default reason is `enforced-rebalance`; an explicit request while a round runs is a no-op. Manual and consumer-protocol consumers reject it. Custom assigner protocol metadata is rebuilt for the new join.

Instrumentation events keep their existing timing and payloads and are not awaited callbacks. A group consumer's pre-run seek remains an error; an awaited assigned callback plus seek provides the equivalent. `currentLag` remains available through batch/admin lag recipes, and `max.poll.records` is not an option for push delivery; use byte bounds and eachMessage for one-record handler units.

## <a name="seek"></a> Seek

To move the offset position in a topic/partition the `Consumer` provides the method `seek`. This method has to be called after the consumer is initialized and is running (after consumer#run).

```javascript
await consumer.connect()
await consumer.subscribe({ topics: ['example'] })

// you don't need to await consumer#run
consumer.run({ eachMessage: async ({ topic, message }) => true })
consumer.seek({ topic: 'example', partition: 0, offset: 12384 })
```

Upon seeking to an offset, any messages in active batches are marked as stale and discarded, so that once the seek is applied the next message read for the partition is from the offset sought to (a seek whose commit fails leaves the partition where it was, see `isStale()` under [`eachBatch`](#each-batch)): a batch fetched before the seek is no longer handed to a handler (checked just before the handler is called, after the `consumer.start_batch_process` listeners), `eachMessage` stops before the next message of a batch it is working through, and such a batch can neither resolve nor commit an offset for the partition (see `isStale()` under [`eachBatch`](#each-batch)). A handler already running is not stopped. Make sure to check `isStale()` before processing a message using [the `eachBatch` interface](#each-batch) of `consumer.run`.

The partition must be a number: any other value, such as the string `'0'`, throws `KafkaJSNonRetriableError` before any state changes, also for a manual assignment before `run`.

The offset must be a safe-integer number, a `bigint`, a `Long` (an object whose `value` is a `bigint`) or a string of an optional minus sign and digits, from 0 to 9223372036854775807, or the sentinel `-1` (latest) or `-2` (earliest). Use a string or a `bigint` for offsets above `Number.MAX_SAFE_INTEGER` (9007199254740991): a number above it is refused, because it may already have been rounded. Any other value, such as `NaN`, a fraction, `'1e3'`, `' 12'`, `'0x10'`, `'+5'`, a boolean, an array, `null` or a value above the int64 range, throws `KafkaJSNonRetriableError` (`Invalid offset, expected a long received …`) before any state changes, also for a manual assignment before `run`; any other negative offset throws `Offset must not be a negative number`.

For a concrete offset, the consumer commits the sought offset by default; set [`autoCommit`](#auto-commit) to `false` to disable that commit. A sentinel seek to `'-2'` (earliest) or `'-1'` (latest) instead requests that partition's exact boundary through ListOffsets on the next resolution, independently of `fromBeginning` and `autoCommit`. The following fetch starts at the returned concrete offset. A sentinel seek never commits the negative sentinel. Pending sentinel intent is discarded if ownership is lost or the consumer stops. If the consumer stops before a sentinel's boundary arrives, a pending topic-recreation reset stays owed and the next run applies it.

```javascript
consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, message }) => true
})
// This will now only resolve the previous offset, not commit it
consumer.seek({ topic: 'example', partition: 0, offset: "12384" })
```

After a manual assignment, a seek before run is queued once for the first start. A grouped consumer still requires run before seek; an awaited assigned hook is the group equivalent. A seek of a subscribed partition that is not assigned to the consumer at that moment (before the first assignment, or after a rebalance moved it away) is kept, the latest per partition, and applied before the first delivery once the partition is assigned; it is dropped once its topic is no longer subscribed. A seek still queued when its partition is revoked is dropped with the revocation.

## <a name="halted-partitions"></a> Halted partitions

When a fetched record batch is corrupt or past a decoding bound (a length below the minimum or negative, a magic byte outside 0 to 2, an impossible record count or one above the derived ceiling, more record headers than the header ceiling, a malformed control record, a CRC32C mismatch, or a compressed body that is malformed or past `maxDecompressedBatchBytes`), the consumer delivers the records before it and then **halts that partition**: it is no longer fetched, the other partitions and brokers keep delivering, and `consumer.partition_halted` fires once with `{ groupId, memberId, topic, partition, offset, reason, error, nextOffset?, codec?, limit? }`, where `offset` is the corrupt batch's first offset and `error` is the `KafkaJSCorruptRecordError`. One error is logged with it. Offsets the consumer derives itself (resolved offsets, automatic commits) never move past the batch, because it is never delivered; an offset you commit yourself keeps its ordinary meaning.

Configured commit cadence and graceful close keep the same halt boundary. Eligible resolved records before a corrupt or unreadable batch can be committed automatically, including by the final close attempt; automatic progress does not cross the unreadable batch. A no-offset halt adds no derived position. Caller-supplied explicit offsets retain their existing ownership and halt rules. A failed or unconfirmed final commit does not by itself discharge a recreation reset obligation.

Nothing skips the batch for you. To go on, `consumer.seek` the partition: past the batch to skip it, or at or before it to read it again (it halts again, and the event fires again, if the batch is still corrupt). The event fires when the batch is fetched, before the records ahead of it are processed. A seek made inside the `consumer.partition_halted` listener is applied at the start of the next fetch round, and like any seek it also drops those records if they are not yet processed (`eachMessage` skips them; `eachBatch` does not receive them or, when it already holds them, sees `isStale()` true and cannot resolve or commit them); to keep them, seek once they have been processed. A rebalance that revokes the partition, a recreation of its topic and a restart also clear the halt; a recreated topic never inherits the halt of its previous incarnation. `pause()` and `resume()` do not clear it. An answer fetched before a seek, a reset or a recreation reached the partition never halts it.

A CRC32C mismatch also halts its partition, with reason `checksum` and no `nextOffset`; the other partitions keep delivering (see `checkCrcs` in [Options](#options)).

Old-format (magic 0 or 1) message sets halt the same way. A message whose CRC-32 does not match, a message size below the smallest message, a compressed message that is malformed, past `maxDecompressedBatchBytes`, past the record ceiling or empty, and a compressed message with a corrupt inner message each halt the partition after the messages before them. A compressed message is delivered whole or not at all. For these halts `offset` is the offset of the message (of the compressed message, for a compressed one or anything inside it), and there is no `nextOffset`: to skip it, seek to `offset + 1`.

## <a name="partition-assigners"></a> Built-in partition assigners

`PartitionAssigners` exports four assigners. The default is unchanged: a consumer you create without `partitionAssigners` uses `[PartitionAssigners.roundRobin]`, exactly as before.

The Java client's default list is `[Range, CooperativeSticky]`. Range is eager, so that list does not enable cooperative operation. This client keeps `[PartitionAssigners.roundRobin]`. To enable cooperative operation, use the two deployments in [Cooperative rebalancing, and how to roll it out](#cooperative-rebalancing): first teach every member the cooperative assigner while keeping the eager assigner, then remove the eager assigner only after the first deployment is complete.

| Assigner | Name on the wire | What it does |
| --- | --- | --- |
| `roundRobin` | `RoundRobinAssigner` | The default. Deals every partition of every subscribed topic out to the members in turn. No Java client understands this name, so a group using it is a JavaScript-only group. |
| `range` | `range` | Kafka's `RangeAssignor`: per topic, the partitions are split into contiguous ranges, one per member. Members subscribed to the same few topics tend to get the same partition numbers of each. |
| `sticky` | `sticky` | Kafka's `StickyAssignor`: balances partitions while moving as few of them as possible from their current owners. |
| `cooperativeSticky` | `cooperative-sticky` | Kafka's `CooperativeStickyAssignor` (KIP-429): the same balancing as `sticky`, plus incremental rebalancing — a member keeps the partitions it is not losing instead of giving up everything at the start of each round. |

Every group member receives an encoded assignment, including members that receive no partitions. An assignment containing zero partitions is valid; a missing or zero-length assignment payload is different. The round-robin assigner's protocol name and subscription version remain unchanged. Assignment codecs preserve an explicitly supplied null userdata value and keep the existing empty userdata default when it is omitted.

`range`, `sticky` and `cooperativeSticky` use the same names and the same algorithms as the Java client, so a group can mix this client with Java consumers. Set `rackAwareAssignment: true` to enable rack matching in the `range` assigner when this member is the group leader. It defaults to `false`. Members need `rackId`, and brokers need rack labels in Metadata. Range matches replica racks within its partition quotas and preserves co-partitioning; balance wins when alignment cannot satisfy the quotas. Missing or nonintersecting racks leave partition ownership unchanged. `sticky` and `cooperativeSticky` keep their current rack-blind assignment; `roundRobin` ignores the flag too. A custom assigner receives the additive `rackAware` factory argument and may ignore it. With the flag off, a Java range leader can still match racks while a JavaScript range leader uses plain range, so a mixed group's assignment can differ with its leader. Consumer-protocol groups use the broker's server-side assignor.

When members subscribe to different topics, none of the four gives a member a partition of a topic it does not subscribe to: `roundRobin` skips such members as Java's `RoundRobinAssignor` does, and `sticky` and `cooperativeSticky` never hand a partition back to a previous owner that has left its topic.

```javascript
const { PartitionAssigners: { sticky } } = require('@countly/kafkajs')

kafka.consumer({ groupId: 'my-group', partitionAssigners: [sticky] })
```

### <a name="cooperative-rebalancing"></a> Cooperative rebalancing, and how to roll it out

With the default (eager) rebalancing, every member gives up all of its partitions at the start of a rebalance and gets a new set at the end, so the whole group stops consuming for the length of the round. With cooperative rebalancing a member only gives up the partitions it is actually losing, and keeps consuming the rest throughout.

The protocol is chosen once, when you create the consumer: it is the strongest protocol *every* assigner in your list supports. `cooperativeSticky` supports both, and the other three support only eager — so a list containing any of them is an eager list. That is what makes a safe rollout possible, and it is why turning cooperative rebalancing on takes **two deploys**:

```javascript
const { PartitionAssigners: { roundRobin, cooperativeSticky } } = require('@countly/kafkajs')

// Deploy 1 — every member learns the new assigner. Still eager.
kafka.consumer({ groupId: 'my-group', partitionAssigners: [roundRobin, cooperativeSticky] })

// Deploy 2 — only once every member is running deploy 1. Now cooperative.
kafka.consumer({ groupId: 'my-group', partitionAssigners: [cooperativeSticky] })
```

Every consumer logs one INFO line when you create it, naming the rebalance protocol it selected and the assigners it selected it from, so you can see which of the two deploys a running process is on.

Going straight to deploy 2 splits the group: members still running the old code and members running the new one share no assigner name, and the coordinator rejects the join with `INCONSISTENT_GROUP_PROTOCOL` until the rollout finishes. During deploy 2 the group is briefly mixed — some members computing eagerly, some cooperatively — which is safe, because an eager member's JoinGroup advertises no owned partitions at all — it gives everything up before it rejoins — and the cooperative algorithm never hands a partition to a member that still owns it.

One rebalance chain of a classic cooperative consumer may complete 20 rounds. When members keep taking partitions from each other and a 21st round is required, the run ends with `KafkaJSRebalanceNotConvergedError`, which is retriable: the default `restartOnFailure` restarts the consumer, which rejoins and resumes from the committed offsets, so records processed since the last commit can be delivered again. A custom `restartOnFailure` receives the error itself. An eager classic consumer has no round limit. Its rounds are paced only by their JoinGroup and SyncGroup round trips, and the WARN `Rebalance is still running` is logged when another round is about to start after a multiple of 20 completed rounds.

Classic assignment runs on the group leader. For very large assignments, `groupProtocol: 'consumer'` moves assignment to the broker. The retained large sticky-assignment workload and its measured limits are reported with the performance evidence; an unmeasured optimization is not a sizing guarantee.

## <a name="group-protocols"></a> Consumer group protocols

A consumer group can run on either of two membership protocols. You choose with `groupProtocol`, and the default is unchanged.

| | `'classic'` (default) | `'consumer'` (KIP-848) |
| --- | --- | --- |
| Who computes the assignment | one member, elected leader | the group coordinator |
| How a member learns its assignment | JoinGroup + SyncGroup round trip | its own heartbeats |
| What a rebalance costs the group | every member waits for the round (the whole assignment with an eager assigner, the part it loses with a cooperative one) | nothing group-wide: each member reconciles its own share while the others keep consuming |
| Assigners | your `partitionAssigners` run in the client | the broker's, named by `groupRemoteAssignor` |
| Broker requirement | any supported broker | Kafka 4.0 or newer |

Under `'consumer'` there is no group-wide barrier: the coordinator hands each member a target assignment on a heartbeat response, and the member reconciles towards it one step at a time — giving up what it no longer owns, then acknowledging what it took on. A member that is slow to reconcile delays nobody but itself.

### Turning it on

```javascript
const consumer = kafka.consumer({ groupId: 'my-group', groupProtocol: 'consumer' })
```

### What the broker owns

Under `'consumer'` the coordinator owns the session timeout, the heartbeat interval and the assignment itself. Passing an option that would silently be ignored is an error rather than a surprise, so creating the consumer throws a `KafkaJSNonRetriableError`:

| Configuration | Message |
| --- | --- |
| `sessionTimeout`, `heartbeatInterval` or `partitionAssigners` with `groupProtocol: 'consumer'` | `partitionAssigners, heartbeatInterval, sessionTimeout cannot be set when groupProtocol=consumer` (only the options you actually set are named, in that order) |
| `groupRemoteAssignor` with `groupProtocol: 'classic'` | `groupRemoteAssignor cannot be set when groupProtocol=classic` |
| Any other `groupProtocol` value | `groupProtocol must be one of "classic" or "consumer"` |
| `groupRemoteAssignor` set to something other than a non-empty string | `Argument "groupRemoteAssignor" must be a non-empty string` |

`rebalanceTimeout` and `maxPollInterval` are legal under both protocols and keep their meaning: `maxPollInterval` is your handler deadline, and the rebalance timeout is what the member tells the coordinator it needs to give partitions up.

### Choosing a server-side assignor

```javascript
kafka.consumer({ groupId: 'my-group', groupProtocol: 'consumer', groupRemoteAssignor: 'uniform' })
```

A stock 4.x broker offers `uniform` and `range`. Leave `groupRemoteAssignor` unset (`null`) to let the coordinator pick its first configured assignor. A name the cluster does not offer is a fatal membership error: the consumer crashes and does not restart, because every rejoin would be answered the same way.

A consumer-protocol target can contain a topic ID before its name is available. The client makes one immediate naming attempt when the known subset converges, then retries at metadata refresh opportunities after the fast attempt budget; it does not abandon the ID permanently. Responses from an old target or membership cannot update metadata for a replacement. A leave heartbeat sends member identity with the protocol's no-update defaults for subscription, assignment, rack and assignor fields. The next join sends full state. Connection and coordinator outages are retried without spending the fetch loop's retry budget until recovery, learned membership loss, poll expiry or an explicit stop; the classic session timeout is not a consumer-protocol expiry timer.

### Regex subscriptions

Under `'consumer'` you can hand the coordinator a pattern instead of topic names:

```javascript
await consumer.subscribe({ regex: '^orders-.*', fromBeginning: true })
```

- The pattern is **RE2, not JavaScript**. It is sent verbatim and evaluated by the broker, so what matches is decided by Kafka's dialect, not by `RegExp`. A pattern the broker rejects is a fatal membership error.
- The coordinator holds the pattern and re-evaluates it as topics come and go, so a topic created *after* you subscribe joins the subscription on its own — no client-side metadata poll, no resubscribe.
- One consumer subscribes to names or to a regex, never both: mixing them throws `Subscribe to topics or to a regex, not both`. Under `'classic'` the form itself is rejected, with `A regex subscription requires groupProtocol: 'consumer'`.
- A JavaScript `RegExp` inside `topics` is matched client-side under both protocols and re-evaluated at existing metadata refresh opportunities, not once at `subscribe()` time. Its clones ignore `g` and `y`, and internal topics require an explicit literal name.
- Under `groupProtocol: 'consumer'`, `subscribe({ topics: ['orders'] })` succeeds while `orders` does not exist and automatic topic creation is off; the topic is picked up soon after it is created. Under `'classic'` the same call rejects with `UNKNOWN_TOPIC_OR_PARTITION`.
- Resolved broker-regex names follow the coordinator's current target after it applies. A name no longer in that target is retired unless it is retained by an explicit literal subscription; old applied state remains available through final handlers, eligible commits and revoke work. The client does not interpret the broker's RE2 pattern or add a client-side discovery timer.
- A regex consumer never asks the broker to create a topic: its Metadata requests by name carry no creation bit, whatever `allowAutoTopicCreation` says, so a topic deleted while it matched stays deleted.

### Fencing and loss

Under `'consumer'` the two ways a member can be separated from its partitions stay clearly apart:

- **Fenced, or the poll deadline expired.** The coordinator rejected this member's epoch or id, or your handler took longer than `maxPollInterval`. The member emits [`PARTITIONS_LOST`](InstrumentationEvents.md#consumer) for its **whole** owned set and commits nothing for it: the epoch those offsets were resolved under is gone, so a commit would be rejected anyway. It then rejoins from scratch.
- **Reconciled away.** The coordinator moved some partitions to another member. With `autoCommit: true` the offsets your handlers resolved on those partitions are committed **first**, and then [`PARTITIONS_REVOKED`](InstrumentationEvents.md#consumer) reports them. The partitions you keep are never interrupted.

From the moment a member learns it was fenced, or that its poll deadline expired, it delivers no further record: `eachMessage` stops before the next message and batches already fetched are dropped. An `eachBatch` handler that is already running keeps its batch, but its commits are refused. Whoever owns the partition next, this member included after it rejoins, gets those records again from the last commit. A heartbeat that fails is retried with the client's `retry` backoff, capped at 1 000 ms after jitter as in the Java client. This cap applies to the heartbeat backoff delay; coordinator lookup still uses the cluster's retry policy, and lookup and request duration can make the time between heartbeat requests longer. A join that the coordinator fences again is sent again after that backoff, held to 100 ms – 1 000 ms; the Java client retries it at once. The rebalance timeout of that join counts from the end of the wait, and the wait plus the join's budget is capped at 2 147 483 647 ms, the longest timer delay.

A poll-interval overrun is detected on a heartbeat tick and never while a reconciliation is in flight, so under `'consumer'` detection is bounded by the heartbeat interval the coordinator asked for rather than by one you configured.

### Migrating in either direction

`groupProtocol` is a per-consumer option, so you can move a running group one member at a time, in both directions. The broker converts the group when the first `'consumer'` member joins, and converts it back when the last one leaves and classic members remain. kafkajs 2.2.4 members can stay in the group as classic members. Committed offsets are kept. Check three things first:

- **The cluster feature `group.version` is 1.** New clusters have it. A cluster upgraded from Kafka 3.x gets it when you finalize the upgrade with `kafka-features.sh`. Without it the consumer stops with `CONSUMER_PROTOCOL_UNSUPPORTED`.
- **The broker setting `group.consumer.migration.policy` allows the move.** The default, `bidirectional`, allows both directions.
- **No custom assigner puts `userData` into its assignments.** The broker cannot convert such a group. The built-in assigners do not do this.

| `group.consumer.migration.policy` | A `'consumer'` member joins a running classic group | A classic member joins a running consumer group | The last `'consumer'` member leaves |
| --- | --- | --- | --- |
| `bidirectional` | the group is converted | works | converted back to classic |
| `upgrade` | the group is converted | works | not converted: the partitions of the member that left can stay unread until another member joins |
| `downgrade` | refused | works | converted back to classic |
| `disabled` | refused | refused | not converted |

A refused `'consumer'` member stops with `GROUP_ID_NOT_FOUND`, although the group exists; the error message gives the real reason. A refused classic member stops with `INCONSISTENT_GROUP_PROTOCOL`. Neither restarts on its own. An empty group can always change, so if the move is refused, stop every member and then start them all with the new value.

See also Kafka's [Consumer Rebalance Protocol](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/) page and the [migration guide](MigrationGuide-3-0-0.md).

### Limitations

- **No client-side assigners.** The broker assigns; `partitionAssigners` is rejected, and a custom assigner has no equivalent under this protocol.
- **Rack-aware assignment is the broker's.** Your `rackId` is sent to the coordinator, but rack-aware assignment is still work in progress upstream.
- **Consumer groups only.** `groupProtocol` does not address share groups or streams groups.
- **A second fence during recovery repeats the loss notification.** If the member is fenced a second time while it is recovering from a fence, before the replacement assignment is applied, the partitions of the first assignment are reported again: a second [`PARTITIONS_LOST`](InstrumentationEvents.md#consumer) event and, when a rebalance listener is configured, a second `onPartitionsLost` call (or `onPartitionsRevoked`, when it receives the loss in place of an absent lost callback). Nothing else differs: nothing is committed for those partitions and their records are delivered again from the committed offset. Write lost handlers so that a repeated notification for the same partitions is harmless.
- **Startup waits for a quiet moment.** `consumer.run()` starts fetching only after its first reconciliation chain ends. If a real obligation (an unowned part of the target, or an unapplied subscription change) is still there at every check, the consumer keeps heartbeating and logging `Reconciliation is still running` without delivering records until the changes pause. A consumer already running can keep fetching the partitions it retains during such a chain, unless awaited rebalance callbacks, pauses or a loss of membership hold delivery.
- **No round limit.** Reconciliation runs another round only while the target or the subscription still differs. The wait between two rounds is the heartbeat interval clamped to 100 ms–5 s, plus the time each round takes. A WARN is logged when another round is about to start after a multiple of 20 completed rounds, so a chain that ends on its 20th round is quiet. It never stops or restarts the consumer on a round count.
- **Poll-interval detection during long churn.** The `maxPollInterval` check skips a tick while a reconciliation chain runs, and every round restarts the poll timer, so sustained background churn can hold that check off for as long as the churn lasts.

## <a name="fetch-sessions"></a> Fetch sessions

`fetchSessions` is a boolean consumer option, default `false`. Set `fetchSessions: true` to enable incremental Fetch sessions (KIP-227). A consumer then sends each broker added or changed partitions and removes partitions it no longer wants; the broker may omit unchanged partitions from replies. Setting `fetchSessions: false` keeps full requests. Session availability does not change delivered records or offset semantics. If the broker's session cache is full, the consumer processes the full response and retries session creation through subsequent full requests. The broker option `max.incremental.fetch.session.cache.slots` defaults to 1 000 and is read-only; it is a broker-wide cache limit, not a per-group member count. A stopped consumer closes positive-ID sessions after its fetchers stop, in parallel and best-effort. An explicit disconnect timeout supplies the remaining budget; otherwise this session cleanup is capped at the smaller of requestTimeout and 2 000 ms. A failed session close is logged at debug and does not fail the close.

## <a name="prefetching"></a> Prefetching

`maxPrefetchBatches` is accepted with a value of `0` or `1`, and **is inert in this release**: the fetch loop behaves identically at either value, and a fetcher still sends the next Fetch only after your handlers have finished with the previous response's batches.

```javascript
const consumer = kafka.consumer({ groupId: 'my-group', maxPrefetchBatches: 1 })
```

The one-deep prefetch the option was to control measured +2.45 % throughput against the ≥ +10 % the design required of it, and was withdrawn on that number. The option is kept, and reserved, so a later release can turn the prefetch on without asking you to change your configuration.

Any value other than `0` or `1` is rejected when you create the consumer, with `maxPrefetchBatches must be 0 or 1; deeper prefetch is not supported yet`.

## <a name="custom-partition-assigner"></a> Custom partition assigner

It's possible to configure the strategy the consumer will use to distribute partitions amongst the consumer group. KafkaJS has a round robin assigner configured by default.

assign receives { members, topics, groupTopics, groupTopicMetadata }. topics remains the leader's own subscription. groupTopics is the sorted union of every member's subscription. groupTopicMetadata is a ReadonlyMap from topic name to partition metadata. When the map is present, a missing name has no partitions; consult cluster metadata only when the entire map argument is absent. A leader obtains missing names from one bounded snapshot without adding permanent targets. The leader keeps watching the topics only other members subscribe to: it rereads them, at most once per metadataMaxAge, without creating topics or adding targets, and rejoins through the ordinary stale-assignment path when one gains partitions. A topic error is excluded; leaderless partition IDs remain available to the assigner.

A partition assigner is a function which returns an object with the following interface:

```javascript
const MyPartitionAssigner = ({ cluster }) => ({
    name: 'MyPartitionAssigner',
    version: 1,
    async assign({ members, topics }) {},
    protocol({ topics }) {}
})
```

The method `assign` has to return an assignment plan with partitions per topic. A partition plan consists of a list of `memberId` and `memberAssignment`. The member assignment has to be encoded, use the `MemberAssignment` utility for that. Example:

```javascript
const { AssignerProtocol: { MemberAssignment } } = require('@countly/kafkajs')

const MyPartitionAssigner = ({ cluster }) => ({
    version: 1,
    async assign({ members, topics }) {
        // A fragment: `name` and `protocol` are left out, and `assignment` and
        // `myCustomAssignmentArray` (the member ids) stand for your own result.
        return myCustomAssignmentArray.map(memberId => ({
            memberId,
            memberAssignment: MemberAssignment.encode({
                version: this.version,
                assignment: assignment[memberId],
            })
        }))
    }
})
```

The method `protocol` has to return `name` and `metadata`. Metadata has to be encoded, use the `MemberMetadata` utility for that. Example:

```javascript
const { AssignerProtocol: { MemberMetadata } } = require('@countly/kafkajs')

const MyPartitionAssigner = ({ cluster }) => ({
    name: 'MyPartitionAssigner',
    version: 1,
    protocol({ topics }) {
        return {
            name: this.name,
            metadata: MemberMetadata.encode({
            version: this.version,
            topics,
            }),
        }
    }
})
```

Your `protocol` method will probably look like the example, but it's not implemented by default because extra data can be included as `userData`. Take a look at the `MemberMetadata#encode` for more information.

As of 3.0.0 the object passed to `protocol` carries three more keys beside `topics` — `ownedPartitions` (the partitions this member holds right now), `generationId` and `rackId` — which an assigner that only cares about topics can keep ignoring, exactly as the example above does. Two optional methods go with them, and both may be left out: `supportedProtocols()` returns the rebalance protocols your assigner can take part in (leaving it out means `['eager']`, which is what every 2.2.4 assigner gets), and `onAssignment(assignment, metadata)` is called after every successful rebalance — and with `null` once each time a running classic consumer stops (a static member that stays in the group included; when a `disconnect({ timeout })` deadline prevents the stop from reaching that call, it comes during the next classic run's startup, before its first JoinGroup, and a manual-assignment run in between neither makes nor takes it) and when the member drops its generation after exceeding `maxPollInterval` — if your assigner needs to remember what it was given.

An assigner's `assign()` must return a real `Array` with a valid non-negative integer `length` and own indexed `{ memberId, memberAssignment }` rows where `memberId` is a string and `memberAssignment` is a genuine `Buffer`, a string, or `null`/`undefined` (nullish values normalize to a zero-length `Buffer` so SyncGroup writes valid non-null bytes); any other return value, invalid length, hole or inherited sparse slot, non-object row, non-string `memberId`, unsupported `memberAssignment`, or decoded assignment row naming a `null` topic with partitions throws a `TypeError` before `beforeSync` and before any SyncGroup is sent in both eager and cooperative modes. An assigner that takes part in cooperative rebalancing must write the `ownedPartitions` it is given into a subscription of version 1 or higher; otherwise the group leader cannot see what its members own. Before the leader sends a cooperative plan it reads each member's `ownedPartitions` (a version-0 header and a legacy version-1 subscription ending cleanly after `userData` claim nothing at the ownership gate; any other unreadable shape fails the round before `assign` with a retriable `KafkaJSError` of type `UNREADABLE_MEMBER_SUBSCRIPTION` naming the member, retried with backoff while eager groups remain unaffected). The leader captures its own frozen copy of the returned array and bytes in one ascending indexed pass, so changing the input or the returned rows afterwards changes neither. In cooperative mode it refuses a plan that puts a partition in two members' assignments or that gives a partition to a member that does not report owning it while another member does. To move a partition, leave it out of every assignment this round: its owner revokes it and rejoins, and you assign it in the next round. Withholding is always allowed, and so is keeping a partition with one member that reports owning it. When several members report owning a partition, your assigner chooses which one keeps it; to favour the live owner, rank them by `generationId` (when it is 0 or more) or by your own `userData`, as the built-in `cooperative-sticky` assigner does. The leader does not rank claims, and the built-in assigner follows the same rule with no exemption. The leader reads only the topics and the owned partitions of each subscription, so nothing in `userData`'s contents, `generationId` or the rack can make it refuse a plan. A refused cooperative plan fails the round with a `KafkaJSNonRetriableError` naming the topic, the partition and the members, and no SyncGroup is sent. During a rolling upgrade the client version that leads decides the plan; see [cooperative rebalancing in the migration guide](MigrationGuide-3-0-0.md#consumer).

The example above declares `version: 1`, and its code is still correct as written, but one thing about it changed in 3.0.0: the subscription format is positional, so the version you declare now decides which fields go on the wire. An assigner declaring `version: 1` therefore emits the v1 layout (four more bytes, an empty `ownedPartitions` list). That is harmless between members of this client, and it is what a Java group leader needs in order to read the subscription at all. Declare `version: 0` if your assigner only ever sends topics and `userData`.

Once your assigner is done, add it to the list of assigners. It's important to keep the default assigner there to allow the old consumers to have a common ground with the new consumers when deploying.

```javascript
const { PartitionAssigners: { roundRobin } } = require('@countly/kafkajs')

kafka.consumer({
    groupId: 'my-group',
    partitionAssigners: [
        MyPartitionAssigner,
        roundRobin
    ]
})
```

## <a name="describe-group"></a> Describe group

> **Experimental** - This feature may be removed or changed in new versions of KafkaJS

The `retry.maxTotalTime` deadline for this call is described under [Assignment, subscription and offsets](#consumer-getters).

Returns metadata for the configured consumer group. It is routed exactly as [`admin.describeGroups`](Admin.md#describe-groups) is, so a group running either membership protocol describes itself correctly and both return the same row shape:

```javascript
const data = await consumer.describeGroup()
// {
//  errorCode: 0,
//  errorMessage: null,
//  groupId: 'consumer-group-id-f104efb0e1044702e5f6',
//  members: [
//    {
//      clientHost: '/172.19.0.1',
//      clientId: 'test-3e93246fe1f4efa7380a',
//      memberAssignment: Buffer,
//      memberId: 'test-3e93246fe1f4efa7380a-ff87d06d-5c87-49b8-a1f1-c4f8e3ffe7eb',
//      memberMetadata: Buffer,
//      groupInstanceId: null,
//      rackId: null,
//      memberEpoch: null,
//      assignment: [{ topic: 'topic-a', partitions: [0, 1] }],
//      targetAssignment: null,
//      memberType: null,
//      subscribedTopics: [],
//      subscribedTopicRegex: null,
//    },
//  ],
//  protocol: 'RoundRobinAssigner',
//  protocolType: 'consumer',
//  state: 'Stable',
//  groupType: 'classic',
//  groupEpoch: null,
//  assignmentEpoch: null,
//  assignorName: null,
//  authorizedOperations: null,
// },
```

Under `groupProtocol: 'consumer'` the same call is answered by `ConsumerGroupDescribe`, so `groupType` is `'consumer'`, `groupEpoch`/`assignmentEpoch`/`assignorName` carry the coordinator's values, `protocol` is the server-side assignor's name, and each member carries its `memberEpoch`, `assignment`, `targetAssignment`, `subscribedTopics` and `subscribedTopicRegex`. `authorizedOperations` is `null` unless authorized operations were requested. See [Admin: describe groups](Admin.md#describe-groups) for the full field list.

## Broker client telemetry

Consumer config inherits Kafka's `enableMetricsPush: false` and `telemetryMaxBytes: 1048576`; explicit client values override them. The returned consumer exposes `clientInstanceId({ timeout: 60000 })`, `registerMetricForSubscription(metric)` and `unregisterMetricFromSubscription(identity)`. Connect before an uncached ID call; timeout0 is cached-only.

```js
const consumer = kafka.consumer({ groupId: 'orders', enableMetricsPush: true })
await consumer.connect()
const id = await consumer.clientInstanceId({ timeout: 60000 })
consumer.registerMetricForSubscription({ name: 'com.example.processed.total', type: 'sum', value: 1n })
consumer.unregisterMetricFromSubscription({ name: 'com.example.processed.total' })
await consumer.disconnect({ leaveGroup: false, timeout: 0 })
```

Current rack/group/static-member/member attributes may be disclosed to the configured receiver; no-group mode omits group fields. Stop retains connected telemetry. Crash recovery suspends it, without a final, settling expired ID waits timeout and other pending waits not-connected. Seek, rejoin, topic recreation and reassignment retain UUID. Public disconnect keeps the first deadline, hook/final-commit/leave order and signal callback; telemetry joins concurrently within that budget and never reserves core time. Explicit false disables it. See [Client Telemetry](ClientTelemetry.md) for errors, bounds/losses, disclosure and corrective-reopen conditions.

## <a name="compression"></a> Compression

GZIP, Snappy, LZ4 and ZSTD are built in. LZ4 needs the optional `lz4-napi` dependency, and ZSTD needs Node.js 22.15 or later (23.8 or later on 23.x). A consumer that receives a batch whose codec is missing crashes with `KafkaJSNotImplemented` and does not restart. You can [register your own codec](Producing.md#compression-other).

## <a name="follower-fetching"></a> Follower Fetching

KafkaJS supports "follower fetching", where the consumer tries to fetch data preferentially from a broker in the same "rack", rather than always going to the leader. This can considerably reduce operational costs if data transfer across "racks" is metered. There may also be performance benefits if the network speed between these "racks" is limited.

The meaning of "rack" is very flexible, and can be used to model setups such as data centers, regions/availability zones, or other topologies.

See also [this blog post](https://www.confluent.io/blog/multi-region-data-replication/) for the bigger context.

Rack-aware assignment and follower fetching are separate features. Range's opt-in flag changes which member owns a partition. Follower fetching uses the broker's preferred-read-replica hint and the member's `rackId`; an eligible partition has a leader outside that rack and an online in-rack follower. A partition whose leader is already local need not fetch from a follower. Assignment alignment alone does not prove the next Fetch went to a follower.

A preferred follower is used only while its preference is valid and the replica is not listed in `offlineReplicas`. If that preferred replica is offline, the consumer falls back to the leader. Listing only the leader as offline does not exclude an online preferred follower. A partition with no leader waits for metadata while healthy partitions continue; it does not trigger a group rejoin solely because its leader is missing.

After a leader move, an idle fetcher starts the moved partition in the next round. A fetcher already waiting for a Fetch response starts it when that request completes: at most `maxWaitTimeInMs` plus one round trip. An in-flight Fetch is not cancelled.

The consumer has one fetcher per broker and at most one Fetch in flight per broker. A fetcher waits for its batches to drain before fetching again. There is no separate lower numeric concurrency cap; use `maxBytes` and handler processing to control retained response work.
