---
id: instrumentation-events
title: Instrumentation Events
---

Some operations are instrumented using `EventEmitter`. To receive the events use the method `consumer.on()`, `producer.on()` and `admin.on()`, example:

```javascript
const { HEARTBEAT } = consumer.events
const removeListener = consumer.on(HEARTBEAT, e => console.log(`heartbeat at ${e.timestamp}`))

// Remove the listener by invoking removeListener()
```

Listeners run synchronously, in the code that emits the event, so a slow listener slows the client down. A listener may be an `async` function: nobody awaits it, and a rejection is logged as `Failed to execute listener`. A consumer or share consumer listener's synchronous throw is logged the same way, and the next listener still runs. A producer or admin listener's synchronous throw is not caught by the client (only the cluster's events, REQUEST_TIMEOUT and REQUEST_QUEUE_SIZE are guarded), so such a listener should catch its own errors.

Instrumentation Event:

```javascript
{
  id: <Number>,
  type: <String>,
  timestamp: <Number>,
  payload: <Object>
}
```

## <a name="list"></a> List of available events:

### <a name="consumer"></a> Consumer

| event               | payload                                                                                                                                                                                                       | description |
|---------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| REQUEST             | {`broker`, `clientId`, `correlationId`, `size`, `createdAt`, `sentAt`, `pendingDuration`, `duration`, `apiName`, `apiKey`, `apiVersion`} | Emitted on every network request to a broker |
| CONNECT             |                                                                                                                                                                                                               | Consumer connected to a broker. |
| GROUP_JOIN          | {`groupId`, `memberId`, `leaderId`, `isLeader`, `memberAssignment`, `groupProtocol`, `membershipProtocol`, `rebalanceProtocol`, `duration`}                                                                                                                   | Consumer has joined the group. `rebalanceProtocol` is the protocol this consumer selected from its assigners, `'eager'` or `'cooperative'`. `groupProtocol` is unchanged — still the name of the assignor selected for the group; under the consumer protocol that is the server-side assignor's name once the coordinator has named one, and `''` before then. `membershipProtocol` is the membership protocol this member joined with, `'classic'` or `'consumer'` (the `groupProtocol` **option**). Under `'consumer'` the group has no leader, so `leaderId` is `null`, `isLeader` is `false`, and `rebalanceProtocol` is reported as `'cooperative'`. |
| FETCH_START         | {`nodeId`}                                                                                                                                                                                                          | Starting to fetch messages from brokers. |
| FETCH               | {`numberOfBatches`, `duration`, `nodeId`}                                                                                                                                                                           | Finished fetching messages from the brokers. `numberOfBatches` is always `0`; count batches with END_BATCH_PROCESS. |
| START_BATCH_PROCESS | {`topic`, `partition`, `highWatermark`, `offsetLag`, `offsetLagLow`, `batchSize`, `firstOffset`, `lastOffset`}                                                                                | Starting user processing of a batch of messages. `firstOffset` is `null` for a batch with no record at or after the fetch offset, as after compaction. A batch that a seek made by a synchronous listener of this event makes stale is not handed to the handler; END_BATCH_PROCESS still follows. |
| END_BATCH_PROCESS   | {`topic`, `partition`, `highWatermark`, `offsetLag`, `offsetLagLow`, `batchSize`, `firstOffset`, `lastOffset`, `duration`}                                                                  | Finished processing a batch. This includes user-land processing via `eachMessage`/`eachBatch`. |
| COMMIT_OFFSETS      | {`groupId`, `memberId`, `groupGenerationId`, `groupInstanceId`, `topics`}                                                                                                                                                | Committed offsets. `groupInstanceId` (KIP-345 static membership) is `null` unless the consumer was created with a `groupInstanceId`. Each entry of `topics[].partitions` is `{partition, offset, leaderEpoch}` for an auto-commit, or a commit of resolved offsets (`commitOffsetsIfNecessary()` in `eachBatch`) — `leaderEpoch` is the leader epoch of the record at that offset, and `-1` when no record backs it. There `partition` is a string, as in kafkajs 2.2.4: convert it with `Number(partition)`. There `offset` is a string too. For `consumer.commitOffsets(offsets)`, `offset` is an object, not a string, also when you passed a string, as in kafkajs 2.2.4: read it with `String(offset)`. For `commitOffsetsIfNecessary(offsets)`, `offset` is the string, number or bigint you passed. Both show `partition` as a number and include `leaderEpoch` when supplied. The payload is the request as sent (an automatic commit leaves out the partitions with a seek queued or in flight) and the listener's own copy down to each cell: changing it changes nothing the consumer records. The commit that `consumer.seek` makes emits no event. The commit of a `by_duration` reset position emits one whose entry has no `leaderEpoch`. |
| STOP                |                                                                                                                                                                                                               | Consumer has stopped. |
| DISCONNECT          |                                                                                                                                                                                                               | Consumer has disconnected. |
| CRASH               | {`error`, `groupId`, `restart`}                                                                                                                                                                                      | Consumer has crashed. CRASH fires exactly once for every terminal death of the runner, and `restart` is the decision that was actually taken (whether the consumer will restart itself or stop and exit). `consumer.run()` resolves as soon as the runner starts, so its resolution does **not** mean the consumer is still alive — CRASH is the supervision signal to listen to for that. If your application wants to react to the error, such as by cleanly shutting down resources,</br>restarting the consumer itself, or exiting the process entirely, it should listen to the CRASH event. In a consumer without a group, groupId is explicitly null. Group membership events keep string group IDs and are not emitted by a manual consumer. A no-group consumer emits no group offset-commit event. |
| HEARTBEAT           | {`groupId`, `memberId`, `groupGenerationId`, `groupInstanceId`}                                                                                                                                          | Heartbeat accepted by the coordinator. Fires once per heartbeat the coordinator answered without an error, whether it came from the background heartbeat timer or from the `heartbeat()` callback in your handler. Under `groupProtocol: 'consumer'` it fires once per accepted ConsumerGroupHeartbeat, and `groupGenerationId` carries the member epoch that request went out under. A heartbeat that is refused or gets no answer emits nothing. `groupInstanceId` (KIP-345 static membership) is `null` unless the consumer was created with a `groupInstanceId`. |
| REBALANCING         | {`groupId`, `memberId`, `membershipProtocol`, `reason`}                                                                                                                                                            | Consumer Group has started rebalancing. `membershipProtocol` is `'classic'` or `'consumer'` and is carried by every emit of this event. `reason` is one of `rebalance-in-progress`, `lost`, `poll-interval-exceeded`, `partitions-revoked`, `stale-assignment`, `coordinator-changed`, `assignment-changed` (the coordinator sent this member a different assignment) or `fenced` (the coordinator rejected this member's epoch or id, so it rejoins). The last two occur only under `'consumer'`. `subscription-changed` (the subscription changed) and `enforced-rebalance` (the default text of `enforceRebalance`, which reports any string you give it) also occur. The **first** join of a run emits no REBALANCING at all, so every event you receive describes a rejoin and carries a reason. `memberId` is `null` when the coordinator rejected this member's id (`UNKNOWN_MEMBER_ID`), because the id is dropped before the rejoin is reported. |
| PARTITIONS_ASSIGNED | {`groupId`, `memberId`, `generationId`, `partitions`} | Partitions this member gained in the rebalance that just completed. `partitions` is `[{topic, partitions: number[]}]`. Fires on the default eager path too, where it carries the whole new assignment, and after a round that recovers lost partitions, where it also carries the whole new assignment. |
| PARTITIONS_REVOKED  | {`groupId`, `memberId`, `generationId`, `partitions`} | Partitions this member gave up in the rebalance that just completed, emitted before PARTITIONS_ASSIGNED. On the eager path this is the whole previous assignment. A round that recovers partitions the member LOST emits no PARTITIONS_REVOKED at all — PARTITIONS_LOST has already named them. |
| PARTITIONS_LOST     | {`groupId`, `memberId`, `generationId`, `partitions`} | This member's whole assignment was taken away without a chance to commit — the coordinator invalidated its generation, member id or epoch, or the poll-interval guard fired. `partitions` is the **entire** owned set, and **no commit is issued** for it: the membership those offsets were resolved under is gone. Always emitted before the member rejoins — under `groupProtocol: 'classic'` before the JoinGroup of the recovery round, under `'consumer'` before the joining heartbeat — so in-flight work can be dropped. Contrast PARTITIONS_REVOKED, which is a rebalance or a reconciliation taking partitions away and **is** preceded by a commit when `autoCommit` is on. `memberId` is `null` when the id was the thing the coordinator rejected. |
| PARTITION_HALTED    | {`groupId`, `memberId`, `topic`, `partition`, `offset` (`string | null`), `reason`, `error` (`KafkaJSCorruptRecordError` or `KafkaJSNoOffsetError`), `nextOffset?`, `codec?`, `limit?`} | A Fetch answer held a corrupt record batch or one past a decoding bound, so this partition is no longer fetched. `offset` is the batch's first offset as a decimal string, `reason` is `length`, `magic`, `count`, `control`, `checksum`, `decompressed-size` or `decompression`, and `error` is the `KafkaJSCorruptRecordError`. It fires when the batch is fetched, before the records ahead of it are processed; those records are then delivered, the other partitions keep running, and no offset the consumer resolves or commits on its own passes the batch. Fires once per halt, with one error log. To go on, `consumer.seek` the partition (a seek from this listener works, but like any seek it also drops the records ahead of the batch that are not yet processed: `eachMessage` skips them; `eachBatch` does not receive them or, when it already holds them, sees `isStale()` true and cannot resolve or commit them; a seek whose commit fails leaves the halt in place; past the batch skips it, at or before it reads it again and halts again); a rebalance that revokes the partition, a recreation of its topic or a restart also clears the halt. `nextOffset` is where `consumer.seek` goes to skip the batch; it is present only for a validated batch boundary, and a checksum halt has none. `codec` names the codec of a compressed batch. `limit` is the byte bound or, for a `count` refusal, the record or header ceiling the batch crossed, in records or headers. Each optional field is present only when the error has it. With offsetReset none, the same episode also reports reason no-offset (offset null) or offset-out-of-range (attempted decimal offset or null), and error KafkaJSNoOffsetError. A log truncation found after a leader change is an offset-out-of-range halt at the position, whose error also carries `offset` and `divergingOffset` (the first offset known to diverge, or null). These branches install no client-derived progress. Existing corrupt/decode branches retain decimal batch offsets and optional nextOffset, codec and limit; an eligible valid prefix remains processable and automatically committable up to its boundary. Explicit caller offsets retain ordinary ownership semantics. The stored halt precedes contained event/log delivery and only a current resolution identity can install it. In a consumer without a group, groupId is explicitly null. Group membership events keep string group IDs and are not emitted by a manual consumer. A no-group consumer emits no group offset-commit event. |
| POSITION_CHECK_DELAYED | {`groupId`, `memberId`, `nodeId`, `partitions`, `waitedMs`, `error`} | New in 3.0.1. After a leader change the consumer reads a partition only once the new leader has confirmed its position. This event says that `partitions`, `[{topic, partitions: number[]}]`, still wait for that answer from broker `nodeId` and are not read; the other partitions go on. It fires after 5 seconds of waiting and then once a minute, each time with one warning log. A leader change or rebalance keeps the original wait for a partition this member retains at the same position. `waitedMs` is the longest wait among the listed partitions, and `error` is why the last attempt failed, or `null` while the broker has not answered at all. The consumer keeps asking until it gets an answer, the partition moves to another leader or member, or the consumer stops. |
| POLL_INTERVAL_EXCEEDED | {`groupId`, `memberId`, `generationId`, `maxPollInterval`, `elapsedMs`, `isStatic`} | The handler took longer than `maxPollInterval` to return. `elapsedMs` is the measured gap; `isStatic` says whether this is a static member (`groupInstanceId` is set). Under `groupProtocol: 'classic'` that means no LeaveGroup was sent at all and the member keeps its group slot until the session timeout; under `'consumer'` a leave heartbeat carrying epoch −2 is sent even for a static member. There is no `partitions` field: the partitions lost are exactly what the following PARTITIONS_LOST reports. `memberId` is `null` if this member has not joined successfully yet. The deadline is not evaluated while a rebalance round is in flight: a join the coordinator holds open is not handler time, and the round restarts the deadline when it completes. |
| REQUEST_TIMEOUT     | {`broker`, `clientId`, `correlationId`, `createdAt`, `sentAt`, `pendingDuration`, `apiName`, `apiKey`, `apiVersion`}                                 | Request to a broker has timed out. |
| REQUEST_QUEUE_SIZE  | {`broker`, `clientId`, `queueSize`}                                                                                                                                                      | All requests go through a request queue where concurrency is managed (`maxInflightRequests`). Whenever the size of the queue changes, this event is emitted. |
| HANDLER_WAIT_EXCEEDED | {`groupId`, `memberId`, `inFlightHandlers`, `maxPollInterval`, `waitedMs`} | A stop, or the cleanup after a crash, has waited for running handlers longer than `maxPollInterval`. A rebalance does not emit it: see [Membership errors during rebalance](Consuming.md#membership-errors). It fires once per wait, with one warning log, and the wait goes on: the consumer never abandons a running handler. A stop's wait is cut by the close deadline, if one is set. `groupId` is `undefined` in a consumer without a group. `inFlightHandlers` is how many handlers are still inside `eachMessage`/`eachBatch` at that moment. A wait that ends before `maxPollInterval` emits nothing. |
| RECEIVED_UNSUBSCRIBED_TOPICS | {`groupId`, `generationId`, `memberId`, `assignedTopics`, `topicsSubscribed`, `topicsNotSubscribed`} | Event emitted when some members of your consumer group are subscribed to some topics, and some other members of the group are subscribed to a different set of topics. Emitted under the classic group protocol only. Under the consumer protocol, assigned names outside the round subscription are filtered with a debug message and no event or warning. |
| TOPIC_METADATA_STATUS | {`groupId`, `topic`, `status`, `type`, `code`} | A subscribed or assigned topic's metadata changed. `status: 'unavailable'` (`type: 'UNKNOWN_TOPIC_OR_PARTITION'`, `code: 3`): a refresh no longer finds the topic, or, under `groupProtocol: 'consumer'`, the first add of a topic the coordinator assigned finds it unknown; the other topics keep consuming and the topic is asked for again while it stays a target. A topic pending its first add was never acquired, so it emits no revocation, and a coordinator that stops assigning it ends its state with no event. `status: 'available'` (`type: null`, `code: 0`): a later refresh finds it again; that means the metadata is back, not that records or an assignment arrived. Emitted on change only, with a warning for `unavailable` and an info log for `available`; never for a topic the consumer no longer subscribes to or is no longer assigned while pending. A retry happens at a fetch round once a second has passed since the miss (or `metadataMaxAge`, when shorter); neither is a completion deadline. `groupId` is null in a consumer without a group. See [Deleted subscribed topics](Consuming.md#deleted-topics). |
| AUTHENTICATION_FAILURE | {`broker`, `mechanism`, `errorMessage`} | A broker rejected SASL authentication (`SASL_AUTHENTICATION_FAILED`). `errorMessage` is a fixed description built by the client, such as `SASL PLAIN authentication failed: broker=host:9094 stage=exchange`; it never contains the broker's own text. The broker is then blacked out for `max(authenticationTimeout, 1000ms)` — 10s out of the box, since `authenticationTimeout` defaults to 10000ms — so a (re)authentication attempt against it fails fast with `KafkaJSSASLAuthenticationError` instead of retrying immediately; an already-authenticated connection is unaffected. |
| TOPIC_RECREATED     | {`topic`, `previousTopicId`, `topicId`}                                                    | A subscribed topic came back from a metadata refresh with a different topic id — it was deleted and recreated. The consumer resets the offsets of that topic's partitions it holds and has already read from, once, per its subscription's `fromBeginning`. |
| REBOOTSTRAP         | {`reason`}                                                                                 | The client rebuilt its connections and metadata from the configured broker list (KIP-899/1102). `reason` is `'timeout'` (metadata failed continuously for `metadataRecoveryRebootstrapTriggerMs`), `'required'` (a broker returned `REBOOTSTRAP_REQUIRED`), or `'all-brokers-unavailable'` (every known broker became unreachable). Only fires when `metadataRecoveryStrategy` is `'rebootstrap'` (the default). |
| LOG_TRUNCATION      | {`topic`, `partition`, `offset`, `divergingOffset`, `leaderEpoch`} | The consumer detected that the partition's log diverged from what it had consumed, after a leader change. `offset` is where the consumer was; `divergingOffset` is the first offset known to diverge, where it resumes (`null` when the divergence point could not be determined: the partition then follows its reset policy). Under `none` the partition halts at `offset` instead, known divergence or not, and `consumer.partition_halted` is emitted first. `leaderEpoch` is the epoch the leader answered with, `-1` when it could not determine one. Emitted once the new position, reset or halt is in place, never for an answer that a seek, a reset, a leader change or a revoke of the partition made obsolete; a listener sees the new position, and a seek it makes replaces it. No offset is committed for it. |

Stop and disconnect completion refer to the run captured by that lifecycle operation. Concurrent closes share its cleanup and do not duplicate its completion events. Late callbacks from a retired run cannot publish completion for a replacement. A `connect()` that a close ended before it completed publishes no `consumer.connect` event. A final automatic commit event follows the existing successful sender path; neither a timeout nor the absence of that event proves a transmitted commit absent at the broker. Event names and payload shapes are unchanged.

`run({ rebalanceListener })` is a separate awaited control-flow API. These instrumentation listeners remain best-effort observers: their promises do not hold assignment, their event payloads and timing are unchanged, and assigned events still use their existing nonempty filter. Use the assigned hook to seek before Fetch or delivery; an instrumentation callback cannot provide that barrier.

### <a name="producer"></a> Producer

| event               | payload                                                                                                                                                                                                       | description |
|---------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| REQUEST             | {`broker`, `clientId`, `correlationId`, `size`, `createdAt`, `sentAt`, `pendingDuration`, `duration`, `apiName`, `apiKey`, `apiVersion`} | Emitted on every network request to a broker. |
| CONNECT            |                                                                                                                                                                                                               | Producer connected to a broker. |
| INITIALIZED        |                                                                                                                                                                                                               | An idempotent producer has obtained a producer id — safe to `send()`. Only emitted for idempotent producers (there's nothing to initialize otherwise); fires again after a failed `InitProducerId` self-heals on a later `send()`/`sendBatch()`. |
| DISCONNECT         |                                                                                                                                                                                                               | Producer has disconnected. |
| REQUEST_TIMEOUT    | {`broker`, `clientId`, `correlationId`, `createdAt`, `sentAt`, `pendingDuration`, `apiName`, `apiKey`, `apiVersion`}                                 | Request to a broker has timed out. |
| REQUEST_QUEUE_SIZE | {`broker`, `clientId`, `queueSize`}                                                                                                                                                      | All requests go through a request queue where concurrency is managed (`maxInflightRequests`). Whenever the size of the queue changes, this event is emitted. |
| AUTHENTICATION_FAILURE | {`broker`, `mechanism`, `errorMessage`} | A broker rejected SASL authentication (`SASL_AUTHENTICATION_FAILED`). `errorMessage` is a fixed description built by the client, such as `SASL PLAIN authentication failed: broker=host:9094 stage=exchange`; it never contains the broker's own text. The broker is then blacked out for `max(authenticationTimeout, 1000ms)` — 10s out of the box, since `authenticationTimeout` defaults to 10000ms — so a (re)authentication attempt against it fails fast with `KafkaJSSASLAuthenticationError` instead of retrying immediately; an already-authenticated connection is unaffected. |
| LOCK_TIMEOUT | {`description`, `waiting`, `timeout`} | Never emitted: the producer sends without a per-broker lock, so no producer listener for it is ever called. kafkajs 2.2.4 had such a lock but not this event. The event stays declared and its payload is documented for code that subscribed in an earlier 3.0.0 prerelease. `description` was the broker's address (`host:port`), `waiting` the number of callers still queued (including the one that timed out), `timeout` the configured wait in milliseconds. `KafkaJSLockTimeout` itself is still raised by connection and metadata paths. |
| TOPIC_RECREATED     | {`topic`, `previousTopicId`, `topicId`}                                                    | A topic this producer targets came back from a metadata refresh with a different topic id — it was deleted and recreated. A topic is a target from its first send until the producer forgets it: after `metadataMaxIdle` without a send, or when the cluster no longer serves it, in both cases only while no send holds it. A recreation that happens while a topic is not a target is not reported; the next send targets it under its new id. Observational: this client takes no action of its own. (A consumer additionally resets that topic's offsets once — see the consumer table.) |
| REBOOTSTRAP         | {`reason`}                                                                                 | The client rebuilt its connections and metadata from the configured broker list (KIP-899/1102). `reason` is `'timeout'` (metadata failed continuously for `metadataRecoveryRebootstrapTriggerMs`), `'required'` (a broker returned `REBOOTSTRAP_REQUIRED`), or `'all-brokers-unavailable'` (every known broker became unreachable). Only fires when `metadataRecoveryStrategy` is `'rebootstrap'` (the default). |


### <a name="admin"></a> Admin

| event               | payload                                                                                                                                                                                                       | description |
|---------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| REQUEST             | {`broker`, `clientId`, `correlationId`, `size`, `createdAt`, `sentAt`, `pendingDuration`, `duration`, `apiName`, `apiKey`, `apiVersion`} | Emitted on every network request to a broker. |
| CONNECT            |                                                                                                                                                                                                               | Admin client connected to a broker |
| DISCONNECT         |                                                                                                                                                                                                               | Admin client has disconnected. |
| REQUEST_TIMEOUT    | {`broker`, `clientId`, `correlationId`, `createdAt`, `sentAt`, `pendingDuration`, `apiName`, `apiKey`, `apiVersion`}                                 | Request to a broker has timed out. |
| REQUEST_QUEUE_SIZE | {`broker`, `clientId`, `queueSize`}                                                                                                                                                      | All requests go through a request queue where concurrency is managed (`maxInflightRequests`). Whenever the size of the queue changes, this event is emitted. |
| AUTHENTICATION_FAILURE | {`broker`, `mechanism`, `errorMessage`} | A broker rejected SASL authentication (`SASL_AUTHENTICATION_FAILED`). `errorMessage` is a fixed description built by the client, such as `SASL PLAIN authentication failed: broker=host:9094 stage=exchange`; it never contains the broker's own text. The broker is then blacked out for `max(authenticationTimeout, 1000ms)` — 10s out of the box, since `authenticationTimeout` defaults to 10000ms — so a (re)authentication attempt against it fails fast with `KafkaJSSASLAuthenticationError` instead of retrying immediately; an already-authenticated connection is unaffected. |
| TOPIC_RECREATED     | {`topic`, `previousTopicId`, `topicId`}                                                    | A topic this admin client targets came back from a metadata refresh with a different topic id — it was deleted and recreated. A topic becomes a target when a call needs its partitions (`fetchTopicOffsets`, `fetchTopicOffsetsByTimestamp`, `fetchOffsets` or `fetchOffsetsForGroups` naming the topic without partitions, `resetOffsets`, `describeProducers` without a broker id, `abortTransaction`) and stays one until `deleteTopics` deletes it. A topic that is only described or listed is reported only while it is still cached, that is until the next refresh that does not carry it; after that its recreation is not reported. Observational: this client takes no action of its own. (A consumer additionally resets that topic's offsets once — see the consumer table.) |
| REBOOTSTRAP         | {`reason`}                                                                                 | The client rebuilt its connections and metadata from the configured broker list (KIP-899/1102). `reason` is `'timeout'` (metadata failed continuously for `metadataRecoveryRebootstrapTriggerMs`), `'required'` (a broker returned `REBOOTSTRAP_REQUIRED`), or `'all-brokers-unavailable'` (every known broker became unreachable). Only fires when `metadataRecoveryStrategy` is `'rebootstrap'` (the default). |

### <a name="share-consumer"></a> Share consumer

Each name has the `share_consumer.` prefix. Use the constants on `share.events` with `share.on()`. Sync throws and rejected listener returns are logged and contained. Each event is also published at `kafkajs.<full event name>` through `node:diagnostics_channel`; a diagnostics subscriber exception follows Node's uncaught-exception behavior.

| Constant | Event name | Payload fields |
|---|---|---|
| HEARTBEAT | share_consumer.heartbeat | groupId, memberId, memberEpoch, heartbeatIntervalMs |
| GROUP_JOIN | share_consumer.group_join | groupId, memberId, memberEpoch |
| ASSIGNMENT_CHANGED | share_consumer.assignment_changed | groupId, memberId, memberEpoch, assignment, added, removed |
| FETCH | share_consumer.fetch | nodeId, sessionEpoch, numberOfRecords, numberOfGaps, acknowledgementsPiggybacked, duration |
| ACKNOWLEDGE | share_consumer.acknowledge | topic, partition, firstOffset, lastOffset, type, error |
| SESSION_RESET | share_consumer.session_reset | nodeId, reason, recordsDropped |
| LOCK_EXPIRED | share_consumer.lock_expired | topic, partition, offsets, stage |
| HANDLER_ERROR | share_consumer.handler_error | topic, partition, offsets, error |
| CONNECT | share_consumer.connect | none |
| DISCONNECT | share_consumer.disconnect | none |
| STOP | share_consumer.stop | none |
| CRASH | share_consumer.crash | error, groupId, restart |
| REQUEST | share_consumer.network.request | existing network request schema |
| REQUEST_TIMEOUT | share_consumer.network.request_timeout | existing network request-timeout schema |
| REQUEST_QUEUE_SIZE | share_consumer.network.request_queue_size | existing network queue-size schema |
| AUTHENTICATION_FAILURE | share_consumer.network.authentication_failure | existing network authentication-failure schema |
| TOPIC_RECREATED | share_consumer.cluster.topic_recreated | existing cluster topic-recreated schema |
| REBOOTSTRAP | share_consumer.cluster.rebootstrap | existing cluster rebootstrap schema |

Acknowledgement endpoints are inclusive decimal strings. Terminal homogeneous subsets settle at most once; renew results are nonterminal and can repeat. Error instances carry compact ranges and an optional protocol cause. A null acknowledgement error confirms broker acceptance; a failed or unanswered mutation may remain remotely unknown. Lock-expired and handler-error offsets name delivered records only. No event carries record values or keys.

## <a name="channels"></a> Channels (`node:diagnostics_channel`)

Every event above is also published on [`node:diagnostics_channel`](https://nodejs.org/api/diagnostics_channel.html), on the channel named `kafkajs.` plus the event's name: the consumer's `REQUEST` is on `kafkajs.consumer.network.request`. A library can then observe every client in the process (a metrics layer, a tracer) without holding a reference to any of them. The 45 ordinary channels and 18 share channels exist from the moment the package is loaded, and while a channel has no subscriber and the event has no `on()` listener nothing is allocated and nothing is published.

```javascript
const diagnosticsChannel = require('node:diagnostics_channel')

diagnosticsChannel.subscribe('kafkajs.consumer.end_batch_process', (event) => {
  const { topic, batchSize, duration } = event.payload
  console.log(`${topic}: ${batchSize} messages handled in ${duration} ms`)
})
```

The message is the instrumentation event an `on()` listener receives, the same object: `{ id, type, timestamp, payload }` with `type` set to the event's name, `consumer.end_batch_process` here. When an event has both a subscriber and an `on()` listener, the channel's subscribers run first. Use `diagnosticsChannel.subscribe(name, fn)` to subscribe and `diagnosticsChannel.unsubscribe(name, fn)` to stop.

A subscriber:

- runs synchronously, inside the code that emits the event (the fetch loop, the request queue), so it must return quickly and must not wait on anything;
- must not throw: Node reports an error thrown by a subscriber as an `'uncaughtException'`, which ends the process unless the application handles it;
- must treat the message as read-only: the payload is the object the client built, and some payloads (the group join's) are objects the client goes on using;
- must not retain the message or its payload after it returns: copy what it needs.

A subscriber is process-wide and receives the events of every client in the process. The request events (`network.request`, `network.request_timeout` and `network.request_queue_size`) carry `clientId` and `broker`, and the consumer's group events (`group_join`, `heartbeat`, `commit_offsets`, `rebalancing`, `crash`, the partition events, `poll_interval_exceeded`, `handler_wait_exceeded`, `received_unsubscribed_topics` and `topic_metadata_status`) carry `groupId`; an event such as `consumer.fetch` or `consumer.start_batch_process` carries neither, so two clients in one process cannot be told apart by it.

The payloads are those in the tables above.

### Consumer channels

| channel | event |
|---------|-------|
| `kafkajs.consumer.heartbeat` | `consumer.events.HEARTBEAT` |
| `kafkajs.consumer.log_truncation` | `consumer.events.LOG_TRUNCATION` |
| `kafkajs.consumer.commit_offsets` | `consumer.events.COMMIT_OFFSETS` |
| `kafkajs.consumer.group_join` | `consumer.events.GROUP_JOIN` |
| `kafkajs.consumer.fetch` | `consumer.events.FETCH` |
| `kafkajs.consumer.fetch_start` | `consumer.events.FETCH_START` |
| `kafkajs.consumer.start_batch_process` | `consumer.events.START_BATCH_PROCESS` |
| `kafkajs.consumer.end_batch_process` | `consumer.events.END_BATCH_PROCESS` |
| `kafkajs.consumer.connect` | `consumer.events.CONNECT` |
| `kafkajs.consumer.disconnect` | `consumer.events.DISCONNECT` |
| `kafkajs.consumer.stop` | `consumer.events.STOP` |
| `kafkajs.consumer.crash` | `consumer.events.CRASH` |
| `kafkajs.consumer.rebalancing` | `consumer.events.REBALANCING` |
| `kafkajs.consumer.partitions_assigned` | `consumer.events.PARTITIONS_ASSIGNED` |
| `kafkajs.consumer.partitions_revoked` | `consumer.events.PARTITIONS_REVOKED` |
| `kafkajs.consumer.partitions_lost` | `consumer.events.PARTITIONS_LOST` |
| `kafkajs.consumer.partition_halted` | `consumer.events.PARTITION_HALTED` |
| `kafkajs.consumer.position_check_delayed` | `consumer.events.POSITION_CHECK_DELAYED` |
| `kafkajs.consumer.poll_interval_exceeded` | `consumer.events.POLL_INTERVAL_EXCEEDED` |
| `kafkajs.consumer.handler_wait_exceeded` | `consumer.events.HANDLER_WAIT_EXCEEDED` |
| `kafkajs.consumer.received_unsubscribed_topics` | `consumer.events.RECEIVED_UNSUBSCRIBED_TOPICS` |
| `kafkajs.consumer.topic_metadata_status` | `consumer.events.TOPIC_METADATA_STATUS` |
| `kafkajs.consumer.network.request` | `consumer.events.REQUEST` |
| `kafkajs.consumer.network.request_timeout` | `consumer.events.REQUEST_TIMEOUT` |
| `kafkajs.consumer.network.request_queue_size` | `consumer.events.REQUEST_QUEUE_SIZE` |
| `kafkajs.consumer.network.authentication_failure` | `consumer.events.AUTHENTICATION_FAILURE` |
| `kafkajs.consumer.cluster.topic_recreated` | `consumer.events.TOPIC_RECREATED` |
| `kafkajs.consumer.cluster.rebootstrap` | `consumer.events.REBOOTSTRAP` |

### Producer channels

| channel | event |
|---------|-------|
| `kafkajs.producer.connect` | `producer.events.CONNECT` |
| `kafkajs.producer.initialized` | `producer.events.INITIALIZED` |
| `kafkajs.producer.disconnect` | `producer.events.DISCONNECT` |
| `kafkajs.producer.network.request` | `producer.events.REQUEST` |
| `kafkajs.producer.network.request_timeout` | `producer.events.REQUEST_TIMEOUT` |
| `kafkajs.producer.network.request_queue_size` | `producer.events.REQUEST_QUEUE_SIZE` |
| `kafkajs.producer.network.authentication_failure` | `producer.events.AUTHENTICATION_FAILURE` |
| `kafkajs.producer.network.lock_timeout` | `producer.events.LOCK_TIMEOUT` |
| `kafkajs.producer.cluster.topic_recreated` | `producer.events.TOPIC_RECREATED` |
| `kafkajs.producer.cluster.rebootstrap` | `producer.events.REBOOTSTRAP` |

### Admin channels

| channel | event |
|---------|-------|
| `kafkajs.admin.connect` | `admin.events.CONNECT` |
| `kafkajs.admin.disconnect` | `admin.events.DISCONNECT` |
| `kafkajs.admin.network.request` | `admin.events.REQUEST` |
| `kafkajs.admin.network.request_timeout` | `admin.events.REQUEST_TIMEOUT` |
| `kafkajs.admin.network.request_queue_size` | `admin.events.REQUEST_QUEUE_SIZE` |
| `kafkajs.admin.network.authentication_failure` | `admin.events.AUTHENTICATION_FAILURE` |
| `kafkajs.admin.cluster.topic_recreated` | `admin.events.TOPIC_RECREATED` |
| `kafkajs.admin.cluster.rebootstrap` | `admin.events.REBOOTSTRAP` |

## <a name="metrics"></a> Metrics with prom-client

The channels above are all an application metrics layer needs. (Metrics pushed to the brokers are separate: see [Client Telemetry](ClientTelemetry.md).) This recipe feeds [prom-client](https://www.npmjs.com/package/prom-client) from them: request count and duration per API, consumed messages and handler time per topic, offset commits, group joins and their duration, and consumer crashes. Install `prom-client`, run it once at start-up and expose `await client.register.metrics()` the way the rest of your application does. The recipe also runs unchanged on `@prometheus-io/client`, the package that replaces `prom-client`: only the `require` differs.

```javascript
const diagnosticsChannel = require('node:diagnostics_channel')
const client = require('prom-client')

const requests = new client.Counter({
  name: 'kafkajs_requests_total',
  help: 'Requests sent to brokers',
  labelNames: ['kind', 'client_id', 'api'],
})
const requestSeconds = new client.Histogram({
  name: 'kafkajs_request_duration_seconds',
  help: 'Seconds from sending a request to its answer',
  labelNames: ['kind', 'client_id', 'api'],
})
const consumedMessages = new client.Counter({
  name: 'kafkajs_consumer_messages_total',
  help: 'Messages the consumer handed to its handler',
  labelNames: ['topic'],
})
const batchSeconds = new client.Histogram({
  name: 'kafkajs_consumer_batch_duration_seconds',
  help: 'Seconds the handler took for one batch',
  labelNames: ['topic'],
})
const commits = new client.Counter({
  name: 'kafkajs_consumer_commits_total',
  help: 'Offset commits the consumer sent',
})
const groupJoins = new client.Counter({
  name: 'kafkajs_consumer_group_joins_total',
  help: 'Rounds in which the consumer joined its group, the first one included',
  labelNames: ['protocol'],
})
const groupJoinSeconds = new client.Histogram({
  name: 'kafkajs_consumer_group_join_duration_seconds',
  help: 'Seconds one group join round took',
  labelNames: ['protocol'],
})
const crashes = new client.Counter({
  name: 'kafkajs_consumer_crashes_total',
  help: 'Times the consumer crashed',
  labelNames: ['restart'],
})

// The events carry integer milliseconds; Prometheus counts in seconds.
const seconds = (milliseconds) => milliseconds / 1000
const subscribe = (event, onPayload) =>
  diagnosticsChannel.subscribe(`kafkajs.${event}`, ({ payload }) => onPayload(payload))

for (const kind of ['producer', 'consumer', 'admin']) {
  subscribe(`${kind}.network.request`, ({ clientId, apiName, duration }) => {
    const labels = { kind, client_id: clientId, api: apiName }
    requests.inc(labels)
    requestSeconds.observe(labels, seconds(duration))
  })
}

subscribe('consumer.end_batch_process', ({ topic, batchSize, duration }) => {
  consumedMessages.inc({ topic }, batchSize)
  batchSeconds.observe({ topic }, seconds(duration))
})
subscribe('consumer.commit_offsets', () => commits.inc())
subscribe('consumer.group_join', ({ membershipProtocol, duration }) => {
  groupJoins.inc({ protocol: membershipProtocol })
  groupJoinSeconds.observe({ protocol: membershipProtocol }, seconds(duration))
})
subscribe('consumer.crash', ({ restart }) => crashes.inc({ restart: String(restart) }))
```

What to know before relying on the numbers:

- **Units.** Every duration in a payload is an integer number of milliseconds, taken from `Date.now()` differences, so the recipe divides by 1000. Sub-millisecond requests read as `0`.
- **`acks: 0`.** A Produce request with `acks: 0` has no response: its `network.request` event fires right after the request is written, with `size: 0` and a duration of about `0`. It counts as a request and says nothing about the broker's speed.
- **Answered requests only.** `network.request` fires when a request completes, so a request that timed out or whose socket failed is in neither `kafkajs_requests_total` nor the duration histogram; watch `kafkajs.<kind>.network.request_timeout` for timeouts.
- **`consumer.end_batch_process`** fires once per batch the handler finished, with the number of messages in it as `batchSize`, so the counter is messages handed to `eachMessage` or `eachBatch`, not messages committed. It also fires with `batchSize: 0`, and no handler call, for a batch emptied by control records or aborted transactions; such a batch adds nothing to the message counter and a near-zero observation to the handler-time histogram.
- **Label cardinality.** The labels are the client kind, the `clientId`, the API name, the topic, the membership protocol and whether the consumer restarts. `kind`, `api`, `protocol` and `restart` take a handful of values; `topic` and `clientId` stay bounded only if your application keeps them so, and a regex subscription over a cluster with many topics, or a `clientId` built per process or per request, breaks that. Each new `topic`, and each new `kind`, `clientId` and API combination, adds 15 time series (1 on the counter and 14 on its histogram with the default buckets) that live until the process ends: drop the `topic` label, or map topics onto a fixed set, when you do not control them, and keep `clientId`s stable. Never label by `correlationId`, `memberId`, `broker` or a partition, which are unbounded or churn.
- **One process, one set of counters.** A channel is process-wide, so two `Kafka` instances (or a producer and a consumer) feed the same metrics. `kind` and `client_id` keep their request metrics apart as long as the instances use different `clientId`s; the consumer's own metrics (`consumer.end_batch_process`, `consumer.group_join`) carry no `clientId`, so two consumers in one process add up.
- **A subscriber must not throw.** The recipe's handlers only read documented payload fields; if you add one that can throw, catch inside it.

### What to alert on

The recipe above measures traffic. These signals show that records are not being processed:

| Problem | Signal |
|---|---|
| Any of the problems below, or a cause you did not expect | Growing committed lag. Measure it from outside the consumer with the [committed lag recipe](Admin.md#committed-lag). |
| The consumer stopped for good | `consumer.crash` with `restart: false` |
| One partition stopped, for example at a corrupt batch | `consumer.partition_halted`, once per halt. The group stays `Stable` and the other partitions go on. |
| A partition is not read because its new leader does not confirm the position | `consumer.position_check_delayed`, after 5 seconds and then once a minute. The other partitions go on. |
| A handler is stuck or too slow | `consumer.poll_interval_exceeded`. Outside a rebalance it does not fire while partitions on another broker still make progress, so watch the lag too. |
| A stop waits for a handler that does not return | `consumer.handler_wait_exceeded`, once per wait |
| A subscribed topic was deleted | `consumer.topic_metadata_status` with `status: 'unavailable'` |
| The log lost records after a leader change | `consumer.log_truncation`, except in [these cases](Consuming.md#log-truncation-exceptions) |

Two signals can look healthy while a handler is stuck. `consumer.heartbeat` comes from a timer. `offsetLag` in the batch events changes only when a batch is processed, so it keeps its last value when a partition stops.

### Private numeric observation

Broker telemetry uses a private numeric sink beside successful normal socket connect
and completed response RTT. It adds no public event, diagnostics channel or REQUEST
payload field. It registers no public event listener. Disabled and dedicated
telemetry connections use a null sink. The collector never awaits, serializes or
calls application metric suppliers on this path. Collector failures are contained
without changing a foreground operation's result, rejection or invocation count.

### Broker telemetry and application instrumentation

Broker telemetry is opt-in and independent of public instrumentation and optional OTel. It adds no event, diagnostics channel, REQUEST payload field or public on() signature. Numeric registration stores snapshots; it invokes no callback or SDK. Existing instrumentation remains available with telemetry disabled. See [Client Telemetry](ClientTelemetry.md).
