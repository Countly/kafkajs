# Migrating from kafkajs 2.2.4 to @countly/kafkajs 3.0.0

`@countly/kafkajs` is a drop-in replacement for `kafkajs` 2.2.4 targeting Apache Kafka 4.0+ and
Node.js 22/24/26: the public API and the names of the existing events are the ones 2.2.4 had, apart
from what is listed below, so most applications need no code changes beyond the new package name
and a runtime that meets the floors. The package itself differs from 2.2.4's: it is renamed, only
its documented entry points can be imported, and `import` resolves its own ESM entry. This guide
lists every behavior change a caller might actually notice, grouped by the part of your application
it touches; each item says what changed and what, if anything, to do. The goal is that a change not
listed here did not change observable behavior. Start with **Install and runtime** and
[Rolling out and rolling back](#rolling-out-and-rolling-back), then read the areas you use. If you come from the Java or Go client instead, also read
[Coming from the Java or Go client](#coming-from-the-java-or-go-client).

### Install and runtime

What to change to install the package and run it on a Kafka 4.x cluster.

- **The package is now `@countly/kafkajs`.** Install it in place of `kafkajs` and change every
  `require('kafkajs')` and `import … from 'kafkajs'` to `@countly/kafkajs`. The API behind the name
  is the one 2.2.4 had: everything 2.2.4 exported is still exported under the same name, and the
  additions and changes are listed below. A third-party package that requires
  `kafkajs` itself keeps loading the original package, which is a separate module and shares no
  state with this one. *What to do:* replace the dependency and every import; for a dependency that
  needs `kafkajs`, check whether it can be pointed at this package.

- **Only the documented entry points can be imported (`exports`).** The package's `exports` map
  lists `.` (the CommonJS entry, the ESM entry and the types) and `./package.json`; nothing under
  `src/` can be imported. kafkajs 2.2.4 had no `exports` map, so `require('kafkajs/src/…')` worked
  there; against this package it throws `ERR_PACKAGE_PATH_NOT_EXPORTED`. *What to do:* search your
  code and your test helpers for deep imports of the package (patches of its internals, direct
  uses of `src/` classes) and move them to the public API; if the API has no equivalent, ask for
  one rather than importing a path that is no longer exported.

- **`import` has its own ESM entry.** `import { Kafka } from '@countly/kafkajs'` resolves
  `index.mjs`, which re-exports every named export of the CommonJS entry and the CommonJS module
  itself as `default`; `require('@countly/kafkajs')` resolves `index.js`. Both give the same
  objects, so a class from one passes `instanceof` against the other. *What to do:* nothing for
  CommonJS; ESM code can import any export by name, or take the default. Under 2.2.4, Node's
  CommonJS interop could import only `Kafka`, `PartitionAssigners`, `AssignerProtocol`,
  `Partitioners`, `logLevel` and `CompressionTypes` by name; the error classes,
  `CompressionCodecs` and the other enums were reachable only through the default import, which
  keeps working.

- **Node.js 22 or newer is required.** The package declares `engines.node >=22.0.0` and
  `engines.npm >=10`, where 2.2.4 declared Node `>=14.0.0`, and targets Node 22, 24 and 26.
  *What to do:* run it on Node 22 or newer.

- **Apache Kafka 4.0 or newer is required.** Brokers before 4.0, including every ZooKeeper-mode
  broker, are not supported, and the client no longer implements the request versions Kafka 4.0
  removed ("Request versions below the Kafka 4.0 floors are gone."). *What to do:* upgrade the
  cluster to Kafka 4.0 or newer, which is KRaft-only, before you upgrade the client.

- **The client now identifies itself to brokers as `countly-kafkajs`** (KIP-511), carrying this
  package's version. Operators watching a broker's `clientSoftwareName`/`clientSoftwareVersion`
  metrics or request logs will see this name where kafkajs 2.2.4 previously showed `unknown`.
- **A closed connection's socket is destroyed, not ended.** A connection that closes (a timeout, a replaced or retired broker, `disconnect()`) now calls `socket.destroy()` where 2.2.4 called `socket.end()`. The default socket factory is unaffected. *What to do:* if you pass a custom `socketFactory` that returns a partial `net.Socket`, give it a `destroy()` method.
- **Write IPv6 bootstrap hosts in brackets.** `brokers: ['[::1]:9092']` now works; `'::1:9092'` and an address without a valid port (1 to 65535) fail the first connect with `KafkaJSNonRetriableError` naming the entry's position in the list, not the address text. A host may use only letters, digits, `.`, `_`, `-` and `%` (and `:` inside the brackets of an IPv6 literal), so a URL or an address with user info (`user@host:9092`) is refused before any connection is made. Write an internationalized host name in its ASCII (punycode) form. *What to do:* bracket IPv6 literals and check the host and port of every entry of `brokers`, because every entry is now checked, not only the one in use.

- **Connection readiness timeout.** An omitted `connectionTimeout` now starts at 10000 ms and grows after consecutive physical setup failures at that address, with ±20% jitter, to `connectionTimeoutMax` (30000 ms). A successful ready resets it. A blackholed node therefore takes about 10, 20, 30, 30 and 30 seconds across five attempts, plus reconnect waits, about two minutes in total. A refused or reset connection still fails immediately. *What to do:* set `connectionTimeout: 1000` to restore exactly the old flat timeout value, or set an explicit base alone to another flat value. Setting `connectionTimeoutMax` opts into growth. The wider readiness boundary still applies.
- **The readiness boundary.** The setup timeout covers TCP, TLS, ApiVersions and SASL. A stalled ApiVersions or SASL phase can now fail before `requestTimeout`, and the retriable connection error identifies the phase and node timeout. Every connection, the Fetch connection included, gets this whole budget for its own setup. *What to do:* raise `connectionTimeout` or `connectionTimeoutMax` when successful readiness legitimately needs more time.
- **Reconnect waits.** Failed physical setup at one address delays its next attempt, starting at 50 ms and growing to 1000 ms with ±20% jitter. Other addresses remain independent. *What to do:* use `reconnectBackoff` and `reconnectBackoffMax` to tune this; `reconnectBackoff: 0` disables the wait, and a base alone is flat.
- **Timeout validation.** `connectionTimeout` and `authenticationTimeout` require integral values from 1 to 2147483647; legacy numeric strings are still accepted and converted. Zero, negative, fractional, non-finite, null and invalid types now throw `KafkaJSInvalidConfigurationError` at construction. The new maximum and backoff options accept numbers only; backoff permits zero. Some legacy authentication values and fractional connection values could work before. *What to do:* supply valid integers and a maximum at least its explicit base.
- **`authenticationTimeout`.** The whole SASL exchange, including a token callback or IAM signer, now has a default 10000 ms cap. During broker setup it also fits within the remaining readiness budget. It previously sized the lock and credential blackout without enforcing this cap. *What to do:* raise `authenticationTimeout` for a slower callback or signer; OAuth helpers refresh ahead of time. Expiry is a retriable connection error; a broker credential rejection remains a non-retriable authentication error.

- Connections idle for 9 minutes are closed by default; the next request reconnects. This is below the default broker idle timeout but does not guarantee close ordering or eliminate races. `connectionsMaxIdle: 0` keeps connections open as before.

To use GSSAPI, install `kerberos@7.0.0` yourself. The client loads this optional peer at the first GSSAPI authentication. Provide credentials through `KRB5CCNAME` and `KRB5_CONFIG`; a client keytab through `KRB5_CLIENT_KTNAME` depends on the platform's Kerberos implementation. Ticket acquisition and renewal are the deployment's job. The client runs no `kinit` or subprocess and has no Linux or macOS password option. Existing custom authentication providers retain precedence.

- **Replace a `socketFactory` that is based on the old proxy example.** The proxy example in the kafkajs 2.x documentation, and in the documentation of the release candidates, creates the TLS connection with `new tls.TLSSocket()`, which does not verify the broker's certificate. *What to do:* use the [new example](Configuration.md#proxy-support), and replace the passwords, tokens and keys that your clients logged in with through the old one: they may have been exposed.
- **The client no longer writes to your `sasl` object.** kafkajs 2.2.4 stored its login provider on it, so a copy made after the first login, such as `{ ...sasl, username, password }`, logged in with the credentials of the first. A copy now logs in with its own values, and a frozen object works. The built-in mechanisms read your object once at the start of every login, so a password you change in it is used at the next login. *What to do:* nothing.
- **Some credentials are refused before anything is sent.** PLAIN and AWS-IAM refuse a value that contains a NUL character, and OAUTHBEARER refuses an `authorizationIdentity` that contains the character 0x01, with `KafkaJSSASLAuthenticationError`: these characters separate the fields of the login message. *What to do:* nothing, unless a credential contains one of them; no broker can read such a login correctly.

- **SCRAM server checks.** SCRAM authentication now refuses, before deriving any key, a server-first message whose nonce does not extend the client's (an equal nonce included), whose iteration count is not an integer or is above 1 048 576, or that has a mandatory-extension, unknown or repeated attribute; it compares the server signature in constant time, and a server error attribute fails the exchange without its text. *What to do:* nothing for a Kafka broker, whose credentials allow at most 16 384 iterations. A server that asks for more needs the credential's iteration count lowered; there is no option to relax the checks.

- **ApiVersions v5 checks the cluster and node ids (KIP-1242).** Against Kafka 4.4 brokers, ApiVersions v5 sends the intended cluster and node ids once both are known. A broker reporting `REBOOTSTRAP_REQUIRED` invokes the existing rebootstrap recovery. `metadataRecoveryStrategy: 'none'` disables identity checking and this recovery trigger. Older brokers retain the v4 path: on Kafka 4.0 to 4.3 they refuse the v5 request and the client completes ApiVersions v4, so each new connection, an idle reconnect included, costs one extra round trip. *What to do:* nothing for a cluster whose advertised addresses reach the brokers they name. A deployment that routes a node's advertised address to a different broker now sees `REBOOTSTRAP_REQUIRED` on Kafka 4.4: the client rebootstraps and the operation that opened the connection fails, and a routing that stays wrong rebootstraps again on each later attempt. Fix the routing, set `metadataClusterCheck: false` to stop naming the identity while keeping the other rebootstrap triggers, or set `metadataRecoveryStrategy: 'none'`.

### Rolling out and rolling back

You can replace 2.2.4 instances with 3.0.0 instances one at a time, and go back the same way. Both
versions can work in one consumer group and use the same topics.

1. **Upgrade the brokers first**, to Kafka 4.0 or newer, and test your 2.2.4 clients against them.
2. **Check the producer's ACL.** See "`connect()` can now fail with an authorization error" under
   [Producer](#producer).
3. **Check `retry.retries` on `new Kafka()` and `producer()`.** Remove it, so that the
   [delivery deadline](Producing.md#delivery-timeout) decides when a send gives up, or set
   `retry.maxRetryTime` next to it. With `retries` set, a producer now waits at most 5 seconds
   between the retries of a send, unless you set `maxRetryTime`; 2.2.4 waited up to 30 seconds. The
   same number of retries therefore ends sooner: 8 retries end after about 24 seconds, or about 5.5
   seconds before 3.1.0, where the limit was 1 second. When a broker fails, Kafka can need longer
   than that to choose new leaders, and the sends in flight then fail. Consumers and admin calls
   keep the 2.2.4 defaults for these waits.
4. **Replace the consumers one at a time.** Both versions must use the same partition assigner; their
   default is the same one. Committed offsets and their metadata work in both directions. Set
   `rebalanceTimeout: 60000` on the 3.0.0 consumers while 2.2.4 members remain (see "The rebalance
   timeout default changes from 60 s to 5 minutes.").
5. **Turn on the features below last**, when no 2.2.4 instance is left and you do not plan to go back.

| Feature | What happens with 2.2.4 | Before you go back |
|---|---|---|
| Snappy, LZ4 or ZSTD on a producer | A 2.2.4 consumer without a registered codec stops at the first such record with `KafkaJSNotImplemented`. Starting it again does not help. | Stop sending them, and let every group read past them on 3.0.0. Or register the codec in the 2.2.4 consumers. |
| `partitionAssigners` without `roundRobin` | 2.2.4 has only `roundRobin` built in. The member that joins second is refused with `INCONSISTENT_GROUP_PROTOCOL` and stops. | Deploy `[roundRobin, <the current assigner>]` to every member first. |
| `groupInstanceId` | 2.2.4 cannot take over a static member. After a normal `disconnect()`, nobody reads that member's partitions until `sessionTimeout` (45 s by default). | Stop the member with `disconnect({ leaveGroup: true })`, or remove it with `admin.removeMembersFromConsumerGroup`. |
| `groupProtocol: 'consumer'` | Works in one group with 2.2.4 members if the broker allows the move, as it does by default. | Read [Migrating in either direction](Consuming.md#migrating-in-either-direction). |

A `transactionalId` can also move in both directions. Stop the instance that uses it before you
start its replacement. `connect()` does not fence the old instance: the broker fences it only when
the new one calls `producer.transaction()` for the first time, and until then the old one can still
commit. That call also aborts a transaction the old instance left open. As in any rebalance, a
record that was handled but not committed can be delivered again.

### Producer

- Remove the `kafkajs-snappy` registration to use the built-in codec, or keep it: yours wins. The built-in codec runs on the main thread (no native module), in short slices that yield to the event loop: about 100 MiB/s to decode, 40 MiB/s to encode
- **Delivery deadlines also settle requests that are already on the wire.** `send()` and `sendBatch()` reject at the deadline instead of waiting for a late broker answer. Later work is fenced, and a late answer cannot resolve that send. There is no configuration escape. If the error says `outcome: 'unknown'`, the broker may already have the records and an application resend may duplicate them; `outcome: 'unsent'` is the positive evidence that no attempt carrying those records could have been written. With `enforceRequestTimeout: false`, an outstanding request can still retain its records until its answer or connection failure after the send has rejected.
- If you relied on a send failing soon after a broker problem (the five default attempts nominally accumulate about 9 seconds of backoff, request time on top), set `deliveryTimeout` (at least `linger + requestTimeout`) or `retry: { retries: n }`. Code that matched `KafkaJSNumberOfRetriesExceeded` on a send now also sees `KafkaJSDeliveryTimeout`: match `e.type` or `e.cause`. The general retry defaults, which admin calls use, are unchanged. A consumer now follows the client's `retry.retries` (see [Consumer](#consumer)). A transaction's own requests (InitProducerId at connect and at a transaction's start, `sendOffsets`, `commit` and `abort`) now use the `retry` options you give `new Kafka()` and `producer()`. kafkajs 2.2.4 ignored them there: it retried InitProducerId with the built-in defaults (5 retries, starting at 300 ms), sent `EndTxn` once, and rejected at the first answer to most coordinator errors in `sendOffsets`. If you set a small `retry.retries` on a transactional producer, leave enough attempts for a coordinator that answers `CONCURRENT_TRANSACTIONS` while it finishes the previous transaction: with `retries: 1`, `connect()` gives up after two
- **A send waits less between its retries.** The producer's backoff now starts at 100 ms and is capped at 1 second; in 2.2.4 it started at 300 ms and was capped at 30 seconds. With the default `retries` there is nothing to do: a send is retried until `deliveryTimeout`. If you set `retry.retries` on `new Kafka()` or `producer()`, the backoff starts at 300 ms and is capped at 5 seconds, so the same number now covers a shorter outage: 8 retries last about 24 seconds, where they lasted about a minute in 2.2.4. Before 3.1.0 the 100 ms and 1 second values applied here too, and 8 retries lasted about 5.5 seconds. Kafka can need longer than that to choose a new leader after a broker fails. *What to do:* remove `retries` and let `deliveryTimeout` bound the send, or keep the old waits with `retry: { retries: 8, initialRetryTime: 300, maxRetryTime: 30000 }`
- A producer that sends faster than the cluster accepts used to grow without bound; it now rejects with a retriable error you can back off on. Raise `bufferMemory` (up to `Number.MAX_SAFE_INTEGER`) or `maxBlockMs` if your bursts are larger (with `idempotent: false`, keep `bufferMemory` at or below 128 MiB: see the [request queue limit](#limited-request-queue)). A single `send()` holding more than `bufferMemory` is rejected: split it. Admitted sends are charged at most `bufferMemory`, waiting sends (which keep their records) at most the same again, and each live batch a further 1 024 bytes on top (about 13.6× in the worst case of one empty record per batch, about 3× for records of 1 KiB or more); the bound is a charge, not RSS. **In a transaction, a refused `send()` means the transaction can no longer commit: catch it, `abort()`, and start a new transaction**
- Do not rely on mutating a record you already passed to `send()`. Mutating the bytes of an uncopied `Buffer` still affects what is sent, as in 2.2.4. A view over a resizable `ArrayBuffer` or a growable `SharedArrayBuffer`, and a view over a backing store larger than 16 KiB and more than 16 times the view's length, are copied during the call, once every record of the send has been read; all such views of one send share one copy. Treat records and Buffer bytes as immutable after passing them; pass a separate Buffer containing the same bytes if you need to change your original Buffer.
- A `send()` over about 1 MiB used to travel as one request and fail at the broker or close the connection; it is now split. A rejected split send may have written some of its records: resending it whole can duplicate those. Raise `maxRequestSize` to match the broker's `message.max.bytes` if you raised that. **Inside a transaction a size rejection now makes the transaction abort-only** (as Java's producer does for an `ApiException` from `send`): abort and begin a new one
- `kafka.producer({ maxRequestSize: null })` now throws `KafkaJSInvalidConfigurationError`, like any other `maxRequestSize` that is not an integer in range. kafkajs 2.2.4 had no `maxRequestSize` option and ignored what was passed, `null` included: omit the option (or pass `undefined`) to take the default
- Keyless records now stay on one partition until about `batchSize` bytes have gone to it, then move on, so batches are larger and fewer. With `adaptive: false` (or equal queues) the per-partition spread is even over time, not per record; the default weighs queues (next item) and may favor faster partitions. To keep the previous placement use `createPartitioner: Partitioners.DefaultPartitioner`
- **The default-partitioner warning is gone.** 2.2.4 logged a warning when you set no `createPartitioner`. 3.0.0 does not, and it no longer reads `KAFKAJS_NO_PARTITIONER_WARNING`. *What to do:* nothing; you can remove the variable
- **The default partitioner weighs each partition's queue (adaptive partitioning, KIP-794).** When it picks the next partition for keyless records, a partition with more batches waiting is less likely, so a slow broker's partitions get fewer records, which reduces pressure on the buffer; a full buffer still refuses sends as described above. Keyed records and records with an explicit `partition` are placed as before. *What to do:* nothing; for the previous non-adaptive sticky behavior, pass `createPartitioner: Partitioners.UniformStickyPartitioner({ stickyBytes: 16384, adaptive: false })` with your `batchSize` as `stickyBytes` (16384 is the default `batchSize`)
- **`DefaultPartitioner` and `LegacyPartitioner` restart a topic's round robin after it has had no record without a key for more than 300 000 ms.** They now drop an idle topic's counter, as 2.2.4 never did, so a producer writing to many short-lived topics no longer holds one counter per topic for its life; the topic's next record without a key starts at a new random partition, as a new topic does. A topic that gets such a record less often than every 300 000 ms is spread at random rather than in strict rotation; nothing is dropped while fewer than 64 topics hold a counter. Keyed records and records with an explicit `partition` are unaffected. *What to do:* nothing. See [Default Partitioners](Producing.md#default-partitioners)
- **A producer forgets the metadata of topics it has not produced to, and has no work for, for `metadataMaxIdle` (300 000 ms).** Nothing to change; the first send to a forgotten topic loads its metadata again.
- **Sends no longer wait at the `metadataMaxAge` mark.** When the cached metadata names every topic the producer targets (each topic it has sent to and not yet forgotten after `metadataMaxIdle`), metadata older than `metadataMaxAge` is refreshed in the background while the send uses the known leaders. New partitions of a known topic are picked up after that background refresh, not by the send that noticed the age. Nothing to change; a send to an unknown topic still waits for its metadata.
- **The error for a record without a `value` names the topic and the record's zero-based index.** It reads `Invalid message without value for topic "t" at index 1` and no longer prints the record. It is still a `KafkaJSNonRetriableError`. If you match the full error message, update your match to this format.
- **`acks`, `timeout` and `compression` are read once when `send()` or `sendBatch()` is called, and converted before anything is queued.** A getter on an option runs once. A `valueOf`, `toString` or `Symbol.toPrimitive` of an `acks` or `timeout` runs once; one of a `compression` object runs twice, as the language does for the two things it names (the number hint for the batch header bits, the string hint for the registry key), and the registry is looked up at that key and, only when the key is not the text of the header bits, once more at the text of the bits. Retries and splits use the captured values. KafkaJS 2.2.4 converted the options at every encode and could report a disconnected producer before an invalid encoding option. A send that 2.2.4 completed with a valid wire value keeps that value, except for the alias registered as a different function (below). *What to do:* nothing, unless you pass one of the values below.
- **Producer input and callbacks.** Sends and transactional offset commits read each input field once, at the call. Later edits to the input have no effect. A throwing read rejects the operation before admission, preserving the producer and earlier work. During capture, each `Buffer` gets a private library-owned view over its shared bytes (and small views that pin a large backing store, or whose store is resizable or growable, are copied into one store per send); leave Buffer bytes alone until the send settles. Built-in partitioners use the captured record directly without a per-record copy.
- Custom partitioners receive a frozen shallow copy of each record and its headers and should only return a partition. Calls into the same producer or its transactions from custom partitioners and codecs reject with a non-retriable error. This includes `send()`, `sendBatch()`, `sendOffsets()`, `commit()`, `abort()`, `flush()` and `disconnect()`.
- Built-in codec objects are frozen. Register custom codecs with `CompressionCodecs[type] = factory`. Patching other library objects and using Proxy traps to change the order of input reads are unsupported. Delivery expiry releases resources for an unwritten attempt even if a custom codec's promise remains pending. A custom codec that throws or rejects fails only the batch it was compressing: a native `Error` retains its exact identity when a nontransactional send selects that codec error as its rejection, while any non-Error value (including a Proxy) is normalized into a new `Error` with the original value as `cause` (an earlier sibling error can remain the send's rejection, and inside a transaction the send surfaces a producer-owned wrapper — `KafkaJSTransactionAbortableError` when abort-only, or a fatal typed error such as `KafkaJSApplicationRecoverableError` — whose `cause` carries the codec failure, while arming the transaction rejects the remaining queued batches of that transaction); outside a transaction, the batches that shared its request are sent again in partition order, and the error is never read as a broker answer, whatever its `code`.
- **Send options that never completed a send in 2.2.4 are refused at the call** with `KafkaJSInvalidConfigurationError`; nothing is queued, charged or written, and idempotence stays as it was. A getter or conversion method of your own that throws (on an option or a record's timestamp) rejects the send with that very error, before anything is queued; an object no conversion turns into a primitive is refused with `KafkaJSInvalidConfigurationError`, no `cause`.
  - `acks`: `null`, `false`, an empty or blank string, a bigint, a symbol, `NaN`, a number that is neither an exact zero nor -1 or 1 after truncation toward zero, a non-zero number written as text that rounds to zero (`'1e-9999'`, `'1e-400'`), text that is not a number (`'abc'`, `'0_0'`, `'-0x0'`), and an object whose one conversion gives any of these (`[]`, `[1, 2]`, `{}`, `new Boolean(false)`, `new String('')`, a function, `new Date()`). Only an exact zero means no acknowledgement, so `0.5` and `-0.5`, which truncate to zero, are refused. 2.2.4 wrote the non-numeric and fractional values among these as 0 (or threw at encode) while still waiting for an answer, so the request timed out and was retried with its records written again, then the send rejected. For `2`, `3` and `-2` it wrote the number and the broker refused it with `INVALID_REQUIRED_ACKS` (Kafka 4.0 and 4.4); one above 32767 failed at encode.
  - `timeout`: a bigint, a symbol, and a value outside -2147483648 to 2147483647 before truncation (`2147483647.5`, `Infinity`, `'1e10'`). 2.2.4 threw a `RangeError` or `TypeError` at encode.
  - `compression`: `null`, `true`, `false`, a bigint, a symbol, a value with no codec registered under its key (`9`, `-7`, `1.5`, `' 1'`, `'01'`, `'1.0'`, `''`), 5 to 7 or another value whose batch header bits are 0 or 5 to 7 while a codec is registered under its key (`8` with `CompressionCodecs[8]` set), and an object whose number and text conversions name different codecs (`{ valueOf: () => 2, toString: () => '1' }`, or a number conversion of 1 with a text conversion of `'0'`). A symbol that an object converts to for the registry key is looked up like any key: it works when registered as the same function as the codec of the object's bits. 2.2.4 threw at encode, or wrote a batch whose header named a different codec from the one that compressed it.
- **Zero acknowledgements only from a zero.** `acks` is 0 for the number `0` or `-0`, for text that is a zero literal (`'0'`, `' 0 '`, `'-0'`, `'0.0'`, `'.0'`, `'0e5'`, `'0x0'`, `'0b0'`, `'0o0'`), and for an object whose one conversion gives one of these (`new Number(0)`, `new String('0')`, `[0]`, `{ valueOf: () => 0 }`). Such a send now resolves once its request is written, with no broker answer awaited; in 2.2.4 only a primitive numeric zero did, and the others timed out and were retried. **A `Date` follows its time value**: `new Date(1)` and `new Date(-1)` send 1 and -1 as in 2.2.4, and `new Date(0)` now asks for no acknowledgement and resolves at the write.
- **The selected codec factory is pinned at the call.** Replacing `CompressionCodecs[n]` affects later sends, never batches already formed or their retries, and `send()` never calls a codec factory. A batch of one send never joins a batch or a request of a send that pinned a different codec. A built-in LZ4 or ZSTD codec this platform cannot run is refused at the call with the `KafkaJSNotImplemented` it raised at encode before. **One exception for aliases:** a codec registered under another key is accepted when it is the same function as the codec of the header bits the key converts to (`CompressionCodecs[9] = CompressionCodecs[1]` with `compression: 9` writes gzip, as in 2.2.4), and refused when it is a different function, even one that writes the same format, because the client can tell codecs apart only by the function. Register the alias as the same function, or pass the canonical `CompressionTypes` value. `compression: '0'`, or an object that gives header bits 0 with the number hint (`8` included) and `'0'` with the string hint, with no callable codec registered under `'0'`, sends no compression (2.2.4 threw at encode). A registered codec factory is called with `CompressionCodecs` as `this` when a batch is encoded, as 2.2.4 did. **An `acks` that converts to -1 counts as -1 for idempotence** (`'-1'`, `new Number(-1)`, `-1.5`): it no longer switches off the default idempotence, and no longer fails the check of a producer created with `idempotent: true`, which 2.2.4 made with `!== -1`.
- **Trap, unchanged from 2.2.4:** `timeout: null`, `false`, `''` or `[]` is sent as 0, and `NaN` or a value that does not convert to a number (`'abc'`, `{}`) is also sent as 0; on a replicated topic with `acks: -1` that asks the broker not to wait. Omit `timeout` for the broker default of 30000 ms.
- **A send to a deleted topic may end with a missing-metadata error.** After a producer reconnect or a metadata rebootstrap, a fresh send to an earlier target that the broker has deleted can reject with `KafkaJSNumberOfRetriesExceeded` caused by `KafkaJSMetadataNotLoaded`, where kafkajs 2.2.4 reported `UNKNOWN_TOPIC_OR_PARTITION`. Sends to other topics proceed. Once no send owns the refused target it is dropped, and a later send adds it again and receives its own metadata refusal. Do not rely on every failed send to a deleted topic carrying the broker's topic error.


Producers are idempotent by default and gather sends into batches; each item says what you may
notice and what, if anything, to do.

- **`maxInFlightRequests` defaults to 5, for producers and consumers.** It was unbounded. It is
  Java's `max.in.flight.requests.per.connection`: once five requests are outstanding on a broker
  connection, the next ones queue client-side. The admin client (`kafka.admin()`) gets the same
  default and has no option for it. No ordering guarantee is claimed by this change.
  *What to do:* nothing, unless you relied on unbounded pipelining; `maxInFlightRequests: null`
  restores it (and turns idempotence off for a producer — see the producer items). Any other value
  must be an integer of at least 1. A numeric string, a fraction, `Infinity` and `NaN` worked in
  2.2.4 and now throw `KafkaJSNonRetriableError` when the producer or consumer is created; so do 0
  and negative numbers, with which 2.2.4 never sent a request.

- <a name="limited-request-queue"></a>**Each broker connection has a limited request queue.** In kafkajs 2.2.4 it was unbounded. A
  connection now holds at most 10,000 waiting requests and 128 MiB of waiting request bytes. A
  request that would pass either limit fails at once with a non-retriable
  `KafkaJSNonRetriableError` ("Pending request queue limit exceeded"). There is no option for it.
  A broker throttle now holds requests back for at most 60 seconds.
  *What to do:* nothing, unless you start thousands of admin calls at once (limit how many run
  together) or run a producer with `idempotent: false` and a `bufferMemory` above 128 MiB (keep it
  at or below 128 MiB, or keep idempotence on).

- **A write the socket did not accept in full holds back every later request.** After
  `socket.write()` returns `false`, the connection writes nothing more until the socket emits
  `drain`, whatever `maxInFlightRequests` says, as the Java client does. kafkajs 2.2.4 kept
  writing, so a broker that stopped reading let unsent bytes grow without limit. Node returns
  `false` once the socket's buffer reaches its high-water mark, so this is not only a slow-peer
  case: on a healthy connection every request frame at or above that mark holds the next requests
  back for about one event-loop turn, until the drain that follows. A request that expects no
  answer, such as a `send()` with `acks: 0`, now completes when the connection has taken its
  bytes, not when it is handed to the socket: it keeps its `bufferMemory` until then. If
  `requestTimeout` passes first, or the connection closes while it waits, it fails once with
  `KafkaJSDeliveryTimeout`, `outcome: 'unknown'`, and is not sent again.
  *What to do:* nothing with the built-in sockets. A custom `socketFactory` whose socket returns
  `false` from `write()` must emit `drain` later: a drain that does not come within
  `requestTimeout` closes the connection, as a request timeout does (with
  `enforceRequestTimeout: false`, nothing ends the wait).

- **Produce errors carry per-record detail.** When a matched broker answer identifies at least
  one record of a failed batch, each participating `send()` or `sendBatch()` gets a fresh native
  `KafkaJSProtocolError`. An idempotent delivery timeout around that answer gives each send a
  fresh `KafkaJSDeliveryTimeout` with its own protocol error as the cause. The errors preserve
  `name`, `message`, `type`, `code`, `retriable`, and `category`. The protocol error also
  preserves `topic`, `partition` and the broker's `errorMessage`, including null versus absent.
  The timeout preserves its delivery `outcome`. A cause wrap with matching retriability preserves
  the category. Routing hints stay on the producer's internal error.

  The protocol error has its own `recordErrors` array, created and cached on first read.
  `batchIndex` identifies a position in the batch sent to Kafka. The array follows broker order,
  including duplicate and unresolved indices. Only entries for records owned by this send gain
  `record`, with detached key, value and header bytes as `Buffer`s. The other entries are shared
  and frozen. `record.timestamp` is the decimal string of a truthy supported snapshot timestamp.
  The snapshot normalizes a `Date` or an object with a bigint `value` to a string, so epoch zero
  in either form is `'0'`. Numeric zero, `0n`, a `null` or omitted timestamp and other timestamp
  objects omit `record.timestamp`. An empty string is not a timestamp: `send` refuses it with a
  `KafkaJSInvalidConfigurationError` before the record joins a batch, so no record carries one.

  Whole-request failures, exhausted retries, plain-producer delivery timeouts, ambiguous answers
  and other failures that cannot be attributed keep the existing error or retry/deadline wrapper
  and raw entries. The transaction's armed error also keeps its identity. Failure selection and
  the scope of the failed batch stay the same.

  *What to do:* Treat `stack` as lazily formatted diagnostic text with unspecified frames.
  If you match stack text, switch to the error class, `type`, `code` or `category`. Each fresh
  error has its own construction stack.

- **The producer follows leader hints.** When a produce request fails with a leadership error, a
  Kafka 4.x broker also names the node that now leads the partition and, where the client may not
  know it, that node's address. The producer now applies both before its next attempt, so the retry
  goes straight to the new leader instead of routing to the old one until the metadata refresh
  finishes. Each partition's batch settles on its own answer: a batch that succeeded is resolved
  and never sent again, so a hint cannot make records that were already acknowledged go out twice,
  and only a batch that failed with a retriable error is retried (a request that failed as a whole
  retries every batch it carried). The hint changes where the retry goes, not when: the backoff and
  each batch's sequence number are unchanged.

- **`kafka.producer()` is idempotent by default.** Every send requires `acks: -1` and the
  producer allocates a producer id at `connect()`. Delivery retries default to 2147483647,
  bounded by the delivery deadline (120000 ms unless configured). An explicit `retry.retries`
  is honoured per partition (the retry items below). `producer.isIdempotent()` reports
  `false` after a configuration turned idempotence off (the `maxInFlightRequests` and `retries`
  items below).
  *What to do:* producers are idempotent unless you pass `idempotent: false`. If you relied on
  `acks: 1` or `acks: 0`, either keep passing it — the producer then logs a warning once and runs
  non-idempotent — or pass `idempotent: false` explicitly. `idempotent: false` drops the producer
  id and the sequence numbers; it does not restore 2.2.4's send path, which every producer shares
  (the accumulator and per-partition retry items below). If you check `producer.isIdempotent()`,
  read it after `connect()`.
  An idempotent producer keeps one batch of each partition in flight at a time by default. 2.2.4's
  default, non-idempotent producer sent every `send()` as its own request, so concurrent sends to one
  partition could all be in flight together; now one busy partition carries at most one batch,
  up to `batchSize` (16384 bytes by default), per round trip, and a backlog above that fills
  `bufferMemory` until sends reject with `KafkaJSBufferExhaustedError`. If one hot partition
  needs more, raise `batchSize` (and `bufferMemory`), pass arrays of messages per `send()`,
  spread the records over more partitions or, from 3.2.0, set `maxInFlightPerPartition`: see "Running
  at high throughput" in the producing guide.
  At the default `linger` of 0, an awaited single `send()` of an idempotent producer takes about 2 % longer
  (about 30 µs on a 1.5 ms send) than with `idempotent: false`, which removes that cost and gives
  up the protection against duplicates and reordering on retry.

- **An idempotent producer's sequence state is bounded.** When the producer holds partitions
  with nothing queued or in flight and no batch numbered for more than 300 s, it bumps its epoch
  locally and forgets them; every other partition restarts at sequence 0, a busy one after its
  batches in flight finish under the old epoch. It looks after as many new partition entries as
  it held at its last check (at least 10000), and every 300 s while it holds more than 10000; a
  steady set of partitions of any size never moves the epoch. The producer epoch you see in logs
  and broker state therefore moves without an error. A transactional producer on transaction
  version 1 re-initializes its producer id at `transaction()` start under the same rule, one
  extra InitProducerId, retried like any owed epoch bump. If it still fails, that
  `transaction()` call rejects with the error and the next call tries again. kafkajs 2.2.4 kept
  the sequence of every partition an idempotent producer ever wrote. *What to do:* treat a
  rejected `transaction()` as retriable, as for a failed coordinator lookup; monitoring that
  alerts on an epoch change should expect one after a partition goes quiet for 300 s, at the next
  check.

- **`idempotent: true` plus `acks` 0 or 1 still throws, with a new class.** The error is now
  `KafkaJSInvalidConfigurationError`, still a `KafkaJSNonRetriableError`, with the same message.
  *What to do:* catch blocks keying on `KafkaJSNonRetriableError` are unaffected; the new class is
  a subclass.

- **`maxInFlightRequests` above 5, or `null`, disables idempotence — or throws if you asked for
  it.** A producer that never mentioned `idempotent` keeps working and logs one warning; a
  producer created with `idempotent: true` and more than 5 in-flight requests now throws at
  construction. *What to do:* if you pass `maxInFlightRequests: null` or a value above 5 and want
  idempotence, lower it to 5 or less; otherwise nothing to do — the producer runs non-idempotent
  and says so once in the log. With `idempotent: true` the combination is
  rejected, as it is in the Java client.

- **`connect()` can now fail with an authorization error** on a cluster that grants the
  principal neither `IDEMPOTENT_WRITE` nor, from Kafka 2.8, `WRITE` on any topic, because an
  idempotent producer issues `InitProducerId` there. *What to do:* grant the ACL, or create the
  producer with `idempotent: false`. The error names both remedies. It is a
  `KafkaJSInvalidConfigurationError` (`category` `'invalidConfiguration'`) whose `cause` is the
  broker's `KafkaJSProtocolError`; code that matched `error.type === 'CLUSTER_AUTHORIZATION_FAILED'`
  reads `error.cause.type`, or `error.category`, instead.

- **`retry: { retries: 0 }` disables idempotence — or throws if you asked for it.** A producer
  that never mentioned `idempotent` keeps its fail-fast configuration and logs one warning;
  `idempotent: true` (or a `transactionalId`) with `retries: 0` throws at construction. That
  throw is a `KafkaJSInvalidConfigurationError` — a `KafkaJSNonRetriableError` subclass, where 2.2.4
  threw `KafkaJSNonRetriableError` itself — with the message
  `Idempotent producer must allow retries to protect against transient errors`. A producer that
  is still idempotent with `retries` between 1 and 4 logs the "limiting retries may invalidate EoS
  guarantees" warning — new for a producer that did not pass `idempotent: true`, since 2.2.4
  logged it only for one that did. *What to do:* nothing for a fail-fast producer: it still sends
  each partition once, without retrying, and says once in the log that idempotence is off. If
  you want idempotence with `retries: 0`, you cannot have it — raise `retries`.

- **A `transactionalId` implies `idempotent: true` explicitly.** A transactional producer never
  downgrades: an `acks`, `maxInFlightRequests` or `retries` conflict throws rather than silently
  turning idempotence off. *What to do:* if you create a transactional producer with
  `maxInFlightRequests: 1` (a common 2.2.4 work-around) nothing changes — it is below the cap.
  `maxInFlightRequests: null` on a transactional producer now throws; drop it. A transactional
  producer's own `send()` with `acks` 0 or 1 now throws: send with `acks: -1`, or use a separate
  non-transactional producer for those sends.

- **The producer's per-broker lock is gone.** An idempotent or transactional producer used to
  send one request at a time to each broker, behind a mutex that rejected with
  `KafkaJSLockTimeout` after 65.5 s. Batches of
  different partitions are now pipelined, up to 5 requests per broker (fewer when the
  connection's `maxInFlightRequests` is lower); within one partition a batch by default waits for
  the previous one's answer, which keeps the partition in order. A busy partition gathers the records
  of several sends into each batch while it waits (the accumulator, below). The
  `producer.events.LOCK_TIMEOUT` event is declared but never emitted; kafkajs 2.2.4 did not have it.
  The error class stays exported: a `send()`
  registering its topics with the cluster, and connecting to a broker, can still raise
  `KafkaJSLockTimeout`.
  *What to do:* keep any `catch` that matches `KafkaJSLockTimeout` by name. `maxInFlightRequests: 1` on a
  transactional producer is no longer needed and now costs throughput.

- **A failed send no longer cancels the partitions that were still going, and `retry.retries` is
  now per partition batch** on an idempotent producer (the default). In 2.2.4 one non-retriable
  error bailed the whole `send()` and no further partition was written; now each topic-partition
  is retried and fails on its own, so a rejecting `send()` may have written the partitions whose
  batches succeeded, and a multi-partition send can take up to `retries` attempts per partition
  before it gives up. The promise still settles once — after every batch has settled — and still
  rejects with one error: the first one any of its batches failed with.
  *What to do:* if you depended on a rejected `send()` meaning "nothing after the failure was
  written", check which partitions it wrote: no setting restores the all-or-nothing bail, since an
  `idempotent: false` producer now settles each partition on its own too (below). If you tune
  `retry.retries` for worst-case latency, budget it per partition of a send rather than per call.

- **An `idempotent: false` producer settles and retries each partition on its own, too.** In
  2.2.4 a `send()` was retried as a whole call: a failed request was sent again with every
  partition it carried, written ones included, and an error that is not retriable bailed the call.
  Now each partition's batch settles on its own answer, as in the Java client: one written
  resolves at once and is never sent again, so a retriable error on one partition no longer writes
  the others twice; one refused with an error that is not retriable rejects alone; and only the
  partitions whose answer was retriable go out again, within one `retry.retries` budget shared by
  the partitions that went out together; a topic or broker that cannot be looked up holds back
  only its own partitions, a single partition without a leader is looked up alone so its
  siblings are produced, and the slowest broker of an attempt paces the next one. Sends to
  different partitions that shared a request no longer share each other's failure, and a rejected
  `send()` may have written its other partitions. Records are assigned to partitions once, before they are sent, under a retry budget
  of their own, so waiting for a topic's metadata no longer spends the send's retries.
  *What to do:* nothing, unless you relied on a rejected `send()` writing nothing: check the
  partitions it wrote. `retry: { retries: 0 }` still sends each partition once.

- **`send()`/`sendBatch()` resolve their `RecordMetadata[]` in a different order** on every
  producer, idempotent or not: sorted by topic name, then partition ascending. 2.2.4's order was
  grouped by the broker that led each partition, in the order the call listed its topics — an
  artifact of how the request was split, not a documented contract — so a multi-broker send, or a
  send listing its topics out of name order, returns the same entries in a different sequence.
  Every entry still carries `topicName` and `partition`; sorting changes no request.
  *What to do:* match results by `topicName`/`partition` rather than by array index. A
  single-partition send is unaffected; so is any caller that already reads the fields.

- **Sends made in the same turn of the event loop are merged into one request.** The accumulator
  is on for every producer, idempotent or not, with `linger` 0 (the Java client's is 5 ms) and
  `batchSize` 16384 bytes of keys and values. In 2.2.4 every `send()` and `sendBatch()` was its own
  request; now a lone `send()` leaves at once, with no timer, but the records of sends made in the
  same turn to one topic-partition share a batch, a batch goes out once it reaches `batchSize`, and
  one `send()` or `sendBatch()` usually makes one Produce request per broker: its records that
  join a batch an earlier send began leave with that batch, so one call can reach a broker in two
  requests. On an idempotent producer a partition's next batch also keeps gathering sends while
  the batch before it waits for its answer.
  *What to do:* nothing for most code; an awaited `send()` takes one round trip, as in 2.2.4. To
  batch more under many independent callers that send to the same partitions, pass a `linger`
  above 0 (for example `linger: 5`): a batch then waits up to that long for more records, so a lone
  send takes up to `linger` ms longer, and an explicit `deliveryTimeout` must be at least
  `linger + requestTimeout`.
  No setting restores one request per `send()`; the Java client has none either.

- **Sends to one topic-partition can share a batch, and then succeed or fail together.** A batch
  is one unit on the wire: when the broker rejects it, every send whose records it carries rejects
  with that error, and when it is written, every one of them resolves — each with the
  `baseOffset` of its own first record.
  *What to do:* treat a rejected send as before. If a topic's `max.message.bytes` is below 1 MiB,
  set the producer's `maxRequestSize` to that limit or lower; it applies to every topic of that
  producer. Without it, many small records sent at the same time can merge into a batch the broker
  refuses for its size, and every send in that batch rejects with `MESSAGE_TOO_LARGE`, although
  each record alone would fit. 2.2.4 stored them, because each `send()` was its own request. A low
  `batchSize` is not enough: it counts only keys and values, not headers or the bytes that frame
  each record. The Java client splits a refused batch and sends it again; this client does not.

- **A record that cannot be encoded rejects its own send with `KafkaJSInvalidConfigurationError`**
  (`category` `'invalidConfiguration'`), before it joins a batch, instead of a `TypeError` failing
  every send of its request. A key, value or header value must be a string, a `Buffer` or `null`
  (header values: not `null`), and a timestamp must hold an integer — a number, a numeric string,
  a `Date`, a `BigInt` or a `Long`. Inside a transaction a send refused at the call leaves the
  transaction as it was; a record that becomes invalid after the call returned arms it (below).
  A `Buffer` that is already transferred, or shrunk out of bounds, when `send()` or
  `sendBatch()` is called rejects that call with the same error at once, before anything is
  charged or queued and ahead of the closed or disconnected error of a producer that is not
  connected; 2.2.4 sent it as an empty value. A `Buffer` over a resizable `ArrayBuffer` or a
  growable `SharedArrayBuffer` is copied when `send()` is called: the producer sends its bytes as
  they were at the call, and writing to that store, shrinking it or growing it afterwards does not
  reach the wire (2.2.4 sent what the store held when the batch was encoded). A `Buffer` over a
  fixed-length store is still sent from your memory without a copy; if you transfer that store
  after the call returned, the send is refused where the producer next reads it: before a custom
  partitioner runs, which is handed readable bytes only; when its record joins a batch; or else
  later, when its batch is encoded. Each time the send rejects with the same error. When the
  failure comes at encode time, on a non-transactional producer only that batch fails, before it is
  written, the send that owns it rejects with the same `KafkaJSInvalidConfigurationError`, and the
  sends sharing its request are written. Inside a transaction the refusal arms the transaction
  abortable wherever it is found after the call (before the partitioner, at join or at encode
  time): unwritten sibling batches and requests of
  that transaction are refused before writing, `commit()` rejects with a
  `KafkaJSTransactionAbortableError` whose `cause` is that error, and `abort()` succeeds. kafkajs
  2.2.4 sent such a `Buffer` as an empty value. A direct `Broker#produce()` call applies the same
  rules and rejects as a whole, before writing anything, for such a `Buffer`, a partition's
  `messages` that is not an array, or a record that is missing or not an object.
  *What to do:* code that caught a `TypeError` from `send()` catches
  `KafkaJSInvalidConfigurationError` instead, and fixes the record.

- **`producer.disconnect({ timeout })` delivers earlier sends and aborts an open transaction.**
  Call `commit()` first if you intend to commit. Without `timeout`, shutdown waits naturally for
  delivery, transaction cleanup and connection draining; a blackholed request can leave it
  unbounded when `enforceRequestTimeout` is false. For a hard shutdown limit, use
  `await producer.disconnect({ timeout: 10000 })`. At the deadline, never-written sends reject
  with `KafkaJSProducerClosedError` and `outcome: 'unsent'`; sends written at least once have
  `outcome: 'unknown'`, and so does a send only some of whose records were written before the
  close. An unknown commit stays pending and is never aborted by forced close.
  Concurrent disconnects share the first call's timeout. A second call after close completed
  does nothing until an explicit `connect()`: it no longer sends an unknown commit again.
  After reconnect, resolve that commit explicitly with `commit()`, or replace the producer.

- **A producer `connect()` that waits for a `disconnect()` in progress rejects with `KafkaJSNonRetriableError` if another `disconnect()` is called before it starts.** Such a call waits until the close in progress finishes. If another valid `disconnect()` is called while it waits, whether it joins that close or is called after that close has finished, the waiting `connect()` is cancelled: it rejects with `KafkaJSNonRetriableError` (`retriable: false`), emits no `CONNECT`, opens no connection and sends no `InitProducerId`; the producer stays disconnected. An invalid `disconnect()` (a bad `timeout`) rejects on its own and does not cancel the waiting call. In 2.2.4 `connect()` did not wait for a close and a later `disconnect()` never made it reject. *What to do:* catch `KafkaJSNonRetriableError` from a `connect()` made during shutdown and treat it as cancelled by that shutdown. To reconnect on purpose, await every `disconnect()` first, then call `connect()` again.

- **`deliveryTimeout` counts the wait for `linger` and for the producer id.** A send's deadline
  starts when the send is made, as the Java client's does, so the `linger` wait - and on an
  idempotent producer the `InitProducerId` wait - count against it. An explicit
  `deliveryTimeout` must be at least `linger + requestTimeout`: 30000 ms with both defaults.
  When `deliveryTimeout` is unset, an explicit `retry.maxTotalTime` may be below that sum.
  *What to do:* nothing unless you set `deliveryTimeout`, new in 3.0.0: give it at least
  `linger + requestTimeout`.

- **One opt-in, off by default**: `leaderEpoch` on the partitions given to `sendOffsets`.
  *What to do:* nothing; leaving it unset changes nothing beyond what the other items describe.
- **A broker's waiting batches leave together (with a `linger` above 0).** When one batch's `linger` runs out, the other
  waiting batches for the same broker (same `acks`, `timeout` and `compression`) leave with it,
  possibly before their own `linger`, so sends made a few milliseconds apart to partitions of one
  broker are one request. Pulling a batch forward adds no batching delay, but `linger` sets when a
  batch becomes due, not when its `send()` settles. *What to do:* nothing.

- **A negative timestamp, which Java also refuses, now fails at `send()`.** Omit it or use
  `0`/absent for the send time (numeric `0`, `0n` and absent still mean the send time; the string
  `'0'` and `new Date(0)` are the literal epoch).

- **A custom partitioner that returns an invalid partition now rejects the send.** 2.2.4
  resolved such a send and dropped the records whose partition was not a partition of the topic.
  3.0.0 rejects it with `KafkaJSInvalidConfigurationError` before anything is queued. The value
  must be an integer from 0 to 2147483647, as a number or a canonical decimal string. The built-in
  partitioners return an explicit `message.partition` as it is, so a message with an invalid
  `message.partition` is rejected the same way. *What to do:* make the partitioner return a
  partition id, and give messages only valid `partition` values.

- **An `acks: 0` send can now reject with `outcome: 'unknown'`.** 2.2.4 resolved an `acks: 0`
  send as soon as its request was written and never sent it again. 3.0.0 still never sends a
  written `acks: 0` batch again, but when the connection fails before the write is confirmed, the
  send rejects with `KafkaJSDeliveryTimeout` and `outcome: 'unknown'`: the records may or may not
  have reached the broker. A batch refused before its write is retried as usual. *What to do:* if
  you use `acks: 0`, treat such a rejection as "maybe delivered", not as a failed send to repeat.

### Transactions

Transactions move to the transaction protocol Kafka 4.x brokers speak, and a failed send now ends a
transaction in a way its error decides.

- **A seek can now make a transaction abort-only.** `transaction.sendOffsets()` called from a
  consumer handler, or from work it started, with that handler's group and partition among the
  offsets (with `consumerGroupMetadata` or `consumerGroupId`) ties the transaction to that batch.
  If a seek of the partition, a topic recreation or the end of the batch's assignment supersedes
  the batch before the commit `EndTxn` is written, `sendOffsets()` or `commit()` rejects with
  `KafkaJSTransactionAbortableError` (cause: `KafkaJSCommitFailedError`, `reason:
  'stale-assignment'`). The whole offset set is refused, never a filtered subset, and a fresh
  `sendOffsets()` cannot repair the transaction. *What to do:* a handler that seeks its own
  partition must commit or abort its transaction first, then seek; after such a refusal, `abort()`
  and process the records again in a new transaction, from a handler of a batch fetched after the
  seek. Offsets sent outside any handler, for another partition or another group are not fenced.
  A commit `EndTxn` already written is never turned into an abort by a later seek: retry an
  unknown commit outcome as before.

- **A consumer resolving its position waits for open transactions** (KIP-447). Every `OffsetFetch`
  a consumer sends to find its committed offsets now asks for stable offsets (`RequireStable`),
  under both group protocols and whatever the isolation level, as the Java consumer does. A
  partition whose committed offset is held by a transaction that is still open answers
  `UNSTABLE_OFFSET_COMMIT`, and the consumer asks again — after 100 ms, backing off to once a
  second — until the transaction commits or aborts, for at most its rebalance timeout
  (`maxPollInterval`, 300 000 ms by default). While it waits it still counts as polling, and it
  stops waiting within a second for a `stop()` or for a rebalance that pauses fetching. Position
  resolution can therefore take longer while a transaction is open. A transaction left open past
  that bound fails the lookup with `UNSTABLE_OFFSET_COMMIT` (retriable) — 2.2.4 never raised it
  here, because it read the unstable offset — and the consumer's retry policy retries the lookup.
  `admin.fetchOffsets` is unchanged.
  *What to do:* no action. If you run long transactions, note that a rebalancing consumer waits
  for them to resolve instead of reading a position that may be rolled back.

- **`producer.transaction()` can now reject when the transaction coordinator cannot be found.**
  It looks the coordinator up before it resolves, so a lookup failure rejects `transaction()`
  itself instead of the transaction's first `send()`, `sendOffsets()` or `commit()`; the producer
  stays ready and the next `transaction()` tries again. *What to do:* nothing if you already
  handle a rejected `transaction()` — it could reject in 2.2.4 too, for example on its first
  InitProducerId.

- **A transaction coordinator that cannot be found no longer ends the producer.** `commit()`
  rejects with a retriable error (its `cause` is the discovery error) and can be called again;
  `abort()` resolves; offset or partition registration makes the transaction abort-only.
  Transactional-id authorization and producer fencing errors stay fatal; group authorization failures remain
  abortable.

- **Transactions use the transaction protocol version 2 on Kafka 4.x clusters** (KIP-890). The
  producer reads the cluster's `transaction.version` feature from the transaction coordinator at
  the start of every transaction. Under version 2 the producer epoch changes on every commit and
  abort, `AddPartitionsToTxn` and `AddOffsetsToTxn` are no longer sent (Produce v12 and
  `TxnOffsetCommit` v5 add the partition and the offsets themselves), and a transaction in which
  nothing was produced and no offsets were sent still issues no `EndTxn` at all — as in 2.2.4 and
  as in the Java client. A cluster that moves from version 1 to 2 costs one extra `InitProducerId`
  before the next transaction.
  *What to do:* no application change. If you log `producerEpoch`, expect it to change per
  transaction; if you assert on the request sequence, it is now Produce v12 + `EndTxn` v5.

- **A send that fails inside a transaction ends that transaction — how depends on the error.** An
  `abortable` error, a retriable one that ran out of retries, and every `invalidConfiguration` code
  except `CLUSTER_AUTHORIZATION_FAILED`, `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` and
  `UNSUPPORTED_VERSION` make the transaction abort-only: `commit()` then rejects with a
  `KafkaJSTransactionAbortableError` without contacting the broker, and `abort()` works. An
  `applicationRecoverable` error and those three codes make the producer itself unusable: every
  later call rejects with a `KafkaJSApplicationRecoverableError` telling you to create a new
  producer. `producer.transaction()` called again from either state rejects with that error rather
  than "Cannot continue to use transaction once ended". A retriable error that ran out of retries
  inside a transaction reaches you as a `KafkaJSTransactionAbortableError` whose `cause` is the
  `KafkaJSNumberOfRetriesExceeded`. A batch dropped because the producer was disconnecting or
  disconnected ends the transaction the same way; a fault in the client's own send loop makes the
  producer unusable; and an error the client raised itself rather than the broker — a `TypeError`
  while encoding an offset, say — makes the transaction abort-only as a
  `KafkaJSTransactionAbortableError` whose `cause` is that error, leaving the producer usable. A
  batch that had been sent before it gave up may have been written all the same, so its partition's
  sequence stays unresolved: `commit()` and `abort()` check every partition's sequence before
  `EndTxn`, and a gap nothing else reported makes the transaction abort-only ("The client hasn't
  received acknowledgment for some previously sent messages and can no longer retry them. It is safe
  to abort the transaction and continue."), and no `EndTxn` is sent while a batch is still in flight
  — which only a send-loop fault, having already made the producer unusable, can leave behind.
  `commit()` and `abort()` wait for the transaction's own sends and `sendOffsets` to settle; an
  `abort()` called while a `commit()` is under way waits for it and ends the transaction only if the
  commit failed. `abort()` always ends the transaction: a failure inside it is logged unless it
  leaves the producer unusable. Under transaction version 1 an abort bumps the producer epoch
  (KIP-360) when the transaction was abort-only, as the Java client does, or when it cancelled a
  batch that had already been sent once; under either version it does so when its own `EndTxn`
  failed. A send refused before any record was queued — for its own arguments (an
  empty topic, a message without a value, a record that cannot be encoded, a `Buffer` already
  transferred) or by a custom partitioner that threw (whatever it threw, a KafkaJS error class
  included, also when the send ran out of retries or of its delivery deadline while the
  partitioner kept failing) — leaves the transaction as it was. A record that becomes invalid
  after the call returned (a `Buffer` transferred after the call, found before the partitioner
  runs, at join or at encode) arms it.
  *What to do:* wrap the transaction in `try` and, on any error but a retriable one from `commit()`
  (see the item on a commit whose outcome is unknown), `abort()` first. A send rejects
  with its own error — the broker's, such as a `KafkaJSProtocolError` with code 90 when another
  producer took over the `transactionalId` — and the wrapper classes come from `commit()`, `abort()`
  and every later call: `abort()` rejects only when the producer cannot continue, with a
  `KafkaJSApplicationRecoverableError`, and that is when to create a new producer; otherwise keep
  it, and for `invalidConfiguration` also fix the record, config or ACL. A send rejected inside a
  transaction after its records were queued always ends that transaction, so `commit()` after one
  will not silently publish a partial transaction. Once the producer is fatal, or a transaction has
  armed an abortable error, a Produce request it had drained but not yet written is never written
  (for a fatal producer, whichever identity or send path drained it and whichever send's failure
  made the producer fatal; for an abortable transaction, every unwritten sibling batch or queued
  request of that transaction): its batches reject with the armed error at once, without a retry or
  a wait for a partition leader. A request already written answers as before.

- **An initial `InitProducerId` answered `INVALID_PRODUCER_EPOCH` (47) or `PRODUCER_FENCED` (90) now
  makes the producer permanently unusable.** The call rejects with a
  `KafkaJSApplicationRecoverableError` whose `cause` keeps the original protocol error; 2.2.4 returned
  the raw error and could initialize successfully on a later call. Every later `connect()`, `send()`,
  `sendBatch()`, `transaction()` and `flush()` rejects with that same error object, also after
  `disconnect()`, which stays available for cleanup. A send, a transaction call or an initialization
  that was already under way, on either of the producer's two internal identities (its ordinary one
  and its transactional one), rejects with that same error object, and nothing is written for it
  afterwards. *What to do:* replace the producer; retrying
  `connect`, `transaction` or `send` on the same object cannot recover it.

- **`consumer.groupMetadata()` is new, and `sendOffsets` accepts `consumerGroupMetadata`**
  (KIP-447). Passed through, the consumer's generation, member id and group instance id go on the
  `TxnOffsetCommit`, so the group coordinator rejects a commit from a member that a rebalance
  replaced. The legacy `{ consumerGroupId }` shape still works and still commits without group
  fencing. Passing both, or neither, throws `KafkaJSNonRetriableError`.
  *What to do:* switch consume-transform-produce loops to
  `sendOffsets({ consumerGroupMetadata: consumer.groupMetadata(), topics })` and re-read the
  metadata after every rebalance. The offsets no longer enter the client's committed-offset cache until
  the transaction's commit is confirmed; see the cache item below.

- **`ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID`, `FENCED_INSTANCE_ID` and `STALE_MEMBER_EPOCH` from a
  transactional offset commit are abortable**, not a bare failure: `sendOffsets` rejects with a
  `KafkaJSTransactionAbortableError` whose `cause` is the broker's error (`category: 'abortable'`),
  and the transaction must be aborted and the consumer rejoined. On every other request those
  codes keep the category they have.
  *What to do:* abort, let the consumer rejoin, reprocess from the committed offsets. A
  classic-protocol member sees code 22 and a `groupProtocol: 'consumer'` member sees 113 for the
  same condition.
- **A transactional producer refused `InitProducerId` is told which ACL to grant.** The message
  for `CLUSTER_AUTHORIZATION_FAILED` (code 31) now names `IDEMPOTENT_WRITE` on the cluster, or
  `WRITE` on any topic from Kafka 2.8, and no longer suggests `idempotent: false`, which a producer
  with a `transactionalId` cannot use. *What to do:* nothing; match on the error class, not its
  text.
- **A `commit()` whose outcome is unknown can be retried.** When `commit()`'s `EndTxn` runs out of
  retries, times out or loses its connection, the coordinator may have committed, so the
  transaction stays committing and `commit()` rejects with the last retriable error itself
  (`error.retriable === true`, `category` `retriable` or `refreshRetriable`). 2.2.4 sent `EndTxn`
  once, rejected with its protocol or connection error, and then refused both `commit()` and
  `abort()`. Until the commit settles, `abort()`,
  `send()`, `sendBatch()`, `sendOffsets()` and `producer.transaction()` throw, and
  the first `producer.disconnect()` before a reconnect makes one more attempt if its timeout
  permits. A completed close does nothing on later calls until `connect()`. A `commit()` called
  while another is under way now joins it and shares its outcome; 2.2.4 refused a second `commit()`
  with a state error at once. A disconnect called during a commit joins it until completion or
  the close timeout, logs a warning when it did not succeed, and resolves. *What to do:* if
  `commit()` rejects with a retriable error (`error.retriable`), call `commit()` again, a few times
  at most, then replace the producer; do not `abort()`. A commit that is still rejected with a
  retriable error after those attempts has an unknown outcome: `disconnect()` may already have
  completed it, so do not abort it and do not treat the batch as committed; a
  consume-transform-produce loop re-reads its committed offsets. If the retried commit rejects with
  `KafkaJSApplicationRecoverableError`, the broker answering 48 or 90, depending on the transaction
  version and on whether the broker has KAFKA-20785 (fixed in 4.3.2 and 4.5.0), the coordinator
  aborted the transaction on its timeout before the commit landed: replace the producer and
  reprocess the input.

- **Transaction offsets reach the client's cache only after the commit is confirmed.** Consumers of
  the same group in the same `Kafka` instance no longer see transaction offsets as committed between
  `sendOffsets` and the confirmed commit. An application that runs an auto-committing consumer with
  `sendOffsets` for the same group in one process used to see the consumer skip those offsets and
  will now commit them itself, with the same values, until the transaction commits; disable consumer
  auto-commit, as exactly-once processing requires. A transaction still open when `disconnect()`
  runs is aborted, so the offsets sent so far are never published; a commit whose outcome is
  unknown at a forced close forfeits their publication, and a commit confirmed after a reconnect
  does not publish them. After a forfeited publication the cache keeps its value until
  the consumer's cell is rebuilt or cleared, while a fresh read (`admin.fetchOffsets`, a new
  consumer) shows the broker's. Calls to `sendOffsets` on one transaction now run in call order
  instead of overlapping. Whether a plain commit for a partition with a pending transactional
  commit is accepted or answered `UNSTABLE_OFFSET_COMMIT` is the coordinator's.

- **A newer applied seek, reset, commit or recreation takes precedence over an older transaction
  publication.** Nothing needs changing in application code; there is no option to restore the
  stale overwrite. The value can move backward, so choosing the largest offset is not a substitute
  for operation order.
- **Sends made together to one partition keep their call order.** Two or more `send()` calls to one partition in the same tick are written in call order, as `docs/Producing.md` already said they normally are. Before, the last two of such a burst were written swapped. *What to do:* nothing. Order is still not guaranteed across a send that had to retry its partitioning, or across topics: await each send when the order matters.
- **In a transaction, a refused `send()` means the transaction can no longer commit: catch it, `abort()`, and start a new transaction**
- **Inside a transaction a size rejection now makes the transaction abort-only** (as Java's producer does for an `ApiException` from `send`): abort and begin a new one
- A transaction left open at `disconnect()` used to be left to the coordinator's timeout (60 s by default, holding back `read_committed` consumers); it is now aborted. Call `commit()` first if you meant to commit. Use `disconnect({ timeout })` to bound shutdown, for example inside a pod's grace period. Without `timeout` the wait is natural and can be unbounded when `enforceRequestTimeout` is false

### Consumer

Share-group capability failures use `KafkaJSShareGroupsNotSupportedError`, a `KafkaJSServerDoesNotSupportApiKey` subclass with `reason`, `apiKey`, `apiName`, `shareVersion`, `brokerRange` and `clientRange` (`[min, max]` version ranges of the refused API; `brokerRange` is `null` when the broker advertised none). It is non-retriable. Its message names the API and both ranges; match on `reason`, not on the text.

Share-group membership applies topic-ID assignments immediately and resolves unknown topic names asynchronously. Heartbeats follow the coordinator's interval, and obsolete metadata work cannot change the active assignment.

Acknowledgement errors carry compact firstOffset/lastOffset ranges. A failed or unanswered mutation is not confirmed accepted and is never resent.

Share groups (Kafka 4.2+): use kafka.shareConsumer and run with eachMessage or eachBatch. Share delivery has no ordering across consumers. Share isolation defaults to read_uncommitted, unlike consumer's read_committed; set share.isolation.level=read_committed on the GROUP resource and wait for describeConfigs readback before joining. An open transaction blocks a read_committed group's delivery. No seek, commit, pause, resume, regex or static membership is offered. record_limit bounds maxRecords per node; batch_optimized may exceed it. Size maxRecords × handler time below the lock duration and use renew for long handlers. Releases at the delivery limit archive records. disconnect({ timeout: 0 }) sends no final traffic; failed or lost closing results remain unknown. Hand-written Kafka/Admin test doubles need the added members.

The readUncommitted option is rejected; configure share.isolation.level for the GROUP resource.

The following limits belong to the share consumer. There is no callable synchronous flush-and-wait, no clear-subscription method and no subscription replacement while running. stop retains the subscribed names; use stop → subscribe → run to replace them. Automatic acknowledgement sending reports each homogeneous terminal range once; renew results are nonterminal. This sequence does not preserve running-replacement semantics.

- **Unsubscribed-topic instrumentation is classic-only.** With `groupProtocol: 'consumer'`, assignments outside the round subscription are still filtered, but no longer emit `RECEIVED_UNSUBSCRIBED_TOPICS` or its warning. *What to do:* update event-count assertions and monitoring that expect this signal under the consumer protocol; debug logs record the filtered names. Classic consumers keep the event and warning.

- **An offset answer that does not match the request is refused.** An OffsetFetch answer for named topics that misses a requested partition, names one that was not requested, names one twice or spreads a topic over more entries than the request had is refused with a retriable `KafkaJSError`; a ListOffsets answer is held to the same partition rules and may not carry an offset below -1, but it is not limited in how many entries it fills for one topic: only the OffsetFetch topic selection refuses a topic split over more entries than the request had. kafkajs 2.2.4 used such answers as they came: `admin.fetchOffsets()` returned the rows as given, and the consumer left a missing partition unresolved or read a foreign topic into its offset reset. The consumer reads again, as for any retriable error. `admin.fetchOffsets()`, `admin.fetchTopicOffsets()` and `admin.fetchTopicOffsetsByTimestamp()` reject at once. `consumer.committed()` (new in 3.0.0, not in 2.2.4) reads again within `retry`; when every attempt gets such an answer it rejects with `KafkaJSNumberOfRetriesExceeded`, which is not retriable and has the retriable `KafkaJSError` as its `cause`; the error names the topic, and the partition when the failure concerns one. A spent `retry.maxTotalTime` or call deadline ends the call with its own error instead. *What to do:* handle `KafkaJSNumberOfRetriesExceeded` from `committed()` and read `error.cause` for the topic and partition.

- **An uncommitted offset has null metadata.** `consumer.committed()` now returns `metadata: null` whenever `offset` is null; committed offsets still preserve stored metadata, including the empty string. *What to do:* use `offset === null` to detect the absence of a commit and update assertions that expected empty or synthetic metadata there.

- **A handler's explicit commit that is still waiting when you call `stop()` or `disconnect()` can reject with `CONSUMER_STOPPING`.** In 2.2.4, `stop()` waited for the batch, and a `commitOffsets()` the handler had already started could still finish. Here, stop ends the handler's API authority at once. A handler's explicit `commitOffsets()` that is still waiting for the group coordinator at that point (for example while a heartbeat's coordinator lookup is pending) may reject with `CONSUMER_STOPPING`, with no promise that it completes. If the handler does not catch the rejection it becomes the handler's error, and the batch can be redelivered. Offsets committed before the stop began stay committed. The commit that a close hook makes may still complete. A `commitOffsets()` called from outside the handlers while the consumer was running may still complete too; if it fails after the stop began, or after the run crashed, it now rejects with `CONSUMER_STOPPING`, with the failure as `cause` when one was raised and no `cause` after a forced close, an expired close deadline or an expired `retry.maxTotalTime`; with or without a `cause` the commit may already have reached the broker (a lost membership still rejects with its own `KafkaJSCommitFailedError`). In 2.2.4 such a call resolved although nothing was committed. A `commitOffsets()` that starts after the stop began sends nothing and rejects (next item). *What to do:* if a commit must finish, drain your handlers and await the commit before you call `stop()` or `disconnect()`; or catch `CONSUMER_STOPPING` and treat those offsets as unconfirmed, because they are replayed after the next start.

- **`commitOffsets()` no longer resolves when it sent nothing.** In 2.2.4, a `commitOffsets()` called while `stop()` or `disconnect()` was in progress, while a crashed run was being cleaned up, or before `run()` had finished starting resolved although nothing was committed. It now rejects: with `CONSUMER_STOPPING` during a stop or a crash cleanup, and with `KafkaJSNonRetriableError` while the consumer is still starting. After an awaited `stop()` it rejects with "Consumer group was not initialized", as before. An empty offsets list commits nothing and still resolves. This also reaches handler code: a `commitOffsets()` that a handler (for example an `eachMessage` with `autoCommit: false` that commits per message) starts after `stop()` or `disconnect()` began now rejects with `CONSUMER_STOPPING`, where 2.2.4 resolved without sending. If the handler does not catch it, it becomes the handler's error; the consumer treats it as part of the stop, not as a crash. The batch is replayed after the next start either way, because its offsets were not committed. *What to do:* await the commit before you call `stop()`, await `run()` before the first commit, and add a `.catch` to any `commitOffsets()` you do not await. In a handler that must not throw, catch `CONSUMER_STOPPING` from `commitOffsets()` (the offsets stay uncommitted), or stop committing once your own code has begun the stop.

- **A handler of an ended run can no longer control the consumer.** Once a run has begun to stop or has crashed, the calls its handlers make to the consumer are refused with `CONSUMER_STOPPING`, also when the consumer is running again. This includes calls from timers, intervals and promises that a handler started, for as long as they live. `seek()` throws it at once and the other methods reject with it. `pause()` and `resume()` are not refused: after a restart they apply to the new run, and after a stop they do nothing. In 2.2.4 all these calls reached the consumer and its new run. If a handler does not catch the error, it becomes the handler's error and the record is delivered again after the next start. *What to do:* restart a consumer from code outside its handlers: let the handler set a flag or resolve a promise that your own code waits for. Create an interval, a queue or a buffer that commits or seeks outside the handlers, before `run()`; one created in a handler stops working after the first restart.

- **A `connect()`, `run()` or `assign()` that waits for a `disconnect()` in progress rejects with `CONSUMER_STOPPING` if another `disconnect()` is called before it starts.** Such a call waits until the close in progress finishes. If another valid `disconnect()` is called while it waits, whether it joins that close or starts a new one, the waiting call is cancelled: it rejects with `CONSUMER_STOPPING` and joins no group and opens no connection. An invalid `disconnect()` (a bad `timeout` or `leaveGroup`) rejects on its own and does not cancel the waiting call. In 2.2.4 these calls did not wait for a close and a later `disconnect()` never made them reject. *What to do:* catch `CONSUMER_STOPPING` from a `connect()`, `run()` or `assign()` made during shutdown and treat it as cancelled by that shutdown. To reconnect on purpose, await every `disconnect()` first, then call `connect()` or `run()` again.

Rebalancing, fetching, committing and group membership, for the classic protocol and, where an item
says so, `groupProtocol: 'consumer'`.

- **A regex `subscribe()` and a custom assigner's `cluster.metadata()` reject with the broker's own
  error when every broker fails.** 2.2.4 failed with a `TypeError`, or returned `null`. See the
  Admin item "`listTopics()`, `describeCluster()`, `fetchTopicMetadata()`, a regex subscription and
  `cluster.metadata()` reject with the broker's own error when every broker fails".
- **`retry.restartOnFailure` is consulted for every terminal consumer crash.** It used to be
  invoked only for errors KafkaJS considered retriable, so a callback that returned `true` or
  `false` for a non-retriable error was silently ignored. If you never set it, nothing changes: the
  default is still "restart on retriable errors, stop on non-retriable ones". If the consumer is
  stopped or disconnected after the run failed, whether before the crash is reported, during its
  cleanup or while the callback is still deciding, no restart is scheduled. A fenced
  static member (`FENCED_INSTANCE_ID`, 82) and, under `groupProtocol: 'consumer'`, a fatal
  membership error never restart, whatever the callback returns (see "A fatal membership error
  never restarts under `groupProtocol: 'consumer'`"). *What to do:* check that a
  `restartOnFailure` you already pass returns what you want for non-retriable errors too.
  When a stop or disconnect cancels the restart this way, the `CRASH` event reports `restart: false`; a later explicit connect/run can reuse the consumer.
  A `consumer.disconnect()` that a `CRASH` listener makes does not cancel the restart, as in 2.2.4: the event has already reported `restart: true`, and the restart waits for that close to finish before the new run starts. That differs from the disconnect above, which is asked before `CRASH` is emitted, so the event reports `restart: false`. A forced close (`disconnect({ timeout: 0 })`), a close whose `timeout` expires, and any `stop()`, `unsubscribe()` or `disconnect()` asked after the restart is armed, including one made from the `Restarting the consumer in …` log line, still cancel it (2.2.4 restarted after a `stop()` or `disconnect()` made from that line), as does an explicit `run()` once it is admitted, which supersedes a pending automatic restart; an admitted `run()` made before `CRASH` is emitted makes it report `restart: false`, and a `run()` refused because the consumer is still running, or rejected for an invalid `partitionsConsumedConcurrently`, changes nothing.
- **A `run()` made while a crashed run is still being cleaned up now starts a run.** In 2.2.4 it returned at once with the warning `consumer#run was called, but the consumer is already running` and started nothing. It now waits for that cleanup and then starts the run, also when `CRASH` reported `restart: false`, and supersedes the automatic restart. A `connect()` made then waits too, instead of connecting and being disconnected by the cleanup. The wait has no deadline of its own: it ends when the crashed run's stop ends, which waits for a handler still running. *What to do:* if a supervisor calls `run()` on a timer or a health check, check `CRASH`'s `restart` before calling it when a non-restartable crash must leave the consumer stopped.

- **`groupInstanceId` makes a static member that does not leave the group on
  `consumer.disconnect()`.**
  The option (static membership, KIP-345) now takes effect; in 2.2.4 it was not a consumer option
  and passing it did nothing. A consumer that passes it keeps its slot and its partitions when it
  disconnects, until `sessionTimeout` elapses, instead of triggering a rebalance for every replica
  of a rolling restart. A restart that rejoins under the same `groupInstanceId` before
  `sessionTimeout` takes its partitions over with no rebalance, and the old, superseded process is
  fenced (`FENCED_INSTANCE_ID`, 82) and crashes without restarting. *What to do:* a static member
  that disconnects and is not coming back holds its partitions until `sessionTimeout`; lower
  `sessionTimeout` for that consumer, or do not pass `groupInstanceId`.
  Under `groupProtocol: 'consumer'` a static member does send a leave (see "A static member under
  `groupProtocol: 'consumer'` sends a leave on close and on poll expiry"). To make a static member
  leave at once, call `consumer.disconnect({ leaveGroup: true })`; see
  "`consumer.disconnect({ leaveGroup })` overrides how a member leaves its group".

- **CRC32C verification is on by default (`checkCrcs`)**. The consumer now checks every fetched
  record batch's CRC32C checksum before delivering it, instead of reading and discarding the
  checksum as kafkajs 2.2.4 did. The cost is proportional to batch size, not record count: an
  isolated decode-loop benchmark measured roughly +0.6µs on a 481B/10-record batch, +19µs on a
  ~21KB/100-record batch, and +225µs on a ~250KB/500-record batch (median of 3 runs).

  In the end-to-end benchmark of 3.0.0-rc.1 on Node 24 and Kafka 4.4.0, the consumer used 4.41 µs
  of CPU per 1 KB message with the defaults and 3.29 µs with settings matched to kafkajs 2.2.4.
  The defaults delivered about 26% fewer messages per second than the matched settings, and about
  10% fewer than kafkajs 2.2.4. The CPU profile identified
  CRC32C as the largest extra cost. The matched settings disabled CRC checks and also
  changed the session timeout and the in-flight request limit. With those settings, the
  consumer delivered about 20% more messages per second than kafkajs 2.2.4.

  The benchmark of 3.0.0 measured reading by message size. Uncompressed batches were read 24% more
  slowly than in kafkajs 2.2.4 at 1 KB and 48% more slowly at 10 KB. `checkCrcs: false` removes this
  cost, at the price described below. The [known issues](#known-issues) have the numbers.

  A checksum mismatch halts the affected partition (see the item on halted partitions).
  Other partitions keep delivering. Passing `checkCrcs: false` to the consumer or to
  `Broker#fetch` restores the 2.2.4 behavior and can let corrupt records reach the application.

  The check covers old-format messages too (magic 0 and 1, the formats before Kafka 0.11). Each
  message's CRC-32 is checked before it is decoded. A compressed message is checked in full before
  it is decompressed, then each message inside it as it is read; it is delivered whole or not at
  all. A bad message halts its partition with reason `checksum`, the offset of the message (of the
  compressed message, for anything inside one) and no `nextOffset`, after the messages before it.
  Before, a corrupt compressed old-format message, or one that decompressed past
  `maxDecompressedBatchBytes`, rejected the whole Fetch response, so every partition in that answer
  was stalled, not just the bad one; both now halt only their partition. So does a compressed
  message with more inner messages than `maxDecompressedBatchBytes / 512` (which kafkajs 2.2.4
  built without limit) or with none, and a message size below the smallest possible message. A
  complete message with a magic byte other than 0, 1 or 2 (a negative one included) halts its
  partition with reason `magic`; before, it ended the message set silently. Only a record batch
  (magic 2) after a message set still ends the set without a halt, because the next fetch reads it.
  A compressed message whose inner message is cut short, has a magic other than 0 or 1, or is
  compressed itself halts its partition and is withheld whole, with reason `length`, `magic` or
  `decompression` and the offset of the compressed message; before, it was dropped silently and a
  first message of that kind left the consumer fetching the same offset again and again. With
  `checkCrcs: false` no old-format checksum is computed; sizes, magic bytes, decompression bounds
  and the record ceiling are still enforced. Cost: one CRC-32 pass over each old-format message and
  nothing for record batches (magic 2).

- **A recreated topic resets that topic's consumer offsets, and keeps owing the reset until a confirmed commit.** Previously, when a topic was
  deleted and recreated under a running consumer, the consumer kept using the committed offset from
  the *previous* incarnation. Because the cleanup of `__consumer_offsets` is asynchronous, that
  stale offset was often still there, and if it happened to fall inside the new topic's offset
  range the broker accepted it: the consumer resumed in the middle of the new log and silently
  skipped every record before that point, with no `OFFSET_OUT_OF_RANGE` and nothing in the log to
  say so. Now a metadata refresh that sees a subscribed topic come back with a different topic id
  emits `TOPIC_RECREATED`, drops the client's cached state for that topic, and resolves that
  topic's next offsets from the boundary the subscription configured (`fromBeginning`) instead of
  from the coordinator's committed offset. The reset applies to the partitions the member holds, and
  has already read from, when it notices the recreation. It stays owed per partition until a confirmed
  commit of an offset for the *new* incarnation settles it (a local resolution, or a seek with
  `autoCommit` off, does not) or the member's next assignment leaves the partition out. A stop/run, a
  crash restart or an assignment rebuild before that commit resolves the reset again instead of
  resuming the old topic's offset. Any other partition starts from the group's committed offset, so
  what another member committed on the *new* incarnation is kept; so does a topic matched by a
  client-side `RegExp` that disappeared and came back. The reset follows that subscription's
  `fromBeginning`; it is not a global reset.
  [Topic recreation](Consuming.md#topic-recreation) describes when an offset of the old topic can
  still be used, and when a member that stopped before its first commit resets a partition that
  another member committed on. A pause belongs to one topic incarnation: a recreated topic starts unpaused, so pause it again after `consumer.cluster.topic_recreated` if needed. Ordinary rebalances still preserve pause state. There is no opt-out. An application that relied on offsets surviving a
  topic recreation must stop relying on it; it was never a guarantee the broker made.
  A reset already owed is kept through crash cleanup and `restartOnFailure`. A recreation noticed in that gap adds none, because no partition is held then: the next run starts from the group's committed offset, which Kafka deletes with the topic. A public disconnect clears the pending resets and removes the listener. The group's shared cache and ledger remain while another participant, attached reset table or open operation still needs them; after the last lifetime ends, both entries are released.

- **A fetch error on one partition no longer discards the whole response or rejoins the group.** A
  leader move, an unknown topic id, or an offset not yet available on a follower used to fail the
  entire fetch: every partition in that response was thrown away, and the consumer left and rejoined
  its group to recover. Now only the affected partition is skipped, and only for one round — the
  other partitions in the same response are delivered as usual, and the group is left alone. At most
  one metadata refresh is issued per fetch round however many partitions asked for one. A partition
  that keeps failing is not silent: after five consecutive failing rounds the consumer logs a
  warning, and another every twenty-five rounds after that, so a partition that is quietly making no
  progress is visible at the default log level. Note also that fetch requests now carry the leader
  epoch the client believes is in effect for each partition (`CurrentLeaderEpoch`, a field that has
  existed since Fetch v9 and that this client previously always sent as `-1`), so a broker can now
  reject a fetch built on metadata that has since moved — `FENCED_LEADER_EPOCH` and
  `UNKNOWN_LEADER_EPOCH` can reach a fetch where they could not before, and both are handled by this
  same per-partition path. A partition whose epoch the client has never seen still sends `-1`, which
  means "do not fence".

- **A fetch response's top-level error code is now acted on.** It was decoded and never read: a
  broker could report that the whole request was rejected and the client would treat the response as
  an ordinary empty one. From Fetch v7 — the first version that carries the field — the consumer
  reads it. The three fetch-session codes (`FETCH_SESSION_ID_NOT_FOUND`,
  `INVALID_FETCH_SESSION_EPOCH`, `FETCH_SESSION_TOPIC_ID_ERROR`) produce a warning, one metadata
  refresh and an empty round; any other top-level code follows the same recovery path a
  request-level fetch error already followed. Unless you set
  `fetchSessions: true`, the client sends only full (sessionless) fetches, and the field is in
  practice reachable only through those three codes.

- **A leader move during consumption is handled by a hint instead of a rebalance.** When the broker
  tells the client which node now leads a partition (KIP-951), the consumer routes the next fetch
  there directly; consumption of the other partitions is not interrupted and no group rebalance
  happens. Where the broker also sends the new leader's address, the client uses it. If the hint
  names a broker the client has never heard of and carries no address for it, the client ignores the
  hint and refreshes metadata instead — a hint is never trusted far enough to invent a connection.

- **Log truncation is detected and acted on.** After a leader change the consumer now checks that
  its position still exists on the new leader, using the leader epoch of the last record it
  consumed, and reads the partition only once the new leader has answered. The
  [exceptions](Consuming.md#log-truncation-exceptions) list the cases where it can miss a
  truncation. Under `offsetReset: 'none'` a diverged partition halts at its position, whether or not
  the divergence point is known, as the Java client raises `LogTruncationException`: one
  `consumer.partition_halted` event with reason `'offset-out-of-range'` whose
  `KafkaJSNoOffsetError` carries `offset` (the position) and `divergingOffset` (the first offset
  known to diverge, `null` when unknown), and nothing is delivered from it until you seek it.
  *What to do:* under `none`, seek a halted partition to `error.divergingOffset` when it is not
  `null`, or wherever you choose, to resume it. Under any other policy, if the log diverged, the partition moves to the
  first offset known to diverge, with the leader epoch the new leader answered; if the divergence
  point cannot be determined, the partition follows its reset policy (earliest, latest and
  `by_duration` resolve a new position at the next fetch round, ignoring the committed offset).
  The check writes no
  offset commit: the new position reaches the coordinator with the next automatic commit or your
  own commit, and with `autoCommit: false` nothing is saved until you commit. A default commit
  compares offsets only, so a rewind to the offset already committed sends nothing, and a position
  from a reset is sent only once a record after it has been consumed. If the consumer stops or
  crashes before that commit, the next assignment starts from the last committed offset, checks it
  again and repeats the rewind or reset, so some records can be delivered twice. A batch fetched
  before the new position is fenced as after a seek: it is not handed to a handler, `eachMessage`
  stops before its next message, `isStale()` is true and its offsets are not resolved or committed.
  Both cases log a warning, once the new position, reset or halt is in place, and emit a new
  instrumentation event,
  `consumer.events.LOG_TRUNCATION`, whose payload is
  `{ topic, partition, offset, divergingOffset, leaderEpoch }`: `offset` is where the consumer was
  when the divergence was found, and `divergingOffset` is the first offset known to diverge, where
  it resumes unless the policy is `none` — `null` in the reset case, where the resume point comes
  from the reset policy rather than from the broker. It is new in
  3.0.0 and exists on the consumer only. Previously the records past the divergence point were
  silently skipped or silently redelivered, with nothing in the log to say so. A paused partition
  can be repositioned this way and stays paused. The check is served by a protocol call the client
  did not make before, `OffsetForLeaderEpoch`, which also appears on the public `Broker` type as
  `broker.offsetForLeaderEpoch()`; against a broker that advertises no usable version of it the
  consumer asks nothing, logs one notice per broker per assignment, and fetches unvalidated exactly
  as it did before.

- **Fetched records are used only at the leader epoch they were fetched at.** A partition is
  fetched only after its position was checked against the current leader epoch, and its records
  count only while that leader and epoch stand. When a partition's leader or leader epoch changes,
  the consumer drops that partition's records still in flight or queued for a handler, checks the
  position again against the new leader, and fetches the same records again from there. None are
  skipped because of this, except when an [unclean leader election is
  missed](Consuming.md#log-truncation-exceptions). In 3.0.0 a batch is in rare cases delivered
  twice: see [Known issues](#known-issues). A running `eachMessage` handler
  finishes the message it is on; the rest of that batch is not delivered and is fetched again. A
  batch already handed to `eachBatch` runs to its end, and `isStale()` still reports only a seek,
  as in 2.2.4. Previously records fetched from a leader that had since lost the partition were
  delivered as if nothing had changed.

- **Committed offsets now carry the leader epoch.** Automatic commits and
  `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch` send the epoch of the record whose
  offset is being committed (the `CommittedLeaderEpoch` field OffsetCommit gained at v6, which this
  client previously always sent as `-1`), and the consumer reads it back on assignment. That epoch
  is what makes the truncation check ("Log truncation is detected and acted on.") possible after a
  restart. Offsets committed by an older client have no epoch, so the first assignment after
  upgrading validates nothing; from the first commit onwards it does. An offset you commit yourself
  through `consumer.commitOffsets(offsets)` carries no epoch in 3.0. Starting in 3.1, supply
  `leaderEpoch` on each entry to preserve the epoch after a restart. The same holds for
  an offset resolved to a position with no record behind it, such as one reached by a seek or by a
  log-compacted advance. *What to do:* nothing with automatic commits; if you commit with
  `consumer.commitOffsets()`, see [Known issues](#known-issues).

- **A leader change sends a rack-aware consumer back to the leader for one round.** When a
  partition's leader epoch changes, the consumer now drops that partition's preferred read replica
  along with its position validation, matching the Java client. A consumer configured with `rackId`
  that was reading from a nearby follower reads from the leader until the next fetch response offers
  a new `preferredReadReplica`; previously it kept using the old follower until that entry expired
  at `metadataMaxAge`. This can briefly move read traffic across availability zones after a leader
  election, and it also happens on the first fetch round of every new assignment, where no partition
  has been validated yet. On a deployment that pays for cross-zone traffic this is a real, if brief,
  cost; it is the price of not reading from a replica that may no longer be following the leader you
  think it is.

- **A preferred read replica that cannot serve its partition is dropped.** When a Fetch answer
  fails a partition with an error that asks for fresh metadata, `OFFSET_NOT_AVAILABLE` included
  (a follower whose high watermark is behind the fetch position), the consumer drops that
  partition's preferred read replica, asks for one Metadata refresh and fetches the partition from
  the leader next round, as the Java client does. The leader names a replica again once one can
  serve. kafkajs 2.2.4 never dropped a replica on an error: it kept asking the same follower until
  the entry expired at `metadataMaxAge`, and an `OFFSET_NOT_AVAILABLE` failed the whole fetch
  round. A follower that keeps lagging can make reads alternate between it and the leader, one
  round each, as in the Java client.

- **`UNKNOWN_LEADER_EPOCH` no longer loops on offset lookups.** When a broker reports that the
  client is ahead of it — `UNKNOWN_LEADER_EPOCH`, most visibly from `admin.fetchTopicOffsets` and
  from consumer offset resets — the client now forgets its cached leader epoch for the partitions
  involved instead of defending it. Previously the metadata refresh that followed returned a lower
  epoch, the client kept the higher one it already had, and every retry resent the same rejected
  epoch until the retry budget was exhausted and the call failed with
  `KafkaJSNumberOfRetriesExceeded`. The call now converges on the next attempt.
  `FENCED_LEADER_EPOCH` is unaffected: there the client is behind, and a metadata refresh already
  converged.

- **A fetch round can pause briefly after a leader election while positions are checked.** The
  truncation check ("Log truncation is detected and acted on.") is a gate rather than a background
  task: when a partition's leader epoch changes, that partition is held out of the next fetch
  request until the new leader has answered for it. A failed check is repeated, at most a second
  apart, until it is answered; it is not governed by your `retry` options. Other partitions fetched
  from the same broker wait at most one second for the check; partitions on other brokers are
  fetched throughout. A partition that waits longer than five seconds is reported by a warning and
  by the event `consumer.events.POSITION_CHECK_DELAYED`, and again once a minute. The clock keeps
  running across leader changes and rebalances while this member keeps the partition at the same
  position. In 3.0.0 a check
  that failed was given up and the partition was fetched without it (see
  [Known issues](#known-issues)). In practice this is a latency change measured in milliseconds, visible
  only around leader elections and at the first fetch of a new assignment. Each of its requests
  waits for an answer up to `requestTimeout`, like any other request, and without a limit when
  `enforceRequestTimeout` is false.

- **`maxPollInterval` must be an integer from 1 to 2147483647; other values throw when the consumer
  is created.**

- **The rebalance timeout default changes from 60 s to 5 minutes.** The rebalance timeout sent to
  the coordinator is now the new `maxPollInterval` option, which defaults to 300000 ms and matches
  the Java client's `max.poll.interval.ms`. If you never set `rebalanceTimeout`, a member that stops
  responding now holds up a group rebalance for up to 5 minutes instead of 60 seconds. **To keep the
  old 60 s rebalance timing, set `rebalanceTimeout: 60000`** — the legacy option still goes on the
  wire unchanged, and it never becomes a handler deadline below 5 minutes (see "`rebalanceTimeout`
  is deprecated, and it does not become your eviction deadline."). Setting `maxPollInterval: 60000`
  instead would also shorten your handler deadline to 60 s, which is usually not what you want. SyncGroup's
  per-request allowance follows this member's rebalance timeout plus 5 s; the rebalance round
  deadline that started at round entry can end the operation sooner. The coordinator holds a
  follower's SyncGroup until the leader has computed and sent the assignment, so with
  `t = rebalanceTimeout || sessionTimeout` the allowance is
  `max(requestTimeout, Number.isSafeInteger(t + 5000) ? t + 5000 : t)`. That is 305 s at the
  defaults and 125 s with `rebalanceTimeout: 120000`; kafkajs 2.2.4 used the plain
  `requestTimeout` (30 s by default); the Java client also uses `request.timeout.ms`. The allowance does not extend the rebalance: the round that
  started before the JoinGroup keeps its original deadline (`maxPollInterval`, or the legacy
  `rebalanceTimeout`) and ends a SyncGroup that outlives it, and a peer's larger rebalance budget
  is neither learned nor covered. The cost is that a coordinator which accepts a SyncGroup and
  then goes silent can remain undetected until the round ends (about five minutes at the
  defaults rather than about one), although another request on the same connection can fail
  sooner. `consumer.crash` is reported after the consumer's cleanup, which may wait for the
  transport to drain, so treat the 305 s figure as an allowance, not as a deadline for the crash
  event. A closed or reset connection still fails at once, and `disconnect({ timeout })` still
  bounds a close while a SyncGroup is parked. To detect a silent coordinator sooner, lower
  `maxPollInterval`. The JoinGroup request is sized the same way: its
  client-side timeout is `maxPollInterval + 5000`, so 305 s at the default where 2.2.4 gave 65 s. A
  JoinGroup is held open by the coordinator until every member has rejoined, so the client has to be
  willing to wait out the whole rebalance timeout — the Java client sizes it the same way — but a
  coordinator that accepts a join and then goes silent now stalls that consumer for about five
  minutes instead of about one, holding an in-flight request slot for that long. A lower client-wide
  `requestTimeout` does not shorten it; a lower `maxPollInterval` does.

  **While 2.2.4 members remain in the group, set `rebalanceTimeout: 60000` on the 3.0.0 consumers.**
  If you set `rebalanceTimeout` yourself in 2.2.4, keep that value instead. The coordinator waits for
  the largest rebalance timeout in the group, but a 2.2.4 member waits only 65 s for its own join. A
  3.0.0 member keeps sending heartbeats while its handler runs, so one long handler can hold up a
  rebalance for up to 5 minutes. The group stops reading, and the 2.2.4 members time out, can crash
  and restart, and can receive records again. With `rebalanceTimeout: 60000` the coordinator removes
  the slow member after 60 s and the others go on; the records it had not committed are delivered
  again. The option logs one deprecation warning per consumer. Remove it when the last 2.2.4 member
  is gone.

- **A handler that runs longer than the poll deadline now loses its partitions.** There is now a
  poll-interval guard, as in the Java client. If your `eachMessage`/`eachBatch` handler takes longer
  than `maxPollInterval` (5 minutes by default) to return, the consumer logs a warning, emits
  `consumer.poll_interval_exceeded`, leaves the group (or, for a static member, resets its
  generation and keeps its slot), discards uncommitted offsets and rejoins. Two details are worth
  knowing. The deadline is measured **per batch handed to your handler**, not per message: with
  `eachMessage`, one KafkaJS batch is bounded by `maxBytesPerPartition` rather than by a record
  count, so a very large batch is measured as a whole — unlike the Java client, which resets the
  clock on every poll of at most `max.poll.records`. And the overrun is noticed on the next
  heartbeat tick after the deadline passes, and never while a rebalance round is in flight: the time
  a member spends blocked in its own JoinGroup belongs to the coordinator, not to your handler, and
  the round restarts the deadline when it completes. A handler that was already overrunning when a
  cooperative round began is therefore measured from the end of that round — at most one extra
  deadline before it is evicted. **The guard is
  weaker than it sounds whenever more than one fetch can make progress**: the deadline is reset on
  every batch hand-off *and* on every fetch round that comes back empty, and fetching is done by one
  fetcher per broker, so it fires only when every one of those fetchers is stalled behind the
  overrunning handler. A single stuck handler does not trip it while another broker's fetcher keeps
  polling or another partition keeps flowing — in practice that means a single-broker assignment
  with `partitionsConsumedConcurrently: 1`. The batch the overrunning handler finally returns is
  dropped, so that work can be redelivered after the rejoin.
  In kafkajs 2.2.4 a long handler was never evicted as long as it called `heartbeat()`. If you have
  handlers that legitimately run for a long time, set `maxPollInterval` to cover them.
- Handler retries are counted per partition. A rebalance no longer refills them for a partition you keep. Handle the error or send the failed record to a dead-letter topic inside your handler, or raise `retry.retries`.
- A handler failure on one partition no longer spends another partition's retries.
- **A consumer now uses the client's `retry.retries`.** In kafkajs 2.2.4 a consumer created without a `retry` option always used 5 retries, whatever `new Kafka({ retry: { retries } })` said. Now the client's value applies, so it also decides how often a failing handler is called before the consumer crashes: with `retries: 8` a handler that keeps failing is called 9 times instead of 6, and with `retries: 0` once. The default is still 5. *What to do:* if you set `retries` on `Kafka` and want the old behavior, pass `retry: { retries: 5 }` to `kafka.consumer()`.
- A `NOT_COORDINATOR` (16) error that a handler rethrows is ridden out as a coordinator outage only when it answered the consumer's own commit or `heartbeat()`, and `COORDINATOR_LOAD_IN_PROGRESS` (14) only when it answered the consumer's own commit. The request stamp and outage code must sit on the same error object: transparent wrappers keep the treatment, while an independent outer status, an `AggregateError` without a direct `cause`, or the same code from another Kafka client (even with an unrelated own commit error as `cause`) spends the partition's retries like any handler failure, as in kafkajs 2.2.4.
- A handler failure independent of a queued recoverable rebalance is reported once the rejoin succeeds, and the selected current sibling's terminal automatic-commit error (such as `TOPIC_AUTHORIZATION_FAILED`) also survives the rejoin. A failure that belongs to the rebalance, such as its cause or a refused commit of the replaced membership, is part of the rejoin and is not reported; an outer or intervening error with a conflicting status code breaks attribution and stays an independent handler failure. A concurrent non-retriable handler failure is no longer hidden. See [Consuming](Consuming.md#membership-errors) for mixed-error backoff timing and error-identity rules.

- An error thrown by your `POLL_INTERVAL_EXCEEDED` listener is logged and no longer stops cleanup or the rejoin. There is no option to restore a listener’s ability to strand the consumer.
- Late accepted consumer-protocol joins are counted and obsolete stored loss notifications are compared with the ownership that sent them, including when the broker reuses a numeric generation. A consumer-protocol rejoin waits for the leave of its current membership to settle. No application change is required; current rejoin obligations remain honored.

- **Commits cannot outlive membership or their calling handler's assignment.** Code that committed
  after a rebalance error to save progress now gets `KafkaJSCommitFailedError`: let the consumer
  rejoin and reprocess from the last committed offset. Test `instanceof
  KafkaJSCommitFailedError` and read `reason`; do not match broker codes alone, because some reasons
  have none. A
  commit already on the wire when the loss is learned cannot be recalled: the coordinator may have
  applied it or rejected it, and the client cannot tell which; the new owner resumes from what the
  coordinator holds. Transactional `sendOffsets` and the admin offset APIs are separate contracts
  and are not refused by this rule. There is no option restoring a lost member's commit.

- **`rebalanceTimeout` is deprecated, and it does not become your eviction deadline.** It still
  works, it still goes on the wire when it is the only one of the two you set, and
  `rebalanceTimeout: 0` is unchanged — including its request timeouts, which still fall back to
  `sessionTimeout + 5000`. What it does **not** do is become the poll-interval guard: a legacy
  configuration's handler deadline is `max(rebalanceTimeout, 300000)`, so a 20 s or 60 s rebalance
  timeout never turns into a 20 s or 60 s handler deadline. Set `maxPollInterval` explicitly to make
  the two one number, as Java does. Setting `rebalanceTimeout` now logs a deprecation warning once
  per consumer you create.

- **Heartbeats now happen on a timer — with one limit.** Heartbeats are sent by a background timer
  at `heartbeatInterval`, so a handler that *awaits* no longer risks a session timeout while it
  works. A handler that blocks the event loop without awaiting still blocks them, because Node has
  one thread; that case is unchanged from 2.2.4, and such a handler also cannot trigger its own
  poll-interval eviction. While running, the `heartbeat()` callback and the timer share one
  in-flight request and one interval gate, so neither sends twice. After `consumer.stop()` or
  `disconnect()` requests stop, the callback resolves without sending a heartbeat; in 2.2.4 it
  could still send. A handler that needs heartbeats to keep its membership while draining must
  finish before stop is requested (see the [stop-time policy](Consuming.md#leaving-the-group)).
  Because the timer is a second source of heartbeats, a test that counts `consumer.heartbeat`
  events over a run will see more of them than it did in 2.2.4.

  **A health check on `consumer.heartbeat` no longer shows that a handler is stuck.** In 2.2.4 a
  handler that never returned stopped the heartbeats, and the group removed the member after 30 s.
  Now the heartbeats go on until `maxPollInterval` (5 minutes by default), and longer while
  partitions on another broker still make progress. Watch the lag instead: see
  [What to alert on](InstrumentationEvents.md#what-to-alert-on).

- **Cooperative rebalancing is available, opt-in, and needs two deploys.**
  `PartitionAssigners.cooperativeSticky` implements KIP-429, where a member keeps the partitions it
  is not losing instead of giving up everything at the start of each round. Turning it on takes two
  deploys, exactly as it does for the Java client:

  ```javascript
  // Deploy 1 — every member learns the new assigner. Still eager.
  partitionAssigners: [PartitionAssigners.roundRobin, PartitionAssigners.cooperativeSticky]

  // Deploy 2 — only once every member is running deploy 1. Now cooperative.
  partitionAssigners: [PartitionAssigners.cooperativeSticky]
  ```

  The protocol is chosen when you create the consumer, as the strongest one *every* configured
  assigner supports, so deploy 1 is still eager. During deploy 2 the group is briefly mixed —
  members on deploy 1 computing eagerly, restarted ones computing cooperatively, with the
  coordinator picking `cooperative-sticky` for everyone because it is the only name they share. That
  is safe by construction: an eager member's JoinGroup advertises no owned partitions — it has
  given everything up before it rejoins — and the cooperative algorithm never hands a partition to a
  new member while another member still owns it; the partition either stays with one member that
  reports owning it or waits a round until its owner has revoked it. It also withholds a partition
  that two members claim at the highest generation any member claims it in, which is what happens
  when one of them is working from a membership it has already lost: neither gets it for a round,
  and the follow-up round hands it to whichever member is still in the group. A tie at an older
  generation does not stop a member that claims the partition at a newer one from keeping it. Going straight to deploy 2 splits the group with
  `INCONSISTENT_GROUP_PROTOCOL` until the rollout finishes.

  The group leader computes every plan, so in a rolling upgrade or a mixed group the client version
  that leads decides the plan. The `cooperative-sticky` assigner in this release withholds a
  partition from a member that reports owning it from an older generation while a newer owner still
  claims it, so that partition can arrive one round later than under a leader that hands it over at
  once. Every cooperative leader in this release also checks every plan before it sends it: it
  refuses a plan that puts a partition in two members' assignments or that gives a partition to a
  member that does not report owning it while another member does (`KafkaJSNonRetriableError`,
  thrown before `beforeSync` and before any SyncGroup is written). Keeping a partition with any one
  member that reports owning it is always allowed; which one keeps it is the assigner's choice. A
  custom cooperative assigner must write the `ownedPartitions` it is given into a subscription of
  version 1 or higher so the leader can see them. See
  [Custom partition assigner](Consuming.md#custom-partition-assigner).

- **Custom partition assigner contracts tightened (existing error classes reached earlier or in new
  places; no new public error class is introduced).**
  - **Real `Array` return contract and null-topic refusal for `assign()`.** In both eager and
    cooperative modes, `assign()` must return a real `Array` (`Array.isArray`) with a valid
    non-negative integer `length` and own indexed `{ memberId, memberAssignment }` rows where
    `memberId` is a string and `memberAssignment` is a genuine `Buffer` (a genuine `Uint8Array`
    brand with `Buffer.prototype` in its prototype chain and no `Proxy` link before it), a string,
    or `null`/`undefined`. A `null` or `undefined` `memberAssignment` is normalized at the outgoing
    plan boundary to a zero-length `Buffer` (`Buffer.alloc(0)`) so SyncGroup always writes valid
    non-null bytes matching Kafka's non-nullable `BYTES`/`COMPACT_BYTES` schema. Overrides of a
    real array's `map`, `forEach` or iterator are ignored. Non-array collections, objects with a
    custom `map`, a `null`/`undefined` or non-string `memberId`, and other `memberAssignment`
    values (such as a plain `Uint8Array`, a non-byte `TypedArray` with `Buffer.prototype`, a
    `Uint8Array` with a `Proxy` in its prototype chain, or an object relying on
    `toString`/`valueOf`), which kafkajs 2.2.4's SyncGroup encoder happened to accept or coerce,
    are now refused with a `TypeError` before `beforeSync` runs and before any SyncGroup is
    written. Sparse holes (including inherited prototype slots), invalid array lengths, and
    non-object rows, which previously failed later inside the SyncGroup encoder, now also fail
    early with `TypeError` at the same boundary. In addition, any decoded assignment row that names
    a null topic with partitions is refused with `TypeError` in both eager and cooperative modes
    before `beforeSync` and SyncGroup (eager opaque assignments that are not valid
    `ConsumerProtocolAssignment` frames remain preserved). The leader captures the returned array
    in one ascending indexed pass into frozen rows and private unpooled `Buffer` storage, so
    mutating returned rows or buffers afterwards has no effect. In TypeScript,
    `GroupMemberAssignment` is unchanged, while `Assigner.assign` now returns
    `Promise<AssignerMemberAssignment[]>` (`memberAssignment: Buffer | string | null | undefined`),
    so callers that invoke an `Assigner` directly through the public declaration must narrow
    `memberAssignment` (for example with `Buffer.isBuffer(...)`) before calling `Buffer` methods.
  - **Unreadable owned partitions in cooperative mode.** A cooperative leader reads every member's
    `ownedPartitions` before calling `assign`. At that leadership ownership gate, any version-0
    header and any legacy kafkajs 2.2.4 version-1 subscription ending cleanly right after
    `userData` are accepted as claiming nothing, and bytes after valid `ownedPartitions` are
    ignored. Passing the ownership gate is separate from successful assignment: once `assign` runs,
    the built-in `cooperative-sticky` assigner still decodes `topics` and `userData` and enforces
    Kafka's non-nullable `Topics` schema, so a version-0 subscription with malformed topics
    (including an encoded null topic list, which public `MemberMetadata.decode` reads as
    `topics: []`, or a one-element list with a null topic name, which `MemberMetadata.decode` reads
    as `topics: [null]`) passes the ownership gate and is then rejected by `cooperative-sticky` with
    `KafkaJSPartialMessageError`. Any other unreadable shape (absent or shorter than the
    2-byte version header, a negative version, a version of 2 or more ending after `userData`, a
    truncated count or row, or a null count or topic name) fails the round before `assign`,
    `beforeSync` and SyncGroup with a retriable `KafkaJSError` (`retriable: true`,
    `type: 'UNREADABLE_MEMBER_SUBSCRIPTION'`, `memberId`, `reason`, no `cause`), naming the first
    offending member in sorted written-id order. The join round retries with backoff; exhausting
    retries surfaces `KafkaJSNumberOfRetriesExceeded` with `restart: true` under the default policy
    (`retry.restartOnFailure` stays authoritative). The group does not rebalance until that client
    is fixed or removed. Eager groups are unaffected: an eager leader does not read
    `ownedPartitions`, and a peer whose topic list cannot be decoded contributes no topics to
    `groupTopics` without throwing, so an eager assigner reading opaque metadata continues to
    receive the raw `members` array.
  - **Offered protocol name collisions, lookup and snapshots.** Two assigners whose different
    declared names serialize to the same UTF-8 bytes (lone surrogates are written as U+FFFD) fail
    consumer creation with `KafkaJSNonRetriableError`; two assigners whose `protocol()` calls offer
    different names with the same UTF-8 bytes fail JoinGroup with `KafkaJSNonRetriableError` before
    the JoinGroup request is written (after coordinator discovery). JoinGroup offers are
    snapshotted once into private storage across the member-id handshake and lookup, and the
    coordinator's selected protocol is matched by the offered wire name rather than only by the
    assigner's declared `name`.
  - **Structured `Group assignment` DEBUG log payload.** The leader's `Group assignment` DEBUG log
    now emits `{ memberId, memberAssignmentBytes }` summary entries instead of raw assignment rows
    and buffers, and skips building that summary when DEBUG logging is disabled. Applications
    parsing that structured DEBUG log entry must read `memberAssignmentBytes` instead of
    `memberAssignment`.

- **Java-compatible assigners are available.** `PartitionAssigners.range`, `.sticky` and
  `.cooperativeSticky` implement the Java algorithms and advertise the Java names `range`, `sticky`
  and `cooperative-sticky`, so a group can mix this client with Java consumers. The export key and
  the name on the wire are different things: the default assigner keeps the wire name
  `RoundRobinAssigner`, which no Java client understands — renaming it would split every existing
  group — and the default assigner list is unchanged at `[PartitionAssigners.roundRobin]`, so a
  consumer you do not reconfigure behaves exactly as before. Rack-aware assignment is opt-in and
  `range`-only (`rackAwareAssignment: true`, below); otherwise `rackId` is sent to the leader and
  ignored when partitions are assigned. One
  small caveat if you run a mixed group: on a shape where more than one balanced sticky assignment
  is equally correct — an incumbent tie-break during a scale-up — a Java leader and a leader running
  this client can pick different ones, so a leader change between the two may move one partition
  more than Java alone would. The result is always balanced and always valid.

- **On the cooperative path, `heartbeat()` no longer throws when a rebalance starts.** With a
  cooperative assigner configured, a `REBALANCE_IN_PROGRESS` no longer propagates out of the
  `heartbeat()` callback into your handler: the call resolves and the rejoin runs in the background
  while your handler keeps its partitions. `consumer.stop()` and `disconnect()` wait for that
  background round to finish before leaving the group, so shutdown is unaffected. On the default
  eager path the behavior is unchanged — the callback still throws and your handler is interrupted.
  If you catch and act on that error today, note that it will stop firing once you opt into
  cooperative rebalancing.

- **A custom assigner that declares a subscription version above 0 now emits that version's
  layout.** The subscription your assigner's `protocol()` builds with
  `AssignerProtocol.MemberMetadata.encode` is a positional format, and the `version` you declare
  decides which fields are written. Previously every declared version wrote the same three fields,
  so a `version: 1` subscription carried a v0 body under a v1 header — readable by another kafkajs
  member and unreadable by anything that decodes it at the version it claims, which is what the Java
  client does. An assigner declaring `version: 0` is byte-identical to before, including the
  built-in round-robin assigner and therefore the default configuration. An assigner declaring
  `version: 1` now emits four more bytes, an empty `OwnedPartitions` list, and higher versions
  likewise write the fields they define, each omitted value taking its Kafka default. On an
  ordinary join each configured assigner's `protocol()` is still called once and its returned name
  and metadata bytes are copied into an immutable snapshot before the request is queued (mutating
  the returned buffer later has no effect). If the member withdraws its owned partitions while that
  JoinGroup is waiting for its write, `protocol()` is called once more with an empty
  `ownedPartitions` list outside the connection queue so the queued frame claims none; if that
  preparation throws or re-enters, the waiting write is refused with a retriable error and the
  round joins again. This is what
  makes a custom assigner's subscription readable by a Java group leader, and it is what a mixed
  Java/JavaScript group needs. If you declared a version whose fields you never send, either drop to
  `version: 0` or start sending them; see the custom-assigner example in
  [Consuming.md](Consuming.md#custom-partition-assigner).

- **An eager rebalance now stops the world before it rejoins, and stale batches are dropped.** On
  the default eager path — and on any rebalance where the coordinator has invalidated this member's
  generation — the consumer stops fetching and waits for every running `eachMessage`/`eachBatch` to
  return before it commits or discards offsets and rejoins, which is what the Java client does by
  only rebalancing between polls. Two things follow. The rejoin is delayed by however long your
  handler takes to return from the batch it is on, bounded in practice by `maxPollInterval`. And a
  batch that was fetched under the previous assignment is dropped rather than handed to your
  handler: its records are fetched again after the group has rejoined, where before they could
  arrive twice — once from the queued batch and once from the new assignment re-reading the same
  offsets. A rebalance also issues exactly one auto-commit now; the heartbeat path and the fetch
  path each used to issue one, so a default eager rebalance sent two OffsetCommits. On the
  cooperative path nothing waits, which is the point of it.

- **`resolveOffset` and `commitOffsetsIfNecessary` are ignored for a partition you no longer hold.**
  This only comes up under cooperative rebalancing, where a round runs alongside your handler. A
  handler that is already running when its partition is revoked still runs to completion — it is
  never interrupted — but its position updates and commits for that partition are dropped, because
  another member owns it by then and committing would roll that member's position back. Batches
  fetched for a revoked partition are dropped before the handler for the same reason. When the
  calling batch is still valid, supplied offsets to `commitOffsetsIfNecessary(offsets)` are filtered
  per partition: retained partitions are committed and revoked partitions are dropped. If that
  calling batch itself has outlived its assignment, the explicit call rejects with
  `KafkaJSCommitFailedError`, even when its payload names a retained partition. The no-argument
  automatic form is skipped for a stale batch.

- **Two ordering details around a rebalance.** The auto-commit a revocation triggers is now always
  sent before `consumer.rebalancing` is emitted; which came first used to depend on which path
  noticed the rebalance. And a rejoin caused by a stale assignment — a fetch that finds the member
  no longer owns what it is fetching — now emits `consumer.rebalancing` and auto-commits like every
  other revocation; 2.2.4 rejoined silently and committed nothing. *What to do:* if you use
  `consumer.rebalancing` to flush your own state, expect it in the stale-assignment case too, after
  the commit.

- **A cooperative rebalance now commits before it releases partitions.** This applies to the
  classic cooperative path you may already be using (`cooperativeSticky`, or any assigner that
  selects the cooperative protocol) as well as to the new consumer protocol. With
  `autoCommit: true`, whatever your handlers resolved on the partitions a round is about to revoke
  is committed before those partitions are pruned. What changes for you: fewer redeliveries after a
  cooperative round, and one extra `OffsetCommit` per round that revokes something. A failure of
  that commit — including a membership that was lost meanwhile — is logged at warn and the round
  proceeds, so nothing new can fail your consumer. With `autoCommit: false` nothing changes: your
  own commits stay yours, and eager rounds already committed everything before rejoining.

- **A stale member epoch is handled per commit under `groupProtocol: 'consumer'`.** When the
  coordinator answers an `OffsetCommit` with `STALE_MEMBER_EPOCH` (113) — the epoch moved on while
  the commit was in flight — what happens depends on who asked for it:
  - An **interval or threshold auto-commit** is logged at error (`Auto-commit rejected with a stale
    member epoch; skipping this one`) and skipped. Nothing is raised, and the next interval commit
    goes out under the epoch the heartbeats have installed by then, so the offsets are committed one
    interval later rather than lost.
  - **`commitOffsetsIfNecessary()` called with no arguments from `eachBatch`** follows that same
    rule, because it is the auto-commit primitive: the call resolves, and the commit it skipped is
    picked up by the next one. If you rely on that call rejecting to detect a failed commit, note
    that this one case resolves instead.
  - **`consumer.commitOffsets(offsets)`**, and `commitOffsetsIfNecessary(offsets)` with your own
    payload, still fail: they reject with a non-retriable error whose message begins `OffsetCommit
    failed with stale member epoch.` and whose `type` is `STALE_MEMBER_EPOCH`. Handle it as you would
    any other commit failure. Each new attempt is built with the latest positive epoch the
    heartbeats have installed, and can still draw 113 if the coordinator moves the epoch again.

  A commit is never sent under a member epoch of 0 or below (a member that is joining, or one that
  has left): it is refused before it is written, an automatic commit is skipped, and
  `consumer.commitOffsets()` rejects with `KafkaJSCommitFailedError` (reason `stale-assignment`).
  This keeps a commit that is still retrying when the consumer leaves from overwriting the offsets
  of the final commit.

  An `OffsetFetch` rejected the same way is re-sent under whatever epoch the heartbeats have
  installed by then, for up to the rebalance timeout, so a first fetch of committed offsets around a
  rebalance can take longer without failing. The retry is abandoned as soon as you call
  `stop()`/`disconnect()`, so a shutdown is not held open by it. Classic consumers see
  `ILLEGAL_GENERATION` for a stale generation, exactly as before.

- **A static member under `groupProtocol: 'consumer'` sends a leave on close and on poll expiry.**
  A static classic member (`groupInstanceId` set) sends nothing when it stops: the coordinator only
  notices at `sessionTimeout`. A static consumer-protocol member instead sends one heartbeat
  carrying member epoch −2, the protocol's "this static member is going away" signal, which tells
  the coordinator about the departure straight away while keeping the assignment reserved for that
  `groupInstanceId` — epoch −2 never removes the member. Two things
  follow for you. The coordinator learns about a shutdown immediately instead of waiting out the
  session timeout. And because a member that still holds a live epoch gives its partitions up
  properly, closing one emits `PARTITIONS_REVOKED` and, with `autoCommit: true`, commits the
  offsets its handlers resolved first — where a static classic member emits neither. The same
  −2 heartbeat is sent when the poll deadline expires, which is the case `POLL_INTERVAL_EXCEEDED`'s
  `isStatic: true` reports. To leave for good, call `consumer.disconnect({ leaveGroup: true })`: it
  sends epoch −1 instead, which removes the member (see "`consumer.disconnect({ leaveGroup })`
  overrides how a member leaves its group").

With consumer group protocol, after a fatal heartbeat the consumer waits for in-flight handlers for up to the resolved maxPollInterval from receipt, or a shorter explicit disconnect deadline. Cleanup and crash reporting can proceed while an old handler promise is still pending. After retirement its commit and heartbeat calls fail locally with CONSUMER_STOPPING. The loss is delivered once to onPartitionsLost (or onPartitionsRevoked when lost is absent) at that deadline, without waiting for the handler. The crash cleanup, `CRASH` and a `disconnect()` joining it wait for that callback to settle, or for the rebalance timeout or an earlier deadline of the first `disconnect({ timeout })` to retire it; the consumer can then run again, and the retired callback's later client calls are refused. A run started after that crash does not wait for the old handler, which can still be running: wait for it yourself if two handlers must not process one partition at once.

- **A fatal membership error never restarts under `groupProtocol: 'consumer'`.** These conditions
  will be answered the same way by every rejoin, so the consumer stops instead of looping: the group
  is at its configured size limit (`GROUP_MAX_SIZE_REACHED`, 81), the static instance id is still
  held by another member (`UNRELEASED_INSTANCE_ID`, 111), the server assignor you asked for does not
  exist (`UNSUPPORTED_ASSIGNOR`, 112), the subscription regex is one the broker will not accept
  (`INVALID_REGULAR_EXPRESSION`, 128), the caller is not authorized for the group
  (`GROUP_AUTHORIZATION_FAILED`, 30), the coordinator rejected the request as malformed
  (`INVALID_REQUEST`, 42), a current heartbeat answered `GROUP_ID_NOT_FOUND` (69) while the member is still in the group or answered with any other error code the heartbeat does not handle (an unrecognized broker error included), a duplicate `groupInstanceId` fenced this member (`FENCED_INSTANCE_ID`,
  82), or the cluster does not implement the consumer protocol at all. Each emits `CRASH` with
  `restart: false` **regardless of `retry.restartOnFailure`** — a callback returning `true` does not
  bring the consumer back. What to do: fix the ACL, the configuration, the assignor name, the
  pattern or the duplicate `groupInstanceId`, and create a new consumer. Classic consumers are
  unaffected — they keep restarting on 30 and 42 as they always have — so only
  `groupProtocol: 'consumer'` users see this.

- **Under `groupProtocol: 'consumer'`, a topic you are not authorized to read is logged, not
  raised.** When the coordinator answers `TOPIC_AUTHORIZATION_FAILED` for part of the subscription,
  the member stays in the group and keeps serving the partitions it can, and the failure is
  reported as an error-level log line (once per distinct message). The Java client raises it to the
  application; this client does not, so the log line is your signal that an ACL is missing.

- **Poll-overrun detection is less immediate under `groupProtocol: 'consumer'`.** Your deadline is
  still `maxPollInterval`, and an overrun still costs the member its partitions. But the expiry is
  noticed on a heartbeat tick, and never while a reconciliation is in flight, so how quickly it is
  noticed is bounded by the heartbeat interval the coordinator asked for rather than by a
  `heartbeatInterval` you configured. Expect the detection to lag the deadline by up to one
  server-driven heartbeat interval.

- **A broker-regex subscription's resolved names follow its applied target.** A name the coordinator no longer assigns is retired after the target applies, unless a literal retains it. It no longer accumulates for the whole membership. Final handlers, eligible commits and revoke work still see the old applied state.

- **A commit for a group that no longer exists rejoins instead of crashing, and the broker's code
  for it changed.** `OffsetCommit` is now negotiated up to v9 against a Kafka 4.x broker. From v9
  the coordinator answers `GROUP_ID_NOT_FOUND` (69) where v8 answered `ILLEGAL_GENERATION` (22) for
  a commit from a member whose group has been deleted (`admin.deleteGroups`, or expiry after
  `offsets.retention.minutes`). This client maps a 69 **on the commit path** to exactly the verdict
  22 has always taken — discard the uncommitted offsets, rejoin, keep running — so a classic
  consumer behaves as it did before. Nothing else about 69 changes: it is still a non-retriable
  "no such group" for `admin.fetchOffsets`, and still the signal that routes a describe to the
  classic API. If you match on the error code in a `CRASH` handler or a log filter, expect 69 rather
  than 22 for this case.

- **`consumer.describeGroup()` returns the unified description.** It is now routed through the same
  describer `admin.describeGroups` uses, so a `groupProtocol: 'consumer'` group describes itself
  correctly instead of coming back as a `Dead` row with `errorCode: 69`. Every field 2.2.4 returned
  is unchanged in name and meaning; the row additionally carries `groupType`, `groupEpoch`,
  `assignmentEpoch`, `assignorName` and `errorMessage`, and each member carries `groupInstanceId`,
  `rackId`, `memberEpoch`, `assignment`, `targetAssignment`, `memberType`, `subscribedTopics` and
  `subscribedTopicRegex`. One value changed: `authorizedOperations` is `null` rather than the raw
  `-2147483648` sentinel when authorized operations were not requested, which is what
  `admin.describeGroups` has always reported and what the `GroupDescription` type declares. A
  deep-equality assertion against the whole row needs updating; reading individual fields does not.
- **On the consumer group protocol, offsets are committed and fetched by topic id.** A consumer with
  `groupProtocol: 'consumer'` against Kafka 4.2 or later sends OffsetCommit and OffsetFetch v10
  (topic ids, KIP-848) when it knows the id of every topic in the request; `UNKNOWN_TOPIC_ID`,
  which a deleted and recreated topic answers, is retried after a metadata refresh. Kafka 4.0 and
  4.1 do not advertise v10, so nothing changes there, and the classic protocol and the admin client
  keep sending topic names. *What to do:* nothing.
- **JoinGroup v7 and SyncGroup v5 check the protocol the coordinator reports.** A coordinator that
  answers a join with a protocol type other than the one the consumer sent (`consumer`), or a sync
  with a protocol type or name other than the join's, now fails the rebalance with
  `INCONSISTENT_GROUP_PROTOCOL` (23, not retriable). A correct broker never does. *What to do:*
  nothing.
- **`consumer.disconnect({ leaveGroup })` overrides how a member leaves its group.** Called
  without an argument, or with anything but an options object, nothing changes: a dynamic member
  leaves, and a static member (`groupInstanceId`) keeps its slot (under `groupProtocol: 'classic'`
  it sends nothing, under `'consumer'` it sends the leave-for-now heartbeat, epoch −2). An argument
  that is not an object is ignored, as in 2.2.4, so `process.on('SIGTERM', consumer.disconnect)`
  still works. `{ leaveGroup: true }` makes any member leave at once, so a static member that is not
  coming back hands its partitions over instead of holding them until its session expires;
  `{ leaveGroup: false }` sends nothing for a dynamic member, so the member, and its partitions,
  stay until its session expires (for a static member it does what the default does). *What
  to do:* static members that should hand over at once: `disconnect({ leaveGroup: true })`. A
  consumer that restarts as the same static member needs nothing. `stop()` takes no option, a
  crash restart keeps the default, and an options object whose `leaveGroup` is not a boolean throws
  `KafkaJSNonRetriableError` before anything is stopped.
- **A topic named beside a `RegExp` in one `subscribe()` is no longer created.** In 2.2.4,
  `subscribe({ topics: ['orders', /^events-/] })` made the broker create `orders` when it did not
  exist and `allowAutoTopicCreation` was on. Now the call resolves, the topic is not created, and the
  consumer reads it once somebody creates it. *What to do:* create the topic before you subscribe.
- **`subscribe()` to a topic that does not exist rejects later and with another class.** With automatic
  topic creation off, 2.2.4 rejected at once with a retriable `KafkaJSProtocolError`. Now the call
  retries first and rejects after about 7 seconds with the default `retry`, with
  `KafkaJSNumberOfRetriesExceeded`: `retriable` is `false`, `type` is still
  `UNKNOWN_TOPIC_OR_PARTITION`, and `cause` is the earlier error. *What to do:* check `error.type`
  instead of the class or `retriable`.
- **A regex `subscribe()` no longer fails while a partition elsewhere has no leader.**
  `consumer.subscribe({ topics: [/re/] })` reads the metadata of every topic, which used to fail
  with `LEADER_NOT_AVAILABLE`, once the cluster's retries ran out, whenever any partition had no
  leader. A topic the expression matches still needs a leader for every partition before
  `subscribe()` resolves. *What to do:* nothing; a spurious failure is gone.
- **`roundRobin` gives each partition only to a member that subscribes to its topic.** When the
  members of a group subscribe to different topics, 2.2.4's `roundRobin` dealt every partition of
  the leader's topics over all members; a member that did not subscribe to a topic dropped its
  partitions with the `RECEIVED_UNSUBSCRIBED_TOPICS` warning, and nobody consumed them until the
  next rebalance. It now hands each partition to the next member, in sorted member-id order, that
  subscribes to its topic, as Java's `RoundRobinAssignor` does, and skips a topic no member
  subscribes to. `sticky` and `cooperative-sticky` likewise no longer hand a partition back to a
  previous owner that has left its topic. When every member subscribes to every topic, nothing
  changes. *What to do:* nothing. The warning still appears when another client leads the group.
- **`groupProtocol` is opt-in and defaults to `'classic'`.** Setting `groupProtocol: 'consumer'`
  moves a consumer to the KIP-848 protocol, where the coordinator computes the assignment and the
  member reconciles it over its heartbeats. It requires Kafka 4.0 or newer with the cluster feature
  `group.version` at 1. Before you change a running group, read
  [Migrating in either direction](Consuming.md#migrating-in-either-direction).

  ```javascript
  const consumer = kafka.consumer({ groupId: 'my-group', groupProtocol: 'consumer' })
  ```

  Options the broker owns under that protocol are rejected at construction rather than ignored:
  setting `partitionAssigners`, `heartbeatInterval` or `sessionTimeout` throws
  `partitionAssigners, heartbeatInterval, sessionTimeout cannot be set when groupProtocol=consumer`
  (naming only the ones you actually set), and setting `groupRemoteAssignor` under the classic
  protocol throws `groupRemoteAssignor cannot be set when groupProtocol=classic`.
  `rebalanceTimeout` and `maxPollInterval` are legal under both. `groupRemoteAssignor` names the
  server-side assignor to ask for (`'uniform'` and `'range'` on a stock 4.x broker); left `null`,
  the coordinator picks. See [Consumer group protocols](Consuming.md#group-protocols).
- **`subscribe({ regex })` is a new subscription form**, available only under
  `groupProtocol: 'consumer'`. The pattern is **RE2, evaluated by the broker**, not a JavaScript
  `RegExp`, so topics created later join the subscription without a client-side metadata poll. A
  consumer subscribes to names or to a regex, never both. A JavaScript `RegExp` inside `topics`
  is matched client-side under both protocols and re-evaluated at existing metadata refresh opportunities. Its clones ignore g/y, and internal topics require an explicit literal name.
- **`maxPrefetchBatches` is accepted but inert.** `0` (the default) and `1` behave identically:
  the fetch loop is exactly what it was. The one-deep prefetch the option was to control measured
  +2.45 % throughput against the ≥ +10 % the design required of it, and was withdrawn on that
  number; the option is reserved so a later release can turn the prefetch on without a
  configuration change. A value of `2` or more is rejected at construction rather than clamped.
  See [Prefetching](Consuming.md#prefetching).
- **A seek or commit made while the consumer is still resolving its initial offsets now wins.** It is no longer overwritten by the older answer. Nothing to change in code; the documented guarantees of `docs/Consuming.md` now hold. If you relied on the older answer overwriting your seek or commit, do the seek or commit again.
- **A seek fences the batches fetched before it.** After `consumer.seek()`, a handler still working on an older batch of that partition, and any work it started, can no longer resolve or commit its offsets, also when the seek fails. Explicit commits from it (`commitOffsetsIfNecessary(offsets)`, `consumer.commitOffsets()`) reject with `KafkaJSCommitFailedError` with `reason: 'stale-assignment'`; treat that as "this batch's offsets are obsolete", not as a rebalance, and do not retry it from the same handler. A seek does not stop a handler that is already running; a seek made from a `consumer.start_batch_process` listener keeps that batch from the handler. `isStale()` now stays true for a batch fetched before a seek of its partition (2.2.4: only while the seek was queued); a rebalance alone does not make it true. As in kafkajs 2.2.4, a seek whose commit fails is not applied and not retried; in version 3 the partition then stays exactly where it was (position, committed offset, halt), the failure rejects `position()` and the fetch loop logs one warning or handles it as any fetch error. *What to do:* await `position()` after `seek()` when the seek must take effect, and call `seek()` again if it rejects. Two seeks of one partition are applied one after the other: the second waits until the first one's commit has been answered, timed out or closed with its connection. If you deliberately committed an older batch's offsets after seeking, commit them from code outside the handler instead. A commit already sent before the seek can still land on the broker, so drain or cancel outstanding work before seeking if that matters.
- **Batch events for a record batch emptied by compaction, and a new optional field in the low-level Fetch result.** When every record of the batches a Fetch returned is gone or below the fetch offset, but the last complete record batch ends beyond it, the consumer now resolves to that record batch's last offset instead of staying put (or moving one offset per fetch). `consumer.start_batch_process` and `consumer.end_batch_process` therefore fire for some batches that were silent in 2.2.4, with `batchSize` 0 and the record batch's last offset as `lastOffset` (and a different `offsetLag`); such a batch is never passed to `eachBatch`. A listener that counts these events or reads `lastOffset` should expect the extra events. A direct `broker.fetch()` caller, or a custom partition assigner that does, sees the optional partition properties `nextBatchOffset` and `nextBatchLeaderEpoch` on a decoded partition that ends in a complete record batch; a partition without a complete record batch does not have them.
- **`consumer.commit_offsets` listeners get a copy.** The event payload is the request as sent and the listener's own copy down to each offset cell. kafkajs 2.2.4 handed out the cells it then cached, so a listener that changed an offset in place changed where the consumer read next. Do not rely on changing the payload.
- **Pass an integer partition id to `consumer.seek()` and `admin.setOffsets()`.** kafkajs 2.2.4 silently ignored a seek with a partition such as the string `'0'`, `-1` or `1.5`; version 3 throws `KafkaJSNonRetriableError` before changing any consumer state (`admin.setOffsets` rejects before it sends any request).
- **`consumer.seek()` reads only a safe-integer number, a `bigint`, a `Long` or a decimal integer string as an offset.** kafkajs 2.2.4 passed the offset through `Long.fromValue`, which turned some wrong values into a different offset instead of failing: `NaN`, `'NaN'`, `'Infinity'`, `'+Infinity'` and `'-Infinity'` became 0, `' 12'`, `'0x10'` and `'+5'` became 12, 16 and 5, a blank string became 0, `true` became 1, `[5]` became 5, a number above `Number.MAX_SAFE_INTEGER` was taken as the number it had already been rounded to, and a value above the int64 range was accepted although no broker can store it. Version 3 throws `KafkaJSNonRetriableError` (`Invalid offset, expected a long received …`, the same class and message shape as before) before changing any consumer state for all of these. A fraction, the number `Infinity`, `'1e3'`, an empty string, `null`, `undefined` and an object were already refused with that error. The accepted values (0 up to 9223372036854775807, and `-1` or `-2` as sentinels) and the error for any other negative offset are unchanged. Pass offsets above `Number.MAX_SAFE_INTEGER` as a string or a `bigint`. A foreign object that only converts to a decimal string, such as a `Long` from the `long` package, was read through that conversion in 2.2.4 and is refused now: pass `String(value)` or `value.toString()`.
- **`consumer.commitOffsets()`, the `commitOffsetsIfNecessary(offsets)` and the `resolveOffset(offset)` of `eachBatch` read an offset the same way `consumer.seek()` does.** kafkajs 2.2.4 passed the offset through `Long.fromValue`, so some of the values listed for `seek` above were committed or resolved as a different offset: `NaN`, `'NaN'`, `'Infinity'`, `'+Infinity'` and `'-Infinity'` as 0, `' 12'`, `'0x10'` and `'+5'` as 12, 16 and 5, `true` as 1, `[5]` as 5, a number above `Number.MAX_SAFE_INTEGER` as the number it had already been rounded to, and a value above the int64 range was accepted. The `commitOffsetsIfNecessary(offsets)` payload form forwarded its offsets to the wire unread and committed the values `Long.fromValue` misread the same way; a fraction, the number `Infinity`, `'1e3'` or an object failed there with a raw `RangeError` or `SyntaxError` and nothing was sent, and `resolveOffset` misread a value the same way before it was resolved. Version 3 throws `KafkaJSNonRetriableError` (`Invalid offset, expected a long received …`, the class and message shape of 2.2.4) before any request is written or any offset is resolved; one invalid offset refuses the whole commit call, so no other partition of it is committed. A foreign `Long`-like object, such as a `Long` of the `long` package, was read in 2.2.4 and is refused now: pass its string. A negative offset to commit is refused with `Offset must not be a negative number`: `commitOffsets` already did so in 2.2.4, and the `commitOffsetsIfNecessary(offsets)` payload form now does too, where 2.2.4 wrote it to the broker. A `topics` that is present in that payload and is not an array is refused with `KafkaJSNonRetriableError`, and the payload is read once and copied, so changing it after the call does not change what is sent. Pass offsets above `Number.MAX_SAFE_INTEGER` as a string or a `bigint`.
- **Sentinel seeks select an explicit boundary.** `consumer.seek({ topic, partition, offset: '-2' })` selects earliest and `offset: '-1'` selects latest on the next resolution, regardless of the subscription's `fromBeginning` setting or `autoCommit`. The following fetch uses the concrete offset returned by ListOffsets. Sentinel seeks change the local position and do not commit a negative sentinel. Concrete-offset seeks retain their existing commit behavior. *What to do:* choose the sentinel for the boundary you intend; do not rely on the subscription default to reinterpret it. If you need a durable group offset change, commit the intended concrete offset explicitly. `admin.setOffsets()` and `admin.resetOffsets()` are not affected: they still store `-1` and `-2` as the group offset. A sentinel commit the coordinator rejects now rejects the `setOffsets` or `resetOffsets` call with that error; 2.2.4 resolved the call without storing the offset.

- **A `read_committed` consumer no longer receives records of an aborted transaction whose producer
  also wrote a data record keyed with four zero bytes.** A corrupt batch is a typed
  `KafkaJSCorruptRecordError` inside the decoder.
- **A partition stops at a corrupt record batch instead of stalling silently.** The consumer delivers the records before the batch, reports `consumer.partition_halted` once (`offset` is the batch's first offset) and keeps the other partitions running; it never commits past the batch on its own. *What to do:* to skip the batch, `consumer.seek` the partition to a later offset (a seek from the `consumer.partition_halted` listener works, but the event fires before the records ahead of the batch are processed, and the seek also drops them); a rebalance that revokes the partition, a recreation of its topic or a restart also clears the halt, and a recreated topic does not inherit it. A CRC mismatch halts its partition with reason `checksum` and no `nextOffset`; the other partitions keep delivering.
- **Topics named after `Object.prototype` members work.** If you renamed topics to avoid `__proto__`, `constructor`, `toString`, `hasOwnProperty` or `valueOf`, you can stop: they work with every built-in partition assigner, and nothing else changes. A custom assigner that decodes a `MemberAssignment` gets every topic as an own entry of `assignment`.
- **A short broker outage no longer crashes a classic consumer.** With the default `groupProtocol: 'classic'`, a lost connection, a request timeout or a moved coordinator on the consumer's own requests (the join, Fetch, heartbeat, automatic commit) is retried without `consumer.crash`, without a `restartOnFailure` call and without a rejoin, until that kind of request has failed for `sessionTimeout` since its first failure with no success. The consumer logs a warning, "Lost a connection while fetching, trying again" or "Lost the group coordinator while joining, trying again". A longer outage crashes as before, with the same error; while some leader still answers, a lost connection to another leader is retried until its partitions move, as the Java client does. Errors your handler throws, a lost connection of its own included, count against `retry.retries` as before, except that a classic member retries an OffsetCommit `COORDINATOR_LOAD_IN_PROGRESS` (14) propagated from `eachBatch`'s `commitOffsetsIfNecessary` as a commit outage until `sessionTimeout`, and rides out a `NOT_COORDINATOR` (16) that a handler propagates from its `heartbeat()` or `commitOffsetsIfNecessary()` callback like the request that raised it, until `sessionTimeout`, without spending `retry.retries`. A consumer with `groupProtocol: 'consumer'` keeps its counted retries for its join. A lost connection, a request timeout or a moved, unavailable or loading coordinator on the requests of its running fetch loop is retried without spending `retry.retries` and without a time limit, until the requests succeed again, the coordinator reports the membership lost, a handler overruns `maxPollInterval` or you stop the consumer. *What to do:* if you used `consumer.crash` to learn of broker bounces, read those warnings instead, or lower `sessionTimeout` to bound the ride. `restartOnFailure` still decides every crash.
- **`NOT_COORDINATOR` no longer makes a classic member rejoin.** The member looks the coordinator up again and keeps its partitions, so a coordinator move (a broker restart, a preferred-leader election) no longer rebalances the group. A cooperative member's `heartbeat()` callback still resolves on it until its heartbeats have failed for `sessionTimeout`. *What to do:* if you counted `REBALANCING` events with reason `coordinator-changed`, they no longer come for a coordinator move, `COORDINATOR_LOAD_IN_PROGRESS` included.
- **Heartbeat retry backoff is capped, and a lost member stops further delivery.** With `groupProtocol: 'consumer'`, heartbeat retry backoff is capped at 1 000 ms, even when `retry.maxRetryTime` is larger. If you relied on `retry.maxRetryTime` to slow those heartbeat retries, they are now capped at 1 s. Coordinator lookup and request duration can still take longer. Under either protocol, once the consumer learns its membership is lost, `eachMessage` stops before the next message and batches not yet handed to a handler are dropped. An `eachBatch` handler already running keeps its batch, but commits under the lost membership are refused. Records not committed are delivered again from the last commit to whoever owns the partition next, this member included after its rejoin. No application change is required.
- To skip a halted batch, `consumer.seek` the partition to the event's `nextOffset` (or later) when it has one; a rebalance that revokes the partition or a restart clears the halt. Offsets the client derives itself never cross the bad batch; a commit you make yourself keeps its ordinary meaning. Raise `maxDecompressedBatchBytes` if you legitimately produce larger batches. The bound is per batch and counts decompressed bytes; the same value also sets a **derived ceiling of `max(1, floor(value / 512))` records per batch**, so a batch can pass the byte limit and still halt the partition for its record count, and raising the option raises both. Size it against `maxBytes`, the number of brokers and the heap (decoded records cost 208 to 321 bytes each)
- `maxDecompressedBatchBytes` is also the budget of one whole Fetch answer: its compressed batches together decompress to at most that much, and all its batches together decode records and headers costing at most that much at 512 bytes per record and 256 bytes per header; a partition put off earlier gets one full-size turn, used by its first compressed batch or by an uncompressed batch whose records or headers do not fit. A batch that does not fit is fetched again later, never skipped and never a halt, so a partition late in a large answer can be delivered a few rounds later; a single batch above the byte limit, or past the per-batch record or header ceiling, still halts its partition. kafkajs 2.2.4 had no expansion limit at all. No application change is required; raise the option if your normal answers hold more compressed data, records or headers than it allows
- Code that handled the CRC crash through `restartOnFailure` or `consumer.on(CRASH)` should listen to `consumer.partition_halted` (reason `checksum`) and `seek` past the batch if it must skip it; a checksum halt has no `nextOffset`, so you choose the offset

- A consumer that stops heartbeating is now detected up to 15 seconds later (45 s instead of 30 s), and a static member may restart within 45 s without a rebalance. Set `sessionTimeout: 30000` to keep the old value. The KIP-848 session is the broker's `group.consumer.session.timeout.ms` and is unchanged

- **`resume()` and `seek()` wake an idle fetcher at once** (see [Consuming](Consuming.md)). In 2.2.4 a consumer whose partitions were all paused slept for up to `maxWaitTimeInMs` before it noticed a `resume()`. Nothing to do; code that slept after `resume()` to ride out the wait can stop.

- **A broker joining or leaving no longer pauses the other fetchers.** 2.2.4 stopped every fetcher, waited for all in-flight long polls and recreated them. 3.0.0 keeps the fetchers of surviving brokers running, starts a new broker's fetcher at once, and stops only a departed broker's fetcher. Nothing to do; there is at most one fetcher, and one Fetch in flight, per broker. This applies to subscribe/group consumers; a manual (`assign`) consumer behaves as described in [Consuming](Consuming.md#manual-assignment).

- **An unreachable broker no longer stalls the other fetchers.** 2.2.4 stopped and restarted every fetcher each time a fetch lost its connection. 3.0.0 backs off and retries only that broker's fetcher while the others keep fetching. Outage limits, warnings and events are unchanged. Nothing to do. This applies to subscribe/group consumers; a manual (`assign`) consumer behaves as described in [Consuming](Consuming.md#manual-assignment).

Pausing some partitions of a topic that is paused as a whole, including from a handler's `pause()`, keeps the rest of the topic paused. 2.2.4 resumed the rest of the topic. Call `resume` for the topic to clear a topic-wide pause.

If you paused a topic and an operator recreated it, pause it again after you see `consumer.cluster.topic_recreated`. Pausing a topic before it is assigned still works and lasts until the subscription changes.

Admin offset-operation results and broker commits are unchanged. Idle local state can be released before `admin.disconnect()`; do not rely on an admin object retaining offsets from an earlier completed operation.

Groups whose members subscribe to different topics now assign every subscribed partition. A custom assigner that should assign topics other members subscribe to reads `groupTopics` and `groupTopicMetadata`; one that ignores them behaves as before.

A member that receives no partitions now gets a valid empty group assignment. No application change is needed. Custom assigners should include every member in their result, using an encoded empty assignment for a member with no partitions.

A custom assigner that gives a member the same partition twice, or writes one topic in two rows of a member's assignment, no longer makes the member fetch the partition twice or lose the earlier row. The member takes each topic once, with the partitions of all its rows and each partition once, and logs one warning per assignment that names the repeats; the repeats themselves cause no rejoin (a cooperative round that independently requires a follow-up after revocation still rejoins). `AssignerProtocol.MemberAssignment.decode` also joins repeated topic rows in row order, intentionally merging any null-name row into the literal `"null"` topic key. In 2.2.4 `GROUP_JOIN`, `onPartitionsAssigned` and the Fetch listed a repeated partition twice, and only the last row of a repeated topic was kept. *What to do:* fix the assigner so it names each partition once; until then the warning shows which partitions it repeated.

- **Classic joins after connection loss.** No application change is required. KafkaJS 2.2.4 could discard the id assigned by `MEMBER_ID_REQUIRED` when the following JoinGroup failed; 3.0.0 reuses it while the same classic membership remains active. A consumer that restarts after its join or sync round expired rejoins under that id too. `UNKNOWN_MEMBER_ID` clears it before a fresh join. `FENCED_INSTANCE_ID` remains fatal and does not trigger automatic restart. Leave, stop, disconnect and membership rebuild discard the local id even when no LeaveGroup is sent or its acknowledgement is lost. Static members keep their configured `groupInstanceId` and existing leave policy; retaining a broker slot does not retain the local member id. A new consumer starts without a member id. This reduces retry-created abandoned members; it does not guarantee progress during an outage. No option restores the old behavior.

- **A classic consumer refuses group answers it cannot use: JoinGroup retries, SyncGroup waits holding nothing, then best-effort leave and stop.** The usual source of an unusable SyncGroup assignment is a custom assigner or an older group leader that writes broken bytes for a member: for example one byte, a null partition list or a row without a topic name. A correct coordinator relays those bytes unread, and the leader may write them again for the next rebalance. KafkaJS 2.2.4 read such assignments in different ways: one byte or a null topic list as nothing assigned, so that member ran with no partitions for as long as the leader kept writing them; a null partition list as that topic having none, keeping the other rows; a null assignment, or one that ends inside a field, as a failed join. In 3.0.0, JoinGroup and SyncGroup refusals recover separately. A JoinGroup answer no Kafka coordinator sends is refused with the warning `Refused a group answer this member cannot use` and the member joins again through the join retries; a later attempt that gets no JoinGroup answer (such as a connection loss or coordinator lookup failure) retains the previous refusal across outage continuations, and a join that exhausts retries, `retry.maxTotalTime`, or the original round deadline while its last received JoinGroup answer was refused fails with a non-retriable `KafkaJSPartialMessageError` (`restart: false` by default). On a refused SyncGroup assignment, the member installs nothing and releases what it held at once before any verification exchange (a cooperative member reports it with `PARTITIONS_LOST` and its lost callback, fences its prior handlers and commits nothing more for it). It stays in the group holding no partitions, keeps heartbeating, logs the error `Refused an assignment this member cannot use; it holds no partitions` (with `groupId`, `memberId`, `generationId`, `error` and `waitMs`), sends one same-generation SyncGroup that uploads nothing as an opportunity for a stable group to return stored bytes without a rebalance (if that check gets no answer or hits the original round deadline, the member remains holding nothing in the same refusal wait without resetting or restarting it), and then joins only the rebalances the coordinator starts, logging the error again for each refused generation. A usable assignment ends the wait: a transient repair or a rolling deploy that replaces the leader within the wait needs no action. The wait is at most `min(maxPollInterval, 5 minutes)` from the first refused assignment, and nothing resets it; no option changes it. When it passes, terminal cleanup runs without waiting for any retired pre-refusal cooperative handler that has not returned (its operations remain fenced): the member makes one best-effort `LeaveGroup` attempt — including static members by default, with their `groupInstanceId` (nothing is sent without a member id or a usable coordinator route, a failed leave is logged, and if the leave cannot be sent or fails the coordinator may retain the member's slot until session expiry) — and the consumer stops with a non-retriable `KafkaJSPartialMessageError` naming the group, the member, the wait and the last refusal; the `consumer.crash` event says `restart: false` under the default policy. A join that ends on a refused JoinGroup answer makes the same best-effort leave and stops the same way. While a member waits, its partitions are consumed by no one. A `restartOnFailure` callback receives the error like any other; if it returns true, the consumer restarts and waits again (unless expiry was forced while an old handler remained pending). A group leader on 3.0.0 reads what its own assigner wrote with the same reader before it sends it, and stops before SyncGroup with a non-retriable `KafkaJSNonRetriableError` of type `INVALID_ASSIGNER_OUTPUT` naming the assigner (or `TypeError` with `type: 'INVALID_ASSIGNER_OUTPUT'` for a null topic with partitions), sending no SyncGroup and making one best-effort `LeaveGroup` attempt, a static leader too. *What to do:* fix the assigner that writes the assignment, then start the stopped consumers again; watch for the error log to act before the wait ends, or call `disconnect()` yourself to hand the partitions over sooner. No option restores the old behavior. Give each partition assigner a name that is valid UTF-8: a name with a lone surrogate is sent as U+FFFD, and two names that are sent as the same bytes are refused when the consumer is created. An assignment that repeats a partition or names a topic in two rows is still used, each partition once, with the warning `Consumer group assignment named a topic or partition more than once, using each once`.

- **The KIP-848 leave builder supplies only member identity; other fixed wire fields carry no-update defaults.** Nothing to do; the coordinator ignored the extra fields

- **A named topic a KIP-848 member is assigned before its name is known is found promptly.** Nothing to do

Connection or coordinator failures in the consumer protocol no longer spend the fetch loop's retry count while the client reconnects. Handler errors keep their existing retry treatment. Use stop/disconnect to end recovery, and keep handling membership loss and fatal errors. This does not change the three stale-member-epoch commit rules or add a background automatic-commit timer.

- **Rack-aware range assignment is opt-in.** Set `rackAwareAssignment: true` with `partitionAssigners: [PartitionAssigners.range]`, member rack IDs and broker rack labels to use it. The default is false; sticky, cooperative-sticky and round-robin ignore it. A Java leader can still rack-match with the option off on JavaScript members, so mixed-leader assignments can differ.

- **Offset reset policies and the halt reasons.** Switches on `consumer.partition_halted` must handle `'no-offset'` and `'offset-out-of-range'`. The no-offset branch has `offset: null`; out-of-range has a decimal offset or null. Existing corrupt/decode branches keep decimal offsets and the inherited codec, limit and nextOffset fields. The `ConsumerOffsetReset` duration form requires TypeScript 4.1 or later. The default of `fromBeginning` stays unchanged, but the value must now be a boolean: a string, a number or `null` makes `subscribe()` reject with `KafkaJSNonRetriableError` (the message names `auto.offset.reset`). 2.2.4 used any truthy value as `true`, so the string `'false'` also read from the beginning. Pass `true` or `false`, or leave it out. Explicit `fromBeginning` may accompany only its matching earliest/latest policy; either explicit boolean conflicts with none or by_duration. With by_duration and autoCommit disabled, no reset or subsequent seek automatically commits a timestamp, sentinel or real offset. Commit an actual offset explicitly when required.

- If you subscribed a RegExp and relied on a fixed set of topics, pass the names instead: a consumer of literal names behaves as before. Internal topics are excluded from regex matches only; subscribe to one by name to read it. A pattern consumer caches the metadata of every topic in the cluster; on a very large cluster prefer a narrower pattern or the broker-side `subscribe({ regex })` under `groupProtocol: 'consumer'`. Subscription matching ignores g and y flags (other flags/partial matching preserved). A post-initial-discovery addition without incarnation-continuity proof starts from its reset policy, including conservatively a newly discovered name; initial subscription and continuously observed incarnation preserve ordinary committed-offset behavior. A post-initial addition without a usable topic ID is withheld from Fetch and OffsetFetch until metadata establishes its incarnation. Narrower patterns reduce matching/assignment work, not all-topics metadata bytes. metadataMaxAge (default 5 minutes) permits refresh at opportunities; blocked application handlers can delay discovery beyond it

- Pass a `groupId` for any consumer that subscribes. A consumer that only `assign`s partitions may omit it and reads without a group; null/empty/non-string groupId reject, groupMetadata also needs a group.
- Treat a mismatching-group OffsetFetch refusal as an invalid broker response; do not use offsets from another group.
- **Awaited rebalance callbacks are opt-in.** Pass `rebalanceListener` to `consumer.run` to load offsets before delivery or save final positions before ownership is released. An ordinary callback failure finishes only the still-live round and then crashes the run with `KafkaJSRebalanceListenerError`; the callback is not retried. Expiry, also while the round waits for a running handler of a revoked partition, fences and cleans the failed round and crashes the run with the same error, reason `timeout`. The crash reports `restart: false` unless `retry.restartOnFailure` returns `true`. The lost callback defaults to revoked, but lost partitions cannot commit. Client calls from a settled, expired or retired invocation are refused, even after a new run starts. A valid callback may request stop/disconnect/unsubscribe without awaiting its own round; the request settles on the next microtask, before cleanup completes. Manual consumers reject listeners. A run without a listener keeps its existing behavior.
- **A non-converging rebalance chain.** kafkajs 2.2.4 had no cooperative rebalancing and no round limit: each rebalance was one rejoin, repeated as often as the group asked. In 3.0.0 a classic-protocol consumer with a cooperative assignor allows 20 consecutive rounds in one rebalance chain; when a 21st round is required it raises `KafkaJSRebalanceNotConvergedError` (message `cooperative rebalance did not converge in 20 rounds`, `retriable: true`, extends `KafkaJSError`). The error reaches the crash policy itself, never wrapped, wherever the chain ran. Under the normal return contract of `retry.restartOnFailure`: without one, the consumer restarts after `retry.initialRetryTime`; with one, it receives this error (match it with `instanceof KafkaJSRebalanceNotConvergedError` or its `name`) and true restarts, false leaves the consumer stopped. A callback that throws defaults to a restart, and a stop or disconnect during the decision or the retry delay cancels the restart even after true. The restarted consumer resumes from the committed offsets (offset reset rules apply where none is committed), so records processed since the last commit can be delivered again. A classic consumer with an eager assignor (the default) needs no action: like kafkajs 2.2.4 it has no round limit and keeps rejoining while another round is owed, logging `Rebalance is still running` at WARN after every 20 completed rounds when another is due. Consumers with `groupProtocol: 'consumer'` (KIP-848) never raise it and do not stop on a round count: they wait the heartbeat interval clamped to 100 ms–5 s between rounds and log `Reconciliation is still running` at WARN after every 20 completed rounds when another is due; see "Consumer group protocols → Limitations" in docs/Consuming.md for what this means at startup.

With autoCommitInterval or autoCommitThreshold set, batch-end commits occur only when either condition is eligible at a processing/check opportunity. There is no background commit timer: a short batch followed by idle time waits for another opportunity. Fewer commits can increase replay after a crash beyond the last broker-confirmed offset. Remove both knobs for per-batch commits. Classic graceful stop, disconnect and unsubscribe now attempt a final automatic commit when eligible; use autoCommit:false and explicit commits if you need to control that attempt. A successful graceful final commit can make broker offsets equal eligible processed positions; timeout, lost ownership or a failed attempt can leave them behind.

Call consumer.disconnect({timeout:3000}) to bound this run's cleanup. Timeout is an integer from 0 to 2147483647 milliseconds; zero starts no final commit or leave, while omission retains natural waiting. The first concurrent disconnect controls timeout and leaveGroup. An invalid timeout rejects with KafkaJSInvalidConfigurationError before stopping; operational cleanup of a valid call resolves after fencing the captured run. Application callback promises can remain pending, but their expired run or hook identity cannot change a replacement. process.on('SIGTERM',consumer.disconnect) remains valid.

retry.maxTotalTime adds a public-entry deadline only to consumer commitOffsets, committed, position and describeGroup. Unset keeps their prior behavior. A timeout does not prove an already-transmitted commit absent: read broker offsets before deciding what to replay. Automatic close commits can reach an eligible valid prefix below a corrupt/decode halt and cannot derive progress across the unreadable batch. A no-offset reset halt adds no derived progress. Recreation reset debt is settled only by a confirmed concrete commit for the current incarnation.
- **Leader elections:** Nothing to do. A consumer that logged repeated `LEADER_NOT_AVAILABLE` rejoins during a leader election will no longer rejoin.
- **Follower fetching:** No option change; rack-aware follower fetching avoids a replica known offline.
- Fetch sessions are opt-in. Set `fetchSessions: true` to enable them. The default remains `false`, so existing consumers keep full Fetch requests.

- **A deleted subscribed topic no longer stops the consumer.** When a metadata refresh answers `UNKNOWN_TOPIC_OR_PARTITION` for a topic the consumer already subscribed to or assigned, the other topics keep consuming and the missing topic stays subscribed; it is asked for again within a second and read again once it is recreated, with the usual [topic recreation](Consuming.md#topic-recreation) reset. kafkajs 2.2.4 crashed and restarted the consumer (`CRASH` with `restart: true`) until the topic came back. If you relied on that crash to notice a missing input on a literal subscription or a manual assignment, listen for `consumer.events.TOPIC_METADATA_STATUS` (or the `kafkajs.consumer.topic_metadata_status` diagnostics channel): `status: 'unavailable'` when the topic goes missing, `status: 'available'` when its metadata is back, once per change, with a warning log for the first. `available` describes metadata only. A broker can answer this code for a topic you may not describe, so treat a topic that stays unavailable as missing input. Under a broker-side `regex` the coordinator can stop assigning a deleted match before or without a status event; a match that was never acquired emits no revocation. The recreated topic is read from the position your reset policy gives (`fromBeginning`), as for any [topic recreation](Consuming.md#topic-recreation).


### Admin

Share administration is additive. Each new method accepts `apiTimeout` under the existing admin deadline. Per-item errors remain data; offset-method group errors throw. Use `deleteGroups` for an empty share group and `describeShareGroups` for share membership. For an empty share group, compose fetchTopicOffsets or fetchTopicOffsetsByTimestamp with alterShareGroupOffsets to reset offsets.

For share membership use admin.describeShareGroups. Existing admin.describeGroups outcomes on share ids are captured and pinned per supported broker line; see the Admin guide and describeGroupsShareGroup fixture. Generic admin.deleteGroups is the share-group deletion equivalent, proved against a live Kafka 4.3.1 and 4.4.0: it deleted an empty share group (errorCode 0) and refused a share group that still had a member with NON_EMPTY_GROUP (68), leaving the group and its member in place.

- **`setOffsets` and `resetOffsets` report a failed commit.** In 2.2.4 a reset whose offset commit timed out or was refused with a retriable or member error resolved as if it had worked, and the group kept its old offsets. Version 3 writes the offsets with one OffsetCommit that carries no member, as the Java admin does, and rejects unless every partition was accepted: a `KafkaJSAggregateError` lists each partition that was not committed (`error.errors[i].partition`, `.type`, or `.cause` for a partition whose commit got no answer), or the request's own error if the coordinator never answered. Partitions an aggregate does not list are committed; after any other rejection, assume nothing about which partitions were written. The call no longer joins the group as a temporary member, so it causes no rebalance and no longer converts an empty consumer-protocol group to a classic one. A group that does not exist is still created, now with an empty protocol type, so tooling that filters groups on protocol type `consumer` can see it differently; a classic group that is already empty keeps its earlier empty-since time for offset expiry, which the temporary member's join and leave used to refresh, so offsets set on a group that has been empty for a while expire `offsets.retention.minutes` after the group became empty, not after the reset: start its consumers before then. A partition the topic does not have is now sent and its `UNKNOWN_TOPIC_OR_PARTITION` refusal rejects the call (2.2.4 dropped it and resolved, also when every named partition was out of range). An offset that is not a decimal integer string or a safe integer number, such as `'NaN'`, `'Infinity'`, `'   '`, `'0x1F'`, `true` or `[]`, is now refused before any request; 2.2.4 committed it as `0` (or `1` for `true`). *What to do:* await the call and treat a rejection as "not confirmed": a commit that timed out may still have been applied. Retry the partitions in `error.errors`, or the whole call; sending it again writes the offsets again, over any offset committed in between, even when the value is the same.
- **Admin lifecycle.** Admin operations after disconnect reject without dialing until an explicit connect opens a new lifecycle. Call `await admin.connect()` to resume; legacy implicit reconnection after close is no longer supported. Concurrent closes share cleanup and cannot affect the replacement lifecycle. `disconnect({ timeout })` accepts an integer from 0 through 2147483647 milliseconds; omitted timeout drains naturally, zero forces close immediately, and invalid object options reject before mutation. Non-object signal-handler arguments remain ignored. A forced close cannot undo a mutation already transmitted; inspect broker state before repeating it.

- **An admin `connect()` that waits for a `disconnect()` in progress rejects with `KafkaJSNonRetriableError` if another `disconnect()` is called before it starts.** Such a call waits until the close in progress finishes. If another valid `disconnect()` is called while it waits, whether it joins that close or is called after that close has finished, the waiting `connect()` is cancelled: it rejects with `KafkaJSNonRetriableError`, emits no `CONNECT` and opens no connection; the admin stays disconnected and its operations keep rejecting until an explicit `connect()`. An invalid `disconnect()` (a bad `timeout`) rejects on its own and does not cancel the waiting call. In 2.2.4 `connect()` did not wait for a close and a later `disconnect()` never made it reject. *What to do:* catch `KafkaJSNonRetriableError` from a `connect()` made during shutdown and treat it as cancelled by that shutdown. To reconnect on purpose, await every `disconnect()` first, then call `await admin.connect()` again.

- **Token-admin diagnostics.** Token-admin response data and failure payloads are filtered before logging, including when buffer diagnostics are enabled. Use the stable error class, type/code and broker fields for diagnosis. The authorized caller still receives the token HMAC as a Buffer; do not depend on raw diagnostic payloads.

deleteOffsets resolves with one row per requested partition and never throws for a row's own error, so check every row's errorCode (or error) before treating the offsets as deleted. Only the group-level refusals GROUP_AUTHORIZATION_FAILED (30), GROUP_ID_NOT_FOUND (69), INVALID_GROUP_ID (24) and NON_EMPTY_GROUP (68) reject. Any other whole-response error is copied onto every requested partition: COORDINATOR_LOAD_IN_PROGRESS (14) is first sent again to the same coordinator within the retry budget and the call's deadline: if the retry budget is spent first, the rows carry 14, and if the call's deadline passes first, the call rejects with KafkaJSTimeout; COORDINATOR_NOT_AVAILABLE (15) and NOT_COORDINATOR (16) are returned at once on every partition, with no new coordinator lookup, where earlier 3.0.0 prereleases looked the coordinator up again and retried. A resolved call is therefore not proof of deletion. fetchOffsetsForGroups returns each group's own result and batches by coordinator, falling back to single-group requests below OffsetFetch v8. requireStable defaults to false; an explicit stable read requires v7 or later. A call deadline does not recall a deletion already transmitted.

Group visibility and the admin client.

- **`admin.listGroups()` rejects with the retrier's error class.** Every per-broker call now runs
  inside the configured retrier, so what you catch is `KafkaJSNonRetriableError` (or
  `KafkaJSNumberOfRetriesExceeded` once the budget is spent) with the broker's error on `cause`,
  where 2.2.4 surfaced the raw `KafkaJSProtocolError`. `.type` and `.code` are still on the error
  you catch; `catch (e) { if (e.name === 'KafkaJSProtocolError') … }` is not. The one exception is a
  filter this broker's version cannot serve, which still rejects with the
  `KafkaJSServerDoesNotSupportApiKey` instance itself, `apiKey` and `apiName` intact.

- **`admin.listGroups()` rows always carry `groupState` and `groupType`.** Against a broker whose
  `ListGroups` version has neither field (v0–v2) they are decoded as `''` rather than being absent,
  so one row shape works at every version. A deep-equality assertion against a pre-v3 row needs the
  two keys.

- **`admin.describeGroups` and `consumer.describeGroup()` negotiate `DescribeGroups` up to v6, and a
  group that does not exist is reported differently.** Against a 4.x broker the request used to be
  capped at v2, where a missing group came back as a row in state `Dead` with `errorCode: 0`. At v6
  the broker answers `GROUP_ID_NOT_FOUND` (69) with a message. The row keeps its shape —
  `state: 'Dead'`, `members: []`, `protocol: ''`, `protocolType: ''` — and now also carries
  `errorCode: 69` and the broker's `errorMessage`; the call still resolves, is not retried (69 is
  not retriable) and returns one row per requested group id. Both calls ask the consumer-protocol
  API, `ConsumerGroupDescribe`, first, and an error that API reports for one group no longer
  fails the whole request: it is carried on that group's row as `errorCode`/`errorMessage`
  while the other groups come back normally. Every other group-level error that `DescribeGroups`
  itself reports still fails the call and is still retried exactly as before. A coordinator that
  is loading or has moved is retried on the configured budget as before, and a transport or
  coordinator error that outlives it still fails the call. Rows now follow the first occurrence
  of each encoded group id across coordinators and both APIs. Rows also gain `errorMessage`
  and `authorizedOperations`, and members gain `groupInstanceId` (static membership). *What to do:* code that tested
  `state === 'Dead'` keeps working; code that reads `errorCode: 0` as "the group exists", or
  compares a whole row for deep equality, needs updating.
- **`createTopics` with `waitForLeaders` no longer fails while a new topic propagates.** On KRaft
  the broker that took the request can need a few seconds to know the topic; the leader wait used
  to fail with `UNKNOWN_TOPIC_OR_PARTITION` (code 3) in that window and now keeps waiting, within
  `timeout` (10 s when it is not set); a code 3 that never clears ends as a `KafkaJSTimeout`.
  *What to do:* nothing; a spurious failure is gone.
- **`DeleteGroups` throttling is honoured.** Against a 4.x broker kafkajs 2.2.4 negotiated
  `DeleteGroups` v1, whose decoder reported `clientSideThrottleTime` as `undefined` whatever the
  broker sent, so a broker that throttled the request was never waited out on that connection. The
  client now negotiates v2; v1 and v2 report the number (`0` when the broker did not throttle; v0
  reports `throttleTimeMs` only) and the connection waits it out as it does for every other API
  (KIP-219). `admin.deleteGroups()` results are unchanged. *What to do:* nothing.
- **Cluster-default broker configs can be described and altered.** `admin.describeConfigs` and
  `admin.alterConfigs` threw `KafkaJSNonRetriableError` (invalid resource name) for a `BROKER`
  resource whose name is the empty string. That name now stands for the cluster-wide default broker
  config, and all three config methods send it to the controller. Every other resource type still
  needs a non-empty name. *What to do:* nothing.
- **`createTopics`, `deleteTopics` and `createPartitions` retry a quota refusal.** On a cluster
  with controller-mutation quotas (KIP-599) a broker now refuses with `THROTTLING_QUOTA_EXCEEDED` a
  request it used to slow down, because the client negotiates CreateTopics v7, DeleteTopics v6 and
  CreatePartitions v3, where 2.2.4 sent v3, v1 and v1, which the broker throttled but did not
  refuse. The broker checks the quota before it records anything for a topic, so the client sends
  only the refused topics again within the `retry` budget and the call's deadline; a topic the
  broker accepted is never sent again. The connection that received the refusal holds its next
  request for the throttle time the broker reports, for at most 60 seconds; a retry that goes to another broker's
  connection is not held by it. A call that succeeded under 2.2.4 still succeeds, a little later;
  one that outlives the budget rejects with `KafkaJSNumberOfRetriesExceeded`, whose `cause` is the
  quota error (`KafkaJSDeliveryTimeout` when a configured `retry.maxTotalTime` would end before the
  next attempt). `deleteTopics` and
  `createPartitions` retry only when every topic that failed in the answer was refused by the
  quota. `deleteTopics` sends a refused topic again by the topic ID the answer gave for it, also
  when the call named it, so a topic deleted and recreated under that name during the wait is not
  deleted; a refusal without an ID (DeleteTopics v5 and older, or a null ID) is final. Errors
  still name the topics you passed. *What to do:* nothing.
- **Admin and broker results gain keys.** Nothing was renamed or removed; code that compares whole
  objects sees more keys. `admin.fetchTopicMetadata()` topics gain `topicId` (`null` when the broker
  sends none) and `isInternal`, on the Metadata path and on the new `useDescribeTopicPartitions`
  path (the item "Metadata results gain fields", under *Protocol*, covers `cluster.metadata()`).
  `admin.describeConfigs()` entries gain `configType` and `documentation`. At broker level
  `createTopics` results gain `numPartitions`, `replicationFactor`, `configs`,
  `topicConfigErrorCode` and `topicId`, and `deleteTopics` results gain `topicId` and
  `errorMessage`. `admin.createTopics()` still resolves a boolean: read the id with
  `fetchTopicMetadata`. *What to do:* snapshot tests over these objects need the new keys.
- **New admin methods and enum values.** `admin.incrementalAlterConfigs` and
  `admin.removeMembersFromConsumerGroup` are new, with the enums `AlterConfigOpTypes` and
  `ConfigTypes`, the values `ConfigResourceTypes.GROUP` and `CLIENT_METRICS`, `ConfigSource` 7 and 8
  and `AclResourceTypes.USER`, and the options `includeDocumentation` on `describeConfigs` and
  `useDescribeTopicPartitions` on `fetchTopicMetadata`; all of it is additive. Both new methods
  resolve one result per item and do not throw for an item's own error, so check each result's
  `errorCode` (or its `error`). Prefer `incrementalAlterConfigs` over `alterConfigs`, which replaces
  a resource's whole dynamic config.
- **`describeCluster`, `listTopics` and `fetchTopicMetadata()` no longer fail while a partition
  has no leader.** Neither do the admin calls that refresh the metadata first, such as
  `createTopics` and `describeConfigs`, unless one of the admin's target topics (a topic it has read
  or reset offsets of, or deleted records from) has a partition without a leader. They used to fail
  with `LEADER_NOT_AVAILABLE`, after retries, whenever any partition in the cluster had no leader.
  `fetchTopicMetadata()` with no topics now returns such a partition with its `partitionErrorCode`
  and `leader: -1` instead of waiting. *What to do:* code that used `fetchTopicMetadata()` to wait
  for leaders should name the topics: a named request still waits.
- **A written admin mutation with no usable answer is never sent again.** If the broker's answer is missing
  or cannot be decoded, the call rejects with `KafkaJSUnknownOutcomeError` (`retriable: false`).
  Its `requests` lists the unresolved requests and their items where available. The mutation
  may already have applied. The call's own deadline (`KafkaJSTimeout`) and close errors take
  precedence. An unknown outcome takes precedence over ordinary result rows.
- A broker error after sending is final, including moved-controller, coordinator, leader and
  request-timeout errors, with three exceptions where the broker refuses before it applies anything:
  `deleteTopics` sends again, by topic ID, only the topics a controller-mutation quota refused
  (`THROTTLING_QUOTA_EXCEEDED`, when every topic that failed was refused that way and the answer
  gives each one's ID);
  `deleteOffsets` and `removeMembersFromConsumerGroup` send again a request the group coordinator
  answered with a top-level `COORDINATOR_LOAD_IN_PROGRESS`; and `deleteGroups` sends again, to the
  same coordinator, a group whose row is `COORDINATOR_LOAD_IN_PROGRESS`. All three stay within the
  `retry` budget and the call's deadline. `NOT_COORDINATOR` and `COORDINATOR_NOT_AVAILABLE` stay final for these calls, and a
  loading coordinator stays final for `alterShareGroupOffsets` and
  `deleteShareGroupOffsets`, whose broker can report it after part of the change ran. Pre-write
  failures keep their existing retry policy; for `deleteTopics` that covers the metadata refresh
  and controller lookup before an ID resend too, where `NOT_CONTROLLER` and
  `UNKNOWN_TOPIC_OR_PARTITION` are retried.
- In kafkajs 2.2.4, `deleteTopics`, `deleteTopicRecords`, `alterConfigs`, `createAcls`,
  `deleteAcls` and `alterPartitionReassignments` retried some such errors (`NOT_CONTROLLER`,
  `UNKNOWN_TOPIC_OR_PARTITION` from `deleteTopics`, retriable partition errors from
  `deleteTopicRecords`); they no longer retry them. These methods and `deleteGroups` now report
  lost replies as `KafkaJSUnknownOutcomeError`. In 2.2.4, `deleteTopicRecords` could instead
  surface a `TypeError` after a lost reply.
- **`deleteGroups` sends a group again when its coordinator is still loading it.** A group
  answered `COORDINATOR_LOAD_IN_PROGRESS` (14) is sent again to the same coordinator within the
  `retry` budget and the call's deadline. A group another row already settled is never sent
  again. When the retries run out, the group is reported in `KafkaJSDeleteGroupsError` with its
  last row. A row with `COORDINATOR_NOT_AVAILABLE` (15), `NOT_COORDINATOR` (16) or any other code
  stays final and is reported in `KafkaJSDeleteGroupsError`, as in 2.2.4, because the coordinator
  may already have deleted the group. A group id listed twice is sent once and has one row. In
  kafkajs 2.2.4 a row with code 14 failed the call at once, and a repeated id was sent, and
  answered, twice. *What to do:* code that retried `deleteGroups` itself on code 14 can stop; keep
  handling 15 and 16 yourself, after checking the group's state.
- **A per-item admin answer must have exactly one row per item sent.** `createTopics`,
  `createPartitions`, `deleteTopics`, `deleteTopicRecords`, `alterPartitionReassignments`,
  `deleteGroups` and `incrementalAlterConfigs` reject with `KafkaJSInvariantViolation`, and send
  nothing again, when a broker's answer leaves a sent item out, answers one twice or answers one
  that was not sent. kafkajs 2.2.4 read a missing row as success, and `incrementalAlterConfigs`
  now never lets a second success row hide a failure. A correct broker always answers every item,
  so *what to do:* nothing, unless a proxy rewrites answers.
- **`deleteTopicRecords` retries connection errors before sending.** In 2.2.4 a connection error
  hit a `TypeError` in the method's own error handling and ended the call at once as
  `KafkaJSNonRetriableError`. A failure before a leader's request is written is now retried for
  that leader only, ending in `KafkaJSNumberOfRetriesExceeded` when the budget runs out. A
  partition error from a broker still rejects as `KafkaJSNonRetriableError` with the
  `KafkaJSDeleteTopicRecordsError` as its `cause`, listing the refused partitions of every leader.
- **Calls that keep their retries** include `setOffsets`, `resetOffsets`,
  `fetchOffsets({ resolveOffsets: true })`, `createTopics`, `createPartitions` and calls
  whose request carries `validateOnly: true`. Repeating an offset write can overwrite another
  admin's later write to the same idle group. A creation retry can recreate or grow a topic
  deleted meanwhile. An already-exists or invalid-partition-count error does not identify which
  call made the change.
- Before repeating a call, check the current state of the affected items with the relevant
  metadata, offsets, group or transaction read. A broker error can follow an applied change.
- Use `deleteTopics({ topicIds })` to target a specific topic incarnation.
- **`admin.listGroups` takes filters, and `admin.describeGroups` reports errors per group id.**
  `admin.listGroups({ states, types })` filters server-side with lower-case values, and every row
  now carries `groupState` and `groupType`. `admin.describeGroups` describes classic and consumer
  groups in one shape; `errorCode` is retained on every row, as it always has been, and a group id
  that does not exist comes back as a `Dead` row carrying `errorCode: 69` instead of failing the
  call. Rows follow the first occurrence of each encoded group id. See
  [List groups](Admin.md#list-groups) and [Describe groups](Admin.md#describe-groups).
- **A `KafkaJSAggregateError` says whether it can be retried.** `admin.createTopics()` and
  `admin.alterPartitionReassignments()` reject with it when topics fail, one child in `errors`
  per failed topic. It now has `retriable` (`true` only when every child is retriable and there is
  at least one) and a `category` derived from its children. A retrier of your own around either
  call used to repeat every aggregate until its budget was spent, because the aggregate carried
  no flag; it now stops at once, with `KafkaJSNonRetriableError` and the aggregate as `cause`,
  when one child cannot succeed, and keeps retrying an aggregate whose children are all
  retriable. Code that tests `if (e.retriable)` by truthiness saw `undefined` before, so it
  treated every aggregate as not retriable; it now sees `true` for an aggregate whose children
  are all retriable, and may start retrying it. Inspect `error.cause.errors` (or `error.errors`
  when you catch the aggregate yourself) to see which topics failed. Setting
  `retry: { retries: 0 }` on the admin client turns the client's own retries off.
- **`listTopics()`, `describeCluster()`, `fetchTopicMetadata()`, a regex subscription and
  `cluster.metadata()` reject with the broker's own error when every broker fails.** In 2.2.4,
  `cluster.metadata()` resolved `null` when every broker's Metadata request failed. The four
  callers then failed with a `TypeError` (`Cannot destructure property 'topicMetadata' …`,
  `Cannot destructure property 'brokers' …` or `Cannot read properties of null (reading
  'topicMetadata')`), and a custom partition assigner that called `cluster.metadata()` got `null`.
  They now reject, after one pass over the brokers, with the last broker's error, unwrapped, with
  its class, `type`, `code` and `cause`. A broker that cannot be found or connected to is still
  retried within the client's `retry` budget and ends in `KafkaJSNumberOfRetriesExceeded`
  (`KafkaJSDeliveryTimeout` when `retry.maxTotalTime` ends it first). Two behaviors are new for
  `fetchTopicMetadata()`. While the broker it asks last answers `LEADER_NOT_AVAILABLE`, it asks
  again every 50 ms. If the Metadata path is still unsettled 10 s after it is entered, the call
  rejects with `KafkaJSTimeout`, whether no leader appeared or no broker could be reached within
  the `retry` budget; `useDescribeTopicPartitions` has no such cap. *What to do:* replace a
  `TypeError` catch with a check of the error's class or `type`. Read `KafkaJSTimeout` from
  `fetchTopicMetadata()` as "no usable Metadata answer within 10 s", not only as "no leader yet".
- **`createTopics` retries only topics that can still succeed.** KafkaJS 2.2.4 retried
  only a top-level `NOT_CONTROLLER`. This version also retries individual topics the broker
  marks retriable, without resending confirmed topics. The result covers the whole request.
  It resolves `false` when every failed topic already existed, or rejects with
  `KafkaJSAggregateError` for terminal item failures, followed by any failures that ended
  the retries. If no item was refused for good, the retry failure is returned unchanged.
  `waitForLeaders` waits once for the topics created by the call. A failure during that wait
  rejects directly.
  `alterPartitionReassignments` skips topics with empty assignments and reports decoded
  partition failures in the broker's aggregate after one send.
- **`deleteTopicRecords` and `alterPartitionReassignments` check all of their input first.**
  Both read and copy their input when they are called, before they return, and refuse the whole
  call with `KafkaJSNonRetriableError` before any request when one entry is invalid. Some input
  that 2.2.4 sent, and that Kafka could accept, is now refused:
  - a partition listed twice in `deleteTopicRecords`: 2.2.4 sent both entries and Kafka applied
    the last one;
  - a partition listed twice for a topic in `alterPartitionReassignments`: 2.2.4 sent both;
  - a replica id listed twice in one assignment: 2.2.4 sent it, and Kafka refused that partition
    while the other partitions of the call could still be applied; now none is reassigned;
  - a `deleteTopicRecords` offset that is not a decimal integer string (an optional sign, then
    digits), a safe integer number, a bigint or this package's own `Long`: 2.2.4 also sent
    strings with spaces around the digits, a string of spaces only (as `0`), hex, octal and binary
    strings such as `'0x1F'`, integral numbers above 2^53 - 1, booleans, one-element arrays,
    objects with a `valueOf` and Long-like objects with a bigint `value` (kafkajs 2.2.4's `Long`,
    or a `Long` from another copy of this package), and sent `'NaN'`, `'Infinity'`,
    `'+Infinity'`, `'-Infinity'` and `NaN` as `0`.

  Offsets outside the signed 64-bit range (2.2.4 sent `'18446744073709551615'` as `-1`, which
  deletes everything up to the high watermark), offsets below `-1`, fractions, missing or `null`
  entries, holes, and partition or replica ids that are not integers from 0 to 2^31 - 1 (2.2.4 sent
  `NaN` as `0` and truncated fractions) are refused too. A change made to the input after the call
  no longer reaches the request. *What to do:* list each partition and each replica once, and pass
  offsets as decimal strings such as `'31'`, or `'-1'`; for a Long-like object, pass
  `String(offset.value)`.
- **A DescribeTopicPartitions read shares the call's `apiTimeout` (60000 ms by default).** Metadata discovery, every page, every retry and an unsupported-API Metadata fallback use that one budget. The fallback's shorter Metadata polling cap is nested inside it, never added. At the deadline the call rejects with `KafkaJSTimeout`. A topic recreated between two pages is read again from the start within the remaining budget. *What to do:* increase `apiTimeout` if your cluster needs longer to page.

Admin calls take an `apiTimeout` (default 60 000 ms) and reject with `KafkaJSTimeout` when it passes; a mutation may have been applied. Retries of reads, of failures before a request is written and of the calls that keep their retries (above) are unchanged, unlike Java's unbounded retries inside the deadline; a sent mutation is not retried. Configure the default with `kafka.admin({ apiTimeout })`, or override one call. Values must be integers from 1 to 2147483647. A broker-side `timeout` remains independent and is not shortened on the wire.

Describe calls can request the optional raw authorized-operations mask; an unsupported field returns null. The mask stays an optional `number | null`, with the signed INT32 value preserved. No mask-type migration is required.

Topic-offset reads accept isolationLevel: 'read_committed' (the unchanged default) or 'read_uncommitted'. During an open transaction, the default high is the last stable offset; use read_uncommitted for high-watermark committed lag and a raw fetchOffsets read with resolveOffsets: false. Missing commits are distinct from zero. Broker errorMessage is separate from stable protocol messages. deleteTopicRecords still returns Promise<void>; inspect the existing error/cause chain for its failing partitions and read low watermarks with fetchTopicOffsets. listTopics remains string[]; fetchTopicMetadata() provides topicId and isInternal from the same fresh Metadata snapshot.

Transaction diagnostics and recovery are available through `describeProducers`, `describeTransactions`, `listTransactions`, `abortTransaction` and `fenceProducers`. The Java `forceTerminateTransaction(id)` equivalent is `admin.fenceProducers({ transactionalIds: [id] })`; there is no separate method. Producer IDs and other 64-bit results are decimal strings. Diagnostic and fence calls return per-item errors. A lost fence reply rejects the whole call with `KafkaJSUnknownOutcomeError` instead of returning rows. `fenceProducers` returns code 51 for a broker that is aborting an ongoing transaction. Once the abort is complete, the caller can fence again. `abortTransaction` resolves without a value or throws and `listTransactions` fails as a whole if a broker fails. All five calls use the admin `apiTimeout`; expiry cannot recall an abort or fence already sent. Existing producer transaction methods keep their behavior.

| Behavior | Configuration | Default | Migration | Area |
| --- | --- | --- | --- | --- |
| `deleteTopics` accepts `topicIds` as an exclusive alternative to `topics` (types and runtime: giving both or neither throws) | none needed | none | `deleteTopics({ topicIds })` deletes by topic id; `topics` and `topicIds` are exclusive. | Admin |

### Errors and events

Error classes and categories, new instrumentation events and the payload keys they gain, and what is
now logged.

- **A lagging Metadata answer no longer lowers a partition's leader epoch.** kafkajs 2.2.4
  installed every Metadata answer as it came, so an answer from a broker that was behind moved a
  partition back to an older leader, which replied `NOT_LEADER_OR_FOLLOWER`. The client now keeps the
  highest leader epoch it has seen for a partition and ignores a lower one, as the Java client does.
  When such an answer does not name the leader the client knows, the partition has no leader until
  the next answer at that epoch or later: produce and admin requests for it fail with the retriable
  `LEADER_NOT_AVAILABLE` and are retried after a refresh, and a consumer skips the partition until a
  refresh names its leader. An answer that names no broker changes no
  leader, and a recreated topic (a new topic id) starts again from the answer's epochs.
  *What to do:* nothing; a retry policy that treats `LEADER_NOT_AVAILABLE` as retriable, the default,
  covers it.

- **A coordinator lookup that lost its connection or was answered `COORDINATOR_NOT_AVAILABLE`
  retries, and then ends with `KafkaJSNumberOfRetriesExceeded` instead of
  `KafkaJSGroupCoordinatorNotFound`.** In kafkajs 2.2.4, a lookup whose connection to a broker was
  refused while dialling was retried under `retry` and ended with `KafkaJSNumberOfRetriesExceeded`
  over the connection error, but a lookup whose request connection closed or timed out, or that
  brokers kept answering `COORDINATOR_NOT_AVAILABLE` (15), ended with
  `KafkaJSGroupCoordinatorNotFound`. In 3.0.0 all of these are handled like the refused dial: the
  lookup asks again after a backoff (and a metadata refresh after `COORDINATOR_NOT_AVAILABLE`), as
  the Java client does when it marks the coordinator unknown, and when it spends `retry.retries` it
  rejects with `KafkaJSNumberOfRetriesExceeded`, whose `cause` is the connection error or the
  `COORDINATOR_NOT_AVAILABLE` answer (with `retry.maxTotalTime` set and reached first,
  `KafkaJSDeliveryTimeout` with the same `cause`). Before the client knows the broker table, when
  only the seed broker can be asked, that `cause` is a `KafkaJSBrokerNotFound` whose own `cause` is
  the connection error. `cluster.findGroupCoordinatorMetadata()`, which has no retries around the
  whole lookup, rejects with that retriable error itself. A broker lock that timed out while the
  lookup waited for a connection counts as a lost connection (a retriable `KafkaJSConnectionError`
  whose `cause` is the `KafkaJSLockTimeout`). A connection whose setup gave up after its own
  retries on a lost connection, or whose seed dial reached `retry.maxTotalTime`, ends the lookup
  at once as spent, writing no FindCoordinator: `KafkaJSNumberOfRetriesExceeded` or
  `KafkaJSDeliveryTimeout` over that failure, never a refusal, while
  `cluster.findGroupCoordinatorMetadata()` rejects with the connection's own retry error. The
  exception is a seed dial, when only the seed broker can be asked, that gave up after its own
  retries on a lost connection or a request timeout: like any transport failure of the seed
  broker it is a `KafkaJSBrokerNotFound` that the lookup retries after a metadata refresh. An
  unexpected error is retried, except a programming error such as a `TypeError`, which counts as
  non-retriable. A lookup that a broker refuses with a non-retriable
  answer, such as `GROUP_AUTHORIZATION_FAILED`, whose login a broker rejects (while the lookup
  dials it or sends its FindCoordinator request), or that meets another non-retriable failure,
  still ends with `KafkaJSGroupCoordinatorNotFound`; its `cause` is that answer, else the first
  such failure, and `lastError` the last FindCoordinator failure of the lookup (a failed dial is
  not one). A login the coordinator rejects
  after it was found, when the call connects to it, rejects with that login error itself. Either
  way the lookup is not retried again by the call that made it. This applies to the admin calls
  that look up a group or transaction coordinator (`describeGroups`, `fetchOffsets`,
  `deleteGroups`, `removeMembersFromConsumerGroup` and the others) and to
  `cluster.findGroupCoordinator()`; `deleteGroups()`, `removeMembersFromConsumerGroup()` and the
  share-group offset calls (`listShareGroupOffsets()`, `alterShareGroupOffsets()`,
  `deleteShareGroupOffsets()`) reject with the lookup's error itself, where a call that retries
  other failures may wrap it in a `KafkaJSNonRetriableError` with the same `cause`. The admin calls
  that answer per group or per transactional id return rows instead, and do not look that
  coordinator up again: `fetchOffsetsForGroups({ groups })`, `describeTransactions()` and
  `fenceProducers()` keep an ended lookup as that item's own final row (`errorCode: -1`, `error`
  the lookup's error) beside the items that succeeded, also when the call's retries or
  `retry.maxTotalTime` run out with items still pending. Two failures still reject the whole
  call: its `apiTimeout` deadline, and, in `fetchOffsetsForGroups()` before any batch succeeded,
  a failure that stops all work, such as a rejected login, an API the broker does not support or
  an invalid configuration. `describeShareGroups()` keeps a lookup that
  ended on `COORDINATOR_LOAD_IN_PROGRESS`, `COORDINATOR_NOT_AVAILABLE` or `NOT_COORDINATOR`
  (spent its retries or reached `retry.maxTotalTime`) as that group's own row (`errorCode: -1`,
  with the lookup's message) and rejects the whole call for any other lookup failure. A consumer
  rides a lookup that lost its connection or was answered `COORDINATOR_NOT_AVAILABLE` out without
  crashing (see [Consuming](Consuming.md)). A classic join's own retries never look the
  coordinator up again after a lookup ended, whatever code it carries: its join outage rides a
  lookup that spent its retries and looks up again until `sessionTimeout`, as the Java client
  keeps looking up the coordinator while it joins, and a lookup that reached `retry.maxTotalTime`
  or was refused crashes the consumer at once. A heartbeat lookup refused while the consumer
  runs, under either group protocol, keeps the membership until the fetch loop's next step; if
  it is still unresolved there, no Fetch, batch or handler call starts after it, handlers
  already running finish, and the run reports it with `consumer.crash` (`restart: false` unless
  `retry.restartOnFailure` returns `true` and the consumer is not stopped before the callback
  settles). It is logged at error level at once and then at most once a minute, with the
  refusal's `name`, `type` and `code` as `refusedBy`, and a heartbeat of the same membership
  that the coordinator accepts, and the member takes, before that step cancels it. kafkajs
  2.2.4 sent heartbeats to the coordinator its join had found and looked the coordinator up
  only when it joined, so a refusal reached it at its next join, which crashed. The Java client
  reports the lookup error from `poll()` and keeps the member; a heartbeat
  answered `GROUP_AUTHORIZATION_FAILED` stays a fatal consumer-protocol membership error, as in
  the Java client. A transactional producer treats a spent lookup as a
  coordinator that could not be found: `commit()` stays pending and can be called again, and
  `sendOffsets()` and a send inside the transaction make it abortable, so `abort()` ends it and the
  producer stays usable. The wrappers copy `code` and `type` from their `cause`, so a spent lookup
  can carry code 15 or `'ECONNREFUSED'`; tell it from a broker's own answer by its class, not by
  its code. *What to do:* if you catch `KafkaJSGroupCoordinatorNotFound` to detect an unreachable
  or restarting cluster, also catch `KafkaJSNumberOfRetriesExceeded` (and
  `KafkaJSDeliveryTimeout`) and look at its `cause`. Both are non-retriable, like the error they
  replace, so code that only checks `retriable` behaves as before, except on
  `findGroupCoordinatorMetadata()`.

- **A version range that does not overlap fails with `KafkaJSServerDoesNotSupportApiKey`.**
  Version negotiation now rejects an API whose broker range and client range share no version,
  and the error message names both ranges, where 2.2.4 sent a version the broker rejected or chose
  one the client does not implement. *What to do:* none against a Kafka 4.x broker; if you see the
  error, the message says which API and which two ranges did not meet.

- **ApiVersions failures surface differently**. When a broker rejects every ApiVersions version
  the client can send, `connect()` now rejects with the broker's own `KafkaJSProtocolError`
  (`The version of API is not supported`) instead of a `KafkaJSNonRetriableError('API Versions
  not supported')`. A broker that rejects the client's software name or version
  (`INVALID_REQUEST`) closes that connection and rejects with a `KafkaJSNonRetriableError` that
  keeps the protocol error's `type`, `code` and `cause`. Code that matched the old message text
  needs updating; code that checks `retriable` behaves as before.

- **Error codes 89–136 are now recognised**. Errors a Kafka 4.x broker returns with those codes
  used to surface as `type: 'KAFKAJS_UNKNOWN_ERROR_CODE'`; they now carry their real type (for
  example `PRODUCER_FENCED`, `TRANSACTION_ABORTABLE`, `REBOOTSTRAP_REQUIRED`) and a `retriable`
  flag derived from Kafka's own exception hierarchy, so codes 89, 100, 103, 106, 122, 123 and 133
  are retried where 2.2.4 failed fast. Types, messages and flags of codes 0–88 are unchanged.

- **Six new instrumentation events.** `TOPIC_RECREATED` and `REBOOTSTRAP` are available on all
  three clients. Subscribe with `client.events.TOPIC_RECREATED` / `client.events.REBOOTSTRAP` as
  usual; the `type` string delivered on the event is `consumer.cluster.topic_recreated`,
  `producer.cluster.topic_recreated`, `admin.cluster.topic_recreated`,
  `consumer.cluster.rebootstrap`, `producer.cluster.rebootstrap` and
  `admin.cluster.rebootstrap` respectively. `TOPIC_RECREATED`'s payload is
  `{ topic, previousTopicId, topicId }` and fires when a topic name the client already had metadata
  for comes back with a different topic id; on a consumer it accompanies the offset reset, which stays owed until a confirmed commit of the new incarnation
  ("A recreated topic resets that topic's consumer offsets, and keeps owing the reset until a confirmed commit."), while on a producer and an admin
  client it is purely observational. `REBOOTSTRAP`'s payload is `{ reason }`, where `reason` is
  `'timeout'`, `'required'` or `'all-brokers-unavailable'` for the three triggers ("Client
  rebootstrap is on by default."); it never fires under `metadataRecoveryStrategy: 'none'`.

- **The `COMMIT_OFFSETS` event's payload gains `groupInstanceId`.** It is `string | null` and is
  present for every consumer, not only those configured for static membership — `HEARTBEAT`'s
  payload gained the same key. Every key the payload already had is unchanged, so only code that
  deep-equality-compares the whole payload is affected.

- **The `COMMIT_OFFSETS` event's payload gains `leaderEpoch`.** Each entry of
  `topics[].partitions[]` of an auto-commit, or of a commit of resolved offsets
  (`commitOffsetsIfNecessary()` in `eachBatch`), now carries `leaderEpoch` (a number, `-1` when the
  epoch is unknown) alongside `partition` and `offset`, and the entries returned by
  `uncommittedOffsets()` in `eachBatch` gain the same key. A commit of
  offsets you pass, with `consumer.commitOffsets(offsets)` or `commitOffsetsIfNecessary(offsets)`,
  adds no `leaderEpoch` in 3.0. In 3.1 explicit commits report numeric partition IDs and
  include the epoch when supplied. Every key
  those payloads already had is unchanged, so only code that deep-equality-compares a whole payload
  is affected — the same kind of additive change
  `groupInstanceId` was ("The `COMMIT_OFFSETS` event's payload gains `groupInstanceId`.").

- **New instrumentation events, and two payloads gain a field.** `consumer.partitions_assigned`,
  `consumer.partitions_revoked`, `consumer.partitions_lost` and `consumer.poll_interval_exceeded`
  are new, and the first three fire on the default eager path as well as the cooperative one.
  `consumer.rebalancing` gains a `reason` and `consumer.group_join` a `rebalanceProtocol`;
  `group_join`'s `groupProtocol` still carries the assignor name and `memberAssignment` is still the
  full assignment. Every key those payloads already had is unchanged, so only code that
  deep-equality-compares a whole payload needs attention. One value does move: the
  `consumer.rebalancing` raised by an `UNKNOWN_MEMBER_ID` now reports `memberId: null` rather than
  the member id the coordinator had just rejected, because the id is dropped before the rejoin is
  reported — the payload names the id the round will actually join with. Code that reads
  `payload.memberId` from this event to correlate a rebalance should fall back to the id from the
  following `consumer.group_join`.

- **Two new log lines for configurations that changed nothing.** Every consumer now logs one INFO
  line at construction naming the rebalance protocol it selected and the assigners it selected it
  from, and a WARN if you set the deprecated `rebalanceTimeout` (or set it together with a
  `maxPollInterval` that disagrees, in which case `maxPollInterval` wins). A third WARN is new for a
  configuration that was already legal: a `heartbeatInterval` above a third of `sessionTimeout`. The
  existing hard failure when `heartbeatInterval` is not lower than `sessionTimeout` is unchanged.
  None of these change behavior; they are new output at the default log level.

- **`sessionTimeout` and `heartbeatInterval` must be integers.** A numeric string such as `'30000'`, a
  fraction such as `10000 / 3` and a `heartbeatInterval` of 0 worked in kafkajs 2.2.4, which only
  checked that `heartbeatInterval` was lower than `sessionTimeout`. They now throw
  `KafkaJSNonRetriableError` when the consumer is created. The range is 1 to 2147483647.
  *What to do:* convert values from the environment with `Number()`, and round a computed one with
  `Math.floor()`.

- **A log function that throws no longer fails the client.** In 2.2.4 an exception from the function
  your `logCreator` returned reached the client code that logged, and a rejected promise from it was
  an unhandled rejection. Now that line is dropped and the client continues. An error thrown by
  `logCreator` itself still fails `new Kafka()`. *What to do:* nothing, unless a logger throws on
  purpose to stop the client, for example in tests.

- **Every error this client raises through a KafkaJS error class carries a `category`, and the
  five classes below are added for it.** `error.category` is one of `retriable`, `refreshRetriable`,
  `abortable`, `applicationRecoverable` or `invalidConfiguration` (KIP-1050) and names the remedy:
  retry, refresh and retry, abort the transaction and keep the producer, create a new producer, or
  fix the configuration, record or ACL. Errors are **not** re-wrapped: `err.name`, `instanceof` and
  every field an error already carried are unchanged. `category` is new, and an error that wraps
  another can also carry its `code` and `type`. The new classes are
  `KafkaJSTransactionAbortableError`, `KafkaJSApplicationRecoverableError`,
  `KafkaJSInvalidConfigurationError`, `KafkaJSDeliveryTimeout` (all `KafkaJSNonRetriableError`
  subclasses) and `KafkaJSRefreshRetriableError`. `TRANSACTION_ABORTABLE` (120) and
  `PRODUCER_FENCED` (90) are known codes rather than `KAFKAJS_UNKNOWN_ERROR_CODE`.
  *What to do:* prefer `error.category` over string-matching. `error.retriable` keeps its meaning;
  `KafkaJSRefreshRetriableError` is retriable, the other four new classes are not. Snapshot tests
  over serialized errors will see added fields — `category` is an own enumerable property, so
  it appears in `JSON.stringify(error)` and in structured logs. On the transaction APIs a fenced
  epoch now arrives as `PRODUCER_FENCED` (90) rather than `INVALID_PRODUCER_EPOCH` (47); code that
  matched 47 should match `error.category` or both codes. Outside a transaction,
  `KafkaJSNumberOfRetriesExceeded` means the send ran out of its retry budget; the producer remains
  usable. The client's own retries keep the batch's producer id, epoch and sequence, so the broker
  drops a duplicate. After this error, or a `KafkaJSDeliveryTimeout` with `outcome: 'unknown'`, the
  outcome is unknown, and a new `send()` may write the records again: deduplicate in the application, or use a transaction where that matters.
- **Instrumentation events are also published on `node:diagnostics_channel`.** Each of the 45
  events is on the channel `kafkajs.<event name>`, with the same event object an `on()` listener
  receives; when an event has both, channel subscribers run first. Subscribers run synchronously and
  must not throw (Node turns a throw into an `'uncaughtException'`). *What to do:* nothing; to use
  it, subscribe with `diagnostics_channel.subscribe('kafkajs.consumer.fetch', fn)`.
- **`@opentelemetry/instrumentation-kafkajs` does not instrument this package.** It hooks the
  package `kafkajs` below version 3 only. `@countly/opentelemetry-instrumentation-kafkajs` does,
  whether the library is installed as `@countly/kafkajs` or as `kafkajs` through an npm alias,
  with the same span names, metric names and attributes, with two exceptions: it never sets
  `messaging.kafka.cluster.id`, and it sets `messaging.kafka.message.key` only with
  `captureMessageKey: true`, because keys may hold personal data. It needs Node.js 22.15 or later
  and `@opentelemetry/api` 1.10.x. *What to do:* replace the instrumentation package and construct
  `KafkaJsInstrumentation` from it as before; dashboards keyed on span or metric names keep
  working. Set `captureMessageKey: true` if you use the message key. ESM applications start Node.js with
  `--experimental-loader=@opentelemetry/instrumentation/hook.mjs`, as with the upstream package.
  A `transaction` span ends at the first `commit()` or `abort()` that settles: if it ends in an
  error that is retriable, the outcome of the commit is unknown, not aborted, and a later
  `commit()` or `producer.disconnect()` that completes the transaction is not recorded on it.
  `retriable: true` is on the error `commit()` rejects with, not on the span, which records only
  that error's message and its class name as `error.type`. The instrumented `commit()` returns
  its own promise to each caller, so two `commit()` calls made while one is under way no longer
  return the same promise, although the client's do.
- **Telemetry errors no longer reach the application.** Telemetry errors are logged through the OpenTelemetry diagnostic logger instead of failing your handler, your send or your transaction. If the diagnostic logger also throws, that failure is contained. A context-manager failure does not invoke the wrapped operation again.
- **OpenTelemetry transaction wrappers preserve settled outcomes.** A traced `producer.transaction()` now returns a derived promise that resolves to the same transaction object. Synchronous throws from wrapped transaction operations become rejected promises with the same reason; handle them with `await` and `catch`, or a promise rejection handler. An instrumented `commit()` now preserves its client's fulfillment value instead of discarding it; the client's declared `commit(): Promise<void>` contract is unchanged.

- **A response that is too large is refused with reason `too-large`.** If a deliberately large response (a consumer `maxBytes` near 100 MiB, a very large metadata response) is refused with reason `too-large`, raise `maxResponseSize` in the `Kafka` options (up to 2147483647). `KafkaJSInvalidFrameError` names the four size bytes when they read `HTTP` or look like a TLS alert: check the broker port and the `ssl` setting.
- **A request timeout now closes its connection.** Code that retries `KafkaJSRequestTimeoutError` also sees `KafkaJSConnectionClosedError` for requests that were healthy on the same connection; both are retriable. A mutation written before the close has an unknown outcome, exactly as after any timeout (an idempotent producer resends it in order, a transaction commit stays unknown). There is no setting that keeps a connection open after a timeout; `enforceRequestTimeout: false` removes the timeout and with it the close.
- **Obsolete connections drain for at most `requestTimeout`.** Nothing to do. With `enforceRequestTimeout: false` a request that never answered used to stall recovery indefinitely. A JoinGroup or long-poll Fetch with a per-API allowance above `requestTimeout` fails at the bound on an obsolete connection and is retried. Public `disconnect()` remains reusable and now also waits at most `requestTimeout` for requests in flight (the rest fail with a retriable `KafkaJSConnectionClosedError`); a retired broker object cannot reconnect. A mutation already transmitted before the connection closes still has an unknown outcome.
- **A producer delivery timeout can include transmission evidence.** `KafkaJSDeliveryTimeout.outcome` is optional and is `'unsent'` or `'unknown'`; its absence says nothing about delivery. Earlier written attempts keep the outcome unknown even if a later reply was retriable. The timeout copies the last cause's `type` and `code` when available, so existing protocol-type checks can inspect them. Other error classes do not acquire an outcome, and a `retry.maxTotalTime` timeout outside a producer still omits it.
- **`retry.maxTotalTime` is measured on a monotonic clock, and a retry whose timer fires after the deadline is not made.** The option is new in 3.0.0; 2.2.4 has no total-time budget. The time is elapsed monotonic time in fractions of a millisecond, so a change of the system clock does not move the deadline, and it is checked when an attempt fails and again when the retry timer fires. A retry whose timer fires after the deadline is not made: the call rejects with `KafkaJSDeliveryTimeout`, with the same class, message form (`Gave up after N attempts: the next one would start after the X ms deadline`, N the attempts made), `cause` (the error of the last attempt made), `retriable: false` and fields as when the next wait would end past the deadline. The check cannot tell a frozen process from a timer that is a few milliseconds late, so near the deadline an ordinary call can lose its last attempt: one whose delay was planned to end before the deadline is not made when Node delivers its timer after the deadline. Node delivers a timer from 0 to a few milliseconds after its delay (more on a busy event loop), so only an attempt planned to start within that margin of the deadline is affected: an otherwise successful final retry can become a `KafkaJSDeliveryTimeout` when ordinary event-loop delay puts its start after the deadline, and the call rejects at the moment the expired retry would have started. The comparison has no whole-millisecond rounding, so fractional timing can move the retry scheduling boundary by less than 1 ms in either direction. Host suspension may be excluded, depending on the monotonic clock. Calls without `retry.maxTotalTime` do not read the clock. *What to do:* if you rely on a last attempt close to the deadline, leave more room (raise `maxTotalTime` or lower the delays).
- `KafkaJSCorruptRecordError` has three new `reason` values, `checksum`, `decompressed-size` and `decompression`, and the optional `nextOffset` (where `consumer.seek` goes to skip the batch; present only for a validated batch boundary), `codec` and `limit`. `KafkaJSPartialMessageError#crcMismatch` is deprecated and no longer set: a checksum mismatch is a `KafkaJSCorruptRecordError`.
- **A forced producer close reports `KafkaJSProducerClosedError` with transmission evidence.** `outcome` is `'unsent'` for work that was never written and `'unknown'` for anything written at least once, which may still have been applied by the broker. The error is non-retriable and its `category` is `abortable`. A class without an `outcome`, or the absence of an error, proves nothing about delivery.

- Switches handling partition-halted reasons keep the two reset reasons added with offsetReset. No-group CRASH/halt groupId is null. Existing corrupt/decode offset stays decimal and decode metadata fields remain available. TypeScript ≥4.1 remains required for the duration template-literal type.

- **SASL diagnostics.** A broker's SASL error message, its authentication bytes, a SCRAM server error and what a token endpoint answered no longer reach error messages, causes, log lines, the `AUTHENTICATION_FAILURE` event or the reconnect blackout. Error classes and prefixes such as `SASL PLAIN authentication failed:` are unchanged; the text after the prefix preserves fixed, library-authored SCRAM validation reasons and the OAUTHBEARER error-challenge reason, uses the canonical description for a protocol error code (for example `SASL Authentication failed`), and is `Error` for other broker or supplier failures, the protocol error keeps its `type` and `code`, and the event's `errorMessage` reads `SASL <MECHANISM> authentication failed: broker=<host:port> stage=exchange`. *What to do:* diagnose from the error class, the protocol error's `type` and `code`, and the event's `broker` and `mechanism`; read the broker's own log for its message. Nothing restores the broker text.
- **A login the connection ended is reported as the connection's error.** When the connection is lost, a request timeout closes it, or the setup is cancelled while a built-in mechanism (PLAIN, SCRAM, OAUTHBEARER, AWS, GSSAPI's Kafka exchange stages) is exchanging SASL messages, the mechanism now rethrows that connection error or cancellation with its own `retriable` flag instead of a `KafkaJSSASLAuthenticationError`, and logs no authentication failure for it. With the stock socket factory the client already retried these outages, so recovery behaviour is unchanged; what changes is the error and log a mechanism produces at that boundary. Any other exchange failure, including an error a custom socket throws, is still a sanitized `KafkaJSSASLAuthenticationError`. *What to do:* nothing for ordinary use. Read `KafkaJSSASLAuthenticationError` as "the login failed for a reason other than the transport" and investigate it (broker rejection, credentials or token, SCRAM server signature, Kerberos context) rather than assuming a wrong password. Unlike the Java client, which retries some transient Kerberos errors, a GSSAPI native failure stays terminal here.
- **A rejected OAUTHBEARER token fails the login.** When a broker refuses a SASL OAUTHBEARER token it answers with an error challenge (RFC 7628 section 3.2.3) in a response that carries no error code. kafkajs 2.2.4 ignored it, so `connect()` resolved and the next request failed with a `KafkaJSProtocolError` (`ILLEGAL_SASL_STATE`) or a closed connection; at re-authentication the refresh looked successful and in-flight work then failed. The client now answers the challenge with a single `0x01` byte, as the Java client and franz-go do, so `connect()` and re-authentication reject with a non-retriable `KafkaJSSASLAuthenticationError` and the authentication blackout applies. A valid token is unchanged and sends no extra request. *What to do:* if code detected a bad or expired token by catching the later protocol error, catch `KafkaJSSASLAuthenticationError` from connect instead, and make the `oauthBearerProvider` return a fresh token. Custom `authenticationProvider` mechanisms are not changed.
- **A failing OAUTHBEARER token provider is reported by the client's own error, and there is a new error class for it.** kafkajs 2.2.4 threw whatever the `oauthBearerProvider` threw, so its text and cause chain reached logs and crash reports. The client now replaces the failure with an error of fixed text and no `cause`; for a failure a shipped helper built, that text is followed by the helper's own diagnostic (stage, status, a known OAuth error code and the endpoint origin, never its path or query). A failure that retrying cannot cure is a non-retriable `KafkaJSSASLAuthenticationError`: an error a shipped helper marked final, an error whose own `retriable` is `false`, a `KafkaJSNonRetriableError` or a subclass, a `TypeError`, `RangeError`, `ReferenceError` or `SyntaxError`, and an absent token (it used to fail with a raw `TypeError`) or a token with no usable `value`. Any other failure is the new retriable `KafkaJSOAuthBearerProviderError` (exported from the package and its types): the client retries it within the usual retry budget (when the budget runs out, the caller gets a `KafkaJSNumberOfRetriesExceeded` whose `cause` is that provider error, and the thrown object never appears), it never starts a rebootstrap or an authentication blackout, and a share consumer does not stop for it. *What to do:* match on the class instead of on your provider's error or its message, throw a `KafkaJSNonRetriableError` from your callback when a failure is permanent, and log the provider's own failure inside the callback if you need its detail, because the client no longer carries it.
- **The OAUTHBEARER token value is checked before it is sent.** The `value` your `oauthBearerProvider` returns must match the RFC 6750 section 2.1 `b64token` grammar, `[-_~+/.a-zA-Z0-9]+=*`, the rule Apache Kafka applies to the `auth` value of the client's first message. A value outside it (a space, a comma, a quote, a letter outside ASCII, a `=` in the middle, a line break or an empty string) fails the login with a non-retriable `KafkaJSSASLAuthenticationError` whose text names the rule and never holds the value, and nothing is written to the socket. kafkajs 2.2.4 sent it and the broker refused it with an opaque authentication failure. *What to do:* return the bare token; strip a `Bearer ` prefix or trailing whitespace your callback adds. An unsecured or signed JWT is already valid.
- **OAUTHBEARER extensions are validated.** A token's `extensions` are checked before anything is sent: only own enumerable string keys are used (an inherited key was sent before), `auth` is reserved, a key must be ASCII letters and a value a non-empty string of printable ASCII, space, tab, carriage return and line feed, as the Java client requires. A violation fails the login with a non-retriable `KafkaJSSASLAuthenticationError` that names a key only when it is made of letters (any other key is named by its position) and never names a value. The shipped helpers apply the same rules to their `extensions` option when they are built and throw `KafkaJSInvalidConfigurationError`. *What to do:* none for valid extensions; remove an empty value, a non-string value or a key with a digit, hyphen or underscore, which the broker would have refused.
- **A request is not written on an ended or re-authenticating SASL session.** A request still waiting in a connection's queue (behind `maxInFlightRequests` or a broker throttle) when its SASL session ends, or when a re-authentication of that connection starts, is refused at the moment it would be written with a retriable `KafkaJSError` (`The SASL session was not valid when the request was due to be written; it was not sent`). The frame was never written, so the broker did not see it; a retrier sends it again, and the next attempt re-authenticates first. kafkajs 2.2.4 wrote it, and the broker closed the connection, failing every request in flight on it. With no retries left the call fails with the retriable error wrapped in `KafkaJSNumberOfRetriesExceeded`; a producer delivery timeout reports `outcome: 'unsent'` only when no earlier attempt of the batch was written (otherwise `'unknown'`), and inside a transaction the exhausted batch makes the transaction abortable, as any exhausted retriable error does. *What to do:* nothing with retries enabled. With `retry.retries: 0`, expect this retriable error at a session boundary. The refused request itself was not sent, but a call that sends several requests (a producer `send()` to more than one broker, for example) may already have written others, so decide whether to repeat the call as for any other failed send: without the idempotent producer a repeated send can write records twice.

- **`KafkaJSFetcherRebalanceError` is kept for compatibility and is no longer thrown.**

- **New consumer event `TOPIC_METADATA_STATUS`.** Payload `{ groupId, topic, status, type, code }`; see [Instrumentation events](InstrumentationEvents.md#consumer).

- **New consumer event `HANDLER_WAIT_EXCEEDED`.** Payload `{ groupId, memberId, inFlightHandlers, maxPollInterval, waitedMs }`; see [Instrumentation events](InstrumentationEvents.md#consumer). A stop still waits for running handlers with no limit, as in kafkajs 2.2.4, but now warns and emits this event once when the wait passes `maxPollInterval`. A rebalance does not emit it. There are now 45 ordinary diagnostics channels.

### Protocol

Wire and connection behavior: negotiated versions, version floors, authentication and rebootstrap.

- **The bootstrap connection now closes after the first nonempty Metadata answer.** Once a
  Metadata answer names brokers, the client stops using its bootstrap connection and talks to those
  brokers, each on its own connection, even the broker at the seed address; so that broker costs
  one more connection setup (ApiVersions, and SASL) than in kafkajs 2.2.4, and `isConnected()` can
  be false until the first request to a listed broker connects. An answer that names no broker
  changes neither the broker list nor the bootstrap connection (its topics are still used);
  kafkajs 2.2.4 emptied its broker list on such an answer, which closed every broker connection.
  A reconnect or rebootstrap reads `brokers` again and dials the next seed in turn. *What to do:*
  nothing, unless a firewall allows only the seed address: every advertised broker address must
  be reachable. Client telemetry (`enableMetricsPush: true`) sends no request on any application
  connection and never changes the broker list or the application's connections; its own
  connection is its only dial. When only the bootstrap connection is up, telemetry reads the
  versions that connection already negotiated: without the telemetry APIs it reports them
  unsupported with no request and no dial; with them it opens its own connection to the bootstrap
  address, except while a Metadata request of the client is unanswered and no broker is known:
  then it waits for the answer and opens on a broker it lists. A broker with the telemetry APIs
  that connects later starts telemetry again. Telemetry
  stays on the broker it picked and moves only when that connection fails, when Metadata moves
  that broker to another address or drops it, or, for its own connection to the bootstrap
  address, when the first Metadata answer lists brokers, as the Java client does; a request it
  has under way on that connection finishes there first. Its client
  instance id and subscription are kept across a move. When no listed broker is connected at that
  point, telemetry stays idle until the application connects one, and then opens its own
  connection to it at once, sends nothing until its next request is due and keeps its push
  schedule. So a client that sends and then closes can still send its final telemetry push, on a
  best-effort basis: close uses that connection, or waits within its telemetry budget for an open
  that began before close to finish. Close itself never starts a connection.

- **A request queued unwritten on a replaced broker connection is refused, not written on the old
  socket.** When Metadata or a leader hint moves a broker to another address or drops it, a
  rebootstrap retires the broker table, or the bootstrap connection closes, every request that
  connection had queued but not yet written fails at once with a retriable `KafkaJSConnectionError`
  (`This broker connection was replaced`), and the client's retry sends it to the broker's current
  address. Requests already written still get their answer on the old socket. Before, an
  ordinary broker's old connection wrote the queued requests once the written ones settled. The
  refusal counts as one attempt of the `retry` budget:
  with `retry.retries: 0`, a producer batch that was never written now rejects with
  `KafkaJSNumberOfRetriesExceeded` around this refusal. Requests queued on a coordinator
  connection, or on client telemetry's own connection, when it is retired already failed unwritten;
  they now fail with this `KafkaJSConnectionError` instead of `KafkaJSConnectionClosedError`.
  *What to do:* keep `retry.retries` above 0 for a producer that must ride out a broker moving to
  another address, and match connection failures with `instanceof KafkaJSConnectionError` or
  `retriable`, not with the name `KafkaJSConnectionClosedError`.

- **Coordinator requests use connections of their own to the coordinator's advertised listener.**
  Group (classic and consumer protocol), share-group, transaction and coordinator-directed admin
  requests go to the host and port that the coordinator's FindCoordinator answer names, on a
  connection apart from the client's ordinary connection to that broker. A coordinator whose
  listener moves to another port, or one the broker table does not list, is reached where it now
  is, and a group or transaction coordinator moves independently of partition leaders and of the
  other coordinators. A group request the broker holds open (a JoinGroup waiting for a rebalance)
  no longer shares a socket with Metadata, Fetch or Produce to the same broker. The cost is
  connections: a consumer or a share consumer opens one more connection than in kafkajs 2.2.4,
  for its group coordinator; a transactional producer opens one for its transaction coordinator
  and one for each distinct coordinator address its `sendOffsets` groups use; an admin call to a
  group or transaction coordinator opens one that closes after the call when nothing else in the
  client holds it. Every new connection makes its own ApiVersions exchange, and its SASL exchange
  when SASL is configured, so broker metrics and logs show more of them, and a client looks a
  coordinator up again after it dropped one. Event names and payloads are unchanged. *What to
  do:* make every advertised listener, coordinators included, reachable from the client, and check
  the brokers' `max.connections.per.ip`, `max.connections` and `max.connection.creation.rate`
  against the larger connection count, most of all where many clients share one address.

- **A consumer's subscription check and its group leader's topic read retry like every other
  discovery.** When no broker was connected, kafkajs 2.2.4 dialled the first known broker on every
  attempt, so one dead broker used up the whole retry budget, and these reads did not wait for
  `bootstrapResolveTimeout`. Now they wait for the bootstrap addresses to resolve, make one pass
  over the listed brokers in shuffled order (or over the next seed while none is listed) per
  attempt, and end in `KafkaJSNumberOfRetriesExceeded` when `retry.retries` is spent; the leader's
  read also ends at the join deadline. Any failure of a listed broker except a credentials failure
  or a `REBOOTSTRAP_REQUIRED` answer moves on to the next listed broker. A credentials failure ends
  the read at once with that error; a `REBOOTSTRAP_REQUIRED` answer goes on to the new bootstrap
  connection once its rebootstrap worked (see "When one known broker rejects the client's
  credentials" below).
  *What to do:* nothing.

- **Once brokers are known, the seed list is no longer a fallback.** kafkajs 2.2.4 connected to
  its seed broker whenever it could reach none of the brokers it knew. Now, after a Metadata
  answer named brokers, discovery tries only those brokers; the seed list is read again only by
  a rebootstrap (`metadataRecoveryStrategy: 'rebootstrap'`, the default, and Kafka's KIP-899 and
  KIP-1102), which starts after `metadataRecoveryRebootstrapTriggerMs` of failures, when every
  known broker is unavailable (once Metadata has worked since the last rebootstrap), or when the
  cluster asks for it. With
  `metadataRecoveryStrategy: 'none'` the client dials no seed while it still holds a known broker;
  once connection errors have removed every known broker, the next discovery starts again from
  the seed list. An admin client does not remove brokers that way: when all of them moved, call
  `disconnect()` and `connect()` on it.
  *What to do:* nothing with the default; with `'none'`, keep the listed broker addresses
  reachable.

- **When one known broker rejects the client's credentials, the call can fail with that
  authentication error.** It fails when no broker is connected and the pass reaches the rejecting
  broker before a healthy one; brokers are tried in shuffled order, so a healthy broker tried first
  still connects. The same holds when a broker does not enable the SASL mechanism, and when the
  OAUTHBEARER token provider fails, also when the retries ended on it. kafkajs 2.2.4 swallowed the
  error and went on with the next broker or its seed connection; the Java client treats an
  authentication failure as fatal, and so does this client now.

  A `REBOOTSTRAP_REQUIRED` answer (129) from a known broker also stops trying the other known
  brokers, since it asks the whole client to rebuild. The client rebootstraps, and when that works
  the same call goes on to the new bootstrap connection, as the Java client does; a rebootstrap
  that another call ran and that worked since the call began counts too. The call fails with the
  129 only when no rebootstrap worked, or when the new bootstrap connection answers 129 too; when
  new metadata arrived during the rebootstrap, it fails with a retriable error so the next attempt
  uses that metadata. With `metadataRecoveryStrategy: 'none'` the client does not rebootstrap, so
  while it looks for a broker to connect to (the discovery pass), a 129 is one broker's failure and
  the next known broker is tried.

  Every other failure to connect still moves on to the next known broker. This applies to
  `connect()` and to the discovery that metadata refreshes, admin calls and group and coordinator
  lookups run when no broker is connected. A call that picks among the known brokers itself, such
  as a coordinator lookup, moves on only after a connection failure, and fails at once with any
  other error, a 129 included. During a SCRAM credential rollout, retry the call once the
  brokers agree. *What to do:* fix the credentials or the SASL mechanism; the error now names the
  cause.

- **A broker that does not enable the configured SASL mechanism fails the login with
  `KafkaJSSASLAuthenticationError`.** kafkajs 2.2.4 threw the broker's `UNSUPPORTED_SASL_MECHANISM`
  (33) answer as a `KafkaJSProtocolError`. It is now a credentials failure, as in the Java client.
  The error keeps `type` `'UNSUPPORTED_SASL_MECHANISM'` and `code` 33, and its `cause` is the
  broker's answer. It ends discovery, never counts toward a rebootstrap, and a share consumer does
  not restart for it. *What to do:* code that matches `error.type` or `error.code` keeps working;
  code that checks `instanceof KafkaJSProtocolError` or `error.name === 'KafkaJSProtocolError'`
  should check `KafkaJSSASLAuthenticationError` instead, or read `error.cause`. Fix the
  `sasl.mechanism` setting or enable the mechanism on the broker.

- **Oversized arrays and tagged sections in responses are rejected.** A protocol response that
  declares more than 1,000,000 array entries or more than 10,000 tagged fields now fails with a
  non-retriable `KafkaJSPartialMessageError` before anything is allocated, matching the limits of the
  Kafka 4.4 Java client. Record batches are not affected: record counts and record headers stay
  bounded by the bytes received and by `maxDecompressedBatchBytes`, so a valid record with more
  than 1,000,000 headers still decodes. *What to do:* nothing against a correct broker; such a
  response only comes from a faulty or hostile peer.

- **Request versions below the Kafka 4.0 floors are gone.** The client no longer implements Produce
  v0–2, Fetch v0–3, ListOffsets v0, OffsetCommit v0–1, CreateTopics v0–1, DeleteTopics v0,
  DescribeAcls/CreateAcls/DeleteAcls v0 and DescribeConfigs v0 (KIP-896, KIP-724). A Kafka 4.x
  broker never negotiates them. Reading old message-format (magic 0 and 1) records out of a Fetch
  response still works, because old segments can be served inside Fetch v4 and later. *What to
  do:* nothing against a Kafka 4.x cluster.

- **The raw SASL token path is gone.** The pre-KIP-152 exchange, used only when a broker lacked
  `SaslAuthenticate`, is removed; every mechanism goes through `SaslAuthenticate`, which every 4.x
  broker has. *What to do:* nothing against a Kafka 4.x cluster.

- **A broker that just rejected your SASL credentials is left alone for a while.** After a
  `SASL_AUTHENTICATION_FAILED` (58) the client waits `max(authenticationTimeout, 1000 ms)` — 10 s
  at the default `authenticationTimeout` — before it authenticates to that broker again, to avoid
  a reconnect storm against credentials that will keep failing. A refused attempt throws the same
  non-retriable `KafkaJSSASLAuthenticationError` class as the original failure, whose message names
  the mechanism, the broker address and the remaining wait, never the broker's own text, so a
  retrier stops at once instead of ending in
  `KafkaJSNumberOfRetriesExceeded`. A connection that is already authenticated is unaffected.
  *What to do:* after fixing credentials, expect the first reconnect to wait out the window.

- **ApiVersions and Metadata are negotiated at newer versions**: ApiVersions from v2 to v5
  (v4 on Kafka 4.0 to 4.3), and Metadata from v6 to v13. ApiVersions is now negotiated on every connection the client opens,
  as part of that connection's setup, rather than once per broker object, so each new connection
  costs one extra round trip and one more `network.request` instrumentation event. Each
  connection's requests use the versions negotiated on it.

- **A broker opens only the connections it uses.** Apart from coordinator and telemetry
  connections, each broker has at most two: one for Fetch, ShareFetch and ShareAcknowledge, and one for everything else. Each is
  opened when the first request that needs it is sent, so a broker that only leads partitions a
  consumer reads from holds one connection, not two. *What to do:* nothing, except to adjust
  anything that counts connections or `network.request` events.

- **`cluster.metadata()` no longer returns `clusterAuthorizedOperations`**. That top-level field
  only exists up to Metadata v10 and was never requested (it was always `-2147483648`); at v11+
  it is simply absent. The new per-topic `topicId` / `topicAuthorizedOperations` and per-partition
  `leaderEpoch` keys are additive; every key kafkajs 2.2.4 returned is still there.

- **`Broker#isConnected()` also requires a completed version negotiation**. A `Broker` handed
  back by `Cluster#findBroker` and friends reports `true` only once one of its connections is up
  **and** ApiVersions has been negotiated on that connection, so a caller can no longer observe a
  connected-but-unusable broker. This can only turn a previously wrong `true` into a correct
  `false`.

- **Metadata results gain fields**. Partition objects returned by `admin.fetchTopicMetadata()`
  (and `cluster.metadata()`) now include `leaderEpoch`; the topics `cluster.metadata()`
  returns also include `topicId` and `topicAuthorizedOperations`. Existing keys are unchanged;
  deep-equality snapshots of these results need updating.

- **Client rebootstrap is on by default.** Two new `Kafka` options control it:
  `metadataRecoveryStrategy`, which is `'rebootstrap'` by default and `'none'` to opt out, and
  `metadataRecoveryRebootstrapTriggerMs`, which defaults to `300000` and must be an integer of at
  least `1`. With the default strategy the client rebuilds its connections and its metadata from
  the broker list you configured when any of three things happen: metadata has been failing
  *continuously* for the trigger window, a broker answers `REBOOTSTRAP_REQUIRED` (error code 129),
  or every broker the client knows about has become unreachable (fails to connect; a broker that
  rejects the credentials, fails the TLS handshake or answers with an error is reachable and
  never counts; see [Configuration](Configuration.md)). "Continuously" is measured from
  the first failure that follows a success, and any success clears it — so an idle client that hits
  one transient metadata failure and then succeeds never rebootstraps, however long it has been
  running. A rebootstrap does not wait for the connections it replaces: they take no new request
  and drain in the background for at most `requestTimeout`. A request already written to an old
  connection can still complete, and can still succeed, during that drain; a request still
  outstanding when its connection closes fails with `KafkaJSConnectionClosedError` and goes through
  the caller's normal retry path against the rebuilt cluster. A `disconnect()` closes those
  draining connections too: without a close timeout it can wait for what is left of their
  `requestTimeout`, a shorter timeout closes them sooner, and a failure closing them can reject the
  `disconnect()` as a failure on a current connection can (see
  [Metadata recovery](Configuration.md#metadata-recovery)). On an idempotent producer (the default)
  a retry against the same cluster carries the same producer id and sequence numbers, so the broker
  deduplicates it; **on a producer created with `idempotent: false`, or one whose configuration
  turned idempotence off, a produce request that the broker had already appended, but whose
  response was lost when the connection closed, is sent again on the retry and can duplicate those
  records.** The SASL authentication blackout survives a rebootstrap, and an authentication
  failure is never a trigger — a rejected credential means the broker is reachable and healthy,
  which no rebootstrap can fix. Setting `metadataRecoveryStrategy: 'none'` disables all three
  triggers, and code 129 surfaces as a non-retriable protocol error. It does not bring back the
  fallback to the seed broker of kafkajs 2.2.4 ("Once brokers are known, the seed list is no longer a
  fallback."). A rebootstrap does not notice when the broker list now leads to a
  different cluster: a consumer keeps its old positions and may fetch the new cluster at those
  offsets before it rejoins its group or is reassigned, and with `assign()` for as long as it keeps
  them (see [Metadata recovery](Configuration.md#metadata-recovery)).

  *New during a rebootstrap:* a metadata refresh that a rebootstrap overtakes rejects with a
  retriable `KafkaJSConnectionError`, unless the caller refused first (a lifecycle close or a
  deadline, whose own error wins). A `REBOOTSTRAP_REQUIRED` answer to the refresh's own request
  ends the same way once the rebootstrap it started has worked; if that rebootstrap fails, the
  refresh rejects with its failure. The 129 itself is the error only when no rebootstrap followed,
  when a known broker answered it while connecting and no rebootstrap worked, or when the bootstrap
  connection answered it while connecting. This can reach `consumer.subscribe()` (it rejects; with a
  pattern it keeps the previous subscription; call it again), `consumer.run()` startup (the run
  crashes with this retriable error and restarts by the restart policy, also with
  `retry: { retries: 0 }`), admin calls (many reject at once; call them again) and producer sends
  (retried within their retry settings). kafkajs 2.2.4 never rebootstraps and never shows this
  error; `metadataRecoveryStrategy: 'none'` removes it. After an outage of the only known broker,
  the reconnect rebootstraps and clears the metadata, so a producer's `KafkaJSDeliveryTimeout` can
  have `KafkaJSMetadataNotLoaded` as its cause instead of a `KafkaJSConnectionError`, although the
  broker is the one that is down.

- **Negotiated protocol versions moved up.** Against a Kafka 4.1 or 4.3 broker the client now
  negotiates: Metadata **v13** (was v6), Produce **v13** (was v7; **v11** when a topic's id is not
  yet known, **v11** or **v12** inside a transaction), FindCoordinator **v6** (was v2),
  OffsetCommit **v9** (was v5), OffsetFetch **v9** (was v4), ListOffsets **v9** (was v3) and
  InitProducerId **v5** (was v1). What each means for a caller:
  - *Metadata v13* adds a top-level error code to the response, surfaced ahead of any topic- or
    partition-level error; it is how a broker asks a client to rebootstrap. Decoded metadata gains
    an additive `errorCode`.
  - *Produce v11* moves the hottest write path onto the compact (flexible) encoding and is what
    makes the per-record errors and leader hints possible (see "Produce errors carry per-record
    detail." and "The producer follows leader hints.").
  - *FindCoordinator v6* takes a list of coordinator keys and answers with a list; this client asks
    for one and reads one, so the decoded result keeps the shape it always had.
  - *OffsetCommit v8* is what finally sends `groupInstanceId` on offset commits for consumers using
    static membership; `groupInstanceId` now also reaches JoinGroup, SyncGroup, Heartbeat and
    LeaveGroup ("`groupInstanceId` makes a static member that does not leave the group on
    `consumer.disconnect()`."). The per-partition committed leader epoch the protocol gained at v6
    is the leader epoch of the *consumed record*; "Committed offsets now carry the leader epoch."
    says when it is sent.
  - *OffsetFetch v8* takes and returns a list of groups; again one is sent and one is read. Each
    partition additionally carries `committedLeaderEpoch`, which the consumer reads back on
    assignment ("Committed offsets now carry the leader epoch."). A consumer sends
    `RequireStable` as `true` and waits for open transactions ("A consumer resolving its position
    waits for open transactions"); `admin.fetchOffsets` sends `false` unless you pass
    `requireStable: true`.
  - *Produce v13* is the newest version the client implements. OffsetCommit and OffsetFetch also
    have v10, which only a consumer with `groupProtocol: 'consumer'` uses, on Kafka 4.2 or later.
    Produce v13 keys each topic by its id ("Produce and fetch requests are keyed by
    topic id."). OffsetCommit v9 and OffsetFetch v9 carry the consumer protocol's member epoch; a
    classic member and an admin client send the defaults, so they mean what they meant at v8 ("A
    commit for a group that no longer exists rejoins instead of crashing, and the broker's code
    for it changed.").
  - *ListOffsets v9* sends the leader epoch the client currently believes is in effect for each
    partition (`-1` when it does not know one), so a broker can reject a request built on metadata
    that has since moved; the response's per-partition leader epoch is decoded and returned
    additively. Because the request now carries an epoch, `FENCED_LEADER_EPOCH` and
    `UNKNOWN_LEADER_EPOCH` can now come back from the offset APIs, where they could not before —
    the client refreshes metadata and retries, so callers see a slower call rather than a failure.
  - *InitProducerId v5* sends the producer id and epoch fields added at v3 as their defaults
    (`-1`) on a first initialization. A transactional producer that bumps its epoch (after an
    abort that needs one, or when the cluster's transaction version moves from 1 to 2) sends the
    pair it holds (KIP-360). An idempotent-only producer bumps its epoch locally, with no request,
    and takes a new producer id, again with the default pair, only when its epoch is exhausted.
    `PRODUCER_FENCED` and `TRANSACTION_ABORTABLE` can now reach an idempotent or transactional
    producer's initialisation, both as the non-retriable protocol errors they already are.

  Consumer offset lookups and ordinary admin offset reads stop at **ListOffsets v9**. Only
  `admin.fetchTopicOffsetsByTimestamp()` with a named offset (`'maxTimestamp'`, `'earliestLocal'`,
  `'latestTiered'` or `'earliestPendingUpload'`) uses v10 and v11. One version is deliberately not
  implemented. **InitProducerId stops at v5**: v6 is the two-phase-commit protocol, which upstream still marks unstable, so
  brokers do not advertise it by default.

- **Produce and fetch requests are keyed by topic id.** Requests use topic ids (KIP-516) whenever
  the client knows them, and fall back to topic names for that one request otherwise. This is
  invisible in the API: the decoded fetch and produce responses, the `Batch` handed to `eachBatch`
  and the fields of a produce error are all unchanged, and topic ids never reach a caller. What it
  changes is which protocol version the client negotiates, and therefore what the compatibility
  matrix reports: against a Kafka 4.1 or 4.3 broker, Fetch moves from **v11** to **v18** (**v12**
  for a request in which any topic's id is not yet known) and Produce from **v7** to **v13**
  (**v11** for a request in which any topic's id is not yet known). A send inside a transaction is
  held at Produce **v11** under transaction version 1: from v12, producing inside a transaction
  implicitly adds the partition to it, which is what transaction version 2 does ("Transactions use
  the transaction protocol version 2 on Kafka 4.x clusters"). `SaslAuthenticate` also moves to
  **v2** and `OffsetForLeaderEpoch` **v4** appears; custom SASL mechanisms are unaffected, since a
  provider still returns length-prefixed bytes from `request.encode()` and still receives
  length-prefixed bytes in `response.decode()`.

- **A broker whose API versions were learned on a superseded socket is treated as not connected.**
  `broker.isConnected()` already required a completed version negotiation ("`Broker#isConnected()`
  also requires a completed version negotiation"); it now additionally requires that the negotiation
  happened on the *current* connection, so a socket the connection pool re-establishes on its own
  re-negotiates before it serves a request instead of reusing a version table learned on a socket
  that is gone. This can only turn a previously optimistic `true` into a correct `false`. It has two
  costs, both one-off and both self-correcting: one extra `ApiVersions` round trip the first time a
  broker's second socket is opened, and — because the group coordinator is re-resolved whenever its
  broker reports itself not connected — one extra `FindCoordinator` before the next commit after
  such a reconnect.

- **`broker.fetch()` no longer rejects on a fetch error — it returns the codes.** `Broker` is a
  public type and `cluster.findBroker()` hands one to application code. Previously a fetch
  response's partition errors rejected the promise (the first failing partition won) and its
  top-level error code was decoded but never read. From Fetch v12 neither rejects: both come back in
  the response body, so a direct `broker.fetch(...)` caller reads `errorCode` at the top level and
  `responses[].partitions[].errorCode` per partition instead of catching. If you call
  `broker.fetch(...)` yourself and rely on a rejection to notice a bad partition, that code needs
  updating. The consumer is the only in-tree caller and classifies both codes for you, as described
  in "A fetch error on one partition no longer discards the whole response or rejoins the group."
  and "A fetch response's top-level error code is now acted on."

- **`cluster.findGroupCoordinator()` returns a Broker that holds no connection of its own.** In
  2.2.4 it returned the broker table's own, connected `Broker` for the coordinator's node id and
  added that node to the table. In 3.0.0 (for a custom partition assigner, or any code that
  reaches the `Cluster`) it returns a coordinator Broker that belongs to the caller. It has every
  Broker request method, `nodeId`, `host`, `port`, `versions` (the API version ranges the
  coordinator connection negotiated), `finalizedFeatures`, `connect()`, `disconnect()` and
  `isConnected()`, but it is not `instanceof Broker` and has no `brokerAddress`. `isConnected()`
  is true while the key's coordinator connection is up, whoever holds it (the consumer, a
  transactional producer, or this Broker after `connect()`). The lookup retries a retriable
  failure (a connection refused, reset, closed or timed out during setup) under the client's
  `retry` settings, and rejects at once when the cluster disconnects meanwhile. Group, share-group and transaction requests (`heartbeat`, `joinGroup`,
  `offsetCommit`, `offsetFetch`, `describeGroups`, `endTxn` and the rest) go to the key's
  current coordinator. When nothing else in the client holds a connection to it, each such request
  costs one `FindCoordinator` and one connection that is opened, set up (ApiVersions, SASL) and
  closed again, and the lookup itself costs the same. An answer of `NOT_COORDINATOR` (16) or
  `COORDINATOR_NOT_AVAILABLE` (15), a lost connection or a timeout drops the coordinator, so the
  next request or lookup finds it again; a loop of lookup, request, lookup recovers from a
  coordinator move as it did in 2.2.4. Other requests (`metadata`, `fetch`, `produce` and the
  rest) go to the cluster's ordinary connection to that broker, or to a connection opened for the
  call and closed after it when the broker table does not list the broker at that address. After
  the cluster disconnects or rebootstraps, every request rejects with `KafkaJSConnectionError`.
  *What to do:* to send several group requests in a row, call `connect()` once first and
  `disconnect()` after, so the lookup and setup are paid once; do not test `instanceof Broker`;
  look the coordinator up again after a disconnect or rebootstrap.

### TypeScript

The runtime is unchanged by these; they can fail `tsc` on an existing codebase.

- **`ConsumerGroupJoinEvent.payload.leaderId` is now `string | null`.** Under
  `groupProtocol: 'consumer'` there is no leader, and the event says so. Under `strictNullChecks`
  `const leader: string = event.payload.leaderId` is now `TS2322` and `event.payload.leaderId
  .slice(0, 8)` is `TS18047`, for every user — including one who never sets `groupProtocol`. Guard
  the value (`event.payload.leaderId ?? ''`) or narrow it before use.
- **`ConsumerCrashEvent.payload.groupId` is now `string | null`.** A consumer created without a
  `groupId` (manual assignment) has no group id. Guard it under `strictNullChecks`.
- **`ConsumerRebalancingEvent.payload.memberId` is now `string | null`.** A member that has no id,
  because it has not joined yet or the coordinator rejected its id, reports `null`. Guard it under
  `strictNullChecks`.
- **The `partition` in a `COMMIT_OFFSETS` event is `number | string`.** An automatic commit has always
  given it as a string; the declaration said `number`. `const id: number = partition`, a lookup in a
  `Map<number, …>` and handing the event's `topics` to a function that takes `TopicOffsets[]` no
  longer compile. Convert it with `Number(partition)`.
- **`firstOffset` of the `START_BATCH_PROCESS` and `END_BATCH_PROCESS` events is `string | null`.** It
  has always been `null` for a batch with no record at or after the fetch offset, as after
  compaction; the declaration said `string`. Under `strictNullChecks`
  `BigInt(event.payload.firstOffset)` no longer compiles. Check for `null` first.
- **Three admin options are optional:** `earliest` of `resetOffsets()`, `includeSynonyms` of
  `describeConfigs()` and `validateOnly` of `alterConfigs()`; each is `false` when you leave it out.
  Calls are unaffected. Code that *reads* them from the declared type, such as a wrapper that takes
  `Parameters<Admin['resetOffsets']>[0]`, gets `boolean | undefined`: use `options.earliest ?? false`.
- **`ConsumerGroupState` gained `'Assigning' | 'Reconciling' | 'NotReady'`**, the states
  `GroupState.java` adds for consumer groups. An exhaustive `switch` over the union without a
  `default` no longer compiles; add the three cases or a `default`.
- **`GroupOverview.groupState`, `GroupOverview.groupType` and `GroupDescription.errorCode` are
  required.** Code that *constructs* these types — test fixtures, admin mocks, a function typed
  `(): GroupOverview` — must supply them. Code that only reads them is unaffected.
  `GroupOverview.groupType` keeps its literals for autocomplete but accepts any string, because a
  group type a newer broker introduces is passed through lower-cased; an exhaustive `switch` over it
  needs a `default`.
- **`subscribe()`'s three shapes are now mutually exclusive.** `{ regex, topics }`,
  `{ regex, topic }` and `{ topic, topics }` are compile errors, matching the runtime, which has
  always thrown for them. `'topics' in subscription` no longer narrows `ConsumerSubscribeTopic |
  ConsumerSubscribeTopics`, because each shape now declares the other's key: test the value instead,
  `if (subscription.topics)`.
- **`maxInFlightRequests` of `ProducerConfig` and `ConsumerConfig` can be `null`**, which means no
  limit. Under `strictNullChecks`, code that reads it as `number | undefined` no longer compiles:
  handle `null`.
- **`memberAssignment` in the result of `Assigner.assign()` is `Buffer | string | null | undefined`.**
  An assigner you write still compiles. Code that calls `assign()` of another assigner, such as a
  wrapper around `PartitionAssigners.roundRobin`, and reads the value as a `Buffer` does not: check it
  with `Buffer.isBuffer(memberAssignment)`.
- **Some methods accept more, so their parameter types are wider.** Calls are unaffected. Code that
  *reads* the declared type, such as a wrapper that takes `Parameters<Consumer['commitOffsets']>[0]`,
  no longer compiles for these:
  - `offset` of `consumer.commitOffsets()`, `consumer.seek()` and `commitOffsetsIfNecessary()`, and
    the argument of `resolveOffset()`, are `string | number | bigint`: use `String(offset)`.
  - `groupId` of `kafka.consumer()`, `topics` of `admin.deleteTopics()` and
    `admin.fetchTopicMetadata()`, and `consumerGroupId` of `transaction.sendOffsets()` can be
    `undefined`: check for it, or declare the narrower type yourself, such as `ConsumerConfig`.
  - `producerId` of `broker.produce()` can be a string, and `topics` of
    `broker.listPartitionReassignments()` can be `null`.
- **The result of `admin.alterConfigs()` is typed `{ resources }`.** It was `any`, so a read of
  another field compiled and gave `undefined`; it is now a compile error.
- **`Kafka`, `Admin`, `Producer`, `Consumer`, `Broker`, `Cluster`, `typeof Partitioners`,
  `typeof PartitionAssigners` and `KafkaJSError` gained required members**: `producer.flush()`; the consumer's `groupMetadata`, `assign`, `unsubscribe`, `assignment`,
  `subscription`, `position`, `committed` and `enforceRebalance`; the client telemetry methods
  `clientInstanceId`, `registerMetricForSubscription` and `unregisterMetricFromSubscription` on the
  producer, the consumer and the admin client; every new admin method; the new names in each
  client's `events`; the broker's new properties and request methods, such as `finalizedFeatures`,
  `finalizedFeaturesEpoch`, `initProducerId`, `endTxn` and `txnOffsetCommit`;
  `cluster.findConnectedBroker()`; `Partitioners.UniformStickyPartitioner`;
  `PartitionAssigners.range`, `.sticky` and `.cooperativeSticky`; and every error's `category`. Event
  payloads gained `groupInstanceId` (heartbeat and commit), `membershipProtocol` (group join and
  rebalancing) and `rebalanceProtocol` (group join). Code that *constructs* these types by hand —
  test fixtures, mocks, an object typed `Consumer` — must supply them. Code that only reads or calls
  them is unaffected.
- **`SASLMechanism` gained `'gssapi'`, and `AclResourceTypes`, `ConfigResourceTypes` and
  `ConfigSource` gained values.** An exhaustive `switch` over one of them without a `default` may no
  longer compile; add the new cases or a `default`.
- **`InstrumentationEvent.id` is typed `number`.** It has always been a number at run time; the
  declaration said `string`. `const id: string = event.id` is now `TS2322`; use `String(event.id)`.
  The `payload` of the connect and disconnect events is typed `undefined` (it said `null`), which it
  has always been.
- **Fields of three more error classes can be `undefined`:** `broker`, `correlationId`, `createdAt`,
  `sentAt` and `pendingDuration` of `KafkaJSRequestTimeoutError`; `apiKey` and `apiName` of
  `KafkaJSServerDoesNotSupportApiKey`; and `topic` of `KafkaJSTopicMetadataNotLoaded`. For
  example, the timeout of a metadata request carries only `broker`. Guard the reads under `strictNullChecks`.
- **`Cluster#getNodeIds()` is typed `string[]`.** It has always returned the keys of the broker
  table, which are strings; the declaration said `number[]`. Under `strict` a comparison such as
  `ids[0] === 1` is `TS2367` and `ids.includes(1)` is `TS2345`. Compare with `String(id)` or
  convert the element with `Number(id)`. The runtime is unchanged.
- **Nine error constructors need a message.** `KafkaJSTimeout`, `KafkaJSLockTimeout`,
  `KafkaJSNotImplemented`, `KafkaJSMetadataNotLoaded`, `KafkaJSBrokerNotFound`,
  `KafkaJSPartialMessageError`, `KafkaJSSASLAuthenticationError`, `KafkaJSGroupCoordinatorNotFound`
  and `KafkaJSUnsupportedMagicByteInMessageSet` are declared with the message they need:
  `new KafkaJSTimeout()` threw a `TypeError` in 2.2.4. It is now a compile error, and in plain
  JavaScript it gives an error whose message is `undefined`. Pass a message.
- **`KafkaJSOffsetOutOfRange` and `KafkaJSNumberOfRetriesExceeded` need their metadata.**
  `new KafkaJSOffsetOutOfRange(e, { topic, partition })` and
  `new KafkaJSNumberOfRetriesExceeded(e, { retryCount, retryTime })` need their second argument:
  without it they threw `TypeError` in 2.2.4 and still do.
- **`KafkaJSOffsetOutOfRange`'s first argument is a protocol error.** It was declared
  `Error | string`; it is now the object `KafkaJSProtocolError` takes, with `type`, `code` and
  `message`. Code that passed an `Error` and the metadata no longer compiles. Before:
  `new KafkaJSOffsetOutOfRange(new Error('out of range'), { topic: 'orders', partition: 0 })`.
  After: `new KafkaJSOffsetOutOfRange({ type: 'OFFSET_OUT_OF_RANGE', code: 1, message: 'out of range' }, { topic: 'orders', partition: 0 })`.
  An `Error` that carries `type` and `code`, such as a caught protocol error, is accepted.
- **`KafkaJSProtocolError` is built from a protocol error.** `new KafkaJSProtocolError(e)` takes an
  object with `type`, `code` and `message` (for example a caught protocol error), and optionally
  `retriable`, `helpUrl` and `category`; built from a string its `code` and `type` were
  `undefined`. Before: `new KafkaJSProtocolError('boom')`. After:
  `new KafkaJSProtocolError({ type: 'UNKNOWN', code: -1, message: 'boom' })`.
- **`KafkaJSError.code` is `number | string`.** An error built from a Node.js system error carries
  its string code (`'ECONNREFUSED'`), and `KafkaJSConnectionError.code` is the optional string from
  its metadata. Narrow with `typeof` before arithmetic. `KafkaJSConnectionError.broker` can be
  absent.
- **`KafkaJSStaleTopicMetadataAssignment.unknownPartitions` is `number[] | undefined`, and `topic`
  is `string | undefined`.** The client's own errors carry both, but an error built without
  metadata has neither, so guard the reads under `strictNullChecks`. The same field of the
  constructor's metadata is `number[]`: the partition ids it has always held (the metadata was
  declared `PartitionMetadata[]`).
- **`KafkaJSDeleteTopicRecordsError` declares `partitions`, and its rows are nullable.**
  `offset` is `string | undefined` (undefined when a response row matched no requested partition)
  and `error` is `KafkaJSError | null | undefined` (the constructor keeps rows as passed). Guard
  both reads. The `topic` of its constructor's metadata is optional and the error does not keep
  it. A structural mock of the error, or a function typed to return it, must now supply
  `partitions`.
- **`listPartitionReassignments()` rows carry the keys they have always had.** A topic has `name`
  (not `topic`) and a partition has `partition` (not `partitionIndex`); `addingReplicas` and
  `removingReplicas` are always present, so a mock must set them. The broker method's result also
  declares `throttleTime`, `clientSideThrottleTime` and `errorCode`.
- **Fields that were never set are typed `undefined`.** `throttleTime` on `describeConfigs()`,
  `describeAcls()` and `deleteAcls()` results, and `errorCode` and `errorMessage` on
  `describeAcls()`, were never set. Drop them from mocks.
- **Config values, a resource's `errorMessage` and ACL error messages can be `null`.** A sensitive or
  unset config has no value; guard them under `strictNullChecks`.
- **`admin.createPartitions()` is typed `Promise<void>`.** It has always resolved without a value;
  `const created: boolean = await admin.createPartitions(...)` no longer compiles.
- **If you used an earlier 3.0.0 prerelease: a client quota component takes `match` only for the
  `'exact'` match type.** The three accepted shapes are `matchType: 'exact'` with a `match`, and
  `matchType: 'default'` or `'any'` without one. A wrapper that builds a component from a
  `matchType` of the whole union and an independent optional `match` fails to compile; build the
  three cases separately.
- **If you used an earlier 3.0.0 prerelease: `GroupDescription.groupType` can be `''`.** A group
  whose consumer-protocol description failed has an empty group type. A function typed to take only
  the earlier group-type union can no longer be called with `group.groupType`; handle `''` (an
  exhaustive `switch` needs a `default`).
- **`AssignerProtocol` decodes `userData` as `Buffer | null`.** A member that sent none, such as a
  Java consumer, decodes to `null`; guard it under `strictNullChecks`. `MemberAssignment.encode` no
  longer needs `userData` (it writes an empty byte string) and takes `null`, which writes the wire
  null; its argument type is the new `MemberAssignmentInput`.
- **`Message.timestamp` accepts a string, a number, a `Date` or a `bigint`.** `send()` took the
  first three in 2.2.4 and takes the `bigint` in this release. Call sites are unaffected; code that *reads* it, such as a custom partitioner
  (`PartitionerArgs.message`), must handle every form. Before: `Number(message.timestamp)`. After:
  `message.timestamp instanceof Date ? message.timestamp.getTime() : Number(message.timestamp)`.
- **A custom `socketFactory` receives `ssl` as configured: `true`, an options object, or
  `null`/`false`.** Use `typeof args.ssl === 'object' && args.ssl` before passing it to
  `tls.connect`.
- **`LogEntry.namespace` is `string | undefined`.** It is `undefined` for the root logger; guard it
  under `strictNullChecks`.
- **If you used an earlier 3.0.0 prerelease: `ConsumerRebalancingEvent.payload.reason` is open.**
  `'subscription-changed'` and `'enforced-rebalance'` were already reported, and the text passed to
  `enforceRebalance` is reported as given, so an exhaustive `switch` over the earlier union needs a
  `default`.
- **If you used an earlier 3.0.0 prerelease: the `memberId` of `consumer.partition_halted` can be
  `null`.** A member that has no id yet, or lost it, halts a partition with `null`; guard it under
  `strictNullChecks`.
- **If you used an earlier 3.0.0 prerelease: the `groupId` of a `HANDLER_WAIT_EXCEEDED` event is
  `string | undefined`.** The key is always there; a consumer created without a `groupId` has no
  group id. Guard it under `strictNullChecks` (`event.payload.groupId ?? ''`).
- **If you used an earlier 3.0.0 prerelease: `ShareConsumerRunConfig` is exactly one handler.**
  `run({})` and `run({ eachMessage, eachBatch })` are compile errors, as `run()` rejects them at run
  time, and an `interface` can no longer `extends` the type (use an intersection type).
The declared bases of KafkaJSPartialMessageError, KafkaJSSASLAuthenticationError, KafkaJSGroupCoordinatorNotFound, KafkaJSNotImplemented, KafkaJSTimeout and KafkaJSUnsupportedMagicByteInMessageSet now match KafkaJSNonRetriableError. KafkaJSLockTimeout extends KafkaJSTimeout. Runtime inheritance is unchanged.

### Numeric telemetry snapshots

The internal collector supports finite numeric Gauge and monotonic BigInt Sum
snapshots, and all four returned client kinds expose the registration methods (see
[Broker client telemetry](#broker-client-telemetry) below).
The model updates a value by re-registering the same name and attributes; it does not
poll a callback or bridge an OTel SDK. Type and unit remain fixed while any identity
of a name is registered. Unregister before resetting a Sum or changing its metadata.
Use existing instrumentation or the optional OTel package for application metrics.

### Telemetry payload bounds and codecs

The internal telemetry primitives enforce a 1 MiB default and hard local cap on both
raw and transmitted Metrics bytes, further reduced by a positive broker limit or
temporary size penalty. Small limits may omit whole metrics or produce an empty
blob. Metrics are best effort: a sample already written can be lost without later
delta replay. `telemetryMaxBytes` lowers the local cap on each client, and disabling
telemetry removes the traffic.

Telemetry payloads over 1000 bytes use mutually supported built-in ZSTD/GZIP in broker order; NONE is always available. Producer codec registrations are unchanged.

Snappy, native LZ4 and custom codec callbacks are outside this telemetry sender's
supported subset. Broker accepted codecs can exclude an unwanted built-in; runtime
ZSTD unavailability falls back to the next supported codec or NONE. Existing record
compression and decompression limits retain their own configuration and behavior.

### Dedicated telemetry traffic and pacing

The internal subscription transport uses one dedicated authenticated connection
per enabled client and sends GetTelemetrySubscriptions/PushTelemetry traffic.
Unsupported brokers quietly leave foreground operations usable. A missing exporter
is different from an absent matching CLIENT_METRICS resource: no-resource clients
poll without Push. Account for the extra socket and authentication cost when
activating telemetry through the public factory configuration. Disabling telemetry
is the escape from this traffic. Broker intervals below 100 ms are clamped to
100 ms locally; nonpositive intervals use 300000 ms. See
[Client Telemetry](ClientTelemetry.md#subscription-transport-and-recovery) for
capability, error, throttle and best-effort delivery behavior.

### Broker client telemetry

Broker client telemetry (KIP-714) is opt-in on every client. The table gives each public change, its impact and its escape.

| Change | Impact / migration | Escape |
|---|---|---|
| “Broker client metrics (KIP-714) are available with `enableMetricsPush: true`; the default remains false. Kafka-wide defaults can be overridden on producer, consumer, admin and share consumer.” | Existing configurations send no telemetry by default. Enable globally or per client after configuring a broker metrics reporter/subscription. Explicit false always opts out. The default-off difference from Java/franz-go is intentional. | `enableMetricsPush: false`. |
| “Enabling broker telemetry can open one additional broker connection per client and send GetTelemetrySubscriptions/PushTelemetry traffic. Unsupported brokers quietly leave foreground operations usable.” | Account for one dedicated socket, interval requests and their TLS/SASL authentication. Missing exporter is different from no matching CLIENT_METRICS resource; no-resource clients poll and do not push. | Disable telemetry; the dedicated connection keeps its own failure state and shares none with foreground traffic. |
| “Telemetry includes only applicable rack/group/static-member/current-member/transaction identity attributes, library scope/version and per-node metric labels.” | Treat group/transaction identity as information disclosed to the configured broker telemetry receiver. Over-512-byte resource values are omitted intact, with dropped count. No credentials, records, arbitrary config or environment is sent by this feature. | Disable telemetry; no extra opt-out option for individual standard attributes. |
| “Telemetry buffers, metric identities, labels and timers have fixed bounds; `telemetryMaxBytes` may lower the 1 MiB default. Small limits may omit metrics or send an empty blob.” | Both raw and compressed Metrics bytes respect the broker/local maximum. At most 64 node slots and 128 custom series; custom overflow rejects explicitly. Metrics are best-effort and a lost/rejected written sample may be omitted from later deltas. Local intervals below 100 ms clamp to 100 ms. | Lower `telemetryMaxBytes` or disable; no unbounded mode. Decompression and response-frame limits are unchanged. |
| “Each client exposes an asynchronous stable `clientInstanceId({ timeout })`; disabled/unsupported/closed/unavailable calls reject with `KafkaJSTelemetryError`.” | UUID is per returned client, stable through reconnect, not a group instance ID. Cached IDs are available without a new network request. Call after connect; timeout0 means cached-only. | Do not call getter or disable metrics; ordinary Kafka calls keep their old error/result identity. |
| “Applications may register/unregister finite numeric Gauge and monotonic BigInt Sum snapshots for broker subscriptions.” | Re-register the same identity to update its value; there is no callback invocation or OTel SDK bridge. Unregister before resetting a Sum or changing immutable name type/unit. All four client kinds have this API. | Use existing instrumentation/optional OTel instead of registering; registered data only transmits when telemetry is enabled and selected. |
| “Disconnect sends a best-effort terminating telemetry push on an active connected subscription, for at most 1000 ms within the existing close budget; timeout0 sends no final.” | Final failure cannot delay core close past its inherited deadline or change its result. No reconnect/Get occurs for a final. Internal crash recovery and stop alone are not terminal. Explicit reconnect retains UUID and stays provisional through Get until its first successful normal Push. Only a first-Push 42 in that captured post-final reopen permits one corrective telemetry-transport retirement, ordinary backoff, nonzero-ID Get and additional normal Push; Get cannot replenish the allowance. A second 42 or other fatal result stops only telemetry; close/expiry tears down under existing limits. No UUID rotation, final resend, foreground reconnect or exception for established streams. | `disconnect({ timeout: 0 })` where inherited, or disable metrics; no new close overload/default. |

### Known issues

These issues are known in 3.0.0. Where a fix has a planned version, the entry names it. A fixed entry says so.

- **The consumer can miss a log truncation after an unclean leader election.** It then skips valid
  replacement records without a `LOG_TRUNCATION` event. These cases are fixed in 3.0.1:
  - In `eachBatch`, `resolveOffset` gets a number, a bigint or a string not written exactly like
    `message.offset` (such as `"006"`), and the handler stops or throws partway through the batch,
    or the leader changes while the handler is running. *What to do:* call
    `resolveOffset(message.offset)`.
  - The position check of the new leader fails. The partition is then fetched from its current
    position without the check. One failure is enough if the client cannot connect to the new
    leader, or if the answer leaves the partition out or has an unexpected error code. The check is
    asked again, at most twice, if its connection closes, if it times out, or if the answer asks
    for a retry, such as after another leader change. It can also happen when a running handler
    moves the position during the check. The client has no workaround.
  - A leader answered an earlier check with an unexpected error code, for any one partition. The
    consumer then stops checking all its partitions until its next full assignment, and logs
    `Positions cannot be validated, continuing without validation`. *What to do:* restart the
    consumer when you see that warning.

  In 3.0.x, `consumer.commitOffsets()` stores no leader epoch. Starting in 3.1, supply
  `leaderEpoch` on each entry so the consumer can check for truncation after a restart or rebalance. *What to do:* use automatic commits, or
  `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch`; both store the epoch. Without an
  argument, `commitOffsetsIfNecessary()` commits only when `autoCommitInterval` or
  `autoCommitThreshold` is set and reached.

  Keep `unclean.leader.election.enable=false`, Kafka's default, and do not force an unclean
  election by hand (for example, `kafka-leader-election` with `--election-type unclean`). The
  setting does not stop a forced election.
- **Waiting for shutdown inside a handler changed in 3.1.** In 3.0, call `stop()`,
  `disconnect()` or `unsubscribe()` without awaiting it and return to avoid a deadlock.
  In 3.1, awaiting one of these calls in a handler confirms acceptance. Cleanup still waits
  for the handler to return. Exiting immediately can cause the last record to be delivered
  again. See [stopping from a handler](Consuming.md#stop-in-handler).
- **A consumer does not follow a moved leader while another of its partitions has no leader.** This
  happens when a broker is down and one of the subscribed topics has a partition whose only replica
  is on it. A partition of another topic whose leader moved to a living broker is then not read
  until the partition without a leader has one again. With the classic protocol, the healthy
  partitions stop too after about two minutes, and the consumer crashes and restarts until then.
  With `groupProtocol: 'consumer'` they are still read. kafkajs 2.2.4 stops earlier. No record is
  lost: every record is delivered once the broker is back. A broker that was away only briefly can
  take longer to be read again: up to about 13 seconds in our tests. With the default retry settings
  the healthy partitions stopped after about 100 to 130 seconds. With
  `retry: { initialRetryTime: 100, retries: 8 }` we measured no crash in two outages of three
  minutes, but pauses of up to 31 seconds; this is a measurement, not a guarantee. Fixed in 3.0.1.
  During a long fetch, the consumer keeps looking for missing leaders even if it has to reload
  the broker list and temporarily has no metadata.
  *What to do:* give topics with one replica more than one replica where you can, or
  give them a consumer of their own, in a group of its own.
- **A batch can be delivered twice when a leader moves.** This is rare. It happens when the leader
  of a partition moves while a handler works on a batch from it. The client learns the new leader
  and gets the same records from it while the handler still runs. If the client then has to wait
  before it delivers them, in most cases for a metadata refresh, and the handler ends during that
  wait, the consumer gets the batch again. A commit can then move the group's committed offset
  back. No record is skipped. An answer that arrives after the handler has ended is dropped and
  repeats nothing. The wait comes most often when another subscribed partition has no leader, for
  example because its only replica is on a broker that is down. When we forced both, up to 11 of
  about 16 leader moves repeated a batch. Ordinary restarts of the brokers repeated none. kafkajs
  2.2.4 repeats batches more often. Fixed in 3.0.1. *What to do:* let your handler
  accept a repeated record, as at-least-once delivery needs anyway. It becomes rarer when topics
  with one replica get more replicas, or a consumer of their own, in a group of its own.
- **A producer that keeps sending to a topic that does not exist asks the brokers for metadata very
  often.** This happens when automatic topic creation is off. At one send per second it reaches about
  220 metadata requests per second after two minutes, where kafkajs 2.2.4 makes about 6. At 50 sends
  per second, sends of the same producer to other topics can also time out, as in 2.2.4. Fixed in
  3.0.1, which backs off to about one request a second. *What to do:* upgrade to 3.0.1. On
  3.0.0, create the topic before you send to it, and stop sending to it when a send rejects with a
  `KafkaJSDeliveryTimeout` whose `cause` has the type `UNKNOWN_TOPIC_OR_PARTITION`.
- **With only `retry.retries` set, a send can give up before Kafka has chosen a new leader.** Its
  waits start at 100 ms and stop growing at 1 second, so 8 retries end after about 5.5 seconds;
  kafkajs 2.2.4 waited up to 30 seconds. Changed in 3.1.0: the waits start at 300 ms and stop
  growing at 5 seconds, so 8 retries end after about 24 seconds. *What to do:* leave `retries`
  unset, so that the [delivery deadline](Producing.md#delivery-timeout) decides, or also set
  `initialRetryTime: 300` and `maxRetryTime: 30000`.
- **While no broker can be reached, a send can fail long before its delivery deadline.** After a
  short time without any broker the client drops its metadata and loads it again. In 3.0.0 a send
  that needs this load fails with `KafkaJSNumberOfRetriesExceeded` after the retries of the client,
  about 9 seconds, or with `KafkaJSLockTimeout` after 30 seconds, although `deliveryTimeout` is 120
  seconds. In a test with an outage of 60 seconds about half of the sends failed this way, and none of
  them was written. Fixed in 3.0.1: the send is tried again until its own deadline or its own
  `retry.retries`. *What to do:* upgrade to 3.0.1. On 3.0.0, send the records again when a send
  rejects with one of these two errors during an outage; if an earlier attempt of the send reached a
  broker, this can write them twice.
- **A producer asks the brokers for metadata often while partitions have no leader.** This happens
  while it keeps sending to such partitions, for example of topics with one replica on a broker that
  is down. At first it asks about once a second for each such partition. After the first delivery
  deadline (120 seconds by default) the number grows with your sends. At 50 sends per second we then
  measured about 60 metadata requests per second with one such partition and about 190 with 50 of
  them for a producer with `idempotent: false`; at one send per second it was about 4 with one. The
  default idempotent producer made about 1 per second with one such partition and 20 to 56 with 50,
  and one for each send when the records were larger than `batchSize` and the `deliveryTimeout` was
  5 seconds. kafkajs 2.2.4 makes fewer than 1 per second after a burst in the first 20 seconds. No
  record is lost, sends to other partitions go on, and the requests end when the partitions have a
  leader again. Fixed in 3.0.1. *What to do:* upgrade to 3.0.1. On 3.0.0, give these topics more
  than one replica, or stop sending to a partition whose sends reject with
  `KafkaJSDeliveryTimeout`.
- **`producer.disconnect()` can leave one connection open.** This can happen when a send has failed
  with its delivery timeout because brokers were unreachable or slow. `disconnect()` resolves
  normally and no record is lost, but a process that waits for its connections to close then does
  not exit until the broker closes the connection. Fixed in 3.0.1. *What to do:* upgrade to 3.0.1.
  On 3.0.0, call `process.exit()` after `disconnect()`.
- **A member that joins an eager group can crash once and restart.** This happens with the default
  (eager) protocol when the handler of another member runs longer than the rebalance timeout
  (`maxPollInterval`, 5 minutes by default). The joining member reports one `CRASH` event with
  `Timed out joining the group`, restarts itself and joins. kafkajs 2.2.4 waits instead. Fixed in
  3.0.1. *What to do:* nothing, unless your `restartOnFailure` returns `false`: then start the
  consumer again.
- **After many errors at once, the client keeps some memory until the process ends.** It records
  every error it creates in a table that grows with the number of errors in memory at the same
  time, for example when many sends fail during an outage. The errors are freed, but the table does
  not shrink. It stays at 512 KiB after 11,000 errors at once, 1 MiB after 22,000, 4 MiB after
  100,000 and 32 MiB after a million. More errors make it larger only when more of them are in
  memory at once than ever before. kafkajs 2.2.4 has no such table. 3.0.1 still has it. Fixed in
  3.1.0, which keeps this information on each error. *What to do:* upgrade to 3.1.0. On 3.0.x,
  nothing in most cases. To keep the table small, wait for earlier sends before you start more, so
  that fewer can fail at once.
- **A change of the system clock affects running clients.** After the clock is set back, a consumer
  sends no heartbeats until the clock has caught up. This matters only if the pause lasts until the
  member's session expires: the group then removes it, and records are delivered again. With the
  classic protocol this can repeat until the clock has caught up, as in 2.2.4. After the clock is
  set forward, a send in progress can fail early with `KafkaJSDeliveryTimeout`, although its records
  may have been written, and other requests can time out early. Fixed in 3.0.1, which measures these
  times on a clock that only moves forward. On Linux that clock does not count the time a machine is
  suspended. After it wakes up, queued sends may go out late if their delivery deadline has not
  passed and a broker is available. Requests and heartbeats may wait longer than in 3.0.0. *What to do:*
  upgrade to 3.0.1. If your own tests use fake timers, they must then also replace `performance`,
  or advancing the test time no longer ends a send and hardly sends heartbeats. Jest does this by
  default. In Vitest 2, add `'performance'` to `fakeTimers.toFake`. In 3.0.0, let your time service
  correct the clock gradually, and restart the consumers after the clock was set back.
- **`alterConfigs` can put configuration values into an error text.** If an entry has a name or a
  value that is not a string, the error contains all entries of that resource, passwords included.
  The same happens for a resource with an unknown type or an empty name, also in
  `incrementalAlterConfigs`. An empty name is allowed for a `BROKER` resource, where it means the
  default of all brokers. *What to do:* check your input before the call, and do not log the message
  of this error.
- **An admin client that calls only `describeGroups()` or `fetchOffsets({ groupId })` does not
  recover when every broker address it knows is gone,** for example after all brokers were replaced
  with new addresses. kafkajs 2.2.4 behaves the same. Fixed in 3.0.1. *What to do:* upgrade to
  3.0.1. In 3.0.0, call `disconnect()` and then `connect()`, or any method that names a topic.
- **`deleteTopics({ topics })` deletes whatever topic has that name when the broker handles it.** If
  the topic is deleted and recreated just before, the new topic is deleted. The client never sends a
  deletion by name a second time (after a quota refusal it continues by topic id), but it cannot
  prevent the first one. *What to do:* to delete exactly the topic you looked up, use
  `deleteTopics({ topicIds })` with the id from `fetchTopicMetadata`.
- **An offset write that was already sent when a topic was recreated can be stored for the new
  topic.** This covers consumer commits, `sendOffsets` in a transaction and admin offset changes.
  *What to do:* after a recreation, stop every writer of the group's offsets, check the committed
  offsets of the new topic, and set them with `admin.setOffsets` before you restart.
- **A broker that lags behind can make the consumer reset a recreated topic twice.** After a
  subscribed topic was deleted and created again, a broker that has not caught up can still answer a
  metadata request with the old topic id. The consumer then sees another recreation and resets the
  partitions it holds again: with `fromBeginning: false` it can skip records it has not read yet,
  with `true` it can read records again. In 3.0.1 the consumer restores the new topic's positions
  when its id returns. An empty partition's reset position stays uncommitted. A record the handler
  was processing when the id changed can still be delivered again. *What to do:* stop the group's
  consumers before you delete the topic, and start them again once every broker shows the new one.
- **Uncompressed batches are read more slowly than in kafkajs 2.2.4.** The consumer now checks the
  checksum of every batch, and 2.2.4 never did. In our benchmark of 3.0.0, with `eachBatch` and a
  handler that did little else, the consumer read this many messages per second:

  | Message size, uncompressed | kafkajs 2.2.4 | 3.0.0 | Difference |
  |---|---|---|---|
  | 1 KB | 535,930 | 407,497 | 24% fewer |
  | 10 KB | 100,321 | 52,385 | 48% fewer |

  At 10 KB the client used 84% more CPU time per message (26.5 µs instead of 14.4 µs). With
  `eachMessage`, 1 KB messages were read 8% faster than in 2.2.4, and 10 KB messages 41% to 44% more
  slowly. The check reads every byte of the batch as it was sent, so it costs most for large
  messages without compression, and when your handler has little work of its own. Batches compressed
  with gzip were read 24% faster than in 2.2.4. *What to do:* nothing, if your consumers keep up.
  Otherwise compress in the producer, or set `checkCrcs: false` on the consumer. Without the check
  3.0.0 read 1 KB messages 33% faster than 2.2.4 and 10 KB messages about as fast. The price: a
  record that was damaged on a disk or on the way can reach your handler without an error or an
  event, as in 2.2.4.
- **A consumer can stop with `No broker available` when all brokers are gone, and then restarts by
  itself.** When no known broker can be reached, the client empties its broker list and starts again
  from your `brokers` list. A consumer that begins to fetch at that moment finds no broker, reports
  a `CRASH` event with `KafkaJSNoBrokerAvailableError` and `restart: true`, and restarts. When we
  cut 36 consumers off from the brokers for 150 seconds, 2 to 8 of them crashed, and 11 to 17 with
  kafkajs 2.2.4. No record is lost. The new run starts from the last committed offsets, so records
  after them can be delivered again. The old member cannot leave the group while no broker answers,
  so the group can also wait until its `sessionTimeout` has passed. Fixed in 3.0.1. *What to do:* nothing, unless
  your `restartOnFailure` returns `false`: then return `true` for this error, or start the consumer
  again.
- **A consumer sends very many fetch requests while a handler is still busy with a partition whose
  leader has moved.** The client learns the new leader and fetches the partition from it. It drops
  the answer because the handler still works on that partition, and asks again at once. In one test
  we measured about 430 to 730 fetch requests per second in 3.0.0 and kafkajs 2.2.4, and about 10
  per second once the handler returned. Rates depend on the workload and broker latency. On loopback
  we also saw about 1,000 requests per second per consumer in both 3.0.0 and 3.0.1, even with a
  broker down. These measurements are examples, not limits. The repeated fetches cost bandwidth,
  CPU time and broker work. They do not lose records.
  Each dropped answer logs `Filtering out batch due to partition already being processed by another
  fetcher` at level `INFO`. Fixed in 3.1.0, which does not fetch the partition again until the
  handler returns. *What to do:* upgrade to 3.1.0. On 3.0.x, keep handlers short. Around long work,
  call the handler's `pause()` and then the function it returns: a paused partition is not fetched.
  See [Pause & Resume](Consuming.md#pause-resume).
- **A consumer can wait twice for a broker that stopped answering without closing its connections.**
  If that broker was the group's coordinator, a request to it first has to time out. The client then
  asks a broker for the new coordinator, in random order, and can pick the same silent broker, whose
  other connection still looks healthy. That costs a second `requestTimeout` (30 seconds by
  default). With a `requestTimeout` of 20 seconds, 27 of 72 groups had this second wait and stopped
  for about 43 seconds, the others for about 30. No record is lost. kafkajs 2.2.4 stopped for longer
  in every run. In 3.0.1 the client tries the silent broker last for 30 seconds after the timeout
  or until it answers, whichever comes first. *What to do:*
  upgrade to 3.0.1. In 3.0.0 a lower `requestTimeout` shortens each wait. Keep it above the slowest
  normal answer of your brokers.
- **A consumer of a very new topic can rejoin its group many times.** When the broker has not
  created a partition yet, the consumer asks again at once, without a pause, until the partition is
  there. When a partition came 2.8 seconds late, we counted about 500 joins, and about 1,300 with the
  new consumer protocol. With the new protocol these joins stay inside the client: the broker gets
  more `ListOffsets` requests, but the group is not disturbed. No record is lost or repeated, and the
  consumer reads as soon as the partition exists. kafkajs 2.2.4 does the same, with 1,305 to 1,873
  joins in the same test. In 3.0.1 the consumer still retries immediately. Fixed in 3.1.0, which
  waits 150 ms before each new attempt. *What to do:* upgrade to 3.1.0. On 3.0.x, nothing; or start
  the consumer a few seconds after the topic is created.
- **`consumer.pause()` and `consumer.resume()` ignore a partition given as text.** They accept
  `partitions: ['0']` without an error, but compare it with the number `0`, so nothing is paused or
  resumed. kafkajs 2.2.4 does the same. The types allow only numbers, but plain JavaScript code can
  pass text by accident, for example with a `partition` from `uncommittedOffsets()`, which is text.
  This also affects 3.0.1. Fixed in 3.1.0, which accepts whole numbers given as text and rejects
  other values that are not partition numbers with `KafkaJSNonRetriableError`. *What to do:* upgrade
  to 3.1.0. On 3.0.x, pass numbers, for example `Number(partition)`.
- **A custom login that throws an error can leave its connection open.** This concerns only your own
  `sasl.authenticationProvider`. When its `authenticate()` throws an error, the call fails, but the
  connection can stay open without a login. The next login attempt uses it again, so such
  connections do not add up. It closes when you disconnect the client or when the broker closes it.
  Fixed in 3.1.0, which closes the connection when the login fails. *What to do:* upgrade to 3.1.0.
  On 3.0.x, call `disconnect()` on the client when its login has failed and you do not try again.
- **Sending one message at a time uses more client CPU.** On Node 24 and Kafka 4.4.0,
  awaiting each single-message `send()` took about 78 µs longer at the median (14%) than
  in kafkajs 2.2.4 with matched settings. A separate CPU profile measured about 122 µs
  more client CPU time per send. Profiling slowed both clients.

  The producer copies records, preserves per-partition order, enforces a delivery deadline,
  fences retries and handles the newer Produce response. For a batch of 500 records, the
  synchronous part of `send()` took about 0.46 ms at the median in the profiled run.
  Copying and sizing the records accounted for about 0.35 ms per call. The producer also
  added them to the batch before returning. As in kafkajs 2.2.4, the bytes of a `Buffer` may be
  shared, not copied. Change or reuse a `Buffer` only after every `send()` or `sendBatch()` that
  uses it has settled.

  In the separate batched benchmark, throughput was about 30% higher than in kafkajs 2.2.4.
  To reduce the cost per message, pass several messages to `send()` or `sendBatch()`, or
  keep several sends in flight when your application can do so.

  The single-message workload also used more resident memory as V8 grew its young
  generation. Resident memory leveled off after warm-up in the 30-second measurements.
  Those short runs cannot rule out slower growth in a long-lived process.
- **An admin client keeps the topics it reads as long-lived targets.** As in kafkajs 2.2.4, every
  topic named in `fetchTopicOffsets`, `fetchTopicOffsetsByTimestamp`, `fetchOffsets` with `topics`,
  `fetchOffsetsForGroups` (a topic without a partition list), `resetOffsets`, `setOffsets`,
  `deleteTopicRecords`, `describeProducers` without `brokerId` or `abortTransaction` stays in every
  later metadata request of that admin client. Only the client's own `deleteTopics` of that topic
  removes it. If another client deletes such a topic, every later call of this admin client that
  refreshes its metadata fails with `UNKNOWN_TOPIC_OR_PARTITION`, also when the call is about other
  topics: `createTopics`, `deleteTopics` (also of the deleted topic), `describeConfigs`, an offset
  read of another topic, and so on. `listTopics` and `fetchTopicMetadata` are not affected.
  `disconnect()` and `connect()` on the same admin client do not clear it. Who is affected: a
  long-lived admin client that reads offsets of topics that other clients delete. *What to do:*
  create a new admin client with `kafka.admin()` (and disconnect the old one), or use one admin
  client per task, as short-lived jobs already do.
- **Parallel offset reads of a topic read for the first time can fail with a `TypeError`.**
  Inherited from kafkajs 2.2.4 (tulios/kafkajs#461). When `fetchTopicOffsets` calls run in parallel
  on one admin client and one of them reads a topic this client has not read before, that call
  can join an older metadata request that does not ask for its topic, and fail with
  `TypeError: Cannot destructure property 'partitions' of 'high.pop(...)' as it is undefined`. It
  depends on the order the metadata answers arrive in, so it is intermittent. Once every topic has
  been read once by that client, later parallel reads of those topics are not affected. *What to
  do:* read each topic once, awaited, before you read topics in parallel, or await the calls in
  sequence.
- **Metadata answers other than a refresh are not fenced across a rebootstrap.** Coordinator
  lookups, lookups by topic id, `assign()`, offset lookups and the leader hints carried in Produce
  and Fetch answers can still act on an answer from before a rebootstrap until the next metadata
  refresh replaces it. If the old cluster is still reachable, such an answer can send a later
  request there, and a write or offset commit that succeeds there stays. A hint from before a
  rebootstrap cannot fill the emptied broker list: it changes nothing until a Metadata answer
  names brokers. A broker chosen just
  before a rebootstrap can be handed to a caller; its request may fail with a retriable connection
  error or may still succeed on the old cluster. *What to do:* when you replace a cluster, shut the
  old one down before the clients move to the new one, or restart the clients afterwards.
- **A few admin calls can wait for a broker that stopped answering.** `fetchTopicMetadata()` and other
  calls that ask every broker in turn can still wait for a broker whose connections are open but that
  does not answer. *What to do:* set a lower [`apiTimeout`](Admin.md#call-deadlines) for these calls,
  and repeat them.

### Coming from the Java or Go client

Read this if you run the Apache Kafka Java client or franz-go today, or if you share consumer groups or a cluster with them. It lists the differences that change how you configure or operate this client. Each item links the page that explains it.

Two limits apply to everything below. The comparison comes from the code and the documentation. It is not a live interoperability result, so test a mixed deployment on your own cluster before you rely on it. And a limit listed here stays a limit: if your deployment needs the missing feature, this client does not provide it.

- **Members of one group need a shared assigner.** A consumer created without `partitionAssigners` offers only `RoundRobinAssigner`. The Java and Go clients do not use that name, so the coordinator rejects the join of any member that shares no assigner with the members already in the group (`INCONSISTENT_GROUP_PROTOCOL`), and that can be the Java or Go member. *What to do:* give every member the same `range`, `sticky` or `cooperativeSticky` assigner, or move the group to `groupProtocol: 'consumer'` so that the broker assigns. The client stops at JoinGroup v8 on purpose. See [Built-in partition assigners](Consuming.md#partition-assigners), [Cooperative rebalancing, and how to roll it out](Consuming.md#cooperative-rebalancing), [Consumer group protocols](Consuming.md#group-protocols) and [Kafka protocol compatibility](KafkaCompatibility.md).
- **Rack awareness covers `range` only.** `rackAwareAssignment: true` changes only the `range` assigner, and it defaults to `false`. `sticky`, `cooperativeSticky` and `roundRobin` ignore racks. Fetching from the nearest replica through `rackId` is a separate feature. The client uses a preferred read replica for `metadataMaxAge` after the last Fetch response that named it, then asks the leader again. No separate option sets that interval. See [Follower fetching](Consuming.md#follower-fetching).
- **Fetch sessions are off, and prefetch does nothing.** Incremental fetch sessions (KIP-227) stay off until you set `fetchSessions: true`. `maxPrefetchBatches` accepts `0` or `1` and has no effect: a fetcher sends its next Fetch only after your handlers finish with the previous response. There is one fetcher, and at most one Fetch in flight, for each broker. No option limits the number of records in one handler call or the number of concurrent fetches. *What to do:* size what a fetch returns with `maxBytes` and `maxBytesPerPartition`. See [Fetch sessions](Consuming.md#fetch-sessions) and [Prefetching](Consuming.md#prefetching).
- **Automatic commits run at processing points, not on a timer.** `autoCommitInterval` and `autoCommitThreshold` are checked at processing points, such as the end of a batch. An idle consumer does not commit later because the interval passed. After a crash, the records resolved since the last commit are delivered again. See [autoCommit](Consuming.md#auto-commit).
- **A broker outage ends differently under each group protocol.** With the default classic protocol, a lost connection or a moved coordinator on the consumer's own requests is retried for up to `sessionTimeout`. A longer outage crashes the consumer, and `restartOnFailure` decides. With `groupProtocol: 'consumer'`, the join keeps its counted retries, so an outage during the join fails once `retry.retries` runs out. The same failures, and a request timeout, on the requests of the running fetch loop are retried without spending `retry.retries` and without a time limit. The consumer logs the warning "Lost a connection while fetching, trying again" and does not crash. This lasts until the requests succeed again, the coordinator reports the membership lost, a handler overruns `maxPollInterval` or you stop the consumer. An error your handler throws counts against `retry.retries`, apart from the coordinator errors that a commit or heartbeat callback propagates (see [Membership errors during rebalance](Consuming.md#membership-errors)). *What to do:* decide how long an outage you accept, watch for that warning, and stop or restart the consumer yourself when the limit passes. See [Membership errors during rebalance](Consuming.md#membership-errors) and [Choosing a server-side assignor](Consuming.md#choosing-a-server-side-assignor).
- **There is no universal consumer deadline.** Only some calls have one. `commitOffsets`, `committed`, `position` and `describeGroup` end at `retry.maxTotalTime` when you set it, and `disconnect({ timeout })` bounds a shutdown. The fetch loop has no deadline. `maxPollInterval` measures progress across all partitions: a batch handed to a handler on any partition, or an empty fetch round, refreshes it. A handler that hangs on one partition is not caught while the other partitions keep making progress (see [Options](Consuming.md#options)). A `disconnect()` with no timeout waits for running handlers, so a handler that never returns holds the shutdown. *What to do:* pass a timeout to `disconnect`, and bound the calls you start yourself, as [Queued requests and memory](Configuration.md#queued-requests-and-memory) describes. See [Default Retry](Configuration.md#default-retry) and [Leaving the group on disconnect](Consuming.md#leaving-the-group).
- **Offset reset by duration falls back to the log end.** With `offsetReset: 'by_duration:…'`, the consumer looks for the first record at or after the computed time. If none exists, it uses the log end after one lookup. Java waits for a later record instead. See [fromBeginning](Consuming.md#from-beginning).
- **Share consumers have no acknowledgement flush.** There is no `commitSync` or `commitAsync` equivalent. A handler's `acknowledge()` records a decision locally and does not confirm that the broker accepted it. Sending is automatic, and the `acknowledge` event reports each result: `error: null` on a terminal event confirms the broker result. There is no `unsubscribe()` and no subscription replacement while running; use stop, subscribe, then run. *What to do:* if your application needs a barrier, wait for the events of the offsets that matter. See [Java API equivalents and boundaries](ShareConsumer.md#java-api-equivalents-and-boundaries) and [Acknowledgement settlement](ShareConsumer.md#acknowledgement-settlement).
- **Producer differences.** An idempotent producer, the default, keeps one batch of a partition in flight at a time unless you raise `maxInFlightPerPartition` (from 3.2.0), and the client readies a broker on fewer triggers than the Java client does. There is no equivalent of `partitioner.availability.timeout.ms`. The client does not use two-phase commit (KIP-939); see the [Protocol](#protocol) section of this guide. The producer has no manual-only flush mode, streaming compression, per-topic batch size function, record count limit, per-call cancellation or data-loss callback. See [Accumulator](Producing.md#accumulator) and [Uniform sticky partitioner](Producing.md#uniform-sticky-partitioner).
- **Admin differences.** `fetchTopicMetadata` describes topics by name only. It has no `topicIds` option, and a lookup by name cannot find an earlier topic that had the same name. `listShareGroupOffsets` takes one group per call. The admin offset calls (`fetchOffsets`, `setOffsets`, `resetOffsets`, `fetchTopicOffsets`) take topic names; there are no offset helpers that take topic IDs. Quorum and voter administration, `unregisterBroker` and Streams group administration are not implemented. See [Topics are described by name only](Admin.md#topics-are-described-by-name-only) and [Java administration dispositions](Admin.md#java-administration-dispositions).
- **Native and platform prerequisites.** LZ4 needs the optional native package `lz4-napi`, and no LZ4 compression level is accepted. ZSTD needs Node.js 22.15 or later (23.8 or later on 23.x). A consumer that receives a batch whose codec is missing crashes with `KafkaJSNotImplemented` and does not restart; register your own codec under `CompressionCodecs` if you cannot upgrade Node. GSSAPI needs the optional peer `kerberos@7.0.0`, and npm refuses to install the package next to any other `kerberos` version (`ERESOLVE`; see [GSSAPI](Configuration.md#gssapi-kerberos)); tickets come from the environment, and renewing them is the deployment's job. The `ssl` option goes to Node's `tls.connect`, so it takes PEM or PFX material and does not read Java keystores. There is no JAAS configuration or login-class plugin; use an `authenticationProvider` or the OAuth helpers. *What to do:* check these in your image before you migrate. See [LZ4](Producing.md#compression-lz4), [GSSAPI (Kerberos)](Configuration.md#gssapi-kerberos), [SSL](Configuration.md#ssl) and [Custom Authentication Mechanisms](Configuration.md#custom-authentication-mechanisms).
- **Metrics and telemetry.** Broker client telemetry (KIP-714) is off unless you set `enableMetricsPush: true`. Local observation uses the instrumentation events, which are also published on `node:diagnostics_channel`. There is no metrics map or interceptor class. See [Broker client telemetry](#broker-client-telemetry), [Instrumentation events](InstrumentationEvents.md) and [Errors and events](#errors-and-events).
- **Network tuning.** An idle connection closes after 540000 ms by default (`connectionsMaxIdle`). There are no options for socket buffer sizes or for the DNS lookup mode: set socket options in a custom `socketFactory`, and resolve broker addresses with an async `brokers` function. `maxRequestSize` limits Produce requests only; no option caps the size of other requests. See [Connection Timeout](Configuration.md#connection-timeout), [Resolving broker addresses](Configuration.md#resolving-broker-addresses) and [Custom socket factory](Configuration.md#custom-socket-factory).
