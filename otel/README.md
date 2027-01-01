# OpenTelemetry instrumentation for `@countly/kafkajs`

This package instruments [`@countly/kafkajs`](https://github.com/Countly/kafkajs), the KafkaJS
fork for Apache Kafka 4.0 and later. It is derived from
[`@opentelemetry/instrumentation-kafkajs`](https://www.npmjs.com/package/@opentelemetry/instrumentation-kafkajs)
0.32.0, tag `instrumentation-kafkajs-v0.32.0` of
[open-telemetry/opentelemetry-js-contrib](https://github.com/open-telemetry/opentelemetry-js-contrib/tree/instrumentation-kafkajs-v0.32.0/packages/instrumentation-kafkajs)
(commit `cc263ac4e94320402ac3afe50d50eb00905e1bb8`), by the OpenTelemetry Authors and Aspecto, and
is licensed under Apache-2.0 like it (see [LICENSE](LICENSE)). Countly modified every source file; see
"Differences" below. The upstream NOTICE file reads:

```text
[Based on the instrumentation written by Aspecto](https://github.com/aspecto-io/opentelemetry-ext-js/tree/master/packages/instrumentation-kafkajs).

The library contains the following changes compared to the original:
* The codebase was converted to TypeScript.
* bufferTextMapGetter compares propagation headers in a case insensitive manner.
* Removed `moduleVersionAttributeName` configuration option.
* Changed the function signature of `producerHook` and `consumerHook`.
* Removed `messaging.destination_kind` attribute.
```

The upstream package does not instrument this client: it hooks the package `kafkajs` at versions
below 3. Replace it with this one; spans and metrics keep their names.

## Installation

```bash
npm install @countly/kafkajs @countly/opentelemetry-instrumentation-kafkajs '@opentelemetry/api@~1.10.0' @opentelemetry/sdk-node
```

Supported: `@countly/kafkajs` `>=3.0.0-0 <4` (the 3.0.0 prereleases included), on Node.js 22.15 or
later. The client is matched under either name it can be installed as: `@countly/kafkajs`, or
`kafkajs` when it is installed through an npm alias such as
`"kafkajs": "npm:@countly/kafkajs@^3.0.0"`. The range `@3` does not match release candidates
such as `3.0.0-rc.1`, so pin the exact version to install one. A `kafkajs` 2.x install is left to
`@opentelemetry/instrumentation-kafkajs`.

## Usage

```js
const { NodeSDK } = require('@opentelemetry/sdk-node')
const { KafkaJsInstrumentation } = require('@countly/opentelemetry-instrumentation-kafkajs')

const sdk = new NodeSDK({
  instrumentations: [
    new KafkaJsInstrumentation({
      // producerHook(span, { topic, message }) and consumerHook(span, { topic, message }) can add
      // attributes before a message is sent or processed.
      // captureMessageKey: true records the record key as messaging.kafka.message.key (off by
      // default: keys may hold personal data).
      // tracesEnabled: false records metrics only (on by default); see "Metrics without traces".
    }),
  ],
})
sdk.start()

// Only after the instrumentation is enabled:
const { Kafka } = require('@countly/kafkajs')
```

The instrumentation must be enabled before the client is first required; a client required
earlier is left as it is.

`disable()` stops instrumenting every client, including those created while it was enabled. It
restores `Kafka#producer` and `Kafka#consumer`, so clients created afterwards are left as they
are. Producers and consumers created earlier keep their wrapped methods and their `REQUEST`
listener, but while the instrumentation is disabled these pass every call straight to the client:
no spans, metrics, hooks, header changes or context. `enable()` resumes them, without wrapping or
listening twice; a consumer whose `run()` was called while disabled is instrumented too. A
transaction whose span was already open when `disable()` was called still ends that span once, at
its `commit()` or `abort()`; its `send` and `sendBatch` add no spans meanwhile. See the
differences from upstream below.

**ESM applications** need the loader hook, as with the upstream package: start Node.js with
`--experimental-loader=@opentelemetry/instrumentation/hook.mjs`. Without it an
`import { Kafka } from '@countly/kafkajs'` is not instrumented (and nothing fails). Node.js
discourages `--experimental-loader` and deprecates `module.register()` (DEP0205, a runtime
deprecation from Node.js 26) in favour of `module.registerHooks()`. The synchronous hooks of
`import-in-the-middle` 3.1.0 and later (`import-in-the-middle/register-hooks.mjs`, on Node.js
22.22.3, 24.11.1, 26.0.0 or later) instrument the same import when registered with `--import`;
this package's tests check that path, and this package will follow upstream when upstream
documents it.

### Metrics without traces

Set `tracesEnabled: false` when the application exports metrics but no traces:

```js
new KafkaJsInstrumentation({ tracesEnabled: false })
```

The four metrics below are recorded as before, and the work done for traces is skipped:

- no `send`, `poll`, `process` or `transaction` span is created, and `producerHook` and
  `consumerHook`, which take a span, are not called;
- no trace context or baggage is written to or read from message headers, so a trace does not
  continue through this application, and a handler runs in the context its consumer calls it in.

The default is `true`; only `false` turns traces off. The option is read on every call, so
`setConfig()` changes it for clients that already exist; a transaction whose span is already open
still ends it. The package does not turn traces off by itself when no tracer provider is
registered: the API's no-op tracer still passes the incoming trace context on, and hooks still run.

## Spans, metrics and attributes

| Object | Action | Span kind | Span name | Operation type / name |
| --- | --- | --- | --- | --- |
| Consumer | `eachBatch` | Client | `poll <topic>` | `receive` / `poll` |
| Consumer | `eachBatch`, `eachMessage` | Consumer | `process <topic>` | `process` / `process` |
| Producer | `send`, `sendBatch` | Producer | `send <topic>` | `send` / `send` |
| Producer | `transaction` | Internal | `transaction` | — |

| Metric | Recorded for |
| --- | --- |
| `messaging.process.duration` | each `eachMessage` call, and once per batch for `eachBatch` |
| `messaging.client.consumed.messages` | every consumed message, in both |
| `messaging.client.operation.duration` | every request a producer or consumer completes, from its `REQUEST` event; a request that times out or fails and an admin client record nothing |
| `messaging.client.sent.messages` | messages a producer attempted to send |

Attributes: `messaging.system`, `messaging.destination.name`, `messaging.destination.partition.id`,
`messaging.operation.type`, `messaging.operation.name`, `messaging.kafka.message.key`
(only with `captureMessageKey: true`), `messaging.kafka.message.tombstone`,
`messaging.kafka.offset`, `messaging.batch.message_count`,
`error.type`, `server.address` and `server.port`. The producer writes the span context into each
message's `headers` (the caller's message object), and the consumer reads it back.

## Differences from `@opentelemetry/instrumentation-kafkajs` 0.32.0

- ShareConsumer emits instrumentation events and diagnostics channels; this package does not create share-consumer spans.
- **`disable()` stops instrumenting clients that already exist.** Upstream restores only the
  factories, so producers and consumers created while it was enabled keep producing spans,
  metrics and header changes after `disable()`. This package's wrappers and `REQUEST` listener
  check whether the instrumentation is enabled on every call, so `disable()` takes effect at once
  and `enable()` resumes them. This is an intentional change from upstream.
- **A propagation header longer than 16 KiB is ignored** when a consumed message's trace context
  is extracted (in UTF-8 bytes, with the commas that join a repeated key's values), so a producer cannot make each message
  parse an arbitrarily large `baggage` or `tracestate` header. Upstream reads any length.
- **No empty `headers` on a sent message when the propagator injects nothing**, as the no-op
  propagator does. Upstream creates `headers: {}` on such a message.
- **One `messaging.process.duration` sample per batch in `eachBatch`**, since 0.2.0. Upstream, and
  this package before 0.2.0, record the whole batch's duration once for every message in it. The
  histogram's count is now the number of batches, and its sum the time spent in the handler; large
  batches no longer weigh more in averages and percentiles. Use
  `messaging.client.consumed.messages` to count messages. `eachMessage` still records one sample
  per message.
- **No `messaging.kafka.message.key` unless `captureMessageKey: true`.** Upstream always sets it;
  keys may hold personal data, so this package leaves it out by default. The tombstone attribute
  is unchanged. Set `captureMessageKey: true` to get the upstream behaviour.
- **No `messaging.kafka.cluster.id`.** Upstream reads it from the client's internal modules
  (`src/producer/index.js`, `src/consumer/index.js`); this package patches the public API only.
- **Module names and range:** `@countly/kafkajs` and `kafkajs`, both `>=3.0.0-0 <4`, instead of
  `kafkajs` `>=0.3.0 <3`.
- **Plain CommonJS** with JSDoc and a hand-written `src/index.d.ts`; no build step. The version and
  instrumentation name come from this package's `package.json`.
- **A transaction has one span, ended by the first `commit()` or `abort()` that settles**, as
  upstream's does. A `commit()` of this client that cannot learn the outcome rejects with a
  retriable error (the rejected error has `retriable: true`) and stays pending; the span ends
  `ERROR` and records, as upstream's does, only that error's message and its class name as
  `error.type`, not `retriable`. An `ERROR` `transaction` span after such a rejection means that
  the outcome of the commit is unknown, not that the transaction aborted, and the `commit()` that
  later completes it, yours or the one `producer.disconnect()` sends, is not recorded on the span,
  which has already ended. A `commit()` made while another is under way settles with it on the
  client, but the instrumented `commit()` returns its own promise to each caller, so the two
  promises are not `===`, although the client's are.
- **A handler that throws synchronously still ends its spans and records its failure metrics**,
  like one that rejects. A rejection reason of `null`, or an object with a `message` but no
  constructor, is passed on unchanged and recorded with `error.type` `_OTHER`. A broker address that
  is IPv6, such as `::1:9092`, gives `server.address` `::1` and `server.port` `9092`.
- **A telemetry failure never changes what your application sees.** When a meter, tracer, span,
  span processor, propagator, context manager, instrumentation hook or configuration getter throws,
  the failure is logged through the OpenTelemetry diagnostic logger as an `… error` line, and a
  diagnostic logger that throws as well is ignored. The wrapped call (`send`, `sendBatch`,
  `eachMessage`, `eachBatch`, `producer.transaction()`, or a transaction's `send`, `sendBatch`,
  `commit` or `abort`) runs exactly once, with your receiver and arguments, and settles with its
  own value or its own rejection, the same object. It then runs with less tracing: a message can be
  sent without trace context, a handler can run without its span, and every span already started
  still gets its `end()` call, even when another span's cleanup fails. A frozen or sealed message
  is still sent; its existing headers can receive trace context if they are extensible. Frozen or
  sealed headers are kept as they are.
- **A context manager cannot run your code twice.** If it throws before it calls the wrapped
  handler or transactional send, that call runs once without the context; if it throws after,
  calls it again or returns something else, you get the call's own result or error, and the call
  is not run again.
- **The transaction wrappers keep outcomes, not promise identity.** With the instrumentation on, a
  traced `producer.transaction()` returns a derived promise that resolves to the same transaction
  object; the transaction's `send`, `sendBatch`, `commit` and `abort` turn a synchronous throw into
  a rejection with the same reason; and `commit()` resolves with whatever the client's `commit()`
  resolved with.

## TypeScript

The declarations (`src/index.d.ts`) reference Node.js's types, so `Buffer` resolves in a project
with `"types": []`, provided `@types/node` is installed. Read these when upgrading from an earlier
prerelease:

- A hook's message headers can hold `null` values (a consumed header written with a null value);
  guard them.
- `message.timestamp` in a producer hook is what the application passed: a string, number, `Date`,
  `bigint`, a `Long` (an object whose `value` is a `bigint`), `null` or `undefined`. A consumed
  message's is a string, and its `offset` is set.
- `producerHook` and `consumerHook` accept an explicit `undefined`, also under
  `exactOptionalPropertyTypes`.

## Tests

The upstream suite (`test/kafkajs.test.ts`) is ported to `node:test` block for block, with the
same mocks. The 14 tests of its `cluster id` block are not ported, because the attribute is never
set:

1. sets messaging.kafka.cluster.id on producer spans when cluster ID is available
2. does not set messaging.kafka.cluster.id when cluster provides no ID
3. does not set messaging.kafka.cluster.id when cluster ID is null
4. does not set messaging.kafka.cluster.id when cluster ID is not a string
5. sets messaging.kafka.cluster.id on sendBatch spans when cluster ID is available
6. does not set messaging.kafka.cluster.id when cluster ID is empty string
7. sets messaging.kafka.cluster.id on consumer eachMessage span when cluster ID is available
8. reads cluster id fresh on every send without caching
9. does not call admin() to resolve cluster id
10. does not break message flow when cluster ID lookup throws
11. sets messaging.kafka.cluster.id on consumer eachBatch spans when cluster ID is available
12. does not add any own property or symbol to the Kafka instance while capturing the cluster
13. leaves a non-function module export untouched
14. captures params.cluster from the wrapped factory and surfaces it on a span for that client

Run them from the repository root with `npm run test:otel`, which installs the packed client into
this directory the way an application does, under both `@countly/kafkajs` and the alias `kafkajs`;
`test/aliasInstall.test.js` checks that a `require` and an `import` of the alias are instrumented.

`test/failureContainment.test.js` throws from one telemetry component at a time, at every
observation point and for each way the wrapped call can settle, and checks the containment
described under "Differences"; `npm run test:otel` runs it with the rest.
