# @countly/kafkajs

An [Apache Kafka](https://kafka.apache.org/) client for Node.js, written in JavaScript: [KafkaJS](https://github.com/tulios/kafkajs) 2.2.4, continued by [Countly](https://countly.com) for Kafka 4 and current Node.js.

[![npm version](https://img.shields.io/npm/v/%40countly%2Fkafkajs)](https://www.npmjs.com/package/@countly/kafkajs)
[![Monthly npm downloads](https://img.shields.io/npm/dm/%40countly%2Fkafkajs)](https://www.npmjs.com/package/@countly/kafkajs)
[![Node.js versions](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2FCountly%2Fkafkajs%2Fmaster%2Fpackage.json&query=%24.engines.node&label=node&color=5fa04e)](#requirements)
[![License](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2FCountly%2Fkafkajs%2Fmaster%2Fpackage.json&query=%24.license&label=license&color=blue)](#license-and-credits)

[![Apache Kafka 4.0–4.4](https://img.shields.io/badge/Kafka-4.0%E2%80%934.4-231f20)](./docs/KafkaCompatibility.md)
[![TypeScript declarations included](https://img.shields.io/npm/types/%40countly%2Fkafkajs)](./types/index.d.ts)
[![CI](https://github.com/Countly/kafkajs/actions/workflows/ci.yml/badge.svg?branch=master&event=push)](https://github.com/Countly/kafkajs/actions/workflows/ci.yml?query=branch%3Amaster+event%3Apush)
[![Exit gate](https://github.com/Countly/kafkajs/actions/workflows/gate.yml/badge.svg?branch=master&event=push)](https://github.com/Countly/kafkajs/actions/workflows/gate.yml?query=branch%3Amaster+event%3Apush)
[![Line coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2FCountly%2Fkafkajs%2Fbadges%2Fcoverage.json)](https://github.com/Countly/kafkajs/actions/workflows/gate.yml?query=branch%3Amaster+event%3Apush)

## Why this package

The last stable release of `kafkajs`, 2.2.4, is from February 2023. This package keeps its API, so most applications change only the package name. The main differences:

| | `kafkajs` 2.2.4 | `@countly/kafkajs` 3 |
|---|---|---|
| Producer default | Not idempotent, a retry can write a record twice | Idempotent |
| Time limit for a send | None, only a number of retries | 120 seconds by default |
| Compression | GZIP; the others need a codec package | GZIP, Snappy, LZ4 and ZSTD |
| Partition assigners | Round robin | Round robin, range, sticky, cooperative sticky |
| Consumer group protocol | Classic | Classic, or Kafka 4's [new protocol](./docs/Consuming.md#group-protocols) |
| Checksum of fetched records | Not checked | Checked |

`eachBatch` hands you the eligible records of one partition fetch together, without a separate limit on their number. In the 3.2.0 benchmarks:

- **Reading small records:** on Node.js 26, one process handled 893,012 records of 256 bytes per second from a constant backlog, with a median of 3,824 records per callback. `@platformatic/kafka` had a higher median in every backlog test, 1,139,489 records per second in this one. With JSON parsing, the difference was within the noise of the test.
- **Compared with `@confluentinc/kafka-javascript`:** on backlogs of 256-byte and 1 KiB records, the rate on Node.js 26 was 3.3 to 8.4 times Confluent's, with the same fetch sizes and its default fetch queue pause of 1,000 ms. In a separate test on Node.js 24, with that pause cut to 10 ms, it was 2.0 to 5.1 times the rate of Confluent's native API.
- **Large records and sending:** Confluent had the highest median rate with 100 KiB records, and both other clients had higher median rates in all three sending tests on Node.js 26.
- **Faults:** it passed 45 of 45 fault trials on three brokers, 27 on Node.js 24 and 18 on Node.js 26, and lost no record. Confluent also passed 45, and Platformatic 37 with its default settings or 45 with `recoverFetchErrors: true`.

The [benchmarks](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Benchmarks.md) have every result, and [Performance](#performance) has the main table and charts.

**Use it** if you run Kafka 4 and want to keep the KafkaJS API. **Do not use it** if your brokers are older than Kafka 4.0 or your Node.js is older than 22.

## Requirements

| | Supported |
|---|---|
| Apache Kafka | 4.0 to 4.4 |
| Node.js | 22 or later, tested on 22, 24 and 26 |

The package has no required dependencies. Three features need something extra:

- **LZ4** uses the optional native package `lz4-napi`, which npm installs by default.
- **ZSTD** needs Node.js 22.15 or later (23.8 or later on 23.x).
- **Kerberos** needs exactly `kerberos@7.0.0`. If your project has another version of `kerberos`, as many projects with the MongoDB driver do, `npm install` stops with `ERESOLVE`, even if you do not use Kerberos. [What to do then](./docs/Configuration.md#gssapi-kerberos).

## Getting started

```sh
npm install @countly/kafkajs
```

If you have no Kafka at hand, start a broker with Docker:

```sh
docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
```

Save this as `hello.js` and run `node hello.js`. It sends one message, reads it back and waits for more until you press Ctrl+C. A new broker needs a few seconds to start; until then the client logs errors and tries again.

```javascript
const { Kafka } = require('@countly/kafkajs') // or: import { Kafka } from '@countly/kafkajs'

const kafka = new Kafka({ clientId: 'my-app', brokers: ['localhost:9092'] })
const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'my-group' })

const run = async () => {
  await producer.connect()
  await producer.send({
    topic: 'greetings',
    messages: [{ key: 'user-1', value: 'Hello Kafka!' }],
  })
  await producer.disconnect()

  await consumer.connect()
  await consumer.subscribe({ topics: ['greetings'], fromBeginning: true })
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(`${topic}[${partition}] ${message.offset}: ${message.value}`)
      // greetings[0] 0: Hello Kafka!
    },
  })
}

process.once('SIGINT', () => consumer.disconnect())

run().catch((error) => {
  console.error(error)
  process.exit(1)
})
```

TypeScript types are included. The [examples](./examples) folder has longer programs with TLS and a login.

## Features

- **[Producer](./docs/Producing.md):** batching, idempotence, [transactions](./docs/Transactions.md), a delivery deadline, a memory limit and optional [pipelining within a partition](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Producing.md#partition-throughput). Compression is set on each send: there is no producer-level default. An omitted codec sends uncompressed.
- **[Consumer](./docs/Consuming.md):** `eachMessage` and `eachBatch`, pause, resume, seek, static membership and reading from the nearest replica.
- **[Share consumer](./docs/ShareConsumer.md):** Kafka 4.2+ share groups, where several consumers read the same partition and acknowledge, release or reject each record.
- **[Admin client](./docs/Admin.md):** topics, configuration, offsets, groups, ACLs, quotas and more.
- **[Security](./docs/Configuration.md#sasl):** TLS, and SASL with PLAIN, SCRAM, OAUTHBEARER ([helpers](./docs/OAuth.md)), AWS IAM and Kerberos.
- **Observability:** [events](./docs/InstrumentationEvents.md), [metrics sent to the broker](./docs/ClientTelemetry.md) and [OpenTelemetry instrumentation](./otel) in a package of its own.

## Moving from kafkajs

This package is the preserved API plus documented semantic differences. To move:

1. Upgrade the brokers to Kafka 4.0 or later and Node.js to 22 or later.
2. Install `@countly/kafkajs`, remove `kafkajs`, and change the package name in every `require` and `import`.
3. If you set `retry.retries`, check it: a send now waits at most 5 seconds between retries, so the same number ends sooner.
4. Replace your consumers one at a time. Both versions can work in the same group if they use the same partition assigner, as they do by default. Until the last 2.2.4 consumer is gone, set `rebalanceTimeout: 60000` on the new ones, or the value you already set in 2.2.4. Without it, one slow handler can stop the whole group for up to 5 minutes.

Read the [migration guide](./docs/MigrationGuide-3-0-0.md) before you roll out. It lists every changed default, and how to [roll out and roll back](./docs/MigrationGuide-3-0-0.md#rolling-out-and-rolling-back).

## Performance

**New in 3.2.0:** compared with 3.1.1 on Node.js 26, sending was 22% faster with 50 messages of 10 KiB per call and 30% faster with 8 messages of 100 KiB, and reading a preloaded backlog was 27% to 39% faster, with 22% to 41% less CPU per message. On Node.js 26.14 and later, a built-in function computes the checksums. Earlier versions use the JavaScript implementation. Reading 1 KiB messages used less memory than 3.1.1 with the default settings and about 4% more with a smaller young generation. [Memory use](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Performance.md#memory) also depends on the Node.js version.

If many sends to one partition overlap, the new option [`maxInFlightPerPartition`](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Performance.md#in-flight) can raise its throughput: to 4.3 times that of 3.1.1 in one test with 16 senders on Node.js 26. It is off by default, and without it 3.2.0 was not clearly faster than 3.1.1 in that test. The [performance guide](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Performance.md) has the results, how they were measured, and how to tune a producer and a consumer.

### Compared with other clients

Measured against `@platformatic/kafka` 2.24.0 and `@confluentinc/kafka-javascript` 1.11.1. Reading speed, sending speed and loading time are from Node.js 26. Sending and loading were measured separately from reading, on other machines. The fault row counts both versions together: 27 trials on Node.js 24 and 18 on Node.js 26 for each configuration. In the reading tests, every client was set to the same fetch sizes and to check checksums, and Confluent kept its default fetch queue pause of 1,000 ms. Bold marks the highest median in the speed rows, and the best result in the others. In the reading rows, which come from the backlog tests, differences of less than about 5% are noise. That covers Countly and Platformatic with 1 KiB records, and the two Confluent APIs with 100 KiB records.

| | `@countly/kafkajs` 3.2.0 | Platformatic | Confluent, KafkaJS-compatible | Confluent, native |
|---|--:|--:|--:|--:|
| Read 256-byte records | 893,000/s | **1,139,000/s** | 127,000/s | 105,000/s |
| Read and parse 1 KiB records | 241,000/s | **250,000/s** | 73,000/s | 72,000/s |
| Read 100 KiB records | 6,300/s | 7,400/s | **10,100/s** | 10,000/s |
| Send 10 KiB records, 50 per send | 21,834/s | **25,636/s** | 23,807/s | 24,969/s |
| Fault trials passed, Node.js 24 and 26 | **45 of 45** | 37 of 45, or **45** with `recoverFetchErrors` | **45 of 45** | **45 of 45** |
| Load the package | 35 ms | 82 ms | **19 ms** | **20 ms**, the same package |

![Records read per second. 256-byte records: Countly 3.2.0 893,000, Platformatic 1,139,000, Confluent compatible 127,000, Confluent native 105,000. 1 KiB records, parsed as JSON: 241,000, 250,000, 73,000 and 72,000](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-consume-small.svg)

![Reading in batches and catching up: Countly and Platformatic clear a 10-second backlog within 10 seconds, Confluent needs 40 seconds or more with its default fetch queue pause](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-sustained-batch.svg)

![Sending groups of records: Platformatic and Confluent have higher median rates than Countly 3.2.0](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-produce-batched.svg)

![16 senders to one partition: maxInFlightPerPartition 5 raises Countly 3.2.0 from 1,343 to 5,698 records per second, and Platformatic and Confluent have higher median rates](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-produce-concurrent.svg)

![Broker faults and loading time: Countly passed 45 of 45 fault trials and loads in 35 ms, Platformatic in 82 ms and Confluent in 19 to 20 ms](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-faults-and-startup.svg)

These tests used brokers with their log in memory, without TLS or compression. The [benchmarks](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Benchmarks.md) have all tables, the method and the limits.

### Compared with kafkajs 2.2.4

![Upgrading from kafkajs 2.2.4: the change from 2.2.4 to 3.0.0 and, in a separate test, from 3.1.1 to 3.2.0](https://raw.githubusercontent.com/Countly/kafkajs/v3.2.0/docs/assets/bench-upgrade-224-to-320.svg)

The chart shows two separate tests, and 3.2.0 itself has not been measured against 2.2.4. The tables below are for **3.0.0**, with both clients at their default settings. Batches and small messages are faster. Sending one message at a time and reading larger uncompressed messages are slower, and the producer needs more memory.

| Workload | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.0.0 | Difference |
|---|--:|--:|--:|
| Send 200-byte messages, 500 per send | 206,942/s | 268,710/s | **+30%** |
| Send 1 KiB messages, 500 per send | 90,714/s | 116,715/s | **+29%** |
| Send one message, wait, send the next | 2,233/s | 1,999/s | **−10%** |
| Read 200-byte messages | 475,444/s | 739,003/s | **+55%** |
| Read 200-byte messages, LZ4 | 466,809/s | 714,775/s | **+53%** |
| Read 1 KiB messages | 392,747/s | 360,110/s | **−8%** |

What costs more:

| Cost | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.0.0 | Difference |
|---|--:|--:|--:|
| CPU time per send, one message at a time | 119 µs | 197 µs | **+66%** |
| Time until `send()` returns its promise, 500 messages | about 0.01 ms | 0.31 to 0.40 ms | 25 to 37 times |
| Highest memory of a producer sending batches | 232 to 245 MB | 280 to 312 MB | **+18% to +34%** |

- **Sending:** pass several messages to one `send()`, or do not wait for each send before you start the next. In batches, a message costs about 30% less CPU time than in 2.2.4.
- **Reading:** the consumer now checks the checksum of every batch, to find damaged records. This work grows with the encoded bytes of a batch and can reduce throughput. The [known issues](./docs/MigrationGuide-3-0-0.md#known-issues) explain what you can do.

Source of the tables: one benchmark of 22 December 2026, on one GitHub-hosted machine with Node.js 24.24.0 and three Kafka 4.4.0 brokers. Speed and CPU time per send are the median of five runs per client; the last two costs come from one run per workload. The full report is attached to the [3.0.0 release](https://github.com/Countly/kafkajs/releases/tag/v3.0.0). [How it is measured](./docs/Testing.md#benchmark-report). Your numbers will differ, so measure your own workload.

## Known limits

- [Share groups (Kafka 4.2+)](docs/ShareConsumer.md) require share groups enabled on the broker. See the guide for compact acknowledgement outcomes, offset-reset recipes and explicit API boundaries.
- A consumer has at most one fetch request in flight per broker, and does not prefetch.
- [3.0.1](./CHANGELOG.md#301--2026-12-27) fixes several cases where a consumer could skip records after an unclean leader election or a topic recreation. See the remaining [limits of position checks](./docs/Consuming.md#log-truncation-exceptions) and [precautions for topic recreation](./docs/Consuming.md#topic-recreation). The [known issues in 3.0.0](./docs/MigrationGuide-3-0-0.md#known-issues) list fixes and workarounds.

## Documentation

| Topic | Pages |
|---|---|
| Start | [Getting started](./docs/GettingStarted.md) · [Introduction to Kafka](./docs/KafkaIntro.md) · [FAQ](./docs/FAQ.md) |
| Use | [Configuration](./docs/Configuration.md) · [Performance](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Performance.md) · [Benchmarks](https://github.com/Countly/kafkajs/blob/v3.2.0/docs/Benchmarks.md) · [Producing](./docs/Producing.md) · [Consuming](./docs/Consuming.md) · [Share consumer](./docs/ShareConsumer.md) · [Transactions](./docs/Transactions.md) · [Admin](./docs/Admin.md) |
| Operate | [Retries](./docs/RetryDetailed.md) · [Events](./docs/InstrumentationEvents.md) · [Client telemetry](./docs/ClientTelemetry.md) · [Custom logger](./docs/CustomLogger.md) |
| Log in | [OAuth](./docs/OAuth.md) · [Custom authentication](./docs/CustomAuthenticationMechanism.md) |
| Upgrade | [Migration guide](./docs/MigrationGuide-3-0-0.md) · [Changelog](./CHANGELOG.md) · [Pre-releases](./docs/PreReleases.md) |
| Protocol | [Supported Kafka requests and versions](./docs/KafkaCompatibility.md) |

## Versions and support

Security fixes are made on the current 3.x release line only. The [changelog](./CHANGELOG.md) lists what changed in each release.

- **Bugs and ideas:** open an [issue](https://github.com/Countly/kafkajs/issues/new/choose).
- **Security problems:** do not open an issue. Follow the [security policy](./SECURITY.md).

## Contributing

Pull requests are welcome. Start with the [contributing guide](./CONTRIBUTING.md) and the [development setup](./docs/DevelopmentEnvironment.md). Everyone who takes part follows the [code of conduct](./.github/CODE_OF_CONDUCT.md).

## License and credits

MIT, with a part under Apache-2.0 (SPDX: `(MIT AND Apache-2.0)`). See [LICENSE](./LICENSE) for the MIT terms, and [NOTICE](./NOTICE) and [LICENSE-APACHE-2.0](./LICENSE-APACHE-2.0) for the code ported from Apache Kafka.

This project is a fork of [KafkaJS](https://github.com/tulios/kafkajs), copyright (c) 2018 Túlio Ornelas and the KafkaJS contributors, used under the MIT license. Thank you to everyone who built it. Countly's changes are copyright (c) 2026 Countly and released under the same license. KafkaJS's name, logo and website belong to the original project; this fork does not use the KafkaJS logo and is not affiliated with or endorsed by the KafkaJS maintainers.

Apache Kafka and Kafka are trademarks of The Apache Software Foundation. This project is not affiliated with or endorsed by the Apache Software Foundation.
