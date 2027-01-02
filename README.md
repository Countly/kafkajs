# @countly/kafkajs

An [Apache Kafka](https://kafka.apache.org/) client for Node.js, written in JavaScript: [KafkaJS](https://github.com/tulios/kafkajs) 2.2.4, continued by [Countly](https://countly.com) for Kafka 4 and current Node.js.

[![npm version](https://img.shields.io/npm/v/%40countly%2Fkafkajs)](https://www.npmjs.com/package/@countly/kafkajs)
[![Monthly npm downloads](https://img.shields.io/npm/dm/%40countly%2Fkafkajs)](https://www.npmjs.com/package/@countly/kafkajs)
[![Node.js versions](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2FCountly%2Fkafkajs%2Fmaster%2Fpackage.json&query=%24.engines.node&label=node&color=5fa04e)](#requirements)
[![License](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2FCountly%2Fkafkajs%2Fmaster%2Fpackage.json&query=%24.license&label=license&color=blue)](#license-and-credits)

[![Apache Kafka 4.0–4.4](https://img.shields.io/badge/Kafka-4.0%E2%80%934.4-231f20)](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/KafkaCompatibility.md)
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
| Consumer group protocol | Classic | Classic, or Kafka 4's [new protocol](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#group-protocols) |
| Checksum of fetched records | Not checked | Checked |

**Use it** if you run Kafka 4 and want to keep the KafkaJS API. **Do not use it** if your brokers are older than Kafka 4.0 or your Node.js is older than 22.

### Reading in batches

Reading in batches with `eachBatch` is the main strength of this package. It hands you the eligible records of one partition fetch together, without a separate limit on their number. With the same fetch sizes and Confluent's default `fetch.queue.backoff.ms` of 1,000 ms, Countly 3.2.0 read **3.3 to 8.4 times as many records per second** as Confluent's two APIs (`@confluentinc/kafka-javascript`) in backlog tests with 256-byte and 1 KiB records.

Records read per second from a constant backlog, on Node.js 26. The column heads give each client's limit on records per batch. For Confluent's KafkaJS-compatible API, 32 is the default:

| Test | `@countly/kafkajs` 3.2.0, no separate limit | `@platformatic/kafka`, 1,000 | Confluent, KafkaJS-compatible, 32 / 1,000 | Confluent, native, 1,000 | Countly compared with Confluent |
|---|--:|--:|--:|--:|--:|
| 256-byte records | 893,000 | **1,139,000** | 127,000 / 128,000 | 105,000 | 6.9 to 8.4 times |
| 1 KiB records, parsed as JSON | 241,000 | **250,000** | 73,000 / 73,000 | 72,000 | 3.3 to 3.4 times |
| 1 KiB records, 5 ms wait per batch | 334,000 | **510,000** | 41,000 / 89,000 | 70,000 | 3.8 to 8.2 times |
| 100 KiB records | 6,300 | 7,400 | **10,100** / 9,800 | 10,000 | Confluent was faster |

Bold marks the highest median. Confluent was faster with 100 KiB records, and Platformatic had a higher median than Countly in all four tests. With JSON parsing, that difference is within the noise of the test. Sizes between 1 KiB and 100 KiB were not compared in these tests.

In a separate test of the three workloads with 256-byte and 1 KiB records, with `fetch.queue.backoff.ms` set to 10 ms, Countly's rate was 1.87 to 4.60 times that of Confluent's native API and 2.55 to 8.79 times that of its KafkaJS-compatible API.

**Slow handler:** in one of three scheduled 15-minute runs with a slow handler, 3.2.0 fell behind and did not catch up before the run ended, and 3,834,875 records were still unhandled at the last sample. The cause is not proven, and [three later runs](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md#slow-handler) did not show it.

Both other clients had higher median rates in the sending tests. [Performance](#performance) has those, the fault trials, more on the slow handler, and the charts. The [benchmarks](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md) have every result.

## Requirements

| | Supported |
|---|---|
| Apache Kafka | 4.0 to 4.4 |
| Node.js | 22 or later, tested on 22, 24 and 26 |

The package has no required dependencies. Three features need something extra:

- **LZ4** uses the optional native package `lz4-napi`, which npm installs by default.
- **ZSTD** needs Node.js 22.15 or later (23.8 or later on 23.x).
- **Kerberos** needs exactly `kerberos@7.0.0`. If your project has another version of `kerberos`, as many projects with the MongoDB driver do, `npm install` stops with `ERESOLVE`, even if you do not use Kerberos. [What to do then](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#gssapi-kerberos).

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

TypeScript types are included. The [examples](https://github.com/Countly/kafkajs/tree/66ba59464f727f4b8c46bf8680426c159d17a4a5/examples) folder has longer programs with TLS and a login.

## Features

- **[Producer](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md):** batching, idempotence, [transactions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Transactions.md), a delivery deadline, a memory limit and optional [pipelining within a partition](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Producing.md#partition-throughput). Compression is set on each send: there is no producer-level default. An omitted codec sends uncompressed.
- **[Consumer](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md):** `eachMessage` and `eachBatch`, pause, resume, seek, static membership and reading from the nearest replica.
- **[Share consumer](./docs/ShareConsumer.md):** Kafka 4.2+ share groups, where several consumers read the same partition and acknowledge, release or reject each record.
- **[Admin client](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md):** topics, configuration, offsets, groups, ACLs, quotas and more.
- **[Security](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md#sasl):** TLS, and SASL with PLAIN, SCRAM, OAUTHBEARER ([helpers](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/OAuth.md)), AWS IAM and Kerberos.
- **Observability:** [events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/InstrumentationEvents.md), [metrics sent to the broker](./docs/ClientTelemetry.md) and [OpenTelemetry instrumentation](https://github.com/Countly/kafkajs/tree/66ba59464f727f4b8c46bf8680426c159d17a4a5/otel) in a package of its own.

## Moving from kafkajs

This package is the preserved API plus documented semantic differences. To move:

1. Upgrade the brokers to Kafka 4.0 or later and Node.js to 22 or later.
2. Install `@countly/kafkajs`, remove `kafkajs`, and change the package name in every `require` and `import`.
3. If you set `retry.retries`, check it: a send now waits at most 5 seconds between retries, so the same number ends sooner.
4. Replace your consumers one at a time. Both versions can work in the same group if they use the same partition assigner, as they do by default. Until the last 2.2.4 consumer is gone, set `rebalanceTimeout: 60000` on the new ones, or the value you already set in 2.2.4. Without it, one slow handler can stop the whole group for up to 5 minutes.

Read the [migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md) before you roll out. It lists every changed default, and how to [roll out and roll back](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#rolling-out-and-rolling-back).

## Performance

**New in 3.2.0:** compared with 3.1.1 on Node.js 26, sending was 22% faster with 50 messages of 10 KiB per call and 30% faster with 8 messages of 100 KiB, and reading a preloaded backlog was 27% to 39% faster, with 22% to 41% less CPU per message. On Node.js 26.14 and later, a built-in function computes the checksums. Earlier versions use the JavaScript implementation. Reading 1 KiB messages used less memory than 3.1.1 with the default settings and about 4% more with a smaller young generation. [Memory use](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md#memory) also depends on the Node.js version.

If many sends to one partition overlap, the new option [`maxInFlightPerPartition`](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md#in-flight) can raise its throughput: to 4.3 times that of 3.1.1 in one test with 16 senders on Node.js 26. It is off by default, and without it 3.2.0 was not clearly faster than 3.1.1 in that test. The [performance guide](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md) has the results, how they were measured, and how to tune a producer and a consumer.

### Compared with other clients

Measured against `@platformatic/kafka` 2.24.0 and `@confluentinc/kafka-javascript` 1.11.1. All figures are from Node.js 26.15.1. Sending and loading were measured separately from reading and faults, on other machines. All clients used the same fetch sizes and checked checksums in the reading tests, and Confluent had its default `fetch.queue.backoff.ms` of 1,000 ms in those shown here. Sizes are those of the record values. Bold marks the highest median in the sending row and the shortest loading time.

The reading results are in the table under [Reading in batches](#reading-in-batches). They are medians of 8 runs, or 7 for Platformatic with 256-byte records. "Times" is the median of the ratios of the paired rounds, so it can differ a little from dividing two rates in the table. Differences of less than about 5% are noise. That covers Countly and Platformatic with parsed 1 KiB records, and the two Confluent APIs with 100 KiB records.

| | `@countly/kafkajs` 3.2.0 | Platformatic | Confluent, KafkaJS-compatible | Confluent, native |
|---|--:|--:|--:|--:|
| Send 10 KiB records, 50 per send | 21,834/s | **25,636/s** | 23,807/s | 24,969/s |
| Fault trials passed, of 40 in the first run | 40 | 30, or 40 with `recoverFetchErrors` | 40, with 32 and with 1,000 records per batch | 40 |
| Later repeat of a ninth fault, stricter check, passed of 5 | 5 | 5, with and without `recoverFetchErrors` | 5, with 32 and with 1,000 records per batch | 5 |
| Load the package | 35 ms | 82 ms | **19 ms** | **20 ms**, the same package |

![Records read per second. 256-byte records: Countly 3.2.0 893,000, Platformatic 1,139,000, Confluent compatible with 32 records per batch 127,000, Confluent native 105,000. 1 KiB records, parsed as JSON: 241,000, 250,000, 73,000 and 72,000](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-consume-small.svg)

![Two tests. Reading 1 KiB records with a 5 ms wait per batch, in records per second: Countly 3.2.0 334,000, Platformatic 510,000, Confluent compatible 89,000 with 1,000 records per batch and 41,000 with 32, Confluent native 70,000. Catching up when consumers started 10 seconds after a steady load of 25,000 records per second began, as the first reading below 1,000 records behind, with a clock that starts 1 second after the first handled record and Confluent at its default fetch.queue.backoff.ms of 1,000 ms: Countly and Platformatic at 10 seconds, the first reading, Confluent compatible at 30 seconds with 1,000 records per batch, and with 32 at 110 seconds in round 1. Dashed outlines mark runs that were still behind when they ended at 180 seconds: Confluent compatible with 32 in round 2, and Confluent native in both rounds](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-sustained-batch.svg)

![Sending groups of records: Platformatic and Confluent have higher median rates than Countly 3.2.0](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-produce-batched.svg)

![16 senders to one partition: maxInFlightPerPartition 5 raises Countly 3.2.0 from 1,343 to 5,698 records per second, and Platformatic and Confluent have higher median rates](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-produce-concurrent.svg)

![Fault trials passed of 40 in the first run, with eight faults: Countly 40, Confluent compatible 40 with 32 records per batch and 40 with 1,000, Confluent native 40, Platformatic 40 with recovery on and 30 by default, where reading stopped in the other 10. In a later repeat of a ninth fault, with a stricter check, each passed 5 of 5. Loading time: Countly 35 ms, Platformatic 82 ms, Confluent 19 to 20 ms](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-faults-and-startup.svg)

- **Reading small records:** one process handled 893,012 records of 256 bytes per second, with a median of 3,824 records per callback at 1 MiB per partition.
- **Sending:** both other clients had higher median rates in all three sending tests.
- **Faults:** 3.2.0 passed all 40 trials of eight faults on three brokers, as did both of Confluent's APIs. Platformatic passed 30 with its default settings and 40 with `recoverFetchErrors: true`. The first check of a ninth fault was faulty, so that fault has [a later repeat](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md#member-removal) with a stricter check. Every client passed 5 of 5 there.
- **Slow handler:** in one of three scheduled 15-minute runs, 3.2.0 read in bursts about 45 seconds apart after about 8 minutes and did not catch up before the run ended. It handled 6,965,089 records, against about 10.55 to 10.56 million in every other run. At the last sample, 3,834,875 records were still unhandled. After shutdown, 19,913 handled records remained uncommitted, and could be replayed if the group resumed from its commits. The cause is not proven, and [three later runs](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md#slow-handler) did not show it.

These tests used brokers with their log in memory, without TLS or compression. The [benchmarks](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md) have all tables, the method and the limits.

### Compared with kafkajs 2.2.4

![Bar chart, kafkajs 2.2.4 to @countly/kafkajs 3.2.0 on Node.js 26, change in messages per second: sending 500 messages of 200 bytes per call +44%, sending 500 messages of 1 KiB per call +95%, sending one message at a time −11%, reading 200-byte messages +17%, the same with LZ4 +17%, reading 1 KiB messages −4%. Kafka controller elections happened during both 1 KiB tests.](https://raw.githubusercontent.com/Countly/kafkajs/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/assets/bench-upgrade-224-to-320.svg)

Both clients ran with their default settings on Node.js 26.15.1. These differ: for example, only 3.2.0 has the idempotent producer on by default and checks checksums when reading. Sending batches and reading 200-byte messages are faster in 3.2.0. Sending one message at a time and reading 1 KiB messages are slower. Sizes are those of the message values.

| Workload | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference |
|---|--:|--:|--:|
| Send 200-byte messages, 500 per send | 118,997/s | 170,862/s | **+44%** |
| Send 1 KiB messages, 500 per send † | 53,929/s | 105,291/s | **+95%** |
| Send one message, wait, send the next | 848/s | 752/s | **−11%** |
| Read 200-byte messages | 346,177/s | 406,077/s | **+17%** |
| Read 200-byte messages, LZ4 | 319,601/s | 375,189/s | **+17%** |
| Read 1 KiB messages † | 282,606/s | 270,315/s | **−4%** |

**† Read the 1 KiB rows with care.** While sending 1 KiB messages, the Kafka controller was re-elected once in every 3.2.0 run and in no 2.2.4 run, and the speed of the disk may have limited 3.2.0. Elections also happened during the 1 KiB reading test, with both clients. The cause is not proven, so do not expect +95% on other hardware.

CPU time, also the median of five runs:

| CPU time | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference |
|---|--:|--:|--:|
| Per send, one message at a time | 296 µs | 496 µs | **+68%** |
| Per message, sending 500 of 200 bytes per call | 6.89 µs | 4.81 µs | **−30%** |
| Per message, sending 500 of 1 KiB per call † | 20.57 µs | 8.26 µs | **−60%** |
| Per message, reading 200 bytes | 3.61 µs | 2.94 µs | **−19%** |
| Per message, reading 200 bytes, LZ4 | 4.24 µs | 3.78 µs | **−11%** |
| Per message, reading 1 KiB † | 3.70 µs | 3.87 µs | **+5%** |

These come from **one extra run per client and message size**, so they are only an indication:

| Producer sending batches of 500 | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference |
|---|--:|--:|--:|
| Median time until `send()` returns its promise, 200 bytes | 0.016 ms | 0.50 ms | about 31 times |
| Median time until `send()` returns its promise, 1 KiB † | 0.022 ms | 0.64 ms | about 30 times |
| Highest memory, 200 bytes | 165 MB | 205 MB | **+24%** |
| Highest memory, 1 KiB † | 225 MB | 197 MB | **−13%** |

The time until `send()` returns its promise is not the time until Kafka acknowledges the messages. Memory was read every 100 ms, so short peaks can be missed. 1 MB is 1,000,000 bytes.

- **Sending:** pass several messages to one `send()`, or do not wait for each send before you start the next.
- **Reading:** the consumer checks the checksum of every batch, to find damaged records, and 2.2.4 does not. This work grows with the encoded bytes of a batch and can reduce throughput. The [known issues](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues) explain what you can do.

Measured on 1 January 2027 with three Kafka 4.4.0 brokers. The client and the brokers shared one machine with 4 virtual CPUs, and 3.2.0 always ran first in each round. Rates are the median of five runs per client, and the difference compares the two medians. The benchmarks explain [how this Node.js 26.15.1 comparison ran](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md#upgrade), with its full results, the range of the rounds, the different defaults and the limits. The testing guide describes the [comparison program](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Testing.md#benchmark-report), not this run. Your numbers will differ, so measure your own workload.

## Known limits

- [Share groups (Kafka 4.2+)](docs/ShareConsumer.md) require share groups enabled on the broker. See the guide for compact acknowledgement outcomes, offset-reset recipes and explicit API boundaries.
- A consumer has at most one fetch request in flight per broker, and does not prefetch.
- [3.0.1](./CHANGELOG.md#301--2026-12-27) fixes several cases where a consumer could skip records after an unclean leader election or a topic recreation. See the remaining [limits of position checks](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#log-truncation-exceptions) and [precautions for topic recreation](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md#topic-recreation). The [known issues in 3.0.0](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md#known-issues) list fixes and workarounds.

## Documentation

| Topic | Pages |
|---|---|
| Start | [Getting started](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/GettingStarted.md) · [Introduction to Kafka](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/KafkaIntro.md) · [FAQ](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/FAQ.md) |
| Use | [Configuration](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Configuration.md) · [Performance](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Performance.md) · [Benchmarks](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/docs/Benchmarks.md) · [Producing](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Producing.md) · [Consuming](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Consuming.md) · [Share consumer](./docs/ShareConsumer.md) · [Transactions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Transactions.md) · [Admin](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Admin.md) |
| Operate | [Retries](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/RetryDetailed.md) · [Events](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/InstrumentationEvents.md) · [Client telemetry](./docs/ClientTelemetry.md) · [Custom logger](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/CustomLogger.md) |
| Log in | [OAuth](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/OAuth.md) · [Custom authentication](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/CustomAuthenticationMechanism.md) |
| Upgrade | [Migration guide](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/MigrationGuide-3-0-0.md) · [Changelog](./CHANGELOG.md) · [Pre-releases](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/PreReleases.md) |
| Protocol | [Supported Kafka requests and versions](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/KafkaCompatibility.md) |

## Versions and support

Security fixes are made on the current 3.x release line only. The [changelog](./CHANGELOG.md) lists what changed in each release.

- **Bugs and ideas:** open an [issue](https://github.com/Countly/kafkajs/issues/new/choose).
- **Security problems:** do not open an issue. Follow the [security policy](./SECURITY.md).

## Contributing

Pull requests are welcome. Start with the [contributing guide](./CONTRIBUTING.md) and the [development setup](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/DevelopmentEnvironment.md). Everyone who takes part follows the [code of conduct](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/.github/CODE_OF_CONDUCT.md).

## License and credits

MIT, with a part under Apache-2.0 (SPDX: `(MIT AND Apache-2.0)`). See [LICENSE](./LICENSE) for the MIT terms, and [NOTICE](./NOTICE) and [LICENSE-APACHE-2.0](./LICENSE-APACHE-2.0) for the code ported from Apache Kafka.

This project is a fork of [KafkaJS](https://github.com/tulios/kafkajs), copyright (c) 2018 Túlio Ornelas and the KafkaJS contributors, used under the MIT license. Thank you to everyone who built it. Countly's changes are copyright (c) 2026 Countly and released under the same license. KafkaJS's name, logo and website belong to the original project; this fork does not use the KafkaJS logo and is not affiliated with or endorsed by the KafkaJS maintainers.

Apache Kafka and Kafka are trademarks of The Apache Software Foundation. This project is not affiliated with or endorsed by the Apache Software Foundation.
