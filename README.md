# @countly/kafkajs

A pure-JavaScript [Apache Kafka](https://kafka.apache.org/) client for Node.js, maintained by [Countly](https://github.com/Countly) as a standalone continuation of [KafkaJS](https://github.com/tulios/kafkajs) 2.2.4.

- **Drop-in for KafkaJS users**: preserved API plus documented semantic differences. `eachMessage`/`eachBatch`, pause/resume, instrumentation events and error classes remain available; see the [migration guide](./docs/MigrationGuide-3-0-0.md).
- **Targets current infrastructure**: Apache Kafka **4.0–4.4** (KRaft) and Node.js **22+**. Older brokers and runtimes are not supported.
- **Zero required runtime dependencies** (one optional native dependency, `lz4-napi`, enables LZ4 compression), CommonJS entry point plus an ES module entry.

> **Status**: 3.0.0 is released through release candidates on the `next` dist-tag; see [Pre-releases](./docs/PreReleases.md) and the [CHANGELOG](./CHANGELOG.md) for the current version.

## Features

- Producer, with idempotent and transactional modes
- Consumer groups with pause, resume and seek
- Message headers
- GZIP, Snappy, LZ4 and ZSTD compression built in (LZ4 needs the optional `lz4-napi` dependency); registered codecs take precedence
- PLAINTEXT, SSL and SASL_SSL connections
- SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, AWS IAM and GSSAPI (optional `kerberos` peer)
- OAuth bearer token helpers and recipes ([OAuth.md](docs/OAuth.md))
- Admin client, including describeShareGroups, listShareGroupOffsets, alterShareGroupOffsets and deleteShareGroupOffsets for Kafka 4.2+; share-group deletion uses deleteGroups
- [Share groups (Kafka 4.2+)](docs/ShareConsumer.md) with compact acknowledgement outcomes, offset-reset recipes and explicit API boundaries.
- Opt-in [broker client telemetry](docs/ClientTelemetry.md) with independent per-client IDs and bounded numeric snapshots.

## Getting started

```sh
npm install @countly/kafkajs
```

Release candidates are published on the `next` dist-tag. Until 3.0.0 is released, `latest` may also point at a release candidate. Install release candidates by exact version.

```javascript
const { Kafka } = require('@countly/kafkajs')
// or: import { Kafka } from '@countly/kafkajs'

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
})

const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'test-group' })

const run = async () => {
  await producer.connect()
  await producer.send({
    topic: 'test-topic',
    messages: [{ value: 'Hello Kafka user!' }],
  })

  await consumer.connect()
  await consumer.subscribe({ topic: 'test-topic', fromBeginning: true })

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log({ partition, offset: message.offset, value: message.value.toString() })
    },
  })
}

run().catch(console.error)
```

Documentation lives in the [`docs/`](./docs) folder of this repository:
[Getting Started](./docs/GettingStarted.md) · [Configuration](./docs/Configuration.md) · [Producing](./docs/Producing.md) · [Consuming](./docs/Consuming.md) · [Admin](./docs/Admin.md) · [Instrumentation events](./docs/InstrumentationEvents.md) · [Transactions](./docs/Transactions.md).

Compression is selected per `send()` or `sendBatch()` call; there is no producer-level default. An omitted codec sends uncompressed, and setting a codec on one send does not change later sends. See [compression](./docs/Producing.md#compression).

On Kafka 4.4 or newer, [`admin.unregisterController({ controllerId })`](./docs/Admin.md#unregister-a-controller) removes a controller registration, and [`metadataClusterCheck`](./docs/Configuration.md#metadata-recovery) controls whether reconnects name the expected cluster and node.

[`bootstrapResolveTimeout`](./docs/Configuration.md#bootstrapresolvetimeout) optionally waits for bootstrap DNS readiness before the first connection.

## Migrating from `kafkajs`

Replace the package name for the preserved API plus documented semantic differences. Read the [migration guide](./docs/MigrationGuide-3-0-0.md) for the changed defaults and behavior, its [performance comparison with kafkajs 2.2.4](./docs/MigrationGuide-3-0-0.md#performance-compared-with-kafkajs-224) and [tested scale](./docs/MigrationGuide-3-0-0.md#tested-scale), and the [CHANGELOG](./CHANGELOG.md) for release details.

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) and [docs/DevelopmentEnvironment.md](./docs/DevelopmentEnvironment.md). Bugs and feature requests go to the [issue tracker](https://github.com/Countly/kafkajs/issues). Security reports: see [SECURITY.md](./SECURITY.md).

## License

MIT, with a part under Apache-2.0 (SPDX: `(MIT AND Apache-2.0)`). See [LICENSE](./LICENSE) for the MIT terms, and [NOTICE](./NOTICE) and [LICENSE-APACHE-2.0](./LICENSE-APACHE-2.0) for the code ported from Apache Kafka.

This project is a fork of KafkaJS, copyright (c) 2018 Túlio Ornelas and the KafkaJS contributors, used under the MIT license. Countly's changes are copyright (c) 2026 Countly and released under the same license. KafkaJS's name, logo and website belong to the original project; this fork does not use the KafkaJS logo and is not affiliated with or endorsed by the KafkaJS maintainers.

Apache Kafka and Kafka are trademarks of The Apache Software Foundation. This project is not affiliated with or endorsed by the Apache Software Foundation.
