# Peer benchmark

Measures how fast one consumer process reads a topic with `@countly/kafkajs`, [`@platformatic/kafka`](https://github.com/platformatic/kafka) and [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript), all with the same settings and the same work per record.

The code here was written for this repository, under its [license](../../../LICENSE), and uses only the public npm API of each client. Nothing in this directory is part of the npm package.

## What you need

- Linux, and Node.js 22.22 or later, or 24.6 or later.
- A Kafka 4.0+ broker. The benchmark creates and deletes its own topics, with replication factor 1. Use a test broker, with its log in memory if the disk is slow.
- Java 17 or later with the Kafka client libraries, which are in the `libs` directory of every [Kafka release](https://kafka.apache.org/downloads).
- The broker and the load generator on another machine than the consumer.

## Install

The two other clients have their own manifest and lockfile here, so the package at the root of the repository does not depend on them. `@countly/kafkajs` is installed from a packed tarball, so the run measures the files that ship:

```sh
npm pack --pack-destination /tmp
cd scripts/benchmarks/peers
npm ci
npm install --no-save /tmp/countly-kafkajs-3.2.0.tgz countly-kafkajs-previous@npm:@countly/kafkajs@3.1.1
```

`countly-kafkajs-previous` is needed only for the `countly-previous` client.

## Run

Start the load generator next to the broker. Its port has no authentication, so keep it on a private network:

```sh
java -cp "$KAFKA_HOME/libs/*" LoadGenerator.java localhost:9092 7000
```

Then, on the consumer machine:

```sh
node run.js --broker kafka:9092 --generator kafka:7000 --workload small-records --out small.jsonl
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--workload` | | One of the workloads below |
| `--clients` | `countly,confluent-native,platformatic` | Comma-separated list, see below |
| `--rounds` | `8` | Runs per client |
| `--rate` | | Records per second in total, for the `paced` workloads |
| `--protocol` | `classic` | Group protocol, `classic` or `consumer` |
| `--out` | `results.jsonl` | One JSON line is added per run |
| `--quick` | off | One round of 10 seconds, to check the setup. Do not quote its figures |

| Workload | Value size | Work per call | Partitions handled at once | Load |
| --- | --- | --- | --: | --- |
| `small-records` | 256 B | Read each offset and length | 1 | Always behind |
| `parse-json` | 1 KiB | `JSON.parse` each value | 12 | Always behind |
| `bulk-sink` | 1 KiB | Wait 5 ms | 12 | Always behind |
| `large-records` | 100 KiB | Read each offset and length | 6 | Always behind |
| `paced-json` | 1 KiB | `JSON.parse` each value | 12 | `--rate`, 10 minutes |
| `paced-soak` | 256 B to 10 KiB | Wait 5 ms | 12 | `--rate`, 1 hour |

| Client | API |
| --- | --- |
| `countly` | `eachBatch` |
| `countly-control` | The same again. Its difference from `countly` is the noise of your setup |
| `countly-previous` | `eachBatch` of the earlier release |
| `confluent-compatible-32` | KafkaJS-compatible `eachBatch`, with its default of at most 32 records per call |
| `confluent-compatible-1000` | The same, with at most 1,000 records per call |
| `confluent-native` | `consume(1000, callback)` |
| `platformatic` | `consume()` with `batch: 1000` |

## How the comparison is kept fair

- Every client gets the settings in [`settings.js`](settings.js): fetch sizes, waits, timeouts and a commit of handled offsets every 5 seconds. Checksums are verified in all of them, although the two other clients leave that off by default.
- Each run has a new process, topic and group. The order of the clients changes every round.
- The load comes from the Kafka Java producer, never from a client under test.
- With a load that is always behind, the generator samples the backlog every 100 ms. A run in which a partition had none is reported as a problem, because its rate would be that of the producer.
- A run is also reported as a problem when records were never handled, when an offset past the last handled record was committed, or when the consumer did not close. `run.js` then exits with status 1.

## Reading the results

- Compare clients within a round, then take the median of those ratios. Report `worstTenSecondsPerSecond` beside `recordsPerSecond`.
- The `paced` workloads give every client the same rate. They compare CPU, memory, latency and lag, not throughput.
- `latencyMs` is the time from the producer's timestamp to the start of the handler, so the two machines need synchronized clocks.
- One broker without replication, TLS or disk latency is not a production cluster. Measure your own workload.

## Benchmarks of the other clients

Not used here: [`benchmarks/` of `@platformatic/kafka`](https://github.com/platformatic/kafka/tree/v2.24.0/benchmarks) and [`examples/performance/` of `@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript/tree/v1.11.1/examples/performance).
