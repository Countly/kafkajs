# Performance

What changed in 3.2.0, what it gains, and how to tune a producer and a consumer. For a comparison with other Node.js clients, see the [benchmarks](Benchmarks.md). For one with `kafkajs` 2.2.4, see the [upgrade comparison](Benchmarks.md#upgrade).

- [What 3.2.0 improves](#improvements)
- [3.2.0 compared with 3.1.1](#results)
- [Tuning the producer](#producer)
- [Tuning the consumer](#consumer)
- [Memory](#memory)

## <a name="improvements"></a> What 3.2.0 improves

You get the first four by upgrading. Only the last one needs a setting.

| Change | Who gains |
| --- | --- |
| An uncompressed Produce request of version 11 to 13 is written into one buffer of its exact size, so its record batches are no longer copied into the request. | Producers that send without compression, most with large batches |
| The records of a fetched batch are decoded in place, in plain JavaScript, without a buffer view and a decoder for each record. | Every consumer, most with small records |
| The CRC32C checksum of record batches uses Node's own `zlib.crc32c` where it exists. Other versions keep the JavaScript implementation. | Producers and consumers on Node.js 26.14 or later |
| The client telemetry and SASL modules load on first use. | Clients that use neither: they start slightly faster |
| `maxInFlightPerPartition` lets an idempotent producer have up to 5 batches of one partition unacknowledged. The default of 1 sends as before. | Producers with [overlapping sends to one partition](#in-flight), when you turn it on |

## <a name="results"></a> 3.2.0 compared with 3.1.1

All figures in this section are from Node.js 26.15.1. The first table, and the comparisons in the second, are medians of the ratios of 12 paired rounds. Loading and [memory](#memory) come from separate tests, with other numbers of runs. Sending and reading were measured in separate runs, and reading used a preloaded backlog. Less CPU and less time per send are better.

| Workload | Records per second | CPU per record | 99th percentile time per send |
| --- | --: | --: | --: |
| Send 50 records of 10 KiB per call | +22% | −34% | −17% |
| Send 8 records of 100 KiB per call | +30% | −37% | −26% |
| Read 256-byte records | +39% | −41% | |
| Read 1 KiB records | +27% | −22% | |

With 16 senders at once, each sending one 10 KiB record to the same partition and waiting for it:

| Setting | Records per second | Compared with 3.1.1 |
| --- | --: | --: |
| 3.1.1 | 1,297 | |
| 3.2.0, default | 1,343 | no clear change: faster in 9 of 12 rounds |
| 3.2.0, `maxInFlightPerPartition: 5` | 5,698 | 4.3 times |

What did not improve: **memory when reading 1 KiB records with a smaller young generation**. With `--max-semi-space-size=16`, 3.2.0 used about 4% more than 3.1.1, and with the default settings it used less (medians of six runs per version and setting). See [Memory](#memory). This was not a test for memory leaks in the consumer.

Loading the package took 35 ms instead of 40 ms, as the median of 20 rounds of a separate test. That is a small part of the time to the first message.

How sending and reading were measured: packages built from source before the release, one Kafka 4.4.0 broker with replication factor 1 and its log in memory, client and broker on separate machines, one partition for sending and six for reading with `eachBatch`. Producers were idempotent with `acks: -1`, `linger: 0` and no compression, and checksums were on. Sizes are those of the record values, without the framing that Kafka adds. When sending, each record also had a key of 8 bytes. A real cluster adds replication, disks, TLS and network distance, which this test did not cover. Measure your own workload.

## <a name="producer"></a> Tuning the producer

Work through these in order. The first matters most.

### <a name="batching"></a> 1. Send more records per call

Every `send()` call has its own overhead, and an array of messages shares it:

```javascript
await producer.send({ topic: 'events', messages: manyMessages })
```

If your records arrive one at a time, collect them for a moment, or start several sends and wait for them together. See [the cost of one `send()` call](Producing.md#send-cost).

### <a name="batch-size"></a> 2. Raise `batchSize`, and use `linger` with care

| Option | Default | When to change it |
| --- | --- | --- |
| `batchSize` | `16384` bytes per partition | Raise it, for example to `65536` or more, when a busy partition cannot keep up. Raise `bufferMemory` with it |
| `linger` | `0` ms | Set a few milliseconds when many independent callers send to the same partitions and you want fewer, larger requests |

Do not set `linger` for code that waits for each single `send()` before the next: a small send that leaves its batch partly full can then wait up to `linger` before it goes out. A batch that reaches `batchSize` does not wait for it. See [Accumulator](Producing.md#accumulator).

### <a name="in-flight"></a> 3. Raise `maxInFlightPerPartition` for overlapping sends

By default an idempotent producer waits for the answer to one batch of a partition before it sends the next. With a slow round trip, that limits a busy partition. `maxInFlightPerPartition` raises the limit, and records are still written once and in order:

```javascript
const producer = kafka.producer({ maxInFlightPerPartition: 5 })
```

| Your application | Does it help? |
| --- | --- |
| Many callers send to one partition at the same time and fill its batches | Yes |
| It starts many sends without waiting for each one | Yes, once the sends fill batches |
| It waits for each `send()` before the next, even with large arrays | No. Only one batch of the partition is ever on its way |
| The load is spread over many partitions that are not busy | Little or nothing |

A batch that is not full still waits while an earlier batch of its partition is unanswered. If your sends overlap but stay far below `batchSize`, the option changes little.

The rules:

- It is an integer from 1 to 5, and the default is 1.
- Above 1, the producer must be idempotent and must not have a `transactionalId`. `maxInFlightRequests` must be between the value you choose and 5, not `null`. Otherwise `kafka.producer()` throws.
- It uses more memory under load. See [Memory](#memory).

More partitions also raise the total, because batches of different partitions are sent at the same time. See [Batches in flight per partition](Producing.md#partition-throughput).

## <a name="consumer"></a> Tuning the consumer

- **Keep `checkCrcs: true`**, the default. It finds records that were damaged on the way or on disk. Turning it off saves CPU but lets damaged data reach your handler.
- **Use Node.js 26.14 or later if checksums cost you CPU.** The client then uses the built-in `zlib.crc32c`, with nothing to set. It is native code, but whether it also uses the processor's CRC instructions depends on how your Node.js binary was built. To see if your version has it, run `node -p "typeof require('node:zlib').crc32c"`, which prints `function`.
- **Use `eachBatch` or `partitionsConsumedConcurrently`** when your handler, and not the client, is the slow part. See [Consuming](Consuming.md).

## <a name="memory"></a> Memory

V8 keeps new objects in its young generation. Under a high load V8 can grow it, and the process can then keep more resident memory, even when the client holds no more data. How much depends on the Node.js version, the load and the size of the young generation, so measure it with the version and settings you run.

### Producer

A long test on Node.js 26.15.1 compared settings of 3.2.0 only, not 3.1.1. It was set up with the same package as the sending and loading tests, built from commit `c3215918c`. See [how the builds were recorded](Benchmarks.md#method). The test used 16 senders, records with 10 KiB values and no key, one partition, three brokers with replication factor 3 and `min.insync.replicas` 2. Each case ran three times with 600,000 records per run, or 1,800,000 in the last row. Resident memory was read after forced garbage collections, so these are not peaks.

| `maxInFlightPerPartition` | Late in each run, MiB | 30 s after disconnecting, MiB | Records per second within a cycle |
| --- | --: | --: | --: |
| 1, the default | 144, 151, 148 | 93.5 to 101.0 | 822 to 1,033 |
| 5 | 161, 152, 162 | 99.5 to 109.5 | 1,409 to 1,924 |
| 5, with `--max-semi-space-size=16` | 139, 138, 125 | 93.0 to 106.2 | 1,691 to 1,876 |
| 5, three times as many records | 162, 164, 163 | 108.8 to 110.5 | 1,514 to 1,754 |

- Each run sent its records in cycles of 20,000, with forced garbage collections, a check and a memory reading after each cycle. "Late in each run" is the median of the last three readings of that run. Some single readings were far lower than the rest.
- The rate of a run is the median rate of its cycles, without the time between them. The column shows the lowest and highest of the three runs. It is not the rate of a whole run.
- The median of the three runs was 148 MiB with a limit of 1 and 161 MiB with 5, about 13 MiB more.
- These brokers and machines differ from those of the [results above](#results), so do not compare the rates.

### Consumer

A separate test on Node.js 26.15.1 read records with 1 KiB values and no key from a preloaded backlog, six runs for each version and setting. The values are medians of the highest resident memory of the process, including its warm-up.

| Version | Default, MiB | With `--max-semi-space-size=16`, MiB |
| --- | --: | --: |
| 3.1.1 | 248 | 197 |
| 3.2.0 | 241 | 206 |

- With the default, every 3.2.0 run used less than every 3.1.1 run. With the limit, every 3.2.0 run used more, and its median was about 4% higher. The reason is not known.
- In each round the default ran before the limit, and the order of the versions alternated.
- All measurements were saved before the test program ended with an error, a closed connection, while it cleaned up.

What the consumer holds over time was not tested.

### Limit the young generation

If memory matters more to you than peak speed:

```sh
node --max-semi-space-size=16 app.js
```

The value is in MiB. In the producer test above, the three runs with this limit had cycle rates within the range of the three without it. Three runs cannot show that the limit costs nothing: a smaller young generation can mean more frequent garbage collection, so try it with your own load. The default depends on the memory limit of the process, so in a small container it can already be lower. See the [Node.js documentation](https://nodejs.org/docs/latest-v26.x/api/cli.html#--max-semi-space-sizesize-in-mib).

### Waiting sends

What the producer holds for waiting sends has its own limit, `bufferMemory`. See [Memory](Producing.md#memory) in the producing guide.
