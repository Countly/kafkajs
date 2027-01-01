# Performance

What changed in 3.2.0, what it gains, and how to tune a producer and a consumer. For a comparison with other Node.js clients, see the [benchmarks](Benchmarks.md). For one with `kafkajs` 2.2.4, see the [README](../README.md#performance).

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

All figures in this section are from Node.js 26.15.1, unless a line names another version. The comparisons are medians of the ratios of 12 paired rounds. Sending and reading were measured in separate runs. Less CPU and lower latency are better.

| Workload | Records per second | CPU per record | 99th percentile send latency |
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

What did not improve:

- **Memory when reading 1 KiB records on Node.js 24.** The highest resident memory was higher than with 3.1.1. Most of the difference went away with a [smaller young generation](#memory). The rest is not explained, and this was not a test for memory leaks in the consumer. On Node.js 26 it did not rise.
- **Loading the package** took about 5 ms less, 35 ms instead of 40 ms (median of 20 rounds). That is a small part of the time to the first message.

How it was measured: one Kafka 4.4.0 broker with replication factor 1 and its log in memory, client and broker on separate machines, one partition for sending and six for reading with `eachBatch`. Producers were idempotent with `acks: -1`, `linger: 0` and no compression, and checksums were on. A real cluster adds replication, disks, TLS and network distance, which this test did not cover. Measure your own workload.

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

Do not set `linger` for code that waits for each single `send()` before the next: every send then waits for the full `linger`. See [Accumulator](Producing.md#accumulator).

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

V8 keeps new objects in its young generation. Under a high load V8 can grow it, and the process then keeps more resident memory, even when the client holds no more data.

**Producer.** A long test on Node.js 26.15.1 compared settings of 3.2.0 only: 16 senders, 10 KiB records, one partition, three brokers with replication factor 3 and `min.insync.replicas` 2. Each case ran three times with 600,000 records per run, or 1,800,000 in the last row. The values are resident memory after a forced garbage collection, and the first column of them is the median of the last three readings of a run.

| `maxInFlightPerPartition` | At the end of each run, MiB | 30 s after disconnecting, MiB | Records per second |
| --- | --: | --: | --: |
| 1, the default | 144, 151, 148 | 94 to 101 | 822 to 1,033 |
| 5 | 161, 152, 162 | 100 to 110 | 1,409 to 1,924 |
| 5, with `--max-semi-space-size=16` | 139, 138, 125 | 93 to 106 | 1,691 to 1,876 |
| 5, three times as many records | 162, 164, 163 | 109 to 111 | 1,514 to 1,754 |

A limit of 5 used about 13 MiB more than 1, as medians. Sending three times as many records added at most a few MiB. Single readings during a run sometimes dropped to about 100 to 115 MiB, so compare several runs. These brokers and machines differ from those of the [results above](#results), so do not compare the rates.

**Consumer.** On Node.js 24, limiting the young generation removed most of the increase over 3.1.1 when reading 1 KiB records. The rest is not explained, and what the consumer holds over time was not tested.

If memory matters more to you than peak speed, limit the young generation:

```sh
node --max-semi-space-size=16 app.js
```

The value is in MiB. In the producer test above, the three runs with this limit had rates within the range of the three without it. That is one workload: a smaller young generation can mean more frequent garbage collection, so try it with your own load. The default depends on the memory limit of the process, so in a small container it can already be lower. See the [Node.js documentation](https://nodejs.org/docs/latest-v26.x/api/cli.html#--max-semi-space-sizesize-in-mib).

What the producer holds for waiting sends has its own limit, `bufferMemory`. See [Memory](Producing.md#memory) in the producing guide.
