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

Each figure in the two tables of this section is the median of 12 paired runs. Less CPU and lower latency are better.

| Workload | Node.js | Records per second | CPU per record | 99th percentile send latency |
| --- | --- | --: | --: | --: |
| Send 50 records of 10 KiB per call | 24 | +11% | −22% | −12% |
| Send 50 records of 10 KiB per call | 26 | +24% | −30% | −24% |
| Send 8 records of 100 KiB per call | 24 | +14% | −24% | −14% |
| Send 8 records of 100 KiB per call | 26 | +24% | −36% | −20% |
| Read 256-byte records | 24 | +21% | −24% | |
| Read 256-byte records | 26 | +39% | −41% | |
| Read 1 KiB records | 24 | +16% | −11% | |
| Read 1 KiB records | 26 | +27% | −22% | |

With 16 senders at once, each sending one 10 KiB record to the same partition and waiting for it, on Node.js 24:

| Setting | Records per second | Compared with 3.1.1 |
| --- | --: | --: |
| 3.1.1 | 2,467 | |
| 3.2.0, default | 2,529 | no clear change |
| 3.2.0, `maxInFlightPerPartition: 5` | 9,691 | 3.8 times |

What did not improve:

- **Memory when reading 1 KiB records on Node.js 24.** The highest resident memory rose from 273 to 320 MiB, 17% more. Most of the difference went away with a [smaller young generation](#memory). A remaining increase of about 5% is not explained, and this was not a test for memory leaks in the consumer. On Node.js 26 it did not rise.
- **Loading the package** took about 5 ms less, 37 ms instead of 42 ms on Node.js 24 (median of 20 rounds). That is a small part of the time to the first message.

How it was measured: Node.js 24.24.0 and 26.15.1, one Kafka 4.4.0 broker with replication factor 1 and its log in memory, client and broker on separate machines, one partition for sending and six for reading with `eachBatch`. Producers were idempotent with `acks: -1`, `linger: 0` and no compression, and checksums were on. A real cluster adds replication, disks, TLS and network distance, which this test did not cover. Measure your own workload.

## <a name="producer"></a> Tuning the producer

Work through these in order. The first matters most.

### <a name="batching"></a> 1. Send more records per call

Every `send()` has a fixed cost, so one call with an array of messages is much cheaper than one call for each message:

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

V8 keeps new objects in its young generation. Under a high load V8 can grow it, and the process then keeps more resident memory, even when the client holds no more data. For a producer with `maxInFlightPerPartition: 5`, a long test confirmed this: the client held no more data, and most of the memory was given back when idle. For the consumer, limiting the young generation removed most of the increase over 3.1.1, but a remaining increase of about 5% is not explained, and what the consumer holds over time was not tested.

| Case, on Node.js 24 | Default | With `--max-semi-space-size=16` |
| --- | --- | --- |
| Producer with `maxInFlightPerPartition: 5`, long run | 201 to 238 MiB | 144 to 147 MiB |
| Consumer reading 1 KiB records | 319 MiB | 202 MiB |

If memory matters more to you than peak speed, limit the young generation:

```sh
node --max-semi-space-size=16 app.js
```

The value is in MiB. In the producer test above it did not lower throughput, but a smaller young generation can mean more frequent garbage collection, so try it with your own load. The default depends on the memory limit of the process, so in a small container it can already be lower. See the [Node.js documentation](https://nodejs.org/docs/latest-v24.x/api/cli.html#--max-semi-space-sizesize-in-mib).

What the producer holds for waiting sends has its own limit, `bufferMemory`. See [Memory](Producing.md#memory) in the producing guide.
