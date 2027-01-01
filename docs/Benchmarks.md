# Benchmarks

How `@countly/kafkajs` 3.2.0 compares with 3.1.1, `@platformatic/kafka` 2.24.0, `@confluentinc/kafka-javascript` 1.11.1 and the original `kafkajs` 2.2.4, including where it is slower. To tune your own application, see the [performance guide](Performance.md).

- [Summary](#summary)
- [Reading with a constant backlog](#backlog)
- [Catching up, steady rates and a one-hour run](#steady)
- [Broker and application faults](#faults)
- [Sending](#sending)
- [Loading and first message](#startup)
- [Upgrading from kafkajs 2.2.4](#upgrade)
- [How it was measured](#method)
- [Limits](#limits)
- [Run it yourself](#run)

## <a name="summary"></a> Summary

`eachBatch` hands you the eligible records of one partition fetch together, without a separate limit on their number.

- On Node.js 26, one process handled 893,012 records of 256 bytes per second from a constant backlog, with a median of 3,824 records per callback at 1 MiB per partition.
- On backlogs of 256-byte and 1 KiB records, the rate on Node.js 26 was 3.3 to 8.4 times that of Confluent with the same fetch sizes and Confluent's default fetch queue pause. In a separate test on Node.js 24, with that pause cut to 10 ms, it was 2.0 to 5.1 times the rate of the native API, and 2.5 to 9.7 times that of the compatible API.
- It passed 45 of 45 fault trials on three brokers, 27 on Node.js 24 and 18 on Node.js 26, the same as Confluent. Platformatic passed 37 with its default settings and 45 with `recoverFetchErrors: true`.
- Platformatic had the highest median rate in every small-record backlog test, and Confluent with 100 KiB records. For JSON parsing, the difference between Platformatic and Countly is within the noise of the test.

| Question | Answer |
| --- | --- |
| Reading 256-byte and 1 KiB records from a backlog | 3.3 to 8.4 times as many records per second as Confluent with its default `fetch.queue.backoff.ms` of 1,000. **Platformatic had the highest medians**: Countly reached 74% of its rate at 256 bytes, 65% with a 5 ms wait and 96% with JSON parsing, which is within the noise |
| Reading 100 KiB records | **Countly had the lowest median of the three packages**: 62% to 63% of Confluent and 86% of Platformatic, with more CPU per record than both |
| Catching up after falling behind | On Node.js 24, Countly and Platformatic needed at most 10 seconds for a 10-second backlog. Confluent needed 40 seconds or more with its default `fetch.queue.backoff.ms` of 1,000. With 10, its native API and its compatible API with 1,000 records per batch needed at most 10 seconds; 32 per batch was not tried |
| Faults | Countly passed all 45 trials. So did Confluent, and Platformatic with `recoverFetchErrors: true`. With its default settings, Platformatic passed 37 |
| Sending | **Both other clients were faster**, in every test |
| Compared with 3.1.1 | 13% to 25% faster with a constant backlog. On Node.js 24, reading 1 KiB records from a preloaded backlog used [more memory](Performance.md#results) |

No client lost a record in any fault trial.

The names in the tables:

| Name | What it is |
| --- | --- |
| Countly | `eachBatch` of `@countly/kafkajs` |
| Platformatic | `consume()` of `@platformatic/kafka` with `batch: 1000`, and manual commits |
| Confluent compatible, 32 and 1,000 | `eachBatch` of the KafkaJS-compatible API of `@confluentinc/kafka-javascript`, with its default limit of 32 records per batch and with 1,000 |
| Confluent native | `consume(1000)` of the same package's native API |

The constant-backlog tables and the steady rate are from Node.js 26.15.1. Every other section names its Node.js version, so compare numbers only within one table.

## <a name="backlog"></a> Reading with a constant backlog

A separate producer kept unread records in every partition, so the consumer was always the limit. Each run warmed up for 30 seconds and was then measured for 2 minutes. Handled offsets were committed every 5 seconds. Node.js 26.15.1, except where a test names Node.js 24.

![Bar chart, Node.js 26. Countly 3.2.0 reads 893,000 records of 256 bytes per second, Platformatic 1,139,000, Confluent compatible 127,000 and Confluent native 105,000. For 1 KiB records the rates are 241,000, 250,000, 73,000 and 72,000.](./assets/bench-consume-small.svg)

![Bar chart, Node.js 24. With a 5 ms wait per batch, Countly 3.2.0 reads 337,000 records of 1 KiB per second, Platformatic 562,000 and Confluent 43,000 to 87,000. Countly and Platformatic clear a 10-second backlog within 10 seconds, Confluent compatible in 40 to 90, and Confluent native not within 180.](./assets/bench-sustained-batch.svg)

### Records per second

Median of 8 runs, except Platformatic with 256 B: 7 runs, because [one was left out](#excluded).

| Workload | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 256 B, read each record, 1 partition at a time | 893k | 695k | 1,139k | 127k | 128k | 105k |
| 1 KiB, `JSON.parse` each record, 12 at a time | 241k | 212k | 250k | 73k | 73k | 72k |
| 1 KiB, wait 5 ms per batch, 12 at a time | 334k | 297k | 510k | 41k | 89k | 70k |
| 100 KiB, read each length, 6 at a time | 6.3k | 5.1k | 7.4k | 10.1k | 9.8k | 10.0k |

### Countly 3.2.0 divided by the other client

Median of the ratios of the paired rounds, so a value can differ a little from dividing two medians. There are 8 pairs, except 7 for Platformatic with 256 B. A rate above 1 and a CPU value below 1 are better for Countly. Countly 3.2.0 against itself gave 0.99 to 1.02 for the rate: in these backlog tests, treat differences of less than about 5% as noise. These are medians, and single rounds varied more: from 0.91 to 1.20. For JSON parsing, the rate of Countly divided by that of Platformatic had a median of 0.96, with single rounds from 0.91 to 1.02, which is within the noise.

| Workload | Measure | 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --- | --: | --: | --: | --: | --: |
| 256 B | Rate | 1.25 | 0.74 | 7.1 | 6.9 | 8.4 |
| 1 KiB, parse | Rate | 1.14 | 0.96 | 3.3 | 3.3 | 3.4 |
| 1 KiB, 5 ms wait | Rate | 1.13 | 0.65 | 8.2 | 3.8 | 4.8 |
| 100 KiB | Rate | 1.24 | 0.86 | 0.62 | 0.63 | 0.62 |
| 256 B | CPU per record | 0.76 | 1.11 | 0.15 | 0.15 | 0.30 |
| 1 KiB, parse | CPU per record | 0.86 | 0.80 | 0.27 | 0.28 | 0.45 |
| 1 KiB, 5 ms wait | CPU per record | 0.94 | 1.16 | 0.25 | 0.26 | 0.47 |
| 100 KiB | CPU per record | 0.86 | 1.58 | 2.50 | 2.49 | 2.82 |

On Node.js 24, the same 1 KiB parse test with Kafka's new consumer group protocol (4 rounds) gave about the same rates as the classic protocol did on that version: 246k for Countly, 301k for Platformatic, and 74k, 77k and 72k for Confluent.

### Highest memory of the process, MiB

Each value is the median, over the runs, of the highest resident memory of a run.

| Workload | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 256 B | 408 | 413 | 276 | 3,226 | 3,039 | 158 |
| 1 KiB, parse | 278 | 302 | 304 | 670 | 675 | 216 |
| 1 KiB, 5 ms wait | 265 | 285 | 282 | 677 | 895 | 271 |
| 100 KiB | 200 | 197 | 194 | 209 | 210 | 196 |

The high memory of the Confluent compatible API belongs to a backlog of small records. At a steady 57,600 records per second its memory was close to that of Countly. The Confluent native API used less memory than Countly, or about the same.

### Longest gap between two handler calls of one partition, ms

Each value is the median, over the runs, of the longest gap in a run.

| Workload | Countly 3.2.0 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: |
| 256 B | 289 | 85 | 15,405 | 13,795 | 1,135 |
| 1 KiB, parse | 405 | 104 | 1,162 | 1,262 | 814 |
| 1 KiB, 5 ms wait | 271 | 67 | 1,413 | 1,746 | 734 |
| 100 KiB | 118 | 51 | 81 | 69 | 75 |

These runs had no faults. In the 256 B test, where the handler does no I/O, the Confluent compatible API also blocked the event loop: the longest block of a run had a median of 13 to 15 seconds.

### Confluent with a shorter fetch pause

When its local queue is full, the library under both Confluent APIs waits `fetch.queue.backoff.ms` before it fetches again, 1,000 ms by default. We tried 10 ms in 3 paired rounds on Node.js 24:

| Workload, API | Records per second, 1,000 ms → 10 ms | Longest partition gap, 1,000 ms → 10 ms | Countly rate divided by the 10 ms rate |
| --- | --: | --: | --: |
| 256 B, native | 108k → 192k | 1.1 s → 13.0 s | 5.1 |
| 1 KiB parse, native | 71k → 118k | 0.8 s → 21.1 s | 2.0 |
| 1 KiB 5 ms wait, native | 70k → 88k | 0.7 s → 36.9 s | 3.6 |
| 256 B, compatible (32 and 1,000) | 133k → 101k | about 9 s → 22 s | 9.3 and 9.7 |
| 1 KiB parse, compatible (32 and 1,000) | 75k → 93k | about 1.4 s, unchanged | 2.5 |
| 1 KiB 5 ms wait, compatible, 32 | 42k → 40k | 1.3 s → 1.4 s | 8.0 |
| 1 KiB 5 ms wait, compatible, 1,000 | 82k → 111k | 1.6 s → 1.5 s | 2.8 |

So the default explains part of the difference on small records, not all of it. Other values were not tried.

## <a name="steady"></a> Catching up, steady rates and a one-hour run

### Starting 10 seconds late

25,000 records per second of 256 B to 10 KiB kept arriving, and about 250,000 were waiting when the consumer started. Two rounds, Node.js 24, 3 minutes each.

| Client | Backlog cleared after | Highest memory, MiB |
| --- | --: | --: |
| Countly 3.2.0 | at most 10 s, twice | 217 and 222 |
| Platformatic | at most 10 s, twice | 291 and 303 |
| Confluent compatible, 1,000 | 40 s and 50 s | 539 and 568 |
| Confluent compatible, 32 | 80 s and 90 s | 538 and 550 |
| Confluent native | not within 180 s, twice | 344 and 371 |
| Confluent compatible, 1,000, 10 ms fetch pause | at most 10 s, twice | 534 and 529 |
| Confluent native, 10 ms fetch pause | at most 10 s, twice | 245 and 260 |

The lag was sampled every 10 seconds, so "at most 10 s" is as exact as this test gets.

### Steady rate for 10 minutes

1 KiB records, 2 rounds on Node.js 26.15.1. Every client held 36,000 and 57,600 records per second with no skipped or repeated record and no gap over 1 second. At 57,600 per second, as medians of the two runs:

| Measure | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 99th percentile from producer to handler, ms | 9 | 9 | 9 | 25 | 26 | 12 |
| CPU per record, µs | 8.5 | 9.0 | 5.8 | 13.7 | 13.6 | 8.9 |
| Highest memory, MiB | 240 | 245 | 177 | 230 | 234 | 130 |

### One hour

25,000 records per second of 256 B to 10 KiB with a 5 ms wait per batch. One run per client, Node.js 24.

| Client | Records per second | 99th percentile latency, ms | CPU per record, µs | Memory after 10 and 60 minutes, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0 | 25,000 | 19 | 24.0 | 212 → 230 |
| Countly 3.1.1 | 25,000 | 20 | 30.2 | 215 → 238 |
| Platformatic | 25,000 | 10 | 9.6 | 293 → 305 |
| Confluent compatible, 32 | 25,000 | 17 | 13.5 | 261 → 308 |
| Confluent compatible, 1,000 | 25,000 | 19 | 17.5 | 271 → 308 |
| Confluent native | 22,830 | 51,709 | 15.8 | 358 → 362 |

- **Countly used the most CPU of the three packages here**, 2.5 times as much as Platformatic.
- Memory levelled off for every client.
- The Confluent native run started 3 seconds behind and never caught up. 7.3 million records passed the topic's retention of about 50 seconds before it read them. That is not a loss by the library. A second full hour that started without a delay kept up and skipped nothing.

### A slow handler

One pause of 45 seconds about every 100 seconds in each partition, for 15 minutes, 3 rounds on Node.js 24: no client skipped or repeated a record, and none was removed from its group.

## <a name="faults"></a> Broker and application faults

Three brokers, replication factor 3, `min.insync.replicas` 2, 15,000 records of 1 KiB per second. Five trials of each fault per client, three on Node.js 24 and two on Node.js 26: 315 trials in all. The totals below count both versions together: 27 trials on Node.js 24 and 18 on Node.js 26 per configuration. A trial passed when every acknowledged record was handled, no offset was committed past the first unhandled record, and every partition was read again within 60 seconds without a restart by hand.

![Bar chart. Countly 3.2.0, both Confluent APIs and Platformatic with recovery turned on passed 45 of 45 fault trials, 27 on Node.js 24 and 18 on Node.js 26. Platformatic with default settings passed 37. Loading the package takes 37 ms for Countly 3.2.0, 96 ms for Platformatic and 20 ms for Confluent.](./assets/bench-faults-and-startup.svg)

| Fault | Countly 3.2.0 | Countly 3.1.1 | Platformatic, default | Platformatic, `recoverFetchErrors: true` | Confluent, all three |
| --- | --: | --: | --: | --: | --: |
| Kill the leader of a partition | 5/5 | 5/5 | **2/5** | 5/5 | 5/5 each |
| Restart the brokers one by one | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| All brokers down for 30 s | 5/5 | 5/5 | **0/5** | 5/5 | 5/5 each |
| Client network cut for 10 s | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| Client network cut for 60 s | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| A second member joins and is killed | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| The handler throws in the middle of a batch | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| Disconnect while batches are handled | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| The handler hangs past the maximum poll interval | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 each |
| **Total** | **45/45** | **45/45** | **37/45** | **45/45** | **45/45 each** |

In the 8 failed trials, the stream of Platformatic ended after four failed fetches and the application would have had to start it again. Its records stayed in Kafka, uncommitted: they were not lost.

What a passed trial can still cost, as medians:

| Measure | Countly 3.2.0 | Countly 3.1.1 | Platformatic, default | Platformatic, recovery on | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: | --: |
| All brokers down: reading again after they return, s | 17.1 | 16.6 | never | 14.8 | 45.4 | 45.3 | 45.2 |
| All brokers down: records handled twice | 0 | 0 | 0 | 0 | 38,865 | 39,768 | 39,975 |
| 60 s network cut: reading again, s | 10.9 | 5.6 | 6.1 | 6.1 | 11.8 | 11.3 | 15.2 |
| 60 s network cut: records handled twice | 60,276 | 60,168 | 7,968 | 0 | 62,448 | 62,656 | 62,520 |
| Member killed: records handled twice | 17,730 | 17,812 | 33,618 | 33,849 | 37,080 | 37,077 | 37,140 |

- With all brokers down, the Countly consumer stopped with an error and **restarted itself** in all 5 trials. You do not have to act, but your application sees a [`CRASH` event](InstrumentationEvents.md#consumer).
- Every client can hand a record to your handler twice after a fault. Make handlers safe to repeat.
- For Confluent native and Platformatic, the test program itself repeated a batch whose handler threw. The libraries leave that to you.

## <a name="sending"></a> Sending

These numbers come from a separate benchmark with other machines, so do not compare them with the reading tables. One producer, one partition, idempotent, `acks: -1`, `linger: 0` and no compression. Median of 12 paired rounds.

![Bar chart of batched sending on Node.js 24. 10 KiB records: Countly 3.2.0 sends 24,328 per second, Platformatic 31,320, Confluent compatible 29,098 and Confluent native 30,502. 100 KiB records: 2,548, 3,264, 3,805 and 3,608.](./assets/bench-produce-batched.svg)

![Bar chart of 16 senders to one partition on Node.js 24. Countly 3.2.0 sends 9,691 records per second with 5 batches in flight and 2,529 by default, Platformatic 14,838, Confluent compatible 24,576 and Confluent native 26,109.](./assets/bench-produce-concurrent.svg)

### 10 KiB records, 50 per send

| Client | Node.js | Records per second | CPU per record, µs | 99th percentile latency, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: | --: |
| Countly 3.2.0 | 24 | 24,328 | 40.95 | 3.92 | 219 |
| Countly 3.1.1 | 24 | 19,773 | 57.66 | 5.25 | 229 |
| Platformatic | 24 | 31,320 | 27.77 | 3.01 | 168 |
| Confluent compatible | 24 | 29,098 | 24.77 | 2.27 | 83 |
| Confluent native | 24 | 30,502 | 22.97 | 2.24 | 75 |
| Countly 3.2.0 | 26 | 24,641 | 39.53 | 3.82 | 187 |
| Countly 3.1.1 | 26 | 19,767 | 58.24 | 4.91 | 184 |
| Platformatic | 26 | 30,239 | 29.79 | 3.23 | 166 |

### 100 KiB records, 8 per send

| Client | Node.js | Records per second | CPU per record, µs | 99th percentile latency, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: | --: |
| Countly 3.2.0 | 24 | 2,548 | 411.56 | 5.14 | 169 |
| Countly 3.1.1 | 24 | 2,327 | 555.32 | 5.93 | 179 |
| Platformatic | 24 | 3,264 | 206.54 | 4.55 | 164 |
| Confluent compatible | 24 | 3,805 | 95.35 | 3.27 | 76 |
| Confluent native | 24 | 3,608 | 92.16 | 3.78 | 74 |
| Countly 3.2.0 | 26 | 2,910 | 343.62 | 4.71 | 170 |
| Countly 3.1.1 | 26 | 2,333 | 536.05 | 5.74 | 176 |
| Platformatic | 26 | 3,235 | 197.71 | 4.45 | 163 |

### 16 senders to one partition, one 10 KiB record per send

Node.js 24 only.

| Client | Records per second | CPU per record, µs | 99th percentile latency, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0, `maxInFlightPerPartition: 5` | 9,691 | 119.22 | 5.05 | 266 |
| Countly 3.2.0, default | 2,529 | 173.16 | 11.02 | 243 |
| Countly 3.1.1 | 2,467 | 209.93 | 11.28 | 253 |
| Platformatic | 14,838 | 42.42 | 2.51 | 199 |
| Confluent compatible | 24,576 | 55.61 | 1.31 | 187 |
| Confluent native | 26,109 | 49.63 | 1.20 | 105 |

[`maxInFlightPerPartition: 5`](Performance.md#in-flight) gave 3.84 times the rate of 3.1.1 and 3.55 times that of the 3.2.0 default. It is off by default, and it does not help a producer that waits for each batch before it sends the next. This is the workload with the largest distance to the other clients: with the option, Countly reached 61% of Platformatic and 38% to 39% of Confluent, and without it 11% to 17%.

Confluent was not measured for sending on Node.js 26.

## <a name="startup"></a> Loading and first message

Milliseconds, median of 20 new processes. The times to the first message include loading the package. Each cell has Node.js 24 first and Node.js 26 second.

| Client | `require()` | First acknowledged send | First record read |
| --- | --: | --: | --: |
| Countly 3.2.0 | 37 / 36 | 151 / 148 | 204 / 194 |
| Countly 3.1.1 | 42 / 41 | 157 / 153 | 208 / 203 |
| Platformatic | 96 / 84 | 122 / 109 | 138 / 127 |
| Confluent compatible | 20 / 20 | 185 / 182 | 292 / 292 |
| Confluent native | 20 / 20 | 80 / 80 | 198 / 199 |

Countly loads faster than Platformatic, but Platformatic is faster to the first message. Confluent loads fastest.

## <a name="upgrade"></a> Upgrading from kafkajs 2.2.4

**3.2.0 has not been measured against 2.2.4.** The chart shows two separate tests, on different machines and with different workloads: 2.2.4 against 3.0.0, and 3.1.1 against 3.2.0. Do not add or multiply their results.

![Bar chart. From kafkajs 2.2.4 to Countly 3.0.0: sending batches gains 29 to 30 percent, sending one message at a time loses 10 percent, reading 200-byte messages gains 53 to 55 percent and reading 1 KiB messages loses 8 percent. From 3.1.1 to 3.2.0: sending batches gains 11 to 14 percent and reading gains 16 to 21 percent.](./assets/bench-upgrade-224-to-320.svg)

| Workload | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.0.0 | Difference |
| --- | --: | --: | --: |
| Send 200-byte messages, 500 per send | 206,942/s | 268,710/s | +30% |
| Send 1 KiB messages, 500 per send | 90,714/s | 116,715/s | +29% |
| Send one message, wait, send the next | 2,233/s | 1,999/s | −10% |
| Read 200-byte messages | 475,444/s | 739,003/s | +55% |
| Read 200-byte messages, LZ4 | 466,809/s | 714,775/s | +53% |
| Read 1 KiB messages | 392,747/s | 360,110/s | −8% |

Measured on 22 December 2026 on one GitHub-hosted machine with Node.js 24.24.0 and three Kafka 4.4.0 brokers, default settings, median of 5 runs. 3.0.0 checks the checksum of every batch and 2.2.4 does not. The [README](../README.md#performance) lists what costs more CPU and memory than in 2.2.4. The part of the chart for 3.1.1 and 3.2.0 is from Node.js 24; the [performance guide](Performance.md#results) has the same tests on Node.js 26. Both read a preloaded backlog in 6 partitions, which is why their rates differ from the [constant backlog](#backlog) above.

## <a name="method"></a> How it was measured

| | Reading and faults | Sending and loading |
| --- | --- | --- |
| Date | 1 January 2027 | 31 December 2026 and 1 January 2027 |
| Countly 3.2.0 | Packed from commit `a044388b7` | Packed from commit `c3215918c`, which has the same client code |
| Other clients | `@countly/kafkajs` 3.1.1, `@platformatic/kafka` 2.24.0, `@confluentinc/kafka-javascript` 1.11.1 (librdkafka 2.16.0) | The same |
| Node.js | 26.15.1 with a constant backlog and at a steady rate. 24.24.0 and 26.15.1 for faults. 24.24.0 for the new group protocol, the shorter fetch pause, the late start, the one-hour run and the slow handler | 24.24.0 and 26.15.1. 24.24.0 only for 16 senders and for Confluent sending |
| Kafka | 4.4.0, one broker, log in memory. Faults: three brokers | 4.4.0, one broker, log in memory |
| Machines | Google Cloud virtual machines, Intel Xeon Platinum 8581C: 4 virtual CPUs for the client, 8 for the broker | The same processor, 4 virtual CPUs each |
| Rounds planned | 8 paired rounds with a backlog, 2 at a steady rate, 5 trials per fault | 12 paired rounds, 20 for loading |

- **Same settings for every consumer:** 1 MiB per partition and 10 MiB per fetch, a wait of at most 100 ms, checksums checked, read committed, a session timeout of 30 seconds, a heartbeat every 3 seconds, the classic group protocol and 12 partitions. Platformatic and Confluent do not check checksums by default. The settings in force for Confluent were read back from the library.
- **Defaults for the rest,** such as how much each library fetches ahead, and Confluent's `fetch.queue.backoff.ms` of 1,000 unless a table says 10.
- **Load:** the Kafka Java producer, never a client under test.
- **Order:** a new process, topic and group for every run, and a different order of clients in each round.
- **Checks:** every consumer run checked the offset of every record. That work is part of the CPU numbers.

<a name="excluded"></a>Changes to the plan and excluded runs:

- The virtual machines could be reclaimed at any time, which interrupted the reading tests about six times. Interrupted runs were repeated. Of the runs on this page, three failed for this reason and passed when repeated: one fault trial of Platformatic, one slow-handler run of Confluent compatible, and one steady-rate run of Countly 3.1.1.
- One backlog run of Platformatic was left out, because it read faster than the producer could write. That leaves 7 of the 8 planned runs for 256 B.
- The test with the shorter Confluent fetch pause, the late start and the repeated hour were added after the first results.

## <a name="limits"></a> Limits

- **One broker with its log in memory is not a production cluster.** Disks, replication and network distance can change both the numbers and the order.
- The three brokers of the fault tests ran on one machine, so no fault cut the network between brokers.
- The one-hour and slow-handler tests ran on Node.js 24 only, and the one-hour test once per client.
- The Confluent native test handles all records of one `consume(1000)` before the next call. Overlapping calls might be faster, and were not tried.
- Not covered: TLS, SASL, compression, transactions, share consumers, and producers during faults in comparison with the other clients.

Measure your own workload before you choose a client or change a default.

## <a name="run"></a> Run it yourself

[`scripts/benchmarks/peers/`](../scripts/benchmarks/peers/README.md) has a benchmark of reading with these clients, settings and workloads. It is a standalone rewrite, **not the program that produced the numbers on this page**, and no result here comes from it. It does not cover sending, loading or faults.
