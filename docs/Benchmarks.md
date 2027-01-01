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
| Sending | **Both other clients had higher median rates** in all three tests, and used less CPU per record |
| Compared with 3.1.1 | 13% to 25% faster with a constant backlog, and 22% and 30% faster when sending 50 records of 10 KiB and 8 records of 100 KiB per call. With 16 senders to one partition, the default was not clearly faster. On Node.js 26, reading 1 KiB records from a preloaded backlog used [less memory](Performance.md#memory) with the default settings and more with a smaller young generation |

No client lost a record in any fault trial.

The names in the tables:

| Name | What it is |
| --- | --- |
| Countly | `eachBatch` of `@countly/kafkajs` |
| Platformatic | `consume()` of `@platformatic/kafka` with `batch: 1000`, and manual commits |
| Confluent compatible, 32 and 1,000 | `eachBatch` of the KafkaJS-compatible API of `@confluentinc/kafka-javascript`, with its default limit of 32 records per batch and with 1,000 |
| Confluent native | `consume(1000)` of the same package's native API |

The constant-backlog tables, the steady rate, sending and loading are from Node.js 26.15.1. Every other section names its Node.js version, so compare numbers only within one table.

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

These runs had no faults. A gap is the time between two calls, not the latency of a record. In the 256 B test, where the handler does no I/O, the Confluent compatible API also blocked the event loop: the longest block of a run had a median of 13 to 15 seconds.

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

![Bar chart. Countly 3.2.0, both Confluent APIs and Platformatic with recovery turned on passed 45 of 45 fault trials, 27 on Node.js 24 and 18 on Node.js 26. Platformatic with default settings passed 37. Loading the package on Node.js 26 takes 35 ms for Countly 3.2.0, 82 ms for Platformatic, and 19 and 20 ms for the two Confluent APIs.](./assets/bench-faults-and-startup.svg)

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

These numbers come from a separate benchmark on other machines, so do not compare them with the reading tables. Node.js 26.15.1, one producer, one partition, idempotent, `acks: -1` and no compression. Median of 12 paired rounds. "Limit 5" is Countly 3.2.0 with [`maxInFlightPerPartition: 5`](Performance.md#in-flight), which is off by default. "Per send" is the group of records the test hands over and waits for. Each library decides how to put them into batches and requests, and latency is the time until the whole group is acknowledged.

![Bar chart of sending groups of records on Node.js 26. 10 KiB records, 50 per send: Countly 3.2.0 sends 21,834 per second, Platformatic 25,636, Confluent compatible 23,807 and Confluent native 24,969. 100 KiB records, 8 per send: 3,301, 3,521, 4,257 and 4,273.](./assets/bench-produce-batched.svg)

![Bar chart of 16 senders to one partition on Node.js 26. Countly 3.2.0 sends 5,698 records per second with up to 5 batches in flight and 1,343 by default, Platformatic 8,704, Confluent compatible 14,520 and Confluent native 15,535.](./assets/bench-produce-concurrent.svg)

### 10 KiB records, 50 per send

| Client | Records per second | CPU per record, µs | 99th percentile per send, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0, default | 21,834 | 42.6 | 4.48 | 182 |
| Countly 3.2.0, limit 5 | 21,062 | 44.3 | 4.87 | 188 |
| Countly 3.1.1 | 17,765 | 64.9 | 5.47 | 182 |
| Platformatic | 25,636 | 32.3 | 3.84 | 166 |
| Confluent compatible | 23,807 | 33.8 | 3.51 | 86 |
| Confluent native | 24,969 | 30.9 | 3.29 | 78 |

### 100 KiB records, 8 per send

| Client | Records per second | CPU per record, µs | 99th percentile per send, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0, default | 3,301 | 362 | 4.10 | 178 |
| Countly 3.2.0, limit 5 | 3,303 | 374 | 4.16 | 173 |
| Countly 3.1.1 | 2,547 | 571 | 5.52 | 183 |
| Platformatic | 3,521 | 214 | 4.23 | 166 |
| Confluent compatible | 4,257 | 100 | 2.57 | 80 |
| Confluent native | 4,273 | 98 | 2.55 | 79 |

### 16 senders to one partition, one 10 KiB record per send

| Client | Records per second | CPU per record, µs | 99th percentile per send, ms | Highest memory, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0, default | 1,343 | 405 | 16.9 | 195 |
| Countly 3.2.0, limit 5 | 5,698 | 200 | 7.27 | 208 |
| Countly 3.1.1 | 1,297 | 467 | 17.9 | 196 |
| Platformatic | 8,704 | 74 | 3.42 | 194 |
| Confluent compatible | 14,520 | 88 | 2.39 | 135 |
| Confluent native | 15,535 | 80 | 2.25 | 103 |

### Sending with Countly 3.2.0, divided by the other client

Median of the ratios of the 12 paired rounds, so a value can differ a little from dividing two medians. A rate above 1, and CPU and latency below 1, are better for Countly.

| Workload and setting | Measure | 3.1.1 | Platformatic | Confluent compatible | Confluent native |
| --- | --- | --: | --: | --: | --: |
| 10 KiB, 50 per send, default | Rate | 1.22 | 0.85 | 0.92 | 0.88 |
| 100 KiB, 8 per send, default | Rate | 1.30 | 0.93 | 0.78 | 0.77 |
| 16 senders, default | Rate | 1.08, not clear | 0.15 | 0.09 | 0.09 |
| 16 senders, limit 5 | Rate | 4.32 | 0.64 | 0.39 | 0.38 |
| 10 KiB, 50 per send, default | CPU per record | 0.66 | 1.32 | 1.29 | 1.38 |
| 100 KiB, 8 per send, default | CPU per record | 0.63 | 1.70 | 3.63 | 3.69 |
| 16 senders, default | CPU per record | 0.83 | 5.56 | 4.73 | 4.91 |
| 16 senders, limit 5 | CPU per record | 0.39 | 2.61 | 2.29 | 2.45 |
| 10 KiB, 50 per send, default | 99th percentile per send | 0.83 | 1.18 | 1.37 | 1.34 |
| 100 KiB, 8 per send, default | 99th percentile per send | 0.74 | 0.97 | 1.61 | 1.58 |
| 16 senders, default | 99th percentile per send | 0.92 | 5.03 | 7.17 | 6.98 |
| 16 senders, limit 5 | 99th percentile per send | 0.42 | 2.09 | 3.01 | 3.10 |

- **Platformatic and both Confluent APIs had a higher median rate and used less CPU per record in all three tests.** The distance is largest with 16 senders.
- **The default with 16 senders is not clearly faster than 3.1.1.** It was faster in 9 of 12 rounds, and the [interval](#method) of the median ratio, 0.99 to 1.15, includes no change.
- **Limit 5 helped only with 16 senders:** 4.36 times the rate of the default. In the other two tests, where one sender waits for each group, it was 0.97 and 1.00 times the default.
- In a separate 2-second check of Countly alone, limit 5 reached 5 requests in flight with 16 senders. In every other case only 1 was seen. The check has a resolution of 1 ms, so it can miss a short overlap.
- **Noise in the rate:** 3.1.1 against itself gave median ratios of 0.99 with 10 KiB records, 50 per send, 1.01 with 100 KiB records, 8 per send, and 0.96 with 16 senders.
- **CPU of the default with 16 senders:** the ratio to 3.1.1 was 0.83, with an interval from 0.79 to 0.92. 3.1.1 against itself had an interval from 0.83 to 1.22, so this is too noisy to call a gain.
- **Time per send of the default with 16 senders:** the 99th percentile was lower than that of 3.1.1 in 10 of 12 rounds, with a ratio of 0.92 and an interval from 0.89 to 0.99. 3.1.1 against itself gave 1.01, with an interval from 0.95 to 1.07. The two intervals overlap, so take this as an observation of this test only.
- At 100 KiB, the time per send of Countly and Platformatic did not clearly differ.

## <a name="startup"></a> Loading and first message

Milliseconds on Node.js 26.15.1, median of 20 rounds, with a new process for each value. The first two columns time only the loading of the package. The last two start when the test script starts, and include loading and connecting. Starting Node.js itself is not included.

| Client | Package load | `import` | First acknowledged send | First record read |
| --- | --: | --: | --: | --: |
| Countly 3.2.0 | 35 | 36 | 143 | 189 |
| Countly 3.1.1 | 40 | 40 | 148 | 197 |
| Platformatic | 82 | 81 | 105 | 121 |
| Confluent compatible | 19 | 20 | 182 | 291 |
| Confluent native | 20 | 20 | 80 | 198 |

"Package load" is `require()`, except for Platformatic, which was loaded with `import()` in both columns. Both Confluent APIs are in the same package, so the difference between 19 and 20 ms means nothing. They load fastest. Countly loads faster than Platformatic, but Platformatic is faster to the first send and the first record. The Confluent native API has the fastest first send. As the median of the paired ratios, 3.2.0 took 0.89 times as long as 3.1.1 to load, and 0.96 times as long to the first send and to the first record.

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
| Date | 1 January 2027 | 1 January 2027 |
| Countly 3.2.0 | Packed from commit `a044388b7` | Set up with a package built from commit `c3215918c`, which has the same client code |
| Other clients | `@countly/kafkajs` 3.1.1, `@platformatic/kafka` 2.24.0, `@confluentinc/kafka-javascript` 1.11.1 (librdkafka 2.16.0) | The same versions. 3.1.1 was set up with a package built from commit `eb1dfa462` |
| Node.js | 26.15.1 with a constant backlog and at a steady rate. 24.24.0 and 26.15.1 for faults. 24.24.0 for the new group protocol, the shorter fetch pause, the late start, the one-hour run and the slow handler | 26.15.1 |
| Kafka | 4.4.0, one broker, log in memory. Faults: three brokers | 4.4.0, one broker, log in memory |
| Machines | Google Cloud virtual machines, Intel Xeon Platinum 8581C: 4 virtual CPUs for the client, 8 for the broker | The same processor, 4 virtual CPUs each |
| Rounds planned | 8 paired rounds with a backlog, 2 at a steady rate, 5 trials per fault | 12 paired rounds, 20 for loading |

- **Settings requested for every consumer in the reading and fault tests:** 1 MiB per partition and 10 MiB per fetch, a wait of at most 100 ms, checksums checked, read committed, a session timeout of 30 seconds, a heartbeat every 3 seconds, the classic group protocol and 12 partitions. Platformatic and Confluent do not check checksums by default. The settings in force for Confluent were read back from the library.
- **Defaults for the rest of those tests,** such as how much each library fetches ahead, and Confluent's `fetch.queue.backoff.ms` of 1,000 unless a table says 10.
- **Sending:** 8 seconds of warm-up and 30 seconds measured. The sizes are those of the values, and each record also had a key of 8 bytes. `linger` was set to 0 and the largest request to 10 MiB for Countly and Confluent. Platformatic got only `acks` and idempotence, and the rest was left at the default of each library. The settings in force were not read back. The Confluent native API takes one record at a time, and the test waits for the delivery reports of the whole group.
- **Intervals for sending:** the third lowest and the third highest of the 12 paired ratios, which is about a 95% interval of the median.
- **Load for reading and faults:** the Kafka Java producer, never a client under test.
- **First record read:** the loading test used a new group to read one topic with one partition and ten records, written beforehand. The time stops at the first delivery. This test did not check every offset, and not all the consumer settings above apply to it.
- **Order:** a new process for every run, and a different order of clients in each round. The reading and fault tests also used a new topic and group for every run.
- **Checks:** every consumer run of the reading and fault tests checked the offset of every record. That work is part of the CPU numbers.
- **Builds:** the staging records of the sending, loading and [producer memory](Performance.md#memory) tests name `c3215918c` as the source of 3.2.0. The exact installed archive was not checked separately. All packages of 3.2.0 were built before the release, and the later merged release candidate was not benchmarked.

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

The other clients are not installed with this repository. The README there has the commands for their latest versions and for the [versions measured here](#method).
