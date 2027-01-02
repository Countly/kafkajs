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
- On backlogs of 256-byte and 1 KiB records, the rate of Countly 3.2.0 was 3.3 to 8.4 times that of the two Confluent APIs, with the same fetch sizes and Confluent's default `fetch.queue.backoff.ms` of 1,000 ms. In a separate test with that option at 10 ms, it was 1.87 to 4.60 times the rate of the native API, and 2.55 to 8.79 times that of the compatible API.
- In one of three scheduled runs with a [slow handler](#slow-handler), Countly 3.2.0 read in bursts about 45 seconds apart after about 8 minutes, and did not catch up before the 15 measured minutes ended. It handled 6,965,089 records, against about 10.55 to 10.56 million in every other run. The cause is not proven. Three later runs did not show it.
- In the [fault trials](#faults) on three brokers, Countly 3.2.0 passed all 40 trials of eight faults in the first run, as did Confluent native and Confluent compatible with either batch size. Platformatic passed 30 of 40 with its default settings and all 40 with `recoverFetchErrors: true`. The first check of a ninth fault was faulty, so that fault has [a later repeat](#member-removal) with a stricter check. Every client passed 5 of 5 there.
- Platformatic had the highest median rate in every backlog test of 256-byte and 1 KiB records, and Confluent in the one of 100 KiB records. For JSON parsing, the difference between Platformatic and Countly is within the noise of the test.

| Question | Answer |
| --- | --- |
| Reading 256-byte and 1 KiB records from a backlog | 3.3 to 8.4 times as many records per second as Confluent with its default `fetch.queue.backoff.ms` of 1,000 ms. **Platformatic had the highest medians**: Countly reached 74% of its rate at 256 bytes, 65% with a 5 ms wait and 96% with JSON parsing, which is within the noise |
| Reading 100 KiB records | **Countly had the lowest median of the three packages**: 62% to 63% of Confluent and 86% of Platformatic, with more CPU per record than both |
| Catching up after falling behind | In a test that started with a 10-second backlog, Countly and Platformatic were less than 1,000 records behind at the first reading, 10 seconds after [the clock started](#catch-up). With its default `fetch.queue.backoff.ms` of 1,000 ms, Confluent compatible got there at 30 seconds with 1,000 records per batch, and with 32 at 110 seconds in one round and not within 180 in the other. Confluent native did not within 180 seconds. With 10 ms, the native API and the compatible API with 1,000 records per batch were there at the first reading; 32 per batch was not tried |
| A slow handler | One of three scheduled runs of Countly 3.2.0 did not catch up. At the last sample, 3,834,875 records were still unhandled. After shutdown, 19,913 handled records remained uncommitted, and could be replayed if the group resumed from its commits. No other client showed this in its three runs |
| Faults | Passed of 40 in the first run, with eight faults: Countly 40, Confluent native 40, Confluent compatible 40 with 32 and with 1,000 records per batch. Platformatic 30 with its default settings and 40 with `recoverFetchErrors: true`. In [a later repeat](#member-removal) of a ninth fault, with a stricter check, each passed 5 of 5 |
| Sending | **Both other clients had higher median rates** in all three tests, and used less CPU per record |
| Compared with 3.1.1 | 13% to 25% faster with a constant backlog, and 22% and 30% faster when sending 50 records of 10 KiB and 8 records of 100 KiB per call. With 16 senders to one partition, the default was not clearly faster. On Node.js 26, reading 1 KiB records from a preloaded backlog used [less memory](Performance.md#memory) with the default settings and more with a smaller young generation |

No commit past an unhandled record was seen in any fault trial. Records can stay unread in Kafka, or reach the handler more than once: see [the fault results](#faults).

The names in the tables:

| Name | What it is |
| --- | --- |
| Countly | `eachBatch` of `@countly/kafkajs` |
| Platformatic | `consume()` of `@platformatic/kafka` with `batch: 1000`, and manual commits |
| Confluent compatible, 32 and 1,000 | `eachBatch` of the KafkaJS-compatible API of `@confluentinc/kafka-javascript`, with its default limit of 32 records per batch and with 1,000 |
| Confluent native | `consume(1000)` of the same package's native API |

All figures on this page are from Node.js 26.15.1. They come from separate tests, so compare numbers only within one table. Sizes are those of the record value, [without the key and Kafka's own framing](#sizes).

## <a name="backlog"></a> Reading with a constant backlog

A separate producer kept unread records in every partition, so the consumer was always the limit. Each run warmed up for 30 seconds and was then measured for 2 minutes. Handled offsets were committed every 5 seconds.

![Bar chart, Node.js 26. Countly 3.2.0 reads 893,000 records of 256 bytes per second, Platformatic 1,139,000, Confluent compatible with 32 records per batch 127,000 and Confluent native 105,000. For 1 KiB records the rates are 241,000, 250,000, 73,000 and 72,000.](./assets/bench-consume-small.svg)

![Bar chart, Node.js 26. With a 5 ms wait per batch, Countly 3.2.0 reads 334,000 records of 1 KiB per second, Platformatic 510,000, Confluent compatible 41,000 with 32 records per batch and 89,000 with 1,000, and Confluent native 70,000. In the second test, consumers started 10 seconds after a steady load of 25,000 records per second began. Countly and Platformatic are less than 1,000 records behind at the first reading, 10 seconds after the clock started. The clock starts 1 second after the first handled record. All Confluent runs shown have the default fetch.queue.backoff.ms of 1,000 ms. Confluent compatible is at 30 seconds with 1,000 records per batch, and with 32 at 110 seconds in round 1. Dashed outlines mark runs that were still behind when they ended at 180 seconds: Confluent compatible with 32 in round 2, and Confluent native in both rounds.](./assets/bench-sustained-batch.svg)

### Records per second

Median of 8 runs, except Platformatic with 256 B: 7 runs, because [one was left out](#excluded).

| Workload | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 256 B, read each record, 1 partition at a time | 893k | 695k | 1,139k | 127k | 128k | 105k |
| 1 KiB, `JSON.parse` each record, 12 at a time | 241k | 212k | 250k | 73k | 73k | 72k |
| 1 KiB, wait 5 ms per batch, 12 at a time | 334k | 297k | 510k | 41k | 89k | 70k |
| 100 KiB, read each length, 6 at a time | 6.3k | 5.1k | 7.4k | 10.1k | 9.8k | 10.0k |

### Countly 3.2.0 divided by the other client

The value of Countly 3.2.0 divided by that of the client in the column, as the median of the ratios of the paired rounds, so a value can differ a little from dividing two medians. There are 8 pairs, except 7 for Platformatic with 256 B. A rate above 1 and a CPU value below 1 are better for Countly. Countly 3.2.0 against itself gave 0.99 to 1.02 for the rate: in these backlog tests, treat differences of less than about 5% as noise. These are medians, and single rounds varied more: from 0.91 to 1.20. For JSON parsing, the rate of Countly divided by that of Platformatic had a median of 0.96, with single rounds from 0.91 to 1.02, which is within the noise.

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

A separate test ran the same 1 KiB parse workload with Kafka's new consumer group protocol. The medians of 4 rounds were 243k for Countly, 261k for Platformatic, and 74k, 74k and 72k for Confluent compatible with 32 and 1,000 and Confluent native. With this protocol, the session timeout and heartbeat interval of the [other tests](#method) were not set, so a difference from the table above does not show the effect of the protocol.

### Highest memory of the process, MiB

Each value is the median, over the runs, of the highest resident memory of a run, from the start of the process to the end of the measured time. That includes the warm-up.

| Workload | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 256 B | 408 | 413 | 276 | 3,226 | 3,039 | 158 |
| 1 KiB, parse | 278 | 302 | 304 | 670 | 675 | 216 |
| 1 KiB, 5 ms wait | 265 | 285 | 282 | 677 | 895 | 271 |
| 100 KiB | 200 | 197 | 194 | 209 | 210 | 196 |

The high memory of the Confluent compatible API belongs to a backlog of small records. At a steady 57,600 records per second its memory was close to that of Countly. The Confluent native API used less memory than Countly, or about the same.

### Longest gap between two completed handler calls of one partition, ms

Each value is the longest gap in any of the runs.

| Workload | Countly 3.2.0 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: |
| 256 B | 289 | 85 | 15,405 | 13,795 | 1,135 |
| 1 KiB, parse | 405 | 104 | 1,162 | 1,262 | 814 |
| 1 KiB, 5 ms wait | 271 | 67 | 1,413 | 1,746 | 734 |
| 100 KiB | 118 | 51 | 81 | 69 | 75 |

These runs had no faults. A gap is the time between the ends of two handler calls of the same partition. It is not the latency of a record, and other partitions can be handled in the meantime. In the 256 B test, where the handler does no I/O, the longest event loop delay observed in any run of the Confluent compatible API was 14.6 seconds with 32 records per batch and 13.0 with 1,000. The test measured the delay of the whole process, not its cause.

### Confluent with a shorter `fetch.queue.backoff.ms`

When the local queue of a partition is over its limit, the library under both Confluent APIs puts off the next fetch for that partition by `fetch.queue.backoff.ms`, 1,000 ms by default. A separate test compared 1,000 with 10 in 3 paired rounds on Node.js 26.15.1, next to Countly 3.2.0. Countly read 794k records per second in the 256 B test, 208k with parsing and 313k with the 5 ms wait, less than in the tables above, so compare these rates only with each other. Rates are medians of the three runs, gaps are the longest between two completed calls of one partition in any of the three, and the last column is the Countly rate divided by the 10 ms rate of the same round, as the median of the three rounds.

| Workload, API | Records per second, 1,000 ms → 10 ms | Longest partition gap, 1,000 ms → 10 ms | Countly rate divided by the 10 ms rate |
| --- | --: | --: | --: |
| 256 B, native | 104k → 199k | 1.2 s → 14.6 s | 4.60 |
| 256 B, compatible, 32 | 121k → 93k | 10.8 s → 22.4 s | 8.50 |
| 256 B, compatible, 1,000 | 125k → 91k | 14.2 s → 24.2 s | 8.79 |
| 1 KiB parse, native | 70k → 108k | 0.8 s → 29.7 s | 1.87 |
| 1 KiB parse, compatible, 32 | 76k → 79k | 1.3 s → 1.3 s | 2.57 |
| 1 KiB parse, compatible, 1,000 | 78k → 79k | 1.4 s → 1.3 s | 2.55 |
| 1 KiB 5 ms wait, native | 70k → 92k | 0.7 s → 21.5 s | 3.39 |
| 1 KiB 5 ms wait, compatible, 32 | 41k → 40k | 1.2 s → 1.4 s | 7.95 |
| 1 KiB 5 ms wait, compatible, 1,000 | 91k → 110k | 1.7 s → 1.4 s | 2.83 |

With 10 ms, the native API had a higher rate in all three workloads, with longer gaps in single partitions. That does not mean that all reading stopped for that long. For the compatible API the effect depended on the workload and the batch size. Its rate was lower with 256 B records and higher with the 5 ms wait and 1,000 records per batch. In the other three rows it changed by less than 8%, which three rounds cannot tell from noise. Other values were not tried.

## <a name="steady"></a> Catching up, steady rates and a one-hour run

### <a name="catch-up"></a> Starting 10 seconds late

25,000 records per second of 256 B to 10 KiB arrived from 10 seconds before the consumer started until the end of the run. Two rounds, Node.js 26.15.1. The clock started 1 second after the first handled record and ran for 3 minutes, so the time to join the group and the first second of reading are not in it. The lag was read every 10 seconds. The table shows the first reading below 1,000 records.

| Client | First reading below 1,000 records behind | Highest memory, MiB |
| --- | --: | --: |
| Countly 3.2.0 | 10 s, twice | 222 and 216 |
| Platformatic | 10 s, twice | 207 and 212 |
| Confluent compatible, 1,000 | 30 s, twice | 480 and 496 |
| Confluent compatible, 32 | 110 s, and not within 180 s | 465 and 461 |
| Confluent native | not within 180 s, twice | 281 and 280 |
| Confluent compatible, 1,000, 10 ms `fetch.queue.backoff.ms` | 10 s, twice | 472 and 458 |
| Confluent native, 10 ms `fetch.queue.backoff.ms` | 10 s, twice | 262 and 286 |

10 seconds is the first reading, so the backlog may have been cleared earlier. In the second round, Confluent compatible with 32 was 20,316 records behind at 90 seconds, later up to 27,212, and 4,596 at the end. The native API was 343,664 and 614,602 records behind at the end, more than when it started.

### Steady rate for 10 minutes

1 KiB records, 2 rounds on Node.js 26.15.1. Every client held 36,000 and 57,600 records per second with no skipped or repeated record and no gap over 1 second between two completed calls of one partition. At 57,600 per second, as medians of the two runs:

| Measure | Countly 3.2.0 | Countly 3.1.1 | Platformatic | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: |
| 99th percentile from producer to handler, ms | 9 | 9 | 9 | 25 | 26 | 12 |
| CPU per record, µs | 8.5 | 9.0 | 5.8 | 13.7 | 13.6 | 8.9 |
| Highest memory, MiB | 240 | 245 | 177 | 230 | 234 | 130 |

### One hour

25,000 records per second of 256 B to 10 KiB with a 5 ms wait per batch, about 90 million records per run. Node.js 26.15.1. **One run per client**, each on its own pair of machines, so small differences mean little. Latency is the time from the timestamp of a record to the handler call, before its 5 ms wait. Memory is a single reading at about 10 and 60 minutes, not the highest value.

| Client | Records per second | 99th percentile latency, ms | CPU per record, µs | Memory at about 10 and 60 minutes, MiB |
| --- | --: | --: | --: | --: |
| Countly 3.2.0 | 25,000 | 18 | 23.7 | 218 → 232 |
| Countly 3.1.1 | 25,000 | 18 | 29.4 | 229 → 245 |
| Platformatic | 25,000 | 10 | 12.0 | 200 → 214 |
| Confluent compatible, 32 | 25,000 | 21 | 19.6 | 224 → 249 |
| Confluent compatible, 1,000 | 25,000 | 19 | 20.6 | 219 → 228 |
| Confluent native | 25,000 | 24 | 14.3 | 199 → 215 |

- **Countly 3.2.0 used more CPU per record than the two other packages here:** 23.7 µs, against 12.0 for Platformatic and 14.3 to 20.6 for the Confluent APIs. Countly 3.1.1 used the most, 29.4 µs.
- Every client kept up, and none skipped or repeated a record.

### <a name="slow-handler"></a> A slow handler

12,000 records of 1 KiB per second for 15 minutes. In each partition, the first handler call to reach each 100,000th offset waited 45 seconds, which is about every 100 seconds at this load. Partitions that reach it at the same time wait at the same time. Three scheduled runs per client on Node.js 26.15.1. The counts below are for the 15 measured minutes, without the warm-up before or the shutdown after them.

**In one of the three scheduled runs, Countly 3.2.0 fell behind and did not catch up before the measured time ended.** The cause is not proven.

| Run | Records handled in 15 minutes | Largest backlog at a sample | Handled but not committed after shutdown |
| --- | --: | --: | --: |
| Countly 3.2.0, run 1 | **6,965,089** | **3,834,875, at the last sample** | **19,913** |
| Countly 3.2.0, runs 2 and 3 | 10,557,648 and 10,557,828 | about 483,000 | 0 |
| Every run of the other clients and of 3.1.1 | about 10.55 to 10.56 million each | 482,000 to 511,000 | 0 |

- **Reading continued in bursts about 45 seconds apart** from the fifth round of waits on, about 8 minutes in. The largest burst, about 11 minutes in, handled about 1.04 million records, and the smaller ones before and after it 2,000 to 70,000. The consumer did not catch up before the measured time ended.
- **Gaps:** the longest time between two completed calls of one partition was 180 seconds. Between two completed calls of any partitions it was 45 seconds, as in the other runs. So reading never stopped in all partitions for 180 seconds.
- **A possible explanation:** Countly sends its next Fetch to a broker only [after the handlers of the previous one have finished](Consuming.md#prefetching). If partitions wait at different times, their waits add up. 3.1.1 has the same consumer code. The run did not record which partition waited when, so this is not proven.
- The consumer reported no error, and no second join of the group was recorded. Closing it took 35 seconds, against about 25 in the other runs. The session timeout was 30 seconds, and whether the broker removed the member during shutdown was not recorded.
- **Backlog:** at the last sample, 3,834,875 records were still unhandled. The measured time ended there, and some more records finished while the consumer was closing. The test does not show whether or when the consumer would have caught up.
- **Uncommitted:** after shutdown, 19,913 handled records remained uncommitted, and could be replayed if the group resumed from its commits. The test deleted the topic and did not try that. No record was repeated during the run, and no offset was committed past an unhandled record.
- The broker log of that run was not kept. Three more runs of 3.2.0 were made later on the same machine with a new broker. They handled 10,554,852, 10,557,864 and 10,557,876 records in the 15 minutes and left nothing uncommitted. They are not part of the three scheduled runs and do not explain the first one.
- Three runs of 3.1.1 did not show it, which is too few to tell whether it is specific to 3.2.0.

No run recorded a skipped or repeated record, or a second join of the group.

## <a name="faults"></a> Broker and application faults

Three brokers, replication factor 3, `min.insync.replicas` 2, 15,000 records of 1 KiB per second. Five trials of each of nine faults for seven client settings on Node.js 26.15.1. The trials of eight faults are from the first run, 280 in all. The 35 trials in which a second member is killed are from [a later repeat](#member-removal) with a stricter check.

A trial of the first run passed when it met all of these conditions. The repeat has [its own conditions](#member-removal).

- Every acknowledged record was handled by the end of the trial.
- No commit past the first unhandled record was seen.
- Every partition recovered within 60 seconds, without a restart by hand. A partition counted as recovered when, after the fault was over, a record at or past its target was handled. The target was the last acknowledged offset, requested once the fault was over. If that request failed or took more than 10 seconds, the test used the latest sample it already had, which could be older. The results do not record whether this happened.

The checks of the commits were separate from that target. In the first run, the test waited 500 ms between its checks of the commits, and read them once more at the end. It skipped these checks while the client network was cut or all brokers were held down, and other reads could fail or time out. A short violation could therefore have been missed.

Handling a record more than once, or leaving handled records uncommitted, did not fail a trial. In the first run, 270 of the 280 trials shown here passed, and the other 10 were of Platformatic with its default settings. In the repeat, all 35 passed.

![Bar chart, Node.js 26, fault trials passed. In the first run, with eight faults: Countly 3.2.0 40 of 40, Confluent compatible 40 with 32 records per batch and 40 with 1,000, Confluent native 40, Platformatic with recovery turned on 40, Platformatic with default settings 30, where reading stopped in the other 10. In a later repeat of a ninth fault, with a stricter check, each passed 5 of 5. Loading the package takes 35 ms for Countly 3.2.0, 82 ms for Platformatic, and 19 and 20 ms for the two Confluent APIs.](./assets/bench-faults-and-startup.svg)

| Fault | Countly 3.2.0 | Countly 3.1.1 | Platformatic, default | Platformatic, `recoverFetchErrors: true` | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: | --: |
| Kill the leader of a partition | 5/5 | 5/5 | **0/5** | 5/5 | 5/5 | 5/5 | 5/5 |
| Restart the brokers one by one | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| All brokers down for 30 s | 5/5 | 5/5 | **0/5** | 5/5 | 5/5 | 5/5 | 5/5 |
| Client network cut for 10 s | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| Client network cut for 60 s | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| A second member joins and is killed † | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| The handler throws in the middle of a batch | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| Disconnect while batches are handled | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| One handler call waits 75 s, with a 30 s poll or rebalance timeout | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 |
| **First run, eight faults** | **40/40** | **40/40** | **30/40** | **40/40** | **40/40** | **40/40** | **40/40** |
| **Repeat, one fault †** | **5/5** | **5/5** | **5/5** | **5/5** | **5/5** | **5/5** | **5/5** |

<a name="member-removal"></a>**† The row in which a second member is killed comes from a later repeat.** The check in the first run could count the last records of the killed member as a recovery. All 35 trials of this fault were therefore run again, for every client. It was decided before the repeat that it would replace the row, whatever it showed.

| In the repeat | Result for each of the seven client settings |
| --- | --: |
| Trials planned, each run once | 5 |
| Two working members before the kill, and the second one seen to exit from a kill signal | 5 of 5 |
| Within 60 seconds of the kill signal, the remaining member reached or passed the last acknowledged offset on all 12 partitions. Those offsets were read once, just after the signal | 5 of 5 |
| Clean end: every acknowledged record handled, no commit past an unhandled record seen, and the remaining member ran until it was told to stop | 5 of 5 |

- For recovery, only records that the remaining member handled after the test had seen the other one exit counted. The test sent the signal, but the exit itself does not show who sent it. In the repeat, commits were read about twice a second, so a shorter violation could have been missed.
- The signal was always sent about 30 seconds after the second member was started, and the clients ran in the same order on every pair of machines. Recovery times and repeated deliveries are not listed for this row. Five passes do not show that a failure cannot happen.
- **Interruption of the repeat:** the broker machine of one of the five pairs was lost between two trials. The next trial, of Platformatic with its default settings, had been recorded as planned, but the saved records show that it had not started. That record expired while the pair was being replaced. It was kept, and a new one was made just before the trial ran, once and alone, with a new broker machine and a fresh setup on the same client machine. The other 34 ran in rounds of up to five at the same time, one per pair.
- **Missing records:** the broker and load generator logs of the six trials already finished on the lost machine are gone. After the last of them, of Platformatic with recovery on, the check that the brokers had deleted its data could not be made, and its checkpoint is missing. The files saved by these trials themselves are complete.
- **First trials:** the plan asked for a person to check the raw files of the first trial on each pair before the next one. Instead, the process that ran the trials checked them automatically. No person checked them independently at the time.

**The first 35 trials** are not in the table. 34 were recorded as passed. One, of Confluent compatible with 1,000 records per batch, was recorded as not passed, but shows neither that the client failed nor that it recovered. When it ended, 40,668 records had not been handled, and 37,032 handled records had not been committed. The check had counted every partition as recovered at the moment of the kill, so the test may have stopped before the remaining member could take over. In six other trials, of Countly 3.2.0, 3.1.1 and Platformatic, some partitions probably counted too early as well. Those six handled every record by the end. That the killed member's records caused this is inferred, because the first results do not record who handled them.

Recovery, skipped records and repeated delivery are different results:

- **Recovery:** in the 10 trials that Platformatic did not pass with its default settings, its stream ended after four failed fetches, and the application would have had to start it again.
- **Skipped records:** no commit past an unhandled record was seen in any trial. In those 10 trials, 1.7 to 1.9 million records each were still unhandled when the trial ended, and none of them was below a committed offset.
- **Repeated delivery:** a passed trial can still hand records to your handler more than once, as the table below shows.

What two of the faults cost, as medians of five trials. Recovery is the time until the slowest partition had recovered. With all brokers down, it counts from the moment the brokers were allowed to start again, so it includes their start. Repeated deliveries are all handler deliveries beyond the first of each record:

| Measure | Countly 3.2.0 | Countly 3.1.1 | Platformatic, default | Platformatic, recovery on | Confluent compatible, 32 | Confluent compatible, 1,000 | Confluent native |
| --- | --: | --: | --: | --: | --: | --: | --: |
| All brokers down: recovery, s | 16.4 | 16.9 | never | 14.9 | 45.4 | 45.4 | 45.1 |
| All brokers down: repeated deliveries | 0 | 0 | 0 | 0 | 39,828 | 40,524 | 39,328 |
| 60 s network cut: recovery, s | 9.9 | 11.0 | 6.8 | 6.5 | 12.4 | 12.4 | 15.0 |
| 60 s network cut: repeated deliveries | 59,820 | 59,628 | 3,980 | 0 | 62,422 | 62,616 | 62,460 |

- After the 60 s network cut, single trials of Platformatic repeated up to 27,916 records with its default settings and up to 7,952 with recovery on.
- With all brokers down, the consumer of Countly 3.2.0 stopped with an error and restarted itself in all 5 trials, and that of 3.1.1 in 4 of 5. No manual restart was needed in these trials. Keep watching the [`CRASH` event](InstrumentationEvents.md#consumer): with `restart: false` the consumer stays stopped. A [`restartOnFailure`](Configuration.md#restartonfailure) callback lets you decide that yourself in most cases.
- Make handlers safe to repeat. In the first run, every client repeated records after a member was killed. Those counts are not listed, because the test always killed the member about 30 seconds after starting it, so they may mostly reflect the time since the last commit.
- For Confluent native and Platformatic, the test program itself retried the rest of a batch whose handler threw, from the first unfinished record. The libraries leave that to you.
- In the test with a 75 s handler call, the limit was set with the option each client has: `maxPollInterval` in Countly 3.2.0, `rebalanceTimeout` in 3.1.1, Platformatic and Confluent compatible, and `max.poll.interval.ms` in Confluent native. New records stopped arriving about 3 seconds after the call began and started again after it ended.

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
- In a separate check of Countly alone, which started sends for 2 seconds in each case, limit 5 reached 5 requests in flight with 16 senders. In every other case only 1 was seen. The check has a resolution of 1 ms, so it can miss a short overlap. It is not part of the timed results above, and its [Node.js version](#method) was recorded differently.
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

2.2.4 against 3.2.0 on Node.js 26.15.1, both with their default settings. This test is separate from every other test on this page, with another cluster and other workloads. Do not combine its numbers with theirs.

Sending batches and reading 200-byte messages are faster in 3.2.0. Sending one message at a time and reading 1 KiB messages are slower.

![Bar chart, Node.js 26. Change in messages per second from kafkajs 2.2.4 to Countly 3.2.0: sending 500 messages of 200 bytes per call gains 44 percent, sending 500 messages of 1 KiB per call gains 95 percent, sending one message at a time loses 11 percent, reading 200-byte messages gains 17 percent, the same with LZ4 gains 17 percent, and reading 1 KiB messages loses 4 percent. Kafka controller elections happened during both 1 KiB tests.](./assets/bench-upgrade-224-to-320.svg)

| Workload | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference between the medians | Range of the 5 paired rounds |
| --- | --: | --: | --: | --: |
| Send 200-byte messages, 500 per send | 118,997/s | 170,862/s | +44% | +35% to +47% |
| Send 1 KiB messages, 500 per send † | 53,929/s | 105,291/s | +95% | +88% to +101% |
| Send one message, wait, send the next | 848/s | 752/s | −11% | −35% to −5% |
| Read 200-byte messages | 346,177/s | 406,077/s | +17% | +12% to +19% |
| Read 200-byte messages, LZ4 | 319,601/s | 375,189/s | +17% | +14% to +21% |
| Read 1 KiB messages † | 282,606/s | 270,315/s | −4% | −6% to −3% |

Rates are the median of five runs per client. The range compares the two runs of each round and is not a confidence interval. For sending one message at a time, the median of those paired changes is −15%, against −11% between the medians.

**† Read the 1 KiB rows with care:**

- **Sending:** the Kafka controller was re-elected once in each of the five 3.2.0 runs and in the extra one below, near the end, and in no 2.2.4 run. Storage may also have limited 3.2.0: it wrote an estimated 216 MB/s of message values with two replicas, and the disk sustained 247 MB/s in a check after the test. Disk use during the test was not measured, and neither the cause of the elections nor their effect on the +95% is known.
- **Reading:** there were six elections during this test, with both clients, mostly while the messages to read were being written. By estimate, one fell inside the measured part of a 2.2.4 run. Their effect is not known either.

CPU time of the client process, median of the same five runs:

| CPU time | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference |
| --- | --: | --: | --: |
| Per send, one message at a time | 296 µs | 496 µs | +68% |
| Per message, sending 500 of 200 bytes per call | 6.89 µs | 4.81 µs | −30% |
| Per message, sending 500 of 1 KiB per call † | 20.57 µs | 8.26 µs | −60% |
| Per message, reading 200 bytes | 3.61 µs | 2.94 µs | −19% |
| Per message, reading 200 bytes, LZ4 | 4.24 µs | 3.78 µs | −11% |
| Per message, reading 1 KiB † | 3.70 µs | 3.87 µs | +5% |

When sending one message at a time, the median time until Kafka acknowledged a send was 1.07 ms with 2.2.4 and 1.22 ms with 3.2.0 (+14%, median of five runs).

The next values come from **one extra run per client and message size**, outside the medians above, so they are only an indication:

| Producer sending batches of 500 | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 | Difference |
| --- | --: | --: | --: |
| Median time until `send()` returns its promise, 200 bytes | 0.016 ms | 0.50 ms | about 31 times |
| Median time until `send()` returns its promise, 1 KiB † | 0.022 ms | 0.64 ms | about 30 times |
| Highest memory, 200 bytes | 165 MB | 205 MB | +24% |
| Highest memory, 1 KiB † | 225 MB | 197 MB | −13% |

The time until `send()` returns its promise is not the time until Kafka acknowledges the messages. Memory is the highest resident size of the process among readings every 100 ms and at the start and end of the measured time, so short peaks can be missed. Here 1 MB is 1,000,000 bytes, not 1 MiB. 3.2.0 used more memory with 200-byte messages and less with 1 KiB messages, so neither result holds for every size.

**Different defaults.** The test compares what you get without changing settings, so the differences include these:

| Default | `kafkajs` 2.2.4 | `@countly/kafkajs` 3.2.0 |
| --- | --- | --- |
| Idempotent producer | Off, can be turned on | On |
| `maxInFlightRequests` of the producer, per broker connection | No limit | 5 |
| Unacknowledged batches per partition, `maxInFlightPerPartition` | No such option | 1 |
| Partitioner for messages without a key | Round robin | Sticky, adaptive |
| Checksums checked when reading | No | Yes, CRC32C from the attributes of each batch onward |

Both clients use `acks: -1` by default. The sending tests waited for each `send()` before the next one, also with 500 messages per call, so they do not show how the limits on unacknowledged requests and batches affect overlapping sends. This comparison does not show how much any single default matters.

**How it was measured:**

- **Date and builds:** 1 January 2027. `kafkajs` 2.2.4, and 3.2.0 packed before the release, with `f75340000` as the recorded commit. The installed files were not compared byte for byte with the packages.
- **Machine:** one Google Cloud virtual machine with 4 virtual CPUs (Intel Xeon Platinum 8581C), shared by the client and three Kafka 4.4.0 brokers. Each broker had a heap of 1 GiB and its log on disk. No TLS.
- **Order:** the clients took turns, and **3.2.0 always ran first in each round**. The first round was slower in several tests, and the first 3.2.0 run that sent one message at a time was the first run on a cold cluster. Without the first round, every difference keeps its direction.
- **Timer warning:** every 2.2.4 run printed a `TimeoutNegativeWarning`, and Node.js used a delay of 1 ms instead of the negative one. No 3.2.0 run did. The effect on the results is not known.
- **Sending:** 5 seconds of warm-up and at least 30 seconds measured, 3 partitions, replication factor 2. The messages sent one at a time had 200 bytes.
- **Reading:** replication factor 1. 10,000,000 messages of 200 bytes were read four times and 4,000,000 of 1 KiB five times, and the first tenth of the first pass was not measured. Each client wrote its own messages beforehand, with the same settings and layout. Both clients used the same LZ4 package, which is built into 3.2.0 and was registered as a codec in 2.2.4.
- **Program:** the `compare-*` rows of the [benchmark report](Testing.md#benchmark-report).

The rates belong to this one shared machine. Use them to compare the two clients here, not to predict the rate of another cluster.

## <a name="method"></a> How it was measured

The comparison with `kafkajs` 2.2.4 has its own method, [described with its results](#upgrade).

| | Reading and faults | Sending and loading |
| --- | --- | --- |
| Date, UTC | 1 January 2027, also for both the first run and the repeat of the faults | 1 January 2027 |
| Countly 3.2.0 | Packed from commit `a044388b7` with a constant backlog and at a steady rate, and from `f75340000` in the other reading tests and both runs of the faults. Both have the same client code. For the evidence and its limit, see "Builds" below | Set up with a package built from commit `c3215918c`, which has the same client code |
| Other clients | `@countly/kafkajs` 3.1.1, packed from commit `eb1dfa462` and identical to the npm package, `@platformatic/kafka` 2.24.0, `@confluentinc/kafka-javascript` 1.11.1 (librdkafka 2.16.0) | The same versions. 3.1.1 was set up with a package built from commit `eb1dfa462` |
| Node.js | 26.15.1 | 26.15.1 |
| Kafka | 4.4.0, one broker, log in memory. Faults: three brokers | 4.4.0, one broker, log in memory |
| Machines | Google Cloud virtual machines: 4 virtual CPUs for the client, 8 for the broker. Client processor in the reading tests and the first run of the faults: Intel Xeon Platinum 8581C. The exact processor is not recorded for the broker machines, or for any machine of the [repeat of one fault](#member-removal), including the replacement | Google Cloud virtual machines, 4 virtual CPUs each, client and broker: Intel Xeon Platinum 8581C |
| Rounds planned | 8 paired rounds with a backlog, 2 at a steady rate, 3 with the shorter `fetch.queue.backoff.ms`, 2 for the late start, 4 with the new group protocol, 1 of one hour, 3 with a slow handler, 5 trials per fault, and 5 more in the repeat of one fault | 12 paired rounds, 20 for loading |

- <a name="sizes"></a>**Record sizes:** every size on this page is that of the value. The encoded record is larger, because Kafka adds its own framing, and the encoded size was not recorded. Reading and fault tests: JSON text and a key of 8 bytes, and "256 B to 10 KiB" means about equal shares of 256 B, 1 KiB, 4 KiB and 10 KiB. Sending tests: random bytes and a key of 8 bytes. Loading test: 100 bytes, no key. Comparison with `kafkajs` 2.2.4: JSON-like text, no key and no headers.
- **CPU and memory:** CPU per record is the user and system CPU time of the client process in the measured time, divided by the records handled or acknowledged in that time. Highest memory is the highest resident memory since the process started, including the warm-up. The comparison with 2.2.4 [measures memory differently](#upgrade).
- **Settings requested for every consumer in the reading and fault tests:** 1 MiB per partition and 10 MiB per fetch, a wait of at most 100 ms, checksums checked, read committed, a session timeout of 30 seconds, a heartbeat every 3 seconds, the classic group protocol, and 12 partitions. In the test of the new group protocol, the session timeout and the heartbeat were left to the client and the broker. Platformatic and Confluent do not check checksums by default. The settings in force for Confluent were read back from the library.
- **Defaults for the rest of those tests,** such as how much each library fetches ahead, and Confluent's `fetch.queue.backoff.ms` of 1,000 ms unless a table says 10 ms.
- **Sending:** 8 seconds of warm-up and 30 seconds measured. `linger` was set to 0 and the largest request to 10 MiB for Countly and Confluent. Platformatic got only `acks` and idempotence, and the rest was left at the default of each library. The settings in force were not read back. The Confluent native API takes one record at a time, and the test waits for the delivery reports of the whole group.
- **Intervals for sending:** the third lowest and the third highest of the 12 paired ratios, which is about a 95% interval of the median.
- **Load for reading and faults:** the Kafka Java producer, never a client under test. For a constant backlog it aimed to stay 262,144 records of 256 B, 65,536 of 1 KiB or 640 of 100 KiB ahead of the consumer in every partition. The other reading tests and the faults had a fixed rate.
- **First record read:** the loading test used a new group to read one topic with one partition and ten records, written beforehand. The time stops at the first delivery. This test did not check every offset, and not all the consumer settings above apply to it.
- **Order:** a new process for every run, and a different order of clients in each round. In the one-hour and slow-handler tests, each client ran on its own pair of machines instead, so those runs are not paired. The [repeat of one fault](#member-removal) used one fixed order. The reading and fault tests also used a new topic and group for every run.
- **Checks:** every consumer run of the reading and fault tests checked the offset of every record. That work is part of the CPU numbers.
- **Node.js version:** every timed reading and sending result reported here has its own record of 26.15.1, and every client process of the comparison with 2.2.4 has one in its trace. The separate check of [requests in flight](#sending) was a single process with nine observations, and none of them recorded a version. The Node.js program that ran it reported 26.15.1 immediately before. The loading test recorded no version: the Node.js program was checked on its machine before and after. In the [repeat of one fault](#member-removal), the test program and both consumers of every trial recorded 26.15.1. The fault trials of the first run recorded only the major version they asked for, 26. Their patch version comes from a check on each machine, including those used after an interruption, and all had the same Node.js program. So no observation of requests in flight, loading run or fault trial of the first run has its own record of the patch version. Results collected later must [record the full version in every run](../scripts/benchmarks/peers/README.md#published-figures).
- **Builds:** the staging records of the sending, loading and [producer memory](Performance.md#memory) tests name `c3215918c` as the source of 3.2.0. The exact installed archive was not checked separately. The tests with a constant backlog and at a steady rate used the package from `a044388b7`. The shorter `fetch.queue.backoff.ms`, the late start, the one-hour run, the slow handler, the new group protocol and both runs of the faults used one later bundle of installed packages. The checksum of 3.2.0 in the lockfile of that bundle matches the saved checksums of the package from `f75340000`. The client code of the two packages is identical. The installed files were not checked separately on every machine. All packages of 3.2.0 were built before the release, and the later merged release candidate was not benchmarked.

<a name="excluded"></a>Changes to the plan and excluded runs:

- The virtual machines could be reclaimed at any time, which interrupted several tests. Interrupted runs were repeated, and finished runs and trials were kept. In the first run of the faults, one pair of machines was replaced: its 14 finished trials were kept, and its other 49 ran on the new pair. Those 49 include its trials of the first member removal, which are not in the table. The [repeat](#member-removal) had a separate interruption. In the 5 ms wait test with the shorter `fetch.queue.backoff.ms`, the broker was lost during round 2. That partial round was discarded, and rounds 2 and 3 were run in full with a new broker and the same client machine, so each paired ratio compares runs on the same machines. Of the runs on this page, one failed and passed when repeated: a steady-rate run of Countly 3.1.1.
- One backlog run of Platformatic was left out, because it read faster than the producer could write. That leaves 7 of the 8 planned runs for 256 B.
- The tests with the shorter `fetch.queue.backoff.ms` and the late start were added after the first results.
- Three more slow-handler runs of Countly 3.2.0 were made after one of its scheduled runs did not catch up. They are [reported separately](#slow-handler).
- All 35 trials in which a second member is killed were replaced by [a repeat](#member-removal), not only the one without a clear result. The other 280 fault trials are unchanged.

## <a name="limits"></a> Limits

- **One broker with its log in memory is not a production cluster**, and neither is the one shared machine of the comparison with `kafkajs` 2.2.4. Disks, replication and network distance can change both the numbers and the order.
- The three brokers of the fault tests ran on one machine, so no fault cut the network between brokers.
- The one-hour test ran once per client, and the late start and the steady rate twice.
- Five trials per fault are too few to compare how reliable the clients are. They show what happened in these trials.
- The Confluent native test handles all records of one `consume(1000)` before the next call. Overlapping calls might be faster, and were not tried.
- Not covered: TLS, SASL, compression (except reading LZ4 in the comparison with `kafkajs` 2.2.4), transactions, share consumers, and producers during faults in comparison with the other clients.

Measure your own workload before you choose a client or change a default.

## <a name="run"></a> Run it yourself

[`scripts/benchmarks/peers/`](../scripts/benchmarks/peers/README.md) has a benchmark of reading with these clients, settings and workloads. It is a standalone rewrite, **not the program that produced the numbers on this page**, and no result here comes from it. It does not cover sending, loading or faults.

The other clients are not installed with this repository. The README there has the commands for their latest versions and for the [versions measured here](#method).
