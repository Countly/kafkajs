# Peer benchmark

Measures how fast one consumer process reads a topic with `@countly/kafkajs`, [`@platformatic/kafka`](https://github.com/platformatic/kafka) and [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript), all with the same settings and the same work per record.

The code here was written for this repository, under its [license](../../../LICENSE), and uses only the public npm API of each client. Nothing in this directory is part of the npm package.

## What you need

- Linux, and Node.js 22.22 or later, or 24.6 or later. npm 12 itself needs Node.js 22.22.2, 24.15 or 26, or later. Use Node.js 26 for [figures you publish](#published-figures).
- A Kafka 4.0+ broker. The benchmark creates and deletes its own topics, with replication factor 1. Use a test broker, with its log in memory if the disk is slow.
- For the load generator, a JDK 17 or later that has the `jdk.compiler` module, because `java` compiles the source file when it starts. It was tested with Temurin JDK 21. The Java in the `apache/kafka:4.4.0` image has no compiler and does not work. The generator also needs the Kafka client libraries, which are in the `libs` directory of every [Kafka release](https://kafka.apache.org/downloads).
- The broker and the load generator on another machine than the consumer.

## Install

The repository does not declare the other clients, and nothing here installs them. Install what you want to compare yourself, into a new directory outside the repository. `@countly/kafkajs` is installed from a packed tarball, so the run measures the files that ship.

On the consumer machine, start anywhere in a checkout of this repository. `KAFKAJS` is that checkout, whose runner is used, and `SOURCE` is the source tree to measure, here the same one. Keep the shell open, because the commands below use these variables too:

```sh
KAFKAJS="$(git rev-parse --show-toplevel)"
SOURCE="$KAFKAJS"
PEERS="$(mktemp -d "$HOME/kafka-peers.XXXXXX")" &&
  echo '{ "private": true, "allowScripts": { "@confluentinc/kafka-javascript": true } }' > "$PEERS/package.json" &&
  npm pack "$SOURCE" --pack-destination "$PEERS" &&
  npm install --prefix "$PEERS" "$PEERS"/countly-kafkajs-*.tgz
echo "$PEERS"
```

`mktemp` makes a new directory every time, so nothing in an earlier one is overwritten. Use a new one for every version you measure.

That is enough for the default, which measures `@countly/kafkajs` alone. The other clients are optional.

**Before you install Confluent:** on 1 January 2027, `npm audit` reported a high-severity finding in `tar` 7.5.24, which `@confluentinc/kafka-javascript` 1.11.1 installs. To avoid it, leave Confluent out of the install. Leaving it out of `--clients` is not enough, because its packages stay installed. If it is already in `PEERS`, make a new directory with the block above first.

To compare with the latest Platformatic, without Confluent:

```sh
npm install --prefix "$PEERS" --save-exact @platformatic/kafka@latest
```

To compare with the latest version of both:

```sh
npm install --prefix "$PEERS" --save-exact @platformatic/kafka@latest @confluentinc/kafka-javascript@latest
```

- `--prefix` keeps the install, its `package.json` and its `package-lock.json` in that directory.
- npm 12 [blocks install scripts](https://docs.npmjs.com/cli/v12/commands/npm-approve-scripts) unless `allowScripts` lists the package. The script of `@confluentinc/kafka-javascript` downloads or builds its native library, and the client does not load without it.

The `countly-previous` client is an earlier release under another name:

```sh
npm install --prefix "$PEERS" --save-exact countly-kafkajs-previous@npm:@countly/kafkajs@3.1.1
```

### Pinned versions

The reading results of the [published benchmarks](../../../docs/Benchmarks.md#method) used the versions below, with `@countly/kafkajs` packed from commit `a044388b7`. That commit does not have this runner, so keep `KAFKAJS` on your checkout and export the commit to a directory of its own:

```sh
SOURCE="$(mktemp -d "$HOME/kafkajs-source.XXXXXX")" &&
  git -C "$KAFKAJS" archive a044388b7 | tar -x -C "$SOURCE"
```

Then run the first block of [Install](#install) again from the `PEERS=` line on, which makes a new directory, and add the other clients. Without Confluent and its `tar` finding:

```sh
npm install --prefix "$PEERS" --save-exact @platformatic/kafka@2.24.0 countly-kafkajs-previous@npm:@countly/kafkajs@3.1.1
```

With Confluent:

```sh
npm install --prefix "$PEERS" --save-exact @platformatic/kafka@2.24.0 @confluentinc/kafka-javascript@1.11.1 countly-kafkajs-previous@npm:@countly/kafkajs@3.1.1
```

This pins the clients, not their dependencies, which npm resolves on the day of the install. To repeat one of your own runs with the same tree, keep the `package.json`, `package-lock.json` and tarball of its directory. With `PEERS` set to that directory, and `KAFKAJS` to your checkout as above, install them again in a new one, `COPY`. The last line makes `PEERS` the copy, so the checks and examples below use it:

```sh
COPY="$(mktemp -d "$HOME/kafka-peers-copy.XXXXXX")" &&
  cp "$PEERS"/package.json "$PEERS"/package-lock.json "$PEERS"/countly-kafkajs-*.tgz "$COPY" &&
  npm ci --prefix "$COPY" &&
  PEERS="$COPY"
```

### Check the install

Dependabot does not see this directory, and the latest version of a client can still bring in a dependency with a known vulnerability. Check before you run it, and delete the directory when you are done:

```sh
npm audit --prefix "$PEERS"
npm ls --prefix "$PEERS" --all
```

Only if you installed `@confluentinc/kafka-javascript`, check that its native library loads. Skip this without it. It prints nothing when it does:

```sh
(cd "$PEERS" && node -e "require('@confluentinc/kafka-javascript')")
```

## Run

On the broker machine, start the load generator from anywhere in a checkout of this repository. `KAFKA_HOME` is the directory of the Kafka release. The port has no authentication, so keep it on a private network:

```sh
java -cp "$KAFKA_HOME/libs/*" "$(git rev-parse --show-toplevel)/scripts/benchmarks/peers/LoadGenerator.java" localhost:9092 7000
```

Then, on the consumer machine, in the shell of the install. `kafka` stands for the host name of the broker machine. Without `--clients`, `@countly/kafkajs` runs alone:

```sh
node "$KAFKAJS/scripts/benchmarks/peers/run.js" --packages "$PEERS" --broker kafka:9092 --generator kafka:7000 --workload small-records --out small.jsonl
```

To compare without Confluent, install Platformatic first and name both:

```sh
node "$KAFKAJS/scripts/benchmarks/peers/run.js" --packages "$PEERS" --broker kafka:9092 --generator kafka:7000 --workload small-records --clients countly,platformatic --out platformatic.jsonl
```

To compare with both, install both first:

```sh
node "$KAFKAJS/scripts/benchmarks/peers/run.js" --packages "$PEERS" --broker kafka:9092 --generator kafka:7000 --workload small-records --clients countly,confluent-native,platformatic --out compared.jsonl
```

To compare with the earlier release, install it as in [Install](#install) and name `countly-previous`:

```sh
node "$KAFKAJS/scripts/benchmarks/peers/run.js" --packages "$PEERS" --broker kafka:9092 --generator kafka:7000 --workload small-records --clients countly,countly-control,countly-previous --out previous.jsonl
```

Only the clients you name are loaded, and `@countly/kafkajs`, which creates the topics and reads the committed offsets. If one is not installed, `run.js` prints the command that installs it and exits with status 2 before any run.

| Option | Default | Meaning |
| --- | --- | --- |
| `--packages` | | The directory the clients are installed in. It must be outside the repository |
| `--workload` | | One of the workloads below |
| `--clients` | `countly` | Comma-separated list, see below |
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

- Every line of the output has the installed `version` of its client, also when the run failed. Quote it with the figures. A line with a `result` has the same value in `result.environment.client`, and the Node.js version in `result.environment.node`. That includes a run with reported problems, which makes `run.js` exit with status 1. A line with a top-level `error` has no `result`, so it has no Node.js version. Lines written before `version` was added have the client version only in `result`, so those with an `error` do not have it.
- Compare clients within a round, then take the median of those ratios. Report `worstTenSecondsPerSecond` beside `recordsPerSecond`.
- The `paced` workloads give every client the same rate. They compare CPU, memory, latency and lag, not throughput.
- `latencyMs` is the time from the producer's timestamp to the start of the handler, so the two machines need synchronized clocks.
- One broker without replication, TLS or disk latency is not a production cluster. Measure your own workload.

## Published figures

Use only runs on Node.js 26.x for figures you publish in this repository. Do not mix versions in one comparison. The other supported versions of Node.js work the same for your own measurements.

These rules are for every run you collect from now on:

- Record the full Node.js version, such as 26.15.1, in the result of every client and every run, from the process that was measured. This runner does it in `result.environment.node` of every line with a `result`. Any other test program, also one for faults or loading, must do the same. Check it in every result, and publish it with the figures.
- Record the source of every package: the npm version, or the commit it was packed from.
- Do not pool unrelated runs from different machines, dates or setups, and do not compare their rates. If a machine is lost, you can go on with a replacement as long as all clients of a round ran on the same machines. Repeat an interrupted round in full. Trials that are not paired, such as faults, can be finished on the replacement. Say so with the figures.
- Leave out figures from mixed or unverified versions.

Most figures of 3.2.0 were collected before the rule about recording the version was written. Their loading runs, and the fault trials of the first run, do not have the full version in each result. The [method](../../../docs/Benchmarks.md#method) says what was checked instead.

## Benchmarks of the other clients

Not used here: [`benchmarks/` of `@platformatic/kafka`](https://github.com/platformatic/kafka/tree/v2.24.0/benchmarks) and [`examples/performance/` of `@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript/tree/v1.11.1/examples/performance).
