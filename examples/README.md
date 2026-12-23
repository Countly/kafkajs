# Examples

Three programs that run against the test cluster of this repository, over TLS and with a SASL PLAIN login.

| File | What it does |
|---|---|
| [`admin.js`](./admin.js) | Creates the topic `topic-test1` and gives it three partitions |
| [`producer.js`](./producer.js) | Sends up to 1,000 GZIP-compressed messages to `topic-test` every 3 seconds |
| [`consumer.js`](./consumer.js) | Reads `topic-test` from the beginning and logs each message |

[`prettyConsoleLogger.js`](./prettyConsoleLogger.js) is the [custom logger](../docs/CustomLogger.md) that all three use.

## Run them

You need Node.js 22 or later and Docker with the `docker compose` plugin. Run every command from the root of the repository.

```sh
npm ci
NO_LOGS=1 ./scripts/dockerComposeUp.sh
./scripts/waitForKafka.js

HOST_IP=127.0.0.1 node examples/admin.js
HOST_IP=127.0.0.1 node examples/producer.js
HOST_IP=127.0.0.1 node examples/consumer.js   # in a second terminal
```

`HOST_IP` is needed because the cluster publishes its ports on 127.0.0.1 only. Press Ctrl+C to stop a program. Stop the cluster with `docker compose down`.

For a first program without a login, see [Getting started](../README.md#getting-started).
