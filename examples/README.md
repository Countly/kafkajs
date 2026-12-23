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

node examples/admin.js
node examples/producer.js
node examples/consumer.js   # in a second terminal
```

The examples connect to the test cluster on `127.0.0.1`. Set `HOST_IP` only if your brokers are at another address. Press Ctrl+C to stop a program. Stop the cluster with `docker compose down`.

For a first program without a login, see [Getting started](../README.md#getting-started).
