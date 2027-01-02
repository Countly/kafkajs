# Contributing to @countly/kafkajs

Thank you for helping. Bugs, ideas and changes go through [issues](https://github.com/Countly/kafkajs/issues) and [pull requests](https://github.com/Countly/kafkajs/pulls). Everyone who takes part follows the [code of conduct](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/.github/CODE_OF_CONDUCT.md).

Do not report a security problem in an issue. Follow the [security policy](./SECURITY.md).

## Issues

- Search the existing issues first. If one matches yours, add your details there.
- Use the forms. A small script that shows the problem helps most.
- Kafka 4.0 or later is required.
- Issues are not a support channel for general Kafka questions.

## Pull requests

- One concern per pull request.
- Open an issue before you change the behavior of the public API. The API is a contract with existing KafkaJS users.
- Add tests for fixed or changed behavior.
- If a public interface changes, update `types/index.d.ts` and the page under `docs/`.
- If a user can notice the change, add an entry to `CHANGELOG.md`. A fix taken from upstream KafkaJS is credited there by its pull request number.

## Development

You need Node.js 22 or later, and Docker for the tests that use a broker. [Development environment](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/DevelopmentEnvironment.md) describes the setup, and [Testing](https://github.com/Countly/kafkajs/blob/66ba59464f727f4b8c46bf8680426c159d17a4a5/docs/Testing.md) describes the test suites.

```sh
npm ci
npm run lint                          # code style
npm run format:check                  # formatting
npm run test:types                    # TypeScript types
npm run test:unit                     # tests without a broker
npm run test:kafka -- "npx jest"      # all tests, on a Kafka cluster in Docker
```

## Releases

Contributors do not publish. A release is a `v*` tag on a commit of `master`. The release workflow checks the tag and the CI runs of that commit, and publishes to npm after a maintainer approves it. Maintainers follow [RELEASING.md](./RELEASING.md).
