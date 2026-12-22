---
id: pre-releases
title: Pre-releases
---

The current release is `3.0.0`. Install it with `npm install @countly/kafkajs`. The release candidates
below came before it and stay available for comparison.

## 3.0.0-rc.1

Superseded by `3.0.0`, which has bug fixes and no share consumer. The share consumer of the release candidates (`kafka.shareConsumer()`) can lose records: do not use it for data that you must not lose. It is planned for 3.1, with the fixes. `3.0.0-rc.1` is on npm under its exact version.

```sh
npm install @countly/kafkajs@3.0.0-rc.1
```

The same archive is on GitHub Releases. To install that file instead, download the
`countly-kafkajs-3.0.0-rc.1.tgz` and `integrity.txt` assets from the
[GitHub pre-release](https://github.com/Countly/kafkajs/releases/tag/3.0.0-rc.1).
The source archives that GitHub generates contain the repository. The `.tgz` asset
contains the package that passed the installation checks.

`integrity.txt` names the archive, its SHA-512 integrity and the commit it was built from. Check
that the archive matches it before installing; the two values must be equal.

```sh
grep '^sri:' integrity.txt
echo "sri: sha512-$(openssl dgst -sha512 -binary countly-kafkajs-3.0.0-rc.1.tgz | base64 | tr -d '\n')"
```

Save the file in your application directory and install it there.

```sh
npm install ./countly-kafkajs-3.0.0-rc.1.tgz
```

Keep the archive at that path for repeat installs, including in CI.

## 3.0.0-rc.0

Superseded by `3.0.0-rc.1`. The
[`3.0.0-rc.0` pre-release](https://github.com/Countly/kafkajs/releases/tag/3.0.0-rc.0) is on GitHub only
and its archive, `countly-kafkajs-3.0.0-rc.0.tgz`, installs the same way.

The internal alpha tags (`3.0.0-alpha.N`) used during development of this fork were never published to npm.

The release process is described in [`RELEASING.md`](../RELEASING.md) at the repo root.
