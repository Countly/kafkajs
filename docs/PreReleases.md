---
id: pre-releases
title: Pre-releases
---

## 3.0.0-rc.0

This release candidate is distributed through GitHub Releases only. Once the pre-release is published, download the
`countly-kafkajs-3.0.0-rc.0.tgz` asset from the
[GitHub pre-release](https://github.com/Countly/kafkajs/releases/tag/3.0.0-rc.0).
The source archives that GitHub generates contain the repository. The `.tgz` asset
contains the package that passed the installation checks.

Save the file in your application directory and install it there.

```sh
npm install ./countly-kafkajs-3.0.0-rc.0.tgz
```

Keep the archive at that path for repeat installs, including in CI. This version is
unavailable through npm registry tags such as `next` or `latest`.

The internal alpha tags (`3.0.0-alpha.N`) used during development of this fork were never published to npm.

The release process is described in [`RELEASING.md`](../RELEASING.md) at the repo root.
