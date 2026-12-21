---
id: pre-releases
title: Pre-releases
---

## 3.0.0-rc.1

This release candidate is distributed through GitHub Releases only. Once the pre-release is published, download the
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

Keep the archive at that path for repeat installs, including in CI. This version is
unavailable through npm registry tags such as `next` or `latest`.

## 3.0.0-rc.0

Superseded by `3.0.0-rc.1`. The
[`3.0.0-rc.0` pre-release](https://github.com/Countly/kafkajs/releases/tag/3.0.0-rc.0) stays on GitHub
and installs the same way, with `countly-kafkajs-3.0.0-rc.0.tgz`.

The internal alpha tags (`3.0.0-alpha.N`) used during development of this fork were never published to npm.

The release process is described in [`RELEASING.md`](../RELEASING.md) at the repo root.
