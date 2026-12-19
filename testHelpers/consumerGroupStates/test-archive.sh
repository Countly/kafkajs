#!/usr/bin/env bash
set -euo pipefail
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
cp "$(dirname "$0")"/{build.sh,prepare.py} "$fixture"
cd "$fixture"

# Stand in for the download and stop at extraction, before any build can run.
timeout() { shift; "$@"; }
curl() { cp download "$4"; }
tar() { touch extracted; return 42; }
export -f timeout curl tar

printf abc > download
echo '{"4.4.0":{"archiveSha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}}' > provenance.json
status=0
bash build.sh 4.4.0 work || status=$?
[[ "$status" == 42 && -f extracted ]]
rm extracted
printf '#!/bin/sh\ntouch ../../executed\n' > work/source/gradlew
chmod +x work/source/gradlew

expect_rejection() {
  if bash build.sh 4.4.0 work 2>error; then exit 1; fi
  grep -q 'Kafka archive digest missing or mismatched' error
  [[ ! -e extracted && ! -e executed ]]
}
printf x >> download
expect_rejection
echo '{"4.4.0":{}}' > provenance.json
expect_rejection
