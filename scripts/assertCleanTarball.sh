#!/bin/bash
# Fails when a package tarball holds a test, a fixture, spec-only JSON, a types test file or anything from otel/.
# Usage: assertCleanTarball.sh <tarball.tgz>
set -e

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <tarball.tgz>" >&2
  exit 2
fi

# Listing first, so a tarball tar cannot read fails the script instead of passing as empty.
FILES="$(tar -tzf "$1")"

if echo "$FILES" | grep -E '\.spec\.js$|__tests__/|__snapshots__/|types/tests|fixtures/|layout\.json$|\.reference\.json$'; then
  echo "tarball contains test files" >&2
  exit 1
fi

if echo "$FILES" | grep -E '^package/otel(/|$)'; then
  echo "tarball contains otel/ entries" >&2
  exit 1
fi

# Benchmark harnesses, reports and charts stay out of the tarball.
if echo "$FILES" | grep -iE '^package/((scripts/)?benchmarks(/|$)|(docs/)?benchmarks\.md$|docs/assets(/|$))'; then
  echo "tarball contains benchmark files" >&2
  exit 1
fi

# Ship exactly the public share and client telemetry guides from docs/.
for guide in ShareConsumer ClientTelemetry; do
  if ! echo "$FILES" | grep -Fxq "package/docs/$guide.md"; then
    echo "tarball is missing the $guide guide" >&2
    exit 1
  fi
  if tar -xOf "$1" "package/docs/$guide.md" | grep -E '/var/tmp/|/home/[^ /]+/|\.superpowers/'; then
    echo "$guide guide contains a local path" >&2
    exit 1
  fi
done
if echo "$FILES" | grep -E '^package/docs/' | grep -Ev '^package/docs/(ShareConsumer|ClientTelemetry)\.md$'; then
  echo "tarball contains unintended documentation" >&2
  exit 1
fi
# Local run state (end-to-end evidence, mutation-record copies) stays out of the tarball.
if echo "$FILES" | grep -E '^package/\.tmp(/|$)'; then
  echo "tarball contains local run state" >&2
  exit 1
fi
# Telemetry tooling and the package-export witness stay out of the tarball.
if echo "$FILES" | grep -E '^package/(scripts/e2e/telemetry/|.*\.jar$|.*\.proto$|types/package-exports\.mts$)'; then
  echo "tarball contains telemetry tooling" >&2
  exit 1
fi
# Attribution for the code ported from Apache Kafka (Apache-2.0 sections 4(a) and 4(d)).
for notice in NOTICE LICENSE-APACHE-2.0; do
  if ! echo "$FILES" | grep -Fxq "package/$notice"; then
    echo "tarball is missing $notice" >&2
    exit 1
  fi
done
if ! tar -xOf "$1" package/NOTICE | grep -Fq "AbstractStickyAssignor"; then
  echo "NOTICE does not name the ported Kafka file" >&2
  exit 1
fi
if ! tar -xOf "$1" package/NOTICE | grep -Fq "The Apache Software Foundation"; then
  echo "NOTICE does not carry the Apache Software Foundation attribution" >&2
  exit 1
fi
LICENSE_TEXT="$(tar -xOf "$1" package/LICENSE-APACHE-2.0)"
if ! echo "$LICENSE_TEXT" | grep -Fq "Apache License" || ! echo "$LICENSE_TEXT" | grep -Fq "Version 2.0"; then
  echo "LICENSE-APACHE-2.0 is not the Apache License 2.0 text" >&2
  exit 1
fi
