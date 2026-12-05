#!/bin/bash
# Fails on a high or critical advisory in a locked production graph (root and otel/).
# Development advisories are printed for the log and never fail the run.
set -u

status=0
for dir in . otel; do
  echo "== production advisories: $dir"
  (cd "$dir" && npm audit --omit=dev --package-lock-only --audit-level=high) || status=1
  echo "== all advisories (report only): $dir"
  (cd "$dir" && npm audit --package-lock-only) || true
done
exit $status
