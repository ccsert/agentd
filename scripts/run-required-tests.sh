#!/usr/bin/env bash
# A zero exit code from go test can mean the requested test was missing or skipped.
set -euo pipefail
[[ $# -ge 2 ]] || { echo "Usage: $0 'TestOne|TestTwo' PACKAGE... [-args ...]" >&2; exit 2; }
required=$1
shift
[[ $required =~ ^Test[[:alnum:]_]+(\|Test[[:alnum:]_]+)*$ ]] || exit 2
log=$(mktemp)
trap 'rm -f "$log"' EXIT
go test -v -count=1 -timeout=4m -run "^($required)$" "$@" | tee "$log"
IFS='|' read -r -a names <<< "$required"
for name in "${names[@]}"; do
  if ! grep -Eq "^--- PASS: $name [(]" "$log"; then
    printf 'Missing or skipped required test: %s\n' "$name" >&2
    exit 1
  fi
done
