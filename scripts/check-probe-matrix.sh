#!/usr/bin/env bash
# Opt-in metadata probes. No inference requests or inherited account variables.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
root=$(cd "$root" && pwd -P)
for cli in codex pi claude opencode gemini; do
  command -v "$cli" >/dev/null || { printf 'missing_tool=%s\n' "$cli" >&2; exit 1; }
done
go test -race -c -o "$root/matrix.test" ./internal/app
mkdir "$root/home" "$root/tmp" "$root/cwd"
cd "$root/cwd"
proxy=http://127.0.0.1:1
env -i PATH="$PATH" HOME="$root/home" TMPDIR="$root/tmp" CI=true \
  AGENTD_TEST_PROBE_MATRIX=1 \
  PI_OFFLINE=1 OPENCODE_DISABLE_AUTOUPDATE=1 CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
  HTTP_PROXY="$proxy" HTTPS_PROXY="$proxy" http_proxy="$proxy" https_proxy="$proxy" \
  NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost \
  "$root/matrix.test" -test.v -test.timeout=2m -test.run='^TestInstalledProbeMatrix$' | tee "$root/result"
grep -q '^--- PASS: TestInstalledProbeMatrix (' "$root/result"
test "$(grep -c 'probe_result runtime=' "$root/result")" -eq 5
