#!/usr/bin/env bash
# Opt-in. The tests create isolated homes and use local model and MCP fixtures.
set -euo pipefail
cd "$(dirname "$0")/.."

resolve_cli() {
  local path
  path=$(command -v "$1") || { printf 'Missing CLI: %s\n' "$1" >&2; return 1; }
  [[ $path == /* && -x $path ]] || { printf 'Expected an executable file: %s\n' "$1" >&2; return 1; }
  printf '%s\n' "$path"
}

AGENTD_TEST_NATIVE_CODEX=$(resolve_cli "${AGENTD_TEST_NATIVE_CODEX:-codex}")
AGENTD_TEST_NATIVE_CLAUDE=$(resolve_cli "${AGENTD_TEST_NATIVE_CLAUDE:-claude}")
AGENTD_TEST_PI_EXECUTABLE=$(resolve_cli "${AGENTD_TEST_PI_EXECUTABLE:-pi}")
export AGENTD_TEST_NATIVE_CODEX AGENTD_TEST_NATIVE_CLAUDE AGENTD_TEST_PI_EXECUTABLE
export PI_OFFLINE=1 CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1
export NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost

log=$(mktemp)
trap 'rm -f "$log"' EXIT
go test -race -count=1 -v ./internal/runtimes/codex ./internal/runtimes/claude ./internal/runtimes/pi \
  -run '^(TestNativeCodexSessionSources|TestNativeCodexManagedMCP|TestNativeClaudeRestrictedMCP|TestPiLiveManaged|TestPiLiveAuth)$' | tee "$log"
for name in TestNativeCodexSessionSources TestNativeCodexManagedMCP TestNativeClaudeRestrictedMCP TestPiLiveManaged TestPiLiveAuth; do
  grep -Fq -- "--- PASS: $name (" "$log" || { printf 'Missing or skipped: %s\n' "$name" >&2; exit 1; }
done
