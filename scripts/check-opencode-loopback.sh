#!/usr/bin/env bash
# Opt-in. Isolate the real OpenCode v2 process from accounts and use local fixtures.
set -euo pipefail
cd "$(dirname "$0")/.."
cli=$(command -v "${AGENTD_TEST_NATIVE_OPENCODE:-opencode}") || { echo 'Missing OpenCode v2' >&2; exit 1; }
[[ $cli == /* && -x $cli ]] || { echo 'Expected an absolute executable path for OpenCode v2' >&2; exit 1; }
export AGENTD_TEST_NATIVE_OPENCODE="$cli"
bash scripts/run-required-tests.sh 'TestNativeOpenCodeMCP|TestNativeOpenCodeApproval|TestNativeOpenCodeInventory' -race ./internal/runtimes/acp
