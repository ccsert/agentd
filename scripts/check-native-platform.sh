#!/usr/bin/env bash
# Use the runner's native binary and default transport. No persistent Profile
# or external runtime installation is needed.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
binary="$work/agentd"
cases='TestStdioTimeout|TestStdioReapsDescendantAfterLeaderExit|TestChaos6DescendantProcessTreeReaping'
cases+='|TestProbeReapsWorkerHoldingOutputAfterLauncherExit|TestACPCloseDrainsBeforeReturning|TestACPCloseDeadlineStopsAbandonedForwarder|TestACPUnexpectedExit'
if [[ $(go env GOHOSTOS) == windows ]]; then
  binary+=.exe
  cases+='|TestStdioWindowsWaitRequiresExit|TestNamedPipeHTTPRoundTrip|TestNamedPipeDeadlinesAndAcceptCancellation'
fi
bash scripts/run-required-tests.sh "$cases" ./internal/hooks ./internal/localnet ./internal/chaos ./internal/runtimes/acp

AGENTD_CANDIDATE_VERSION=$(tr -d ' \n\r' < VERSION)
AGENTD_CANDIDATE_COMMIT=$(git rev-parse HEAD)
export AGENTD_CANDIDATE_VERSION AGENTD_CANDIDATE_COMMIT
version_pkg=agentd.dev/agentd/internal/version
CGO_ENABLED=0 go build -trimpath -buildvcs=true \
  -ldflags "-s -w -X $version_pkg.Version=$AGENTD_CANDIDATE_VERSION -X $version_pkg.Commit=$AGENTD_CANDIDATE_COMMIT" \
  -o "$binary" ./cmd/agentd
"$binary" --json version
bash scripts/run-required-tests.sh 'TestCrashDuringApproval|TestDefaultEndpointRecovery' \
  ./scripts/release-upgrade -args -candidate "$binary"
