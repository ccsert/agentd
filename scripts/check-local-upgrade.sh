#!/usr/bin/env bash
# Rehearse a source upgrade with local tags, cached Go modules and disposable
# Profiles. Published release archives are checked separately by release CI.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
export GIT_NO_LAZY_FETCH=1 GOWORK=off GOPROXY=off GONOPROXY=none

if [[ $# -eq 0 ]]; then
  set -- v0.18.2 v0.19.0
fi
commits=()
for tag in "$@"; do
  if [[ ! $tag =~ ^v0\.[0-9]+\.[0-9]+$ ]]; then
    printf 'Usage: %s [v0.MINOR.PATCH ...]\n' "$0" >&2
    exit 2
  fi
  if ! sha=$(git rev-parse --verify --quiet "refs/tags/$tag^{commit}"); then
    printf 'Missing local baseline tag: %s\n' "$tag" >&2
    exit 1
  fi
  commits+=("$sha")
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
work=$(cd "$work" && pwd -P)
GOOS=$(go env GOHOSTOS)
GOARCH=$(go env GOHOSTARCH)
export GOOS GOARCH
platform="${GOOS}_${GOARCH}"
binary=agentd
extension=tar.gz
if [[ $GOOS == windows ]]; then
  binary=agentd.exe
  extension=zip
fi

package_binary() (
  local directory=$1 archive=$2 system_root
  cd "$directory"
  if [[ $extension == tar.gz ]]; then
    tar -czf "$archive" "$binary"
  elif command -v zip >/dev/null; then
    zip -q "$archive" "$binary"
  else
    system_root=$(cygpath -u "${SYSTEMROOT:-${SystemRoot:?Windows SystemRoot is required}}")
    "$system_root/System32/tar.exe" -a -cf "$archive" "$binary"
  fi
  if command -v sha256sum >/dev/null; then
    sha256sum "$archive" > checksums.txt
  else
    shasum -a 256 "$archive" > checksums.txt
  fi
)

AGENTD_CANDIDATE_VERSION=$(tr -d ' \n\r' < VERSION)
AGENTD_CANDIDATE_COMMIT=$(git rev-parse --verify 'HEAD^{commit}')
export AGENTD_CANDIDATE_VERSION AGENTD_CANDIDATE_COMMIT
make version-check build COMMIT="$AGENTD_CANDIDATE_COMMIT"
candidate="$work/candidate"
mkdir "$candidate"
cp bin/agentd "$candidate/$binary"
archive="agentd_${AGENTD_CANDIDATE_VERSION}_$platform.$extension"
package_binary "$candidate" "$archive"

index=0
for tag in "$@"; do
  AGENTD_BASELINE_COMMIT=${commits[$index]}
  AGENTD_BASELINE_VERSION=${tag#v}
  export AGENTD_BASELINE_VERSION AGENTD_BASELINE_COMMIT
  baseline="$work/baseline-$index"
  index=$((index + 1))
  mkdir -p "$baseline/src"
  git archive --format=tar "$AGENTD_BASELINE_COMMIT" | tar -xf - -C "$baseline/src"
  (
    cd "$baseline/src"
    if [[ $(tr -d ' \n\r' < VERSION) != "$AGENTD_BASELINE_VERSION" ]]; then
      printf 'Local tag %s does not match its VERSION file\n' "$tag" >&2
      exit 1
    fi
    CGO_ENABLED=0 go build -mod=readonly -buildvcs=false \
      -ldflags "-s -w -X agentd.dev/agentd/internal/version.Version=$AGENTD_BASELINE_VERSION -X agentd.dev/agentd/internal/version.Commit=$AGENTD_BASELINE_COMMIT" \
      -o "../$binary" ./cmd/agentd
  )
  old_archive="agentd_${AGENTD_BASELINE_VERSION}_$platform.$extension"
  package_binary "$baseline" "$old_archive"
  printf 'Local rehearsal on %s: %s (%s) -> %s (%s)\n' "$platform" "$tag" "$AGENTD_BASELINE_COMMIT" "$AGENTD_CANDIDATE_VERSION" "$AGENTD_CANDIDATE_COMMIT"
  bash scripts/check-release-upgrade.sh \
    "$baseline/$old_archive" "$baseline/checksums.txt" "$candidate/$archive" "$candidate/checksums.txt"
done
