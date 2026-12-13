#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  printf 'Usage: %s BASELINE_ARCHIVE BASELINE_CHECKSUMS CANDIDATE_ARCHIVE CANDIDATE_CHECKSUMS\n' "$0" >&2
  exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

extract_verified_binary() {
  local archive=$1 checksums=$2 dest=$3 expected actual binary system_root
  expected=$(awk -v name="${archive##*/}" '$2 == name {print $1}' "$checksums") || return
  if command -v sha256sum >/dev/null; then
    actual=$(sha256sum < "$archive") || return
  else
    actual=$(shasum -a 256 < "$archive") || return
  fi
  if [[ ! "$expected" =~ ^[0-9a-f]{64}$ || "${actual%% *}" != "$expected" ]]; then
    printf 'SHA-256 verification failed for %s\n' "$archive" >&2
    return 1
  fi
  printf 'Verified SHA-256 for %s\n' "${archive##*/}" >&2
  mkdir "$dest" || return
  case "$archive" in
    *.tar.gz)
      binary="$dest/agentd"
      tar -xzOf "$archive" agentd > "$binary" || return
      ;;
    *.zip)
      binary="$dest/agentd.exe"
      if [[ $OSTYPE == msys* || $OSTYPE == cygwin* ]]; then
        # The Windows system bsdtar reads ZIP archives even when Git Bash has no unzip.
        system_root=$(cygpath -u "${SYSTEMROOT:-${SystemRoot:?Windows SystemRoot is required}}") || return
        "$system_root/System32/tar.exe" -xOf "$archive" agentd.exe > "$binary" || return
      else
        unzip -p "$archive" agentd.exe > "$binary" || return
      fi
      ;;
    *) printf 'Unsupported archive: %s\n' "$archive" >&2; return 2 ;;
  esac
  chmod 700 "$binary" || return
  printf '%s\n' "$binary"
}

baseline=$(extract_verified_binary "$1" "$2" "$work/baseline")
candidate=$(extract_verified_binary "$3" "$4" "$work/candidate")
cd "$root"
bash scripts/run-required-tests.sh 'TestReleaseUpgrade|TestCrashDuringApproval|TestDefaultEndpointRecovery' \
  ./scripts/release-upgrade -args -baseline "$baseline" -candidate "$candidate"
