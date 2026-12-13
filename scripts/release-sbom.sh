#!/usr/bin/env bash
# GoReleaser invokes this once per archive, from dist/.
set -euo pipefail

fail() { printf 'Release verification failed: %s\n' "$1" >&2; exit 1; }

[[ $# == 2 ]] || fail "expected an archive and an SPDX filename"
archive=$1
document=$2
[[ "$archive" =~ ^agentd_[a-zA-Z0-9.+-]+_((darwin|linux)_(amd64|arm64)\.tar\.gz|windows_amd64\.zip)$ ]] ||
  fail "unexpected target archive"
[[ "$document" == "$archive.sbom.json" ]] || fail "unexpected document name"

case "${AGENTD_RELEASE_PHASE:-}" in
  candidate)
    [[ -z ${AGENTD_VERIFIED_DIR:-} && -z ${AGENTD_MANIFEST_SHA256:-} ]] || fail "unexpected candidate inputs"
    exec syft "$archive" --output "spdx-json=$document" --enrich all
    ;;
  verify) ;;
  *) fail "unknown or missing release phase" ;;
esac

approved=${AGENTD_VERIFIED_DIR:-}
expected=${AGENTD_MANIFEST_SHA256:-}
[[ "$approved" == /* && -d "$approved" && ! "$approved" -ef . ]] || fail "missing independent candidate directory"
[[ "$expected" =~ ^[0-9a-f]{64}$ ]] || fail "missing candidate manifest digest"

sha256() {
  if command -v sha256sum >/dev/null; then
    sha256sum < "$1" | awk '{ print $1 }'
  else
    shasum -a 256 < "$1" | awk '{ print $1 }'
  fi
}

manifest="$approved/checksums.txt"
[[ "$(sha256 "$manifest")" == "$expected" ]] || fail "candidate manifest changed"
for file in "$archive" "$document"; do
  digest=$(awk -v name="$file" '$2 == name {print $1}' "$manifest")
  [[ "$digest" =~ ^[0-9a-f]{64}$ && -f "$approved/$file" && ! -L "$approved/$file" ]] || fail "missing or ambiguous $file"
  [[ "$(sha256 "$approved/$file")" == "$digest" ]] || fail "$file checksum mismatch"
done
cmp -s "$approved/$archive" "$archive" || fail "rebuilt archive differs from candidate: $archive"
cp "$approved/$document" "$document"
printf 'Verified release archive and SPDX document: %s\n' "$archive"
