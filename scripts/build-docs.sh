#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
  printf '用法：%s SITE_DIR（新目录或空目录）\n' "$0" >&2
  exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd -P)
site="$root/docs-site"
mkdir -p "$1"
out=$(cd "$1" && pwd -P)
if [[ $(ls -A "$out") ]]; then
  printf '请选择空目录：%s\n' "$out" >&2
  exit 2
fi

stage=$(mktemp -d "$site/.source.XXXXXX")
trap 'rm -rf "$stage"' EXIT
node "$site/scripts/build.mjs" "$stage" "$out"
printf '文档站构建完成 %s\n' "$out"
