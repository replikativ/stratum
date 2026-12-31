#!/usr/bin/env bash
# One disposable local store. The previous JVM must have exited before reopen.
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d "${TMPDIR:-/tmp}/stratum-worlds.XXXXXXXX")"
trap 'rm -rf "$work"' EXIT
cp="$(clojure -Spath -M:worlds)"
phase() {
  local status=0
  java --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED -cp "$cp" \
    clojure.main -m stratum.private-worlds-recovery "$1" "$work" || status=$?
  if [[ $status -ne $2 ]]; then
    echo "Unexpected exit from $1 ($status)" >&2
    exit 1
  fi
}
phase author 17
phase restore 18
phase retry 19
phase done 0
