#!/bin/bash
# Checks the TLA+ specifications in src/Verification/tla with TLC. Each .cfg file is a scenario, and says what to expect:
# that it passes, or that it breaks the property named, as the design did before a bug was fixed.
# Needs Java. TLC is downloaded the first time, and its checksum is checked every time. It is a copy that this repository
# keeps as a release, because the TLA+ project replaces the file in its own.
set -euo pipefail

VERSION=1.8.0-52a6ba2
SHA256=660e7b331afbf57249801377f8352d12d953c838bf94e1dedd6b4c42bc6766c8
SPECS="$(cd "$(dirname "${BASH_SOURCE[0]}")/../src/Verification/tla" && pwd)"
JAR="${TLA2TOOLS_JAR:-${XDG_CACHE_HOME:-$HOME/.cache}/graphlessdb/tla2tools-$VERSION.jar}"
JOBS="${TLA_JOBS:-4}"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

if [ ! -f "$JAR" ]; then
  mkdir -p "$(dirname "$JAR")"
  curl -fsSL -o "$JAR.part" "https://github.com/graphlessdb/graphlessdb/releases/download/tla2tools-$VERSION/tla2tools.jar"
  mv "$JAR.part" "$JAR"
fi
echo "$SHA256  $JAR" | shasum -a 256 -c - >/dev/null || { echo "$JAR is not the expected file" >&2; exit 1; }
if [ "${1:-}" = "--download" ]; then
  echo "$JAR"
  exit
fi

# The TLA+ in Transactions.tla is translated from the PlusCal above it
cp "$SPECS"/* "$BUILD_DIR"
cd "$BUILD_DIR"
java -cp "$JAR" pcal.trans -nocfg Transactions.tla >pcal.out || { cat pcal.out >&2; exit 1; }
if [ "${1:-}" = "--translate" ]; then
  cp Transactions.tla "$SPECS/Transactions.tla"
else
  diff -u "$SPECS/Transactions.tla" Transactions.tla || { echo "Run utils/run-tla.sh --translate" >&2; exit 1; }
fi

check() {
  local name="$1" module expect output result status=0
  module="$(sed -n 's/^\\\* Module: //p' "$name.cfg")"
  expect="$(sed -n 's/^\\\* Expect: //p' "$name.cfg")"
  output="$name.out"
  java -Xmx3g -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers 2 -lncheck final -noGenerateSpecTE \
    -metadir "$BUILD_DIR/$name.states" -config "$name.cfg" "$module" >"$output" 2>&1 || status=$?
  if [ "$status" = 0 ] && grep -q '^Model checking completed. No error has been found' "$output"; then
    result=pass
  else
    result="$(sed -nE 's/^Error: (Invariant|Temporal property) ([A-Za-z]+) (is|was) violated.*/\2/p' "$output" | head -1)"
  fi
  if [ -n "$result" ] && [ "$result" = "$expect" ]; then
    echo "ok   $name: $result, $(sed -nE 's/^[0-9]+ states generated, ([0-9]+ distinct states) found.*/\1/p' "$output" | tail -1)"
  else
    echo "FAIL $name: expected $expect, but got ${result:-an error}"
    tail -60 "$output"
    return 1
  fi
}
export -f check
export JAR BUILD_DIR

"$(dirname "$SPECS")/../../utils/check-ledger.py" --at-least scenarios "$(ls -- *.cfg | wc -l)"

# The slowest are first, so that they do not run alone at the end
ls -- *.cfg | sed 's/\.cfg$//' | awk '{print ($0 ~ /^(Housekeeping|ThreeClients)$/ ? 0 : 1), $0}' | sort | cut -d' ' -f2 \
  | xargs -P "$JOBS" -I{} bash -c 'set -uo pipefail; check "$1"' _ {}
