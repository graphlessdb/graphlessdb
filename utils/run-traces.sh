#!/bin/bash
# Records what the C# does while clients read and write the same items at once, and checks with TLC that Transactions.tla,
# ScopeCache.tla, Events.tla, StoreCalls.tla, KeySchemas.tla, GraphCalls.tla, QueryCalls.tla and Retries.tla allow all of it. If a run is not allowed, TLC says which
# line of which run it could not follow. To keep the recordings, give a directory for them. To record different runs, set GRAPHLESSDB_TRACE_SEED.
# Needs .NET, Java, and what utils/run-tla.sh downloads.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAR="$("$ROOT/utils/run-tla.sh" --download)"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
TRACES="${1:-$WORK_DIR}"
mkdir -p "$TRACES"
TRACES="$(cd "$TRACES" && pwd)"

FAILED=0
GRAPHLESSDB_TRACE_DIRECTORY="$TRACES" dotnet test "$ROOT/src/GraphlessDB.Storage.DynamoDB.Tests" \
  --filter "FullyQualifiedName~TraceTests" --nologo --verbosity quiet || FAILED=1

check() {
  local name="$1" output="$WORK_DIR/$1.out"
  # Large sets need a large stack. The library path is where the specification that the recordings extend is
  if (cd "$TRACES" && java -Xss8m -Xmx3g -XX:+UseParallelGC "-DTLA-Library=$SPECS" -cp "$JAR" tlc2.TLC -workers 1 \
      -noGenerateSpecTE -metadir "$WORK_DIR/$name.states" -config "$name.cfg" "$name") >"$output" 2>&1 \
      && grep -q '^Model checking completed. No error has been found' "$output"; then
    echo "ok   $name: $(grep -c '^<<\[by' "$TRACES/$name.tla") runs, $(grep -c 'by |->' "$TRACES/$name.tla") lines"
  else
    echo "FAIL $name"
    grep 'NOT ALLOWED' "$output" || tail -60 "$output"
    return 1
  fi
}
export -f check
export JAR WORK_DIR TRACES SPECS="$ROOT/src/Verification/tla"

# Fails if there are none, or fewer than there were
"$ROOT/utils/check-ledger.py" --at-least runsPerSeed "$(cat "$TRACES"/Trace*.tla | grep -c '^<<\[by')" || FAILED=1
ls -- "$TRACES"/Trace*.cfg | xargs -n 1 basename | sed 's/\.cfg$//' \
  | xargs -P "${TLA_JOBS:-4}" -I{} bash -c 'set -uo pipefail; check "$1"' _ {}
exit "$FAILED"
