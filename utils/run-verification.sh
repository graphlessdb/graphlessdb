#!/bin/bash
# Verifies the Dafny proofs and regenerates the table that ties them to the C#.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

# Dafny targets .NET 8, so let it run on whichever newer runtime is installed.
export DOTNET_ROLL_FORWARD=Major

cd "$REPO_ROOT/src"
dotnet tool restore >/dev/null
dotnet dafny verify Verification/*.dfy --verification-time-limit 60

# Built outside the repository so that src/Directory.Build.props does not apply.
dotnet dafny build --no-verify Verification/LockRelease.dfy --output "$BUILD_DIR/LockRelease" >/dev/null
dotnet "$BUILD_DIR/LockRelease.dll" >"$BUILD_DIR/ReleaseDecisions.csv"
mv "$BUILD_DIR/ReleaseDecisions.csv" Verification/ReleaseDecisions.csv
