#!/bin/bash
# Runs the DynamoDB transaction tests against DynamoDB Local, in a temporary container.
# If GRAPHLESSDB_DYNAMODB_ENDPOINT is already set, uses that instead.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"

if [ -z "${GRAPHLESSDB_DYNAMODB_ENDPOINT:-}" ]; then
  CONTAINER="$(docker run --rm -d -p 127.0.0.1::8000 amazon/dynamodb-local:3.3.2)"
  trap 'docker stop "$CONTAINER" >/dev/null' EXIT
  PORT="$(docker port "$CONTAINER" 8000/tcp | head -1 | sed 's/.*://')"
  export GRAPHLESSDB_DYNAMODB_ENDPOINT="http://127.0.0.1:$PORT"
  # Any response, even an error, means that it is ready
  curl -s -o /dev/null --retry 30 --retry-delay 1 --retry-all-errors "$GRAPHLESSDB_DYNAMODB_ENDPOINT"
fi

dotnet test "$REPO_ROOT/src/GraphlessDB.Storage.DynamoDB.Tests" --filter "FullyQualifiedName~DynamoDBLocalTests"
