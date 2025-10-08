#!/usr/bin/env bash
set -euo pipefail

host="$1"
shift
cmd="$@"

until pg_isready -h "$host" -p 5432 -U "${POSTGRES_USER:-postgres}" >/dev/null 2>&1; do
  echo "Waiting for $host..."
  sleep 2
done

echo "$host is ready. Running: $cmd"
exec $cmd
