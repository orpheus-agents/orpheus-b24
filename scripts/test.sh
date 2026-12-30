#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
# Make supplies the isolated Compose project. Each invocation owns its database.
name="b24-tests-$$"
"$@" run --rm -d --no-deps --name "$name" test-db >/dev/null
trap 'docker stop --time 2 "$name" >/dev/null 2>&1 || true' EXIT
for i in $(seq 1 30); do
  if docker exec "$name" pg_isready -h 127.0.0.1 -U postgres -d b24_test >/dev/null; then break; fi
  if [ "$i" = 30 ]; then echo "Test database failed to start" >&2; exit 1; fi
  sleep 1
done
# Baseline detection spans all schemas. Only one test package may own the database at a time.
"$@" run --rm -T --no-deps \
  -e TEST_DATABASE_URL="postgres://postgres:local-test-only@$name/b24_test?sslmode=disable" \
  tools go test -p 1 -race -count=1 -timeout 90s ./...
"$@" run --rm -T --no-deps tools python3 -IB -m unittest discover -s internal/sandbox
