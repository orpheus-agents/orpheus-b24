#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
name="b24-tests-$$"
cleanup() {
  docker stop --time 2 "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker run --rm -d --name "$name" --tmpfs /var/lib/postgresql/data \
  -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=local-test-only -e POSTGRES_DB=b24_test postgres:16.10 >/dev/null
for i in $(seq 1 30); do
  if docker exec "$name" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
address=$(docker port "$name" 5432/tcp)
export TEST_DATABASE_URL="postgres://postgres:local-test-only@$address/b24_test?sslmode=disable"
unset TEST_ORPHEUS_URL TEST_ORPHEUS_API_KEY
go test -race -count=1 -timeout 90s ./...
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s internal/sandbox
