#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
image=${1:-orpheus-b24:local}
: "${ORPHEUS_TOOLS_IMAGE:?Run make smoke}"
prefix="b24-smoke-$$"
tmp=$(mktemp -d)
cleanup() {
  docker rm -f "$prefix-app" "$prefix-api" "$prefix-db" >/dev/null 2>&1 || true
  docker network rm "$prefix" >/dev/null 2>&1 || true
  rm -r -- "$tmp"
}
trap cleanup EXIT
docker network create --internal "$prefix" >/dev/null
sed 's/allowed_user_ids: \[\]/allowed_user_ids: [12]/' workflows/assistant.md > "$tmp/assistant.md"

# The connector runs as UID 65532, even when the host uses umask 077.
chmod 0644 "$tmp/assistant.md"
docker run -d --name "$prefix-db" --network "$prefix" --network-alias b24-db --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD=mock postgres:16.10 >/dev/null
docker run -d --name "$prefix-api" --network "$prefix" --network-alias fixture \
  -v "$PWD/scripts/mock.py:/mock.py:ro" "$ORPHEUS_TOOLS_IMAGE" \
  sh -ec 'openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=fixture \
      -addext subjectAltName=DNS:fixture -keyout /tmp/key.pem -out /tmp/cert.pem 2>/dev/null
    exec python3 /mock.py' >/dev/null
for i in $(seq 1 30); do
  if docker exec "$prefix-db" pg_isready -h 127.0.0.1 -U postgres >/dev/null &&
     docker exec "$prefix-api" python3 -c 'from urllib.request import urlopen; urlopen("http://127.0.0.1:8000/state",timeout=3).close()' 2>/dev/null; then
    break
  fi
  if [ "$i" = 30 ]; then
    echo "Database or API fixture failed to start" >&2
    exit 1
  fi
  sleep 1
done
docker cp "$prefix-api:/tmp/cert.pem" "$tmp/cert.pem"
chmod 0644 "$tmp/cert.pem"
dsn='postgres://postgres:mock@b24-db:5432/postgres?sslmode=disable'
# Verify the CLI explains a rejected upgrade without printing the DSN.
docker exec "$prefix-db" createdb -U postgres legacy
docker exec -i "$prefix-db" psql -X -v ON_ERROR_STOP=1 -U postgres -d legacy < migrations/testdata/v0.1.0.sql >/dev/null
docker exec "$prefix-db" psql -X -U postgres -d legacy -c 'DROP INDEX b24_pending' >/dev/null
legacy='postgres://postgres:mock@b24-db:5432/legacy?sslmode=disable'
if docker run --rm --network "$prefix" -e DATABASE_URL="$legacy" "$image" migrate up >"$tmp/upgrade" 2>&1; then
  echo "Accepted an incomplete baseline" >&2
  exit 1
fi
grep -q 'incomplete v0.1.0 connector schema.*docs/STORAGE.md#repair-the-baseline' "$tmp/upgrade"
if grep -Eq 'postgres:|mock|b24-db' "$tmp/upgrade"; then
  echo "Migration diagnostic exposed connection details" >&2
  exit 1
fi
docker run --rm --network "$prefix" -e DATABASE_URL="$dsn" "$image" migrate up
set -- --network "$prefix" -v "$tmp/assistant.md:/workflows/assistant.md:ro" \
  -v "$tmp/cert.pem:/cert.pem:ro" -e SSL_CERT_FILE=/cert.pem \
  -e LISTEN_ADDR=:8080 -e DATABASE_URL="$dsn" \
  -e B24_WEBHOOK_URL=https://fixture:8443/rest/1/test/ \
  -e ORPHEUS_BASE_URL=http://fixture:8000 -e ORPHEUS_API_KEY=mock-core
docker run --rm "$@" "$image" check
if docker run --rm "$@" -e B24_BOT_TOKEN=bad "$image" validate >"$tmp/rejected" 2>&1; then
  echo "Failed to reject invalid bot credentials" >&2
  exit 1
fi
grep -q 'expected owned bot' "$tmp/rejected" || { cat "$tmp/rejected" >&2; exit 1; }
set -- "$@" -e B24_BOT_TOKEN=mock-bot
docker run --rm "$@" "$image" validate
docker run -d --name "$prefix-app" --network-alias connector "$@" "$image" serve >/dev/null
for i in $(seq 1 22); do
  if docker exec "$prefix-api" python3 -c 'import json,urllib.request,sys;state=json.load(urllib.request.urlopen("http://127.0.0.1:8000/state"));sys.exit(state != dict(posts=1,answers=1,committed=True,replays=1))' &&
     [ "$(docker exec "$prefix-db" psql -U postgres -Atc "SELECT count(*) FROM b24_outbox WHERE status='sent' AND published_id=17 AND attempts=2")" = 1 ]; then
    docker exec "$prefix-app" /orpheus-b24 healthcheck
    docker stop --time 10 "$prefix-app" >/dev/null
    test "$(docker inspect --format '{{.State.ExitCode}}' "$prefix-app")" = 0
    echo "OK: Bitrix24 -> PostgreSQL -> Orpheus -> Bitrix24, one answer"
    exit 0
  fi
  sleep 1
done
docker logs "$prefix-app"
docker logs "$prefix-api"
exit 1
