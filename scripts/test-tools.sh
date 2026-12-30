#!/bin/sh
# Exercise the developer commands in a disposable checkout without host tools.
set -eu
tmp=$(mktemp -d)
trap 'rm -r -- "$tmp"' EXIT
cp -R .docker .github .golangci.yml Makefile Dockerfile compose.tools.yaml sqlc.yaml go.mod go.sum cmd internal migrations workflows "$tmp/"
cd "$tmp"
for tool in go gofmt python3 openssl sqlc golangci-lint shellcheck trivy; do
  printf '#!/bin/sh\necho "Unexpected host call: $0" >&2\nexit 1\n' > "$tmp/$tool"
  chmod +x "$tmp/$tool"
done
export PATH="$tmp:$PATH"
# Loading the production environment or Compose override must fail this test.
echo 'INVALID="unterminated' > .env
echo 'invalid: [' > compose.override.yaml
for uid in 0 00; do
  if make tools-build ORPHEUS_UID="$uid" COMPOSE=true >log 2>&1; then
    echo "Expected tools to reject UID $uid" >&2
    exit 1
  fi
  grep -q 'non-root' log
done
echo 'invalid: [' > .github/workflows/probe.yaml
if make workflow-check >log 2>&1; then
  echo 'Invalid .yaml workflow was not detected' >&2
  exit 1
fi
grep -q 'probe.yaml' log
cat > .github/workflows/probe.yaml <<'YAML'
on: push
jobs:
  checks:
    runs-on: ubuntu-24.04
    steps:
      - run: if true; then echo ok
YAML
if make workflow-check >log 2>&1; then
  echo 'Missing fi in a workflow step was not detected' >&2
  exit 1
fi
grep -q 'probe.yaml:.*\[shellcheck\]' log || { cat log; exit 1; }
printf '%s\n' '-- name: VerifyGeneration :one' 'SELECT 1::integer;' > internal/store/queries/probe.sql
if make generate-check >log 2>&1; then
  echo 'Missing generated query was not detected' >&2
  exit 1
fi
grep -q 'probe.sql.go' log
make generate
make generate-check
test "$(stat -c %u internal/store/db/probe.sql.go)" = "$(id -u)"
mv internal/store/queries/probe.sql internal/store/queries/renamed.sql
make generate
test ! -e internal/store/db/probe.sql.go
test -f internal/store/db/renamed.sql.go
make generate-check
cp -R internal/store/db previous
echo 'invalid SQL' > internal/store/queries/renamed.sql
if make generate >log 2>&1; then
  echo 'Invalid SQL passed generation' >&2
  exit 1
fi
diff -ru previous internal/store/db
rm internal/store/queries/renamed.sql
make generate
test ! -e internal/store/db/renamed.sql.go
make generate-check
printf '%s\n' 'FROM alpine:3.22' 'USER root' > Dockerfile
if make trivy >log 2>&1; then
  echo 'Trivy accepted a container running as root' >&2
  exit 1
fi
grep -q 'DS-0002' log || { cat log; exit 1; }
