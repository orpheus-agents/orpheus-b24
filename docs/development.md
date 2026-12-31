# Development

Use Make and Docker with Compose on Linux. Run the CI checks from the
repository root as a non-root user. [The tools image](../.docker/tools/Dockerfile)
provides Go 1.27.5, sqlc, Python, OpenSSL and the linters. The root
[Dockerfile](../Dockerfile) builds the connector image.

- `make check` runs static checks, builds the module, tests Go with the race
  detector against disposable PostgreSQL and runs the Python hook tests.
- `make trivy` runs as part of `make check`. It fails on HIGH or CRITICAL
  vulnerabilities in Go dependencies or misconfigurations in either Dockerfile.
- `sh scripts/test-tools.sh` checks the user ID guard, workflow syntax,
  ShellCheck, SQL generation and Trivy in a temporary copy.
- `make smoke` builds the image and runs it on an isolated Docker network
  with PostgreSQL and simulated APIs. It checks migration, token rejection,
  recovery after a temporary outage, polling, one reply despite a lost
  receipt, readiness and shutdown. It also checks a read-only container,
  rejection of a new bot on SIGHUP and an access change on one bot while
  both configured bots resume polling.

The tools use your UID and GID. Compose keeps the test database off host
ports and removes it after the run. The checks use `compose.tools.yaml`
and need no local bot settings.

Run `make fix gofix` to apply formatting and Go updates. Inspect the diff.
Follow the [review process](../AGENTS.md#development-workflow) for each pull request.

## PostgreSQL

Edit queries in `internal/store/queries/`. Run `make generate` and commit
the sqlc output in `internal/store/db/`. Generation removes obsolete sqlc
files only after it succeeds. `make check` regenerates the bindings in a
temporary directory and fails on a diff.

Add numbered Goose migrations in `migrations/`. Test both directions
with `make test` on disposable PostgreSQL. See [migration rules](../AGENTS.md#database-and-migrations).

When changing dispatch order or the check for earlier parts, compare
`EXPLAIN (ANALYZE, BUFFERS)` for `NextDelivery` before and after the change.
Use a backlog with queued, sending, sent and promoted parts. Check that
the scan stops at the first eligible part without sorting the queue and
that the check for earlier parts uses the delivery ID.

## Test against Orpheus

Use an isolated local API without a worker, with the `default` profile and
`codex` template. Export `TEST_ORPHEUS_URL` (host `127.0.0.1`),
`TEST_ORPHEUS_API_KEY` and `TEST_DATABASE_URL` for a disposable database.
Run `make test-core`. Only this optional test uses Docker host networking.
The test submits a task, replays the request, checks recovery and the event
stream, then cancels the task.

## Before release

1. Follow the [setup guide](RUN.md) with a test bot. Test registration on a
   new bot. For an existing bot, verify the five commands without registering
   them again. Check `/id`, `/help`, `/status`, `/stop` and `/new` in Messenger.
   Connect the test portal to a working Orpheus worker.
   Check history, edits, access revocation, batching, Markdown and activity.
   Check attachments on session replacement and during an active run.
   In a private test group with two users, verify mentions, quoted replies
   and plain names. With a `supervisor`, check earlier discussion and name
   triggers. Check that a failed run preserves its answer. Restart during
   a run and check for duplicates. Record which scenarios were simulated.
2. After acceptance and review, tag the approved commit as `vX.Y.Z`.
   Only a version tag pushed to the official repository publishes an image.
   CI reads the `DOCKERHUB_USERNAME` variable and `DOCKERHUB_TOKEN` secret.
3. Run `docker buildx imagetools inspect retailcrm/orpheus-b24:X.Y.Z`.
   Confirm Linux amd64 and arm64. Pull the image and compare its
   `org.opencontainers.image.revision` label with the tagged commit.
