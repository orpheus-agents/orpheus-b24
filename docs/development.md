# Development

Use Linux, Go 1.27.5, Python 3, OpenSSL, Make and Docker with Compose.
From the repository root run both CI checks. The first run downloads tools and images.

- `make check` runs static checks, builds the module, tests Go with the race
  detector against disposable PostgreSQL and runs the Python hook tests.
- `make smoke` builds the image and runs it on an isolated Docker network
  with PostgreSQL and simulated APIs. It checks migration, token rejection,
  recovery after a temporary outage, polling, one reply despite a lost
  receipt, readiness and shutdown.

Use `make fix gofix` to apply formatting and Go updates. Inspect the diff.
Follow the [review process](../AGENTS.md#development-workflow) for each pull request.

## PostgreSQL

Edit queries in `internal/store/queries/`. Run `make generate` and commit
the sqlc output in `internal/store/db/`. `make check` regenerates the
bindings in a temporary directory and fails on a diff.

Add numbered Goose migrations in `migrations/`. Test both directions
with `make test` on disposable PostgreSQL. See [migration rules](../AGENTS.md#database-and-migrations).

## Test against Orpheus

Use an isolated local API without a worker, with the `default` profile and
`codex` template. Set `TEST_ORPHEUS_URL` (host `127.0.0.1`),
`TEST_ORPHEUS_API_KEY` and `TEST_DATABASE_URL` for a disposable database.
Run `go test -count=1 -run '^TestLocalRealCore$' -v ./internal/connector`.
The test submits a task, replays the request, checks recovery and the event
stream, then cancels the task.

## Before release

1. Start with a new test bot with no commands. Follow the [setup guide](RUN.md)
   and confirm that Messenger lists `/id`, `/help`, `/status`, `/stop` and `/new`.
   Connect the test portal to a working Orpheus worker.
   Check private history, two users in a group, all commands, edits, access
   revocation and files. Restart during a run and check for duplicate answers.
2. After acceptance and review, tag the approved commit as `vX.Y.Z`.
   Only a version tag pushed to the official repository publishes an image.
   CI reads the `DOCKERHUB_USERNAME` variable and `DOCKERHUB_TOKEN` secret.
3. Run `docker buildx imagetools inspect retailcrm/orpheus-b24:X.Y.Z`.
   Confirm Linux amd64 and arm64. Pull the image and compare its
   `org.opencontainers.image.revision` label with the tagged commit.
