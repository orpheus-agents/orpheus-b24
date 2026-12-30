# AGENTS.md

Read [README.md](README.md).

## Environment

* Go 1.27

## General rules

* Do not preserve backward compatibility.
* Choose the simplest implementation that fully meets the current requirements.
* Prefer established, well-maintained libraries over custom implementations.
* Fix the root cause of each problem.
* Suggest best practices even when they require refactoring.

## Localization

* Use the localization system for every message the connector writes to users
  in Bitrix24 Messenger, including command replies, help, notices, and errors.
* Use the configured language. Keep complete message templates in the translation
  catalogs and add each new message in every supported language.
* Preserve the language of user messages, agent commentary, and agent answers.

## Development workflow

* Compare shared Orpheus behavior with the
  [Mattermost](https://github.com/orpheus-agents/orpheus-mattermost) and
  [Telegram](https://github.com/orpheus-agents/orpheus-telegram) connectors
  and their tests. Check edge cases and cover intentional differences in tests.
* Write comprehensive tests alongside each implementation.
* Define what each metric measures in its help and in `docs/PROCESS.md`.
  Document gauge sampling and freshness. Test exported samples for success,
  local rejection, retries and cancellation when applicable.
* Pull requests:
  * Request a review from `@OrpheusReview` on every PR.
  * Before merging, wait for CI to pass and `@OrpheusReview` to finish reviewing the latest commit. The only exception to the review requirement is for final fixes after round 7.
* PR reviews:
  * Wait for the review to finish before pushing changes. Pushing changes mid-review cancels it and requires a new review request.
  * Evaluate every comment and fix valid issues. Push the fixes, reply to each comment and resolve each thread. Explain any decisions to decline feedback.
  * If you pushed changes after rounds 1–6, request another review after resolving all threads. If it is unchanged, the completed review still applies.
  * Aim for a review with no findings. Limit each PR to 7 rounds, including the first review. After round 7, push only fixes for the remaining feedback and wait for CI to pass. Put any other changes in a separate PR.

## Database and migrations

* Use sqlc for database queries and Goose for migrations.
* Edit SQL in `internal/store/queries/`, then run `make generate`; do not edit `internal/store/db/` by hand.
* Keep data changes and DDL operations in separate migrations.
* On live tables, build indexes concurrently in a separate nontransactional Goose migration. Add replacement CHECK constraints with `NOT VALID`, validate under the weaker lock, then drop the old constraint in a short catalog change.
* Before adopting a baseline, verify that runtime queries resolve the required tables in the target schema. Check column types, nullability and indexes in the PostgreSQL catalogs before recording the version. Keep writes available and test with a concurrent writer holding table locks.
* Detect existing connector tables across the dedicated database, including schemas outside `search_path`. Check the defaults and generated values that inserts rely on, including the target sequence for delivery IDs. Test that a missing default leaves the baseline unapplied.
* Check that the next sequence-backed ordering key follows all restored rows without advancing the sequence. Test an explicit delivery ID ahead of the sequence.
* Verify the immediate unique keys used by `ON CONFLICT DO NOTHING` and single-row updates. Partial indexes and included columns cannot establish those keys. For untargeted conflicts, reject deferrable unique and exclusion constraints even alongside an immediate key. Test that case and an incompatible column type.
* Test new migrations in both directions against the test database.

## Documentation

* Write in English.
* Follow Maxim Ilyakhov's "Write, Cut" principles. Be concise without losing substance.
* Prefer clear structure, diagrams, and lists over long blocks of text.
* Keep the README short. Document individual features in `docs/`.
