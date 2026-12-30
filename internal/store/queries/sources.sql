-- name: TryLockBot :one
SELECT pg_try_advisory_lock(hashtextextended(sqlc.arg(source)::text, 0))::boolean AS held;

-- name: EnsureSource :exec
INSERT INTO b24_sources (source) VALUES ($1) ON CONFLICT DO NOTHING;

-- name: PollExpired :one
SELECT COALESCE(last_poll < now() - interval '24 hours', false)::boolean AS expired
FROM b24_sources WHERE source = $1;

-- name: PollOffset :one
SELECT next_offset FROM b24_sources WHERE source = $1;

-- name: LockPollOffset :one
SELECT next_offset FROM b24_sources WHERE source = $1 FOR UPDATE;

-- name: CommitPoll :exec
UPDATE b24_sources SET next_offset = $2, last_poll = now() WHERE source = $1;
