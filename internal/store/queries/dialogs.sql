-- name: EnsureDialog :exec
INSERT INTO b24_dialogs (source, id, state) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING;

-- name: LockDialog :one
SELECT state, due FROM b24_dialogs WHERE source = $1 AND id = $2 FOR UPDATE;

-- name: SaveDialog :exec
UPDATE b24_dialogs SET state = $3, due = $4 WHERE source = $1 AND id = $2;

-- name: ListDialogs :many
SELECT id FROM b24_dialogs WHERE source = $1 AND id > $2 ORDER BY id LIMIT 256;

-- name: DueDialogs :many
SELECT id FROM b24_dialogs
WHERE source = $1 AND due <= now()
ORDER BY due, id LIMIT 32;

-- name: ActiveRuns :many
SELECT id, (state->>'Session')::uuid AS session_id, (state->>'Run')::uuid AS run_id,
       (state->>'Cursor')::bigint AS event_cursor
FROM b24_dialogs WHERE source = $1 AND state ? 'Run';

-- name: QueueStats :one
SELECT COALESCE(sum(q.messages), 0)::bigint AS pending,
       COALESCE(min(q.oldest_ms), 0)::bigint AS oldest_ms,
       count(*) FILTER (WHERE state ? 'Run') AS active,
       count(*) FILTER (WHERE state->>'Cancel' IS NOT NULL) AS cancelling,
       (SELECT count(*) FROM b24_outbox o WHERE o.source = sqlc.arg(source) AND o.status = 'queued')::bigint AS queued
FROM b24_dialogs d
CROSS JOIN LATERAL (
    SELECT count(*) AS messages, min(received) AS oldest_ms
    FROM jsonb_array_elements(NULLIF(d.state->'Queue', 'null'::jsonb)) AS item
    CROSS JOIN LATERAL (
        SELECT (item->>'Received')::bigint AS received
        UNION ALL
        SELECT (part->>'Received')::bigint FROM jsonb_array_elements(item->'More') AS part
    ) AS inputs
) q
WHERE d.source = sqlc.arg(source);

-- name: LockAdmissions :exec
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg(workflow_key)::text, 1));

-- name: OccupiedSlots :one
SELECT count(*) FROM b24_dialogs
WHERE source=$1 AND state->>'Workflow'=sqlc.arg(workflow)::text
  AND (state ? 'Run' OR state->>'Pending' IS NOT NULL OR state->>'Cancel' IS NOT NULL);

-- name: ImportPending :one
SELECT EXISTS (
    SELECT FROM b24_dialogs WHERE source=$1 AND id=$2
      AND state #>> '{Pending,Op,Key}' = sqlc.arg(operation_key)::text
      AND state->>'Run' = sqlc.arg(run_id)::text
      AND state->>'Session' = sqlc.arg(session_id)::text
      AND state->>'Status' = 'running' AND state->>'Cancel' IS NULL
);
