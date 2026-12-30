-- name: EnqueuePart :one
INSERT INTO b24_outbox (source, dialog, generation, kind, body, reply_id, command_id,
                        requester, previous_seq, turn_no, template_id, agent_message_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING seq;

-- name: SentMessage :one
SELECT EXISTS (
    SELECT 1 FROM b24_outbox WHERE source = $1 AND dialog = $2 AND generation = $3
      AND published_id = sqlc.arg(message_id)::bigint AND status = 'sent'
);

-- name: PendingAnswer :one
SELECT EXISTS (
    SELECT 1 FROM b24_outbox WHERE source = $1 AND dialog = $2 AND generation = $3
      AND kind = 'answer' AND status IN ('queued', 'sending')
);

-- name: DiscardProgress :execrows
DELETE FROM b24_outbox
WHERE source = $1 AND dialog = $2 AND kind = 'progress' AND status = 'queued';

-- name: DiscardQueue :execrows
DELETE FROM b24_outbox WHERE source = $1 AND dialog = $2 AND status = 'queued';

-- name: RecoverInterrupted :execrows
UPDATE b24_outbox
SET status = CASE WHEN template_id IS NOT NULL AND attempts < sqlc.arg(max_attempts)::int
                  THEN 'queued' ELSE 'unknown' END
WHERE source = sqlc.arg(source) AND status = 'sending';

-- name: NextDelivery :one
SELECT o.seq, o.dialog, o.generation, o.kind, o.body, o.reply_id, o.command_id,
       o.attempts, o.requester, o.turn_no, COALESCE(o.template_id::text, '')::text AS template_id,
       (o.previous_seq IS NULL OR EXISTS (
           SELECT 1 FROM b24_outbox prior WHERE prior.seq = o.previous_seq AND prior.status = 'sent'
       ))::boolean AS ready
FROM b24_outbox o
WHERE o.source = $1 AND o.status = 'queued' AND o.due <= now()
  AND NOT EXISTS (
      SELECT 1 FROM b24_outbox a WHERE a.source = o.source AND a.dialog = o.dialog
        AND a.seq < o.seq AND a.status IN ('queued', 'sending')
  )
ORDER BY o.seq LIMIT 1;

-- name: DeferDelivery :exec
UPDATE b24_outbox SET due = $2 WHERE seq = $1 AND status = 'queued';

-- name: ClaimDelivery :execrows
UPDATE b24_outbox SET status = $2, attempts = attempts + ($2 = 'sending')::int
WHERE seq = $1 AND status = 'queued';

-- name: FinishDelivery :execrows
UPDATE b24_outbox SET status = $2, published_id = NULLIF(sqlc.arg(message_id)::bigint, 0),
    due = $3, reply_id = $4
WHERE seq = $1 AND status = 'sending';

-- name: ProgressParts :many
SELECT seq, body, published_id, status FROM b24_outbox
WHERE source=$1 AND dialog=$2 AND generation=$3 AND turn_no=$4
  AND kind='progress' AND agent_message_id=$5 ORDER BY seq;

-- name: PromoteParts :exec
UPDATE b24_outbox SET kind='answer' WHERE seq=ANY(sqlc.arg(ids)::bigint[]);

-- name: CurrentDelivery :one
SELECT kind, status FROM b24_outbox WHERE seq=$1;
