-- name: EnqueuePart :one
INSERT INTO b24_outbox (source, dialog, generation, kind, body, reply_id, command_id,
                        requester, previous_seq, turn_no, template_id, agent_message_id, mention_user_id, mention_name)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING seq;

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
UPDATE b24_outbox SET status='discarded'
WHERE source = $1 AND dialog = $2 AND kind = 'progress' AND status = 'queued';

-- name: DiscardQueue :execrows
DELETE FROM b24_outbox WHERE source = $1 AND dialog = $2 AND status = 'queued';

-- name: RecoverInterrupted :execrows
UPDATE b24_outbox
SET status = CASE WHEN template_id IS NOT NULL AND attempts < sqlc.arg(max_attempts)::int
                  THEN 'queued' ELSE 'unknown' END
WHERE source = sqlc.arg(source) AND status = 'sending';

-- name: NextDelivery :one
-- A promoted comment can already be visible before the beginning of
-- the answer. Follow its dependencies until a regular receipt or the root.
WITH RECURSIVE candidate AS (
    SELECT o.*
    FROM b24_outbox o
    WHERE o.source = $1 AND o.status = 'queued' AND o.due <= now()
      AND NOT EXISTS (
          SELECT 1 FROM b24_outbox a WHERE a.source = o.source AND a.dialog = o.dialog
            AND COALESCE(a.answer_order,a.seq) < COALESCE(o.answer_order,o.seq)
            AND a.status IN ('queued', 'sending')
      )
    ORDER BY COALESCE(o.answer_order,o.seq) LIMIT 1
), confirmed(previous_seq, answer_order) AS (
    SELECT p.previous_seq, p.answer_order FROM b24_outbox p
    JOIN candidate o ON o.previous_seq = p.seq
    WHERE p.status = 'sent'
    UNION ALL
    SELECT p.previous_seq, p.answer_order FROM b24_outbox p
    JOIN confirmed c ON p.seq = c.previous_seq
    WHERE c.answer_order IS NOT NULL AND p.status = 'sent'
)
SELECT o.seq, o.dialog, o.generation, o.kind, o.body, o.reply_id, o.command_id,
       o.attempts, o.rejected_attempts, o.requester, o.mention_user_id, o.mention_name, o.turn_no, COALESCE(o.template_id::text, '')::text AS template_id,
       (o.previous_seq IS NULL OR EXISTS (
           SELECT 1 FROM confirmed WHERE previous_seq IS NULL OR answer_order IS NULL
       ))::boolean AS ready
FROM candidate o;

-- name: DeferDelivery :exec
UPDATE b24_outbox SET due = $2, mention_user_id = $3, mention_name = $4
WHERE seq = $1 AND status = 'queued';

-- name: ClaimDelivery :execrows
UPDATE b24_outbox SET status = $2, attempts = attempts + ($2 = 'sending')::int
WHERE seq = $1 AND status = 'queued';

-- name: FinishDelivery :execrows
UPDATE b24_outbox SET status = $2, published_id = NULLIF(sqlc.arg(message_id)::bigint, 0),
    due = $3, reply_id = $4, rejected_attempts = rejected_attempts + sqlc.arg(rejected)::boolean::int
WHERE seq = $1 AND status = 'sending';

-- name: RequeueRejectedPromotion :exec
-- The progress attempt was rejected after promotion. Keep the final
-- answer's position and dependencies but give it a fresh delivery.
UPDATE b24_outbox SET status='queued', attempts=0, rejected_attempts=0, template_id=$2, due=now()
WHERE seq=$1 AND status='sending' AND kind='answer';

-- name: ProgressParts :many
SELECT seq, agent_message_id, body, published_id, attempts FROM b24_outbox
WHERE source=$1 AND dialog=$2 AND generation=$3 AND turn_no=$4
  AND kind='progress' AND status <> 'failed' AND agent_message_id = ANY(sqlc.arg(message_ids)::uuid[])
ORDER BY seq;

-- name: PromotePart :one
-- Keep seq stable for an in-flight receipt. Allocate the final position
-- from the same sequence as new parts in this transaction.
UPDATE b24_outbox SET kind='answer', previous_seq=$2,
    answer_order=nextval(pg_get_serial_sequence('b24_outbox', 'seq')),
    status=CASE WHEN status='discarded' THEN 'queued' ELSE status END
WHERE seq=$1 AND kind='progress'
RETURNING COALESCE(answer_order,seq)::bigint AS position;

-- name: CurrentDelivery :one
SELECT kind, status, COALESCE(answer_order,seq)::bigint AS position FROM b24_outbox WHERE seq=$1;
