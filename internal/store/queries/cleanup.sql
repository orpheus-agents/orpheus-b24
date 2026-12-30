-- name: PruneDeliveries :exec
WITH old AS (
    SELECT o.seq, o.body <> '' AS has_body,
           (o.status = 'sent' AND o.published_id IS NOT NULL
            AND o.generation = (d.state->>'Generation')::bigint) AS keep_id
    FROM b24_outbox o JOIN b24_dialogs d ON d.source = o.source AND d.id = o.dialog
    WHERE o.source = $1 AND o.created_at < sqlc.arg(cutoff)::timestamptz
      AND o.status IN ('sent', 'discarded')
      -- An unfinished run can still reuse a comment as a final answer.
      AND NOT (o.kind = 'progress' AND o.agent_message_id IS NOT NULL AND d.state ? 'Run'
               AND o.generation = (d.state->>'Generation')::bigint
               AND o.turn_no = (d.state->>'Turn')::bigint)
      AND NOT EXISTS (
          SELECT 1 FROM b24_outbox p WHERE p.previous_seq = o.seq AND p.status IN ('queued', 'sending')
      )
), batch AS (
    SELECT * FROM old WHERE NOT keep_id OR has_body ORDER BY seq LIMIT 1000
), redacted AS (
    UPDATE b24_outbox SET body = '', mention_user_id = NULL, mention_name = NULL
    FROM batch b WHERE b.seq = b24_outbox.seq AND b.keep_id
)
DELETE FROM b24_outbox o USING batch b WHERE o.seq = b.seq AND NOT b.keep_id;
