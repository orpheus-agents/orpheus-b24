package connector

import (
	"context"
	"time"
)

const DefaultRetentionDays = 30

// Keep unresolved deliveries and the predecessor of a pending part.
// A v2 reply can still refer to any published ID in the current dialog.
// Erase its text but keep the ID until the next reset.
func (c *Connector) prune(ctx context.Context) error {
	if c.RetentionDays <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cutoff := time.Now().AddDate(0, 0, -c.RetentionDays)
	_, err := c.DB.Exec(ctx, `WITH old AS (
    SELECT o.seq, o.body<>'' AS has_body, (o.status='sent' AND o.published_id IS NOT NULL
       AND o.generation=(d.state->>'Generation')::bigint) AS keep_id
    FROM b24_outbox o JOIN b24_dialogs d ON d.source=o.source AND d.id=o.dialog
    WHERE o.source=$1 AND o.created_at<$2 AND o.status IN ('sent','discarded')
      AND NOT EXISTS (SELECT FROM b24_outbox p WHERE p.previous_seq=o.seq
                      AND p.status IN ('queued','sending'))
), batch AS (
    SELECT * FROM old WHERE NOT keep_id OR has_body
    ORDER BY seq LIMIT 1000
), redacted AS (
    UPDATE b24_outbox SET body='' FROM batch b WHERE b.seq=b24_outbox.seq AND b.keep_id
)
DELETE FROM b24_outbox o USING batch b WHERE o.seq=b.seq AND NOT b.keep_id`, c.source, cutoff)
	return err
}
