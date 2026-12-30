package connector

import (
	"context"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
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
	return db.New(c.DB).PruneDeliveries(ctx, db.PruneDeliveriesParams{Source: c.source, Cutoff: cutoff})
}
