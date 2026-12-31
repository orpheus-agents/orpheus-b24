package connector

import (
	"context"
	"slices"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
	api "github.com/orpheus-agents/orpheus/client"
)

// An import never counts as delivery. Keep it editable and cancellable
// until the manifest is installed and the subsequent POST is reserved.
func (c *Connector) importFiles(ctx context.Context, id string, p submission, timeout time.Duration) error {
	limit, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	op := p.Op
	matches := func(s *state) bool {
		return s.Pending != nil && s.Pending.Op.Key == op.Key && s.Run == op.RunID && s.Session == op.SessionID && s.Status == api.RunStatusRunning && s.Cancel == nil
	}
	check := db.ImportPendingParams{Source: c.source, ID: id, OperationKey: op.Key.String(), RunID: op.RunID.String(), SessionID: op.SessionID.String()}
	current := func() bool {
		if active, err := db.New(c.DB).ImportPending(limit, check); err != nil || !active {
			return false
		}
		r, err := c.Core.Run(limit, op.SessionID, op.RunID)
		return err == nil && r.Status == api.RunStatusRunning
	}
	ready := false
	if c.Box != nil && c.Download != nil {
		session, err := c.Core.Session(limit, op.SessionID)
		b := session.Sandbox
		if err == nil && session.ActiveRunID != nil && *session.ActiveRunID == op.RunID && b.ID != nil && b.Workspace != nil && b.State == api.SandboxStateStateReady {
			ready = c.Box.Import(limit, sandbox.Workspace{ID: *b.ID, Dir: *b.Workspace}, *p.Import, c.Download, current) == nil && current()
		}
	}
	// A committed reset or edit already owns the new dialog state.
	if ctx.Err() != nil {
		return nil
	}
	return c.update(ctx, id, func(x *change) error {
		s := &x.s
		if s.Pending == nil || s.Pending.Op.Key != op.Key {
			return nil
		}
		if ready && matches(s) {
			s.Pending.Import = nil
		} else {
			s.Pending = nil
			p.Request.WaitForEnd = true
			s.Queue = slices.Insert(s.Queue, 0, p.Request)
		}
		x.wake(0)
		return nil
	})
}
