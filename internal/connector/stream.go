package connector

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	api "github.com/orpheus-agents/orpheus/client"
)

type subscription struct {
	dialog       string
	session, run uuid.UUID
	cursor       int64
}

// The active set is derived from the same committed rows on startup and
// during normal polling. No in-memory handoff is needed after a POST.
func (c *Connector) streams(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	var readers sync.WaitGroup
	defer func() { cancel(); readers.Wait() }()
	active := make(map[uuid.UUID]context.CancelFunc)
	finished := make(chan uuid.UUID)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case id := <-finished:
			active[id]()
			delete(active, id)
		case <-tick.C:
			rows, err := c.DB.Query(ctx, `SELECT id,state->>'Session',state->>'Run',(state->>'Cursor')::bigint
    FROM b24_dialogs WHERE source=$1 AND state ? 'Run'`, c.source)
			if err != nil {
				return err
			}
			live := map[uuid.UUID]bool{}
			for rows.Next() {
				var sub subscription
				if err := rows.Scan(&sub.dialog, &sub.session, &sub.run, &sub.cursor); err != nil {
					rows.Close()
					return err
				}
				live[sub.run] = true
				if active[sub.run] != nil {
					continue
				}
				stream, stop := context.WithCancel(ctx)
				active[sub.run] = stop
				readers.Go(func() {
					if err := c.observe(stream, sub); err != nil && stream.Err() == nil {
						slog.Warn("Orpheus stream interrupted", "run_id", sub.run)
					}
					select {
					case finished <- sub.run:
					case <-ctx.Done():
					}
				})
			}
			if err := rows.Err(); err != nil {
				return err
			}
			for id, stop := range active {
				if !live[id] {
					stop()
				}
			}
		}
	}
}

var errInactive = errors.New("run is no longer active")

func (c *Connector) observe(ctx context.Context, sub subscription) error {
	// The same commit can contain receipts and usage after run.updated.
	// Keep the terminal event uncommitted until the stream drains.
	var final *api.Run
	var receipts []api.Message
	var saveErr error
	cursor := sub.cursor
	flush := func() error {
		if final == nil {
			return nil
		}
		event := orpheus.Update{Sequence: cursor, Value: api.RunEvent{Data: *final}}
		saveErr = c.applyEvent(ctx, sub, event, receipts...)
		return saveErr
	}
	consume := func(event orpheus.Update) error {
		if e, ok := event.Value.(api.RunEvent); ok && e.Data.ID == sub.run && terminal(e.Data.Status) {
			if final == nil {
				final = &e.Data
				cursor = event.Sequence
			} else if e.Data.Usage.TotalTokens > final.Usage.TotalTokens {
				final.Usage = e.Data.Usage
			}
			return nil
		}
		if final != nil {
			if e, ok := event.Value.(api.MessageEvent); ok && e.Data.RunID == sub.run && e.Data.Role == api.User && confirmed(e.Data) {
				receipts = append(receipts, e.Data)
			}
			return nil
		}
		if saveErr = c.applyEvent(ctx, sub, event); saveErr != nil {
			return saveErr
		}
		cursor = event.Sequence
		return nil
	}
	err := c.Core.Follow(ctx, sub.session, sub.cursor, consume, flush)
	if errors.Is(err, errInactive) {
		return nil
	}
	// A failed transaction must restart from PostgreSQL, never from a
	// cursor that has only been seen on the wire.
	if saveErr != nil {
		return saveErr
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// REST can confirm completion, but only carries the last answer part.
	// Resume from the last applied event before publishing a finished run.
	streamRejected := orpheus.Rejected(err)
	var r api.Run
	if final == nil {
		r, err = c.Core.Run(ctx, sub.session, sub.run)
	}
	if final != nil || err == nil && terminal(r.Status) && !streamRejected {
		tail, stop := context.WithTimeout(ctx, 2*time.Second)
		resumeErr := c.Core.Follow(tail, sub.session, cursor, consume, flush)
		stop()
		if errors.Is(resumeErr, errInactive) {
			return nil
		}
		if saveErr != nil {
			return saveErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if final != nil || err == nil && terminal(r.Status) {
		// Receipts may follow the terminal event. Replay even if the
		// answer is already complete, but keep it if the log is down.
		replay := ctx
		if final != nil {
			var cancel context.CancelFunc
			replay, cancel = context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
		}
		replayErr := c.Core.Replay(replay, sub.session, cursor, consume)
		if errors.Is(replayErr, errInactive) {
			return nil
		}
		if final == nil && replayErr != nil && !orpheus.Rejected(replayErr) {
			return replayErr
		}
	}
	if final != nil {
		if r.ID == uuid.Nil {
			check, cancel := context.WithTimeout(ctx, 2*time.Second)
			r, err = c.Core.Run(check, sub.session, sub.run)
			cancel()
		}
		if err == nil && r.Status == final.Status && r.Usage.TotalTokens > final.Usage.TotalTokens {
			final.Usage = r.Usage
		}
		err = flush()
		if errors.Is(err, errInactive) {
			return nil
		}
		return err
	}
	unavailable := missingRun(err) || streamRejected && orpheus.Rejected(err)
	if err != nil && !unavailable {
		return err
	}
	return c.update(ctx, sub.dialog, func(x *change) error {
		if x.s.Session != sub.session || x.s.Run != sub.run {
			return nil
		}
		if err == nil {
			return x.runUpdate(r)
		}
		s := &x.s
		if s.Completion != nil {
			// /stop already confirmed completion. A lost session cannot
			// provide any more parts, but we can still send the saved result.
			if err := x.complete(*s.Completion); err != nil {
				return err
			}
			s.dropSession()
			return nil
		}
		notice := "status_unavailable"
		if missingRun(err) {
			notice = "lost"
		} else if s.Cancel != nil {
			// Let the cancellation worker try the POST and report its outcome.
			return nil
		}
		// Once dispatch starts, submit owns the outcome. Keep its original
		// key and body until the POST succeeds or is definitively rejected.
		if p := s.Pending; p != nil && p.Unsent {
			s.Queue = slices.Insert(s.Queue, 0, p.Request)
			s.Pending = nil
		}
		s.clearCancel()
		s.Run = uuid.Nil
		s.Answers = nil
		s.Status = api.RunStatusFailed
		s.dropSession()
		x.wake(0)
		if err := x.clearProgress(); err != nil {
			return err
		}
		return x.emit("notice", c.messages.Text(notice), 0)
	})
}

func (c *Connector) applyEvent(ctx context.Context, sub subscription, event orpheus.Update, receipts ...api.Message) error {
	ended := false
	err := c.update(ctx, sub.dialog, func(x *change) error {
		s := &x.s
		if s.Session != sub.session || s.Run != sub.run {
			return errInactive
		}
		if event.Sequence <= s.Cursor {
			return nil
		}
		s.Cursor = event.Sequence
		switch e := event.Value.(type) {
		case api.RunEvent:
			if e.Data.ID == sub.run {
				for _, m := range receipts {
					if err := x.messageUpdate(m); err != nil {
						return err
					}
				}
				ended = terminal(e.Data.Status)
				return x.runUpdate(e.Data)
			}
			// A reconnect can replay the previous run's final token count.
			// Only the delta belongs to this session. Never replay the reply.
			if e.Data.ID == s.LastRun && terminal(e.Data.Status) {
				s.account(&s.LastRunTokens, e.Data.Usage.TotalTokens)
			}
		case api.MessageEvent:
			return x.messageUpdate(e.Data)
		case api.SandboxEvent:
			switch e.Data.State {
			case "deleted", "deleting", "unavailable":
				s.Version = ""
			}
		}
		return nil
	})
	if err == nil && ended {
		return errInactive
	}
	return err
}

func (x *change) runUpdate(r api.Run) error {
	if terminal(r.Status) {
		return x.complete(r)
	}
	// Replaying older events must not reopen a run for clarifications.
	if x.s.Status == api.RunStatusFinalizing {
		return nil
	}
	wasRunning := x.s.Status == api.RunStatusRunning
	x.s.observeRun(r)
	if !wasRunning && r.Status == api.RunStatusRunning && len(x.s.Queue) > 0 && x.s.Pending == nil {
		x.wake(0)
	}
	return nil
}

func (x *change) messageUpdate(m api.Message) error {
	s := &x.s
	if m.Role == api.User && m.RunID == s.Run && m.ID != uuid.Nil && confirmed(m) {
		// Delivery can beat the POST response, even across /stop.
		matches := func(op orpheus.Operation) bool {
			return op.RunID == m.RunID && op.SessionID == m.SessionID && m.ExternalKey != nil && *m.ExternalKey == op.Key.String()
		}
		if p := s.Pending; p != nil && !p.Unsent && matches(p.Op) {
			s.accept(p, api.Accepted{SessionID: m.SessionID, RunID: m.RunID, MessageID: m.ID})
			x.wake(0)
		}
		for i := range s.Follow {
			f := &s.Follow[i]
			if f.MessageID == m.ID || f.MessageID == uuid.Nil && matches(f.Op) {
				f.receipt(m)
				break
			}
		}
		return nil
	}
	if m.RunID != s.Run || m.Role != api.Assistant || m.Kind == nil || strings.TrimSpace(m.Text) == "" {
		return nil
	}
	switch *m.Kind {
	case api.Answer:
		s.addAnswer(m)
		return x.clearProgress()
	case api.Progress:
		w := x.c.Routes.Chat(s.Dialog)
		if w != nil && w.Commentary && s.canReportProgress() && m.ID != s.LastProgress {
			s.LastProgress = m.ID
			return x.emit("progress", m.Text, 0)
		}
	}
	return nil
}
