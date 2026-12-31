package connector

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
	api "github.com/orpheus-agents/orpheus/client"
)

// step reserves at most one network operation. The caller serializes steps
// per dialog. Input (including /new) can still arrive during any HTTP call.
func (c *Connector) step(ctx context.Context, id string) error {
	var do func() error
	var endImport func()
	err := c.update(ctx, id, func(x *change) error {
		s := &x.s
		x.due = nil
		w := c.Routes.Chat(s.Dialog)
		switch {
		case s.Cancel != nil:
			op := *s.Cancel
			requested := s.CancelRequested
			do = func() error { return c.cancel(ctx, id, op, requested) }
		case w == nil || w.ID != s.Workflow:
			return nil
		case w.Draining:
			return nil
		case s.Pending != nil:
			p := *s.Pending
			if p.Import != nil {
				// Register under the dialog lock so a concurrent reset cannot miss us.
				work, cancel := context.WithCancel(ctx)
				c.imports.Store(p.Op.Key, cancel)
				endImport = func() {
					c.imports.Delete(p.Op.Key)
					cancel()
				}
				do = func() error { return c.importFiles(work, id, p, time.Duration(w.HookTimeout)*time.Second) }
				break
			}
			s.Pending.Unsent = false
			do = func() error { return c.submit(ctx, id, p) }
		case !s.active() && len(s.Follow) > 0:
			f := s.Follow[0]
			if f.Withdrawn {
				s.Follow[0].Checked = true
			}
			do = func() error { return c.verify(ctx, id, f) }
		case len(s.Queue) > 0:
			// A second message inside the window may still be on the portal.
			if end := s.Queue[0].deadline(w); !end.IsZero() && end.UnixNano() > c.polledThrough.Load() {
				x.wake(max(time.Until(end), time.Second))
				return nil
			}
			// A replacement session snapshots history once. Wait for the
			// sender to commit receipts from this conversation first.
			if !s.active() && !s.reusable(w) && s.Turn > 0 {
				pending, err := x.tx.PendingAnswer(ctx, db.PendingAnswerParams{
					Source: c.source, Dialog: id, Generation: s.Generation,
				})
				if err != nil {
					return err
				}
				if pending {
					x.wake(time.Second)
					return nil
				}
			}
			if !s.active() {
				// Serialize the count and reservation across dialogs. The committed pending
				// operation occupies a slot until completion, including uncertain requests.
				if err := x.tx.LockAdmissions(ctx, c.source+"/"+w.ID); err != nil {
					return err
				}
				n, err := x.tx.OccupiedSlots(ctx, db.OccupiedSlotsParams{Source: c.source, Workflow: w.ID})
				if err != nil {
					return err
				}
				if n >= int64(w.MaxRuns) {
					x.wake(time.Second)
					return nil
				}
			}
			p, notice, take := s.prepare(w, c.Portal, c.messages, c.Box != nil)
			if take > 0 {
				s.Queue = s.Queue[take:]
				x.wake(0)
				if notice != "" {
					return x.emit("notice", notice, 0)
				}
				s.Pending = p
				return nil
			}
		}
		if do != nil {
			x.wake(3 * time.Second)
		}
		return nil
	})
	if endImport != nil {
		defer endImport()
	}
	if err != nil || do == nil {
		return err
	}
	return do()
}

func (c *Connector) submit(ctx context.Context, id string, p submission) error {
	a, err := c.Core.Submit(ctx, p.Op)
	return c.update(ctx, id, func(x *change) error {
		s := &x.s
		x.wake(0)
		if s.Cancel != nil && s.Cancel.Key == p.Op.Key {
			if err == nil {
				s.Cancel.SessionID = a.SessionID
				s.Cancel.RunID = a.RunID
				if s.Pending != nil {
					s.accept(s.Pending, a)
				}
			}
			return nil
		}
		if s.Pending == nil || s.Pending.Op.Key != p.Op.Key {
			return nil
		}
		if err == nil {
			s.accept(&p, a)
			slog.Info("Orpheus accepted input", "session_id", a.SessionID, "run_id", a.RunID, "operation", p.Op.Key)
			return nil
		}
		var e *orpheus.Error
		if !errors.As(err, &e) || e.Code == "session_busy" || e.Status >= 500 || e.Status == 429 || e.Status == 408 {
			s.Pending.Attempts++
			x.wake(time.Second << min(s.Pending.Attempts, 6))
			slog.Warn("retrying Orpheus operation", "operation", p.Op.Key)
			return nil
		}
		s.Pending = nil
		if s.retryAfterRejection(p.Op, e.Code) {
			s.prepend(p.Request)
			return nil
		}
		slog.Warn("Orpheus rejected request", "code", e.Code, "operation", p.Op.Key)
		return x.emit("notice", c.messages.Failure("rejected", e.Code), 0)
	})
}

// A definitive rejection can leave the question valid for the next run.
// An uncertain POST is handled separately, using the original key and body.
func (s *state) retryAfterRejection(op orpheus.Operation, code string) bool {
	if op.SessionID == uuid.Nil {
		return false
	}
	switch code {
	case "session_unavailable", "token_limit_exceeded", "multiple_runs_not_allowed", "session_not_found":
		if op.RunID == uuid.Nil {
			s.dropSession()
		} else {
			// Wait for the old run to finish, then replace the session.
			s.Version = ""
		}
	case "run_not_accepting_messages", "run_not_found":
		if op.RunID == uuid.Nil {
			return false
		}
		if s.active() {
			s.Status = api.RunStatusFinalizing
		}
	default:
		return false
	}
	return true
}

func (c *Connector) cancel(ctx context.Context, id string, op orpheus.Operation, requested bool) error {
	// One network call per step. Commit the cancellation phase before
	// reading the final snapshot so a failed GET never repeats the POST.
	original := op
	var run *api.Run
	var err error
	var done bool
	switch {
	case op.RunID == uuid.Nil:
		run, err = c.Core.FindRun(ctx, op)
		if run != nil {
			op.SessionID, op.RunID = run.SessionID, run.ID
			requested = run.Status == api.RunStatusCancelling || run.Status == api.RunStatusFinalizing
			done = terminal(run.Status)
		}
	case requested:
		var snapshot api.Run
		snapshot, err = c.Core.Run(ctx, op.SessionID, op.RunID)
		if err == nil {
			run = &snapshot
			done = terminal(snapshot.Status)
		}
	default:
		var result api.Cancelled
		result, err = c.Core.Cancel(ctx, op.SessionID, op.RunID)
		var problem *orpheus.Error
		if errors.As(err, &problem) && problem.Code == "run_not_cancellable" {
			err = nil
		}
		requested = true
		// After /new the terminal status alone is sufficient.
		done = terminal(result.Status)
	}
	if err != nil && !orpheus.Rejected(err) {
		return err
	}
	return c.update(ctx, id, func(x *change) error {
		s := &x.s
		if !sameCancel(s.Cancel, original) {
			return nil
		}
		if err != nil && !missingRun(err) {
			// A permanent rejection does not establish that the agent stopped.
			// Keep the chat history but never send more work to this run.
			s.Pending = nil
			s.Run = uuid.Nil
			s.Answers = nil
			s.dropSession()
			s.clearCancel()
			x.wake(0)
			slog.Warn("cancellation not confirmed", "reason", err)
			if w := c.Routes.Chat(s.Dialog); w != nil && w.ID == s.Workflow {
				return x.emit("notice", c.messages.Text("cancel_unconfirmed"), 0)
			}
			return nil
		}
		if p := s.Pending; p != nil && p.Op.Key == original.Key && run != nil {
			s.accept(p, api.Accepted{SessionID: run.SessionID, RunID: run.ID})
			s.Cancel = &op
		}
		retained := s.active() && s.Run == op.RunID && s.Session == op.SessionID
		if op.RunID == uuid.Nil {
			s.CancelChecks++
			if s.CancelChecks < 2 {
				x.wake(2 * time.Second)
				return nil
			}
			s.Pending = nil
			slog.Warn("cancelled submission not found after two lookups", "operation", op.Key)
		} else if err == nil && (!done || retained && run == nil) {
			s.Cancel = &op
			s.CancelRequested = requested
			if done || original.RunID == uuid.Nil {
				x.wake(0)
			} else {
				x.wake(2 * time.Second)
			}
			return nil
		}
		if retained {
			if run != nil {
				if (run.Status == api.RunStatusFailed || run.Status == api.RunStatusCancelled) && run.FinalMessage == nil {
					return x.complete(*run)
				}
				// Keep the confirmed result while the stream recovers earlier
				// parts. Exclude hook output and unrelated run metadata.
				s.clearCancel()
				s.Completion = &api.Run{ID: run.ID, SessionID: run.SessionID, Status: run.Status, StopReason: run.StopReason, Usage: run.Usage}
				if run.Error != nil {
					s.Completion.Error = &api.Error{Code: orpheus.SafeCode(run.Error.Code)}
				}
				if m := run.FinalMessage; m != nil {
					s.Completion.FinalMessage = &api.Message{ID: m.ID, Position: m.Position, Text: strings.ReplaceAll(m.Text, "\x00", "�")}
				}
				s.account(&s.RunTokens, run.Usage.TotalTokens)
				s.Status = api.RunStatusFinalizing
				x.due = nil
				return nil
			}
			s.Run = uuid.Nil
			s.Status = api.RunStatusCancelled
			s.dropSession()
		}
		s.clearCancel()
		x.wake(0)
		return nil
	})
}

func sameCancel(p *orpheus.Operation, op orpheus.Operation) bool {
	return p != nil && p.Key == op.Key && p.RunID == op.RunID && p.SessionID == op.SessionID
}

func (s *state) clearCancel() {
	s.Cancel = nil
	s.CancelRequested = false
	s.CancelChecks = 0
}

func missingRun(err error) bool {
	var e *orpheus.Error
	return errors.As(err, &e) && e.Status == 404 && (e.Code == "session_not_found" || e.Code == "run_not_found")
}

func terminal(status api.RunStatus) bool {
	return status == api.RunStatusCompleted || status == api.RunStatusCancelled || status == api.RunStatusFailed
}

// Verify the actual delivery of an accepted clarification, not merely its HTTP 202.
func (c *Connector) verify(ctx context.Context, id string, f follow) error {
	var m *api.Message
	var lookupErr error
	if f.Delivery == "" {
		lookup := ctx
		// Only /stop is best effort. Workflow changes need the full client timeout.
		if f.Withdrawn {
			var cancel context.CancelFunc
			lookup, cancel = context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
		}
		m, lookupErr = c.Core.FindMessage(lookup, f.Op)
	}
	return c.update(ctx, id, func(x *change) error {
		s := &x.s
		if len(s.Follow) == 0 || s.Follow[0].Op.Key != f.Op.Key {
			return nil
		}
		// A revision change still needs the old receipt before rebuilding history.
		current := &s.Follow[0]
		if lookupErr != nil && !orpheus.Rejected(lookupErr) {
			switch {
			case current.ReceiptOnly && !current.Withdrawn:
				current.LookupAttempts++
				x.wake(time.Second << min(current.LookupAttempts, 6))
				return nil
			case !current.Withdrawn || !f.Checked && len(s.Queue) == 0:
				// Explicit /stop allows only one retry while idle.
				return lookupErr
			}
		}
		// /stop can arrive while the history lookup is running.
		f = *current
		s.Follow = s.Follow[1:]
		x.wake(0)
		if m != nil && confirmed(*m) && (f.MessageID == uuid.Nil || m.ID == f.MessageID) {
			f.receipt(*m)
		}
		if f.Delivery == api.MessageDeliveryStatusDelivered {
			s.rememberRequest(f.Request)
			return nil
		}
		if f.Withdrawn || f.ReceiptOnly {
			return nil
		}
		if f.Delivery == api.MessageDeliveryStatusRejected && f.Reason == "run_finished_before_delivery" && s.Status == api.RunStatusCompleted && !s.Stopped && !f.Request.Transferred {
			f.Request.Transferred = true
			// Keep confirmed transfers in input order before newer requests.
			i := 0
			for i < len(s.Queue) && s.Queue[i].Transferred {
				i++
			}
			s.Queue = slices.Insert(s.Queue, i, f.Request)
			return nil
		}
		return x.emit("notice", c.messages.Text("uncertain"), 0)
	})
}

// Delivered clarifications enter history only after the run ends.
func (s *state) knowsAuthor(run api.Run, id int64, name string) bool {
	matches := func(h record) bool { return h.Author == id && h.Name == name }
	if slices.ContainsFunc(s.History, matches) {
		return true
	}
	for _, f := range s.Follow {
		if f.Withdrawn || f.Delivery != api.MessageDeliveryStatusDelivered || f.Op.RunID != run.ID || f.Op.SessionID != run.SessionID {
			continue
		}
		if f.Request.any(func(m bitrix24.Input) bool { return m.Author == id && m.Name == name }) || f.Request.hasContext(matches) {
			return true
		}
	}
	return false
}

func (x *change) complete(r api.Run) error {
	s := &x.s
	raw := s.finish(r, x.c.messages)
	part := db.EnqueuePartParams{Kind: "answer"}
	group := strings.HasPrefix(s.Dialog, "chat")
	if group {
		part.ReplyID = s.Anchor
	}
	reply := part.ReplyID
	flush := func(text string) error {
		if text == "" {
			return nil
		}
		if group && part.PreviousSeq == nil && r.Status == api.RunStatusCompleted {
			id, label, plain := bitrix24.FormatAddressed(text)
			text = plain
			if id > 0 && s.knowsAuthor(r, id, label) {
				part.MentionUserID = &id
				part.MentionName = &label
			}
		} else {
			text = bitrix24.Format(text)
		}
		return x.enqueue(text, &part)
	}
	if len(s.Answers) > 0 && s.LastProgress != uuid.Nil {
		if err := x.promote(&part, flush); err != nil {
			return err
		}
	}
	if part.PreviousSeq == nil {
		if err := flush(raw); err != nil {
			return err
		}
	} else if notice := limitNotice(r); notice != "" {
		// Keep the limit notice independent of reused delivery receipts.
		if err := x.emit("notice", x.c.messages.Text(notice), reply); err != nil {
			return err
		}
	}
	s.Answers = nil
	x.wake(0)
	if err := x.clearProgress(); err != nil {
		return err
	}
	if r.Status == api.RunStatusFailed {
		code := ""
		if r.Error != nil {
			code = orpheus.SafeCode(r.Error.Code)
		}
		return x.emit("notice", x.c.messages.Failure("failed", code), reply)
	}
	return nil
}
