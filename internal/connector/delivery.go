package connector

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
)

const maxSendAttempts = 3

// One sender serves one bot. Keep later parts behind the retrying part.
func (c *Connector) dispatch(ctx context.Context) (bool, error) {
	var p db.NextDeliveryRow
	var msg bitrix24.Outgoing
	err := c.transaction(ctx, func(tx *dialogTx) error {
		var err error
		p, err = tx.NextDelivery(ctx, c.source)
		if err != nil {
			return err
		}
		x, err := c.load(ctx, tx, p.Dialog)
		if err != nil {
			return err
		}
		// The dialog lock serializes promotion, claim and receipt commits.
		current, err := tx.CurrentDelivery(ctx, p.Seq)
		if errors.Is(err, pgx.ErrNoRows) {
			p.Seq = 0
			return nil
		}
		if err != nil {
			return err
		}
		p.Kind = current.Kind
		msg = bitrix24.Outgoing{
			DialogID: x.s.Dialog, Text: p.Body, ReplyID: p.ReplyID,
			CommandID: p.CommandID, TemplateID: p.TemplateID,
		}
		status := "sending"
		w := c.Routes.Chat(x.s.Dialog)
		if p.Kind == "command" {
			w = c.Routes.Resolve(x.s.Dialog, p.Requester)
		}
		publicID := p.Kind == "id" && msg.CommandID > 0 && p.Requester > 0 && x.s.Workflow == ""
		if !p.Ready || stale(p, &x.s) || !publicID && (w == nil || w.ID != x.s.Workflow) {
			status = "discarded"
		} else if next := c.Bot.ReserveSend(msg); !next.IsZero() {
			// Leave the row queued and cancellable. A local delay is not an attempt.
			err = tx.DeferDelivery(ctx, db.DeferDeliveryParams{Seq: p.Seq, Due: next})
			p.Seq = 0
			return err
		}
		n, err := tx.ClaimDelivery(ctx, db.ClaimDeliveryParams{Seq: p.Seq, Status: status})
		if err != nil {
			return err
		}
		if status == "discarded" {
			tx.discarded += n
		}
		if n == 0 || status != "sending" {
			p.Seq = 0
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil || p.Seq == 0 {
		return false, err
	}

	c.metrics.sends.Inc()
	if p.Attempts > 0 {
		c.metrics.retries.Inc()
	}
	mid, sendErr := c.Bot.SendReserved(ctx, msg)
	status := "sent"
	delay := time.Duration(0)
	var apiErr *bitrix24.Error
	if sendErr != nil {
		c.metrics.failures.Inc()
		status = "unknown"
		canRetry := p.Attempts+1 < maxSendAttempts
		if errors.As(sendErr, &apiErr) {
			switch {
			case apiErr.Retry > 0 && canRetry && (msg.TemplateID != "" || apiErr.RateLimited()):
				delay = max(apiErr.Retry, time.Second<<p.Attempts)
				status = "queued"
			case apiErr.Code == "MESSAGE_NOT_FOUND" && apiErr.Status == 400 && msg.ReplyID > 0 && strings.HasPrefix(msg.DialogID, "chat") && canRetry:
				// The portal rejected the quote. Retry the same part without it.
				msg.ReplyID = 0
				status = "queued"
			case apiErr.Status < 500 && apiErr.Status != 408 || apiErr.RateLimited():
				status = "failed"
			}
		}
		if status == "unknown" && msg.TemplateID != "" && canRetry {
			delay = time.Second << p.Attempts
			status = "queued"
		}
		slog.Warn("Bitrix24 publication", "seq", p.Seq, "status", status, "error", sendErr)
	}
	// Retry only the database receipt. A slow poll may hold this row for
	// up to pageWriteTimeout. A retry must never send a second command.
	for attempt := 0; ; attempt++ {
		ack, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err = c.update(ack, p.Dialog, func(x *change) error {
			current, err := x.tx.CurrentDelivery(ack, p.Seq)
			if err != nil {
				return err
			}
			if current.Status != "sending" {
				return nil
			}
			p.Kind = current.Kind
			if status == "queued" && stale(p, &x.s) {
				status = "discarded"
			}
			n, err := x.tx.FinishDelivery(ack, db.FinishDeliveryParams{
				Seq: p.Seq, Status: status, MessageID: mid, Due: time.Now().Add(delay), ReplyID: msg.ReplyID,
			})
			if err != nil {
				return err
			}
			if status == "discarded" {
				x.tx.discarded += n
			}
			if p.Kind == "answer" && status == "sent" && x.s.Generation == p.Generation {
				x.s.remember(record{Role: "previous_agent_answer", Text: msg.Text, ID: mid, Turn: p.TurnNo})
			}
			return nil
		})
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil || attempt >= 6 {
			return false, err
		}
		slog.Warn("retrying delivery receipt", "seq", p.Seq)
		if !pause(ctx, time.Second) {
			return false, ctx.Err()
		}
	}
	if apiErr != nil && apiErr.Fatal() {
		return false, apiErr
	}
	return true, nil
}

func stale(p db.NextDeliveryRow, s *state) bool {
	if p.Generation != s.Generation {
		return true
	}
	return p.Kind == "progress" && (p.TurnNo != s.Turn || !s.canReportProgress())
}

// A progress message may become the answer without changing its ID. Reuse
// its receipts (including an in-flight send) only for the same rendered text.
func (x *change) promote() (string, error) {
	s := &x.s
	var remaining []string
	for _, answer := range s.Answers {
		rows, err := x.tx.ProgressParts(x.ctx, db.ProgressPartsParams{Source: x.c.source, Dialog: s.key(), Generation: s.Generation, TurnNo: s.Turn, AgentMessageID: &answer.ID})
		if err != nil {
			return "", err
		}
		parts := bitrix24.Parts(bitrix24.Format(answer.Text))
		var ids []int64
		for i, row := range rows {
			if i >= len(parts) || row.Body != parts[i] || (row.Status != "sent" && row.Status != "sending") {
				break
			}
			ids = append(ids, row.Seq)
			if row.PublishedID != nil {
				s.remember(record{Role: "previous_agent_answer", Text: row.Body, ID: *row.PublishedID, Turn: s.Turn})
			}
		}
		if len(ids) > 0 {
			if err := x.tx.PromoteParts(x.ctx, ids); err != nil {
				return "", err
			}
		}
		if len(ids) < len(parts) {
			remaining = append(remaining, strings.Join(parts[len(ids):], ""))
		}
	}
	return strings.Join(remaining, "\n\n"), nil
}
