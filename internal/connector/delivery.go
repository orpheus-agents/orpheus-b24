package connector

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
)

const maxSendAttempts = 3

// One sender serves one bot. Keep later parts behind the retrying part.
func (c *Connector) dispatch(ctx context.Context) (bool, error) {
	p, err := db.New(c.DB).NextDelivery(ctx, c.source)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, dialog, _ := strings.Cut(p.Dialog, "/")
	msg := bitrix24.Outgoing{
		DialogID: dialog, Text: p.Body, ReplyID: p.ReplyID,
		CommandID: p.CommandID, TemplateID: p.TemplateID,
	}
	claimed, err := c.claimDelivery(ctx, p, msg)
	if err != nil || !claimed {
		return false, err
	}

	c.metrics.sends.Inc()
	if p.Attempts > 0 {
		c.metrics.retries.Inc()
	}
	mid, sendErr := c.Bot.SendReserved(ctx, msg)
	result := db.FinishDeliveryParams{Seq: p.Seq, Status: "sent", MessageID: mid, ReplyID: msg.ReplyID, Due: time.Now()}
	apiErr, _ := errors.AsType[*bitrix24.Error](sendErr)
	if sendErr != nil {
		c.metrics.failures.Inc()
		result = failedDelivery(p, msg, apiErr)
		slog.Warn("Bitrix24 publication", "seq", p.Seq, "status", result.Status, "error", sendErr)
	}
	if err := c.saveReceipt(ctx, p, result); err != nil {
		return false, err
	}
	if apiErr != nil && apiErr.Fatal() {
		return false, apiErr
	}
	return true, nil
}

// Recheck the queued part under the dialog lock before reserving a send.
func (c *Connector) claimDelivery(ctx context.Context, p db.NextDeliveryRow, msg bitrix24.Outgoing) (bool, error) {
	claimed := false
	err := c.transaction(ctx, func(tx *dialogTx) error {
		x, err := c.load(ctx, tx, p.Dialog)
		if err != nil {
			return err
		}
		current, err := tx.CurrentDelivery(ctx, p.Seq)
		if err != nil {
			return err
		}
		if current.Status != "queued" || current.Kind != p.Kind {
			return nil
		}

		w := c.Routes.Chat(x.s.Dialog)
		if p.Kind == "command" {
			w = c.Routes.Resolve(x.s.Dialog, p.Requester)
		}
		publicID := p.Kind == "id" && msg.CommandID > 0 && p.Requester > 0 && x.s.Workflow == ""
		if !p.Ready || stale(p, &x.s) || !publicID && (w == nil || w.ID != x.s.Workflow) {
			n, err := tx.ClaimDelivery(ctx, db.ClaimDeliveryParams{Seq: p.Seq, Status: "discarded"})
			tx.discarded += n
			return err
		}
		if next := c.Bot.ReserveSend(msg); !next.IsZero() {
			// A local delay leaves the part cancellable and costs no attempt.
			return tx.DeferDelivery(ctx, db.DeferDeliveryParams{Seq: p.Seq, Due: next})
		}
		n, err := tx.ClaimDelivery(ctx, db.ClaimDeliveryParams{Seq: p.Seq, Status: "sending"})
		claimed = n == 1
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return claimed, err
}

func failedDelivery(p db.NextDeliveryRow, msg bitrix24.Outgoing, apiErr *bitrix24.Error) db.FinishDeliveryParams {
	r := db.FinishDeliveryParams{Seq: p.Seq, Status: "unknown", ReplyID: msg.ReplyID, Due: time.Now()}
	canRetry := p.Attempts+1 < maxSendAttempts
	backoff := time.Second << p.Attempts
	if apiErr != nil {
		r.Rejected = apiErr.Status < 500 && apiErr.Status != 408 || apiErr.RateLimited()
		switch {
		case canRetry && apiErr.Retry > 0 && (msg.TemplateID != "" || apiErr.RateLimited()):
			r.Status = "queued"
			r.Due = r.Due.Add(max(apiErr.Retry, backoff))
			return r
		case canRetry && apiErr.Code == "MESSAGE_NOT_FOUND" && apiErr.Status == 400 && msg.ReplyID > 0 && strings.HasPrefix(msg.DialogID, "chat"):
			r.Status, r.ReplyID = "queued", 0
			return r
		case r.Rejected && p.Attempts == p.RejectedAttempts:
			// An earlier lost receipt still requires the same template ID.
			r.Status = "failed"
			return r
		}
	}
	if canRetry && msg.TemplateID != "" {
		r.Status = "queued"
		r.Due = r.Due.Add(backoff)
	}
	return r
}

// Retry only the database receipt. A slow poll may hold the dialog lock
// for up to pageWriteTimeout. Never repeat the network send here.
func (c *Connector) saveReceipt(ctx context.Context, p db.NextDeliveryRow, result db.FinishDeliveryParams) error {
	for attempt := 0; ; attempt++ {
		ack, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := c.update(ack, p.Dialog, func(x *change) error {
			return x.recordDelivery(p, result)
		})
		cancel()
		if err == nil || ctx.Err() != nil || attempt >= 6 {
			return err
		}
		slog.Warn("retrying delivery receipt", "seq", p.Seq)
		if !pause(ctx, time.Second) {
			return ctx.Err()
		}
	}
}

func (x *change) recordDelivery(p db.NextDeliveryRow, result db.FinishDeliveryParams) error {
	current, err := x.tx.CurrentDelivery(x.ctx, p.Seq)
	if err != nil || current.Status != "sending" {
		return err
	}
	// Recheck promotion after every rollback. Only a conclusively rejected
	// comment can become a fresh delivery of the final answer.
	if p.Kind == "progress" && current.Kind == "answer" && result.Status == "failed" && p.Generation == x.s.Generation {
		return x.tx.RequeueRejectedPromotion(x.ctx, db.RequeueRejectedPromotionParams{Seq: p.Seq, TemplateID: new(uuid.New())})
	}
	p.Kind = current.Kind
	if result.Status == "queued" && stale(p, &x.s) {
		result.Status = "discarded"
	}
	n, err := x.tx.FinishDelivery(x.ctx, result)
	if err != nil {
		return err
	}
	if result.Status == "discarded" {
		x.tx.discarded += n
	}
	if p.Kind == "answer" && result.Status == "sent" && x.s.Generation == p.Generation {
		x.s.remember(record{Role: "previous_agent_answer", Text: p.Body, ID: result.MessageID, Turn: p.TurnNo, AnswerOrder: current.Position})
	}
	return nil
}

func stale(p db.NextDeliveryRow, s *state) bool {
	if p.Generation != s.Generation {
		return true
	}
	return p.Kind == "progress" && (p.TurnNo != s.Turn || !s.canReportProgress())
}

// Flush new text before each reused receipt, in the order chosen by
// Orpheus. A retry keeps its template ID, attempts and deadline.
func (x *change) promote(part *db.EnqueuePartParams) error {
	s := &x.s
	ids := make([]uuid.UUID, len(s.Answers))
	for i, answer := range s.Answers {
		ids[i] = answer.ID
	}
	rows, err := x.tx.ProgressParts(x.ctx, db.ProgressPartsParams{
		Source: x.c.source, Dialog: s.key(), Generation: s.Generation, TurnNo: s.Turn, MessageIds: ids,
	})
	if err != nil {
		return err
	}
	byMessage := make(map[uuid.UUID][]db.ProgressPartsRow)
	for _, row := range rows {
		byMessage[*row.AgentMessageID] = append(byMessage[*row.AgentMessageID], row)
	}
	var remaining []string
	flush := func() error {
		if len(remaining) == 0 {
			return nil
		}
		text := bitrix24.Format(strings.Join(remaining, "\n\n"))
		remaining = nil
		return x.enqueue(text, part)
	}
	for _, answer := range s.Answers {
		// Compare against the original progress chunks. Keep unpublished
		// messages as Markdown until we know the complete text to send.
		prior := byMessage[answer.ID]
		if len(prior) == 0 {
			remaining = append(remaining, answer.Text)
			continue
		}
		parts := bitrix24.Parts(bitrix24.Format(answer.Text))
		used := 0
		for _, row := range prior {
			if used == len(parts) || row.Body != parts[used] || row.Attempts == 0 {
				break
			}
			if part.DeliveryID == uuid.Nil {
				part.DeliveryID = uuid.New()
			}
			if err := flush(); err != nil {
				return err
			}
			order, err := x.tx.PromotePart(x.ctx, db.PromotePartParams{Seq: row.Seq, DeliveryID: part.DeliveryID})
			if err != nil {
				return err
			}
			if row.PublishedID != nil {
				s.remember(record{Role: "previous_agent_answer", Text: row.Body, ID: *row.PublishedID, Turn: s.Turn, AnswerOrder: order})
			}
			part.ReplyID = 0
			used++
		}
		if used == 0 {
			remaining = append(remaining, answer.Text)
		} else if used < len(parts) {
			// A continuation of a previously split message is already plain text.
			if err := x.enqueue(strings.Join(parts[used:], ""), part); err != nil {
				return err
			}
		}
	}
	if part.DeliveryID == uuid.Nil {
		// No matching receipt. The caller can send the original reply intact.
		return nil
	}
	return flush()
}
