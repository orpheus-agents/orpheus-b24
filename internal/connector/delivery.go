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
	workflow, dialog, _ := strings.Cut(p.Dialog, "/")
	msg := bitrix24.Outgoing{
		DialogID: dialog, Text: p.Body, ReplyID: p.ReplyID,
		CommandID: p.CommandID, TemplateID: p.TemplateID,
	}
	if p.Ready && p.Kind == "answer" && p.MentionUserID != nil && p.MentionName != nil && strings.HasPrefix(dialog, "chat") {
		id := *p.MentionUserID
		w := c.Routes.Resolve(dialog, id)
		if w != nil && w.ID == workflow && c.Bot.MemberName(ctx, dialog, id) == *p.MentionName {
			msg.Text = bitrix24.Mention(msg.Text, id, *p.MentionName)
		} else {
			// A throttled lookup must not trigger another lookup after the cooldown.
			p.MentionUserID, p.MentionName = nil, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err = c.transaction(ctx, func(tx *dialogTx) error {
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
		if current.Status != "queued" || current.Kind != p.Kind {
			p.Seq = 0
			return nil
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
			err = tx.DeferDelivery(ctx, db.DeferDeliveryParams{
				Seq: p.Seq, Due: next, MentionUserID: p.MentionUserID, MentionName: p.MentionName,
			})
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
	sendStatus := "sent"
	delay := time.Duration(0)
	rejected := false
	var apiErr *bitrix24.Error
	if sendErr != nil {
		c.metrics.failures.Inc()
		sendStatus = "unknown"
		canRetry := p.Attempts+1 < maxSendAttempts
		if errors.As(sendErr, &apiErr) {
			rejected = apiErr.Status < 500 && apiErr.Status != 408 || apiErr.RateLimited()
			switch {
			case apiErr.Retry > 0 && canRetry && (msg.TemplateID != "" || apiErr.RateLimited()):
				delay = max(apiErr.Retry, time.Second<<p.Attempts)
				sendStatus = "queued"
			case apiErr.Code == "MESSAGE_NOT_FOUND" && apiErr.Status == 400 && msg.ReplyID > 0 && strings.HasPrefix(msg.DialogID, "chat") && canRetry:
				// The portal rejected the quote. Retry the same part without it.
				msg.ReplyID = 0
				sendStatus = "queued"
			case rejected && p.Attempts == p.RejectedAttempts:
				// A rejection only settles this attempt. A missing earlier
				// receipt still requires a retry with the same template ID.
				sendStatus = "failed"
			}
		}
		if sendStatus == "unknown" && msg.TemplateID != "" && canRetry {
			delay = time.Second << p.Attempts
			sendStatus = "queued"
		}
		slog.Warn("Bitrix24 publication", "seq", p.Seq, "status", sendStatus, "error", sendErr)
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
			// A promotion can commit between a rollback and this retry.
			if p.Kind == "progress" && current.Kind == "answer" && sendStatus == "failed" && p.Generation == x.s.Generation {
				return x.tx.RequeueRejectedPromotion(ack, db.RequeueRejectedPromotionParams{Seq: p.Seq, TemplateID: new(uuid.New())})
			}
			status := sendStatus
			claimed := p
			claimed.Kind = current.Kind
			if status == "queued" && stale(claimed, &x.s) {
				status = "discarded"
			}
			n, err := x.tx.FinishDelivery(ack, db.FinishDeliveryParams{
				Seq: p.Seq, Status: status, MessageID: mid, Due: time.Now().Add(delay), ReplyID: msg.ReplyID, Rejected: rejected,
			})
			if err != nil {
				return err
			}
			if status == "discarded" {
				x.tx.discarded += n
			}
			if current.Kind == "answer" && status == "sent" && x.s.Generation == p.Generation {
				x.s.remember(record{Role: "previous_agent_answer", Text: msg.Text, ID: mid, Turn: p.TurnNo, AnswerOrder: current.Position})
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

// Flush new text before each reused receipt, in the order chosen by
// Orpheus. A retry keeps its template ID, attempts and deadline.
func (x *change) promote(part *db.EnqueuePartParams, flush func(string) error) error {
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
	for _, answer := range s.Answers {
		// Compare against the original progress chunks. Keep unpublished
		// messages as Markdown until we know the complete text to send.
		prior := byMessage[answer.ID]
		if len(prior) == 0 {
			remaining = append(remaining, answer.Text)
			continue
		}
		parts := bitrix24.Parts(bitrix24.Format(answer.Text), nil)
		used := 0
		for _, row := range prior {
			if used == len(parts) || row.Body != parts[used] || row.Attempts == 0 {
				break
			}
			if len(remaining) > 0 {
				if err := flush(strings.Join(remaining, "\n\n")); err != nil {
					return err
				}
				remaining = nil
			}
			order, err := x.tx.PromotePart(x.ctx, db.PromotePartParams{Seq: row.Seq, PreviousSeq: part.PreviousSeq})
			if err != nil {
				return err
			}
			if row.PublishedID != nil {
				s.remember(record{Role: "previous_agent_answer", Text: row.Body, ID: *row.PublishedID, Turn: s.Turn, AnswerOrder: order})
			}
			part.PreviousSeq = &row.Seq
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
	if part.PreviousSeq == nil {
		// No matching receipt. The caller can send the original reply intact.
		return nil
	}
	return flush(strings.Join(remaining, "\n\n"))
}
