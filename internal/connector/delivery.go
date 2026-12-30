package connector

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
)

const maxSendAttempts = 3

type publication struct {
	seq, gen, requester, turn int64
	dialog, kind              string
	attempt                   int
	msg                       bitrix24.Outgoing
}

// One sender serves one bot. Keep later parts behind the retrying part.
func (c *Connector) dispatch(ctx context.Context) (bool, error) {
	var p publication
	var discarded bool
	err := pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		var ready bool
		err := tx.QueryRow(ctx, `
   SELECT o.seq,o.dialog,o.generation,o.kind,o.body,o.reply_id,o.command_id,o.attempts,o.requester,o.turn_no,coalesce(o.template_id::text,''),
          o.previous_seq IS NULL OR EXISTS (
              SELECT FROM b24_outbox prior WHERE prior.seq=o.previous_seq AND prior.status='sent')
   FROM b24_outbox o
   WHERE o.source=$1 AND o.status='queued' AND o.due<=now()
    AND NOT EXISTS (SELECT FROM b24_outbox a WHERE a.source=o.source AND a.dialog=o.dialog
       AND a.seq<o.seq AND a.status IN ('queued','sending'))
   ORDER BY o.seq LIMIT 1`, c.source).Scan(&p.seq, &p.dialog, &p.gen, &p.kind,
			&p.msg.Text, &p.msg.ReplyID, &p.msg.CommandID, &p.attempt, &p.requester, &p.turn, &p.msg.TemplateID, &ready)
		if err != nil {
			return err
		}
		x, err := c.load(ctx, tx, p.dialog)
		if err != nil {
			return err
		}
		p.msg.DialogID = x.s.Dialog
		status := "sending"
		w := c.Routes.Chat(x.s.Dialog)
		if p.kind == "command" {
			w = c.Routes.Resolve(x.s.Dialog, p.requester)
		}
		publicID := p.kind == "id" && p.msg.CommandID > 0 && p.requester > 0 && x.s.Workflow == ""
		if !ready || p.stale(&x.s) || !publicID && (w == nil || w.ID != x.s.Workflow) {
			status = "discarded"
		} else if next := c.Bot.ReserveSend(p.msg); !next.IsZero() {
			// Leave the row queued and cancellable. A local delay is not an attempt.
			_, err = tx.Exec(ctx, "UPDATE b24_outbox SET due=$2 WHERE seq=$1 AND status='queued'", p.seq, next)
			p.seq = 0
			return err
		}
		tag, err := tx.Exec(ctx, "UPDATE b24_outbox SET status=$2,attempts=attempts+($2='sending')::int WHERE seq=$1 AND status='queued'", p.seq, status)
		if err != nil {
			return err
		}
		discarded = tag.RowsAffected() == 1 && status == "discarded"
		if tag.RowsAffected() == 0 || status != "sending" {
			p.seq = 0
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err == nil && discarded {
		c.metrics.discarded.Inc()
	}
	if err != nil || p.seq == 0 {
		return false, err
	}

	c.metrics.sends.Inc()
	if p.attempt > 0 {
		c.metrics.retries.Inc()
	}
	mid, sendErr := c.Bot.SendReserved(ctx, p.msg)
	status := "sent"
	delay := time.Duration(0)
	var apiErr *bitrix24.Error
	if sendErr != nil {
		c.metrics.failures.Inc()
		status = "unknown"
		canRetry := p.attempt+1 < maxSendAttempts
		if errors.As(sendErr, &apiErr) {
			switch {
			case apiErr.Retry > 0 && canRetry:
				delay = max(apiErr.Retry, time.Second<<p.attempt)
				status = "queued"
			case apiErr.Code == "MESSAGE_NOT_FOUND" && apiErr.Status == 400 && p.msg.ReplyID > 0 && strings.HasPrefix(p.msg.DialogID, "chat") && canRetry:
				// The portal rejected the quote. Retry the same part without it.
				p.msg.ReplyID = 0
				status = "queued"
			case apiErr.Status < 500 && apiErr.Status != 408 || apiErr.Retry > 0:
				status = "failed"
			}
		}
		if status == "unknown" && p.msg.TemplateID != "" && canRetry {
			delay = time.Second << p.attempt
			status = "queued"
		}
		slog.Warn("Bitrix24 publication", "seq", p.seq, "status", status, "error", sendErr)
	}
	ack, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err = c.update(ack, p.dialog, func(x *change) error {
		if status == "queued" && p.stale(&x.s) {
			status = "discarded"
		}
		_, err := x.tx.Exec(ack, "UPDATE b24_outbox SET status=$2,published_id=nullif($3::bigint,0),due=$4,reply_id=$5 WHERE seq=$1", p.seq, status, mid, time.Now().Add(delay), p.msg.ReplyID)
		if err != nil {
			return err
		}
		if p.kind == "answer" && status == "sent" && x.s.Generation == p.gen {
			x.s.remember(record{Role: "previous_agent_answer", Text: p.msg.Text, ID: mid, Turn: p.turn})
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if status == "discarded" {
		c.metrics.discarded.Inc()
	}
	if apiErr != nil && apiErr.Fatal() {
		return false, apiErr
	}
	return true, nil
}

func (p publication) stale(s *state) bool {
	if p.gen != s.Generation {
		return true
	}
	return p.kind == "progress" && (p.turn != s.Turn || !s.canReportProgress())
}
