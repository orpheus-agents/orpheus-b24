package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
)

type Transport interface {
	Validate(context.Context) error
	Fetch(context.Context, int64) (bitrix24.Page, error)
	ReserveSend(bitrix24.Outgoing) time.Time
	SendReserved(context.Context, bitrix24.Outgoing) (int64, error)
}

type Connector struct {
	ready         atomic.Bool
	metrics       *metrics
	DB            *pgxpool.Pool
	Core          *orpheus.Client
	Bot           Transport
	BotID         int64
	Portal        string
	Routes        *config.Routes
	messages      *localize.Catalog
	source        string
	RetentionDays int
}

func New(db *pgxpool.Pool, core *orpheus.Client, bot *bitrix24.Client, r *config.Routes, messages *localize.Catalog) *Connector {
	source := fmt.Sprintf("%s/%d", bot.Portal, bot.ID)
	return &Connector{metrics: newMetrics(), DB: db, Core: core, Bot: bot, BotID: bot.ID, Portal: bot.Portal, Routes: r, source: source, messages: messages, RetentionDays: DefaultRetentionDays}
}

// A poll can change several dialogs, including the public /id queue.
// Publish their combined discard count only after PostgreSQL commits.
type dialogTx struct {
	pgx.Tx
	discarded int64
}

func (c *Connector) transaction(ctx context.Context, fn func(*dialogTx) error) error {
	var tx dialogTx
	err := pgx.BeginFunc(ctx, c.DB, func(db pgx.Tx) error {
		tx.Tx = db
		return fn(&tx)
	})
	if err == nil && tx.discarded > 0 {
		c.metrics.discarded.Add(float64(tx.discarded))
	}
	return err
}

type change struct {
	ctx context.Context
	tx  *dialogTx
	c   *Connector
	s   state
	due *time.Time
}

func (c *Connector) load(ctx context.Context, tx *dialogTx, id string) (*change, error) {
	x := &change{ctx: ctx, tx: tx, c: c}
	var data []byte
	err := tx.QueryRow(ctx, "SELECT state,due FROM b24_dialogs WHERE source=$1 AND id=$2 FOR UPDATE", c.source, id).Scan(&data, &x.due)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &x.s); err != nil {
		return nil, err
	}
	if x.s.key() != id {
		return nil, errors.New("dialog identity mismatch")
	}
	return x, nil
}

func (x *change) wake(delay time.Duration) { at := time.Now().Add(delay); x.due = &at }

// New input and restarts must not shorten a pending receipt's retry delay.
func (x *change) wakeForWork() {
	if x.due != nil && len(x.s.Follow) > 0 && x.s.Follow[0].LookupAttempts > 0 && !x.s.Follow[0].Withdrawn {
		return
	}
	x.wake(0)
}

func (x *change) save() error {
	b, err := json.Marshal(x.s)
	if err != nil {
		return err
	}
	_, err = x.tx.Exec(x.ctx, "UPDATE b24_dialogs SET state=$3,due=$4 WHERE source=$1 AND id=$2", x.c.source, x.s.key(), b, x.due)
	return err
}

func (c *Connector) update(ctx context.Context, id string, fn func(*change) error) error {
	return c.transaction(ctx, func(tx *dialogTx) error {
		x, err := c.load(ctx, tx, id)
		if err != nil {
			return err
		}
		if err = fn(x); err != nil {
			return err
		}
		return x.save()
	})
}

func (x *change) sentMessage(id int64) (bool, error) {
	var sent bool
	err := x.tx.QueryRow(x.ctx, `SELECT EXISTS(
     SELECT FROM b24_outbox WHERE source=$1 AND dialog=$2 AND generation=$3
     AND published_id=$4 AND status='sent')`, x.c.source, x.s.key(), x.s.Generation, id).Scan(&sent)
	return sent, err
}

func (x *change) clearProgress() error {
	tag, err := x.tx.Exec(x.ctx, "DELETE FROM b24_outbox WHERE source=$1 AND dialog=$2 AND kind='progress' AND status='queued'", x.c.source, x.s.key())
	x.tx.discarded += tag.RowsAffected()
	return err
}

func (x *change) emit(kind, body string, reply int64) error {
	return x.enqueue(kind, body, reply, 0, 0)
}

func (x *change) enqueue(kind, body string, reply, command, author int64) error {
	if kind == "answer" {
		if err := x.clearProgress(); err != nil {
			return err
		}
	}
	var previous *int64
	for _, part := range bitrix24.Parts(body) {
		var templateID *uuid.UUID
		if !bitrix24.UsesCommandAnswer(x.s.Dialog, command) {
			templateID = new(uuid.New())
		}
		var seq int64
		err := x.tx.QueryRow(x.ctx, `
   INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id,requester,previous_seq,turn_no,template_id)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING seq`,
			x.c.source, x.s.key(), x.s.Generation, kind, part, reply, command, author, previous, x.s.Turn, templateID).Scan(&seq)
		if err != nil {
			return err
		}
		previous = &seq
		reply = 0
	}
	return nil
}

func (x *change) clear() error {
	tag, err := x.tx.Exec(x.ctx, "DELETE FROM b24_outbox WHERE source=$1 AND dialog=$2 AND status='queued'", x.c.source, x.s.key())
	x.tx.discarded += tag.RowsAffected()
	return err
}

func (x *change) resetChat() error {
	x.s.stop(true)
	if err := x.clear(); err != nil {
		return err
	}
	// Before access was granted, /id used a separate public queue. Advance
	// its generation too so a late rate-limit response cannot restore it.
	public := state{Dialog: x.s.Dialog}
	prior, err := x.c.load(x.ctx, x.tx, public.key())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	prior.s.Generation++
	if err := prior.clear(); err != nil {
		return err
	}
	return prior.save()
}

func (c *Connector) poll(ctx context.Context) (bool, error) {
	var offset int64
	err := c.DB.QueryRow(ctx, "SELECT next_offset FROM b24_sources WHERE source=$1", c.source).Scan(&offset)
	if err != nil {
		return false, err
	}
	p, err := c.Bot.Fetch(ctx, offset)
	if err != nil {
		return false, err
	}
	if err := c.ingest(ctx, offset, p); err != nil {
		return false, err
	}
	c.metrics.poll.SetToCurrentTime()
	return p.HasMore, nil
}

// The next fetch acknowledges every event below the saved offset.
// Commit the whole page, including command effects, before that can happen.
func (c *Connector) ingest(ctx context.Context, offset int64, p bitrix24.Page) error {
	if err := p.Validate(offset); err != nil {
		return err
	}
	return c.transaction(ctx, func(tx *dialogTx) error {
		var current int64
		if err := tx.QueryRow(ctx, "SELECT next_offset FROM b24_sources WHERE source=$1 FOR UPDATE", c.source).Scan(&current); err != nil {
			return err
		}
		if current != offset {
			return nil
		}
		seen := map[int64]bool{}
		for _, e := range p.Events {
			if e.EventID < current || seen[e.EventID] {
				continue
			}
			seen[e.EventID] = true
			m, ok := e.Decode(c.BotID)
			if !ok {
				continue
			}
			if err := c.receive(ctx, tx, m); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, "UPDATE b24_sources SET next_offset=$2,last_poll=now() WHERE source=$1", c.source, p.NextOffset)
		return err
	})
}

func (c *Connector) receive(ctx context.Context, tx *dialogTx, m bitrix24.Input) error {
	st, ok := c.route(m)
	if !ok {
		return nil
	}
	if m.Change == "" {
		if _, err := tx.Exec(ctx, "INSERT INTO b24_dialogs(source,id,state) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", c.source, st.key(), st); err != nil {
			return err
		}
	}
	x, err := c.load(ctx, tx, st.key())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = x.applyInput(m); err != nil {
		return err
	}
	return x.save()
}

func (c *Connector) recover(ctx context.Context) error {
	_, err := c.DB.Exec(ctx, "INSERT INTO b24_sources(source) VALUES($1) ON CONFLICT DO NOTHING", c.source)
	if err != nil {
		return err
	}
	var gap bool
	if err = c.DB.QueryRow(ctx, "SELECT coalesce(last_poll<now()-interval '24 hours',false) FROM b24_sources WHERE source=$1", c.source).Scan(&gap); err != nil {
		return err
	}
	if gap {
		slog.Warn("Bitrix24 queue may have expired after 24 hours")
	}
	// Dispatch rechecks permissions, generation and earlier parts before retrying.
	tag, err := c.DB.Exec(ctx, `UPDATE b24_outbox SET status=CASE
		WHEN template_id IS NOT NULL AND attempts < $2 THEN 'queued' ELSE 'unknown' END
		WHERE source=$1 AND status='sending'`, c.source, maxSendAttempts)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		slog.Warn("interrupted publications", "count", tag.RowsAffected())
	}
	rows, err := c.DB.Query(ctx, "SELECT id FROM b24_dialogs WHERE source=$1", c.source)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err = c.update(ctx, id, func(x *change) error {
			s := &x.s
			// A public /id receipt has no agent session.
			if s.Workflow == "" {
				return nil
			}
			w := c.Routes.Chat(s.Dialog)
			if w == nil || w.ID != s.Workflow {
				s.stop(true)
				x.wake(0)
				return x.clear()
			}
			if !w.Commentary {
				if err := x.clearProgress(); err != nil {
					return err
				}
			}
			// Queued requests retain the sender, even in a shared chat.
			revoked := func(m bitrix24.Input) bool { return c.Routes.Resolve(m.Dialog, m.Author) != w }
			s.Queue = slices.DeleteFunc(s.Queue, func(r request) bool { return revoked(r.Input) })
			s.Follow = slices.DeleteFunc(s.Follow, func(f follow) bool { return revoked(f.Request.Input) })
			// Acknowledgement permits a receipt lookup, never transfer to a different workflow revision.
			for i := range s.Follow {
				if s.Follow[i].Version != w.Version {
					s.Follow[i].ReceiptOnly = true
				}
			}
			if p := s.Pending; p != nil {
				if err := x.recoverPending(p, w.Version, revoked(p.Request.Input)); err != nil {
					return err
				}
			}
			if s.hasWork() || len(s.Follow) > 0 {
				x.wakeForWork()
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (x *change) recoverPending(p *submission, version string, revoked bool) error {
	if !revoked && p.Version == version {
		return nil
	}
	s := &x.s
	s.Pending = nil
	switch {
	case p.Unsent:
		if !revoked {
			s.Queue = slices.Insert(s.Queue, 0, p.Request)
		}
	case p.Op.RunID != uuid.Nil:
		if !revoked {
			s.trackReceipt(p)
		}
	default:
		// An unconfirmed run creation may already have succeeded.
		cancel := p.Op
		cancel.Body = nil
		s.Cancel = &cancel
		if !revoked {
			return x.emit("notice", x.c.messages.Text("settings"), 0)
		}
	}
	return nil
}
