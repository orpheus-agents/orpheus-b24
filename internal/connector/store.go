package connector

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
)

type Transport interface {
	Validate(context.Context) error
	Fetch(context.Context, int64, int) (bitrix24.Page, error)
	MemberName(context.Context, string, int64) string
	ReserveSend(bitrix24.Outgoing) time.Time
	SendReserved(context.Context, bitrix24.Outgoing) (int64, error)
}

type Connector struct {
	Box           *sandbox.Access
	Download      sandbox.Download
	imports       sync.Map // operation UUID to context.CancelFunc
	ready         atomic.Bool
	recoveredRuns map[uuid.UUID]bool // Consumed by the first stream scan after recovery.
	polledThrough atomic.Int64       // Inclusive event time covered by committed pages, in Unix nanoseconds.
	metrics       *metrics
	DB            *pgxpool.Pool
	ownership     *pgxpool.Conn
	Core          *orpheus.Client
	Bot           Transport
	BotID         int64
	Portal        string
	Routes        *config.Routes
	messages      *localize.Catalog
	source        string
	pageLimit     int // Owned by the polling loop.
	RetentionDays int
}

func New(db *pgxpool.Pool, core *orpheus.Client, bot *bitrix24.Client, r *config.Routes, messages *localize.Catalog) *Connector {
	return &Connector{
		Download: bot.Download, metrics: newMetrics(), DB: db, Core: core, Bot: bot, BotID: bot.ID, Portal: bot.Portal,
		Routes: r, source: bot.Source(), messages: messages,
		pageLimit: bitrix24.MaxPageSize, RetentionDays: DefaultRetentionDays,
	}
}

// A poll can change several dialogs, including the public /id queue.
// Publish their combined discard count only after PostgreSQL commits.
type dialogTx struct {
	*db.Queries
	discarded int64
	interrupt []uuid.UUID
}

func (c *Connector) transaction(ctx context.Context, fn func(*dialogTx) error) error {
	var tx dialogTx
	err := pgx.BeginFunc(ctx, c.DB, func(conn pgx.Tx) error {
		tx.Queries = db.New(conn)
		return fn(&tx)
	})
	if err != nil {
		return err
	}
	for _, key := range tx.interrupt {
		if cancel, ok := c.imports.Load(key); ok {
			cancel.(context.CancelFunc)()
		}
	}
	if tx.discarded > 0 {
		c.metrics.discarded.Add(float64(tx.discarded))
	}
	return nil
}

type change struct {
	ctx context.Context
	tx  *dialogTx
	c   *Connector
	s   state
	due *time.Time
}

// Keep the dialog JSON layout independent of how the queue groups messages.
// Single inputs have no More field. QueueStats reads the same layout.
type storedRequest struct {
	queuedMessage
	More        []queuedMessage `json:",omitempty"`
	WaitForEnd  bool            `json:",omitempty"`
	Transferred bool
}

func (r request) MarshalJSON() ([]byte, error) {
	if len(r.Messages) == 0 {
		return nil, errors.New("empty request")
	}
	return json.Marshal(storedRequest{
		queuedMessage: r.Messages[0], More: r.Messages[1:],
		WaitForEnd: r.WaitForEnd, Transferred: r.Transferred,
	})
}

func (r *request) UnmarshalJSON(data []byte) error {
	var stored storedRequest
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	r.Messages = append([]queuedMessage{stored.queuedMessage}, stored.More...)
	r.WaitForEnd, r.Transferred = stored.WaitForEnd, stored.Transferred
	return nil
}

func (c *Connector) load(ctx context.Context, tx *dialogTx, id string) (*change, error) {
	row, err := tx.LockDialog(ctx, db.LockDialogParams{Source: c.source, ID: id})
	if err != nil {
		return nil, err
	}
	x := &change{ctx: ctx, tx: tx, c: c, due: row.Due}
	if err = json.Unmarshal(row.State, &x.s); err != nil {
		return nil, err
	}
	if w := c.Routes.ByID[x.s.Workflow]; w != nil {
		x.s.budget = w.ContextTokens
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
	return x.tx.SaveDialog(x.ctx, db.SaveDialogParams{Source: x.c.source, ID: x.s.key(), State: b, Due: x.due})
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
	return x.tx.SentMessage(x.ctx, db.SentMessageParams{
		Source: x.c.source, Dialog: x.s.key(), Generation: x.s.Generation, MessageID: id,
	})
}

func (x *change) clearProgress() error {
	n, err := x.tx.DiscardProgress(x.ctx, db.DiscardProgressParams{Source: x.c.source, Dialog: x.s.key()})
	x.tx.discarded += n
	return err
}

func (x *change) emit(kind, body string, reply int64) error {
	return x.enqueue(body, &db.EnqueuePartParams{Kind: kind, ReplyID: reply})
}

func (x *change) enqueue(body string, part *db.EnqueuePartParams) error {
	part.Source, part.Dialog = x.c.source, x.s.key()
	part.Generation, part.TurnNo = x.s.Generation, x.s.Turn
	if part.Kind == "progress" && x.s.LastProgress != uuid.Nil {
		part.AgentMessageID = &x.s.LastProgress
	}
	for _, text := range bitrix24.Parts(body, part.MentionUserID) {
		part.Body = text
		if !bitrix24.UsesCommandAnswer(x.s.Dialog, part.CommandID) {
			part.TemplateID = new(uuid.New())
		}
		seq, err := x.tx.EnqueuePart(x.ctx, *part)
		if err != nil {
			return err
		}
		part.PreviousSeq = &seq
		part.ReplyID = 0
		part.MentionUserID = nil
		part.MentionName = nil
	}
	return nil
}

func (x *change) clear() error {
	n, err := x.tx.DiscardQueue(x.ctx, db.DiscardQueueParams{Source: x.c.source, Dialog: x.s.key()})
	x.tx.discarded += n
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

const pageWriteTimeout = 30 * time.Second

func (c *Connector) poll(ctx context.Context) (bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	offset, err := db.New(c.DB).PollOffset(readCtx, c.source)
	cancel()
	if err != nil {
		return false, err
	}
	fetchStart := time.Now()
	p, err := c.Bot.Fetch(ctx, offset, c.pageLimit)
	if err != nil {
		return false, err
	}
	started := time.Now()
	if err := c.savePage(ctx, offset, p, fetchStart); err != nil {
		// Fetch may already have reduced the page after an API timeout.
		smaller := min(c.pageLimit, len(p.Events)) / 2
		if smaller > 0 && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			c.pageLimit = smaller
			slog.Warn("retrying smaller event page", "limit", c.pageLimit, "reason", "database timeout")
		}
		return false, err
	}
	if !p.HasMore {
		c.pageLimit = bitrix24.MaxPageSize
	} else if len(p.Events) == c.pageLimit && time.Since(started) < pageWriteTimeout/2 {
		// Recover throughput even when new events keep the queue nonempty.
		c.pageLimit = min(2*c.pageLimit, bitrix24.MaxPageSize)
	}
	c.metrics.poll.SetToCurrentTime()
	return p.HasMore, nil
}

// The next fetch acknowledges every event below the saved offset.
// Commit the whole page, including command effects, before that can happen.
func (c *Connector) savePage(ctx context.Context, offset int64, p bitrix24.Page, fetchStart time.Time) error {
	if err := p.Validate(offset); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, pageWriteTimeout)
	defer cancel()
	var through int64
	err := c.transaction(ctx, func(tx *dialogTx) error {
		current, err := tx.LockPollOffset(ctx, c.source)
		if err != nil {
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
			if at, err := time.Parse(time.RFC3339, e.Date); err == nil {
				through = at.UnixNano()
			} else if ok && e.Type == bitrix24.Add && m.Sent > 0 {
				through = time.UnixMilli(m.Sent).UnixNano()
			}
			if !ok {
				continue
			}
			if err := c.receive(ctx, tx, m); err != nil {
				return err
			}
		}
		// A later message can still carry the poll's whole-second timestamp.
		// With more pages, only a dated event can advance the cutoff.
		if !p.HasMore {
			through = fetchStart.Truncate(time.Second).UnixNano() - 1
		} else if through > 0 {
			through = min(through-1, fetchStart.UnixNano())
		}
		return tx.CommitPoll(ctx, db.CommitPollParams{Source: c.source, NextOffset: p.NextOffset})
	})
	if err == nil && through > c.polledThrough.Load() {
		c.polledThrough.Store(through)
	}
	return err
}

func (c *Connector) receive(ctx context.Context, tx *dialogTx, m bitrix24.Input) error {
	st, ok := c.route(m)
	if !ok {
		return nil
	}
	if m.Change == "" {
		data, err := json.Marshal(st)
		if err != nil {
			return err
		}
		if err := tx.EnsureDialog(ctx, db.EnsureDialogParams{Source: c.source, ID: st.key(), State: data}); err != nil {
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
	p := x.s.Pending
	if err = x.applyInput(m); err != nil {
		return err
	}
	// Interrupt only the discarded import, and only after the whole page commits.
	if p != nil && p.Import != nil && x.s.Pending != p {
		tx.interrupt = append(tx.interrupt, p.Op.Key)
	}
	return x.save()
}

func (c *Connector) recover(ctx context.Context) error {
	q := db.New(c.DB)
	if err := q.EnsureSource(ctx, c.source); err != nil {
		return err
	}
	gap, err := q.PollExpired(ctx, c.source)
	if err != nil {
		return err
	}
	if gap {
		slog.Warn("Bitrix24 queue may have expired after 24 hours")
	}
	// Dispatch rechecks permissions, generation and earlier parts before retrying.
	count, err := q.RecoverInterrupted(ctx, db.RecoverInterruptedParams{Source: c.source, MaxAttempts: maxSendAttempts})
	if err != nil {
		return err
	}
	if count > 0 {
		slog.Warn("interrupted publications", "count", count)
	}
	c.recoveredRuns = make(map[uuid.UUID]bool)
	after := ""
	for {
		ids, err := q.ListDialogs(ctx, db.ListDialogsParams{Source: c.source, ID: after})
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		after = ids[len(ids)-1]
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
				excluded := func(h record) bool {
					return h.Role == "discussion" && (!w.GroupContext || revoked(bitrix24.Input{Dialog: s.Dialog, Author: h.Author}))
				}
				if p := s.Pending; p != nil {
					contextRevoked := slices.ContainsFunc(p.ContextAuthors, func(id int64) bool {
						return !w.AllowsAuthor(s.Dialog, id)
					})
					if err := x.recoverPending(p, w, revoked, contextRevoked); err != nil {
						return err
					}
				}
				s.recheckAccess(w, revoked, excluded)
				if s.active() {
					c.recoveredRuns[s.Run] = true
				}
				if s.hasWork() || len(s.Follow) > 0 {
					x.wakeForWork()
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
}

func (x *change) recoverPending(p *submission, w *config.Workflow, revoked func(bitrix24.Input) bool, contextRevoked bool) error {
	accessChanged := contextRevoked || p.Request.any(revoked)
	// A dispatched operation must keep its original body and idempotency key.
	rebuild := p.Unsent && w.ContextTokens < p.ContextTokens
	if !accessChanged && p.Version == w.Version && !rebuild {
		return nil
	}
	s := &x.s
	s.Pending = nil
	switch {
	case p.Unsent:
		s.prepend(p.Request)
	case p.Op.RunID != uuid.Nil:
		// Check the original receipt before deciding whether to transfer.
		s.trackReceipt(p, uuid.Nil)
	default:
		// An unconfirmed run creation may already have succeeded.
		cancel := p.Op
		cancel.Body = nil
		s.Cancel = &cancel
		if !accessChanged {
			return x.emit("notice", x.c.messages.Text("settings"), 0)
		}
		if p.Request.any(func(m bitrix24.Input) bool { return !revoked(m) }) {
			return x.emit("notice", x.c.messages.Text("access_changed"), 0)
		}
	}
	return nil
}
