package connector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
)

// Ownership outlives the pollers. Only the supervisor changes the set.
type Ownership map[string]*pgxpool.Conn

// Reserve keeps existing locks and rolls back only new acquisitions on error.
func (locks Ownership) Reserve(ctx context.Context, bots []*Connector) error {
	added := Ownership{}
	defer added.Close()
	for _, bot := range bots {
		if lock := locks[bot.source]; lock != nil {
			bot.ownership = lock
			continue
		}
		if len(locks)+len(added)+1 >= int(bot.DB.Config().MaxConns) {
			return errors.New("need one connection per current and added bot plus one for work")
		}
		lock, err := bot.DB.Acquire(ctx)
		if err != nil {
			return errors.New("cannot reserve bot connection")
		}
		added[bot.source] = lock
		held, err := db.New(lock).TryLockBot(ctx, bot.source)
		if err != nil {
			return errors.New("cannot acquire bot lock")
		}
		if !held {
			return errors.New("another process owns this bot")
		}
		bot.ownership = lock
	}
	for source, lock := range added {
		locks[source] = lock
		delete(added, source)
	}
	return nil
}

// Release removed bots only after their workers have joined.
func (locks Ownership) Retain(bots []*Connector) {
	keep := make(map[string]bool, len(bots))
	for _, bot := range bots {
		keep[bot.source] = true
	}
	for source, lock := range locks {
		if !keep[source] {
			closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = lock.Hijack().Close(closeCtx)
			cancel()
			delete(locks, source)
		}
	}
}

func (locks Ownership) Close() { locks.Retain(nil) }

func (c *Connector) checkOwnership(ctx context.Context) error {
	// Cancelling a ping in flight can close a retained connection.
	probe, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if c.ownership == nil || c.ownership.Conn().Ping(probe) != nil {
		return errors.New("lost database ownership")
	}
	return nil
}

// Run retries transient startup failures on the initial configuration.
func (c *Connector) Run(ctx context.Context) error {
	for {
		retry, err := c.Core.CheckWorkflows(ctx, c.Routes)
		if !retry {
			if err != nil {
				slog.Error("invalid workflow selection", "reason", err)
				return err
			}
			break
		}
		slog.Warn("waiting for Orpheus catalog", "reason", err)
		if !pause(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
	if err := c.waitForBot(ctx, 5*time.Second); err != nil {
		return err
	}
	return c.RunValidated(ctx)
}

// RunValidated starts workers after the catalog and bot checks have passed.
func (c *Connector) RunValidated(parent context.Context) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	if err := c.checkOwnership(ctx); err != nil {
		return err
	}
	if err := c.recover(ctx); err != nil {
		return err
	}
	var workers sync.WaitGroup
	c.ready.Store(true)
	defer func() { c.ready.Store(false); cancel(nil); workers.Wait() }()
	workers.Go(func() {
		for pause(ctx, time.Second) {
			if err := c.checkOwnership(ctx); err != nil {
				cancel(err)
				return
			}
		}
	})
	workers.Go(func() {
		for ctx.Err() == nil {
			if err := c.sampleQueue(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("queue sample failed", "class", fmt.Sprintf("%T", err))
			}
			pause(ctx, 15*time.Second)
		}
	})
	if c.RetentionDays > 0 {
		workers.Go(func() {
			for ctx.Err() == nil {
				if err := c.prune(ctx); err != nil && ctx.Err() == nil {
					slog.Warn("Bitrix24 cleanup failed", "class", fmt.Sprintf("%T", err))
				}
				pause(ctx, time.Hour)
			}
		})
	}
	workers.Go(func() { c.pollLoop(ctx, cancel) })
	workers.Go(func() {
		for ctx.Err() == nil {
			sent, err := c.dispatch(ctx)
			if err != nil {
				cancel(err)
				return
			}
			if !sent {
				pause(ctx, 250*time.Millisecond)
			}
		}
	})
	// A stream stays open while a separate short transaction can dispatch
	// a clarification or record a command for the same chat.
	workers.Go(func() {
		if err := c.streams(ctx); err != nil {
			cancel(err)
		}
	})
	// Keep only one scheduler per dialog. A slow stream must not block other chats.
	busy := map[string]bool{}
	done := make(chan string, 16)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case id := <-done:
			delete(busy, id)
		case <-tick.C:
			if len(busy) >= 16 {
				continue
			}
			ids, err := db.New(c.DB).DueDialogs(ctx, c.source)
			if err != nil {
				return err
			}
			for _, id := range ids {
				if busy[id] {
					continue
				}
				busy[id] = true
				workers.Go(func() {
					if err := c.step(ctx, id); err != nil && ctx.Err() == nil {
						slog.Warn("dialog step failed", "class", fmt.Sprintf("%T", err))
					}
					done <- id
				})
				if len(busy) >= 16 {
					break
				}
			}
		}
	}
}

func (c *Connector) waitForBot(ctx context.Context, delay time.Duration) error {
	for {
		err := c.Bot.Validate(ctx)
		if !bitrix24.Retryable(err) {
			return err
		}
		wait := delay
		if apiErr, ok := errors.AsType[*bitrix24.Error](err); ok {
			wait = max(wait, apiErr.Retry)
		}
		slog.Warn("waiting for Bitrix24", "delay", wait)
		if !pause(ctx, wait) {
			return ctx.Err()
		}
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (c *Connector) pollLoop(ctx context.Context, cancel context.CancelCauseFunc) {
	backoff := time.Second
	for ctx.Err() == nil {
		more, err := c.poll(ctx)
		wait := 5 * time.Second
		if err != nil {
			var apiErr *bitrix24.Error
			if errors.As(err, &apiErr) && apiErr.Fatal() {
				cancel(apiErr)
				return
			}
			if ctx.Err() == nil {
				slog.Warn("poll failed", "class", fmt.Sprintf("%T", err))
			}
			backoff = min(time.Minute, 2*backoff)
			wait = backoff
			if apiErr != nil {
				wait = max(wait, apiErr.Retry)
			}
		} else {
			backoff = time.Second
			if more {
				wait = 2 * time.Second
			}
		}
		pause(ctx, wait)
	}
}
