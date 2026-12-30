package connector

import (
	"context"
	"errors"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	api "github.com/orpheus-agents/orpheus/client"
)

// This optional test creates and cancels an actual run on an isolated
// local API. It does not need a worker or a Bitrix24 credential.
func TestLocalRealCore(t *testing.T) {
	endpoint := os.Getenv("TEST_ORPHEUS_URL")
	if endpoint == "" {
		t.Skip("requires a disposable local Orpheus API without a worker")
	}
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() != "127.0.0.1" {
		t.Fatal("TEST_ORPHEUS_URL must use 127.0.0.1")
	}

	c, b := fixture(t, nil)
	core, err := orpheus.New(endpoint, os.Getenv("TEST_ORPHEUS_API_KEY"))
	must(t, err)
	c.Core = core
	_, err = core.CheckWorkflows(t.Context(), c.Routes)
	must(t, err)
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "local test")}}))
	must(t, c.step(ctx, first))
	var op orpheus.Operation
	must(t, c.update(ctx, first, func(x *change) error { op = x.s.Pending.Op; return nil }))
	a, err := c.Core.Submit(ctx, op)
	must(t, err)
	t.Log("created session through core")
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Run != a.RunID || x.s.Session != a.SessionID {
			t.Fatal("POST replay produced a different run")
		}
		return nil
	}))
	run, err := c.Core.FindRun(ctx, op)
	must(t, err)
	if run == nil || run.ID != a.RunID {
		t.Fatal("recovery lookup missed")
	}
	t.Log("verified idempotency and recovered by fingerprint")
	var last int64
	must(t, core.Replay(ctx, a.SessionID, 0, func(event orpheus.Update) error {
		last = event.Sequence
		return nil
	}))
	if last == 0 {
		t.Fatal("missing session events")
	}
	t.Log("replayed core events through", last)
	observed := make(chan error, 1)
	go func() { observed <- c.observe(ctx, subscription{dialog: first, run: a.RunID, session: a.SessionID}) }()
	for {
		var seq int
		must(t, c.DB.QueryRow(ctx, `SELECT (state->>'Cursor')::int FROM b24_dialogs WHERE id=$1`, first).Scan(&seq))
		if seq > 0 {
			t.Log("core SSE sequence", seq)
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("no SSE")
		case err := <-observed:
			t.Fatal("stream ended early", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{fromUser(2, 2, "stop")}}))
	must(t, c.step(ctx, first))
	check, err := c.Core.Run(ctx, a.SessionID, a.RunID)
	must(t, err)
	if check.Status != api.RunStatusCancelled && check.Status != api.RunStatusCancelling {
		t.Fatal(check.Status)
	}
	t.Log("core cancellation", check.Status)
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).CommandID != 33 {
		t.Fatal("no stop receipt")
	}
	stop()
	if err := <-observed; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
