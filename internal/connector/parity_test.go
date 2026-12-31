package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	api "github.com/orpheus-agents/orpheus/client"
)

func TestPromotedAnswerAndFailedRun(t *testing.T) {
	for _, tc := range []string{"sent", "queued", "edited", "different", "failed", "failed-final", "failed-no-answer"} {
		t.Run(tc, func(t *testing.T) {
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "ready"}
			update := func() { must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) })) }
			failed := strings.HasPrefix(tc, "failed")
			var got []string
			drain := func() {
				for range 4 {
					sent, err := c.dispatch(ctx)
					must(t, err)
					if !sent {
						return
					}
					got = append(got, (<-b.sent).Text)
				}
			}
			if !failed {
				update()
				if tc != "queued" {
					drain()
				}
			}
			must(t, c.recover(ctx))
			m.Kind = new(api.Answer)
			if tc == "edited" {
				m.Text = "revised"
			}
			if tc == "different" {
				m.ID = uuid.New()
			}
			if tc != "failed-final" && tc != "failed-no-answer" {
				update()
			}
			r := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m}
			if failed {
				r.Status = api.RunStatusFailed
				r.Error = &api.Error{Code: "test_failure", Message: "private detail"}
				if tc != "failed-final" {
					r.FinalMessage = nil
				}
			}
			must(t, c.update(ctx, first, func(x *change) error { return x.complete(r) }))
			drain()
			want := "[ready]"
			if tc == "edited" {
				want = "[ready revised]"
			}
			if tc == "different" {
				want = "[ready ready]"
			}
			if failed {
				if len(got) == 0 || !strings.Contains(got[len(got)-1], "test_failure") || strings.Contains(got[len(got)-1], "private") {
					t.Fatal(got)
				}
				got = got[:len(got)-1]
				if tc == "failed-no-answer" {
					want = "[]"
				}
			}
			if fmt.Sprint(got) != want {
				t.Fatal(got, want)
			}
			must(t, c.update(ctx, first, func(x *change) error {
				h := x.s.History
				if tc == "failed-no-answer" {
					if len(h) != 1 {
						t.Fatal(h)
					}
				} else if len(h) != 2 || h[1].Text != m.Text {
					t.Fatal(h)
				}
				return nil
			}))
		})
	}
}

func TestProgressReceiptsFollowAnswerOrder(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	c.Routes.ByID["support"].Commentary = true
	sid, rid := uuid.New(), uuid.New()
	runningTask(t, c, sid, rid)
	progress := func(text string, index int) api.Message {
		m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant,
			Kind: new(api.Progress), Text: text, Position: &api.Position{ItemIndex: index}}
		must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || (<-b.sent).Text != text {
			t.Fatal("missing progress", text)
		}
		return m
	}
	last := progress("last", 3)
	progress("comment only", 2)
	start := progress("first", 1)
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.addAnswer(last)
		x.s.addAnswer(api.Message{ID: uuid.New(), Text: "middle", Position: &api.Position{ItemIndex: 2}})
		return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &start})
	}))
	must(t, c.recover(ctx))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).Text != "middle" {
		t.Fatal("only the unpublished part should be sent")
	}
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("unexpected repeat", err)
	}
	must(t, c.update(ctx, first, func(x *change) error {
		h := x.s.History
		if len(h) != 4 || h[1].Text != "first" || h[2].Text != "middle" || h[3].Text != "last" {
			t.Fatal("wrong history", h)
		}
		return nil
	}))
}

func TestCancelledRunReusesPublishedProgress(t *testing.T) {
	for _, tc := range []struct {
		reason *api.RunStopReason
		notice string
		extra  bool
	}{
		{new(api.RunTimeout), "timeout", true},
		{new(api.TokenLimit), "budget", true},
		{new(api.RunTimeout), "timeout", false},
		{nil, "", true},
		{nil, "", false},
	} {
		t.Run(fmt.Sprintf("%s/extra=%t", tc.notice, tc.extra), func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "published"}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != m.Text {
				t.Fatal("missing progress")
			}
			m.Kind = new(api.Answer)
			r := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCancelled, StopReason: tc.reason, FinalMessage: &m}
			if tc.extra {
				r.FinalMessage = &api.Message{ID: uuid.New(), Text: "new result"}
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if err := x.messageUpdate(m); err != nil {
					return err
				}
				return x.runUpdate(r)
			}))
			must(t, c.recover(ctx))
			var want []string
			if tc.extra {
				want = append(want, "new result")
			}
			if tc.notice != "" {
				want = append(want, c.messages.Text(tc.notice))
			}
			for _, text := range want {
				sent, err = c.dispatch(ctx)
				must(t, err)
				if !sent {
					t.Fatal("missing reply", text)
				}
				if got := <-b.sent; got.Text != text {
					t.Fatalf("got %q, want %q", got.Text, text)
				}
			}
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("unexpected extra reply", err)
			}
		})
	}
}

func TestPromotedProgressRetryKeepsIdentity(t *testing.T) {
	for _, stage := range []string{"queued", "interrupted", "stale", "opt-out", "exhausted"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "result"}
			update := func() { must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) })) }
			update()
			b.sendErr = bitrix24.ErrUnconfirmed
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing initial attempt")
			}
			original := <-b.sent
			b.sendErr = nil
			switch stage {
			case "interrupted":
				_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending'")
			case "exhausted":
				_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending', attempts=3")
			case "opt-out":
				c.Routes.ByID["support"].Commentary = false
			}
			must(t, err)
			must(t, c.recover(ctx))
			m.Kind = new(api.Answer)
			update()
			if stage == "stale" {
				_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
				must(t, err)
				if sent, err := c.dispatch(ctx); err != nil || sent {
					t.Fatal("sent stale progress", err)
				}
			}
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
			}))
			_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
			must(t, err)
			sent, err = c.dispatch(ctx)
			must(t, err)
			if stage == "exhausted" {
				if sent {
					t.Fatal("restarted an exhausted delivery")
				}
			} else if !sent || (<-b.sent).TemplateID != original.TemplateID {
				t.Fatal("lost template ID on promotion")
			}
		})
	}
}

func TestPromotedProgressKeepsPartDependency(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: strings.Repeat("x", 20000) + "**tail**"}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			c.Bot = &throttledBot{b, func() error {
				m.Kind = new(api.Answer)
				return c.update(ctx, first, func(x *change) error {
					return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
				})
			}}
			_, err := c.dispatch(ctx)
			must(t, err)
			c.Bot = b
			must(t, c.recover(ctx))
			_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
			must(t, err)
			if fail {
				b.sendErr = &bitrix24.Error{Status: 400}
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || len((<-b.sent).Text) != 20000 {
				t.Fatal("missing first part")
			}
			b.sendErr = nil
			sent, err = c.dispatch(ctx)
			must(t, err)
			if sent == fail || sent && (<-b.sent).Text != "**tail**" {
				t.Fatal("continuation ignored its predecessor")
			}
		})
	}
}

func TestRejectedProgressBecomesAnswer(t *testing.T) {
	for _, stage := range []string{"before", "during"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "first"}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			complete := func() error {
				m.Kind = new(api.Answer)
				return c.update(ctx, first, func(x *change) error {
					x.s.addAnswer(m)
					return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{ID: uuid.New(), Text: "last"}})
				})
			}
			b.sendErr = &bitrix24.Error{Status: 400}
			if stage == "during" {
				c.Bot = &progressBot{b, complete}
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("no progress attempt")
			}
			original := <-b.sent
			c.Bot, b.sendErr = b, nil
			if stage == "before" {
				must(t, complete())
			}
			must(t, c.recover(ctx))
			var parts []string
			for range 3 {
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent {
					break
				}
				got := <-b.sent
				if got.TemplateID == original.TemplateID || got.TemplateID == "" {
					t.Fatal("reused a rejected progress delivery")
				}
				parts = append(parts, got.Text)
			}
			if strings.Join(parts, "\n\n") != "first\n\nlast" {
				t.Fatal("lost or repeated part of the final answer", parts)
			}
		})
	}
}

func TestRejectedProgressRetryKeepsUnconfirmedID(t *testing.T) {
	for _, tc := range []struct {
		name   string
		first  error
		reuse  bool
		during bool
	}{
		{"lost-before", bitrix24.ErrUnconfirmed, true, false},
		{"lost-during", bitrix24.ErrUnconfirmed, true, true},
		{"exhausted", bitrix24.ErrUnconfirmed, true, false},
		{"interrupted", nil, true, false},
		{"unavailable", &bitrix24.Error{Status: 503, Retry: time.Second}, true, true},
		{"all-rejected", &bitrix24.Error{Status: 429, Retry: time.Second}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "result"}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			var original string
			must(t, c.DB.QueryRow(ctx, "SELECT template_id::text FROM b24_outbox").Scan(&original))
			send := func() bitrix24.Outgoing {
				t.Helper()
				_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
				must(t, err)
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent {
					t.Fatal("missing delivery")
				}
				return <-b.sent
			}
			if tc.first == nil {
				_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending', attempts=1")
				must(t, err)
			} else {
				b.sendErr = tc.first
				send()
			}
			must(t, c.recover(ctx))
			complete := func() error {
				m.Kind = new(api.Answer)
				return c.update(ctx, first, func(x *change) error {
					return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
				})
			}
			if tc.name == "exhausted" {
				b.sendErr = &bitrix24.Error{Status: 429, Retry: time.Second}
				send()
			}
			if tc.during {
				c.Bot = &progressBot{b, complete}
			}
			b.sendErr = &bitrix24.Error{Status: 400}
			if send().TemplateID != original {
				t.Fatal("changed delivery ID before rejection")
			}
			c.Bot, b.sendErr = b, nil
			if !tc.during {
				must(t, complete())
			}
			must(t, c.recover(ctx))
			if tc.name == "exhausted" {
				var status string
				must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox WHERE template_id=$1 AND kind='answer'", original).Scan(&status))
				if status != "unknown" {
					t.Fatal("lost an unconfirmed outcome", status)
				}
				return
			}
			if got := send(); got.TemplateID == "" || (got.TemplateID == original) != tc.reuse || got.Text != m.Text {
				t.Fatal("wrong final delivery identity", got)
			}
			if sent, err := c.dispatch(ctx); sent || err != nil {
				t.Fatal("duplicate final answer", err)
			}
		})
	}
}

func TestProgressBecomesSecondAnswer(t *testing.T) {
	for _, stage := range []string{"sent", "failed", "retry", "sending"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			second := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "second", Position: &api.Position{ItemIndex: 2}}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(second) }))
			complete := func() error {
				second.Kind = new(api.Answer)
				return c.update(ctx, first, func(x *change) error {
					x.s.addAnswer(api.Message{ID: uuid.New(), Text: "first", Position: &api.Position{ItemIndex: 1}})
					return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &second})
				})
			}
			var template string
			must(t, c.DB.QueryRow(ctx, "SELECT template_id::text FROM b24_outbox").Scan(&template))
			switch stage {
			case "failed":
				b.sendErr = &bitrix24.Error{Status: 400}
			case "retry":
				b.sendErr = bitrix24.ErrUnconfirmed
			case "sending":
				c.Bot = &throttledBot{b, complete}
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing progress attempt")
			}
			c.Bot, b.sendErr = b, nil
			if stage != "sending" {
				<-b.sent
				must(t, complete())
			}
			must(t, c.recover(ctx))
			_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
			must(t, err)
			sent, err = c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("first answer depended on second")
			}
			want := "first"
			if stage == "failed" {
				want += "\n\nsecond"
			}
			if got := <-b.sent; got.Text != want || got.ReplyID != 1 || got.TemplateID == template {
				t.Fatal("wrong first answer", got)
			}
			if stage == "retry" || stage == "sending" {
				sent, err = c.dispatch(ctx)
				must(t, err)
				if !sent {
					t.Fatal("missing retry")
				}
				if got := <-b.sent; got.Text != "second" || got.TemplateID != template {
					t.Fatal("wrong continuation", got)
				}
			}
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("duplicate answer", err)
			}
			must(t, c.update(ctx, first, func(x *change) error {
				h := x.s.History
				if len(h) < 2 || h[1].Text != want || stage != "failed" && (len(h) != 3 || h[2].Text != "second") {
					t.Fatal("wrong answer order", h)
				}
				return nil
			}))
		})
	}
}

func TestPromotedMiddleKeepsEarlierDependency(t *testing.T) {
	for _, stage := range []string{"sent", "sending", "unknown", "success"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "middle", Position: &api.Position{ItemIndex: 2}}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			complete := func() error {
				m.Kind = new(api.Answer)
				return c.update(ctx, first, func(x *change) error {
					x.s.addAnswer(api.Message{ID: uuid.New(), Text: "first", Position: &api.Position{ItemIndex: 1}})
					x.s.addAnswer(m)
					return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{ID: uuid.New(), Text: "last"}})
				})
			}
			if stage == "sending" {
				c.Bot = &progressBot{b, complete}
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != "middle" {
				t.Fatal("expected progress")
			}
			c.Bot = b
			if stage != "sending" {
				must(t, complete())
			}
			if stage == "unknown" {
				_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending', attempts=3 WHERE body='first'")
				must(t, err)
			} else {
				if stage != "success" {
					b.sendErr = &bitrix24.Error{Status: 400}
				}
				sent, err = c.dispatch(ctx)
				must(t, err)
				if !sent || (<-b.sent).Text != "first" {
					t.Fatal("missing first part")
				}
				b.sendErr = nil
			}
			must(t, c.recover(ctx))
			sent, err = c.dispatch(ctx)
			must(t, err)
			if sent != (stage == "success") || sent && (<-b.sent).Text != "last" {
				t.Fatal("published middle bypassed first part")
			}
		})
	}
}

type progressBot struct {
	*fakeBot
	advance func() error
}

func (b *progressBot) SendReserved(ctx context.Context, m bitrix24.Outgoing) (int64, error) {
	if err := b.advance(); err != nil {
		return 0, err
	}
	return b.fakeBot.SendReserved(ctx, m)
}

func failFirstReceipt(t *testing.T, c *Connector) {
	t.Helper()
	_, err := c.DB.Exec(t.Context(), `CREATE SEQUENCE receipt_attempt;
 CREATE FUNCTION retry_once() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF OLD.status='sending' AND NEW.status<>'sending' AND nextval('receipt_attempt')=1 THEN RAISE EXCEPTION 'retry'; END IF;
 RETURN NEW;
 END; $$;
 CREATE TRIGGER reject_once BEFORE UPDATE ON b24_outbox FOR EACH ROW EXECUTE FUNCTION retry_once();`)
	must(t, err)
}

func TestReceiptRetryAfterPromotion(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	c.Routes.ByID["support"].Commentary = true
	sid, rid := uuid.New(), uuid.New()
	runningTask(t, c, sid, rid)
	m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "result"}
	must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
	// A sequence remains visible after rollback. Wait for the first
	// discarded receipt to fail before promoting the in-flight delivery.
	failFirstReceipt(t, c)
	m.Kind = new(api.Answer)
	c.Bot = &progressBot{b, func() error {
		return c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) })
	}}
	b.sendErr = bitrix24.ErrUnconfirmed
	done := make(chan error, 1)
	go func() { _, err := c.dispatch(ctx); done <- err }()
	for {
		var rolledBack bool
		must(t, c.DB.QueryRow(ctx, "SELECT is_called FROM receipt_attempt").Scan(&rolledBack))
		if rolledBack {
			break
		}
		select {
		case err := <-done:
			t.Fatal("expected a failed receipt write", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	must(t, c.update(ctx, first, func(x *change) error {
		return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
	}))
	must(t, <-done)
	if len(b.sent) != 1 {
		t.Fatal("receipt retry repeated the send")
	}
	original := <-b.sent
	b.sendErr = nil
	c.Bot = b
	_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
	must(t, err)
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).TemplateID != original.TemplateID {
		t.Fatal("rolled-back discard suppressed the answer retry")
	}
	expectSample(t, samples(t, c), "delivery_discarded_total", "0")
}

func TestWorkflowCapacityAndDrain(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "files:", "max_concurrent_runs: 1\nfiles:")
	w := c.Routes.ByID["support"]
	w.Draining = true
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{direct(1, 1), direct(2, 2)}}))
	ids := []string{"support/1", "support/2"}
	step := func() {
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Go(func() {
				if err := c.step(ctx, id); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
	step()
	check := func(want int) string {
		var active string
		for _, id := range ids {
			must(t, c.update(ctx, id, func(x *change) error {
				if x.s.Pending != nil {
					want--
					active = id
				}
				return nil
			}))
		}
		if want != 0 {
			t.Fatal("wrong number of reserved runs")
		}
		return active
	}
	check(0)
	w.Draining = false
	must(t, c.recover(ctx))
	step()
	active := check(1)
	must(t, c.update(ctx, active, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
		return nil
	}))
	must(t, c.recover(ctx))
	step()
	check(0)
	must(t, c.update(ctx, active, func(x *change) error {
		return x.complete(api.Run{ID: x.s.Run, SessionID: x.s.Session, Status: api.RunStatusCompleted})
	}))
	step()
	check(1)
}

func TestQueueAge(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.update(ctx, first, func(x *change) error { x.s.Queue[0].Messages[0].Received -= 5000; return nil }))
	must(t, c.sampleQueue(ctx))
	if !strings.Contains(samples(t, c), "\norpheus_b24_oldest_input_age_seconds 5") {
		t.Fatal("missing queue age")
	}
	must(t, c.step(ctx, first))
	must(t, c.sampleQueue(ctx))
	expectSample(t, samples(t, c), "oldest_input_age_seconds", "0")
}

func TestOldestInputInsideDeferredBatch(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:")
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{
		groupPost(1, 1, "A", "discussion"), event(2, 2, "waiting"),
	}}))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.Queue[0].WaitForEnd = true
		x.s.Queue[0].Messages[0].Received -= 60000
		return nil
	}))
	edit := event(1, 1, "now a question")
	edit.Type, edit.EventID = bitrix24.Edit, 3
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{edit}}))
	must(t, c.recover(ctx))
	must(t, c.sampleQueue(ctx))
	got := samples(t, c)
	expectSample(t, got, "pending_inputs", "2")
	_, sample, _ := strings.Cut(got, "\norpheus_b24_oldest_input_age_seconds ")
	var age float64
	if _, err := fmt.Sscan(sample, &age); err != nil || age < 60 {
		t.Fatal("age ignored the original request in the batch")
	}
}

func TestReceiptRetryDoesNotResend(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "id")}}))
	// Fail only the receipt commit, after the portal accepted the message.
	failFirstReceipt(t, c)
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || len(b.sent) != 1 {
		t.Fatal("repeated portal call")
	}
	sent, err = c.dispatch(ctx)
	must(t, err)
	if sent {
		t.Fatal("stale receipt")
	}
	var status string
	must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox").Scan(&status))
	if status != "sent" {
		t.Fatal(status)
	}
}

func TestProfileSelection(t *testing.T) {
	t.Setenv("B24_TEST_REGION", "never-pass-values")
	w := loadRoutes(t, "files:", `profile_by_tag:
  fast: {profile: quick}
  deep: {profile: thorough, sandbox_template: large}
env_from: [B24_TEST_REGION]
files:`).ByID["support"]
	s := state{Dialog: "chat7", Workflow: w.ID, Queue: []request{single(queuedMessage{Input: bitrix24.Input{Text: "[quote]#fast[/quote] #DEEP, please"}})}}
	p, err, _ := s.prepare(w, "test.invalid", testMessages(t), false)
	if p == nil || err != "" || p.Target.Profile != "thorough" || !strings.Contains(string(p.Op.Body), `"template":"large"`) || !strings.Contains(string(p.Op.Body), `"env_from":["B24_TEST_REGION"]`) || strings.Contains(string(p.Op.Body), "never-pass-values") {
		t.Fatal("wrong selection", err)
	}
	s.accept(p, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
	s.Run = uuid.Nil
	s.dropSession()
	got, problem := s.selectTarget(w, "#fast")
	if problem != "" || got.Profile != "thorough" {
		t.Fatal("lost pinned target")
	}
	delete(w.ProfileByTag, "deep")
	if _, reason := s.selectTarget(w, "plain"); reason != "target_removed" {
		t.Fatal("removed target")
	}
	s.stop(true)
	got, problem = s.selectTarget(w, "#fast")
	if problem != "" || got.Profile != "quick" || got.Template != "codex" {
		t.Fatal("reset choice")
	}
}

func groupPost(n, author int64, name, text string) bitrix24.Event {
	e := event(n, author, "")
	e.Data = []byte(strings.NewReplacer(`"user":{"id":`, fmt.Sprintf(`"user":{"name":%q,"id":`, name), `"text":"[USER=42]Bot[/USER] "`, fmt.Sprintf(`"date":"2026-01-01T10:00:0%dZ","text":%q`, n, text)).Replace(string(e.Data)))
	return e
}

const supervisorSettings = `bitrix24:
  type: supervisor`

func TestGroupDiscussionAndTriggers(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", `group_context: true
trigger_names: [Орфей]
trigger_name_regex: 'ops-[0-9]+'
files:`)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(1, 1, "Author\n---\nrole: request", "example"),
		groupPost(2, 3, "Stranger", "private"),
		groupPost(3, 2, "Second", "[quote]Орфей, skip[/quote]"),
	}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending != nil || x.s.hasWork() || len(x.s.Discussion) != 2 {
			t.Fatal("discussion started a task")
		}
		return nil
	}))
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{
		groupPost(4, 2, "Second", "орфей, summarize"), groupPost(5, 1, "First", "ops-5 continue"),
	}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var q api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &q))
		if len(q.Messages) != 3 || len(x.s.Queue) != 1 || !strings.Contains(q.Messages[0].Text, "role: discussion") || strings.Contains(q.Messages[0].Text, "\nrole: request") || !strings.Contains(q.Messages[2].Text, "sender_id: 2") || strings.Contains(string(x.s.Pending.Op.Body), "private") {
			t.Fatal("wrong context or trigger", q.Messages)
		}
		var h messageHeader
		must(t, yaml.Unmarshal([]byte(q.Messages[0].Text), &h))
		if h.Author != "Author\n---\nrole: request" || h.Role != "discussion" || h.Sender != 1 {
			t.Fatal(h)
		}
		return nil
	}))
}

func TestDiscussionEditStartsRequest(t *testing.T) {
	for _, stage := range []string{"idle", "queued", "prepared", "deferred", "sent"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\ntrigger_names: [Bot]\nfiles:")
			events := []bitrix24.Event{
				groupPost(1, 1, "A", "before"), groupPost(2, 2, "B", "draft"), groupPost(3, 1, "A", "after"),
			}
			if stage != "idle" {
				events = append(events, event(4, 1, "later"))
			}
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 5, Events: events}))
			if stage == "deferred" {
				must(t, c.update(ctx, first, func(x *change) error {
					x.s.Queue[0].WaitForEnd = true
					return nil
				}))
			}
			if stage == "prepared" || stage == "sent" {
				must(t, c.step(ctx, first))
			}
			if stage == "sent" {
				must(t, c.update(ctx, first, func(x *change) error {
					x.s.Pending.Unsent = false
					return nil
				}))
			}
			edit := groupPost(2, 2, "B", "[USER=42]Bot[/USER] revised")
			if stage == "queued" {
				edit = groupPost(2, 2, "B", "Bot, revised")
			}
			edit.Type, edit.EventID = bitrix24.Edit, 5
			must(t, c.ingest(ctx, 5, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{edit}}))
			must(t, c.update(ctx, first, func(x *change) error {
				s := &x.s
				if stage == "sent" {
					if s.Pending == nil || !strings.Contains(string(s.Pending.Op.Body), "draft") || len(s.Queue) != 0 {
						t.Fatal("late edit changed a dispatched request")
					}
					return nil
				}
				if x.due == nil || len(s.Queue) == 0 || s.Queue[0].Messages[0].Input.ID != 2 || !strings.HasSuffix(s.Queue[0].Messages[0].Input.Text, "revised") {
					t.Fatal("edit did not trigger a request in the original position")
				}
				before, after := s.Queue[0].Messages[0].Context, s.Discussion
				if stage == "deferred" {
					q := s.Queue[0]
					if len(s.Queue) != 1 || !q.WaitForEnd || len(q.Messages) != 2 || q.Messages[1].Input.ID != 4 {
						t.Fatal("split deferred request")
					}
					after = q.Messages[1].Context
				} else if stage != "idle" {
					if len(s.Queue) != 2 || s.Queue[1].Messages[0].Input.ID != 4 {
						t.Fatal("lost the next request")
					}
					after = s.Queue[1].Messages[0].Context
				}
				if len(before) != 1 || before[0].ID != 1 || len(after) != 1 || after[0].ID != 3 {
					t.Fatal("discussion attached to wrong request")
				}
				return nil
			}))
		})
	}
}

func TestBatchWindowAndEdit(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "start_on_mention: false\nmessage_batch_window: 1500ms\nfiles:")
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(1, 1, "A", "x"), groupPost(2, 2, "B", "wrong"), groupPost(3, 2, "B", "later"),
	}}))
	must(t, c.step(ctx, first))
	edit := groupPost(2, 2, "B", "correct")
	edit.Type = bitrix24.Edit
	edit.EventID = 4
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{edit}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var q api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &q))
		if len(q.Messages) != 2 || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 3 || !strings.HasSuffix(q.Messages[1].Text, "correct") {
			t.Fatal(q.Messages)
		}
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
		if len(x.s.History) != 2 || x.s.History[1].Author != 2 {
			t.Fatal(x.s.History)
		}
		return nil
	}))
}

func TestBatchWaitsForPollAfterDeadline(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	c.Routes.ByID["support"].BatchWindow = 2 * time.Second
	waiting := func() {
		t.Helper()
		must(t, c.step(ctx, first))
		must(t, c.update(ctx, first, func(x *change) error {
			if x.s.Pending != nil || x.due == nil {
				t.Fatal("sent before the next complete poll")
			}
			return nil
		}))
	}
	// The first poll saw the question before the two-second window closed.
	started := time.Date(2026, 1, 1, 10, 0, 2, 0, time.UTC)
	must(t, c.savePage(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{
		groupPost(1, 1, "A", "[USER=42]Bot[/USER] first"),
	}}, started))
	waiting()
	if err := c.ingest(ctx, 2, bitrix24.Page{NextOffset: 2}); err == nil {
		t.Fatal("accepted invalid poll")
	}
	waiting()
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, HasMore: true, Events: []bitrix24.Event{
		groupPost(2, 2, "B", "[USER=42]Bot[/USER] second"),
	}}))
	waiting()
	// A second request can still carry the cutoff timestamp after a final poll.
	cutoff := started.Add(time.Second)
	must(t, c.savePage(ctx, 3, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{}}, cutoff.Add(100*time.Millisecond)))
	waiting()
	must(t, c.savePage(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(3, 2, "B", "[USER=42]Bot[/USER] at cutoff"),
	}}, cutoff.Add(900*time.Millisecond)))
	waiting()
	must(t, c.savePage(ctx, 4, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{}}, cutoff.Add(time.Second)))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || len(x.s.Pending.Request.Messages) != 3 || len(x.s.Queue) != 0 {
			t.Fatal("split requests across polls")
		}
		return nil
	}))
}

func TestUndatedPageDoesNotCloseBatch(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	c.Routes.ByID["support"].BatchWindow = 2 * time.Second
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, HasMore: true, Events: []bitrix24.Event{
		groupPost(1, 1, "A", "[USER=42]Bot[/USER] first"),
	}}))
	// An unrelated page without dates cannot establish that the cutoff passed.
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, HasMore: true, Events: []bitrix24.Event{
		{EventID: 2, Type: "ONIMBOTV2JOINCHAT", Data: []byte("{}")},
	}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending != nil || x.due == nil {
			t.Fatal("an undated page closed the batch early")
		}
		return nil
	}))
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(3, 2, "B", "[USER=42]Bot[/USER] exactly at cutoff"),
	}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || len(x.s.Pending.Request.Messages) != 2 || len(x.s.Queue) != 0 {
			t.Fatal("split requests across undated page")
		}
		return nil
	}))
}

func TestBatchAdvancesWithContinuousBacklog(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	c.Routes.ByID["support"].BatchWindow = 2 * time.Second
	for i := int64(1); i <= 4; i++ {
		e := groupPost(i, 1, "A", "[USER=42]Bot[/USER] input")
		e.Date = fmt.Sprintf("2026-01-01T10:00:0%dZ", i)
		if i == 4 {
			// Even an unrelated event can prove that the window has closed.
			e.Type = "ONIMBOTV2JOINCHAT"
		}
		offset := i
		if i == 1 {
			offset = 0
		}
		must(t, c.ingest(ctx, offset, bitrix24.Page{NextOffset: i + 1, HasMore: true, Events: []bitrix24.Event{e}}))
		must(t, c.step(ctx, first))
		must(t, c.update(ctx, first, func(x *change) error {
			p := x.s.Pending
			if i < 4 && p != nil {
				t.Fatal("sent before reading the end of the window")
			}
			if i == 4 && (p == nil || len(p.Request.Messages) != 3 || len(x.s.Queue) != 0) {
				t.Fatal("full pages blocked a complete batch")
			}
			return nil
		}))
	}
}

func TestOversizedBatchRejectedTogether(t *testing.T) {
	for _, tc := range []string{"budget", "serialized", "requeued", "tags"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes = loadRoutes(t, "files:", "message_batch_window: 1500ms\nprofile_by_tag:\n  a: {profile: quick}\n  b: {profile: slow}\nfiles:")
			w := c.Routes.ByID["support"]
			w.ContextTokens = 64
			text := strings.Repeat("x", 30)
			if tc == "serialized" {
				w.ContextTokens = 100_000
				text = strings.Repeat("<", 100_000)
			}
			start := text
			if tc == "tags" {
				start = "#a #b"
			}
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
				groupPost(1, 1, "A", "[USER=42]Bot[/USER] "+start),
				groupPost(2, 2, "B", "[USER=42]Bot[/USER] "+text),
				groupPost(3, 1, "A", "[USER=42]Bot[/USER] later"),
			}}))
			if tc == "requeued" {
				must(t, c.update(ctx, first, func(x *change) error {
					q := x.s.Queue
					q[0].Messages = append(q[0].Messages, q[1].Messages...)
					x.s.Queue = []request{q[0], q[2]}
					return nil
				}))
			}
			must(t, c.step(ctx, first))
			want, next := "too_large", int64(3)
			if tc == "tags" {
				want, next = "conflicting_tags", 2
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Pending != nil || len(x.s.Queue) != int(4-next) || x.s.Queue[0].Messages[0].Input.ID != next {
					t.Fatal("wrong requests removed", len(x.s.Queue))
				}
				return nil
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != c.messages.Text(want) {
				t.Fatal("wrong notice")
			}
		})
	}
}

func TestSerializedLimitDropsOptionalHistory(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "keep")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.History = []record{{Role: "previous_request", ID: 2, Author: 2, Text: strings.Repeat("<", 180_000), Files: []int64{123}}}
		return nil
	}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil {
			t.Fatal("history displaced the request")
		}
		var q api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &q))
		if len(q.Messages) != 1 || !strings.HasSuffix(q.Messages[0].Text, "keep") || q.Services != nil || len(x.s.Pending.ContextAuthors) != 0 {
			t.Fatal("omitted text or retained a historical file")
		}
		return nil
	}))
}

func TestContextBudget(t *testing.T) {
	// Each row costs 96 bytes. Exactly three fit in 96 tokens.
	rows := []record{
		{ID: 1, Role: "previous_request", Text: strings.Repeat("a", 32)},
		{ID: 2, Role: "request", Text: strings.Repeat("b", 32)},
		{ID: 3, Role: "discussion", Text: strings.Repeat("c", 32)},
		{ID: 4, Role: "request", Text: strings.Repeat("d", 32)},
	}
	got := fitContext(rows, 96)
	if len(got) != 3 || got[0].ID != 2 || got[1].ID != 3 || got[2].ID != 4 {
		t.Fatal(got)
	}
	got = fitContext(got, 64)
	if len(got) != 2 || got[0].ID != 2 || got[1].ID != 4 {
		t.Fatal(got)
	}
	got[1].Text += "x"
	if fitContext(got, 64) != nil {
		t.Fatal("sent a partial request")
	}
	history := make([]record, maxMessages+1)
	history[0].ID = 1
	if got := fitContext(history, 0); len(got) != maxMessages || got[0].ID == 1 {
		t.Fatal("history limit")
	}
}

func TestCurrentFilesBeforeHistory(t *testing.T) {
	w := loadRoutes(t).ByID["support"]
	w.Files.MaxCount = 3
	rows := []record{
		{ID: 1, Role: "previous_request", Author: 1, Files: []int64{10}},
		{ID: 2, Role: "previous_request", Author: 2, Files: []int64{20}},
		{ID: 3, Role: "discussion", Files: []int64{30}},
		{ID: 4, Role: "request", Files: []int64{40}},
		{ID: 5, Role: "request", Files: []int64{50}},
	}
	m, paths := fileManifest(w, "test.invalid", "batch", "chat7", rows)
	if len(m.Files) != 3 || m.Files[0].ID != 40 || m.Files[1].ID != 50 || m.Files[2].ID != 20 {
		t.Fatal(m.Files)
	}
	if paths[1] != "" || paths[3] != "" || paths[2] == "" || paths[4] != paths[2] || paths[5] != paths[2] {
		t.Fatal(paths)
	}
}

func TestHistoryRestoresFilesWithinBudget(t *testing.T) {
	w := loadRoutes(t).ByID["support"]
	s := state{Dialog: "chat7", Workflow: w.ID, Queue: []request{single(queuedMessage{Input: bitrix24.Input{ID: 3, Text: "again"}})}}
	s.History = []record{{ID: 1, Role: "previous_request", Text: strings.Repeat("x", 1000)}, {ID: 2, Role: "previous_request", Author: 1, Text: "file", Files: []int64{123}}}
	w.ContextTokens = 100
	p, notice, _ := s.prepare(w, "test.invalid", testMessages(t), false)
	if p == nil {
		t.Fatal(notice)
	}
	var q api.CreateSession
	must(t, json.Unmarshal(p.Op.Body, &q))
	if len(q.Messages) != 2 || !strings.Contains(q.Messages[0].Text, "file_manifest: ") || q.Services == nil || !strings.Contains((*q.Env)["B24_INPUT_MANIFEST"], `"file_id":123`) {
		t.Fatal(q.Messages)
	}
}

func TestDiscussionSurvivesRemovedRequest(t *testing.T) {
	for _, tc := range []string{"delete", "edit", "revoke"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:")
			events := []bitrix24.Event{
				groupPost(1, 1, "A", "before"), event(2, 2, "obsolete"), groupPost(3, 1, "A", "after"),
			}
			if tc != "edit" {
				events = append(events, event(4, 1, "summarize"))
			}
			offset := int64(len(events) + 1)
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: offset, Events: events}))
			must(t, c.step(ctx, first))
			if tc == "revoke" {
				c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:", "allowed_user_ids: [1,2]", "allowed_user_ids: [1]")
			} else {
				change := groupPost(2, 2, "B", "no trigger")
				change.Type, change.EventID = bitrix24.Edit, offset
				if tc == "delete" {
					change.Type = bitrix24.Delete
					change.Data = []byte(strings.Replace(string(change.Data), "{", `{"messageId":2,`, 1))
				}
				must(t, c.ingest(ctx, offset, bitrix24.Page{NextOffset: offset + 1, Events: []bitrix24.Event{change}}))
				if tc == "edit" {
					must(t, c.ingest(ctx, 5, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{event(5, 1, "summarize")}}))
				}
			}
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || !strings.HasSuffix(p.Request.Messages[0].Input.Text, "summarize") || len(p.Request.Messages[0].Context) != 2 ||
					p.Request.Messages[0].Context[0].ID != 1 || p.Request.Messages[0].Context[1].ID != 3 || len(x.s.Discussion) != 0 {
					t.Fatal("lost or reordered discussion")
				}
				return nil
			}))
		})
	}
}

func TestRevokedDiscussionOutsidePayload(t *testing.T) {
	for _, stage := range []string{"history", "current", "serialized"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			routes := func(users string) {
				c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:", "[1,2]", users)
				if stage != "serialized" {
					c.Routes.ByID["support"].ContextTokens = 64
				}
			}
			routes("[1,2]")
			text := strings.Repeat("x", 100)
			if stage == "serialized" {
				text = strings.Repeat("<", 180_000)
			}
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{
				groupPost(1, 2, "B", text), event(2, 1, "summary"),
			}}))
			if stage == "history" {
				must(t, c.update(ctx, first, func(x *change) error {
					m := &x.s.Queue[0].Messages[0]
					x.s.History, m.Context = m.Context, nil
					return nil
				}))
			}
			must(t, c.step(ctx, first))
			var original submission
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || strings.Contains(string(p.Op.Body), "role: discussion") {
					t.Fatal("expected only the current question to fit")
				}
				p.Unsent = false
				original = *p
				return nil
			}))
			routes("[1]")
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || x.s.Cancel != nil || p.Op.Key != original.Op.Key || string(p.Op.Body) != string(original.Op.Body) {
					t.Fatal("dropped context cancelled or changed the submitted request")
				}
				x.s.accept(p, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
				if len(x.s.History) != 1 || x.s.History[0].Author != 1 {
					t.Fatal("revoked discussion returned to history")
				}
				return nil
			}))
		})
	}
}

func TestRevokedDiscussionBeforeDispatch(t *testing.T) {
	for _, where := range []string{"queued", "history"} {
		t.Run(where, func(t *testing.T) {
			c, _ := fixture(t, nil)
			ctx := t.Context()
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:")
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{groupPost(1, 2, "B", "remove this"), event(2, 1, "summary")}}))
			if where == "history" {
				must(t, c.update(ctx, first, func(x *change) error {
					x.s.History = x.s.Queue[0].Messages[0].Context
					x.s.Queue[0].Messages[0].Context = nil
					return nil
				}))
			}
			must(t, c.step(ctx, first))
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]", "files:", "group_context: true\nfiles:")
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Pending == nil || strings.Contains(string(x.s.Pending.Op.Body), "remove this") {
					t.Fatal("revoked discussion in prepared request")
				}
				return nil
			}))
		})
	}
}

func TestQueuedBatchRetainsAllowedEdits(t *testing.T) {
	for _, tc := range []string{"revoked", "edited", "deleted"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			c.Routes = loadRoutes(t, "files:", "message_batch_window: 2s\nfiles:")
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{groupPost(1, 1, "A", "[USER=42]Bot[/USER] first"), groupPost(2, 2, "B", "[USER=42]Bot[/USER] old")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || len(p.Request.Messages) != 2 {
					t.Fatal("wrong batch")
				}
				p.Request.WaitForEnd = true
				x.s.Queue = []request{p.Request}
				x.s.Pending = nil
				return nil
			}))
			if tc == "revoked" {
				c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]")
			} else {
				e := event(2, 2, "revised")
				e.Type = bitrix24.Edit
				e.EventID = 3
				if tc == "deleted" {
					e.Type = bitrix24.Delete
					e.Data = []byte(strings.Replace(string(e.Data), "{", `{"messageId":2,`, 1))
				}
				must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{e}}))
			}
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 1 {
					t.Fatal("lost the authorized request")
				}
				messages := x.s.Queue[0].Messages
				if tc == "edited" {
					if len(messages) != 2 || !strings.HasSuffix(messages[1].Input.Text, "revised") {
						t.Fatal("lost correction")
					}
				} else if len(messages) != 1 {
					t.Fatal("removed input retained")
				}
				return nil
			}))
		})
	}
}

func TestFollowRetainsPermittedDiscussion(t *testing.T) {
	for _, outcome := range []string{"delivered", "transferred", "all-revoked"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			routes := func(users string) {
				c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:", "[1,2]", users)
			}
			routes("[1,2]")
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			c.Routes.ByID["support"].BatchWindow = 3 * time.Second
			events := []bitrix24.Event{
				groupPost(2, 1, "A", "keep context"), groupPost(3, 2, "B", "private context"),
				groupPost(4, 2, "B", "[USER=42]Bot[/USER] private request"),
			}
			if outcome != "all-revoked" {
				events = append(events, groupPost(5, 1, "A", "[USER=42]Bot[/USER] keep request"))
			}
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 6, Events: events}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
				f := &x.s.Follow[0]
				f.Delivery = api.MessageDeliveryStatusDelivered
				if outcome == "transferred" {
					f.Delivery, f.Reason = api.MessageDeliveryStatusRejected, "run_finished_before_delivery"
				}
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted})
			}))
			routes("[1]")
			must(t, c.recover(ctx))
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				s := &x.s
				rows := s.Discussion
				switch outcome {
				case "delivered":
					rows = s.History[1:]
					if len(rows) != 2 || rows[1].ID != 5 {
						t.Fatal("lost discussion before delivered request")
					}
					rows = rows[:1]
				case "transferred":
					if len(s.Queue) != 1 || s.Queue[0].Messages[0].Input.ID != 5 {
						t.Fatal("missing transfer")
					}
					rows = s.Queue[0].Messages[0].Context
				}
				if len(rows) != 1 || rows[0].ID != 2 || rows[0].Role != "discussion" {
					t.Fatal("lost permitted discussion or retained revoked data", rows)
				}
				return nil
			}))
		})
	}
}

func TestUnconfirmedRunWarnsRemainingAuthors(t *testing.T) {
	for _, stage := range []string{"mixed", "revoked", "discussion", "unsent"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			routes := func(users string) {
				c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nmessage_batch_window: 3s\nfiles:", "[1,2]", users)
			}
			routes("[1,2]")
			question := "[USER=42]Bot[/USER] private"
			if stage == "discussion" {
				question = "private"
			}
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{
				groupPost(1, 2, "B", question), groupPost(2, 1, "A", "[USER=42]Bot[/USER] keep"),
			}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.Pending.Unsent = stage == "unsent"
				return nil
			}))
			routes("[1]")
			if stage == "revoked" {
				routes("[3]")
			}
			must(t, c.recover(ctx))
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if stage == "unsent" {
					if x.s.Cancel != nil || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.Author != 1 {
						t.Fatal("lost the unsent request")
					}
				} else if x.s.Cancel == nil || x.s.Pending != nil || len(x.s.Queue) != 0 {
					t.Fatal("uncertain request replayed")
				}
				return nil
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if sent != (stage == "mixed" || stage == "discussion") {
				t.Fatal("wrong notice eligibility")
			}
			if sent {
				msg := <-b.sent
				if msg.ReplyID != 0 || msg.Text != c.messages.Text("access_changed") {
					t.Fatal("unsafe or unclear notice", msg)
				}
			}
			if sent, err := c.dispatch(ctx); err != nil || sent {
				t.Fatal("duplicate notice", err)
			}
		})
	}
}

func TestMixedClarificationAfterRevocation(t *testing.T) {
	for _, tc := range []string{"delivered", "rejected", "unconfirmed", "unconfirmed-rejected", "revision", "unconfirmed-revision"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			c.Routes.ByID["support"].BatchWindow = 3 * time.Second
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{
				groupPost(2, 2, "B", "[USER=42]Bot[/USER] private"),
				groupPost(3, 1, "A", "[USER=42]Bot[/USER] keep"),
				groupPost(4, 2, "B", "[USER=42]Bot[/USER] private"),
			}}))
			must(t, c.step(ctx, first))
			var key string
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				key = p.Op.Key.String()
				p.Unsent = false
				if !strings.HasPrefix(tc, "unconfirmed") {
					x.s.accept(p, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
				}
				return nil
			}))
			c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]")
			if strings.HasSuffix(tc, "revision") {
				c.Routes.ByID["support"].Version = "updated"
			}
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Pending != nil || len(x.s.Follow) != 1 || x.s.Follow[0].Op.Key.String() != key ||
					x.s.Follow[0].Request.Messages[0].Input.ID != 3 || len(x.s.Follow[0].Request.Messages) != 1 {
					t.Fatal("lost the shared receipt or retained a revoked sender")
				}
				m := api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.User, ExternalKey: &key, DeliveryStatus: new(api.MessageDeliveryStatusDelivered)}
				if strings.HasSuffix(tc, "rejected") || strings.HasSuffix(tc, "revision") {
					m.DeliveryStatus = new(api.MessageDeliveryStatusRejected)
					m.Error = &api.Error{Code: "run_finished_before_delivery"}
				}
				if err := x.messageUpdate(m); err != nil {
					return err
				}
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted})
			}))
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				s := &x.s
				transfer := strings.HasSuffix(tc, "rejected")
				if len(s.Follow) != 0 || s.Pending != nil || (len(s.Queue) > 0) != transfer {
					t.Fatal("incorrect replay")
				}
				if transfer && (len(s.Queue) != 1 || !s.Queue[0].Transferred || s.Queue[0].Messages[0].Input.ID != 3) {
					t.Fatal("wrong transfer")
				}
				if (tc == "delivered" || tc == "unconfirmed") && (len(s.History) != 2 || s.History[1].ID != 3) {
					t.Fatal("wrong history")
				}
				return nil
			}))
		})
	}
}

func TestBatchClarificationSingleReceipt(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	runningTask(t, c, uuid.New(), uuid.New())
	c.Routes.ByID["support"].BatchWindow = 2 * time.Second
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{groupPost(2, 1, "A", "[USER=42]Bot[/USER] second"), groupPost(3, 2, "B", "[USER=42]Bot[/USER] third")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || p.Op.RunID != x.s.Run || len(x.s.Queue) != 0 {
			t.Fatal("not a single follow-up")
		}
		var input api.SendMessage
		must(t, json.Unmarshal(p.Op.Body, &input))
		if len(input.Messages) != 1 || strings.Count(input.Messages[0].Text, "role: request") != 2 || input.Messages[0].ExternalKey == nil {
			t.Fatal("expected a single receipt")
		}
		mid := uuid.New()
		x.s.accept(p, api.Accepted{SessionID: x.s.Session, RunID: x.s.Run, MessageID: mid})
		f := x.s.Follow[0]
		if f.MessageID != mid || f.Op.Key != p.Op.Key || len(f.Op.Body) != 0 || f.Version != p.Version {
			t.Fatal("wrong clarification receipt")
		}
		x.s.Follow[0].Delivery = api.MessageDeliveryStatusDelivered
		return x.complete(api.Run{ID: x.s.Run, SessionID: x.s.Session, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "answer"}})
	}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Follow) != 0 || len(x.s.History) != 3 || x.s.History[2].Name != "B" {
			t.Fatal(x.s.History)
		}
		return nil
	}))
}

func TestMentionClarificationAuthor(t *testing.T) {
	for _, tc := range []string{"delivered", "discussion", "rejected", "pending", "withdrawn", "other-run"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid, event(2, 1, "more"))
			must(t, c.step(ctx, first))
			const raw = "[USER=2]B[/USER], ready"
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if tc == "discussion" {
					p.Request.Messages[0].Context = []record{{Role: "discussion", ID: 3, Author: 2, Name: "B"}}
				} else {
					p.Request.Messages = append(p.Request.Messages, queuedMessage{Input: bitrix24.Input{ID: 3, Author: 2, Name: "B"}})
				}
				x.s.accept(p, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
				f := &x.s.Follow[0]
				f.Delivery = api.MessageDeliveryStatusDelivered
				switch tc {
				case "rejected":
					f.Delivery = api.MessageDeliveryStatusRejected
				case "pending":
					f.Delivery = ""
				case "withdrawn":
					f.Withdrawn = true
				case "other-run":
					f.Op.RunID = uuid.New()
				}
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: raw}})
			}))
			b.memberName = func(string, int64) string { return "B" }
			sent, err := c.dispatch(ctx)
			must(t, err)
			want := "B, ready"
			if tc == "delivered" || tc == "discussion" {
				want = raw
			}
			if !sent || (<-b.sent).Text != want {
				t.Fatal("wrong mention for clarification author")
			}
		})
	}
}

func TestPromotedMention(t *testing.T) {
	const raw = "[USER=1]Tester[/USER], ready"
	for _, tc := range []struct{ name, member, want string }{
		{"verified", "Tester", raw},
		{"left", "", "Tester, ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "working"}
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.History[0].Name = "Tester"
				if err := x.messageUpdate(m); err != nil {
					return err
				}
				m.ID, m.Text = uuid.New(), raw
				return x.messageUpdate(m)
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != "working" {
				t.Fatal("missing ordinary progress")
			}
			if sent, err := c.dispatch(ctx); err != nil || sent {
				t.Fatal("published the addressed reply as progress", err)
			}
			must(t, c.recover(ctx))
			m.Kind = new(api.Answer)
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
			}))
			b.memberName = func(string, int64) string { return tc.member }
			sent, err = c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing final answer")
			}
			if got := <-b.sent; got.Text != tc.want || got.ReplyID != 1 {
				t.Fatalf("unexpected final answer: %+v", got)
			}
			if sent, err := c.dispatch(ctx); err != nil || sent {
				t.Fatal("duplicate final answer", err)
			}
		})
	}
}

func TestPersonalMention(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	const raw = "[USER=1]Tester[/USER], ready"
	const plain = "Tester, ready"
	for _, tc := range []struct {
		label, text, member, want string
	}{
		{"verified", raw, "Tester", raw},
		{"left", raw, "", plain},
		{"renamed", raw, "Other", plain},
		{"shorter name", raw, "Test", plain},
		{"longer name", raw, "Tester, ready", plain},
		{"wrong label", "[USER=1]Other[/USER], ready", "Tester", "Other, ready"},
		{"unknown", "[USER=2]Tester[/USER], ready", "Tester", plain},
		{"revoked", "[USER=3]Tester[/USER], ready", "Tester", plain},
		{"mass", "[USER=all]All[/USER]", "Tester", "［USER=all]All［/USER]"},
		{"quoted", "> " + raw, "Tester", "> ［USER=1]Tester［/USER], ready"},
		{"inert", "［USER=1]Tester［/USER], ready", "Tester", "［USER=1]Tester［/USER], ready"},
		{"escaped", "\\" + raw, "Tester", "［USER=1]Tester［/USER], ready"},
		{"code", "`" + raw + "`", "Tester", "[code]［USER=1]Tester［/USER], ready[/code]"},
		{"second", raw + " [USER=1]Tester[/USER]", "Tester", raw + " ［USER=1]Tester［/USER]"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			b.memberName = func(dialog string, id int64) string {
				if dialog != "chat7" || id != 1 {
					t.Fatal("unapproved lookup", dialog, id)
				}
				return tc.member
			}
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.History = []record{{Author: 1, Name: "Tester", Role: "previous_request"}, {Author: 3, Name: "Tester", Role: "discussion"}}
				return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: tc.text}})
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing answer")
			}
			if got := (<-b.sent).Text; got != tc.want {
				t.Errorf("%q, want %q", got, tc.want)
			}
		})
	}
}

func TestMentionNamePreservesMarkdownPunctuation(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	const name = "Tester _Support_"
	const tag = "[USER=1]" + name + "[/USER]"
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{groupPost(1, 1, name, "[USER=42]Bot[/USER] question")}}))
	b.memberName = func(string, int64) string { return name }
	for _, suffix := range []string{", ", " ", "\n\n"} {
		must(t, c.update(ctx, first, func(x *change) error {
			x.s.History = []record{{Author: 1, Name: name, Role: "previous_request"}}
			return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: tag + suffix + "**ready**"}})
		}))
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || (<-b.sent).Text != tag+suffix+"[b]ready[/b]" {
			t.Errorf("lost recipient name or formatting after %q", suffix)
		}
	}
}

func TestMentionRechecksAccessOnRetry(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	const raw = "[USER=1]Tester[/USER], ready"
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.History = []record{{Author: 1, Name: "Tester", Role: "previous_request"}}
		return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: raw}})
	}))
	b.memberName = func(string, int64) string { return "Tester" }
	b.sendErr = &bitrix24.Error{Status: 429, Retry: time.Second}
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent {
		t.Fatal("no first attempt")
	}
	original := <-b.sent
	if original.Text != raw {
		t.Fatal(original.Text)
	}
	c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [2]")
	b.sendErr = nil
	b.memberName = func(string, int64) string { t.Fatal("looked up revoked user"); return "" }
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
	must(t, err)
	sent, err = c.dispatch(ctx)
	must(t, err)
	if !sent {
		t.Fatal("no retry")
	}
	if retry := <-b.sent; retry.Text != "Tester, ready" || retry.TemplateID != original.TemplateID {
		t.Fatal(retry)
	}
}

func TestMentionLookupBeforeReservation(t *testing.T) {
	for _, scenario := range []string{"reset", "cooldown", "send"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
			const text = "[USER=1]Tester[/USER], ready"
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.History = []record{{Author: 1, Name: "Tester", Role: "previous_request"}}
				return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: text}})
			}))
			checked := false
			b.memberName = func(dialog string, id int64) string {
				checked = true
				var valid bool
				must(t, c.DB.QueryRow(ctx, "SELECT requester=0 AND mention_user_id=1 AND attempts=0 AND status='queued' FROM b24_outbox").Scan(&valid))
				if !valid {
					t.Fatal("lookup after dispatch or wrong recipient")
				}
				if scenario == "reset" {
					short, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					must(t, c.ingest(short, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}}))
				}
				return "Tester"
			}
			b.reserve = func() time.Time {
				if !checked || scenario == "reset" {
					t.Fatal("wrong send reservation")
				}
				if scenario == "cooldown" {
					return time.Now().Add(time.Minute)
				}
				return time.Time{}
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !checked || sent != (scenario == "send") || !sent && len(b.sent) != 0 {
				t.Fatalf("checked=%v sent=%v", checked, sent)
			}
			if sent && (<-b.sent).Text != text {
				t.Fatal("missing mention")
			}
			if scenario == "cooldown" {
				var waiting bool
				must(t, c.DB.QueryRow(ctx, "SELECT attempts=0 AND status='queued' AND due>now() FROM b24_outbox").Scan(&waiting))
				if !waiting {
					t.Fatal("a delayed lookup consumed a delivery attempt")
				}
				expectSample(t, samples(t, c), "delivery_attempts_total", "0")
			}
		})
	}
}

func TestThrottledMemberLookupFallsBackAfterRestart(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.History = []record{{Author: 1, Name: "Tester", Role: "previous_request"}}
		return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "[USER=1]Tester[/USER], ready"}})
	}))
	// A 429 from Chat.User.list starts a global cooldown before reservation.
	b.memberName = func(string, int64) string {
		b.reserve = func() time.Time { return time.Now().Add(time.Minute) }
		return ""
	}
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("sent during cooldown", err)
	}
	var template string
	must(t, c.DB.QueryRow(ctx, "SELECT template_id::text FROM b24_outbox WHERE attempts=0 AND due>now()").Scan(&template))
	_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
	must(t, err)
	must(t, c.recover(ctx))
	b.reserve = nil
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent {
		t.Fatal("membership check repeatedly deferred the answer")
	}
	if got := <-b.sent; got.Text != "Tester, ready" || got.TemplateID != template {
		t.Fatal("unexpected fallback", got)
	}
}

func TestMentionOnlyOnFirstPart(t *testing.T) {
	c, b := fixture(t, nil)
	raw := "[USER=1]Tester[/USER], " + strings.Repeat("ё", 20000)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(1, "help"), event(2, 1, "question")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.History = []record{{Author: 1, Name: "Tester", Role: "previous_request"}}
		return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: raw}})
	}))
	var rows string
	must(t, c.DB.QueryRow(ctx, `SELECT string_agg(kind||'/'||requester||'/'||coalesce(mention_user_id,0), ',' ORDER BY seq) FROM b24_outbox`).Scan(&rows))
	if rows != "command/1/0,answer/0/1,answer/0/0" {
		t.Fatal(rows)
	}
	b.memberName = func(string, int64) string { return "Tester" }
	var parts []string
	for range 3 {
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent {
			t.Fatal("missing message")
		}
		if m := <-b.sent; m.CommandID == 0 {
			parts = append(parts, m.Text)
		}
	}
	if len(parts) != 2 || len([]rune(parts[0])) != 20000 || strings.Join(parts, "") != raw {
		t.Fatal("mention or body lost during splitting")
	}
}

func TestCleanupDuringProgressRecovery(t *testing.T) {
	for _, status := range []string{"sent", "discarded"} {
		t.Run(status, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			sid, rid := uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "ready"}
			must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
			if status == "discarded" {
				b.sendErr = bitrix24.ErrUnconfirmed
			}
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing progress attempt")
			}
			original := <-b.sent
			b.sendErr = nil
			_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET created_at=now()-interval '45 days', due=now()")
			must(t, err)
			c.Routes.ByID["support"].Commentary = false
			must(t, c.recover(ctx))
			must(t, c.prune(ctx))
			m.Kind = new(api.Answer)
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m})
			}))
			sent, err = c.dispatch(ctx)
			must(t, err)
			if sent != (status == "discarded") || sent && (<-b.sent).TemplateID != original.TemplateID {
				t.Fatal("cleanup caused a duplicate or lost the retry identity")
			}
			must(t, c.prune(ctx))
			var body string
			must(t, c.DB.QueryRow(ctx, "SELECT body FROM b24_outbox WHERE template_id=$1", original.TemplateID).Scan(&body))
			if body != "" {
				t.Fatal("completed run kept expired text")
			}
		})
	}
}

func TestCombinedAnswerFormattingAfterProgress(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	c.Routes.ByID["support"].Commentary = true
	sid, rid := uuid.New(), uuid.New()
	runningTask(t, c, sid, rid)
	m := api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "already sent"}
	must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) }))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).Text != m.Text {
		t.Fatal("missing progress")
	}
	prefix := strings.Repeat("ё", 19997)
	const suffix = "**bold**"
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.addAnswer(m)
		x.s.addAnswer(api.Message{ID: uuid.New(), Text: prefix})
		return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{ID: uuid.New(), Text: suffix}})
	}))
	var parts []string
	for range 3 {
		sent, err = c.dispatch(ctx)
		must(t, err)
		if !sent {
			break
		}
		parts = append(parts, (<-b.sent).Text)
	}
	if len(parts) != 2 || strings.Join(parts, "") != prefix+"\n\n"+suffix {
		t.Fatal("long combined answer must keep the original Markdown")
	}
}
