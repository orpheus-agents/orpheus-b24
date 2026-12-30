package connector

import (
	"fmt"
	"strings"
	"sync"
	"testing"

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
	must(t, c.update(ctx, first, func(x *change) error { x.s.Queue[0].Received -= 5000; return nil }))
	must(t, c.sampleQueue(ctx))
	if !strings.Contains(samples(t, c), "\norpheus_b24_oldest_input_age_seconds 5") {
		t.Fatal("missing queue age")
	}
	must(t, c.step(ctx, first))
	must(t, c.sampleQueue(ctx))
	expectSample(t, samples(t, c), "oldest_input_age_seconds", "0")
}

func TestReceiptRetryDoesNotResend(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "id")}}))
	// Fail only the receipt commit, after the portal accepted the message.
	_, err := c.DB.Exec(ctx, `CREATE SEQUENCE receipt_attempt;
 CREATE FUNCTION retry_once() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.status='sent' AND nextval('receipt_attempt')=1 THEN RAISE EXCEPTION 'retry'; END IF;
 RETURN NEW;
 END; $$;
 CREATE TRIGGER reject_once BEFORE UPDATE ON b24_outbox FOR EACH ROW EXECUTE FUNCTION retry_once();`)
	must(t, err)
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
