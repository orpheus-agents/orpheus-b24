package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	api "github.com/orpheus-agents/orpheus/client"
)

func TestStopReconcilesTerminalRun(t *testing.T) {
	for _, tc := range []string{"cancelling", "completed", "finalizing", "cancelled"} {
		t.Run(tc, func(t *testing.T) {
			sid, rid := uuid.New(), uuid.New()
			run := api.Run{SessionID: sid, ID: rid, Status: api.RunStatusCompleted, Usage: api.Usage{TotalTokens: 852}}
			if tc == "cancelled" || tc == "cancelling" {
				run.Status = api.RunStatusCancelled
			}
			if tc != "cancelling" {
				run.FinalMessage = &api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Answer), Text: "last"}
			}
			var posts, gets atomic.Int32
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/cancel"):
					n := posts.Add(1)
					if tc == "finalizing" {
						w.WriteHeader(409)
						_, _ = fmt.Fprint(w, "{\"error\":{\"code\":\"run_not_cancellable\"}}")
						return
					}
					status := tc
					if n > 1 {
						status = "cancelled"
					}
					_, _ = fmt.Fprintf(w, "{\"run_id\":%q,\"status\":%q}", rid.String(), status)
				case r.Method == "GET" && strings.HasSuffix(r.URL.Path, rid.String()):
					gets.Add(1)
					_ = json.NewEncoder(w).Encode(run)
				case strings.HasSuffix(r.URL.Path, "/events/stream"):
					w.Header().Set("Content-Type", "text/event-stream")
					part := *run.FinalMessage
					part.ID, part.Text = uuid.New(), "first"
					for i, m := range []api.Message{part, *run.FinalMessage} {
						raw, _ := json.Marshal(api.MessageEvent{ID: fmt.Sprint(i + 1), Type: "message.updated", SessionID: sid, Data: m})
						_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", i+1, raw)
					}
					raw, _ := json.Marshal(api.RunEvent{ID: "3", Type: "run.updated", SessionID: sid, Data: run})
					_, _ = fmt.Fprintf(w, "id: 3\ndata: %s\n\n: keep-alive\n\n", raw)
				default:
					t.Error("wrong route")
				}
			})
			ctx := t.Context()
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
				x.s.Status = api.RunStatusRunning
				x.s.Tokens = 111
				x.s.RunTokens = 111
				return nil
			}))
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}}))
			for range 3 {
				must(t, c.step(ctx, first))
			}
			if run.FinalMessage != nil {
				must(t, c.recover(ctx))
				must(t, c.update(ctx, first, func(x *change) error {
					if err := x.runUpdate(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusRunning}); err != nil {
						return err
					}
					if x.s.Status != api.RunStatusFinalizing || x.s.Cancel != nil || x.s.Tokens != 852 {
						t.Error("replay reopened a finished run")
					}
					return nil
				}))
				readRun(t, c)
			}
			must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "status")}}))
			const wantAnswer = "first\n\nlast"
			answerCount := 0
			for range 4 {
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent {
					break
				}
				m := <-b.sent
				if m.CommandID == 0 {
					if m.Text != wantAnswer {
						t.Errorf("incomplete answer %q", m.Text)
					}
					answerCount++
				}
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if gets.Load() != 1 || x.s.Cancel != nil || x.s.active() {
					t.Fatalf("incomplete cancellation, GETs=%d", gets.Load())
				}
				wantCount := 1
				if tc == "cancelling" {
					wantCount = 0
				} else if len(x.s.History) != 2 || x.s.History[1].Text != wantAnswer {
					t.Error("incomplete answer in history")
				}
				if answerCount != wantCount || x.s.Status != run.Status {
					t.Errorf("finished answer count=%d, stored status=%s", answerCount, x.s.Status)
				}
				if posts.Load() != 1 {
					t.Errorf("cancel repeated %d times", posts.Load())
				}
				if x.s.Tokens != 852 {
					t.Errorf("final usage not retained")
				}
				return nil
			}))
		})
	}
}

func TestStopRetainsResultWhenSessionBecomesInaccessible(t *testing.T) {
	for _, tc := range []string{"denied", "missing", "new"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid := uuid.New(), uuid.New()
			var reads atomic.Int32
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/cancel"):
					_ = json.NewEncoder(w).Encode(api.Cancelled{RunID: rid, Status: api.RunStatusCompleted})
				case strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()) && reads.Add(1) == 1:
					_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted,
						FinalMessage: &api.Message{ID: uuid.New(), Text: "last"}})
				case tc == "missing":
					w.WriteHeader(404)
					_, _ = fmt.Fprint(w, `{"error":{"code":"session_not_found"}}`)
				default:
					w.WriteHeader(403)
				}
			})
			sub := runningTask(t, c, sid, rid)
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.addAnswer(api.Message{ID: uuid.New(), Text: "first"})
				return nil
			}))
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}}))
			for range 2 {
				must(t, c.step(ctx, first))
			}
			if tc == "new" {
				must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "new")}}))
			}
			must(t, c.recover(ctx))
			must(t, c.observe(ctx, sub))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).CommandID == 0 {
				t.Fatal("missing command receipt")
			}
			if tc != "new" {
				sent, err = c.dispatch(ctx)
				must(t, err)
				if !sent || (<-b.sent).Text != "first\n\nlast" {
					t.Fatal("lost confirmed result")
				}
			}
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("unexpected reply", err)
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Completion != nil || x.s.hasWork() || x.s.Session != uuid.Nil || (len(x.s.History) == 0) != (tc == "new") {
					t.Fatal("stale completion or history")
				}
				return nil
			}))
		})
	}
}

type delayedBot struct {
	*fakeBot
	next time.Time
}

func (b *delayedBot) ReserveSend(bitrix24.Outgoing) time.Time { return b.next }

func TestResetDiscardsThrottledReply(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	bot := &delayedBot{b, time.Now().Add(time.Hour)}
	c.Bot = bot
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "stale", 1) }))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if sent || len(b.sent) != 0 {
		t.Fatal("sent despite backoff")
	}
	var waiting bool
	must(t, c.DB.QueryRow(ctx, "SELECT status='queued' AND attempts=0 AND due>now() FROM b24_outbox").Scan(&waiting))
	if !waiting {
		t.Fatal("reserved before allowed")
	}
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}}))
	expectSample(t, samples(t, c), "delivery_discarded_total", "1")
	bot.next = time.Time{}
	must(t, c.recover(ctx))
	sent, err = c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).ReplyID != 2 {
		t.Fatal("wrong reset response")
	}
	var n int
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE body='stale'").Scan(&n))
	if n != 0 {
		t.Fatal("retained old reply")
	}
}

func TestReloadRevisionBeforeAndAfterDispatch(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(fmt.Sprint(started), func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "first"), event(2, 1, "second")}}))
			must(t, c.step(ctx, first))
			if started {
				must(t, c.step(ctx, first))
			}
			c.Routes = loadRoutes(t, `revision: "1"`, `revision: "2"`)
			w := c.Routes.ByID["support"]
			must(t, c.recover(ctx))
			must(t, c.recover(ctx))
			if !started {
				must(t, c.step(ctx, first))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				s := x.s
				if len(s.Queue) != 1 || s.Queue[0].Messages[0].Input.ID != 2 {
					t.Fatal("lost order")
				}
				if started {
					if s.Cancel == nil || s.Pending != nil {
						t.Fatal("unknown acceptance replayed")
					}
				} else if s.Pending == nil || !s.Pending.Unsent || s.Pending.Request.Messages[0].Input.ID != 1 || s.Pending.Version != w.Version || s.Cancel != nil {
					t.Fatal("unsent request not replanned")
				}
				return nil
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if sent != started || sent && !strings.Contains((<-b.sent).Text, "Настройки") {
				t.Fatal("missing or duplicate notice")
			}
		})
	}
}

func TestCancellationRetryAfterRestart(t *testing.T) {
	ctx := t.Context()
	sid, rid := uuid.New(), uuid.New()
	var posts, gets atomic.Int32
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			posts.Add(1)
			_ = json.NewEncoder(w).Encode(api.Cancelled{RunID: rid, Status: api.RunStatusCancelling})
			return
		}
		if gets.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCancelled, Usage: api.Usage{TotalTokens: 42}})
	})
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		x.s.stop(false)
		return nil
	}))
	must(t, c.step(ctx, first))
	if err := c.step(ctx, first); err == nil {
		t.Fatal("expected transient GET failure")
	}
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.active() || x.s.Cancel != nil || x.s.Tokens != 42 || posts.Load() != 1 || gets.Load() != 2 {
			t.Fatal("cancellation was lost or repeated")
		}
		return nil
	}))
}

func TestStopBeforeAcceptance(t *testing.T) {
	ctx := t.Context()
	sid, rid := uuid.New(), uuid.New()
	started, release := make(chan struct{}), make(chan struct{})
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/sessions":
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(202)
			_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			_ = json.NewEncoder(w).Encode(api.Cancelled{RunID: rid, Status: api.RunStatusCompleted})
		case strings.HasSuffix(r.URL.Path, "/events/stream"), strings.HasSuffix(r.URL.Path, "/events"):
			w.WriteHeader(http.StatusForbidden)
		case r.Method == "GET":
			_ = json.NewEncoder(w).Encode(api.Run{SessionID: sid, ID: rid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "ready"}, Usage: api.Usage{TotalTokens: 10}})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	})
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.step(ctx, first))
	done := make(chan error, 1)
	go func() { done <- c.step(ctx, first) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("request did not start")
	}
	err := c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}})
	close(release)
	must(t, err)
	must(t, <-done)
	for range 2 {
		must(t, c.step(ctx, first))
	}
	readRun(t, c)
	for range 2 {
		ok, err := c.dispatch(ctx)
		must(t, err)
		if !ok {
			t.Fatal("missing publication")
		}
	}
	if (<-b.sent).CommandID == 0 || (<-b.sent).Text != "ready" {
		t.Fatal("lost early completion")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Session != sid || x.s.hasWork() || x.s.Tokens != 10 {
			t.Fatal("lost completion")
		}
		return nil
	}))
}

func TestStopWithdrawsPendingClarificationAfterCompletion(t *testing.T) {
	for _, code := range []int{http.StatusAccepted, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			started, release := make(chan struct{}), make(chan struct{})
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/messages"):
					close(started)
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
					w.WriteHeader(code)
					if code == http.StatusAccepted {
						_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
					}
				case strings.HasSuffix(r.URL.Path, "/history"):
					_, _ = fmt.Fprint(w, `{"items":[],"next_cursor":null}`)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
				}
			})
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "question"), event(2, 1, "withdrawn")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
				x.s.Status = api.RunStatusRunning
				return nil
			}))
			must(t, c.step(ctx, first))
			done := make(chan error, 1)
			go func() { done <- c.step(ctx, first) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatal("missing clarification")
			}
			// The stream and /stop beat the response to the clarification POST.
			err := c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "ready"}})
			})
			if err == nil {
				err = c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "stop")}})
			}
			close(release)
			must(t, err)
			must(t, <-done)
			must(t, c.recover(ctx))
			for range 2 {
				must(t, c.step(ctx, first))
			}
			must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{event(4, 1, "next")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || p.Request.Messages[0].Input.ID != 4 || len(p.Op.Body) == 0 || len(x.s.Follow) != 0 || len(x.s.Queue) != 0 || x.s.Cancel != nil || x.s.Session != sid {
					if p != nil {
						t.Logf("next pending ID %d, body size %d", p.Request.Messages[0].Input.ID, len(p.Op.Body))
					}
					t.Fatal("withdrawn clarification blocked or reentered the queue")
				}
				return nil
			}))
		})
	}
}

func TestCancellationReasonWithPartialOutput(t *testing.T) {
	for reason, want := range map[api.RunStopReason]string{api.TokenLimit: "лимит токенов", api.RunTimeout: "время"} {
		for _, source := range []string{"final", "stream", "none"} {
			t.Run(string(reason)+"/"+source, func(t *testing.T) {
				s := state{Session: uuid.New(), Run: uuid.New()}
				r := api.Run{ID: s.Run, SessionID: s.Session, Status: api.RunStatusCancelled, StopReason: &reason}
				switch source {
				case "final":
					r.FinalMessage = &api.Message{Text: "partial"}
				case "stream":
					s.addAnswer(api.Message{ID: uuid.New(), Text: "partial"})
				}
				got := s.finish(r, testMessages(t))
				if !strings.Contains(strings.ToLower(got), want) || (source != "none") != strings.Contains(got, "partial") || (source != "none") != strings.Contains(got, "Частичный результат") {
					t.Fatalf("missing reason or output: %q", got)
				}
			})
		}
	}
}

type retryingBot struct {
	*fakeBot
	failures []error
}

func (b *retryingBot) Validate(context.Context) error {
	if len(b.failures) == 0 {
		return nil
	}
	err := b.failures[0]
	b.failures = b.failures[1:]
	return err
}

func TestWaitForBot(t *testing.T) {
	denied := &bitrix24.Error{Status: 403, Code: "BOT_OWNERSHIP_ERROR"}
	transient := &bitrix24.Error{Status: 503}
	b := &retryingBot{failures: []error{transient, bitrix24.ErrUnconfirmed, transient, transient}}
	c := &Connector{Bot: b}
	must(t, c.waitForBot(t.Context(), time.Millisecond))
	if len(b.failures) != 0 {
		t.Fatal("started before bot was reachable")
	}
	b.failures = []error{denied}
	if err := c.waitForBot(t.Context(), time.Millisecond); !errors.Is(err, denied) {
		t.Fatal("retried a configuration failure", err)
	}
	b.failures = []error{&bitrix24.Error{Status: 429, Retry: time.Hour}}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := c.waitForBot(ctx, time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("ignored retry delay or shutdown", err)
	}
}

type throttledBot struct {
	*fakeBot
	advance func() error
}

func (b *throttledBot) SendReserved(_ context.Context, _ bitrix24.Outgoing) (int64, error) {
	if err := b.advance(); err != nil {
		return 0, err
	}
	return 0, &bitrix24.Error{Status: 429, Retry: time.Minute}
}

func TestStopDropsProgressRetryWhileCollectingAnswer(t *testing.T) {
	ctx := t.Context()
	sid, rid := uuid.New(), uuid.New()
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			_ = json.NewEncoder(w).Encode(api.Cancelled{RunID: rid, Status: api.RunStatusCompleted})
		case strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()):
			_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "done"}})
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	})
	c.Routes.ByID["support"].Commentary = true
	sub := runningTask(t, c, sid, rid)
	must(t, c.update(ctx, first, func(x *change) error {
		return x.messageUpdate(api.Message{ID: uuid.New(), RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "working"})
	}))
	c.Bot = &throttledBot{b, func() error {
		must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}}))
		for range 2 {
			must(t, c.step(ctx, first))
		}
		return nil
	}}
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent {
		t.Fatal("expected a throttled progress attempt")
	}
	c.Bot = b
	sent, err = c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).ReplyID != 2 {
		t.Fatal("stale progress blocked the stop receipt")
	}
	must(t, c.observe(ctx, sub))
	sent, err = c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).Text != "done" {
		t.Fatal("lost the completed answer")
	}
}

func TestStaleProgressCannotBlockNextRun(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	c.Routes.ByID["support"].Commentary = true
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "first"), event(2, 2, "second")}}))
	sid, rid := uuid.New(), uuid.New()
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		kind := api.Progress
		return x.messageUpdate(api.Message{ID: uuid.New(), Role: api.Assistant, RunID: rid, Kind: &kind, Text: "running first"})
	}))
	// The next run starts while the first progress request is in flight.
	c.Bot = &throttledBot{b, func() error {
		must(t, c.update(ctx, first, func(x *change) error {
			return x.complete(api.Run{SessionID: sid, ID: rid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "answer first"}})
		}))
		must(t, c.step(ctx, first))
		return c.update(ctx, first, func(x *change) error {
			x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: uuid.New(), MessageID: uuid.New()})
			return nil
		})
	}}
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok {
		t.Fatal("progress was not dispatched")
	}
	c.Bot = b
	must(t, c.recover(ctx))
	ok, err = c.dispatch(ctx)
	must(t, err)
	if !ok || (<-b.sent).Text != "answer first" {
		t.Fatal("stale progress blocked final answer")
	}
	expectSample(t, samples(t, c), "delivery_discarded_total", "1")
	expectSample(t, samples(t, c), "delivery_retries_total", "0")
}

func TestReloadSmallerContextBudget(t *testing.T) {
	for _, sent := range []bool{false, true} {
		t.Run(fmt.Sprint(sent), func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:")
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{
				groupPost(1, 2, "B", strings.Repeat("x", 160)), event(2, 1, "keep"),
			}}))
			must(t, c.step(ctx, first))
			var original submission
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || !strings.Contains(string(p.Op.Body), "role: discussion") {
					t.Fatal("expected discussion in original request")
				}
				p.Unsent = !sent
				original = *p
				return nil
			}))
			c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\ninitial_context_token_budget: 64\nfiles:")
			must(t, c.recover(ctx))
			if !sent {
				must(t, c.step(ctx, first))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || x.s.Cancel != nil || len(x.s.Queue) != 0 || !strings.Contains(string(p.Op.Body), "keep") {
					t.Fatal("lost the original request")
				}
				if sent {
					if p.Op.Key != original.Op.Key || string(p.Op.Body) != string(original.Op.Body) {
						t.Fatal("changed an in-flight request")
					}
				} else if !p.Unsent || strings.Contains(string(p.Op.Body), "role: discussion") || len(p.ContextAuthors) != 0 {
					t.Fatal("kept the old budget or contributor")
				}
				return nil
			}))
		})
	}
}
