package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	"github.com/orpheus-agents/orpheus-b24/migrations"
	api "github.com/orpheus-agents/orpheus/client"
)

type fakeBot struct {
	reserve    func() time.Time
	memberName func(string, int64) string
	sent       chan bitrix24.Outgoing
	page       bitrix24.Page
	sendErr    error
}

func runSingle(ctx context.Context, c *Connector) error {
	locks := Ownership{}
	defer locks.Close()
	if err := locks.Reserve(ctx, []*Connector{c}); err != nil {
		return err
	}
	return c.Run(ctx)
}

func (c *Connector) ingest(ctx context.Context, offset int64, p bitrix24.Page) error {
	return c.savePage(ctx, offset, p, time.Now())
}

func (b *fakeBot) MemberName(_ context.Context, dialog string, id int64) string {
	if b.memberName == nil {
		return ""
	}
	return b.memberName(dialog, id)
}

func (b *fakeBot) Validate(context.Context) error { return nil }
func (b *fakeBot) Fetch(_ context.Context, offset int64, _ int) (bitrix24.Page, error) {
	if offset == 0 {
		return b.page, nil
	}
	return bitrix24.Page{NextOffset: offset, Events: []bitrix24.Event{}}, nil
}

func (b *fakeBot) ReserveSend(bitrix24.Outgoing) time.Time {
	if b.reserve != nil {
		return b.reserve()
	}
	return time.Time{}
}

func (b *fakeBot) SendReserved(_ context.Context, m bitrix24.Outgoing) (int64, error) {
	b.sent <- m
	if b.sendErr != nil {
		return 0, b.sendErr
	}
	return 123, nil
}

const testWorkflow = `---
id: support
revision: "1"
profile: default
sandbox_template: codex
bitrix24:
  bot_id: 42
  webhook_env: B24_WEBHOOK_URL
  token_env: B24_BOT_TOKEN
allowed_chat_ids: [7]
allowed_user_ids: [1,2]
direct_messages: true
send_commentary_messages: false
files:
  service: bitrix24
---
Answer in Russian.`

func loadRoutes(t *testing.T, replacements ...string) *config.Routes {
	t.Helper()
	dir := t.TempDir()
	wf := strings.NewReplacer(replacements...).Replace(testWorkflow)
	must(t, os.WriteFile(filepath.Join(dir, "w.md"), []byte(wf), 0600))
	routes, err := config.Load(dir)
	must(t, err)
	return routes
}

func testMessages(t *testing.T) *localize.Catalog {
	t.Helper()
	t.Setenv("B24_LANGUAGE", "ru")
	messages, err := localize.Load()
	must(t, err)
	return messages
}

func TestTextOnlyWorkflow(t *testing.T) {
	const portal = "test.invalid"
	w := loadRoutes(t, "files:\n  service: bitrix24\n", "").Chat("chat7")
	s := state{Dialog: "chat7", Workflow: w.ID, Queue: []request{single(queuedMessage{Input: bitrix24.Input{ID: 1, Author: 1, Text: "hello"}})}}
	for _, step := range []string{"session", "run"} {
		p, notice, _ := s.prepare(w, portal, testMessages(t), false)
		if notice != "" || p == nil {
			t.Fatalf("%s: text rejected: %s", step, notice)
		}
		for _, field := range []string{`"hooks"`, `"env"`, `"services"`, "file_manifest", "B24_INPUT_MANIFEST"} {
			if strings.Contains(string(p.Op.Body), field) {
				t.Fatalf("%s: unexpected %s in text-only input", step, field)
			}
		}
		if (step == "run") != (p.Op.SessionID != uuid.Nil) {
			t.Fatalf("wrong operation for %s", step)
		}
		s.Session, s.Version = uuid.New(), p.Version
	}
	s.Queue[0].Messages[0].Input.Files = []int64{123}
	if p, notice, _ := s.prepare(w, portal, testMessages(t), false); p != nil || !strings.Contains(notice, "Вложения отключены") {
		t.Fatal("disabled attachment service accepted a file")
	}
}

func fixture(t *testing.T, handler http.HandlerFunc) (*Connector, *fakeBot) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to use a disposable PostgreSQL instance")
	}
	ctx := t.Context()
	admin, e := pgxpool.New(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, e = admin.Exec(ctx, "CREATE SCHEMA "+schema); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		defer admin.Close()
		if _, e := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	cfg, _ := pgxpool.ParseConfig(url)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, e := pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(db.Close)
	must(t, migrations.Run(ctx, db, "up"))
	routes := loadRoutes(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/profiles":
			_, _ = io.WriteString(w, `{"items":[{"name":"default","active":true,"account_active":true,"harness":"codex"}],"next_cursor":null,"prev_cursor":null}`)
		case "/api/v1/templates":
			_, _ = io.WriteString(w, `{"items":[{"name":"codex","active":true,"harnesses":["codex"]}],"next_cursor":null,"prev_cursor":null}`)
		default:
			if handler == nil {
				t.Error("unexpected Orpheus request")
				w.WriteHeader(500)
				return
			}
			handler(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	core, e := orpheus.New(srv.URL, "test")
	if e != nil {
		t.Fatal(e)
	}
	bot := &fakeBot{sent: make(chan bitrix24.Outgoing, 16)}
	c := New(db, core, &bitrix24.Client{ID: 42, Portal: "test.invalid"}, routes, testMessages(t))
	c.Bot = bot
	if err := c.recover(ctx); err != nil {
		t.Fatal(err)
	}
	return c, bot
}

func event(seq, author int64, text string) bitrix24.Event {
	data := fmt.Sprintf(`{"bot":{"id":42},"chat":{"id":7,"dialogId":"chat7","type":"chat"},"user":{"id":%d},"message":{"chatId":7,"authorId":%d,"id":%d,"text":"[USER=42]Bot[/USER] %s","params":[]}}`, author, author, seq, text)
	return bitrix24.Event{EventID: seq, Type: bitrix24.Add, Data: json.RawMessage(data)}
}

func command(seq int64, name string) bitrix24.Event {
	return fromUser(seq, 1, name)
}
func fromUser(seq, author int64, name string) bitrix24.Event {
	e := event(seq, author, "/"+name)
	e.Type = bitrix24.Command
	e.Data = json.RawMessage(strings.Replace(string(e.Data), "{", `{"command":{"id":33,"command":"/`+name+`"},`, 1))
	return e
}

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

const first = "support/chat7"

func TestStoredQueueAcrossRestart(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	// The v0.2.0 queue holds one input per entry.
	const dialog = `{"Workflow":"support","Dialog":"chat7","Queue":[
		{"Input":{"Dialog":"chat7","ID":1,"Author":1,"Text":"one"},"Transferred":true},
		{"Input":{"Dialog":"chat7","ID":2,"Author":2,"Text":"two"},"Transferred":false}
	]}`
	_, err := c.DB.Exec(ctx, "INSERT INTO b24_dialogs (source, id, state) VALUES ($1, $2, $3)", c.source, first, dialog)
	must(t, err)
	must(t, c.recover(ctx))
	must(t, c.update(ctx, first, func(x *change) error {
		q := x.s.Queue
		if len(q) != 2 || !q[0].Transferred || q[0].Messages[0].Input.Text != "one" || q[1].Messages[0].Input.Text != "two" {
			t.Fatal("lost queued input on upgrade")
		}
		q[0].Messages = append(q[0].Messages, q[1].Messages...)
		x.s.Queue = q[:1]
		return nil
	}))
	must(t, c.recover(ctx))
	must(t, c.sampleQueue(ctx))
	expectSample(t, samples(t, c), "pending_inputs", "2")
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || !p.Request.Transferred || len(p.Request.Messages) != 2 ||
			p.Request.Messages[0].Input.ID != 1 || p.Request.Messages[1].Input.ID != 2 || len(x.s.Queue) != 0 {
			t.Fatal("lost or split the transferred batch")
		}
		return nil
	}))
}

func TestRestartAndDelivery(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	var count atomic.Int32
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test" {
			t.Error("wrong token")
		}
		switch {
		case r.URL.Path == "/api/v1/sessions":
			count.Add(1)
			raw, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(raw), "hello") || strings.Contains(string(raw), "hidden") || r.Header.Get("Idempotency-Key") == "" {
				t.Error(string(raw))
			}
			w.WriteHeader(202)
			_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()):
			_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, Usage: api.Usage{TotalTokens: 11472}})
		case strings.HasSuffix(r.URL.Path, "/events"):
			w.WriteHeader(http.StatusForbidden)
		case strings.HasSuffix(r.URL.Path, "/events/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "id: 1\ndata: "+`{"id":"1","session_id":"%[1]s","type":"run.updated","data":{"id":"%[2]s","session_id":"%[1]s","status":"completed","usage":{"total_tokens":111},"final_message":{"id":"%[3]s","text":"B24_OK"}}}`+"\n\n", sid, rid, mid)
		default:
			t.Errorf("unexpected %s", r.URL.Path)
		}
	})
	ctx := t.Context()
	page := bitrix24.Page{Events: []bitrix24.Event{event(1, 1, "hello"), event(1, 1, "hello"), event(2, 7, "hidden")}, NextOffset: 3}
	must(t, c.ingest(ctx, 0, page))
	must(t, c.ingest(ctx, 0, page))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	restarted := New(c.DB, c.Core, &bitrix24.Client{ID: 42, Portal: "test.invalid"}, c.Routes, c.messages)
	restarted.Bot = b
	must(t, restarted.recover(ctx))
	readRun(t, restarted)
	must(t, restarted.update(ctx, first, func(x *change) error {
		if x.s.Tokens != 11472 {
			t.Fatalf("final usage lost: %d", x.s.Tokens)
		}
		return nil
	}))
	sent, err := restarted.dispatch(ctx)
	must(t, err)
	if !sent || count.Load() != 1 {
		t.Fatal("missing reply or duplicate run")
	}
	if m := <-b.sent; m.DialogID != "chat7" || m.ReplyID != 1 || m.Text != "B24_OK" {
		t.Fatal(m)
	}
	must(t, restarted.recover(ctx))
	sent, err = restarted.dispatch(ctx)
	must(t, err)
	if sent {
		t.Fatal("published twice")
	}
	var n int
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_dialogs").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}

func TestRecoverInterruptedAnswer(t *testing.T) {
	for _, stage := range []string{"before-request", "after-acceptance", "lost-response"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
			must(t, c.update(ctx, first, func(x *change) error {
				return x.emit("answer", strings.Repeat("x", 20000)+"tail", 1)
			}))
			var id string
			must(t, c.DB.QueryRow(ctx, "SELECT template_id::text FROM b24_outbox WHERE previous_seq IS NULL").Scan(&id))
			parsed, err := uuid.Parse(id)
			if err != nil || parsed.Version() != 4 || parsed.String() != id {
				t.Fatal("expected a stored lowercase UUIDv4", id)
			}
			if stage == "before-request" {
				_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending',attempts=1 WHERE previous_seq IS NULL")
				must(t, err)
			} else {
				b.sendErr = bitrix24.ErrUnconfirmed
				ok, err := c.dispatch(ctx)
				must(t, err)
				if !ok || (<-b.sent).TemplateID != id {
					t.Fatal("wrong templateId on first send")
				}
				b.sendErr = nil
				if stage == "after-acceptance" {
					// The process exited before saving the outcome of the HTTP call.
					_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending' WHERE previous_seq IS NULL")
					must(t, err)
				}
			}
			must(t, c.recover(ctx))
			_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
			must(t, err)
			for i, text := range []string{strings.Repeat("x", 20000), "tail"} {
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent {
					t.Fatal("missing part", i)
				}
				m := <-b.sent
				if m.Text != text || m.TemplateID == "" || (m.TemplateID == id) != (i == 0) {
					t.Fatal("lost message or out-of-order continuation after restart")
				}
			}
			must(t, c.recover(ctx))
			if sent, err := c.dispatch(ctx); err != nil || sent {
				t.Fatal("replayed a confirmed answer", err)
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if len(x.s.History) != 2 || x.s.History[0].ID != 123 || x.s.History[1].Text != "tail" {
					t.Fatal("lost the original receipt or recorded duplicate history")
				}
				return nil
			}))
		})
	}
}

func TestInterruptedGroupCommandChecksAccessAndGeneration(t *testing.T) {
	for _, change := range []string{"replay", "revoked", "reset"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "help")}}))
			var id string
			must(t, c.DB.QueryRow(ctx, "UPDATE b24_outbox SET status='sending',attempts=1 RETURNING template_id::text").Scan(&id))
			switch change {
			case "revoked":
				c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [2]")
			case "reset":
				must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}}))
			}
			must(t, c.recover(ctx))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if change == "replay" {
				if !sent || (<-b.sent).TemplateID != id {
					t.Fatal("missing group command retry")
				}
			} else if sent || len(b.sent) != 0 {
				t.Fatal("sent a stale or unauthorized command reply")
			}
		})
	}
}

func TestServiceUnavailableDelivery(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "hello", 1) }))
	b.sendErr = &bitrix24.Error{Status: http.StatusServiceUnavailable, Retry: 10 * time.Second}
	var id string
	must(t, c.DB.QueryRow(ctx, "SELECT template_id::text FROM b24_outbox").Scan(&id))
	for attempt := 1; attempt <= maxSendAttempts; attempt++ {
		start := time.Now()
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || (<-b.sent).TemplateID != id {
			t.Fatal("lost the original delivery ID")
		}
		var status string
		var due time.Time
		must(t, c.DB.QueryRow(ctx, "SELECT status,due FROM b24_outbox").Scan(&status, &due))
		if attempt == maxSendAttempts {
			if status != "unknown" {
				t.Fatal("expected an unconfirmed outcome", status)
			}
			break
		}
		if status != "queued" || due.Before(start.Add(10*time.Second)) {
			t.Fatal("ignored Retry-After", status, due.Sub(start))
		}
		must(t, c.recover(ctx))
		if sent, err := c.dispatch(ctx); err != nil || sent {
			t.Fatal("retried early after restart", err)
		}
		_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
		must(t, err)
	}
}

func TestInterruptedPrivateCommand(t *testing.T) {
	for _, sendErr := range []error{bitrix24.ErrUnconfirmed, &bitrix24.Error{Status: http.StatusServiceUnavailable, Retry: 10 * time.Second}} {
		t.Run(sendErr.Error(), func(t *testing.T) {
			testInterruptedPrivateCommand(t, sendErr)
		})
	}
}

func testInterruptedPrivateCommand(t *testing.T, sendErr error) {
	t.Helper()
	c, b := fixture(t, nil)
	ctx := t.Context()
	m := direct(1, 1)
	m.Type = bitrix24.Command
	m.Data = json.RawMessage(strings.Replace(string(m.Data), "{", `{"command":{"id":33,"command":"/help"},`, 1))
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{m}}))
	b.sendErr = sendErr
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).TemplateID != "" {
		t.Fatal("private command must not use a message templateId")
	}
	var status string
	must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox").Scan(&status))
	if status != "unknown" {
		t.Fatal(status)
	}
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending'")
	must(t, err)
	must(t, c.recover(ctx))
	if sent, err = c.dispatch(ctx); err != nil || sent {
		t.Fatal("private command replay", err)
	}
	must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox").Scan(&status))
	if status != "unknown" {
		t.Fatal(status)
	}
}

func TestResetDropsUnconfirmedRetry(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{Events: []bitrix24.Event{event(1, 1, "one"), event(2, 2, "two")}, NextOffset: 3}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "hello", 1) }))
	b.sendErr = bitrix24.ErrUnconfirmed
	_, err := c.dispatch(ctx)
	must(t, err)
	must(t, c.recover(ctx))
	var status string
	must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox").Scan(&status))
	if status != "queued" {
		t.Fatal(status)
	}
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "stale", 1) }))
	must(t, c.ingest(ctx, 3, bitrix24.Page{Events: []bitrix24.Event{command(3, "new")}, NextOffset: 4}))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Generation != 1 || len(x.s.Queue) != 0 {
			return errors.New("reset failed")
		}
		return nil
	}))
	var dialogs int
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_dialogs").Scan(&dialogs))
	if dialogs != 1 {
		t.Fatal("expected one shared group")
	}
	b.sendErr = nil
	<-b.sent
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).CommandID != 33 {
		t.Fatal("wrong reset reply")
	}
}

func TestLostAdmissionAndLastPart(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	var key, body string
	var attempts atomic.Int32
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST":
			raw, _ := io.ReadAll(r.Body)
			if attempts.Add(1) == 1 {
				key = r.Header.Get("Idempotency-Key")
				body = string(raw)
				w.WriteHeader(502)
				return
			}
			if key == "" || key != r.Header.Get("Idempotency-Key") || body != string(raw) {
				t.Error("changed replay")
			}
			w.WriteHeader(202)
			_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
		case strings.HasSuffix(r.URL.Path, "/events"):
			w.WriteHeader(403)
			return
		case strings.HasSuffix(r.URL.Path, "/events/stream"):
			w.WriteHeader(503)
		default:
			_, _ = fmt.Fprintf(w, `{"id":"%s","session_id":"%s","status":"completed","final_message":{"text":"%s"}}`, rid, sid, strings.Repeat("x", 20001))
		}
	})
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{Events: []bitrix24.Event{event(1, 1, "test")}, NextOffset: 2}))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	readRun(t, c)
	for _, length := range []int{20000, 1} {
		ok, e := c.dispatch(ctx)
		must(t, e)
		if !ok {
			t.Fatal("not sent")
		}
		if m := <-b.sent; len(m.Text) != length {
			t.Fatal(len(m.Text))
		}
		must(t, c.recover(ctx))
	}
}

func TestServiceLoop(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST":
			w.WriteHeader(202)
			_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
		case strings.HasSuffix(r.URL.Path, "/events"):
			w.WriteHeader(403)
			return
		case strings.HasSuffix(r.URL.Path, "/events/stream"):
			w.WriteHeader(503)
		default:
			_, _ = fmt.Fprintf(w, `{"id":"%s","session_id":"%s","status":"completed","final_message":{"text":"DONE"}}`, rid, sid)
		}
	})
	b.page = bitrix24.Page{Events: []bitrix24.Event{event(4, 1, "test")}, NextOffset: 5}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ch := make(chan error, 1)

	go func() { ch <- runSingle(ctx, c) }()
	select {
	case <-ctx.Done():
		t.Fatal("no reply")
	case e := <-ch:
		t.Fatal(e)
	case m := <-b.sent:
		if m.Text != "DONE" || !c.ready.Load() {
			t.Fatal(m)
		}
	}
	cancel()
	if err := <-ch; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDialogLifecycle(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	var cancelled atomic.Bool
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()):
			_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCancelled})
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			cancelled.Store(true)
			_, _ = fmt.Fprintf(w, `{"run_id":"%s","status":"cancelled"}`, rid)
		case strings.HasSuffix(r.URL.Path, "/messages"):
			if !strings.Contains(r.URL.Path, rid.String()) {
				t.Error("wrong run")
			}
			w.WriteHeader(202)
			_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
		case strings.HasSuffix(r.URL.Path, "/history"):
			_, _ = fmt.Fprintf(w, `{"items":[{"type":"message","message":{"id":"%s","session_id":"%s","run_id":"%s","role":"user","delivery_status":"rejected","error":{"code":"run_finished_before_delivery"},"external_key":"%s"}}],"next_cursor":null}`, mid, sid, rid, r.URL.Query().Get("message_external_key"))
		default:
			t.Errorf("unexpected call %s", r.URL.Path)
		}
	})
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		s := &x.s
		s.accept(s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		s.Status = "running"
		return nil
	}))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{event(2, 2, "follow-up"), fromUser(3, 2, "status")}}))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	ok, e := c.dispatch(ctx)
	must(t, e)
	if !ok || !strings.Contains((<-b.sent).Text, "Задача выполняется.") {
		t.Fatal("missing status")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Follow) != 1 {
			return errors.New("missing followup")
		}
		return x.complete(api.Run{Status: "completed", ID: rid, SessionID: sid, FinalMessage: &api.Message{Text: "answer"}})
	}))
	must(t, c.recover(ctx))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || !p.Request.Transferred || p.Op.SessionID != sid || p.Op.RunID != uuid.Nil || !strings.Contains(string(p.Op.Body), "follow-up") {
			return errors.New("wrong transfer")
		}
		x.s.accept(p, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		return nil
	}))
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{fromUser(4, 2, "stop")}}))
	must(t, c.step(ctx, first))
	if !cancelled.Load() {
		t.Fatal("not cancelled")
	}
	must(t, c.step(ctx, first)) // Confirm final usage after the cancel acknowledgement.
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Session != sid || x.s.active() || x.s.Cancel != nil {
			return errors.New("stop lost session")
		}
		return nil
	}))
}

func TestConversationContinuationAndExpiredSession(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	var starts, continuations atomic.Int32
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			var payload api.CreateSession
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			if starts.Add(1) == 2 {
				if len(payload.Messages) != 5 || !strings.Contains(payload.Messages[0].Text, "first") || !strings.Contains(payload.Messages[2].Text, "sender_id: 2") || !strings.Contains(payload.Messages[3].Text, "done") || !strings.Contains(payload.Messages[4].Text, "third") {
					t.Error("wrong history after session loss")
				}
			}
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions/"+sid.String()+"/runs":
			if continuations.Add(1) == 2 {
				w.WriteHeader(409)
				_, _ = fmt.Fprint(w, `{"error":{"code":"session_unavailable"}}`)
				return
			}
			var payload api.CreateRun
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || len(payload.Messages) != 1 || !strings.Contains(payload.Messages[0].Text, "second") || !strings.Contains(payload.Messages[0].Text, "sender_id: 2") {
				t.Error("continuation repeated history or missed input")
			}
		case strings.HasSuffix(r.URL.Path, "/events"):
			w.WriteHeader(403)
			return
		case strings.HasSuffix(r.URL.Path, "/events/stream"):
			w.WriteHeader(503)
			return
		case r.Method == "GET":
			_, _ = fmt.Fprintf(w, `{"id":"%s","session_id":"%s","status":"completed","final_message":{"text":"done"}}`, rid, sid)
			return
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
		w.WriteHeader(202)
		_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
	})
	ctx := t.Context()
	for i, body := range []string{"first", "second", "third"} {
		seq := int64(i + 1)
		input := event(seq, 1, body)
		if i == 1 {
			input = event(seq, 2, body)
			input.Data = json.RawMessage(strings.NewReplacer("[USER=42]Bot[/USER] ", "", `"params":[]`, `"params":{"REPLY_ID":"123"}`).Replace(string(input.Data)))
		}
		offset := seq
		if i == 0 {
			offset = 0
		}
		must(t, c.ingest(ctx, offset, bitrix24.Page{NextOffset: seq + 1, Events: []bitrix24.Event{input}}))
		steps := 2
		if i == 2 {
			steps += 2
		}
		for range steps {
			must(t, c.step(ctx, first))
		}
		readRun(t, c)
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || (<-b.sent).Text != "done" {
			t.Fatal("missing answer", i)
		}
		must(t, c.recover(ctx))
	}
	if starts.Load() != 2 || continuations.Load() != 2 {
		t.Fatal("wrong number of sessions or runs")
	}
}

func TestResetWhilePosting(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	started, release := make(chan struct{}), make(chan struct{})
	var cancelled atomic.Bool
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sessions" {
			close(started)
			<-release
			w.WriteHeader(202)
			_, _ = fmt.Fprintf(w, `{"session_id":"%s","run_id":"%s","message_id":"%s"}`, sid, rid, mid)
			return
		}
		if r.URL.Path != "/api/v1/sessions/"+sid.String()+"/runs/"+rid.String()+"/cancel" {
			t.Error("unexpected route", r.URL.Path)
		}
		cancelled.Store(true)
		_, _ = fmt.Fprintf(w, `{"run_id":"%s","status":"cancelled"}`, rid)
	})
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.step(ctx, first))
	done := make(chan error, 1)
	go func() { done <- c.step(ctx, first) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("submit not started")
	}
	err := c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}})
	close(release)
	must(t, err)
	must(t, <-done)
	must(t, c.step(ctx, first))
	if !cancelled.Load() {
		t.Fatal("late acceptance not cancelled")
	}
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).CommandID != 33 {
		t.Fatal("wrong response")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.active() || x.s.Session != uuid.Nil || x.s.Pending != nil || len(x.s.History) > 0 {
			return errors.New("old session leaked after reset")
		}
		return nil
	}))
}

func TestPollDatabaseDeadlines(t *testing.T) {
	c, bot := fixture(t, nil)
	ctx := t.Context()
	cfg := c.DB.Config()
	var budgets []time.Duration
	cfg.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			return true, errors.New("unbounded database acquisition")
		}
		budgets = append(budgets, time.Until(deadline))
		return true, nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	defer pool.Close()
	c.DB = pool
	bot.page = bitrix24.Page{Events: []bitrix24.Event{}}
	_, err = c.poll(ctx)
	must(t, err)
	if len(budgets) != 2 || budgets[0] <= 0 || budgets[0] > 5*time.Second ||
		budgets[1] < 25*time.Second || budgets[1] > 30*time.Second {
		t.Fatalf("unexpected cursor and page deadlines: %v", budgets)
	}
}

func TestPollRetriesAfterRowLock(t *testing.T) {
	c, bot := fixture(t, nil)
	ctx := t.Context()
	tx, err := c.DB.Begin(ctx)
	must(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "SELECT next_offset FROM b24_sources FOR UPDATE")
	must(t, err)
	bot.page = bitrix24.Page{Events: []bitrix24.Event{event(1, 1, "retry"), event(2, 1, "next")}, NextOffset: 3}

	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := c.poll(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline while waiting for the row lock, got %v", err)
	}
	if c.pageLimit != bitrix24.MaxPageSize {
		t.Fatal("caller cancellation reduced the page size")
	}
	expectSample(t, samples(t, c), "last_poll_timestamp_seconds", "0")
	must(t, tx.Rollback(ctx))
	_, err = c.poll(ctx)
	must(t, err)
	var offset, queued int
	must(t, c.DB.QueryRow(ctx, `SELECT next_offset, jsonb_array_length(state->'Queue')
		FROM b24_sources JOIN b24_dialogs USING (source)`).Scan(&offset, &queued))
	if offset != 3 || queued != 2 {
		t.Fatalf("after retry: offset=%d queued=%d", offset, queued)
	}
}

// Fail partway through the first two pages to force two rollbacks.
type pageTimeout struct{ inserts int }

func (p *pageTimeout) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "INSERT INTO b24_outbox") {
		p.inserts++
		if p.inserts == 3 || p.inserts == 5 {
			expired, cancel := context.WithDeadline(ctx, time.Time{})
			defer cancel()
			return expired
		}
	}
	return ctx
}

func (*pageTimeout) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type pagedBot struct {
	*fakeBot
	total    int64
	requests [][2]int64
}

func (b *pagedBot) Fetch(_ context.Context, offset int64, limit int) (bitrix24.Page, error) {
	b.requests = append(b.requests, [2]int64{offset, int64(limit)})
	start := max(offset, 1)
	end := min(start+int64(limit), b.total+1)
	p := bitrix24.Page{Events: []bitrix24.Event{}, NextOffset: end, HasMore: end <= b.total}
	for id := start; id < end; id++ {
		p.Events = append(p.Events, command(id, "id"))
	}
	return p, nil
}

func TestPollShrinksAfterDatabaseTimeout(t *testing.T) {
	c, bot := fixture(t, nil)
	ctx := t.Context()
	cfg := c.DB.Config()
	cfg.ConnConfig.Tracer = &pageTimeout{}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	defer pool.Close()
	c.DB = pool
	b := &pagedBot{fakeBot: bot, total: 4}
	c.Bot = b

	for range 2 {
		if _, err := c.poll(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected page timeout, got %v", err)
		}
		expectSample(t, samples(t, c), "last_poll_timestamp_seconds", "0")
	}
	// Two new commands arrive per poll while the database recovers.
	for _, wantMore := range []bool{true, true, true, false, false} {
		b.total += 2
		more, err := c.poll(ctx)
		must(t, err)
		if more != wantMore {
			t.Fatalf("unexpected backlog after %v", b.requests)
		}
	}
	if fmt.Sprint(b.requests) != "[[0 100] [0 2] [0 1] [2 2] [4 4] [8 8] [13 100]]" {
		t.Fatalf("unexpected offsets and limits: %v", b.requests)
	}
	var ids []int64
	must(t, c.DB.QueryRow(ctx, "SELECT array_agg(reply_id ORDER BY seq) FROM b24_outbox").Scan(&ids))
	if fmt.Sprint(ids) != "[1 2 3 4 5 6 7 8 9 10 11 12 13 14]" {
		t.Fatalf("unexpected command receipts: %v", ids)
	}
}

func TestPageRollback(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	_, err := c.DB.Exec(ctx, "ALTER TABLE b24_dialogs ADD CONSTRAINT force_failure CHECK (jsonb_array_length(state->'Queue') < 2)")
	must(t, err)
	page := bitrix24.Page{Events: []bitrix24.Event{event(1, 1, "ok"), event(2, 2, "fail")}, NextOffset: 3}
	if c.ingest(ctx, 0, page) == nil {
		t.Fatal("page not rolled back")
	}
	var current, count int
	must(t, c.DB.QueryRow(ctx, "SELECT next_offset,(SELECT count(*) FROM b24_dialogs) FROM b24_sources").Scan(&current, &count))
	if current != 0 || count != 0 {
		t.Fatal("partial page committed")
	}
	_, err = c.DB.Exec(ctx, "ALTER TABLE b24_dialogs DROP CONSTRAINT force_failure")
	must(t, err)
	must(t, c.ingest(ctx, 0, page))
	must(t, c.DB.QueryRow(ctx, "SELECT next_offset,(SELECT count(*) FROM b24_dialogs) FROM b24_sources").Scan(&current, &count))
	if current != 3 || count != 1 {
		t.Fatal("page replay failed")
	}
}

func readRun(t *testing.T, c *Connector) {
	t.Helper()
	var stream subscription
	must(t, c.update(t.Context(), first, func(x *change) error {
		stream = subscription{dialog: first, session: x.s.Session, run: x.s.Run, cursor: x.s.Cursor}
		return nil
	}))
	must(t, c.observe(t.Context(), stream))
}

func TestMultipartStopsAtMissingReceipt(t *testing.T) {
	for _, test := range []struct {
		name       string
		err        error
		afterFirst bool
	}{
		{"rejected", &bitrix24.Error{Status: 400, Code: "BAD_REQUEST"}, false},
		{"unconfirmed", bitrix24.ErrUnconfirmed, true},
		{"last-attempt-interrupted", nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, b := fixture(t, nil)
			ctx := t.Context()
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
			must(t, c.update(ctx, first, func(x *change) error {
				if err := x.emit("answer", strings.Repeat("x", 40001), 1); err != nil {
					return err
				}
				return x.emit("answer", "independent", 2)
			}))
			if test.afterFirst {
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent || (<-b.sent).ReplyID != 1 {
					t.Fatal("missing first part")
				}
			}
			if test.err == nil {
				_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET status='sending',attempts=3 WHERE seq=(SELECT min(seq) FROM b24_outbox)")
				must(t, err)
			} else {
				b.sendErr = test.err
				attempts := 1
				if errors.Is(test.err, bitrix24.ErrUnconfirmed) {
					attempts = 3
				}
				for range attempts {
					_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now() WHERE status='queued'")
					must(t, err)
					ok, err := c.dispatch(ctx)
					must(t, err)
					if !ok || (<-b.sent).Text == "independent" {
						t.Fatal("unexpected send during retry")
					}
				}
				b.sendErr = nil
			}
			must(t, c.recover(ctx))
			for range 4 {
				_, err := c.dispatch(ctx)
				must(t, err)
			}
			if len(b.sent) != 1 {
				t.Fatalf("expected only the independent reply, got %d attempts", len(b.sent))
			}
			if msg := <-b.sent; msg.Text != "independent" || msg.ReplyID != 2 {
				t.Fatal("unexpected continuation")
			}
			var pending int
			must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE status IN ('queued','sending')").Scan(&pending))
			if pending != 0 {
				t.Fatal("leftover parts", pending)
			}
		})
	}
}

func TestMultipartRateLimitKeepsOrder(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", strings.Repeat("x", 20000)+"end", 1) }))
	b.sendErr = &bitrix24.Error{Status: 429, Retry: time.Minute}
	_, err := c.dispatch(ctx)
	must(t, err)
	firstAttempt := <-b.sent
	b.sendErr = nil
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("sent continuation before retry", err)
	}
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now() WHERE attempts=1")
	must(t, err)
	for range 2 {
		ok, err := c.dispatch(ctx)
		must(t, err)
		if !ok {
			t.Fatal("missing part after retry")
		}
	}
	if retry, tail := <-b.sent, <-b.sent; retry != firstAttempt || tail.Text != "end" || tail.ReplyID != 0 {
		t.Fatal("parts sent out of order")
	}
}

func TestV2ChangesAfterDispatchPreserveRetry(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "original")}}))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	var original orpheus.Operation
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || x.s.Pending.Unsent {
			t.Fatal("expected an uncertain POST")
		}
		original = x.s.Pending.Op
		return nil
	}))
	edit := event(1, 1, "replacement")
	edit.EventID, edit.Type = 2, bitrix24.Edit
	deleted := event(3, 1, "")
	deleted.Type = bitrix24.Delete
	deleted.Data = json.RawMessage(strings.Replace(string(deleted.Data), "{", `{"messageId":1,`, 1))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{edit, deleted}}))
	must(t, c.recover(ctx))
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || p.Op.Key != original.Key || string(p.Op.Body) != string(original.Body) || len(x.s.Queue) != 0 {
			t.Fatal("a late change altered or duplicated a submitted request")
		}
		return nil
	}))
}

func TestMissingGroupQuoteRetriesOnceWithoutQuote(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "gone")}}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", strings.Repeat("x", 20000)+"tail", 1) }))
	b.sendErr = &bitrix24.Error{Status: 400, Code: "MESSAGE_NOT_FOUND"}
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok {
		t.Fatal("missing initial send")
	}
	original := <-b.sent
	if original.ReplyID != 1 {
		t.Fatal("missing quote")
	}
	b.sendErr = nil
	must(t, c.recover(ctx))
	original.ReplyID = 0
	for range 2 {
		sent, e := c.dispatch(ctx)
		must(t, e)
		if !sent {
			t.Fatal("missing send")
		}
	}
	if retry, tail := <-b.sent, <-b.sent; retry != original || tail.DialogID != "chat7" || tail.Text != "tail" || tail.ReplyID != 0 {
		t.Fatal("wrong fallback or missing part")
	}
	expectSample(t, samples(t, c), "delivery_retries_total", "1")
	expectSample(t, samples(t, c), "delivery_attempts_total", "3")
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "failed", 1) }))
	b.sendErr = &bitrix24.Error{Status: 400, Code: "MESSAGE_NOT_FOUND"}
	for range 2 {
		sent, e := c.dispatch(ctx)
		must(t, e)
		if !sent {
			t.Fatal("missing attempt")
		}
	}
	if sent, e := c.dispatch(ctx); e != nil || sent {
		t.Fatal("repeated unquoted failure", e)
	}
}

func TestHistoryRestoresAnswersInRunOrder(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "first"), event(2, 2, "second")}}))
	sid := uuid.New()
	for _, answer := range []string{"answer one", "answer two"} {
		must(t, c.step(ctx, first))
		must(t, c.update(ctx, first, func(x *change) error {
			x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: uuid.New(), MessageID: uuid.New()})
			return x.complete(api.Run{SessionID: sid, ID: x.s.Run, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: answer}})
		}))
	}
	// Both runs finished before the sender received a single acknowledgement.
	must(t, c.recover(ctx))
	for range 2 {
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent {
			t.Fatal("missing answer")
		}
		<-b.sent
	}
	c.Routes = loadRoutes(t, `revision: "1"`, `revision: "2"`)
	must(t, c.recover(ctx))
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{event(3, 1, "continue")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var req api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &req))
		want := []string{"first", "answer one", "second", "answer two", "continue"}
		if len(req.Messages) != len(want) {
			t.Fatal(len(req.Messages))
		}
		for i, part := range want {
			if !strings.HasSuffix(req.Messages[i].Text, part) {
				t.Fatalf("expected %q at %d", part, i)
			}
		}
		return nil
	}))
}

func TestLateClarificationsPrecedeAllAnswerParts(t *testing.T) {
	var s state
	s.remember(record{Turn: 1, Role: "previous_request", ID: 1})
	s.remember(record{Turn: 1, Role: "previous_agent_answer", ID: 4})
	s.remember(record{Turn: 1, Role: "previous_agent_answer", ID: 5})
	s.remember(record{Turn: 1, Role: "previous_request", ID: 2})
	s.remember(record{Turn: 1, Role: "previous_request", ID: 3})
	for i, item := range s.History {
		if item.ID != int64(i+1) {
			t.Fatal(s.History)
		}
	}
	for i := range 262 {
		s.remember(record{Turn: int64(i + 2), Role: "previous_request"})
	}
	s.remember(record{Turn: 1, Role: "previous_agent_answer", ID: 6})
	if len(s.History) != 256 || s.History[0].Turn != 8 {
		t.Fatal("late receipt evicted newer context")
	}
}

func TestQuotesSurviveSessionRollover(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	quoted := func(id, author, reply int64, text, quote string) bitrix24.Event {
		e := event(id, author, text)
		e.Data = json.RawMessage(strings.NewReplacer(
			`"params":[]`, fmt.Sprintf(`"params":{"REPLY_ID":"%d"}`, reply),
			`"bot":{`, fmt.Sprintf(`"additionalMessages":[{"id":%d,"chatId":7,"authorId":3,"text":%q}],"bot":{`, reply, quote),
		).Replace(string(e.Data)))
		return e
	}
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{
		quoted(1, 1, 71, "remember this", "order 98316"),
		quoted(2, 2, 72, "and this", "delivery\n\"Friday\""),
	}}))
	sid, rid := uuid.New(), uuid.New()
	var original []string
	for i, want := range []string{`Quoted message 71, author 3: "order 98316"`, `Quoted message 72, author 3: "delivery\n\"Friday\""`} {
		must(t, c.step(ctx, first))
		must(t, c.update(ctx, first, func(x *change) error {
			p := x.s.Pending
			if p == nil || p.Op.RunID != []uuid.UUID{uuid.Nil, rid}[i] {
				t.Fatal("wrong submission type")
			}
			var body struct{ Messages []api.TextMessage }
			must(t, json.Unmarshal(p.Op.Body, &body))
			if len(body.Messages) != 1 || !strings.HasSuffix(body.Messages[0].Text, want) {
				t.Fatal("missing initial quote")
			}
			original = append(original, strings.Replace(body.Messages[0].Text, "role: request", "role: previous_request", 1))
			mid := uuid.New()
			x.s.accept(p, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
			if i == 0 {
				x.s.Status = api.RunStatusRunning
				return nil
			}
			must(t, x.messageUpdate(api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.User, DeliveryStatus: new(api.MessageDeliveryStatusDelivered)}))
			return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted,
				Usage: api.Usage{TotalTokens: x.s.MaxTokens}, FinalMessage: &api.Message{Text: "OK"}})
		}))
	}
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).Text != "OK" {
		t.Fatal("missing answer")
	}
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{event(3, 1, "continue")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || x.s.Pending.Op.SessionID != uuid.Nil {
			t.Fatal("expected a replacement session")
		}
		var req api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &req))
		if len(req.Messages) != 4 || req.Messages[0].Text != original[0] || req.Messages[1].Text != original[1] {
			t.Fatal("restored request or clarification differs from the original")
		}
		return nil
	}))
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{command(4, "new"), event(5, 1, "start over")}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.History) != 0 || x.s.Pending == nil || x.s.Pending.Request.Messages[0].Input.ID != 5 || strings.Contains(string(x.s.Pending.Op.Body), "Quoted message") {
			t.Fatal("quoted context survived /new")
		}
		return nil
	}))
}

func TestRolloverWaitsForFinalAnswer(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "first"), event(2, 1, "continue")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New(), MessageID: uuid.New()})
		return x.complete(api.Run{ID: x.s.Run, SessionID: x.s.Session, Status: api.RunStatusCompleted,
			Usage: api.Usage{TotalTokens: x.s.MaxTokens}, FinalMessage: &api.Message{Text: "first answer"}})
	}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending != nil || len(x.s.Queue) != 1 || x.due == nil {
			t.Fatal("prepared a session with incomplete history")
		}
		return nil
	}))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).Text != "first answer" {
		t.Fatal("missing reply")
	}
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var req api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &req))
		if len(req.Messages) != 3 || !strings.HasSuffix(req.Messages[1].Text, "first answer") || !strings.HasSuffix(req.Messages[2].Text, "continue") {
			t.Fatal("lost preceding answer")
		}
		return nil
	}))
}

func TestReloadSilencesQueuedProgress(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	c.Routes.ByID["support"].Commentary = true
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "question")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New(), MessageID: uuid.New()})
		kind := api.Progress
		return x.messageUpdate(api.Message{ID: uuid.New(), Role: api.Assistant, RunID: x.s.Run, Kind: &kind, Text: "running"})
	}))
	c.Routes = loadRoutes(t)
	must(t, c.recover(ctx))
	if ok, err := c.dispatch(ctx); err != nil || ok || len(b.sent) > 0 {
		t.Fatal("sent progress after opt-out", err)
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if !x.s.active() {
			t.Fatal("stopped the run")
		}
		return x.complete(api.Run{ID: x.s.Run, SessionID: x.s.Session, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "result"}})
	}))
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok || (<-b.sent).Text != "result" {
		t.Fatal("lost final answer")
	}
}

func TestNewInputPreservesBackoff(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) })
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	for range 2 {
		must(t, c.step(ctx, first))
	}
	var due time.Time
	must(t, c.update(ctx, first, func(x *change) error { due = *x.due; return nil }))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(2, 1, "second")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.due == nil || !x.due.Equal(due) || len(x.s.Queue) != 1 {
			t.Fatal("new input interrupted retry delay")
		}
		return nil
	}))
}
