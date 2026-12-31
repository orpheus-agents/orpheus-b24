package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	api "github.com/orpheus-agents/orpheus/client"
)

func direct(seq, user int64) bitrix24.Event {
	m := event(seq, user, "private")
	m.Data = json.RawMessage(strings.NewReplacer(`"dialogId":"chat7"`, fmt.Sprintf(`"dialogId":"%d"`, user), `"type":"chat"`, `"type":"private"`, "[USER=42]Bot[/USER] ", "").Replace(string(m.Data)))
	return m
}

func TestSharedResetAndPrivateIsolation(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	page := bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{
		direct(1, 1), direct(2, 2), event(3, 1, "first"), event(4, 2, "second"), fromUser(5, 3, "new"),
	}}
	must(t, c.ingest(ctx, 0, page))
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Queue) != 2 || x.s.Generation != 0 || x.s.Queue[1].Messages[0].Input.Author != 2 {
			t.Fatal("wrong group membership")
		}
		return nil
	}))
	reset := fromUser(6, 2, "new")
	page = bitrix24.Page{NextOffset: 7, Events: []bitrix24.Event{reset, reset}}
	for range 2 {
		must(t, c.ingest(ctx, 6, page))
	}
	for _, chat := range []string{"1", "2", "chat7"} {
		must(t, c.update(ctx, "support/"+chat, func(x *change) error {
			if chat == "chat7" {
				if x.s.Generation != 1 || len(x.s.Queue) != 0 || len(x.s.History) != 0 {
					t.Fatal("shared reset failed")
				}
			} else if len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.Dialog != chat || x.s.Generation != 0 {
				t.Fatal("private message affected by group reset")
			}
			return nil
		}))
	}
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || (<-b.sent).ReplyID != 6 {
		t.Fatal("missing confirmation")
	}
	if sent, err = c.dispatch(ctx); sent || err != nil {
		t.Fatal("reset replay", err)
	}
}

func TestNativeCommands(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	page := bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{fromUser(1, 3, "id"), fromUser(2, 3, "help"), fromUser(3, 2, "help"), fromUser(4, 1, "stop")}}
	must(t, c.ingest(ctx, 0, page))
	must(t, c.recover(ctx))
	for _, want := range []struct {
		id   int64
		text string
	}{{1, "ID: 3"}, {3, "/status"}, {4, "Нет активной"}} {
		ok, err := c.dispatch(ctx)
		must(t, err)
		if !ok {
			t.Fatal("command not answered")
		}
		msg := <-b.sent
		if want.id == 3 && msg.Text != c.messages.Text("help") {
			t.Fatal("inconsistent help message")
		}
		if msg.ReplyID != want.id || msg.CommandID != 33 || msg.DialogID != "chat7" || !strings.Contains(msg.Text, want.text) {
			t.Fatal(msg)
		}
	}
	var active int
	must(t, c.DB.QueryRow(ctx, `SELECT count(*) FROM b24_dialogs WHERE state ? 'Run' OR due IS NOT NULL`).Scan(&active))
	if active != 0 {
		t.Fatal("a command started the agent")
	}
}

func TestResetDropsOnlyEarlierIDRepliesInThisChat(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	outside := fromUser(2, 3, "id")
	outside.Data = json.RawMessage(strings.NewReplacer(`"dialogId":"chat7"`, `"dialogId":"3"`, `"type":"chat"`, `"type":"private"`).Replace(string(outside.Data)))
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{
		fromUser(1, 3, "id"), outside, command(3, "new"), fromUser(4, 3, "id"),
	}}))
	must(t, c.recover(ctx))
	for _, id := range []int64{2, 3, 4} {
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || (<-b.sent).ReplyID != id {
			t.Fatalf("expected reply to %d", id)
		}
	}
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("unexpected reply after reset", err)
	}
}

func TestPublicIDAfterGrant(t *testing.T) {
	for _, tc := range []string{"keep", "reset", "reset-during-retry"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, nil)
			c.Routes = loadRoutes(t, "allowed_chat_ids: [7]", "allowed_chat_ids: []")
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "id")}}))
			if tc == "reset" {
				b.sendErr = &bitrix24.Error{Status: 429, Retry: time.Minute}
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent || (<-b.sent).ReplyID != 1 {
					t.Fatal("expected a public ID reply")
				}
				b.sendErr = nil
			}
			c.Routes = loadRoutes(t)
			must(t, c.recover(ctx))
			reset := func() error {
				return c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}})
			}
			want := int64(2)
			switch tc {
			case "keep":
				want = 1
			case "reset":
				must(t, reset())
				expectSample(t, samples(t, c), "delivery_discarded_total", "1")
			case "reset-during-retry":
				c.Bot = &throttledBot{b, reset}
				sent, err := c.dispatch(ctx)
				must(t, err)
				if !sent {
					t.Fatal("expected a throttled ID reply")
				}
				c.Bot = b
			}
			_, err := c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now() WHERE status='queued'")
			must(t, err)
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).ReplyID != want {
				t.Fatalf("expected reply to %d", want)
			}
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("unexpected reply after access change", err)
			}
		})
	}
}

func TestProtectedEditsAndInvalidOffset(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	edit := event(2, 2, "replacement")
	edit.Type = bitrix24.Edit
	edit.Data = json.RawMessage(strings.Replace(string(edit.Data), `"id":2,"text"`, `"id":1,"text"`, 1))
	del := event(3, 2, "")
	del.Type = bitrix24.Delete
	del.Data = json.RawMessage(strings.Replace(string(del.Data), "{", `{"messageId":1,`, 1))
	page := bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "original"), edit, del}}
	if c.ingest(ctx, 0, page) == nil {
		t.Fatal("cursor would replay the last event")
	}
	page.NextOffset = 4
	must(t, c.ingest(ctx, 0, page))
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Queue) != 1 || !strings.Contains(x.s.Queue[0].Messages[0].Input.Text, "original") {
			t.Fatal("another user modified the task")
		}
		return nil
	}))
}

func TestLiveStreamAllowsSecondAuthor(t *testing.T) {
	sid, rid := uuid.New(), uuid.New()
	var watchers, clarifications atomic.Int32
	clarified := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()):
			_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, Usage: api.Usage{TotalTokens: 50}})
			return
		case strings.HasSuffix(r.URL.Path, "/events/stream"):
			if watchers.Add(1) != 1 {
				t.Error("unexpected stream restart")
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "id: 1\ndata: "+`{"id":"1","session_id":"%[1]s","type":"run.updated","data":{"id":"%[2]s","session_id":"%[1]s","status":"running","usage":{"total_tokens":37}}}`+"\n\n", sid, rid)
			w.(http.Flusher).Flush()
			select {
			case <-clarified:
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			}
			select {
			case <-time.After(2200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			_, _ = fmt.Fprintf(w, "id: 2\ndata: "+`{"id":"2","session_id":"%[1]s","type":"message.updated","data":{"id":"%[3]s","run_id":"%[2]s","session_id":"%[1]s","role":"assistant","kind":"answer","text":"shared result"}}`+"\n\n", sid, rid, uuid.New())
			_, _ = fmt.Fprintf(w, "id: 3\ndata: "+`{"id":"3","session_id":"%[1]s","type":"run.updated","data":{"id":"%[2]s","session_id":"%[1]s","status":"completed","usage":{"total_tokens":50}}}`+"\n\n: keep-alive\n\n", sid, rid)
			return
		case strings.HasSuffix(r.URL.Path, "/messages"):
			var message api.SendMessage
			if json.NewDecoder(r.Body).Decode(&message) != nil || len(message.Messages) != 1 || !strings.Contains(message.Messages[0].Text, "sender_id: 2") || !strings.Contains(r.URL.Path, rid.String()) {
				t.Error("bad group clarification")
			}
			if clarifications.Add(1) == 1 {
				close(clarified)
			}
		case strings.HasSuffix(r.URL.Path, "/history"):
			_, _ = fmt.Fprint(w, `{"items":[],"next_cursor":null}`)
			return
		case r.URL.Path == "/api/v1/sessions":
			var payload api.CreateSession
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.ExternalKey == nil || *payload.ExternalKey != "test.invalid/42/support/chat7/0" {
				t.Error("wrong group key")
			}
		default:
			t.Error("unexpected route", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		w.WriteHeader(202)
		_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
	})
	b.page = bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "begin"), event(2, 2, "more")}}
	done := make(chan error, 1)
	go func() { done <- runSingle(ctx, c) }()
	defer func() { cancel(); <-done }()
	select {
	case <-ctx.Done():
		t.Fatal("clarification blocked")
	case <-clarified:
	}
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{fromUser(3, 3, "stop"), fromUser(4, 2, "status")}}))
	for _, want := range []string{"37 / 100000000", "shared result"} {
		select {
		case <-ctx.Done():
			t.Fatal("missing", want)
		case m := <-b.sent:
			if !strings.Contains(m.Text, want) {
				t.Fatalf("expected %q, got %q", want, m.Text)
			}
		}
	}
	if watchers.Load() != 1 || clarifications.Load() != 1 {
		t.Fatal("incorrect number of requests")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Tokens != 50 || x.s.Cursor != 3 || x.s.active() {
			t.Fatal("incorrect final state")
		}
		return nil
	}))
}

func TestReconnectIgnoresReplayedProgress(t *testing.T) {
	sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
	var calls atomic.Int32
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/events/stream") {
			attempt := calls.Add(1)
			after := r.URL.Query().Get("after")
			if (attempt == 1 && after != "0") || (attempt == 2 && after != "17") {
				t.Errorf("resume at %s", after)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "id: 17\ndata: "+`{"id":"17","session_id":"%[1]s","type":"message.updated","data":{"id":"%[3]s","run_id":"%[2]s","session_id":"%[1]s","role":"assistant","kind":"progress","text":"working"}}`+"\n\n", sid, rid, mid)
			if attempt == 2 {
				_, _ = fmt.Fprintf(w, "id: 18\ndata: "+`{"id":"18","session_id":"%[1]s","type":"run.updated","data":{"id":"%[2]s","session_id":"%[1]s","status":"completed","final_message":{"text":"finished"}}}`+"\n\n: keep-alive\n\n", sid, rid)
			}
			return
		}
		if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, rid.String()) {
			t.Error("unexpected request")
		}
		_ = json.NewEncoder(w).Encode(api.Run{SessionID: sid, ID: rid, Status: api.RunStatusRunning})
	})
	ctx := t.Context()
	c.Routes.ByID["support"].Commentary = true
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "go")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		return nil
	}))
	for _, expected := range []string{"working", "finished"} {
		must(t, c.recover(ctx))
		readRun(t, c)
		ok, err := c.dispatch(ctx)
		must(t, err)
		if !ok || (<-b.sent).Text != expected {
			t.Fatal("incorrect delivery", expected)
		}
	}
	var parts int
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox").Scan(&parts))
	if parts != 2 || calls.Load() != 2 {
		t.Fatal("unexpected replay", parts, calls.Load())
	}
}

func TestIsolationAcrossPortals(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "portal A")}}))
	must(t, c.update(ctx, first, func(x *change) error { return x.emit("answer", "A", 1) }))
	other := New(c.DB, c.Core, &bitrix24.Client{ID: 42, Portal: "other.invalid"}, c.Routes, c.messages)
	other.Bot = b
	must(t, other.recover(ctx))
	if sent, err := other.dispatch(ctx); err != nil || sent {
		t.Fatal("sent a reply across portals")
	}
	must(t, other.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "portal B")}}))
	must(t, other.step(ctx, first))
	must(t, other.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || !strings.HasPrefix(x.s.Pending.Op.ExternalKey, "other.invalid/") || strings.Contains(string(x.s.Pending.Op.Body), "portal A") {
			t.Fatal("leaked private context")
		}
		return nil
	}))
}

func TestGroupRevocationAcrossRestart(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	var offset int64
	send := func(id, user int, cmd string) {
		t.Helper()
		e := event(int64(id), int64(user), "question")
		if cmd != "" {
			e = fromUser(int64(id), int64(user), cmd)
		}
		must(t, c.ingest(ctx, offset, bitrix24.Page{NextOffset: int64(id + 1), Events: []bitrix24.Event{e}}))
		offset = int64(id + 1)
	}
	send(1, 1, "")
	send(2, 2, "")
	send(3, 2, "status")
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Queue) != 2 || x.s.Queue[1].Messages[0].Input.Author != 2 {
			t.Fatal("participants did not share the queue")
		}
		return nil
	}))
	fields := []string{"allowed_user_ids: [1,2]", "allowed_user_ids: [1]"}
	c.Routes = loadRoutes(t, fields...)
	must(t, c.recover(ctx))
	for i, cmd := range []string{"", "help", "new", "stop", "id"} {
		send(4+i, 2, cmd)
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Generation != 0 || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.Author != 1 {
			t.Fatal("revoked participant affected another user's request")
		}
		return nil
	}))
	for range 3 {
		_, err := c.dispatch(ctx)
		must(t, err)
	}
	if len(b.sent) != 1 || (<-b.sent).ReplyID != 8 {
		t.Fatal("only the public ID reply should survive")
	}
}

func TestQuotedCommandCannotResetChat(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	quoted := event(2, 2, "[quote]/new[/quote] clarify")
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "start"), quoted}}))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Generation != 0 || len(x.s.Queue) != 2 {
			t.Fatal("quoted command reset the conversation")
		}
		return nil
	}))
}

func TestEnglishCommandsPreserveAgentText(t *testing.T) {
	c, b := fixture(t, nil)
	t.Setenv("B24_LANGUAGE", "en")
	var err error
	c.messages, err = localize.Load()
	must(t, err)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(1, "help"), command(2, "status")}}))
	for _, want := range []string{"Show your user", "No active task."} {
		ok, e := c.dispatch(ctx)
		must(t, e)
		if !ok || !strings.Contains((<-b.sent).Text, want) {
			t.Fatal(want)
		}
	}
	const original = "Ответ агента / こんにちは"
	must(t, c.update(ctx, first, func(x *change) error {
		return x.complete(api.Run{Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: original}})
	}))
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok || (<-b.sent).Text != original {
		t.Fatal("agent reply changed")
	}
}

func TestServiceAccountInUnrestrictedGroup(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: []")
	e := event(1, 11, "service account")
	e.Data = json.RawMessage(strings.Replace(string(e.Data), `"user":{`, `"user":{"bot":false,"connector":true,`, 1))
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{e, event(2, 12, "human")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.Author != 12 {
			t.Fatal("wrong group membership")
		}
		return nil
	}))
}

func TestStatusKeepsOriginalLimitAcrossReload(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New(), MessageID: uuid.New()})
		x.s.Tokens = 1200
		x.s.Status = api.RunStatusRunning
		return nil
	}))
	c.Routes = loadRoutes(t, `revision: "1"`, "revision: \"2\"\nmax_session_tokens: 800")
	must(t, c.recover(ctx))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "status")}}))
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok {
		t.Fatal("missing status")
	}
	if text := (<-b.sent).Text; !strings.Contains(text, "1200 / 100000000") || !strings.Contains(text, "default") {
		t.Fatal("lost the active profile or limit after reload", text)
	}
}

func TestFinalUsageSurvivesUnavailableSnapshot(t *testing.T) {
	sid, rid := uuid.New(), uuid.New()
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/events/stream") {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for i, total := range []int64{0, 1846} {
			if i > 0 {
				w.(http.Flusher).Flush()
				time.Sleep(2200 * time.Millisecond)
			}
			run := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, Usage: api.Usage{TotalTokens: total}}
			if i == 0 {
				run.FinalMessage = &api.Message{Text: "completed"}
			}
			d, _ := json.Marshal(api.RunEvent{Type: "run.updated", SessionID: sid, ID: fmt.Sprint(i + 1), Data: run})
			_, _ = fmt.Fprintf(w, "id: %d\nevent: run.updated\ndata: %s\n\n", i+1, d)
		}
	})
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		return nil
	}))
	readRun(t, c)
	must(t, c.recover(ctx))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "status")}}))
	for _, want := range []string{"completed", "1846 / 100000000"} {
		ok, err := c.dispatch(ctx)
		must(t, err)
		if !ok || !strings.Contains((<-b.sent).Text, want) {
			t.Fatal("missing", want)
		}
	}
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("duplicate completion", err)
	}
}

func TestCancellationRejectionReleasesChat(t *testing.T) {
	for _, cmd := range []string{"stop", "new"} {
		t.Run(cmd, func(t *testing.T) {
			ctx := t.Context()
			var calls atomic.Int32
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/cancel") {
					t.Error("unexpected request", r.URL.Path)
				}
				calls.Add(1)
				w.WriteHeader(403)
				_, _ = fmt.Fprint(w, `{"error":{"code":"forbidden"}}`)
			})
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "old task")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New(), MessageID: uuid.New()})
				return nil
			}))
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(2, cmd), event(3, 1, "next task")}}))
			must(t, c.step(ctx, first))
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if x.s.active() || x.s.Cancel != nil || p == nil || p.Op.SessionID != uuid.Nil || p.Request.Messages[0].Input.ID != 3 || calls.Load() != 1 {
					t.Fatal("cancellation blocked new work")
				}
				if strings.Contains(string(p.Op.Body), "old task") != (cmd == "stop") {
					t.Fatal("wrong session context")
				}
				return nil
			}))
			for range 2 {
				ok, err := c.dispatch(ctx)
				must(t, err)
				if !ok {
					t.Fatal("missing receipt")
				}
			}
			<-b.sent
			if (<-b.sent).Text != c.messages.Text("cancel_unconfirmed") {
				t.Fatal("missing cancellation warning")
			}
		})
	}
}

func TestClarificationHistory(t *testing.T) {
	for _, tc := range []string{"stopped", "delivered", "forbidden", "rejected", "temporary", "outage", "next"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			var lookups atomic.Int32
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/history") {
					t.Error(r.URL.Path)
					return
				}
				attempt := lookups.Add(1)
				if tc == "outage" || tc == "next" || tc == "temporary" && attempt == 1 {
					w.WriteHeader(503)
					return
				}
				if tc == "forbidden" {
					w.WriteHeader(403)
					return
				}
				status := "delivered"
				if tc == "rejected" {
					status = "rejected"
				}
				_, _ = fmt.Fprintf(w, `{"items":[{"type":"message","message":{"id":%q,"session_id":%q,"run_id":%q,"role":"user","delivery_status":%q,"external_key":%q,"error":{"code":"run_finished_before_delivery"}}}],"next_cursor":null}`, mid.String(), sid.String(), rid.String(), status, r.URL.Query().Get("message_external_key"))
			})
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{event(1, 1, "first"), event(2, 2, "clarification")}}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
				x.s.Status = api.RunStatusRunning
				return nil
			}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
				if tc == "stopped" {
					return x.messageUpdate(api.Message{ID: mid, RunID: rid, Role: api.User, DeliveryStatus: new(api.MessageDeliveryStatusDelivered)})
				}
				return nil
			}))
			if tc != "forbidden" {
				must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "stop")}}))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "answer"}})
			}))
			must(t, c.recover(ctx))
			if tc == "outage" || tc == "next" {
				must(t, c.update(ctx, first, func(x *change) error {
					if x.s.statusMessage() != "idle" || len(x.s.Follow) != 1 {
						t.Fatal("withdrawn input reported as queued")
					}
					return nil
				}))
			}
			if tc == "next" {
				must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{event(4, 1, "next")}}))
			}
			if tc == "temporary" || tc == "outage" {
				if err := c.step(ctx, first); err == nil {
					t.Fatal("missing temporary error")
				}
				must(t, c.recover(ctx))
			}
			if tc == "next" {
				must(t, c.step(ctx, first))
			}
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				if tc == "next" && (x.s.Pending == nil || x.s.Pending.Request.Messages[0].Input.ID != 4 || lookups.Load() > 1) {
					t.Fatal("history blocked the next request")
				}
				want := tc == "stopped" || tc == "delivered" || tc == "temporary"
				if len(x.s.Follow) != 0 || len(x.s.Queue) != 0 || (len(x.s.History) == 2) != want {
					t.Fatal("wrong history or requeued a stopped input", x.s.History)
				}
				if tc == "stopped" && lookups.Load() != 0 {
					t.Fatal("ignored delivered event")
				}
				return nil
			}))
		})
	}
}

func runningTask(t *testing.T, c *Connector, sid, rid uuid.UUID, events ...bitrix24.Event) subscription {
	t.Helper()
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: int64(len(events) + 2), Events: append([]bitrix24.Event{event(1, 1, "first")}, events...)}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: uuid.New()})
		x.s.Status = api.RunStatusRunning
		return nil
	}))
	return subscription{dialog: first, session: sid, run: rid}
}

func TestDisconnectAfterTerminalEvent(t *testing.T) {
	for _, code := range []int{404, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx := t.Context()
			sid, rid := uuid.New(), uuid.New()
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/events/stream") {
					w.WriteHeader(code)
					_, _ = fmt.Fprint(w, `{"error":{"code":"run_not_found"}}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				run := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "confirmed"}, Usage: api.Usage{TotalTokens: 25}}
				data, _ := json.Marshal(api.RunEvent{Type: "run.updated", SessionID: sid, ID: "1", Data: run})
				_, _ = fmt.Fprintf(w, "id: 1\nevent: run.updated\ndata: %s\n\nid: 2\ndata: {", data)
			})
			sub := runningTask(t, c, sid, rid)
			must(t, c.observe(ctx, sub))
			must(t, c.recover(ctx))
			must(t, c.observe(ctx, sub))
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.active() || x.s.Cursor != 1 || x.s.Tokens != 25 {
					t.Fatal("lost the terminal event")
				}
				return nil
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != "confirmed" {
				t.Fatal("missing final reply")
			}
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("duplicate completion", err)
			}
		})
	}
}

func TestRunAccessDenied(t *testing.T) {
	for _, tc := range []string{"denied", "temporary", "cancelling"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if tc == "temporary" && !strings.HasSuffix(r.URL.Path, "/events/stream") {
					w.WriteHeader(503)
					return
				}
				w.WriteHeader(403)
				_, _ = fmt.Fprint(w, `{"error":{"code":"forbidden"}}`)
			})
			sub := runningTask(t, c, uuid.New(), uuid.New(), event(2, 2, "next"))
			must(t, c.step(ctx, first))
			if tc == "cancelling" {
				must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "stop")}}))
			}
			err := c.observe(ctx, sub)
			if tc == "temporary" {
				if err == nil {
					t.Fatal("lost transient error")
				}
				must(t, c.update(ctx, first, func(x *change) error {
					if !x.s.active() || x.s.Pending == nil {
						t.Fatal("detached a live run")
					}
					return nil
				}))
				return
			}
			must(t, err)
			if tc == "cancelling" {
				must(t, c.update(ctx, first, func(x *change) error {
					if x.s.Cancel == nil || !x.s.active() {
						t.Fatal("dropped cancellation")
					}
					return nil
				}))
				return
			}
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if x.s.active() || p == nil || p.Op.SessionID != uuid.Nil || p.Request.Messages[0].Input.ID != 2 || len(x.s.History) != 1 {
					t.Fatal("new work blocked or original task replayed")
				}
				return nil
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent || (<-b.sent).Text != c.messages.Text("status_unavailable") {
				t.Fatal("missing status warning")
			}
		})
	}
}

func TestMissingSessionDuringClarification(t *testing.T) {
	for _, tc := range []string{"stream-first", "post-first", "retry", "accepted"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			started, release := make(chan struct{}), make(chan struct{})
			var firstKey atomic.Value
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/messages") {
					key := r.Header.Get("Idempotency-Key")
					if firstKey.CompareAndSwap(nil, key) {
						close(started)
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
						if tc == "retry" {
							w.WriteHeader(503)
							return
						}
					} else if tc != "retry" || key == "" || key != firstKey.Load() {
						t.Error("unexpected or non-idempotent retry")
					}
					if tc == "accepted" {
						w.WriteHeader(202)
						_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
						return
					}
				}
				w.WriteHeader(404)
				_, _ = fmt.Fprint(w, `{"error":{"code":"session_not_found"}}`)
			})
			sub := runningTask(t, c, sid, rid, event(2, 2, "more"), event(3, 1, "later"))
			must(t, c.step(ctx, first))
			done := make(chan error, 1)
			go func() { done <- c.step(ctx, first) }()
			func() {
				defer close(release)
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("clarification did not start")
				}
				if tc != "post-first" {
					must(t, c.observe(ctx, sub))
				}
			}()
			must(t, <-done)
			if tc == "post-first" {
				must(t, c.observe(ctx, sub))
			}
			must(t, c.recover(ctx))
			if tc == "retry" || tc == "accepted" {
				must(t, c.step(ctx, first))
			}
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || p.Op.SessionID != uuid.Nil || len(x.s.Follow) != 0 {
					t.Fatal("blocked next session")
				}
				if tc == "accepted" {
					if p.Request.Messages[0].Input.ID != 3 || len(x.s.Queue) != 0 {
						t.Fatal("replayed accepted clarification")
					}
				} else if p.Request.Messages[0].Input.ID != 2 || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 3 {
					t.Fatal("lost, duplicated or reordered clarification")
				}
				return nil
			}))
		})
	}
}

func TestReloadInFlightClarification(t *testing.T) {
	for _, tc := range []string{"stream", "history", "history-retry", "history-slow", "rejected", "accepted-rejected", "accepted-delivered", "revoked"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			var posts, lookups atomic.Int32
			var postedKey atomic.Value
			history := strings.HasPrefix(tc, "history")
			accepted := strings.HasPrefix(tc, "accepted-")
			var key string
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/messages"):
					postedKey.Store(r.Header.Get("Idempotency-Key"))
					if posts.Add(1) != 1 {
						t.Error("reposted the clarification")
					}
					w.WriteHeader(http.StatusAccepted)
					if accepted {
						_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
					}
				case history && r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/history"):
					if r.URL.Query().Get("message_external_key") != postedKey.Load() || r.URL.Query().Get("run_id") != rid.String() {
						t.Error("lookup did not use the original clarification identity")
					}
					if lookups.Add(1) == 1 && tc == "history-retry" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if tc == "history-slow" {
						// A valid receipt can arrive after the two-second /stop deadline.
						select {
						case <-time.After(2200 * time.Millisecond):
						case <-r.Context().Done():
							return
						}
					}
					_, _ = fmt.Fprintf(w, `{"items":[{"type":"message","message":{"id":%q,"session_id":%q,"run_id":%q,"role":"user","delivery_status":"delivered","external_key":%q}}],"next_cursor":null}`, mid.String(), sid.String(), rid.String(), r.URL.Query().Get("message_external_key"))
				default:
					t.Error("unexpected request", r.URL.Path)
					w.WriteHeader(http.StatusForbidden)
				}
			})
			sub := runningTask(t, c, sid, rid, event(2, 2, "clarification"), event(3, 1, "next"))
			for range 2 {
				must(t, c.step(ctx, first))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if accepted {
					if x.s.Pending != nil || len(x.s.Follow) != 1 || x.s.Follow[0].MessageID != mid {
						t.Fatal("expected an acknowledged clarification")
					}
					key = x.s.Follow[0].Op.Key.String()
					return nil
				}
				if x.s.Pending == nil || x.s.Pending.Unsent {
					t.Fatal("expected an unconfirmed POST")
				}
				key = x.s.Pending.Op.Key.String()
				return nil
			}))
			c.Routes = loadRoutes(t, `revision: "1"`, `revision: "2"`)
			if tc == "revoked" {
				c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]", `revision: "1"`, `revision: "2"`)
			}
			must(t, c.recover(ctx))
			if !history {
				m := api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.User, ExternalKey: &key, DeliveryStatus: new(api.MessageDeliveryStatusDelivered)}
				if tc == "rejected" || tc == "accepted-rejected" {
					m.DeliveryStatus = new(api.MessageDeliveryStatusRejected)
					m.Error = &api.Error{Code: "run_finished_before_delivery"}
				}
				must(t, c.applyEvent(ctx, sub, orpheus.Update{Sequence: 1, Value: api.MessageEvent{Data: m}}))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "done"}})
			}))
			sent, err := c.dispatch(ctx)
			must(t, err)
			if !sent {
				t.Fatal("missing answer")
			}
			must(t, c.recover(ctx))
			if tc == "history-retry" {
				must(t, c.step(ctx, first))
				var due time.Time
				must(t, c.update(ctx, first, func(x *change) error {
					if len(x.s.Follow) != 1 || x.s.Follow[0].Op.Key.String() != key || x.s.Pending != nil || len(x.s.Queue) != 1 {
						t.Fatal("lost the receipt lookup or advanced the queue on HTTP 503")
					}
					if x.due == nil || !x.due.After(time.Now()) {
						t.Fatal("receipt retry has no backoff")
					}
					due = *x.due
					return nil
				}))
				must(t, c.recover(ctx))
				must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{event(4, 1, "later")}}))
				must(t, c.update(ctx, first, func(x *change) error {
					if x.due == nil || !x.due.Equal(due) || len(x.s.Queue) != 2 {
						t.Fatal("restart or new input bypassed the receipt backoff")
					}
					return nil
				}))
			}
			if tc != "revoked" {
				must(t, c.step(ctx, first))
			}
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if posts.Load() != 1 || len(x.s.Follow) != 0 || p == nil || p.Request.Messages[0].Input.ID != 3 || p.Op.SessionID != uuid.Nil {
					t.Fatal("expected only the new request in a replacement session")
				}
				var req api.CreateSession
				must(t, json.Unmarshal(p.Op.Body, &req))
				if tc == "history-slow" && lookups.Load() != 1 {
					t.Fatal("slow receipt required more than one lookup")
				}
				if tc == "history-retry" && (lookups.Load() != 2 || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 4) {
					t.Fatal("expected only the receipt lookup to be retried")
				}
				if tc == "stream" || tc == "accepted-delivered" || history {
					if len(req.Messages) != 4 || !strings.Contains(req.Messages[1].Text, "clarification") {
						t.Fatal("missing delivered clarification in restored history")
					}
				} else if len(req.Messages) != 3 || strings.Contains(string(p.Op.Body), "clarification") {
					t.Fatal("wrong clarification history", req.Messages)
				}
				return nil
			}))
		})
	}
}

func TestDeliveryBeforeClarificationResponse(t *testing.T) {
	for _, tc := range []string{"accepted", "stop-before-delivery", "stop-after-delivery"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			started, release := make(chan string, 1), make(chan struct{})
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/messages") {
					t.Error("unexpected lookup", r.URL.Path)
					w.WriteHeader(403)
					return
				}
				started <- r.Header.Get("Idempotency-Key")
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				w.WriteHeader(202)
				_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
			})
			sub := runningTask(t, c, sid, rid, event(2, 2, "clarification"))
			must(t, c.step(ctx, first))
			done := make(chan error, 1)
			go func() { done <- c.step(ctx, first) }()
			func() {
				defer close(release)
				var key string
				select {
				case key = <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("missing clarification")
				}
				stop := func() {
					must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "stop")}}))
				}
				deliver := func(seq int64, id uuid.UUID, k string) {
					m := api.Message{SessionID: sid, RunID: rid, ID: id, Role: api.User, ExternalKey: &k, DeliveryStatus: new(api.MessageDeliveryStatusDelivered)}
					must(t, c.applyEvent(ctx, sub, orpheus.Update{Sequence: seq, Value: api.MessageEvent{Data: m}}))
				}
				if tc == "stop-before-delivery" {
					stop()
				}
				deliver(1, uuid.New(), uuid.NewString())
				deliver(2, mid, key)
				if tc == "stop-after-delivery" {
					stop()
				}
			}()
			must(t, <-done)
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Pending != nil || len(x.s.Follow) != 1 || x.s.Follow[0].Delivery != api.MessageDeliveryStatusDelivered || x.s.Follow[0].MessageID != mid || x.s.Cursor != 2 {
					t.Fatal("lost or mismatched delivery")
				}
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "done"}})
			}))
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				if len(x.s.Follow) != 0 || len(x.s.History) != 2 || x.s.History[1].ID != 2 || x.s.hasWork() {
					t.Fatal("delivery did not survive restart")
				}
				return nil
			}))
		})
	}
}

func TestRejectedClarificationFromStream(t *testing.T) {
	for _, tc := range []string{"accepted", "before-response", "withdrawn", "another-error", "already-transferred"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			c, _ := fixture(t, nil) // A conclusive receipt must not require another history lookup.
			sub := runningTask(t, c, sid, rid, event(2, 2, "clarification"), event(3, 1, "later"))
			must(t, c.step(ctx, first))
			var key string
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				key = p.Op.Key.String()
				p.Request.Transferred = tc == "already-transferred"
				p.Unsent = false
				if tc != "before-response" {
					x.s.accept(p, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
				}
				return nil
			}))
			code := "run_finished_before_delivery"
			if tc == "another-error" {
				code = "other"
			}
			m := api.Message{ID: mid, SessionID: sid, RunID: rid, ExternalKey: &key, Role: api.User,
				DeliveryStatus: new(api.MessageDeliveryStatusRejected), Error: &api.Error{Code: code}}
			must(t, c.applyEvent(ctx, sub, orpheus.Update{Sequence: 1, Value: api.MessageEvent{Data: m}}))
			must(t, c.recover(ctx))
			if tc == "withdrawn" {
				must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{command(4, "stop")}}))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				return x.complete(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: "done"}})
			}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				s := &x.s
				if s.Pending != nil || len(s.Follow) != 0 || len(s.History) != 1 {
					t.Fatal("unresolved or remembered rejected input")
				}
				switch tc {
				case "accepted", "before-response":
					if len(s.Queue) != 2 || !s.Queue[0].Transferred || s.Queue[0].Messages[0].Input.ID != 2 || s.Queue[1].Messages[0].Input.ID != 3 {
						t.Fatal("clarification lost, duplicated or out of order")
					}
				case "withdrawn":
					if len(s.Queue) != 0 {
						t.Fatal("restored a stopped clarification")
					}
				default:
					if len(s.Queue) != 1 || s.Queue[0].Messages[0].Input.ID != 3 {
						t.Fatal("unsafe transfer")
					}
				}
				return nil
			}))
		})
	}
}

func TestUsageAfterDisconnect(t *testing.T) {
	ctx := t.Context()
	sid, rid, next := uuid.New(), uuid.New(), uuid.New()
	var resumed atomic.Bool
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/events/stream") {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(seq int, run uuid.UUID, tokens int64, answer string) {
			data := api.Run{ID: run, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{Text: answer}, Usage: api.Usage{TotalTokens: tokens}}
			body, _ := json.Marshal(api.RunEvent{Type: "run.updated", SessionID: sid, ID: fmt.Sprint(seq), Data: data})
			_, _ = fmt.Fprintf(w, "id: %d\nevent: run.updated\ndata: %s\n\n", seq, body)
		}
		switch r.URL.Query().Get("after") {
		case "0":
			send(1, rid, 20, "first answer")
		case "1":
			if !resumed.Swap(true) {
				return // The immediate reconnect fails too.
			}
			send(2, rid, 1846, "first answer")
			send(3, rid, 1846, "first answer")
			send(4, next, 100, "second answer")
			_, _ = fmt.Fprint(w, ": keep-alive\n\n")
		default:
			t.Error("unexpected cursor", r.URL.Query().Get("after"))
		}
	})
	sub := runningTask(t, c, sid, rid, event(2, 1, "next"))
	must(t, c.observe(ctx, sub))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: next, MessageID: uuid.New()})
		return nil
	}))
	readRun(t, c)
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "status")}}))
	for _, want := range []string{"first answer", "second answer", "1946 / 100000000"} {
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || !strings.Contains((<-b.sent).Text, want) {
			t.Fatal("expected", want)
		}
	}
	if sent, err := c.dispatch(ctx); err != nil || sent {
		t.Fatal("duplicate completion", err)
	}
}

func TestUsageRecoveredBeforeNextRequest(t *testing.T) {
	ctx := t.Context()
	sid, rid := uuid.New(), uuid.New()
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/events/stream") {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		seq := 1
		run := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted}
		if r.URL.Query().Get("after") == "1" {
			seq = 2
			run.Usage.TotalTokens = 1846
		} else {
			run.FinalMessage = &api.Message{Text: "done"}
		}
		data, _ := json.Marshal(api.RunEvent{Type: "run.updated", SessionID: sid, ID: fmt.Sprint(seq), Data: run})
		_, _ = fmt.Fprintf(w, "id: %d\nevent: run.updated\ndata: %s\n\n", seq, data)
	})
	sub := runningTask(t, c, sid, rid)
	must(t, c.observe(ctx, sub))
	must(t, c.recover(ctx))
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "status")}}))
	for _, want := range []string{"done", "1846 / 100000000"} {
		sent, err := c.dispatch(ctx)
		must(t, err)
		if !sent || !strings.Contains((<-b.sent).Text, want) {
			t.Fatal("expected", want)
		}
	}
}

func TestAnswerPartsSurviveRestart(t *testing.T) {
	ctx := t.Context()
	c, b := fixture(t, nil)
	sid, rid := uuid.New(), uuid.New()
	sub := runningTask(t, c, sid, rid)
	one, two := uuid.New(), uuid.New()
	send := func(seq int64, id uuid.UUID, index int, text string) {
		t.Helper()
		m := api.Message{ID: id, SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Answer), Text: text, Position: &api.Position{ItemIndex: index}}
		must(t, c.applyEvent(ctx, sub, orpheus.Update{Sequence: seq, Value: api.MessageEvent{Data: m}}))
	}
	send(1, two, 3, "second")
	send(2, one, 1, "draft")
	must(t, c.recover(ctx))
	send(3, one, 1, "first")
	send(4, one, 1, "first")
	must(t, c.update(ctx, first, func(x *change) error {
		return x.complete(api.Run{SessionID: sid, ID: rid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{ID: two, Text: "second updated"}})
	}))
	must(t, c.recover(ctx))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent {
		t.Fatal("missing answer")
	}
	const want = "first\n\nsecond updated"
	if got := <-b.sent; got.Text != want || got.ReplyID != 1 {
		t.Fatalf("unexpected answer %q", got.Text)
	}
	if sent, err = c.dispatch(ctx); err != nil || sent {
		t.Fatal("duplicate completion", err)
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if len(x.s.History) != 2 || x.s.History[1].Text != want {
			t.Fatal("missing answer in history", x.s.History)
		}
		return nil
	}))
}

func TestClarificationReceiptAfterTerminalEvent(t *testing.T) {
	for _, tc := range []string{"rejected", "delivered", "reconnected", "snapshot", "snapshot-disconnect", "withdrawn", "rollback", "rollback-on-reconnect"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			job := api.Run{SessionID: sid, ID: rid, Status: api.RunStatusCompleted, FinalMessage: &api.Message{ID: uuid.New(), Text: "done"}}
			rollback := strings.HasPrefix(tc, "rollback")
			var streams atomic.Int32
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/history") {
					t.Error("unnecessary history lookup")
					w.WriteHeader(403)
					return
				}
				if !strings.HasSuffix(r.URL.Path, "/events/stream") {
					if tc == "snapshot" || tc == "snapshot-disconnect" || tc == "rollback-on-reconnect" {
						_ = json.NewEncoder(w).Encode(job)
					} else {
						w.WriteHeader(503)
					}
					return
				}
				if rollback && r.URL.Query().Get("after") != "0" {
					t.Error("advanced past an uncommitted event", r.URL)
					w.WriteHeader(503)
					return
				}
				if tc == "rollback-on-reconnect" && streams.Add(1) == 1 {
					w.WriteHeader(503)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				send := func(seq int, kind string, data any) {
					frame, _ := json.Marshal(map[string]any{"id": fmt.Sprint(seq), "type": kind, "session_id": sid, "data": data})
					_, _ = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", seq, kind, frame)
				}
				if r.URL.Query().Get("after") == "0" {
					send(1, "run.updated", job)
					if tc == "reconnected" || tc == "snapshot-disconnect" {
						return
					}
				}
				msg := api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.User, DeliveryStatus: new(api.MessageDeliveryStatusRejected), Error: &api.Error{Code: "run_finished_before_delivery"}}
				if tc == "delivered" {
					msg.DeliveryStatus = new(api.MessageDeliveryStatusDelivered)
					msg.Error = nil
				}
				send(2, "message.updated", msg)
				end := job
				end.Usage.TotalTokens = 42
				send(3, "run.updated", end)
				_, _ = fmt.Fprint(w, ": keep-alive\n\n")
			})
			sub := runningTask(t, c, sid, rid, event(2, 2, "clarification"))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
				if tc == "withdrawn" {
					x.s.stop(false)
				}
				return nil
			}))
			if rollback {
				_, err := c.DB.Exec(ctx, "ALTER TABLE b24_outbox ADD CONSTRAINT unavailable CHECK (kind <> 'answer')")
				must(t, err)
				if err = c.observe(ctx, sub); err == nil {
					t.Fatal("ignored failed answer transaction")
				}
				_, err = c.DB.Exec(ctx, "ALTER TABLE b24_outbox DROP CONSTRAINT unavailable")
				must(t, err)
				must(t, c.recover(ctx))
				must(t, c.update(ctx, first, func(x *change) error {
					if !x.s.active() || x.s.Cursor != 0 || len(x.s.Follow) != 1 || x.s.Follow[0].Delivery != "" {
						t.Fatal("partially committed completion")
					}
					return nil
				}))
			}
			readRun(t, c)
			must(t, c.recover(ctx))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				s := &x.s
				if s.active() || len(s.Follow) != 0 || s.Tokens != 42 {
					t.Fatal("incomplete reconciliation")
				}
				if tc == "withdrawn" || tc == "delivered" {
					if len(s.Queue) != 0 || (len(s.History) == 2) != (tc == "delivered") {
						t.Fatal("wrong delivery state")
					}
				} else if len(s.Queue) != 1 || !s.Queue[0].Transferred || s.Queue[0].Messages[0].Input.ID != 2 {
					t.Fatal("lost late rejection")
				}
				return nil
			}))
			ok, err := c.dispatch(ctx)
			must(t, err)
			if !ok || (<-b.sent).Text != "done" {
				t.Fatal("missing answer")
			}
			if ok, err = c.dispatch(ctx); err != nil || ok {
				t.Fatal("unexpected reply", err)
			}
		})
	}
}

func TestResumeBeforeCompletion(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cut           int
		rest, restart bool
	}{
		{"before first answer", 0, false, false},
		{"after first answer", 1, false, false},
		{"after second answer", 2, false, false},
		{"REST replay", 1, true, false},
		{"REST receipt after completion", 4, true, false},
		{"restart after two disconnects", 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			var events []json.RawMessage
			add := func(kind string, data any) {
				frame, err := json.Marshal(map[string]any{"id": fmt.Sprint(len(events) + 1), "type": kind, "session_id": sid, "data": data})
				must(t, err)
				events = append(events, frame)
			}
			var part api.Message
			for i, text := range []string{"A", "B", "C"} {
				part = api.Message{ID: uuid.New(), SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Answer), Text: text, Position: &api.Position{ItemIndex: i + 1}}
				add("message.updated", part)
			}
			job := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &part, Usage: api.Usage{TotalTokens: 42}}
			add("run.updated", job)
			add("message.updated", api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.User, DeliveryStatus: new(api.MessageDeliveryStatusRejected), Error: &api.Error{Code: "run_finished_before_delivery"}})
			var calls atomic.Int32
			c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				after := r.URL.Query().Get("after")
				switch {
				case strings.HasSuffix(r.URL.Path, "/runs/"+rid.String()):
					_ = json.NewEncoder(w).Encode(job)
				case strings.HasSuffix(r.URL.Path, "/events/stream"):
					attempt := calls.Add(1)
					if attempt > 1 && after != fmt.Sprint(tc.cut) {
						t.Error("wrong resume cursor", after)
					}
					if attempt == 1 && tc.cut == 0 || attempt == 2 && tc.rest {
						w.WriteHeader(503)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					for i, raw := range events {
						if attempt == 1 && i == tc.cut {
							_, _ = fmt.Fprint(w, "data: {")
							return
						}
						_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", i+1, raw)
					}
					_, _ = fmt.Fprint(w, ": keep-alive\n\n")
				case strings.HasSuffix(r.URL.Path, "/events") && tc.rest:
					if after != fmt.Sprint(tc.cut) {
						t.Error("wrong REST cursor", after)
					}
					if tc.restart {
						w.WriteHeader(503)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"items": events[tc.cut:], "has_more": false, "next_cursor": "5"})
				default:
					t.Error("unexpected request", r.URL.Path)
					w.WriteHeader(403)
				}
			})
			sub := runningTask(t, c, sid, rid, event(2, 2, "clarification"))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.accept(x.s.Pending, api.Accepted{SessionID: sid, RunID: rid, MessageID: mid})
				return nil
			}))
			if tc.restart {
				if err := c.observe(ctx, sub); err == nil {
					t.Fatal("expected interrupted recovery")
				}
				if sent, err := c.dispatch(ctx); err != nil || sent {
					t.Fatal("published incomplete reply", err)
				}
				must(t, c.recover(ctx))
			}
			readRun(t, c)
			must(t, c.recover(ctx))
			sent, err := c.dispatch(ctx)
			must(t, err)
			const want = "A\n\nB\n\nC"
			if !sent || (<-b.sent).Text != want {
				t.Fatal("missing or incomplete answer")
			}
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				s := x.s
				if s.active() || s.Tokens != 42 || len(s.History) != 2 || s.History[1].Text != want {
					t.Fatal("lost answer or usage")
				}
				if len(s.Follow) != 0 || len(s.Queue) != 1 || !s.Queue[0].Transferred {
					t.Fatal("lost or duplicated clarification")
				}
				return nil
			}))
			if sent, err = c.dispatch(ctx); err != nil || sent {
				t.Fatal("duplicate completion", err)
			}
		})
	}
}

type notifyingBot struct {
	*fakeBot
	calls atomic.Int32
}

func (b *notifyingBot) Notify(_ context.Context, _ string) { b.calls.Add(1) }

func TestIndicatorSurvivesStreamReconnectAndReload(t *testing.T) {
	sid, rid := uuid.New(), uuid.New()
	var streams atomic.Int32
	connected := make(chan struct{}, 2)
	c, b := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/events/stream") {
			if streams.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			connected <- struct{}{}
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusRunning})
	})
	bot := &notifyingBot{fakeBot: b}
	c.Bot = bot
	runningTask(t, c, sid, rid)
	watch := func(c *Connector) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.streams(ctx) }()
		select {
		case <-connected:
		case <-ctx.Done():
			t.Fatal("no stream connection")
		}
		select {
		case <-done:
			t.Fatal("reader exited before cancellation")
		case <-time.After(100 * time.Millisecond):
		}
		cancel()
		<-done
		if n := bot.calls.Load(); n != 1 {
			t.Fatalf("got %d notifications for one run within 20 seconds", n)
		}
	}
	watch(c)
	reloaded := New(c.DB, c.Core, &bitrix24.Client{ID: 42, Portal: "test.invalid"}, loadRoutes(t), c.messages)
	reloaded.Bot = bot
	must(t, reloaded.recover(t.Context()))
	watch(reloaded)
}
