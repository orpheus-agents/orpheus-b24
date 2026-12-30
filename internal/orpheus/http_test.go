package orpheus

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/orpheus-agents/orpheus/client"
)

func mockCore(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := New(server.URL+"/gateway", "local")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestAPIKeyValidation(t *testing.T) {
	for _, key := range []string{"", " ", "probe\n", "probe\r", "pro\tbe", "probe\x00", "probe\x1f", "probe\x7f"} {
		_, err := New("https://core.invalid", key)
		if err == nil || !strings.Contains(err.Error(), "ORPHEUS_API_KEY") || strings.Contains(err.Error(), "probe") {
			t.Errorf("expected a safe API key error for %q, got %v", key, err)
		}
	}
}

func TestLookupBeforeCancellation(t *testing.T) {
	op := Operation{Namespace: "bitrix24/support", ExternalKey: "test.invalid/42/support/chat7/0", Key: uuid.New()}
	fp := op.Key.String()
	run := api.Run{ID: uuid.New(), SessionID: uuid.New(), Status: api.RunStatusRunning, InputFingerprint: &fp}
	raw, _ := json.Marshal(run)
	item := string(raw)
	for name, reply := range map[string]string{
		"exact":     `{"items":[` + item + `],"next_cursor":null}`,
		"absent":    `{"items":[],"next_cursor":null}`,
		"ambiguous": `{"items":[` + item + "," + item + `],"next_cursor":null}`,
		"wrong-key": strings.Replace(`{"items":[`+item+`],"next_cursor":null}`, fp, uuid.NewString(), 1),
		"truncated": `{"items":[]}`,
		"more":      `{"items":[],"next_cursor":"more"}`,
	} {
		t.Run(name, func(t *testing.T) {
			c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.URL.Path != "/gateway/api/v1/runs" || q.Get("namespace") != op.Namespace || q.Get("external_key") != op.ExternalKey || q.Get("input_fingerprint") != fp || r.Header.Get("Authorization") != "Bearer local" {
					t.Error("wrong run filter")
				}
				_, _ = io.WriteString(w, reply)
			})
			got, err := c.FindRun(t.Context(), op)
			switch name {
			case "exact":
				if err != nil || got == nil || got.ID != run.ID {
					t.Fatal(got, err)
				}
			case "absent":
				if err != nil || got != nil {
					t.Fatal(got, err)
				}
			default:
				if err == nil || got != nil {
					t.Fatal("unsafe run selection")
				}
			}
		})
	}
}

func TestJobIdentityAndRedirect(t *testing.T) {
	op := Operation{Key: uuid.New(), SessionID: uuid.New(), RunID: uuid.New(), Body: []byte(`{"messages":[{"text":"question"}]}`)}
	c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/messages"):
			if r.Header.Get("Idempotency-Key") != op.Key.String() {
				t.Error("missing key")
			}
			w.WriteHeader(202)
			_ = json.NewEncoder(w).Encode(api.Accepted{SessionID: op.SessionID, RunID: uuid.New(), MessageID: uuid.New()})
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
		default:
			t.Error("followed redirect")
		}
	})
	if _, err := c.Submit(t.Context(), op); err == nil {
		t.Fatal("accepted a different run")
	}
	_, err := c.Cancel(t.Context(), op.SessionID, op.RunID)
	var problem *Error
	if !errors.As(err, &problem) || problem.Status != http.StatusTemporaryRedirect {
		t.Fatal(err)
	}
}

func TestSubscriptionResume(t *testing.T) {
	sid, rid := uuid.New(), uuid.New()
	c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("after") != "11" || r.Header.Get("Accept") != "text/event-stream" {
			t.Error("wrong stream request")
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = io.WriteString(w, ": heartbeat\r\n\r\n")
		for _, n := range []int{11, 12, 12, 13} {
			event := api.RunEvent{SessionID: sid, ID: fmt.Sprint(n), Type: "run.updated", Data: api.Run{ID: rid, SessionID: sid, Status: api.RunStatusRunning}}
			payload, _ := json.Marshal(event)
			_, _ = fmt.Fprintf(w, "id:%d\r\nevent: run.updated\r\ndata: %s\r\n\r\n", n, payload)
		}
		_, _ = io.WriteString(w, "id: 14\ndata: {")
	})
	var ids []int64
	err := c.Follow(t.Context(), sid, 11, func(update Update) error {
		ids = append(ids, update.Sequence)
		if update.Value.(api.RunEvent).Data.ID != rid {
			t.Fatal("event for wrong run")
		}
		return nil
	}, nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) || fmt.Sprint(ids) != "[12 13]" {
		t.Fatal(ids, err)
	}
}

func TestFrameBoundaries(t *testing.T) {
	sid := uuid.New()
	line := strings.Repeat("x", 70000)
	text := fmt.Sprintf("event: message.updated\nid: 55\ndata: {\"id\":\"55\",\"session_id\":%q,\ndata: \"type\":\"message.updated\",\"data\":{\"session_id\":%q,\"run_id\":%q,\"id\":%q,\"text\":%q,\"role\":\"assistant\"}}\n\n", sid.String(), sid.String(), uuid.NewString(), uuid.NewString(), line)
	f, err := readFrame(bufio.NewReaderSize(strings.NewReader(text), 128))
	if err != nil {
		t.Fatal(err)
	}
	u, err := f.decode(sid)
	if err != nil || u.Value.(api.MessageEvent).Data.Text != line {
		t.Fatal("lost part of long answer", err)
	}
	if _, err = f.decode(uuid.New()); err == nil {
		t.Fatal("foreign session")
	}
	for _, bad := range []string{"54", "-1", "1.5", "", strings.Repeat("9", 20)} {
		f.id = bad
		if _, err = f.decode(sid); err == nil {
			t.Fatal("bad cursor", bad)
		}
	}
}

func TestCloseStream(t *testing.T) {
	connected := make(chan struct{})
	c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": heartbeat\n\n")
		w.(http.Flusher).Flush()
		close(connected)
		<-r.Context().Done()
	})
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	go func() {
		select {
		case <-connected:
			stop()
		case <-ctx.Done():
		}
	}()
	if err := c.Follow(ctx, uuid.New(), 0, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCoreKeepsTrackOfDrainedEvents(t *testing.T) {
	c := mockCore(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": comment\n\n: keep-alive\r\n\r\n")
	})
	calls := 0
	err := c.Follow(t.Context(), uuid.New(), 0, nil, func() error { calls++; return nil })
	if !errors.Is(err, io.ErrUnexpectedEOF) || calls != 1 {
		t.Fatal(calls, err)
	}
}

func TestRejected(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, &Error{Status: 503}, &Error{Status: 408}, &Error{Status: 429}, &Error{Status: 409, Code: "session_busy"}} {
		if Rejected(err) {
			t.Errorf("temporary failure %v", err)
		}
	}
	for _, code := range []int{400, 401, 403, 404, 422} {
		if !Rejected(fmt.Errorf("checking: %w", &Error{Status: code})) {
			t.Error(code)
		}
	}
}

func TestReplaySessionPages(t *testing.T) {
	sid, rid := uuid.New(), uuid.New()
	c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/gateway/api/v1/sessions/"+sid.String()+"/events" || r.Method != "GET" {
			t.Error("wrong event endpoint")
		}
		after := r.URL.Query().Get("after")
		var seq string
		switch after {
		case "4":
			seq = "5"
		case "5":
			seq = "6"
		default:
			t.Error("wrong cursor", after)
			w.WriteHeader(400)
			return
		}
		item := api.RunEvent{Type: "run.updated", ID: seq, SessionID: sid, Data: api.Run{ID: rid, SessionID: sid, Status: api.RunStatusRunning}}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []api.RunEvent{item}, "next_cursor": seq, "has_more": seq == "5"})
	})
	var got []int64
	if err := c.Replay(t.Context(), sid, 4, func(u Update) error { got = append(got, u.Sequence); return nil }); err != nil || fmt.Sprint(got) != "[5 6]" {
		t.Fatal(got, err)
	}
	for _, bad := range []string{`{"items":[],"next_cursor":"4","has_more":true}`, `{"items":[],"next_cursor":"9"}`, `{"items":[{}],"next_cursor":"5"}`} {
		invalid := mockCore(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(w, bad) })
		if err := invalid.Replay(t.Context(), sid, 4, func(Update) error { t.Fatal("invalid event"); return nil }); err == nil {
			t.Fatal("accepted invalid page", bad)
		}
	}
}
