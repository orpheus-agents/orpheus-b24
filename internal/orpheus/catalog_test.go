package orpheus

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/config"
)

func TestCatalogBodyFailures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry bool
	}{
		{"timeout", true}, {"interrupted", true}, {"invalid", false}, {"oversized", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.name == "interrupted" {
					w.Header().Set("Content-Length", "2000")
				}
				_, _ = fmt.Fprint(w, `{"items":[`)
				switch tc.name {
				case "timeout":
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "oversized":
					_, _ = fmt.Fprint(w, strings.Repeat(" ", 1<<20))
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if tc.name == "timeout" {
				ctx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
			}
			retry, err := c.CheckWorkflows(ctx, &config.Routes{ByID: map[string]*config.Workflow{"a": {Profile: "default", Template: "linux"}}})
			if err == nil || retry != tc.retry {
				t.Fatal(retry, err)
			}
		})
	}
}

func TestCatalogSelection(t *testing.T) {
	const active = `{"name":"default","active":true,"account_active":true,"harness":"codex"}`
	const compatible = `{"name":"linux","active":true,"harnesses":["codex","opencode"]}`
	for _, tc := range []struct {
		name, profile, template string
		status                  int
		wantErr, retry          bool
	}{
		{"compatible", active, compatible, 200, false, false},
		{"inactive account", strings.Replace(active, "account_active\":true", "account_active\":false", 1), compatible, 200, true, false},
		{"missing template", active, "", 200, true, false},
		{"wrong harness", active, strings.Replace(compatible, `"codex",`, "", 1), 200, true, false},
		{"expired credentials", active, compatible, 401, true, false},
		{"unavailable", active, compatible, 503, true, true},
		{"malformed", active, `{"name":"linux","active":true}`, 200, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			c := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer local" || r.Method != "GET" {
					t.Error("credentials or method")
				}
				if r.URL.Path == "/gateway/api/v1/profiles" && r.URL.Query().Get("name") == "default" {
					hits.Add(1)
					if tc.status != 200 {
						http.Error(w, "private details", tc.status)
						return
					}
					_, _ = fmt.Fprintf(w, `{"items":[%s],"next_cursor":null,"prev_cursor":null}`, tc.profile)
					return
				}
				if r.URL.Path != "/gateway/api/v1/templates" || r.URL.Query().Get("name") != "linux" {
					t.Error("wrong template query")
				}
				_, _ = fmt.Fprintf(w, `{"items":[%s],"next_cursor":null,"prev_cursor":null}`, tc.template)
			})
			routes := &config.Routes{ByID: map[string]*config.Workflow{"a": {Profile: "default", Template: "linux"}, "b": {Profile: "default", Template: "linux"}}}
			for range 2 {
				retry, err := c.CheckWorkflows(t.Context(), routes)
				if retry != tc.retry || (err != nil) != tc.wantErr {
					t.Fatalf("retry=%v error=%v", retry, err)
				}
				if err != nil && (strings.Contains(err.Error(), "private details") || !strings.Contains(err.Error(), `"a"`) || !strings.Contains(err.Error(), `"b"`)) {
					t.Fatal(err)
				}
			}
			if hits.Load() != 2 {
				t.Fatal("expected one profile lookup per pass")
			}
		})
	}
}

func TestInvalidCatalogPort(t *testing.T) {
	for _, raw := range []string{"http://app:", "http://app:0", "http://app:65536", "https://[::1]:99999/gateway"} {
		if _, err := New(raw, "token"); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}

type timedCatalog struct {
	active, calls atomic.Int32
	delay         time.Duration
}

func (c *timedCatalog) Do(r *http.Request) (*http.Response, error) {
	if c.active.Add(1) > 4 {
		panic("too many parallel catalog requests")
	}
	defer c.active.Add(-1)
	c.calls.Add(1)
	select {
	case <-r.Context().Done():
		return nil, r.Context().Err()
	case <-time.After(c.delay):
	}
	item := fmt.Sprintf(`{"name":%q,"active":true,"account_active":true,"harness":"codex","harnesses":["codex"]}`, r.URL.Query().Get("name"))
	body := `{"items":[` + item + `],"next_cursor":null,"prev_cursor":null}`
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestCatalogPassDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New("http://app:8000", "test")
		if err != nil {
			t.Fatal(err)
		}
		transport := &timedCatalog{delay: 800 * time.Millisecond}
		c.api.Client = transport
		r := &config.Routes{ByID: make(map[string]*config.Workflow)}
		for i := range 19 {
			id := fmt.Sprintf("bot%d", i)
			r.ByID[id] = &config.Workflow{ID: id, Profile: "default", Template: id}
		}
		r.ByID["alias"] = r.ByID["bot0"]
		retry, err := c.CheckWorkflows(t.Context(), r)
		if retry || err != nil || transport.calls.Load() != 38 {
			t.Fatal(retry, err, transport.calls.Load())
		}
		transport.calls.Store(0)
		transport.delay = time.Minute
		start := time.Now()
		retry, err = c.CheckWorkflows(t.Context(), r)
		if !retry || err == nil || transport.calls.Load() != 4 || time.Since(start) != 30*time.Second {
			t.Fatal(retry, err, transport.calls.Load(), time.Since(start))
		}
	})
}

func TestCatalogChecksTags(t *testing.T) {
	client := mockCore(t, func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		if name == "unavailable" {
			_, _ = io.WriteString(w, `{"items":[],"next_cursor":null,"prev_cursor":null}`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"items":[{"name":%q,"active":true,"account_active":true,"harness":"codex","harnesses":["codex"]}],"next_cursor":null,"prev_cursor":null}`, name)
	})
	routes := &config.Routes{ByID: map[string]*config.Workflow{"a": {Profile: "default", Template: "linux", ProfileByTag: map[string]config.Target{"bad": {Profile: "unavailable", Template: "linux"}}}}}
	if retry, err := client.CheckWorkflows(t.Context(), routes); retry || err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatal("unchecked tag", err)
	}
}
