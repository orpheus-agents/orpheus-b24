package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/connector"
)

func TestReloadKeepsBotConnections(t *testing.T) {
	a := &config.Routes{Bot: config.Bot{ID: 1, Type: "bot", WebhookEnv: "PORTAL", TokenEnv: "A"}}
	b := &config.Routes{Bot: config.Bot{ID: 2, Type: "bot", WebhookEnv: "PORTAL", TokenEnv: "B"}}
	bots := []*connector.Connector{{Routes: a}, {Routes: b}}
	updated := &config.Routes{Bot: a.Bot, ByID: map[string]*config.Workflow{"extra": {ID: "extra"}}}
	next, err := matchRoutes(bots, []*config.Routes{b, updated})
	if err != nil || len(next) != 2 || next[0] != updated || next[1] != b {
		t.Fatal("workflow order changed the bot assignment", err)
	}
	for name, groups := range map[string][]*config.Routes{
		"add":    {a, b, {Bot: config.Bot{ID: 3}}},
		"remove": {a},
		"swap":   {b, {Bot: config.Bot{ID: 3}}},
		"token":  {a, {Bot: config.Bot{ID: 2, Type: "bot", WebhookEnv: "PORTAL", TokenEnv: "OTHER"}}},
		"portal": {a, {Bot: config.Bot{ID: 2, Type: "bot", WebhookEnv: "OTHER", TokenEnv: "B"}}},
		"type":   {a, {Bot: config.Bot{ID: 2, Type: "supervisor", WebhookEnv: "PORTAL", TokenEnv: "B"}}},
	} {
		if _, err := matchRoutes(bots, groups); err == nil {
			t.Errorf("%s: accepted a different connection", name)
		}
	}
	if bots[0].Routes != a || bots[1].Routes != b {
		t.Fatal("preflight changed live routes")
	}
}

func TestHealthcheckUsesConfiguredListener(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			t.Errorf("path %q", r.URL.Path)
		}
	}))
	defer srv.Close()
	address := srv.Listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []string{address, ":" + port, "0.0.0.0:" + port} {
		t.Setenv("LISTEN_ADDR", a)
		if err := run(t.Context(), []string{"healthcheck"}); err != nil {
			t.Fatal(a, err)
		}
	}
}

func TestRetentionDays(t *testing.T) {
	for input, want := range map[string]int{"": 30, "0": 0, "7": 7, "-1": -1, "oops": -1, "36501": -1} {
		got, err := retentionDays(input)
		if (err != nil) != (want < 0) || err == nil && got != want {
			t.Errorf("%q: %d %v", input, got, err)
		}
	}
}

func TestMigrationArguments(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	for _, args := range [][]string{{"migrate"}, {"migrate", "reset"}, {"migrate", "down", "all"}, {"serve", "down"}} {
		if err := run(t.Context(), args); err == nil || err.Error() == "DATABASE_URL is required" {
			t.Fatalf("expected usage error for %q, got %v", args, err)
		}
	}
	for _, direction := range []string{"up", "down"} {
		if err := run(t.Context(), []string{"migrate", direction}); err == nil || err.Error() != "DATABASE_URL is required" {
			t.Fatalf("migrate %s should require a database, got %v", direction, err)
		}
	}
}

func TestInvalidOrpheusKey(t *testing.T) {
	t.Setenv("WORKFLOWS_DIR", "../../workflows")
	t.Setenv("ORPHEUS_BASE_URL", "http://127.0.0.1:1")
	t.Setenv("B24_WEBHOOK_URL", "https://portal.invalid/rest/1/test/")
	t.Setenv("B24_BOT_TOKEN", "test")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("ORPHEUS_API_KEY", "")
	if err := run(t.Context(), []string{"check"}); err != nil {
		t.Fatalf("offline check requires credentials: %v", err)
	}
	t.Setenv("ORPHEUS_API_KEY", "probe\nkey")
	for _, action := range []string{"check", "validate", "serve"} {
		err := run(t.Context(), []string{action})
		if err == nil || !strings.Contains(err.Error(), "ORPHEUS_API_KEY") || strings.Contains(err.Error(), "probe") {
			t.Errorf("%s: expected a safe API key error, got %v", action, err)
		}
	}
}
