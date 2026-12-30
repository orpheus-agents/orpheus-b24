package localize

import (
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"
)

func TestCatalogs(t *testing.T) {
	var base map[string]string
	for _, lang := range []string{"en", "ru"} {
		t.Setenv("B24_LANGUAGE", lang)
		c, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := files.ReadFile(lang + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var catalog map[string]string
		if err = json.Unmarshal(raw, &catalog); err != nil {
			t.Fatal(err)
		}
		if base == nil {
			base = catalog
		}
		if !maps.EqualFunc(base, catalog, func(x, y string) bool { return x != "" && y != "" }) {
			t.Fatal("missing or empty translation", lang)
		}
		sample := Data{UserID: 127, Chat: "chat13", Profile: "demo", Status: c.Text("running"), Tokens: 59, Limit: 100, Code: "invalid", Answer: "Текст {{.UserID}} 🤖"}
		for k := range catalog {
			text := c.Format(k, sample)
			if text == "" || strings.Contains(text, "<no value>") {
				t.Fatal(k, text)
			}
		}
		for _, k := range []string{"budget", "timeout"} {
			if !strings.HasSuffix(c.Format(k, sample), sample.Answer) || strings.Contains(c.Text(k), "\n") {
				t.Fatal(k)
			}
		}
		for _, code := range []string{"validation_error", "unknown_profile", "unknown_template", "unknown_service", "unauthorized", "credentials_unavailable", "context_lost", "sandbox_lost", "sandbox_provision_timeout", "environment_unavailable", "hook_timeout", "hook_failed", "harness_failed"} {
			got := c.Failure("failed", code)
			if !strings.Contains(got, code) || got == c.Format("failed", Data{Code: code}) {
				t.Fatal(lang, code, got)
			}
		}
		if c.Failure("failed", "") != c.Text("failed") || c.Failure("rejected", "other") != c.Format("rejected", Data{Code: "other"}) {
			t.Fatal("unexpected fallback", lang)
		}
		if !strings.Contains(c.Format("status", sample), "59 / 100") || strings.Contains(c.Format("status", Data{Status: c.Text("idle")}), "\n") {
			t.Fatal("usage visibility")
		}
		if !strings.Contains(c.Format("show_ids", sample), "127") || !strings.Contains(c.Format("show_ids", sample), "chat13") {
			t.Fatal("show_ids")
		}
	}
}
func TestLanguage(t *testing.T) {
	for _, lang := range []string{"", "de", "../../other"} {
		t.Setenv("B24_LANGUAGE", lang)
		if _, err := Load(); err == nil {
			t.Errorf("accepted %q", lang)
		}
	}
	if err := os.Unsetenv("B24_LANGUAGE"); err != nil {
		t.Fatal(err)
	}
	c, err := Load()
	if err != nil || c.Text("idle") != "No active task." {
		t.Fatal(err)
	}
}
