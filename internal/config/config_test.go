package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRoutes(t *testing.T) {
	b, e := os.ReadFile("../../workflows/assistant.md")
	if e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name+".md"), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("a", string(b))
	r, err := Load(dir)
	if err != nil || r.Resolve("3", 3) != nil {
		t.Fatal("empty list must deny")
	}
	s := strings.NewReplacer("allowed_user_ids: []", "allowed_user_ids: [3]", "allowed_chat_ids: []", "allowed_chat_ids: [8]").Replace(string(b))
	write("a", s)
	r, err = Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r.Resolve("3", 3) == nil || r.Resolve("chat8", 3) == nil || r.Resolve("chat8", 4) != nil || r.Resolve("chat9", 3) != nil {
		t.Fatal("wrong routes")
	}
	write("b", strings.Replace(s, "id: assistant", "id: other", 1))
	if _, e := Load(dir); e == nil {
		t.Fatal("overlap")
	}
	for _, invalid := range []string{"services: [demo, demo]", "typo: 5", "bitrix24: {}"} {
		if _, e := parse([]byte(strings.Replace(s, "services: []", invalid, 1))); e == nil {
			t.Fatal(invalid)
		}
	}
}

func TestExplicitGroupPermissions(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	text := strings.Replace(string(raw), "allowed_chat_ids: []", "allowed_chat_ids: [8]", 1)
	load := func(users string) (*Routes, error) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "test.md"), []byte(strings.Replace(text, "allowed_user_ids: []", users, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(dir)
	}
	for _, value := range []string{"", "allowed_user_ids:", "allowed_user_ids: [0]", "allowed_user_ids: [2.4]", "allowed_user_ids: [02]", "allowed_user_ids: [null]", "allowed_user_ids: [456]"} {
		if _, err := load(value); err == nil {
			t.Fatalf("invalid list accepted %q", value)
		}
	}
	routes, err := load("allowed_user_ids: []")
	if err != nil {
		t.Fatal(err)
	}
	if routes.Resolve("chat8", 72) == nil || routes.Resolve("72", 72) != nil || routes.Resolve("chat8", 456) != nil || routes.Resolve("chat9", 72) != nil {
		t.Fatal("wrong empty list semantics")
	}
}

func TestSessionVersionOnReload(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	load := func(replacements ...string) *Workflow {
		t.Helper()
		w, err := parse([]byte(strings.NewReplacer(replacements...).Replace(string(raw))))
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	initial := load()
	if initial.Version == "" {
		t.Fatal("missing workflow version or file hook")
	}
	permissions := load("allowed_user_ids: []", "allowed_user_ids: [1]", "send_commentary_messages: false", "send_commentary_messages: true")
	if permissions.Version != initial.Version {
		t.Fatal("access and progress settings should preserve the session")
	}
	for _, changed := range []*Workflow{
		load("services: []", "services: [demo]"),
		load("profile: default", "profile: other"),
		load("Return your answer", "Reply"),
	} {
		if changed.Version == initial.Version {
			t.Fatal("different session settings produced the same version")
		}
	}
}

func TestInvalidWorkflows(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{"id: assistant", "id: bad/name"},
		{"profile: default", "profile: ''"},
		{"bot_id: 456", "bot_id: -1"},
		{"B24_BOT_TOKEN", "B24_WEBHOOK_URL"},
		{"token_env: B24_BOT_TOKEN", "token_env: bad-key"},
		{"services: []", "run_timeout_seconds: 0"},
		{"allowed_user_ids: []", "allowed_user_ids: [4,4]"},
		{"allowed_chat_ids: []", "allowed_chat_ids: [8,8]"},
	} {
		t.Run(pair[1], func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "bad.md"), []byte(strings.Replace(string(raw), pair[0], pair[1], 1)), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(dir); err == nil {
				t.Fatalf("accepted %q", pair[1])
			}
		})
	}
}
