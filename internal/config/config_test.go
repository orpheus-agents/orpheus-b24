package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func loadOne(dir string) (*Routes, error) {
	groups, err := LoadAll(dir)
	if err != nil {
		return nil, err
	}
	if len(groups) != 1 {
		return nil, errors.New("expected one bot")
	}
	return groups[0], nil
}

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
	r, err := loadOne(dir)
	if err != nil || r.Resolve("3", 3) != nil {
		t.Fatal("empty list must deny")
	}
	s := strings.NewReplacer("allowed_user_ids: []", "allowed_user_ids: [3]", "allowed_chat_ids: []", "allowed_chat_ids: [8]").Replace(string(b))
	write("a", s)
	r, err = loadOne(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r.Resolve("3", 3) == nil || r.Resolve("chat8", 3) == nil || r.Resolve("chat8", 4) != nil || r.Resolve("chat9", 3) != nil {
		t.Fatal("wrong routes")
	}
	write("b", strings.Replace(s, "id: assistant", "id: other", 1))
	if _, e := loadOne(dir); e == nil {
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
		return loadOne(dir)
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
	permissions := load("allowed_user_ids: []", "allowed_user_ids: [1]", "send_commentary_messages: true", "send_commentary_messages: false")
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
			if _, err := loadOne(dir); err == nil {
				t.Fatalf("accepted %q", pair[1])
			}
		})
	}
}

func TestDownloadSettings(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	base := string(raw)
	with := strings.Replace(base, "services: []", "services: []\nfiles:\n  service: bitrix24", 1)
	a, err := parse(raw)
	if err != nil || a.BeforeRun != "" {
		t.Fatal("text-only requires no hook", err)
	}
	b, err := parse([]byte(with))
	if err != nil || b.BeforeRun == "" || a.Version == b.Version {
		t.Fatal("missing hook or revision", err)
	}
	for _, change := range []string{"services: [bitrix24]", "hook_timeout_seconds: 0", "files: {max_files: 0}"} {
		if _, err := parse([]byte(strings.Replace(with, "services: []", change, 1))); err == nil {
			t.Fatal(change)
		}
	}
	disabled, err := parse([]byte(strings.Replace(base, "services: []", "files: {max_files: 3}", 1)))
	if err != nil || a.Version != disabled.Version {
		t.Fatal("disabled file limit invalidated session", err)
	}
}

func TestFileServiceIsPrivateAcrossWorkflows(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	file := strings.Replace(string(raw), "services: []", "files:\n  service: portal", 1)
	other := strings.Replace(string(raw), "id: assistant", "id: support", 1)
	for _, name := range []string{"a.md", "z.md"} {
		dir := t.TempDir()
		write := func(path, contents string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, path), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
		}
		write(name, file)
		write("b.md", strings.Replace(other, "services: []", "services: [portal]", 1))
		if _, err := loadOne(dir); err == nil || !strings.Contains(err.Error(), "file service") {
			t.Fatal("agent may receive hook credentials", err)
		}
		write("b.md", strings.Replace(other, "services: []", "services: [search]\nfiles:\n  service: portal", 1))
		if _, err := loadOne(dir); err != nil {
			t.Fatal("sharing the preparation service must be allowed", err)
		}
	}
}

func TestConversationSettings(t *testing.T) {
	b, e := os.ReadFile("../../workflows/assistant.md")
	if e != nil {
		t.Fatal(e)
	}
	base := strings.Replace(string(b), "send_commentary_messages: true\n", "", 1)
	w, err := parse([]byte(base))
	if err != nil || w.MaxRuns != 10 || !w.Commentary || w.MaxTokens != 100_000_000 || w.ContextTokens != 100_000 || !w.StartOnMention || w.Bot.Type != "bot" {
		t.Fatal("defaults", err)
	}
	for _, field := range []string{"max_concurrent_runs: 0", "initial_context_token_budget: 1", "message_batch_window: -1s", "group_context: true", "start_on_mention: false", "trigger_names: [Orpheus]", "env_from: [B24_BOT_TOKEN]", "env_from: [X, X]", "profile_by_tag: {fast: {}}"} {
		if _, err := parse([]byte(strings.Replace(base, "services: []", field, 1))); err == nil {
			t.Fatal(field)
		}
	}
}

func TestMultipleBots(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	one := strings.Replace(string(raw), "allowed_user_ids: []", "allowed_user_ids: [1]", 1)
	two := strings.NewReplacer("id: assistant", "id: support", "bot_id: 456", "bot_id: 789", "token_env: B24_BOT_TOKEN", "token_env: OTHER_TOKEN").Replace(one)
	for name, text := range map[string]string{"a.md": one, "b.md": two} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	bots, err := LoadAll(dir)
	if err != nil || len(bots) != 2 || bots[0].Resolve("1", 1).ID != "assistant" || bots[1].Resolve("1", 1).ID != "support" {
		t.Fatal("mixed routes", err)
	}
}

func TestBotsCannotShareFileCredentials(t *testing.T) {
	raw, err := os.ReadFile("../../workflows/assistant.md")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	one := strings.Replace(string(raw), "services: []", "files: {service: private_file_service}", 1)
	two := strings.NewReplacer("id: assistant", "id: support", "bot_id: 456", "bot_id: 789", "token_env: B24_BOT_TOKEN", "token_env: OTHER_TOKEN").Replace(string(raw))
	if err := os.WriteFile(filepath.Join(dir, "one.md"), []byte(one), 0600); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"files: {service: private_file_service}", "env_from: [B24_BOT_TOKEN]", "services: [private_file_service]"} {
		if err := os.WriteFile(filepath.Join(dir, "two.md"), []byte(strings.Replace(two, "services: []", value, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadAll(dir); err == nil {
			t.Fatal(value)
		}
	}
}
