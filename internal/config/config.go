// Package config loads bot-specific workflow routes.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	"go.yaml.in/yaml/v3"
)

type Bot struct {
	Type       string `yaml:"type"`
	ID         int64  `yaml:"bot_id"`
	WebhookEnv string `yaml:"webhook_env"`
	TokenEnv   string `yaml:"token_env"`
}

type Files struct {
	Service  string `yaml:"service"`
	MaxFile  int64  `yaml:"max_file_bytes"`
	MaxBatch int64  `yaml:"max_batch_bytes"`
	MaxCount int    `yaml:"max_files"`
}

type Target struct {
	Profile  string `yaml:"profile"`
	Template string `yaml:"sandbox_template"`
}

const DefaultContextTokens = 100_000

type Workflow struct {
	ProfileByTag   map[string]Target `yaml:"profile_by_tag"`
	EnvFrom        []string          `yaml:"env_from"`
	BatchWindow    time.Duration     `yaml:"message_batch_window" json:"-"`
	ContextTokens  int               `yaml:"initial_context_token_budget" json:"-"`
	GroupContext   bool              `yaml:"group_context"`
	StartOnMention bool              `yaml:"start_on_mention" json:"-"`
	TriggerNames   []string          `yaml:"trigger_names" json:"-"`
	TriggerRegex   string            `yaml:"trigger_name_regex" json:"-"`
	triggers       []*regexp.Regexp
	MaxRuns        int      `yaml:"max_concurrent_runs" json:"-"`
	Draining       bool     `yaml:"draining" json:"-"`
	ID             string   `yaml:"id"`
	Revision       string   `yaml:"revision"`
	Bot            Bot      `yaml:"bitrix24"`
	Profile        string   `yaml:"profile"`
	Template       string   `yaml:"sandbox_template"`
	Direct         bool     `yaml:"direct_messages"`
	Users          []int64  `yaml:"allowed_user_ids"`
	Chats          []int64  `yaml:"allowed_chat_ids"`
	Services       []string `yaml:"services"`
	Files          Files    `yaml:"files"`
	Timeout        int      `yaml:"run_timeout_seconds"`
	HookTimeout    int      `yaml:"hook_timeout_seconds"`
	MaxTokens      int64    `yaml:"max_session_tokens"`
	Commentary     bool     `yaml:"send_commentary_messages"`
	Instructions   string   `yaml:"-"`
	BeforeRun      string   `yaml:"-" json:"-"`
	Version        string   `yaml:"-" json:"-"`
}

type Routes struct {
	Bot       Bot
	ByID      map[string]*Workflow
	byAddress map[string]*Workflow
}

func (r *Routes) Chat(dialog string) *Workflow { return r.byAddress[dialog] }

func (r *Routes) Resolve(dialog string, author int64) *Workflow {
	w := r.Chat(dialog)
	if w == nil || !w.AllowsAuthor(dialog, author) {
		return nil
	}
	return w
}

// AllowsAuthor checks a sender in a dialog already routed to this workflow.
func (w *Workflow) AllowsAuthor(dialog string, author int64) bool {
	if author <= 0 || author == w.Bot.ID {
		return false
	}
	if strings.HasPrefix(dialog, "chat") {
		return len(w.Users) == 0 || slices.Contains(w.Users, author)
	}
	return dialog == strconv.FormatInt(author, 10)
}

var code = regexp.MustCompile("^[a-z][a-z0-9_-]{0,63}$")
var env = regexp.MustCompile("^[A-Z_][A-Z_0-9]*$")

// NormalizeHost makes an explicit default port equivalent to an omitted one.
func NormalizeHost(u *url.URL) error {
	if u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return errors.New("invalid host or port")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return errors.New("port must be between 1 and 65535")
		}
		if u.Scheme == "https" && n == 443 || u.Scheme == "http" && n == 80 {
			u.Host = strings.TrimSuffix(u.Host, ":"+port)
		} else {
			u.Host = net.JoinHostPort(u.Hostname(), strconv.FormatUint(n, 10))
		}
	}
	return nil
}

func parse(b []byte) (*Workflow, error) {
	b = bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
	header, body, ok := strings.Cut(string(b), "\n---\n")
	if !ok || !strings.HasPrefix(header, "---\n") || strings.TrimSpace(body) == "" || len(b) > 512<<10 {
		return nil, errors.New("expected YAML front matter and Markdown instructions (max 512 KiB)")
	}
	w := &Workflow{
		Bot: Bot{Type: "bot"}, ContextTokens: DefaultContextTokens, StartOnMention: true, Timeout: 3600, HookTimeout: 120, MaxTokens: 100_000_000, MaxRuns: 10, Commentary: true,
		Files:        Files{MaxFile: 10 << 20, MaxBatch: 20 << 20, MaxCount: 5},
		Instructions: strings.TrimSpace(body),
	}
	if err := checkIDs([]byte(header)); err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(strings.NewReader(header))
	dec.KnownFields(true)
	if dec.Decode(w) != nil || !errors.Is(dec.Decode(new(any)), io.EOF) {
		return nil, errors.New("invalid or unknown workflow fields")
	}
	if !code.MatchString(w.ID) || strings.TrimSpace(w.Profile) == "" || strings.TrimSpace(w.Template) == "" || strings.TrimSpace(w.Revision) == "" {
		return nil, errors.New("invalid id, profile, template or revision")
	}
	if w.Bot.ID <= 0 || !env.MatchString(w.Bot.WebhookEnv) || !env.MatchString(w.Bot.TokenEnv) || w.Bot.TokenEnv == w.Bot.WebhookEnv {
		return nil, errors.New("invalid bot configuration")
	}
	if err := w.checkConversation(); err != nil {
		return nil, err
	}
	if w.MaxRuns < 1 || w.Timeout < 1 || w.Timeout > 2147483647 || w.MaxTokens < 1 || w.HookTimeout < 1 || w.HookTimeout > 2147483647 {
		return nil, errors.New("invalid execution limits")
	}
	if w.Files.MaxCount < 1 || w.Files.MaxCount > 100 || w.Files.MaxFile < 1 || w.Files.MaxBatch < w.Files.MaxFile || w.Files.MaxBatch > 100<<20 {
		return nil, errors.New("invalid file limits")
	}
	if w.Files.Service != "" && !code.MatchString(w.Files.Service) {
		return nil, errors.New("invalid file service")
	}
	for i, v := range w.Services {
		if !code.MatchString(v) || slices.Contains(w.Services[:i], v) || w.Files.Service == v {
			return nil, errors.New("invalid, duplicate or hook-only service")
		}
	}
	if w.Files.Service != "" {
		w.BeforeRun = sandbox.BeforeRun()
	}
	w.Version = w.sessionVersion()
	return w, nil
}

func Load(dir string) (*Routes, error) {
	groups, err := LoadAll(dir)
	if err != nil {
		return nil, err
	}
	if len(groups) != 1 {
		return nil, errors.New("expected one bot")
	}
	return groups[0], nil
}

func LoadAll(dir string) ([]*Routes, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var groups []*Routes
	byBot := map[Bot]*Routes{}
	all := map[string]*Workflow{}
	fileServices := make(map[string]Bot)
	botVars := make(map[string]bool)
	for _, f := range entries {
		name := f.Name()
		if !f.Type().IsRegular() || !strings.HasSuffix(name, ".md") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "#") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		w, err := parse(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if all[w.ID] != nil {
			return nil, fmt.Errorf("%s: duplicate workflow", name)
		}
		all[w.ID] = w
		botVars[w.Bot.TokenEnv] = true
		botVars[w.Bot.WebhookEnv] = true
		r := byBot[w.Bot]
		if r == nil {
			r = &Routes{Bot: w.Bot, ByID: map[string]*Workflow{}, byAddress: map[string]*Workflow{}}
			groups = append(groups, r)
			byBot[w.Bot] = r
		}
		r.ByID[w.ID] = w
		if w.Files.Service != "" {
			if prior, ok := fileServices[w.Files.Service]; ok && prior != w.Bot {
				return nil, fmt.Errorf("%s: file service belongs to a different bot", name)
			}
			fileServices[w.Files.Service] = w.Bot
		}
		var addresses []string
		for _, chat := range w.Chats {
			if chat <= 0 {
				return nil, errors.New("invalid chat ID")
			}
			addresses = append(addresses, fmt.Sprintf("chat%d", chat))
		}
		if len(w.Chats) > 0 && w.Users == nil {
			return nil, errors.New("set allowed_user_ids explicitly for a group")
		}
		for i, u := range w.Users {
			if u <= 0 || u == w.Bot.ID || slices.Contains(w.Users[:i], u) {
				return nil, errors.New("invalid or duplicate user ID")
			}
			if w.Direct {
				addresses = append(addresses, strconv.FormatInt(u, 10))
			}
		}
		for _, address := range addresses {
			if r.byAddress[address] != nil {
				return nil, fmt.Errorf("%s: overlapping route", name)
			}
			r.byAddress[address] = w
		}
	}
	if len(groups) == 0 {
		return nil, errors.New("no workflows")
	}
	// Each service code resolves to the same credentials across workflows.
	for _, w := range all {
		for _, name := range w.EnvFrom {
			if botVars[name] {
				return nil, fmt.Errorf("workflow %q cannot request bot credentials via env_from", w.ID)
			}
		}
		for _, service := range w.Services {
			if _, found := fileServices[service]; found {
				return nil, fmt.Errorf("workflow %q cannot expose file service %q to the agent", w.ID, service)
			}
		}
	}
	return groups, nil
}

// Changing permissions alone must not alter a chat's session.
func (w Workflow) sessionVersion() string {
	w.Users = nil
	w.Chats = nil
	w.Direct = false
	w.Commentary = false
	if w.BeforeRun == "" {
		w.Files = Files{}
		w.HookTimeout = 0
	}
	w.EnvFrom = slices.Sorted(slices.Values(w.EnvFrom))
	w.Services = slices.Sorted(slices.Values(w.Services))
	b, _ := json.Marshal(w)
	return fmt.Sprintf("%x", sha256.Sum256(append(b, w.BeforeRun...)))
}

// Treat a deliberately empty list differently from a missing value.
// A null or malformed user list must not open the group to everyone.
func checkIDs(header []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(header, &document); err != nil || len(document.Content) != 1 || document.Content[0].Kind != yaml.MappingNode {
		return errors.New("invalid workflow header")
	}
	fields := document.Content[0].Content
	for i := 0; i < len(fields); i += 2 {
		key, list := fields[i], fields[i+1]
		if key.Value == "<<" {
			return errors.New("YAML merges are not supported")
		}
		if key.Value != "allowed_user_ids" && key.Value != "allowed_chat_ids" {
			continue
		}
		if list.Kind != yaml.SequenceNode {
			return fmt.Errorf("%s must be an explicit list", key.Value)
		}
		for _, id := range list.Content {
			if id.ShortTag() != "!!int" || strings.Trim(id.Value, "0123456789") != "" || strings.HasPrefix(id.Value, "0") {
				return fmt.Errorf("%s must contain positive decimal IDs", key.Value)
			}
		}
	}
	return nil
}

func (w *Workflow) checkConversation() error {
	if w.Bot.Type != "bot" && w.Bot.Type != "supervisor" {
		return errors.New("bitrix24.type must be bot or supervisor")
	}
	if w.BatchWindow < 0 || w.BatchWindow > 24*time.Hour || w.ContextTokens < 64 || w.ContextTokens > 1<<30 {
		return errors.New("invalid batch window or context budget")
	}
	if w.Bot.Type != "supervisor" && (w.GroupContext || !w.StartOnMention || len(w.TriggerNames) > 0 || w.TriggerRegex != "") {
		return errors.New("group context and custom triggers require bitrix24.type: supervisor")
	}
	for i, name := range w.EnvFrom {
		if !env.MatchString(name) || slices.Contains(w.EnvFrom[:i], name) || name == w.Bot.WebhookEnv || name == w.Bot.TokenEnv || name == "ORPHEUS_API_KEY" || name == "AGENTBOX_API_KEY" || name == "DATABASE_URL" {
			return errors.New("invalid or duplicate env_from name")
		}
	}
	for tag, target := range w.ProfileByTag {
		if !code.MatchString(tag) || strings.TrimSpace(target.Profile) == "" || target.Template != "" && strings.TrimSpace(target.Template) == "" {
			return errors.New("invalid profile_by_tag mapping")
		}
		if target.Template == "" {
			target.Template = w.Template
			w.ProfileByTag[tag] = target
		}
	}
	var patterns []string
	for _, name := range w.TriggerNames {
		if name == "" || name != strings.TrimSpace(name) || strings.ContainsAny(name, "\r\n") {
			return errors.New("invalid trigger name")
		}
		patterns = append(patterns, "(?i:"+regexp.QuoteMeta(name)+")")
	}
	if w.TriggerRegex != "" {
		patterns = append(patterns, w.TriggerRegex)
	}
	for _, pattern := range patterns {
		re, err := regexp.Compile(`^(?:` + pattern + `)(?:$|[\s\p{Z},:!?…]|\.+(?:$|\s))`)
		if err != nil || re.MatchString("") {
			return errors.New("invalid or empty trigger expression")
		}
		w.triggers = append(w.triggers, re)
	}
	return nil
}

func (w *Workflow) Named(text string) bool {
	if text == "" {
		return false
	}
	return slices.ContainsFunc(w.triggers, func(re *regexp.Regexp) bool { return re.MatchString(text) })
}

func (w *Workflow) Targets() []Target {
	out := []Target{{Profile: w.Profile, Template: w.Template}}
	for _, tag := range slices.Sorted(maps.Keys(w.ProfileByTag)) {
		out = append(out, w.ProfileByTag[tag])
	}
	return out
}
