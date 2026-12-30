package connector

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	api "github.com/orpheus-agents/orpheus/client"
)

// Queue entries stay editable until the batch's first POST. A clarification
// has one receipt for the whole batch, even when several authors contributed.
func (r request) items() []request {
	tail := r.More
	r.More = nil
	return append([]request{r}, tail...)
}

func (r request) any(test func(bitrix24.Input) bool) bool {
	if test(r.Input) {
		return true
	}
	for _, item := range r.More {
		if test(item.Input) {
			return true
		}
	}
	return false
}

func (r request) contains(id, author int64) bool {
	return r.any(func(m bitrix24.Input) bool { return m.ID == id && m.Author == author })
}

func (r request) hasContext(test func(record) bool) bool {
	for _, item := range r.items() {
		if slices.ContainsFunc(item.Context, test) {
			return true
		}
	}
	return false
}

func (r request) fileCount() int {
	n := len(r.Input.Files)
	for _, item := range r.More {
		n += len(item.Input.Files)
	}
	return n
}

func (r request) instant() time.Time {
	ms := r.Input.Sent
	if ms <= 0 || ms > r.Received {
		ms = r.Received
	}
	return time.UnixMilli(ms)
}

func (r request) deadline(w *config.Workflow) time.Time {
	if r.WaitForEnd || r.Transferred || w.BatchWindow <= 0 {
		return time.Time{}
	}
	return r.instant().Add(w.BatchWindow)
}

func (s *state) batch(w *config.Workflow) request {
	r := s.Queue[0]
	if r.WaitForEnd || r.Transferred || len(r.More) > 0 || w.BatchWindow == 0 {
		return r
	}
	end := r.deadline(w)
	files := len(r.Input.Files)
	for _, next := range s.Queue[1:] {
		if next.WaitForEnd || next.Transferred || next.instant().After(end) || len(r.More)+1 >= maxMessages {
			break
		}
		files += len(next.Input.Files)
		if files > w.Files.MaxCount || files > 0 && w.BeforeRun == "" {
			break
		}
		r.More = append(r.More, next)
	}
	return r
}

func fromInput(role string, m bitrix24.Input) record {
	return record{Role: role, Text: requestText(m), Name: m.Name, ID: m.ID, Author: m.Author, Sent: m.Sent, Files: m.Files}
}

type messageHeader struct {
	Role     string `yaml:"role"`
	ID       int64  `yaml:"id"`
	Dialog   string `yaml:"dialog_id"`
	Sender   int64  `yaml:"sender_id,omitempty"`
	Author   string `yaml:"author,omitempty"`
	Sent     string `yaml:"sent_at,omitempty"`
	Manifest string `yaml:"file_manifest,omitempty"`
}

func (r record) render(dialog, manifest string) string {
	h := messageHeader{Role: r.Role, ID: r.ID, Dialog: dialog, Sender: r.Author, Author: r.Name, Manifest: manifest}
	if r.Sent > 0 {
		h.Sent = time.UnixMilli(r.Sent).UTC().Format(time.RFC3339Nano)
	}
	data, err := yaml.Marshal(h)
	if err != nil {
		return ""
	}
	return "---\n" + string(data) + "---\n" + r.Text
}

const maxMessages = 256

func (r record) cost() int64 {
	return int64(len(r.Text) + len(r.Name) + 64 + len(r.Files)*32)
}

// fitContext drops the oldest optional records in place. Current requests
// must fit together. An empty result rejects the batch before submission.
func fitContext(rows []record, tokens int) []record {
	remaining := int64(cmp.Or(tokens, config.DefaultContextTokens)) * 3
	for _, r := range rows {
		remaining -= r.cost()
	}
	count := len(rows)
	fits := func() bool { return remaining >= 0 && count <= maxMessages }
	if fits() {
		return rows
	}
	rows = slices.DeleteFunc(rows, func(r record) bool {
		if fits() || r.Role == "request" {
			return false
		}
		remaining += r.cost()
		count--
		return true
	})
	if !fits() {
		return nil
	}
	return rows
}

func (s *state) discussed(id int64) bool {
	has := func(h record) bool { return h.ID == id }
	if slices.ContainsFunc(s.Discussion, has) {
		return true
	}
	for _, r := range s.Queue {
		if slices.ContainsFunc(r.Context, has) {
			return true
		}
	}
	return false
}

func (s *state) editDiscussion(m bitrix24.Input) {
	edit := func(rows []record) []record {
		for i, h := range rows {
			if h.ID != m.ID || h.Author != m.Author {
				continue
			}
			if m.Change == bitrix24.Delete || strings.TrimSpace(m.Text) == "" {
				return slices.Delete(rows, i, i+1)
			}
			rows[i] = fromInput("discussion", m)
		}
		return rows
	}
	s.Discussion = edit(s.Discussion)
	for i := range s.Queue {
		s.Queue[i].Context = edit(s.Queue[i].Context)
	}
}

func (s *state) recheckContext(w *config.Workflow, revoked func(bitrix24.Input) bool) {
	filter := func(rows []record) []record {
		return fitContext(slices.DeleteFunc(rows, func(r record) bool {
			return r.Role == "discussion" && (!w.GroupContext || revoked(bitrix24.Input{Dialog: s.Dialog, Author: r.Author}))
		}), w.ContextTokens)
	}
	s.Discussion = filter(s.Discussion)
	s.History = filter(s.History)
	clean := func(r *request) {
		r.Context = filter(r.Context)
		for j := range r.More {
			r.More[j].Context = filter(r.More[j].Context)
		}
	}
	for i := range s.Queue {
		clean(&s.Queue[i])
	}
	for i := range s.Follow {
		clean(&s.Follow[i].Request)
	}
}

func (s *state) rememberRequest(req request) {
	for _, item := range req.items() {
		for _, h := range item.Context {
			h.Turn = s.Turn
			s.remember(h)
		}
		r := fromInput("previous_request", item.Input)
		r.Turn = s.Turn
		s.remember(r)
	}
}

// Attach current files in request order, then restore recent files with
// the remaining slots. A message either gets all its files or none.
func fileManifest(w *config.Workflow, portal, key string, rows []record) (sandbox.Manifest, map[int64]string) {
	if w.BeforeRun == "" {
		return sandbox.Manifest{}, nil
	}
	m := sandbox.Manifest{Portal: portal, Bot: w.Bot.ID, Batch: key, MaxFile: w.Files.MaxFile, MaxBatch: w.Files.MaxBatch, Files: []sandbox.File{}}
	attach := func(r record) {
		if len(m.Files)+len(r.Files) > w.Files.MaxCount {
			return
		}
		for _, id := range r.Files {
			m.Files = append(m.Files, sandbox.File{Message: r.ID, ID: id})
		}
	}
	for _, r := range rows {
		if r.Role == "request" {
			attach(r)
		}
	}
	for _, r := range slices.Backward(rows) {
		if r.Role == "previous_request" {
			attach(r)
		}
	}
	paths := make(map[int64]string, len(m.Files))
	path := m.Path()
	for _, file := range m.Files {
		paths[file.Message] = path
	}
	return m, paths
}

func (s *state) messages(w *config.Workflow, portal, key string, req request) ([]api.TextMessage, sandbox.Manifest) {
	var rows []record
	if s.Session == uuid.Nil {
		rows = slices.Clone(s.History)
	}
	for _, item := range req.items() {
		rows = append(rows, item.Context...)
		rows = append(rows, fromInput("request", item.Input))
	}
	rows = fitContext(rows, w.ContextTokens)
	if len(rows) == 0 {
		return nil, sandbox.Manifest{}
	}
	manifest, paths := fileManifest(w, portal, key, rows)
	texts := make([]string, len(rows))
	for i, r := range rows {
		texts[i] = r.render(s.Dialog, paths[r.ID])
		if texts[i] == "" {
			return nil, manifest
		}
	}
	if s.active() {
		texts = []string{strings.Join(texts, "\n\n")}
	}
	msgs := make([]api.TextMessage, len(texts))
	for i, text := range texts {
		msgs[i].Text = text
	}
	msgs[len(msgs)-1].ExternalKey = &key
	return msgs, manifest
}
