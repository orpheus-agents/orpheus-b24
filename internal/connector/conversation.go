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

func newMessage(m bitrix24.Input, discussion []record) queuedMessage {
	return queuedMessage{Input: m, Received: time.Now().UnixMilli(), Context: discussion}
}

func single(m queuedMessage) request {
	return request{Messages: []queuedMessage{m}}
}

// Regroup unsent text on edits or reload. Keep attachments and their
// captions together even after the sandbox confirms the import.
func (s *state) prepend(r request) {
	if r.WaitForEnd || r.Transferred || len(r.Messages) == 1 || r.fileCount() > 0 {
		s.Queue = slices.Insert(s.Queue, 0, r)
		return
	}
	items := make([]request, len(r.Messages))
	for i, m := range r.Messages {
		items[i] = single(m)
	}
	s.Queue = slices.Insert(s.Queue, 0, items...)
}

func (r request) any(test func(bitrix24.Input) bool) bool {
	for _, item := range r.Messages {
		if test(item.Input) {
			return true
		}
	}
	return false
}

func (r request) contains(id, author int64) bool {
	return r.any(func(m bitrix24.Input) bool { return m.ID == id && m.Author == author })
}

func (r request) includes(m bitrix24.Input) bool {
	return r.contains(m.ID, m.Author) || r.hasContext(func(h record) bool { return h.ID == m.ID && h.Author == m.Author })
}

func (r request) hasContext(test func(record) bool) bool {
	for _, item := range r.Messages {
		if slices.ContainsFunc(item.Context, test) {
			return true
		}
	}
	return false
}

func (r request) fileCount() int {
	n := 0
	for _, item := range r.Messages {
		n += len(item.Input.Files)
	}
	return n
}

func (r queuedMessage) instant() time.Time {
	ms := r.Input.Sent
	if ms <= 0 || ms > r.Received {
		ms = r.Received
	}
	return time.UnixMilli(ms)
}

func (r request) canBatch() bool {
	return !r.WaitForEnd && !r.Transferred && len(r.Messages) == 1
}

func (r request) deadline(w *config.Workflow) time.Time {
	if !r.canBatch() || w.BatchWindow <= 0 {
		return time.Time{}
	}
	return r.Messages[0].instant().Add(w.BatchWindow)
}

func (s *state) batch(w *config.Workflow) (request, int) {
	r := s.Queue[0]
	end := r.deadline(w)
	if end.IsZero() {
		return r, 1
	}
	files := r.fileCount()
	for _, next := range s.Queue[1:] {
		if !next.canBatch() || next.Messages[0].instant().After(end) || len(r.Messages) >= maxMessages {
			break
		}
		files += next.fileCount()
		if files > w.Files.MaxCount || files > 0 && w.BeforeRun == "" {
			break
		}
		r.Messages = append(r.Messages, next.Messages...)
	}
	return r, len(r.Messages)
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
		if r.hasContext(has) {
			return true
		}
	}
	return false
}

// Only retained, unsent discussion can become a request. Keep the
// discussion before the edit with it and leave later messages in place.
func (s *state) editDiscussion(m bitrix24.Input) {
	edit := func(rows *[]record) *queuedMessage {
		for i, h := range *rows {
			if h.ID != m.ID || h.Author != m.Author {
				continue
			}
			m.Sent = h.Sent
			switch {
			case m.Change == bitrix24.Delete || strings.TrimSpace(m.Text) == "" && len(m.Files) == 0:
				*rows = slices.Delete(*rows, i, i+1)
			case m.Mention:
				r := newMessage(m, (*rows)[:i:i])
				*rows = (*rows)[i+1:]
				return &r
			default:
				(*rows)[i] = fromInput("discussion", m)
				*rows = fitContext(*rows, s.budget)
			}
			break
		}
		return nil
	}
	if m := edit(&s.Discussion); m != nil {
		s.Queue = append(s.Queue, single(*m))
		return
	}
	for i := range s.Queue {
		q := &s.Queue[i]
		for pos := range q.Messages {
			if m := edit(&q.Messages[pos].Context); m != nil {
				if q.canBatch() {
					s.Queue = slices.Insert(s.Queue, i, single(*m))
				} else {
					q.Messages = slices.Insert(q.Messages, pos, *m)
				}
				return
			}
		}
	}
}

// Pass discussion from removed requests to the next surviving request,
// even when it belongs to a later batch.
func (s *state) filterBatch(r *request, remove func(bitrix24.Input) bool, prior []record) (bool, []record) {
	kept := r.Messages[:0]
	for _, item := range r.Messages {
		if remove(item.Input) {
			prior = append(prior, item.Context...)
			continue
		}
		if len(prior) > 0 {
			item.Context = fitContext(append(prior, item.Context...), s.budget)
			prior = nil
		}
		kept = append(kept, item)
	}
	r.Messages = kept
	return len(kept) > 0, prior
}

func (s *state) removeQueued(i int, remove func(bitrix24.Input) bool) {
	keep, prior := s.filterBatch(&s.Queue[i], remove, nil)
	if keep {
		i++
	} else {
		s.Queue = slices.Delete(s.Queue, i, i+1)
	}
	s.carryDiscussion(i, prior)
}

func (s *state) carryDiscussion(i int, prior []record) {
	if len(prior) == 0 {
		return
	}
	next := &s.Discussion
	if i < len(s.Queue) {
		next = &s.Queue[i].Messages[0].Context
	}
	*next = fitContext(append(prior, (*next)...), s.budget)
}

func (s *state) recheckAccess(w *config.Workflow, revoked func(bitrix24.Input) bool, excluded func(record) bool) {
	filter := func(rows []record) []record {
		return fitContext(slices.DeleteFunc(rows, excluded), w.ContextTokens)
	}
	s.Discussion = filter(s.Discussion)
	s.History = filter(s.History)
	filterDiscussion := func(r request) {
		for i := range r.Messages {
			item := &r.Messages[i]
			item.Context = filter(item.Context)
		}
	}
	if s.Pending != nil {
		// The original request may retain discussion omitted from the POST.
		filterDiscussion(s.Pending.Request)
	}
	for i := len(s.Queue) - 1; i >= 0; i-- {
		r := &s.Queue[i]
		filterDiscussion(*r)
		if r.any(revoked) {
			s.removeQueued(i, revoked)
		}
	}

	// All authors in a clarification share one delivery receipt. Keep the
	// original key and delivery status even when the first author loses access.
	kept := s.Follow[:0]
	var prior []record
	for _, f := range s.Follow {
		filterDiscussion(f.Request)
		var keep bool
		keep, prior = s.filterBatch(&f.Request, revoked, prior)
		if !keep {
			continue
		}
		if f.Version != w.Version {
			f.ReceiptOnly = true
		}
		kept = append(kept, f)
	}
	s.Follow = kept
	if p := s.Pending; len(prior) > 0 && p != nil && p.Unsent {
		s.prepend(p.Request)
		s.Pending = nil
	}
	s.carryDiscussion(0, prior)
}

func (s *state) rememberRequest(req request) {
	for _, item := range req.Messages {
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
func fileManifest(w *config.Workflow, portal, key, dialog string, rows []record) (sandbox.Manifest, map[int64]string) {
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
		if r.Role == "previous_request" && w.AllowsAuthor(dialog, r.Author) {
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

func (s *state) inputRows(w *config.Workflow, req request) []record {
	var rows []record
	if s.Session == uuid.Nil {
		rows = slices.Clone(s.History)
	}
	for _, item := range req.Messages {
		rows = append(rows, item.Context...)
		rows = append(rows, fromInput("request", item.Input))
	}
	return fitContext(rows, w.ContextTokens)
}

func (p *submission) renderMessages(w *config.Workflow, portal, key, dialog string, rows []record, active bool) ([]api.TextMessage, sandbox.Manifest) {
	manifest, paths := fileManifest(w, portal, key, dialog, rows)
	// Track only discussion and restored files included in this encoded attempt.
	p.ContextAuthors = nil
	texts := make([]string, len(rows))
	for i, r := range rows {
		if r.Role == "discussion" || r.Role == "previous_request" && paths[r.ID] != "" {
			p.ContextAuthors = append(p.ContextAuthors, r.Author)
		}
		texts[i] = r.render(dialog, paths[r.ID])
		if texts[i] == "" {
			return nil, manifest
		}
	}
	if active {
		texts = []string{strings.Join(texts, "\n\n")}
	}
	msgs := make([]api.TextMessage, len(texts))
	for i, text := range texts {
		msgs[i].Text = text
	}
	msgs[len(msgs)-1].ExternalKey = &key
	return msgs, manifest
}
