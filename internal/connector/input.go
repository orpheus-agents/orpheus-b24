package connector

import (
	"slices"
	"strings"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
)

// Only /id can be answered outside a workflow. A group reply without a
// mention still needs its target checked against the chat's receipts.
func (c *Connector) route(m bitrix24.Input) (state, bool) {
	st := state{Dialog: m.Dialog}
	if m.Action == "id" {
		// /id is public, but its reply belongs to the same reset generation.
		if w := c.Routes.Chat(m.Dialog); w != nil {
			st.Workflow = w.ID
		}
		return st, true
	}
	w := c.Routes.Resolve(m.Dialog, m.Author)
	if w == nil || m.Change == "" && m.Action == "" && !m.Mention && m.Reply == 0 && w.Bot.Type != "supervisor" {
		return st, false
	}
	st.Workflow = w.ID
	return st, true
}

func (x *change) applyInput(m bitrix24.Input) error {
	s := &x.s
	if m.Action != "" {
		return x.command(m)
	}
	w := x.c.Routes.Chat(m.Dialog)
	if w == nil {
		return nil
	}
	if w.Bot.Type == "supervisor" && (!w.StartOnMention || w.Named(bitrix24.Opening(m.Text))) {
		m.Mention = true
	}
	changing := m.Change != ""
	// A prepared request is still editable until its first dispatch. Once a
	// POST may have reached Orpheus, a retry must keep its original body.
	if p := s.Pending; changing && p != nil && p.Unsent && (p.Request.contains(m.ID, m.Author) || p.Request.hasContext(func(h record) bool { return h.ID == m.ID && h.Author == m.Author })) {
		s.Queue = slices.Insert(s.Queue, 0, p.Request.items()...)
		s.Pending = nil
	}
	i := slices.IndexFunc(s.Queue, func(q request) bool { return q.Input.ID == m.ID })
	if changing && i < 0 {
		s.editDiscussion(m)
		if s.Pending == nil && len(s.Queue) > 0 {
			x.wakeForWork()
		}
		return nil
	}
	if changing && s.Queue[i].Input.Author != m.Author {
		return nil
	}
	if !m.Mention && m.Reply > 0 {
		m.Mention = m.ReplyAuthor == x.c.BotID
		if !m.Mention {
			own, err := x.sentMessage(m.Reply)
			if err != nil {
				return err
			}
			m.Mention = own
		}
	}
	if changing {
		if m.Change == bitrix24.Delete || !m.Mention || strings.TrimSpace(m.Text) == "" && len(m.Files) == 0 {
			s.Queue = slices.Delete(s.Queue, i, i+1)
		} else {
			m.Sent = s.Queue[i].Input.Sent
			s.Queue[i].Input = m
		}
		// Dropping the front of the queue may unblock a follow-up.
		if len(s.Queue) > 0 && s.Pending == nil && s.Cancel == nil {
			x.wakeForWork()
		}
		return nil
	}
	if i >= 0 {
		return nil
	}
	if s.Pending != nil && s.Pending.Request.contains(m.ID, m.Author) {
		return nil
	}
	if slices.ContainsFunc(s.History, func(h record) bool { return h.Role != "previous_agent_answer" && h.ID == m.ID }) {
		return nil
	}
	for _, f := range s.Follow {
		if f.Request.contains(m.ID, m.Author) {
			return nil
		}
	}
	if !m.Mention {
		if w.GroupContext && strings.TrimSpace(m.Text) != "" {
			if !s.discussed(m.ID) {
				s.Discussion = fitContext(append(s.Discussion, fromInput("discussion", m)), w.ContextTokens)
			}
		}
		return nil
	}
	s.Queue = append(s.Queue, request{Input: m, Received: time.Now().UnixMilli(), Context: s.Discussion})
	s.Discussion = nil
	if s.Pending == nil && s.Cancel == nil {
		x.wakeForWork()
	}
	return nil
}
