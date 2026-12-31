package connector

import (
	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
	api "github.com/orpheus-agents/orpheus/client"
)

func (s *state) statusMessage() string {
	switch {
	case s.Cancel != nil:
		return "cancelling"
	case s.active():
		switch s.Status {
		case api.RunStatusAccepted, api.RunStatusStarting, api.RunStatusRunning, api.RunStatusCancelling, api.RunStatusFinalizing:
			return string(s.Status)
		default:
			return "running"
		}
	case s.hasWork():
		return "queued"
	default:
		return "idle"
	}
}

// A command receipt belongs to the requester, not to the user who started the run.
func (x *change) command(m bitrix24.Input) error {
	s, lang := &x.s, x.c.messages
	part := db.EnqueuePartParams{DeliveryID: uuid.New(), Kind: "command", ReplyID: m.ID, CommandID: m.CommandID, Requester: m.Author}
	var body string
	switch m.Action {
	case "id":
		body = lang.Format("show_ids", localize.Data{UserID: m.Author, Chat: m.Dialog})
		part.Kind = "id"
	case "help":
		body = lang.Text("help")
	case "status":
		data := localize.Data{Status: lang.Text(s.statusMessage())}
		if s.Session != uuid.Nil {
			data.Profile = s.Choice.Profile
			data.Tokens = s.Tokens
			data.Limit = s.MaxTokens
		}
		body = lang.Format("status", data)
	case "stop":
		if !s.hasWork() {
			body = lang.Text("idle")
			break
		}
		s.stop(false)
		if err := x.clearProgress(); err != nil {
			return err
		}
		body = lang.Text("stop")
		if s.Cancel != nil {
			body = lang.Text("stopping")
		}
		x.wake(0)
	case "new":
		if err := x.resetChat(); err != nil {
			return err
		}
		body = lang.Text("reset")
		x.wake(0)
	default:
		return nil
	}
	return x.enqueue(body, &part)
}
