package bitrix24

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	Add     = "ONIMBOTV2MESSAGEADD"
	Edit    = "ONIMBOTV2MESSAGEUPDATE"
	Delete  = "ONIMBOTV2MESSAGEDELETE"
	Command = "ONIMBOTV2COMMANDADD"
)

func knownCommand(name string) bool {
	switch name {
	case "id", "help", "status", "stop", "new":
		return true
	}
	return false
}

type Event struct {
	EventID int64
	Type    string
	Data    json.RawMessage
}

type message struct {
	ID, ChatID, AuthorID int64
	Text                 string
	Date                 string
	IsSystem             bool
	Params               json.RawMessage
	Forward              *struct{}
}

type Input struct {
	// Only changes to a queued message carry an edit or delete marker.
	Change                       string `json:"-"`
	ID, Author, Reply, CommandID int64
	Dialog, Text, Action         string
	Name                         string `json:",omitempty"`
	Sent                         int64  `json:",omitempty"`
	Files                        []int64
	Mention                      bool
	ReplyAuthor                  int64
	Quote                        string
}

func number(raw json.RawMessage) int64 {
	s := strings.Trim(string(raw), "\"")
	i, e := strconv.ParseInt(s, 10, 64)
	if e != nil || i < 1 {
		return 0
	}
	return i
}

var blocks = regexp.MustCompile(`(?ims)\[code\].*?(?:\[/code\]|\z)|^-{54}\r?$.*?^-{54}\r?$|^[ \t]*>>[^\n]*`)
var quoteOrMention = regexp.MustCompile(`(?i)\[quote(?:=[^]]*)?\]|\[/quote\]|\[user=([0-9]+)\].*?\[/user\]`)

func addressed(body string, id int64) bool {
	_, ok := cues(body, id)
	return ok
}

// Decode uses only the top-level chat and sender. Quoted and forwarded
// messages cannot change the destination, issue commands or grant access.
func (e Event) Decode(bot int64) (Input, bool) {
	var d struct {
		Bot  struct{ ID int64 }
		Chat struct {
			ID             int64
			DialogID, Type string
		}
		User struct {
			Name, FirstName, LastName string
			ID                        int64
			Bot, Connector            bool
			Type                      string
			Active                    *bool
		}
		Command struct {
			ID      int64
			Command string
		}
		Message            message
		MessageID          int64
		AdditionalMessages []message
	}
	if e.Type != Add && e.Type != Edit && e.Type != Delete && e.Type != Command {
		return Input{}, false
	}
	if json.Unmarshal(e.Data, &d) != nil || d.Bot.ID != bot || d.User.ID < 1 || d.User.ID == bot {
		return Input{}, false
	}
	if d.User.Bot || d.User.Connector || d.User.Type == "bot" || d.User.Type == "connector" || d.User.Active != nil && !*d.User.Active {
		return Input{}, false
	}
	m := d.Message
	in := Input{Author: d.User.ID, ID: m.ID, Dialog: d.Chat.DialogID, Text: strings.ReplaceAll(m.Text, "\x00", "�")}
	name := strings.TrimSpace(d.User.Name)
	if name == "" {
		name = strings.TrimSpace(d.User.FirstName + " " + d.User.LastName)
	}
	in.Name = strings.ReplaceAll(name, "\x00", "�")
	if at, err := time.Parse(time.RFC3339, m.Date); err == nil {
		in.Sent = at.UnixMilli()
	}
	switch d.Chat.Type {
	case "private":
		if d.Chat.ID <= 0 || in.Dialog != strconv.FormatInt(in.Author, 10) {
			return Input{}, false
		}
		in.Mention = true
	default:
		if d.Chat.ID <= 0 || in.Dialog != fmt.Sprintf("chat%d", d.Chat.ID) {
			return Input{}, false
		}
		in.Mention = addressed(in.Text, bot)
	}
	if e.Type == Edit || e.Type == Delete {
		in.Change = e.Type
	}
	if e.Type == Delete {
		in.ID = d.MessageID
		return in, in.ID > 0
	}
	if m.IsSystem || m.Forward != nil || m.ID < 1 || m.AuthorID != in.Author || m.ChatID != d.Chat.ID {
		return Input{}, false
	}
	if e.Type == Command {
		if d.Command.ID < 1 {
			return Input{}, false
		}
		in.Action = strings.TrimPrefix(d.Command.Command, "/")
		in.CommandID = d.Command.ID
		return in, knownCommand(in.Action)
	}
	var params struct {
		Reply json.RawMessage   `json:"REPLY_ID"`
		Files []json.RawMessage `json:"FILE_ID"`
	}
	if len(m.Params) > 0 && !bytes.Equal(bytes.TrimSpace(m.Params), []byte("[]")) && json.Unmarshal(m.Params, &params) != nil {
		return Input{}, false
	}
	in.Reply = number(params.Reply)
	if in.Reply != 0 {
		for _, item := range d.AdditionalMessages {
			if item.ID != in.Reply || item.ChatID != d.Chat.ID || item.AuthorID <= 0 || item.IsSystem {
				continue
			}
			in.ReplyAuthor = item.AuthorID
			quoted := []rune(strings.ReplaceAll(item.Text, "\x00", "�"))
			in.Quote = string(quoted[:min(len(quoted), 1024)])
			break
		}
	}
	for _, f := range params.Files {
		if i := number(f); i > 0 {
			in.Files = append(in.Files, i)
		}
	}
	return in, strings.TrimSpace(in.Text) != "" || len(in.Files) > 0 || e.Type == Edit
}

// Treat agent output as text. Neutralize executable Bitrix BB codes.
var activeTags = regexp.MustCompile(`(?i)\[/?(?:user|chat|send|put|call|icon|img|url|context|disk|file|attach|command)(?:[= \]]|$)`)

func Parts(text string) []string {
	text = activeTags.ReplaceAllStringFunc(text, func(tag string) string { return "［" + tag[1:] })
	runes := []rune(strings.ReplaceAll(text, "\x00", "�"))
	var parts []string
	for len(runes) > 0 {
		n := min(len(runes), 20000)
		parts = append(parts, string(runes[:n]))
		runes = runes[n:]
	}
	return parts
}
