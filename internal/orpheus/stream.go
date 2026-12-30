package orpheus

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	api "github.com/orpheus-agents/orpheus/client"
)

// A feed entry carries an Orpheus SDK event and the sequence number that
// may be committed only after the connector has applied the event.
type Update struct {
	Sequence int64
	Value    any
}

// caughtUp is called when the core has drained committed events for the session.
func (c *Client) Follow(ctx context.Context, session uuid.UUID, after int64, consume func(Update) error, caughtUp func() error) error {
	position := strconv.FormatInt(after, 10)
	live, closeStream := context.WithCancel(ctx)
	defer closeStream()
	const silence = 45 * time.Second
	// The core writes a heartbeat even when the run produces no messages.
	idle := time.AfterFunc(silence, closeStream)
	defer idle.Stop()
	response, err := c.stream.StreamEvents(live, session, &api.StreamEventsParams{After: &position}, func(_ context.Context, r *http.Request) error {
		r.Header.Set("Accept", "text/event-stream")
		return nil
	})
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return responseError(response)
	}
	format, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if format != "text/event-stream" {
		return errResponse
	}
	reader := bufio.NewReader(response.Body)
	for {
		frame, err := readFrame(reader)
		if err != nil {
			return err
		}
		idle.Reset(silence)
		if len(frame.data) == 0 {
			if frame.keepAlive && caughtUp != nil {
				if err := caughtUp(); err != nil {
					return err
				}
			}
			continue
		}
		update, err := frame.decode(session)
		if err != nil {
			return err
		}
		if update.Sequence <= after {
			continue
		}
		if err = consume(update); err != nil {
			return err
		}
		after = update.Sequence
	}
}

type frame struct {
	id, kind  string
	data      []byte
	keepAlive bool
}

// Orpheus delimits records with an empty line. EOF halfway through one
// leaves the last committed cursor intact for replay.
func readFrame(r *bufio.Reader) (frame, error) {
	var f frame
	var line []byte
	remaining := 32 << 20
	for {
		fragment, err := r.ReadSlice('\n')
		remaining -= len(fragment)
		if remaining < 0 {
			return frame{}, errors.New("oversized Orpheus stream record")
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			line = append(line, fragment...)
			continue
		}
		if err != nil {
			if err == io.EOF {
				return frame{}, io.ErrUnexpectedEOF
			}
			return frame{}, err
		}
		line = append(line, fragment...)
		field := bytes.TrimRight(line, "\r\n")
		if len(field) == 0 {
			return f, nil
		}
		name, value, _ := bytes.Cut(field, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(name) {
		case "":
			f.keepAlive = bytes.Equal(value, []byte("keep-alive"))
		case "id":
			f.id = string(value)
		case "event":
			f.kind = string(value)
		case "data":
			f.data = append(append(f.data, value...), '\n')
		}
		line = line[:0]
	}
}

// Replay reads the same session log without a long-lived connection.
// The caller commits each update using the same cursor as the live stream.
func (c *Client) Replay(ctx context.Context, session uuid.UUID, after int64, consume func(Update) error) error {
	for {
		cursor := strconv.FormatInt(after, 10)
		resp, err := c.api.GetEvents(ctx, session, &api.GetEventsParams{After: &cursor})
		var page struct {
			Items   []json.RawMessage
			HasMore bool   `json:"has_more"`
			Next    string `json:"next_cursor"`
		}
		if err := read(resp, err, &page, http.StatusOK); err != nil {
			return err
		}
		if page.Items == nil || page.HasMore && len(page.Items) == 0 {
			return errResponse
		}
		for _, raw := range page.Items {
			update, err := decodeEvent(raw, session, "", "")
			if err != nil || update.Sequence <= after {
				return errResponse
			}
			if err := consume(update); err != nil {
				return err
			}
			after = update.Sequence
		}
		if page.Next != strconv.FormatInt(after, 10) {
			return errResponse
		}
		if !page.HasMore {
			return nil
		}
	}
}

func (f frame) decode(session uuid.UUID) (Update, error) {
	if f.id == "" {
		return Update{}, errResponse
	}
	return decodeEvent(f.data, session, f.id, f.kind)
}

func decodeEvent(data []byte, session uuid.UUID, id, kind string) (Update, error) {
	var header struct {
		ID, Type string
		Session  uuid.UUID `json:"session_id"`
		Data     json.RawMessage
	}
	if json.Unmarshal(data, &header) != nil || header.Session != session ||
		(id != "" && header.ID != id) || (kind != "" && header.Type != kind) || len(header.Data) == 0 || header.Data[0] != '{' {
		return Update{}, errResponse
	}
	n, err := strconv.ParseInt(header.ID, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != header.ID {
		return Update{}, errResponse
	}
	var event api.Event
	if err = json.Unmarshal(data, &event); err != nil {
		return Update{}, err
	}
	payload, err := event.ValueByDiscriminator()
	if err != nil {
		return Update{}, err
	}
	switch v := payload.(type) {
	case api.RunEvent:
		if v.Data.SessionID != session || v.Data.ID == uuid.Nil || !v.Data.Status.Valid() {
			return Update{}, errResponse
		}
	case api.MessageEvent:
		m := v.Data
		if m.SessionID != session || m.RunID == uuid.Nil || m.ID == uuid.Nil || !m.Role.Valid() {
			return Update{}, errResponse
		}
	}
	return Update{Sequence: n, Value: payload}, nil
}
