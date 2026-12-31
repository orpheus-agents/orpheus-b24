package connector

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	api "github.com/orpheus-agents/orpheus/client"
)

func TestEditsFilesAndRestart(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	edit := event(2, 1, "corrected")
	edit.Type = bitrix24.Edit
	edit.Data = json.RawMessage(strings.NewReplacer(`"id":2`, `"id":1`, `"params":[]`, `"params":{"FILE_ID":["123"]}`).Replace(string(edit.Data)))
	del := event(4, 1, "")
	del.Type = bitrix24.Delete
	del.Data = json.RawMessage(strings.Replace(string(del.Data), "{", `{"messageId":3,`, 1))
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{event(1, 1, "wrong"), edit, event(3, 1, "remove me"), del}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || len(x.s.Queue) != 0 {
			return errors.New("edit or delete failed")
		}
		var req api.CreateSession
		if err := json.Unmarshal(x.s.Pending.Op.Body, &req); err != nil {
			return err
		}
		if req.Configuration.Hooks == nil || req.Configuration.Hooks.BeforeRun == nil || *req.Configuration.Hooks.BeforeRun == "" || req.Env == nil {
			return errors.New("missing file hook or manifest")
		}
		if req.Services == nil || len(*req.Services) != 1 || (*req.Services)[0] != "bitrix24" || req.Configuration.Sandbox.Services != nil {
			return errors.New("wrong attachment permissions")
		}
		if !strings.Contains(req.Messages[0].Text, "corrected") || !strings.Contains((*req.Env)["B24_INPUT_MANIFEST"], `"file_id":123`) {
			return errors.New("wrong attachment message")
		}
		return nil
	}))
}

func TestQueuedFileAndRevokedAccess(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	file := event(1, 1, "photo")
	file.Data = json.RawMessage(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":["1001"]}`, 1))
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{file, event(2, 1, "wait")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		s := &x.s
		w := c.Routes.ByID[s.Workflow]
		s.Session = uuid.New()
		s.Run = uuid.New()
		s.Status = "running"
		s.Version = w.Version
		if p, notice, _ := s.prepare(w, c.Portal, c.messages, false); notice != "" || p != nil {
			return errors.New("file was submitted mid-run")
		}
		return x.complete(api.Run{ID: s.Run, SessionID: s.Session, Status: "completed", FinalMessage: &api.Message{Text: "hidden"}})
	}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || p.Op.SessionID == uuid.Nil || p.Op.RunID != uuid.Nil || !strings.Contains(string(p.Op.Body), "photo") || len(x.s.Queue) != 1 {
			return errors.New("file lost or overtaken")
		}
		return nil
	}))
	dir := t.TempDir()
	data, err := os.ReadFile("../../workflows/assistant.md")
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "empty.md"), []byte(strings.Replace(string(data), "bot_id: 456", "bot_id: 42", 1)), 0600))
	groups, err := config.LoadAll(dir)
	must(t, err)
	c.Routes = groups[0]
	must(t, c.recover(ctx))
	sent, err := c.dispatch(ctx)
	must(t, err)
	if sent || len(b.sent) != 0 {
		t.Fatal("published after access was revoked")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending != nil || len(x.s.Queue) > 0 || len(x.s.History) > 0 || x.s.Session != uuid.Nil {
			return errors.New("old input retained after revocation")
		}
		return nil
	}))
}

func TestRemovingQueuedFileUnblocksText(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	photo := event(2, 1, "photo")
	photo.Data = json.RawMessage(strings.Replace(string(photo.Data), `"params":[]`, `"params":{"FILE_ID":[56]}`, 1))
	page := bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{event(1, 1, "start"), photo, event(3, 2, "follow-up")}}
	must(t, c.ingest(ctx, 0, page))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New(), MessageID: uuid.New()})
		x.s.Status = api.RunStatusRunning
		return nil
	}))
	must(t, c.step(ctx, first))
	removed := event(4, 1, "")
	removed.Type = bitrix24.Delete
	removed.Data = json.RawMessage(strings.Replace(string(removed.Data), "{", `{"messageId":2,`, 1))
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{removed}}))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.due == nil || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 3 {
			t.Fatal("text still blocked after removing file")
		}
		return nil
	}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || x.s.Pending.Op.RunID != x.s.Run || !x.s.active() {
			t.Fatal("expected clarification in active run")
		}
		return nil
	}))
}

func TestV2ChangesBeforeDispatch(t *testing.T) {
	for _, action := range []string{bitrix24.Edit, bitrix24.Delete} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			photo := event(1, 1, "original")
			photo.Data = json.RawMessage(strings.Replace(string(photo.Data), `"params":[]`, `"params":{"FILE_ID":["123"]}`, 1))
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{photo, event(2, 2, "next")}}))
			must(t, c.step(ctx, first)) // Prepared in PostgreSQL, no POST yet.
			other := event(1, 2, "foreign edit")
			other.EventID, other.Type = 3, bitrix24.Edit
			must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{other}}))
			must(t, c.update(ctx, first, func(x *change) error {
				if p := x.s.Pending; p == nil || !p.Unsent || !strings.Contains(string(p.Op.Body), "original") {
					t.Fatal("a different author changed a prepared request")
				}
				return nil
			}))
			changeEvent := event(1, 1, "corrected")
			changeEvent.EventID, changeEvent.Type = 4, action
			want := "corrected"
			if action == bitrix24.Delete {
				changeEvent.Data = json.RawMessage(`{"bot":{"id":42},"chat":{"id":7,"dialogId":"chat7","type":"chat"},"user":{"id":1},"messageId":1}`)
				want = "next"
			}
			must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{changeEvent}}))
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Pending != nil || len(x.s.Queue) == 0 || x.s.Queue[len(x.s.Queue)-1].Messages[0].Input.ID != 2 || x.due == nil {
					t.Fatal("stale submission or lost next request")
				}
				p, notice, _ := x.s.prepare(c.Routes.Chat("chat7"), c.Portal, c.messages, false)
				if notice != "" || p == nil || !strings.Contains(string(p.Op.Body), want) || len(p.Request.Messages[0].Input.Files) != 0 {
					t.Fatal("wrong message or stale file after restart")
				}
				return nil
			}))
		})
	}
}

func TestQueuedFileWithdrawnBeforeRestart(t *testing.T) {
	for _, cmd := range []string{"stop", "new"} {
		t.Run(cmd, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			file := event(1, 1, "caption")
			file.Data = json.RawMessage(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":["123"]}`, 1))
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{file}}))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.Session, x.s.Run = uuid.New(), uuid.New()
				x.s.Status = api.RunStatusRunning
				x.s.Version = c.Routes.Chat("chat7").Version
				return nil
			}))
			must(t, c.step(ctx, first))
			must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{fromUser(2, 2, cmd)}}))
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Cancel == nil || x.s.Pending != nil || len(x.s.Queue) != 0 {
					t.Fatal("queued file or caption survived withdrawal")
				}
				return nil
			}))
		})
	}
}

func TestTooManyFiles(t *testing.T) {
	w := loadRoutes(t).Chat("chat7")
	item := queuedMessage{Input: bitrix24.Input{Files: []int64{1, 2, 3, 4, 5, 6}}}
	s := state{Queue: []request{single(item)}}
	if p, msg, _ := s.prepare(w, "test.invalid", testMessages(t), false); p != nil || !strings.Contains(msg, "5") {
		t.Fatal("file count not enforced", msg)
	}
}

func TestImportUnavailablePreservesBatchAndQueue(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	file := event(2, 1, "photo")
	file.Data = []byte(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":[58]}`, 1))
	runningTask(t, c, uuid.New(), uuid.New(), file, event(3, 2, "and this"), event(4, 2, "later"))
	var p submission
	must(t, c.update(ctx, first, func(x *change) error {
		w := c.Routes.Chat("chat7")
		w.BatchWindow = time.Second
		x.s.Queue[2].Messages[0].Received += 3000
		pending, notice, _ := x.s.prepare(w, c.Portal, c.messages, true)
		if pending == nil || notice != "" || pending.Import == nil || len(pending.Request.Messages) != 2 {
			t.Fatal("missing import")
		}
		x.s.Pending = pending
		x.s.Queue = x.s.Queue[2:]
		p = *pending
		return nil
	}))
	must(t, c.importFiles(ctx, first, p, time.Second))
	edit := event(3, 2, "revised")
	edit.EventID, edit.Type = 5, bitrix24.Edit
	must(t, c.ingest(ctx, 5, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{edit}}))
	must(t, c.recover(ctx))
	must(t, c.sampleQueue(ctx))
	snapshot := samples(t, c)
	expectSample(t, snapshot, "pending_inputs", "3")
	expectSample(t, snapshot, "active_runs", "1")
	must(t, c.update(ctx, first, func(x *change) error {
		batch := x.s.Queue[0]
		if !batch.WaitForEnd || len(batch.Messages) != 2 || !batch.contains(3, 2) {
			t.Fatal("lost batch")
		}
		x.s.Status = api.RunStatusCompleted
		x.s.Run = uuid.Nil
		return nil
	}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		p := x.s.Pending
		if p == nil || p.Import != nil || len(x.s.Queue) != 1 || x.s.Queue[0].Messages[0].Input.ID != 4 {
			t.Fatal("edited batch changed queue order")
		}
		var run api.CreateRun
		must(t, json.Unmarshal(p.Op.Body, &run))
		if len(run.Messages) != 2 || !strings.Contains(run.Messages[0].Text, "file_manifest:") || !strings.HasSuffix(run.Messages[1].Text, "revised") {
			t.Fatal("file and edited clarification did not enter the same run")
		}
		return nil
	}))
}

func TestRevokedHistoricalFile(t *testing.T) {
	for _, stage := range []string{"queued", "prepared", "uncertain", "not-restored"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{event(3, 1, "again")}}))
			must(t, c.update(ctx, first, func(x *change) error {
				x.s.History = []record{
					{Role: "previous_request", ID: 1, Author: 2, Text: "earlier", Files: []int64{123}},
					{Role: "previous_request", ID: 2, Author: 1, Text: "allowed", Files: []int64{456}},
				}
				return nil
			}))
			if stage == "not-restored" {
				c.Routes.ByID["support"].Files.MaxCount = 1
			}
			var original uuid.UUID
			if stage != "queued" {
				must(t, c.step(ctx, first))
				must(t, c.update(ctx, first, func(x *change) error {
					p := x.s.Pending
					original = p.Op.Key
					p.Unsent = stage == "prepared"
					return nil
				}))
			}
			c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]")
			if stage == "not-restored" {
				c.Routes.ByID["support"].Files.MaxCount = 1
			}
			must(t, c.recover(ctx))
			if stage == "queued" || stage == "prepared" {
				must(t, c.step(ctx, first))
			}
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if stage == "uncertain" {
					if x.s.Cancel == nil || x.s.Cancel.Key != original || p != nil {
						t.Fatal("replayed a request containing a revoked file")
					}
					return nil
				}
				if p == nil || stage == "not-restored" && p.Op.Key != original {
					t.Fatal("lost an authorized request")
				}
				var req api.CreateSession
				must(t, json.Unmarshal(p.Op.Body, &req))
				files := (*req.Env)["B24_INPUT_MANIFEST"]
				if strings.Contains(files, `"file_id":123`) || !strings.Contains(files, `"file_id":456`) {
					t.Fatal("restored the wrong attachments", files)
				}
				return nil
			}))
		})
	}
}
