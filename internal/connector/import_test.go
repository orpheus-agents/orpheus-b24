package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
	api "github.com/orpheus-agents/orpheus/client"
)

func TestImportPendingTracksReset(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	file := event(2, 1, "photo")
	file.Data = []byte(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":[19]}`, 1))
	runningTask(t, c, uuid.New(), uuid.New(), file)
	var check db.ImportPendingParams
	must(t, c.update(ctx, first, func(x *change) error {
		p, notice, _ := x.s.prepare(c.Routes.Chat("chat7"), c.Portal, c.messages, true)
		if p == nil || p.Import == nil {
			t.Fatal(notice)
		}
		x.s.Pending = p
		x.s.Queue = nil
		check = db.ImportPendingParams{Source: c.source, ID: first, OperationKey: p.Op.Key.String(), SessionID: p.Op.SessionID.String(), RunID: p.Op.RunID.String()}
		return nil
	}))
	q := db.New(c.DB)
	pending, err := q.ImportPending(ctx, check)
	must(t, err)
	if !pending {
		t.Fatal("valid import rejected")
	}
	must(t, c.ingest(ctx, 3, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, "new")}}))
	pending, err = q.ImportPending(ctx, check)
	must(t, err)
	if pending {
		t.Fatal("import survived reset")
	}
}

func TestFileBatchAcrossReloadBeforePost(t *testing.T) {
	for _, stage := range []string{"imported", "disabled", "finalizing", "cancelling", "starting"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			c, _ := fixture(t, nil)
			sid, rid := uuid.New(), uuid.New()
			file := groupPost(2, 1, "A", "[USER=42]Bot[/USER] file")
			file.Data = []byte(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":[19]}`, 1))
			runningTask(t, c, sid, rid, file, groupPost(3, 1, "A", "[USER=42]Bot[/USER] caption"),
				groupPost(4, 2, "B", "[USER=42]Bot[/USER] later"))
			if stage != "disabled" {
				c.Box = &sandbox.Access{}
			}
			if stage == "finalizing" || stage == "cancelling" || stage == "starting" {
				must(t, c.update(ctx, first, func(x *change) error {
					return x.runUpdate(api.Run{ID: rid, SessionID: sid, Status: api.RunStatus(stage)})
				}))
			}
			c.Routes.Chat("chat7").BatchWindow = time.Second
			must(t, c.step(ctx, first))
			if stage == "imported" {
				// Persist the manifest receipt before the worker reserves the POST.
				must(t, c.update(ctx, first, func(x *change) error {
					p := x.s.Pending
					if p == nil || !p.Unsent || p.Import == nil || len(p.Request.Messages) != 2 {
						t.Fatal("missing live file batch")
					}
					p.Import = nil
					return nil
				}))
			}
			c.Routes = loadRoutes(t) // Reload with a zero batch window.
			must(t, c.recover(ctx))
			must(t, c.update(ctx, first, func(x *change) error {
				if stage != "imported" {
					if x.s.Pending != nil || len(x.s.Queue) != 2 || len(x.s.Queue[0].Messages) != 2 {
						t.Fatal("lost deferred file batch on reload")
					}
					if x.s.Queue[0].WaitForEnd != (stage != "starting") {
						t.Fatal("wrong run selected for file batch")
					}
				}
				if stage == "starting" {
					return x.runUpdate(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusRunning})
				}
				return x.runUpdate(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted})
			}))
			must(t, c.step(ctx, first))
			must(t, c.update(ctx, first, func(x *change) error {
				p := x.s.Pending
				if p == nil || len(x.s.Queue) != 1 || !x.s.Queue[0].contains(4, 2) {
					t.Fatal("deferred batch changed queue order")
				}
				if stage == "starting" {
					if p.Op.RunID != rid || p.Import == nil || len(p.Request.Messages) != 2 {
						t.Fatal("starting run did not receive the complete clarification")
					}
					return nil
				}
				if p.Op.RunID != uuid.Nil {
					t.Fatal("submitted to the finished run")
				}
				var run api.CreateRun
				must(t, json.Unmarshal(p.Op.Body, &run))
				if len(run.Messages) != 2 || !strings.Contains(run.Messages[0].Text, "file_manifest:") || !strings.HasSuffix(run.Messages[1].Text, "caption") {
					t.Fatal("lost file or caption")
				}
				return nil
			}))
		})
	}
}

func TestInterruptBlockedImport(t *testing.T) {
	for _, cmd := range []string{"stop", "new", "lost", "completed"} {
		t.Run(cmd, func(t *testing.T) {
			started := make(chan struct{})
			interrupted := make(chan struct{})
			release := make(chan struct{})
			cancelled := make(chan struct{})
			sid, rid := uuid.New(), uuid.New()
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/cancel") {
					close(cancelled)
					_ = json.NewEncoder(w).Encode(api.Cancelled{RunID: rid, Status: api.RunStatusCancelled})
					return
				}
				if strings.HasSuffix(r.URL.Path, "/events/stream") || strings.HasSuffix(r.URL.Path, rid.String()) {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"error":{"code":"session_not_found"}}`))
					return
				}
				close(started)
				select {
				case <-r.Context().Done():
					close(interrupted)
				case <-release:
				}
			})
			defer close(release)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			c.Box = &sandbox.Access{}
			file := event(2, 1, "photo")
			file.Data = []byte(strings.Replace(string(file.Data), `"params":[]`, `"params":{"FILE_ID":[19]}`, 1))
			sub := runningTask(t, c, sid, rid, file)
			must(t, c.step(ctx, first))
			done := make(chan error, 1)
			go func() { done <- c.step(ctx, first) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("import did not start")
			}

			switch cmd {
			case "lost":
				must(t, c.observe(ctx, sub))
			case "completed":
				must(t, c.update(ctx, first, func(x *change) error {
					return x.runUpdate(api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted})
				}))
			default:
				page := bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{command(3, cmd)}}
				_, err := c.DB.Exec(ctx, "ALTER TABLE b24_sources ADD CONSTRAINT force_rollback CHECK (next_offset < 4)")
				must(t, err)
				if c.ingest(ctx, 3, page) == nil {
					t.Fatal("expected a rolled back page")
				}
				_, err = c.DB.Exec(ctx, "ALTER TABLE b24_sources DROP CONSTRAINT force_rollback")
				must(t, err)
				select {
				case <-interrupted:
					t.Fatal("rolled back command stopped the import")
				case <-time.After(50 * time.Millisecond):
				}
				must(t, c.ingest(ctx, 3, page))
			}
			select {
			case <-interrupted:
			case <-time.After(2 * time.Second):
				t.Fatal("command blocked behind import")
			}
			must(t, <-done)
			if cmd == "lost" || cmd == "completed" {
				must(t, c.recover(ctx))
				must(t, c.update(ctx, first, func(x *change) error {
					s := &x.s
					if s.active() || s.Pending != nil || len(s.Queue) != 1 || !s.Queue[0].contains(2, 1) || s.Queue[0].fileCount() != 1 {
						t.Fatal("lost or duplicated the pending attachment")
					}
					return nil
				}))
				return
			}
			must(t, c.update(ctx, first, func(x *change) error {
				if x.s.Cancel == nil || x.s.Cancel.RunID != rid || x.s.Pending != nil || len(x.s.Queue) != 0 {
					t.Fatal("import replaced a committed cancellation")
				}
				return nil
			}))
			must(t, c.step(ctx, first))
			select {
			case <-cancelled:
			default:
				t.Fatal("cancellation did not reach Orpheus")
			}
		})
	}
}
