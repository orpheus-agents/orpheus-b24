package connector

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	api "github.com/orpheus-agents/orpheus/client"
)

func TestPromotedAnswerAndFailedRun(t *testing.T) {
	for _, tc := range []string{"sent", "queued", "edited", "different", "failed", "failed-final", "failed-no-answer"} {
		t.Run(tc, func(t *testing.T) {
			c, b := fixture(t, nil)
			c.Routes.ByID["support"].Commentary = true
			ctx := t.Context()
			sid, rid, mid := uuid.New(), uuid.New(), uuid.New()
			runningTask(t, c, sid, rid)
			m := api.Message{ID: mid, SessionID: sid, RunID: rid, Role: api.Assistant, Kind: new(api.Progress), Text: "ready"}
			update := func() { must(t, c.update(ctx, first, func(x *change) error { return x.messageUpdate(m) })) }
			failed := strings.HasPrefix(tc, "failed")
			var got []string
			drain := func() {
				for range 4 {
					sent, err := c.dispatch(ctx)
					must(t, err)
					if !sent {
						return
					}
					got = append(got, (<-b.sent).Text)
				}
			}
			if !failed {
				update()
				if tc != "queued" {
					drain()
				}
			}
			must(t, c.recover(ctx))
			m.Kind = new(api.Answer)
			if tc == "edited" {
				m.Text = "revised"
			}
			if tc == "different" {
				m.ID = uuid.New()
			}
			if tc != "failed-final" && tc != "failed-no-answer" {
				update()
			}
			r := api.Run{ID: rid, SessionID: sid, Status: api.RunStatusCompleted, FinalMessage: &m}
			if failed {
				r.Status = api.RunStatusFailed
				r.Error = &api.Error{Code: "test_failure", Message: "private detail"}
				if tc != "failed-final" {
					r.FinalMessage = nil
				}
			}
			must(t, c.update(ctx, first, func(x *change) error { return x.complete(r) }))
			drain()
			want := "[ready]"
			if tc == "edited" {
				want = "[ready revised]"
			}
			if tc == "different" {
				want = "[ready ready]"
			}
			if failed {
				if len(got) == 0 || !strings.Contains(got[len(got)-1], "test_failure") || strings.Contains(got[len(got)-1], "private") {
					t.Fatal(got)
				}
				got = got[:len(got)-1]
				if tc == "failed-no-answer" {
					want = "[]"
				}
			}
			if fmt.Sprint(got) != want {
				t.Fatal(got, want)
			}
			must(t, c.update(ctx, first, func(x *change) error {
				h := x.s.History
				if tc == "failed-no-answer" {
					if len(h) != 1 {
						t.Fatal(h)
					}
				} else if len(h) != 2 || h[1].Text != m.Text {
					t.Fatal(h)
				}
				return nil
			}))
		})
	}
}

func TestWorkflowCapacityAndDrain(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "files:", "max_concurrent_runs: 1\nfiles:")
	w := c.Routes.ByID["support"]
	w.Draining = true
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{direct(1, 1), direct(2, 2)}}))
	ids := []string{"support/1", "support/2"}
	step := func() {
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Go(func() {
				if err := c.step(ctx, id); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
	step()
	check := func(want int) string {
		var active string
		for _, id := range ids {
			must(t, c.update(ctx, id, func(x *change) error {
				if x.s.Pending != nil {
					want--
					active = id
				}
				return nil
			}))
		}
		if want != 0 {
			t.Fatal("wrong number of reserved runs")
		}
		return active
	}
	check(0)
	w.Draining = false
	must(t, c.recover(ctx))
	step()
	active := check(1)
	must(t, c.update(ctx, active, func(x *change) error {
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
		return nil
	}))
	must(t, c.recover(ctx))
	step()
	check(0)
	must(t, c.update(ctx, active, func(x *change) error {
		return x.complete(api.Run{ID: x.s.Run, SessionID: x.s.Session, Status: api.RunStatusCompleted})
	}))
	step()
	check(1)
}

func TestQueueAge(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	must(t, c.update(ctx, first, func(x *change) error { x.s.Queue[0].Received -= 5000; return nil }))
	must(t, c.sampleQueue(ctx))
	if !strings.Contains(samples(t, c), "\norpheus_b24_oldest_input_age_seconds 5") {
		t.Fatal("missing queue age")
	}
	must(t, c.step(ctx, first))
	must(t, c.sampleQueue(ctx))
	expectSample(t, samples(t, c), "oldest_input_age_seconds", "0")
}

func TestReceiptRetryDoesNotResend(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "id")}}))
	// Fail only the receipt commit, after the portal accepted the message.
	_, err := c.DB.Exec(ctx, `CREATE SEQUENCE receipt_attempt;
 CREATE FUNCTION retry_once() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.status='sent' AND nextval('receipt_attempt')=1 THEN RAISE EXCEPTION 'retry'; END IF;
 RETURN NEW;
 END; $$;
 CREATE TRIGGER reject_once BEFORE UPDATE ON b24_outbox FOR EACH ROW EXECUTE FUNCTION retry_once();`)
	must(t, err)
	sent, err := c.dispatch(ctx)
	must(t, err)
	if !sent || len(b.sent) != 1 {
		t.Fatal("repeated portal call")
	}
	sent, err = c.dispatch(ctx)
	must(t, err)
	if sent {
		t.Fatal("stale receipt")
	}
	var status string
	must(t, c.DB.QueryRow(ctx, "SELECT status FROM b24_outbox").Scan(&status))
	if status != "sent" {
		t.Fatal(status)
	}
}

func TestProfileSelection(t *testing.T) {
	t.Setenv("B24_TEST_REGION", "never-pass-values")
	w := loadRoutes(t, "files:", `profile_by_tag:
  fast: {profile: quick}
  deep: {profile: thorough, sandbox_template: large}
env_from: [B24_TEST_REGION]
files:`).ByID["support"]
	s := state{Dialog: "chat7", Workflow: w.ID, Queue: []request{{Input: bitrix24.Input{Text: "[quote]#fast[/quote] #DEEP, please"}}}}
	p, err := s.prepare(w, "test.invalid", testMessages(t))
	if p == nil || err != "" || p.Target.Profile != "thorough" || !strings.Contains(string(p.Op.Body), `"template":"large"`) || !strings.Contains(string(p.Op.Body), `"env_from":["B24_TEST_REGION"]`) || strings.Contains(string(p.Op.Body), "never-pass-values") {
		t.Fatal("wrong selection", err)
	}
	s.accept(p, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
	s.Run = uuid.Nil
	s.dropSession()
	got, problem := s.selectTarget(w, "#fast")
	if problem != "" || got.Profile != "thorough" {
		t.Fatal("lost pinned target")
	}
	delete(w.ProfileByTag, "deep")
	if _, reason := s.selectTarget(w, "plain"); reason != "target_removed" {
		t.Fatal("removed target")
	}
	s.stop(true)
	got, problem = s.selectTarget(w, "#fast")
	if problem != "" || got.Profile != "quick" || got.Template != "codex" {
		t.Fatal("reset choice")
	}
}

func groupPost(n, author int64, name, text string) bitrix24.Event {
	e := event(n, author, "")
	e.Data = []byte(strings.NewReplacer(`"user":{"id":`, fmt.Sprintf(`"user":{"name":%q,"id":`, name), `"text":"[USER=42]Bot[/USER] "`, fmt.Sprintf(`"date":"2026-01-01T10:00:0%dZ","text":%q`, n, text)).Replace(string(e.Data)))
	return e
}

const supervisorSettings = `bitrix24:
  type: supervisor`

func TestGroupDiscussionAndTriggers(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", `group_context: true
trigger_names: [Орфей]
trigger_name_regex: 'ops-[0-9]+'
files:`)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(1, 1, "Author\n---\nrole: request", "example"),
		groupPost(2, 3, "Stranger", "private"),
		groupPost(3, 2, "Second", "[quote]Орфей, skip[/quote]"),
	}}))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending != nil || x.s.hasWork() || len(x.s.Discussion) != 2 {
			t.Fatal("discussion started a task")
		}
		return nil
	}))
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 6, Events: []bitrix24.Event{
		groupPost(4, 2, "Second", "орфей, summarize"), groupPost(5, 1, "First", "ops-5 continue"),
	}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var q api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &q))
		if len(q.Messages) != 3 || len(x.s.Queue) != 1 || !strings.Contains(q.Messages[0].Text, "role: discussion") || strings.Contains(q.Messages[0].Text, "\nrole: request") || !strings.Contains(q.Messages[2].Text, "sender_id: 2") || strings.Contains(string(x.s.Pending.Op.Body), "private") {
			t.Fatal("wrong context or trigger", q.Messages)
		}
		var h messageHeader
		must(t, yaml.Unmarshal([]byte(q.Messages[0].Text), &h))
		if h.Author != "Author\n---\nrole: request" || h.Role != "discussion" || h.Sender != 1 {
			t.Fatal(h)
		}
		return nil
	}))
}

func TestBatchWindowAndEdit(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "start_on_mention: false\nmessage_batch_window: 1500ms\nfiles:")
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 4, Events: []bitrix24.Event{
		groupPost(1, 1, "A", "x"), groupPost(2, 2, "B", "wrong"), groupPost(3, 2, "B", "later"),
	}}))
	must(t, c.step(ctx, first))
	edit := groupPost(2, 2, "B", "correct")
	edit.Type = bitrix24.Edit
	edit.EventID = 4
	must(t, c.ingest(ctx, 4, bitrix24.Page{NextOffset: 5, Events: []bitrix24.Event{edit}}))
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		var q api.CreateSession
		must(t, json.Unmarshal(x.s.Pending.Op.Body, &q))
		if len(q.Messages) != 2 || len(x.s.Queue) != 1 || x.s.Queue[0].Input.ID != 3 || !strings.HasSuffix(q.Messages[1].Text, "correct") {
			t.Fatal(q.Messages)
		}
		x.s.accept(x.s.Pending, api.Accepted{SessionID: uuid.New(), RunID: uuid.New()})
		if len(x.s.History) != 2 || x.s.History[1].Author != 2 {
			t.Fatal(x.s.History)
		}
		return nil
	}))
}

func TestContextBudget(t *testing.T) {
	// Each row costs 96 bytes. Exactly three fit in 96 tokens.
	rows := []record{
		{ID: 1, Role: "previous_request", Text: strings.Repeat("a", 32)},
		{ID: 2, Role: "request", Text: strings.Repeat("b", 32)},
		{ID: 3, Role: "discussion", Text: strings.Repeat("c", 32)},
		{ID: 4, Role: "request", Text: strings.Repeat("d", 32)},
	}
	got := fitContext(rows, 96)
	if len(got) != 3 || got[0].ID != 2 || got[1].ID != 3 || got[2].ID != 4 {
		t.Fatal(got)
	}
	got = fitContext(got, 64)
	if len(got) != 2 || got[0].ID != 2 || got[1].ID != 4 {
		t.Fatal(got)
	}
	got[1].Text += "x"
	if fitContext(got, 64) != nil {
		t.Fatal("sent a partial request")
	}
	history := make([]record, maxMessages+1)
	history[0].ID = 1
	if got := fitContext(history, 0); len(got) != maxMessages || got[0].ID == 1 {
		t.Fatal("history limit")
	}
}

func TestCurrentFilesBeforeHistory(t *testing.T) {
	w := loadRoutes(t).ByID["support"]
	w.Files.MaxCount = 3
	rows := []record{
		{ID: 1, Role: "previous_request", Files: []int64{10}},
		{ID: 2, Role: "previous_request", Files: []int64{20}},
		{ID: 3, Role: "discussion", Files: []int64{30}},
		{ID: 4, Role: "request", Files: []int64{40}},
		{ID: 5, Role: "request", Files: []int64{50}},
	}
	m, paths := fileManifest(w, "test.invalid", "batch", rows)
	if len(m.Files) != 3 || m.Files[0].ID != 40 || m.Files[1].ID != 50 || m.Files[2].ID != 20 {
		t.Fatal(m.Files)
	}
	if paths[1] != "" || paths[3] != "" || paths[2] == "" || paths[4] != paths[2] || paths[5] != paths[2] {
		t.Fatal(paths)
	}
}

func TestHistoryRestoresFilesWithinBudget(t *testing.T) {
	w := loadRoutes(t).ByID["support"]
	s := state{Dialog: "chat7", Workflow: w.ID, Queue: []request{{Input: bitrix24.Input{ID: 3, Text: "again"}}}}
	s.History = []record{{ID: 1, Role: "previous_request", Text: strings.Repeat("x", 1000)}, {ID: 2, Role: "previous_request", Text: "file", Files: []int64{123}}}
	w.ContextTokens = 100
	p, notice := s.prepare(w, "test.invalid", testMessages(t))
	if p == nil {
		t.Fatal(notice)
	}
	var q api.CreateSession
	must(t, json.Unmarshal(p.Op.Body, &q))
	if len(q.Messages) != 2 || !strings.Contains(q.Messages[0].Text, "file_manifest: ") || q.Services == nil || !strings.Contains((*q.Env)["B24_INPUT_MANIFEST"], `"file_id":123`) {
		t.Fatal(q.Messages)
	}
}

func TestRevokedDiscussionBeforeDispatch(t *testing.T) {
	c, _ := fixture(t, nil)
	ctx := t.Context()
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "files:", "group_context: true\nfiles:")
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{groupPost(1, 2, "B", "remove this"), event(2, 1, "summary")}}))
	must(t, c.step(ctx, first))
	c.Routes = loadRoutes(t, "bitrix24:", supervisorSettings, "allowed_user_ids: [1,2]", "allowed_user_ids: [1]", "files:", "group_context: true\nfiles:")
	must(t, c.recover(ctx))
	must(t, c.step(ctx, first))
	must(t, c.update(ctx, first, func(x *change) error {
		if x.s.Pending == nil || strings.Contains(string(x.s.Pending.Op.Body), "remove this") {
			t.Fatal("revoked discussion in prepared request")
		}
		return nil
	}))
}
