package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	api "github.com/orpheus-agents/orpheus/client"
)

func samples(t *testing.T, c *Connector) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	SystemHandler([]*Connector{c}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	s := recorder.Body.String()
	if recorder.Code != 200 || strings.Contains(s, "chat7") || strings.Contains(s, "private details") {
		t.Fatal("unsafe or unavailable metrics")
	}
	return s
}

func expectSample(t *testing.T, s, name, value string) {
	t.Helper()
	full := "orpheus_b24_" + name
	for _, part := range []string{"# HELP " + full + " ", "# TYPE " + full + " ", "\n" + full + " " + value + "\n"} {
		if !strings.Contains(s, part) {
			t.Fatalf("missing sample: %s\n%s", part, s)
		}
	}
}
func TestQueueSamplesAndCancellation(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	expectSample(t, samples(t, c), "last_poll_timestamp_seconds", "0")
	b.page = bitrix24.Page{NextOffset: 0, Events: []bitrix24.Event{}}
	_, err := c.poll(ctx)
	must(t, err)
	initial := samples(t, c)
	if strings.Contains(initial, "\norpheus_b24_last_poll_timestamp_seconds 0\n") {
		t.Fatal("empty poll not counted")
	}
	b.page = bitrix24.Page{NextOffset: 2, Events: nil}
	if _, err = c.poll(ctx); err == nil || samples(t, c) != initial {
		t.Fatal("invalid page advanced poll time")
	}
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "private details")}}))
	must(t, c.update(ctx, first, func(x *change) error {
		x.s.Session = uuid.New()
		x.s.Run = uuid.New()
		x.s.Status = api.RunStatusRunning
		return nil
	}))
	must(t, c.sampleQueue(ctx))
	snapshot := samples(t, c)
	expectSample(t, snapshot, "pending_inputs", "1")
	expectSample(t, snapshot, "active_runs", "1")
	expectSample(t, snapshot, "pending_cancellations", "0")
	if strings.Contains(snapshot, "\norpheus_b24_queue_sample_timestamp_seconds 0\n") {
		t.Fatal("missing freshness")
	}
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}}))
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if c.sampleQueue(cancelled) == nil || samples(t, c) != snapshot {
		t.Fatal("cancelled sample changed metrics")
	}
	must(t, c.sampleQueue(ctx))
	sample := samples(t, c)
	expectSample(t, sample, "pending_inputs", "0")
	expectSample(t, sample, "pending_deliveries", "1")
	expectSample(t, sample, "pending_cancellations", "1")
}

func TestDiscardedProgressOnStop(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	runningTask(t, c, uuid.New(), uuid.New())
	must(t, c.update(ctx, first, func(x *change) error {
		return x.emit("progress", strings.Repeat("x", 20001), 0)
	}))
	stop := bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "stop")}}
	must(t, c.ingest(ctx, 2, stop))
	must(t, c.ingest(ctx, 2, stop))
	expectSample(t, samples(t, c), "delivery_discarded_total", "2")
}

func TestDiscardedPartsCountOnlyCommittedChanges(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "help")}}))
	_, err := c.DB.Exec(ctx, "ALTER TABLE b24_sources ADD CONSTRAINT force_failure CHECK (next_offset < 3)")
	must(t, err)
	if err := c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "new")}}); err == nil {
		t.Fatal("expected page rollback")
	}
	expectSample(t, samples(t, c), "delivery_discarded_total", "0")
	if err := c.update(ctx, first, func(x *change) error {
		if err := x.clear(); err != nil {
			return err
		}
		return context.Canceled
	}); err == nil {
		t.Fatal("expected dialog rollback")
	}
	expectSample(t, samples(t, c), "delivery_discarded_total", "0")
	c.Routes = loadRoutes(t, "allowed_chat_ids: [7]", "allowed_chat_ids: []")
	must(t, c.recover(ctx))
	must(t, c.recover(ctx))
	expectSample(t, samples(t, c), "delivery_discarded_total", "1")
}

func TestDeliverySamples(t *testing.T) {
	c, b := fixture(t, nil)
	ctx := t.Context()
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{command(1, "help")}}))
	b.sendErr = &bitrix24.Error{Status: 429, Retry: time.Minute}
	_, err := c.dispatch(ctx)
	must(t, err)
	b.sendErr = nil
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET due=now()")
	must(t, err)
	ok, err := c.dispatch(ctx)
	must(t, err)
	if !ok {
		t.Fatal("retry not sent")
	}
	must(t, c.ingest(ctx, 2, bitrix24.Page{NextOffset: 3, Events: []bitrix24.Event{command(2, "help")}}))
	c.Routes = loadRoutes(t, "allowed_user_ids: [1,2]", "allowed_user_ids: [2]")
	ok, err = c.dispatch(ctx)
	must(t, err)
	if ok {
		t.Fatal("sent a revoked reply")
	}
	sample := samples(t, c)
	expectSample(t, sample, "delivery_attempts_total", "2")
	expectSample(t, sample, "delivery_retries_total", "1")
	expectSample(t, sample, "delivery_errors_total", "1")
	expectSample(t, sample, "delivery_discarded_total", "1")
}
func TestPrivateEndpoints(t *testing.T) {
	c := &Connector{metrics: newMetrics()}
	handler := SystemHandler([]*Connector{c})
	for _, tc := range []struct {
		path  string
		ready bool
		code  int
	}{
		{"/readyz", false, 503}, {"/healthz", false, 200}, {"/readyz", true, 200}, {"/", true, 404},
	} {
		c.ready.Store(tc.ready)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if res.Code != tc.code {
			t.Fatal(tc.path, res.Code)
		}
	}
}

func TestMultiBotEndpoints(t *testing.T) {
	a, b := &Connector{metrics: newMetrics()}, &Connector{metrics: newMetrics()}
	handler := SystemHandler([]*Connector{a, b})
	a.ready.Store(true)
	a.metrics.sends.Inc()
	for _, tc := range []struct {
		path string
		want int
	}{{"/readyz", 503}, {"/metrics", 200}, {"/readyz", 200}} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if recorder.Code != tc.want {
			t.Fatal(recorder.Code)
		}
		if tc.path == "/metrics" {
			if !strings.Contains(recorder.Body.String(), `delivery_attempts_total{slot="1"} 1`) || !strings.Contains(recorder.Body.String(), `delivery_attempts_total{slot="2"} 0`) {
				t.Fatal("merged counters")
			}
			b.ready.Store(true)
		}
	}
}
