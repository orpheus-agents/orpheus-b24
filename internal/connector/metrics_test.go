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
	c.SystemHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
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
	handler := c.SystemHandler()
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
