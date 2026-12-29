package connector

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Each process owns one bot. Keep per-chat identifiers out of metrics.
type metrics struct {
	handler                                           http.Handler
	poll, sample, pending, active, cancelling, queued prometheus.Gauge
	sends, retries, failures, discarded               prometheus.Counter
}

func newMetrics() *metrics {
	r := prometheus.NewRegistry()
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "orpheus_b24", Name: name, Help: help})
		r.MustRegister(g)
		return g
	}
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: "orpheus_b24", Name: name, Help: help})
		r.MustRegister(c)
		return c
	}
	return &metrics{
		handler:    promhttp.HandlerFor(r, promhttp.HandlerOpts{MaxRequestsInFlight: 4}),
		poll:       gauge("last_poll_timestamp_seconds", "Unix time of the last successfully committed Bitrix24 poll, including empty pages."),
		sample:     gauge("queue_sample_timestamp_seconds", "Unix time of the last successful queue sample."),
		pending:    gauge("pending_inputs", "Queued input messages waiting for preparation at the latest sample."),
		active:     gauge("active_runs", "Dialogs with an active Orpheus run ID at the latest sample."),
		cancelling: gauge("pending_cancellations", "Dialogs waiting for cancellation or reconciliation at the latest sample."),
		queued:     gauge("pending_deliveries", "Outgoing message parts waiting to be sent or retried at the latest sample."),
		sends:      counter("delivery_attempts_total", "Calls to Bitrix24 to send replies or answer commands, including retries."),
		failures:   counter("delivery_errors_total", "Delivery attempts that returned an error or no confirmation."),
		retries:    counter("delivery_retries_total", "Additional delivery attempts for a previously attempted message part."),
		discarded:  counter("delivery_discarded_total", "Parts discarded before dispatch or retry due to a failed predecessor, access change, dialog reset or expired progress."),
	}
}

func (c *Connector) sampleQueue(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var pending, active, cancelling, queued int64
	err := c.DB.QueryRow(ctx, `SELECT
  COALESCE(sum(jsonb_array_length(NULLIF(state->'Queue','null'::jsonb))),0),
  count(*) FILTER(WHERE state ? 'Run'),
  count(*) FILTER(WHERE state->>'Cancel' IS NOT NULL),
  (SELECT count(*) FROM b24_outbox WHERE source=$1 AND status='queued')
  FROM b24_dialogs WHERE source=$1`, c.source).Scan(&pending, &active, &cancelling, &queued)
	if err != nil {
		return err
	}
	m := c.metrics
	m.pending.Set(float64(pending))
	m.active.Set(float64(active))
	m.cancelling.Set(float64(cancelling))
	m.queued.Set(float64(queued))
	m.sample.SetToCurrentTime()
	return nil
}

// SystemHandler serves private process information without querying dependencies.
func (c *Connector) SystemHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", c.metrics.handler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !c.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
