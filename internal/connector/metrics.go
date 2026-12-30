package connector

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/store/db"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Keep per-chat identifiers out of metrics.
type metrics struct {
	registry                                                  *prometheus.Registry
	poll, sample, pending, oldest, active, cancelling, queued prometheus.Gauge
	sends, retries, failures, discarded                       prometheus.Counter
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
		registry:   r,
		poll:       gauge("last_poll_timestamp_seconds", "Unix time of the last successfully committed Bitrix24 poll, including empty pages."),
		sample:     gauge("queue_sample_timestamp_seconds", "Unix time of the last successful queue sample."),
		oldest:     gauge("oldest_input_age_seconds", "Age in seconds of the oldest queued message, including deferred batches, at the latest sample. Zero if unavailable."),
		pending:    gauge("pending_inputs", "Individual queued messages at the latest sample, including each message in a deferred batch."),
		active:     gauge("active_runs", "Dialogs with an active Orpheus run ID at the latest sample."),
		cancelling: gauge("pending_cancellations", "Dialogs waiting for cancellation or reconciliation at the latest sample."),
		queued:     gauge("pending_deliveries", "Outgoing message parts waiting to be sent or retried at the latest sample."),
		sends:      counter("delivery_attempts_total", "Calls to Bitrix24 to send replies or answer commands, including retries."),
		failures:   counter("delivery_errors_total", "Delivery attempts that returned an error or no confirmation."),
		retries:    counter("delivery_retries_total", "Additional delivery attempts for a previously attempted message part."),
		discarded:  counter("delivery_discarded_total", "Message parts discarded on commit after a failed predecessor, access change, dialog reset or progress cancellation."),
	}
}

func (c *Connector) sampleQueue(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	stats, err := db.New(c.DB).QueueStats(ctx, c.source)
	if err != nil {
		return err
	}
	m := c.metrics
	m.pending.Set(float64(stats.Pending))
	age := 0.0
	if stats.OldestMs > 0 {
		age = max(0, time.Since(time.UnixMilli(stats.OldestMs)).Seconds())
	}
	m.oldest.Set(age)
	m.active.Set(float64(stats.Active))
	m.cancelling.Set(float64(stats.Cancelling))
	m.queued.Set(float64(stats.Queued))
	m.sample.SetToCurrentTime()
	return nil
}

// SystemHandler serves private process information without querying dependencies.
func (c *Connector) SystemHandler() http.Handler { return SystemHandler([]*Connector{c}) }

func SystemHandler(bots []*Connector) http.Handler {
	registry := prometheus.NewRegistry()
	for i, c := range bots {
		var collector prometheus.Collector = c.metrics.registry
		if len(bots) > 1 {
			collector = prometheus.WrapCollectorWith(prometheus.Labels{"slot": strconv.Itoa(i + 1)}, collector)
		}
		registry.MustRegister(collector)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 4}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		for _, c := range bots {
			if !c.ready.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
