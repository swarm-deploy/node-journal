// Package observability creates isolated Prometheus collectors for each process.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics contains bounded-cardinality collectors registered exactly once.
type Metrics struct {
	// Registry is owned by this runtime instance.
	Registry *prometheus.Registry
	// Ingested counts committed new events.
	Ingested prometheus.Counter
	// Deduplicated counts producer retries and duplicate source events.
	Deduplicated prometheus.Counter
	// Rejected counts events in failed append requests reaching the interceptor.
	Rejected prometheus.Counter
	// AppendDuration includes queue wait and commit.
	AppendDuration prometheus.Histogram
	// QueueDepth reports pending operations, excluding the active transaction.
	QueueDepth prometheus.Gauge
	// RetentionRuns counts cleanup cycles.
	RetentionRuns prometheus.Counter
	// RetentionErrors counts failed cleanup operations.
	RetentionErrors prometheus.Counter
	// Deleted counts retained events removed.
	Deleted prometheus.Counter
	// Oldest is the Unix timestamp of the oldest retained event (zero if empty).
	Oldest prometheus.Gauge
	// DatabaseSize includes SQLite and its WAL.
	DatabaseSize prometheus.Gauge
}

func NewMetrics(writable bool) *Metrics {
	r := prometheus.NewRegistry()
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: "node_journal_" + name, Help: help})
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: "node_journal_" + name, Help: help})
	}
	m := &Metrics{
		Registry:        r,
		Ingested:        counter("events_ingested_total", "Committed events."),
		Deduplicated:    counter("events_deduplicated_total", "Acknowledged duplicate events."),
		Rejected:        counter("events_rejected_total", "Events in rejected decoded append requests."),
		AppendDuration:  prometheus.NewHistogram(prometheus.HistogramOpts{Name: "node_journal_append_duration_seconds", Help: "Append queue and commit latency.", Buckets: prometheus.DefBuckets}),
		QueueDepth:      gauge("write_queue_depth", "Queued write operations."),
		RetentionRuns:   counter("retention_runs_total", "Retention cycles."),
		RetentionErrors: counter("retention_errors_total", "Failed retention operations."),
		Deleted:         counter("events_deleted_total", "Expired events deleted."),
		Oldest:          gauge("oldest_event_timestamp_seconds", "Oldest event source timestamp, zero if empty."),
		DatabaseSize:    gauge("database_size_bytes", "SQLite database and WAL size."),
	}
	r.MustRegister(m.Oldest, m.DatabaseSize)
	if writable {
		r.MustRegister(m.Ingested, m.Deduplicated, m.Rejected, m.AppendDuration, m.QueueDepth, m.RetentionRuns, m.RetentionErrors, m.Deleted)
	}
	return m
}
