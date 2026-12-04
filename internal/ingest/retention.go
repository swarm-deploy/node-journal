package ingest

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/swarm-deploy/node-journal/internal/config"
	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/observability"
)

// Retention owns scheduling; every deletion uses the ingestion writer.
type Retention struct {
	writer  *Writer
	config  config.Retention
	metrics *observability.Metrics
	log     *slog.Logger
}

func NewRetention(w *Writer, c config.Retention, m *observability.Metrics, log *slog.Logger) *Retention {
	return &Retention{w, c, m, log}
}
func (r *Retention) Run(ctx context.Context) {
	if r.config.Period == 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(r.config.CleanupInterval))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if err := r.Cleanup(ctx, now); err != nil && !errors.Is(err, context.Canceled) {
				r.log.ErrorContext(ctx, "retention cleanup failed", "error", err)
			}
		}
	}
}
func (r *Retention) Cleanup(ctx context.Context, now time.Time) error {
	if r.config.Period == 0 {
		return nil
	}
	r.metrics.RetentionRuns.Inc()
	cutoff := now.Add(-time.Duration(r.config.Period))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := r.writer.DeleteBefore(ctx, cutoff, r.config.BatchSize)
		if err != nil {
			// A saturated ingestion queue gets priority; resume next scheduled cycle.
			if errors.Is(err, journal.ErrQueueFull) {
				return nil
			}
			if !errors.Is(err, context.Canceled) {
				r.metrics.RetentionErrors.Inc()
			}
			return err
		}
		r.metrics.Deleted.Add(float64(n))
		if n < int64(r.config.BatchSize) {
			return nil
		}
		// Re-enqueue each small transaction behind already accepted ingestion work.
	}
}
