package metrics

import (
	"context"
	"log/slog"
	"time"
)

// Run aligns flushes to five-minute boundaries plus FlushGrace. Maintenance has
// its own worker so catching up cannot postpone the next scheduled flush.
func (s *Service) Run(ctx context.Context, coldRetention time.Duration, log *slog.Logger) {
	maintenance := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runMaintenance(ctx, maintenance, coldRetention, log)
	}()
	defer func() { <-done }()
	maintenance <- struct{}{}
	for {
		next := nextFlush(time.Now())
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		for {
			if err := s.Flush(ctx, time.Now(), false); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.ErrorContext(ctx, "resource metrics flush failed", "error", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
					continue
				}
			}
			break
		}
		// One pending notification suffices: the worklist is durable.
		select {
		case maintenance <- struct{}{}:
		default:
		}
	}
}

func nextFlush(now time.Time) time.Time {
	return now.Add(-FlushGrace).Truncate(BucketWidth).Add(BucketWidth + FlushGrace)
}

func warmCutoff(now time.Time, retention time.Duration) time.Time {
	cutoff := now.Add(-retention)
	// During grace, the preceding hour still has an unfinished bucket too.
	if hour := now.Add(-FlushGrace).Truncate(time.Hour); cutoff.After(hour) {
		return hour
	}
	return cutoff
}

func (s *Service) runMaintenance(ctx context.Context, notifications <-chan struct{}, coldRetention time.Duration, log *slog.Logger) {
	var maintained time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-notifications:
		}
		now := time.Now()
		// Startup can occur inside the grace period for the previous hour.
		// Only compress hours whose last bucket can already be finalized.
		hour := now.Add(-FlushGrace).Truncate(time.Hour)
		if maintained.Equal(hour) {
			continue
		}
		err := s.repo.Downsample(ctx, hour)
		if err == nil {
			err = s.repo.Retain(ctx, warmCutoff(now, s.warmRetention), now.Add(-coldRetention), now.Add(-HeadroomTTL))
		}
		if err != nil {
			if ctx.Err() == nil {
				log.ErrorContext(ctx, "resource metrics hourly maintenance failed", "error", err)
			}
			continue
		}
		maintained = hour
		log.InfoContext(ctx, "resource metrics hourly maintenance completed", "hour", hour)
	}
}
