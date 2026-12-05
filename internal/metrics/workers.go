package metrics

import (
	"context"
	"log/slog"
	"time"
)

// Run aligns flushes to five-minute boundaries. Maintenance has its own worker
// so catching up on pending hours cannot postpone the next scheduled flush.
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
		next := time.Now().Truncate(BucketWidth).Add(BucketWidth)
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

func (s *Service) runMaintenance(ctx context.Context, notifications <-chan struct{}, coldRetention time.Duration, log *slog.Logger) {
	var maintained time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-notifications:
		}
		now := time.Now()
		hour := now.Truncate(time.Hour)
		if maintained.Equal(hour) {
			continue
		}
		err := s.repo.Downsample(ctx, now)
		if err == nil {
			err = s.repo.Retain(ctx, now.Add(-s.warmRetention), now.Add(-coldRetention), now.Add(-HeadroomTTL))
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
