package metrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNextFlush(t *testing.T) {
	boundary := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{"before boundary", boundary.Add(-time.Nanosecond), boundary.Add(FlushGrace)},
		{"on boundary", boundary, boundary.Add(FlushGrace)},
		{"inside grace", boundary.Add(FlushGrace - time.Nanosecond), boundary.Add(FlushGrace)},
		{"on flush", boundary.Add(FlushGrace), boundary.Add(BucketWidth + FlushGrace)},
		{"after grace", boundary.Add(FlushGrace + time.Nanosecond), boundary.Add(BucketWidth + FlushGrace)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, nextFlush(tc.now))
		})
	}
}

func TestWarmCutoffProtectsUnfinishedHours(t *testing.T) {
	hour := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		now       time.Time
		retention time.Duration
		want      time.Time
	}{
		{"short retention", hour.Add(45 * time.Minute), 30 * time.Minute, hour},
		{"minimum retention inside grace", hour.Add(FlushGrace - time.Nanosecond), time.Hour, hour.Add(-time.Hour)},
		{"minimum retention after grace", hour.Add(FlushGrace), time.Hour, hour.Add(-time.Hour + FlushGrace)},
		{"configured retention", hour.Add(45 * time.Minute), 24 * time.Hour, hour.Add(-24*time.Hour + 45*time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, warmCutoff(tc.now, tc.retention))
		})
	}
}
