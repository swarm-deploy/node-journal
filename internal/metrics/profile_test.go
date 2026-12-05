package metrics

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemoryTrends(t *testing.T) {
	for _, tc := range []struct {
		name  string
		n     int
		mem   func(int) float64
		oom   int
		trend Trend
	}{
		{"growth", 12, func(i int) float64 { return 100 + float64(i) }, -1, Growth},
		{"slow growth", 12, func(i int) float64 { return 100 + .25*float64(i) }, -1, Stable},
		{"peaks", 18, func(i int) float64 {
			if i%3 == 0 {
				return 250
			}
			return 100
		}, -1, Spiky},
		{"stable", 12, func(int) float64 { return 100 }, -1, Stable},
		{"short", 11, func(int) float64 { return 100 }, -1, Insufficient},
		{"OOM reset", 23, func(i int) float64 { return 100 + float64(i) }, 11, Stable},
		{"growth after OOM", 24, func(i int) float64 { return 100 + float64(i) }, 11, Growth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []Rollup
			for i := range tc.n {
				m := tc.mem(i)
				r := Rollup{Container: Container{ID: "replica", Node: "n", Task: "t"}, TS: int64(i) * 300, Summary: Summary{Count: 3, MemAvg: m, MemP95: m, MemMax: m}}
				if i == tc.oom {
					r.OOM = 1
				}
				rows = append(rows, r)
			}
			h := Summarize(rows)
			trend, leaks, n := memoryTrend(rows, h)
			assert.Equal(t, tc.trend, trend)
			assert.Equal(t, 1, n)
			if trend == Growth {
				require.Len(t, leaks, 1)
				assert.Equal(t, "t", leaks[0].Task)
				assert.InDelta(t, 12, leaks[0].Slope, 1e-8)
				assert.InDelta(t, 1, leaks[0].R2, 1e-8)
			} else {
				assert.Empty(t, leaks)
			}
		})
	}
}

func TestSkewAcrossReplicas(t *testing.T) {
	rows := []Rollup{
		{Container: Container{ID: "a"}, Summary: Summary{Count: 1, CPUAvg: 1, MemAvg: 10}},
		{Container: Container{ID: "b"}, Summary: Summary{Count: 1, CPUAvg: 2, MemAvg: 10}},
		{Container: Container{ID: "c"}, Summary: Summary{Count: 1, CPUAvg: 6, MemAvg: 50}},
		{Container: Container{ID: "c"}, TS: 300, Summary: Summary{Count: 3, CPUAvg: 2, MemAvg: 10}},
	}
	h := Summarize(rows)
	assert.InDelta(t, 1.5, h.CPUSkew, 1e-10)
	assert.InDelta(t, 2, h.MemSkew, 1e-10)
	assert.EqualValues(t, 3, h.Active)
	assert.EqualValues(t, 0, skew([]float64{0, 0}))
}
