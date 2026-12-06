package metrics

import (
	"context"
	"sort"
	"time"
)

type Trend int

const (
	Insufficient Trend = iota
	Stable
	Spiky
	Growth
)

type Leak struct {
	// Container identifies the affected replica.
	Container
	// Slope is the least-squares rate in MiB per hour.
	Slope float64
	// R2 is the coefficient of determination.
	R2 float64
}

type Profile struct {
	// Hour contains the per-replica aggregates over the requested window.
	Hour
	// Observed is the distinct container count within detail coverage.
	Observed int
	// DetailFrom is the start of the first observed five-minute bucket.
	DetailFrom time.Time
	// DetailThrough is the end of the last observed bucket, capped at query time.
	DetailThrough time.Time
	// Trend describes memory behavior in the window.
	Trend Trend
	// Leaks contains individual containers with a post-OOM growth trend.
	Leaks []Leak
	// Nodes contains headroom from live nodes.
	Nodes []Headroom
}

func (s *Service) Profile(ctx context.Context, service string, now time.Time, window time.Duration) (Profile, error) {
	from := now.Add(-window)
	detailFrom := now.Add(-min(window, s.warmRetention)).Truncate(BucketWidth)
	rows, err := s.Rows(ctx, Filter{Service: service, From: detailFrom.Unix(), To: now.Unix()})
	if err != nil {
		return Profile{}, err
	}
	var p Profile
	if len(rows) > 0 {
		p.DetailFrom = time.Unix(rows[0].TS, 0).UTC()
		p.DetailThrough = time.Unix(rows[len(rows)-1].TS, 0).Add(BucketWidth).UTC()
		if p.DetailThrough.After(now) {
			p.DetailThrough = now
		}
	}
	if window <= min(WarmWindow, s.warmRetention) {
		p.Hour = Summarize(rows)
	} else {
		hours, e := s.repo.Cold(ctx, service, from.Truncate(time.Hour).Unix(), now.Truncate(time.Hour).Unix()-1)
		if e != nil {
			return Profile{}, e
		}
		p.Hour = summarizeHours(hours)
	}
	p.Trend, p.Leaks, p.Observed = memoryTrend(rows, p.Hour)
	p.Nodes, err = s.LiveNodes(ctx, now)
	return p, err
}

// memoryTrend uses ordered per-container points strictly after the last OOM.
func memoryTrend(rows []Rollup, summary Hour) (Trend, []Leak, int) {
	series := make(map[string][]Rollup)
	for _, r := range rows {
		if r.OOM > 0 {
			series[r.ID] = nil
			continue
		}
		series[r.ID] = append(series[r.ID], r)
	}
	trend := Insufficient
	if summary.Buckets >= 12 {
		trend = Stable
	}
	var leaks []Leak
	for _, points := range series {
		if len(points) < 12 {
			continue
		}
		trend = Stable
		slope, r2 := regression(points)
		if slope > 5 && r2 > .75 {
			leaks = append(leaks, Leak{Container: points[len(points)-1].Container, Slope: slope, R2: r2})
		}
	}
	switch {
	case len(leaks) > 0:
		trend = Growth
		sort.Slice(leaks, func(i, j int) bool { return leaks[i].ID < leaks[j].ID })
	case trend == Stable && summary.MemMax > 1.4*summary.MemAvg:
		trend = Spiky
	}
	return trend, leaks, len(series)
}

func regression(points []Rollup) (slope, r2 float64) {
	var mx, my, xx, yy, xy float64
	for i, p := range points {
		x := float64(p.TS-points[0].TS) / 3600
		dx, dy := x-mx, p.MemAvg-my
		n := float64(i + 1)
		mx += dx / n
		my += dy / n
		xx += dx * (x - mx)
		yy += dy * (p.MemAvg - my)
		xy += dx * (p.MemAvg - my)
	}
	if xx == 0 || yy == 0 {
		return 0, 0
	}
	return xy / xx, min(1, xy*xy/(xx*yy))
}

type Consumer struct {
	// Container is the most recently observed identity.
	Container
	// CPU is the maximum CPU usage in cores.
	CPU float64
	// Mem is the maximum observed memory in MiB.
	Mem float64
	// OOM counts kills in the requested window.
	OOM int64
}

type Order int

const (
	ByMemory Order = iota
	ByCPU
	ByOOM
)

func TopConsumers(rows []Rollup, order Order, limit int) []Consumer {
	byID := make(map[string]Consumer)
	for _, r := range rows {
		v := byID[r.ID]
		v.Container = r.Container
		v.CPU = max(v.CPU, r.CPUMax)
		v.Mem = max(v.Mem, r.MemMax)
		v.OOM += r.OOM
		byID[r.ID] = v
	}
	out := make([]Consumer, 0, len(byID))
	for _, v := range byID {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch order {
		case ByMemory:
			if a.Mem != b.Mem {
				return a.Mem > b.Mem
			}
		case ByCPU:
			if a.CPU != b.CPU {
				return a.CPU > b.CPU
			}
		case ByOOM:
			if a.OOM != b.OOM {
				return a.OOM > b.OOM
			}
		}
		return a.ID < b.ID
	})
	return out[:min(limit, len(out))]
}
