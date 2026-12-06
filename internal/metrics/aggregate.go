package metrics

import (
	"maps"
	"math"
	"slices"
	"sort"
)

func (b Bucket) Rollup() Rollup {
	r := Rollup{Container: b.Container, TS: b.TS}
	cpus := make([]float64, 0, len(b.Points))
	mem := make([]float64, 0, len(b.Points))
	for _, at := range slices.Sorted(maps.Keys(b.Points)) {
		p := b.Points[at]
		cpus = append(cpus, p.CPU)
		mem = append(mem, p.Mem)
		r.CPUAvg += p.CPU
		r.MemAvg += p.Mem
		r.Throttled += p.Throttled
		r.MemMax = max(r.MemMax, p.Mem, p.Peak)
		r.CPUMax = max(r.CPUMax, p.CPU)
		r.OOM += int64(p.OOM)
	}
	r.Count = int64(len(cpus))
	n := float64(r.Count)
	r.CPUAvg /= n
	r.MemAvg /= n
	r.Throttled /= n
	slices.Sort(cpus)
	slices.Sort(mem)
	rank := int(math.Ceil(.95*n)) - 1
	r.CPUP95 = cpus[rank]
	r.MemP95 = mem[rank]
	return r
}

type weightedValue struct {
	value float64
	count int64
}

func percentile95(points []weightedValue, count int64) float64 {
	sort.Slice(points, func(i, j int) bool { return points[i].value < points[j].value })
	rank := count - count/20
	for _, p := range points {
		rank -= p.count
		if rank <= 0 {
			return p.value
		}
	}
	return 0
}

type accumulator struct {
	Summary
	cpu, mem []weightedValue
}

func (a *accumulator) add(s Summary) {
	a.Count += s.Count
	n := float64(s.Count)
	a.CPUAvg += s.CPUAvg * n
	a.MemAvg += s.MemAvg * n
	a.Throttled += s.Throttled * n
	a.CPUMax = max(a.CPUMax, s.CPUMax)
	a.MemMax = max(a.MemMax, s.MemMax)
	a.OOM += s.OOM
	a.cpu = append(a.cpu, weightedValue{s.CPUP95, s.Count})
	a.mem = append(a.mem, weightedValue{s.MemP95, s.Count})
}

func (a *accumulator) finish() Summary {
	s := a.Summary
	if s.Count == 0 {
		return s
	}
	n := float64(s.Count)
	s.CPUAvg /= n
	s.MemAvg /= n
	s.Throttled /= n
	s.CPUP95 = percentile95(a.cpu, s.Count)
	s.MemP95 = percentile95(a.mem, s.Count)
	return s
}

// skew compares the per-container sample-weighted means within a workload.
// A zero median has no finite ratio; zero denotes that case on the wire.
func skew(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	mid := len(values) / 2
	median := values[mid]
	if len(values)%2 == 0 {
		median = (values[mid-1] + median) / 2
	}
	if median == 0 {
		return 0
	}
	return values[len(values)-1] / median
}

type replicaUsage struct {
	cpu, mem float64
	count    int64
}

// Summarize folds buckets from one workload into a per-replica summary.
func Summarize(rows []Rollup) Hour {
	var h Hour
	var a accumulator
	usage := make(map[string]replicaUsage)
	active := make(map[int64]map[string]struct{})
	for _, r := range rows {
		a.add(r.Summary)
		u := usage[r.ID]
		u.count += r.Count
		u.cpu += r.CPUAvg * float64(r.Count)
		u.mem += r.MemAvg * float64(r.Count)
		usage[r.ID] = u
		if active[r.TS] == nil {
			active[r.TS] = make(map[string]struct{})
		}
		id := r.Task
		if id == "" {
			id = r.ID
		}
		active[r.TS][id] = struct{}{}
		h.Active = max(h.Active, int64(len(active[r.TS])))
	}
	cpu := make([]float64, 0, len(usage))
	mem := make([]float64, 0, len(usage))
	for _, u := range usage {
		cpu = append(cpu, u.cpu/float64(u.count))
		mem = append(mem, u.mem/float64(u.count))
	}
	h.Buckets = int64(len(active))
	h.Summary = a.finish()
	h.CPUSkew = skew(cpu)
	h.MemSkew = skew(mem)
	return h
}

// summarizeHours keeps the largest measured hourly skew and concurrency.
func summarizeHours(hours []Hour) Hour {
	var out Hour
	var a accumulator
	for _, h := range hours {
		a.add(h.Summary)
		out.Buckets += h.Buckets
		out.Active = max(out.Active, h.Active)
		out.CPUSkew = max(out.CPUSkew, h.CPUSkew)
		out.MemSkew = max(out.MemSkew, h.MemSkew)
	}
	out.Summary = a.finish()
	return out
}
