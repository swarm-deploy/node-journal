package metrics

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// ErrSealed means a collection arrived after its five-minute bucket was finalized.
var ErrSealed = errors.New("metrics bucket already finalized")

type key struct {
	id string
	ts int64
}

// Service joins process-local observations with the durable repository.
type Service struct {
	repo          Repository
	warmRetention time.Duration
	// generation changes when a flush publishes buckets to SQLite.
	generation   uint64
	mu           sync.RWMutex
	buckets      map[key]Bucket
	nodes        map[string]Headroom
	sealedBefore int64
}

func NewService(ctx context.Context, repo Repository, warmRetention time.Duration, writable bool) (*Service, error) {
	s := &Service{repo: repo, warmRetention: warmRetention, buckets: make(map[key]Bucket), nodes: make(map[string]Headroom)}
	if writable {
		buckets, cutoff, err := repo.Restore(ctx)
		if err != nil {
			return nil, err
		}
		// Finish restored buckets that closed while the writer was offline before
		// hourly maintenance can expire any of their source rows.
		now := time.Now()
		finalizeBefore := now.Add(-FlushGrace).Truncate(BucketWidth).Unix()
		expired := false
		for _, b := range buckets {
			expired = expired || b.TS < finalizeBefore
			s.buckets[key{b.ID, b.TS}] = b
		}
		s.sealedBefore = cutoff
		if expired {
			if err := s.Flush(ctx, now, false); err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}

func (s *Service) Push(h Headroom, samples []Sample) error {
	ts := time.Unix(0, h.Updated).Truncate(BucketWidth).Unix()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(samples) > 0 && ts < s.sealedBefore {
		return ErrSealed
	}
	for _, sample := range samples {
		k := key{sample.ID, ts}
		b, ok := s.buckets[k]
		if !ok {
			b = Bucket{Container: sample.Container, TS: ts, Points: make(map[int64]Measurement)}
			s.buckets[k] = b
		}
		b.Points[h.Updated] = sample.Measurement
	}
	if previous, ok := s.nodes[h.Node]; !ok || h.Updated >= previous.Updated {
		s.nodes[h.Node] = h
	}
	return nil
}

// Flush atomically publishes completed buckets. A final flush also checkpoints
// open buckets, whose raw observations are needed to resume their exact p95.
func (s *Service) Flush(ctx context.Context, now time.Time, final bool) error {
	cutoff := now.Add(-FlushGrace).Truncate(BucketWidth).Unix()
	s.mu.Lock()
	defer s.mu.Unlock()
	batch := FlushBatch{Cutoff: cutoff, WarmFrom: now.Add(-s.warmRetention).Unix()}
	for _, b := range s.buckets {
		if b.TS >= cutoff {
			if !final {
				continue
			}
			batch.Open = append(batch.Open, b)
		}
		batch.Rows = append(batch.Rows, b.Rollup())
	}
	ttl := now.Add(-HeadroomTTL).UnixNano()
	for _, h := range s.nodes {
		if h.Updated > ttl {
			batch.Nodes = append(batch.Nodes, h)
		}
	}
	if err := s.repo.Save(ctx, batch); err != nil {
		return err
	}
	for k := range s.buckets {
		if k.ts < cutoff {
			delete(s.buckets, k)
		}
	}
	for id, h := range s.nodes {
		if h.Updated <= ttl {
			delete(s.nodes, id)
		}
	}
	if len(batch.Rows) > 0 {
		s.generation++
	}
	s.sealedBefore = max(s.sealedBefore, cutoff)
	return nil
}

func (f Filter) matches(b Bucket) bool {
	return b.TS >= f.From && b.TS <= f.To && (f.ID == "" || f.ID == b.ID) &&
		(f.Task == "" || f.Task == b.Task) && (f.Node == "" || f.Node == b.Node) &&
		(f.Service == "" || (b.Kind == Swarm && b.Workload == f.Service))
}

// Rows takes a consistent snapshot across a RAM-to-SQLite handoff. Restored
// open buckets supersede their checkpointed SQL rollups.
func (s *Service) Rows(ctx context.Context, f Filter) ([]Rollup, error) {
	for {
		s.mu.RLock()
		generation := s.generation
		s.mu.RUnlock()
		rows, err := s.repo.Warm(ctx, f)
		if err != nil {
			return nil, err
		}
		s.mu.RLock()
		if generation != s.generation {
			// SQLite may have taken its snapshot before or after this flush.
			s.mu.RUnlock()
			continue
		}
		hot := make(map[key]Rollup)
		for k, b := range s.buckets {
			if f.matches(b) {
				hot[k] = b.Rollup()
			}
		}
		s.mu.RUnlock()
		return mergeRows(rows, hot), nil
	}
}

func mergeRows(rows []Rollup, hot map[key]Rollup) []Rollup {
	for i, r := range rows {
		k := key{r.ID, r.TS}
		if b, ok := hot[k]; ok {
			rows[i] = b
			delete(hot, k)
		}
	}
	for _, r := range hot {
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TS == rows[j].TS {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].TS < rows[j].TS
	})
	return rows
}

func (s *Service) LiveNodes(ctx context.Context, now time.Time) ([]Headroom, error) {
	cutoff := now.Add(-HeadroomTTL).UnixNano()
	stored, err := s.repo.Nodes(ctx, cutoff)
	if err != nil {
		return nil, err
	}
	nodes := make(map[string]Headroom, len(stored))
	for _, h := range stored {
		nodes[h.Node] = h
	}
	s.mu.RLock()
	for id, h := range s.nodes {
		if h.Updated > cutoff && h.Updated >= nodes[id].Updated {
			nodes[id] = h
		}
	}
	s.mu.RUnlock()
	out := make([]Headroom, 0, len(nodes))
	for _, h := range nodes {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out, nil
}
