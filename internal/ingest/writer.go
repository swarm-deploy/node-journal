// Package ingest coordinates all mutations through one bounded writer queue.
package ingest

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/swarm-deploy/node-journal/internal/config"
	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/observability"
)

type operation struct {
	ctx    context.Context
	run    func(context.Context) (any, error)
	result chan outcome
}
type outcome struct {
	value any
	err   error
}

// Writer serializes repository writes; Close drains accepted operations.
type Writer struct {
	repo    journal.WriteRepository
	limits  config.Ingest
	metrics *observability.Metrics
	queue   chan operation
	done    chan struct{}
	mu      sync.Mutex
	closed  bool
}

func NewWriter(repo journal.WriteRepository, limits config.Ingest, metrics *observability.Metrics) *Writer {
	w := &Writer{repo: repo, limits: limits, metrics: metrics, queue: make(chan operation, limits.QueueSize), done: make(chan struct{})}
	go w.run()
	return w
}
func (w *Writer) run() {
	defer close(w.done)
	for op := range w.queue {
		w.metrics.QueueDepth.Dec()
		if err := op.ctx.Err(); err != nil {
			op.result <- outcome{err: err}
			continue
		}
		v, err := op.run(op.ctx)
		op.result <- outcome{v, err}
	}
}
func (w *Writer) submit(ctx context.Context, run func(context.Context) (any, error)) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	op := operation{ctx, run, make(chan outcome, 1)}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil, journal.ErrClosed
	}
	w.metrics.QueueDepth.Inc()
	select {
	case w.queue <- op:
		w.mu.Unlock()
	default:
		w.metrics.QueueDepth.Dec()
		w.mu.Unlock()
		return nil, journal.ErrQueueFull
	}
	select {
	case r := <-op.result:
		return r.value, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (w *Writer) Close(ctx context.Context) error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.queue)
	}
	w.mu.Unlock()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (w *Writer) Append(ctx context.Context, p journal.ProducerMetadata, events []journal.IncomingEvent, wireBytes int) (journal.AppendResult, error) {
	start := time.Now()
	defer func() { w.metrics.AppendDuration.Observe(time.Since(start).Seconds()) }()
	if err := journal.ValidateBatch(p, events, w.limits.MaxBatchEvents, w.limits.MaxRequestBytes, wireBytes); err != nil {
		return journal.AppendResult{}, err
	}
	receivedAt := time.Now().UTC()
	// The queue owns its data even if the caller's context expires before execution.
	prepared := make([]journal.Event, len(events))
	for i, in := range events {
		attrs := make(map[string]string, len(in.Attributes))
		for k, v := range in.Attributes {
			attrs[k] = v
		}
		in.Attributes = attrs
		if in.ExitCode != nil {
			code := *in.ExitCode
			in.ExitCode = &code
		}
		severity, reason := journal.Classify(in)
		nodeID := p.NodeID
		if in.Source == "docker_events" && in.ObjectType == "node" {
			// The affected node can differ from the observing manager, which
			// remains identifiable through ProducerID and producer metadata.
			nodeID = in.ActorID
		}
		prepared[i] = journal.Event{
			IncomingEvent:  in,
			ID:             uuid.NewString(),
			ProducerID:     p.ID,
			NodeID:         nodeID,
			Severity:       severity,
			SeverityReason: reason,
			Classifier:     journal.Classifier,
			ReceivedAt:     receivedAt,
		}
	}
	value, err := w.submit(ctx, func(ctx context.Context) (any, error) {
		now := time.Now().UTC()
		r, err := w.repo.Append(ctx, p, prepared, now)
		if err == nil {
			w.metrics.Ingested.Add(float64(r.Ingested))
			w.metrics.Deduplicated.Add(float64(r.Deduplicated))
		}
		return r, err
	})
	if err != nil {
		return journal.AppendResult{}, err
	}
	return value.(journal.AppendResult), nil
}
func (w *Writer) Heartbeat(ctx context.Context, p journal.ProducerMetadata) (journal.Producer, error) {
	if err := journal.ValidateProducer(p); err != nil {
		return journal.Producer{}, err
	}
	value, err := w.submit(ctx, func(ctx context.Context) (any, error) { return w.repo.Heartbeat(ctx, p, time.Now().UTC()) })
	if err != nil {
		return journal.Producer{}, err
	}
	return value.(journal.Producer), nil
}
func (w *Writer) DeleteBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	value, err := w.submit(ctx, func(ctx context.Context) (any, error) { return w.repo.DeleteBefore(ctx, cutoff, limit) })
	if err != nil {
		return 0, err
	}
	return value.(int64), nil
}
