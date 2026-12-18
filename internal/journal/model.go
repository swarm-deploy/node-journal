// Package journal owns normalized events and persistence contracts.
package journal

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	Info       = 10
	Warning    = 20
	Error      = 30
	Critical   = 40
	Classifier = "docker-events/v4"
)

var (
	ErrNotFound  = errors.New("not found")
	ErrQueueFull = errors.New("write queue full")
	ErrClosed    = errors.New("writer closed")
)

// Invalid identifies client input rejected before persistence.
type Invalid struct {
	// Reason is safe to return to the client.
	Reason string
}

func (e *Invalid) Error() string { return e.Reason }

// SequenceGap reports the durable acknowledgement at the failed transaction.
type SequenceGap struct {
	// Expected is the next sequence that can be committed.
	Expected uint64
	// Acknowledged is the last committed sequence.
	Acknowledged uint64
}

func (e *SequenceGap) Error() string {
	return fmt.Sprintf("expected_sequence=%d acknowledged_sequence=%d", e.Expected, e.Acknowledged)
}

// ProducerMetadata identifies a continuous spool history.
type ProducerMetadata struct {
	// ID is the opaque canonical UUID assigned by node-agent.
	ID string
	// NodeID identifies the Swarm node.
	NodeID string
	// NodeName is the reported node name.
	NodeName string
	// EngineID identifies the Docker engine.
	EngineID string
	// AgentVersion is the sender version.
	AgentVersion string
}

// Producer is durable producer state. Liveness is computed at read time.
type Producer struct {
	// ProducerMetadata is the latest reported identity metadata.
	ProducerMetadata
	// CreatedAt is the first contact time.
	CreatedAt time.Time
	// LastSeenAt is the latest committed contact time.
	LastSeenAt time.Time
	// LastSequence survives event retention.
	LastSequence uint64
	// LastOccurredAt is the source timestamp of the last committed sequence.
	LastOccurredAt *time.Time
}

func (p Producer) Stale(now time.Time, after time.Duration) bool {
	return p.LastSeenAt.Before(now.Add(-after))
}

// IncomingEvent contains no Docker SDK dependencies.
type IncomingEvent struct {
	// Sequence is a positive, contiguous spool position.
	Sequence uint64
	// OccurredAt is the source timestamp. Procfs uses OS boot or dockerd start
	// time when available and valid, otherwise the agent's detection time.
	OccurredAt time.Time
	// Source identifies the collector protocol.
	Source string
	// SourceEventID identifies the original event within Source when supplied.
	SourceEventID string
	// Scope is the reported event scope.
	Scope string
	// ObjectType identifies the affected object category.
	ObjectType string
	// Action is the normalized event action.
	Action string
	// ActorID is the object identifier.
	ActorID string
	// ActorName is the object name.
	ActorName string
	// StackName is the optional stack name.
	StackName string
	// ServiceName is the optional service name.
	ServiceName string
	// TaskID is the optional task ID.
	TaskID string
	// TaskName is the optional task name.
	TaskName string
	// ContainerID is the optional container ID.
	ContainerID string
	// Image is the optional image reference.
	Image string
	// ExitCode distinguishes absent values from zero.
	ExitCode *int32
	// Attributes contains normalized key/value metadata.
	Attributes map[string]string
}

// Event is the stored journal record.
type Event struct {
	// IncomingEvent retains the source identity and ordering metadata.
	IncomingEvent
	// ID is a server-assigned UUID.
	ID string
	// ProducerID identifies the sending spool.
	ProducerID string
	// NodeID identifies the affected node for Swarm node events; otherwise the producing node.
	NodeID string
	// ReceivedAt is the server receipt time.
	ReceivedAt time.Time
	// Severity is technical significance, independent of deployment intent.
	Severity int
	// SeverityReason is the stable classification reason.
	SeverityReason string
	// Classifier records the classifier version used at ingestion.
	Classifier string
}

// AppendResult is returned only after the transaction commits.
type AppendResult struct {
	// Acknowledged is the durable producer sequence.
	Acknowledged uint64
	// Ingested counts new events.
	Ingested int
	// Deduplicated counts producer retries and duplicate source events.
	Deduplicated int
}

// EventCursor is an exclusive position in the ordered timeline.
type EventCursor struct {
	// At is the source timestamp of the last returned event.
	At time.Time
	// ID breaks timestamp ties deterministically.
	ID string
}

// Search selects a bounded time range with AND across fields, OR within a field.
type Search struct {
	// From is the inclusive lower bound.
	From time.Time
	// To is the inclusive upper bound.
	To time.Time
	// NodeIDs selects nodes.
	NodeIDs []string
	// StackNames selects stacks.
	StackNames []string
	// ServiceNames selects services.
	ServiceNames []string
	// TaskIDs selects tasks.
	TaskIDs []string
	// ContainerIDs selects containers.
	ContainerIDs []string
	// Sources selects event sources.
	Sources []string
	// ObjectTypes selects object categories.
	ObjectTypes []string
	// Actions selects actions.
	Actions []string
	// MinimumSeverity is an inclusive threshold; zero means any.
	MinimumSeverity int
	// Ascending reverses the default descending order.
	Ascending bool
	// Limit bounds returned rows (callers may request one extra for pagination).
	Limit int
	// After is an optional exclusive cursor.
	After *EventCursor
}

// ProducerFilter supports stable ID ordering and a fixed liveness reference time.
type ProducerFilter struct {
	// NodeID optionally restricts the node.
	NodeID string
	// State is empty, active, or stale.
	State string
	// StaleBefore is the exclusive liveness cutoff.
	StaleBefore time.Time
	// AfterID is an exclusive ID cursor.
	AfterID string
	// Limit bounds returned producers.
	Limit int
}

// StorageStats is an inexpensive operational snapshot.
type StorageStats struct {
	// Oldest is zero when no events remain.
	Oldest time.Time
	// Bytes includes the database and WAL files.
	Bytes int64
}

//go:generate mockgen -source=model.go -destination=journalmock/mock_repository.go -package=journalmock

// WriteRepository owns transactional mutation of journal state.
type WriteRepository interface {
	// Append atomically creates/updates the producer and commits only the unacknowledged suffix.
	Append(context.Context, ProducerMetadata, []Event, time.Time) (AppendResult, error)
	// Heartbeat updates metadata and liveness without changing ordering state.
	Heartbeat(context.Context, ProducerMetadata, time.Time) (Producer, error)
	// DeleteBefore removes at most limit events strictly before cutoff.
	DeleteBefore(context.Context, time.Time, int) (int64, error)
}

// ReadRepository exposes immutable views of journal state.
type ReadRepository interface {
	// Search returns ordered events.
	Search(context.Context, Search) ([]Event, error)
	// GetEvent returns one complete event.
	GetEvent(context.Context, string) (Event, error)
	// ListProducers returns producers ordered by ID.
	ListProducers(context.Context, ProducerFilter) ([]Producer, error)
	// GetProducer returns the durable state for one spool.
	GetProducer(context.Context, string) (Producer, error)
	// Stats returns database size and oldest retained source timestamp.
	Stats(context.Context) (StorageStats, error)
}
