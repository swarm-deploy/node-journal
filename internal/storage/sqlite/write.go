package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/journal"
)

func metadataRecord(p journal.ProducerMetadata, now time.Time) goqu.Record {
	return goqu.Record{
		"id":            p.ID,
		"node_id":       p.NodeID,
		"node_name":     p.NodeName,
		"engine_id":     p.EngineID,
		"agent_version": p.AgentVersion,
		"last_seen_at":  now.UnixNano(),
	}
}
func upsertProducer(ctx context.Context, tx *sql.Tx, p journal.ProducerMetadata, now time.Time) error {
	row := metadataRecord(p, now)
	row["created_at"] = now.UnixNano()
	update := metadataRecord(p, now)
	delete(update, "id")
	// A wall-clock correction must not make an active producer look older.
	update["last_seen_at"] = goqu.Func("MAX", goqu.I("producers.last_seen_at"), now.UnixNano())
	q, a, err := dialect.Insert("producers").Rows(row).OnConflict(goqu.DoUpdate("id", update)).Prepared(true).ToSQL()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, q, a...)
	return err
}
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func eventRecord(e journal.Event) (goqu.Record, error) {
	attrs := e.Attributes
	if attrs == nil {
		attrs = map[string]string{}
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		return nil, err
	}
	return goqu.Record{
		"id":              e.ID,
		"producer_id":     e.ProducerID,
		"sequence":        e.Sequence,
		"node_id":         e.NodeID,
		"occurred_at":     e.OccurredAt.UnixNano(),
		"received_at":     e.ReceivedAt.UnixNano(),
		"source":          e.Source,
		"source_event_id": nullable(e.SourceEventID),
		"scope":           e.Scope,
		"object_type":     e.ObjectType,
		"action":          e.Action,
		"severity":        e.Severity,
		"severity_reason": e.SeverityReason,
		"classifier":      e.Classifier,
		"actor_id":        e.ActorID,
		"actor_name":      e.ActorName,
		"stack_name":      nullable(e.StackName),
		"service_name":    nullable(e.ServiceName),
		"task_id":         nullable(e.TaskID),
		"task_name":       nullable(e.TaskName),
		"container_id":    nullable(e.ContainerID),
		"image":           nullable(e.Image),
		"exit_code":       e.ExitCode,
		"attributes":      string(b),
	}, nil
}

// The append transaction holds the SQLite write lock across lookup and insert.
// Only a matching source identity may suppress an otherwise new sequence.
func insertEvent(ctx context.Context, tx *sql.Tx, e journal.Event) (bool, error) {
	if e.SourceEventID != "" {
		q, args, err := dialect.From("events").Select("id").
			Where(goqu.Ex{"source": e.Source, "source_event_id": e.SourceEventID}).Prepared(true).ToSQL()
		if err != nil {
			return false, err
		}
		var id string
		err = tx.QueryRowContext(ctx, q, args...).Scan(&id)
		if err == nil {
			return false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	row, err := eventRecord(e)
	if err != nil {
		return false, err
	}
	q, args, err := dialect.Insert("events").Rows(row).Prepared(true).ToSQL()
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, q, args...)
	return err == nil, err
}

func (s *Store) Append(ctx context.Context, p journal.ProducerMetadata, events []journal.Event, now time.Time) (journal.AppendResult, error) {
	result := journal.AppendResult{}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback() }()
	if err = upsertProducer(ctx, tx, p, now); err != nil {
		return result, err
	}
	q, a, err := dialect.From("producers").Select("last_sequence").Where(goqu.Ex{"id": p.ID}).Prepared(true).ToSQL()
	if err != nil {
		return result, err
	}
	if err = tx.QueryRowContext(ctx, q, a...).Scan(&result.Acknowledged); err != nil {
		return result, err
	}
	committed := result.Acknowledged
	var last *journal.Event
	for i := range events {
		e := &events[i]
		if e.Sequence <= result.Acknowledged {
			result.Deduplicated++
			continue
		}
		if e.Sequence != result.Acknowledged+1 {
			return journal.AppendResult{}, &journal.SequenceGap{Expected: committed + 1, Acknowledged: committed}
		}
		inserted, err := insertEvent(ctx, tx, *e)
		if err != nil {
			return journal.AppendResult{}, err
		}
		if inserted {
			result.Ingested++
		} else {
			result.Deduplicated++
		}
		result.Acknowledged = e.Sequence
		last = e
	}
	if last != nil {
		q, a, err = dialect.Update("producers").Set(goqu.Record{"last_sequence": last.Sequence, "last_occurred_at": last.OccurredAt.UnixNano()}).Where(goqu.Ex{"id": p.ID}).Prepared(true).ToSQL()
		if err != nil {
			return journal.AppendResult{}, err
		}
		if _, err = tx.ExecContext(ctx, q, a...); err != nil {
			return journal.AppendResult{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return journal.AppendResult{}, err
	}
	return result, nil
}
func (s *Store) Heartbeat(ctx context.Context, p journal.ProducerMetadata, now time.Time) (journal.Producer, error) {
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return journal.Producer{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err = upsertProducer(ctx, tx, p, now); err != nil {
		return journal.Producer{}, err
	}
	q, a, err := dialect.From("producers").Select(producerColumns...).Where(goqu.Ex{"id": p.ID}).Prepared(true).ToSQL()
	if err != nil {
		return journal.Producer{}, err
	}
	result, err := scanProducer(tx.QueryRowContext(ctx, q, a...))
	if err != nil {
		return result, err
	}
	if err = tx.Commit(); err != nil {
		return journal.Producer{}, err
	}
	return result, nil
}
func (s *Store) DeleteBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	// The subquery bounds each transaction even when the backlog spans years.
	ids := dialect.From("events").Select("id").Where(goqu.C("occurred_at").Lt(cutoff.UnixNano())).Order(goqu.C("occurred_at").Asc()).Limit(uint(limit))
	q, a, err := dialect.Delete("events").Where(goqu.C("id").In(ids)).Prepared(true).ToSQL()
	if err != nil {
		return 0, err
	}
	r, err := s.write.ExecContext(ctx, q, a...)
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}
func mapNotFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return journal.ErrNotFound
	}
	return err
}
