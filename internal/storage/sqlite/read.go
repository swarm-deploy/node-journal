package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/journal"
)

var eventColumns = []any{
	"id",
	"producer_id",
	"sequence",
	"node_id",
	"occurred_at",
	"received_at",
	"source",
	"scope",
	"object_type",
	"action",
	"severity",
	"severity_reason",
	"classifier",
	"actor_id",
	"actor_name",
	"stack_name",
	"service_name",
	"task_id",
	"task_name",
	"container_id",
	"image",
	"exit_code",
	"attributes",
}
var producerColumns = []any{"id", "node_id", "node_name", "engine_id", "agent_version", "created_at", "last_seen_at", "last_sequence", "last_occurred_at"}

type scanner interface {
	// Scan copies column values from a row.
	Scan(...any) error
}

func scanEvent(row scanner, raw bool) (journal.Event, error) {
	var e journal.Event
	var at, received int64
	var stack, service, task, taskName, container, image sql.NullString
	var attrs string
	dest := []any{
		&e.ID,
		&e.ProducerID,
		&e.Sequence,
		&e.NodeID,
		&at,
		&received,
		&e.Source,
		&e.Scope,
		&e.ObjectType,
		&e.Action,
		&e.Severity,
		&e.SeverityReason,
		&e.Classifier,
		&e.ActorID,
		&e.ActorName,
		&stack,
		&service,
		&task,
		&taskName,
		&container,
		&image,
		&e.ExitCode,
		&attrs,
	}
	if raw {
		dest = append(dest, &e.Raw)
	}
	if err := row.Scan(dest...); err != nil {
		return e, mapNotFound(err)
	}
	e.OccurredAt = time.Unix(0, at).UTC()
	e.ReceivedAt = time.Unix(0, received).UTC()
	e.StackName = stack.String
	e.ServiceName = service.String
	e.TaskID = task.String
	e.TaskName = taskName.String
	e.ContainerID = container.String
	e.Image = image.String
	if err := json.Unmarshal([]byte(attrs), &e.Attributes); err != nil {
		return e, err
	}
	return e, nil
}
func scanProducer(row scanner) (journal.Producer, error) {
	var p journal.Producer
	var created, seen int64
	var occurred sql.NullInt64
	err := row.Scan(&p.ID, &p.NodeID, &p.NodeName, &p.EngineID, &p.AgentVersion, &created, &seen, &p.LastSequence, &occurred)
	if err != nil {
		return p, mapNotFound(err)
	}
	p.CreatedAt = time.Unix(0, created).UTC()
	p.LastSeenAt = time.Unix(0, seen).UTC()
	if occurred.Valid {
		t := time.Unix(0, occurred.Int64).UTC()
		p.LastOccurredAt = &t
	}
	return p, nil
}
func (s *Store) GetEvent(ctx context.Context, id string) (journal.Event, error) {
	cols := append(append([]any{}, eventColumns...), "raw")
	q, a, err := dialect.From("events").Select(cols...).Where(goqu.Ex{"id": id}).Prepared(true).ToSQL()
	if err != nil {
		return journal.Event{}, err
	}
	return scanEvent(s.read.QueryRowContext(ctx, q, a...), true)
}
func (s *Store) GetProducer(ctx context.Context, id string) (journal.Producer, error) {
	q, a, err := dialect.From("producers").Select(producerColumns...).Where(goqu.Ex{"id": id}).Prepared(true).ToSQL()
	if err != nil {
		return journal.Producer{}, err
	}
	return scanProducer(s.read.QueryRowContext(ctx, q, a...))
}
func (s *Store) Search(ctx context.Context, f journal.Search) ([]journal.Event, error) {
	ds := dialect.From("events").Select(eventColumns...).Where(goqu.C("occurred_at").Gte(f.From.UnixNano()), goqu.C("occurred_at").Lte(f.To.UnixNano()))
	for _, x := range []struct {
		column string
		values []string
	}{
		{"node_id", f.NodeIDs},
		{"stack_name", f.StackNames},
		{"service_name", f.ServiceNames},
		{"task_id", f.TaskIDs},
		{"container_id", f.ContainerIDs},
		{"source", f.Sources},
		{"object_type", f.ObjectTypes},
		{"action", f.Actions},
	} {
		if len(x.values) > 0 {
			ds = ds.Where(goqu.C(x.column).In(x.values))
		}
	}
	if f.MinimumSeverity > 0 {
		ds = ds.Where(goqu.C("severity").Gte(f.MinimumSeverity))
	}
	at, id := goqu.C("occurred_at"), goqu.C("id")
	if f.Ascending {
		ds = ds.Order(at.Asc(), id.Asc())
		if f.After != nil {
			ds = ds.Where(goqu.Or(at.Gt(f.After.At.UnixNano()), goqu.And(at.Eq(f.After.At.UnixNano()), id.Gt(f.After.ID))))
		}
	} else {
		ds = ds.Order(at.Desc(), id.Desc())
		if f.After != nil {
			ds = ds.Where(goqu.Or(at.Lt(f.After.At.UnixNano()), goqu.And(at.Eq(f.After.At.UnixNano()), id.Lt(f.After.ID))))
		}
	}
	q, a, err := ds.Limit(uint(f.Limit)).Prepared(true).ToSQL()
	if err != nil {
		return nil, err
	}
	rows, err := s.read.QueryContext(ctx, q, a...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []journal.Event{}
	for rows.Next() {
		e, err := scanEvent(rows, false)
		if err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}
func (s *Store) ListProducers(ctx context.Context, f journal.ProducerFilter) ([]journal.Producer, error) {
	ds := dialect.From("producers").Select(producerColumns...).Order(goqu.C("id").Asc()).Limit(uint(f.Limit))
	if f.NodeID != "" {
		ds = ds.Where(goqu.Ex{"node_id": f.NodeID})
	}
	if f.AfterID != "" {
		ds = ds.Where(goqu.C("id").Gt(f.AfterID))
	}
	switch f.State {
	case "active":
		ds = ds.Where(goqu.C("last_seen_at").Gte(f.StaleBefore.UnixNano()))
	case "stale":
		ds = ds.Where(goqu.C("last_seen_at").Lt(f.StaleBefore.UnixNano()))
	}
	q, a, err := ds.Prepared(true).ToSQL()
	if err != nil {
		return nil, err
	}
	rows, err := s.read.QueryContext(ctx, q, a...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []journal.Producer{}
	for rows.Next() {
		p, err := scanProducer(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, p)
	}
	return result, rows.Err()
}
