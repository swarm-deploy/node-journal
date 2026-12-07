package sqlite

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/google/uuid"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/journal"
	sqlitemigrations "github.com/swarm-deploy/node-journal/migrations/sqlite"
	sqlitedriver "modernc.org/sqlite"
	sqlitelib "modernc.org/sqlite/lib"
)

const testMaxSize = uint64(64 << 20)

func openTest(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.Context(), filepath.Join(t.TempDir(), "journal.sqlite"), testMaxSize, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s
}
func producer() journal.ProducerMetadata {
	return journal.ProducerMetadata{ID: uuid.NewString(), NodeID: "node-1", NodeName: "node"}
}
func events(p journal.ProducerMetadata, at time.Time, count int) []journal.Event {
	result := make([]journal.Event, count)
	for i := range result {
		result[i] = journal.Event{
			ID:             uuid.NewString(),
			ProducerID:     p.ID,
			NodeID:         p.NodeID,
			ReceivedAt:     at,
			Severity:       journal.Info,
			SeverityReason: "container_lifecycle",
			Classifier:     journal.Classifier,
			IncomingEvent: journal.IncomingEvent{
				Sequence:    uint64(i + 1),
				OccurredAt:  at,
				Source:      "docker_events",
				Scope:       "local",
				ObjectType:  "container",
				Action:      "start",
				StackName:   "stack",
				ServiceName: "svc",
				TaskID:      "task",
				ContainerID: "container",
				Attributes:  map[string]string{"a": "b"},
			},
		}
	}
	return result
}
func TestMigrationsConstraintsAndAtomicity(t *testing.T) {
	s := openTest(t)
	ctx := t.Context()
	version, err := schemaVersion(ctx, s.read)
	require.NoError(t, err)
	assert.EqualValues(t, 2, version)
	p := producer()
	now := time.Now().UTC()
	es := events(p, now, 2)
	require.Equal(t, 1, s.write.Stats().MaxOpenConnections)
	var mode string
	require.NoError(t, s.read.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode))
	assert.Equal(t, "wal", mode)
	zero := int32(0)
	es[0].ExitCode = &zero
	es[1].Severity = 99
	_, err = s.Append(ctx, p, es, now)
	require.Error(t, err)
	_, err = s.GetProducer(ctx, p.ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)
	_, err = s.GetEvent(ctx, es[0].ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)
	es[1].Severity = journal.Warning
	result, err := s.Append(ctx, p, es, now)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), result.Acknowledged)
	stored, err := s.GetEvent(ctx, es[0].ID)
	require.NoError(t, err)
	assert.Equal(t, es[0], stored)
	// The unique constraint applies even when bypassing application deduplication.
	duplicate := es[0]
	duplicate.ID = uuid.NewString()
	row, err := eventRecord(duplicate)
	require.NoError(t, err)
	q, a, err := dialect.Insert("events").Rows(row).Prepared(true).ToSQL()
	require.NoError(t, err)
	_, err = s.write.ExecContext(ctx, q, a...)
	require.Error(t, err)
	p.NodeName = "updated"
	state, err := s.Heartbeat(ctx, p, now.Add(time.Minute))
	require.NoError(t, err)
	assert.Equal(t, uint64(2), state.LastSequence)
	assert.Equal(t, "updated", state.NodeName)
	assert.Equal(t, now, state.CreatedAt)
	assert.Equal(t, now, *state.LastOccurredAt)
	state, err = s.Heartbeat(ctx, p, now.Add(-time.Hour))
	require.NoError(t, err)
	assert.Equal(t, now.Add(time.Minute), state.LastSeenAt)
	// Reopening applies no destructive migration; read handle cannot mutate.
	ro, err := Open(ctx, s.path, testMaxSize, false)
	require.NoError(t, err)
	defer func() { require.NoError(t, ro.Close()) }()
	_, err = ro.read.ExecContext(ctx, q, a...)
	assert.Error(t, err)
	persisted, err := ro.GetProducer(ctx, p.ID)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), persisted.LastSequence)
}
func TestSearchFiltersAndPagination(t *testing.T) {
	s := openTest(t)
	ctx := t.Context()
	p := producer()
	now := time.Now().UTC()
	es := events(p, now, 5)
	es[1].ServiceName = "second-service"
	es[1].Severity = journal.Warning
	es[2].StackName = "other"
	es[2].Severity = journal.Error
	es[2].TaskID = "other-task"
	es[3].NodeID = "node-2"
	es[3].ObjectType = "collector"
	es[3].Action = "spool_overflow"
	es[3].Severity = journal.Critical
	es[4].ContainerID = "other-container"
	es[4].Source = "future-source"
	_, err := s.Append(ctx, p, es, now)
	require.NoError(t, err)
	base := journal.Search{From: now.Add(-time.Second), To: now.Add(time.Second), Limit: 100}
	for _, tc := range []struct {
		name   string
		change func(*journal.Search)
		count  int
	}{
		{"all", func(*journal.Search) {}, 5},
		{"node", func(f *journal.Search) { f.NodeIDs = []string{"node-2"} }, 1},
		{"stack timeline across services", func(f *journal.Search) { f.StackNames = []string{"stack"} }, 4},
		{"service", func(f *journal.Search) { f.ServiceNames = []string{"second-service"} }, 1},
		{"task", func(f *journal.Search) { f.TaskIDs = []string{"other-task"} }, 1},
		{"container", func(f *journal.Search) { f.ContainerIDs = []string{"other-container"} }, 1},
		{"source", func(f *journal.Search) { f.Sources = []string{"docker_events"} }, 4},
		{"type", func(f *journal.Search) { f.ObjectTypes = []string{"collector"} }, 1},
		{"action", func(f *journal.Search) { f.Actions = []string{"spool_overflow"} }, 1},
		{"severity", func(f *journal.Search) { f.MinimumSeverity = journal.Warning }, 3},
		{"AND", func(f *journal.Search) { f.StackNames = []string{"stack"}; f.ServiceNames = []string{"second-service"} }, 1},
		{"OR", func(f *journal.Search) { f.ServiceNames = []string{"svc", "second-service"} }, 5},
		{"bound arguments", func(f *journal.Search) { f.StackNames = []string{"' OR 1=1 --"} }, 0},
		{"time", func(f *journal.Search) { f.From = now.Add(time.Nanosecond) }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := base
			tc.change(&f)
			rows, err := s.Search(ctx, f)
			require.NoError(t, err)
			assert.Len(t, rows, tc.count)
			for _, e := range rows {
				assert.Equal(t, journal.Classifier, e.Classifier)
			}
		})
	}
	for _, asc := range []bool{false, true} {
		f := base
		f.Ascending = asc
		f.Limit = 2
		ids := []string{}
		for {
			page, err := s.Search(ctx, f)
			require.NoError(t, err)
			if len(page) == 0 {
				break
			}
			for _, e := range page {
				ids = append(ids, e.ID)
			}
			last := page[len(page)-1]
			f.After = &journal.EventCursor{At: last.OccurredAt, ID: last.ID}
		}
		assert.Len(t, ids, 5)
		assert.Len(t, unique(ids), 5)
		for i := 1; i < len(ids); i++ {
			if asc {
				assert.Less(t, ids[i-1], ids[i])
			} else {
				assert.Greater(t, ids[i-1], ids[i])
			}
		}
	}
}
func unique(ids []string) map[string]bool {
	m := map[string]bool{}
	for _, id := range ids {
		m[id] = true
	}
	return m
}
func TestRetentionBoundariesAndProducerHistory(t *testing.T) {
	s := openTest(t)
	ctx := t.Context()
	p := producer()
	cutoff := time.Now().UTC()
	es := events(p, cutoff, 4)
	es[0].OccurredAt = cutoff.Add(-time.Nanosecond)
	es[1].OccurredAt = cutoff.Add(-time.Hour)
	es[3].OccurredAt = cutoff.Add(time.Nanosecond)
	_, err := s.Append(ctx, p, es, cutoff)
	require.NoError(t, err)
	n, err := s.DeleteBefore(ctx, cutoff, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n)
	n, err = s.DeleteBefore(ctx, cutoff, 10)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n)
	for _, e := range es[2:] {
		_, err = s.GetEvent(ctx, e.ID)
		assert.NoError(t, err)
	}
	state, err := s.GetProducer(ctx, p.ID)
	require.NoError(t, err)
	assert.EqualValues(t, 4, state.LastSequence)
	result, err := s.Append(ctx, p, es, cutoff)
	require.NoError(t, err)
	assert.Equal(t, 4, result.Deduplicated)
	assert.Zero(t, result.Ingested)
	stats, err := s.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, cutoff, stats.Oldest)
	assert.Positive(t, stats.Bytes)
}
func TestProducerQueries(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.Now().UTC()
	p := producer()
	q := producer()
	q.NodeID = "node-2"
	_, err := s.Heartbeat(ctx, p, now.Add(-time.Hour))
	require.NoError(t, err)
	_, err = s.Heartbeat(ctx, q, now)
	require.NoError(t, err)
	list, err := s.ListProducers(ctx, journal.ProducerFilter{State: "stale", StaleBefore: now.Add(-time.Minute), Limit: 10})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, p.ID, list[0].ID)
	list, err = s.ListProducers(ctx, journal.ProducerFilter{NodeID: q.NodeID, State: "active", StaleBefore: now.Add(-time.Minute), Limit: 10})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, q.ID, list[0].ID)
	list, err = s.ListProducers(ctx, journal.ProducerFilter{Limit: 1})
	require.NoError(t, err)
	require.Len(t, list, 1)
	next, err := s.ListProducers(ctx, journal.ProducerFilter{Limit: 1, AfterID: list[0].ID})
	require.NoError(t, err)
	require.Len(t, next, 1)
	assert.NotEqual(t, list[0].ID, next[0].ID)
}
func TestExistingProducerRollback(t *testing.T) {
	s := openTest(t)
	p := producer()
	now := time.Now()
	es := events(p, now, 3)
	_, err := s.Append(t.Context(), p, es[:1], now)
	require.NoError(t, err)
	es[2].Severity = 0
	_, err = s.Append(t.Context(), p, es[1:], now)
	require.Error(t, err)
	state, err := s.GetProducer(t.Context(), p.ID)
	require.NoError(t, err)
	assert.EqualValues(t, 1, state.LastSequence)
	_, err = s.GetEvent(t.Context(), es[1].ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)
	// Bound deletion uses the required single-column stack timeline index.
	q, a, err := dialect.From("sqlite_master").Select("sql").Where(goqu.Ex{"name": "events_stack"}).Prepared(true).ToSQL()
	require.NoError(t, err)
	var ddl string
	require.NoError(t, s.read.QueryRowContext(t.Context(), q, a...).Scan(&ddl))
	assert.Contains(t, ddl, "(stack_name, occurred_at DESC) WHERE stack_name IS NOT NULL")
}

func TestReadModeDoesNotInitializeDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sqlite")
	_, err := Open(t.Context(), path, testMaxSize, false)
	require.Error(t, err)
	_, err = os.Stat(path)
	assert.ErrorIs(t, err, os.ErrNotExist)
	db, err := Open(t.Context(), path, testMaxSize, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
}

func TestDatabaseMaxSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.sqlite")
	const requested = uint64(2<<20 + 123)
	db, err := Open(t.Context(), path, requested, true)
	require.NoError(t, err)

	var pageSize, maxPages, currentPages uint64
	require.NoError(t, db.write.QueryRowContext(t.Context(), "PRAGMA page_size").Scan(&pageSize))
	require.NoError(t, db.write.QueryRowContext(t.Context(), "PRAGMA max_page_count").Scan(&maxPages))
	require.NoError(t, db.write.QueryRowContext(t.Context(), "PRAGMA page_count").Scan(&currentPages))
	assert.Equal(t, requested/pageSize, maxPages)
	require.Greater(t, currentPages, uint64(1))
	require.NoError(t, db.Close())

	_, err = Open(t.Context(), path, (currentPages-1)*pageSize, true)
	assert.ErrorContains(t, err, "apply database.max_size")
}

func TestDatabaseMaxSizeRollbackAndRetention(t *testing.T) {
	ctx := t.Context()
	const maxSize = uint64(512 << 10)
	db, err := Open(ctx, filepath.Join(t.TempDir(), "journal.sqlite"), maxSize, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	p := producer()
	now := time.Now().UTC()
	old := now.Add(-48 * time.Hour)
	var acknowledged uint64
	var rejected []journal.Event
	for range 32 {
		batch := events(p, old, 2)
		batch[0].Sequence = acknowledged + 1
		batch[1].Sequence = acknowledged + 2
		batch[1].Attributes["data"] = strings.Repeat("x", 64<<10)
		result, appendErr := db.Append(ctx, p, batch, now)
		if appendErr != nil {
			var sqliteErr *sqlitedriver.Error
			require.ErrorAs(t, appendErr, &sqliteErr)
			require.Equal(t, sqlitelib.SQLITE_FULL, sqliteErr.Code())
			rejected = batch
			break
		}
		require.Equal(t, 2, result.Ingested)
		acknowledged = result.Acknowledged
	}
	require.NotEmpty(t, rejected, "writes must hit the configured size limit")
	require.Positive(t, acknowledged, "at least one batch must commit before filling the database")

	state, err := db.GetProducer(ctx, p.ID)
	require.NoError(t, err)
	assert.Equal(t, acknowledged, state.LastSequence)
	for _, event := range rejected {
		_, err = db.GetEvent(ctx, event.ID)
		assert.ErrorIs(t, err, journal.ErrNotFound)
	}
	var pageSize, pages uint64
	require.NoError(t, db.read.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize))
	require.NoError(t, db.read.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages))
	assert.LessOrEqual(t, pages*pageSize, maxSize)

	deleted, err := db.DeleteBefore(ctx, now, 1000)
	require.NoError(t, err)
	assert.Equal(t, int64(acknowledged), deleted)
	state, err = db.GetProducer(ctx, p.ID)
	require.NoError(t, err)
	assert.Equal(t, acknowledged, state.LastSequence)

	result, err := db.Append(ctx, p, rejected, now)
	require.NoError(t, err)
	assert.Equal(t, acknowledged+2, result.Acknowledged)
	assert.Equal(t, 2, result.Ingested)
	for _, event := range rejected {
		stored, getErr := db.GetEvent(ctx, event.ID)
		require.NoError(t, getErr)
		assert.Equal(t, event, stored)
	}
	result, err = db.Append(ctx, p, rejected, now)
	require.NoError(t, err)
	assert.Equal(t, 2, result.Deduplicated)
	assert.Zero(t, result.Ingested)
}

func TestUpgradeExistingEventDatabase(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "v1.sqlite")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectSQLite3, db, sqlitemigrations.Events)
	require.NoError(t, err)
	_, err = provider.UpTo(ctx, 1)
	require.NoError(t, err)

	p := producer()
	now := time.Now().UTC()
	old := events(p, now, 1)[0]
	old.Classifier = "docker-events/v1"
	meta := metadataRecord(p, now)
	meta["created_at"], meta["last_sequence"] = now.UnixNano(), 1
	meta["last_occurred_at"] = now.UnixNano()
	row, err := eventRecord(old)
	require.NoError(t, err)
	delete(row, "source_event_id")
	for _, ds := range []*goqu.InsertDataset{dialect.Insert("producers").Rows(meta), dialect.Insert("events").Rows(row)} {
		q, args, buildErr := ds.Prepared(true).ToSQL()
		require.NoError(t, buildErr)
		_, err = db.ExecContext(ctx, q, args...)
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())

	s, err := Open(ctx, path, testMaxSize, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	got, err := s.GetEvent(ctx, old.ID)
	require.NoError(t, err)
	assert.Equal(t, old, got)
	next := events(p, now, 1)[0]
	next.Sequence = 2
	result, err := s.Append(ctx, p, []journal.Event{old, next}, now)
	require.NoError(t, err)
	assert.Equal(t, journal.AppendResult{Acknowledged: 2, Ingested: 1, Deduplicated: 1}, result)
}

func TestSourceIdentityLifetimeAndSequenceRollback(t *testing.T) {
	s := openTest(t)
	ctx := t.Context()
	now := time.Now().UTC()
	a, b := producer(), producer()
	first := events(a, now, 1)
	first[0].SourceEventID = strings.Repeat("a", 64)
	_, err := s.Append(ctx, a, first, now)
	require.NoError(t, err)

	batch := events(b, now, 3)
	batch[0].SourceEventID = first[0].SourceEventID
	batch[1].SourceEventID = strings.Repeat("b", 64)
	batch[2].SourceEventID = first[0].SourceEventID
	batch[2].Source = "future-source"

	batch[2].Sequence = 4
	_, err = s.Append(ctx, b, batch, now)
	var gap *journal.SequenceGap
	require.ErrorAs(t, err, &gap)
	assert.EqualValues(t, 0, gap.Acknowledged)
	assert.EqualValues(t, 1, gap.Expected)
	_, err = s.GetProducer(ctx, b.ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)
	_, err = s.GetEvent(ctx, batch[1].ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)

	batch[2].Sequence = 3
	result, err := s.Append(ctx, b, batch, now)
	require.NoError(t, err)
	assert.Equal(t, journal.AppendResult{Acknowledged: 3, Ingested: 2, Deduplicated: 1}, result)
	got, err := s.GetEvent(ctx, first[0].ID)
	require.NoError(t, err)
	assert.Equal(t, first[0], got)
	deleted, err := s.DeleteBefore(ctx, now.Add(time.Second), 100)
	require.NoError(t, err)
	assert.EqualValues(t, 3, deleted)
	result, err = s.Append(ctx, b, batch, now)
	require.NoError(t, err)
	assert.Equal(t, journal.AppendResult{Acknowledged: 3, Deduplicated: 3}, result)
	c := producer()
	late := events(c, now, 1)
	late[0].SourceEventID = first[0].SourceEventID
	result, err = s.Append(ctx, c, late, now)
	require.NoError(t, err)
	assert.Equal(t, journal.AppendResult{Acknowledged: 1, Ingested: 1}, result)
}
