package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	migrations "github.com/swarm-deploy/node-journal/migrations/sqlite"
)

func TestIndependentMetricMigrations(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	eventsPath := filepath.Join(dir, "events.sqlite")
	path := filepath.Join(dir, "metrics.db")
	_, err := OpenMetrics(ctx, path, false)
	require.Error(t, err)
	require.NoFileExists(t, path)
	// Reproduce the original flat directory and its existing Goose ledger.
	script, err := fs.ReadFile(migrations.Events, "001_initial.sql")
	require.NoError(t, err)
	legacy, err := sql.Open("sqlite", eventsPath)
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectSQLite3, legacy, fstest.MapFS{"001_initial.sql": &fstest.MapFile{Data: script}})
	require.NoError(t, err)
	_, err = provider.Up(ctx)
	require.NoError(t, err)
	_, err = legacy.Exec("INSERT INTO producers VALUES (?,?,?,?,?,?,?,?,?)", "6c206104-51ad-4c20-ac49-79acb7207dce", "node", "", "", "", 1, 1, 7, nil)
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	for range 2 {
		m, err := OpenMetrics(ctx, path, true)
		require.NoError(t, err)
		db, err := Open(ctx, eventsPath, 1<<30, true)
		require.NoError(t, err)
		var seq int
		require.NoError(t, db.read.QueryRow("SELECT last_sequence FROM producers").Scan(&seq))
		assert.Equal(t, 7, seq)
		var count int
		for _, c := range []*sql.DB{db.read, m.read} {
			require.NoError(t, c.QueryRow("SELECT count(*) FROM goose_db_version WHERE version_id=1").Scan(&count))
			assert.Equal(t, 1, count)
		}
		require.NoError(t, m.read.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name IN ('events','producers')").Scan(&count))
		assert.Zero(t, count)
		require.NoError(t, db.read.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name IN ('container_rollups_5m','workload_rollups_1h')").Scan(&count))
		assert.Zero(t, count)
		for _, tc := range []struct {
			db           *sql.DB
			pragma, want string
		}{
			{m.write, "journal_mode", "wal"}, {m.write, "synchronous", "1"}, {m.write, "busy_timeout", "5000"}, {m.write, "auto_vacuum", "2"},
			{m.read, "query_only", "1"}, {m.read, "busy_timeout", "5000"},
		} {
			var actual string
			require.NoError(t, tc.db.QueryRow("PRAGMA "+tc.pragma).Scan(&actual))
			assert.Equal(t, tc.want, actual, tc.pragma)
		}
		assert.Equal(t, 1, m.write.Stats().MaxOpenConnections)
		assert.Equal(t, max(4, runtime.NumCPU()), m.read.Stats().MaxOpenConnections)
		_, err = m.read.Exec("DELETE FROM node_headroom")
		require.ErrorContains(t, err, "readonly")
		require.NoError(t, m.Close())
		require.NoError(t, db.Close())
	}
}

func resourceStore(t *testing.T, path string, writable bool) (*MetricsStore, *metrics.Service) {
	t.Helper()
	store, err := OpenMetrics(t.Context(), path, writable)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	s, err := metrics.NewService(t.Context(), store, 72*time.Hour, writable)
	require.NoError(t, err)
	return store, s
}

func pushMetric(s *metrics.Service, at time.Time, id, kind string, cpu, mem float64, oom uint32) error {
	c := metrics.Container{ID: id, Workload: "web", Node: "node", Kind: kind}
	if kind == metrics.Swarm {
		c.Task = "task-" + id
	}
	return s.Push(metrics.Headroom{Node: "node", Updated: at.UnixNano(), FreeCPU: 1, TotalCPU: 4}, []metrics.Sample{{Container: c, Measurement: metrics.Measurement{CPU: cpu, Mem: mem, Peak: mem + 1, Throttled: .25, OOM: oom}}})
}

func TestWarmColdAggregationAndRetention(t *testing.T) {
	ctx := t.Context()
	store, s := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	start := time.Now().Truncate(time.Hour).Add(-3 * time.Hour)
	for i := range 20 {
		at := start.Add(time.Duration(i) * time.Second)
		require.NoError(t, pushMetric(s, at, "a", metrics.Swarm, float64(i+1), float64(i+1), 1))
	}
	require.NoError(t, pushMetric(s, start, "b", metrics.Swarm, 30, 30, 1))
	require.NoError(t, pushMetric(s, start.Add(5*time.Minute), "a", metrics.Swarm, 10, 10, 1))
	require.NoError(t, pushMetric(s, start, "one-off", metrics.Standalone, 1, 10, 0))
	require.NoError(t, pushMetric(s, start, "killed", metrics.Standalone, 1, 10, 2))
	require.NoError(t, pushMetric(s, start, "compose", metrics.Compose, 1, 10, 0))
	// This standalone becomes eligible when it reappears in another hour.
	require.NoError(t, pushMetric(s, start, "recur", metrics.Standalone, 1, 10, 0))
	f := metrics.Filter{From: start.Unix(), To: start.Add(time.Hour).Unix(), Service: "web"}
	hot, err := s.Rows(ctx, f)
	require.NoError(t, err)
	require.Len(t, hot, 3)
	assert.EqualValues(t, 19, hot[0].CPUP95)
	assert.EqualValues(t, 21, hot[0].MemMax)
	end := start.Add(time.Hour)
	for range 2 {
		require.NoError(t, s.Flush(ctx, end, false))
		require.NoError(t, store.Downsample(ctx, end))
	}
	after, err := s.Rows(ctx, f)
	require.NoError(t, err)
	assert.Equal(t, hot, after)
	hours, err := store.Cold(ctx, "web", start.Unix(), end.Unix())
	require.NoError(t, err)
	require.Len(t, hours, 1)
	h := hours[0]
	assert.EqualValues(t, 22, h.Count)
	assert.EqualValues(t, 22, h.OOM)
	assert.EqualValues(t, 2, h.Active)
	assert.InDelta(t, 250.0/22, h.CPUAvg, 1e-10)
	assert.EqualValues(t, 19, h.CPUP95)
	assert.EqualValues(t, 31, h.MemMax)
	assert.InDelta(t, 30/((220.0/21+30)/2), h.MemSkew, 1e-10)
	var n int
	require.NoError(t, store.read.QueryRow("SELECT samples_count FROM workload_rollups_1h WHERE kind='standalone'").Scan(&n))
	assert.Equal(t, 1, n)
	require.NoError(t, pushMetric(s, end, "recur", metrics.Standalone, 2, 20, 0))
	require.NoError(t, s.Flush(ctx, end.Add(time.Hour), false))
	require.NoError(t, store.Downsample(ctx, end.Add(time.Hour)))
	require.NoError(t, store.read.QueryRow("SELECT sum(samples_count) FROM workload_rollups_1h WHERE kind='standalone'").Scan(&n))
	assert.Equal(t, 3, n)
	// Retention removes old container detail while keeping the hourly profile.
	require.NoError(t, store.Retain(ctx, end, start.Add(-time.Hour), end))
	p, err := s.Profile(ctx, "web", end.Add(72*time.Hour), 7*24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 22, p.Count)
	assert.Zero(t, p.Observed)
	assert.Empty(t, p.Leaks)
	assert.True(t, p.DetailFrom.IsZero())
	assert.True(t, p.DetailThrough.IsZero())
	require.NoError(t, store.Retain(ctx, end, end, end))
	hours, err = store.Cold(ctx, "web", start.Unix(), end.Unix())
	require.NoError(t, err)
	assert.Empty(t, hours)
}

func TestCheckpointRollbackRestartAndHeadroom(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, s := resourceStore(t, path, true)
	now := time.Now().Truncate(metrics.BucketWidth).Add(time.Minute)
	require.NoError(t, pushMetric(s, now, "a", metrics.Swarm, 1, 10, 2))
	// An error in the transaction must not consume samples or publish rollups.
	_, err := db.write.Exec("CREATE TRIGGER fail_headroom BEFORE INSERT ON node_headroom BEGIN SELECT RAISE(ABORT,'test failure'); END")
	require.NoError(t, err)
	require.Error(t, s.Flush(ctx, now, true))
	rows, err := db.Warm(ctx, metrics.Filter{ID: "a", To: now.Unix()})
	require.NoError(t, err)
	assert.Empty(t, rows)
	_, err = db.write.Exec("DROP TRIGGER fail_headroom")
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, s.Flush(ctx, now, true))
	}
	require.NoError(t, db.Close())
	_, reader := resourceStore(t, path, false)
	nodes, err := reader.LiveNodes(ctx, now)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Equal(t, "node", nodes[0].Node)
	nodes, err = reader.LiveNodes(ctx, now.Add(metrics.HeadroomTTL))
	require.NoError(t, err)
	assert.Empty(t, nodes)
	db, s = resourceStore(t, path, true)
	require.NoError(t, pushMetric(s, now, "a", metrics.Swarm, 1, 10, 2))
	require.NoError(t, pushMetric(s, now.Add(time.Second), "a", metrics.Swarm, 3, 50, 1))
	f := metrics.Filter{ID: "a", From: now.Truncate(metrics.BucketWidth).Unix(), To: now.Unix()}
	for range 2 {
		rows, err = s.Rows(ctx, f)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.EqualValues(t, 2, rows[0].Count)
		assert.EqualValues(t, 2, rows[0].CPUAvg)
		assert.EqualValues(t, 50, rows[0].MemP95)
		assert.EqualValues(t, 3, rows[0].OOM)
		require.NoError(t, s.Flush(ctx, now.Add(metrics.BucketWidth), false))
	}
	restored, _, err := db.Restore(ctx)
	require.NoError(t, err)
	assert.Empty(t, restored)
}

func TestConcurrentResourceReadersAndWriter(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, s := resourceStore(t, path, true)
	_, reader := resourceStore(t, path, false)
	start := time.Now().Truncate(time.Hour)
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := range 8 {
		client := s
		if i%2 == 0 {
			client = reader
		}
		wg.Go(func() {
			for range 30 {
				_, err := client.Profile(ctx, "web", start.Add(time.Hour), 24*time.Hour)
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 12 {
			at := start.Add(time.Duration(i) * metrics.BucketWidth)
			for j := range 4 {
				if err := pushMetric(s, at, fmt.Sprint(j), metrics.Swarm, 1, 42, 1); err != nil {
					errs <- err
					return
				}
			}
			if err := s.Flush(ctx, at.Add(metrics.BucketWidth+metrics.FlushGrace), false); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range 8 {
			if err := db.Downsample(context.Background(), start.Add(time.Hour)); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}
	p, err := reader.Profile(ctx, "web", start.Add(time.Hour), 24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 48, p.OOM)
	assert.Equal(t, 4, p.Observed)
}

func TestLongProfileKeepsHourlyTotalsAndIdentifiesRecentLeaks(t *testing.T) {
	ctx := t.Context()
	store, s := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	now := time.Now().Truncate(time.Hour)
	old := now.Add(-4 * 24 * time.Hour)
	recent := now.Add(-time.Hour)
	for i := range 12 {
		offset := time.Duration(i) * metrics.BucketWidth
		require.NoError(t, pushMetric(s, old.Add(offset), "old", metrics.Swarm, 3, 200, 1))
		require.NoError(t, pushMetric(s, recent.Add(offset), "new", metrics.Swarm, 1, 100+float64(i), 0))
	}
	require.NoError(t, s.Flush(ctx, now.Add(metrics.FlushGrace), false))
	require.NoError(t, store.Downsample(ctx, now))
	require.NoError(t, store.Retain(ctx, now.Add(-72*time.Hour), now.Add(-30*24*time.Hour), now.Add(-metrics.HeadroomTTL)))
	p, err := s.Profile(ctx, "web", now, 7*24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 24, p.Count)
	assert.EqualValues(t, 12, p.OOM)
	assert.EqualValues(t, 2, p.CPUAvg)
	assert.Equal(t, 1, p.Observed)
	assert.True(t, recent.Equal(p.DetailFrom))
	assert.True(t, now.Equal(p.DetailThrough))
	require.Len(t, p.Leaks, 1)
	assert.Equal(t, "new", p.Leaks[0].ID)
	assert.Equal(t, metrics.Growth, p.Trend)
	// The exact 48h boundary retains five-minute (including hot) semantics.
	require.NoError(t, pushMetric(s, now, "new", metrics.Swarm, 9, 112, 0))
	short, err := s.Profile(ctx, "web", now, 48*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 13, short.Count)
	assert.EqualValues(t, 9, short.CPUMax)
	// After detail expires an hourly peak can still classify the memory profile.
	require.NoError(t, store.Retain(ctx, now, old, now))
	cold, err := s.Profile(ctx, "web", now.Add(4*24*time.Hour), 10*24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 24, cold.Count)
	assert.Equal(t, metrics.Stable, cold.Trend)
	assert.Empty(t, cold.Leaks)
	assert.True(t, cold.DetailFrom.IsZero())
}

func TestFlushGraceAcceptsBoundarySamples(t *testing.T) {
	boundary := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		sealed  bool
	}{
		{"boundary", 0, false},
		{"inside grace", metrics.FlushGrace / 2, false},
		{"end of grace", metrics.FlushGrace - time.Nanosecond, false},
		{"grace expired", metrics.FlushGrace, true},
		{"after grace", metrics.FlushGrace + time.Nanosecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, s := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
			require.NoError(t, pushMetric(s, boundary.Add(-2*time.Second), "a", metrics.Swarm, 1, 10, 1))
			require.NoError(t, s.Flush(ctx, boundary.Add(tc.elapsed), false))
			err := pushMetric(s, boundary.Add(-time.Second), "a", metrics.Swarm, 3, 30, 2)
			if tc.sealed {
				require.ErrorIs(t, err, metrics.ErrSealed)
			} else {
				require.NoError(t, err)
				// A retry inside grace must still replace the same observation.
				require.NoError(t, pushMetric(s, boundary.Add(-time.Second), "a", metrics.Swarm, 3, 30, 2))
				stored, err := store.Warm(ctx, metrics.Filter{To: boundary.Unix()})
				require.NoError(t, err)
				assert.Empty(t, stored)
			}
			require.NoError(t, s.Flush(ctx, boundary.Add(metrics.FlushGrace), false))
			rows, err := store.Warm(ctx, metrics.Filter{To: boundary.Unix()})
			require.NoError(t, err)
			require.Len(t, rows, 1)
			nodes, err := s.LiveNodes(ctx, boundary.Add(metrics.FlushGrace))
			require.NoError(t, err)
			require.Len(t, nodes, 1)
			if tc.sealed {
				assert.EqualValues(t, 1, rows[0].Count)
				assert.EqualValues(t, 1, rows[0].OOM)
				assert.Equal(t, boundary.Add(-2*time.Second).UnixNano(), nodes[0].Updated)
			} else {
				assert.EqualValues(t, 2, rows[0].Count)
				assert.EqualValues(t, 3, rows[0].OOM)
				assert.EqualValues(t, 2, rows[0].CPUAvg)
				assert.Equal(t, boundary.Add(-time.Second).UnixNano(), nodes[0].Updated)
			}
		})
	}
}

func TestFinalFlushCheckpointsBothBucketsDuringGrace(t *testing.T) {
	ctx := t.Context()
	store, s := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	boundary := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	for _, at := range []time.Time{boundary.Add(-time.Second), boundary} {
		require.NoError(t, pushMetric(s, at, "a", metrics.Swarm, 1, 10, 2))
	}
	require.NoError(t, s.Flush(ctx, boundary.Add(metrics.FlushGrace-time.Nanosecond), true))
	open, _, err := store.Restore(ctx)
	require.NoError(t, err)
	require.Len(t, open, 2)
	for _, b := range open {
		assert.GreaterOrEqual(t, b.TS, boundary.Add(-metrics.BucketWidth).Unix())
		assert.Len(t, b.Points, 1)
	}
	rows, err := store.Warm(ctx, metrics.Filter{To: boundary.Unix()})
	require.NoError(t, err)
	assert.Len(t, rows, 2)
	// Expiry removes only the preceding bucket's checkpoint.
	require.NoError(t, s.Flush(ctx, boundary.Add(metrics.FlushGrace), false))
	open, _, err = store.Restore(ctx)
	require.NoError(t, err)
	require.Len(t, open, 1)
	assert.Equal(t, boundary.Unix(), open[0].TS)
}

func TestRestartFinalizesExpiredCheckpoints(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "metrics.db")
	store, s := resourceStore(t, path, true)
	now := time.Now()
	old := now.Truncate(time.Hour).Add(-2 * time.Hour)
	current := now.Truncate(metrics.BucketWidth)
	require.NoError(t, pushMetric(s, old, "old", metrics.Swarm, 1, 10, 2))
	require.NoError(t, pushMetric(s, old.Add(time.Second), "old", metrics.Swarm, 3, 30, 1))
	require.NoError(t, pushMetric(s, current, "current", metrics.Swarm, 5, 50, 0))
	// Checkpoint with a historical clock to model downtime for the older bucket
	// while also exercising preservation of a bucket still open on restart.
	require.NoError(t, s.Flush(ctx, old.Add(metrics.BucketWidth+metrics.FlushGrace-time.Nanosecond), true))
	require.NoError(t, store.Close())
	store, s = resourceStore(t, path, true)
	open, _, err := store.Restore(ctx)
	require.NoError(t, err)
	require.Len(t, open, 1)
	assert.Equal(t, "current", open[0].ID)
	assert.ErrorIs(t, pushMetric(s, old, "old", metrics.Swarm, 9, 90, 9), metrics.ErrSealed)
	require.NoError(t, pushMetric(s, current.Add(time.Second), "current", metrics.Swarm, 7, 70, 1))
	rows, err := s.Rows(ctx, metrics.Filter{To: now.Add(metrics.BucketWidth).Unix()})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.EqualValues(t, 2, rows[0].Count)
	assert.EqualValues(t, 3, rows[0].OOM)
	assert.EqualValues(t, 30, rows[0].MemP95)
	assert.EqualValues(t, 2, rows[1].Count)
	require.NoError(t, store.Downsample(ctx, now))
	hours, err := store.Cold(ctx, "web", old.Unix(), old.Unix())
	require.NoError(t, err)
	require.Len(t, hours, 1)
	assert.EqualValues(t, 2, hours[0].Count)
	assert.EqualValues(t, 3, hours[0].OOM)
}

func TestProfileUsesColdBeyondWarmRetention(t *testing.T) {
	ctx := t.Context()
	store, _ := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	s, err := metrics.NewService(ctx, store, 24*time.Hour, true)
	require.NoError(t, err)
	now := time.Now().Truncate(time.Hour)
	old, recent := now.Add(-36*time.Hour), now.Add(-time.Hour)
	require.NoError(t, pushMetric(s, old, "old", metrics.Swarm, 3, 300, 2))
	require.NoError(t, pushMetric(s, recent, "recent", metrics.Swarm, 1, 100, 1))
	require.NoError(t, s.Flush(ctx, now.Add(metrics.FlushGrace), false))
	require.NoError(t, store.Downsample(ctx, now))
	require.NoError(t, store.Retain(ctx, now.Add(-24*time.Hour), now.Add(-30*24*time.Hour), now))
	require.NoError(t, pushMetric(s, now, "hot", metrics.Swarm, 9, 900, 4))
	for _, tc := range []struct {
		window time.Duration
		count  int64
		oom    int64
		cpu    float64
	}{
		{24 * time.Hour, 2, 5, 5},
		{24*time.Hour + time.Second, 1, 1, 1},
		{48 * time.Hour, 2, 3, 2},
	} {
		t.Run(tc.window.String(), func(t *testing.T) {
			p, err := s.Profile(ctx, "web", now, tc.window)
			require.NoError(t, err)
			assert.Equal(t, tc.count, p.Count)
			assert.Equal(t, tc.oom, p.OOM)
			assert.Equal(t, tc.cpu, p.CPUAvg)
			assert.Equal(t, 2, p.Observed)
			assert.True(t, recent.Equal(p.DetailFrom))
		})
	}
}

func TestMaintenanceRetainsUnfinishedHour(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store, _ := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	// Exercise the defensive boundary independently of configuration validation.
	s, err := metrics.NewService(ctx, store, 0, true)
	require.NoError(t, err)
	hour := time.Now().Truncate(time.Hour)
	old := hour.Add(-2 * time.Hour)
	require.NoError(t, pushMetric(s, old, "old", metrics.Swarm, 1, 10, 1))
	require.NoError(t, pushMetric(s, hour, "current", metrics.Swarm, 3, 30, 2))
	require.NoError(t, s.Flush(ctx, time.Now(), true))
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx, 30*24*time.Hour, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	}()
	defer func() { cancel(); <-done }()
	require.Eventually(t, func() bool {
		rows, err := store.Warm(ctx, metrics.Filter{ID: "old", To: hour.Unix()})
		return err == nil && len(rows) == 0
	}, 5*time.Second, 10*time.Millisecond)
	rows, err := store.Warm(ctx, metrics.Filter{ID: "current", To: hour.Unix()})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.EqualValues(t, 2, rows[0].OOM)
	// The retained row can still be compressed when its hour completes.
	require.NoError(t, store.Downsample(ctx, hour.Add(time.Hour)))
	hours, err := store.Cold(ctx, "web", hour.Unix(), hour.Unix())
	require.NoError(t, err)
	require.Len(t, hours, 1)
	assert.EqualValues(t, 1, hours[0].Count)
	assert.EqualValues(t, 2, hours[0].OOM)
}
