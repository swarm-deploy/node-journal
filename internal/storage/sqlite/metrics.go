package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	migrations "github.com/swarm-deploy/node-journal/migrations/sqlite"
)

const warmTable = "container_rollups_5m"
const coldTable = "workload_rollups_1h"

// MetricsStore owns independent SQLite pools for the resource time series.
type MetricsStore struct {
	read, write *sql.DB
}

func OpenMetrics(ctx context.Context, path string, writable bool) (*MetricsStore, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: abs}
	s := &MetricsStore{}
	if writable {
		f, err := os.OpenFile(abs, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err = f.Close(); err != nil {
			return nil, err
		}
		// auto_vacuum must be set on the empty file before WAL creates its header.
		u.RawQuery = url.Values{"_pragma": {"busy_timeout(5000)", "foreign_keys(ON)", "auto_vacuum(INCREMENTAL)", "synchronous(NORMAL)"}, "_txlock": {"immediate"}}.Encode()
		s.write, err = sql.Open("sqlite", u.String())
		if err != nil {
			return nil, err
		}
		s.write.SetMaxOpenConns(1)
		s.write.SetMaxIdleConns(1)
		var mode string
		err = s.write.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode)
		if err == nil && mode != "wal" {
			err = fmt.Errorf("metrics WAL mode unavailable")
		}
		if err == nil {
			err = migrate(ctx, s.write, migrations.Metrics, migrations.MetricsVersion)
		}
		if err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	u.RawQuery = url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(5000)", "query_only(ON)"}}.Encode()
	s.read, err = sql.Open("sqlite", u.String())
	if err == nil {
		s.read.SetMaxOpenConns(max(4, runtime.NumCPU()))
		var version int64
		version, err = schemaVersion(ctx, s.read)
		if err == nil && version != migrations.MetricsVersion {
			err = fmt.Errorf("unsupported metrics schema version %d", version)
		}
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *MetricsStore) Close() error {
	var r, w error
	if s.read != nil {
		r = s.read.Close()
	}
	if s.write != nil {
		w = s.write.Close()
	}
	return errors.Join(r, w)
}

func (s *MetricsStore) Warm(ctx context.Context, f metrics.Filter) ([]metrics.Rollup, error) {
	q := goqu.New("sqlite3", s.read).From(warmTable).Where(goqu.C("bucket_ts").Between(goqu.Range(f.From, f.To)))
	if f.Service != "" {
		q = q.Where(goqu.Ex{"kind": metrics.Swarm, "workload_name": f.Service})
	}
	if f.Node != "" {
		q = q.Where(goqu.Ex{"node_id": f.Node})
	}
	if f.ID != "" {
		q = q.Where(goqu.Ex{"container_id": f.ID})
	}
	if f.Task != "" {
		q = q.Where(goqu.Ex{"task_id": f.Task}, goqu.L("task_id != ''"))
	}
	var rows []metrics.Rollup
	err := q.Prepared(true).ScanStructsContext(ctx, &rows)
	return rows, err
}

func (s *MetricsStore) Cold(ctx context.Context, service string, from, to int64) ([]metrics.Hour, error) {
	var rows []metrics.Hour
	err := goqu.New("sqlite3", s.read).From(coldTable).Where(goqu.Ex{"kind": metrics.Swarm, "workload_name": service},
		goqu.C("bucket_ts").Between(goqu.Range(from, to))).Prepared(true).ScanStructsContext(ctx, &rows)
	return rows, err
}

func (s *MetricsStore) Nodes(ctx context.Context, cutoff int64) ([]metrics.Headroom, error) {
	var rows []metrics.Headroom
	err := goqu.New("sqlite3", s.read).From("node_headroom").Where(goqu.C("updated_at").Gt(cutoff)).Prepared(true).ScanStructsContext(ctx, &rows)
	return rows, err
}

func (s *MetricsStore) Restore(ctx context.Context) ([]metrics.Bucket, int64, error) {
	db := goqu.New("sqlite3", s.read)
	var blobs [][]byte
	if err := db.From("open_metric_buckets").Select("samples").Prepared(true).ScanValsContext(ctx, &blobs); err != nil {
		return nil, 0, err
	}
	buckets := make([]metrics.Bucket, 0, len(blobs))
	for _, blob := range blobs {
		var b metrics.Bucket
		if err := json.Unmarshal(blob, &b); err != nil {
			return nil, 0, err
		}
		buckets = append(buckets, b)
	}
	// A checkpoint is a complete copy of its open rollup and can be extended.
	var latest sql.NullInt64
	_, err := db.From(warmTable).Select(goqu.MAX("bucket_ts")).Where(goqu.C("bucket_ts").NotIn(
		db.From("open_metric_buckets").Select("bucket_ts"))).Prepared(true).ScanValContext(ctx, &latest)
	var cutoff int64
	if latest.Valid {
		cutoff = latest.Int64 + int64(metrics.BucketWidth.Seconds())
	}
	return buckets, cutoff, err
}

func excluded(columns ...string) goqu.Record {
	update := make(goqu.Record, len(columns))
	for _, c := range columns {
		update[c] = goqu.T("excluded").Col(c)
	}
	return update
}

var summaryCols = []string{"samples_count", "cpu_avg", "cpu_p95", "cpu_max", "cpu_throttled_ratio", "mem_avg_mb", "mem_p95_mb", "mem_max_mb", "oom_kills"}

func (s *MetricsStore) Save(ctx context.Context, batch metrics.FlushBatch) error {
	db := goqu.New("sqlite3", s.write)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return tx.Wrap(func() error {
		hours := make(map[int64]bool)
		changes := excluded(summaryCols...)
		for _, c := range []string{"node_id", "task_id", "slot", "kind"} {
			changes[c] = goqu.T("excluded").Col(c)
		}
		for _, r := range batch.Rows {
			if r.Kind == metrics.Standalone {
				// When a second standalone bucket arrives, its first hour also becomes eligible.
				var first []int64
				err := tx.From(warmTable).Select("bucket_ts").Where(goqu.Ex{"container_id": r.ID, "workload_name": r.Workload}).Limit(2).Prepared(true).ScanValsContext(ctx, &first)
				if err != nil {
					return err
				}
				if len(first) == 1 && first[0] != r.TS {
					// Never rebuild an already compressed hour from partially expired input.
					firstHour := first[0] / 3600 * 3600
					if firstHour >= batch.WarmFrom {
						hours[firstHour] = true
					}
				}
			}
			_, err := tx.Insert(warmTable).Rows(r).OnConflict(goqu.DoUpdate("workload_name,container_id,bucket_ts", changes)).Prepared(true).Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
			hours[r.TS/3600*3600] = true
		}
		for hour := range hours {
			_, err := tx.Insert("pending_metric_hours").Rows(goqu.Record{"bucket_ts": hour}).OnConflict(goqu.DoNothing()).Prepared(true).Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
		}
		_, err := tx.Delete("open_metric_buckets").Where(goqu.C("bucket_ts").Lt(batch.Cutoff)).Prepared(true).Executor().ExecContext(ctx)
		if err != nil {
			return err
		}
		for _, b := range batch.Open {
			data, err := json.Marshal(b)
			if err != nil {
				return err
			}
			_, err = tx.Insert("open_metric_buckets").Rows(goqu.Record{"container_id": b.ID, "bucket_ts": b.TS, "samples": data}).
				OnConflict(goqu.DoUpdate("container_id,bucket_ts", excluded("samples"))).Prepared(true).Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
		}
		headUpdate := goqu.Record{}
		for _, col := range []string{"total_cpu", "free_cpu", "total_mem", "available_mem", "updated_at"} {
			headUpdate[col] = goqu.Case().When(goqu.I("excluded.updated_at").Gte(goqu.I("node_headroom.updated_at")), goqu.T("excluded").Col(col)).Else(goqu.T("node_headroom").Col(col))
		}
		for _, h := range batch.Nodes {
			_, err = tx.Insert("node_headroom").Rows(h).OnConflict(goqu.DoUpdate("node_id", headUpdate)).Prepared(true).Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
		}
		return nil
	})
}
