package sqlite

import (
	"context"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/metrics"
)

func (s *MetricsStore) Downsample(ctx context.Context, now time.Time) error {
	db := goqu.New("sqlite3", s.write)
	var hours []int64
	if err := db.From("pending_metric_hours").Select("bucket_ts").
		Where(goqu.C("bucket_ts").Lt(now.Truncate(time.Hour).Unix())).Order(goqu.C("bucket_ts").Asc()).
		Prepared(true).ScanValsContext(ctx, &hours); err != nil {
		return err
	}
	for _, hour := range hours {
		if err := s.compressHour(ctx, db, hour); err != nil {
			return err
		}
	}
	return nil
}

func (s *MetricsStore) compressHour(ctx context.Context, db *goqu.Database, hour int64) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return tx.Wrap(func() error {
		other := dialect.From(goqu.T(warmTable).As("other")).Select(goqu.L("1")).
			Where(goqu.I("other.container_id").Eq(goqu.I("b.container_id")), goqu.I("other.bucket_ts").Neq(goqu.I("b.bucket_ts")))
		var rows []metrics.Rollup
		err := tx.From(goqu.T(warmTable).As("b")).Select(goqu.T("b").All()).
			Where(goqu.I("b.bucket_ts").Gte(hour), goqu.I("b.bucket_ts").Lt(hour+3600),
				goqu.Or(goqu.I("b.kind").Neq(metrics.Standalone), goqu.I("b.oom_kills").Gt(0), goqu.L("EXISTS ?", other))).
			Prepared(true).ScanStructsContext(ctx, &rows)
		if err != nil {
			return err
		}
		type workload struct{ kind, name string }
		groups := make(map[workload][]metrics.Rollup)
		for _, r := range rows {
			k := workload{r.Kind, r.Workload}
			groups[k] = append(groups[k], r)
		}
		update := excluded(summaryCols...)
		for _, c := range []string{"observed_buckets", "active_tasks_max", "mem_skew_ratio", "cpu_skew_ratio"} {
			update[c] = goqu.T("excluded").Col(c)
		}
		for k, rows := range groups {
			h := metrics.Summarize(rows)
			h.Kind, h.Workload, h.TS = k.kind, k.name, hour
			_, err := tx.Insert(coldTable).Rows(h).OnConflict(goqu.DoUpdate("kind,workload_name,bucket_ts", update)).Prepared(true).Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
		}
		_, err = tx.Delete("pending_metric_hours").Where(goqu.Ex{"bucket_ts": hour}).Prepared(true).Executor().ExecContext(ctx)
		return err
	})
}

func bucketStartSec(atNS int64, width time.Duration) int64 {
	return time.Unix(0, atNS).UTC().Truncate(width).Unix()
}

// Retain deletes at most 1,000 primary keys per transaction, allowing other
// SQLite writers to make progress between batches.
func (s *MetricsStore) Retain(ctx context.Context, warm, cold, now time.Time) error {
	db := goqu.New("sqlite3", s.write)
	nodes := now.Add(-metrics.HeadroomTTL)
	hourly := bucketStartSec(now.Add(-14*24*time.Hour).UnixNano(), time.Hour)
	daily := bucketStartSec(now.Add(-90*24*time.Hour).UnixNano(), 24*time.Hour)
	for _, spec := range []struct {
		table      string
		keys       []interface{}
		tuple      string
		timeColumn string
		before     int64
	}{
		{fsHourly, []interface{}{"node_id", "device", "bucket_ts"}, "(node_id,device,bucket_ts) IN ?", "bucket_ts", hourly},
		{fsDaily, []interface{}{"node_id", "device", "bucket_ts"}, "(node_id,device,bucket_ts) IN ?", "bucket_ts", daily},
		{volumeHourly, []interface{}{"node_id", "volume_name", "bucket_ts"}, "(node_id,volume_name,bucket_ts) IN ?", "bucket_ts", hourly},
		{volumeDaily, []interface{}{"node_id", "volume_name", "bucket_ts"}, "(node_id,volume_name,bucket_ts) IN ?", "bucket_ts", daily},
		{warmTable, []interface{}{"workload_name", "container_id", "bucket_ts"}, "(workload_name,container_id,bucket_ts) IN ?", "bucket_ts", warm.Unix()},
		{coldTable, []interface{}{"kind", "workload_name", "bucket_ts"}, "(kind,workload_name,bucket_ts) IN ?", "bucket_ts", cold.Unix()},
		{"node_headroom", []interface{}{"node_id"}, "node_id IN ?", "updated_at", nodes.UnixNano()},
	} {
		expired := dialect.From(spec.table).Select(spec.keys...).Where(goqu.C(spec.timeColumn).Lt(spec.before)).Limit(1000)
		del := db.Delete(spec.table).Where(goqu.L(spec.tuple, expired)).Prepared(true)
		for {
			res, err := del.Executor().ExecContext(ctx)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n < 1000 {
				break
			}
		}
	}
	_, err := s.write.ExecContext(ctx, "PRAGMA incremental_vacuum(100)")
	return err
}
