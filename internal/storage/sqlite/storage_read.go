package sqlite

import (
	"context"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/metrics"
)

type storageKey struct{ node, name string }

type nodeSnapshots struct {
	Node          string `db:"node_id"`
	FilesystemsAt *int64 `db:"filesystems_at"`
	VolumesAt     *int64 `db:"volumes_at"`
}

func snapshots(tx *goqu.TxDatabase, node string) *goqu.SelectDataset {
	q := tx.From("storage_snapshots").Select("node_id",
		goqu.MAX(goqu.Case().When(goqu.C("kind").Eq("filesystems"), goqu.C("collected_at"))).As("filesystems_at"),
		goqu.MAX(goqu.Case().When(goqu.C("kind").Eq("volumes"), goqu.C("collected_at"))).As("volumes_at")).
		GroupBy("node_id")
	if node != "" {
		q = q.Where(goqu.Ex{"node_id": node})
	}
	return q
}

func (s *MetricsStore) Storage(ctx context.Context, q metrics.StorageQuery) ([]metrics.NodeStorage, error) {
	tx, err := goqu.New("sqlite3", s.read).BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	var nodes []metrics.NodeStorage
	err = tx.Wrap(func() error {
		var rows []nodeSnapshots
		if err := snapshots(tx, q.Node).Order(goqu.C("node_id").Asc()).Prepared(true).ScanStructsContext(ctx, &rows); err != nil {
			return err
		}
		index := make(map[string]int, len(rows))
		for _, row := range rows {
			n := metrics.NodeStorage{Node: row.Node}
			if row.FilesystemsAt != nil {
				n.FilesystemsState = &metrics.SnapshotState{CollectedAt: *row.FilesystemsAt}
			}
			if row.VolumesAt != nil {
				n.VolumesState = &metrics.SnapshotState{CollectedAt: *row.VolumesAt}
			}
			index[n.Node] = len(nodes)
			nodes = append(nodes, n)
		}
		if len(nodes) == 0 {
			return nil
		}
		if err := loadFilesystems(ctx, tx, q, nodes, index); err != nil {
			return err
		}
		if q.Overview {
			return loadVolumeTotals(ctx, tx, nodes, index)
		}
		volumes, err := readVolumes(ctx, tx, metrics.VolumeFilter{Node: q.Node, Now: q.Now}, q.Profile)
		if err != nil {
			return err
		}
		for _, v := range volumes {
			n := &nodes[index[v.Node]]
			n.Volumes = append(n.Volumes, v.Summary)
		}
		if q.Profile != "" {
			for i := range nodes[0].Volumes {
				v := &nodes[0].Volumes[i]
				if v.Current.Name == q.Profile {
					return loadTimeline(ctx, tx, q, v)
				}
			}
		}
		return nil
	})
	return nodes, err
}

func loadFilesystems(ctx context.Context, tx *goqu.TxDatabase, q metrics.StorageQuery, nodes []metrics.NodeStorage, index map[string]int) error {
	var rows []struct {
		Node string `db:"node_id"`
		metrics.Filesystem
	}
	ds := tx.From("node_filesystems").Order(goqu.C("node_id").Asc(), goqu.C("device").Asc())
	if q.Node != "" {
		ds = ds.Where(goqu.Ex{"node_id": q.Node})
	}
	if err := ds.Prepared(true).ScanStructsContext(ctx, &rows); err != nil {
		return err
	}
	history := tx.From(goqu.T(fsHourly).As("h")).InnerJoin(goqu.T("node_filesystems").As("f"),
		goqu.On(goqu.I("h.node_id").Eq(goqu.I("f.node_id")), goqu.I("h.device").Eq(goqu.I("f.device")))).
		Select("h.node_id", goqu.I("h.device").As("name"), "h.bucket_ts", goqu.I("h.used_bytes_last").As("bytes"))
	if q.Node != "" {
		history = history.Where(goqu.Ex{"h.node_id": q.Node})
	}
	growth, err := readGrowth(ctx, history, q.Now)
	if err != nil {
		return err
	}
	for _, row := range rows {
		n := &nodes[index[row.Node]]
		n.Filesystems = append(n.Filesystems, metrics.FilesystemProfile{Current: row.Filesystem, Growth: growth[storageKey{row.Node, row.Device}]})
	}
	return nil
}

func readGrowth(ctx context.Context, ds *goqu.SelectDataset, now time.Time) (map[storageKey]*float64, error) {
	var rows []struct {
		Node string `db:"node_id"`
		Name string
		metrics.StoragePoint
	}
	start := bucketStartSec(now.Add(-7*24*time.Hour).UnixNano(), time.Hour)
	err := ds.Where(goqu.I("h.bucket_ts").Between(goqu.Range(start, now.Unix()))).
		Order(goqu.I("h.node_id").Asc(), goqu.C("name").Asc(), goqu.I("h.bucket_ts").Asc()).Prepared(true).ScanStructsContext(ctx, &rows)
	if err != nil {
		return nil, err
	}
	growth := make(map[storageKey]*float64)
	var points []metrics.StoragePoint
	for i, row := range rows {
		points = append(points, row.StoragePoint)
		if i+1 == len(rows) || rows[i+1].Node != row.Node || rows[i+1].Name != row.Name {
			growth[storageKey{row.Node, row.Name}] = metrics.StorageGrowth(points)
			points = points[:0]
		}
	}
	return growth, nil
}

func (s *MetricsStore) ListVolumes(ctx context.Context, f metrics.VolumeFilter) ([]metrics.ListedVolume, error) {
	tx, err := goqu.New("sqlite3", s.read).BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	var volumes []metrics.ListedVolume
	err = tx.Wrap(func() error {
		volumes, err = readVolumes(ctx, tx, f, "")
		return err
	})
	return volumes, err
}

func volumeSelection(tx *goqu.TxDatabase, f metrics.VolumeFilter) *goqu.SelectDataset {
	ds := tx.From(goqu.T("node_volumes").As("v")).Order(goqu.I("v.size_bytes").Desc().NullsLast(), goqu.I("v.node_id").Asc(), goqu.I("v.volume_name").Asc())
	if f.Node != "" {
		ds = ds.Where(goqu.Ex{"v.node_id": f.Node})
	}
	if f.Status != "" {
		ds = ds.Where(goqu.Ex{"v.status": f.Status})
	}
	if f.Stack != "" || f.Service != "" {
		attachments := dialect.From(goqu.T("node_volume_attachments").As("a")).Select(goqu.L("1")).
			Where(goqu.I("a.node_id").Eq(goqu.I("v.node_id")), goqu.I("a.volume_name").Eq(goqu.I("v.volume_name")))
		if f.Stack != "" {
			attachments = attachments.Where(goqu.Ex{"a.stack_name": f.Stack})
		}
		if f.Service != "" {
			attachments = attachments.Where(goqu.Ex{"a.service_name": f.Service})
		}
		ds = ds.Where(goqu.L("EXISTS ?", attachments))
	}
	if f.Limit != 0 {
		ds = ds.Limit(uint(f.Limit))
	}
	return ds
}

func readVolumes(ctx context.Context, tx *goqu.TxDatabase, f metrics.VolumeFilter, profile string) ([]metrics.ListedVolume, error) {
	selected := volumeSelection(tx, f)
	var rows []struct {
		Node string `db:"node_id"`
		At   int64  `db:"volumes_at"`
		metrics.Volume
		MountPoint *string `db:"mount_point"`
	}
	ds := selected.LeftJoin(goqu.T("node_filesystems").As("fs"),
		goqu.On(goqu.I("v.node_id").Eq(goqu.I("fs.node_id")), goqu.I("v.filesystem_device").Eq(goqu.I("fs.device")))).
		InnerJoin(snapshots(tx, f.Node).As("s"), goqu.On(goqu.I("v.node_id").Eq(goqu.I("s.node_id")))).
		Select("v.node_id", "s.volumes_at", "v.volume_name", "v.driver", "v.mountpoint", "v.filesystem_device", "v.status",
			"v.size_bytes", "v.inode_count", "v.sizing_status", "v.sized_at", "v.scan_duration_ms", "v.created_at", "fs.mount_point")
	if err := ds.Prepared(true).ScanStructsContext(ctx, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	if profile != "" {
		selected = selected.Where(goqu.Ex{"v.volume_name": profile})
	}
	keys := selected.Select("v.node_id", "v.volume_name").As("selected")
	history := tx.From(goqu.T(volumeHourly).As("h")).InnerJoin(keys, goqu.On(goqu.I("h.node_id").Eq(goqu.I("selected.node_id")), goqu.I("h.volume_name").Eq(goqu.I("selected.volume_name")))).
		Select("h.node_id", goqu.I("h.volume_name").As("name"), "h.bucket_ts", goqu.I("h.size_bytes_last").As("bytes"))
	growth, err := readGrowth(ctx, history, f.Now)
	if err != nil {
		return nil, err
	}
	var attachments []struct {
		Node string `db:"node_id"`
		Name string `db:"volume_name"`
		metrics.Attachment
	}
	err = tx.From(goqu.T("node_volume_attachments").As("a")).InnerJoin(keys, goqu.On(goqu.I("a.node_id").Eq(goqu.I("selected.node_id")), goqu.I("a.volume_name").Eq(goqu.I("selected.volume_name")))).
		Select(goqu.T("a").All()).Order(goqu.I("a.container_id").Asc(), goqu.I("a.destination").Asc()).Prepared(true).ScanStructsContext(ctx, &attachments)
	if err != nil {
		return nil, err
	}
	byVolume := make(map[storageKey][]metrics.Attachment)
	for _, a := range attachments {
		k := storageKey{a.Node, a.Name}
		byVolume[k] = append(byVolume[k], a.Attachment)
	}
	out := make([]metrics.ListedVolume, 0, len(rows))
	for _, row := range rows {
		k := storageKey{row.Node, row.Name}
		row.Attachments = byVolume[k]
		out = append(out, metrics.ListedVolume{Node: row.Node, State: metrics.SnapshotState{CollectedAt: row.At}, Summary: metrics.VolumeSummary{Current: row.Volume, MountPoint: row.MountPoint, Growth: growth[k]}})
	}
	return out, nil
}

func loadTimeline(ctx context.Context, tx *goqu.TxDatabase, q metrics.StorageQuery, v *metrics.VolumeSummary) error {
	table, width := volumeHourly, time.Hour
	if q.Days > 14 {
		table, width = volumeDaily, 24*time.Hour
	}
	start := bucketStartSec(q.Now.Add(-time.Duration(q.Days)*24*time.Hour).UnixNano(), width)
	return tx.From(table).Select("bucket_ts", goqu.C("size_bytes_last").As("bytes"), goqu.C("inode_count_last").As("inodes")).
		Where(goqu.Ex{"node_id": q.Node, "volume_name": q.Profile}, goqu.C("bucket_ts").Between(goqu.Range(start, q.Now.Unix()))).
		Order(goqu.C("bucket_ts").Asc()).Prepared(true).ScanStructsContext(ctx, &v.Timeline)
}

func loadVolumeTotals(ctx context.Context, tx *goqu.TxDatabase, nodes []metrics.NodeStorage, index map[string]int) error {
	unused := goqu.C("status").Eq(metrics.VolumeUnused)
	totals := tx.From("node_volumes").Select("node_id",
		goqu.COUNT("*").As("count"), goqu.COUNT("size_bytes").As("measured"),
		goqu.COUNT(goqu.Case().When(unused, 1)).As("unused"),
		goqu.COUNT(goqu.Case().When(unused, goqu.C("size_bytes"))).As("measured_unused"),
		goqu.COALESCE(goqu.SUM("size_bytes"), 0).As("bytes"),
		goqu.COALESCE(goqu.SUM(goqu.Case().When(unused, goqu.C("size_bytes"))), 0).As("unused_bytes")).GroupBy("node_id")
	var rows []struct {
		Node string `db:"node_id"`
		metrics.VolumeTotals
	}
	ds := tx.From(snapshots(tx, "").As("s")).LeftJoin(totals.As("v"), goqu.On(goqu.I("s.node_id").Eq(goqu.I("v.node_id")))).
		Select("s.node_id", goqu.COALESCE(goqu.I("v.count"), 0).As("count"), goqu.COALESCE(goqu.I("v.measured"), 0).As("measured"),
			goqu.COALESCE(goqu.I("v.unused"), 0).As("unused"), goqu.COALESCE(goqu.I("v.measured_unused"), 0).As("measured_unused"),
			goqu.COALESCE(goqu.I("v.bytes"), 0).As("bytes"), goqu.COALESCE(goqu.I("v.unused_bytes"), 0).As("unused_bytes"))
	if err := ds.Prepared(true).ScanStructsContext(ctx, &rows); err != nil {
		return err
	}
	for _, row := range rows {
		nodes[index[row.Node]].Totals = row.VolumeTotals
	}
	return nil
}
