package sqlite

import (
	"context"
	"encoding/json"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/swarm-deploy/node-journal/internal/metrics"
)

const (
	fsHourly     = "filesystem_rollups_1h"
	fsDaily      = "filesystem_rollups_1d"
	volumeHourly = "volume_rollups_1h"
	volumeDaily  = "volume_rollups_1d"
)

func (s *MetricsStore) report(ctx context.Context, node, kind string, at int64, count int, save func(*goqu.TxDatabase) error) (uint32, error) {
	tx, err := goqu.New("sqlite3", s.write).BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	var accepted uint32
	err = tx.Wrap(func() error {
		key := goqu.Ex{"node_id": node, "kind": kind}
		var last int64
		found, err := tx.From("storage_snapshots").Select("collected_at").Where(key).Prepared(true).ScanValContext(ctx, &last)
		if err != nil {
			return err
		}
		if found && last > at {
			return metrics.ErrOlderSnapshot
		}
		if found && last == at {
			return nil
		}
		if err := save(tx); err != nil {
			return err
		}
		_, err = tx.Insert("storage_snapshots").Rows(goqu.Record{"node_id": node, "kind": kind, "collected_at": at}).
			OnConflict(goqu.DoUpdate("node_id,kind", excluded("collected_at"))).Prepared(true).Executor().ExecContext(ctx)
		accepted = uint32(count)
		return err
	})
	if err != nil {
		return 0, err
	}
	return accepted, nil
}

func (s *MetricsStore) ReportFilesystems(ctx context.Context, node string, at int64, filesystems []metrics.Filesystem) (uint32, error) {
	return s.report(ctx, node, "filesystems", at, len(filesystems), func(tx *goqu.TxDatabase) error {
		for _, fs := range filesystems {
			if err := saveFilesystem(ctx, tx, node, at, fs); err != nil {
				return err
			}
		}
		return deleteMissing(ctx, tx, "node_filesystems", node, at)
	})
}

func deleteMissing(ctx context.Context, tx *goqu.TxDatabase, table, node string, at int64) error {
	_, err := tx.Delete(table).Where(goqu.Ex{"node_id": node}, goqu.C("updated_at").Lt(at)).Prepared(true).Executor().ExecContext(ctx)
	return err
}

func saveFilesystem(ctx context.Context, tx *goqu.TxDatabase, node string, at int64, fs metrics.Filesystem) error {
	key := goqu.Ex{"node_id": node, "device": fs.Device}
	var previous string
	found, err := tx.From("node_filesystems").Where(key).Select("fs_type").Prepared(true).ScanValContext(ctx, &previous)
	if err != nil {
		return err
	}
	if !found {
		found, err = tx.From(fsDaily).Where(key).Select("fs_type").Order(goqu.C("bucket_ts").Desc()).Limit(1).Prepared(true).ScanValContext(ctx, &previous)
		if err != nil {
			return err
		}
	}
	if found && previous != fs.Type {
		for _, table := range []string{fsHourly, fsDaily} {
			if _, err := tx.Delete(table).Where(key).Prepared(true).Executor().ExecContext(ctx); err != nil {
				return err
			}
		}
	}
	row := goqu.Record{"node_id": node, "device": fs.Device, "mount_point": fs.MountPoint, "fs_type": fs.Type, "total_bytes": fs.Total,
		"used_bytes": fs.Used, "available_bytes": fs.Available, "inodes_total": fs.InodesTotal, "inodes_used": fs.InodesUsed,
		"inodes_free": fs.InodesFree, "read_only": fs.ReadOnly, "updated_at": at}
	update := excluded("mount_point", "fs_type", "total_bytes", "used_bytes", "available_bytes", "inodes_total", "inodes_used", "inodes_free", "read_only", "updated_at")
	_, err = tx.Insert("node_filesystems").Rows(row).OnConflict(goqu.DoUpdate("node_id,device", update)).Prepared(true).Executor().ExecContext(ctx)
	if err != nil {
		return err
	}
	for table, width := range map[string]time.Duration{fsHourly: time.Hour, fsDaily: 24 * time.Hour} {
		bucket := goqu.Record{"node_id": node, "device": fs.Device, "bucket_ts": bucketStartSec(at, width), "total_bytes": fs.Total,
			"used_bytes_max": fs.Used, "used_bytes_last": fs.Used, "available_bytes_min": fs.Available, "inodes_used_max": fs.InodesUsed}
		if table == fsDaily {
			bucket["fs_type"] = fs.Type
		}
		changes := excluded("total_bytes", "used_bytes_last")
		changes["used_bytes_max"] = goqu.L("max(used_bytes_max, excluded.used_bytes_max)")
		changes["available_bytes_min"] = goqu.L("min(available_bytes_min, excluded.available_bytes_min)")
		changes["inodes_used_max"] = goqu.L("max(inodes_used_max, excluded.inodes_used_max)")
		changes["sample_count"] = goqu.L("sample_count + 1")
		_, err = tx.Insert(table).Rows(bucket).OnConflict(goqu.DoUpdate("node_id,device,bucket_ts", changes)).Prepared(true).Executor().ExecContext(ctx)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *MetricsStore) ReportVolumes(ctx context.Context, node string, at int64, volumes []metrics.Volume) (uint32, error) {
	return s.report(ctx, node, "volumes", at, len(volumes), func(tx *goqu.TxDatabase) error {
		_, err := tx.Delete("node_volume_attachments").Where(goqu.Ex{"node_id": node}).Prepared(true).Executor().ExecContext(ctx)
		if err != nil {
			return err
		}
		for _, v := range volumes {
			if err := saveVolume(ctx, tx, node, at, v); err != nil {
				return err
			}
		}
		return deleteMissing(ctx, tx, "node_volumes", node, at)
	})
}

func saveVolume(ctx context.Context, tx *goqu.TxDatabase, node string, at int64, v metrics.Volume) error {
	key := goqu.Ex{"node_id": node, "volume_name": v.Name}
	var previous struct {
		CreatedAt *int64 `db:"created_at"`
		SizedAt   *int64 `db:"sized_at"`
	}
	found, err := tx.From("node_volumes").Where(key).Select("created_at", "sized_at").Prepared(true).ScanStructContext(ctx, &previous)
	if err != nil {
		return err
	}
	same := found && previous.CreatedAt != nil && v.CreatedAt != nil && *previous.CreatedAt == *v.CreatedAt
	if found && !same {
		// Deleting the previous instance cascades to its history.
		if _, err := tx.Delete("node_volumes").Where(key).Prepared(true).Executor().ExecContext(ctx); err != nil {
			return err
		}
	}
	labels := []byte("{}")
	if len(v.Labels) > 0 {
		labels, err = json.Marshal(v.Labels)
		if err != nil {
			return err
		}
	}
	row := goqu.Record{"node_id": node, "volume_name": v.Name, "driver": v.Driver, "mountpoint": v.Mountpoint, "filesystem_device": v.Device,
		"status": v.Status, "sizing_status": v.SizingStatus, "scan_duration_ms": v.DurationMS, "created_at": v.CreatedAt, "labels_json": string(labels), "updated_at": at}
	update := excluded("driver", "mountpoint", "filesystem_device", "status", "sizing_status", "scan_duration_ms", "labels_json", "updated_at")
	measured := v.SizingStatus == metrics.SizingOK && (!same || previous.SizedAt == nil || *v.SizedAt > *previous.SizedAt)
	if measured {
		row["size_bytes"], row["inode_count"], row["sized_at"] = v.Size, v.Inodes, v.SizedAt
		update["size_bytes"], update["inode_count"], update["sized_at"] = goqu.I("excluded.size_bytes"), goqu.I("excluded.inode_count"), goqu.I("excluded.sized_at")
	}
	_, err = tx.Insert("node_volumes").Rows(row).OnConflict(goqu.DoUpdate("node_id,volume_name", update)).Prepared(true).Executor().ExecContext(ctx)
	if err != nil {
		return err
	}
	for _, a := range v.Attachments {
		_, err = tx.Insert("node_volume_attachments").Rows(goqu.Record{"node_id": node, "volume_name": v.Name, "container_id": a.ContainerID,
			"container_name": a.ContainerName, "container_kind": a.Kind, "stack_name": a.Stack, "service_name": a.Service,
			"destination": a.Destination, "rw": a.RW, "container_running": a.Running}).Prepared(true).Executor().ExecContext(ctx)
		if err != nil {
			return err
		}
	}
	if !measured || v.CreatedAt == nil {
		return nil
	}
	for table, width := range map[string]time.Duration{volumeHourly: time.Hour, volumeDaily: 24 * time.Hour} {
		bucket := goqu.Record{"node_id": node, "volume_name": v.Name, "bucket_ts": bucketStartSec(*v.SizedAt, width),
			"size_bytes_max": v.Size, "size_bytes_last": v.Size, "inode_count_last": v.Inodes}
		changes := excluded("size_bytes_last", "inode_count_last")
		changes["size_bytes_max"] = goqu.L("max(size_bytes_max, excluded.size_bytes_max)")
		changes["sample_count"] = goqu.L("sample_count + 1")
		_, err = tx.Insert(table).Rows(bucket).OnConflict(goqu.DoUpdate("node_id,volume_name,bucket_ts", changes)).Prepared(true).Executor().ExecContext(ctx)
		if err != nil {
			return err
		}
	}
	return nil
}
