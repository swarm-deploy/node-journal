package sqlite

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	migrations "github.com/swarm-deploy/node-journal/migrations/sqlite"
)

func TestStorageUpgradeAndDown(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "metrics.db")
	legacy, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectSQLite3, legacy, migrations.Metrics)
	require.NoError(t, err)
	_, err = provider.UpTo(ctx, 1)
	require.NoError(t, err)
	_, err = legacy.Exec("INSERT INTO node_headroom VALUES (?,?,?,?,?,?)", "node", 4, 2, 100, 50, time.Now().UnixNano())
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	_, err = OpenMetrics(ctx, path, false)
	require.ErrorContains(t, err, "unsupported metrics schema version 1")
	store, err := OpenMetrics(ctx, path, true)
	require.NoError(t, err)
	_, err = store.ReportFilesystems(ctx, "node", time.Now().UnixNano(), nil)
	require.NoError(t, err)
	reader, err := OpenMetrics(ctx, path, false)
	require.NoError(t, err)
	nodes, err := reader.Storage(ctx, metrics.StorageQuery{Node: "node", Now: time.Now()})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.NotNil(t, nodes[0].FilesystemsState)
	require.NoError(t, reader.Close())
	require.NoError(t, store.Close())
	legacy, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	defer func() { require.NoError(t, legacy.Close()) }()
	provider, err = goose.NewProvider(goose.DialectSQLite3, legacy, migrations.Metrics)
	require.NoError(t, err)
	_, err = provider.DownTo(ctx, 1)
	require.NoError(t, err)
	version, err := schemaVersion(ctx, legacy)
	require.NoError(t, err)
	assert.EqualValues(t, 1, version)
	var cpu int
	require.NoError(t, legacy.QueryRow("SELECT total_cpu FROM node_headroom WHERE node_id='node'").Scan(&cpu))
	assert.Equal(t, 4, cpu)
	var count int
	require.NoError(t, legacy.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name IN ('storage_snapshots','node_volumes','node_volume_attachments','node_filesystems','volume_rollups_1h','volume_rollups_1d','filesystem_rollups_1h','filesystem_rollups_1d')").Scan(&count))
	assert.Zero(t, count)
}

func TestStorageFilesystemHistory(t *testing.T) {
	ctx := t.Context()
	store, service := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 1, time.UTC)
	fs := metrics.Filesystem{Device: "disk", Type: "ext4", MountPoint: "/", Total: 100 << 20, Used: 10 << 20, Available: 90 << 20, InodesTotal: 100, InodesUsed: 40}
	report := func(at time.Time, rows ...metrics.Filesystem) {
		t.Helper()
		_, err := store.ReportFilesystems(ctx, "node", at.UnixNano(), rows)
		require.NoError(t, err)
	}
	report(now.Add(-4*24*time.Hour-time.Nanosecond), fs)
	fs.Used = 12 << 20
	report(now.Add(-3*24*time.Hour), fs)
	fs.Used = 8 << 20
	fs.InodesUsed = 30
	fs.Available = 85 << 20
	report(now.Add(-3*24*time.Hour+time.Second), fs)
	fs.MountPoint = "/data"
	fs.Total = 200 << 20
	fs.Used = 20 << 20
	fs.Available = 180 << 20
	report(now, fs)
	for _, table := range []string{fsHourly, fsDaily} {
		var maxUsed, lastUsed, minFree, maxInodes, count int64
		require.NoError(t, store.read.QueryRow("SELECT used_bytes_max,used_bytes_last,available_bytes_min,inodes_used_max,sample_count FROM "+table+" WHERE bucket_ts=?", now.Add(-3*24*time.Hour).Unix()).Scan(&maxUsed, &lastUsed, &minFree, &maxInodes, &count))
		assert.EqualValues(t, 12<<20, maxUsed)
		assert.EqualValues(t, 8<<20, lastUsed)
		assert.EqualValues(t, 85<<20, minFree)
		assert.EqualValues(t, 40, maxInodes)
		assert.EqualValues(t, 2, count)
	}
	nodes, err := service.Storage(ctx, metrics.StorageQuery{Now: now.Add(metrics.StorageFreshness), Node: "node"})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Len(t, nodes[0].Filesystems, 1)
	profile := nodes[0].Filesystems[0]
	require.NotNil(t, profile.Growth)
	assert.Greater(t, *profile.Growth, float64(1<<20))
	require.NotNil(t, profile.DaysToFull)
	assert.InDelta(t, float64(fs.Available) / *profile.Growth, *profile.DaysToFull, 1e-8)
	nodes, err = service.Storage(ctx, metrics.StorageQuery{Now: now.Add(metrics.StorageFreshness + time.Nanosecond), Node: "node"})
	require.NoError(t, err)
	assert.True(t, nodes[0].FilesystemsState.Stale)
	assert.Nil(t, nodes[0].Filesystems[0].DaysToFull)
	report(now.Add(time.Second))
	report(now.Add(2*time.Second), fs)
	nodes, err = service.Storage(ctx, metrics.StorageQuery{Now: now.Add(2 * time.Second), Node: "node"})
	require.NoError(t, err)
	assert.NotNil(t, nodes[0].Filesystems[0].Growth)
	report(now.Add(3 * time.Second))
	fs.Type = "xfs"
	fs.Available = 0
	report(now.Add(4*time.Second), fs)
	nodes, err = service.Storage(ctx, metrics.StorageQuery{Now: now.Add(4 * time.Second), Node: "node"})
	require.NoError(t, err)
	assert.Nil(t, nodes[0].Filesystems[0].Growth)
	require.NotNil(t, nodes[0].Filesystems[0].DaysToFull)
	assert.Zero(t, *nodes[0].Filesystems[0].DaysToFull)
	for _, table := range []string{fsHourly, fsDaily} {
		var count int
		require.NoError(t, store.read.QueryRow("SELECT count(*) FROM "+table).Scan(&count))
		assert.Equal(t, 1, count)
	}
}

func TestStorageVolumeIdentityAndMeasurement(t *testing.T) {
	ctx := t.Context()
	store, service := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	created := now.Add(-24 * time.Hour).UnixNano()
	size, inodes, sized := uint64(50), uint64(2), now.UnixNano()
	device := "disk"
	volume := metrics.Volume{Name: "data", Driver: "local", CreatedAt: &created, Device: &device, Status: metrics.VolumeInUse,
		Attachments:  []metrics.Attachment{{ContainerID: "c", Kind: metrics.Standalone, Destination: "/a", Running: true}},
		SizingStatus: metrics.SizingOK, Size: &size, Inodes: &inodes, SizedAt: &sized}
	report := func(at time.Time, volumes ...metrics.Volume) {
		t.Helper()
		_, err := store.ReportVolumes(ctx, "n", at.UnixNano(), volumes)
		require.NoError(t, err)
	}
	read := func() metrics.VolumeSummary {
		t.Helper()
		nodes, err := service.Storage(ctx, metrics.StorageQuery{Node: "n", Now: now.Add(time.Minute), Profile: "data", Days: 7})
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		require.Len(t, nodes[0].Volumes, 1)
		return nodes[0].Volumes[0]
	}
	report(now, volume)
	size = 77
	report(now.Add(time.Second), volume)
	sized = now.Add(-time.Hour).UnixNano()
	report(now.Add(2*time.Second), volume)
	volume.SizingStatus = metrics.SizingTimeout
	volume.Size, volume.Inodes, volume.SizedAt = nil, nil, nil
	volume.Attachments = nil
	volume.Status = metrics.VolumeUnused
	volume.Device = nil
	report(now.Add(3*time.Second), volume)
	got := read()
	assert.EqualValues(t, 50, *got.Current.Size)
	assert.EqualValues(t, 2, *got.Current.Inodes)
	assert.Equal(t, now.UnixNano(), *got.Current.SizedAt)
	assert.Equal(t, metrics.SizingTimeout, got.Current.SizingStatus)
	assert.Empty(t, got.Current.Attachments)
	assert.Nil(t, got.Current.Device)
	require.Len(t, got.Timeline, 1)
	for _, table := range []string{volumeHourly, volumeDaily} {
		var count int
		require.NoError(t, store.read.QueryRow("SELECT sample_count FROM "+table).Scan(&count))
		assert.Equal(t, 1, count)
	}
	store.write.SetMaxIdleConns(0)
	created = now.Add(4 * time.Second).UnixNano()
	report(now.Add(4*time.Second), volume)
	got = read()
	assert.Nil(t, got.Current.Size)
	assert.Empty(t, got.Timeline)
	volume.CreatedAt = nil
	volume.SizingStatus = metrics.SizingOK
	sized = now.Add(5 * time.Second).UnixNano()
	volume.Size, volume.Inodes, volume.SizedAt = &size, &inodes, &sized
	report(now.Add(5*time.Second), volume)
	got = read()
	assert.EqualValues(t, 77, *got.Current.Size)
	assert.Empty(t, got.Timeline)
	volume.SizingStatus = metrics.SizingPending
	volume.Size, volume.Inodes, volume.SizedAt = nil, nil, nil
	report(now.Add(6*time.Second), volume)
	assert.Nil(t, read().Current.Size)
	report(now.Add(7 * time.Second))
	nodes, err := service.Storage(ctx, metrics.StorageQuery{Node: "n", Now: now.Add(time.Minute)})
	require.NoError(t, err)
	assert.Empty(t, nodes[0].Volumes)
}

func TestStorageSnapshotRollback(t *testing.T) {
	ctx := t.Context()
	store, service := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	now := time.Now()
	volume := metrics.Volume{Name: "data", Driver: "local", Status: metrics.VolumeStopped, SizingStatus: metrics.SizingPending,
		Attachments: []metrics.Attachment{{ContainerID: "c", Kind: metrics.Standalone, Destination: "/a"}}}
	_, err := store.ReportVolumes(ctx, "n", now.UnixNano(), []metrics.Volume{volume})
	require.NoError(t, err)
	_, err = store.write.Exec("CREATE TRIGGER reject_attachment BEFORE INSERT ON node_volume_attachments BEGIN SELECT RAISE(ABORT, 'reject'); END")
	require.NoError(t, err)
	volume.Attachments[0].Destination = "/b"
	_, err = store.ReportVolumes(ctx, "n", now.Add(time.Second).UnixNano(), []metrics.Volume{volume})
	require.ErrorContains(t, err, "reject")
	nodes, err := service.Storage(ctx, metrics.StorageQuery{Node: "n", Now: now})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Equal(t, now.UnixNano(), nodes[0].VolumesState.CollectedAt)
	require.Len(t, nodes[0].Volumes, 1)
	assert.Equal(t, "/a", nodes[0].Volumes[0].Current.Attachments[0].Destination)
}

func TestStorageTimelineAndRetention(t *testing.T) {
	ctx := t.Context()
	store, service := resourceStore(t, filepath.Join(t.TempDir(), "metrics.db"), true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 1, time.UTC)
	created := now.Add(-100 * 24 * time.Hour).UnixNano()
	device := "disk"
	fs := metrics.Filesystem{Device: device, Type: "xfs", MountPoint: "/", Total: 100 << 20, Used: 60 << 20, Available: 40 << 20}
	size, inodes, sized := uint64(0), uint64(0), int64(0)
	volume := metrics.Volume{Name: "data", Driver: "local", CreatedAt: &created, Device: &device, Status: metrics.VolumeUnused,
		SizingStatus: metrics.SizingOK, Size: &size, Inodes: &inodes, SizedAt: &sized}
	for _, age := range []time.Duration{91 * 24 * time.Hour, 90 * 24 * time.Hour, 14*24*time.Hour + time.Hour, 14 * 24 * time.Hour, 5 * 24 * time.Hour, 3 * 24 * time.Hour, time.Hour, 0} {
		at := now.Add(-age)
		size = uint64(90*24*time.Hour-age+24*time.Hour) / uint64(time.Hour)
		sized = at.UnixNano()
		_, err := store.ReportFilesystems(ctx, "n", sized, []metrics.Filesystem{fs})
		require.NoError(t, err)
		_, err = store.ReportVolumes(ctx, "n", sized, []metrics.Volume{volume})
		require.NoError(t, err)
	}
	require.NoError(t, store.Retain(ctx, now, now, now))
	for table, age := range map[string]time.Duration{fsHourly: 14 * 24 * time.Hour, volumeHourly: 14 * 24 * time.Hour, fsDaily: 90 * 24 * time.Hour, volumeDaily: 90 * 24 * time.Hour} {
		var oldest int64
		require.NoError(t, store.read.QueryRow("SELECT min(bucket_ts) FROM "+table).Scan(&oldest))
		assert.Equal(t, now.Add(-age).Unix(), oldest)
	}
	for _, tc := range []struct {
		days   uint32
		points int
	}{{7, 4}, {14, 5}, {15, 6}, {90, 7}} {
		nodes, err := service.Storage(ctx, metrics.StorageQuery{Node: "n", Now: now, Profile: "data", Days: tc.days})
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		require.Len(t, nodes[0].Volumes, 1)
		v := nodes[0].Volumes[0]
		assert.Len(t, v.Timeline, tc.points)
		require.NotNil(t, v.Growth)
		assert.InDelta(t, 24, *v.Growth, 1e-8)
		assert.Equal(t, now.Unix(), v.Timeline[len(v.Timeline)-1].TS)
		assert.Equal(t, size, v.Timeline[len(v.Timeline)-1].Bytes)
		profile := nodes[0].Filesystems[0]
		require.NotNil(t, profile.Unattributed)
		assert.Equal(t, fs.Used-size, *profile.Unattributed)
		assert.Equal(t, size, *profile.VolumesBytes)
	}
	size = fs.Used + 1
	sized = now.Add(time.Nanosecond).UnixNano()
	_, err := store.ReportVolumes(ctx, "n", sized, []metrics.Volume{volume})
	require.NoError(t, err)
	nodes, err := service.Storage(ctx, metrics.StorageQuery{Node: "n", Now: now.Add(time.Second)})
	require.NoError(t, err)
	assert.Nil(t, nodes[0].Filesystems[0].Unattributed)
	assert.Nil(t, nodes[0].Filesystems[0].VolumesBytes)
	assert.Equal(t, "volumes_exceed_used", nodes[0].Filesystems[0].Reason)
	_, err = store.ReportVolumes(ctx, "n", sized+1, nil)
	require.NoError(t, err)
	for _, table := range []string{volumeHourly, volumeDaily} {
		var count int
		require.NoError(t, store.read.QueryRow("SELECT count(*) FROM "+table).Scan(&count))
		assert.Zero(t, count)
	}
}
