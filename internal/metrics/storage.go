package metrics

import (
	"context"
	"errors"
	"time"
)

// ErrOlderSnapshot signals that a newer inventory is already committed.
var ErrOlderSnapshot = errors.New("storage snapshot is older than the last accepted snapshot")

const (
	VolumeInUse      = "IN_USE"
	VolumeStopped    = "ATTACHED_STOPPED"
	VolumeUnused     = "UNUSED"
	SizingOK         = "OK"
	SizingPending    = "PENDING"
	SizingTimeout    = "TIMEOUT"
	SizingNotFound   = "NOT_FOUND"
	SizingError      = "ERROR"
	StorageFreshness = 15 * time.Minute
)

// Filesystem is a single device observation, independent of its mount aliases.
type Filesystem struct {
	// Device is the source reported by mountinfo.
	Device string `db:"device"`
	// MountPoint is the primary mount.
	MountPoint string `db:"mount_point"`
	// Type is the filesystem type.
	Type string `db:"fs_type"`
	// Total is the capacity in bytes.
	Total uint64 `db:"total_bytes"`
	// Used is the allocated space in bytes.
	Used uint64 `db:"used_bytes"`
	// Available is the space available to unprivileged users.
	Available uint64 `db:"available_bytes"`
	// InodesTotal is the inode capacity.
	InodesTotal uint64 `db:"inodes_total"`
	// InodesUsed is the allocated inode count.
	InodesUsed uint64 `db:"inodes_used"`
	// InodesFree is the free inode count.
	InodesFree uint64 `db:"inodes_free"`
	// ReadOnly describes the host mount.
	ReadOnly bool `db:"read_only"`
}

// Attachment identifies one volume mount inside a container.
type Attachment struct {
	// ContainerID identifies the container.
	ContainerID string `db:"container_id"`
	// ContainerName is its Docker name.
	ContainerName string `db:"container_name"`
	// Kind is the normalized container kind.
	Kind string `db:"container_kind"`
	// Stack identifies the stack, if present.
	Stack string `db:"stack_name"`
	// Service identifies the service, if present.
	Service string `db:"service_name"`
	// Destination is the mount path inside the container.
	Destination string `db:"destination"`
	// RW indicates a writable mount.
	RW bool `db:"rw"`
	// Running is the container state at collection.
	Running bool `db:"container_running"`
}

// Volume carries inventory and the last successful measurement independently.
type Volume struct {
	// Name is unique on a node.
	Name string `db:"volume_name"`
	// Driver is the Docker volume driver.
	Driver string `db:"driver"`
	// Mountpoint is the volume path on the host.
	Mountpoint string `db:"mountpoint"`
	// Device identifies a confirmed parent filesystem, if available.
	Device *string `db:"filesystem_device"`
	// Status describes local attachments.
	Status string `db:"status"`
	// CreatedAt is the Docker creation time in Unix nanoseconds, when known.
	CreatedAt *int64 `db:"created_at"`
	// Labels are Docker volume labels.
	Labels map[string]string `db:"-"`
	// Attachments lists all container paths.
	Attachments []Attachment `db:"-"`
	// SizingStatus describes the last attempt.
	SizingStatus string `db:"sizing_status"`
	// Size is the last measured allocation, including zero.
	Size *uint64 `db:"size_bytes"`
	// Inodes is the last measured inode count.
	Inodes *uint64 `db:"inode_count"`
	// SizedAt is the successful measurement time in Unix nanoseconds.
	SizedAt *int64 `db:"sized_at"`
	// DurationMS is the last scan duration in milliseconds.
	DurationMS uint32 `db:"scan_duration_ms"`
}

// StorageQuery selects a consistent view of the inventory.
type StorageQuery struct {
	// Now is shared across freshness and history calculations.
	Now time.Time
	// Node restricts the result to one node.
	Node string
	// Overview skips attachment and volume history reads.
	Overview bool
	// Profile selects a volume for timeline retrieval and parent breakdown.
	Profile string
	// Days is the requested profile timeline length.
	Days uint32
}

// VolumeFilter selects summaries before ordering and limiting the list.
type VolumeFilter struct {
	// Node restricts the result to one node.
	Node string
	// Now is the common read time.
	Now time.Time
	// Stack filters attachments by stack.
	Stack string
	// Service filters the same attachment by service.
	Service string
	// Status filters by attachment status.
	Status string
	// Limit bounds the ordered list, with zero meaning unlimited.
	Limit uint32
}

// SnapshotState is absent until the first complete inventory.
type SnapshotState struct {
	// CollectedAt is the snapshot time in Unix nanoseconds.
	CollectedAt int64
	// Stale indicates that the snapshot exceeded the freshness threshold.
	Stale bool
}

// StoragePoint is the last successful observation within a UTC bucket.
type StoragePoint struct {
	// TS is the bucket start in Unix seconds.
	TS int64 `db:"bucket_ts"`
	// Bytes is the last allocated byte count.
	Bytes uint64 `db:"bytes"`
	// Inodes is the last inode count.
	Inodes uint64
}

// FilesystemProfile includes derived values for one device.
type FilesystemProfile struct {
	// Current is the most recent snapshot.
	Current Filesystem
	// Growth is the seven-day slope in bytes per day.
	Growth *float64 `db:"-"`
	// DaysToFull is the projected time to exhaustion for a fresh snapshot.
	DaysToFull *float64
	// VolumesBytes is the attributed allocation when the breakdown is complete.
	VolumesBytes *uint64
	// Unattributed is the remaining filesystem usage.
	Unattributed *uint64
	// Reason explains why the breakdown is unavailable.
	Reason string
}

// VolumeSummary links an inventory entry to its current parent and history.
type VolumeSummary struct {
	// Current is the latest inventory entry.
	Current Volume
	// MountPoint is the matching filesystem mount, if observed.
	MountPoint *string `db:"mount_point"`
	// Growth is the seven-day slope in bytes per day.
	Growth *float64 `db:"-"`
	// Timeline contains the requested profile buckets.
	Timeline []StoragePoint `db:"-"`
}

// ListedVolume retains the node and inventory time alongside its summary.
type ListedVolume struct {
	// Node identifies the reporting node.
	Node string
	// State is the last full inventory.
	State SnapshotState
	// Summary is the selected volume.
	Summary VolumeSummary
}

// VolumeTotals counts each volume once, independent of attachments.
type VolumeTotals struct {
	// Count is the total inventory.
	Count uint32
	// Unused is the number without attachments.
	Unused uint32
	// Measured is the count of known sizes.
	Measured uint32
	// MeasuredUnused counts known sizes without attachments.
	MeasuredUnused uint32 `db:"measured_unused"`
	// Bytes is the measured allocation.
	Bytes uint64
	// UnusedBytes is the measured allocation without attachments.
	UnusedBytes uint64 `db:"unused_bytes"`
}

// NodeStorage combines two independent snapshot streams.
type NodeStorage struct {
	// Node identifies the reporting node.
	Node string
	// FilesystemsState is the last complete filesystem inventory.
	FilesystemsState *SnapshotState
	// VolumesState is the last complete volume inventory.
	VolumesState *SnapshotState
	// Filesystems contains the current device profiles.
	Filesystems []FilesystemProfile
	// Totals aggregates volumes for the overview.
	Totals VolumeTotals
	// Volumes contains the requested volume summaries.
	Volumes []VolumeSummary
}

func (s *Service) ReportFilesystems(ctx context.Context, node string, at int64, filesystems []Filesystem) (uint32, error) {
	return s.repo.ReportFilesystems(ctx, node, at, filesystems)
}

func (s *Service) ReportVolumes(ctx context.Context, node string, at int64, volumes []Volume) (uint32, error) {
	return s.repo.ReportVolumes(ctx, node, at, volumes)
}

func (s *Service) ListVolumes(ctx context.Context, f VolumeFilter) ([]ListedVolume, error) {
	volumes, err := s.repo.ListVolumes(ctx, f)
	if err != nil {
		return nil, err
	}
	for i := range volumes {
		volumes[i].State.Stale = volumes[i].State.CollectedAt < f.Now.Add(-StorageFreshness).UnixNano()
	}
	return volumes, nil
}

func (s *Service) Storage(ctx context.Context, q StorageQuery) ([]NodeStorage, error) {
	nodes, err := s.repo.Storage(ctx, q)
	if err != nil {
		return nil, err
	}
	for i := range nodes {
		nodes[i].evaluate(q.Now)
	}
	return nodes, nil
}
