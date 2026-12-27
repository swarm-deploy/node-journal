package metrics

import (
	"strings"
	"time"
)

// StorageGrowth fits the last value of each observed hour against elapsed days.
// Centering both coordinates keeps small changes visible on large filesystems.
func StorageGrowth(points []StoragePoint) *float64 {
	if len(points) < 2 || points[len(points)-1].TS-points[0].TS < 3*86400 {
		return nil
	}
	var xMean, yMean float64
	for _, p := range points {
		xMean += float64(p.TS-points[0].TS) / 86400
		yMean += float64(int64(p.Bytes) - int64(points[0].Bytes))
	}
	xMean /= float64(len(points))
	yMean /= float64(len(points))
	var covariance, variance float64
	for _, p := range points {
		x := float64(p.TS-points[0].TS)/86400 - xMean
		y := float64(int64(p.Bytes)-int64(points[0].Bytes)) - yMean
		covariance += x * y
		variance += x * x
	}
	slope := covariance / variance
	return &slope
}

func (n *NodeStorage) evaluate(now time.Time) {
	for _, state := range []*SnapshotState{n.FilesystemsState, n.VolumesState} {
		if state != nil {
			state.Stale = state.CollectedAt < now.Add(-StorageFreshness).UnixNano()
		}
	}
	if len(n.Filesystems) == 0 {
		return
	}
	var reason string
	switch {
	case n.FilesystemsState.Stale:
		reason = "stale_filesystems"
	case n.VolumesState == nil:
		reason = "volumes_snapshot_missing"
	case n.VolumesState.Stale:
		reason = "stale_volumes"
	}
	sizes := make(map[string]uint64)
	unknown := make(map[string]bool)
	for _, v := range n.Volumes {
		if reason != "" {
			break
		}
		if v.MountPoint == nil {
			reason = "unbound_volumes"
			break
		}
		device := *v.Current.Device
		if v.Current.Size == nil {
			unknown[device] = true
			continue
		}
		if *v.Current.Size > ^uint64(0)-sizes[device] {
			sizes[device] = ^uint64(0)
			continue
		}
		sizes[device] += *v.Current.Size
	}
	for i := range n.Filesystems {
		f := &n.Filesystems[i]
		if !n.FilesystemsState.Stale {
			f.DaysToFull = f.forecast()
		}
		device := f.Current.Device
		size := sizes[device]
		switch {
		case reason != "":
			f.Reason = reason
		case unknown[device]:
			f.Reason = "unknown_size"
		case size > f.Current.Used:
			f.Reason = "volumes_exceed_used"
		default:
			remaining := f.Current.Used - size
			f.VolumesBytes = &size
			f.Unattributed = &remaining
		}
	}
}

func (f FilesystemProfile) forecast() *float64 {
	if f.Current.Available == 0 {
		return new(float64)
	}
	if f.Growth == nil || *f.Growth <= 1<<20 {
		return nil
	}
	days := min(3650, float64(f.Current.Available) / *f.Growth)
	return &days
}

// SharedPools identifies ZFS datasets whose capacity cannot be summed safely.
func (n NodeStorage) SharedPools() map[string]bool {
	pools := make(map[string]int)
	for _, f := range n.Filesystems {
		if f.Current.Type == "zfs" {
			pool, _, _ := strings.Cut(f.Current.Device, "/")
			pools[pool]++
		}
	}
	shared := make(map[string]bool)
	for _, f := range n.Filesystems {
		pool, _, _ := strings.Cut(f.Current.Device, "/")
		if f.Current.Type == "zfs" && pools[pool] > 1 {
			shared[f.Current.Device] = true
		}
	}
	return shared
}
