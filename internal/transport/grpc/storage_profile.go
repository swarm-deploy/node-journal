package grpc

import (
	"context"
	"strings"
	"time"

	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var volumeStatuses = map[pb.VolumeStatus]string{
	pb.VolumeStatus_VOLUME_STATUS_IN_USE:           metrics.VolumeInUse,
	pb.VolumeStatus_VOLUME_STATUS_ATTACHED_STOPPED: metrics.VolumeStopped,
	pb.VolumeStatus_VOLUME_STATUS_UNUSED:           metrics.VolumeUnused,
}

func volumeStatus(s pb.VolumeStatus) string { return volumeStatuses[s] }

func stateProto(s *metrics.SnapshotState) *pb.SnapshotState {
	if s == nil {
		return nil
	}
	return &pb.SnapshotState{CollectedAt: timestamppb.New(time.Unix(0, s.CollectedAt)), Stale: s.Stale}
}

func percentage(part, total uint64) *float64 {
	if total == 0 {
		return nil
	}
	value := float64(part) * 100 / float64(total)
	return &value
}

func filesystemProto(f metrics.FilesystemProfile) *pb.NodeFilesystemProfile {
	c := f.Current
	return &pb.NodeFilesystemProfile{
		Current: &pb.NodeFilesystemSnapshot{Device: c.Device, MountPoint: c.MountPoint, FsType: c.Type, TotalBytes: c.Total, UsedBytes: c.Used,
			AvailableBytes: c.Available, InodesTotal: c.InodesTotal, InodesUsed: c.InodesUsed, InodesFree: c.InodesFree, ReadOnly: c.ReadOnly},
		UsagePercent: percentage(c.Used, c.Total), InodeUsagePercent: percentage(c.InodesUsed, c.InodesTotal),
		VolumesBytes: f.VolumesBytes, UnattributedBytes: f.Unattributed, GrowthBytesPerDay_7D: f.Growth, DaysToFull: f.DaysToFull, BreakdownUnavailableReason: f.Reason,
	}
}

func volumeProto(node string, state *metrics.SnapshotState, v metrics.VolumeSummary) *pb.VolumeSummary {
	c := v.Current
	out := &pb.VolumeSummary{NodeId: node, VolumeName: c.Name, Driver: c.Driver, FsMountPoint: v.MountPoint, VolumesState: stateProto(state),
		SizeBytes: c.Size, InodeCount: c.Inodes, GrowthBytesPerDay_7D: v.Growth}
	for k, name := range volumeStatuses {
		if c.Status == name {
			out.Status = k
			break
		}
	}
	out.SizingStatus = pb.VolumeSizingStatus(pb.VolumeSizingStatus_value["VOLUME_SIZING_STATUS_"+c.SizingStatus])
	if c.CreatedAt != nil {
		out.CreatedAt = timestamppb.New(time.Unix(0, *c.CreatedAt))
	}
	if c.SizedAt != nil {
		out.SizedAt = timestamppb.New(time.Unix(0, *c.SizedAt))
	}
	for _, a := range c.Attachments {
		out.Attachments = append(out.Attachments, &pb.VolumeAttachment{ContainerId: a.ContainerID, ContainerName: a.ContainerName,
			Kind: kindProto(a.Kind), StackName: a.Stack, ServiceName: a.Service, Destination: a.Destination, Rw: a.RW, ContainerRunning: a.Running})
	}
	return out
}

func (s *ResourceServer) GetClusterStorageOverview(ctx context.Context, _ *pb.GetClusterStorageOverviewRequest) (*pb.GetClusterStorageOverviewResponse, error) {
	nodes, err := s.service.Storage(ctx, metrics.StorageQuery{Now: time.Now(), Overview: true})
	if err != nil {
		return nil, err
	}
	out := &pb.GetClusterStorageOverviewResponse{}
	for _, n := range nodes {
		brief := &pb.NodeStorageBrief{NodeId: n.Node, FilesystemsState: stateProto(n.FilesystemsState), VolumesState: stateProto(n.VolumesState)}
		if n.FilesystemsState != nil && !n.FilesystemsState.Stale {
			shared := n.SharedPools()
			brief.CapacityIncomplete = len(shared) > 0
			for _, f := range n.Filesystems {
				c := f.Current
				brief.HasReadOnlyFs = brief.HasReadOnlyFs || c.ReadOnly
				if u := percentage(c.Used, c.Total); u != nil && (brief.MaxFsUsagePercent == nil || *u > *brief.MaxFsUsagePercent) {
					brief.MaxFsUsagePercent = u
				}
				if f.DaysToFull != nil && (brief.MinDaysToFull == nil || *f.DaysToFull < *brief.MinDaysToFull) {
					brief.MinDaysToFull = f.DaysToFull
				}
				if shared[c.Device] {
					continue
				}
				brief.TotalDiskBytes += c.Total
				brief.AvailableDiskBytes += c.Available
				out.UsedDiskBytes += c.Used
			}
			out.TotalDiskBytes += brief.TotalDiskBytes
			out.AvailableDiskBytes += brief.AvailableDiskBytes
		}
		if n.VolumesState != nil && !n.VolumesState.Stale {
			brief.UnusedBytes = n.Totals.UnusedBytes
			out.TotalVolumesBytes += n.Totals.Bytes
			out.UnusedBytes += n.Totals.UnusedBytes
			out.TotalVolumesCount += n.Totals.Count
			out.UnusedVolumesCount += n.Totals.Unused
			out.MeasuredVolumesCount += n.Totals.Measured
			out.MeasuredUnusedVolumesCount += n.Totals.MeasuredUnused
		}
		out.Nodes = append(out.Nodes, brief)
	}
	return out, nil
}

func (s *ResourceServer) GetNodeStorageDetail(ctx context.Context, r *pb.GetNodeStorageDetailRequest) (*pb.GetNodeStorageDetailResponse, error) {
	if !validName(r.GetNodeId()) || strings.TrimSpace(r.NodeId) == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	nodes, err := s.service.Storage(ctx, metrics.StorageQuery{Now: time.Now(), Node: r.NodeId})
	if err != nil {
		return nil, err
	}
	out := &pb.GetNodeStorageDetailResponse{NodeId: r.NodeId}
	if len(nodes) == 0 {
		return out, nil
	}
	n := nodes[0]
	out.FilesystemsState = stateProto(n.FilesystemsState)
	out.VolumesState = stateProto(n.VolumesState)
	for _, f := range n.Filesystems {
		out.Filesystems = append(out.Filesystems, filesystemProto(f))
	}
	for _, v := range n.Volumes {
		out.Volumes = append(out.Volumes, volumeProto(n.Node, n.VolumesState, v))
	}
	return out, nil
}

func (s *ResourceServer) ListClusterVolumes(ctx context.Context, r *pb.ListClusterVolumesRequest) (*pb.ListClusterVolumesResponse, error) {
	filter := metrics.VolumeFilter{Now: time.Now(), Node: r.GetNodeId(), Stack: r.GetStackName(), Service: r.GetServiceName(), Status: volumeStatus(r.GetStatus()), Limit: r.GetLimit()}
	if !optionalName(filter.Node) || !optionalName(filter.Stack) || !optionalName(filter.Service) || (r.GetStatus() != 0 && filter.Status == "") {
		return nil, status.Error(codes.InvalidArgument, "invalid volume filter")
	}
	volumes, err := s.service.ListVolumes(ctx, filter)
	if err != nil {
		return nil, err
	}
	out := &pb.ListClusterVolumesResponse{}
	for _, v := range volumes {
		out.Volumes = append(out.Volumes, volumeProto(v.Node, &v.State, v.Summary))
	}
	return out, nil
}

func (s *ResourceServer) GetVolumeProfile(ctx context.Context, r *pb.GetVolumeProfileRequest) (*pb.GetVolumeProfileResponse, error) {
	if !validName(r.GetNodeId()) || !validName(r.GetVolumeName()) || r.LookbackDays > 90 {
		return nil, status.Error(codes.InvalidArgument, "node_id, volume_name and lookback_days up to 90 are required")
	}
	days := r.LookbackDays
	if days == 0 {
		days = 7
	}
	nodes, err := s.service.Storage(ctx, metrics.StorageQuery{Now: time.Now(), Node: r.NodeId, Profile: r.VolumeName, Days: days})
	if err != nil {
		return nil, err
	}
	for _, n := range nodes {
		for _, v := range n.Volumes {
			if v.Current.Name != r.VolumeName {
				continue
			}
			out := &pb.GetVolumeProfileResponse{Summary: volumeProto(n.Node, n.VolumesState, v), FilesystemsState: stateProto(n.FilesystemsState)}
			for _, f := range n.Filesystems {
				if v.Current.Device != nil && *v.Current.Device == f.Current.Device {
					out.ParentFilesystem = filesystemProto(f)
					break
				}
			}
			for _, p := range v.Timeline {
				out.Timeline = append(out.Timeline, &pb.StorageTimelinePoint{Timestamp: timestamppb.New(time.Unix(p.TS, 0)), SizeBytes: p.Bytes, InodeCount: p.Inodes})
			}
			return out, nil
		}
	}
	return nil, journal.ErrNotFound
}
