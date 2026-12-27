package grpc

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func snapshotTime(node string, collected *timestamppb.Timestamp, complete bool) (int64, error) {
	if !complete || !validName(node) || strings.TrimSpace(node) == "" || collected.CheckValid() != nil {
		return 0, status.Error(codes.InvalidArgument, "complete snapshot, node_id and collected_at are required")
	}
	at := collected.AsTime()
	if !journal.ValidTime(at) || at.After(time.Now().Add(time.Minute)) {
		return 0, status.Error(codes.InvalidArgument, "collected_at outside supported range")
	}
	return at.UnixNano(), nil
}

func reportResult(accepted uint32, err error) (*pb.ReportStorageResponse, error) {
	if errors.Is(err, metrics.ErrOlderSnapshot) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, err
	}
	return &pb.ReportStorageResponse{Accepted: accepted}, nil
}

func (s *ResourceServer) ReportNodeFilesystems(ctx context.Context, r *pb.ReportNodeFilesystemsRequest) (*pb.ReportStorageResponse, error) {
	at, err := snapshotTime(r.GetNodeId(), r.GetCollectedAt(), r.GetComplete())
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(r.Filesystems))
	filesystems := make([]metrics.Filesystem, 0, len(r.Filesystems))
	for _, f := range r.Filesystems {
		if !validName(f.GetDevice()) || seen[f.Device] || !validName(f.MountPoint) || !validName(f.FsType) ||
			f.TotalBytes > math.MaxInt64 || f.UsedBytes > f.TotalBytes || f.AvailableBytes > f.TotalBytes ||
			f.InodesTotal > math.MaxInt64 || f.InodesUsed > f.InodesTotal || f.InodesFree > f.InodesTotal {
			return nil, status.Error(codes.InvalidArgument, "invalid or duplicate filesystem")
		}
		seen[f.Device] = true
		filesystems = append(filesystems, metrics.Filesystem{Device: f.Device, MountPoint: f.MountPoint, Type: f.FsType, Total: f.TotalBytes,
			Used: f.UsedBytes, Available: f.AvailableBytes, InodesTotal: f.InodesTotal, InodesUsed: f.InodesUsed, InodesFree: f.InodesFree, ReadOnly: f.ReadOnly})
	}
	return reportResult(s.service.ReportFilesystems(ctx, r.NodeId, at, filesystems))
}

func optionalName(s string) bool { return s == "" || validName(s) }

func (s *ResourceServer) ReportNodeVolumes(ctx context.Context, r *pb.ReportNodeVolumesRequest) (*pb.ReportStorageResponse, error) {
	at, err := snapshotTime(r.GetNodeId(), r.GetCollectedAt(), r.GetComplete())
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(r.Volumes))
	volumes := make([]metrics.Volume, 0, len(r.Volumes))
	for _, v := range r.Volumes {
		if !validName(v.GetVolumeName()) || seen[v.VolumeName] || !validName(v.Driver) || !optionalName(v.Mountpoint) ||
			(v.FilesystemDevice != nil && !validName(*v.FilesystemDevice)) {
			return nil, status.Error(codes.InvalidArgument, "invalid or duplicate volume")
		}
		seen[v.VolumeName] = true
		volume := metrics.Volume{Name: v.VolumeName, Driver: v.Driver, Mountpoint: v.Mountpoint, Device: v.FilesystemDevice, Labels: v.Labels, DurationMS: v.ScanDurationMs}
		for key, value := range v.Labels {
			if !validName(key) || !optionalName(value) {
				return nil, status.Error(codes.InvalidArgument, "invalid volume label")
			}
		}
		if err := parseAttachments(v, &volume); err != nil {
			return nil, err
		}
		if err := parseMeasurement(v, at, &volume); err != nil {
			return nil, err
		}
		volumes = append(volumes, volume)
	}
	return reportResult(s.service.ReportVolumes(ctx, r.NodeId, at, volumes))
}

func parseAttachments(v *pb.NodeVolumeSnapshot, volume *metrics.Volume) error {
	type key struct{ container, destination string }
	seen := make(map[key]bool, len(v.Attachments))
	volume.Status = metrics.VolumeUnused
	for _, a := range v.Attachments {
		if !validName(a.GetContainerId()) || !validName(a.Destination) || !optionalName(a.ContainerName) || !optionalName(a.StackName) ||
			!optionalName(a.ServiceName) || toKind(a.Kind) == "" {
			return status.Error(codes.InvalidArgument, "invalid volume attachment")
		}
		k := key{a.ContainerId, a.Destination}
		if seen[k] {
			return status.Error(codes.InvalidArgument, "duplicate volume attachment")
		}
		seen[k] = true
		if a.ContainerRunning {
			volume.Status = metrics.VolumeInUse
		} else if volume.Status == metrics.VolumeUnused {
			volume.Status = metrics.VolumeStopped
		}
		volume.Attachments = append(volume.Attachments, metrics.Attachment{ContainerID: a.ContainerId, ContainerName: a.ContainerName,
			Kind: toKind(a.Kind), Stack: a.StackName, Service: a.ServiceName, Destination: a.Destination, RW: a.Rw, Running: a.ContainerRunning})
	}
	if volume.Status != volumeStatus(v.Status) {
		return status.Error(codes.InvalidArgument, "volume status does not match attachments")
	}
	return nil
}

func parseMeasurement(v *pb.NodeVolumeSnapshot, at int64, volume *metrics.Volume) error {
	if v.CreatedAt != nil {
		if v.CreatedAt.CheckValid() != nil || !journal.ValidTime(v.CreatedAt.AsTime()) || v.CreatedAt.AsTime().UnixNano() > at {
			return status.Error(codes.InvalidArgument, "invalid volume creation time")
		}
		created := v.CreatedAt.AsTime().UnixNano()
		volume.CreatedAt = &created
	}
	switch v.SizingStatus {
	case pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_PENDING:
		volume.SizingStatus = metrics.SizingPending
	case pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_TIMEOUT:
		volume.SizingStatus = metrics.SizingTimeout
	case pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_NOT_FOUND:
		volume.SizingStatus = metrics.SizingNotFound
	case pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_ERROR:
		volume.SizingStatus = metrics.SizingError
	case pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK:
		volume.SizingStatus = metrics.SizingOK
	default:
		return status.Error(codes.InvalidArgument, "invalid volume sizing status")
	}
	if v.SizeBytes == nil && v.InodeCount == nil && v.SizedAt == nil && volume.SizingStatus != metrics.SizingOK {
		return nil
	}
	if v.SizeBytes == nil || v.InodeCount == nil || *v.SizeBytes > math.MaxInt64 || *v.InodeCount > math.MaxInt64 ||
		v.SizedAt.CheckValid() != nil || !journal.ValidTime(v.SizedAt.AsTime()) {
		return status.Error(codes.InvalidArgument, "invalid volume measurement")
	}
	sized := v.SizedAt.AsTime().UnixNano()
	if sized > at || (volume.CreatedAt != nil && sized < *volume.CreatedAt) {
		return status.Error(codes.InvalidArgument, "invalid volume measurement time")
	}
	if volume.SizingStatus == metrics.SizingOK {
		volume.Size, volume.Inodes, volume.SizedAt = v.SizeBytes, v.InodeCount, &sized
	}
	return nil
}
