package runtime

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestStorageRegistration(t *testing.T) {
	for _, tc := range []struct {
		mode        string
		enabled     bool
		write, read codes.Code
	}{
		{"all", true, codes.OK, codes.OK},
		{"read", true, codes.Unimplemented, codes.OK},
		{"write", true, codes.OK, codes.Unimplemented},
		{"all", false, codes.Unimplemented, codes.Unimplemented},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			conn, _ := startResourceTestServer(t, tc.mode, tc.enabled)
			ingest := pb.NewStorageIngestServiceClient(conn)
			profile := pb.NewStorageProfileServiceClient(conn)
			_, err := ingest.ReportNodeFilesystems(t.Context(), &pb.ReportNodeFilesystemsRequest{NodeId: "n", CollectedAt: timestamppb.Now(), Complete: true})
			assert.Equal(t, tc.write, status.Code(err))
			_, err = ingest.ReportNodeVolumes(t.Context(), &pb.ReportNodeVolumesRequest{NodeId: "n", CollectedAt: timestamppb.Now(), Complete: true})
			assert.Equal(t, tc.write, status.Code(err))
			_, err = profile.GetClusterStorageOverview(t.Context(), &pb.GetClusterStorageOverviewRequest{})
			assert.Equal(t, tc.read, status.Code(err))
		})
	}
}

func TestStorageSnapshotValidation(t *testing.T) {
	conn, _ := startResourceTestServer(t, "all", true)
	ingest := pb.NewStorageIngestServiceClient(conn)
	profile := pb.NewStorageProfileServiceClient(conn)
	ctx := t.Context()
	at := time.Now()
	fs := &pb.NodeFilesystemSnapshot{Device: "disk", MountPoint: "/", FsType: "xfs", TotalBytes: 100, UsedBytes: 80, AvailableBytes: 10}
	report := &pb.ReportNodeFilesystemsRequest{NodeId: "n", CollectedAt: timestamppb.New(at), Complete: true, Filesystems: []*pb.NodeFilesystemSnapshot{fs}}
	got, err := ingest.ReportNodeFilesystems(ctx, report)
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.Accepted)
	report.Filesystems = nil
	got, err = ingest.ReportNodeFilesystems(ctx, report)
	require.NoError(t, err)
	assert.Zero(t, got.Accepted)
	report.CollectedAt = timestamppb.New(at.Add(-time.Nanosecond))
	_, err = ingest.ReportNodeFilesystems(ctx, report)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	report.CollectedAt = timestamppb.New(at.Add(time.Nanosecond))
	for _, invalid := range []*pb.ReportNodeFilesystemsRequest{
		{NodeId: "n", CollectedAt: report.CollectedAt},
		{NodeId: "n", Complete: true},
		{NodeId: "n", Complete: true, CollectedAt: &timestamppb.Timestamp{Nanos: -1}},
		{NodeId: "n", Complete: true, CollectedAt: report.CollectedAt, Filesystems: []*pb.NodeFilesystemSnapshot{fs, fs}},
		{NodeId: "n", Complete: true, CollectedAt: report.CollectedAt, Filesystems: []*pb.NodeFilesystemSnapshot{fs, nil}},
		{NodeId: "n", Complete: true, CollectedAt: report.CollectedAt, Filesystems: []*pb.NodeFilesystemSnapshot{{Device: "disk", MountPoint: "/", FsType: "xfs", TotalBytes: math.MaxUint64}}},
	} {
		_, err = ingest.ReportNodeFilesystems(ctx, invalid)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	detail, err := profile.GetNodeStorageDetail(ctx, &pb.GetNodeStorageDetailRequest{NodeId: "n"})
	require.NoError(t, err)
	require.Len(t, detail.Filesystems, 1)
	assert.Nil(t, detail.Filesystems[0].InodeUsagePercent)
	assert.Equal(t, 80.0, detail.Filesystems[0].GetUsagePercent())
	assert.Equal(t, "volumes_snapshot_missing", detail.Filesystems[0].BreakdownUnavailableReason)
	assert.True(t, proto.Equal(timestamppb.New(at), detail.FilesystemsState.CollectedAt))
	_, err = ingest.ReportNodeFilesystems(ctx, report)
	require.NoError(t, err)
	detail, err = profile.GetNodeStorageDetail(ctx, &pb.GetNodeStorageDetailRequest{NodeId: "n"})
	require.NoError(t, err)
	assert.Empty(t, detail.Filesystems)
	assert.True(t, proto.Equal(report.CollectedAt, detail.FilesystemsState.CollectedAt))
}

func TestStorageOverviewAndVolumeQueries(t *testing.T) {
	conn, _ := startResourceTestServer(t, "all", true)
	ingest := pb.NewStorageIngestServiceClient(conn)
	profile := pb.NewStorageProfileServiceClient(conn)
	ctx := t.Context()
	now := time.Now()
	created := timestamppb.New(now.Add(-24 * time.Hour))
	volume := func(name string, size uint64) *pb.NodeVolumeSnapshot {
		return &pb.NodeVolumeSnapshot{VolumeName: name, Driver: "local", CreatedAt: created, Status: pb.VolumeStatus_VOLUME_STATUS_UNUSED,
			FilesystemDevice: proto.String("disk"), SizingStatus: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK,
			SizeBytes: proto.Uint64(size), InodeCount: proto.Uint64(1), SizedAt: timestamppb.New(now)}
	}
	shared := volume("shared", 50)
	shared.Status = pb.VolumeStatus_VOLUME_STATUS_IN_USE
	shared.Attachments = []*pb.VolumeAttachment{
		{ContainerId: "a", Kind: pb.ContainerKind_SWARM_TASK, Destination: "/a", StackName: "s", ServiceName: "web", ContainerRunning: true},
		{ContainerId: "a", Kind: pb.ContainerKind_SWARM_TASK, Destination: "/b", StackName: "s", ServiceName: "web", ContainerRunning: true},
		{ContainerId: "b", Kind: pb.ContainerKind_SWARM_TASK, Destination: "/data", StackName: "t", ServiceName: "db"},
	}
	unknown := &pb.NodeVolumeSnapshot{VolumeName: "unknown", Driver: "local", Status: pb.VolumeStatus_VOLUME_STATUS_UNUSED, SizingStatus: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_PENDING, FilesystemDevice: proto.String("disk")}
	for node, volumes := range map[string][]*pb.NodeVolumeSnapshot{"a": {unknown, volume("zero", 0), shared}, "b": {volume("shared", 50)}, "c": nil} {
		_, err := ingest.ReportNodeVolumes(ctx, &pb.ReportNodeVolumesRequest{NodeId: node, CollectedAt: timestamppb.New(now), Complete: true, Volumes: volumes})
		require.NoError(t, err)
	}
	req := &pb.GetVolumeProfileRequest{NodeId: "a", VolumeName: "shared"}
	v, err := profile.GetVolumeProfile(ctx, req)
	require.NoError(t, err)
	assert.Nil(t, v.ParentFilesystem)
	assert.Nil(t, v.Summary.FsMountPoint)
	assert.Len(t, v.Summary.Attachments, 3)
	assert.Len(t, v.Timeline, 1)
	fs := &pb.NodeFilesystemSnapshot{Device: "disk", MountPoint: "/data", FsType: "ext4", TotalBytes: 100, UsedBytes: 60, AvailableBytes: 40}
	zfs := []*pb.NodeFilesystemSnapshot{
		{Device: "pool", MountPoint: "/", FsType: "zfs", TotalBytes: 500, UsedBytes: 200, AvailableBytes: 300},
		{Device: "pool/sub", MountPoint: "/sub", FsType: "zfs", TotalBytes: 500, UsedBytes: 200, AvailableBytes: 300, ReadOnly: true},
	}
	for node, filesystems := range map[string][]*pb.NodeFilesystemSnapshot{"a": append(zfs, fs), "d": {fs}} {
		_, err := ingest.ReportNodeFilesystems(ctx, &pb.ReportNodeFilesystemsRequest{NodeId: node, CollectedAt: timestamppb.New(now), Complete: true, Filesystems: filesystems})
		require.NoError(t, err)
	}
	_, err = ingest.ReportNodeFilesystems(ctx, &pb.ReportNodeFilesystemsRequest{NodeId: "e", CollectedAt: timestamppb.New(now.Add(-time.Hour)), Complete: true, Filesystems: []*pb.NodeFilesystemSnapshot{fs}})
	require.NoError(t, err)
	overview, err := profile.GetClusterStorageOverview(ctx, &pb.GetClusterStorageOverviewRequest{})
	require.NoError(t, err)
	require.Len(t, overview.Nodes, 5)
	assert.True(t, overview.Nodes[0].CapacityIncomplete)
	assert.True(t, overview.Nodes[0].HasReadOnlyFs)
	assert.Nil(t, overview.Nodes[1].FilesystemsState)
	assert.NotNil(t, overview.Nodes[2].VolumesState)
	assert.Nil(t, overview.Nodes[3].VolumesState)
	assert.True(t, overview.Nodes[4].FilesystemsState.Stale)
	assert.EqualValues(t, 200, overview.TotalDiskBytes)
	assert.EqualValues(t, 120, overview.UsedDiskBytes)
	assert.EqualValues(t, 80, overview.AvailableDiskBytes)
	assert.EqualValues(t, 100, overview.TotalVolumesBytes)
	assert.EqualValues(t, 50, overview.UnusedBytes)
	assert.EqualValues(t, 4, overview.TotalVolumesCount)
	assert.EqualValues(t, 3, overview.UnusedVolumesCount)
	assert.EqualValues(t, 3, overview.MeasuredVolumesCount)
	assert.EqualValues(t, 2, overview.MeasuredUnusedVolumesCount)
	v, err = profile.GetVolumeProfile(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, v.ParentFilesystem)
	assert.Equal(t, "/data", v.Summary.GetFsMountPoint())
	assert.Equal(t, "unknown_size", v.ParentFilesystem.BreakdownUnavailableReason)
	assert.Nil(t, v.ParentFilesystem.UnattributedBytes)
	list, err := profile.ListClusterVolumes(ctx, &pb.ListClusterVolumesRequest{Limit: 3})
	require.NoError(t, err)
	require.Len(t, list.Volumes, 3)
	assert.Equal(t, "a", list.Volumes[0].NodeId)
	assert.Equal(t, "b", list.Volumes[1].NodeId)
	assert.Equal(t, "zero", list.Volumes[2].VolumeName)
	assert.NotNil(t, list.Volumes[2].SizeBytes)
	list, err = profile.ListClusterVolumes(ctx, &pb.ListClusterVolumesRequest{StackName: "s", ServiceName: "web", Limit: 1})
	require.NoError(t, err)
	require.Len(t, list.Volumes, 1)
	assert.Len(t, list.Volumes[0].Attachments, 3)
	list, err = profile.ListClusterVolumes(ctx, &pb.ListClusterVolumesRequest{StackName: "s", ServiceName: "db"})
	require.NoError(t, err)
	assert.Empty(t, list.Volumes)
	_, err = profile.GetVolumeProfile(ctx, &pb.GetVolumeProfileRequest{NodeId: "a", VolumeName: "missing"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = profile.GetVolumeProfile(ctx, &pb.GetVolumeProfileRequest{NodeId: "a", VolumeName: "shared", LookbackDays: 91})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
