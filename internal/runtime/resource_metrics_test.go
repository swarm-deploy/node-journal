package runtime

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestResourceRPCsMergeWarmAndHot(t *testing.T) {
	conn, s := startResourceTestServer(t, "all", true)
	ctx := t.Context()
	push := pb.NewMetricsIngestServiceClient(conn)
	read := pb.NewResourceProfileServiceClient(conn)
	now := time.Now()
	prior := now.Truncate(metrics.BucketWidth).Add(-metrics.BucketWidth)
	req := &pb.PushMetricsBatchRequest{NodeId: "n", Headroom: &pb.NodeHeadroom{TotalCpuCores: 8, FreeCpuCores: 3}, CollectedAt: timestamppb.New(prior),
		Samples: []*pb.ContainerSample{
			{ContainerId: "sw", TaskId: "t", WorkloadName: "web", Kind: pb.ContainerKind_SWARM_TASK, Slot: 1, CpuCores: 3, CpuThrottledRatio: .1, MemCurrentBytes: 20 << 20, MemPeakBytes: 24 << 20, OomKillsDelta: 1},
			{ContainerId: "job", WorkloadName: "web", Kind: pb.ContainerKind_STANDALONE, CpuCores: 1, MemCurrentBytes: 30 << 20, MemPeakBytes: 50 << 20},
			{ContainerId: "compose", WorkloadName: "web", Kind: pb.ContainerKind_COMPOSE, CpuCores: 2, MemCurrentBytes: 10 << 20, OomKillsDelta: 4},
		}}
	_, err := push.PushMetricsBatch(ctx, req)
	require.NoError(t, err)
	require.NoError(t, s.Flush(ctx, now, false))
	req.CollectedAt = timestamppb.New(now)
	req.Samples[0].CpuCores = 5
	for range 2 {
		_, err = push.PushMetricsBatch(ctx, req)
		require.NoError(t, err)
	}
	w := durationpb.New(time.Hour)
	for _, r := range []*pb.GetContainerTimelineRequest{
		{Selector: &pb.GetContainerTimelineRequest_TaskId{TaskId: "t"}, Window: w},
		{Selector: &pb.GetContainerTimelineRequest_ContainerId{ContainerId: "sw"}, Window: w},
	} {
		got, err := read.GetContainerTimeline(ctx, r)
		require.NoError(t, err)
		require.Len(t, got.Points, 2)
		assert.Equal(t, "sw", got.Container.ContainerId)
		assert.Equal(t, "n", got.Container.NodeId)
		assert.EqualValues(t, 1, got.Container.Slot)
		assert.Equal(t, prior.Unix(), got.Points[0].BucketTs.Seconds)
		assert.EqualValues(t, 3, got.Points[0].CpuAvg)
		assert.EqualValues(t, 5, got.Points[1].CpuMax)
		assert.EqualValues(t, 1, got.Points[1].OomKills)
	}
	for sortBy, id := range map[pb.ConsumerSort]string{pb.ConsumerSort_MEM_MAX: "job", pb.ConsumerSort_CPU_MAX: "sw", pb.ConsumerSort_OOM_KILLS: "compose"} {
		got, err := read.GetNodeTopConsumers(ctx, &pb.GetNodeTopConsumersRequest{NodeId: "n", Window: w, Limit: 1, SortBy: sortBy})
		require.NoError(t, err)
		require.Len(t, got.Containers, 1)
		assert.Equal(t, id, got.Containers[0].Container.ContainerId)
		assert.EqualValues(t, 3, got.Headroom.FreeCpuCores)
	}
	p, err := read.GetServiceResourceProfile(ctx, &pb.GetServiceResourceProfileRequest{ServiceName: "web", Window: w})
	require.NoError(t, err)
	assert.EqualValues(t, 1, p.ObservedContainers)
	assert.EqualValues(t, 1, p.ActiveTasksMax)
	assert.EqualValues(t, 2, p.OomKillsTotal)
	assert.EqualValues(t, 4, p.CpuAvg)
	assert.EqualValues(t, 24, p.MemMaxMb)
	require.Len(t, p.NodesHeadroom, 1)
	assert.Equal(t, "n", p.NodesHeadroom[0].NodeId)
	assert.Equal(t, pb.MemoryTrend_INSUFFICIENT_DATA, p.MemTrend)
	_, err = read.GetContainerTimeline(ctx, &pb.GetContainerTimelineRequest{Window: w})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = read.GetNodeTopConsumers(ctx, &pb.GetNodeTopConsumersRequest{Window: w, NodeId: "n", SortBy: 99})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	req.Samples[0].CpuThrottledRatio = 1.1
	_, err = push.PushMetricsBatch(ctx, req)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestResourceModeRegistration(t *testing.T) {
	for _, tc := range []struct {
		name, mode             string
		enabled, push, profile bool
	}{
		{"all", "all", true, true, true}, {"read", "read", true, false, true}, {"write", "write", true, true, false}, {"disabled", "all", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, _ := startResourceTestServer(t, tc.mode, tc.enabled)
			ctx := t.Context()
			_, err := pb.NewMetricsIngestServiceClient(conn).PushMetricsBatch(ctx, &pb.PushMetricsBatchRequest{NodeId: "n", Headroom: &pb.NodeHeadroom{}, CollectedAt: timestamppb.Now()})
			if tc.push {
				require.NoError(t, err)
			} else {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			}
			_, err = pb.NewResourceProfileServiceClient(conn).GetServiceResourceProfile(ctx, &pb.GetServiceResourceProfileRequest{ServiceName: "s", Window: durationpb.New(time.Hour)})
			if tc.profile {
				require.NoError(t, err)
			} else {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			}
		})
	}
}
