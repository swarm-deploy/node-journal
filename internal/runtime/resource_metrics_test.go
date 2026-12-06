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
	require.NoError(t, s.Flush(ctx, now.Add(metrics.FlushGrace), false))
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

func TestResourceRPCGraceAndSealedBatch(t *testing.T) {
	conn, s := startResourceTestServer(t, "all", true)
	ctx := t.Context()
	push := pb.NewMetricsIngestServiceClient(conn)
	read := pb.NewResourceProfileServiceClient(conn)
	boundary := time.Now().Truncate(metrics.BucketWidth)
	req := &pb.PushMetricsBatchRequest{
		NodeId: "n", CollectedAt: timestamppb.New(boundary.Add(-2 * time.Second)),
		Headroom: &pb.NodeHeadroom{TotalCpuCores: 8, FreeCpuCores: 3},
		Samples:  []*pb.ContainerSample{{ContainerId: "c", TaskId: "t", WorkloadName: "web", Kind: pb.ContainerKind_SWARM_TASK, CpuCores: 1, OomKillsDelta: 1}},
	}
	_, err := push.PushMetricsBatch(ctx, req)
	require.NoError(t, err)
	for _, elapsed := range []time.Duration{0, metrics.FlushGrace - time.Nanosecond} {
		require.NoError(t, s.Flush(ctx, boundary.Add(elapsed), false))
		req.CollectedAt = timestamppb.New(boundary.Add(-time.Second))
		req.Headroom.FreeCpuCores = 6
		req.Samples[0].CpuCores = 3
		req.Samples[0].OomKillsDelta = 2
		_, err = push.PushMetricsBatch(ctx, req)
		require.NoError(t, err)
	}
	require.NoError(t, s.Flush(ctx, boundary.Add(metrics.FlushGrace), false))
	req.CollectedAt = timestamppb.New(boundary.Add(-time.Nanosecond))
	req.Headroom.FreeCpuCores = 7
	req.Samples[0].OomKillsDelta = 99
	_, err = push.PushMetricsBatch(ctx, req)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	rows, err := s.Rows(ctx, metrics.Filter{ID: "c", To: boundary.Unix()})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.EqualValues(t, 2, rows[0].Count)
	assert.EqualValues(t, 3, rows[0].OOM)
	assert.EqualValues(t, 2, rows[0].CPUAvg)
	// Query headroom at the simulated flush time so this check is independent
	// of how far the wall clock has progressed through the current interval.
	nodes, err := s.LiveNodes(ctx, boundary.Add(metrics.FlushGrace))
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.EqualValues(t, 6, nodes[0].FreeCPU)
	assert.Equal(t, boundary.Add(-time.Second).UnixNano(), nodes[0].Updated)
	timeline, err := read.GetContainerTimeline(ctx, &pb.GetContainerTimelineRequest{
		Selector: &pb.GetContainerTimelineRequest_TaskId{TaskId: "t"}, Window: durationpb.New(time.Hour),
	})
	require.NoError(t, err)
	require.Len(t, timeline.Points, 1)
	assert.EqualValues(t, 3, timeline.Points[0].OomKills)
}

func TestContainerTimelineNotFound(t *testing.T) {
	conn, _ := startResourceTestServer(t, "all", true)
	read := pb.NewResourceProfileServiceClient(conn)
	for _, req := range []*pb.GetContainerTimelineRequest{
		{Selector: &pb.GetContainerTimelineRequest_TaskId{TaskId: "missing-task"}, Window: durationpb.New(time.Hour)},
		{Selector: &pb.GetContainerTimelineRequest_ContainerId{ContainerId: "missing-container"}, Window: durationpb.New(time.Hour)},
	} {
		_, err := read.GetContainerTimeline(t.Context(), req)
		assert.Equal(t, codes.NotFound, status.Code(err))
	}
}

func TestContainerTimelineSelectsLatestContainerForTask(t *testing.T) {
	conn, s := startResourceTestServer(t, "all", true)
	ctx := t.Context()
	push := pb.NewMetricsIngestServiceClient(conn)
	read := pb.NewResourceProfileServiceClient(conn)
	boundary := time.Now().Truncate(metrics.BucketWidth)
	// The older ID sorts after the new ID, so freshness must use bucket time.
	for i, id := range []string{"z-old", "a-new"} {
		at := boundary.Add(time.Duration(i-1) * metrics.BucketWidth)
		_, err := push.PushMetricsBatch(ctx, &pb.PushMetricsBatchRequest{
			NodeId: "n", CollectedAt: timestamppb.New(at), Headroom: &pb.NodeHeadroom{},
			Samples: []*pb.ContainerSample{{ContainerId: id, TaskId: "t", WorkloadName: "web", Kind: pb.ContainerKind_SWARM_TASK, CpuCores: float64(i + 1)}},
		})
		require.NoError(t, err)
		if i == 0 {
			require.NoError(t, s.Flush(ctx, boundary.Add(metrics.FlushGrace), false))
		}
	}
	for _, persisted := range []bool{false, true} {
		if persisted {
			require.NoError(t, s.Flush(ctx, boundary.Add(metrics.BucketWidth+metrics.FlushGrace), false))
		}
		timeline, err := read.GetContainerTimeline(ctx, &pb.GetContainerTimelineRequest{
			Selector: &pb.GetContainerTimelineRequest_TaskId{TaskId: "t"}, Window: durationpb.New(time.Hour),
		})
		require.NoError(t, err)
		require.Len(t, timeline.Points, 1)
		assert.Equal(t, "a-new", timeline.Container.ContainerId)
		assert.Equal(t, boundary.Unix(), timeline.Points[0].BucketTs.Seconds)
		assert.EqualValues(t, 2, timeline.Points[0].CpuAvg)
	}
}
