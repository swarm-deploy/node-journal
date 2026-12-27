package grpc

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ResourceServer translates resource RPCs. The runtime registers each service
// independently according to the selected process mode.
type ResourceServer struct {
	// UnimplementedMetricsIngestServiceServer enables compatible RPC additions.
	pb.UnimplementedMetricsIngestServiceServer
	// UnimplementedResourceProfileServiceServer enables compatible RPC additions.
	pb.UnimplementedResourceProfileServiceServer
	// UnimplementedStorageIngestServiceServer enables compatible RPC additions.
	pb.UnimplementedStorageIngestServiceServer
	// UnimplementedStorageProfileServiceServer enables compatible RPC additions.
	pb.UnimplementedStorageProfileServiceServer
	service *metrics.Service
}

func NewResourceServer(s *metrics.Service) *ResourceServer { return &ResourceServer{service: s} }

func validName(s string) bool {
	return len(s) > 0 && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func nonnegative(v float64) bool { return v >= 0 && !math.IsInf(v, 0) }

func toKind(kind pb.ContainerKind) string {
	switch kind {
	case pb.ContainerKind_SWARM_TASK:
		return metrics.Swarm
	case pb.ContainerKind_COMPOSE:
		return metrics.Compose
	case pb.ContainerKind_STANDALONE:
		return metrics.Standalone
	default:
		return ""
	}
}

func (s *ResourceServer) PushMetricsBatch(ctx context.Context, r *pb.PushMetricsBatchRequest) (*pb.PushMetricsBatchResponse, error) {
	if !validName(r.GetNodeId()) || r.GetCollectedAt().CheckValid() != nil {
		return nil, status.Error(codes.InvalidArgument, "node_id and valid collected_at are required")
	}
	at := r.CollectedAt.AsTime()
	if !journal.ValidTime(at) || at.After(time.Now().Add(time.Minute)) {
		return nil, status.Error(codes.InvalidArgument, "collected_at outside supported range")
	}
	h := r.Headroom
	if h == nil || !nonnegative(h.TotalCpuCores) || !nonnegative(h.FreeCpuCores) || h.FreeCpuCores > h.TotalCpuCores || h.AvailableMemBytes > h.TotalMemBytes || h.TotalMemBytes > math.MaxInt64 {
		return nil, status.Error(codes.InvalidArgument, "invalid node headroom")
	}
	head := metrics.Headroom{Node: r.NodeId, Updated: at.UnixNano(), TotalCPU: h.TotalCpuCores, FreeCPU: h.FreeCpuCores, TotalMem: h.TotalMemBytes, AvailableMem: h.AvailableMemBytes}
	seen := make(map[string]bool, len(r.Samples))
	samples := make([]metrics.Sample, 0, len(r.Samples))
	for _, p := range r.Samples {
		if !validName(p.GetContainerId()) || !validName(p.GetWorkloadName()) || seen[p.ContainerId] {
			return nil, status.Error(codes.InvalidArgument, "invalid or duplicate container identity")
		}
		seen[p.ContainerId] = true
		kind := toKind(p.Kind)
		if kind == "" || (kind == metrics.Swarm && !validName(p.TaskId)) || (kind != metrics.Swarm && p.TaskId != "") {
			return nil, status.Error(codes.InvalidArgument, "invalid container kind or task_id")
		}
		if !nonnegative(p.CpuCores) || !nonnegative(p.CpuThrottledRatio) || p.CpuThrottledRatio > 1 {
			return nil, status.Error(codes.InvalidArgument, "invalid CPU observation")
		}
		const mib = 1 << 20
		samples = append(samples, metrics.Sample{
			Container:   metrics.Container{ID: p.ContainerId, Kind: kind, Workload: p.WorkloadName, Task: p.TaskId, Slot: p.Slot, Node: r.NodeId},
			Measurement: metrics.Measurement{CPU: p.CpuCores, Throttled: p.CpuThrottledRatio, Mem: float64(p.MemCurrentBytes) / mib, Peak: float64(p.MemPeakBytes) / mib, OOM: p.OomKillsDelta},
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.service.Push(head, samples); err != nil {
		if errors.Is(err, metrics.ErrSealed) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, err
	}
	return &pb.PushMetricsBatchResponse{}, nil
}

func window(d *durationpb.Duration) (time.Duration, error) {
	if d.CheckValid() != nil || d.AsDuration() <= 0 {
		return 0, status.Error(codes.InvalidArgument, "window must be a positive duration")
	}
	return d.AsDuration(), nil
}

func headProto(h metrics.Headroom) *pb.NodeHeadroom {
	return &pb.NodeHeadroom{TotalCpuCores: h.TotalCPU, FreeCpuCores: h.FreeCPU, TotalMemBytes: h.TotalMem, AvailableMemBytes: h.AvailableMem}
}

func (s *ResourceServer) GetServiceResourceProfile(ctx context.Context, r *pb.GetServiceResourceProfileRequest) (*pb.GetServiceResourceProfileResponse, error) {
	if !validName(r.GetServiceName()) {
		return nil, status.Error(codes.InvalidArgument, "service_name is required")
	}
	w, err := window(r.Window)
	if err != nil {
		return nil, err
	}
	p, err := s.service.Profile(ctx, r.ServiceName, time.Now(), w)
	if err != nil {
		return nil, err
	}
	out := &pb.GetServiceResourceProfileResponse{
		CpuAvg:             p.CPUAvg,
		CpuP95:             p.CPUP95,
		CpuMax:             p.CPUMax,
		CpuThrottledRatio:  p.Throttled,
		MemAvgMb:           p.MemAvg,
		MemP95Mb:           p.MemP95,
		MemMaxMb:           p.MemMax,
		OomKillsTotal:      uint64(p.OOM),
		ObservedContainers: uint64(p.Observed),
		ActiveTasksMax:     uint64(p.Active),
		MemTrend:           pb.MemoryTrend(p.Trend),
		MemSkewRatio:       p.MemSkew,
		CpuSkewRatio:       p.CPUSkew,
	}
	if !p.DetailFrom.IsZero() {
		out.ContainerDetailFrom = timestamppb.New(p.DetailFrom)
		out.ContainerDetailThrough = timestamppb.New(p.DetailThrough)
	}
	for _, l := range p.Leaks {
		out.LeakingContainers = append(out.LeakingContainers, &pb.LeakingContainer{ContainerId: l.ID, TaskId: l.Task, NodeId: l.Node, SlopeMbPerHour: l.Slope, RSquared: l.R2})
	}
	for _, h := range p.Nodes {
		out.NodesHeadroom = append(out.NodesHeadroom, &pb.LiveNodeHeadroom{NodeId: h.Node, CollectedAt: timestamppb.New(time.Unix(0, h.Updated)), Headroom: headProto(h)})
	}
	return out, nil
}

func kindProto(k string) pb.ContainerKind {
	kind := pb.ContainerKind_CONTAINER_KIND_UNSPECIFIED
	switch k {
	case metrics.Swarm:
		kind = pb.ContainerKind_SWARM_TASK
	case metrics.Compose:
		kind = pb.ContainerKind_COMPOSE
	case metrics.Standalone:
		kind = pb.ContainerKind_STANDALONE
	}
	return kind
}

func containerProto(c metrics.Container) *pb.ContainerMetadata {
	return &pb.ContainerMetadata{ContainerId: c.ID, WorkloadName: c.Workload, TaskId: c.Task, NodeId: c.Node, Slot: c.Slot, Kind: kindProto(c.Kind)}
}

func (s *ResourceServer) GetContainerTimeline(ctx context.Context, r *pb.GetContainerTimelineRequest) (*pb.GetContainerTimelineResponse, error) {
	w, err := window(r.GetWindow())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	f := metrics.Filter{From: now.Add(-w).Truncate(metrics.BucketWidth).Unix(), To: now.Unix(), Task: r.GetTaskId(), ID: r.GetContainerId()}
	if !validName(f.ID) && !validName(f.Task) {
		return nil, status.Error(codes.InvalidArgument, "a task_id or container_id is required")
	}
	rows, err := s.service.Rows(ctx, f)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, journal.ErrNotFound
	}
	latest := rows[len(rows)-1].Container
	out := &pb.GetContainerTimelineResponse{Container: containerProto(latest)}
	for _, v := range rows {
		if v.ID != latest.ID {
			continue
		}
		out.Points = append(out.Points, &pb.TimelinePoint{
			BucketTs:          timestamppb.New(time.Unix(v.TS, 0)),
			CpuAvg:            v.CPUAvg,
			CpuMax:            v.CPUMax,
			CpuThrottledRatio: v.Throttled,
			MemAvgMb:          v.MemAvg,
			MemMaxMb:          v.MemMax,
			OomKills:          uint64(v.OOM),
		})
	}
	return out, nil
}

func (s *ResourceServer) GetNodeTopConsumers(ctx context.Context, r *pb.GetNodeTopConsumersRequest) (*pb.GetNodeTopConsumersResponse, error) {
	w, err := window(r.GetWindow())
	if err != nil {
		return nil, err
	}
	if !validName(r.NodeId) || r.Limit > 1000 || r.SortBy < pb.ConsumerSort_MEM_MAX || r.SortBy > pb.ConsumerSort_OOM_KILLS {
		return nil, status.Error(codes.InvalidArgument, "invalid node_id, limit or sort_by")
	}
	limit := int(r.Limit)
	if limit == 0 {
		limit = 10
	}
	now := time.Now()
	rows, err := s.service.Rows(ctx, metrics.Filter{From: now.Add(-w).Truncate(metrics.BucketWidth).Unix(), To: now.Unix(), Node: r.NodeId})
	if err != nil {
		return nil, err
	}
	nodes, err := s.service.LiveNodes(ctx, now)
	if err != nil {
		return nil, err
	}
	out := &pb.GetNodeTopConsumersResponse{}
	for _, h := range nodes {
		if h.Node == r.NodeId {
			out.Headroom = headProto(h)
			break
		}
	}
	for _, v := range metrics.TopConsumers(rows, metrics.Order(r.SortBy), limit) {
		out.Containers = append(out.Containers, &pb.TopConsumer{Container: containerProto(v.Container), MemMaxMb: v.Mem, CpuMax: v.CPU, OomKills: uint64(v.OOM)})
	}
	return out, nil
}
